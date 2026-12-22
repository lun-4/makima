//! One session on both ends of the protocol. The worker's [`SessionStream`]
//! puts journal records, agent events and live tool buffers in one order; the
//! frontend's [`SessionClient`] rebuilds the projection and the events.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::{or, pending};
use makima_agent::actor::ActorEvent;
use makima_agent::journal::{
    Cursor, Head, JournalMessage, JournalReplica, JournalSubscription, ReplicaError,
    SessionJournalSnapshot, SubscribeError,
};
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::{SessionEvent as PumpEvent, SessionSubscription};
use makima_agent::{
    AgentEvent, AgentId, AgentRef, Envelope, SharedBuf, SnapshotLine, SubagentInfo,
};
use makima_domain::LockExt;
use makima_protocol::acp::{SESSION_CANCEL, SESSION_PROMPT};
use makima_protocol::ask::{AnswerKey, Answered, Withdrawn};
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::event::{
    RootNewsParams, SessionEvent, SessionEventParams, Subagent, SubagentEntry,
};
use makima_protocol::hello::ClientId;
use makima_protocol::input::{
    Admission, AgentLifecycle, BackgroundParams, BackgroundResult, CompactParams, DraftParams,
    InputState, ShellCancel, ShellNewsParams, ShellParams, TitleParams, WakeParams,
};
use makima_protocol::method::{
    ANSWERED, ASK_WITHDRAWN, JOURNAL, JOURNAL_SAVED, JOURNAL_START, QUEUE_LIST, QUEUE_REMOVE,
    SESSION_ADMITTED, SESSION_BACKGROUND, SESSION_CANCELLED, SESSION_COMPACT, SESSION_DRAFT,
    SESSION_EVENT, SESSION_INPUT, SESSION_ROOT, SESSION_SYNC, SESSION_TITLE, SESSION_WAKE,
    SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, SUBSCRIBE, TOOL_BUF, TOOL_BUF_RESYNC,
};
use makima_protocol::queue::{QueueEntry, QueueEntryId, QueueRemoveParams, QueueRemoveResult};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, Notification, Request, RequestId,
    Response, RpcError, encode_notification,
};
use makima_protocol::subscribe::{JournalEvent, JournalSaved, JournalStart, SubscribeResult};
use makima_protocol::tool::{ToolBufResync, ToolBufUpdate, ToolPart};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use serde_json::{Value, from_value};
use smol::Timer;

use super::asks::{AskAnswer, AskNews, AskOutlet, AskSource, Asks, Effect, SessionAsks, asked};
use super::convert::event::{
    actor_event, agent_event, root_news, subagent_info, wire_event, wire_subagent, wire_work,
    work_identity,
};
use super::convert::input::wire_incarnation;
use super::convert::wire_lines;
use super::input::{InputWoken, SessionInput};
use super::port::{CallQueue, PortMessage};
use super::session_call::{OpenCalls, Outgoing, Prompt, Reply, SessionCall};
use super::shown::{ShownBuffer, advance};
#[cfg(debug_assertions)]
use super::{LOOPBACK_CLIENT, LOOPBACK_NAME};
use super::{encode_error, encode_result};
use crate::WARM_TOOL_CAP;
use crate::tool_calls::SessionSource;

/// Changes of a tool buffer within one interval travel as one diff.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
const WORKER_GONE: &str = "the session worker is gone";
/// The `t` of the record that keeps what the user typed so far.
const DRAFT_RECORD: &str = "draft";

/// The call a buffer belongs to. A fork shares its call ids with the original.
type BufKey = (Option<AgentId>, String);

/// What the worker reads a session from.
pub(super) struct SessionSources {
    source: SessionSource,
    actor: Option<flume::Receiver<ActorEvent>>,
    asks: AskSource,
}

/// The same once a client follows the session.
pub(super) struct FollowedSources {
    source: SessionSource,
    actor: Option<flume::Receiver<ActorEvent>>,
    asks: AskOutlet,
}

impl SessionSources {
    /// Subscribes at once, so no event after this call is missed.
    pub(super) fn new(source: SessionSource) -> Self {
        Self {
            actor: source
                .root
                .actor()
                .ok()
                .map(|actor| actor.subscribe_events()),
            asks: AskSource::new(&source),
            source,
        }
    }

    /// Attaches {client} to the session's asks. Hands out who has to look
    /// after them, unless somebody does already.
    pub(super) fn follow(
        self,
        session_id: &str,
        hub: &Asks,
        client: ClientId,
        name: &str,
    ) -> (FollowedSources, Option<SessionAsks>) {
        let Self {
            source,
            actor,
            asks,
        } = self;
        let followed = FollowedSources {
            source,
            actor,
            asks: hub.attach(client, name, session_id, asks.router()),
        };
        (followed, hub.follow(session_id, asks))
    }
}

/// Everything that happens in one session, as protocol lines in order.
pub(super) struct SessionStream {
    session_id: String,
    root: AgentRef,
    input: SessionInput,
    /// The subagents the client knows, as it knows them.
    subagents: HashMap<AgentId, Subagent>,
    journal: JournalSubscription,
    /// `None` once the agents are gone.
    events: Option<SessionSubscription>,
    /// Taken from `events` while merging deltas, and not of their kind.
    held: Option<Envelope>,
    actor: Option<flume::Receiver<ActorEvent>>,
    asks: AskOutlet,
    bufs: ToolBufs,
    ready: VecDeque<String>,
}

enum Woken {
    Journal(JournalMessage),
    Event(Option<PumpEvent>),
    Actor(Option<ActorEvent>),
    Buffer(BufKey, u64),
    Input(InputWoken),
    Ask(Effect),
}

impl SessionStream {
    /// Sends the replay and the input state of every agent through {send}. The
    /// caller reports the head after it.
    pub(super) async fn open(
        session_id: String,
        sources: FollowedSources,
        cursor: Option<Cursor>,
        mut send: impl FnMut(String),
    ) -> Result<(Self, SubscribeResult), SubscribeError> {
        let FollowedSources {
            source,
            actor,
            asks,
        } = sources;
        let SessionSource {
            root,
            events,
            services,
        } = source;
        let (journal, result) = replay(&session_id, &root, cursor, &mut send).await?;
        let mut input = SessionInput::new(session_id.clone(), root.clone(), services);
        let mut states = VecDeque::new();
        if let Err(error) = input.push_changes(&mut states) {
            tracing::error!(%error, "an input state did not encode");
        }
        states.into_iter().for_each(send);
        let stream = Self {
            session_id,
            root,
            input,
            subagents: HashMap::new(),
            journal,
            events: Some(events),
            held: None,
            actor,
            asks,
            bufs: ToolBufs::default(),
            ready: VecDeque::new(),
        };
        Ok((stream, result))
    }

    /// The next line that is ready without waiting.
    pub(super) fn try_next(&mut self) -> Result<Option<String>, CodecError> {
        loop {
            if let Some(line) = self.ready.pop_front() {
                return Ok(Some(line));
            }
            self.push_changes()?;
            if !self.ready.is_empty() {
                continue;
            }
            if let Some(envelope) = self.next_envelope() {
                self.push_envelope(envelope)?;
            } else if let Some(effect) = self.asks.try_next() {
                self.push_ask(effect)?;
            } else if let Some(event) = self.actor.as_ref().and_then(|actor| actor.try_recv().ok())
            {
                self.push_root(event)?;
            } else if let Some(Some((key, generation))) = self.bufs.changed.next().now_or_never() {
                self.push_buffer(&key, generation)?;
            } else if let Some(answer) = self.input.try_answer() {
                self.push_answer(answer?)?;
            } else if let Some(news) = self.input.try_news() {
                self.input.push_news(news, &mut self.ready)?;
            } else {
                return Ok(None);
            }
        }
    }

    /// Cancel-safe. Pends for good once nothing can happen any more.
    pub(super) async fn next(&mut self) -> Result<String, CodecError> {
        loop {
            if let Some(line) = self.try_next()? {
                return Ok(line);
            }
            match self.wait().await {
                Woken::Journal(message) => {
                    self.ready
                        .extend(encode_journal(&self.session_id, message)?);
                }
                Woken::Event(Some(PumpEvent::Agent(envelope))) => self.push_envelope(envelope)?,
                Woken::Event(None) => self.events = None,
                Woken::Actor(Some(event)) => self.push_root(event)?,
                Woken::Actor(None) => self.actor = None,
                Woken::Buffer(key, generation) => self.push_buffer(&key, generation)?,
                Woken::Ask(effect) => self.push_ask(effect)?,
                Woken::Input(InputWoken::Marked(marks)) => {
                    self.input.push_marked(marks, &mut self.ready)?;
                }
                // Every look for changes starts the run it asks for.
                Woken::Input(InputWoken::Mailbox) => {}
                Woken::Input(InputWoken::Answered(answer)) => self.push_answer(answer?)?,
                Woken::Input(InputWoken::Shell(news)) => {
                    self.input.push_news(news, &mut self.ready)?;
                }
            }
        }
    }

    async fn wait(&mut self) -> Woken {
        let Self {
            journal,
            events,
            actor,
            bufs,
            input,
            asks,
            ..
        } = self;
        or(
            async { Woken::Journal(journal.next().await) },
            or(
                async {
                    match events {
                        Some(events) => Woken::Event(events.next().await),
                        None => pending().await,
                    }
                },
                or(
                    async {
                        match actor {
                            Some(actor) => Woken::Actor(actor.recv_async().await.ok()),
                            None => pending().await,
                        }
                    },
                    or(
                        async {
                            match bufs.changed.next().await {
                                Some((key, generation)) => Woken::Buffer(key, generation),
                                None => pending().await,
                            }
                        },
                        or(async { Woken::Input(input.woken().await) }, async {
                            match asks.next().await {
                                Some(effect) => Woken::Ask(effect),
                                None => pending().await,
                            }
                        }),
                    ),
                ),
            ),
        )
        .await
    }

    /// Performs what the client asks of this session.
    pub(super) async fn on_message(&mut self, message: Message) -> Result<(), CodecError> {
        match message {
            Message::Request(request) => match request.method.as_str() {
                SESSION_SYNC => self.push_answer(encode_result(request.id, &())?),
                SUBSCRIBE => self.replay_journal(request.id).await,
                _ => self.input.request(request, &mut self.ready),
            },
            Message::Notification(notification) => {
                let told = match notification.method.as_str() {
                    TOOL_BUF_RESYNC => from_value(notification.params)
                        .map_err(CodecError::from)
                        .and_then(|resync| self.resync(resync)),
                    _ => self.input.notify(notification, &mut self.ready),
                };
                if let Err(error) = told {
                    tracing::warn!(%error, "a session call was not understood");
                }
                Ok(())
            }
            Message::Response(_) => Ok(()),
        }
    }

    /// The client's projection went wrong, so it starts over.
    async fn replay_journal(&mut self, id: RequestId) -> Result<(), CodecError> {
        let Self {
            session_id,
            root,
            ready,
            ..
        } = self;
        let replayed = replay(session_id, root, None, &mut |line| ready.push_back(line)).await;
        self.ready.push_back(match replayed {
            Ok((journal, result)) => {
                self.journal = journal;
                encode_result(id, &result)?
            }
            Err(error) => encode_error(id, RpcError::new(INTERNAL_ERROR, error.to_string()))?,
        });
        Ok(())
    }

    fn resync(&mut self, resync: ToolBufResync) -> Result<(), CodecError> {
        let ToolBufResync {
            session_id: _,
            id,
            agent,
        } = resync;
        let key = (agent, id);
        match self.bufs.calls.get(&key) {
            Some(buf) => {
                let update = BufferUpdate::Snapshot(buf.shown.clone());
                self.push_update(&key, update)
            }
            None => Ok(()),
        }
    }

    /// Sends {answer} once everything that happened so far was sent.
    fn push_answer(&mut self, answer: String) -> Result<(), CodecError> {
        while let Some(envelope) = self.next_envelope() {
            self.push_envelope(envelope)?;
        }
        while let Some(effect) = self.asks.try_next() {
            self.push_ask(effect)?;
        }
        self.push_changes()?;
        self.ready.push_back(answer);
        Ok(())
    }

    /// An ask goes after everything that led to it.
    fn push_ask(&mut self, effect: Effect) -> Result<(), CodecError> {
        while let Some(envelope) = self.next_envelope() {
            self.push_envelope(envelope)?;
        }
        self.push_changes()?;
        self.ready.push_back(effect.encode()?);
        Ok(())
    }

    /// What has no event of its own. It goes before the event that it led to.
    fn push_changes(&mut self) -> Result<(), CodecError> {
        self.push_records()?;
        self.input.push_changes(&mut self.ready)
    }

    /// Names {subagent}, and describes it unless the client knows it as it is.
    fn subagent_entry(&mut self, subagent: SubagentInfo) -> SubagentEntry {
        let subagent = wire_subagent(subagent);
        let agent = subagent.agent;
        match self.subagents.entry(agent) {
            Entry::Occupied(known) if *known.get() == subagent => SubagentEntry::Known(agent),
            Entry::Occupied(mut known) => {
                known.insert(subagent.clone());
                SubagentEntry::New(Box::new(subagent))
            }
            Entry::Vacant(slot) => {
                slot.insert(subagent.clone());
                SubagentEntry::New(Box::new(subagent))
            }
        }
    }

    fn push_records(&mut self) -> Result<(), CodecError> {
        while let Some(message) = self.journal.try_next() {
            self.ready
                .extend(encode_journal(&self.session_id, message)?);
        }
        Ok(())
    }

    fn next_envelope(&mut self) -> Option<Envelope> {
        self.held.take().or_else(|| {
            let PumpEvent::Agent(envelope) = self.events.as_ref()?.try_next()?;
            Some(envelope)
        })
    }

    /// Sends the records and states first that came before {envelope}.
    fn push_envelope(&mut self, mut envelope: Envelope) -> Result<(), CodecError> {
        if envelope.ask().is_some() {
            self.asks.open(&envelope);
            return Ok(());
        }
        while self.held.is_none()
            && is_delta(&envelope.event)
            && let Some(next) = self.next_envelope()
        {
            self.held = merge_delta(&mut envelope, next);
        }
        self.push_changes()?;
        let Envelope {
            event,
            subagent,
            identity,
        } = envelope;
        let agent = subagent.as_ref().map(|subagent| subagent.agent_id);
        let event = match event {
            AgentEvent::LiveToolBuf { id, body } => {
                let buffer = self.bufs.follow((agent, id.clone()), body);
                SessionEvent::LiveToolBuf { id, buffer }
            }
            event => {
                if let AgentEvent::ToolDone(done) | AgentEvent::BackgroundDone(done) = &event {
                    self.flush_buffer(&(agent, done.id.clone()))?;
                }
                self.bufs.calls.observe(agent, &event);
                let Some(event) = wire_event(event)? else {
                    return Ok(());
                };
                event
            }
        };
        let subagent = subagent.map(|subagent| self.subagent_entry(subagent));
        self.ready.push_back(encode_notification(
            SESSION_EVENT,
            &SessionEventParams {
                session_id: self.session_id.clone(),
                event,
                work: identity.map(wire_work),
                subagent,
            },
        )?);
        Ok(())
    }

    fn push_root(&mut self, event: ActorEvent) -> Result<(), CodecError> {
        if let Some(news) = root_news(event)? {
            self.push_changes()?;
            self.ready.push_back(encode_notification(
                SESSION_ROOT,
                &RootNewsParams {
                    session_id: self.session_id.clone(),
                    news,
                },
            )?);
        }
        Ok(())
    }

    fn push_buffer(&mut self, key: &BufKey, generation: u64) -> Result<(), CodecError> {
        let Some(buf) = self
            .bufs
            .calls
            .get(key)
            .filter(|buf| buf.generation == generation)
        else {
            return Ok(());
        };
        let change = buf.take_change();
        self.bufs.watch(key, Instant::now() + UPDATE_INTERVAL);
        match change {
            Some(change) => self.push_update(key, change),
            None => Ok(()),
        }
    }

    /// The call's last lines arrive before its result does.
    fn flush_buffer(&mut self, key: &BufKey) -> Result<(), CodecError> {
        match self.bufs.calls.get(key).and_then(ToolBuf::take_change) {
            Some(change) => self.push_update(key, change),
            None => Ok(()),
        }
    }

    fn push_update(&mut self, key: &BufKey, update: BufferUpdate) -> Result<(), CodecError> {
        let (agent, id) = key.clone();
        self.ready.push_back(encode_notification(
            TOOL_BUF,
            &ToolBufUpdate {
                session_id: self.session_id.clone(),
                id,
                agent,
                part: ToolPart::Body,
                update,
            },
        )?);
        Ok(())
    }
}

async fn replay(
    session_id: &str,
    root: &AgentRef,
    cursor: Option<Cursor>,
    send: &mut impl FnMut(String),
) -> Result<(JournalSubscription, SubscribeResult), SubscribeError> {
    let mut head = Head::default();
    let journal = root
        .manager()
        .journal()
        .subscribe(cursor, |message| match message {
            JournalMessage::CaughtUp(caught_up) => head = caught_up,
            message => match encode_journal(session_id, message) {
                Ok(Some(line)) => send(line),
                Ok(None) => {}
                Err(error) => tracing::error!(%error, "a stored record did not encode"),
            },
        })
        .await?;
    let Head {
        log_version,
        next_ord,
    } = head;
    let result = SubscribeResult {
        log_version,
        next_ord,
    };
    Ok((journal, result))
}

fn is_delta(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::TextDelta { .. } | AgentEvent::ThinkingDelta { .. }
    )
}

/// Appends {next} to {envelope} when it goes on with the same text, or hands
/// it back.
fn merge_delta(envelope: &mut Envelope, next: Envelope) -> Option<Envelope> {
    let agent = |envelope: &Envelope| envelope.subagent.as_ref().map(|sub| sub.agent_id);
    if envelope.identity != next.identity || agent(envelope) != agent(&next) {
        return Some(next);
    }
    match (&mut envelope.event, &next.event) {
        (AgentEvent::TextDelta { text }, AgentEvent::TextDelta { text: more })
        | (AgentEvent::ThinkingDelta { text }, AgentEvent::ThinkingDelta { text: more }) => {
            text.push_str(more);
            None
        }
        _ => Some(next),
    }
}

/// `None` for the end of a replay, which the answer to the request reports.
fn encode_journal(session_id: &str, message: JournalMessage) -> Result<Option<String>, CodecError> {
    let session_id = session_id.to_owned();
    Ok(Some(match message {
        JournalMessage::Start { after_ord } => encode_notification(
            JOURNAL_START,
            &JournalStart {
                session_id,
                after_ord,
            },
        )?,
        JournalMessage::Stored { ord, record } => encode_notification(
            JOURNAL,
            &JournalEvent {
                session_id,
                ord,
                live: false,
                record: RawValue::from_string(record)?,
            },
        )?,
        JournalMessage::Live(record) => encode_notification(
            JOURNAL,
            &JournalEvent {
                session_id,
                ord: None,
                live: true,
                record: record.as_ref(),
            },
        )?,
        JournalMessage::Saved { ord } => {
            encode_notification(JOURNAL_SAVED, &JournalSaved { session_id, ord })?
        }
        JournalMessage::CaughtUp(_) => return Ok(None),
    }))
}

/// The buffers of running calls, and of the last finished ones, which the
/// plugin host keeps warm for clicks. Both ends keep the same ones.
struct CallBufs<T> {
    bufs: HashMap<BufKey, CallBuf<T>>,
    warm: VecDeque<BufKey>,
}

struct CallBuf<T> {
    buf: T,
    /// Goes on after its turn.
    moved: bool,
}

impl<T> Default for CallBufs<T> {
    fn default() -> Self {
        Self {
            bufs: HashMap::new(),
            warm: VecDeque::new(),
        }
    }
}

impl<T> CallBufs<T> {
    fn get(&mut self, key: &BufKey) -> Option<&mut T> {
        self.bufs.get_mut(key).map(|call| &mut call.buf)
    }

    fn follow(&mut self, key: BufKey, buf: T) {
        self.warm.retain(|warm| *warm != key);
        self.bufs.insert(key, CallBuf { buf, moved: false });
    }

    /// Follows what {event} of {agent} says about its calls.
    fn observe(&mut self, agent: Option<AgentId>, event: &AgentEvent) {
        match event {
            AgentEvent::ToolDone(done) | AgentEvent::BackgroundDone(done) => {
                self.finish((agent, done.id.clone()));
            }
            AgentEvent::ToolMoved { id, .. } => {
                if let Some(call) = self.bufs.get_mut(&(agent, id.clone())) {
                    call.moved = true;
                }
            }
            // A cancelled call ends with its turn, without a result.
            AgentEvent::TurnOutcome(_) => {
                let ended: Vec<BufKey> = self
                    .bufs
                    .iter()
                    .filter(|((owner, _), call)| *owner == agent && !call.moved)
                    .map(|(key, _)| key.clone())
                    .collect();
                for key in ended {
                    self.finish(key);
                }
            }
            _ => {}
        }
    }

    fn finish(&mut self, key: BufKey) {
        if !self.bufs.contains_key(&key) || self.warm.contains(&key) {
            return;
        }
        self.warm.push_back(key);
        if self.warm.len() > WARM_TOOL_CAP
            && let Some(cold) = self.warm.pop_front()
        {
            self.bufs.remove(&cold);
        }
    }
}

#[derive(Default)]
struct ToolBufs {
    calls: CallBufs<ToolBuf>,
    changed: FuturesUnordered<BoxFuture<'static, (BufKey, u64)>>,
    last_generation: u64,
}

struct ToolBuf {
    buf: Arc<SharedBuf>,
    shown: BufferSnapshot,
    /// Lines a change wait took out of `buf`'s dirty flag.
    taken: Arc<Mutex<Option<Arc<Vec<SnapshotLine>>>>>,
    /// Tells it apart from an earlier buffer of the same call.
    generation: u64,
}

impl ToolBuf {
    fn take_change(&mut self) -> Option<BufferUpdate> {
        let taken = self.taken.lock_unpoisoned().take();
        let lines = self.buf.read_if_dirty().or(taken)?;
        advance(&mut self.shown, &lines).map(BufferUpdate::Diff)
    }
}

impl ToolBufs {
    fn follow(&mut self, key: BufKey, buf: Arc<SharedBuf>) -> BufferSnapshot {
        // Cleared first: a change from here on is sent again as a diff.
        buf.read_if_dirty();
        let shown = BufferSnapshot {
            version: 0,
            lines: wire_lines(&[], &buf.read()),
        };
        self.last_generation += 1;
        self.calls.follow(
            key.clone(),
            ToolBuf {
                buf,
                shown: shown.clone(),
                taken: Arc::default(),
                generation: self.last_generation,
            },
        );
        self.watch(&key, Instant::now());
        shown
    }

    fn watch(&mut self, key: &BufKey, from: Instant) {
        let Some(ToolBuf {
            buf,
            taken,
            generation,
            ..
        }) = self.calls.get(key)
        else {
            return;
        };
        let (key, generation) = (key.clone(), *generation);
        // Weak, so a buffer nobody follows any more is let go of.
        let (buf, taken) = (Arc::downgrade(buf), Arc::clone(taken));
        self.changed.push(Box::pin(async move {
            if from > Instant::now() {
                Timer::at(from).await;
            }
            loop {
                let Some(live) = buf.upgrade() else {
                    return (key, generation);
                };
                let changed = live.changed();
                if let Some(lines) = live.read_if_dirty() {
                    *taken.lock_unpoisoned() = Some(lines);
                    return (key, generation);
                }
                drop(live);
                changed.await;
            }
        }));
    }
}

/// The session as its client reads it at any time.
#[derive(Default)]
pub(super) struct Mirror {
    replica: Mutex<JournalReplica>,
    inputs: Mutex<HashMap<AgentId, Arc<InputState>>>,
    /// A replay that mends the replica is on its way.
    mending: AtomicBool,
}

impl Mirror {
    pub(super) fn caught_up(&self, result: SubscribeResult) -> Result<(), ReplicaError> {
        self.mending.store(false, Ordering::Release);
        let SubscribeResult {
            log_version,
            next_ord,
        } = result;
        self.replica
            .lock_unpoisoned()
            .receive(JournalMessage::CaughtUp(Head {
                log_version,
                next_ord,
            }))
    }

    /// The call that mends a replica that missed a record, unless it was made
    /// already.
    fn mend(&self, session_id: &str) -> Option<SessionCall> {
        if self.mending.swap(true, Ordering::AcqRel) {
            return None;
        }
        SessionCall::replay(session_id.to_owned())
            .inspect_err(|error| tracing::error!(%error, "a replay request did not encode"))
            .ok()
    }
}

/// What happens in a session, in order.
pub enum SessionNews {
    Agent(Box<Envelope>),
    Ask(AskNews),
}

/// Rebuilds one session from the lines about it.
pub(super) struct SessionReceiver {
    session_id: String,
    mirror: Arc<Mirror>,
    calls: OpenCalls,
    /// The requests that this client did not answer yet.
    asks: HashMap<AnswerKey, RequestId>,
    events: flume::Sender<SessionNews>,
    actor: flume::Sender<ActorEvent>,
    shell: flume::Sender<ShellNewsParams>,
    changed: flume::Sender<()>,
    subagents: HashMap<AgentId, SubagentInfo>,
    bufs: CallBufs<ShownBuffer>,
}

impl SessionReceiver {
    pub(super) fn mirror(&self) -> Arc<Mirror> {
        Arc::clone(&self.mirror)
    }

    pub(super) fn open_call(
        &mut self,
        id: RequestId,
        call: SessionCall,
    ) -> Result<Outgoing, CodecError> {
        self.calls.open(id, call)
    }

    pub(super) fn on_response(&mut self, response: Response) {
        let mended = match self.calls.answered(response) {
            Some(Ok(result)) => self
                .mirror
                .caught_up(result)
                .map_err(|error| error.to_string()),
            Some(Err(error)) => {
                self.mirror.mending.store(false, Ordering::Release);
                Err(error.message)
            }
            None => return,
        };
        if let Err(error) = mended {
            tracing::error!(%error, "the session projection stays behind");
        }
        self.wake();
    }

    /// Wakes the frontend for a change that no event tells of. Several count
    /// as one.
    fn wake(&self) {
        let _ = self.changed.try_send(());
    }

    /// Answers what to ask for when the record does not fit.
    fn journal(&self, message: JournalMessage<Value, Value>) -> Option<SessionCall> {
        let error = self
            .mirror
            .replica
            .lock_unpoisoned()
            .receive(message)
            .err()?;
        tracing::error!(%error, "a journal record does not fit");
        self.mirror.mend(&self.session_id)
    }

    fn start(&self, start: JournalStart) -> Option<SessionCall> {
        let JournalStart {
            session_id: _,
            after_ord,
        } = start;
        self.journal(JournalMessage::Start { after_ord })
    }

    fn record(&self, event: JournalEvent) -> Option<SessionCall> {
        let JournalEvent {
            session_id: _,
            ord,
            live,
            record,
        } = event;
        // The draft comes from the frontend itself.
        let wakes = live && record["t"] != DRAFT_RECORD;
        let mend = self.journal(if live {
            JournalMessage::Live(record)
        } else {
            JournalMessage::Stored { ord, record }
        });
        if wakes {
            self.wake();
        }
        mend
    }

    fn saved(&self, saved: &JournalSaved) -> Option<SessionCall> {
        self.journal(JournalMessage::Saved { ord: saved.ord })
    }

    fn input(&self, state: InputState) {
        let mut inputs = self.mirror.inputs.lock_unpoisoned();
        match state.lifecycle {
            AgentLifecycle::Removed => inputs.remove(&state.agent),
            AgentLifecycle::Reserved
            | AgentLifecycle::Dormant
            | AgentLifecycle::Live
            | AgentLifecycle::Closing
            | AgentLifecycle::Closed
            | AgentLifecycle::Retired => inputs.insert(state.agent, Arc::new(state)),
        };
        drop(inputs);
        self.wake();
    }

    fn subagent(&mut self, entry: SubagentEntry) -> Option<SubagentInfo> {
        match entry {
            SubagentEntry::New(subagent) => {
                let info = subagent_info(*subagent);
                self.subagents.insert(info.agent_id, info.clone());
                Some(info)
            }
            SubagentEntry::Known(agent) => self.subagents.get(&agent).cloned(),
        }
    }

    pub(super) fn event(&mut self, params: SessionEventParams) -> Result<(), CodecError> {
        let SessionEventParams {
            session_id: _,
            event,
            work,
            subagent,
        } = params;
        let subagent = match subagent {
            Some(entry) => {
                let known = self.subagent(entry);
                if known.is_none() {
                    tracing::error!("an event of a subagent that was never described");
                    return Ok(());
                }
                known
            }
            None => None,
        };
        let agent = subagent.as_ref().map(|subagent| subagent.agent_id);
        let bufs = &mut self.bufs;
        let event = agent_event(event, |id, buffer| {
            let shown = ShownBuffer::new(buffer);
            let lines = shown.lines();
            bufs.follow((agent, id.to_owned()), shown);
            lines
        })?;
        bufs.observe(agent, &event);
        let _ = self.events.send(SessionNews::Agent(Box::new(Envelope {
            event,
            subagent,
            identity: work.map(work_identity),
        })));
        Ok(())
    }

    /// The worker asks the user something.
    pub(super) fn asked(&mut self, request: Request) -> Result<(), RpcError> {
        let Request {
            id, method, params, ..
        } = request;
        let ask = asked(&method, params)
            .map_err(|error| RpcError::new(INVALID_PARAMS, error.to_string()))?;
        self.asks.insert(ask.key, id);
        self.tell(AskNews::Asked(Box::new(ask)));
        Ok(())
    }

    /// `None` when the ask is over.
    pub(super) fn answer(
        &mut self,
        ask: AnswerKey,
        answer: AskAnswer,
    ) -> Option<Result<String, CodecError>> {
        self.asks.remove(&ask).map(|id| answer.encode(id))
    }

    /// Closes {ask} unless this client answered it itself.
    fn close(&mut self, ask: AnswerKey, news: AskNews) {
        if self.asks.remove(&ask).is_some() {
            self.tell(news);
        }
    }

    fn tell(&self, news: AskNews) {
        let _ = self.events.send(SessionNews::Ask(news));
    }

    pub(super) fn root(&self, params: RootNewsParams) -> Result<(), CodecError> {
        let _ = self.actor.send(actor_event(params.news)?);
        Ok(())
    }

    /// Answers what to ask the worker for when the update does not fit.
    pub(super) fn buffer(&mut self, params: ToolBufUpdate) -> Option<ToolBufResync> {
        let ToolBufUpdate {
            session_id,
            id,
            agent,
            part: _,
            update,
        } = params;
        let key = (agent, id);
        let shown = self.bufs.get(&key)?;
        let error = shown.update(update).err()?;
        let (agent, id) = key;
        tracing::warn!(%error, id, "asking for a fresh tool buffer");
        Some(ToolBufResync {
            session_id,
            id,
            agent,
        })
    }

    /// Handles {method} if it is about a session, and answers what the client
    /// has to call in turn.
    pub(super) fn on_notification(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<Option<SessionCall>, CodecError> {
        match method {
            JOURNAL_START => return Ok(self.start(from_value(params)?)),
            JOURNAL => return Ok(self.record(from_value(params)?)),
            JOURNAL_SAVED => return Ok(self.saved(&from_value(params)?)),
            SESSION_EVENT => self.event(from_value(params)?)?,
            SESSION_ROOT => self.root(from_value(params)?)?,
            TOOL_BUF => {
                return self
                    .buffer(from_value(params)?)
                    .map(|resync| SessionCall::resync(&resync))
                    .transpose();
            }
            SESSION_INPUT => self.input(from_value(params)?),
            SESSION_ADMITTED => self.calls.admitted(from_value(params)?),
            SESSION_CANCELLED => self.calls.cancelled(from_value(params)?),
            SHELL_NEWS => {
                let _ = self.shell.send(from_value(params)?);
            }
            ANSWERED => {
                let answered: Answered = from_value(params)?;
                self.close(answered.ask, AskNews::Answered(answered));
            }
            ASK_WITHDRAWN => {
                let Withdrawn { session_id: _, ask } = from_value(params)?;
                self.close(ask, AskNews::Withdrawn(ask));
            }
            _ => tracing::warn!(%method, "unknown session notification"),
        }
        Ok(None)
    }
}

pub(super) fn is_session_method(method: &str) -> bool {
    matches!(
        method,
        JOURNAL_START
            | JOURNAL
            | JOURNAL_SAVED
            | SESSION_EVENT
            | SESSION_ROOT
            | SESSION_INPUT
            | SESSION_ADMITTED
            | SESSION_CANCELLED
            | SHELL_NEWS
            | TOOL_BUF
            | ANSWERED
            | ASK_WITHDRAWN
    )
}

/// ACP's own methods spell it their way.
pub(super) fn named_session(params: &Value) -> Option<&str> {
    params
        .get("session_id")
        .or_else(|| params.get("sessionId"))?
        .as_str()
}

/// What the stream of a session performs for its client.
pub(super) fn is_session_call(method: &str) -> bool {
    matches!(
        method,
        SUBSCRIBE
            | SESSION_SYNC
            | SESSION_PROMPT
            | SESSION_CANCEL
            | SESSION_COMPACT
            | SESSION_BACKGROUND
            | SESSION_WAKE
            | SESSION_DRAFT
            | SESSION_TITLE
            | SHELL_RUN
            | SHELL_CANCEL
            | QUEUE_LIST
            | QUEUE_REMOVE
            | TOOL_BUF_RESYNC
    )
}

/// A frontend's end of one session. Clones share it, and the last one to go
/// ends the subscription.
#[derive(Clone)]
pub struct SessionClient(Arc<ClientEnd>);

struct ClientEnd {
    session_id: String,
    mirror: Arc<Mirror>,
    inbound: Inbound,
    link: Link,
}

/// What a client hands out one by one.
struct Inbound {
    events: flume::Receiver<SessionNews>,
    actor: flume::Receiver<ActorEvent>,
    shell: flume::Receiver<ShellNewsParams>,
    changed: flume::Receiver<()>,
}

enum Link {
    Wire {
        queue: Arc<CallQueue>,
        /// A later subscription to the same session is not ours to end.
        subscription: u64,
    },
    /// Both ends on the calling thread, driven whenever somebody looks.
    #[cfg(debug_assertions)]
    Direct(Box<async_lock::Mutex<DirectSession>>),
}

impl Drop for ClientEnd {
    fn drop(&mut self) {
        match &self.link {
            Link::Wire {
                queue,
                subscription,
            } => {
                queue.send(PortMessage::Unsubscribe {
                    session_id: self.session_id.clone(),
                    subscription: *subscription,
                });
            }
            #[cfg(debug_assertions)]
            Link::Direct(_) => {}
        }
    }
}

#[cfg(debug_assertions)]
struct DirectSession {
    stream: SessionStream,
    receiver: SessionReceiver,
    asks: Option<SessionAsks>,
    hub: Asks,
    client: ClientId,
    last_request: i64,
}

#[cfg(debug_assertions)]
impl DirectSession {
    fn deliver(&mut self, line: &str) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Request(request) => {
                let id = request.id.clone();
                if let Err(error) = self.receiver.asked(request) {
                    self.respond(&encode_error(id, error)?)?;
                }
            }
            message => {
                if let Some(call) = deliver(&mut self.receiver, message)? {
                    self.call(call)?;
                }
            }
        }
        Ok(())
    }

    fn respond(&mut self, line: &str) -> Result<(), CodecError> {
        if let Message::Response(response) = Message::decode(line)? {
            self.hub.respond(self.client, response);
        }
        Ok(())
    }

    fn call(&mut self, call: SessionCall) -> Result<(), CodecError> {
        self.last_request += 1;
        let id = RequestId::Number(self.last_request);
        let Outgoing { line, answered: _ } = self.receiver.open_call(id, call)?;
        smol::block_on(self.stream.on_message(Message::decode(&line)?))
    }

    fn drain(&mut self) {
        if let Some(asks) = &self.asks {
            asks.catch_up();
        }
        while let Some(line) = self.stream.try_next().expect("a session line encodes") {
            self.deliver(&line).expect("a session line decodes");
        }
    }
}

#[cfg(debug_assertions)]
fn deliver(
    receiver: &mut SessionReceiver,
    message: Message,
) -> Result<Option<SessionCall>, CodecError> {
    match message {
        Message::Notification(Notification { method, params, .. }) => {
            receiver.on_notification(&method, params)
        }
        Message::Response(response) => {
            receiver.on_response(response);
            Ok(None)
        }
        Message::Request(_) => Ok(None),
    }
}

/// What a port needs to connect a session: the client, and both ends of what
/// feeds it.
pub(super) struct Subscribing {
    pub(super) session_id: String,
    pub(super) subscription: u64,
    pub(super) sources: SessionSources,
    pub(super) receiver: SessionReceiver,
    pub(super) reply: flume::Sender<Result<(), String>>,
}

fn ends(session_id: String) -> (SessionReceiver, Inbound) {
    let (event_tx, events) = flume::unbounded();
    let (actor_tx, actor) = flume::unbounded();
    let (shell_tx, shell) = flume::unbounded();
    let (changed_tx, changed) = flume::bounded(1);
    let receiver = SessionReceiver {
        session_id,
        mirror: Arc::default(),
        calls: OpenCalls::default(),
        asks: HashMap::new(),
        events: event_tx,
        actor: actor_tx,
        shell: shell_tx,
        changed: changed_tx,
        subagents: HashMap::new(),
        bufs: CallBufs::default(),
    };
    let inbound = Inbound {
        events,
        actor,
        shell,
        changed,
    };
    (receiver, inbound)
}

impl SessionClient {
    pub(super) async fn over_wire(
        queue: Arc<CallQueue>,
        session_id: String,
        subscription: u64,
        source: SessionSource,
    ) -> Result<Self, String> {
        let (receiver, inbound) = ends(session_id.clone());
        let (reply, answer) = flume::bounded(1);
        let client = Self(Arc::new(ClientEnd {
            session_id: session_id.clone(),
            mirror: receiver.mirror(),
            inbound,
            link: Link::Wire {
                queue: Arc::clone(&queue),
                subscription,
            },
        }));
        queue.send(PortMessage::Subscribe(Box::new(Subscribing {
            session_id,
            subscription,
            sources: SessionSources::new(source),
            receiver,
            reply,
        })));
        answer
            .recv_async()
            .await
            .unwrap_or_else(|_| Err(WORKER_GONE.into()))?;
        Ok(client)
    }

    /// Both ends on the threads that look, for tests. Every line still passes
    /// the codec.
    #[cfg(debug_assertions)]
    pub async fn direct(session_id: String, source: SessionSource) -> Result<Self, String> {
        Self::direct_as(
            LOOPBACK_CLIENT,
            LOOPBACK_NAME,
            &Asks::default(),
            session_id,
            source,
        )
        .await
    }

    /// Like [`Self::direct`], for one of several clients that share {hub}.
    #[cfg(debug_assertions)]
    pub(super) async fn direct_as(
        client: ClientId,
        name: &str,
        hub: &Asks,
        session_id: String,
        source: SessionSource,
    ) -> Result<Self, String> {
        let (mut receiver, inbound) = ends(session_id.clone());
        let (sources, asks) = SessionSources::new(source).follow(&session_id, hub, client, name);
        let (stream, head) = SessionStream::open(session_id.clone(), sources, None, |line| {
            let message = Message::decode(&line).expect("a stored record is a message");
            deliver(&mut receiver, message).expect("a stored record decodes");
        })
        .await
        .map_err(|error| error.to_string())?;
        receiver
            .mirror
            .caught_up(head)
            .map_err(|error| error.to_string())?;
        Ok(Self(Arc::new(ClientEnd {
            session_id,
            mirror: receiver.mirror(),
            inbound,
            link: Link::Direct(Box::new(async_lock::Mutex::new(DirectSession {
                stream,
                receiver,
                asks,
                hub: hub.clone(),
                client,
                last_request: 0,
            }))),
        })))
    }

    /// Lets the direct link catch up. A waiter that holds it drives it itself.
    fn drive(&self) {
        match &self.0.link {
            Link::Wire { .. } => {}
            #[cfg(debug_assertions)]
            Link::Direct(direct) => {
                if let Some(mut direct) = direct.try_lock() {
                    direct.drain();
                }
            }
        }
    }

    async fn drive_on(&self) {
        match &self.0.link {
            Link::Wire { .. } => pending().await,
            #[cfg(debug_assertions)]
            Link::Direct(direct) => {
                let mut direct = direct.lock().await;
                loop {
                    let DirectSession { stream, asks, .. } = &mut *direct;
                    let woken = or(async { Ok(stream.next().await) }, async {
                        match asks {
                            Some(asks) => Err(asks.next().await),
                            None => pending().await,
                        }
                    })
                    .await;
                    match woken {
                        Ok(line) => {
                            let line = line.expect("a session line encodes");
                            direct.deliver(&line).expect("a session line decodes");
                        }
                        Err(true) => {}
                        Err(false) => direct.asks = None,
                    }
                }
            }
        }
    }

    /// Brings {shown} up to date and tells whether it changed. Every record
    /// installed before the last event this client handed out is in it.
    pub fn refresh(&self, shown: &mut Arc<SessionJournalSnapshot>) -> bool {
        self.drive();
        let refreshed = self.0.mirror.replica.lock_unpoisoned().refresh(shown);
        refreshed.unwrap_or_else(|error| {
            tracing::error!(%error, "the session projection is behind");
            if let Some(call) = self.0.mirror.mend(&self.0.session_id) {
                self.call(Ok(call));
            }
            true
        })
    }

    pub fn projection(&self) -> Result<Arc<SessionJournalSnapshot>, ReplicaError> {
        self.drive();
        self.0.mirror.replica.lock_unpoisoned().projection()
    }

    /// Whether every event so far was handed out.
    pub fn is_empty(&self) -> bool {
        self.drive();
        self.0.inbound.events.is_empty()
    }

    pub fn try_next(&self) -> Option<SessionNews> {
        self.drive();
        self.0.inbound.events.try_recv().ok()
    }

    /// `None` once the worker let go of the session.
    pub async fn next(&self) -> Option<SessionNews> {
        or(
            async { self.0.inbound.events.recv_async().await.ok() },
            async {
                self.drive_on().await;
                None
            },
        )
        .await
    }

    pub fn try_next_actor(&self) -> Option<ActorEvent> {
        self.drive();
        self.0.inbound.actor.try_recv().ok()
    }

    pub fn try_next_shell(&self) -> Option<ShellNewsParams> {
        self.drive();
        self.0.inbound.shell.try_recv().ok()
    }

    pub async fn next_shell(&self) -> Option<ShellNewsParams> {
        or(
            async { self.0.inbound.shell.recv_async().await.ok() },
            async {
                self.drive_on().await;
                None
            },
        )
        .await
    }

    /// Whether something changed that no event tells of, since the last call.
    pub fn take_changed(&self) -> bool {
        self.drive();
        self.0.inbound.changed.try_recv().is_ok()
    }

    /// Resolves with the next such change, and pends for good once the worker
    /// let go of the session.
    pub async fn changed(&self) {
        or(
            async {
                if self.0.inbound.changed.recv_async().await.is_err() {
                    pending().await
                }
            },
            self.drive_on(),
        )
        .await;
    }

    pub async fn next_actor(&self) -> Option<ActorEvent> {
        or(
            async { self.0.inbound.actor.recv_async().await.ok() },
            async {
                self.drive_on().await;
                None
            },
        )
        .await
    }

    /// How {agent} stands towards new input, as of the last event at least.
    pub fn input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        self.drive();
        self.0.mirror.inputs.lock_unpoisoned().get(&agent).cloned()
    }

    /// Blocks until the worker took {prompt} or refused it, and says why.
    pub fn prompt(&self, prompt: Prompt) -> Result<Admission, String> {
        self.outcome(|reply| SessionCall::prompt(self.0.session_id.clone(), prompt, reply))
    }

    /// Blocks until {agent}'s own work is cut, and answers the fence: every
    /// presentation up to it is cancelled. {displayed} is the last one shown.
    pub fn cancel(&self, agent: AgentId, displayed: u64) -> Result<u64, String> {
        let (reply, answer) = flume::bounded(1);
        self.call(SessionCall::cancel(
            self.0.session_id.clone(),
            agent,
            displayed,
            reply,
        ));
        // A notification has no response that could fail, so wait for one
        // that comes after the outcome.
        let _ = self.sync().recv();
        answer
            .try_recv()
            .unwrap_or_else(|_| Err(WORKER_GONE.into()))
    }

    /// Blocks until {entry} is out of {agent}'s queue. `None` when it ran
    /// before.
    pub fn remove_queued(&self, agent: AgentId, entry: QueueEntryId) -> Option<QueueEntry> {
        let params = QueueRemoveParams {
            session_id: self.0.session_id.clone(),
            agent,
            id: entry,
        };
        self.ask(QUEUE_REMOVE, &params)
            .inspect_err(|error| tracing::warn!(%error, "queued input was not removed"))
            .ok()
            .and_then(|QueueRemoveResult { removed }| removed)
    }

    /// Queues a compaction for {agent}, as long as {incarnation} runs.
    pub fn compact(
        &self,
        incarnation: AgentIncarnation,
        instructions: Option<String>,
    ) -> Result<(), String> {
        self.ask(
            SESSION_COMPACT,
            &CompactParams {
                session_id: self.0.session_id.clone(),
                agent: incarnation.agent_id,
                incarnation: Some(wire_incarnation(incarnation)),
                instructions,
            },
        )
    }

    /// Moves the call that started last to the background, and answers its id.
    pub fn move_to_background(&self, agent: Option<AgentId>) -> Result<String, String> {
        let params = BackgroundParams {
            session_id: self.0.session_id.clone(),
            agent,
        };
        self.ask(SESSION_BACKGROUND, &params)
            .map(|BackgroundResult { id }| id)
    }

    /// Resolves once {agent} takes input again.
    pub fn wake(
        &self,
        agent: AgentId,
    ) -> impl Future<Output = Result<(), String>> + Send + 'static + use<> {
        let params = WakeParams {
            session_id: self.0.session_id.clone(),
            agent,
        };
        let (reply, answer) = flume::bounded(1);
        self.call(SessionCall::request(SESSION_WAKE, &params, reply));
        let client = self.clone();
        async move {
            or(async { answer.recv_async().await.ok() }, async {
                client.drive_on().await;
                None
            })
            .await
            .unwrap_or_else(|| Err(WORKER_GONE.into()))
            .map(drop)
        }
    }

    /// Runs {command} for the user where {agent} works. What it prints comes
    /// as news under {id}.
    pub fn run_shell(&self, agent: AgentId, id: String, command: String, visible: bool) {
        self.tell(
            SHELL_RUN,
            &ShellParams {
                session_id: self.0.session_id.clone(),
                agent,
                id,
                command,
                visible,
            },
        );
    }

    pub fn cancel_shell(&self, id: String) {
        let session_id = self.0.session_id.clone();
        self.tell(SHELL_CANCEL, &ShellCancel { session_id, id });
    }

    pub fn set_draft(&self, draft: Option<String>) {
        let session_id = self.0.session_id.clone();
        self.tell(SESSION_DRAFT, &DraftParams { session_id, draft });
    }

    /// Blocks until the projection has {title}.
    pub fn set_title(&self, title: String) {
        let session_id = self.0.session_id.clone();
        self.tell(SESSION_TITLE, &TitleParams { session_id, title });
        let _ = self.sync().recv();
    }

    /// Answers {ask} without waiting for anything. Nothing happens when it is
    /// over.
    pub fn answer(&self, ask: AnswerKey, answer: AskAnswer) {
        match &self.0.link {
            Link::Wire {
                queue,
                subscription,
            } => {
                queue.send(PortMessage::Answer {
                    session_id: self.0.session_id.clone(),
                    subscription: *subscription,
                    ask,
                    answer,
                });
            }
            #[cfg(debug_assertions)]
            Link::Direct(direct) => {
                let mut direct = direct.lock_blocking();
                if let Some(line) = direct.receiver.answer(ask, answer) {
                    let line = line.expect("an answer encodes");
                    direct.respond(&line).expect("an answer decodes");
                }
            }
        }
    }

    fn tell(&self, method: &'static str, params: &impl Serialize) {
        self.call(SessionCall::notify(method, params));
    }

    /// Blocks like every call that answers a value: the worker never waits for
    /// the frontend while it performs one.
    fn ask<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &impl Serialize,
    ) -> Result<T, String> {
        let value = self.outcome(|reply| SessionCall::request(method, params, reply))?;
        from_value(value).map_err(|error| error.to_string())
    }

    fn outcome<T>(
        &self,
        call: impl FnOnce(Reply<T>) -> Result<SessionCall, CodecError>,
    ) -> Result<T, String> {
        let (reply, answer) = flume::bounded(1);
        self.call(call(reply));
        answer.recv().unwrap_or_else(|_| Err(WORKER_GONE.into()))
    }

    /// Dropping a call that cannot be made fails its caller.
    fn call(&self, call: Result<SessionCall, CodecError>) {
        let call = match call {
            Ok(call) => call,
            Err(error) => return tracing::error!(%error, "a session call did not encode"),
        };
        match &self.0.link {
            Link::Wire {
                queue,
                subscription,
            } => {
                queue.send(PortMessage::Session {
                    session_id: self.0.session_id.clone(),
                    subscription: *subscription,
                    call,
                });
            }
            #[cfg(debug_assertions)]
            Link::Direct(direct) => {
                let mut direct = direct.lock_blocking();
                direct.call(call).expect("a session call passes the codec");
                direct.drain();
            }
        }
    }

    /// Answers, or closes, once this client has everything that happened in
    /// the session before the call, for results that arrive outside the
    /// stream.
    pub fn sync(&self) -> flume::Receiver<()> {
        let (reply, answer) = flume::bounded(1);
        match &self.0.link {
            Link::Wire { queue, .. } => {
                queue.send(PortMessage::SyncSession {
                    session_id: self.0.session_id.clone(),
                    reply,
                });
            }
            // Every look brings it up to date.
            #[cfg(debug_assertions)]
            Link::Direct(_) => drop(reply),
        }
        answer
    }

    /// Puts a record in its way that it decodes and cannot apply.
    #[cfg(test)]
    pub(super) fn spoil_for_test(&self) {
        let nested = serde_json::json!({ "t": "group", "records": [] });
        let record = serde_json::json!({ "t": "group", "records": [nested] });
        let mut replica = self.0.mirror.replica.lock_unpoisoned();
        replica.receive(JournalMessage::Live(record)).unwrap();
    }

    /// Has {actor} stand in for the root agent's own events.
    #[cfg(debug_assertions)]
    pub fn replace_actor_events_for_test(&self, actor: flume::Receiver<ActorEvent>) {
        if let Link::Direct(direct) = &self.0.link {
            let mut direct = direct.try_lock().expect("nobody waits on the session");
            direct.stream.actor = Some(actor);
        }
    }
}
