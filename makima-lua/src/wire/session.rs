//! One session on both ends of the protocol. The worker's [`SessionStream`]
//! puts journal records, agent events and live tool buffers in one order; the
//! frontend's [`SessionClient`] rebuilds the projection and the events.

#[cfg(debug_assertions)]
mod direct;

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::{or, pending};
#[cfg(test)]
use makima_agent::HistorySnapshot;
use makima_agent::actor::ActorEvent;
use makima_agent::calls::{CallRef, RunningCalls};
use makima_agent::journal::{
    Cursor, Head, JournalMessage, JournalReplica, JournalSubscription, Pace, ReplicaError,
    SessionJournalSnapshot, SubscribeError,
};
use makima_agent::manager::AgentIncarnation;
use makima_agent::memory::release_after_load;
use makima_agent::session::{SessionEvent as PumpEvent, SessionSubscription};
use makima_agent::{
    ActorWorkIdentity, AgentEvent, AgentId, AgentRef, Envelope, ImageSource, SharedBuf,
    SnapshotLine, SubagentInfo,
};
use makima_commands::CommandError;
use makima_domain::LockExt;
#[cfg(test)]
use makima_domain::id::MakimaId;
use makima_protocol::ask::{AnswerKey, Withdrawn};
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::command::{
    CommandNewsParams, CommandRunParams, FrontendAnswer, FrontendParams, STALE_TARGET_CODE,
};
use makima_protocol::config::ConfigState;
use makima_protocol::event::{
    RootNewsParams, SessionEvent, SessionEventParams, Subagent, SubagentEntry,
};
use makima_protocol::hello::ClientId;
use makima_protocol::input::{Admission, AgentLifecycle, InputState, ShellCancel, ShellParams};
#[cfg(test)]
use makima_protocol::input::{ShellNews, ShellNewsParams};
use makima_protocol::method::{
    ANSWERED, ASK_WITHDRAWN, COMMANDS_COMPLETE_UPDATE, COMMANDS_FRONTEND, COMMANDS_NEWS, JOURNAL,
    JOURNAL_REPLAY, JOURNAL_SAVED, JOURNAL_START, LOGIN_NEWS, MODELS_LIST, Method, QUEUE_REMOVE,
    SESSION_ADMITTED, SESSION_CANCELLED, SESSION_CONFIG, SESSION_EVENT, SESSION_HOLD,
    SESSION_INPUT, SESSION_ROOT, SESSION_STATE, SESSION_SYNC, SHELL_CANCEL, SHELL_NEWS, SHELL_RUN,
    TOOL_BUF, TOOL_BUF_RESYNC, notice, read,
};
use makima_protocol::queue::{QueueEntryId, QueueRemoveParams, QueueRemoveResult};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, Request, RequestId, Response, RpcError,
    encode_notification,
};
use makima_protocol::session::{HoldParams, SessionState};
use makima_protocol::subscribe::{
    JournalEvent, JournalSaved, JournalStart, SessionParams, SubscribeResult,
};
use makima_protocol::tool::{ToolBufResync, ToolBufUpdate, ToolPart};
#[cfg(test)]
use makima_storage::sessions::next_epoch;
use serde_json::value::RawValue;
use serde_json::{Value, from_value, json};
use smol::Timer;

use super::asking::{Asking, SessionCalls, Telling};
use super::asks::{AskAnswer, AskNews, AskOutlet, AskSource, Asks, Effect, SessionAsks, asked};
use super::call::{BodySink, HostRequest};
use super::config::ShownConfig;
#[cfg(test)]
use super::convert::event::actor_event;
use super::convert::event::{live_tool_buf, root_news, wire_event, wire_subagent, wire_work};
use super::convert::input::{agent_input, wire_content, wire_incarnation};
use super::convert::model::model_listing;
use super::convert::wire_lines;
#[cfg(test)]
use super::event_reader::EventReader;
use super::input::{Answer, InputWoken, SessionInput, Shared};
use super::passed::{Passed, ids_after};
use super::patience::{PATIENCE, Unanswered, wait};
use super::port::{CallQueue, PortMessage};
use super::session_call::{
    CommandEvent, DroppedPrompt, LostCalls, OpenCalls, Outgoing, Prompt, Reply, SessionCall,
    Settled,
};
use super::shown::advance;
use super::state_reader::StateNews;
use super::{encode_error, encode_result};
use crate::WARM_TOOL_CAP;
use crate::orchestration::ModelListing;
use crate::session_commands::SeatNews;
use crate::tool_calls::SessionSource;

/// What waited in a queue, and is the user's again.
#[derive(Debug, PartialEq)]
pub struct Removed {
    pub text: String,
    pub images: Vec<ImageSource>,
}

impl Removed {
    pub(super) fn from_wire(removed: QueueRemoveResult) -> Option<Self> {
        let QueueRemoveResult { removed, images } = removed;
        let text = removed?.label().into_owned();
        let images = agent_input(images, None).map(|input| input.images);
        Some(Self {
            text,
            images: images.unwrap_or_default(),
        })
    }
}

/// Changes of a tool buffer within one interval travel as one diff.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
/// Why there is no answer from a worker that is gone. It may have done what it was
/// asked for.
pub const WORKER_GONE: &str = "the session worker is gone";
/// What becomes of whatever the worker had not answered by then.
const CONNECTION_LOST: &str =
    "the connection to the session worker was lost, so this may have happened or not";
/// The `t` of the record that keeps what the user typed so far.
const DRAFT_RECORD: &str = "draft";

/// The call a buffer belongs to. A fork shares its call ids with the original.
pub(super) type BufKey = (Option<AgentId>, String);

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
    shared: Shared,
    /// The client holds the tools back from the start.
    held: bool,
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
        shared: Shared,
        held: bool,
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
            shared,
            held,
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
    /// Taken from `actor`, and not sent yet.
    undelivered: VecDeque<ActorEvent>,
    /// The root agent finished an answer and did not begin the next one.
    is_between_answers: bool,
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
        pace: &impl Pace,
        mut send: impl FnMut(String),
    ) -> Result<(Self, SubscribeResult), SubscribeError> {
        let FollowedSources {
            source,
            actor,
            asks,
            shared,
            held,
        } = sources;
        let SessionSource {
            root,
            events,
            services,
        } = source;
        let (journal, result) = replay(&session_id, &root, cursor, pace, &mut send).await?;
        let mut input = SessionInput::new(session_id.clone(), root.clone(), services, shared);
        input.hold(held);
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
            events: Some(events.join()),
            held: None,
            actor,
            undelivered: VecDeque::new(),
            is_between_answers: false,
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
            } else if let Some(event) = self.next_undelivered() {
                self.push_root(event)?;
            } else if let Some(Some((key, generation))) = self.bufs.changed.next().now_or_never() {
                self.push_buffer(&key, generation)?;
            } else if let Some(answer) = self.input.try_answer() {
                self.push_answer(answer?)?;
            } else if let Some(news) = self.input.try_command() {
                self.push_command(news)?;
            } else if let Some(news) = self.input.try_news() {
                self.input.push_news(news, &mut self.ready)?;
            } else {
                self.input.notify_tools();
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
                // What the agent did before it comes first.
                Woken::Actor(Some(event)) => self.undelivered.push_back(event),
                Woken::Actor(None) => self.actor = None,
                Woken::Buffer(key, generation) => self.push_buffer(&key, generation)?,
                Woken::Ask(effect) => self.push_ask(effect)?,
                Woken::Input(InputWoken::Marked(marks)) => {
                    self.with_input(|input, told| input.push_marked(marks, told))?;
                }
                // Every look for changes starts the run it asks for, and sends
                // the state.
                Woken::Input(InputWoken::Mailbox | InputWoken::State) => {}
                Woken::Input(InputWoken::Answered(answer)) => self.push_answer(answer?)?,
                Woken::Input(InputWoken::Command(news)) => self.push_command(news)?,
                Woken::Input(InputWoken::News(news)) => {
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
                SESSION_SYNC => self.push_answer(encode_result(request.id, &())?.into()),
                JOURNAL_REPLAY => self.replay_journal(request.id).await,
                _ => self.with_input(|input, told| input.request(request, told)),
            },
            Message::Notification(notification) => {
                let told = match notification.method.as_str() {
                    TOOL_BUF_RESYNC => read::<TOOL_BUF_RESYNC>(notification.params)
                        .and_then(|resync| self.resync(resync)),
                    _ => self.with_input(|input, told| input.notify(notification, told)),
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
        let replayed = replay(session_id, root, None, &(), &mut |line| {
            ready.push_back(line);
        })
        .await;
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

    /// Sends {answer} once everything that happened so far was sent. A turn that
    /// waits for it starts then, so all that the turn does comes later.
    fn push_answer(&mut self, answer: Answer) -> Result<(), CodecError> {
        self.catch_up()?;
        let Answer { line, turn } = answer;
        self.ready.push_back(line);
        drop(turn);
        Ok(())
    }

    fn catch_up(&mut self) -> Result<(), CodecError> {
        while let Some(envelope) = self.next_envelope() {
            self.push_envelope(envelope)?;
        }
        while let Some(effect) = self.asks.try_next() {
            self.push_ask(effect)?;
        }
        self.push_changes()
    }

    /// What a command starts reports later, because it starts only now.
    fn push_command(&mut self, news: SeatNews) -> Result<(), CodecError> {
        self.catch_up()?;
        let (request, reply) = match news {
            SeatNews::Ask(request, reply) => (request, reply),
            news => return self.with_input(|input, told| input.push_command(news, told)),
        };
        let params = FrontendParams {
            session_id: self.session_id.clone(),
            request,
        };
        let request = Request::new(self.asks.expect(reply), COMMANDS_FRONTEND, &params)?;
        self.ready.push_back(Message::Request(request).encode()?);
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
        self.with_input(SessionInput::push_changes)
    }

    /// Sends what {tell} says after the records that it may speak of. They are
    /// read last: a state that is there has its records in the journal.
    fn with_input(
        &mut self,
        tell: impl FnOnce(&mut SessionInput, &mut VecDeque<String>) -> Result<(), CodecError>,
    ) -> Result<(), CodecError> {
        let mut told = VecDeque::new();
        let result = tell(&mut self.input, &mut told);
        self.push_records()?;
        self.ready.append(&mut told);
        result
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

    fn next_undelivered(&mut self) -> Option<ActorEvent> {
        let known = self.undelivered.pop_front();
        known.or_else(|| self.actor.as_ref()?.try_recv().ok())
    }

    /// Sends the results of children that the root agent read before it began to write. They come on
    /// a channel of their own, and would be in the middle of its answer or behind it.
    fn push_deliveries(&mut self) -> Result<(), CodecError> {
        let news = self.actor.iter().flat_map(flume::Receiver::try_iter);
        self.undelivered.extend(news);
        for event in mem::take(&mut self.undelivered) {
            match event {
                ActorEvent::Delivery(_) => self.push_root(event)?,
                event => self.undelivered.push_back(event),
            }
        }
        Ok(())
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
        if envelope.subagent.is_none() {
            if matches!(envelope.event, AgentEvent::TurnComplete(_)) {
                self.is_between_answers = true;
            } else if is_delta(&envelope.event) && mem::take(&mut self.is_between_answers) {
                self.push_deliveries()?;
            }
        }
        self.push_changes()?;
        let Envelope {
            event,
            subagent,
            identity,
        } = envelope;
        let agent = subagent.as_ref().map(|subagent| subagent.agent_id);
        let event = match event {
            AgentEvent::LiveToolBuf { call, body } => {
                let buffer = self.bufs.follow(agent, &call, body);
                live_tool_buf(call, buffer)
            }
            event => {
                if let AgentEvent::ToolDone(done) = &event {
                    self.flush_buffer(&(agent, done.call.id.clone()))?;
                }
                self.bufs.calls.observe(agent, &event);
                let Some(event) = wire_event(event)? else {
                    return Ok(());
                };
                event
            }
        };
        let subagent = subagent.map(|subagent| self.subagent_entry(subagent));
        self.ready
            .push_back(notice::<SESSION_EVENT>(&SessionEventParams {
                session_id: self.session_id.clone(),
                event,
                work: identity.map(wire_work),
                subagent,
            })?);
        Ok(())
    }

    fn push_root(&mut self, event: ActorEvent) -> Result<(), CodecError> {
        if let ActorEvent::Idle {
            settled: Some(settled),
            ..
        } = event
        {
            return self.push_settled(settled);
        }
        if let Some(news) = root_news(event)? {
            self.push_changes()?;
            self.ready
                .push_back(notice::<SESSION_ROOT>(&RootNewsParams {
                    session_id: self.session_id.clone(),
                    news,
                })?);
        }
        Ok(())
    }

    /// The queue settles after everything that led to it, and not while a run
    /// that started since goes on, such as one for the mailbox. That settles
    /// in its turn. The root is looked at first: when such a run is over
    /// already, its events go before this too.
    fn push_settled(&mut self, settled: ActorWorkIdentity) -> Result<(), CodecError> {
        self.push_changes()?;
        if !self.input.root_is_free() {
            return Ok(());
        }
        while let Some(envelope) = self.next_envelope() {
            self.push_envelope(envelope)?;
        }
        if !self.input.root_is_free() {
            return Ok(());
        }
        self.ready
            .push_back(notice::<SESSION_EVENT>(&SessionEventParams {
                session_id: self.session_id.clone(),
                event: SessionEvent::QueueSettled,
                work: Some(wire_work(settled)),
                subagent: None,
            })?);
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
        self.ready.push_back(notice::<TOOL_BUF>(&ToolBufUpdate {
            session_id: self.session_id.clone(),
            id,
            agent,
            part: ToolPart::Body,
            update,
        })?);
        Ok(())
    }
}

async fn replay(
    session_id: &str,
    root: &AgentRef,
    cursor: Option<Cursor>,
    pace: &impl Pace,
    send: &mut impl FnMut(String),
) -> Result<(JournalSubscription, SubscribeResult), SubscribeError> {
    let mut head = Head::default();
    let journal = root
        .manager()
        .journal()
        .subscribe(cursor, pace, |message| match message {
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
pub(super) fn encode_journal(
    session_id: &str,
    message: JournalMessage,
) -> Result<Option<String>, CodecError> {
    let session_id = session_id.to_owned();
    Ok(Some(match message {
        JournalMessage::Start { after_ord } => notice::<JOURNAL_START>(&JournalStart {
            session_id,
            after_ord,
        })?,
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
        JournalMessage::Saved { ord, later } => notice::<JOURNAL_SAVED>(&JournalSaved {
            session_id,
            ord,
            later,
        })?,
        JournalMessage::CaughtUp(_) => return Ok(None),
    }))
}

/// The buffers of running calls, and of the last finished ones, which the
/// plugin host keeps warm for clicks. Both ends keep the same ones.
pub(super) struct CallBufs<T> {
    bufs: HashMap<BufKey, CallBuf<T>>,
    warm: VecDeque<BufKey>,
}

struct CallBuf<T> {
    buf: T,
    /// The outermost call around it.
    root: String,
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
    pub(super) fn get(&mut self, key: &BufKey) -> Option<&mut T> {
        self.bufs.get_mut(key).map(|call| &mut call.buf)
    }

    pub(super) fn follow(&mut self, agent: Option<AgentId>, call: &CallRef, buf: T) {
        let key = (agent, call.id.clone());
        self.warm.retain(|warm| *warm != key);
        let moved = self
            .bufs
            .values()
            .any(|other| other.moved && other.root == call.root);
        let root = call.root.clone();
        self.bufs.insert(key, CallBuf { buf, root, moved });
    }

    pub(super) fn observe(&mut self, agent: Option<AgentId>, event: &AgentEvent) {
        match event {
            AgentEvent::ToolDone(done) => self.finish((agent, done.call.id.clone())),
            // What the tool drew and still draws is not for anybody any more.
            AgentEvent::ToolBodyCleared { call } => {
                let key = (agent, call.id.clone());
                self.bufs.remove(&key);
                self.warm.retain(|warm| *warm != key);
            }
            AgentEvent::ToolMoved { call, .. } => {
                for buf in self.bufs.values_mut() {
                    buf.moved |= buf.root == call.root;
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
    /// The lines that `shown` is of. Other clients follow the same buffer.
    seen: Weak<Vec<SnapshotLine>>,
    /// Tells it apart from an earlier buffer of the same call.
    generation: u64,
}

impl ToolBuf {
    fn take_change(&mut self) -> Option<BufferUpdate> {
        let lines = self.buf.read_since(&self.seen)?;
        self.seen = Arc::downgrade(&lines);
        advance(&mut self.shown, &lines).map(BufferUpdate::Diff)
    }
}

impl ToolBufs {
    fn follow(
        &mut self,
        agent: Option<AgentId>,
        call: &CallRef,
        buf: Arc<SharedBuf>,
    ) -> BufferSnapshot {
        let lines = buf.read();
        let shown = BufferSnapshot {
            version: 0,
            lines: wire_lines(&[], &lines),
        };
        self.last_generation += 1;
        self.calls.follow(
            agent,
            call,
            ToolBuf {
                buf,
                shown: shown.clone(),
                seen: Arc::downgrade(&lines),
                generation: self.last_generation,
            },
        );
        self.watch(&(agent, call.id.clone()), Instant::now());
        shown
    }

    fn watch(&mut self, key: &BufKey, from: Instant) {
        let Some(ToolBuf {
            buf,
            seen,
            generation,
            ..
        }) = self.calls.get(key)
        else {
            return;
        };
        let (key, generation) = (key.clone(), *generation);
        // Weak, so a buffer nobody follows any more is let go of.
        let (buf, seen) = (Arc::downgrade(buf), Weak::clone(seen));
        self.changed.push(Box::pin(async move {
            if from > Instant::now() {
                Timer::at(from).await;
            }
            loop {
                let Some(live) = buf.upgrade() else {
                    return (key, generation);
                };
                let changed = live.changed();
                if live.read_since(&seen).is_some() {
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
    configs: Mutex<HashMap<AgentId, Arc<ShownConfig>>>,
    state: Mutex<Arc<SessionState>>,
    models: Mutex<Option<Arc<ModelListing>>>,
    /// A replay that mends the replica is on its way.
    mending: AtomicBool,
    /// A line is told, and not handed on yet.
    #[cfg(debug_assertions)]
    in_hand: AtomicBool,
    /// The size of the records that were replayed since the memory which that
    /// took was given back.
    loaded_bytes: AtomicUsize,
}

impl Mirror {
    /// The history of {agent}, or of the root without one, up to {last}. The
    /// journal keeps what follows until something is saved in its place.
    #[cfg(test)]
    fn rewound(&self, agent: Option<AgentId>, last: Option<MakimaId>) -> HistorySnapshot {
        let projection = match self.replica.lock_unpoisoned().projection() {
            Ok(projection) => projection,
            Err(error) => {
                tracing::error!(%error, "a rewound history is not shown");
                return HistorySnapshot::default();
            }
        };
        let agent = agent.or_else(|| projection.root_agent_id());
        let mut history = agent
            .and_then(|agent| projection.histories.get(&agent))
            .cloned()
            .unwrap_or_default();
        let kept = last.map_or(0, |last| {
            let end = history.ids.iter().rposition(|id| *id == last);
            end.map_or(history.ids.len(), |end| end + 1)
        });
        if kept < history.ids.len() {
            history.epoch = next_epoch();
            Arc::make_mut(&mut history.messages).truncate(kept);
            Arc::make_mut(&mut history.ids).truncate(kept);
        }
        history
    }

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
    Command(CommandEvent),
    Dropped(DroppedPrompt),
    /// What the root agent did besides.
    Root(Box<ActorEvent>),
    /// The connection was lost and is back. The projection is complete, but
    /// events in between were missed, so what was drawn from them is void.
    Resumed(Box<RunningCalls>),
}

/// Rebuilds one session from the lines about it.
pub(super) struct SessionReceiver {
    session_id: String,
    mirror: Arc<Mirror>,
    calls: OpenCalls,
    /// The requests that this client did not answer yet.
    asks: HashMap<AnswerKey, RequestId>,
    events: flume::Sender<SessionNews>,
    #[cfg(test)]
    shell: flume::Sender<ShellNewsParams>,
    lines: flume::Sender<Passed>,
    /// Goes behind the line that it comes from.
    told: Option<Passed>,
    changed: flume::Sender<()>,
    #[cfg(test)]
    reader: EventReader,
    #[cfg(test)]
    running: RunningCalls,
    #[cfg(test)]
    resync: Option<Telling>,
    /// The worker's stream for this subscription began. What comes earlier is
    /// of the one before.
    started: bool,
    /// The answers since the session last went on. One that was on its way
    /// when the connection was lost is given again.
    given: HashMap<AnswerKey, AskAnswer>,
    /// Set from a lost connection until the session goes on.
    parted: Option<Parted>,
}

/// What the client had when it lost the worker, and did not get again yet.
#[derive(Default)]
struct Parted {
    asks: HashSet<AnswerKey>,
    /// Given already, for when the worker asks again.
    answers: HashMap<AnswerKey, AskAnswer>,
    inputs: HashSet<AgentId>,
    configs: HashSet<AgentId>,
}

impl SessionReceiver {
    pub(super) fn mirror(&self) -> Arc<Mirror> {
        Arc::clone(&self.mirror)
    }

    /// Whether this client keeps the session's tools from going on.
    pub(super) fn is_held(&self) -> bool {
        self.calls.held
    }

    pub(super) fn cursor(&self) -> Option<Cursor> {
        self.mirror.replica.lock_unpoisoned().cursor()
    }

    /// Before a line, and once it was handed on.
    #[cfg(debug_assertions)]
    pub(super) fn holds(&self, is_in_hand: bool) {
        self.mirror.in_hand.store(is_in_hand, Ordering::Release);
    }

    /// Hands {line} on as it is, once all that it tells is in the mirror.
    pub(super) fn pass(&mut self, line: &str) {
        if self.started {
            let _ = self.lines.send(Passed::Line(line.to_owned()));
        }
        if let Some(event) = self.told.take() {
            self.hand(event);
        }
    }

    // TODO: the mirror goes with the typed calls, and with it that everything is there twice.
    fn tell_state(&self, news: StateNews) {
        let _ = self.lines.send(Passed::State(Box::new(news)));
    }

    fn hand(&mut self, passed: Passed) {
        #[cfg(test)]
        self.read(&passed);
        let _ = self.lines.send(passed);
    }

    /// The replay that the last lines were of is complete.
    pub(super) fn caught_up(&self, result: SubscribeResult) -> Result<(), ReplicaError> {
        self.tell_state(StateNews::CaughtUp(result));
        let caught_up = self.mirror.caught_up(result);
        let _ = self.lines.send(Passed::CaughtUp);
        caught_up
    }

    /// Before anything comes over the connection with the number {link}.
    pub(super) fn reconnected(&self, link: u64) {
        let _ = self.lines.send(Passed::Back(link));
    }

    /// Fails what the worker was to answer. What it asked stays, because it
    /// asks again.
    pub(super) fn disconnected(&mut self) {
        let _ = self.lines.send(Passed::Lost);
        let LostCalls { commands, shells } = self.calls.lose();
        for _ in 0..commands {
            self.command(CommandEvent::Ran(Err(CONNECTION_LOST.into())));
        }
        #[cfg(not(test))]
        drop(shells);
        #[cfg(test)]
        for id in shells {
            let _ = self.shell.send(ShellNewsParams {
                session_id: self.session_id.clone(),
                id,
                news: ShellNews::Done {
                    output: CONNECTION_LOST.into(),
                    is_error: true,
                },
            });
        }
        self.mirror.mending.store(false, Ordering::Release);
        #[cfg(test)]
        {
            self.running = RunningCalls::default();
        }
        let parted = self.parted.get_or_insert_default();
        parted.asks.extend(self.asks.drain().map(|(ask, _)| ask));
        parted.asks.extend(self.given.keys());
        parted.answers.extend(self.given.drain());
        parted
            .inputs
            .extend(self.mirror.inputs.lock_unpoisoned().keys());
        parted
            .configs
            .extend(self.mirror.configs.lock_unpoisoned().keys());
    }

    /// The answer to an ask that came again after the user answered it.
    pub(super) fn early_answer(&mut self) -> Option<Result<String, CodecError>> {
        let answers = &mut self.parted.as_mut()?.answers;
        let ask = *answers.keys().find(|ask| self.asks.contains_key(ask))?;
        let answer = answers.remove(&ask)?;
        self.answer(ask, answer)
    }

    /// The worker sent all it has of the session again.
    pub(super) fn resumed(&mut self) {
        let Some(Parted {
            asks,
            answers,
            inputs,
            configs,
        }) = self.parted.take()
        else {
            return;
        };
        self.mirror
            .inputs
            .lock_unpoisoned()
            .retain(|agent, _| !inputs.contains(agent));
        self.mirror
            .configs
            .lock_unpoisoned()
            .retain(|agent, _| !configs.contains(agent));
        for ask in asks.into_iter().filter(|ask| !answers.contains_key(ask)) {
            self.tell(AskNews::Withdrawn(ask));
        }
        self.hand(Passed::Resumed);
        self.wake();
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
            Some(Settled::Replay(Ok(result))) => {
                self.caught_up(result).map_err(|error| error.to_string())
            }
            Some(Settled::Replay(Err(error))) => {
                self.mirror.mending.store(false, Ordering::Release);
                Err(error.message)
            }
            Some(Settled::Command(ran)) => {
                self.command(CommandEvent::Ran(ran));
                return;
            }
            Some(Settled::Dropped(prompt)) => {
                let _ = self.events.send(SessionNews::Dropped(prompt));
                return;
            }
            None => return,
        };
        if let Err(error) = mended {
            tracing::error!(%error, "the session projection stays behind");
        }
        self.wake();
    }

    fn command(&self, event: CommandEvent) {
        let _ = self.events.send(SessionNews::Command(event));
    }

    /// Wakes the frontend for a change that no event tells of. Several count
    /// as one.
    fn wake(&self) {
        let _ = self.changed.try_send(());
    }

    /// Answers what to ask for when the record does not fit.
    fn journal(&self, message: JournalMessage<Value, Value>) -> Option<SessionCall> {
        self.tell_state(StateNews::Journal(message.clone()));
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
        self.journal(JournalMessage::Saved {
            ord: saved.ord,
            later: saved.later,
        })
    }

    fn input(&mut self, state: InputState) {
        self.tell_state(StateNews::Input(state.clone()));
        if let Some(parted) = &mut self.parted {
            parted.inputs.remove(&state.agent);
        }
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

    fn config(&mut self, state: ConfigState) {
        self.tell_state(StateNews::Config(state.clone()));
        let ConfigState {
            session_id: _,
            agent,
            config,
        } = state;
        if let Some(parted) = &mut self.parted {
            parted.configs.remove(&agent);
        }
        let mut configs = self.mirror.configs.lock_unpoisoned();
        match config {
            Some(config) => configs.insert(agent, Arc::new(config.into())),
            None => configs.remove(&agent),
        };
        drop(configs);
        self.wake();
    }

    fn state(&self, state: SessionState) {
        self.tell_state(StateNews::Session(state.clone()));
        *self.mirror.state.lock_unpoisoned() = Arc::new(state);
        self.wake();
    }

    pub(super) fn asked(&mut self, request: Request) -> Result<(), RpcError> {
        // The new stream asks again.
        if !self.started {
            return Ok(());
        }
        let Request {
            id, method, params, ..
        } = request;
        let invalid = |error: String| RpcError::new(INVALID_PARAMS, error);
        if method == COMMANDS_FRONTEND {
            let FrontendParams {
                session_id: _,
                request,
            } = read::<COMMANDS_FRONTEND>(params).map_err(|error| invalid(error.to_string()))?;
            self.hand(Passed::Command(CommandEvent::Frontend(id, request)));
            return Ok(());
        }
        let ask = asked(&method, params).map_err(|error| invalid(error.to_string()))?;
        self.asks.insert(ask.key, id);
        let parted = self.parted.as_mut();
        if !parted.is_some_and(|parted| parted.asks.remove(&ask.key)) {
            self.tell(AskNews::Asked(Box::new(ask)));
        }
        Ok(())
    }

    /// `None` when the ask is over.
    pub(super) fn answer(
        &mut self,
        ask: AnswerKey,
        answer: AskAnswer,
    ) -> Option<Result<String, CodecError>> {
        if let Some(id) = self.asks.remove(&ask) {
            self.given.insert(ask, answer.clone());
            return Some(answer.encode(id));
        }
        if let Some(parted) = &mut self.parted
            && parted.asks.contains(&ask)
        {
            parted.answers.insert(ask, answer);
        }
        None
    }

    // TODO: this and the asks go with the typed calls, which only tests make now.
    #[cfg_attr(not(test), expect(clippy::unused_self, reason = "only tests listen"))]
    fn tell(&self, #[cfg_attr(not(test), expect(unused))] news: AskNews) {
        #[cfg(test)]
        let _ = self.events.send(SessionNews::Ask(news));
    }

    #[cfg(test)]
    fn root(&self, params: RootNewsParams) -> Result<(), CodecError> {
        let event = Box::new(actor_event(params.news)?);
        let _ = self.events.send(SessionNews::Root(event));
        Ok(())
    }

    /// Has the tests of this crate hear what a client reads out of the lines.
    #[cfg(test)]
    fn read(&mut self, passed: &Passed) {
        match passed {
            Passed::Event(params) => {
                let mirror = &self.mirror;
                let rewound = |agent, last| mirror.rewound(agent, last);
                let envelope = self.reader.read_with((**params).clone(), rewound);
                if let Some(envelope) = envelope.unwrap() {
                    let agent = envelope.subagent.as_ref().map(|it| it.agent_id);
                    self.running.observe(agent, &envelope.event);
                    let _ = self.events.send(SessionNews::Agent(Box::new(envelope)));
                }
            }
            Passed::Buffer(update) => {
                self.resync = self.reader.draw((**update).clone());
            }
            Passed::Command(event) => {
                let _ = self.events.send(SessionNews::Command(event.clone()));
            }
            Passed::Resumed => {
                let running = Box::new(self.running.clone());
                let _ = self.events.send(SessionNews::Resumed(running));
            }
            _ => {}
        }
    }

    /// Handles {method} if it is about a session, and answers what the client
    /// has to call in turn.
    pub(super) fn on_notification(
        &mut self,
        method: &str,
        params: Value,
        bytes: usize,
    ) -> Result<Option<SessionCall>, CodecError> {
        self.started |= method == JOURNAL_START;
        if !self.started {
            return Ok(None);
        }
        match method {
            JOURNAL_START => return Ok(self.start(read::<JOURNAL_START>(params)?)),
            JOURNAL => {
                let event = read::<JOURNAL>(params)?;
                if !event.live {
                    let loaded = &self.mirror.loaded_bytes;
                    loaded.fetch_add(bytes, Ordering::Relaxed);
                }
                return Ok(self.record(event));
            }
            JOURNAL_SAVED => return Ok(self.saved(&read::<JOURNAL_SAVED>(params)?)),
            SESSION_EVENT => {
                let params = read::<SESSION_EVENT>(params)?;
                self.told = Some(Passed::Event(Box::new(params)));
            }
            #[cfg(test)]
            SESSION_ROOT => self.root(read::<SESSION_ROOT>(params)?)?,
            // Nobody follows what the main agent did besides.
            #[cfg(not(test))]
            SESSION_ROOT => {}
            TOOL_BUF => {
                self.hand(Passed::Buffer(Box::new(read::<TOOL_BUF>(params)?)));
                #[cfg(test)]
                return Ok(self.resync.take().map(SessionCall::tell));
            }
            SESSION_INPUT => self.input(read::<SESSION_INPUT>(params)?),
            SESSION_CONFIG => self.config(read::<SESSION_CONFIG>(params)?),
            SESSION_STATE => self.state(read::<SESSION_STATE>(params)?),
            MODELS_LIST => {
                let models = Arc::new(model_listing(read::<MODELS_LIST>(params)?));
                self.tell_state(StateNews::Models(Arc::clone(&models)));
                *self.mirror.models.lock_unpoisoned() = Some(models);
                self.wake();
            }
            SESSION_ADMITTED => self.calls.admitted(read::<SESSION_ADMITTED>(params)?),
            SESSION_CANCELLED => {
                for dropped in self.calls.cancelled(read::<SESSION_CANCELLED>(params)?) {
                    let _ = self.events.send(SessionNews::Dropped(dropped));
                }
            }
            SHELL_NEWS => {
                let news = read::<SHELL_NEWS>(params)?;
                self.calls.shell(&news);
                #[cfg(test)]
                let _ = self.shell.send(news);
            }
            COMMANDS_NEWS => {
                let CommandNewsParams {
                    session_id: _,
                    news,
                } = read::<COMMANDS_NEWS>(params)?;
                self.hand(Passed::Command(CommandEvent::News(news)));
            }
            LOGIN_NEWS => {
                let news = read::<LOGIN_NEWS>(params)?;
                let _ = self.lines.send(Passed::Login(news));
            }
            COMMANDS_COMPLETE_UPDATE => {
                let update = read::<COMMANDS_COMPLETE_UPDATE>(params)?;
                let _ = self.lines.send(Passed::Completed(update));
            }
            ANSWERED => {
                // Told to those whose answer did not count, also when they gave one.
                let answered = read::<ANSWERED>(params)?;
                let was_late = self.given.remove(&answered.ask).is_some();
                if self.asks.remove(&answered.ask).is_some() || was_late {
                    self.tell(AskNews::Answered(answered));
                }
            }
            ASK_WITHDRAWN => {
                let Withdrawn { session_id: _, ask } = read::<ASK_WITHDRAWN>(params)?;
                if self.asks.remove(&ask).is_some() {
                    self.tell(AskNews::Withdrawn(ask));
                }
            }
            _ => tracing::warn!(%method, "unknown session notification"),
        }
        Ok(None)
    }
}

/// ACP's own methods spell it their way.
pub(super) fn named_session(params: &Value) -> Option<&str> {
    params
        .get("session_id")
        .or_else(|| params.get("sessionId"))?
        .as_str()
}

/// A frontend's end of one session. Clones share it, and the last one to go
/// ends the subscription.
#[derive(Clone)]
pub struct SessionClient(Arc<ClientEnd>);

struct ClientEnd {
    link: Box<dyn Link>,
    session_id: String,
    mirror: Arc<Mirror>,
    inbound: Inbound,
}

/// What a client hands out one by one.
struct Inbound {
    events: flume::Receiver<SessionNews>,
    /// Weak, so that the lines still end with the worker.
    bodies: flume::WeakSender<Passed>,
    #[cfg(test)]
    shell: flume::Receiver<ShellNewsParams>,
    lines: flume::Receiver<Passed>,
    changed: flume::Receiver<()>,
}

/// The way to the session's worker. Tests have one without a worker, see
/// [`direct`].
trait Link: Send + Sync {
    fn call(&self, call: SessionCall);
    fn answer(&self, ask: AnswerKey, answer: AskAnswer);
    /// Sends an encoded response.
    fn respond(&self, line: String);
    /// Sends a line as it is, unless the connection {link} is over.
    fn write(&self, line: String, link: u64);
    /// Those of the requests in lines that are written come after it.
    fn last_id(&self) -> i64;
    /// {done} hears once this client has everything that happened before.
    fn sync(&self, done: flume::Sender<()>);

    /// Lets the worker's end go on, when that is on the calling thread too.
    fn drive(&self) {}

    /// As [`Self::drive`], for as long as somebody waits for the future.
    fn drive_on(&self) -> BoxFuture<'_, ()> {
        Box::pin(pending())
    }

    /// As [`Self::drive`], until {is_settled}.
    fn settle(&self, _is_settled: &dyn Fn() -> bool) {}

    #[cfg(debug_assertions)]
    fn replace_actor_events(&self, _: flume::Receiver<ActorEvent>) {}
}

/// Dropping it ends the subscription.
struct WireLink {
    queue: Arc<CallQueue>,
    session_id: String,
    /// A later subscription to the same session is not ours to end.
    subscription: u64,
}

impl Link for WireLink {
    fn call(&self, call: SessionCall) {
        self.queue.send(PortMessage::Session {
            session_id: self.session_id.clone(),
            subscription: self.subscription,
            call,
        });
    }

    fn answer(&self, ask: AnswerKey, answer: AskAnswer) {
        self.queue.send(PortMessage::Answer {
            session_id: self.session_id.clone(),
            subscription: self.subscription,
            ask,
            answer,
        });
    }

    fn respond(&self, line: String) {
        self.queue.send(PortMessage::Respond(line));
    }

    fn write(&self, line: String, link: u64) {
        self.queue.send(PortMessage::Write {
            session_id: self.session_id.clone(),
            subscription: self.subscription,
            link,
            line,
        });
    }

    fn last_id(&self) -> i64 {
        ids_after(self.subscription)
    }

    fn sync(&self, done: flume::Sender<()>) {
        let session_id = self.session_id.clone();
        match HostRequest::sync::<SESSION_SYNC>(&SessionParams { session_id }, done) {
            Ok(request) => {
                self.queue.send(PortMessage::Request(request));
            }
            Err(error) => tracing::error!(%error, "a sync did not encode"),
        }
    }
}

impl Drop for WireLink {
    fn drop(&mut self) {
        self.queue.send(PortMessage::Unsubscribe {
            session_id: self.session_id.clone(),
            subscription: self.subscription,
        });
    }
}

/// What a port needs to connect a session: the client, and both ends of what
/// feeds it.
pub(super) struct Subscribing {
    pub(super) session_id: String,
    pub(super) subscription: u64,
    pub(super) receiver: SessionReceiver,
    pub(super) reply: Reply<()>,
}

fn ends(session_id: String) -> (SessionReceiver, Inbound) {
    let (event_tx, events) = flume::unbounded();
    #[cfg(test)]
    let (shell_tx, shell) = flume::unbounded();
    let (lines_tx, lines) = flume::unbounded();
    let (changed_tx, changed) = flume::bounded(1);
    let receiver = SessionReceiver {
        session_id,
        mirror: Arc::default(),
        calls: OpenCalls::default(),
        asks: HashMap::new(),
        events: event_tx,
        #[cfg(test)]
        shell: shell_tx,
        lines: lines_tx,
        changed: changed_tx,
        told: None,
        #[cfg(test)]
        reader: EventReader::default(),
        #[cfg(test)]
        running: RunningCalls::default(),
        #[cfg(test)]
        resync: None,
        started: false,
        given: HashMap::new(),
        parted: None,
    };
    let inbound = Inbound {
        events,
        bodies: receiver.lines.downgrade(),
        #[cfg(test)]
        shell,
        lines,
        changed,
    };
    (receiver, inbound)
}

impl SessionClient {
    pub(super) async fn over_wire(
        queue: Arc<CallQueue>,
        session_id: String,
        subscription: u64,
    ) -> Result<Self, String> {
        let (receiver, inbound) = ends(session_id.clone());
        let (reply, answer) = flume::bounded(1);
        let client = Self(Arc::new(ClientEnd {
            link: Box::new(WireLink {
                queue: Arc::clone(&queue),
                session_id: session_id.clone(),
                subscription,
            }),
            session_id: session_id.clone(),
            mirror: receiver.mirror(),
            inbound,
        }));
        queue.send(PortMessage::Subscribe(Box::new(Subscribing {
            session_id,
            subscription,
            receiver,
            reply,
        })));
        answer
            .recv_async()
            .await
            .unwrap_or_else(|_| Err(WORKER_GONE.into()))?;
        Ok(client)
    }

    fn drive(&self) {
        self.0.link.drive();
    }

    async fn drive_on(&self) {
        self.0.link.drive_on().await;
    }

    /// Brings {shown} up to date and tells whether it changed. Every record
    /// installed before the last event this client handed out is in it.
    pub fn refresh(&self, shown: &mut Arc<SessionJournalSnapshot>) -> bool {
        self.drive();
        let refreshed = self.0.mirror.replica.lock_unpoisoned().refresh(shown);
        refreshed.unwrap_or_else(|error| {
            tracing::error!(%error, "the session projection is behind");
            self.mend();
            true
        })
    }

    /// Asks for the journal from its beginning, if nobody did already: a record of it does not fit.
    pub fn mend(&self) {
        if let Some(call) = self.0.mirror.mend(&self.0.session_id) {
            self.call(Ok(call));
        }
    }

    /// Once what was loaded is drawn. Tells whether it was enough for that.
    pub fn release_load_memory(&self) -> bool {
        let loaded = &self.0.mirror.loaded_bytes;
        release_after_load(loaded.swap(0, Ordering::Relaxed))
    }

    pub fn projection(&self) -> Result<Arc<SessionJournalSnapshot>, ReplicaError> {
        self.drive();
        self.0.mirror.replica.lock_unpoisoned().projection()
    }

    /// Whether both the events and the lines tell the same by now, as nothing of either is left.
    #[cfg(debug_assertions)]
    pub fn is_even(&self) -> bool {
        self.drive();
        let inbound = &self.0.inbound;
        !self.0.mirror.in_hand.load(Ordering::Acquire)
            && inbound.lines.is_empty()
            && inbound.events.is_empty()
    }

    /// Whether every event so far was handed out.
    pub fn is_empty(&self) -> bool {
        self.drive();
        self.0.inbound.events.is_empty()
    }

    /// Whether everything that the worker said so far was handed out.
    pub fn is_quiet(&self) -> bool {
        self.is_empty() && self.0.inbound.lines.is_empty()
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

    #[cfg(test)]
    pub fn try_next_shell(&self) -> Option<ShellNewsParams> {
        self.drive();
        self.0.inbound.shell.try_recv().ok()
    }

    #[cfg(test)]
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

    /// The next of the lines about messages and the queue. Fails once the worker let go of the
    /// session.
    pub fn try_line(&self) -> Result<Passed, flume::TryRecvError> {
        self.drive();
        self.0.inbound.lines.try_recv()
    }

    /// `None` once the worker let go of the session.
    pub async fn next_line(&self) -> Option<Passed> {
        or(
            async { self.0.inbound.lines.recv_async().await.ok() },
            async {
                self.drive_on().await;
                None
            },
        )
        .await
    }

    /// As [`Self::try_line`], for a caller that draws and waited since then. It has little time.
    pub fn line_soon(&self, since: Instant) -> Option<Passed> {
        let lines = &self.0.inbound.lines;
        let is_settled = || !lines.is_empty() || lines.is_disconnected();
        self.0.link.settle(&is_settled);
        lines.recv_deadline(since + PATIENCE).ok()
    }

    /// Sends a line as it is, unless the connection {link} is over.
    pub fn write_line(&self, line: String, link: u64) {
        self.0.link.write(line, link);
    }

    /// The ids of requests in such lines are above this one.
    pub fn last_id(&self) -> i64 {
        self.0.link.last_id()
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

    #[cfg(debug_assertions)]
    pub fn pass_for_test(&self, passed: Passed) {
        let lines = self.0.inbound.bodies.upgrade();
        lines.expect("the worker is there").send(passed).unwrap();
    }

    /// Puts finished tool bodies among the lines of this session.
    pub fn body_sink(&self) -> BodySink {
        let lines = self.0.inbound.bodies.clone();
        BodySink::new(move |event| {
            if let Some(lines) = lines.upgrade() {
                let _ = lines.send(Passed::Drawn(Box::new(event)));
            }
        })
    }

    pub fn session_id(&self) -> &str {
        &self.0.session_id
    }

    /// How {agent} stands towards new input, as of the last event at least.
    pub fn input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        self.drive();
        self.0.mirror.inputs.lock_unpoisoned().get(&agent).cloned()
    }

    /// What {agent} runs with, as of the last event at least. `None` while it
    /// does not run. The same `Arc` comes back until it changes.
    pub fn config(&self, agent: AgentId) -> Option<Arc<ShownConfig>> {
        self.drive();
        self.0.mirror.configs.lock_unpoisoned().get(&agent).cloned()
    }

    /// How the session as a whole stands, as of the last event at least.
    pub fn state(&self) -> Arc<SessionState> {
        self.drive();
        Arc::clone(&self.0.mirror.state.lock_unpoisoned())
    }

    /// Whether this client keeps tools from going on once the root is idle.
    pub fn hold(&self, held: bool) {
        let session_id = self.0.session_id.clone();
        self.notify::<SESSION_HOLD>(&HoldParams { session_id, held });
    }

    /// Runs what the user typed on {target}, or on no agent. What comes of it
    /// is [`SessionNews::Command`]. {shown} is as in [`Prompt`].
    pub fn run_command(
        &self,
        target: Option<AgentIncarnation>,
        text: String,
        images: Vec<ImageSource>,
        shown: Option<u64>,
    ) {
        self.call(SessionCall::run_command(&CommandRunParams {
            session_id: self.0.session_id.clone(),
            agent: target.as_ref().map(|target| target.agent_id),
            incarnation: target.map(wire_incarnation),
            input: wire_content(text, images),
            shown,
            text_only: false,
        }));
    }

    /// Answers what a command asked of this client, without waiting.
    pub fn answer_frontend(
        &self,
        request: RequestId,
        answer: Result<FrontendAnswer, CommandError>,
    ) {
        let answered = match answer {
            Ok(answer) => encode_result(request, &answer),
            Err(CommandError::Producer(error)) => {
                encode_error(request, RpcError::new(INTERNAL_ERROR, error.to_string()))
            }
            Err(error) => {
                encode_error(request, RpcError::new(STALE_TARGET_CODE, error.to_string()))
            }
        };
        let line = match answered {
            Ok(line) => line,
            Err(error) => return tracing::error!(%error, "an answer did not encode"),
        };
        self.0.link.respond(line);
    }

    /// Hands {prompt} to the worker, which takes it or says why not.
    pub fn prompt(&self, prompt: Prompt) -> Result<Admission, Unanswered<Admission>> {
        let session_id = self.0.session_id.clone();
        self.outcome(|reply| SessionCall::prompt(session_id, prompt, reply), Ok)
    }

    /// Cuts {agent}'s own work, and answers the fence: every presentation up to
    /// it is cancelled. {displayed} is the last one shown.
    pub fn cancel(&self, agent: AgentId, displayed: u64) -> Result<u64, Unanswered<u64>> {
        let (reply, answer) = flume::bounded(1);
        self.call(SessionCall::cancel(
            self.0.session_id.clone(),
            agent,
            displayed,
            reply,
        ));
        self.settle(&answer);
        // A notification has no response that could fail, so wait for one
        // that comes after the outcome.
        let fence = move || {
            answer
                .try_recv()
                .unwrap_or_else(|_| Err(WORKER_GONE.into()))
        };
        let after = fence.clone();
        wait(self.sync(), PATIENCE, move |()| fence(), after)
    }

    /// Takes {entry} out of {agent}'s queue. `None` when it ran before.
    pub fn remove_queued(
        &self,
        agent: AgentId,
        entry: QueueEntryId,
    ) -> Result<Option<Removed>, Unanswered<Option<Removed>>> {
        let params = QueueRemoveParams {
            session_id: self.0.session_id.clone(),
            agent,
            id: entry,
        };
        self.outcome(
            |reply| Ok(SessionCall::request(QUEUE_REMOVE, json!(params), reply)),
            |answer: Value| {
                let result = from_value(answer).map_err(|error| error.to_string())?;
                Ok(Removed::from_wire(result))
            },
        )
    }

    /// What the worker knows of the models. `None` until it said so.
    pub fn models(&self) -> Option<Arc<ModelListing>> {
        self.drive();
        self.0.mirror.models.lock_unpoisoned().clone()
    }

    /// Runs {command} for the user where {agent} works. What it prints comes
    /// as news under {id}.
    pub fn run_shell(&self, agent: AgentId, id: String, command: String, visible: bool) {
        self.notify::<SHELL_RUN>(&ShellParams {
            session_id: self.0.session_id.clone(),
            agent,
            id,
            command,
            visible,
        });
    }

    pub fn cancel_shell(&self, id: String) {
        let session_id = self.0.session_id.clone();
        self.notify::<SHELL_CANCEL>(&ShellCancel { session_id, id });
    }

    /// Answers {ask} without waiting for anything. Nothing happens when it is
    /// over.
    pub fn answer(&self, ask: AnswerKey, answer: AskAnswer) {
        self.0.link.answer(ask, answer);
    }

    /// What the worker can be asked about this session.
    pub fn calls(&self) -> SessionCalls {
        SessionCalls::new(self.0.session_id.clone())
    }

    /// For what goes out beside the lines of the client itself.
    pub fn tell(&self, telling: Telling) {
        self.0.link.call(SessionCall::tell(telling));
    }

    fn notify<M: Method>(&self, params: &M::Params) {
        self.call(SessionCall::notify::<M>(params));
    }

    /// Sends it at once, and resolves with its answer after everything that led to it.
    pub fn carry<T: 'static>(
        &self,
        asking: Asking<T>,
    ) -> impl Future<Output = Result<T, String>> + Send + 'static + use<T> {
        let (reply, answer) = flume::bounded(1);
        let (method, params) = (asking.method, asking.params.clone());
        self.0
            .link
            .call(SessionCall::request(method, params, reply));
        let client = self.clone();
        async move {
            let answer = or(async { answer.recv_async().await.ok() }, async {
                client.drive_on().await;
                None
            })
            .await;
            asking.read(answer.unwrap_or_else(|| Err(WORKER_GONE.into()))?)
        }
    }

    fn outcome<R: Send + 'static, T>(
        &self,
        call: impl FnOnce(Reply<R>) -> Result<SessionCall, CodecError>,
        read: impl Fn(R) -> Result<T, String> + Send + 'static,
    ) -> Result<T, Unanswered<T>> {
        let (reply, answer) = flume::bounded(1);
        self.call(call(reply));
        self.settle(&answer);
        let gone = || Err(WORKER_GONE.into());
        wait(answer, PATIENCE, move |answer| read(answer?), gone)
    }

    fn settle<T>(&self, answer: &flume::Receiver<T>) {
        let is_settled = || !answer.is_empty() || answer.is_disconnected();
        self.0.link.settle(&is_settled);
    }

    /// Dropping a call that cannot be made fails its caller.
    fn call(&self, call: Result<SessionCall, CodecError>) {
        match call {
            Ok(call) => self.0.link.call(call),
            Err(error) => tracing::error!(%error, "a session call did not encode"),
        }
    }

    /// Answers, or closes, once this client has everything that happened in
    /// the session before the call, for results that arrive outside the
    /// stream.
    pub fn sync(&self) -> flume::Receiver<()> {
        let (reply, answer) = flume::bounded(1);
        self.0.link.sync(reply);
        answer
    }

    /// Waits for the answer.
    #[cfg(test)]
    pub(super) fn ask<T: 'static>(&self, asking: Asking<T>) -> Result<T, String> {
        smol::block_on(self.carry(asking))
    }

    /// Waits until the worker heard it.
    #[cfg(test)]
    pub(super) fn told(&self, telling: Telling) -> Result<(), String> {
        self.tell(telling);
        self.ask(self.calls().sync())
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
        self.0.link.replace_actor_events(actor);
    }
}

/// The line that a worker writes for {envelope}. What a tool draws into has none.
#[cfg(debug_assertions)]
pub fn event_line(session_id: &str, envelope: &Envelope) -> Option<String> {
    let Envelope {
        event,
        subagent,
        identity,
    } = envelope.clone();
    if matches!(event, AgentEvent::LiveToolBuf { .. }) {
        return None;
    }
    let params = SessionEventParams {
        session_id: session_id.to_owned(),
        event: wire_event(event).ok()??,
        work: identity.map(wire_work),
        subagent: subagent.map(|it| SubagentEntry::New(Box::new(wire_subagent(it)))),
    };
    notice::<SESSION_EVENT>(&params).ok()
}
