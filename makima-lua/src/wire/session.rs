//! One session on both ends of the protocol. The worker's [`SessionStream`]
//! puts journal records, agent events and live tool buffers in one order; the
//! frontend's [`SessionClient`] hands them out as they come.

#[cfg(debug_assertions)]
mod direct;

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::{or, pending};
use makima_agent::actor::ActorEvent;
use makima_agent::calls::CallRef;
use makima_agent::journal::{
    Cursor, Head, JournalMessage, JournalPlace, JournalSubscription, Pace, SubscribeError,
};
use makima_agent::memory::release_after_load;
use makima_agent::session::{SessionEvent as PumpEvent, SessionSubscription};
use makima_agent::{
    ActorWorkIdentity, AgentEvent, AgentId, AgentRef, Envelope, SharedBuf, SnapshotLine,
    SubagentInfo,
};
use makima_commands::CommandError;
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::command::{
    CommandNewsParams, FrontendAnswer, FrontendParams, STALE_TARGET_CODE,
};
use makima_protocol::event::{
    RootNewsParams, SessionEvent, SessionEventParams, Subagent, SubagentEntry,
};
use makima_protocol::hello::ClientId;
use makima_protocol::method::{
    COMMANDS_COMPLETE_UPDATE, COMMANDS_FRONTEND, COMMANDS_NEWS, JOURNAL, JOURNAL_REPLAY,
    JOURNAL_SAVED, JOURNAL_START, LOGIN_NEWS, Method, SESSION_EVENT, SESSION_HOLD, SESSION_ROOT,
    SESSION_SYNC, TOOL_BUF, TOOL_BUF_RESYNC, notice, read,
};
#[cfg(test)]
use makima_protocol::method::{SESSION_ADMITTED, SESSION_CANCELLED};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, Request, RequestId, Response, RpcError,
    encode_notification,
};
use makima_protocol::session::HoldParams;
use makima_protocol::subscribe::{
    JournalEvent, JournalSaved, JournalStart, SessionParams, SubscribeResult,
};
use makima_protocol::tool::{ToolBufResync, ToolBufUpdate, ToolPart};
use serde_json::Value;
use serde_json::value::RawValue;
use smol::Timer;

use super::asking::{Asking, SessionCalls, Telling};
use super::asks::{AskOutlet, AskSource, Asks, Effect, SessionAsks};
use super::call::{BodySink, HostRequest};
#[cfg(test)]
use super::convert::event::actor_event;
use super::convert::event::{live_tool_buf, root_news, wire_event, wire_subagent, wire_work};
use super::convert::wire_lines;
use super::input::{Answer, InputWoken, SessionInput, Shared};
use super::passed::{Passed, ids_after, is_passed};
use super::patience::PATIENCE;
use super::port::{CallQueue, PortMessage};
use super::session_call::{CommandEvent, OpenCalls, Outgoing, Reply, SessionCall};
use super::shown::advance;
use super::{encode_error, encode_result};
use crate::WARM_TOOL_CAP;
use crate::session_commands::SeatNews;
use crate::tool_calls::SessionSource;

/// Changes of a tool buffer within one interval travel as one diff.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
/// Why there is no answer from a worker that is gone. It may have done what it was
/// asked for.
pub const WORKER_GONE: &str = "the session worker is gone";
/// What becomes of whatever the worker had not answered by then.
#[cfg(test)]
pub(super) const CONNECTION_LOST: &str =
    "the connection to the session worker was lost, so this may have happened or not";
/// The `t` of the record that keeps what the user typed so far.
#[cfg(test)]
pub(super) const DRAFT_RECORD: &str = "draft";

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
        let (events, writing) = events.join();
        let mut input = SessionInput::new(session_id.clone(), root.clone(), services, shared);
        input.hold(held);
        input.missed_text(writing.into_iter().map(|agent| agent.unwrap_or(root.id())));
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

#[cfg(test)]
fn as_values(message: JournalMessage<&RawValue, &RawValue>) -> JournalMessage<Value, Value> {
    let value = |record: &RawValue| serde_json::from_str(record.get()).expect("a record is JSON");
    match message {
        JournalMessage::Start { after_ord } => JournalMessage::Start { after_ord },
        JournalMessage::Stored { ord, record } => JournalMessage::Stored {
            ord,
            record: value(record),
        },
        JournalMessage::CaughtUp(head) => JournalMessage::CaughtUp(head),
        JournalMessage::Live(record) => JournalMessage::Live(value(record)),
        JournalMessage::Saved { ord, later } => JournalMessage::Saved { ord, later },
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

/// What the client of a session and its receiver both know.
#[derive(Default)]
struct Common {
    /// A replay that mends the journal of the client is on its way.
    is_mending: AtomicBool,
    /// The client needs the whole journal, also from another connection.
    needs_all: AtomicBool,
    /// A line is told, and not handed on yet.
    #[cfg(debug_assertions)]
    in_hand: AtomicBool,
    /// The size of the records that were replayed since the memory which that
    /// took was given back.
    loaded_bytes: AtomicUsize,
}

/// Hands on what the worker tells of one session, in its order. It keeps nothing of that but where it is in
/// the journal, to go on there when the connection was lost.
pub(super) struct SessionReceiver {
    common: Arc<Common>,
    place: JournalPlace,
    calls: OpenCalls,
    lines: flume::Sender<Passed>,
    /// Goes behind the line that it comes from.
    told: Option<Passed>,
    /// The worker's stream for this subscription began. What comes earlier is
    /// of the one before.
    started: bool,
    /// Set from a lost connection until the session goes on.
    is_parted: bool,
}

impl SessionReceiver {
    /// Whether this client keeps the session's tools from going on.
    pub(super) fn is_held(&self) -> bool {
        self.calls.held
    }

    pub(super) fn cursor(&self) -> Option<Cursor> {
        let needs_all = self.common.needs_all.load(Ordering::Acquire);
        self.place.cursor().filter(|_| !needs_all)
    }

    /// Before a line, and once it was handed on.
    #[cfg(debug_assertions)]
    pub(super) fn holds(&self, is_in_hand: bool) {
        self.common.in_hand.store(is_in_hand, Ordering::Release);
    }

    /// Hands {line} on as it is, once all that it tells of the state is.
    pub(super) fn pass(&mut self, line: &str) {
        if self.started {
            let _ = self.lines.send(Passed::Line(line.to_owned()));
        }
        if let Some(event) = self.told.take() {
            self.hand(event);
        }
    }

    fn hand(&self, passed: Passed) {
        let _ = self.lines.send(passed);
    }

    /// The replay that the last lines were of is complete.
    pub(super) fn caught_up(&mut self, result: SubscribeResult) {
        self.common.is_mending.store(false, Ordering::Release);
        self.common.needs_all.store(false, Ordering::Release);
        let SubscribeResult {
            log_version,
            next_ord,
        } = result;
        let head = Head {
            log_version,
            next_ord,
        };
        self.place
            .follow(&JournalMessage::<Value, Value>::CaughtUp(head));
        #[cfg(test)]
        self.hand(Passed::Journal(Box::new(JournalMessage::CaughtUp(head))));
        self.hand(Passed::CaughtUp);
    }

    /// Before anything comes over the connection with the number {link}.
    pub(super) fn reconnected(&self, link: u64) {
        let _ = self.lines.send(Passed::Back(link));
    }

    /// Fails what the worker was to answer.
    pub(super) fn disconnected(&mut self) {
        self.hand(Passed::Lost);
        self.calls.lose();
        self.common.is_mending.store(false, Ordering::Release);
        self.is_parted = true;
    }

    /// The worker sent all it has of the session again.
    pub(super) fn resumed(&mut self) {
        if mem::take(&mut self.is_parted) {
            self.hand(Passed::Resumed);
        }
    }

    pub(super) fn open_call(
        &mut self,
        id: RequestId,
        call: SessionCall,
    ) -> Result<Outgoing, CodecError> {
        self.calls.open(id, call)
    }

    pub(super) fn on_response(&mut self, response: Response) {
        match self.calls.answered(response) {
            Some(Ok(result)) => self.caught_up(result),
            Some(Err(error)) => {
                self.common.is_mending.store(false, Ordering::Release);
                tracing::error!(%error, "the journal stays behind");
            }
            None => {}
        }
    }

    fn journal(&mut self, message: JournalMessage<Value, Value>) {
        self.place.follow(&message);
        #[cfg(test)]
        self.hand(Passed::Journal(Box::new(message)));
    }

    /// A record of the journal, {bytes} long, of which this end keeps only its place. The client reads it.
    pub(super) fn recorded(&mut self, event: JournalEvent<&RawValue>, bytes: usize) {
        if !self.started {
            return;
        }
        let JournalEvent {
            ord, live, record, ..
        } = event;
        let message = match live {
            true => JournalMessage::Live(record),
            false => {
                self.common.loaded_bytes.fetch_add(bytes, Ordering::Relaxed);
                JournalMessage::Stored { ord, record }
            }
        };
        self.place.follow(&message);
        #[cfg(test)]
        self.hand(Passed::Journal(Box::new(as_values(message))));
    }

    /// Fails for what nobody could show. Whether it can be read is up to the client.
    pub(super) fn asked(&self, request: Request) -> Result<(), RpcError> {
        // The new stream asks again.
        if !self.started {
            return Ok(());
        }
        let Request {
            id, method, params, ..
        } = request;
        if method == COMMANDS_FRONTEND {
            let asked = read::<COMMANDS_FRONTEND>(params);
            let FrontendParams {
                session_id: _,
                request,
            } = asked.map_err(|error| RpcError::new(INVALID_PARAMS, error.to_string()))?;
            let asked = CommandEvent::Frontend(id, request);
            self.hand(Passed::Command(Box::new(asked)));
            return Ok(());
        }
        match is_passed(&method) {
            true => Ok(()),
            false => Err(RpcError::new(
                INVALID_PARAMS,
                format!("a session has no ask {method}"),
            )),
        }
    }

    /// Handles {method} if it is about a session.
    pub(super) fn on_notification(
        &mut self,
        method: &str,
        params: Value,
        bytes: usize,
    ) -> Result<(), CodecError> {
        self.started |= method == JOURNAL_START;
        if !self.started {
            return Ok(());
        }
        match method {
            JOURNAL_START => {
                let JournalStart {
                    session_id: _,
                    after_ord,
                } = read::<JOURNAL_START>(params)?;
                self.journal(JournalMessage::Start { after_ord });
            }
            JOURNAL => {
                let event = read::<JOURNAL>(params)?;
                let record = serde_json::value::to_raw_value(&event.record)?;
                let event = JournalEvent {
                    session_id: event.session_id,
                    ord: event.ord,
                    live: event.live,
                    record: &*record,
                };
                self.recorded(event, bytes);
            }
            JOURNAL_SAVED => {
                let JournalSaved { ord, later, .. } = read::<JOURNAL_SAVED>(params)?;
                self.journal(JournalMessage::Saved { ord, later });
            }
            SESSION_EVENT => {
                let params = read::<SESSION_EVENT>(params)?;
                self.told = Some(Passed::Event(Box::new(params)));
            }
            SESSION_ROOT => {
                #[cfg(test)]
                actor_event(read::<SESSION_ROOT>(params)?.news).map(|_| self.hand(Passed::Root))?;
            }
            TOOL_BUF => self.hand(Passed::Buffer(Box::new(read::<TOOL_BUF>(params)?))),
            #[cfg(test)]
            SESSION_ADMITTED => self.calls.admitted(read::<SESSION_ADMITTED>(params)?),
            #[cfg(test)]
            SESSION_CANCELLED => self.calls.cancelled(read::<SESSION_CANCELLED>(params)?),
            COMMANDS_NEWS => {
                let CommandNewsParams {
                    session_id: _,
                    news,
                } = read::<COMMANDS_NEWS>(params)?;
                self.hand(Passed::Command(Box::new(CommandEvent::News(news))));
            }
            LOGIN_NEWS => {
                let news = read::<LOGIN_NEWS>(params)?;
                let _ = self.lines.send(Passed::Login(Box::new(news)));
            }
            COMMANDS_COMPLETE_UPDATE => {
                let update = read::<COMMANDS_COMPLETE_UPDATE>(params)?;
                let _ = self.lines.send(Passed::Completed(Box::new(update)));
            }
            // The client has the line.
            _ if is_passed(method) => {}
            _ => tracing::warn!(%method, "unknown session notification"),
        }
        Ok(())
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
    common: Arc<Common>,
    inbound: Inbound,
}

/// What a client hands out one by one.
struct Inbound {
    lines: flume::Receiver<Passed>,
    /// Weak, so that the lines still end with the worker.
    bodies: flume::WeakSender<Passed>,
}

/// The way to the session's worker. Tests have one without a worker, see
/// [`direct`].
trait Link: Send + Sync {
    fn call(&self, call: SessionCall);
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

fn ends() -> (SessionReceiver, Inbound) {
    let (lines_tx, lines) = flume::unbounded();
    let bodies = lines_tx.downgrade();
    let receiver = SessionReceiver {
        common: Arc::default(),
        place: JournalPlace::default(),
        calls: OpenCalls::default(),
        lines: lines_tx,
        told: None,
        started: false,
        is_parted: false,
    };
    (receiver, Inbound { lines, bodies })
}

/// A client whose journal is still on its way, and when it is all there.
pub struct Following {
    pub client: SessionClient,
    pub replayed: Replayed,
}

/// Answers once the client has all of the journal, or the worker refused it. Then no lines come.
pub struct Replayed(flume::Receiver<Result<(), String>>);

impl Replayed {
    #[cfg(debug_assertions)]
    pub(super) fn already() -> Self {
        let (reply, answer) = flume::bounded(1);
        let _ = reply.send(Ok(()));
        Self(answer)
    }

    pub async fn wait(&self) -> Result<(), String> {
        let answer = self.0.recv_async().await;
        answer.unwrap_or_else(|_| Err(WORKER_GONE.into()))
    }

    /// Of what a selector {heard}. It may tell that the worker let go of the channel while the
    /// answer that it sent before is still in there.
    fn answer(&self, heard: Result<Result<(), String>, flume::RecvError>) -> Result<(), String> {
        heard
            .or_else(|_| self.0.recv())
            .unwrap_or_else(|_| Err(WORKER_GONE.into()))
    }
}

/// What comes while a journal is read out.
pub enum Replaying {
    Line(Passed),
    /// No line waits. Those that came with the answer may still.
    Answered(Result<(), String>),
}

impl SessionClient {
    pub(super) fn over_wire(
        queue: Arc<CallQueue>,
        session_id: String,
        subscription: u64,
    ) -> Following {
        let (receiver, inbound) = ends();
        let (reply, answer) = flume::bounded(1);
        let client = Self(Arc::new(ClientEnd {
            link: Box::new(WireLink {
                queue: Arc::clone(&queue),
                session_id: session_id.clone(),
                subscription,
            }),
            session_id: session_id.clone(),
            common: Arc::clone(&receiver.common),
            inbound,
        }));
        queue.send(PortMessage::Subscribe(Box::new(Subscribing {
            session_id,
            subscription,
            receiver,
            reply,
        })));
        Following {
            client,
            replayed: Replayed(answer),
        }
    }

    fn drive(&self) {
        self.0.link.drive();
    }

    async fn drive_on(&self) {
        self.0.link.drive_on().await;
    }

    /// Asks for the journal from its beginning, if nobody did already: a record of it does not fit.
    #[cfg(test)]
    pub(super) fn mend(&self) {
        self.0.common.needs_all.store(true, Ordering::Release);
        if !self.0.common.is_mending.swap(true, Ordering::AcqRel) {
            self.call(SessionCall::replay(self.0.session_id.clone()));
        }
    }

    /// Once what was loaded is drawn. Tells whether it was enough for that.
    pub fn release_load_memory(&self) -> bool {
        let loaded = &self.0.common.loaded_bytes;
        release_after_load(loaded.swap(0, Ordering::Relaxed))
    }

    /// Whether everything that the worker said so far was handed out.
    pub fn is_quiet(&self) -> bool {
        self.drive();
        #[cfg(debug_assertions)]
        if self.0.common.in_hand.load(Ordering::Acquire) {
            return false;
        }
        self.0.inbound.lines.is_empty()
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

    /// The next line of the journal that {replayed} tells of, or the answer once no line waits.
    pub fn replaying(&self, replayed: &Replayed) -> Replaying {
        let gone = || Err(WORKER_GONE.into());
        let lines = &self.0.inbound.lines;
        if let Ok(line) = self.try_line() {
            return Replaying::Line(line);
        }
        match replayed.0.try_recv() {
            Ok(answer) => return Replaying::Answered(answer),
            Err(flume::TryRecvError::Disconnected) => return Replaying::Answered(gone()),
            Err(flume::TryRecvError::Empty) => {}
        }
        flume::Selector::new()
            .recv(lines, |line| match line {
                Ok(line) => Replaying::Line(line),
                // Refused: the answer says why.
                Err(_) => Replaying::Answered(replayed.answer(replayed.0.recv())),
            })
            .recv(&replayed.0, |answer| {
                Replaying::Answered(replayed.answer(answer))
            })
            .wait()
    }

    /// As [`Self::try_line`], for a caller that draws and waited since then. It has little time.
    pub fn line_soon(&self, since: Instant) -> Option<Passed> {
        let lines = &self.0.inbound.lines;
        let is_settled = || !lines.is_empty() || lines.is_disconnected();
        self.0.link.settle(&is_settled);
        lines.recv_deadline(since + PATIENCE).ok()
    }

    /// Waits for `is_settled`, as long as the worker's end is on this thread too.
    #[cfg(test)]
    pub(super) fn settle_link(&self, is_settled: &dyn Fn() -> bool) {
        self.0.link.settle(is_settled);
    }

    /// Sends a line as it is, unless the connection {link} is over.
    pub fn write_line(&self, line: String, link: u64) {
        self.0.link.write(line, link);
    }

    /// The ids of requests in such lines are above this one.
    pub fn last_id(&self) -> i64 {
        self.0.link.last_id()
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

    /// Whether this client keeps tools from going on once the root is idle.
    pub fn hold(&self, held: bool) {
        let session_id = self.0.session_id.clone();
        self.notify::<SESSION_HOLD>(&HoldParams { session_id, held });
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
        self.respond(line);
    }

    /// Sends an encoded response.
    pub(super) fn respond(&self, line: String) {
        self.0.link.respond(line);
    }

    /// What the worker can be asked about this session.
    pub fn calls(&self) -> SessionCalls {
        SessionCalls::new(self.0.session_id.clone())
    }

    /// For what goes out beside the lines of the client itself.
    pub fn tell(&self, telling: Telling) {
        self.0.link.call(SessionCall::tell(telling));
    }

    pub(super) fn notify<M: Method>(&self, params: &M::Params) {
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

    /// Dropping a call that cannot be made fails its caller.
    pub(super) fn call(&self, call: Result<SessionCall, CodecError>) {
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

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const REFUSED: &str = "refused";

    /// A selector may hear that the worker let go of the channel after it sent the answer.
    #[test_case(Some(Ok(())), Ok(()) ; "a_success")]
    #[test_case(Some(Err(REFUSED.into())), Err(REFUSED.into()) ; "a_refusal")]
    #[test_case(None, Err(WORKER_GONE.into()) ; "nothing")]
    fn an_answer_that_waits_is_not_lost_to_the_end_of_its_channel(
        sent: Option<Result<(), String>>,
        expected: Result<(), String>,
    ) {
        let (reply, answer) = flume::bounded(1);
        if let Some(sent) = sent {
            reply.send(sent).unwrap();
        }
        drop(reply);
        let heard = Err(flume::RecvError::Disconnected);
        assert_eq!(Replayed(answer).answer(heard), expected);
    }
}
