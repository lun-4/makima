//! One session on both ends of the protocol. The worker's [`SessionStream`]
//! puts journal records, agent events and live tool buffers in one order; the
//! frontend's [`SessionClient`] rebuilds the projection and the events.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::{or, pending};
use makima_agent::actor::ActorEvent;
use makima_agent::journal::{
    Cursor, Head, JournalMessage, JournalReplica, JournalSubscription, Pace, ReplicaError,
    SessionJournalSnapshot, SubscribeError,
};
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::{SessionEvent as PumpEvent, SessionSubscription};
use makima_agent::{
    ActorWorkIdentity, ActorWorkKind, AgentEvent, AgentId, AgentRef, Envelope, ImageSource,
    SharedBuf, SnapshotLine, SubagentInfo,
};
use makima_commands::CommandError;
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_domain::{ModelId, ModelSelectionPatch};
use makima_protocol::acp::{SESSION_CANCEL, SESSION_PROMPT};
use makima_protocol::aside::{AsideNews, AsideParams};
use makima_protocol::ask::{AnswerKey, Answered, Withdrawn};
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::command::{
    CommandNewsParams, CommandRunParams, CompleteParams, CompletionEvent, CompletionEventParams,
    CompletionUpdate, FrontendAnswer, FrontendParams, STALE_TARGET_CODE,
};
use makima_protocol::config::{ConfigState, ConfigureChange, ConfigureParams, Configured};
use makima_protocol::event::{
    RootNewsParams, SessionEvent, SessionEventParams, Subagent, SubagentEntry,
};
use makima_protocol::hello::ClientId;
use makima_protocol::input::{
    Admission, AgentLifecycle, BackgroundParams, BackgroundResult, CompactParams, DraftParams,
    InputState, ShellCancel, ShellNews, ShellNewsParams, ShellParams, TitleParams, WakeParams,
};
use makima_protocol::login::{LoginAnswer, LoginNews, LoginParams};
use makima_protocol::method::{
    ANSWERED, ASIDE, ASIDE_CANCEL, ASIDE_NEWS, ASK_WITHDRAWN, COMMANDS_COMPLETE,
    COMMANDS_COMPLETE_EVENT, COMMANDS_COMPLETE_UPDATE, COMMANDS_FRONTEND, COMMANDS_NEWS,
    COMMANDS_RUN, JOURNAL, JOURNAL_REPLAY, JOURNAL_SAVED, JOURNAL_START, LOGIN, LOGIN_ANSWER,
    LOGIN_CANCEL, LOGIN_NEWS, MODELS_ASSIGN, MODELS_CAPABILITIES, MODELS_LIST, PLAN_APPROVE,
    PLAN_APPROVE_CANCEL, PLAN_READ, QUEUE_LIST, QUEUE_REMOVE, REWIND, REWIND_CANCEL, REWIND_COMMIT,
    SESSION_ADMITTED, SESSION_BACKGROUND, SESSION_CANCELLED, SESSION_COMPACT, SESSION_CONFIG,
    SESSION_CONFIGURE, SESSION_DRAFT, SESSION_EVENT, SESSION_HOLD, SESSION_INPUT,
    SESSION_INTERRUPTED, SESSION_PLAN, SESSION_ROOT, SESSION_STATE, SESSION_SYNC, SESSION_TITLE,
    SESSION_WAKE, SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, TOOL_BUF, TOOL_BUF_RESYNC, TOOL_HEADERS,
};
use makima_protocol::model::{AssignTierParams, CapabilitiesParams, TierAssignment};
use makima_protocol::plan::{
    ApproveCancel, ApproveParams, PlanChange, PlanContent, PlanParams, PlanReadParams,
};
use makima_protocol::queue::{QueueEntry, QueueEntryId, QueueRemoveParams, QueueRemoveResult};
use makima_protocol::rewind::{
    self, RewindCancel, RewindCommit, RewindParams, RewindResult, RewindTarget,
};
#[cfg(debug_assertions)]
use makima_protocol::rpc::Notification;
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, Request, RequestId, Response, RpcError,
    encode_notification,
};
use makima_protocol::session::{HoldParams, Interrupted, SessionState};
use makima_protocol::subscribe::{
    JournalEvent, JournalSaved, JournalStart, SessionParams, SubscribeResult,
};
use makima_protocol::tool::{
    ToolBufResync, ToolBufUpdate, ToolHeader, ToolHeaders, ToolHeadersParams, ToolPart,
};
use makima_providers::{ModelCapabilities, ModelTier};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use serde_json::{Value, from_value};
use smol::Timer;

use super::asks::{AskAnswer, AskNews, AskOutlet, AskSource, Asks, Effect, SessionAsks, asked};
use super::call::BodySink;
use super::config::ShownConfig;
use super::convert::event::{
    actor_event, agent_event, root_news, subagent_info, wire_event, wire_subagent, wire_work,
    work_identity,
};
use super::convert::input::{wire_content, wire_incarnation};
use super::convert::model::{model_capabilities, model_listing, wire_tier};
use super::convert::wire_lines;
use super::input::{Answer, InputWoken, SessionInput, Shared};
use super::patience::{PATIENCE, Unanswered, wait};
use super::port::{CallQueue, PortMessage};
use super::session_call::{
    ApprovalNews, CommandEvent, LostCalls, OpenCalls, Outgoing, Prompt, Reply, SessionCall, Settled,
};
use super::shown::{ShownBuffer, advance};
#[cfg(debug_assertions)]
use super::{LOOPBACK_CLIENT, LOOPBACK_NAME};
use super::{encode_error, encode_result};
use crate::WARM_TOOL_CAP;
use crate::orchestration::ModelListing;
use crate::session_commands::SeatNews;
use crate::tool_calls::SessionSource;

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

/// How soon a direct caller looks again while somebody else drives.
#[cfg(debug_assertions)]
const DIRECT_POLL: Duration = Duration::from_millis(1);
static NEXT_ASIDE: AtomicU64 = AtomicU64::new(1);
static NEXT_APPROVAL: AtomicU64 = AtomicU64::new(1);
static NEXT_LOGIN: AtomicU64 = AtomicU64::new(1);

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
            events: Some(events.subscribe()),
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
                Woken::Actor(Some(event)) => self.push_root(event)?,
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
                    TOOL_BUF_RESYNC => from_value(notification.params)
                        .map_err(CodecError::from)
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

    /// Sends everything that happened so far.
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
        if let ActorEvent::Idle {
            settled: Some(settled),
            ..
        } = event
        {
            return self.push_settled(settled);
        }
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
        self.ready.push_back(encode_notification(
            SESSION_EVENT,
            &SessionEventParams {
                session_id: self.session_id.clone(),
                event: SessionEvent::QueueSettled,
                work: Some(wire_work(settled)),
                subagent: None,
            },
        )?);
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
    fn follow(&mut self, key: BufKey, buf: Arc<SharedBuf>) -> BufferSnapshot {
        let lines = buf.read();
        let shown = BufferSnapshot {
            version: 0,
            lines: wire_lines(&[], &lines),
        };
        self.last_generation += 1;
        self.calls.follow(
            key.clone(),
            ToolBuf {
                buf,
                shown: shown.clone(),
                seen: Arc::downgrade(&lines),
                generation: self.last_generation,
            },
        );
        self.watch(&key, Instant::now());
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
    Approval(ApprovalNews),
    Command(CommandEvent),
    /// The connection was lost and is back. The projection is complete, but
    /// events in between were missed, so what was drawn from them is void.
    Resumed,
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

    /// Fails what the worker was to answer. What it asked stays, because it
    /// asks again.
    pub(super) fn disconnected(&mut self) {
        let LostCalls {
            commands,
            approvals,
            shells,
        } = self.calls.lose();
        for _ in 0..commands {
            self.command(CommandEvent::Ran(Err(CONNECTION_LOST.into())));
        }
        for approval in approvals {
            let _ = self.events.send(SessionNews::Approval(ApprovalNews {
                approval,
                result: Err(CONNECTION_LOST.into()),
            }));
        }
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
        let _ = self.events.send(SessionNews::Resumed);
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
            Some(Settled::Replay(Ok(result))) => self
                .mirror
                .caught_up(result)
                .map_err(|error| error.to_string()),
            Some(Settled::Replay(Err(error))) => {
                self.mirror.mending.store(false, Ordering::Release);
                Err(error.message)
            }
            Some(Settled::Command(ran)) => {
                self.command(CommandEvent::Ran(ran));
                return;
            }
            Some(Settled::Approval(news)) => {
                let _ = self.events.send(SessionNews::Approval(news));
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

    fn input(&mut self, state: InputState) {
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
        *self.mirror.state.lock_unpoisoned() = Arc::new(state);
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
            } = from_value(params).map_err(|error| invalid(error.to_string()))?;
            self.command(CommandEvent::Frontend(id, request));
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
        self.started |= method == JOURNAL_START;
        if !self.started {
            return Ok(None);
        }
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
            SESSION_CONFIG => self.config(from_value(params)?),
            SESSION_STATE => self.state(from_value(params)?),
            MODELS_LIST => {
                *self.mirror.models.lock_unpoisoned() =
                    Some(Arc::new(model_listing(from_value(params)?)));
                self.wake();
            }
            SESSION_ADMITTED => self.calls.admitted(from_value(params)?),
            SESSION_CANCELLED => self.calls.cancelled(from_value(params)?),
            SHELL_NEWS => {
                let news: ShellNewsParams = from_value(params)?;
                self.calls.shell(&news);
                let _ = self.shell.send(news);
            }
            COMMANDS_NEWS => {
                let CommandNewsParams {
                    session_id: _,
                    news,
                } = from_value(params)?;
                self.command(CommandEvent::News(news));
            }
            ASIDE_NEWS => return self.calls.aside(from_value(params)?),
            LOGIN_NEWS => self.calls.login(from_value(params)?),
            COMMANDS_COMPLETE_UPDATE => self.calls.completed(from_value(params)?),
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
            | SESSION_CONFIG
            | SESSION_STATE
            | SESSION_ADMITTED
            | SESSION_CANCELLED
            | SHELL_NEWS
            | ASIDE_NEWS
            | COMMANDS_NEWS
            | LOGIN_NEWS
            | MODELS_LIST
            | COMMANDS_COMPLETE_UPDATE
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
        JOURNAL_REPLAY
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
            | SESSION_CONFIGURE
            | SESSION_PLAN
            | PLAN_READ
            | PLAN_APPROVE
            | PLAN_APPROVE_CANCEL
            | SESSION_INTERRUPTED
            | SESSION_HOLD
            | REWIND
            | REWIND_COMMIT
            | REWIND_CANCEL
            | ASIDE
            | ASIDE_CANCEL
            | COMMANDS_RUN
            | LOGIN
            | LOGIN_ANSWER
            | LOGIN_CANCEL
            | MODELS_ASSIGN
            | MODELS_CAPABILITIES
            | TOOL_HEADERS
            | COMMANDS_COMPLETE
            | COMMANDS_COMPLETE_EVENT
    )
}

/// The client's end of a login. Dropping it cancels the login.
pub struct LoginTalk {
    client: SessionClient,
    login: u64,
    news: flume::Receiver<LoginNews>,
}

impl LoginTalk {
    /// What the login says next. Closes when the worker is gone.
    pub fn try_next(&self) -> Result<LoginNews, flume::TryRecvError> {
        self.client.drive();
        self.news.try_recv()
    }

    pub fn answer(&self, question: u64, answer: String) {
        let params = LoginAnswer {
            session_id: self.client.0.session_id.clone(),
            login: self.login,
            question,
            answer,
        };
        self.client.tell(LOGIN_ANSWER, &params);
    }
}

impl Drop for LoginTalk {
    fn drop(&mut self) {
        let params = LoginParams {
            session_id: self.client.0.session_id.clone(),
            login: self.login,
        };
        self.client.tell(LOGIN_CANCEL, &params);
    }
}

/// Read with [`SessionClient::poll_capabilities`].
pub struct CapabilitiesAnswer(flume::Receiver<Result<Value, String>>);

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
    /// Weak, so that the events still end with the worker.
    bodies: flume::WeakSender<SessionNews>,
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
    Direct {
        session: Box<async_lock::Mutex<DirectSession>>,
        /// Read by whoever drives the session, who may wait for something
        /// that only a later call brings about.
        calls: flume::Sender<SessionCall>,
    },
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
            Link::Direct { .. } => {}
        }
    }
}

#[cfg(debug_assertions)]
struct DirectSession {
    stream: SessionStream,
    receiver: SessionReceiver,
    calls: flume::Receiver<SessionCall>,
    asks: Option<SessionAsks>,
    hub: Asks,
    client: ClientId,
    last_request: i64,
}

#[cfg(debug_assertions)]
enum DirectWoken {
    Call(SessionCall),
    Line(Result<String, CodecError>),
    Asks(bool),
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
        while let Ok(call) = self.calls.try_recv() {
            self.call(call).expect("a session call passes the codec");
        }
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
        started: false,
        given: HashMap::new(),
        parted: None,
    };
    let inbound = Inbound {
        events,
        bodies: receiver.events.downgrade(),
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
        let (sources, asks) = SessionSources::new(source).follow(
            &session_id,
            hub,
            client,
            name,
            Shared::default(),
            false,
        );
        let (stream, head) = SessionStream::open(session_id.clone(), sources, None, &(), |line| {
            let message = Message::decode(&line).expect("a stored record is a message");
            deliver(&mut receiver, message).expect("a stored record decodes");
        })
        .await
        .map_err(|error| error.to_string())?;
        receiver
            .mirror
            .caught_up(head)
            .map_err(|error| error.to_string())?;
        let (calls, inbox) = flume::unbounded();
        Ok(Self(Arc::new(ClientEnd {
            session_id,
            mirror: receiver.mirror(),
            inbound,
            link: Link::Direct {
                calls,
                session: Box::new(async_lock::Mutex::new(DirectSession {
                    stream,
                    receiver,
                    calls: inbox,
                    asks,
                    hub: hub.clone(),
                    client,
                    last_request: 0,
                })),
            },
        })))
    }

    /// Lets the direct link catch up. A waiter that holds it drives it itself.
    fn drive(&self) {
        match &self.0.link {
            Link::Wire { .. } => {}
            #[cfg(debug_assertions)]
            Link::Direct { session, .. } => {
                if let Some(mut direct) = session.try_lock() {
                    direct.drain();
                }
            }
        }
    }

    async fn drive_on(&self) {
        match &self.0.link {
            Link::Wire { .. } => pending().await,
            #[cfg(debug_assertions)]
            Link::Direct { session, .. } => {
                let mut direct = session.lock().await;
                loop {
                    let DirectSession {
                        stream,
                        asks,
                        calls,
                        ..
                    } = &mut *direct;
                    let woken = or(
                        async {
                            match calls.recv_async().await {
                                Ok(call) => DirectWoken::Call(call),
                                Err(_) => pending().await,
                            }
                        },
                        or(async { DirectWoken::Line(stream.next().await) }, async {
                            match asks {
                                Some(asks) => DirectWoken::Asks(asks.next().await),
                                None => pending().await,
                            }
                        }),
                    )
                    .await;
                    match woken {
                        DirectWoken::Call(call) => {
                            direct.call(call).expect("a session call passes the codec");
                        }
                        DirectWoken::Line(line) => {
                            let line = line.expect("a session line encodes");
                            direct.deliver(&line).expect("a session line decodes");
                        }
                        DirectWoken::Asks(true) => {}
                        DirectWoken::Asks(false) => direct.asks = None,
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

    /// Puts finished tool bodies among this session's events, as work of the
    /// root in {presentation}.
    pub fn body_sink(&self, root: AgentId, presentation: u64) -> BodySink {
        let events = self.0.inbound.bodies.clone();
        BodySink::new(move |event| {
            let Some(events) = events.upgrade() else {
                return;
            };
            let _ = events.send(SessionNews::Agent(Box::new(Envelope {
                event,
                subagent: None,
                identity: Some(ActorWorkIdentity::new(
                    root,
                    ActorWorkKind::Control { operation_id: 0 },
                    presentation,
                )),
            })));
        })
    }

    /// Resolves with how the saved calls {ids} are headed, or all of them. One
    /// that the session does not have is left out.
    pub fn tool_headers(
        &self,
        ids: Option<Vec<String>>,
    ) -> impl Future<Output = Result<Vec<ToolHeader>, String>> + Send + 'static + use<> {
        let params = ToolHeadersParams {
            session_id: self.0.session_id.clone(),
            ids,
        };
        let answer = self.request(TOOL_HEADERS, &params);
        let client = self.clone();
        async move {
            let ToolHeaders { headers } = client.answered(answer).await?;
            Ok(headers)
        }
    }

    /// As [`Self::tool_headers`], for a caller that draws.
    pub fn headers_of(
        &self,
        ids: Vec<String>,
    ) -> Result<Vec<ToolHeader>, Unanswered<Vec<ToolHeader>>> {
        let params = ToolHeadersParams {
            session_id: self.0.session_id.clone(),
            ids: Some(ids),
        };
        self.ask_for(TOOL_HEADERS, &params, |ToolHeaders { headers }| headers)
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

    /// What an earlier process left unfinished, as the worker counts it.
    pub fn interrupted(&self) -> Result<Interrupted, Unanswered<Interrupted>> {
        let session_id = self.0.session_id.clone();
        self.ask(SESSION_INTERRUPTED, &SessionParams { session_id })
    }

    /// Whether this client keeps tools from going on once the root is idle.
    pub fn hold(&self, held: bool) {
        let session_id = self.0.session_id.clone();
        self.tell(SESSION_HOLD, &HoldParams { session_id, held });
    }

    /// Makes {change} to {agent}'s plan at {path}. Once answered, the projection
    /// has it.
    pub fn change_plan(
        &self,
        agent: AgentId,
        path: &Path,
        change: PlanChange,
    ) -> Result<(), Unanswered<()>> {
        self.ask(
            SESSION_PLAN,
            &PlanParams {
                session_id: self.0.session_id.clone(),
                agent,
                path: path.to_string_lossy().into_owned(),
                change,
            },
        )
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
        match &self.0.link {
            Link::Wire { queue, .. } => {
                queue.send(PortMessage::Respond(line));
            }
            #[cfg(debug_assertions)]
            Link::Direct { session, .. } => {
                let mut direct = session.lock_blocking();
                direct.respond(&line).expect("an answer decodes");
            }
        }
    }

    /// Resolves with the plan that {agent} works on, as its file is now.
    pub fn read_plan(
        &self,
        agent: AgentId,
    ) -> impl Future<Output = Result<PlanContent, String>> + Send + 'static + use<> {
        let params = PlanReadParams {
            session_id: self.0.session_id.clone(),
            agent,
        };
        let answer = self.request(PLAN_READ, &params);
        self.clone().answered(answer)
    }

    /// Has {agent} implement its plan. What comes of it is
    /// [`SessionNews::Approval`] with the number this returns.
    pub fn approve_plan(
        &self,
        agent: AgentId,
        clear_context: bool,
        selection: ModelSelectionPatch,
        model_picked: bool,
        parallel: bool,
    ) -> u64 {
        let approval = NEXT_APPROVAL.fetch_add(1, Ordering::Relaxed);
        self.call(SessionCall::approve(&ApproveParams {
            session_id: self.0.session_id.clone(),
            approval,
            agent,
            clear_context,
            selection,
            model_picked,
            parallel,
        }));
        approval
    }

    /// The approval still reports what came of it.
    pub fn cancel_approval(&self, approval: u64) {
        let session_id = self.0.session_id.clone();
        self.tell(
            PLAN_APPROVE_CANCEL,
            &ApproveCancel {
                session_id,
                approval,
            },
        );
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
        match &self.0.link {
            // A notification has no response that could fail, so wait for one
            // that comes after the outcome.
            Link::Wire { .. } => {
                let fence = move || {
                    answer
                        .try_recv()
                        .unwrap_or_else(|_| Err(WORKER_GONE.into()))
                };
                let after = fence.clone();
                wait(self.sync(), PATIENCE, move |()| fence(), after)
            }
            #[cfg(debug_assertions)]
            Link::Direct { .. } => Ok(self.settled(&answer)?),
        }
    }

    /// Takes {entry} out of {agent}'s queue. `None` when it ran before, or when
    /// the worker is too busy to say: [`Self::input`] tells what is left.
    pub fn remove_queued(&self, agent: AgentId, entry: QueueEntryId) -> Option<QueueEntry> {
        let params = QueueRemoveParams {
            session_id: self.0.session_id.clone(),
            agent,
            id: entry,
        };
        self.ask(QUEUE_REMOVE, &params)
            .inspect_err(|error| tracing::warn!(?error, "queued input was not removed"))
            .ok()
            .and_then(|QueueRemoveResult { removed }| removed)
    }

    /// Queues a compaction for {agent}, as long as {incarnation} runs.
    pub fn compact(
        &self,
        incarnation: AgentIncarnation,
        instructions: Option<String>,
    ) -> Result<(), Unanswered<()>> {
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
    pub fn move_to_background(&self, agent: Option<AgentId>) -> Result<String, Unanswered<String>> {
        let params = BackgroundParams {
            session_id: self.0.session_id.clone(),
            agent,
        };
        self.ask_for(SESSION_BACKGROUND, &params, |BackgroundResult { id }| id)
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
        let answer = self.request(SESSION_WAKE, &params);
        self.clone().answered(answer)
    }

    /// Changes what {agent} runs with, as long as {incarnation} runs. Its place
    /// among the changes is taken at once. Resolves once the change is saved
    /// and the projection and [`Self::config`] have it.
    pub fn configure(
        &self,
        agent: AgentId,
        incarnation: Option<AgentIncarnation>,
        change: ConfigureChange,
    ) -> impl Future<Output = Result<Configured, String>> + Send + 'static {
        let params = ConfigureParams {
            session_id: self.0.session_id.clone(),
            agent,
            incarnation: incarnation.map(wire_incarnation),
            change,
        };
        let answer = self.request(SESSION_CONFIGURE, &params);
        self.clone().answered(answer)
    }

    /// Keeps {agent} idle and offers where its conversation can go back to.
    pub fn begin_rewind(&self, agent: AgentId) -> Result<RewindOffer, Unanswered<RewindOffer>> {
        let params = RewindParams {
            session_id: self.0.session_id.clone(),
            agent,
        };
        let client = self.clone();
        let offer = move |rewind::RewindOffer { rewind, targets }| RewindOffer {
            client: client.clone(),
            agent,
            rewind,
            targets,
            open: true,
        };
        self.ask_for(REWIND, &params, offer)
    }

    /// Asks {agent} next to its conversation, as long as {incarnation} runs. A
    /// worker that is busy may still refuse the question, as news. Dropping the
    /// receiver stops the answer.
    pub fn ask_aside(
        &self,
        agent: AgentId,
        incarnation: Option<AgentIncarnation>,
        question: String,
        images: Vec<ImageSource>,
    ) -> Result<flume::Receiver<AsideNews>, String> {
        let params = AsideParams {
            session_id: self.0.session_id.clone(),
            aside: NEXT_ASIDE.fetch_add(1, Ordering::Relaxed),
            agent,
            incarnation: incarnation.map(wire_incarnation),
            question: wire_content(question, images),
        };
        let (sender, news) = flume::unbounded();
        let (reply, taken) = flume::bounded(1);
        self.call(SessionCall::aside(&params, sender.clone(), reply));
        let late = match &self.0.link {
            Link::Wire { .. } => match taken.recv_timeout(PATIENCE) {
                Err(flume::RecvTimeoutError::Timeout) => taken,
                Err(flume::RecvTimeoutError::Disconnected) => return Err(WORKER_GONE.into()),
                Ok(taken) => return taken.map(|_: Value| news),
            },
            #[cfg(debug_assertions)]
            Link::Direct { .. } => return self.settled(&taken).map(|_: Value| news),
        };
        smol::spawn(async move {
            let taken = late.recv_async().await;
            if let Err(message) = taken.unwrap_or_else(|_| Err(WORKER_GONE.into())) {
                let _ = sender.send(AsideNews::Error { message });
            }
        })
        .detach();
        Ok(news)
    }

    /// Asks for the candidates of an argument. Each update replaces the one
    /// before; the last one is finished. Closes without one when a later
    /// question took its place, or the worker is gone.
    pub fn complete(&self, params: CompleteParams) -> flume::Receiver<CompletionUpdate> {
        let (sender, updates) = flume::unbounded();
        let params = CompleteParams {
            session_id: self.0.session_id.clone(),
            ..params
        };
        self.call(SessionCall::complete(&params, sender));
        updates
    }

    pub fn poll_completion(
        &self,
        updates: &flume::Receiver<CompletionUpdate>,
    ) -> Result<CompletionUpdate, flume::TryRecvError> {
        self.drive();
        updates.try_recv()
    }

    pub fn tell_completion(&self, completion: u64, event: CompletionEvent) {
        let params = CompletionEventParams {
            session_id: self.0.session_id.clone(),
            completion,
            event,
        };
        self.tell(COMMANDS_COMPLETE_EVENT, &params);
    }

    /// Has the user log in with a provider of their choice.
    pub fn start_login(&self) -> LoginTalk {
        let params = LoginParams {
            session_id: self.0.session_id.clone(),
            login: NEXT_LOGIN.fetch_add(1, Ordering::Relaxed),
        };
        let (sender, news) = flume::unbounded();
        self.call(SessionCall::login(&params, sender));
        LoginTalk {
            client: self.clone(),
            login: params.login,
            news,
        }
    }

    /// What the worker knows of the models. `None` until it said so.
    pub fn models(&self) -> Option<Arc<ModelListing>> {
        self.drive();
        self.0.mirror.models.lock_unpoisoned().clone()
    }

    /// Asks what {model} can do, which may take as long as a login.
    pub fn ask_capabilities(&self, model: ModelId) -> CapabilitiesAnswer {
        let params = CapabilitiesParams {
            session_id: self.0.session_id.clone(),
            model,
        };
        CapabilitiesAnswer(self.request(MODELS_CAPABILITIES, &params))
    }

    /// `None` while there is no answer. An error leaves nothing to know.
    pub fn poll_capabilities(&self, answer: &CapabilitiesAnswer) -> Option<ModelCapabilities> {
        self.drive();
        match answer.0.try_recv() {
            Err(flume::TryRecvError::Empty) => None,
            Ok(Ok(value)) => {
                Some(from_value(value).map_or(ModelCapabilities::NONE, model_capabilities))
            }
            Ok(Err(_)) | Err(flume::TryRecvError::Disconnected) => Some(ModelCapabilities::NONE),
        }
    }

    /// Makes {model} the one of {tier}, or takes that back.
    pub fn assign_tier(&self, model: ModelId, tier: ModelTier, assigned: bool) {
        let params = AssignTierParams {
            session_id: self.0.session_id.clone(),
            assignment: TierAssignment {
                tier: wire_tier(tier),
                model,
            },
            assigned,
        };
        self.tell(MODELS_ASSIGN, &params);
    }

    fn request(
        &self,
        method: &'static str,
        params: &impl Serialize,
    ) -> flume::Receiver<Result<Value, String>> {
        let (reply, answer) = flume::bounded(1);
        self.call(SessionCall::request(method, params, reply));
        answer
    }

    /// Resolves with {answer}, after everything that led to it.
    async fn answered<T: DeserializeOwned>(
        self,
        answer: flume::Receiver<Result<Value, String>>,
    ) -> Result<T, String> {
        let value = or(async { answer.recv_async().await.ok() }, async {
            self.drive_on().await;
            None
        })
        .await
        .unwrap_or_else(|| Err(WORKER_GONE.into()))?;
        from_value(value).map_err(|error| error.to_string())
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

    /// {images} is `None` for those that were given to the draft {id} last.
    pub fn set_draft(&self, id: MakimaId, draft: Option<String>, images: Option<Vec<Value>>) {
        let params = DraftParams {
            session_id: self.0.session_id.clone(),
            id,
            draft,
            images,
        };
        self.tell(SESSION_DRAFT, &params);
    }

    /// The projection has {title} after this, unless the worker is busy.
    pub fn set_title(&self, title: String) {
        let session_id = self.0.session_id.clone();
        self.tell(SESSION_TITLE, &TitleParams { session_id, title });
        let _ = self.sync().recv_timeout(PATIENCE);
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
            Link::Direct { session, .. } => {
                let mut direct = session.lock_blocking();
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

    fn ask<T: DeserializeOwned + 'static>(
        &self,
        method: &'static str,
        params: &impl Serialize,
    ) -> Result<T, Unanswered<T>> {
        self.ask_for(method, params, |answer| answer)
    }

    /// Asks for what {read} makes of the answer.
    fn ask_for<A: DeserializeOwned, T>(
        &self,
        method: &'static str,
        params: &impl Serialize,
        read: impl Fn(A) -> T + Send + 'static,
    ) -> Result<T, Unanswered<T>> {
        self.outcome(
            |reply| SessionCall::request(method, params, reply),
            move |value: Value| {
                let answer = from_value(value).map_err(|error| error.to_string())?;
                Ok(read(answer))
            },
        )
    }

    fn outcome<R: Send + 'static, T>(
        &self,
        call: impl FnOnce(Reply<R>) -> Result<SessionCall, CodecError>,
        read: impl Fn(R) -> Result<T, String> + Send + 'static,
    ) -> Result<T, Unanswered<T>> {
        let (reply, answer) = flume::bounded(1);
        self.call(call(reply));
        match &self.0.link {
            Link::Wire { .. } => {
                let gone = || Err(WORKER_GONE.into());
                wait(answer, PATIENCE, move |answer| read(answer?), gone)
            }
            #[cfg(debug_assertions)]
            Link::Direct { .. } => Ok(read(self.settled(&answer)?)?),
        }
    }

    /// What the session on this very thread answers.
    #[cfg(debug_assertions)]
    fn settled<T>(&self, answer: &flume::Receiver<Result<T, String>>) -> Result<T, String> {
        loop {
            self.drive();
            match answer.recv_timeout(DIRECT_POLL) {
                Ok(result) => return result,
                Err(flume::RecvTimeoutError::Timeout) => {}
                Err(flume::RecvTimeoutError::Disconnected) => return Err(WORKER_GONE.into()),
            }
        }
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
            Link::Direct { calls, .. } => {
                let _ = calls.send(call);
                self.drive();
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
            Link::Direct { .. } => {
                self.drive();
                drop(reply);
            }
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
        if let Link::Direct { session, .. } = &self.0.link {
            let mut direct = session.try_lock().expect("nobody waits on the session");
            direct.stream.actor = Some(actor);
        }
    }
}

/// Where an agent's conversation can go back to. The agent stays idle until
/// this is committed or dropped.
pub struct RewindOffer {
    client: SessionClient,
    agent: AgentId,
    rewind: u64,
    targets: Vec<RewindTarget>,
    open: bool,
}

impl RewindOffer {
    pub fn agent_id(&self) -> AgentId {
        self.agent
    }

    pub fn targets(&self) -> &[RewindTarget] {
        &self.targets
    }

    /// Resolves once the projection has the outcome.
    pub fn commit(
        mut self,
        target: usize,
    ) -> impl Future<Output = Result<RewindResult, String>> + Send + 'static {
        self.open = false;
        let commit = RewindCommit {
            session_id: self.client.0.session_id.clone(),
            rewind: self.rewind,
            target,
        };
        let answer = self.client.request(REWIND_COMMIT, &commit);
        self.client.clone().answered(answer)
    }
}

impl Drop for RewindOffer {
    fn drop(&mut self) {
        if self.open {
            let session_id = self.client.0.session_id.clone();
            let rewind = self.rewind;
            self.client
                .tell(REWIND_CANCEL, &RewindCancel { session_id, rewind });
        }
    }
}
