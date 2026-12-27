//! One place that turns agent events into autocmds. Lifecycle and compaction
//! events come from the graph itself, tool events from the session's stream,
//! so a plugin sees the same events for every agent, children included,
//! whichever way makima was started. [`observe`] merges the two for a session
//! with a frontend; a headless run reads its stream itself and calls
//! [`dispatch`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::mem;

use futures_lite::future::or;
use makima_agent::manager::GraphEvents;
use makima_agent::session::{SessionEvent, SessionSubscription};
use makima_agent::{
    ActorEvent, AgentEvent, AgentId, AgentManagerHandle, AgentRef, Answers, CallRef, DoneReason,
    Envelope, TurnId, TurnOutcome,
};
use serde_json::{Value, json};

use mlua::Lua;

use crate::EventHandle;
use crate::api::agent::{origin_json, result_json, selection_json};
use crate::runtime::{HostId, Request, RequestTx};
use crate::session_snapshot::messages_json;
use crate::tool_calls::ToolCallLog;

pub const TURN_START_EVENT: &str = "TurnStart";
pub const TURN_END_EVENT: &str = "TurnEnd";
pub const AGENT_IDLE_EVENT: &str = "AgentIdle";
pub const AGENT_CLOSED_EVENT: &str = "AgentClosed";
pub const CONFIG_CHANGED_EVENT: &str = "ConfigChanged";
pub const COMPACTION_STARTED_EVENT: &str = "CompactionStarted";
pub const COMPACTION_DONE_EVENT: &str = "CompactionDone";
pub const TOOL_START_EVENT: &str = "ToolStart";
pub const TOOL_DONE_EVENT: &str = "ToolDone";
pub const SESSION_CWD_CHANGED_EVENT: &str = "SessionCwdChanged";
/// The call that made the one an event is about. Not `parent_id`, which every
/// agent event has for the parent of the agent.
const PARENT_TOOL_ID_KEY: &str = "parent_tool_id";
/// Set when the call ended after its turn, in the background.
const BACKGROUND_KEY: &str = "background";

/// Fires the autocmd for one envelope a frontend read from {root}'s graph.
pub fn dispatch(handle: &EventHandle, root: &AgentRef, envelope: &Envelope) {
    if let Some((event, data)) = envelope_autocmd(&envelope.event) {
        handle.fire_agent_autocmd(event, envelope_agent(root, envelope), data);
    }
}

fn envelope_agent(root: &AgentRef, envelope: &Envelope) -> AgentRef {
    match &envelope.subagent {
        Some(subagent) => root.manager().reference(subagent.agent_id),
        None => root.clone(),
    }
}

/// The stream of the session that {root} leads.
pub(crate) struct ToolEvents {
    pub(crate) root: AgentRef,
    pub(crate) events: SessionSubscription,
    pub(crate) log: ToolCallLog,
}

/// Fires the autocmds of every agent in {manager}'s graph until the graph is
/// dropped or the host stops: those of its lifecycle, and with {tools} those
/// of its tools too. Observing a graph twice is a no-op.
pub(crate) fn observe(lua: &Lua, manager: &AgentManagerHandle, tools: Option<ToolEvents>) {
    let (Some(host), Some(tx)) = (
        lua.app_data_ref::<HostId>(),
        lua.app_data_ref::<RequestTx>(),
    ) else {
        return;
    };
    let graph = manager.subscribe_events(host.0);
    if graph.is_none() && tools.is_none() {
        return;
    }
    let tx = tx.0.clone();
    smol::spawn(async move {
        let mut feed = Feed {
            graph,
            tools,
            merge: Merge::default(),
        };
        while let Some(events) = feed.next().await {
            for (agent, event) in events {
                let fired = match event {
                    Observed::Actor(event) => actor_autocmd(*event),
                    Observed::Tool(event) => envelope_autocmd(&event),
                };
                let Some((name, data)) = fired else {
                    continue;
                };
                let request = Request::FireAutocmd {
                    event: name.to_owned(),
                    data,
                    agent: Some(agent),
                };
                if tx.send_async(request).await.is_err() {
                    return;
                }
            }
        }
    })
    .detach();
}

enum Observed {
    Actor(Box<ActorEvent>),
    Tool(Box<AgentEvent>),
}

struct Feed {
    /// `None` when the lifecycle autocmds of the graph fire already, because a
    /// plugin listened to one of its agents before the session was opened.
    graph: Option<GraphEvents>,
    tools: Option<ToolEvents>,
    merge: Merge,
}

impl Feed {
    /// The next events in the order they happened, or `None` once the graph
    /// is gone.
    async fn next(&mut self) -> Option<Vec<(AgentRef, Observed)>> {
        enum Woken {
            Graph(Option<(AgentRef, ActorEvent)>),
            Tools(Option<SessionEvent>),
        }
        let Self {
            graph,
            tools,
            merge,
        } = self;
        let woken = match (&*graph, &*tools) {
            (Some(graph), Some(tools)) => {
                or(async { Woken::Graph(graph.recv().await) }, async {
                    Woken::Tools(tools.events.next().await)
                })
                .await
            }
            (Some(graph), None) => Woken::Graph(graph.recv().await),
            (None, Some(tools)) => Woken::Tools(tools.events.next().await),
            (None, None) => return None,
        };
        match woken {
            Woken::Graph(event) => merge.graph.push_back(event?),
            Woken::Tools(Some(SessionEvent::Agent(envelope))) => {
                if let Some(tools) = tools {
                    merge.push_tool(tools, envelope);
                }
            }
            Woken::Tools(None) => *tools = None,
        }
        Some(merge.settle(
            || graph.as_ref()?.try_recv(),
            || {
                let tools = tools.as_ref()?;
                let SessionEvent::Agent(envelope) = tools.events.try_next()?;
                Some((tools, envelope))
            },
        ))
    }
}

struct ToolEvent {
    agent: AgentRef,
    turn: Option<TurnId>,
    is_background: bool,
    event: Box<AgentEvent>,
}

/// Puts the events of a graph and of its session's stream in one order. The
/// two are separate queues, but a turn starts in the graph before anything of
/// it is streamed, and ends there only after.
#[derive(Default)]
struct Merge {
    graph: VecDeque<(AgentRef, ActorEvent)>,
    tools: Vec<ToolEvent>,
    started: HashSet<TurnId>,
    latest: HashMap<AgentId, TurnId>,
    /// The calls that left their turn and have not ended.
    moved: HashSet<String>,
}

impl Merge {
    fn push_tool(&mut self, tools: &ToolEvents, envelope: Envelope) {
        let journal = tools.root.manager().journal();
        tools.log.record(&envelope.event, &journal.projection());
        let is_background = self.note_background(&envelope.event);
        if !fires(&envelope.event) {
            return;
        }
        self.tools.push(ToolEvent {
            is_background,
            agent: envelope_agent(&tools.root, &envelope),
            turn: envelope
                .identity
                .and_then(|identity| identity.kind.turn_id()),
            event: Box::new(envelope.event),
        });
    }

    /// Whether {event} is about a call that left its turn, or one under it.
    /// Asked as events arrive, since the end of a call forgets it.
    fn note_background(&mut self, event: &AgentEvent) -> bool {
        match event {
            AgentEvent::ToolMoved { call, .. } => {
                self.moved.insert(call.id.clone());
                true
            }
            AgentEvent::ToolDone(done) if done.answers == Answers::Background => {
                self.moved.remove(&done.call.id);
                true
            }
            event => event
                .call()
                .is_some_and(|call| self.moved.contains(&call.root)),
        }
    }

    fn settle<'a>(
        &mut self,
        mut graph: impl FnMut() -> Option<(AgentRef, ActorEvent)>,
        mut tools: impl FnMut() -> Option<(&'a ToolEvents, Envelope)>,
    ) -> Vec<(AgentRef, Observed)> {
        // The graph goes first, so what was streamed before one of its
        // events is in the other queue by then.
        self.graph.extend(std::iter::from_fn(&mut graph));
        let mut due = self.graph.len();
        while let Some((source, envelope)) = tools() {
            self.push_tool(source, envelope);
        }
        // A turn may have started and streamed between the two.
        if self.tools.iter().any(|tool| !self.has_started(tool)) {
            self.graph.extend(std::iter::from_fn(&mut graph));
            due = due.max(
                self.graph
                    .iter()
                    .rposition(|(_, event)| {
                        matches!(event, ActorEvent::Start { turn_id, .. }
                    if self.tools.iter().any(|tool| tool.turn == Some(*turn_id)))
                    })
                    .map_or(0, |last| last + 1),
            );
        }

        let mut ordered = Vec::new();
        self.take_started(&mut ordered);
        for (agent, event) in self.graph.drain(..due).collect::<Vec<_>>() {
            let start = match &event {
                ActorEvent::Start { turn_id, .. } => Some(*turn_id),
                _ => None,
            };
            if let Some(turn) = start {
                self.started.insert(turn);
                self.latest.insert(agent.id(), turn);
            }
            ordered.push((agent, Observed::Actor(Box::new(event))));
            if start.is_some() {
                self.take_started(&mut ordered);
            }
        }
        // Of turns that nobody announced, such as a temporary agent's.
        ordered.extend(
            self.tools
                .drain(..)
                .map(|tool| (tool.agent, Observed::Tool(tool.event))),
        );
        ordered
    }

    fn has_started(&self, tool: &ToolEvent) -> bool {
        tool.turn.is_none_or(|turn| self.started.contains(&turn))
    }

    /// Moves out what belongs to turns already started, except for leftovers
    /// of a turn the agent has moved on from. A call in the background goes on
    /// after its turn, so it is no leftover.
    fn take_started(&mut self, ordered: &mut Vec<(AgentRef, Observed)>) {
        let (started, waiting): (Vec<_>, Vec<_>) = mem::take(&mut self.tools)
            .into_iter()
            .partition(|tool| self.has_started(tool));
        self.tools = waiting;
        ordered.extend(
            started
                .into_iter()
                .filter(|tool| {
                    tool.is_background
                        || tool
                            .turn
                            .is_none_or(|turn| self.latest.get(&tool.agent.id()) == Some(&turn))
                })
                .map(|tool| (tool.agent, Observed::Tool(tool.event))),
        );
    }
}

fn fires(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::ToolStart(_) | AgentEvent::ToolDone(_) | AgentEvent::CompactionStarted { .. }
    )
}

fn add_parent(data: &mut Value, call: &CallRef) {
    if let Some(parent) = &call.parent {
        data[PARENT_TOOL_ID_KEY] = json!(parent);
    }
}

fn envelope_autocmd(event: &AgentEvent) -> Option<(&'static str, Value)> {
    match event {
        AgentEvent::ToolStart(e) => {
            let mut data = json!({ "tool_id": e.call.id, "tool": e.tool, "summary": e.summary });
            add_parent(&mut data, &e.call);
            Some((TOOL_START_EVENT, data))
        }
        AgentEvent::ToolDone(e) => {
            let mut data = json!({
                "tool_id": e.call.id,
                "tool": e.tool,
                "is_error": e.is_error,
                "bytes": e.output.text_len(),
            });
            add_parent(&mut data, &e.call);
            if e.answers == Answers::Background {
                data[BACKGROUND_KEY] = json!(true);
            }
            if let Some(run) = &e.run {
                data["input"] = Value::clone(&run.input);
                data["duration_ms"] = json!(run.duration.as_millis() as u64);
            }
            Some((TOOL_DONE_EVENT, data))
        }
        AgentEvent::CompactionStarted {
            strategy,
            context_size,
            context_window,
        } => Some((
            COMPACTION_STARTED_EVENT,
            json!({
                "strategy": strategy,
                "context_size": context_size,
                "context_window": context_window,
            }),
        )),
        _ => None,
    }
}

fn actor_autocmd(event: ActorEvent) -> Option<(&'static str, Value)> {
    match event {
        ActorEvent::Start {
            turn_id,
            provenance,
            config,
            text,
            ..
        } => Some((
            TURN_START_EVENT,
            json!({
                "turn_id": turn_id.to_string(),
                "origin": origin_json(&provenance),
                "selection": config.map(|commit| selection_json(&commit.config)),
                "text": text,
            }),
        )),
        ActorEvent::End { result, started } => {
            let mut data = result_json(&result);
            data["started"] = started.into();
            let outcome = &result.outcome;
            if let TurnOutcome::Completed { reason, .. } = outcome {
                data["reason"] = turn_end_reason(*reason)?.into();
            }
            data["cost"] = json!(outcome.cost());
            data["list_cost"] = json!(outcome.list_cost());
            data["context_size"] = outcome.context_size().into();
            data["context_window"] = outcome.context_window().into();
            data["num_turns"] = outcome.num_turns().into();
            Some((TURN_END_EVENT, data))
        }
        // A config-only commit passes through idle too, and an AgentIdle
        // callback that changes config would otherwise wake itself forever.
        ActorEvent::Idle { settled, .. } => {
            settled.map(|work| (AGENT_IDLE_EVENT, json!({ "settled": work.presentation_id })))
        }
        ActorEvent::Config(commit) => Some((
            CONFIG_CHANGED_EVENT,
            json!({
                "generation": commit.generation,
                "selection": selection_json(&commit.config),
                "mode": commit.config.mode.id().key(),
            }),
        )),
        ActorEvent::CompactionDone {
            status,
            context_size,
            messages,
            error,
        } => Some((
            COMPACTION_DONE_EVENT,
            json!({
                "status": status.as_str(),
                "context_size": context_size,
                "messages": messages.map(|messages| messages_json(&messages, None)),
                "error": error,
            }),
        )),
        ActorEvent::Close { lifecycle, .. } => Some((
            AGENT_CLOSED_EVENT,
            json!({ "lifecycle": format!("{lifecycle:?}").to_lowercase() }),
        )),
        _ => None,
    }
}

/// Nothing for a manual `/compact`: it closes a run without ending a turn, and
/// a goal loop hearing TurnEnd there would inject "continue" mid cleanup.
fn turn_end_reason(reason: DoneReason) -> Option<&'static str> {
    match reason {
        DoneReason::EndTurn => Some("finished"),
        DoneReason::MaxTokens => Some("max_tokens"),
        DoneReason::MaxTurns => Some("max_turns"),
        DoneReason::Compact => None,
    }
}

#[cfg(test)]
mod tests {
    use makima_agent::session::SessionEventPump;
    use makima_agent::test_util::MockBackend;
    use makima_agent::{
        ActorWorkIdentity, ActorWorkKind, AgentId, AgentLimits, CompactionStatus, ToolDoneEvent,
        ToolOutput, ToolRun, ToolStartEvent, TurnCancellationReason, TurnFailure, TurnFailureKind,
        TurnId, TurnProvenance, TurnResult,
    };
    use std::sync::Arc;
    use std::time::Duration;

    use makima_providers::{Message, TokenUsage};
    use test_case::test_case;

    use super::*;

    const DIAGNOSTIC: &str = "turn diagnostic";
    const CONTEXT_SIZE: u32 = 1_234;
    const PRESENTATION: u64 = 1;

    fn ended(outcome: TurnOutcome) -> ActorEvent {
        ActorEvent::End {
            result: TurnResult {
                outcome,
                text: String::new(),
                output: Vec::new(),
                provenance: TurnProvenance::default(),
                duration_ms: 0,
                background_calls: Vec::new(),
            },
            started: true,
        }
    }

    fn failed(kind: TurnFailureKind) -> TurnOutcome {
        TurnOutcome::failed(
            AgentId::generate(),
            TurnId::generate(),
            TokenUsage::default(),
            1,
            TurnFailure {
                kind,
                diagnostic: DIAGNOSTIC.into(),
                user_message: String::new(),
                retryable: false,
            },
        )
    }

    fn completed_turn(reason: DoneReason) -> ActorEvent {
        ended(TurnOutcome::Completed {
            agent_id: AgentId::generate(),
            turn_id: TurnId::generate(),
            usage: TokenUsage {
                input: 1_000,
                output: 500,
                ..Default::default()
            },
            cost: Some(0.05),
            list_cost: Some(0.25),
            context_size: 12_000,
            context_window: 200_000,
            measured_tip: None,
            request_end: None,
            num_turns: 4,
            reason,
        })
    }

    #[test_case(failed(TurnFailureKind::ContextOverflow), "context_overflow", Some(DIAGNOSTIC) ; "context_overflow")]
    #[test_case(failed(TurnFailureKind::Aborted), "aborted", Some(DIAGNOSTIC) ; "aborted")]
    #[test_case(failed(TurnFailureKind::Provider), "provider", Some(DIAGNOSTIC) ; "provider")]
    #[test_case(failed(TurnFailureKind::Authentication), "provider", Some(DIAGNOSTIC) ; "authentication")]
    #[test_case(failed(TurnFailureKind::Timeout), "provider", Some(DIAGNOSTIC) ; "timeout")]
    #[test_case(failed(TurnFailureKind::Tool), "tool", Some(DIAGNOSTIC) ; "tool")]
    #[test_case(failed(TurnFailureKind::Compaction), "compaction", Some(DIAGNOSTIC) ; "compaction")]
    #[test_case(failed(TurnFailureKind::Transport), "internal", Some(DIAGNOSTIC) ; "transport")]
    #[test_case(failed(TurnFailureKind::InvalidResponse), "internal", Some(DIAGNOSTIC) ; "invalid_response")]
    #[test_case(failed(TurnFailureKind::Internal), "internal", Some(DIAGNOSTIC) ; "internal")]
    #[test_case(TurnOutcome::cancelled(AgentId::generate(), TurnId::generate(), TokenUsage::default(), 1, TurnCancellationReason::User), "cancelled", None ; "cancelled")]
    fn turn_end_error_has_kind(outcome: TurnOutcome, kind: &str, message: Option<&str>) {
        let (_, data) = actor_autocmd(ended(outcome)).unwrap();
        assert_eq!(data["error"]["kind"], kind);
        assert_eq!(data["error"]["message"].as_str(), message);
    }

    #[test_case(DoneReason::EndTurn, Some("finished") ; "finished")]
    #[test_case(DoneReason::MaxTokens, Some("max_tokens") ; "max_tokens")]
    #[test_case(DoneReason::MaxTurns, Some("max_turns") ; "max_turns")]
    #[test_case(DoneReason::Compact, None ; "manual_compact_is_not_a_turn")]
    fn done_maps_to_a_turn_end_reason(reason: DoneReason, expected: Option<&str>) {
        let fired = actor_autocmd(completed_turn(reason));
        let got = fired
            .as_ref()
            .map(|(event, data)| (*event, data["reason"].as_str().unwrap_or_default()));
        assert_eq!(got, expected.map(|reason| (TURN_END_EVENT, reason)));
    }

    /// Every compaction, idle or in a turn, reports through CompactionDone,
    /// failure included.
    #[test_case(CompactionStatus::Completed, Some(CONTEXT_SIZE), "completed" ; "completed")]
    #[test_case(CompactionStatus::Failed, None, "failed" ; "failed")]
    #[test_case(CompactionStatus::Cancelled, None, "cancelled" ; "cancelled")]
    fn compaction_fires_compaction_done(
        status: CompactionStatus,
        context_size: Option<u32>,
        expected: &str,
    ) {
        let installed = vec![Message::user(SUMMARY.into())];
        let (event, data) = actor_autocmd(ActorEvent::CompactionDone {
            status,
            context_size,
            messages: Some(Arc::new(installed.clone())),
            error: None,
        })
        .unwrap();
        assert_eq!(event, COMPACTION_DONE_EVENT);
        assert_eq!(data["status"], expected);
        assert_eq!(data["context_size"], json!(context_size));
        assert_eq!(data["messages"], json!(installed));
        assert!(
            envelope_autocmd(&AgentEvent::CompactionDone {
                status,
                context_size,
                summary: None,
                error: None,
                cost: None,
                reported: false,
            })
            .is_none()
        );
    }

    #[test]
    fn compaction_start_fires_compaction_started() {
        const STRATEGY: &str = "summary";
        const WINDOW: u32 = 200_000;
        let (event, data) = envelope_autocmd(&AgentEvent::CompactionStarted {
            strategy: STRATEGY.into(),
            context_size: CONTEXT_SIZE,
            context_window: WINDOW,
        })
        .unwrap();
        assert_eq!(event, COMPACTION_STARTED_EVENT);
        assert_eq!(
            data,
            json!({ "strategy": STRATEGY, "context_size": CONTEXT_SIZE, "context_window": WINDOW })
        );
    }

    const PARENT_ID: &str = "tool-parent";
    const TOOL_ID: &str = "t1";
    const TOOL_NAME: &str = "bash";
    const CALL_DURATION: Duration = Duration::from_millis(1500);
    const TOOL_COMMAND: &str = "cargo test";
    const TOOL_OUTPUT: &str = "ok";
    const SUMMARY: &str = "the summary";
    const PROMPT: &str = "fix the build";

    #[test]
    fn tool_start_carries_the_header_summary() {
        let (event, data) = envelope_autocmd(&AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: TOOL_ID.into(),
            tool: TOOL_NAME.into(),
            summary: TOOL_COMMAND.into(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            children: None,
        })))
        .unwrap();
        assert_eq!(event, TOOL_START_EVENT);
        assert_eq!(
            data,
            json!({ "tool_id": TOOL_ID, "tool": TOOL_NAME, "summary": TOOL_COMMAND })
        );
    }

    /// A plugin that counts calls has to tell those of the model from those
    /// that a tool made, and a late end from one the turn waited for.
    #[test]
    fn tool_events_say_who_made_the_call_and_who_it_answers() {
        let call = CallRef::outermost(PARENT_ID).child(TOOL_ID.into());
        let done = ToolDoneEvent {
            answers: Answers::Background,
            ..ToolDoneEvent::failed(call.clone(), TOOL_NAME, TOOL_OUTPUT)
        };
        let (_, data) = envelope_autocmd(&AgentEvent::ToolDone(Box::new(done))).unwrap();
        assert_eq!(data[PARENT_TOOL_ID_KEY], PARENT_ID);
        assert_eq!(data[BACKGROUND_KEY], true);

        let done = ToolDoneEvent::failed(TOOL_ID, TOOL_NAME, TOOL_OUTPUT);
        let (_, data) = envelope_autocmd(&AgentEvent::ToolDone(Box::new(done))).unwrap();
        assert!(data.get(PARENT_TOOL_ID_KEY).is_none());
        assert!(data.get(BACKGROUND_KEY).is_none());
    }

    /// A budget plugin charges what ran, so a call that never started has no
    /// input or duration to charge.
    #[test_case(true ; "ran")]
    #[test_case(false ; "never_started")]
    fn tool_done_carries_the_call_only_when_it_ran(ran: bool) {
        let input = json!({ "command": TOOL_COMMAND });
        let (event, data) = envelope_autocmd(&AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            call: TOOL_ID.into(),
            tool: TOOL_NAME.into(),
            output: ToolOutput::Plain(TOOL_OUTPUT.to_owned().into()),
            is_error: !ran,
            annotation: None,
            written_path: None,
            run: ran.then(|| ToolRun {
                input: Arc::new(input.clone()),
                duration: CALL_DURATION,
            }),
            cut_short: false,
            answers: Answers::Turn,
        })))
        .unwrap();
        assert_eq!(event, TOOL_DONE_EVENT);
        let mut expected = json!({
            "tool_id": TOOL_ID,
            "tool": TOOL_NAME,
            "is_error": !ran,
            "bytes": TOOL_OUTPUT.len(),
        });
        if ran {
            expected["input"] = input;
            expected["duration_ms"] = json!(CALL_DURATION.as_millis() as u64);
        }
        assert_eq!(data, expected);
    }

    #[test]
    fn turn_start_carries_the_message_that_started_it() {
        let (name, data) = actor_autocmd(ActorEvent::Start {
            agent_id: AgentId::generate(),
            turn_id: TurnId::generate(),
            provenance: TurnProvenance::default(),
            config: None,
            text: PROMPT.into(),
        })
        .unwrap();
        assert_eq!(name, TURN_START_EVENT);
        assert_eq!(data["text"], PROMPT);
    }

    struct Streams {
        tools: ToolEvents,
        graph: VecDeque<(AgentRef, ActorEvent)>,
        streamed: VecDeque<Envelope>,
        merge: Merge,
    }

    impl Streams {
        fn new() -> Self {
            let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let root = smol::block_on(manager.create_root(
                Vec::new(),
                None,
                Box::new(MockBackend::STRICT),
            ))
            .unwrap();
            let (_, raw) = flume::unbounded();
            Self {
                tools: ToolEvents {
                    root,
                    events: SessionEventPump::new(raw).subscribe(),
                    log: ToolCallLog::default(),
                },
                graph: VecDeque::new(),
                streamed: VecDeque::new(),
                merge: Merge::default(),
            }
        }

        fn started(&self, turn_id: TurnId) -> (AgentRef, ActorEvent) {
            let agent = self.tools.root.clone();
            let event = ActorEvent::Start {
                agent_id: agent.id(),
                turn_id,
                provenance: TurnProvenance::default(),
                config: None,
                text: PROMPT.into(),
            };
            (agent, event)
        }

        fn ended(&self) -> (AgentRef, ActorEvent) {
            (self.tools.root.clone(), completed_turn(DoneReason::EndTurn))
        }

        fn called(&self, turn_id: TurnId, id: &str) -> [Envelope; 2] {
            let call = CallRef::outermost(id);
            [
                self.envelope(turn_id, start(call.clone())),
                self.envelope(turn_id, done(call, Answers::Turn)),
            ]
        }

        fn envelope(&self, turn_id: TurnId, event: AgentEvent) -> Envelope {
            let identity = Some(ActorWorkIdentity::new(
                self.tools.root.id(),
                ActorWorkKind::Turn {
                    operation_id: 0,
                    turn_id,
                },
                0,
            ));
            Envelope {
                event,
                subagent: None,
                identity,
            }
        }

        /// The autocmds of all that is queued, with the call of a tool's.
        fn settle(&mut self) -> Vec<String> {
            let Self {
                tools,
                graph,
                streamed,
                merge,
            } = self;
            names(merge.settle(
                || graph.pop_front(),
                || Some((&*tools, streamed.pop_front()?)),
            ))
        }
    }

    fn start(call: CallRef) -> AgentEvent {
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call,
            tool: TOOL_NAME.into(),
            summary: String::new(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            children: None,
        }))
    }

    fn done(call: CallRef, answers: Answers) -> AgentEvent {
        AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            is_error: false,
            answers,
            ..ToolDoneEvent::failed(call, TOOL_NAME, TOOL_OUTPUT)
        }))
    }

    fn names(events: Vec<(AgentRef, Observed)>) -> Vec<String> {
        events
            .into_iter()
            .filter_map(|(_, event)| {
                let (name, data) = match event {
                    Observed::Actor(event) => actor_autocmd(*event),
                    Observed::Tool(event) => envelope_autocmd(&event),
                }?;
                Some(match data["tool_id"].as_str() {
                    Some(id) => format!("{name} {id}"),
                    None => name.to_owned(),
                })
            })
            .collect()
    }

    /// Two whole turns that nobody has looked at yet still come out in the
    /// order they ran.
    #[test]
    fn tool_autocmds_stay_inside_their_turn() {
        let mut streams = Streams::new();
        for id in ["a", "b"] {
            let turn = TurnId::generate();
            let start = streams.started(turn);
            let end = streams.ended();
            streams.graph.extend([start, end]);
            let calls = streams.called(turn, id);
            streams.streamed.extend(calls);
        }
        assert_eq!(
            streams.settle(),
            [
                "TurnStart",
                "ToolStart a",
                "ToolDone a",
                "TurnEnd",
                "TurnStart",
                "ToolStart b",
                "ToolDone b",
                "TurnEnd",
            ]
        );
    }

    /// The turn starts and streams after the graph was read, before the
    /// stream is.
    #[test]
    fn a_turn_that_starts_while_reading_still_starts_first() {
        let mut streams = Streams::new();
        let turn = TurnId::generate();
        let mut late = Some(streams.started(turn));
        let mut reads = 0;
        let mut calls = VecDeque::from(streams.called(turn, "a"));
        let ordered = streams.merge.settle(
            || {
                reads += 1;
                if reads == 1 { None } else { late.take() }
            },
            || Some((&streams.tools, calls.pop_front()?)),
        );
        assert_eq!(names(ordered), ["TurnStart", "ToolStart a", "ToolDone a"]);
    }

    #[test]
    fn a_leftover_of_an_earlier_turn_fires_nothing() {
        let mut streams = Streams::new();
        let (earlier, current) = (TurnId::generate(), TurnId::generate());
        for turn in [earlier, current] {
            let start = streams.started(turn);
            streams.graph.push_back(start);
        }
        assert_eq!(streams.settle(), ["TurnStart", "TurnStart"]);
        let stale = streams.called(earlier, "stale");
        streams.streamed.extend(stale);
        assert_eq!(streams.settle(), Vec::<String>::new());
    }

    /// All in one batch, so the end of the moved call is known before the calls
    /// under it are looked at.
    #[test]
    fn a_call_in_the_background_fires_during_a_later_turn() {
        let mut streams = Streams::new();
        let (earlier, current) = (TurnId::generate(), TurnId::generate());
        let moved = CallRef::outermost("moved");
        let nested = moved.child("nested".into());

        let turn = streams.started(earlier);
        streams.graph.push_back(turn);
        let went = [
            start(moved.clone()),
            AgentEvent::ToolMoved {
                call: moved.clone(),
                tool: TOOL_NAME.into(),
                summary: String::new(),
            },
        ]
        .map(|event| streams.envelope(earlier, event));
        streams.streamed.extend(went);
        assert_eq!(streams.settle(), ["TurnStart", "ToolStart moved"]);

        let turn = streams.started(current);
        streams.graph.push_back(turn);
        assert_eq!(streams.settle(), ["TurnStart"]);
        let late = [
            start(nested.clone()),
            done(nested, Answers::Parent),
            done(moved, Answers::Background),
        ]
        .map(|event| streams.envelope(earlier, event));
        streams.streamed.extend(late);
        let stale = streams.called(earlier, "stale");
        streams.streamed.extend(stale);
        assert_eq!(
            streams.settle(),
            ["ToolStart nested", "ToolDone nested", "ToolDone moved"]
        );
        assert!(streams.merge.moved.is_empty());
    }

    /// Temporary agents stay out of the graph's events.
    #[test]
    fn a_tool_of_an_unannounced_turn_still_fires() {
        let mut streams = Streams::new();
        let calls = streams.called(TurnId::generate(), "a");
        streams.streamed.extend(calls);
        assert_eq!(streams.settle(), ["ToolStart a", "ToolDone a"]);
    }

    /// Idle after a config-only commit settles no work.
    #[test_case(Some(PRESENTATION) ; "after_work")]
    #[test_case(None ; "after_a_config_change")]
    fn agent_idle_fires_only_for_settled_work(presentation: Option<u64>) {
        let agent_id = AgentId::generate();
        let settled = presentation.map(|presentation| {
            ActorWorkIdentity::new(
                agent_id,
                ActorWorkKind::Control { operation_id: 0 },
                presentation,
            )
        });
        let fired = actor_autocmd(ActorEvent::Idle { agent_id, settled });
        let expected =
            presentation.map(|presentation| (AGENT_IDLE_EVENT, json!({ "settled": presentation })));
        assert_eq!(fired, expected);
    }

    #[test_case(true ; "ran")]
    #[test_case(false ; "never_started")]
    fn turn_end_says_whether_the_turn_started(ran: bool) {
        let mut event = ended(failed(TurnFailureKind::Internal));
        if let ActorEvent::End { started, .. } = &mut event {
            *started = ran;
        }
        let (_, data) = actor_autocmd(event).unwrap();
        assert_eq!(data["started"], ran);
    }

    /// A budget watchdog reads the whole bill off this one payload, so the keys
    /// it charges against have to survive refactors.
    #[test]
    fn turn_end_carries_the_turn_totals() {
        let (_, data) = actor_autocmd(completed_turn(DoneReason::EndTurn)).unwrap();
        assert_eq!(data["usage"]["input_tokens"], 1_000);
        assert_eq!(data["status"], "completed");
        assert_eq!(data["cost"], 0.05);
        assert_eq!(data["list_cost"], 0.25);
        assert_eq!(data["context_size"], 12_000);
        assert_eq!(data["context_window"], 200_000);
        assert_eq!(data["num_turns"], 4);
    }
}
