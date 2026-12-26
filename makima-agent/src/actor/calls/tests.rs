use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures_lite::future;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_providers::provider::BoxFuture;
use makima_providers::{
    ContentBlock, Message, PreparedProvider, Role, StopReason, StreamResponse, TokenUsage,
};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointClaim;
use makima_storage::session_state::{
    SessionStateView, StateChange, StoredAgentLifecycle, StoredAgentRecord, StoredCall,
    StoredCallOp, StoredCallResult, StoredCallStatus, StoredTurnOrigin,
};
use makima_storage::sessions::load_jsonl;
use makima_storage::test_util::test_record;
use serde_json::{Value, json};
use test_case::test_case;

use super::{AgentCall, RegisteredCall, change};
use crate::agent::test_support::{Captured, MockProvider};
use crate::agent::tool_dispatch::{HOOK_CUT_OFF, NOT_FINISHED, USER_BACKGROUND_RECEIPT};
use crate::agent::{RESTART_TOOL_INTERRUPTION, UNAVAILABLE_RESULT};
use crate::calls::{CallScope, ModelCall, MovedBy};
use crate::headless::tests::interactive_params;
use crate::headless::{InteractiveHandle, spawn_interactive_with_binding};
use crate::journal::{JournalChange, JournalCommit, SessionJournal};
use crate::manager::{
    ManagerError, ReactivationError, ResidentAgent, SpawnPublication, UsageLedger, WakeError,
};
use crate::session::recovery::RecoveryCandidate;
use crate::session::writer::{SessionWriter, StoredSession};
use crate::test_util::{HANG_GUARD, MockBackend};
use crate::tools::test_support::{AskedHook, AskingHook, stub_ctx};
use crate::tools::{ToolAudience, ToolRegistry, local_tool};
use crate::{
    ActorBackend, AgentActorHandle, AgentInput, AgentManagerHandle, AgentMetadata, AgentMode,
    AgentRef, CancelToken, EffectiveAgentConfig, RunSettings, TurnOutcome, TurnTicket,
};

const TOOL: &str = "gated";
const OUTPUT: &str = "gated output";
const FAILURE: &str = "gated failure";
const PANIC: &str = "gated panic";
const FILTERED: &str = "what the hook left";
const REPLY: &str = "noted";
const PROMPT: &str = "start the work";
const CALL: &str = "call";
const PREFIX: &str = "[background]";
const RECEIPT: &str = "Its result will arrive as a message when it finishes.";
const SETTLE_TIMEOUT: &str = "background call did not settle";
/// More than the mailbox held before results had an owner.
const MANY: usize = 101;

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    Success,
    Failure,
    Panic,
    Stopped,
}

/// A root agent whose tool runs until the test ends the call it started.
struct Root {
    _directory: tempfile::TempDir,
    state: StateDir,
    session: MakimaId,
    journal: Arc<SessionJournal>,
    handle: InteractiveHandle,
    registry: Arc<ToolRegistry>,
    actor: AgentActorHandle,
    requests: flume::Receiver<Captured>,
    started: flume::Receiver<()>,
    ends: HashMap<u64, flume::Sender<End>>,
}

/// The session's records as the log of one line each.
fn log(state: &StateDir, session: MakimaId) -> Vec<u8> {
    state
        .store()
        .unwrap()
        .load_all(&session.to_string())
        .unwrap()
        .into_iter()
        .flat_map(|record| [record.payload.into_bytes(), b"\n".to_vec()])
        .flatten()
        .collect()
}

fn accept_all_claims() -> CheckpointClaim {
    Arc::new(|publication| {
        assert!(publication.try_publish());
        Ok(())
    })
}

async fn bounded<F: Future>(future: F) -> F::Output {
    future::or(future, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{SETTLE_TIMEOUT}");
    })
    .await
}

/// One reply that calls the tool with each of {inputs}. The call ids are the
/// `n` of the input.
fn calls(inputs: impl IntoIterator<Item = Value>) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: inputs
                .into_iter()
                .map(|input| ContentBlock::tool_use(input["n"].to_string(), TOOL, input))
                .collect(),
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::ToolUse),
    }
}

fn reply() -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text { text: REPLY.into() }],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::EndTurn),
    }
}

/// A call that moves itself to the background once it runs.
fn moves(n: usize) -> Value {
    json!({ "n": n, "moves": true })
}

fn stays(n: usize) -> Value {
    json!({ "n": n })
}

impl Root {
    async fn new(replies: Vec<StreamResponse>, calls: usize) -> Self {
        let mut session = StoredSession::new(stub_ctx(&AgentMode::Build).model.id.clone(), ".");
        session.bind_root_id(AgentId::generate()).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        session.save(&state).unwrap();
        Self::open(session.id, &log(&state, session.id), replies, calls).await
    }

    /// Opens the session from its {log}, as a new process does.
    async fn open(
        session: MakimaId,
        log: &[u8],
        replies: Vec<StreamResponse>,
        calls: usize,
    ) -> Self {
        let (started_tx, started) = flume::unbounded();
        let mut ends = HashMap::new();
        let mut gates = HashMap::new();
        for n in 0..calls as u64 {
            let (end, gate) = flume::bounded(1);
            ends.insert(n, end);
            gates.insert(n, gate);
        }
        let tool = local_tool(ToolAudience::all(), move |input, ctx| {
            let started = started_tx.clone();
            let gate = gates[&input["n"].as_u64().unwrap()].clone();
            Box::pin(async move {
                if input["moves"] == true {
                    ctx.call.unwrap().move_home(MovedBy::Tool).unwrap();
                }
                started.send(()).unwrap();
                match ctx.cancel.race(gate.recv_async()).await {
                    Ok(Ok(End::Success)) => Ok(format!("{OUTPUT} {}", input["n"])),
                    // No hook and no stderr, unlike a real panic.
                    Ok(Ok(End::Panic)) => std::panic::resume_unwind(Box::new(PANIC)),
                    _ => Err(FAILURE.to_owned()),
                }
            })
        });
        let provider = MockProvider::replying_then(replies, reply);
        let requests = provider.requests.clone();
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let mut prefix: StoredSession = load_jsonl(log, &session.to_string()).unwrap();
        prefix.save(&state).unwrap();
        let stored = StoredSession::load(session, &state).unwrap();
        let writer = SessionWriter::open_session(&state, &stored).unwrap();
        let recovered = RecoveryCandidate::prepare_with_continuation(stored, true)
            .unwrap()
            .publish(&writer, Default::default(), accept_all_claims())
            .await
            .unwrap();
        let (stored, journal) = recovered.into_parts();
        let mut params = interactive_params(session, Vec::new());
        params.root_id = stored.root_agent_id();
        params.journal = Some(Arc::clone(&journal));
        params.local_tools = Arc::new(HashMap::from([(TOOL.to_owned(), tool)]));
        let registry = Arc::clone(&params.registry);
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(stored.history_snapshot()),
            None,
        );
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        Self {
            _directory: directory,
            state,
            session,
            journal,
            handle,
            registry,
            actor,
            requests,
            started,
            ends,
        }
    }

    async fn log(&self) -> Vec<u8> {
        bounded(self.journal.flush()).await.unwrap();
        log(&self.state, self.session)
    }

    /// Kills the process and opens the session again.
    async fn reopen(self) -> Self {
        let log = self.log().await;
        let session = self.session;
        self.finish().await;
        Self::open(session, &log, Vec::new(), 0).await
    }

    /// Saves dormant subagents, so that the session has them once reopened.
    fn add_subagents(&self, holders: &[Holder], change: Option<JournalChange>) {
        let agents: Vec<_> = holders.iter().map(|holder| holder.record.clone()).collect();
        self.journal
            .commit(JournalCommit {
                histories: agents
                    .iter()
                    .map(|agent| (agent.id, Default::default()))
                    .collect(),
                managed_histories: agents.iter().map(|agent| agent.id).collect(),
                agents,
                changes: holders
                    .iter()
                    .flat_map(Holder::changes)
                    .chain(change)
                    .collect(),
                ..Default::default()
            })
            .unwrap();
    }

    fn view(&self) -> SessionStateView {
        self.journal.snapshot().fold().unwrap()
    }

    async fn submit(&self) -> TurnTicket {
        let input = AgentInput::new(PROMPT.into(), Vec::new());
        bounded(self.handle.input_tx.admit(input)).await.unwrap()
    }

    /// Runs a turn to its end and waits for the {calls} it left running.
    async fn run_turn(&self, calls: usize) {
        let turn = self.submit().await;
        self.wait_started(calls).await;
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Completed { .. }
        ));
    }

    async fn wait_started(&self, calls: usize) {
        for _ in 0..calls {
            bounded(self.started.recv_async()).await.unwrap();
        }
    }

    /// Ends call {n} and waits until {waiting} results are queued.
    async fn end(&self, n: u64, end: End, waiting: usize) {
        self.ends[&n].send(end).unwrap();
        bounded(async {
            while self.actor.inner.state.lock_unpoisoned().deliveries.len() != waiting {
                future::yield_now().await;
            }
        })
        .await;
    }

    /// Ends call {n} while its turn still waits for another call.
    async fn end_before_receipt(&self, n: u64) {
        self.ends[&n].send(End::Success).unwrap();
        bounded(async {
            let ended = |call: &AgentCall| call.result.is_some();
            while !self
                .actor
                .inner
                .state
                .lock_unpoisoned()
                .calls
                .iter()
                .any(ended)
            {
                future::yield_now().await;
            }
        })
        .await;
    }

    async fn next_request(&self) -> Vec<Message> {
        bounded(self.requests.recv_async()).await.unwrap().messages
    }

    async fn settled(&self) {
        bounded(self.handle.manager.wait_settled()).await;
    }

    async fn finish(self) {
        bounded(self.handle.task.cancel()).await;
    }
}

async fn next_hook(hooks: &flume::Receiver<AskedHook>) -> AskedHook {
    bounded(hooks.recv_async()).await.unwrap()
}

/// What the calls in {messages} answered their turn, in order.
fn answers(messages: &[Message]) -> Vec<&str> {
    let blocks = messages.iter().flat_map(|message| &message.content);
    blocks
        .filter_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .collect()
}

/// The results of background calls in {messages}, in order.
fn results(messages: &[Message]) -> Vec<&str> {
    messages
        .iter()
        .filter(|message| message.is_observation())
        .filter_map(Message::user_text)
        .filter(|text| text.starts_with(PREFIX))
        .collect()
}

/// Whether {block} says that call 0 moved to the background.
fn is_receipt(block: &ContentBlock) -> bool {
    matches!(block, ContentBlock::ToolResult { tool_use_id, content, .. }
        if tool_use_id == "0" && content.contains(RECEIPT))
}

fn finished(n: usize) -> String {
    format!("{PREFIX} {TOOL} finished (call {n}, {TOOL}):\n{OUTPUT} {n}")
}

/// The session runner is the one that SDK mode and ACP use. Nothing but the
/// actor starts the turn here.
#[test_case(End::Success, "gated finished (call 0, gated):", OUTPUT; "success")]
#[test_case(End::Failure, "gated failed (call 0, gated):", FAILURE; "failure")]
#[test_case(End::Panic, "gated (call 0, gated) was lost before it could report a result:", PANIC; "panic")]
#[test_case(End::Stopped, "gated failed (call 0, gated):", FAILURE; "task_stop")]
fn the_end_of_a_call_wakes_an_idle_root_once(end: End, header: &str, output: &str) {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0)])], 1).await;
        root.run_turn(1).await;
        root.settled().await;
        assert_eq!(root.requests.drain().count(), 2);
        let manager = &root.handle.manager;
        assert_eq!(
            manager.active_agent_count(),
            1,
            "the call keeps its agent active"
        );

        if end == End::Stopped {
            manager.stop_call(root.actor.agent_id(), "0").unwrap();
        } else {
            root.ends[&0].send(end).unwrap();
        }

        let request = root.next_request().await;
        let [result] = results(&request)[..] else {
            panic!("{request:?}");
        };
        let (first_line, text) = result.split_once('\n').unwrap();
        assert_eq!(first_line, format!("{PREFIX} {header}"));
        assert!(text.contains(output), "{text}");
        root.settled().await;
        assert!(root.requests.is_empty());
        assert!(root.handle.mailbox.drain().is_empty());
        assert_eq!(manager.active_agent_count(), 0);
        root.finish().await;
    });
}

/// What `Ctrl+B` does: the call that started last moves, and its turn tells
/// the model that the user moved it.
#[test]
fn the_user_moves_the_call_that_started_last() {
    smol::block_on(async {
        let root = Root::new(vec![calls([stays(0), stays(1)])], 2).await;
        let turn = root.submit().await;
        root.wait_started(2).await;
        assert_eq!(root.handle.manager.move_latest_call(None).unwrap(), "1");
        root.ends[&0].send(End::Success).unwrap();
        bounded(turn.wait()).await;
        let request = root.requests.drain().last().unwrap().messages;
        let receipt = request
            .iter()
            .flat_map(|message| &message.content)
            .any(|block| {
                matches!(block, ContentBlock::ToolResult { tool_use_id, content, .. }
                if tool_use_id == "1" && content == USER_BACKGROUND_RECEIPT)
            });
        assert!(receipt, "{request:?}");

        root.ends[&1].send(End::Success).unwrap();
        let request = root.next_request().await;
        assert_eq!(results(&request), [finished(1)]);
        root.finish().await;
    });
}

#[test]
fn a_result_joins_the_turn_that_is_running() {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0)]), calls([stays(1)])], 2).await;
        let turn = root.submit().await;
        root.wait_started(2).await;
        root.end(0, End::Success, 1).await;
        assert!(turn.peek().is_none());
        assert_eq!(root.requests.drain().count(), 2);

        root.ends[&1].send(End::Success).unwrap();
        assert_eq!(results(&root.next_request().await), [finished(0)]);
        root.settled().await;
        assert_eq!(
            root.actor.latest_ticket().unwrap().turn_id(),
            turn.turn_id()
        );
        assert!(root.requests.is_empty());
        root.finish().await;
    });
}

/// The turn that one result starts can still run when the next call ends.
#[test]
fn a_result_joins_the_turn_another_result_started() {
    smol::block_on(async {
        let replies = vec![calls([moves(0), moves(1)]), reply(), calls([stays(2)])];
        let root = Root::new(replies, 3).await;
        root.run_turn(2).await;
        root.ends[&0].send(End::Success).unwrap();
        root.wait_started(1).await;
        let woken = root.actor.latest_ticket().unwrap();
        root.end(1, End::Success, 1).await;
        root.requests.drain();

        root.ends[&2].send(End::Success).unwrap();
        assert_eq!(
            results(&root.next_request().await),
            [finished(0), finished(1)]
        );
        root.settled().await;
        assert_eq!(
            root.actor.latest_ticket().unwrap().turn_id(),
            woken.turn_id()
        );
        root.finish().await;
    });
}

#[test]
fn a_turn_result_lists_the_calls_that_still_run() {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0), moves(1)]), reply()], 2).await;
        let turn = root.submit().await;
        root.wait_started(2).await;
        bounded(turn.wait()).await;
        let running = |turn: &TurnTicket| -> Vec<_> {
            let calls = turn.peek_result().unwrap().background_calls;
            calls.into_iter().map(|call| call.tool_use_id).collect()
        };
        assert_eq!(running(&turn), ["0", "1"]);

        root.requests.drain();
        root.ends[&0].send(End::Success).unwrap();
        root.next_request().await;
        root.settled().await;
        assert_eq!(running(&root.actor.latest_ticket().unwrap()), ["1"]);
        root.finish().await;
    });
}

/// The receipt waits for the other calls of its reply, so a call can end first.
#[test]
fn a_call_that_ends_before_its_receipt_is_saved_answers_after_it() {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0), stays(1)])], 2).await;
        let turn = root.submit().await;
        root.wait_started(2).await;
        root.end_before_receipt(0).await;
        assert!(turn.peek().is_none());
        assert_eq!(root.requests.drain().count(), 1);

        root.ends[&1].send(End::Success).unwrap();
        let request = root.next_request().await;
        let receipt = request
            .iter()
            .position(|message| message.content.iter().any(is_receipt))
            .unwrap();
        assert_eq!(results(&request[..=receipt]), [""; 0]);
        assert_eq!(results(&request[receipt..]), [finished(0)]);
        root.settled().await;
        root.finish().await;
    });
}

/// The notice that a call was interrupted, and the results that had not been
/// delivered, wait for the next turn. Opening the session starts none.
#[test_case(None, "gated was interrupted (call 0, gated):", RESTART_TOOL_INTERRUPTION; "running")]
#[test_case(Some(End::Success), "gated finished (call 0, gated):", OUTPUT; "success")]
#[test_case(Some(End::Failure), "gated failed (call 0, gated):", FAILURE; "failure")]
#[test_case(Some(End::Panic), "gated (call 0, gated) was lost before it could report a result:", PANIC; "panic")]
fn a_restart_keeps_the_end_of_a_call_for_the_next_turn(
    end: Option<End>,
    header: &str,
    output: &str,
) {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0)])], 1).await;
        root.run_turn(1).await;
        root.settled().await;
        let idle = root.actor.prepare_idle().unwrap();
        if let Some(end) = end {
            root.end(0, end, 1).await;
        }
        let mut root = root.reopen().await;
        drop(idle);

        // Nobody sent a message before the second restart.
        for _ in 0..2 {
            root.settled().await;
            assert!(root.requests.is_empty());
            assert_eq!(root.handle.manager.active_agent_count(), 0);
            assert_eq!(root.view().interrupted_calls(), usize::from(end.is_none()));
            root = root.reopen().await;
        }
        for _ in 0..2 {
            root.run_turn(0).await;
            let request = root.requests.drain().last().unwrap().messages;
            let [result] = results(&request)[..] else {
                panic!("{request:?}");
            };
            let (first_line, text) = result.split_once('\n').unwrap();
            assert_eq!(first_line, format!("{PREFIX} {header}"));
            assert!(text.contains(output), "{text}");
            assert_eq!(root.view().interrupted_calls(), 0);
            root = root.reopen().await;
        }
        root.finish().await;
    });
}

/// Every write of the log can be the last one before a crash.
#[test_case(true, &[true]; "ended_before_its_receipt")]
#[test_case(false, &[false, true]; "ended_after_its_turn")]
fn a_crash_at_any_write_answers_a_receipt_once(early: bool, finished: &[bool]) {
    smol::block_on(async {
        let root = if early {
            let root = Root::new(vec![calls([moves(0), stays(1)])], 2).await;
            let turn = root.submit().await;
            root.wait_started(2).await;
            root.end_before_receipt(0).await;
            root.ends[&1].send(End::Success).unwrap();
            bounded(turn.wait()).await;
            root
        } else {
            let root = Root::new(vec![calls([moves(0)])], 1).await;
            root.run_turn(1).await;
            root.ends[&0].send(End::Success).unwrap();
            assert_eq!(root.requests.drain().count(), 2);
            root.next_request().await;
            root
        };
        root.settled().await;
        let log = root.log().await;
        let session = root.session;
        root.finish().await;

        let mut seen = BTreeSet::new();
        for (end, _) in log.iter().enumerate().filter(|(_, byte)| **byte == b'\n') {
            let root = Root::open(session, &log[..=end], Vec::new(), 0).await;
            root.run_turn(0).await;
            root.settled().await;
            let request = root.requests.drain().last().unwrap().messages;
            let receipts = request
                .iter()
                .flat_map(|message| &message.content)
                .filter(|block| is_receipt(block))
                .count();
            let results = results(&request);
            assert_eq!(results.len(), receipts, "{request:?}");
            seen.extend(results.iter().map(|text| text.contains(OUTPUT)));
            root.finish().await;
        }
        assert_eq!(Vec::from_iter(seen), finished);
    });
}

/// A subagent record with a background call, and the line the main agent
/// reads about it.
struct Holder {
    record: StoredAgentRecord,
    status: StoredCallStatus,
}

fn holder(parent: AgentId, depth: u32, label: &str, status: StoredCallStatus) -> Holder {
    let id = AgentId::generate();
    Holder {
        record: StoredAgentRecord {
            depth,
            label: Some(label.into()),
            ..test_record(id, Some(parent))
        },
        status,
    }
}

impl Holder {
    fn changes(&self) -> [JournalChange; 2] {
        let call = MakimaId::generate();
        let moved = StoredCallOp::Moved {
            call: StoredCall {
                tool_use_id: CALL.into(),
                tool: TOOL.into(),
                summary: format!("{PROMPT}\nsecond line"),
            },
        };
        let finished = StoredCallOp::Finished {
            result: StoredCallResult {
                status: self.status,
                text: OUTPUT.into(),
            },
        };
        [moved, finished].map(|op| change(self.record.id, call, op))
    }
}

#[test]
fn the_main_agent_is_told_once_which_subagents_hold_a_result() {
    smol::block_on(async {
        let root = Root::new(Vec::new(), 0).await;
        let id = root.actor.agent_id();
        let child = holder(id, 1, "child", StoredCallStatus::Interrupted);
        let grandchild = holder(child.record.id, 2, "grandchild", StoredCallStatus::Failed);
        let mut closed = holder(id, 1, "closed", StoredCallStatus::Finished);
        closed.record.lifecycle = StoredAgentLifecycle::Closed;
        let mut opaque = holder(id, 1, "opaque", StoredCallStatus::Finished);
        opaque.record.restorable = Err(OUTPUT.into());
        let without_future = [closed.record.id, opaque.record.id];
        // It sees its result in the turn that continues.
        let continuing = holder(id, 1, "continuing", StoredCallStatus::Finished);
        let admitted = JournalChange {
            agent: Some(continuing.record.id),
            generation: 0,
            change: StateChange::Admitted {
                turn: TurnId::generate(),
                origin: StoredTurnOrigin::Internal,
            },
        };
        let listed = BTreeSet::from([child.record.id, grandchild.record.id]);
        let mut lines = [
            (child.record.id, "child", "was interrupted"),
            (grandchild.record.id, "grandchild", "failed"),
        ]
        .map(|(id, label, status)| format!("- {id} ({label}): {TOOL} {status} ({PROMPT})"));
        lines.sort();
        let holders = [child, grandchild, closed, opaque, continuing];
        root.add_subagents(&holders, Some(admitted));

        let root = root.reopen().await.reopen().await;
        root.settled().await;
        assert!(root.requests.is_empty());
        root.run_turn(0).await;
        let noted: BTreeSet<_> = root
            .view()
            .scopes
            .into_iter()
            .filter(|(_, scope)| scope.background_calls.values().all(|call| call.noted))
            .filter_map(|(agent, scope)| agent.filter(|_| !scope.background_calls.is_empty()))
            .collect();
        assert_eq!(noted, listed, "the listed calls are saved as noted");
        let root = root.reopen().await;
        root.run_turn(0).await;
        let request = root.requests.drain().last().unwrap().messages;
        let notes: Vec<_> = request
            .iter()
            .filter(|message| message.is_observation())
            .filter_map(Message::user_text)
            .collect();
        let [note] = notes[..] else {
            panic!("{notes:?}");
        };
        let listed: Vec<_> = note.lines().filter(|line| line.starts_with("- ")).collect();
        assert_eq!(listed, lines, "{note}");
        let scopes = root.view().scopes;
        for id in without_future {
            assert!(scopes[&Some(id)].background_calls.is_empty());
        }
        root.finish().await;
    });
}

#[test]
fn closing_a_dormant_subagent_drops_its_result_for_good() {
    smol::block_on(async {
        let root = Root::new(Vec::new(), 0).await;
        let child = holder(
            root.actor.agent_id(),
            1,
            "child",
            StoredCallStatus::Finished,
        );
        let id = child.record.id;
        root.add_subagents(&[child], None);
        let root = root.reopen().await;
        assert_eq!(root.view().scopes[&Some(id)].background_calls.len(), 1);
        let manager = &root.handle.manager;
        assert_eq!(
            manager.retire_trusted(&manager.lookup(id).unwrap()).await,
            Err(ManagerError::HoldsCalls(id))
        );

        root.handle.manager.close_subtree(id).unwrap();
        let root = root.reopen().await;
        assert!(root.view().scopes[&Some(id)].background_calls.is_empty());
        root.run_turn(0).await;
        let request = root.next_request().await;
        assert!(!request.iter().any(Message::is_observation));
        root.finish().await;
    });
}

#[test]
fn a_failed_wake_keeps_the_result_for_the_next_one() {
    smol::block_on(async {
        let root = Root::new(Vec::new(), 0).await;
        let child = holder(
            root.actor.agent_id(),
            1,
            "child",
            StoredCallStatus::Finished,
        );
        let id = child.record.id;
        root.add_subagents(&[child], None);
        let root = root.reopen().await;
        let manager = &root.handle.manager;
        manager.set_reactivator(Some(Arc::new(|_: AgentManagerHandle, _: AgentId| {
            let error = ReactivationError::Initialization(FAILURE.into());
            Box::pin(async { Err(ManagerError::from(error).into()) })
                as BoxFuture<'static, Result<(), WakeError>>
        })));
        let error = manager.wake_agent(id).await.unwrap_err();
        assert!(error.to_string().contains(FAILURE), "{error}");
        assert_eq!(root.view().scopes[&Some(id)].background_calls.len(), 1);

        let root_policy = root.actor.effective_config().unwrap();
        let child = manager
            .ensure_resident_with(id, |_| async move {
                Ok(ResidentAgent {
                    backend: Box::new(MockBackend::STRICT),
                    config: (*root_policy).clone(),
                    shared_messages: None,
                    start: None,
                    initialize: None,
                })
            })
            .await
            .unwrap();
        assert_eq!(waiting(&child), 1);
        root.settled().await;
        assert!(child.actor().unwrap().latest_ticket().is_none());
        root.finish().await;
    });
}

#[test]
fn every_waiting_result_arrives_in_the_order_the_calls_ended() {
    smol::block_on(async {
        let root = Root::new(vec![calls((0..MANY).map(moves))], MANY).await;
        root.run_turn(MANY).await;
        root.settled().await;
        let idle = root.actor.prepare_idle().unwrap();
        // Not the order the calls started in.
        let order: Vec<_> = (0..MANY).rev().collect();
        for (index, n) in order.iter().enumerate() {
            root.end(*n as u64, End::Success, index + 1).await;
        }

        drop(idle);
        root.settled().await;
        let history = root.actor.committed_history_snapshot();
        let expected: Vec<_> = order.into_iter().map(finished).collect();
        assert_eq!(results(&history.messages), expected);
        root.finish().await;
    });
}

/// {owner}'s registered call after it moved to the background.
fn background_call(owner: &AgentRef) -> (Arc<CallScope>, RegisteredCall) {
    let actor = owner.actor().unwrap();
    let call = ModelCall {
        agent: Some(owner.id()),
        ..ModelCall::stub(CALL, TOOL)
    };
    let scope = Arc::new(CallScope::new(call, &CancelToken::none()));
    let registered = actor.register_call(TurnId::generate(), Arc::clone(&scope));
    scope.move_home(MovedBy::Tool).unwrap();
    (scope, registered)
}

/// A root and its child, both idle.
async fn family() -> (AgentManagerHandle, AgentRef, AgentRef) {
    let ctx = stub_ctx(&AgentMode::Build);
    let settings = RunSettings {
        provider: ctx.provider,
        model: (*ctx.model).clone(),
        thinking: ctx.opts.thinking,
        fast: ctx.opts.fast,
        workflow: false,
    };
    let config = EffectiveAgentConfig::new(settings, ctx.mode);
    let backend = |_| Ok::<_, String>(Box::new(MockBackend::STRICT) as Box<dyn ActorBackend>);
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let root = manager
        .create_root_with_config(Some(config.clone()), Vec::new(), None, backend)
        .await
        .unwrap();
    let child = manager
        .spawn_child_trusted_with_config(
            &root,
            config,
            AgentMetadata::default(),
            Vec::new(),
            None,
            backend,
        )
        .await
        .unwrap();
    (manager, root, child)
}

/// A call can move and end before its receipt is saved, and a cancelled
/// replay after a restart saves none, so nothing would answer it.
#[test]
fn ending_the_calls_of_a_discarded_turn_forgets_their_results() {
    smol::block_on(async {
        let (manager, root, _) = family().await;
        let actor = root.actor().unwrap();
        let (ended, ended_registered) = background_call(&root);
        ended_registered.settle(StoredCallResult {
            status: StoredCallStatus::Finished,
            text: OUTPUT.into(),
        });
        let (running, running_registered) = background_call(&root);
        assert!(actor.has_moved_calls());

        actor.end_calls(&[ended, Arc::clone(&running)]);
        assert!(running.cancel().is_cancelled());
        running_registered.settle(StoredCallResult {
            status: StoredCallStatus::Failed,
            text: FAILURE.into(),
        });
        assert!(!actor.has_moved_calls());
        assert!(!manager.awaits_background_calls());
        assert!(
            manager
                .journal()
                .background_calls(root.id())
                .unwrap()
                .is_empty()
        );
    });
}

/// The message is accepted at once. Its request needs the result of the call, so
/// it goes out when the hook is done.
#[test]
fn a_message_after_a_cancel_reads_what_the_output_hook_left() {
    smol::block_on(async {
        let root = Root::new(vec![calls([stays(0)])], 1).await;
        let hooks = AskingHook::install(&root.registry);
        let turn = root.submit().await;
        root.wait_started(1).await;
        root.requests.drain();

        root.actor.cancel_local(0);
        let hook = next_hook(&hooks).await;
        assert_eq!(hook.text, FAILURE);
        let next = root.submit().await;
        assert!(!hook.cancel.is_cancelled());
        assert!(root.requests.is_empty());
        hook.leaves(FILTERED);

        assert_eq!(answers(&root.next_request().await), [FILTERED]);
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Cancelled { .. }
        ));
        bounded(next.wait()).await;
        let saved = String::from_utf8(root.log().await).unwrap();
        assert!(saved.contains(FILTERED) && !saved.contains(FAILURE));
        root.finish().await;
    });
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CutBy {
    Cancel,
    Stop,
    Rewind,
    Close,
    Suspend,
}

/// Both calls were cancelled together. The hook of one is done by the time that
/// somebody does not want to wait for the other.
#[test_case(CutBy::Cancel ; "another_cancel")]
#[test_case(CutBy::Stop ; "a_stop")]
#[test_case(CutBy::Rewind ; "a_rewind")]
#[test_case(CutBy::Close ; "close")]
#[test_case(CutBy::Suspend ; "suspend")]
fn an_output_hook_ends_for_who_does_not_wait(by: CutBy) {
    smol::block_on(async {
        let root = Root::new(vec![calls([stays(0), stays(1)])], 2).await;
        let hooks = AskingHook::install(&root.registry);
        let turn = root.submit().await;
        root.wait_started(2).await;
        root.actor.cancel_local(0);
        let (done, hangs) = (next_hook(&hooks).await, next_hook(&hooks).await);
        done.leaves(FILTERED);
        bounded(async {
            while root.actor.calls().len() != 1 {
                future::yield_now().await;
            }
        })
        .await;
        assert!(!hangs.cancel.is_cancelled());

        let manager = &root.handle.manager;
        let agent = manager.root().unwrap();
        match by {
            CutBy::Cancel => drop(root.actor.cancel_local(1)),
            CutBy::Stop => manager.stop_turns(),
            // It fails while the turn winds down, and that can be over by now.
            CutBy::Rewind => drop(agent.begin_rewind()),
            CutBy::Close => root.actor.close(),
            CutBy::Suspend => {
                let report = manager.suspend(HANG_GUARD).await;
                assert!(report.timed_out.is_empty());
            }
        }

        assert!(hangs.cancel.is_cancelled());
        bounded(turn.wait()).await;
        let saved = String::from_utf8(root.log().await).unwrap();
        assert!(!saved.contains(FAILURE), "{saved}");
        if matches!(by, CutBy::Cancel | CutBy::Stop | CutBy::Rewind) {
            root.settled().await;
            drop(agent.begin_rewind().unwrap());
            let held_back = format!("{HOOK_CUT_OFF} '{}' {NOT_FINISHED}.", AskingHook::PLUGIN);
            assert!(
                saved.contains(FILTERED) && saved.contains(&held_back),
                "{saved}"
            );
        }
        root.finish().await;
    });
}

/// Esc does not reach a call in the background, and `task_stop` does.
#[test]
fn a_stopped_background_call_answers_with_what_its_output_hook_left() {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0)])], 1).await;
        let hooks = AskingHook::install(&root.registry);
        root.run_turn(1).await;
        root.settled().await;
        root.requests.drain();
        root.actor.cancel_local(0);
        assert!(hooks.is_empty());

        let manager = &root.handle.manager;
        manager.stop_call(root.actor.agent_id(), "0").unwrap();
        let hook = next_hook(&hooks).await;
        root.actor.cancel_local(1);
        assert!(!hook.cancel.is_cancelled(), "the call has left the turn");
        hook.leaves(FILTERED);

        let request = root.next_request().await;
        let [result] = results(&request)[..] else {
            panic!("{request:?}");
        };
        assert!(result.ends_with(FILTERED), "{result}");
        root.finish().await;
    });
}

/// Nobody hears of the result of a background call any more when the user leaves
/// the session, or when the limit of a headless run is over.
#[test_case(false ; "the_user_leaves")]
#[test_case(true ; "the_wait_limit")]
fn the_output_hook_of_a_stopped_background_call_ends_with_the_session(limit: bool) {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0)])], 1).await;
        let hooks = AskingHook::install(&root.registry);
        root.run_turn(1).await;
        root.settled().await;
        let manager = &root.handle.manager;
        manager.stop_call(root.actor.agent_id(), "0").unwrap();
        let hook = next_hook(&hooks).await;

        if limit {
            bounded(manager.wait_finished(Some(Duration::ZERO))).await;
        } else {
            manager.end_cancelled_calls();
        }

        assert!(hook.cancel.is_cancelled());
        root.finish().await;
    });
}

/// Makima dies while the turn that the user cancelled waits for an output hook.
/// The turn does not go on after that, and no call of it runs again. A message
/// that was sent after the cancel does go on.
#[test_case(false, false ; "nothing_else_waits")]
#[test_case(false, true ; "a_message_waits")]
#[test_case(true, false ; "of_a_stopped_thread")]
fn a_crash_after_a_cancel_does_not_bring_the_turn_back(stop: bool, message: bool) {
    smol::block_on(async {
        let root = Root::new(vec![calls([stays(0)])], 1).await;
        let hooks = AskingHook::install(&root.registry);
        let turn = root.submit().await;
        root.wait_started(1).await;
        if stop {
            root.handle.manager.stop_turns();
        } else {
            root.actor.cancel_local(0);
        }
        let hangs = next_hook(&hooks).await;
        if message {
            root.submit().await;
        }
        let log = root.log().await;

        let again = Root::open(root.session, &log, Vec::new(), 1).await;
        let next = if message {
            again.actor.latest_ticket().unwrap()
        } else {
            again.settled().await;
            assert!(again.requests.is_empty(), "nobody asked for more");
            again.submit().await
        };
        assert_eq!(answers(&again.next_request().await), [UNAVAILABLE_RESULT]);
        bounded(next.wait()).await;
        assert!(again.started.is_empty(), "the call ran again");
        again.finish().await;

        // What the turn saves at its end takes the place of the first record.
        hangs.leaves(FILTERED);
        bounded(turn.wait()).await;
        root.settled().await;
        root.log().await;
        let view = root.view();
        let results = &view.scopes[&Some(root.actor.agent_id())].results;
        let [saved] = &results
            .iter()
            .filter(|(id, _)| *id == turn.turn_id())
            .collect::<Vec<_>>()[..]
        else {
            panic!("{results:?}");
        };
        assert_eq!(saved.1.outcome.num_turns, 1);
        root.finish().await;
    });
}

fn waiting(agent: &AgentRef) -> usize {
    let actor = agent.actor().unwrap();
    actor.inner.state.lock_unpoisoned().deliveries.len()
}

#[test]
fn stop_takes_the_callers_own_call_first_and_then_any_in_the_session() {
    smol::block_on(async {
        let (manager, root, child) = family().await;
        let (root_call, _root_registered) = background_call(&root);
        let (child_call, _child_registered) = background_call(&child);

        manager.stop_call(child.id(), CALL).unwrap();
        assert!(child_call.cancel().is_cancelled());
        assert!(!root_call.cancel().is_cancelled());

        manager.stop_call(child.id(), CALL).unwrap();
        assert!(root_call.cancel().is_cancelled());
        assert!(manager.stop_call(child.id(), CALL).is_err());
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    });
}

/// The result of a cancelled call comes too late. A call whose turn was still
/// waiting for another one keeps the result it had.
#[test]
fn suspending_interrupts_running_calls_and_keeps_earlier_results() {
    smol::block_on(async {
        let (manager, root, child) = family().await;
        let child_actor = child.actor().unwrap();
        let result = |text: &str| StoredCallResult {
            status: StoredCallStatus::Finished,
            text: text.into(),
        };
        let (_, root_registered) = background_call(&root);
        let (running, running_registered) = background_call(&child);
        child_actor.save_receipts(&[Arc::clone(&running)], || ());
        let (ended, ended_registered) = background_call(&child);
        ended_registered.settle(result(OUTPUT));

        assert!(manager.suspend(HANG_GUARD).await.timed_out.is_empty());
        assert!(running.cancel().is_cancelled());
        running_registered.settle(result(FAILURE));
        child_actor.save_receipts(&[Arc::clone(&ended)], || ());
        drop(root_registered);

        let saved: HashMap<_, _> = manager
            .journal()
            .background_calls(child.id())
            .unwrap()
            .into_iter()
            .map(|(id, call)| (id, call.result.unwrap().1))
            .collect();
        let StoredCallOp::Finished {
            result: interrupted,
        } = StoredCallOp::interrupted()
        else {
            unreachable!()
        };
        let expected = [(running.key(), interrupted), (ended.key(), result(OUTPUT))];
        assert_eq!(saved, HashMap::from(expected));
    });
}

/// The limit counts only while no turn runs, however long a turn takes. The
/// agent hears of the interrupted call in its next turn, not in a new one.
#[test]
fn the_wait_limit_interrupts_the_calls_left_once_no_turn_runs() {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0), stays(1)])], 2).await;
        let turn = root.submit().await;
        root.wait_started(2).await;
        let mut finished = Box::pin(root.handle.manager.wait_finished(Some(Duration::ZERO)));
        assert!(future::poll_once(&mut finished).await.is_none());

        root.ends[&1].send(End::Success).unwrap();
        bounded(turn.wait()).await;
        let interrupted = bounded(finished).await;
        let ids: Vec<_> = interrupted
            .iter()
            .map(|call| call.tool_use_id.as_str())
            .collect();
        assert_eq!(ids, ["0"]);
        root.settled().await;
        assert_eq!(root.requests.drain().count(), 2);
        assert_eq!(root.view().interrupted_calls(), 1);

        let root = root.reopen().await;
        root.run_turn(0).await;
        let request = root.requests.drain().last().unwrap().messages;
        let [result] = results(&request)[..] else {
            panic!("{request:?}");
        };
        assert!(
            result.starts_with(&format!("{PREFIX} {TOOL} was interrupted (call 0,")),
            "{result}"
        );
        root.finish().await;
    });
}
/// What SDK mode and ACP wait for once their input ends, unlike `/new` in
/// SDK mode, which must not wait for a call that never ends.
#[test_case(false; "durable")]
#[test_case(true; "temporary")]
fn waiting_for_the_end_covers_the_background_calls_of_subagents(temporary: bool) {
    smol::block_on(async {
        let (manager, root, durable) = family().await;
        let child = if temporary {
            let backend =
                |_| Ok::<_, String>(Box::new(MockBackend::STRICT) as Box<dyn ActorBackend>);
            let config = root.actor().unwrap().effective_config().unwrap();
            manager
                .spawn_child_trusted_with_publication(
                    &root,
                    (*config).clone(),
                    AgentMetadata::default(),
                    Vec::new(),
                    None,
                    SpawnPublication::Temporary(UsageLedger::Agent(root.id())),
                    backend,
                )
                .await
                .unwrap()
        } else {
            durable
        };
        let (call, _registered) = background_call(&child);
        child.actor().unwrap().save_receipts(&[call], || ());
        let mut finished = Box::pin(manager.wait_finished(None));
        assert!(future::poll_once(&mut finished).await.is_none());
        assert!(future::poll_once(manager.wait_settled()).await.is_some());
        assert!(manager.awaits_background_calls());

        manager.close_subtree(child.id()).unwrap();
        bounded(finished).await;
        assert!(!manager.awaits_background_calls());
    });
}

#[test]
fn closing_the_owner_cancels_its_call_and_nobody_gets_a_result() {
    smol::block_on(async {
        let (manager, root, child) = family().await;
        let child_actor = child.actor().unwrap();
        let (root_call, _root_registered) = background_call(&root);
        let (child_call, child_registered) = background_call(&child);
        child_actor.save_receipts(&[Arc::clone(&child_call)], || ());
        let (ended_call, ended_registered) = background_call(&child);
        child_actor.save_receipts(&[ended_call], || ());
        let _idle = child_actor.prepare_idle().unwrap();
        ended_registered.settle(StoredCallResult {
            status: StoredCallStatus::Finished,
            text: OUTPUT.into(),
        });
        let saved = || manager.journal().background_calls(child.id()).unwrap();
        assert_eq!(saved().len(), 2);

        manager.close_subtree(child.id()).unwrap();
        assert!(saved().is_empty());
        assert!(child_call.cancel().is_cancelled());
        assert!(!root_call.cancel().is_cancelled());

        child_registered.settle(StoredCallResult {
            status: StoredCallStatus::Finished,
            text: OUTPUT.into(),
        });
        assert!(
            child_actor
                .inner
                .state
                .lock_unpoisoned()
                .deliveries
                .is_empty()
        );
        assert_eq!(waiting(&root), 0);
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    });
}
