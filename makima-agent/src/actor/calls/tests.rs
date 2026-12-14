use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use futures_lite::future;
use makima_domain::LockExt;
use makima_domain::id::{AgentId, TurnId};
use makima_providers::{
    ContentBlock, Message, PreparedProvider, Role, StopReason, StreamResponse, TokenUsage,
};
use serde_json::{Value, json};
use test_case::test_case;

use super::RegisteredCall;
use crate::agent::test_support::{Captured, MockProvider};
use crate::calls::{CallScope, MovedBy};
use crate::headless::tests::interactive_params;
use crate::headless::{InteractiveHandle, spawn_interactive_with_binding};
use crate::journal::SessionJournal;
use crate::session::writer::{SessionWriter, StoredSession};
use crate::test_util::{HANG_GUARD, MockBackend};
use crate::tools::test_support::stub_ctx;
use crate::tools::{ToolAudience, local_tool};
use crate::{
    ActorBackend, AgentActorHandle, AgentInput, AgentManagerHandle, AgentMetadata, AgentMode,
    AgentRef, CancelToken, EffectiveAgentConfig, RunSettings, TurnOutcome, TurnTicket,
};

const TOOL: &str = "gated";
const OUTPUT: &str = "gated output";
const FAILURE: &str = "gated failure";
const PANIC: &str = "gated panic";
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
    handle: InteractiveHandle,
    actor: AgentActorHandle,
    requests: flume::Receiver<Captured>,
    started: flume::Receiver<()>,
    ends: HashMap<u64, flume::Sender<End>>,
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
        let mut session = StoredSession::new(stub_ctx(&AgentMode::Build).model.id.clone(), ".");
        let root_id = AgentId::generate();
        session.bind_root_id(root_id).unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal
            .bind_writer(SessionWriter::open_session(directory.path(), &session).unwrap())
            .unwrap();
        let mut params = interactive_params(session.id, Vec::new());
        params.root_id = Some(root_id);
        params.journal = Some(journal);
        params.local_tools = Arc::new(HashMap::from([(TOOL.to_owned(), tool)]));
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            None,
        );
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        Self {
            _directory: directory,
            handle,
            actor,
            requests,
            started,
            ends,
        }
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

/// The results of background calls in {messages}, in order.
fn results(messages: &[Message]) -> Vec<&str> {
    messages
        .iter()
        .filter(|message| message.is_observation())
        .filter_map(Message::user_text)
        .filter(|text| text.starts_with(PREFIX))
        .collect()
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

/// The receipt waits for the other calls of its reply, so a call can end first.
#[test]
fn a_call_that_ends_before_its_receipt_is_saved_answers_after_it() {
    smol::block_on(async {
        let root = Root::new(vec![calls([moves(0), stays(1)])], 2).await;
        let turn = root.submit().await;
        root.wait_started(2).await;
        root.end(0, End::Success, 1).await;
        assert!(turn.peek().is_none());
        assert_eq!(root.requests.drain().count(), 1);

        root.ends[&1].send(End::Success).unwrap();
        let request = root.next_request().await;
        let receipt = request
            .iter()
            .position(|message| {
                message.content.iter().any(|block| {
                    matches!(block, ContentBlock::ToolResult { tool_use_id, content, .. }
                        if tool_use_id == "0" && content.contains(RECEIPT))
                })
            })
            .unwrap();
        assert_eq!(results(&request[..=receipt]), [""; 0]);
        assert_eq!(results(&request[receipt..]), [finished(0)]);
        root.settled().await;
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
    let scope = Arc::new(CallScope::new(
        CALL.into(),
        TOOL.into(),
        TOOL.into(),
        Some(owner.id()),
        &CancelToken::none(),
        None,
    ));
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

#[test]
fn closing_the_owner_cancels_its_call_and_nobody_gets_a_result() {
    smol::block_on(async {
        let (manager, root, child) = family().await;
        let child_actor = child.actor().unwrap();
        let (root_call, _root_registered) = background_call(&root);
        let (child_call, child_registered) = background_call(&child);

        manager.close_subtree(child.id()).unwrap();
        assert!(child_call.cancel().is_cancelled());
        assert!(!root_call.cancel().is_cancelled());

        child_registered.settle(OUTPUT.into());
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
