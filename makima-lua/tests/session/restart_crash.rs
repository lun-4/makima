use crate::support;
use makima_agent::SubmitWhen;
use makima_agent::actor::ActorCheckpoint;
use makima_agent::test_util::poll_until;

use crate::support::{RestartHost, TestSession};
use makima_agent::agent::{CANCEL_MARKER, RESTART_TOOL_INTERRUPTION};
use makima_agent::journal::{JournalChange, JournalCommit};
use makima_agent::{
    ActorLifecycle, AgentEvent, AgentId, AgentInput, TurnAdmissionOptions, TurnCancellationReason,
    TurnId, TurnOrigin, TurnOutcome, TurnProvenance, TurnResult, actor::ActorStatus,
};
use makima_domain::id::SessionRef;
use makima_lua::test_support::{InMemoryFs, run_command};
use makima_lua::test_support::{bounded, bounded_at};
use makima_providers::{
    AgentError, ContentBlock, Invocation, Message, Model, ModelSettings, ProviderEvent,
    RequestDelivery, Role, StreamResponse,
    provider::{BoxFuture, Provider},
};
use makima_storage::{
    StateDir, session_state::StateChange, session_state::StoredCancellationReason,
    session_state::StoredDeliveryOp, session_state::StoredDoneReason, session_state::StoredPayload,
    session_state::StoredTurnOrigin, session_state::StoredTurnStatus, sessions::load_jsonl,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use test_case::test_case;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const RESTORED_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const GATE_RELEASE_TIMEOUT: Duration = Duration::from_secs(5);
const PLUGIN: &str = "restart_crash";
const COMMAND: &str = "/restart_crash";
const IDS: &str = "crash_ids.json";
const RUNNING: &str = "crash running child";
const QUEUED: &str = "crash queued child";
const PARENT: &str = "crash parent";
const DESCENDANT: &str = "crash descendant";
const REPLY: &str = "completed before crash";
const SPAWN_TOOL: &str = "crash_spawn";
const COMPACT_INSTRUCTIONS: &str = "keep the crash compaction notes";
const PARTIAL: &str = "uncommitted streaming text before crash";
const TASK_PLUGIN: &str = "task";
const TASK_SPAWN: &str = "task_spawn";
const TASK_WAIT: &str = "task_wait";
const WAIT_ENTERED: &str = "wait_entered.json";
const NON_RESUMABLE: &str = "restart_non_resumable";
const NON_RESUMABLE_ENTERED: &str = "non_resumable_entered";
const COMPLETED_NON_RESUMABLE: &str = "restart_completed_non_resumable";
const COMPLETED_NON_RESUMABLE_ENTERED: &str = "completed_non_resumable_entered";
const COMPLETED_OUTPUT: &str = "  completed sibling\nsecond line: \"verbatim\"  \n";
const TASK_PARENT: &str = "parent waiting for disk-backed task";
const TASK_CHILD: &str = "child awaited across crash";
const TASK_SOURCE: &str = include_str!("../../../plugins/task/init.lua");
const SOURCE: &str = r#"
local ids_path = __IDS_PATH__
local function read()
    return assert(makima.json.decode(assert(makima.fs.read(ids_path))))
end
local function write(ids)
    assert(makima.fs.write(ids_path, makima.json.encode(ids)))
end
local function remember(ids, agent, ticket, interrupted)
    ids.turns[#ids.turns + 1] = {
        agent = agent:id(), turn = ticket:id(), interrupted = interrupted,
    }
end
makima.compaction.register("restart_probe", function(agent, ctx, opts)
    local helper = assert(makima.agent.spawn(ctx, {
        inherit_provider = true, tools = {}, mcp = false, temporary = true,
        messages = assert(agent:history(ctx)),
    }))
    local result = assert(assert(helper:send(ctx, opts.instructions, { when = "idle" })):wait(ctx))
    assert(agent:replace_history(ctx, { { role = "user", content = { { type = "text", text = result.text } } } }))
end)
makima.compaction.register("restart_checkpoint", function(agent, ctx)
    if restart_fail_compaction then error("restart compaction failed") end
    assert(agent:replace_history(ctx, { { role = "user", content = { { type = "text", text = "restart checkpoint" } } } }))
end)
makima.api.register_tool({
    name = "crash_spawn", description = "spawn a child whose result starts a continuation",
    schema = { type = "object", properties = {} },
    handler = function(_, ctx)
        local ids = read()
        ids.tool_calls = ids.tool_calls + 1
        local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, tools = {}, mcp = false }))
        ids.descendant = child:id()
        write(ids)
        return "child ready"
    end,
})
makima.api.register_command({
    name = "/restart_crash", tui_only = false,
    arguments = { raw = true, required = true },
    handler = function(opts, ctx)
        local action = opts.args
        local root = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
        if action == "running" or action == "continuation" then
            local ids = { turns = {}, tool_calls = 0 }
            local tools = action == "continuation" and { {
                name = "crash_spawn", description = "spawn a child whose result starts a continuation",
                input_schema = { type = "object", properties = {} },
            } } or {}
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, tools = tools, mcp = false, auto_deliver = false,
            }))
            ids.parent = child:id()
            local ticket = assert(child:send(ctx, action == "running" and "crash running child" or "crash parent", { when = "idle" }))
            remember(ids, child, ticket, action == "running")
            if action == "running" then
                remember(ids, child, assert(child:send(ctx, "crash queued child", { when = "queue" })), true)
            end
            write(ids)
        elseif action == "task_parent" or action == "joined_parent" or action == "reporting_parent" then
            local ids = { turns = {}, tool_calls = 0 }
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, mcp = false, auto_deliver = action == "reporting_parent",
                audience = "general_sub", compaction = "restart_probe",
                messages = action == "joined_parent" and {
                    { role = "user", content = { { type = "text", text = "seeded question" } } },
                    { role = "assistant", content = { { type = "text", text = "seeded answer" } } },
                } or nil,
            }))
            ids.parent = child:id()
            if action ~= "joined_parent" then
                remember(ids, child, assert(child:send(ctx, "parent waiting for disk-backed task", { when = "idle" })), true)
            end
            write(ids)
        elseif action == "checkpoint_parent" then
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, tools = {}, mcp = false, auto_deliver = false,
                compaction = "restart_checkpoint",
            }))
            write({ turns = {}, tool_calls = 0, parent = child:id() })
        elseif action == "fail_compaction" then
            restart_fail_compaction = true
        elseif action == "send_failed" or action == "send_ok" then
            local parent = assert(makima.agent.get(ctx, read().parent))
            local prompt = action == "send_failed" and "restart failed prompt" or "restart next prompt"
            local result = assert(assert(parent:send(ctx, prompt, { when = "idle" })):wait(ctx))
            if action == "send_failed" then
                assert(result.status == "failed" and result.error.kind == "compaction", makima.json.encode(result))
            else
                assert(result.status == "completed", makima.json.encode(result))
            end
        elseif action == "wait_parent" then
            local ids = read()
            local parent = assert(makima.agent.get(ctx, ids.parent))
            assert(assert(assert(parent:turn(ctx, ids.turns[1].turn)):wait(ctx)).status == "completed")
        elseif action == "start_descendant" then
            local ids = read()
            local child = assert(makima.agent.get(ctx, ids.descendant))
            remember(ids, child, assert(child:send(ctx, "crash descendant", { when = "idle" })), false)
            write(ids)
        elseif action == "capture_continuation" then
            local ids = read()
            local parent = assert(makima.agent.get(ctx, ids.parent))
            local ticket = assert(parent:latest_turn(ctx))
            assert(ticket:id() ~= ids.turns[1].turn)
            assert(ticket:result(ctx) == nil)
            remember(ids, parent, ticket, true)
            write(ids)
        elseif action == "held_probe" then
            local ids = read()
            local parent = assert(makima.agent.get(ctx, ids.parent))
            ids.probe = assert(parent:send(ctx, "plugin input must not release restored report", { when = "idle" })):id()
            write(ids)
        elseif action == "publish" then
            assert(root:set_option(ctx, "yolo", "enabled"))
        elseif action == "wait_all" or action == "inspect" then
            for _, entry in ipairs(read().turns) do
                local agent = assert(makima.agent.get(ctx, entry.agent))
                local ticket = assert(agent:turn(ctx, entry.turn))
                assert(ticket:id() == entry.turn and ticket:agent_id() == entry.agent)
                local result = assert(ticket:wait(ctx, action == "inspect" and { timeout = 0 } or nil))
                assert(result.status == "completed" and result.text == "completed before crash", makima.json.encode(result))
                assert(assert(ticket:result(ctx)).text == result.text)
            end
        end
    end,
})
"#;

struct Request {
    messages: Vec<Message>,
    reply: flume::Sender<StreamResponse>,
}

struct StreamGate {
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
}

struct StreamDropGate<'a>(&'a StreamGate);

impl Drop for StreamDropGate<'_> {
    fn drop(&mut self) {
        let _ = self.0.entered.send(());
        let _ = self.0.release.recv_timeout(GATE_RELEASE_TIMEOUT);
    }
}

struct GatedProvider {
    requests: flume::Sender<Request>,
    calls: AtomicUsize,
    first_stream_drop: Option<StreamGate>,
}

impl Provider for GatedProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        events: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let _drop_gate = self
                .first_stream_drop
                .as_ref()
                .filter(|_| call == 0)
                .map(StreamDropGate);
            let _ = events.send(ProviderEvent::TextDelta {
                text: PARTIAL.into(),
            });
            Ok(self.request(messages.to_vec()).await)
        })
    }
}

impl GatedProvider {
    async fn request(&self, messages: Vec<Message>) -> StreamResponse {
        let (reply, response) = flume::bounded(1);
        self.requests.send(Request { messages, reply }).unwrap();
        response.recv_async().await.unwrap()
    }
}

fn command(host: &RestartHost, action: &str) {
    let finished = run_command(
        &host.host.command_registry(),
        &format!("{COMMAND} {action}"),
        0,
        Some(host.root.clone()),
    );
    assert_eq!(
        smol::block_on(bounded_at(
            &format!("command {action}"),
            finished.recv_async()
        ))
        .unwrap(),
        Ok(())
    );
}

fn ids(host: &RestartHost) -> Value {
    let (_, bytes) = host
        .fs
        .files()
        .into_iter()
        .find(|(path, _)| path.file_name().and_then(|name| name.to_str()) == Some(IDS))
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn request(requests: &flume::Receiver<Request>, stage: &str) -> Request {
    smol::block_on(bounded_at(stage, requests.recv_async())).unwrap()
}

fn restored_request(
    host: &RestartHost,
    requests: &flume::Receiver<Request>,
    stage: &str,
) -> Request {
    smol::block_on(futures_lite::future::race(
        async { requests.recv_async().await.unwrap() },
        async {
            let timeout = smol::Timer::after(RESTORED_REQUEST_TIMEOUT);
            futures_lite::pin!(timeout);
            loop {
                let snapshot = host.manager.journal().snapshot();
                for record in snapshot.state.iter() {
                    if let StateChange::Turn { result, .. } = &record.change {
                        assert!(
                            matches!(result.outcome.status, StoredTurnStatus::Completed { .. }),
                            "{stage}: restored turn terminalized before provider request: {result:?}; graph={:?}",
                            host.manager.snapshot(),
                        );
                    }
                }
                assert!(
                    futures_lite::future::poll_once(timeout.as_mut())
                        .await
                        .is_none(),
                    "{stage}: no provider request; graph={:?}; state={:?}; persistence_error={:?}",
                    host.manager.snapshot(),
                    snapshot.state,
                    host.manager.journal().persistence_error(),
                );
                futures_lite::future::yield_now().await;
            }
        },
    ))
}

fn child_transcripts(session: &TestSession) -> BTreeMap<&str, Arc<Vec<Message>>> {
    session
        .agents()
        .values()
        .filter(|agent| agent.parent.is_some())
        .filter_map(|agent| {
            let key = agent.transcript_key.as_str();
            session
                .subagent_history_snapshot(key)
                .map(|history| (key, history.messages))
        })
        .collect()
}

fn contains(request: &Request, text: &str) -> bool {
    serde_json::to_string(&request.messages)
        .unwrap()
        .contains(text)
}

async fn restored_result(host: &RestartHost, agent: AgentId, turn: TurnId) -> TurnResult {
    let target = host.manager.reference(agent);
    let restored = host
        .manager
        .wait_for_restored_turn(&target, turn, |_| panic!("test results are inline"));
    restored.await.unwrap().wait_result().await
}

#[test_case(false; "running_and_queued_child")]
#[test_case(true; "child_result_continuation")]
fn published_crash_prefix_continues_exact_lua_tickets(continuation: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let session_id = session.id;
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let provider = Arc::new(GatedProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        first_stream_drop: None,
    });
    let host = RestartHost::open_with_provider(
        tmp.path(),
        session_id,
        fs,
        vec![PLUGIN.into()],
        provider.clone(),
    );
    command(
        &host,
        if continuation {
            "continuation"
        } else {
            "running"
        },
    );
    let first = request(&requests, "initial crash child request");
    let blocked = if continuation {
        assert!(contains(&first, PARENT));
        first
            .reply
            .send(support::canned_tool_use(SPAWN_TOOL, json!({})))
            .unwrap();
        let parent = request(&requests, "parent after spawning descendant");
        assert!(contains(&parent, PARENT));
        parent.reply.send(support::canned_reply(REPLY)).unwrap();
        command(&host, "wait_parent");
        command(&host, "start_descendant");
        let child = request(&requests, "descendant before crash");
        assert!(contains(&child, DESCENDANT));
        child.reply.send(support::canned_reply(REPLY)).unwrap();
        let continuation = request(&requests, "parent child-result continuation before crash");
        assert!(contains(&continuation, REPLY));
        assert!(continuation.messages.iter().any(|message| matches!(
            message.observation_source.as_ref(),
            Some(makima_providers::ObservationSource::ChildResult { .. })
        )));
        command(&host, "capture_continuation");
        continuation
    } else {
        assert!(contains(&first, RUNNING));
        assert!(!contains(&first, QUEUED));
        let saved = ids(&host);
        let child: AgentId = saved["parent"].as_str().unwrap().parse().unwrap();
        let actor = host.manager.actor(child).unwrap().snapshot();
        assert!(matches!(actor.status, ActorStatus::Running(_)));
        assert_eq!(actor.queued, 1);
        first
    };
    command(&host, "publish");
    let saved = ids(&host);
    assert_eq!(saved["tool_calls"], usize::from(continuation));
    assert_eq!(
        saved["turns"].as_array().unwrap().len(),
        if continuation { 3 } else { 2 }
    );
    let prefix = TestSession::load(session_id, &state).unwrap();
    for entry in saved["turns"].as_array().unwrap() {
        let agent: AgentId = entry["agent"].as_str().unwrap().parse().unwrap();
        let turn: TurnId = entry["turn"].as_str().unwrap().parse().unwrap();
        assert!(prefix.state().iter().any(|record| record.agent == Some(agent) && matches!(&record.change, StateChange::Admitted { turn: admitted, .. } if *admitted == turn)));
        assert_eq!(prefix.state().iter().any(|record| matches!(&record.change, StateChange::Turn { result, .. } if result.outcome.agent_id == agent && result.outcome.turn_id == turn)), !entry["interrupted"].as_bool().unwrap());
    }
    let calls = provider.calls.load(Ordering::SeqCst);
    let blocked_messages = serde_json::to_value(&blocked.messages).unwrap();
    let mut host = host.crash_restart_host(tmp.path());
    drop(blocked);
    let resumed = restored_request(&host, &requests, "automatic child wake after crash");
    assert_eq!(
        serde_json::to_value(&resumed.messages).unwrap(),
        blocked_messages
    );
    assert!(!contains(&resumed, PARTIAL));
    resumed.reply.send(support::canned_reply(REPLY)).unwrap();
    if !continuation {
        let queued = request(&requests, "queued child turn after crash");
        assert!(contains(&queued, QUEUED));
        assert!(!contains(&queued, PARTIAL));
        queued.reply.send(support::canned_reply(REPLY)).unwrap();
    }
    command(&host, "wait_all");
    let resumed_calls = calls + if continuation { 1 } else { 2 };
    let mut recovered_state: Option<Value> = None;
    for restart in 0..2 {
        command(&host, "inspect");
        assert_eq!(provider.calls.load(Ordering::SeqCst), resumed_calls);
        assert!(requests.is_empty());
        assert_eq!(ids(&host), saved);
        let recovered = TestSession::load(session_id, &state).unwrap();
        let children = child_transcripts(&recovered);
        assert!(!serde_json::to_string(&children).unwrap().contains(PARTIAL));
        for entry in saved["turns"].as_array().unwrap() {
            let turn: TurnId = entry["turn"].as_str().unwrap().parse().unwrap();
            let results: Vec<_> = recovered
                .state()
                .iter()
                .filter_map(|record| match &record.change {
                    StateChange::Turn { result, .. } if result.outcome.turn_id == turn => {
                        Some(result)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(results.len(), 1);
            assert_eq!(
                results[0].outcome.status,
                StoredTurnStatus::Completed {
                    reason: StoredDoneReason::EndTurn
                }
            );
        }
        let state = support::normalized_history_epoch_state(recovered.state());
        let projection = json!({
            "state": state,
            "agents": recovered.agent_revisions(),
            "messages": recovered.messages(),
            "children": children,
            "conversation": recovered.meta.conversation,
        });
        if let Some(previous) = &recovered_state {
            assert_eq!(&projection, previous);
        }
        recovered_state = Some(projection);
        if restart == 0 {
            host = host.crash_restart_host(tmp.path());
        }
    }
}

#[test_case(true; "cancel_then_suspend")]
#[test_case(false; "suspend_only")]
fn suspend_reopens_only_the_turn_that_was_not_cancelled(cancel: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let (entered, dropped) = flume::bounded(1);
    let (release, gate) = flume::bounded(1);
    let host = RestartHost::open_with_provider(
        tmp.path(),
        session.id,
        fs,
        vec![PLUGIN.into()],
        Arc::new(GatedProvider {
            requests: send,
            calls: AtomicUsize::new(0),
            first_stream_drop: Some(StreamGate {
                entered,
                release: gate,
            }),
        }),
    );
    command(&host, "joined_parent");
    let child: AgentId = ids(&host)["parent"].as_str().unwrap().parse().unwrap();
    let actor = host.manager.actor(child).unwrap();
    let ticket = actor
        .submit(
            AgentInput::new(RUNNING.into(), Vec::new()),
            None,
            RUNNING.into(),
            SubmitWhen::Queue.into(),
        )
        .unwrap();
    let parked = request(&requests, "initial child request");
    assert!(contains(&parked, RUNNING));
    if cancel {
        actor.cancel_turn(ticket.turn_id()).unwrap();
        dropped.recv_timeout(RESTORED_REQUEST_TIMEOUT).unwrap();
    }
    let (report, ()) = smol::block_on(futures_lite::future::zip(
        host.manager.suspend(RESTORED_REQUEST_TIMEOUT),
        async {
            poll_until(RESTORED_REQUEST_TIMEOUT, || {
                (actor.snapshot().lifecycle == ActorLifecycle::Shutdown).then_some(())
            })
            .await
            .unwrap();
            release.send(()).unwrap();
        },
    ));
    assert!(report.timed_out.is_empty());
    let turn = ticket.turn_id();
    if cancel {
        assert!(matches!(
            ticket.peek_result().unwrap().outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
    } else {
        assert!(ticket.peek_result().is_none());
    }
    let host = host.restart_host(tmp.path());
    if cancel {
        let saved = TestSession::load(session.id, &state)
            .unwrap()
            .latest_state()
            .unwrap();
        let child = &saved.scopes[&Some(child)];
        assert!(!child.admitted.contains_key(&turn));
        assert_eq!(
            child
                .results
                .iter()
                .find(|(id, _)| *id == turn)
                .unwrap()
                .1
                .outcome
                .status,
            StoredTurnStatus::Cancelled {
                reason: StoredCancellationReason::User
            }
        );
    } else {
        let resumed = restored_request(&host, &requests, "child request after suspend");
        assert!(contains(&resumed, RUNNING));
        let ticket = host
            .manager
            .actor(child)
            .unwrap()
            .turn_ticket(turn)
            .unwrap();
        resumed.reply.send(support::canned_reply(REPLY)).unwrap();
        let outcome = smol::block_on(bounded_at("resumed child ticket", ticket.wait()));
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    }
    smol::block_on(bounded_at(
        "settle reopened graph",
        host.manager.wait_settled(),
    ));
    assert!(requests.is_empty());
}

#[test]
fn child_with_only_a_queued_compact_wakes_after_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let host = RestartHost::open_with_provider(
        tmp.path(),
        session.id,
        fs,
        vec![PLUGIN.into()],
        Arc::new(GatedProvider {
            requests: send,
            calls: AtomicUsize::new(0),
            first_stream_drop: None,
        }),
    );
    command(&host, "joined_parent");
    let child: AgentId = ids(&host)["parent"].as_str().unwrap().parse().unwrap();
    host.manager
        .actor(child)
        .unwrap()
        .push_compact(1, Some(COMPACT_INSTRUCTIONS.into()))
        .unwrap();
    let blocked = request(&requests, "child compaction before crash");
    assert!(contains(&blocked, COMPACT_INSTRUCTIONS));
    let queued_compacts = |host: &RestartHost| {
        host.manager
            .journal()
            .snapshot()
            .fold()
            .unwrap()
            .scopes
            .get(&Some(child))
            .map_or(0, |scope| scope.compacts.len())
    };
    assert_eq!(queued_compacts(&host), 1);
    let host = host.crash_restart_host(tmp.path());
    drop(blocked);
    let resumed = restored_request(&host, &requests, "compact-only child wake after crash");
    assert!(contains(&resumed, COMPACT_INSTRUCTIONS));
    resumed.reply.send(support::canned_reply(REPLY)).unwrap();
    smol::block_on(bounded_at(
        "restored compaction settles",
        poll_until(RESTORED_REQUEST_TIMEOUT, || {
            (queued_compacts(&host) == 0).then_some(())
        }),
    ))
    .unwrap();
    smol::block_on(bounded_at(
        "settle reopened graph",
        host.manager.wait_settled(),
    ));
    assert!(requests.is_empty());
}

#[test]
fn child_with_only_held_input_wakes_and_cancels_after_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let provider = Arc::new(GatedProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        first_stream_drop: None,
    });
    let host = RestartHost::open_with_provider(
        tmp.path(),
        session.id,
        fs,
        vec![PLUGIN.into()],
        provider.clone(),
    );
    command(&host, "joined_parent");
    let child: AgentId = ids(&host)["parent"].as_str().unwrap().parse().unwrap();
    let turn = TurnId::generate();
    host.manager
        .journal()
        .commit(JournalCommit {
            changes: [
                StateChange::Admitted {
                    turn,
                    origin: StoredTurnOrigin::User,
                },
                StateChange::InputHold {
                    held: true,
                    every_origin: false,
                },
            ]
            .into_iter()
            .map(|change| JournalChange {
                agent: Some(child),
                generation: 0,
                change,
            })
            .collect(),
            ..Default::default()
        })
        .unwrap();
    let host = host.crash_restart_host(tmp.path());
    let actor = smol::block_on(bounded_at(
        "held-only child wake after crash",
        poll_until(RESTORED_REQUEST_TIMEOUT, || host.manager.actor(child).ok()),
    ))
    .unwrap();
    assert!(actor.input_held());
    let ticket = actor.turn_ticket(turn).unwrap();
    host.manager
        .cancel_turn(child, turn, TurnCancellationReason::User)
        .unwrap();
    assert!(matches!(
        smol::block_on(bounded_at("held turn cancellation", ticket.wait())),
        TurnOutcome::Cancelled {
            reason: TurnCancellationReason::User,
            ..
        }
    ));
    smol::block_on(bounded_at(
        "settle reopened graph",
        host.manager.wait_settled(),
    ));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert!(requests.is_empty());
}

#[test_case(false; "crash")]
#[test_case(true; "graceful_suspend")]
fn published_task_wait_resumes_parent_and_child_without_respawning(graceful: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let session_id = session.id;
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let marker = tmp.path().join(WAIT_ENTERED);
    let non_resumable_marker = tmp.path().join(NON_RESUMABLE_ENTERED);
    let completed_marker = tmp.path().join(COMPLETED_NON_RESUMABLE_ENTERED);
    let task_source = format!(
        r#"
local register = makima.api.register_tool
makima.api.register_tool = function(spec)
    if spec.name == "task_wait" then
        local handler = spec.handler
        spec.handler = function(input, ctx)
            local previous = makima.fs.read({marker}) or ""
            assert(makima.fs.write({marker}, previous .. "+"))
            return handler(input, ctx)
        end
    end
    return register(spec)
end
{TASK_SOURCE}
makima.api.register_tool = register
register({{
    name = "{NON_RESUMABLE}", description = "Park a non-resumable call",
    audiences = {{ "main", "general_sub" }},
    schema = {{ type = "object", properties = {{}} }},
    handler = function()
        local gate = makima.async.semaphore(1)
        local held = gate:acquire()
        local previous = makima.fs.read({non_resumable_marker}) or ""
        assert(makima.fs.write({non_resumable_marker}, previous .. "+"))
        gate:acquire()
        held:release()
        error("the non-resumable call did not park")
    end,
}})
register({{
    name = "{COMPLETED_NON_RESUMABLE}", description = "Complete a non-resumable call",
    audiences = {{ "main", "general_sub" }},
    schema = {{ type = "object", properties = {{}} }},
    handler = function()
        local previous = makima.fs.read({completed_marker}) or ""
        assert(makima.fs.write({completed_marker}, previous .. "+"))
        return {completed_output}
    end,
}})
"#,
        marker = json!(marker),
        non_resumable_marker = json!(non_resumable_marker),
        completed_marker = json!(completed_marker),
        completed_output = json!(COMPLETED_OUTPUT),
    );
    fs.seed(
        &tmp.path()
            .join("plugins")
            .join(format!("{TASK_PLUGIN}.lua")),
        task_source.into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let provider = Arc::new(GatedProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        first_stream_drop: None,
    });
    let host = RestartHost::open_with_provider(
        tmp.path(),
        session_id,
        fs,
        vec![TASK_PLUGIN.into(), PLUGIN.into()],
        provider.clone(),
    );
    command(&host, "task_parent");
    let parent = request(&requests, "task parent initial request");
    assert!(contains(&parent, TASK_PARENT));
    parent
        .reply
        .send(support::canned_tool_use(
            TASK_SPAWN,
            json!({
                "description": "disk restart child",
                "prompt": TASK_CHILD,
                "subagent_type": "general",
            }),
        ))
        .unwrap();
    let first = request(&requests, "task spawn first request");
    let second = request(&requests, "task spawn second request");
    let (child, parent) = if contains(&first, TASK_PARENT) {
        (second, first)
    } else {
        (first, second)
    };
    assert!(contains(&child, TASK_CHILD));
    let task: Value = parent
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolResult {
                content,
                is_error: false,
                ..
            } => serde_json::from_str::<Value>(content)
                .ok()
                .filter(|value| value["task_id"].is_string()),
            _ => None,
        })
        .unwrap();
    let mut wait = support::canned_tool_use(TASK_WAIT, task.clone());
    for block in &mut wait.message.content {
        if let ContentBlock::ToolUse { id, .. } = block {
            *id = TASK_WAIT.into();
        }
    }
    if graceful {
        wait.message.content.push(ContentBlock::tool_use(
            COMPLETED_NON_RESUMABLE,
            COMPLETED_NON_RESUMABLE,
            json!({}),
        ));
        wait.message.content.push(ContentBlock::tool_use(
            NON_RESUMABLE,
            NON_RESUMABLE,
            json!({}),
        ));
    }
    parent.reply.send(wait).unwrap();
    let mut markers = vec![&marker];
    if graceful {
        markers.push(&non_resumable_marker);
    }
    for marker in markers {
        smol::block_on(poll_until(RESTORED_REQUEST_TIMEOUT, || {
            host.fs
                .files()
                .iter()
                .any(|(path, bytes)| path == marker && bytes == b"+")
                .then_some(())
        }))
        .unwrap_or_else(|| panic!("tool handler did not write {}", marker.display()));
    }
    if graceful {
        let done = smol::block_on(bounded_at("completed sibling tool event", async {
            loop {
                let envelope = host.events.recv_async().await.unwrap();
                if let AgentEvent::ToolDone(done) = envelope.event
                    && done.call.id == COMPLETED_NON_RESUMABLE
                {
                    break done;
                }
            }
        }));
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), COMPLETED_OUTPUT);
    }
    command(&host, "publish");
    let saved_ids = ids(&host);
    let prefix = TestSession::load(session_id, &state).unwrap();
    assert!(
        serde_json::to_string(&child_transcripts(&prefix))
            .unwrap()
            .contains(TASK_WAIT)
    );
    let batch_ids = [TASK_WAIT, COMPLETED_NON_RESUMABLE, NON_RESUMABLE];
    let host = if graceful {
        /// Only guards against hangs; generous so a loaded runner cannot trip it.
        const SUSPEND_TIMEOUT: Duration = Duration::from_secs(30);
        let report = smol::block_on(futures_lite::future::race(
            host.manager.suspend(SUSPEND_TIMEOUT),
            async {
                smol::Timer::after(SUSPEND_TIMEOUT + RESTORED_REQUEST_TIMEOUT).await;
                panic!("graceful manager suspend did not return");
            },
        ));
        assert!(report.timed_out.is_empty(), "{report:?}");
        smol::block_on(bounded_at(
            "flush suspended journal",
            host.manager.journal().flush(),
        ))
        .unwrap();
        let suspended = TestSession::load(session_id, &state).unwrap();
        let children = child_transcripts(&suspended);
        let messages = serde_json::to_string(&children).unwrap();
        assert!(!messages.contains(CANCEL_MARKER));
        let saved_results: Vec<_> = children
            .values()
            .flat_map(|messages| messages.iter())
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } if batch_ids.contains(&tool_use_id.as_str()) => {
                    Some((tool_use_id.as_str(), content.as_str(), *is_error))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            saved_results,
            [(COMPLETED_NON_RESUMABLE, COMPLETED_OUTPUT, false)]
        );
        host.restart_host(tmp.path())
    } else {
        host.crash_restart_host(tmp.path())
    };
    drop(child);
    let resumed_child = restored_request(&host, &requests, "task child automatic wake on reopen");
    assert!(contains(&resumed_child, TASK_CHILD));
    assert!(!contains(&resumed_child, PARTIAL));
    assert!(!contains(&resumed_child, CANCEL_MARKER));
    resumed_child
        .reply
        .send(support::canned_reply(REPLY))
        .unwrap();
    let resumed_parent = restored_request(&host, &requests, "task parent after resumed task_wait");
    assert!(contains(&resumed_parent, TASK_PARENT));
    assert!(contains(&resumed_parent, REPLY));
    assert!(!contains(&resumed_parent, PARTIAL));
    assert!(!contains(&resumed_parent, CANCEL_MARKER));
    let files = host.fs.files();
    assert!(
        files
            .iter()
            .any(|(path, bytes)| path == &marker && bytes == b"++")
    );
    if graceful {
        assert!(
            files
                .iter()
                .any(|(path, bytes)| path == &non_resumable_marker && bytes == b"+")
        );
        assert!(
            files
                .iter()
                .any(|(path, bytes)| path == &completed_marker && bytes == b"+")
        );
    }
    let batch_messages: Vec<_> = resumed_parent
        .messages
        .iter()
        .filter(|message| {
            message.content.iter().any(|block| {
                matches!(block, ContentBlock::ToolResult { tool_use_id, .. }
                    if batch_ids.contains(&tool_use_id.as_str()))
            })
        })
        .collect();
    let [batch] = batch_messages.as_slice() else {
        panic!("expected one tool-result message for the batch, got {batch_messages:?}");
    };
    assert_eq!(batch.role, Role::User);
    let results: Vec<_> = batch
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error,
            } => Some((tool_use_id.as_str(), content.as_str(), *is_error)),
            _ => None,
        })
        .collect();
    let (&(wait_id, wait_output, wait_error), siblings) = results.split_first().unwrap();
    assert_eq!((wait_id, wait_error), (TASK_WAIT, false));
    if graceful {
        assert_eq!(
            siblings,
            &[
                (COMPLETED_NON_RESUMABLE, COMPLETED_OUTPUT, false),
                (NON_RESUMABLE, RESTART_TOOL_INTERRUPTION, true),
            ]
        );
    } else {
        assert!(siblings.is_empty());
    }
    let result: Value = serde_json::from_str(wait_output).unwrap();
    assert_eq!(result["status"], "done");
    assert_eq!(result["result"]["turn_id"], task["turn_id"]);
    assert_eq!(result["result"]["text"], REPLY);
    resumed_parent
        .reply
        .send(support::canned_reply(REPLY))
        .unwrap();
    command(&host, "wait_parent");
    command(&host, "publish");
    assert_eq!(ids(&host), saved_ids);
    let recovered = TestSession::load(session_id, &state).unwrap();
    assert!(
        !serde_json::to_string(&child_transcripts(&recovered))
            .unwrap()
            .contains(PARTIAL)
    );
    assert_eq!(
        recovered.latest_state().unwrap().agents.len(),
        prefix.latest_state().unwrap().agents.len()
    );
    if graceful {
        let parent: AgentId = saved_ids["parent"].as_str().unwrap().parse().unwrap();
        let transcript_key = &recovered.latest_state().unwrap().agents[&parent].transcript_key;
        let transcript = recovered.subagent_history_snapshot(transcript_key).unwrap();
        let stored_batch: Vec<_> = transcript
            .messages
            .iter()
            .filter(|message| {
                message.content.iter().any(|block| {
                    matches!(block, ContentBlock::ToolResult { tool_use_id, .. }
                    if batch_ids.contains(&tool_use_id.as_str()))
                })
            })
            .collect();
        let [completed, resumed] = stored_batch.as_slice() else {
            panic!("expected separate saved and resumed tool-result messages");
        };
        assert_eq!(completed.content, [batch.content[1].clone()]);
        assert_eq!(resumed.content.len(), 2);
        assert!(resumed.content.contains(&batch.content[0]));
        assert!(resumed.content.contains(&batch.content[2]));
    }
    for turn in [
        saved_ids["turns"][0]["turn"].clone(),
        task["turn_id"].clone(),
    ] {
        let turn: TurnId = turn.as_str().unwrap().parse().unwrap();
        let outcomes: Vec<_> = recovered
            .state()
            .iter()
            .filter_map(|record| match &record.change {
                StateChange::Turn { result, .. } if result.outcome.turn_id == turn => {
                    Some(&result.outcome.status)
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            outcomes,
            vec![&StoredTurnStatus::Completed {
                reason: StoredDoneReason::EndTurn
            }]
        );
    }
    let calls = provider.calls.load(Ordering::SeqCst);
    let host = host.crash_restart_host(tmp.path());
    command(&host, "inspect");
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert!(requests.is_empty());
}

/// A host with the real `task` plugin whose root never finishes its turn.
fn open_task_host(tmp: &Path) -> (RestartHost, flume::Receiver<Request>) {
    let state = StateDir::from_path(tmp.into());
    let mut session = TestSession::new(support::default_model().id, tmp.to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    let plugins = tmp.join("plugins");
    fs.seed(
        &plugins.join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.join(IDS)).to_string())
            .into_bytes(),
    );
    fs.seed(
        &plugins.join(format!("{TASK_PLUGIN}.lua")),
        TASK_SOURCE.as_bytes().to_vec(),
    );
    let (send, requests) = flume::unbounded();
    let host = RestartHost::open_with_root_turn(
        tmp,
        session.id,
        fs,
        vec![TASK_PLUGIN.into(), PLUGIN.into()],
        Arc::new(GatedProvider {
            requests: send,
            calls: AtomicUsize::new(0),
            first_stream_drop: None,
        }),
        Arc::new(|_| Box::pin(std::future::pending())),
    );
    (host, requests)
}

fn spawn_task_child() -> StreamResponse {
    support::canned_tool_use(
        TASK_SPAWN,
        json!({
            "description": "disk restart child",
            "prompt": TASK_CHILD,
            "subagent_type": "general",
        }),
    )
}

/// A subagent has answered and waits for its own subagent when makima stops.
/// Whatever record was the last one saved, it goes on waiting after the
/// restart, answers once more with the report it waited for, and its parent
/// gets that answer once.
#[test]
fn a_subagent_waits_for_its_own_subagent_across_a_crash() {
    const EARLY_ANSWER: &str = "answer before the report";
    const FULL_ANSWER: &str = "answer with the report";
    const REPORT: &str = "child_result";
    let tmp = tempfile::tempdir().unwrap();
    let (mut host, requests) = open_task_host(tmp.path());
    let answer = |request: Request| {
        let from_parent = contains(&request, TASK_PARENT);
        assert_eq!(request.messages.last().unwrap().role, Role::User);
        let reply = match (from_parent, contains(&request, TASK_SPAWN)) {
            (true, false) => spawn_task_child(),
            (true, true) if contains(&request, REPORT) => support::canned_reply(FULL_ANSWER),
            (true, true) => support::canned_reply(EARLY_ANSWER),
            (false, _) => support::canned_reply(REPLY),
        };
        request.reply.send(reply).unwrap();
        from_parent
    };
    command(&host, "reporting_parent");
    let ids = ids(&host);
    let parent: AgentId = ids["parent"].as_str().unwrap().parse().unwrap();
    let turn: TurnId = ids["turns"][0]["turn"].as_str().unwrap().parse().unwrap();
    let root = host.root.target.id();
    let settle = |host: &RestartHost| {
        smol::block_on(bounded_at("parent turn", async {
            let mut settled = pin!(restored_result(host, parent, turn));
            let mut asked = 0;
            loop {
                let next = futures_lite::future::or(async { Err(settled.as_mut().await) }, async {
                    Ok(requests.recv_async().await.unwrap())
                });
                match next.await {
                    Ok(request) => asked += usize::from(answer(request)),
                    Err(result) => break (result, asked),
                }
            }
        }))
    };

    let (result, _) = settle(&host);
    assert_eq!(result.text, FULL_ANSWER);
    let published = String::from_utf8(host.capture_journal(tmp.path())).unwrap();
    let records: Vec<_> = published.split_inclusive('\n').collect();
    let answered = records
        .iter()
        .position(|record| record.contains(EARLY_ANSWER))
        .unwrap();
    let settled = (answered..records.len())
        .find(|&end| has_terminal(records[..=end].concat().as_bytes(), turn))
        .unwrap();
    for end in answered + 1..=settled {
        host = host.restart_from(tmp.path(), records[..end].concat().into_bytes());
        let (result, asked) = settle(&host);
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
        assert_eq!(result.text, FULL_ANSWER, "restarted after record {end}");

        let saved = host.capture_journal(tmp.path());
        let session: TestSession = load_jsonl(&saved, &tmp.path().to_string_lossy()).unwrap();
        let state = session.latest_state().unwrap();
        let history = session
            .subagent_history_snapshot(&state.agents[&parent].transcript_key)
            .unwrap();
        for once in [EARLY_ANSWER, FULL_ANSWER, REPORT] {
            let messages = history.messages.iter();
            let holding = messages
                .filter(|message| message.first_text_content().unwrap_or("").contains(once));
            assert_eq!(holding.count(), 1, "{once} after record {end}");
        }
        let full_answer_saved = records[..end].concat().contains(FULL_ANSWER);
        assert_eq!(asked, usize::from(!full_answer_saved));
        let reports: Vec<_> = session
            .state()
            .iter()
            .filter(|record| record.agent == Some(root))
            .filter_map(|record| match &record.change {
                StateChange::Delivery {
                    id,
                    op: StoredDeliveryOp::Queued(report),
                } => Some((*id, report.result.text.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(
            reports,
            [((parent, turn), StoredPayload::Inline(FULL_ANSWER.into()))]
        );
    }
}

/// A subagent has answered and waits for its own subagent, which cannot come
/// back after the restart because its model is gone. The turn ends all the
/// same, also when that subagent holds input for the user.
#[test_case(false; "nothing_held")]
#[test_case(true; "held_input")]
fn a_subagent_does_not_wait_for_one_that_cannot_come_back(held: bool) {
    const GONE_MODEL: &str = "gone/model";
    let tmp = tempfile::tempdir().unwrap();
    let (host, requests) = open_task_host(tmp.path());
    command(&host, "reporting_parent");
    let saved = ids(&host);
    let parent: AgentId = saved["parent"].as_str().unwrap().parse().unwrap();
    let turn: TurnId = saved["turns"][0]["turn"].as_str().unwrap().parse().unwrap();
    request(&requests, "parent before its child")
        .reply
        .send(spawn_task_child())
        .unwrap();
    let requested = [(); 2].map(|()| request(&requests, "parent and child"));
    let (answering, child_running): (Vec<_>, Vec<_>) = requested
        .into_iter()
        .partition(|request| contains(request, TASK_PARENT));
    for request in answering {
        request.reply.send(support::canned_reply(REPLY)).unwrap();
    }
    let journal = host.manager.journal();
    smol::block_on(bounded_at(
        "saved answer of the parent",
        poll_until(RESTORED_REQUEST_TIMEOUT, || {
            let history = journal.projection().histories[&parent].clone();
            let last = history.messages.last()?.first_text_content()?;
            (last == REPLY).then_some(())
        }),
    ))
    .unwrap();

    let view = journal.snapshot().fold().unwrap();
    let child = view
        .agents
        .values()
        .find(|record| record.parent == Some(parent))
        .unwrap()
        .id;
    let scope = &view.scopes[&Some(child)];
    let mut config = scope.config.clone().unwrap();
    config.model = GONE_MODEL.parse().unwrap();
    let hold = [
        StateChange::Admitted {
            turn: TurnId::generate(),
            origin: StoredTurnOrigin::User,
        },
        StateChange::InputHold {
            held: true,
            every_origin: false,
        },
    ];
    let changes = [StateChange::Config(config)]
        .into_iter()
        .chain(hold.into_iter().filter(|_| held));
    journal
        .commit(JournalCommit {
            changes: changes
                .map(|change| JournalChange {
                    agent: Some(child),
                    generation: scope.generation,
                    change,
                })
                .collect(),
            ..Default::default()
        })
        .unwrap();
    let host = host.crash_restart_host(tmp.path());
    drop(child_running);

    let result = smol::block_on(bounded_at("parent turn", async {
        let mut settled = pin!(restored_result(&host, parent, turn));
        loop {
            let next = futures_lite::future::or(async { Err(settled.as_mut().await) }, async {
                Ok(requests.recv_async().await.unwrap())
            });
            match next.await {
                Ok(request) => request.reply.send(support::canned_reply(REPLY)).unwrap(),
                Err(result) => break result,
            }
        }
    }));
    assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
    assert_eq!(result.text, REPLY);
}

/// A {follow_up} is a turn that a plugin starts with `after_turn`.
#[test_case(false, false; "pending")]
#[test_case(true, false; "already_consumed")]
#[test_case(false, true; "pending_in_a_follow_up")]
#[test_case(true, true; "already_consumed_in_a_follow_up")]
fn joined_input_survives_crash_exactly_once(consumed: bool, follow_up: bool) {
    const FIRST: &str = TASK_PARENT;
    const EARLIER: &str = "turn before the follow-up";
    const JOINED: &str = "joined request across restart";
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let (send, requests) = flume::unbounded();
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let host = RestartHost::open_with_provider(
        tmp.path(),
        session.id,
        fs,
        vec![PLUGIN.into()],
        Arc::new(GatedProvider {
            requests: send,
            calls: AtomicUsize::new(0),
            first_stream_drop: None,
        }),
    );
    command(&host, "joined_parent");
    let saved = ids(&host);
    let child: AgentId = saved["parent"].as_str().unwrap().parse().unwrap();
    let actor = host.manager.actor(child).unwrap();
    let submit = |text: &str| {
        actor
            .submit(
                AgentInput::new(text.into(), Vec::new()),
                None,
                text.into(),
                TurnAdmissionOptions::default(),
            )
            .unwrap()
    };
    let turn = if follow_up {
        let earlier = submit(EARLIER);
        let answered = request(&requests, "earlier request");
        answered.reply.send(support::canned_reply(REPLY)).unwrap();
        smol::block_on(async {
            bounded(earlier.wait()).await;
            bounded(actor.runtime_barrier()).await.unwrap();
        });
        actor.follow_up(FIRST).unwrap()
    } else {
        submit(FIRST)
    }
    .turn_id();
    let parked = request(&requests, "initial request");
    assert_eq!(submit(JOINED).turn_id(), turn);
    assert!(!contains(&parked, JOINED));
    let parked = if consumed {
        parked.reply.send(support::canned_reply(REPLY)).unwrap();
        let request = request(&requests, "request with drained input");
        assert!(contains(&request, JOINED));
        request
    } else {
        parked
    };
    let host = host.crash_restart_host(tmp.path());
    drop(parked);
    let request = restored_request(&host, &requests, "resumed request with joined input");
    assert!(contains(&request, FIRST));
    assert_eq!(
        request
            .messages
            .iter()
            .filter(|message| {
                message.content.iter().any(
                    |block| matches!(block, ContentBlock::Text { text } if text.contains(JOINED)),
                )
            })
            .count(),
        1
    );
    request.reply.send(support::canned_reply(REPLY)).unwrap();
    let ticket = host
        .manager
        .actor(child)
        .unwrap()
        .turn_ticket(turn)
        .unwrap();
    assert!(matches!(
        smol::block_on(bounded(ticket.wait())),
        TurnOutcome::Completed { .. }
    ));
    smol::block_on(bounded(host.manager.wait_settled()));
    assert!(requests.is_empty());
}

const MEASURED_CONTEXT: u32 = 170_000;
const RESTART_CHECKPOINT: &str = "restart checkpoint";
const NEXT_PROMPT: &str = "restart next prompt";
const FAILED_PROMPT: &str = "restart failed prompt";
const MEASURED_PROMPT: &str = "restart measured prompt";
const OVERSIZED_MARKER: &str = "oversized final reply";
/// Estimated over the default model's threshold on its own.
const OVERSIZED_CHARS: usize = 700_000;

fn open_checkpoint_host(tmp: &std::path::Path) -> (RestartHost, flume::Receiver<Request>, AgentId) {
    let state = StateDir::from_path(tmp.into());
    let mut session = TestSession::new(support::default_model().id, tmp.to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.join(IDS)).to_string())
            .into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let host = RestartHost::open_with_provider(
        tmp,
        session.id,
        fs,
        vec![PLUGIN.into()],
        Arc::new(GatedProvider {
            requests: send,
            calls: AtomicUsize::new(0),
            first_stream_drop: None,
        }),
    );
    command(&host, "checkpoint_parent");
    let child = ids(&host)["parent"].as_str().unwrap().parse().unwrap();
    (host, requests, child)
}

fn start_command(host: &RestartHost, action: &str) -> flume::Receiver<Result<(), String>> {
    run_command(
        &host.host.command_registry(),
        &format!("{COMMAND} {action}"),
        0,
        Some(host.root.clone()),
    )
}

fn finish_command(finished: flume::Receiver<Result<(), String>>, action: &str) {
    assert_eq!(
        smol::block_on(bounded_at(action, finished.recv_async())).unwrap(),
        Ok(())
    );
}

fn measured_turn(
    host: &RestartHost,
    requests: &flume::Receiver<Request>,
    child: AgentId,
    reply: StreamResponse,
) -> TurnOutcome {
    let ticket = host
        .manager
        .actor(child)
        .unwrap()
        .submit(
            AgentInput::new(MEASURED_PROMPT.into(), Vec::new()),
            None,
            MEASURED_PROMPT.into(),
            SubmitWhen::Queue.into(),
        )
        .unwrap();
    request(requests, "measured turn")
        .reply
        .send(reply)
        .unwrap();
    smol::block_on(bounded_at("measured turn", ticket.wait()))
}

/// Whether the journal holds a terminal record for {turn}.
fn has_terminal(journal: &[u8], turn: TurnId) -> bool {
    fn find(value: &Value, turn: &Value) -> bool {
        match value {
            Value::Object(map) => {
                (map.get("kind") == Some(&json!("turn")) && map.get("turn") == Some(turn))
                    || map.values().any(|value| find(value, turn))
            }
            Value::Array(values) => values.iter().any(|value| find(value, turn)),
            _ => false,
        }
    }
    let turn = json!(turn);
    journal
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
        .any(|record| find(&record, &turn))
}

/// A provider-measured size over the threshold, with a message estimate
/// under it, survives a failed compaction before the next turn and a
/// resume: the failed turn sends nothing and its input goes to the history
/// once, where the restart finds it; the measurement still covers what it
/// measured, so the first turn after the restart compacts before its
/// request, which carries the failed input right after the checkpoint,
/// once, before its own.
#[test]
fn measured_context_survives_failed_compaction_and_resume() {
    let tmp = tempfile::tempdir().unwrap();
    let (host, requests, child) = open_checkpoint_host(tmp.path());
    let mut reply = support::canned_reply(REPLY);
    reply.usage.input = MEASURED_CONTEXT;
    let outcome = measured_turn(&host, &requests, child, reply);
    assert!(matches!(
        outcome,
        TurnOutcome::Completed {
            context_size: MEASURED_CONTEXT,
            measured_tip: Some(_),
            ..
        }
    ));
    command(&host, "fail_compaction");
    command(&host, "send_failed");
    assert!(requests.is_empty());
    let measured = |host: &RestartHost| {
        host.manager.journal().snapshot().fold().unwrap().scopes[&Some(child)]
            .last_measurement
            .map(|measurement| measurement.context_size)
    };
    assert_eq!(measured(&host), Some(MEASURED_CONTEXT));

    let failed_input = |host: &RestartHost| {
        let history = host.manager.full_history(child, false).unwrap();
        let kept = history
            .iter()
            .filter(|message| {
                message
                    .first_text_content()
                    .is_some_and(|text| text.contains(FAILED_PROMPT))
            })
            .count();
        (
            kept,
            history
                .last()
                .and_then(|last| last.first_text_content().map(str::to_owned)),
        )
    };
    assert_eq!(failed_input(&host), (1, Some(FAILED_PROMPT.to_owned())));

    let host = host.restart_host(tmp.path());
    assert_eq!(measured(&host), Some(MEASURED_CONTEXT));
    assert_eq!(failed_input(&host), (1, Some(FAILED_PROMPT.to_owned())));
    let finished = start_command(&host, "send_ok");
    let next = request(&requests, "first request after resume");
    let order = [RESTART_CHECKPOINT, FAILED_PROMPT, NEXT_PROMPT];
    let sent: Vec<_> = next
        .messages
        .iter()
        .filter_map(|message| {
            let text = message.first_text_content()?;
            order.into_iter().find(|wanted| text.contains(wanted))
        })
        .collect();
    assert_eq!(sent, order);
    assert!(!contains(&next, REPLY) && !contains(&next, MEASURED_PROMPT));
    next.reply.send(support::canned_reply(REPLY)).unwrap();
    finish_command(finished, "send_ok");
    assert!(requests.is_empty());
}

/// A crash after the final reply is journaled but before its outcome is
/// leaves no measurement. The restored turn ends with that reply, and the
/// next one estimates the history over the threshold and compacts before its
/// first request.
#[test]
fn crash_before_settlement_compacts_before_the_next_turn() {
    let tmp = tempfile::tempdir().unwrap();
    let (host, requests, child) = open_checkpoint_host(tmp.path());
    let actor = host.manager.actor(child).unwrap();
    let (retired, release) = actor
        .checkpoints()
        .pause(ActorCheckpoint::AfterFinalizationRetire);
    let ticket = actor
        .submit(
            AgentInput::new(MEASURED_PROMPT.into(), Vec::new()),
            None,
            MEASURED_PROMPT.into(),
            SubmitWhen::Queue.into(),
        )
        .unwrap();
    let oversized = format!("{OVERSIZED_MARKER} {}", "x".repeat(OVERSIZED_CHARS));
    request(&requests, "turn before crash")
        .reply
        .send(support::canned_reply(&oversized))
        .unwrap();
    retired.recv_timeout(RESTORED_REQUEST_TIMEOUT).unwrap();
    let published = host.capture_journal(tmp.path());
    assert!(
        published
            .windows(OVERSIZED_MARKER.len())
            .any(|window| window == OVERSIZED_MARKER.as_bytes())
    );
    assert!(!has_terminal(&published, ticket.turn_id()));
    release.send(()).unwrap();
    drop(actor);
    let host = host.restart_from(tmp.path(), published);
    let result = smol::block_on(bounded(restored_result(&host, child, ticket.turn_id())));
    assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
    assert_eq!(result.text, oversized);
    assert!(requests.is_empty());
    assert!(has_terminal(
        &host.capture_journal(tmp.path()),
        ticket.turn_id()
    ));
    let finished = start_command(&host, "send_ok");
    let next = request(&requests, "first request after crash");
    assert!(contains(&next, RESTART_CHECKPOINT));
    assert!(!contains(&next, OVERSIZED_MARKER));
    next.reply.send(support::canned_reply(REPLY)).unwrap();
    finish_command(finished, "send_ok");
}

/// AC.27: a session killed with two prompts queued on the busy root and a
/// parent's send queued on a busy child delivers each exactly once, in
/// order, after it reopens.
#[test]
fn queued_root_prompts_and_parent_send_run_once_in_order_after_crash() {
    const ROOT_RUNNING: &str = "crash running root prompt";
    const ROOT_QUEUED: [&str; 2] = ["crash first queued prompt", "crash second queued prompt"];
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().into());
    let mut session = TestSession::new(support::default_model().id, tmp.path().to_str().unwrap());
    session.save(&state).unwrap();
    let session_id = session.id;
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &tmp.path().join("plugins").join(format!("{PLUGIN}.lua")),
        SOURCE
            .replace("__IDS_PATH__", &json!(tmp.path().join(IDS)).to_string())
            .into_bytes(),
    );
    let (send, requests) = flume::unbounded();
    let provider = Arc::new(GatedProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        first_stream_drop: None,
    });
    let root_provider = Arc::clone(&provider);
    let host = RestartHost::open_with_root_turn(
        tmp.path(),
        session_id,
        fs,
        vec![PLUGIN.into()],
        provider.clone(),
        Arc::new(move |messages| {
            let provider = Arc::clone(&root_provider);
            Box::pin(async move {
                provider.calls.fetch_add(1, Ordering::SeqCst);
                provider.request(messages).await;
                None
            })
        }),
    );
    command(&host, "running");
    let child_running = request(&requests, "child running before crash");
    assert!(contains(&child_running, RUNNING));
    let root = host.root.target.id();
    let actor = host.manager.actor(root).unwrap();
    let submit = |text: &str| {
        actor
            .submit(
                AgentInput::new(text.into(), Vec::new()),
                None,
                text.into(),
                TurnAdmissionOptions {
                    when: SubmitWhen::Queue,
                    provenance: TurnProvenance {
                        origin: TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap()
            .turn_id()
    };
    let root_turns: Vec<TurnId> = [ROOT_RUNNING]
        .into_iter()
        .chain(ROOT_QUEUED)
        .map(submit)
        .collect();
    let root_running = request(&requests, "root prompt running before crash");
    assert!(contains(&root_running, ROOT_RUNNING));
    assert_eq!(actor.snapshot().queued, ROOT_QUEUED.len());
    drop(actor);
    let calls = provider.calls.load(Ordering::SeqCst);
    let host = host.crash_restart_host(tmp.path());
    drop((child_running, root_running));
    let mut prompts: BTreeMap<bool, Vec<&str>> = BTreeMap::new();
    for stage in 0..ROOT_QUEUED.len() + 3 {
        let next = restored_request(&host, &requests, &format!("restored request {stage}"));
        let last_user = serde_json::to_string(
            next.messages
                .iter()
                .rfind(|message| message.role == Role::User)
                .unwrap(),
        )
        .unwrap();
        let prompt = [RUNNING, QUEUED, ROOT_RUNNING]
            .into_iter()
            .chain(ROOT_QUEUED)
            .find(|prompt| last_user.contains(prompt))
            .unwrap();
        prompts
            .entry(contains(&next, RUNNING))
            .or_default()
            .push(prompt);
        next.reply.send(support::canned_reply(REPLY)).unwrap();
    }
    assert_eq!(prompts[&true], [RUNNING, QUEUED]);
    assert_eq!(
        prompts[&false],
        [ROOT_RUNNING]
            .into_iter()
            .chain(ROOT_QUEUED)
            .collect::<Vec<_>>()
    );
    command(&host, "wait_all");
    let actor = host.manager.actor(root).unwrap();
    for turn in root_turns {
        let ticket = actor.turn_ticket(turn).unwrap();
        assert!(matches!(
            smol::block_on(bounded(ticket.wait())),
            TurnOutcome::Completed { .. }
        ));
    }
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        calls + ROOT_QUEUED.len() + 3
    );
    assert!(requests.is_empty());
    smol::block_on(bounded(host.manager.journal().flush())).unwrap();
    let recovered = TestSession::load(session_id, &state).unwrap();
    let transcripts = child_transcripts(&recovered);
    let user_texts = |messages: &[Message], text: &str| {
        messages
            .iter()
            .filter(|message| {
                message.role == Role::User
                    && message.content.iter().any(
                        |block| matches!(block, ContentBlock::Text { text: found } if found.contains(text)),
                    )
            })
            .count()
    };
    for text in [RUNNING, QUEUED] {
        let count: usize = transcripts
            .values()
            .map(|messages| user_texts(messages, text))
            .sum();
        assert_eq!(count, 1);
    }
    for text in [ROOT_RUNNING].into_iter().chain(ROOT_QUEUED) {
        assert_eq!(user_texts(recovered.messages(), text), 1);
    }
}
