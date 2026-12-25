use super::*;
use crate::support::BUNDLE;
use makima_storage::StateDir;

fn goal_fixture() -> (
    PluginHost,
    tempfile::TempDir,
    makima_storage::session_lock::ClaimedSessionLock,
    makima_storage::plugin_session::PluginSession,
    AgentManagerHandle,
    makima_agent::AgentRef,
    makima_lua::orchestration::TrustedTarget,
    flume::Receiver<CapturedRequest>,
    flume::Receiver<makima_agent::Envelope>,
) {
    goal_fixture_with(None, "")
}

/// {compaction} names the root's strategy and loads the bundled ones;
/// {probe} runs with the goal reducer in scope.
fn goal_fixture_with(
    compaction: Option<&str>,
    probe: &str,
) -> (
    PluginHost,
    tempfile::TempDir,
    makima_storage::session_lock::ClaimedSessionLock,
    makima_storage::plugin_session::PluginSession,
    AgentManagerHandle,
    makima_agent::AgentRef,
    makima_lua::orchestration::TrustedTarget,
    flume::Receiver<CapturedRequest>,
    flume::Receiver<makima_agent::Envelope>,
) {
    let registry = Arc::new(ToolRegistry::new());
    let source = format!(
        "local function build_reducer()\n{}\nend\nlocal reducer = build_reducer()\n{probe}\nlocal function require(_) return reducer end\n{}",
        include_str!("../../../plugins/goal/goal_reducer.lua"),
        include_str!("../../../plugins/goal/init.lua")
    );
    let host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
    host.load_source("goal", &source).unwrap();
    if compaction.is_some() {
        host.load_source(
            "compaction",
            include_str!("../../../plugins/compaction/init.lua"),
        )
        .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let id = MakimaId::generate();
    let lease = makima_storage::session_lock::claim(&StateDir::from_path(dir.path().into()), &id)
        .unwrap()
        .unwrap();
    let sidecar =
        makima_storage::plugin_session::PluginSession::new(id, lease.publication_guard()).unwrap();
    let (manager, root, target, requests, events) =
        open_goal_root(&host, sidecar.clone(), compaction);
    (
        host, dir, lease, sidecar, manager, root, target, requests, events,
    )
}

fn open_goal_root(
    host: &PluginHost,
    sidecar: makima_storage::plugin_session::PluginSession,
    compaction: Option<&str>,
) -> (
    AgentManagerHandle,
    makima_agent::AgentRef,
    TrustedTarget,
    flume::Receiver<CapturedRequest>,
    flume::Receiver<makima_agent::Envelope>,
) {
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    manager.enable_tool_attachments();
    manager.bind_plugin_session(sidecar.clone());
    let (requests_tx, requests) = flume::unbounded();
    let (mut context, events, _cancel) = support::ctx_with_provider(Arc::new(ScriptedProvider {
        requests: requests_tx,
    }));
    context.registry = host.registry();
    context.session_id = Some(SessionRef::from_id(sidecar.id()));
    let config = support::effective_config(&context)
        .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()))
        .with_compaction(compaction.map(Into::into));
    let root = smol::block_on(manager.create_root_with_config(
        Some(config),
        Vec::new(),
        None,
        |_| Ok::<_, String>(Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    let target = support::install_root(host, root.clone(), context);
    (manager, root, target, requests, events)
}

#[test]
fn goal_reopen_pauses_committed_activation_without_replaying_announcement() {
    smol::block_on(async {
        let (host, dir, lease, sidecar, manager, _, target, requests, _) = goal_fixture();
        let registry = host.command_registry();
        assert_eq!(
            bounded_at(
                "set goal",
                run_command(&registry, "/goal Verify release", 0, Some(target)).recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let old_request = bounded_at("original announcement", requests.recv_async())
            .await
            .unwrap();
        assert_eq!(support::tool_names(&old_request.tools), ["goal"]);
        let id = sidecar.id();
        // Skip the graceful Lua drain, as an abrupt process exit would.
        manager.retire_plugin_session();
        shutdown_manager(&manager).await;
        lease.release().unwrap();

        let lease =
            makima_storage::session_lock::claim(&StateDir::from_path(dir.path().into()), &id)
                .unwrap()
                .unwrap();
        let sidecar =
            makima_storage::plugin_session::PluginSession::new(id, lease.publication_guard())
                .unwrap();
        assert_eq!(
            sidecar.read("goal", "goal").unwrap().unwrap()["state"],
            "active"
        );
        let (manager, root, target, requests, _) = open_goal_root(&host, sidecar.clone(), None);
        let actor = root.actor().unwrap();
        assert!(actor.latest_ticket().is_none());
        assert_eq!(
            bounded_at(
                "inspect reopened goal",
                run_command(&registry, "/goal", 0, Some(target)).recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let record = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(record["state"], "paused");
        assert_eq!(record["objective"], "Verify release");
        assert_eq!(record["count"], 0);
        assert!(actor.latest_ticket().is_none());
        let user = actor
            .submit(
                AgentInput::new("ordinary input".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = bounded_at("ordinary input after reopen", requests.recv_async())
            .await
            .unwrap();
        assert!(support::tool_names(&request.tools).is_empty());
        assert_eq!(
            request.messages.last().unwrap().first_text_content(),
            Some("ordinary input")
        );
        request.reply.send(support::canned_reply("done")).unwrap();
        bounded_at("settle ordinary input", user.wait()).await;
        shutdown_manager(&manager).await;
    });
}

#[test_case::test_case(false; "cap")]
#[test_case::test_case(true; "tenth_claim")]
fn goal_queued_successor_observes_authoritative_tenth_settlement(claim: bool) {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture();
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        let actor = root.actor().unwrap();
        assert_eq!(
            bounded_at("set goal", command("/goal Run tests").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let request = || bounded_at("goal provider request", requests.recv_async());
        let mut current = request().await.unwrap();
        for i in 1..=10 {
            assert_eq!(support::tool_names(&current.tools), ["goal"], "turn {i}");
            let prior = actor.latest_ticket().unwrap();
            let queued = actor
                .submit(
                    AgentInput::new(format!("ordinary {i}"), Vec::new()),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            if i == 1 {
                current
                    .reply
                    .send(support::canned_tool_use("goal", json!({"op": "status"})))
                    .unwrap();
                current = request().await.unwrap();
                assert!(current.messages.iter().flat_map(|msg| &msg.content).any(|block| matches!(block, ContentBlock::ToolResult { content, is_error: false, .. } if content.contains("Run tests"))), "{:?}", current.messages);
            }
            if i == 10 && claim {
                current
                    .reply
                    .send(support::canned_tool_use(
                        "goal",
                        json!({"op": "complete", "evidence": "Passed"}),
                    ))
                    .unwrap();
                current = request().await.unwrap();
                assert!(last_attachment_output(&current).0.contains("Provisional"));
            }
            current.reply.send(support::canned_reply("done")).unwrap();
            current = request().await.unwrap();
            assert_ne!(prior.turn_id(), queued.turn_id());
        }
        assert!(support::tool_names(&current.tools).is_empty());
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], if claim { "complete" } else { "capped" });
        assert_eq!(saved["count"], 10);
        current.reply.send(support::canned_reply("done")).unwrap();
        shutdown_manager(&manager).await;
    });
}

/// The model reports completion, and then a message joins the same follow-up.
/// The report still counts once the turn has answered the message.
#[test]
fn goal_confirms_the_claim_of_a_follow_up_that_a_message_joined() {
    const FOLLOW_UP: &str = "go on";
    const MESSAGE: &str = "also check the docs";
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture();
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        let actor = root.actor().unwrap();
        let request = || bounded_at("goal provider request", requests.recv_async());
        let set = command("/goal Run tests");
        bounded_at("set goal", set.recv_async())
            .await
            .unwrap()
            .unwrap();
        let first = request().await.unwrap();
        first.reply.send(support::canned_reply("done")).unwrap();
        let ticket = actor.latest_ticket().unwrap();
        bounded_at("first turn", ticket.wait()).await;
        bounded_at("idle root", actor.runtime_barrier())
            .await
            .unwrap();

        let turn = actor.follow_up(FOLLOW_UP).unwrap();
        let claiming = request().await.unwrap();
        claiming
            .reply
            .send(support::canned_tool_use(
                "goal",
                json!({"op": "complete", "evidence": "Passed"}),
            ))
            .unwrap();
        let claimed = request().await.unwrap();
        assert!(last_attachment_output(&claimed).0.contains("Provisional"));
        let message = actor
            .submit(
                AgentInput::new(MESSAGE.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Join.into(),
            )
            .unwrap();
        assert_eq!(message.turn_id(), turn.turn_id());
        claimed.reply.send(support::canned_reply("done")).unwrap();
        let answering = request().await.unwrap();
        assert!(answering.mentions(MESSAGE));
        answering.reply.send(support::canned_reply("done")).unwrap();
        bounded_at("follow-up", turn.wait()).await;

        let inspect = command("/goal");
        bounded_at("inspect goal", inspect.recv_async())
            .await
            .unwrap()
            .unwrap();
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], "complete", "{saved:?}");
        assert_eq!(saved["count"], 2);
        assert!(requests.is_empty());
        shutdown_manager(&manager).await;
    });
}

/// Records the turn of every exposure the goal reduces; `/pr_exposed <turn>`
/// checks they all belong to that turn.
const EXPOSURE_PROBE: &str = r#"
    local exposed_turns = {}
    local reduce = reducer.reduce
    reducer.reduce = function(record, id, facts, ...)
        for _, fact in ipairs(facts) do
            if fact.kind == "exposed" then
                table.insert(exposed_turns, tostring(fact.turn))
            end
        end
        return reduce(record, id, facts, ...)
    end
    makima.api.register_command({
        name = "pr_exposed", tui_only = true, arguments = { raw = true },
        handler = function(opts)
            assert(#exposed_turns > 0, "no exposure was reduced")
            for _, turn in ipairs(exposed_turns) do
                assert(turn == opts.args, "exposed by turn " .. turn .. ", not " .. opts.args)
            end
        end,
    })
"#;

/// The root reports completion in the tool round that triggers an in-turn
/// `instruct` compaction. The fork advertises the inherited goal schema,
/// but a temporary agent never records exposure for the root: every
/// exposure the goal sees is the root's, and the claim counts when the
/// root's turn settles.
#[test]
fn goal_completion_survives_in_turn_instruct_compaction() {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture_with(Some("instruct"), EXPOSURE_PROBE);
        assert_eq!(
            bounded_at(
                "set goal",
                run_command(
                    &host.command_registry(),
                    "/goal Run tests",
                    0,
                    Some(target.clone())
                )
                .recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let request = || bounded_at("goal provider request", requests.recv_async());
        let first = request().await.unwrap();
        assert_eq!(support::tool_names(&first.tools), ["goal"]);
        let ticket = root.actor().unwrap().latest_ticket().unwrap();
        let mut claim =
            support::canned_tool_use("goal", json!({"op": "complete", "evidence": "Passed"}));
        claim.usage = MEASURED_OVER_THRESHOLD;
        first.reply.send(claim).unwrap();
        let fork = request().await.unwrap();
        assert_eq!(fork.purpose, InvocationPurpose::Compaction);
        assert_eq!(support::tool_names(&fork.tools), ["goal"]);
        fork.reply.send(support::canned_reply(HANDOFF)).unwrap();
        let next = request().await.unwrap();
        assert_eq!(texts(&next)[..2], [CHECKPOINT_QUESTION, HANDOFF]);
        next.reply.send(support::canned_reply(FINAL_REPLY)).unwrap();
        assert!(matches!(
            bounded_at("goal turn", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(
            bounded_at(
                "inspect goal",
                run_command(&host.command_registry(), "/goal", 0, Some(target.clone()))
                    .recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], "complete", "{saved:?}");
        assert_eq!(
            bounded_at(
                "exposures",
                run_command(
                    &host.command_registry(),
                    &format!("/pr_exposed {}", ticket.turn_id()),
                    0,
                    Some(target.clone())
                )
                .recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        assert!(requests.is_empty());
        shutdown_manager(&manager).await;
    });
}

const DURABLE_FORK_PROMPT: &str = "fork question";

const DURABLE_FORK_REPORT: &str = "child_result";

/// `/pr_fork` forks the root as a durable agent and asks it one question.
const DURABLE_FORK_COMMAND: &str = r#"
    makima.api.register_command({
        name = "pr_fork", tui_only = true,
        handler = function(_, ctx)
            local fork = assert(assert(ctx:agent()):fork(ctx))
            local result = assert(assert(fork:send(ctx, "fork question", { when = "idle" })):wait(ctx))
            assert(result.status == "completed", result.error and result.error.message)
            assert(fork:close(ctx))
        end,
    })
"#;

/// A durable fork sends the root's goal schema, so its requests keep the
/// root's cache, while the root finishes the turn that claimed completion.
/// Only the root owns the tool's exposure: the fork's request never replaces
/// it, and the claim counts when the root's turn settles. The fork's result
/// reaches the root afterwards as a turn of its own.
#[test]
fn goal_completion_survives_a_durable_fork_advertising_the_goal() {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture_with(None, &format!("{EXPOSURE_PROBE}{DURABLE_FORK_COMMAND}"));
        let command =
            |cmd: &str| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        assert_eq!(
            bounded_at("set goal", command("/goal Run tests").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let request = || bounded_at("goal provider request", requests.recv_async());
        let first = request().await.unwrap();
        let ticket = root.actor().unwrap().latest_ticket().unwrap();
        first
            .reply
            .send(support::canned_tool_use(
                "goal",
                json!({"op": "complete", "evidence": "Passed"}),
            ))
            .unwrap();
        let last = request().await.unwrap();
        assert!(last_attachment_output(&last).0.contains("Provisional"));
        let forked = command("/pr_fork");
        let fork = request().await.unwrap();
        assert!(fork.mentions(DURABLE_FORK_PROMPT));
        assert_eq!(fork.tools, last.tools);
        last.reply.send(support::canned_reply(FINAL_REPLY)).unwrap();
        assert!(matches!(
            bounded_at("goal turn", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        fork.reply.send(support::canned_reply(FINAL_REPLY)).unwrap();
        assert_eq!(
            bounded_at("fork command", forked.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let report = request().await.unwrap();
        assert!(report.mentions(DURABLE_FORK_REPORT));
        report
            .reply
            .send(support::canned_reply(FINAL_REPLY))
            .unwrap();
        assert_eq!(
            bounded_at("inspect goal", command("/goal").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], "complete", "{saved:?}");
        assert_eq!(
            bounded_at(
                "exposures",
                command(&format!("/pr_exposed {}", ticket.turn_id())).recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        assert!(requests.is_empty());
        shutdown_manager(&manager).await;
    });
}

#[test]
fn goal_replacement_rejects_same_turn_old_request_and_unload_drains_new_claim() {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture();
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        assert_eq!(
            bounded_at("set goal", command("/goal First objective").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let request = || bounded_at("goal provider request", requests.recv_async());
        let old_request = request().await.unwrap();
        let ticket = root.actor().unwrap().latest_ticket().unwrap();
        assert_eq!(
            bounded_at(
                "replace goal",
                command("/goal Second objective").recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let report = |call, evidence| {
            let mut report =
                support::canned_tool_use("goal", json!({"op": "complete", "evidence": evidence}));
            report.message.content[0] = ContentBlock::tool_use(
                call,
                "goal",
                json!({"op": "complete", "evidence": evidence}),
            );
            report
        };
        old_request
            .reply
            .send(report("old_goal", "Old evidence"))
            .unwrap();
        let next =
            futures_lite::future::race(async { requests.recv_async().await.unwrap() }, async {
                panic!("old turn settled: {:?}", ticket.wait().await)
            })
            .await;
        assert!(next.messages.iter().flat_map(|msg| &msg.content).any(|block| matches!(block, ContentBlock::ToolResult { content, is_error: true, .. } if content.contains("not offered the current goal"))));
        next.reply.send(report("new_goal", "Passed")).unwrap();
        let finish = bounded_at("final request after new report", requests.recv_async())
            .await
            .unwrap();
        assert!(last_attachment_output(&finish).0.contains("Provisional"));
        finish.reply.send(support::canned_reply("done")).unwrap();
        assert!(matches!(
            bounded_at("settle revised goal", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(sidecar.read("goal", "goal").unwrap().unwrap()["count"], 0);
        host.unload("goal").unwrap();
        let stored = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(stored["state"], "complete");
        assert_eq!(stored["objective"], "Second objective");
        assert_eq!(stored["count"], 1);
        shutdown_manager(&manager).await;
    });
}
