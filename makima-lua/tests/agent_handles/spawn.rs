use super::*;

#[test]
fn orchestration_completion_awaits_host_callback_and_returns_checkpoint_error() {
    const CHECKPOINT_ERROR: &str = "checkpoint unavailable";
    smol::block_on(async {
        let fixture = Fixture::start("pr5_completion_callback", "");
        let target = fixture.manager.root().unwrap();
        let (template, _, _cancel) = support::ctx_with_canned_provider();
        let services = AgentOrchestration::bind_root(
            Arc::default(),
            TrustedTarget {
                target: target.clone(),
                template,
            },
        );
        services
            .complete_turn(&target, HistorySnapshot::new(Vec::new()))
            .await
            .unwrap();
        let expected = target.id();
        let (entered, entries) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let completion: TurnCompletion = Arc::new(move |target, history| {
            assert_eq!(target.id(), expected);
            assert_eq!(history.messages.len(), 1);
            let entered = entered.clone();
            let released = released.clone();
            Box::pin(async move {
                entered.send_async(()).await.unwrap();
                released.recv_async().await.unwrap();
                Err(CHECKPOINT_ERROR.into())
            })
        });
        let services: Arc<dyn OrchestrationServices> =
            Arc::new(services.with_completion(completion));
        let history = HistorySnapshot::new(vec![Message::user("terminal history".into())]);
        let task = smol::spawn(services.complete_turn(&target, history));
        bounded_at("completion checkpoint entry", entries.recv_async())
            .await
            .unwrap();
        assert!(!task.is_finished());
        release.send(()).unwrap();
        assert_eq!(
            bounded_at("completion checkpoint acknowledgement", task).await,
            Err(CHECKPOINT_ERROR.into())
        );
        fixture.finish().await;
    });
}

#[test]
fn child_checkpoint_failure_fails_the_child_result() {
    const CHECKPOINT_ERROR: &str = "child checkpoint unavailable";
    smol::block_on(async {
        let completion: TurnCompletion =
            Arc::new(|_, _| Box::pin(async { Err(CHECKPOINT_ERROR.into()) }));
        let fixture = Fixture::start_with_options(
            "pr5_child_checkpoint_failure",
            FixtureOptions {
                completion: Some(completion),
                ..Default::default()
            },
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local result = assert(assert(child:send(ctx, "persist me", {{ when = "idle" }})):wait(ctx))
            assert(result.status == "failed", result.status)
            assert(result.error.kind == "internal" and result.error.message:find("{CHECKPOINT_ERROR}", 1, true), result.error.message)
            assert(child:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn spawn_seed_messages_and_replaced_system_reach_provider() {
    const TOOL: &str = "pr_spawn_seed";
    const REPLACED_SYSTEM: &str = "only this system prompt";
    const SEED_CALL: &str = "seed_call";
    const PROMPT: &str = "continue from the seed";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}},
                system = {{ replace = "{REPLACED_SYSTEM}" }},
                messages = {{
                    {{ role = "user", content = {{ {{ type = "text", text = "{SEED}" }} }} }},
                    {{ role = "assistant", content = {{ {{ type = "tool_use", id = "{SEED_CALL}", name = "read", input = {{ path = "seed" }} }} }} }},
                }},
            }}))
            assert(assert(assert(child:send(ctx, "{PROMPT}", {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        let request = fixture.request().await;
        assert_eq!(request.system, REPLACED_SYSTEM);
        assert!(
            matches!(&request.messages[0].content[..], [ContentBlock::Text { text }] if text == SEED)
        );
        assert!(
            matches!(&request.messages[1].content[..], [ContentBlock::ToolUse { id, .. }] if id == SEED_CALL)
        );
        assert!(matches!(
            &request.messages[2].content[0],
            ContentBlock::ToolResult { tool_use_id, content, is_error: true }
                if tool_use_id == SEED_CALL && content == makima_agent::UNAVAILABLE_RESULT
        ));
        assert!(request.mentions(PROMPT));
        request
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

/// A temporary child answering over the compaction threshold reaches no
/// nested compaction (no extra request), stays out of `list`, cannot be shown,
/// is charged once to the creating turn and to the session's per-model spend,
/// writes no agent record, and is closed and reaped when the creating task ends.
#[test]
fn temporary_child_is_hidden_charged_once_and_closed_with_its_ctx() {
    const TOOL: &str = "pr_temporary_child";
    const PROMPT: &str = "temporary child";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, tools = {{}}, temporary = true,
            }}))
            for _, listed in ipairs(assert(makima.agent.list(ctx))) do
                assert(listed:id() ~= child:id(), "temporary child is listed")
            end
            local shown, err = makima.agent.spawn(ctx, {{ temporary = true, show = true }})
            assert(shown == nil and err == "{SHOW_TEMPORARY_AGENT}", err)
            local turn = assert(child:send(ctx, "{PROMPT} " .. child:id(), {{ when = "idle" }}))
            assert(assert(turn:wait(ctx)).text == "{FIRST_REPLY}")
            assert(assert(child:status(ctx)).status == "idle")
        "#
            ),
        );
        let request = fixture.request().await;
        let child_id = request.messages.iter().rev().find_map(|message| {
            message
                .first_text_content()?
                .strip_prefix(PROMPT)?
                .trim()
                .parse::<AgentId>()
                .ok()
        });
        let child_id = child_id.expect("child id in the prompt");
        let mut reply = support::canned_reply(FIRST_REPLY);
        reply.usage = MEASURED_OVER_THRESHOLD;
        request.reply.send(reply).unwrap();
        let manager = fixture.manager.clone();
        poll_until(HANG_GUARD, || {
            matches!(manager.node(child_id), Err(ManagerError::UnknownAgent(_))).then_some(())
        })
        .await
        .expect("temporary child closed with its ctx");
        let journal = manager.journal();
        let outcome = fixture.finish().await;
        assert_eq!(outcome.usage(), MEASURED_OVER_THRESHOLD);
        let spend = journal.usage();
        assert_eq!(spend.tokens, MEASURED_OVER_THRESHOLD);
        assert_eq!(
            spend
                .by_model
                .values()
                .map(|usage| (usage.input, usage.output))
                .collect::<Vec<_>>(),
            [(
                MEASURED_OVER_THRESHOLD.input,
                MEASURED_OVER_THRESHOLD.output
            )]
        );
        assert!(journal.agent(child_id).is_none());
    });
}

/// The child's model calls the fixture tool, which runs in the child's turn
/// and holds it open while the parent reads the same history from its own ctx.
#[test]
fn history_from_running_turn_ctx_is_live_and_other_ctx_is_committed() {
    const TOOL: &str = "pr_history_views";
    const PROBED: &str = "history probed";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if history_probe then return history_probe(ctx) end
            local entered_gate, read_gate = makima.async.semaphore(1), makima.async.semaphore(1)
            local entered, read = entered_gate:acquire(), read_gate:acquire()
            local live
            history_probe = function(tool_ctx)
                live = assert(assert(tool_ctx:agent()):history(tool_ctx))
                entered:release()
                read_gate:acquire():release()
                return "{PROBED}"
            end
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true,
                messages = {{ {{ role = "user", content = {{ {{ type = "text", text = "{SEED}" }} }} }} }},
            }}))
            local seeded = assert(child:history(ctx))
            assert(#seeded == 1 and seeded[1].content[1].text == "{SEED}", #seeded)
            local turn = assert(child:send(ctx, "probe history", {{ when = "idle" }}))
            entered_gate:acquire():release()
            local committed = assert(child:history(ctx))
            read:release()
            assert(#committed == 1 and committed[1].content[1].text == "{SEED}", #committed)
            assert(#live == 3 and live[3].content[1].type == "tool_use", #live)
            assert(assert(turn:wait(ctx)).text == "{SECOND_REPLY}")
            assert(#assert(child:history(ctx)) == 5)
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        first
            .reply
            .send(support::canned_tool_use(TOOL, json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(second.mentions(PROBED));
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn history_leaves_out_image_data_on_request() {
    const TOOL: &str = "pr_history_image_data";
    const DATA: &str = "abc123";
    const UNKNOWN_OPTION: &str = "images";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}},
                messages = {{ {{ role = "user", content = {{
                    {{ type = "image", source = {{ media_type = "image/png", data = "{DATA}" }} }},
                    {{ type = "text", text = "{SEED}" }},
                }} }} }},
            }}))
            local function image(opts)
                local content = assert(child:history(ctx, opts))[1].content
                assert(content[2].text == "{SEED}")
                assert(content[1].type == "image" and content[1].source.media_type == "image/png")
                return content[1].source.data
            end
            assert(image({{ image_data = false }}) == "")
            assert(image() == "{DATA}" and image({{ image_data = true }}) == "{DATA}")
            local ok, err = pcall(child.history, child, ctx, {{ {UNKNOWN_OPTION} = false }})
            assert(not ok and tostring(err):find("{UNKNOWN_OPTION}", 1, true), tostring(err))
            assert(child:close(ctx))
        "#
            ),
        );
        fixture.finish().await;
    });
}

#[test]
fn replace_history_rejects_busy_and_empty_then_replaces_idle_with_reason() {
    const TOOL: &str = "pr_replace_history";
    const SUMMARY: &str = "summary of the first turn";
    const ORPHAN: &str = "orphaned tool output";
    const KEPT: &str = "text beside the orphan";
    const REASON: &str = "handoff";
    const SECOND_PROMPT: &str = "after the replacement";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local orphan = {{ type = "tool_result", tool_use_id = "gone", content = "{ORPHAN}" }}
            local replacement = {{
                {{ role = "user", content = {{ {{ type = "text", text = "{SUMMARY}" }} }} }},
                {{ role = "user", content = {{ orphan, {{ type = "text", text = "{KEPT}" }} }} }},
            }}
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local first = assert(child:send(ctx, "first prompt", {{ when = "idle" }}))
            local ok, err = child:replace_history(ctx, replacement)
            assert(ok == nil and err == "{AGENT_BUSY}", tostring(err))
            assert(first:wait(ctx))
            for _, empty in ipairs({{ {{}}, {{ {{ role = "user", content = {{ orphan }} }} }} }}) do
                ok, err = child:replace_history(ctx, empty)
                assert(ok == nil and err == "{EMPTY_HISTORY}", tostring(err))
            end
            local bad = {{ role = "assistant", content = {{ {{ type = "tool_use", id = "t1", name = "read", input = {{ limit = math.huge }} }} }} }}
            ok, err = child:replace_history(ctx, bad)
            assert(ok == nil and tostring(err):find("messages must be an array of provider messages", 1, true), tostring(err))
            assert(child:replace_history(ctx, replacement, {{ reason = "{REASON}" }}))
            local history = assert(child:history(ctx))
            assert(#history == 2 and #history[2].content == 1 and history[2].content[1].text == "{KEPT}", #history)
            assert(assert(assert(child:send(ctx, "{SECOND_PROMPT}", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let second = fixture.request().await;
        assert!(
            second.mentions(SUMMARY) && second.mentions(KEPT) && second.mentions(SECOND_PROMPT)
        );
        assert!(!second.mentions(ORPHAN) && !second.mentions(FIRST_REPLY));
        let snapshot = fixture.manager.journal().checkpoint_snapshot().unwrap();
        assert!(snapshot.state.iter().any(|record| matches!(
            &record.change,
            StateChange::Compaction { reason: Some(reason), .. } if reason == REASON
        )));
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const UNAVAILABLE_TOOL: &str = "tool not available for this agent";

const UNKNOWN_TOOL: &str = "unknown tool";

fn tool_call(id: &str, tool: &str) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(id, tool, json!({}))],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::ToolUse),
    }
}

/// The source's model calls the fixture tool, which forks the source from
/// inside its own turn: the fork's first request repeats the source's
/// request with the dangling call closed on the copy only, and the fork
/// calls the pinned tool. Once the source is idle, a durable fork reuses its
/// last request exactly, saves its frozen inputs, and fails a call to a
/// tool replaced after the fork was made.
#[test]
fn fork_reuses_source_request_and_dispatches_pinned_bindings() {
    const TOOL: &str = "pr_fork";
    const PROMPT: &str = "fork source";
    const HANDOFF: &str = "write the handoff";
    const RAN: &str = "ran inside the fork";
    const PROBED: &str = "fork probed";
    const SOURCE_CALL: &str = "source_call";
    const FORK_CALL: &str = "fork_call";
    const STALE_CALL: &str = "stale_call";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if fork_probe then return fork_probe(ctx) end
            local calls = 0
            fork_probe = function(tool_ctx)
                calls = calls + 1
                if calls > 1 then return "{RAN}" end
                local source = assert(tool_ctx:agent())
                local fork = assert(source:fork(tool_ctx, {{ temporary = true }}))
                local result = assert(assert(fork:send(tool_ctx, "{HANDOFF}", {{ when = "idle" }})):wait(tool_ctx))
                assert(result.text == "{SECOND_REPLY}", result.text)
                local history = assert(source:history(tool_ctx))
                assert(#history == 2 and history[2].content[1].type == "tool_use", #history)
                return "{PROBED}"
            end
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
            local ok, err = pcall(child.fork, child, ctx, {{ durable = true }})
            assert(not ok and tostring(err):find("{UNKNOWN_FORK_OPTION}", 1, true), tostring(err))
            ok, err = pcall(child.fork, child, ctx, {{ max_continuation_turns = 0 }})
            assert(not ok and tostring(err):find("{DURABLE_FORK_CONTINUATION}", 1, true), tostring(err))
            assert(assert(assert(child:send(ctx, "{PROMPT} " .. child:id(), {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
            local fork = assert(child:fork(ctx))
            assert(assert(assert(fork:send(ctx, "{HANDOFF}", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            assert(fork:close(ctx))
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        let source_id = first
            .messages
            .iter()
            .find_map(|message| {
                message
                    .first_text_content()?
                    .strip_prefix(PROMPT)?
                    .trim()
                    .parse::<AgentId>()
                    .ok()
            })
            .expect("source id in the prompt");
        first.reply.send(tool_call(SOURCE_CALL, TOOL)).unwrap();
        let forked = fixture.request().await;
        let shared = first.messages.len();
        assert_eq!(
            (&forked.system, &forked.tools, &forked.model, forked.options),
            (&first.system, &first.tools, &first.model, first.options)
        );
        assert_eq!(forked.messages[..shared], first.messages[..]);
        assert!(matches!(
            &forked.messages[shared].content[..],
            [ContentBlock::ToolUse { id, .. }] if id == SOURCE_CALL
        ));
        assert!(matches!(
            &forked.messages[shared + 1].content[..],
            [ContentBlock::ToolResult { tool_use_id, content, is_error: true }]
                if tool_use_id == SOURCE_CALL && content == makima_agent::UNAVAILABLE_RESULT
        ));
        assert!(forked.mentions(HANDOFF));
        let lineage = forked.previous.as_ref().expect("fork lineage");
        assert_eq!(
            (&lineage.id, &lineage.relation),
            (&first.conversation_id, &ConversationRelation::Branches)
        );
        assert_ne!(forked.conversation_id, first.conversation_id);
        forked.reply.send(tool_call(FORK_CALL, TOOL)).unwrap();
        let fork_result = fixture.request().await;
        assert!(fork_result.mentions(RAN));
        fork_result
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        let resumed = fixture.request().await;
        assert!(resumed.mentions(PROBED) && !resumed.mentions(makima_agent::UNAVAILABLE_RESULT));
        resumed
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let idle_fork = fixture.request().await;
        assert_eq!(
            (&idle_fork.system, &idle_fork.tools, &idle_fork.model),
            (&resumed.system, &resumed.tools, &resumed.model)
        );
        assert_eq!(
            idle_fork.messages[..resumed.messages.len()],
            resumed.messages[..]
        );
        let manager = &fixture.manager;
        assert!(
            manager
                .fork_seed(source_id, false, None)
                .await
                .unwrap()
                .exact
        );
        let root_id = fixture.root_target.target.id();
        let fork_id = manager
            .snapshot()
            .iter()
            .find(|node| node.parent_id == Some(root_id) && node.agent_id != source_id)
            .expect("durable fork")
            .agent_id;
        let spec = manager.journal().agent(fork_id).unwrap().spec.unwrap();
        assert!(spec.replace_system && spec.system == idle_fork.system);
        assert_eq!(
            spec.fork
                .unwrap()
                .tools
                .iter()
                .map(|tool| (tool.descriptor.name.as_str(), tool.descriptor.route))
                .collect::<Vec<_>>(),
            [(TOOL, StoredToolRoute::Native)]
        );
        let audience = fixture.registry.get(TOOL).unwrap().tool.audience();
        let entries = fixture
            .registry
            .plugin_entries(TOOL)
            .into_iter()
            .map(|(tool, source)| {
                if tool.name() == TOOL {
                    (mock_tool(TOOL, audience), source)
                } else {
                    (tool, source)
                }
            })
            .collect();
        fixture.registry.replace_plugin(TOOL, entries).unwrap();
        assert!(
            !manager
                .fork_seed(source_id, false, None)
                .await
                .unwrap()
                .exact
        );
        idle_fork.reply.send(tool_call(STALE_CALL, TOOL)).unwrap();
        let stale = fixture.request().await;
        assert!(stale.mentions(&format!("{UNAVAILABLE_TOOL}: {TOOL}")));
        stale
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const HOOK_REJECTION: &str = "not now";

const HOOK_ABORT: &str = "handoff only";

const NO_ERROR: &str = "nil";

/// The child's model calls the fixture tool, whose handler makes the nested
/// call `batch` would make. The child's hook (replacing a first one) sees
/// both, runs the model call, and answers the nested one. Aborting fails the
/// turn. With `followups`, a fork of the hooked child and the child after
/// removing its hook both run the tool unjudged.
#[test_case::test_case("nil", "ran:inner", NO_ERROR, None, true ; "pre_tool_hook_sees_nested_batch_calls")]
#[test_case::test_case("{ input = { value = 'rewritten' } }", "ran:rewritten", NO_ERROR, None, false ; "pre_tool_hook_rewrites_input")]
#[test_case::test_case("{ reject = 'not now' }", NO_ERROR, HOOK_REJECTION, None, false ; "pre_tool_hook_rejects_call")]
#[test_case::test_case("error('boom')", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "throwing_lua_hook_rejects_call")]
#[test_case::test_case("{ reject = 5 }", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "malformed_lua_hook_answer_rejects_call")]
#[test_case::test_case("{ input = { value = print } }", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "malformed_lua_hook_rewrite_rejects_call")]
#[test_case::test_case("{ input = { value = 'x', [1] = 'a', ['1'] = 'b' } }", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "colliding_lua_hook_rewrite_keys_reject_call")]
#[test_case::test_case("{ abort = 'handoff only' }", NO_ERROR, HOOK_ABORT, Some("aborted"), false ; "pre_tool_hook_abort_fails_lua_turn")]
fn pre_tool_hook_judges_model_and_nested_calls(
    answer: &str,
    nested_text: &str,
    nested_err: &str,
    failure: Option<&str>,
    followups: bool,
) {
    const TOOL: &str = "pr_pre_tool_hook";
    const FREE: &str = "free";
    smol::block_on(async {
        let failure_lua = failure.map_or("nil".to_owned(), |kind| format!("{kind:?}"));
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if hook_probe then return hook_probe(_, ctx) end
            hook_probe = function(input, tool_ctx)
                if input.nested then
                    local text, err = makima.agent.call_tool(tool_ctx, "{TOOL}", {{ value = "inner" }})
                    return "nested:" .. tostring(text) .. ":" .. tostring(err)
                end
                return "ran:" .. tostring(input.value)
            end
            local seen = {{}}
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
            assert(child:set_pre_tool_call_hook(ctx, function() return {{ reject = "replaced hook ran" }} end))
            assert(child:set_pre_tool_call_hook(ctx, function(call, hook_ctx)
                assert(assert(hook_ctx:agent()):id() == child:id())
                seen[#seen + 1] = call.origin .. ":" .. call.tool .. ":" .. tostring(call.input.value)
                if call.origin == "nested" then return {answer} end
            end))
            local result = assert(assert(child:send(ctx, "go", {{ when = "idle" }})):wait(ctx))
            local failure = {failure_lua}
            if failure then
                assert(result.status == "failed" and result.error.kind == failure, result.status)
                assert(result.error.message == "{HOOK_ABORT}", tostring(result.error.message))
            else
                assert(result.text == "{FIRST_REPLY}", result.text)
            end
            assert(table.concat(seen, ",") == "model:{TOOL}:nil,nested:{TOOL}:inner", table.concat(seen, ","))
            if {followups} then
                local fork = assert(child:fork(ctx, {{ temporary = true }}))
                assert(assert(assert(fork:send(ctx, "fork turn", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                assert(child:set_pre_tool_call_hook(ctx, nil))
                assert(assert(assert(child:send(ctx, "unhooked turn", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                assert(#seen == 2, table.concat(seen, ","))
            end
            assert(child:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(support::canned_tool_use(TOOL, json!({ "nested": true })))
            .unwrap();
        if failure.is_none() {
            let answered = fixture.request().await;
            assert_eq!(
                last_attachment_output(&answered),
                (format!("nested:{nested_text}:{nested_err}").as_str(), false)
            );
            answered
                .reply
                .send(support::canned_reply(FIRST_REPLY))
                .unwrap();
        }
        for _ in 0..if followups { 2 } else { 0 } {
            fixture
                .request()
                .await
                .reply
                .send(support::canned_tool_use(TOOL, json!({ "value": FREE })))
                .unwrap();
            let unjudged = fixture.request().await;
            assert_eq!(
                last_attachment_output(&unjudged),
                (format!("ran:{FREE}").as_str(), false)
            );
            unjudged
                .reply
                .send(support::canned_reply(SECOND_REPLY))
                .unwrap();
        }
        fixture.finish().await;
    });
}

#[test]
fn tool_spawn_preserves_executing_turn_configuration_after_committed_change() {
    smol::block_on(async {
        let disk = tempfile::tempdir().unwrap();
        let (entered, entries) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let committed = Arc::new(Mutex::new(None));
        let coordinator = Arc::new(Mutex::new(None));
        let path = disk.path().join("config.json");
        let reserve = gated_config_mutations(
            Arc::new(GatedConfigCheckpoint {
                path: path.clone(),
                entered,
                released,
                after_claim: false,
            }),
            Arc::clone(&committed),
            Arc::clone(&coordinator),
        );
        let fixture = Fixture::start_with_options(
            "pr5_tool_spawn_config",
            FixtureOptions {
                config_mutations: Some(reserve),
                ..Default::default()
            },
            &format!(
                r#"
            local parent = assert(ctx:agent())
            assert(parent:set_model(ctx, {{ {fast_model}, thinking = "low", fast = true }}))
            assert(parent:set_mode(ctx, "plan") == "plan")
            local child = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
            assert(assert(assert(child:send(ctx, "turn snapshot", {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
            assert(child:close(ctx))
        "#,
                fast_model = support::lua_model(FAST_MODEL)
            ),
        );
        bounded_at("model checkpoint stage", entries.recv_async())
            .await
            .unwrap();
        assert!(fixture.root_ticket.peek_result().is_none());
        assert!(!path.exists());
        assert_eq!(
            committed
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .model
                .id
                .to_string(),
            support::default_model().id.to_string()
        );
        release.send(()).unwrap();
        bounded_at("mode checkpoint stage", entries.recv_async())
            .await
            .unwrap();
        assert!(fixture.root_ticket.peek_result().is_none());
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["model"], FAST_MODEL);
        assert_eq!(saved["mode"], "build");
        assert_eq!(
            committed.lock().unwrap().as_ref().unwrap().mode,
            AgentMode::Build
        );
        release.send(()).unwrap();
        let request = fixture.request().await;
        let parent = fixture
            .manager
            .root()
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        let host = committed.lock().unwrap().clone().unwrap();
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(parent.model.id.to_string(), FAST_MODEL);
        assert_eq!(host.model.id.to_string(), parent.model.id.to_string());
        assert_eq!(host.thinking, parent.thinking);
        assert_eq!(host.fast, parent.fast);
        assert_eq!(host.mode, parent.mode);
        assert_eq!(saved["model"], parent.model.id.to_string());
        assert_eq!(saved["thinking"], parent.thinking.to_string());
        assert_eq!(saved["fast"], parent.fast);
        assert_eq!(saved["mode"], parent.mode.id().key());
        let options = coordinator
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .read()
            .options();
        for (id, expected) in [
            ("model", FAST_MODEL),
            ("thinking", "low"),
            ("fast", "enabled"),
        ] {
            let option = options
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap();
            assert_eq!(option.current_value.as_ref(), expected);
        }
        assert!(fixture.root_ticket.peek_result().is_none());
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap();
        let config = fixture
            .manager
            .lookup(child.agent_id)
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        assert_eq!(
            config.model.id.to_string(),
            support::default_model().id.to_string()
        );
        assert_eq!(config.thinking, ThinkingConfig::Off);
        assert!(!config.fast);
        assert_eq!(config.mode, AgentMode::Build);
        assert_eq!(request.model, support::default_model().id.to_string());
        assert_eq!(request.options.thinking, config.thinking);
        assert!(!request.options.fast);
        request
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn bundled_thinking_command_updates_only_its_target_agent() {
    smol::block_on(async {
        const PLUGIN: &str = "thinking";
        let target = Fixture::start("pr5_thinking_target", "");
        let other = Fixture::start("pr5_thinking_other", "");
        for fixture in [&target, &other] {
            assert_eq!(
                bounded_at(
                    "integration channel receive",
                    fixture.completed.recv_async()
                )
                .await
                .unwrap(),
                Ok(())
            );
        }
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: target.manager.root().unwrap(),
                template: template.clone(),
            },
            TrustedTarget {
                target: other.manager.root().unwrap(),
                template,
            },
        ]));
        let handle = target._host.event_handle();
        handle.install_orchestration_services(services);
        target
            ._host
            .load_source(PLUGIN, include_str!("../../../plugins/thinking/init.lua"))
            .unwrap();
        assert_eq!(
            run_command(&target._host.command_registry(), "/thinking low", 0, None)
                .recv_timeout(HANG_GUARD)
                .unwrap(),
            Ok(())
        );
        let thinking = |fixture: &Fixture| {
            fixture
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .thinking
        };
        assert_eq!(thinking(&target), ThinkingConfig::Effort(Effort::Low));
        assert_eq!(thinking(&other), ThinkingConfig::Off);
        shutdown_manager(&target.manager).await;
        shutdown_manager(&other.manager).await;
    });
}

/// A child spawned from a nested `call_tool` (full mode) is model-facing:
/// its turns dispatch through `Agent::tool_context_at`, which is compact
/// whatever context spawned it. The probe tool spawns on its first call and
/// reports its mode when the child's model calls it.
#[test]
fn subagent_spawned_from_full_mode_runs_tools_compact() {
    const CHILD_MODE_PREFIX: &str = "child output mode: ";
    smol::block_on(async {
        let tool = "output_mode_parent";
        let fixture = Fixture::start_with_options(
            tool,
            FixtureOptions {
                authority_probes: true,
                ..Default::default()
            },
            &format!(
                r#"
                local spawned = false
                pr5_child_authority_handler = function(_, probe_ctx)
                    if spawned then
                        return "{CHILD_MODE_PREFIX}" .. probe_ctx:output_mode()
                    end
                    spawned = true
                    assert(probe_ctx:output_mode() == "full", probe_ctx:output_mode())
                    local child = assert(makima.agent.spawn(probe_ctx, {{ inherit_provider = true, silent = true }}))
                    local result = assert(assert(child:send(probe_ctx, "report mode", {{ when = "idle" }})):wait(probe_ctx))
                    assert(result.text == "{SECOND_REPLY}", result.text)
                    assert(child:close(probe_ctx))
                    return "spawned"
                end
                assert(makima.agent.call_tool(ctx, "{tool}_probe", {{}}))
            "#
            ),
        );
        let first = fixture.request().await;
        first
            .reply
            .send(support::canned_tool_use(
                &format!("{tool}_probe"),
                json!({}),
            ))
            .unwrap();
        let second = fixture.request().await;
        let messages = serde_json::to_string(&second.messages).unwrap();
        assert!(
            messages.contains(&format!(
                "{CHILD_MODE_PREFIX}{}",
                ToolOutputMode::Compact.as_str()
            )),
            "{messages}"
        );
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn inherited_tools_do_not_leak_parent_structured_output_into_children() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_schema_inheritance",
            FixtureOptions {
                schema_inheritance: true,
                ..Default::default()
            },
            r#"
            local schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } }
            pr5_schema_children_handler = function(_, parent_ctx)
                local plain, spawn_err = makima.agent.spawn(parent_ctx, { inherit_provider = true, silent = true })
                assert(plain, "plain child spawn failed: " .. tostring(spawn_err))
                local plain_ticket, send_err = plain:send(parent_ctx, "plain inherited child", { when = "idle" })
                assert(plain_ticket, "plain child send failed: " .. tostring(send_err))
                local plain_result, wait_err = plain_ticket:wait(parent_ctx)
                assert(plain_result, "plain child wait failed: " .. tostring(wait_err))
                assert(plain_result.status == "completed" and #plain_result.output == 0 and plain_result.captured == nil)
                assert(plain:close(parent_ctx))
                local own, own_err = makima.agent.spawn(parent_ctx, { inherit_provider = true, silent = true, output_schema = schema })
                assert(own, "own-schema child spawn failed: " .. tostring(own_err))
                local own_result = assert(assert(own:send(parent_ctx, "own schema inherited child", { when = "idle" })):wait(parent_ctx))
                assert(own_result.status == "completed" and #own_result.output == 1 and own_result.output[1].answer == 7)
                assert(own_result.captured.answer == 7)
                assert(own:close(parent_ctx))
                return "children isolated"
            end
            local parent = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, output_schema = schema,
                tools = {{ name = "pr5_spawn_schema_children", description = "spawn schema children", input_schema = { type = "object", properties = {} } }},
                local_tools = { inherited_ordinary = {
                    description = "ordinary local handler inherited by children",
                    input_schema = { type = "object", properties = {} },
                    handler = function() return "ordinary inherited handler ran" end,
                } },
            }))
            local ticket = assert(parent:send(ctx, "schema parent", { when = "idle" }))
            local result = assert(ticket:wait(ctx))
            assert(result.status == "completed" and #result.output == 1 and result.output[1].answer == 42)
            assert(result.captured.answer == 42)
            assert(parent:close(ctx))
        "#,
        );
        let parent = fixture.request().await;
        parent
            .reply
            .send(support::canned_tool_use(
                "pr5_spawn_schema_children",
                json!({}),
            ))
            .unwrap();
        let plain = fixture.request().await;
        let plain_history = serde_json::to_string(&plain.messages).unwrap();
        assert!(
            plain.messages.iter().any(|message| {
                matches!(message.role, Role::User)
                    && message.content.iter().any(|block| {
                        matches!(block, ContentBlock::Text { text, .. } if text == "plain inherited child")
                    })
            }),
            "expected plain child request, received parent/tool retry instead; history: {plain_history}; tools: {:?}",
            plain.tools
        );
        let plain_tools = support::tool_names(&plain.tools);
        assert!(
            !plain_tools.iter().any(|name| name == "structured_output"),
            "parent-owned reporting tool leaked into plain child; history: {plain_history}; tools: {:?}",
            plain.tools
        );
        assert!(
            plain_tools
                .iter()
                .any(|name| name == "pr5_spawn_schema_children"),
            "ordinary inherited tool was lost: {:?}",
            plain.tools
        );
        plain
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 999 }),
            ))
            .unwrap();
        let denied = fixture.request().await;
        let history = serde_json::to_string(&denied.messages).unwrap();
        assert!(
            history.contains("structured_output")
                && (history.contains("unknown tool") || history.contains("not available")),
            "child unexpectedly executed parent reporter: {history}"
        );
        assert!(plain_tools.iter().any(|name| name == "inherited_ordinary"));
        denied
            .reply
            .send(support::canned_tool_use("inherited_ordinary", json!({})))
            .unwrap();
        let ordinary = fixture.request().await;
        assert!(ordinary.mentions("ordinary inherited handler ran"));
        ordinary
            .reply
            .send(support::canned_reply("plain done"))
            .unwrap();
        let own = fixture.request().await;
        let own_history = serde_json::to_string(&own.messages).unwrap();
        assert!(
            own_history.contains("own schema inherited child"),
            "expected own-schema child request, received retry; history: {own_history}; tools: {:?}",
            own.tools
        );
        assert_eq!(
            support::tool_names(&own.tools)
                .iter()
                .filter(|name| name.as_str() == "structured_output")
                .count(),
            1,
            "child's own schema reporter collided with inherited reporter: {:?}",
            own.tools
        );
        own.reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("own child done"))
            .unwrap();
        let parent_resume = fixture.request().await;
        assert!(
            parent_resume.mentions("children isolated"),
            "parent tool history: {:?}",
            parent_resume.messages
        );
        parent_resume
            .reply
            .send(support::canned_reply("parent without report"))
            .unwrap();
        let nudged = fixture.request().await;
        assert!(
            nudged.mentions("You did not call the structured_output tool"),
            "child report incorrectly satisfied parent completion: {:?}",
            nudged.messages
        );
        nudged
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("parent done"))
            .unwrap();
        fixture.finish().await;
    });
}

/// A fork copies its source's published `structured_output` but not its
/// sink: the fork's report is refused, and the source's running turn keeps
/// only its own report.
#[test]
fn fork_cannot_report_into_its_source_turn() {
    const TOOL: &str = "pr_fork_report";
    const PROBED: &str = "fork reported";
    const SOURCE_CALL: &str = "source_call";
    const FORK_CALL: &str = "fork_call";
    const SOURCE_REPORT: &str = "source_report";
    const FORK_ANSWER: i64 = 1;
    const SOURCE_ANSWER: i64 = 42;
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if fork_probe then return fork_probe(ctx) end
            fork_probe = function(tool_ctx)
                local fork = assert(assert(tool_ctx:agent()):fork(tool_ctx, {{ temporary = true }}))
                local result = assert(assert(fork:send(tool_ctx, "report", {{ when = "idle" }})):wait(tool_ctx))
                assert(result.text == "{SECOND_REPLY}", result.text)
                assert(fork:close(tool_ctx))
                return "{PROBED}"
            end
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true,
                output_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }},
            }}))
            local result = assert(assert(child:send(ctx, "source turn", {{ when = "idle" }})):wait(ctx))
            assert(result.status == "completed" and #result.output == 1, #result.output)
            assert(result.output[1].answer == {SOURCE_ANSWER}, result.output[1].answer)
            assert(child:close(ctx))
        "#
            ),
        );
        let report = |id: &str, answer: i64| {
            let mut response = tool_call(id, "structured_output");
            response.message.content[0] =
                ContentBlock::tool_use(id, "structured_output", json!({ "answer": answer }));
            response
        };
        fixture
            .request()
            .await
            .reply
            .send(tool_call(SOURCE_CALL, TOOL))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(report(FORK_CALL, FORK_ANSWER))
            .unwrap();
        let refused = fixture.request().await;
        assert!(
            refused.mentions(&format!("{UNKNOWN_TOOL}: structured_output")),
            "{:?}",
            refused.messages
        );
        refused
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        let resumed = fixture.request().await;
        assert!(resumed.mentions(PROBED));
        resumed
            .reply
            .send(report(SOURCE_REPORT, SOURCE_ANSWER))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn repeated_deferred_subtrees_close_and_release_provider_gates() {
    const CYCLES: usize = 4;
    const AGENTS_PER_CYCLE: usize = 2;
    smol::block_on(async {
        let fixture = Fixture::start("pr5_resource_root", "");
        assert_eq!(
            bounded_at("resource root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let rx = fixture.requests.clone();
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_resource_cycles", r#"
            makima.api.register_command({
                name = "/pr5_resource_cycle", tui_only = false,
                handler = function(_, ctx)
                    local parent = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    assert(parent:defer_close(ctx))
                    local subscription = assert(parent:on_turn_start(ctx, function(_, callback_ctx)
                        local child = assert(makima.agent.spawn(callback_ctx, { inherit_provider = true, silent = true, tools = {} }))
                        assert(child:defer_close(callback_ctx))
                        assert(assert(child:send(callback_ctx, "cycle descendant", { when = "idle" })):wait(callback_ctx))
                    end))
                    assert(assert(parent:send(ctx, "cycle parent", { when = "idle" })):wait(ctx))
                    assert(subscription:close())
                end,
            })
        "#).unwrap();
        for cycle in 1..=CYCLES {
            let command = run_command(
                &fixture._host.command_registry(),
                "/pr5_resource_cycle",
                0,
                None,
            );
            let a = request_with_command_diagnostics(&rx, &command, "cycle first provider request")
                .await;
            let b = request_with_command_diagnostics(
                &rx,
                &command,
                "cycle descendant provider request",
            )
            .await;
            let (parent, descendant) = if a.mentions("cycle parent") {
                (a, b)
            } else {
                (b, a)
            };
            let children: Vec<_> = fixture
                .manager
                .snapshot()
                .into_iter()
                .filter(|node| node.parent_id.is_some())
                .map(|node| node.agent_id)
                .collect();
            assert_eq!(children.len(), cycle * AGENTS_PER_CYCLE);
            parent
                .reply
                .send(support::canned_reply("cycle finished"))
                .unwrap();
            assert_eq!(command.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
            wait_for_gate_drop(&descendant, "deferred descendant provider cancellation").await;
            wait_for_retained_children(
                &fixture.manager,
                &children,
                GraphLifecycle::Closed,
                StoredAgentLifecycle::Closed,
                "deferred subtree closes and releases runners",
            )
            .await;
        }
        fixture._host.unload("pr5_resource_cycles").unwrap();
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn bundled_task_gates_new_work_on_admitted_mode_across_configuration_changes() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_plan_mode_send",
            FixtureOptions {
                bundled_tasks: true,
                ..Default::default()
            },
            r#"
            local text = assert(makima.agent.call_tool(ctx, "task_spawn", {
                description = "writer", prompt = "edit things", subagent_type = "general",
            }))
            local task = makima.json.decode(text)
            local parent = assert(ctx:agent())
            assert(parent:set_mode(ctx, "plan") == "plan")
            assert(ctx:mode() == "build" and assert(parent:config(ctx)).mode == "plan")
            local sent, err = makima.agent.call_tool(ctx, "task_send", {
                task_id = task.task_id, message = "keep editing",
            })
            assert(sent ~= nil and err == nil, tostring(err))
            assert(makima.agent.call_tool(ctx, "task_despawn", { task_id = task.task_id }))
        "#,
        );
        assert_eq!(
            bounded_at("admitted mode send gate", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn spawn_takes_the_shared_selection_and_rejects_other_options() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_spawn_selection",
            &format!(
                r#"
            local parent = assert(ctx:agent())
            local selection = assert(parent:config(ctx)).model
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}}, model = selection,
            }}))
            local copied = assert(child:config(ctx)).model
            assert(copied.provider == selection.provider and copied.id == selection.id and copied.thinking == selection.thinking and copied.fast == selection.fast)
            assert(child:close(ctx))
            for key, opts in pairs({{
                model_spec = {{ model_spec = selection.id }},
                thinking = {{ thinking = "high" }},
                fast = {{ fast = true }},
            }}) do
                local spawned, err = makima.agent.spawn(ctx, opts)
                assert(spawned == nil and err == "{UNKNOWN_SPAWN_OPTION}: " .. key, tostring(err))
            end
            local spawned, err = makima.agent.spawn(ctx, {{ model = {{ provider = selection.provider, id = selection.id, fast = "maybe" }} }})
            assert(spawned == nil and err == "{FAST_INVALID}", tostring(err))
        "#,
                FAST_INVALID = makima_providers::ModelSelectionError::InvalidFast,
            ),
        );
        assert_eq!(
            bounded_at("spawn selection", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

/// A temporary agent never waits for a login nobody sees: an
/// authentication error fails its turn as a provider error at once, so a
/// compaction strategy waiting on it fails instead of hanging.
#[test]
fn temporary_agent_fails_on_authentication_error() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_temporary_reauth",
            FixtureOptions {
                interactive_reauth: true,
                plugin_source: format!(
                    r#"
                    makima.api.register_command({{
                        name = "/pr_reauth", tui_only = false,
                        handler = function(_, ctx)
                            local helper = assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, tools = {{}}, temporary = true,
                            }}))
                            local result = assert(assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(result.status == "failed", result.status)
                            assert(result.error.kind == "provider", result.error.kind)
                            assert(helper:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_reauth", 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "helper request").await;
        assert!(request.mentions(HELPER_PROMPT));
        request
            .fail
            .send(AgentError::api(UNAUTHORIZED, "expired credential"))
            .unwrap();
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A temporary agent never waits on a permission prompt nobody sees: a call
/// that needs one is denied at once and the helper's model reads the denial.
#[test]
fn temporary_agent_denies_a_call_that_needs_a_prompt() {
    const TOOL: &str = "pr_temporary_permission";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                interactive_reauth: true,
                prompting_permissions: true,
                ..Default::default()
            },
            &format!(
                r#"
            if pr_prompt_probe then return pr_prompt_probe(ctx) end
            pr_prompt_probe = function(tool_ctx)
                local ok, err = makima.agent.permission_prompt(tool_ctx, {{
                    tool = "bash", scopes = {{ "probe" }}, force_prompt = true,
                }})
                assert(ok == nil, "a prompt nobody sees was allowed")
                return err
            end
            local helper = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, temporary = true }}))
            local result = assert(assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }})):wait(ctx))
            assert(result.text == "{SECOND_REPLY}", result.status)
            assert(helper:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(support::canned_tool_use(TOOL, json!({})))
            .unwrap();
        let denied = fixture.request().await;
        assert!(
            denied.mentions(PERMISSION_DENIED_PREFIX),
            "{:?}",
            denied.messages
        );
        denied
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const UNAUTHORIZED: u16 = 401;

/// A strategy that wraps everything in `pcall` and waits on a temporary
/// helper cannot keep a cancelled compaction alive: under a one-permit limit
/// the helper still runs on the compaction's lent permit, cancelling settles
/// the handle `cancelled`, the strategy sees `{ kind = "cancelled" }` from
/// every later call on its expired ctx, the helper is closed and the
/// history is kept.
#[test]
fn cancel_under_pcall_keeps_history_and_closes_temporaries() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_cancel_compaction",
            FixtureOptions {
                plugin_source: format!(
                    r#"
                    pr_done_gate = makima.async.semaphore(1)
                    makima.compaction.register("pr_pcall", function(agent, ctx)
                        local ok, err = pcall(function()
                            local helper = assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, tools = {{}}, temporary = true,
                                messages = assert(agent:history(ctx)),
                            }}))
                            pr_helper = helper:id()
                            pr_turn = assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }}))
                            return pr_turn:wait(ctx)
                        end)
                        pr_caught = (not ok and type(err) == "table") and err.kind or tostring(err)
                        local probes = {{}}
                        for _, case in ipairs({{
                            {{ "ctx:agent", function() return ctx:agent() end }},
                            {{ "result", function() return pr_turn:result(ctx) end }},
                            {{ "cancel", function() return pr_turn:cancel(ctx) end }},
                        }}) do
                            local probed, probe_err = pcall(case[2])
                            if probed or type(probe_err) ~= "table" or probe_err.kind ~= "cancelled" then
                                probes[#probes + 1] = case[1] .. ": " .. tostring(probe_err)
                            end
                        end
                        pr_probes = table.concat(probes, "; ")
                        local replaced, replace_err = pcall(function()
                            return agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "late" }} }} }} }})
                        end)
                        pr_late = (not replaced and type(replace_err) == "table") and replace_err.kind or tostring(replace_err)
                        pr_done:release()
                    end)
                    makima.api.register_command({{
                        name = "/pr_start", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            pr_done = pr_done_gate:acquire()
                            pr_handle = assert(child:compact(ctx))
                        end,
                    }})
                    makima.api.register_command({{
                        name = "/pr_cancel", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(child:cancel(ctx))
                            local result = assert(pr_handle:wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            pr_done_gate:acquire():release()
                            assert(pr_caught == "cancelled" and pr_late == "cancelled", tostring(pr_caught) .. " " .. tostring(pr_late))
                            assert(pr_probes == "", pr_probes)
                            local helper = makima.agent.get(ctx, pr_helper)
                            -- A reaped helper has no snapshot left to report.
                            local status = helper and helper:status(ctx)
                            assert(status == nil or status.status == "closed", status and status.status)
                            local history = assert(child:history(ctx))
                            assert(#history == 2 and history[2].content[1].text == "{FIRST_REPLY}", #history)
                            assert(child:close(ctx))
                        end,
                    }})
                "#
                ),
                ..FixtureOptions::one_permit()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_pcall",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let registry = fixture._host.command_registry();
        let start = run_command(&registry, "/pr_start", 0, None);
        request_with_command_diagnostics(&fixture.requests, &start, "first turn")
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(
            bounded_at("start", start.recv_async()).await.unwrap(),
            Ok(())
        );
        let helper = fixture.request().await;
        assert!(helper.mentions(HELPER_PROMPT) && helper.mentions(FIRST_REPLY));
        let cancel = run_command(&registry, "/pr_cancel", 0, None);
        wait_for_gate_drop(&helper, "helper closed with its compaction").await;
        command_result(&fixture, &cancel).await;
        shutdown_manager(&fixture.manager).await;
    });
}

const AGENT_BUSY: &str = AgentApiError::AgentBusy.message();

const EMPTY_HISTORY: &str = AgentApiError::EmptyHistory.message();

const SHOW_TEMPORARY_AGENT: &str = AgentApiError::ShowTemporaryAgent.message();

const UNKNOWN_FORK_OPTION: &str = AgentApiError::UnknownForkOption.message();

const DURABLE_FORK_CONTINUATION: &str = AgentApiError::DurableForkContinuation.message();

const UNKNOWN_SPAWN_OPTION: &str = AgentApiError::UnknownSpawnOption.message();
