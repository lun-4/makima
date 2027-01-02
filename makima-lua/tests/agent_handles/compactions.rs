use super::*;

const ADMITTED_STRATEGY: &str = "pr_admitted";

const COMMITTED_STRATEGY: &str = "pr_committed";

const SPAWNED_STRATEGY: &str = "pr_spawned";

const MISSING_STRATEGY: &str = "pr_missing";

/// `compaction` is checked against registered strategies when set, commits
/// to the root and to a child, and is inherited: a turn ctx spawn takes the
/// strategy the turn was admitted with, a trusted spawn the committed one,
/// the spawn option overrides both, and a fork keeps its source's.
#[test]
fn compaction_option_is_validated_and_inherited() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_compaction_option",
            FixtureOptions {
                compaction: Some(ADMITTED_STRATEGY),
                plugin_source: format!(
                    r#"for _, name in ipairs({{ "{ADMITTED_STRATEGY}", "{COMMITTED_STRATEGY}", "{SPAWNED_STRATEGY}" }}) do
                        makima.compaction.register(name, function() end)
                    end"#
                ),
                ..Default::default()
            },
            &format!(
                r#"
            local function strategy(agent) return assert(agent:config(ctx)).options.compaction end
            local parent = assert(ctx:agent())
            local ok, err = parent:set_option(ctx, "compaction", "{MISSING_STRATEGY}")
            assert(ok == nil and err:find("{UNKNOWN_STRATEGY_ERROR}", 1, true), err)
            ok, err = makima.agent.spawn(ctx, {{ silent = true, tools = {{}}, compaction = "{MISSING_STRATEGY}" }})
            assert(ok == nil and err:find("{UNKNOWN_STRATEGY_ERROR}", 1, true), err)
            assert(parent:set_option(ctx, "compaction", "{COMMITTED_STRATEGY}"))
            assert(strategy(parent) == "{COMMITTED_STRATEGY}")
            local inherited = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
            assert(strategy(inherited) == "{ADMITTED_STRATEGY}", strategy(inherited))
            local chosen = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}}, compaction = "{SPAWNED_STRATEGY}" }}))
            assert(strategy(chosen) == "{SPAWNED_STRATEGY}")
            assert(inherited:set_option(ctx, "compaction", "{SPAWNED_STRATEGY}"))
            assert(strategy(inherited) == "{SPAWNED_STRATEGY}")
            local fork = assert(chosen:fork(ctx, {{ temporary = true }}))
            assert(strategy(fork) == "{SPAWNED_STRATEGY}")
            for _, agent in ipairs({{ fork, chosen, inherited }}) do assert(agent:close(ctx)) end
        "#
            ),
        );
        assert_eq!(
            bounded_at("root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("root settlement", fixture.root_ticket.wait()).await;
        fixture
            ._host
            .load_source(
                "pr_compaction_trusted",
                &format!(
                    r#"
            makima.api.register_command({{
                name = "/pr_compaction_trusted", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
                    assert(assert(child:config(ctx)).options.compaction == "{COMMITTED_STRATEGY}")
                    assert(child:close(ctx))
                end,
            }})
        "#
                ),
            )
            .unwrap();
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr_compaction_trusted",
            0,
            None,
        );
        assert_eq!(
            bounded_at("trusted command completion", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

const ONCE_STRATEGY: &str = "pr_once";

const ONCE_CHECKPOINT: &str = "once checkpoint";

const COMPACT_INSTRUCTIONS: &str = "keep the decisions";

const STRATEGY_RAISE: &str = "strategy gave up";

const BUSY_PROMPT: &str = "busy prompt";

const HELD_PROMPT: &str = "held prompt";

const THIRD_REPLY: &str = "reply after the in-turn compaction";

const CONTINUE_AFTER_COMPACT_PREFIX: &str = "Continue with the next step";
/// What `contract_strategies` registers as `compaction_continue`.
const CONTRACT_CONTINUE: &str = "go on after the contract compaction";

/// Strategies covering the contract: one replacement applies, a caught
/// second one (malformed or not), a raise after recording and returning
/// without recording all fail. `pr_once` also checks it cannot re-enter its own agent and records
/// what it was handed.
fn contract_strategies() -> String {
    let reentrant_error = CompactionError::Reentrant;
    let already_replaced_error = CompactionError::AlreadyReplaced;
    let cancelled_error = CompactionError::Cancelled;
    let no_replacement_error = CompactionError::NoReplacement;
    format!(
        r#"
        local function checkpoint(text)
            return {{ {{ role = "user", content = {{ {{ type = "text", text = text }} }} }} }}
        end
        pr_seen = {{}}
        makima.api.register_prompt_text({{ name = "compaction_continue", text = "{CONTRACT_CONTINUE}" }})
        makima.compaction.register("{ONCE_STRATEGY}", function(agent, ctx, opts)
            local history = assert(agent:history(ctx))
            for _, call in ipairs({{
                function() return agent:send(ctx, "reentrant", {{ when = "queue" }}) end,
                function() return agent:compact(ctx) end,
            }}) do
                local ok, err = pcall(call)
                assert(not ok and tostring(err):find("{reentrant_error}", 1, true), tostring(err))
            end
            pr_seen.instructions = opts.instructions
            pr_seen.context_size = opts.context_size
            pr_seen.last = history[#history].content[1].text
            assert(agent:replace_history(ctx, checkpoint("{ONCE_CHECKPOINT}"), {{ reason = "pr" }}))
        end)
        makima.compaction.register("pr_twice", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("twice")))
            local ok, err = pcall(function() return agent:replace_history(ctx, checkpoint("again")) end)
            assert(not ok and tostring(err):find("{already_replaced_error}", 1, true), tostring(err))
        end)
        makima.compaction.register("pr_twice_empty", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("twice")))
            pcall(function() return agent:replace_history(ctx, {{}}) end)
        end)
        makima.compaction.register("pr_twice_bad_opts", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("twice")))
            pcall(function() return agent:replace_history(ctx, checkpoint("again"), "not a table") end)
        end)
        makima.compaction.register("pr_raise", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("raised")))
            error("{STRATEGY_RAISE}", 0)
        end)
        makima.compaction.register("pr_skip", function() end)
        pr_held_gate = makima.async.semaphore(1)
        makima.api.register_command({{
            name = "/pr_release", tui_only = false,
            handler = function() pr_held:release() end,
        }})
        makima.api.register_command({{
            name = "/pr_contract", tui_only = false,
            handler = function(_, ctx)
                local child = assert(makima.agent.get(ctx, pr_child))
                assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                local done = assert(assert(child:compact(ctx, {{ instructions = "{COMPACT_INSTRUCTIONS}" }})):wait(ctx))
                assert(done.status == "completed" and done.context_size > 0 and done.error == nil, tostring(done.error))
                assert(pr_seen.instructions == "{COMPACT_INSTRUCTIONS}" and pr_seen.last == "{FIRST_REPLY}", pr_seen.last)
                local history = assert(child:history(ctx))
                assert(#history == 1 and history[1].content[1].text == "{ONCE_CHECKPOINT}", #history)

                local busy = assert(child:send(ctx, "{BUSY_PROMPT}", {{ when = "idle" }}))
                local queued = assert(child:compact(ctx))
                assert(queued:result() == nil)
                assert(assert(busy:wait(ctx)).text == "{THIRD_REPLY}")
                assert(assert(queued:wait(ctx)).status == "completed")
                assert(pr_seen.last == "{SECOND_REPLY}", pr_seen.last)

                local held = assert(child:send(ctx, "{HELD_PROMPT}", {{ when = "idle" }}))
                pr_held = pr_held_gate:acquire()
                pr_held_gate:acquire():release()
                local doomed = assert(child:compact(ctx))
                assert(child:cancel(ctx))
                local cancelled = assert(doomed:wait(ctx))
                assert(cancelled.status == "cancelled" and cancelled.error == "{cancelled_error}", tostring(cancelled.error))
                assert(assert(held:wait(ctx)).status == "cancelled")

                local kept = #assert(child:history(ctx))
                for _, case in ipairs({{
                    {{ "pr_twice", "{already_replaced_error}" }},
                    {{ "pr_twice_empty", "{already_replaced_error}" }},
                    {{ "pr_twice_bad_opts", "{already_replaced_error}" }},
                    {{ "pr_raise", "{STRATEGY_RAISE}", exact = true }},
                    {{ "pr_skip", "{no_replacement_error}" }},
                }}) do
                    assert(child:set_option(ctx, "compaction", case[1]))
                    local failed = assert(assert(child:compact(ctx)):wait(ctx))
                    assert(failed.status == "failed" and failed.error:find(case[2], 1, true), tostring(failed.error))
                    assert(not case.exact or failed.error == case[2], failed.error)
                    assert(#assert(child:history(ctx)) == kept)
                end
                assert(child:close(ctx))
            end,
        }})
    "#
    )
}

/// `Agent:compact` resolves its handle idle, from a busy turn that extracts
/// it (the continue message follows the replacement), and cancelled before
/// it starts; the strategy contract keeps the history on every failure.
#[test]
fn compaction_strategy_contract_and_handles() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_compaction_contract",
            FixtureOptions {
                plugin_source: contract_strategies(),
                ..Default::default()
            },
            &format!(
                r#"pr_child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "{ONCE_STRATEGY}",
                }})):id()"#
            ),
        );
        root_settled(&fixture).await;
        let registry = fixture._host.command_registry();
        let command = run_command(&registry, "/pr_contract", 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "first turn").await;
        request
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let busy = request_with_command_diagnostics(&fixture.requests, &command, "busy turn").await;
        assert!(busy.mentions(ONCE_CHECKPOINT) && busy.mentions(BUSY_PROMPT));
        busy.reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        let continued =
            request_with_command_diagnostics(&fixture.requests, &command, "continued turn").await;
        assert!(continued.mentions(ONCE_CHECKPOINT));
        assert!(continued.mentions(CONTRACT_CONTINUE));
        assert!(!continued.mentions(BUSY_PROMPT));
        continued
            .reply
            .send(support::canned_reply(THIRD_REPLY))
            .unwrap();
        let held = request_with_command_diagnostics(&fixture.requests, &command, "held turn").await;
        assert!(held.mentions(HELD_PROMPT));
        let release = run_command(&registry, "/pr_release", 0, None);
        assert_eq!(
            bounded_at("release", release.recv_async()).await.unwrap(),
            Ok(())
        );
        wait_for_gate_drop(&held, "cancelled held turn").await;
        command_result(&fixture, &command).await;
        let snapshot = fixture.manager.journal().checkpoint_snapshot().unwrap();
        assert!(snapshot.state.iter().any(|record| matches!(
            &record.change,
            StateChange::Compaction { reason: Some(reason), .. } if reason == "pr"
        )));
        shutdown_manager(&fixture.manager).await;
    });
}

const OVERFLOW_PROMPT: &str = "overflowing prompt";

/// An agent whose strategy is gone falls back to `summary` with one warning
/// per agent; with no `summary` either, manual compaction fails with
/// [`CompactionError::NoStrategy`], and the turn after a reply over the threshold fails
/// with it before sending anything.
#[test]
fn missing_strategy_warns_once_and_fails_compaction() {
    const ANSWERED_SEED: &str = r#"{
        { role = "user", content = { { type = "text", text = "seeded question" } } },
        { role = "assistant", content = { { type = "text", text = "seeded answer" } } },
    }"#;
    let no_strategy_error = CompactionError::NoStrategy;
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_missing_strategy",
            FixtureOptions {
                compaction: Some(MISSING_STRATEGY),
                plugin_source: format!(
                    r#"
                    pr_warnings = 0
                    makima.set_notify_handler(function(message)
                        if message:find("{UNKNOWN_STRATEGY_ERROR}", 1, true) then
                            pr_warnings = pr_warnings + 1
                        end
                    end)
                    local function no_strategy(handle, ctx)
                        local result = assert(handle:wait(ctx))
                        assert(result.status == "failed" and result.error == "{no_strategy_error}", tostring(result.error))
                    end
                    makima.api.register_command({{
                        name = "/pr_missing", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:config(ctx)).options.compaction == "{MISSING_STRATEGY}")
                            no_strategy(assert(child:compact(ctx)), ctx)
                            no_strategy(assert(child:compact(ctx)), ctx)
                            assert(pr_warnings == 1, pr_warnings)
                            local measured = assert(assert(child:send(ctx, "{OVERFLOW_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(measured.status == "completed", measured.status)
                            local turn = assert(assert(child:send(ctx, "{OVERFLOW_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(turn.status == "failed" and turn.error.kind == "compaction", turn.status)
                            assert(turn.error.message:find("{no_strategy_error}", 1, true), turn.error.message)
                            assert(pr_warnings == 1, pr_warnings)
                            -- Nothing to compact still needs the strategy.
                            local other = assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, silent = true, tools = {{}},
                            }}))
                            assert(assert(other:config(ctx)).options.compaction == "{MISSING_STRATEGY}")
                            no_strategy(assert(other:compact(ctx)), ctx)
                            assert(pr_warnings == 2, pr_warnings)
                            assert(child:close(ctx))
                            assert(other:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            &format!(
                r#"pr_child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}}, messages = {ANSWERED_SEED},
            }})):id()"#
            ),
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_missing", 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "overflowing turn").await;
        assert!(request.mentions(OVERFLOW_PROMPT));
        let mut reply = support::canned_reply(FIRST_REPLY);
        reply.usage = MEASURED_OVER_THRESHOLD;
        request.reply.send(reply).unwrap();
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// Once its compaction is invalidated, every agent-API call with the
/// compaction ctx raises `{ kind = "cancelled" }`, a wait in progress
/// included, while the strategy keeps running; the compaction settles
/// `cancelled` and keeps the history.
#[test]
fn invalidated_compaction_ctx_calls_raise_cancelled() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_invalidated_compaction",
            FixtureOptions {
                plugin_source: format!(
                    r#"
                    pr_done_gate = makima.async.semaphore(1)
                    makima.compaction.register("pr_probe", function(agent, ctx)
                        local helper = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}}, temporary = true }}))
                        local turn = assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }}))
                        local failures = {{}}
                        for _, case in ipairs({{
                            {{ "wait", function() return turn:wait(ctx) end }},
                            {{ "history", function() return agent:history(ctx) end }},
                            {{ "replace_history", function() return agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "late" }} }} }} }}) end }},
                            {{ "fork", function() return agent:fork(ctx, {{ temporary = true }}) end }},
                            {{ "spawn", function() return makima.agent.spawn(ctx, {{ inherit_provider = true, temporary = true }}) end }},
                            {{ "status", function() return agent:status(ctx) end }},
                            {{ "config", function() return agent:config(ctx) end }},
                            {{ "send", function() return helper:send(ctx, "late", {{ when = "queue" }}) end }},
                            {{ "ctx:agent", function() return ctx:agent() end }},
                            {{ "get", function() return makima.agent.get(ctx, agent:id()) end }},
                            {{ "root", function() return makima.agent.root(ctx) end }},
                            {{ "list", function() return makima.agent.list(ctx) end }},
                            {{ "resolve_model", function() return makima.agent.resolve_model(ctx, {{ tier = "weak" }}) end }},
                            {{ "system_prompt", function() return makima.agent.system_prompt(ctx, {{}}) end }},
                            {{ "tools", function() return makima.agent.tools(ctx, {{ audience = "general_sub" }}) end }},
                            {{ "callable_tools", function() return makima.agent.callable_tools(ctx) end }},
                            {{ "call_tool", function() return makima.agent.call_tool(ctx, "read", {{}}) end }},
                            {{ "permission_prompt", function() return makima.agent.permission_prompt(ctx, {{}}) end }},
                        }}) do
                            local name, call = case[1], case[2]
                            local ok, err = pcall(call)
                            if ok or type(err) ~= "table" or err.kind ~= "cancelled" then
                                failures[#failures + 1] = name .. ": " .. tostring(err)
                            end
                        end
                        pr_failures = table.concat(failures, "; ")
                        pr_done:release()
                    end)
                    makima.api.register_command({{
                        name = "/pr_invalidate", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            pr_done = pr_done_gate:acquire()
                            local result = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            pr_done_gate:acquire():release()
                            assert(pr_failures == "", pr_failures)
                            assert(#assert(child:history(ctx)) == 2)
                            assert(child:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_probe",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let (invocations, captured) = flume::unbounded();
        fixture.registry.set_compaction_strategy(CaptureInvocation {
            inner: fixture.registry.compaction_strategy().unwrap(),
            invocations,
        });
        let command = run_command(&fixture._host.command_registry(), "/pr_invalidate", 0, None);
        request_with_command_diagnostics(&fixture.requests, &command, "first turn")
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let helper = request_with_command_diagnostics(&fixture.requests, &command, "helper").await;
        assert!(helper.mentions(HELPER_PROMPT));
        bounded_at("captured invocation", captured.recv_async())
            .await
            .unwrap()
            .invalidate_for_test();
        wait_for_gate_drop(&helper, "helper closed by invalidation").await;
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A ctx a strategy keeps past its successful compaction no longer reads
/// the compaction's snapshot, records a replacement or forks from it: each
/// raises `{ kind = "cancelled" }`.
#[test]
fn compaction_ctx_kept_past_completion_raises_cancelled() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_kept_compaction_ctx",
            FixtureOptions {
                plugin_source: format!(
                    r#"
                    makima.compaction.register("pr_keeper", function(agent, ctx)
                        pr_kept = {{ agent = agent, ctx = ctx }}
                        assert(agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "{DEFERRED_CHECKPOINT}" }} }} }} }}))
                    end)
                    makima.api.register_command({{
                        name = "/pr_reuse", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            local result = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(result.status == "completed", result.status)
                            local agent, kept = pr_kept.agent, pr_kept.ctx
                            local failures = {{}}
                            for _, case in ipairs({{
                                {{ "history", function() return agent:history(kept) end }},
                                {{ "replace_history", function() return agent:replace_history(kept, {{ {{ role = "user", content = {{ {{ type = "text", text = "late" }} }} }} }}) end }},
                                {{ "fork", function() return agent:fork(kept, {{ temporary = true }}) end }},
                            }}) do
                                local ok, err = pcall(case[2])
                                if ok or type(err) ~= "table" or err.kind ~= "cancelled" then
                                    failures[#failures + 1] = case[1] .. ": " .. tostring(err)
                                end
                            end
                            assert(#failures == 0, table.concat(failures, "; "))
                            assert(child:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_keeper",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_reuse", 0, None);
        request_with_command_diagnostics(&fixture.requests, &command, "first turn")
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

const DEFERRED_CHECKPOINT: &str = "deferred checkpoint";

const POST_COMPACTION: &str = "re-read the plan";

const LAST_PROMPT: &str = "last prompt";

fn checkpoint_strategy(name: &str) -> String {
    format!(
        r#"
        makima.compaction.register("{name}", function(agent, ctx)
            pr_compactions = (pr_compactions or 0) + 1
            assert(agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "{DEFERRED_CHECKPOINT}" }} }} }} }}))
        end)
        "#
    )
}

#[track_caller]
fn assert_request_inputs(invocation: &CompactionInvocation, request: &CapturedRequest) {
    let inputs = invocation.request_inputs().unwrap();
    assert_eq!(inputs.system, request.system);
    assert_eq!(inputs.schemas, request.tools);
    assert_eq!(inputs.model.id.to_string(), request.model);
    assert_eq!(inputs.options, request.options);
}

/// A child whose final reply crosses the threshold returns that reply from
/// `AgentTurn:wait`. Its next turn compacts first, with the post-compaction
/// instructions and no continue message, then sends its input; one
/// `CompactionDone` per compaction. The deferred and the idle compaction
/// both carry the request inputs the next turn then sends.
#[test]
fn deferred_compaction_keeps_final_answer_and_runs_before_next_input() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_deferred_compaction",
            FixtureOptions {
                post_compaction: Some(POST_COMPACTION),
                plugin_source: format!(
                    r#"
                    {strategy}
                    makima.api.register_command({{
                        name = "/pr_deferred", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            local first = assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            assert(first.status == "completed" and first.text == "{FIRST_REPLY}", first.text)
                            assert(pr_compactions == nil)
                            local second = assert(assert(child:send(ctx, "{NEXT_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(second.status == "completed" and second.text == "{SECOND_REPLY}", second.status)
                            assert(pr_compactions == 1)
                            local idle = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(idle.status == "completed", tostring(idle.error))
                            assert(assert(assert(child:send(ctx, "{LAST_PROMPT}", {{ when = "idle" }})):wait(ctx)).status == "completed")
                            assert(child:close(ctx))
                        end,
                    }})
                "#,
                    strategy = checkpoint_strategy("pr_checkpoint")
                ),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_checkpoint",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let events = fixture.manager.actor(child).unwrap().subscribe_events();
        let (invocations, captured) = flume::unbounded();
        fixture.registry.set_compaction_strategy(CaptureInvocation {
            inner: fixture.registry.compaction_strategy().unwrap(),
            invocations,
        });
        let command = run_command(&fixture._host.command_registry(), "/pr_deferred", 0, None);
        let first = request_with_command_diagnostics(&fixture.requests, &command, "first").await;
        let mut reply = support::canned_reply(FIRST_REPLY);
        reply.usage = MEASURED_OVER_THRESHOLD;
        first.reply.send(reply).unwrap();

        let next = request_with_command_diagnostics(&fixture.requests, &command, "next").await;
        assert_eq!(
            texts(&next),
            [DEFERRED_CHECKPOINT, POST_COMPACTION, NEXT_PROMPT]
        );
        assert_request_inputs(&captured.try_recv().unwrap(), &next);
        next.reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();

        let last = request_with_command_diagnostics(&fixture.requests, &command, "last").await;
        assert_eq!(
            texts(&last),
            [DEFERRED_CHECKPOINT, POST_COMPACTION, LAST_PROMPT]
        );
        assert_request_inputs(&captured.try_recv().unwrap(), &last);
        last.reply.send(support::canned_reply(THIRD_REPLY)).unwrap();
        command_result(&fixture, &command).await;
        let settled: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                ActorEvent::CompactionDone { status, .. } => Some(status),
                _ => None,
            })
            .collect();
        assert_eq!(settled, [CompactionStatus::Completed; 2]);
        shutdown_manager(&fixture.manager).await;
    });
}

/// A managed turn waiting on its child's compaction lends its permit, so
/// the compaction runs under a one-permit limit.
#[test]
fn compaction_wait_lends_managed_permit() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_compaction_wait_lends",
            FixtureOptions {
                plugin_source: checkpoint_strategy("pr_lend"),
                ..FixtureOptions::one_permit()
            },
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_lend",
            }))
            assert(assert(child:send(ctx, "first prompt", { when = "idle" })):wait(ctx))
            local done = assert(assert(child:compact(ctx)):wait(ctx))
            assert(done.status == "completed", tostring(done.error))
            assert(pr_compactions == 1)
            assert(child:close(ctx))
            "#,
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

const CACHE_MODEL_SPEC: &str = "pr_cache/model";

/// Leaves the handoff room `instruct` checks for on top of the fixture history.
const CACHE_CONTEXT_WINDOW: u32 = 32_000;

const CACHE_MAX_OUTPUT: u32 = 4_096;

const CACHE_THINKING_BUDGET: u32 = 2_048;

/// A context size over the threshold `CACHE_CONTEXT_WINDOW` leaves.
const CACHE_MEASURED_OVER: u32 = 21_000;

const CACHE_MEASURED_SMALL: u32 = 100;

const CACHE_CAPTURE_DIR: &str = "/pr_cache_requests";

const CACHE_COMMAND: &str = "/pr_cache";

const CACHE_TWO_TOOLS_MODE: &str = "pr_two_tools";

const CACHE_TOOLS: [&str; 3] = ["pr_alpha", "pr_beta", "pr_gamma"];

const CACHE_FILLER: &str = "The quick brown fox jumps over the lazy dog. ";

const REPLACED_QUESTION: &str = "replaced question";

#[derive(Debug, Clone, Copy)]
enum CachePath {
    InTurn,
    Idle,
    Deferred,
}

#[derive(Debug, Clone, Copy)]
enum CacheRetry {
    None,
    RejectedTool,
    Nudge,
    /// Two rejected tool calls with a nudge between them: every retry
    /// limit used up, in a mixed order.
    Mixed,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CacheChange {
    None,
    ToolsChanged,
    HistoryReplaced,
}

/// A Lua provider that saves every raw request it streams and answers from
/// a script, and a command that grows a child with three tools and thinking
/// on to about [`CACHE_FIXTURE_HISTORY_TOKENS`], then compacts it
/// with the bundled `instruct` on {path}.
fn cache_fixture(path: CachePath, retry: CacheRetry, change: CacheChange) -> String {
    let filler_repeats = CACHE_FIXTURE_HISTORY_TOKENS as usize * 4 / CACHE_FILLER.len() + 1;
    let [alpha, beta, gamma] = CACHE_TOOLS;
    format!(
        r#"
        local prompts = require("compaction.prompts")
        local HANDOFF = table.concat(prompts.required_headings, "\n- noted\n") .. "\n- noted"
        local FIXTURE = string.rep("{CACHE_FILLER}", {filler_repeats})
        local OVER, SMALL = {CACHE_MEASURED_OVER}, {CACHE_MEASURED_SMALL}
        local requests = 0
        local replies = {{}}
        local function reply(content, stop, input)
            return {{
                message = {{ role = "assistant", content = content }},
                usage = {{ input_tokens = input, output_tokens = 40 }},
                stop_reason = stop,
            }}
        end
        local function thought()
            return {{ type = "thinking", thinking = "weighing the next step", signature = "sig" }}
        end
        local function text(value, input)
            return reply({{ thought(), {{ type = "text", text = value }} }}, "end_turn", input)
        end
        local function call(id, name, input)
            return reply({{ thought(), {{ type = "tool_use", id = id, name = name, input = {{ path = "src/lib.rs" }} }} }}, "tool_use", input)
        end
        local function script(...)
            for _, scripted in ipairs({{ ... }}) do
                table.insert(replies, scripted)
            end
        end
        makima.api.register_provider({{
            id = "pr_cache", display_name = "Cache fixture",
            models = {{ {{ id = "model", context_window = {CACHE_CONTEXT_WINDOW}, max_output_tokens = {CACHE_MAX_OUTPUT}, supports_thinking = true, tier = "strong" }} }},
            prepare = function()
                return {{ stream = function(_, request)
                    requests = requests + 1
                    assert(makima.fs.mkdir("{CACHE_CAPTURE_DIR}", {{ parents = true }}))
                    assert(makima.fs.write(string.format("{CACHE_CAPTURE_DIR}/%03d.json", requests), assert(makima.json.encode(request))))
                    return assert(table.remove(replies, 1), "unscripted request")
                end }}
            end,
        }})
        local function tool(description)
            return {{
                description = description,
                input_schema = {{ type = "object", properties = {{ path = {{ type = "string", description = "File path" }} }} }},
                handler = function() return description .. " done" end,
            }}
        end
        local TOOLS = {{ {alpha} = tool("read a file"), {beta} = tool("list a directory"), {gamma} = tool("search the code") }}
        local FORK = ({{
            None = {{ text(HANDOFF, SMALL) }},
            RejectedTool = {{ call("f1", "{beta}", SMALL), text(HANDOFF, SMALL) }},
            Nudge = {{ text("not a handoff yet", SMALL), text(HANDOFF, SMALL) }},
            Mixed = {{
                call("f1", "{beta}", SMALL), text("not a handoff yet", SMALL),
                call("f2", "{gamma}", SMALL), text("still not a handoff", SMALL),
                text(HANDOFF, SMALL),
            }},
        }})["{retry:?}"]
        local function completed(turn, ctx)
            local result = assert(turn:wait(ctx))
            assert(result.status == "completed", result.error and result.error.message)
        end
        makima.api.register_command({{
            name = "{CACHE_COMMAND}", tui_only = false,
            handler = function(_, ctx)
                local parent = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, local_tools = TOOLS, compaction = "instruct",
                }}))
                script(text("warmed up", SMALL))
                completed(assert(parent:send(ctx, "warm up", {{ when = "idle" }})), ctx)
                local path = "{path:?}"
                if path == "InTurn" then
                    script(call("p1", "{alpha}", OVER))
                    script(table.unpack(FORK))
                    script(text("continued", SMALL))
                    completed(assert(parent:send(ctx, FIXTURE, {{ when = "idle" }})), ctx)
                else
                    script(text("first answer", OVER))
                    completed(assert(parent:send(ctx, FIXTURE, {{ when = "idle" }})), ctx)
                    local change = "{change:?}"
                    if change == "ToolsChanged" then
                        assert(parent:set_mode(ctx, "{CACHE_TWO_TOOLS_MODE}"))
                    elseif change == "HistoryReplaced" then
                        assert(parent:replace_history(ctx, {{
                            {{ role = "user", content = {{ {{ type = "text", text = "{REPLACED_QUESTION}" }} }} }},
                            {{ role = "assistant", content = {{ {{ type = "text", text = "replaced answer" }} }} }},
                        }}))
                    end
                    script(table.unpack(FORK))
                    if path == "Idle" then
                        local done = assert(assert(parent:compact(ctx)):wait(ctx))
                        assert(done.status == "completed", tostring(done.error))
                    else
                        script(text("next answer", SMALL))
                        completed(assert(parent:send(ctx, "next prompt", {{ when = "idle" }})), ctx)
                    end
                end
                local history = assert(parent:history(ctx))
                assert(history[2].content[1].text == HANDOFF, "the handoff is installed")
                assert(#replies == 0, "every scripted reply was requested")
                assert(parent:close(ctx))
            end,
        }})
        "#
    )
}

/// Every request the fixture's Lua provider received, final attempts only,
/// as `(agent_id, request)` in the order the operations started.
fn run_cache_fixture(source: String) -> Vec<(String, Value)> {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_cache_fixture",
            FixtureOptions {
                plugin_source: source,
                bundled_compaction: true,
                lua_provider: Some(CACHE_MODEL_SPEC),
                thinking: ThinkingConfig::Budget(CACHE_THINKING_BUDGET),
                modes: vec![makima_agent::ModeDefSpec {
                    name: CACHE_TWO_TOOLS_MODE.into(),
                    tools: Some(CACHE_TOOLS[..2].iter().map(|&tool| tool.into()).collect()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), CACHE_COMMAND, 0, None);
        assert_eq!(
            bounded_at("cache fixture command", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let mut files: Vec<_> = fixture
            .fs
            .files()
            .into_iter()
            .filter(|(path, _)| path.starts_with(CACHE_CAPTURE_DIR))
            .collect();
        files.sort();
        shutdown_manager(&fixture.manager).await;
        final_attempts(
            files
                .into_iter()
                .map(|(_, bytes)| serde_json::from_slice(&bytes).unwrap())
                .collect(),
        )
        .into_iter()
        .map(|request| (capture_identity(&request).0, request))
        .collect()
    })
}

/// The parent's last request before the compaction forked it, the baseline
/// every path compacts after, and the requests of the fork, in order. An
/// earlier, distinct parent request precedes the baseline, so only the
/// last one can be its prefix.
fn split_cache_requests(requests: Vec<(String, Value)>) -> (Value, Vec<Value>) {
    let parent = requests[0].0.clone();
    let mut forks = requests
        .iter()
        .filter(|(agent, _)| *agent != parent)
        .map(|(agent, _)| agent.clone());
    let fork = forks.next().expect("the compaction forked the parent");
    assert!(forks.all(|other| other == fork), "one fork");
    let first_fork = requests
        .iter()
        .position(|(agent, _)| *agent == fork)
        .unwrap();
    let [.., earlier, baseline] = &requests[..first_fork] else {
        panic!("an earlier parent request precedes the baseline");
    };
    assert_ne!(cache_view(&earlier.1), cache_view(&baseline.1));
    let baseline = baseline.1.clone();
    let fork_requests = requests
        .into_iter()
        .filter(|(agent, _)| *agent == fork)
        .map(|(_, request)| request)
        .collect();
    (baseline, fork_requests)
}

fn request_tool_names(request: &Value) -> Vec<String> {
    let mut names = support::tool_names(&request["tools"]);
    names.sort();
    names
}

/// On every path the parent's last request before the compaction is an
/// exact prefix of the bundled `instruct` request in cache view, and covers
/// at least [`MIN_CACHED_PREFIX_RATIO`] of it; each retry, after a
/// rejected tool call or a nudge, extends the previous `instruct` request
/// the same way.
#[test_case::test_case(CachePath::InTurn, CacheRetry::None ; "in_turn")]
#[test_case::test_case(CachePath::Idle, CacheRetry::None ; "idle")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::None ; "deferred")]
#[test_case::test_case(CachePath::InTurn, CacheRetry::RejectedTool ; "in_turn_retry_after_rejected_tool")]
#[test_case::test_case(CachePath::Idle, CacheRetry::RejectedTool ; "idle_retry_after_rejected_tool")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::RejectedTool ; "deferred_retry_after_rejected_tool")]
#[test_case::test_case(CachePath::InTurn, CacheRetry::Nudge ; "in_turn_retry_after_nudge")]
#[test_case::test_case(CachePath::Idle, CacheRetry::Nudge ; "idle_retry_after_nudge")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::Nudge ; "deferred_retry_after_nudge")]
#[test_case::test_case(CachePath::InTurn, CacheRetry::Mixed ; "in_turn_mixed_retries")]
#[test_case::test_case(CachePath::Idle, CacheRetry::Mixed ; "idle_mixed_retries")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::Mixed ; "deferred_mixed_retries")]
fn instruct_request_reuses_parent_prefix(path: CachePath, retry: CacheRetry) {
    let (baseline, forks) = split_cache_requests(run_cache_fixture(cache_fixture(
        path,
        retry,
        CacheChange::None,
    )));
    let shared: Vec<Message> = serde_json::from_value(baseline["messages"].clone()).unwrap();
    let tokens = f64::from(estimate_message_tokens(&shared, &ImageLimits::default()));
    let target = f64::from(CACHE_FIXTURE_HISTORY_TOKENS);
    assert!(
        (tokens - target).abs() <= target * CACHE_FIXTURE_TOLERANCE,
        "fixture history is {tokens} tokens"
    );
    assert_eq!(request_tool_names(&baseline), CACHE_TOOLS);
    assert!(!baseline["thinking"].is_null() && baseline["thinking"] != json!("off"));
    let expected_forks = match retry {
        CacheRetry::None => 1,
        CacheRetry::RejectedTool | CacheRetry::Nudge => 2,
        CacheRetry::Mixed => 5,
    };
    assert_eq!(forks.len(), expected_forks);
    let mut previous = cache_view(&baseline);
    for request in &forks {
        let view = cache_view(request);
        assert!(
            view.starts_with(&previous),
            "{path:?}/{retry:?}: the previous request is not a prefix after {} of {} bytes",
            common_prefix_len(&previous, &view),
            previous.len()
        );
        let ratio = cached_prefix_ratio(&previous, &view);
        assert!(
            ratio >= MIN_CACHED_PREFIX_RATIO,
            "{path:?}/{retry:?}: cached prefix ratio {ratio:.4}"
        );
        previous = view;
    }
}

/// `instruct` sends what the parent's next request would. When the tools
/// changed since the parent's last request, that request keeps the tools
/// the parent recorded, so it stays a prefix; when the history was
/// replaced, it sends the current history, so it is no longer one.
#[test_case::test_case(CacheChange::ToolsChanged ; "instruct_keeps_the_recorded_tools_after_tools_changed")]
#[test_case::test_case(CacheChange::HistoryReplaced ; "instruct_uses_current_history_after_replace_history")]
fn instruct_uses_current_request_after_change(change: CacheChange) {
    let (baseline, forks) = split_cache_requests(run_cache_fixture(cache_fixture(
        CachePath::Idle,
        CacheRetry::None,
        change,
    )));
    let [fork] = forks.as_slice() else {
        panic!("one instruct request, got {}", forks.len())
    };
    assert_eq!(
        cache_view(fork).starts_with(&cache_view(&baseline)),
        change == CacheChange::ToolsChanged
    );
    let messages: Vec<Message> = serde_json::from_value(fork["messages"].clone()).unwrap();
    let first = messages[0].first_text_content().unwrap();
    match change {
        CacheChange::ToolsChanged => {
            assert_eq!(request_tool_names(fork), CACHE_TOOLS);
            assert_eq!(baseline["messages"][0], fork["messages"][0]);
        }
        CacheChange::HistoryReplaced => {
            assert_eq!(request_tool_names(fork), CACHE_TOOLS);
            assert_eq!(first, REPLACED_QUESTION);
        }
        CacheChange::None => unreachable!(),
    }
}

/// The view catches a change to any fixed field or to one shared message:
/// the parent's request is then no longer a prefix of the changed one.
#[test]
fn cache_view_detects_changed_fixed_field_and_message() {
    let parent = json!({
        "tools": [{ "name": "pr_alpha", "description": "read a file", "input_schema": {} }],
        "system": "system prompt",
        "model": { "id": "model", "context_window": CACHE_CONTEXT_WINDOW },
        "thinking": CACHE_THINKING_BUDGET,
        "fast": false,
        "messages": [
            { "role": "user", "content": [{ "type": "text", "text": "question" }] },
            { "role": "assistant", "content": [{ "type": "text", "text": "answer" }] },
        ],
        "invocation": { "agent_id": "parent", "operation_id": "1", "attempt": 0 },
    });
    let mut extended = parent.clone();
    extended["invocation"] = json!({ "agent_id": "fork", "operation_id": "2", "attempt": 0 });
    extended["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "role": "user", "content": [{ "type": "text", "text": "handoff" }] }));
    let parent_view = cache_view(&parent);
    assert!(cache_view(&extended).starts_with(&parent_view));
    let changes: [(&str, Value); 6] = [
        ("/tools/0/description", json!("read two files")),
        ("/system", json!("another system prompt")),
        ("/model/context_window", json!(CACHE_CONTEXT_WINDOW + 1)),
        ("/thinking", json!("off")),
        ("/fast", json!(true)),
        ("/messages/0/content/0/text", json!("another question")),
    ];
    for (pointer, value) in changes {
        let mut changed = extended.clone();
        *changed.pointer_mut(pointer).unwrap() = value;
        let view = cache_view(&changed);
        assert!(
            common_prefix_len(&parent_view, &view) < parent_view.len(),
            "{pointer} changed without changing the view"
        );
    }
    let mut new_field = extended;
    new_field["seed"] = json!(7);
    assert!(!cache_view(&new_field).starts_with(&parent_view));
}

const SUMMARY_SYSTEM_PREFIX: &str =
    "You are a helpful AI assistant tasked with summarizing conversations.";

const SUMMARY_USER_PREFIX: &str =
    "Provide a detailed summary for continuing our conversation above.";

const INSTRUCT_PREFIX: &str = "Stop working on the task.";

const TOOL_REJECTION: &str = "Tool calls are disabled while you write the handoff note. Do not call tools; reply with the handoff note only.";

const SUMMARY_TEXT: &str = "the bundled summary";

const MISSING_TOOL: &str = "pr_missing_tool";

fn thinking_reply(text: &str, usage: TokenUsage) -> StreamResponse {
    let mut reply = support::canned_reply(text);
    reply.message.content.insert(
        0,
        ContentBlock::Thinking {
            thinking: "private reasoning".into(),
            signature: Some("sig".into()),
        },
    );
    reply.usage = usage;
    reply
}

#[track_caller]
fn assert_summary_request(request: &CapturedRequest, rounds: &[&str]) {
    assert_eq!(request.purpose, InvocationPurpose::Compaction);
    assert!(request.system.starts_with(SUMMARY_SYSTEM_PREFIX));
    assert_eq!(request.tools, json!([]));
    assert!(
        request
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .all(|block| !block.is_thinking()),
        "thinking is stripped"
    );
    let texts = texts(request);
    let (prompt, history) = texts.split_last().unwrap();
    assert_eq!(history, rounds);
    assert!(prompt.starts_with(SUMMARY_USER_PREFIX));
    assert!(prompt.ends_with(&format!("Additional instructions:\n{COMPACT_INSTRUCTIONS}")));
}

#[derive(Debug, Clone, Copy)]
enum SummaryPath {
    Idle,
    InTurn,
}

/// A limit the graph is already at when the child compacts.
#[derive(Debug, Clone, Copy)]
enum SaturatedLimit {
    /// One turn runs at a time.
    Concurrency,
    /// The root and the child hold every active-agent slot.
    ActiveAgents,
    /// The child sits at the deepest allowed nesting.
    Depth,
}

impl SaturatedLimit {
    fn limits(self) -> AgentLimits {
        match self {
            Self::Concurrency => FixtureOptions::one_permit().limits,
            Self::ActiveAgents => AgentLimits {
                max_active_agents: 2,
                ..Default::default()
            },
            Self::Depth => AgentLimits {
                max_agent_depth: 1,
                ..Default::default()
            },
        }
    }
}

/// The bundled `summary` compacts whatever limit the graph is at, idle and
/// inside a turn, since its helper is part of the compaction's work: it
/// sends the summary system prompt, no tools and the history without
/// thinking, retries with the oldest round dropped when the provider finds
/// the request too long, and installs the two-message checkpoint. The idle
/// child's strategy is unknown, so it falls back to `summary` with one
/// warning.
#[test_case::test_case(SummaryPath::Idle, SaturatedLimit::Concurrency ; "bundled_summary_idle_completes_with_one_permit_after_overflow_retry")]
#[test_case::test_case(SummaryPath::InTurn, SaturatedLimit::Concurrency ; "bundled_summary_in_turn_completes_with_one_permit")]
#[test_case::test_case(SummaryPath::Idle, SaturatedLimit::ActiveAgents ; "bundled_summary_idle_completes_with_active_agents_full")]
#[test_case::test_case(SummaryPath::InTurn, SaturatedLimit::ActiveAgents ; "bundled_summary_in_turn_completes_with_active_agents_full")]
#[test_case::test_case(SummaryPath::Idle, SaturatedLimit::Depth ; "bundled_summary_idle_completes_at_depth_limit")]
#[test_case::test_case(SummaryPath::InTurn, SaturatedLimit::Depth ; "bundled_summary_in_turn_completes_at_depth_limit")]
fn bundled_summary_compacts_under_saturated_limits(path: SummaryPath, limit: SaturatedLimit) {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_summary",
            FixtureOptions {
                bundled_compaction: true,
                compaction: matches!(path, SummaryPath::Idle).then_some(MISSING_STRATEGY),
                post_compaction: Some(POST_COMPACTION),
                plugin_source: format!(
                    r#"
                    pr_warnings = 0
                    makima.set_notify_handler(function(message)
                        if message:find("{UNKNOWN_STRATEGY_ERROR}", 1, true) then
                            pr_warnings = pr_warnings + 1
                        end
                    end)
                    "#
                ),
                limits: limit.limits(),
                ..Default::default()
            },
            &format!(
                r#"
                local path = "{path:?}"
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true,
                    compaction = path == "InTurn" and "summary" or nil,
                }}))
                local function ask(prompt)
                    local result = assert(assert(child:send(ctx, prompt, {{ when = "idle" }})):wait(ctx))
                    assert(result.status == "completed", result.error and result.error.message)
                    return result
                end
                if path == "Idle" then
                    ask("{SEED}")
                    ask("{NEXT_PROMPT}")
                    local done = assert(assert(child:compact(ctx, {{ instructions = "{COMPACT_INSTRUCTIONS}" }})):wait(ctx))
                    assert(done.status == "completed", tostring(done.error))
                    assert(pr_warnings == 1, pr_warnings)
                else
                    assert(ask("{SEED}").text == "{FINAL_REPLY}")
                end
                local history = assert(child:history(ctx))
                assert(history[1].content[1].text == "{CHECKPOINT_QUESTION}", history[1].content[1].text)
                assert(history[2].role == "assistant" and history[2].content[1].text == "{SUMMARY_TEXT}")
                assert(child:close(ctx))
                "#
            ),
        );
        let first = fixture.request().await;
        match path {
            SummaryPath::Idle => {
                first
                    .reply
                    .send(thinking_reply(FIRST_REPLY, usage(1)))
                    .unwrap();
                fixture
                    .request()
                    .await
                    .reply
                    .send(thinking_reply(SECOND_REPLY, usage(1)))
                    .unwrap();
                let rounds = [SEED, FIRST_REPLY, NEXT_PROMPT, SECOND_REPLY];
                let attempt = fixture.request().await;
                assert_summary_request(&attempt, &rounds);
                assert_eq!(attempt.model, first.model);
                attempt.fail.send(overflow()).unwrap();
                let retry = fixture.request().await;
                assert_summary_request(&retry, &rounds[2..]);
                retry
                    .reply
                    .send(support::canned_reply(SUMMARY_TEXT))
                    .unwrap();
            }
            SummaryPath::InTurn => {
                let mut call = support::canned_tool_use(MISSING_TOOL, json!({}));
                call.usage = MEASURED_OVER_THRESHOLD;
                first.reply.send(call).unwrap();
                let summary = fixture.request().await;
                assert!(summary.system.starts_with(SUMMARY_SYSTEM_PREFIX));
                assert_eq!(summary.tools, json!([]));
                assert_eq!(texts(&summary)[0], SEED);
                assert!(
                    texts(&summary)
                        .last()
                        .unwrap()
                        .starts_with(SUMMARY_USER_PREFIX)
                );
                summary
                    .reply
                    .send(support::canned_reply(SUMMARY_TEXT))
                    .unwrap();
                let continued = fixture.request().await;
                let continued_texts = texts(&continued);
                assert_eq!(continued_texts[..2], [CHECKPOINT_QUESTION, SUMMARY_TEXT]);
                assert!(continued_texts[2].starts_with(CONTINUE_AFTER_COMPACT_PREFIX));
                assert!(continued_texts[2].ends_with(POST_COMPACTION));
                continued
                    .reply
                    .send(support::canned_reply(FINAL_REPLY))
                    .unwrap();
            }
        }
        fixture.finish().await;
    });
}

const FIRST_INPUT: u32 = 11;

const FORK_INPUT: u32 = 101;

const SUMMARY_INPUT: u32 = 1_009;

/// The bundled `auto` tries `instruct` first: every fork request carries the
/// agent's exact system prompt and tools, each tool call is answered with
/// the rejection text, and the third call aborts the fork. `auto` then
/// summarizes. The spend of the failed `instruct` and of the summary is
/// charged once to the agent. It runs with every limit at its minimum for
/// this graph: one turn at a time, the child at the deepest nesting, and
/// the root and the child holding every active-agent slot.
#[test]
fn bundled_auto_falls_back_to_summary_after_instruct_aborts() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_auto",
            FixtureOptions {
                bundled_compaction: true,
                limits: AgentLimits {
                    max_concurrent_agent_turns: 1,
                    max_agent_depth: 1,
                    max_active_agents: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
            &format!(
                r#"
                local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, compaction = "auto" }}))
                assert(assert(assert(child:send(ctx, "{SEED}", {{ when = "idle" }})):wait(ctx)).status == "completed")
                local before = assert(child:status(ctx)).input_tokens
                local done = assert(assert(child:compact(ctx)):wait(ctx))
                assert(done.status == "completed", tostring(done.error))
                local spent = assert(child:status(ctx)).input_tokens - before
                assert(spent == 3 * {FORK_INPUT} + {SUMMARY_INPUT}, spent)
                local history = assert(child:history(ctx))
                assert(history[2].content[1].text == "{SUMMARY_TEXT}")
                assert(child:close(ctx))
                "#
            ),
        );
        let first = fixture.request().await;
        first
            .reply
            .send(thinking_reply(FIRST_REPLY, usage(FIRST_INPUT)))
            .unwrap();
        for attempt in 0..3 {
            let fork = fixture.request().await;
            assert_eq!(fork.system, first.system);
            assert_eq!(fork.tools, first.tools);
            assert_eq!(fork.options, first.options);
            assert_eq!(fork.messages[..first.messages.len()], first.messages[..]);
            let rejections = fork
                .messages
                .iter()
                .flat_map(|message| &message.content)
                .filter(|block| {
                    matches!(block, ContentBlock::ToolResult { content, is_error: true, .. }
                        if content == TOOL_REJECTION)
                })
                .count();
            assert_eq!(rejections, attempt);
            let mut call = support::canned_tool_use(FORK_TOOL_NAME, json!({}));
            call.usage = usage(FORK_INPUT);
            fork.reply.send(call).unwrap();
        }
        let summary = fixture.request().await;
        assert!(
            summary.system.starts_with(SUMMARY_SYSTEM_PREFIX),
            "{:?} {:?}",
            texts(&summary),
            summary.messages.last()
        );
        assert_eq!(summary.tools, json!([]));
        let mut reply = support::canned_reply(SUMMARY_TEXT);
        reply.usage = usage(SUMMARY_INPUT);
        summary.reply.send(reply).unwrap();
        fixture.finish().await;
    });
}

const FORK_TOOL_NAME: &str = "pr_bundled_auto";

/// Cancelling an `auto` compaction while its `instruct` fork waits never
/// starts `summary`: the fork's request is dropped, the handle settles
/// `cancelled` and the history stays.
#[test]
fn auto_cancel_never_starts_summary() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_auto_cancel",
            FixtureOptions {
                bundled_compaction: true,
                plugin_source: r#"
                    makima.api.register_command({
                        name = "/pr_start", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", { when = "idle" })):wait(ctx))
                            pr_handle = assert(child:compact(ctx))
                        end,
                    })
                    makima.api.register_command({
                        name = "/pr_cancel", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(child:cancel(ctx))
                            local result = assert(pr_handle:wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            assert(#assert(child:history(ctx)) == 2)
                            assert(child:close(ctx))
                        end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "auto",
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
        let fork = fixture.request().await;
        assert!(texts(&fork).last().unwrap().starts_with(INSTRUCT_PREFIX));
        let cancel = run_command(&registry, "/pr_cancel", 0, None);
        wait_for_gate_drop(&fork, "fork closed with its compaction").await;
        command_result(&fixture, &cancel).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A history whose estimate is over the threshold, with room left for the
/// handoff, compacts before the next input; the temporary `instruct` fork
/// seeded with it never compacts itself, so its request reaches the provider
/// with the whole history.
#[test]
fn bundled_instruct_fork_over_threshold_reaches_provider_without_nested_compaction() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_instruct",
            FixtureOptions {
                bundled_compaction: true,
                ..Default::default()
            },
            &format!(
                r#"
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "instruct",
                    messages = {{
                        {{ role = "user", content = {{ {{ type = "text", text = "{SEED} " .. string.rep("filler ", 60500) }} }} }},
                        {{ role = "assistant", content = {{ {{ type = "text", text = "{FIRST_REPLY}" }} }} }},
                    }},
                }}))
                local result = assert(assert(child:send(ctx, "{NEXT_PROMPT}", {{ when = "idle" }})):wait(ctx))
                assert(result.status == "completed" and result.text == "{FINAL_REPLY}", result.status)
                assert(child:close(ctx))
                "#
            ),
        );
        let fork = fixture.request().await;
        let fork_texts = texts(&fork);
        assert_eq!(fork_texts.len(), 3);
        assert!(fork_texts[0].starts_with(SEED));
        assert_eq!(fork_texts[1], FIRST_REPLY);
        assert!(fork_texts[2].starts_with(INSTRUCT_PREFIX));
        fork.reply.send(support::canned_reply(HANDOFF)).unwrap();
        let next = fixture.request().await;
        assert_eq!(texts(&next), [CHECKPOINT_QUESTION, HANDOFF, NEXT_PROMPT]);
        next.reply.send(support::canned_reply(FINAL_REPLY)).unwrap();
        fixture.finish().await;
    });
}

/// The bundled `summary` helper runs with standard options, thinking off and
/// standard speed, on the agent's fast thinking model, and a reply cut by
/// the output limit is the summary: the helper never resends it as prefill
/// to continue.
#[test]
fn bundled_summary_runs_with_standard_options_and_keeps_a_truncated_reply() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_summary_truncated",
            FixtureOptions {
                bundled_compaction: true,
                ..Default::default()
            },
            &format!(
                r#"
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "summary",
                    messages = {{
                        {{ role = "user", content = {{ {{ type = "text", text = "{SEED}" }} }} }},
                        {{ role = "assistant", content = {{ {{ type = "text", text = "{FIRST_REPLY}" }} }} }},
                    }},
                }}))
                assert(child:set_model(ctx, {{ {fast_model}, thinking = "low", fast = true }}))
                local done = assert(assert(child:compact(ctx)):wait(ctx))
                assert(done.status == "completed", tostring(done.error))
                local history = assert(child:history(ctx))
                assert(#history == 2 and history[2].content[1].text == "{SUMMARY_TEXT}", makima.json.encode(history))
                assert(child:close(ctx))
                "#,
                fast_model = support::lua_model(FAST_MODEL)
            ),
        );
        let summary = fixture.request().await;
        assert!(summary.system.starts_with(SUMMARY_SYSTEM_PREFIX));
        assert_eq!(summary.model, FAST_MODEL);
        assert_eq!(summary.options, ModelSettings::default());
        let mut truncated = support::canned_reply(SUMMARY_TEXT);
        truncated.stop_reason = Some(StopReason::MaxTokens);
        summary.reply.send(truncated).unwrap();
        fixture.finish().await;
    });
}

const SMALL_WINDOW: u32 = 45_056;

/// Over the 28,672 tokens the `instruct` and `auto` reserve leaves [`SMALL_WINDOW`] and
/// under the 36,045 the default 20% buffer leaves it.
const SMALL_WINDOW_MEASURED: u32 = 30_000;

const SMALL_WINDOW_SPEC: &str = "pr_small/model";

const SMALL_WINDOW_COMMAND: &str = "/pr_small_window";

/// The threshold uses the reserve of the strategy the agent selected: on a
/// small window `instruct` and `auto` compact a context the configured
/// buffer of `summary` still lets through.
#[test_case::test_case("instruct", true ; "instruct_reserve_compacts_earlier")]
#[test_case::test_case("auto", true ; "auto_reserve_compacts_earlier")]
#[test_case::test_case("summary", false ; "summary_keeps_the_configured_buffer")]
fn small_window_threshold_follows_the_selected_strategy(strategy: &str, compacts: bool) {
    let source = format!(
        r#"
        local prompts = require("compaction.prompts")
        local HANDOFF = table.concat(prompts.required_headings, "\n- noted\n") .. "\n- noted"
        local replies = {{}}
        local function text(value, input)
            return {{
                message = {{ role = "assistant", content = {{ {{ type = "text", text = value }} }} }},
                usage = {{ input_tokens = input, output_tokens = 7 }},
                stop_reason = "end_turn",
            }}
        end
        makima.api.register_provider({{
            id = "pr_small", display_name = "Small window",
            models = {{ {{ id = "model", context_window = {SMALL_WINDOW}, max_output_tokens = 4096, tier = "strong" }} }},
            prepare = function()
                return {{ stream = function()
                    return assert(table.remove(replies, 1), "unscripted request")
                end }}
            end,
        }})
        makima.api.register_command({{
            name = "{SMALL_WINDOW_COMMAND}", tui_only = false,
            handler = function(_, ctx)
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "{strategy}",
                }}))
                table.insert(replies, text("{FIRST_REPLY}", {SMALL_WINDOW_MEASURED}))
                if {compacts} then
                    table.insert(replies, text(HANDOFF, 100))
                end
                table.insert(replies, text("{FINAL_REPLY}", 100))
                for _, prompt in ipairs({{ "{SEED}", "{NEXT_PROMPT}" }}) do
                    local result = assert(assert(child:send(ctx, prompt, {{ when = "idle" }})):wait(ctx))
                    assert(result.status == "completed", result.error and result.error.message)
                end
                local history = assert(child:history(ctx))
                assert((history[2].content[1].text == HANDOFF) == {compacts}, makima.json.encode(history))
                assert(#replies == 0, "every scripted reply was requested")
                assert(child:close(ctx))
            end,
        }})
        "#
    );
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_small_window",
            FixtureOptions {
                plugin_source: source,
                bundled_compaction: true,
                lua_provider: Some(SMALL_WINDOW_SPEC),
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(
            &fixture._host.command_registry(),
            SMALL_WINDOW_COMMAND,
            0,
            None,
        );
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// Request fields a provider cache never keys on: the conversation ids.
const ALLOWED_REQUEST_DIFFERENCES: &[&str] = &[INVOCATION_FIELD];

const MIN_CACHED_PREFIX_RATIO: f64 = 0.90;

const CACHE_FIXTURE_HISTORY_TOKENS: u32 = 20_000;

const CACHE_FIXTURE_TOLERANCE: f64 = 0.10;

const INVOCATION_FIELD: &str = "invocation";

const MESSAGES_FIELD: &str = "messages";

/// The fixed fields in the order a provider caches them; every other field
/// but the messages follows them as one object.
const CACHE_HEADER_FIELDS: [&str; 3] = ["tools", "system", "model"];

/// A raw request a Lua provider's `stream` received, as the provider cache
/// sees it: a fixed header, then one `<length>:<json>\n` frame per message
/// and nothing after the last one, so appending a message only appends bytes.
fn cache_view(request: &Value) -> Vec<u8> {
    let mut fields = request.as_object().expect("request is an object").clone();
    for allowed in ALLOWED_REQUEST_DIFFERENCES {
        fields.remove(*allowed);
    }
    let messages = fields
        .remove(MESSAGES_FIELD)
        .expect("request carries messages");
    let mut header: Vec<Value> = CACHE_HEADER_FIELDS
        .iter()
        .map(|field| fields.remove(*field).unwrap_or(Value::Null))
        .collect();
    header.push(Value::Object(fields));
    let mut view = serde_json::to_vec(&header).unwrap();
    for message in messages.as_array().expect("messages are an array") {
        let frame = serde_json::to_vec(message).unwrap();
        view.extend_from_slice(format!("{}:", frame.len()).as_bytes());
        view.extend_from_slice(&frame);
        view.push(b'\n');
    }
    view
}

fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

/// The share of {request}'s view that {baseline}'s view already sent.
fn cached_prefix_ratio(baseline: &[u8], request: &[u8]) -> f64 {
    common_prefix_len(baseline, request) as f64 / request.len() as f64
}

/// Who sent a captured request: `(agent_id, operation_id)`.
fn capture_identity(request: &Value) -> (String, String) {
    let invocation = &request[INVOCATION_FIELD];
    (
        invocation["agent_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        invocation["operation_id"].as_str().unwrap().to_owned(),
    )
}

/// The final attempt of each operation in {captures}, in the order the
/// operations started. Transport retries of one operation share its id.
fn final_attempts(captures: Vec<Value>) -> Vec<Value> {
    let mut finals: Vec<Value> = Vec::new();
    for capture in captures {
        let identity = capture_identity(&capture);
        let attempt = capture[INVOCATION_FIELD]["attempt"].as_u64();
        match finals
            .iter_mut()
            .find(|kept| capture_identity(kept) == identity)
        {
            Some(kept) if kept[INVOCATION_FIELD]["attempt"].as_u64() < attempt => *kept = capture,
            Some(_) => {}
            None => finals.push(capture),
        }
    }
    finals
}
