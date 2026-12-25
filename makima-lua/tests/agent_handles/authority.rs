use super::*;
use makima_providers::login::AuthState;
use makima_providers::test_util::{FakeAuth, offline_models, unchecked_registry};
use makima_providers::{ModelInfo, ModelTier};

const TOOLS_ONLY_MODE: &str = "pr5_tools_only";

/// Resolves its targets but has no template for them, and so no models.
struct Templateless(RegisteredOrchestrationTargets);

impl OrchestrationServices for Templateless {
    fn resolve_target(
        &self,
        invocation: Option<&CommandInvocation>,
    ) -> Result<Option<TrustedTarget>, String> {
        self.0.resolve_target(invocation)
    }

    fn validate_target(&self, target: &makima_agent::AgentRef) -> Result<(), String> {
        self.0.validate_target(target)
    }
}

#[test]
fn trusted_model_catalog_filters_destination_policy_and_preserves_error_pair() {
    smol::block_on(async {
        let fixture = Fixture::start("pr7_catalog_root", "");
        assert_eq!(
            bounded_at("root setup", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded_at("root settlement", fixture.root_ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let handle = fixture._host.event_handle();
        fixture._host.load_source("pr7_catalog", &format!(r#"
            makima.api.register_command({{
                name = "/pr7_catalog_error", tui_only = false,
                handler = function(_, ctx)
                    local models, err = assert(ctx:agent()):available_models(ctx)
                    assert(models == nil and err == "{TEMPLATE_UNAVAILABLE}")
                end,
            }})
            makima.api.register_command({{
                name = "/pr7_catalog_filtered", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local before = assert(root:config(ctx)).model
                    local models, err = root:available_models(ctx)
                    assert(err == nil and #models == 1 and models[1].provider .. "/" .. models[1].id == "{FAST_MODEL}")
                    local after = assert(root:config(ctx)).model
                    assert(before.provider == after.provider and before.id == after.id and before.thinking == after.thinking and before.fast == after.fast)
                    assert(assert(ctx:agent()):id() == root:id())
                end,
            }})
        "#)).unwrap();
        handle.install_orchestration_services(Arc::new(Templateless(
            RegisteredOrchestrationTargets::new(vec![fixture.root_target.clone()]),
        )));
        fixture._host.wait_for_worker_barrier_for_test();
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr7_catalog_error",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        let (mut template, _events, _cancel) = support::ctx_with_canned_provider();
        template.model_policy = Arc::new(
            makima_domain::ModelPolicy::new(&["anthropic/*".into()], &[UPDATED_MODEL.into()])
                .unwrap(),
        );
        template.providers = Arc::new(offline_models(&[
            UPDATED_MODEL,
            FAST_MODEL,
            "openai/gpt-4.1",
        ]));
        let services = RegisteredOrchestrationTargets::new(vec![TrustedTarget {
            target: fixture.manager.root().unwrap(),
            template,
        }]);
        handle.install_orchestration_services(Arc::new(services));
        fixture._host.wait_for_worker_barrier_for_test();
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr7_catalog_filtered",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false; "plugin_unload")]
#[test_case::test_case(true; "manager_shutdown")]
fn trusted_config_callback_survives_subscription_gc_and_revocation(shutdown: bool) {
    smol::block_on(async {
        let fixture = Fixture::start(
            if shutdown {
                "pr7_gc_shutdown_root"
            } else {
                "pr7_gc_root"
            },
            "",
        );
        assert_eq!(
            bounded_at("root setup", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded_at("root settlement", fixture.root_ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        fixture._host.load_source("pr7_gc_config", &format!(r#"
            makima.api.register_command({{
                name = "/pr7_gc_config", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local selection = assert(root:set_model(ctx, {{ {fast_model}, thinking = "low", fast = true }}))
                    assert(selection.provider .. "/" .. selection.id == "{FAST_MODEL}" and selection.thinking == "low" and selection.fast == true)
                    local disabled, selection_err = root:set_model(ctx, {{ fast = false }})
                    assert(disabled and selection_err == nil, selection_err)
                    assert(disabled.provider == selection.provider and disabled.id == selection.id and disabled.thinking == selection.thinking and disabled.fast == false)
                    local restored = assert(root:set_model(ctx, selection))
                    for _, key in ipairs({{ "provider", "id", "thinking", "fast" }}) do assert(restored[key] == selection[key]) end
                    local roundtrip = assert(root:config(ctx)).model
                    for _, key in ipairs({{ "provider", "id", "thinking", "fast" }}) do assert(selection[key] == roundtrip[key]) end
                    assert(assert(root:config(ctx)).mode == "build")
                    local subscription = assert(root:on_config_change(ctx, function(event, callback_ctx)
                        assert(event.data.agent_id == root:id() and event.data.mode == "plan" and event.data.generation > 0)
                        for _, key in ipairs({{ "provider", "id", "thinking", "fast" }}) do assert(event.data.selection[key] == selection[key]) end
                        assert(assert(root:config(callback_ctx)).mode == "plan")
                        local child = assert(makima.agent.spawn(callback_ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                        assert(child:defer_close(callback_ctx))
                        assert(assert(child:send(callback_ctx, "callback delivered after GC", {{ when = "idle" }})):wait(callback_ctx))
                    end))
                    subscription = nil
                end,
            }})
            makima.api.register_command({{
                name = "/pr7_gc_deliver", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local selection = assert(root:config(ctx)).model
                    local listed_root
                    for _, reference in ipairs(assert(makima.agent.list(ctx))) do
                        if reference:id() == root:id() then listed_root = assert(makima.agent.get(ctx, reference)) end
                    end
                    assert(listed_root:set_mode(ctx, "plan") == "plan")
                    assert(assert(root:config(ctx)).mode == "plan")
                    local visible = assert(makima.agent.list(ctx))
                    local found = false
                    for _, reference in ipairs(visible) do
                        local agent = assert(makima.agent.get(ctx, reference))
                        if agent:id() == root:id() then
                            found = true
                            assert(assert(agent:config(ctx)).mode == "plan")
                            local listed = assert(agent:config(ctx)).model
                            assert(listed.provider == selection.provider and listed.id == selection.id)
                        end
                    end
                    assert(found)
                end,
            }})
        "#, fast_model = support::lua_model(FAST_MODEL))).unwrap();
        let setup = run_command(&fixture._host.command_registry(), "/pr7_gc_config", 0, None);
        assert_eq!(setup.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        fixture._host.collect_garbage_for_test().unwrap();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr7_gc_deliver",
            0,
            None,
        );
        let callback = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "callback after subscription GC",
        )
        .await;
        assert!(callback.mentions("callback delivered after GC"));
        assert_eq!(command.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        if shutdown {
            shutdown_manager(&fixture.manager).await;
        } else {
            fixture._host.unload("pr7_gc_config").unwrap();
        }
        wait_for_gate_drop(
            &callback,
            "revocation cancels collected subscription handler",
        )
        .await;
        if !shutdown {
            shutdown_manager(&fixture.manager).await;
        }
    });
}

#[test_case::test_case(AgentMode::Build, "pr5_tool_authority_build", false, false ; "build")]
#[test_case::test_case(AgentMode::Plan("/test/authority-plan.md".into()), "pr5_tool_authority_plan", true, true ; "restricted_plan")]
#[test_case::test_case(AgentMode::Custom(ModeId::Custom(TOOLS_ONLY_MODE.into())), "pr5_tool_authority_tools_only", true, false ; "tools_only_custom")]
fn executing_child_tool_cannot_control_ancestor_or_sibling(
    mode: AgentMode,
    tool: &'static str,
    mode_locked: bool,
    write_restricted: bool,
) {
    smol::block_on(async {
        let mode_key = mode.id().key().to_owned();
        let probe = format!("{tool}_probe");
        let (parent_id, child_id) = (AgentId::generate(), AgentId::generate());
        let not_descendant = ManagerError::NotDescendant {
            parent_id,
            child_id,
        }
        .to_string();
        let (parent_placeholder, child_placeholder) = (parent_id.to_string(), child_id.to_string());
        let fixture = Fixture::start_with_options(
            tool,
            FixtureOptions {
                mode: Some(mode),
                authority_probes: true,
                ..Default::default()
            },
            &format!(
                r#"
            local parent = assert(ctx:agent())
            local parent_id = assert(parent:id())
            local sibling = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local sibling_ref = assert(sibling:ref())
            pr5_child_authority_handler = function(_, child_ctx)
                    local current = assert(child_ctx:agent())
                    assert(current:id() ~= parent_id)
                    local function not_descendant(target)
                        return (({not_descendant:?}):gsub({child_placeholder:?}, target:id()):gsub({parent_placeholder:?}, current:id()))
                    end
                    if {mode_locked} then
                        assert(assert(current:config(child_ctx)).mode == {mode_key:?})
                        local changed, mode_err = current:set_mode(child_ctx, "build")
                        assert(changed == nil and mode_err == {RESTRICTED_MODE_CHANGE:?}, mode_err)
                    end
                    if {write_restricted} then
                        local written, write_err = makima.agent.call_tool(child_ctx, "{tool}_write", {{ path = "/test/forbidden.txt" }})
                        assert(written == nil and write_err == {PLAN_WRITE_RESTRICTED:?}, write_err)
                        assert(not pr5_nested_write_entered)
                    end
                    for _, target in ipairs({{ parent, sibling }}) do
                        local denied = not_descendant(target)
                        local status, status_err = target:status(child_ctx)
                        assert(status == nil and status_err == {NOT_DESCENDANT_OF_CALLER:?}, status_err)
                        local sent, send_err = target:send(child_ctx, "forbidden", {{ when = "idle" }})
                        assert(sent == nil and send_err == denied, send_err)
                        local cancelled, cancel_err = target:cancel(child_ctx)
                        assert(cancelled == nil and cancel_err == denied, cancel_err)
                        local closed, close_err = target:close(child_ctx)
                        assert(closed == nil and close_err == denied, close_err)
                        local changed, mode_err = target:set_mode(child_ctx, "build")
                        assert(changed == nil and mode_err == denied, mode_err)
                        local updated, model_err = target:set_model(child_ctx, "{UPDATED_MODEL}")
                        assert(updated == nil and model_err == denied, model_err)
                    end
                    local visible = {{}}
                    for _, reference in ipairs(assert(makima.agent.list(child_ctx))) do
                        visible[reference:id()] = reference
                    end
                    assert(visible[parent_id] ~= nil and visible[current:id()] ~= nil)
                    assert(visible[sibling:id()] == nil)
                    assert(assert(makima.agent.get(child_ctx, visible[current:id()])):id() == current:id())
                    local listed_parent, listed_err = makima.agent.get(child_ctx, visible[parent_id])
                    assert(listed_parent == nil and listed_err == not_descendant(parent), listed_err)
                    local foreign, foreign_err = makima.agent.get(child_ctx, sibling_ref)
                    assert(foreign == nil and foreign_err == not_descendant(sibling), foreign_err)
                    local root_ref = assert(makima.agent.root(child_ctx))
                    local ancestor, ancestor_err = makima.agent.get(child_ctx, root_ref)
                    assert(ancestor == nil and ancestor_err == not_descendant(parent), ancestor_err)
                    return "scope enforced"
                end
            local callable = assert(makima.agent.callable_tools(ctx))
            local found = false
            for _, entry in ipairs(callable) do if entry.name == "{probe}" then found = true end end
            assert(found, "parent callable probe missing before child preparation")
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true,
                tools = {{
                    {{ name = "{probe}", description = "check scope", input_schema = {{ type = "object", properties = {{}} }} }},
                    {{ name = "{tool}_write", description = "nested write", input_schema = {{ type = "object", properties = {{}} }} }},
                }},
            }}))
            local ticket = assert(child:send(ctx, "check authority", {{ when = "idle" }}))
            assert(assert(ticket:wait(ctx)).text == "{SECOND_REPLY}")
            assert(assert(sibling:status(ctx)).status == "idle")
            assert(child:close(ctx))
            for _ = 1, 3 do
                assert(assert(ticket:result(ctx)).text == "{SECOND_REPLY}")
                assert(assert(ticket:wait(ctx)).text == "{SECOND_REPLY}")
            end
            assert(sibling:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        assert!(
            support::tool_names(&first.tools).contains(&probe),
            "child admission filtered probe before dispatch (mode={mode_key}): {:?}",
            first.tools
        );
        first
            .reply
            .send(support::canned_tool_use(&probe, json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(
            second.mentions("scope enforced"),
            "child tool response: {:?}",
            second.messages
        );
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn trusted_command_controls_real_root_and_rejects_foreign_task_context() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_trusted_root_setup", "");
        assert_eq!(
            bounded_at(
                "integration channel receive",
                fixture.completed.recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded_at("fixture root settlement", fixture.root_ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let provider = Arc::new(ScriptedProvider {
            requests: flume::unbounded().0,
        });
        let (template, _events, _cancel) = support::ctx_with_provider(provider);
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_trusted_command", &format!(r#"
            local retained
            makima.api.register_command({{
                name = "/pr5_capture", description = "retain an invocation-bound context", tui_only = false,
                handler = function(_, ctx)
                    assert(ctx ~= nil)
                    local root = assert(ctx:agent())
                    assert(root:id() == assert(makima.agent.root(ctx)):id())
                    assert(root:id() == assert(makima.agent.get(ctx, assert(root:ref()))):id())
                    assert(root:set_mode(ctx, "plan") == "plan")
                    retained = {{ ctx = ctx, root = root }}
                end,
            }})
            makima.api.register_command({{
                name = "/pr5_verify", description = "reject expired authority and use fresh authority", tui_only = false,
                handler = function(_, ctx)
                    local rejected, err = retained.root:status(retained.ctx)
                    assert(rejected == nil and err == {ORCHESTRATION_CONTEXT_EXPIRED:?}, err)
                    local root = assert(ctx:agent())
                    assert(root:id() == retained.root:id())
                    assert(root:set_mode(ctx, "build") == "build")
                end,
            }})
        "#)).unwrap();
        for command in ["/pr5_capture", "/pr5_verify"] {
            let completion = run_command(&fixture._host.command_registry(), command, 0, None);
            let result = futures_lite::future::race(
                async { completion.recv_async().await.unwrap() },
                async {
                    smol::Timer::after(HANG_GUARD).await;
                    panic!("trusted command never completed")
                },
            )
            .await;
            assert_eq!(result, Ok(()));
            let config = fixture
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap();
            if command == "/pr5_capture" {
                let plans = fixture
                    ._state_dir
                    .path()
                    .canonicalize()
                    .unwrap()
                    .join(PLANS_DIR);
                assert!(config.mode.plan_path().unwrap().starts_with(plans));
            } else {
                assert_eq!(config.mode, AgentMode::Build);
            }
        }
        shutdown_manager(&fixture.manager).await;
    });
}

/// A trusted command handler carries the pinned template but no dispatch
/// authority. `makima.agent.resolve_model` reads only that template, so a weaker
/// tier must resolve there instead of failing with a capability error.
#[test]
fn trusted_command_handler_resolves_weaker_model_tier() {
    smol::block_on(async {
        let fixture = Fixture::start("resolve_model_tier", "");
        assert_eq!(
            bounded_at("fixture setup completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        fixture
            ._host
            .load_source(
                "resolve_model_tier_command",
                r#"
            makima.api.register_command({
                name = "/resolve_model_tier", description = "resolve the weak tier", tui_only = false,
                handler = function(_, ctx)
                    local model, err = makima.agent.resolve_model(ctx, { tier = "weak" })
                    assert(model ~= nil, err)
                    assert(model.tier == "weak", "expected weak tier, got " .. model.tier)
                end,
            })
        "#,
            )
            .unwrap();
        let result = run_command(
            &fixture._host.command_registry(),
            "/resolve_model_tier",
            0,
            None,
        )
        .recv_timeout(HANG_GUARD)
        .expect("trusted command never completed");
        assert_eq!(result, Ok(()));
        shutdown_manager(&fixture.manager).await;
    });
}

const LOGGED_OUT: &str = "logged-out";
const OWN: &str = "own";
const LOGGED_IN: &str = "logged-in";
const STRONG_ID: &str = "strong";
const MEDIUM_ID: &str = "medium";
const WEAK_ID: &str = "weak";

fn tiered(id: &str, tier: ModelTier) -> ModelInfo {
    ModelInfo {
        tier: Some(tier),
        ..ModelInfo::id_only(id.into())
    }
}

/// Runs {lua} in a trusted command whose agent is on {OWN}'s strong model.
/// {OWN} comes between a logged-out provider and one with {other}'s auth,
/// which both have a weak model. `notices` holds what the user was told.
fn resolve_on_own_provider(own: Vec<ModelInfo>, other: AuthState, tiers: ModelTiers, lua: &str) {
    let weak = || vec![tiered(WEAK_ID, ModelTier::Weak)];
    let providers = Arc::new(unchecked_registry(
        vec![
            (LOGGED_OUT, FakeAuth::new(AuthState::Missing), weak()),
            (OWN, FakeAuth::new(AuthState::Configured), own),
            (LOGGED_IN, FakeAuth::new(other), weak()),
        ],
        tiers,
    ));
    smol::block_on(async {
        providers.check_auth(|| {}).await;
        let fixture = Fixture::start_with_options(
            "subagent_tier",
            FixtureOptions {
                root_model: Some((providers, ModelId::new(OWN, STRONG_ID))),
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded_at("fixture setup completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        fixture
            ._host
            .load_source(
                "subagent_tier_command",
                &format!(
                    r#"
            local notices = {{}}
            makima.set_notify_handler(function(msg) notices[#notices + 1] = msg end)
            makima.api.register_command({{
                name = "/subagent_tier", description = "resolve a tier", tui_only = false,
                handler = function(_, ctx)
                    local function resolved(opts)
                        local model, err = makima.agent.resolve_model(ctx, opts)
                        return model and model.provider .. "/" .. model.id, err
                    end
                    {lua}
                end,
            }})
        "#
                ),
            )
            .unwrap();
        let result = run_command(&fixture._host.command_registry(), "/subagent_tier", 0, None)
            .recv_timeout(HANG_GUARD)
            .expect("trusted command never completed");
        assert_eq!(result, Ok(()));
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false; "own_provider_has_no_weak_model")]
#[test_case::test_case(true; "own_weak_model_is_assigned_to_strong")]
fn subagent_tier_skips_a_logged_out_provider(reassigned: bool) {
    let mut own = vec![tiered(STRONG_ID, ModelTier::Strong)];
    let tiers = ModelTiers::default();
    if reassigned {
        own.push(tiered(WEAK_ID, ModelTier::Weak));
        tiers.assign(ModelId::new(OWN, WEAK_ID), ModelTier::Strong);
    }
    resolve_on_own_provider(
        own,
        AuthState::Saved,
        tiers,
        &format!(
            r#"assert(resolved({{ tier = "weak" }}) == "{LOGGED_IN}/{WEAK_ID}", resolved({{ tier = "weak" }}))"#
        ),
    );
}

/// The user assigned weak to a model of {provider}, whose check says {state}
/// when it is {LOGGED_IN}. Only a provider known to be logged out loses it,
/// and then to the weak model of {OWN}.
#[test_case::test_case(LOGGED_IN, AuthState::Saved, LOGGED_IN, None; "logged_in")]
#[test_case::test_case(LOGGED_IN, AuthState::Failed, LOGGED_IN, None; "check_failed")]
#[test_case::test_case(LOGGED_OUT, AuthState::Saved, OWN, Some("not logged in to logged-out"); "logged_out")]
fn subagent_tier_follows_the_users_assignment(
    provider: &str,
    state: AuthState,
    expected: &str,
    notice: Option<&str>,
) {
    let tiers = ModelTiers::default();
    tiers.assign(ModelId::new(provider, WEAK_ID), ModelTier::Weak);
    let notices = notice.map_or_else(
        || "assert(#notices == 0, notices[1])".to_owned(),
        |text| {
            format!(r#"assert(#notices == 1 and notices[1]:find("{text}", 1, true), notices[1])"#)
        },
    );
    resolve_on_own_provider(
        vec![
            tiered(STRONG_ID, ModelTier::Strong),
            tiered(WEAK_ID, ModelTier::Weak),
        ],
        state,
        tiers,
        &format!(
            r#"
            local model = resolved({{ tier = "weak" }})
            assert(model == "{expected}/{WEAK_ID}", model)
            {notices}
            "#
        ),
    );
}

#[test_case::test_case("weak", MEDIUM_ID; "takes_the_next_tier_up")]
#[test_case::test_case("strong", STRONG_ID; "never_goes_above_the_parent")]
fn subagent_tier_climbs_before_it_costs_as_much_as_the_parent(tier: &str, expected: &str) {
    resolve_on_own_provider(
        vec![
            tiered(STRONG_ID, ModelTier::Strong),
            tiered(MEDIUM_ID, ModelTier::Medium),
        ],
        AuthState::Missing,
        ModelTiers::default(),
        &format!(
            r#"
            local model = resolved({{ tier = "{tier}" }})
            assert(model == "{OWN}/{expected}", model)
            assert(#notices == 0, notices[1])
            "#
        ),
    );
}

#[test]
fn subagent_tier_falls_back_to_the_parent_model() {
    resolve_on_own_provider(
        vec![tiered(STRONG_ID, ModelTier::Strong)],
        AuthState::Failed,
        ModelTiers::default(),
        &format!(
            r#"
            local own = resolved({{ tier = "weak" }})
            assert(own == "{OWN}/{STRONG_ID}", own)
            assert(#notices == 1 and notices[1]:find("Using {OWN}/{STRONG_ID}", 1, true), notices[1])
            local model, err = resolved({{ model = "unregistered/model" }})
            assert(model == nil and err:find("unregistered", 1, true), tostring(err))
            "#
        ),
    );
}

#[test]
fn trusted_spawn_inherits_configuration_committed_in_same_invocation() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_spawn_config_setup", "");
        assert_eq!(
            bounded_at("root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("root settlement", fixture.root_ticket.wait()).await;
        fixture._host.load_source("pr5_spawn_config", &format!(r#"
            makima.api.register_command({{
                name = "/pr5_spawn_config", tui_only = false,
                handler = function(_, ctx)
                    local parent = assert(ctx:agent())
                    assert(parent:set_model(ctx, {{ {fast_model}, thinking = "low", fast = true }}))
                    assert(parent:set_mode(ctx, "plan") == "plan")
                    local child = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
                    local selection = assert(child:config(ctx)).model
                    assert(selection.provider .. "/" .. selection.id == "{FAST_MODEL}")
                    assert(selection.thinking == "low" and selection.fast == true)
                    assert(assert(assert(child:send(ctx, "inherited configuration", {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
                    assert(child:close(ctx))
                end,
            }})
        "#, fast_model = support::lua_model(FAST_MODEL))).unwrap();
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_spawn_config",
            0,
            None,
        );
        let request = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "trusted child first request",
        )
        .await;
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
        assert_eq!(config.model.id.to_string(), FAST_MODEL);
        assert_eq!(config.thinking, ThinkingConfig::Effort(Effort::Low));
        assert!(config.fast);
        assert!(
            matches!(&config.mode, AgentMode::Plan(path) if path.starts_with(fixture._state_dir.path().canonicalize().unwrap())),
            "{:?}",
            config.mode
        );
        assert_eq!(config.mode_def.as_ref().unwrap().id.key(), "plan");
        assert_eq!(request.model, FAST_MODEL);
        assert_eq!(request.options.thinking, config.thinking);
        assert!(request.options.fast);
        assert!(request.tools.as_array().unwrap().is_empty());
        request
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(
            bounded_at("trusted command completion", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_context_controls_another_registered_graph_with_fresh_authority() {
    smol::block_on(async {
        let first = Fixture::start("pr5_registered_first", "");
        let second = Fixture::start("pr5_registered_second", "");
        assert_eq!(
            bounded_at("integration channel receive", first.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded_at("integration channel receive", second.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: first.manager.root().unwrap(),
                template: template.clone(),
            },
            TrustedTarget {
                target: second.manager.root().unwrap(),
                template,
            },
        ]));
        let handle = first._host.event_handle();
        handle.install_orchestration_services(services.clone());
        first._host.load_source("pr5_registered_graphs", r#"
            local other
            local other_ref
            makima.api.register_command({
                name = "/pr5_register_capture", description = "capture the second graph", tui_only = false,
                handler = function(_, ctx)
                    other = assert(ctx:agent())
                    other_ref = assert(other:ref())
                end,
            })
            makima.api.register_command({
                name = "/pr5_register_control", description = "control a registered graph from another target", tui_only = false,
                handler = function(_, ctx)
                    local current = assert(ctx:agent())
                    local resolved = assert(makima.agent.get(ctx, other_ref))
                    assert(resolved:id() == other:id())
                    assert(resolved:id() ~= current:id())
                    assert(other:set_mode(ctx, "plan") == "plan")
                    assert(other:cancel(ctx))
                    assert(assert(current:status(ctx)).status == "idle")
                end,
            })
        "#).unwrap();
        for (index, command) in ["/pr5_register_capture", "/pr5_register_control"]
            .into_iter()
            .enumerate()
        {
            services
                .selected
                .store(usize::from(index == 0), Ordering::SeqCst);
            assert_eq!(
                run_command(&first._host.command_registry(), command, 0, None)
                    .recv_timeout(HANG_GUARD)
                    .unwrap(),
                Ok(())
            );
        }
        assert_eq!(
            first
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Build
        );
        assert!(matches!(
            second
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(_)
        ));
        shutdown_manager(&first.manager).await;
        shutdown_manager(&second.manager).await;
    });
}

#[test_case::test_case(false ; "build")]
#[test_case::test_case(true ; "restricted_plan")]
fn tool_context_rejects_foreign_manager_handles_captured_by_trusted_command(restricted: bool) {
    smol::block_on(async {
        let owner = Fixture::start("pr5_foreign_owner", "");
        assert_eq!(
            bounded_at("integration channel receive", owner.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let other = Fixture::start("pr5_foreign_other", "");
        assert_eq!(
            bounded_at("integration channel receive", other.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let handle = owner._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: other.manager.root().unwrap(),
                template,
            },
        ])));
        owner._host.load_source("pr5_foreign_scope", &format!(r#"
            local foreign
            local foreign_ref
            makima.api.register_command({{
                name = "/pr5_foreign_capture", description = "capture a host-registered second runtime", tui_only = false,
                handler = function(_, ctx)
                    foreign = assert(ctx:agent())
                    foreign_ref = assert(foreign:ref())
                    assert(foreign:set_mode(ctx, "plan") == "plan")
                end,
            }})
            makima.api.register_tool({{
                name = "pr5_reject_foreign", description = "reject handles from another manager",
                schema = {{ type = "object", properties = {{}} }},
                handler = function(_, ctx)
                    local target, lookup_err = makima.agent.get(ctx, foreign_ref)
                    assert(target == nil and lookup_err == {FOREIGN_AGENT_REFERENCE:?}, lookup_err)
                    for _, operation in ipairs({{ "status", "cancel", "close" }}) do
                        local result, err = foreign[operation](foreign, ctx)
                        assert(result == nil and err == {OTHER_RUNTIME:?}, err)
                    end
                    local sent, send_err = foreign:send(ctx, "foreign must not run", {{ when = "idle" }})
                    assert(sent == nil and send_err == {OTHER_RUNTIME:?}, send_err)
                    local changed, mode_err = foreign:set_mode(ctx, "build")
                    assert(changed == nil and mode_err == {OTHER_RUNTIME:?}, mode_err)
                    local updated, model_err = foreign:set_model(ctx, {UPDATED_MODEL:?})
                    assert(updated == nil and model_err == {OTHER_RUNTIME:?}, model_err)
                    return "foreign runtime rejected"
                end,
            }})
        "#)).unwrap();
        assert_eq!(
            run_command(
                &owner._host.command_registry(),
                "/pr5_foreign_capture",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        assert!(matches!(
            other
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(_)
        ));
        let (mut context, _events, _cancel) = support::ctx_with_canned_provider();
        if restricted {
            context.mode = AgentMode::Plan("/test/foreign-plan.md".into());
        }
        let (completed_tx, completed) = flume::bounded(1);
        let root = owner.manager.root().unwrap();
        let mut config = (*root.actor().unwrap().effective_config().unwrap()).clone();
        config.mode = context.mode.clone();
        let child = owner
            .manager
            .spawn_child_trusted_with_config(
                &root,
                config,
                Default::default(),
                Vec::new(),
                None,
                |_| {
                    Ok::<_, String>(Box::new(LuaInvocationBackend {
                        registry: owner._host.registry(),
                        context,
                        tool: "pr5_reject_foreign",
                        completed: completed_tx,
                        observations: flume::unbounded().0,
                        invocation_cancel: None,
                        sibling: None,
                        setup: None,
                    }) as Box<dyn ActorBackend>)
                },
            )
            .await
            .unwrap();
        let ticket = child
            .actor()
            .unwrap()
            .submit(
                AgentInput {
                    message: "check foreign scope".into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                    resend: None,
                },
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert_eq!(
            bounded_at("integration channel receive", completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded_at("child turn settlement", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            other
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(_)
        ));
        shutdown_manager(&owner.manager).await;
        shutdown_manager(&other.manager).await;
    });
}

#[test]
fn trusted_mode_changes_preserve_registered_target_model_policy() {
    smol::block_on(async {
        let owner = Fixture::start("pr5_destination_owner", "");
        let restricted = Fixture::start_with_mode(
            "pr5_destination_restricted",
            "",
            AgentMode::Plan("/test/destination-plan.md".into()),
        );
        assert_eq!(
            bounded_at("integration channel receive", owner.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded_at(
                "integration channel receive",
                restricted.completed.recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let (build_template, _events, _cancel) = support::ctx_with_canned_provider();
        let mut restricted_template = build_template.clone();
        restricted_template.mode = AgentMode::Plan("/test/destination-plan.md".into());
        restricted_template.model_policy = Arc::new(
            makima_domain::ModelPolicy::new(&[support::default_model().id.to_string()], &[])
                .unwrap(),
        );
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: owner.manager.root().unwrap(),
                template: build_template,
            },
            TrustedTarget {
                target: restricted.manager.root().unwrap(),
                template: restricted_template,
            },
        ]));
        let handle = owner._host.event_handle();
        handle.install_orchestration_services(services.clone());
        let not_allowed = SessionOptionError::PolicyRejected(UPDATED_MODEL.into()).to_string();
        owner
            ._host
            .load_source(
                "pr5_destination_policy",
                &format!(
                    r#"
            local target
            makima.api.register_command({{
                name = "/pr5_destination_capture", tui_only = false,
                handler = function(_, ctx) target = assert(ctx:agent()) end,
            }})
            makima.api.register_command({{
                name = "/pr5_destination_attack", tui_only = false,
                handler = function(_, ctx)
                    assert(assert(ctx:agent()):id() ~= target:id())
                    assert(target:set_mode(ctx, "build") == "build")
                    local changed, model_err = target:set_model(ctx, {UPDATED_MODEL:?})
                    assert(changed == nil and model_err == {not_allowed:?}, model_err)
                    local before = assert(target:config(ctx)).model
                    local selection, selection_err = target:set_model(ctx, {{ thinking = "low" }})
                    assert(selection and selection_err == nil, selection_err)
                    assert(selection.provider == before.provider and selection.id == before.id and selection.fast == before.fast and selection.thinking == "low")
                    assert(assert(target:config(ctx)).model.thinking == selection.thinking)
                end,
            }})
        "#
                ),
            )
            .unwrap();
        for (selected, command) in [
            (1, "/pr5_destination_capture"),
            (0, "/pr5_destination_attack"),
        ] {
            services.selected.store(selected, Ordering::SeqCst);
            assert_eq!(
                run_command(&owner._host.command_registry(), command, 0, None)
                    .recv_timeout(HANG_GUARD)
                    .unwrap(),
                Ok(())
            );
        }
        let config = restricted
            .manager
            .root()
            .unwrap()
            .actor()
            .unwrap()
            .effective_config()
            .unwrap();
        assert!(matches!(config.mode, AgentMode::Build));
        assert_eq!(
            config.model.id.to_string(),
            support::default_model().id.to_string()
        );
        assert_eq!(config.thinking, ThinkingConfig::Effort(Effort::Low));
        shutdown_manager(&owner.manager).await;
        shutdown_manager(&restricted.manager).await;
    });
}

#[test]
fn focus_reads_and_keybind_targets_ignore_later_focus_changes() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_focus_pinning";
        const KEY: &str = "<C-y>";
        let focused = Fixture::start("pr5_focus_first", "");
        let pinned = Fixture::start("pr5_focus_second", "");
        for fixture in [&focused, &pinned] {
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
        let pinned_target = TrustedTarget {
            target: pinned.manager.root().unwrap(),
            template: template.clone(),
        };
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            pinned_target.clone(),
            TrustedTarget {
                target: focused.manager.root().unwrap(),
                template,
            },
        ]));
        let handle = focused._host.event_handle();
        handle.install_orchestration_services(services.clone());
        focused
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            local captured
            makima.api.register_command({{
                name = "/pr5_focus_capture", tui_only = false,
                handler = function() captured = assert(makima.ui.focused_agent()) end,
            }})
            makima.api.register_command({{
                name = "/pr5_focus_check", tui_only = false,
                handler = function(_, ctx)
                    assert(assert(makima.ui.focused_agent()):id() ~= captured:id())
                    assert(assert(makima.agent.get(ctx, captured)):id() == captured:id())
                end,
            }})
            makima.keymap.set("n", "{KEY}", function(_, ctx)
                assert(assert(ctx:agent()):set_model(ctx, {{ thinking = "low" }}))
            end)
        "#
                ),
            )
            .unwrap();
        for (selected, command) in [(0, "/pr5_focus_capture"), (1, "/pr5_focus_check")] {
            services.selected.store(selected, Ordering::SeqCst);
            assert_eq!(
                run_command(&focused._host.command_registry(), command, 0, None)
                    .recv_timeout(HANG_GUARD)
                    .unwrap(),
                Ok(())
            );
        }
        let keymap = focused._host.keymap_reader().load().entries[0].id;
        assert!(handle.run_keybind_callback(keymap, Some(pinned_target)));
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
        poll_until(HANG_GUARD, || {
            (thinking(&pinned) == ThinkingConfig::Effort(Effort::Low)).then_some(())
        })
        .await
        .expect("pinned keybind target did not update");
        assert_eq!(thinking(&focused), ThinkingConfig::Off);
        shutdown_manager(&focused.manager).await;
        shutdown_manager(&pinned.manager).await;
    });
}

#[test_case::test_case(None, false; "immutable_admission")]
#[test_case::test_case(Some(true), false; "plugin_revoked_before_claim")]
#[test_case::test_case(Some(true), true; "plugin_revoked_after_claim")]
#[test_case::test_case(Some(false), false; "invocation_cancelled_before_claim")]
#[test_case::test_case(Some(false), true; "invocation_cancelled_after_claim")]
fn tool_ctx_reads_the_admitted_model_after_the_agent_commits_a_change(
    revoke_plugin: Option<bool>,
    after_claim: bool,
) {
    smol::block_on(async {
        const TOOL: &str = "pr5_admitted_model";
        let disk = tempfile::tempdir().unwrap();
        let (entered, entries) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let committed = Arc::new(Mutex::new(None));
        let coordinator = Arc::new(Mutex::new(None));
        let path = disk.path().join("config.json");
        let baseline = json!({
            "model": support::default_model().id.to_string(),
            "thinking": "off", "fast": false, "mode": "build",
        });
        std::fs::write(&path, serde_json::to_vec(&baseline).unwrap()).unwrap();
        let reserve = gated_config_mutations(
            Arc::new(GatedConfigCheckpoint {
                path: path.clone(),
                entered,
                released,
                after_claim,
            }),
            Arc::clone(&committed),
            Arc::clone(&coordinator),
        );
        let (cancel, cancelled) = CancelToken::new();
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                config_mutations: Some(reserve),
                invocation_cancel: Some(cancelled),
                ..Default::default()
            },
            &format!(
                r#"
            local agent = assert(ctx:agent())
            local admitted = assert(ctx:model())
            assert(admitted.thinking == "off", tostring(admitted.thinking))
            local sentinel = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local changed, err = agent:set_model(ctx, {{ {fast_model}, thinking = "high", fast = true }})
            assert(changed, err)
            if {keep_authority} then
                assert(assert(agent:config(ctx)).model.thinking == "high")
                assert(assert(ctx:model()).thinking == "off")
                assert(sentinel:close(ctx))
            end
        "#,
                fast_model = support::lua_model(FAST_MODEL),
                keep_authority = revoke_plugin.is_none(),
            ),
        );
        bounded_at("admitted model checkpoint claim gate", entries.recv_async())
            .await
            .unwrap();
        assert!(fixture.root_ticket.peek_result().is_none());
        let root = fixture.manager.root().unwrap();
        let actor = root.actor().unwrap();
        let previous = root.effective_config().unwrap().unwrap();
        let installed = committed.lock().unwrap().clone().unwrap();
        let handle = coordinator.lock().unwrap().clone().unwrap();
        let previous_options = handle.read().options();
        for (id, expected) in [
            ("model", support::default_model().id.to_string().as_str()),
            ("thinking", "off"),
            ("fast", "disabled"),
        ] {
            let option = previous_options
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap();
            assert_eq!(option.current_value.as_ref(), expected);
        }
        assert_eq!(
            previous.model.id.to_string(),
            support::default_model().id.to_string()
        );
        assert_eq!(previous.thinking, ThinkingConfig::Off);
        assert!(!previous.fast);
        assert_eq!(previous.mode, AgentMode::Build);
        assert!(Arc::ptr_eq(&previous, &installed));
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap(),
            baseline,
        );
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        let unloading = if let Some(revoke_plugin) = revoke_plugin {
            if revoke_plugin {
                let child = fixture
                    .manager
                    .snapshot()
                    .into_iter()
                    .find(|node| node.parent_id.is_some())
                    .unwrap();
                let (finished, result) = flume::bounded(1);
                let host = fixture._host;
                std::thread::spawn(move || {
                    let unloaded = host.unload(TOOL);
                    finished.send((host, unloaded)).unwrap();
                });
                poll_until(HANG_GUARD, || {
                    (!fixture.manager.is_live(child.agent_id)).then_some(())
                })
                .await
                .expect("plugin revocation did not detach child authority");
                Some((result, child.agent_id))
            } else {
                cancel.cancel();
                let result = bounded_at(
                    "cancelled Lua invocation before storage release",
                    fixture.completed.recv_async(),
                )
                .await
                .unwrap();
                assert!(
                    result.is_err(),
                    "cancelled invocation unexpectedly succeeded"
                );
                None
            }
        } else {
            None
        };
        release.send(()).unwrap();
        bounded_at("durable mutation finalization", barrier.wait_predecessor())
            .await
            .unwrap();
        drop(barrier);
        let current = root.effective_config().unwrap().unwrap();
        let installed = committed.lock().unwrap().clone().unwrap();
        let options = handle.read().options();
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        if revoke_plugin.is_some() && !after_claim {
            assert!(Arc::ptr_eq(&previous, &current));
            assert!(Arc::ptr_eq(&previous, &installed));
            assert_eq!(options, previous_options);
            assert_eq!(saved, baseline);
        } else {
            assert_eq!(current.model.id.to_string(), FAST_MODEL);
            assert_eq!(current.thinking, ThinkingConfig::Effort(Effort::High));
            assert!(current.fast);
            assert_eq!(current.mode, AgentMode::Build);
            assert!(Arc::ptr_eq(&current, &installed));
            for (id, expected) in [
                ("model", FAST_MODEL),
                ("thinking", "high"),
                ("fast", "enabled"),
            ] {
                let option = options
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == id)
                    .unwrap();
                assert_eq!(option.current_value.as_ref(), expected);
            }
            assert_eq!(
                saved,
                json!({
                    "model": current.model.id.to_string(), "thinking": current.thinking.to_string(),
                    "fast": current.fast, "mode": current.mode.id().key(),
                })
            );
        }
        assert!(!path.with_extension("pending").exists());
        if revoke_plugin != Some(false) {
            let result = bounded_at("admitted model reads", fixture.completed.recv_async())
                .await
                .unwrap();
            if revoke_plugin.is_none() || after_claim {
                assert_eq!(result, Ok(()));
            } else {
                assert!(
                    result.is_err(),
                    "invalidated invocation unexpectedly succeeded"
                );
            }
        }
        if let Some((unloading, child)) = unloading {
            let (_host, result) = bounded_at("plugin unload completion", unloading.recv_async())
                .await
                .unwrap();
            result.unwrap();
            wait_for_retained_children(
                &fixture.manager,
                &[child],
                GraphLifecycle::Dormant,
                StoredAgentLifecycle::Open,
                "plugin revocation retains detached child",
            )
            .await;
        }
        bounded_at("root turn settlement", fixture.root_ticket.wait()).await;
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn turn_waits_and_focus_reads_refuse_without_a_valid_subject() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_no_focus";
        let fixture = Fixture::start(
            "pr5_self_wait",
            &format!(
                r#"
            local own = assert(assert(ctx:agent()):latest_turn(ctx))
            local waited, wait_err = own:wait(ctx)
            assert(waited == nil and wait_err == {SELF_TURN_WAIT:?}, wait_err)
            local focused, focus_err = makima.ui.focused_agent()
            assert(focused == nil and focus_err == {DELEGATED_FOCUS:?}, focus_err)
        "#
            ),
        );
        assert_eq!(
            bounded_at("self wait refusal", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        fixture
            ._host
            .event_handle()
            .install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(
                Vec::new(),
            )));
        fixture
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            makima.api.register_command({{
                name = "/pr5_no_focus", tui_only = false,
                handler = function()
                    local focused, focus_err = makima.ui.focused_agent()
                    assert(focused == nil and focus_err == {NO_FOCUSED_AGENT:?}, focus_err)
                end,
            }})
        "#
                ),
            )
            .unwrap();
        assert_eq!(
            run_command(&fixture._host.command_registry(), "/pr5_no_focus", 0, None)
                .recv_timeout(HANG_GUARD)
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_ctx_keeps_authority_after_its_pinned_target_closes() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_closed_pin";
        const KEY: &str = "<C-k>";
        let fixture = Fixture::start("pr5_closed_pin_root", "");
        assert_eq!(
            bounded_at(
                "integration channel receive",
                fixture.completed.recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let root = fixture.manager.root().unwrap();
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![TrustedTarget {
            target: root.clone(),
            template,
        }]));
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(services.clone());
        fixture
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            local outcome = "keymap did not run"
            makima.api.register_command({{
                name = "/pr5_closed_pin_spawn", tui_only = false,
                handler = function(_, ctx)
                    assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                end,
            }})
            makima.api.register_command({{
                name = "/pr5_closed_pin_check", tui_only = false,
                handler = function() assert(outcome == "ok", outcome) end,
            }})
            makima.keymap.set("n", "{KEY}", function(_, ctx)
                local ok, err = pcall(function()
                    local pinned = assert(ctx:agent())
                    assert(pinned:close(ctx))
                    local current, current_err = ctx:agent()
                    assert(current == nil and current_err ~= nil, "closed target stayed current")
                    local spawned, spawn_err = makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }})
                    assert(spawned == nil and spawn_err ~= nil, "spawned under a closed target")
                    local root = assert(makima.agent.root(ctx))
                    local listed = false
                    for _, reference in ipairs(assert(makima.agent.list(ctx))) do
                        listed = listed or reference:id() == root:id()
                    end
                    assert(listed, "root missing from list")
                end)
                outcome = ok and "ok" or tostring(err)
            end)
        "#
                ),
            )
            .unwrap();
        let run = |command: &str| {
            run_command(&fixture._host.command_registry(), command, 0, None)
                .recv_timeout(HANG_GUARD)
                .unwrap()
        };
        assert_eq!(run("/pr5_closed_pin_spawn"), Ok(()));
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .expect("spawned child");
        let child = fixture.manager.lookup(child.agent_id).unwrap();
        let pinned = TrustedTarget {
            template: services.template(&child).unwrap(),
            target: child,
        };
        let keymap = fixture._host.keymap_reader().load().entries[0].id;
        assert!(handle.run_keybind_callback(keymap, Some(pinned)));
        fixture._host.wait_for_worker_barrier_for_test();
        assert_eq!(run("/pr5_closed_pin_check"), Ok(()));
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn closed_child_callback_posts_stay_in_the_child_chat() {
    const POST: &str = "closed child callback post";
    const ACK: &str = "closed child callback posted";
    smol::block_on(async {
        let fixture = Fixture::start("post_callback_root", "");
        assert_eq!(
            bounded_at("root setup", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("root settlement", fixture.root_ticket.wait()).await;
        let (template, events, _cancel) = support::ctx_with_canned_provider();
        fixture
            ._host
            .event_handle()
            .install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
                TrustedTarget {
                    target: fixture.manager.root().unwrap(),
                    template,
                },
            ])));
        fixture._host.load_source("post_callback", &format!(r#"
            makima.api.register_command({{
                name = "/post_closed_child", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}}, show = false }}))
                    assert(child:on_close(ctx, function(event, callback_ctx)
                        local ok, err = makima.ui.post(callback_ctx, "{POST}")
                        makima.notify(ok and "{ACK}" or err)
                    end))
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        let flashes = fixture._host.ui_action_rx();
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/post_closed_child",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        let ack = bounded_at("closed callback acknowledgement", async {
            loop {
                if let UiAction::Notice { text: message, .. } = flashes.recv_async().await.unwrap()
                {
                    break message;
                }
            }
        })
        .await;
        assert_eq!(ack, ACK);
        let posts: Vec<_> = events
            .drain()
            .filter(|envelope| matches!(envelope.event, makima_agent::AgentEvent::Post(_)))
            .collect();
        assert_eq!(posts.len(), 1);
        let owner = posts[0]
            .subagent
            .as_ref()
            .expect("child-owned callback post");
        let record = fixture.manager.journal().agent(owner.agent_id).unwrap();
        assert_eq!(record.parent, Some(fixture.manager.root().unwrap().id()));
        assert_eq!(record.transcript_key, owner.parent_tool_use_id);
        assert_eq!(record.lifecycle, StoredAgentLifecycle::Closed);
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_turn_callbacks_overlap_and_revocation_cancels_deferred_children() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_event_root", "");
        assert_eq!(
            bounded_at(
                "integration channel receive",
                fixture.completed.recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let requests = fixture.requests.clone();
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_event_callbacks", r#"
            local callback_errors, callback_states = {}, {}
            local function guard(kind, handler)
                return function(event, ctx)
                    callback_states[kind] = "entered"
                    local ok, err = pcall(handler, event, ctx)
                    callback_states[kind] = ok and "completed" or "failed"
                    if not ok then callback_errors[#callback_errors + 1] = kind .. ": " .. tostring(err) end
                end
            end
            makima.api.register_command({ name = "/pr5_event_diagnostics", tui_only = false,
                handler = function() error("callback states: " .. makima.json.encode(callback_states) .. "; errors: " .. table.concat(callback_errors, "\n")) end,
            })
            local observed
            local start_subscription
            local end_subscription
            local close_subscription
            local close_probe
            local function hold(ctx, message)
                local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                assert(child:defer_close(ctx))
                assert(assert(child:send(ctx, message, { when = "idle" })):wait(ctx))
            end
            makima.api.register_command({
                name = "/pr5_event_begin", description = "subscribe and run an observed turn", tui_only = false,
                handler = function(_, ctx)
                    observed = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    close_probe = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    start_subscription = assert(observed:on_turn_start(ctx, guard("start", function(event, callback_ctx)
                        assert(event.data.agent_id == observed:id())
                        assert(event.data.origin.kind == "plugin" and event.data.origin.plugin == "pr5_event_callbacks")
                        assert(event.data.origin.plugin_generation ~= nil)
                        hold(callback_ctx, "start callback blocked")
                    end)))
                    end_subscription = assert(observed:on_turn_end(ctx, guard("end", function(event, callback_ctx)
                        assert(event.data.status == "completed" and event.data.text == "observed reply")
                        assert(event.data.origin.kind == "plugin" and event.data.origin.plugin == "pr5_event_callbacks")
                        hold(callback_ctx, "end callback blocked")
                    end)))
                    close_subscription = assert(observed:on_close(ctx, guard("close", function(event, callback_ctx)
                        assert(event.data.lifecycle == "closed")
                        assert(close_probe:defer_close(callback_ctx))
                        assert(assert(close_probe:send(callback_ctx, "close callback delivered", { when = "idle" })):wait(callback_ctx))
                    end)))
                    local turn = assert(observed:send(ctx, "observed turn", { when = "idle" }))
                    assert(assert(turn:wait(ctx)).text == "observed reply")
                end,
            })
            makima.api.register_command({
                name = "/pr5_event_revoke", description = "cancel an active subscription and close the actor", tui_only = false,
                handler = function(_, ctx)
                    assert(start_subscription:close())
                    assert(start_subscription:close())
                    assert(observed:close(ctx))
                end,
            })
        "#).unwrap();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_event_begin",
            0,
            None,
        );
        let receive = || {
            futures_lite::future::race(async { requests.recv_async().await.unwrap() }, async {
                smol::Timer::after(HANG_GUARD).await;
                let diagnostics = run_command(
                    &fixture._host.command_registry(),
                    "/pr5_event_diagnostics",
                    0,
                    None,
                )
                .recv_timeout(HANG_GUARD);
                panic!(
                    "event callback request never arrived; callbacks: {diagnostics:?}; command: {:?}",
                    command.try_recv()
                )
            })
        };
        let a: CapturedRequest = receive().await;
        let b = receive().await;
        let (observed, start) = if a.mentions("observed turn") {
            (a, b)
        } else {
            (b, a)
        };
        assert!(start.mentions("start callback blocked"));
        observed
            .reply
            .send(support::canned_reply("observed reply"))
            .unwrap();
        let end = receive().await;
        assert!(end.mentions("end callback blocked"));
        assert!(
            !start.reply.is_disconnected(),
            "end callback did not overlap suspended start callback"
        );
        assert_eq!(command.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr5_event_revoke",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        let close = receive().await;
        assert!(close.mentions("close callback delivered"));
        wait_for_gate_drop(&start, "subscription close child cancellation").await;
        let (unloaded_tx, unloaded) = flume::bounded(1);
        let manager = fixture.manager.clone();
        std::thread::spawn(move || {
            let result = fixture._host.unload("pr5_event_callbacks");
            let _ = unloaded_tx.send(result);
        });
        unloaded
            .recv_timeout(HANG_GUARD)
            .expect("plugin unload deadlocked while callback provider futures were gated")
            .unwrap();
        wait_for_gate_drop(&end, "plugin unload end callback cancellation").await;
        wait_for_gate_drop(&close, "plugin unload close callback cancellation").await;
        shutdown_manager(&manager).await;
    });
}

#[test]
fn delegated_tools_cannot_reach_trusted_entry_points() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_tool_events",
            FixtureOptions {
                plugin_source: r#"
                    local effects = 0
                    function pr5_timer_escape()
                        effects = effects + 1
                        assert(makima.api.run_command(nil, "/pr5_timer_effect"))
                    end
                    makima.api.register_command({ name = "/pr5_timer_effect", tui_only = false,
                        handler = function() effects = effects + 1 end,
                    })
                    makima.api.create_autocmd("User", { pattern = "pr5_escape", callback = function(_, callback_ctx)
                        local ran, err = makima.api.run_command(callback_ctx, "/pr5_timer_effect")
                        pr5_autocmd_escape = { ran = ran, err = err }
                    end })
                    makima.api.register_command({ name = "/pr5_timer_check", tui_only = false,
                        handler = function()
                            assert(effects == 0, "scheduled callback or command escaped")
                            assert(pr5_autocmd_escape.ran == nil and pr5_autocmd_escape.err == pr5_command_error,
                                tostring(pr5_autocmd_escape.err))
                            local id, err = makima.timer.set(3600, function() end)
                            assert(id == 0 and err == nil, "denied timer mutated the store")
                            makima.timer.del(id)
                        end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            &format!(
                "local subscription_error = {TRUSTED_SUBSCRIPTION_REQUIRED:?}\n\
                 local command_error = {TRUSTED_RUN_COMMAND_REQUIRED:?}\n\
                 local timer_error = {TRUSTED_TIMER_REQUIRED:?}\n\
                 local registration_error = {DELEGATED_REGISTRATION:?}\n\
                 local host_mutation_error = {DELEGATED_HOST_MUTATION:?}\n{}",
                r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
            local function callback(_, callback_ctx)
                assert(assert(child:send(callback_ctx, "forbidden callback", { when = "idle" })):wait(callback_ctx))
            end
            for _, kind in ipairs({ "on_turn_start", "on_turn_end", "on_idle", "on_config_change", "on_close" }) do
                local subscription, err = child[kind](child, ctx, callback)
                assert(subscription == nil and err == subscription_error, kind .. ": " .. tostring(err))
            end
            local ran, err = makima.api.run_command(ctx, "/pr5_timer_effect")
            assert(ran == nil and err == command_error)
            local function deny_timers()
                local id, timer_err = makima.timer.set(0.001, pr5_timer_escape)
                assert(id == nil and timer_err == timer_error, tostring(timer_err))
                local handle, defer_err = makima.defer_fn(pr5_timer_escape, 0)
                assert(handle == nil and defer_err == timer_error, tostring(defer_err))
            end
            deny_timers()
            local registrations = {
                register_command = function()
                    return makima.api.register_command({ name = "/pr5_escape", tui_only = false, handler = pr5_timer_escape })
                end,
                keymap_set = function() return makima.keymap.set("n", "<C-y>", pr5_timer_escape) end,
                keymap_del = function() return makima.keymap.del("n", "<C-y>") end,
                usage_on_change = function() return makima.usage.on_change(pr5_timer_escape) end,
                set_notify_handler = function() return makima.set_notify_handler(pr5_timer_escape) end,
                set_slot = function() return makima.api.set_slot("pr5.escape", pr5_timer_escape) end,
                create_autocmd = function() return makima.api.create_autocmd("User", { callback = pr5_timer_escape }) end,
                register_expander = function() return makima.api.register_expander("pr5", pr5_timer_escape) end,
            }
            for name, register in pairs(registrations) do
                local registered, register_err = register()
                assert(registered == nil and register_err == registration_error, name .. ": " .. tostring(register_err))
            end
            local assigned, assignment_err = pcall(function() makima.notify = pr5_timer_escape end)
            assert(not assigned and tostring(assignment_err):find(registration_error, 1, true), tostring(assignment_err))
            pr5_command_error = command_error
            makima.api.exec_autocmds("User", { pattern = "pr5_escape" })
            for name, mutate in pairs({
                mode_reset = function() return makima.api.mode.reset() end,
                session_set_default_thinking = function() return makima.session.set_default_thinking({ thinking = "max" }) end,
            }) do
                local changed, mutate_err = mutate()
                assert(changed == nil and mutate_err == host_mutation_error, name .. ": " .. tostring(mutate_err))
            end
            local async_err = makima.async.await(1, function(done)
                makima.async.run(deny_timers, function(err) done(err or false) end)
            end)
            assert(async_err == false, tostring(async_err))
            assert(child:set_model(ctx, { thinking = "low" }))
            assert(child:close(ctx))
        "#
            ),
        );
        assert_eq!(
            bounded_at("delegated timer denial", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("delegated turn settlement", fixture.root_ticket.wait()).await;
        fixture._host.drain_tasks_for_test();
        let check = run_command(
            &fixture._host.command_registry(),
            "/pr5_timer_check",
            0,
            None,
        );
        assert_eq!(
            bounded_at("timer effects and registration check", check.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(
            fixture.requests.is_empty(),
            "timer callback caused agent work"
        );
        assert!(fixture._host.keymap_reader().load().entries.is_empty());
        let handle = fixture._host.event_handle();
        assert_ne!(
            handle.command_generation_for_test("pr5_tool_events", "/pr5_timer_effect"),
            0
        );
        assert_eq!(
            handle.command_generation_for_test("pr5_tool_events", "/pr5_escape"),
            0
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false ; "inherited_snapshot")]
#[test_case::test_case(true ; "explicit_registry_definitions")]
fn trusted_spawn_restores_host_bindings_without_expanding_capabilities(explicit: bool) {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_audience_ceiling",
            FixtureOptions {
                audience_ceiling: true,
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded_at("root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("root settlement", fixture.root_ticket.wait()).await;
        let (mut template, _events, _cancel) = support::ctx_with_canned_provider();
        template.registry = Arc::clone(&fixture.registry);
        template.turn_bindings = Arc::new(makima_agent::tools::TurnToolBindings::default());
        let definitions = json!([
            { "name": "pr5_audience_ceiling", "description": "exact parent snapshot", "input_schema": { "type": "object", "properties": {} } },
            { "name": "pr5_audience_ceiling_sub", "description": "subagent only", "input_schema": { "type": "object", "properties": {} } },
        ]);
        let tools = makima_agent::tools::RequestTools::assembled(
            definitions.clone(),
            &template.config,
            &template.model,
        );
        template.tool_filter = Arc::clone(tools.filter());
        template.request_tools = Some(tools);
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        let selection = if explicit {
            r#"tools = {
                { name = "pr5_audience_ceiling", description = "exact parent snapshot", input_schema = { type = "object", properties = {} } },
                { name = "pr5_audience_ceiling_sub", description = "subagent only", input_schema = { type = "object", properties = {} } },
                { name = "pr5_audience_ceiling_unpublished", description = "not advertised", input_schema = { type = "object", properties = {} } },
            },"#
        } else {
            ""
        };
        fixture._host.load_source("pr5_trusted_bindings", &format!(r#"
            makima.api.register_command({{
                name = "/pr5_trusted_bindings", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{
                        inherit_provider = true, silent = true, audience = "main", {selection}
                    }}))
                    assert(assert(assert(child:send(ctx, "trusted bindings", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_trusted_bindings",
            0,
            None,
        );
        let first = fixture.request().await;
        assert_eq!(first.tools, json!([definitions[0].clone()]));
        first
            .reply
            .send(support::canned_tool_use("pr5_audience_ceiling", json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(second.mentions("ok"));
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        assert_eq!(
            bounded_at("trusted command completion", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false ; "inherited_snapshot")]
#[test_case::test_case(true ; "explicit_registry_definitions")]
fn child_audience_cannot_expand_parent_capabilities(explicit: bool) {
    smol::block_on(async {
        let tools = if explicit {
            r#"tools = {
                { name = "pr5_audience_ceiling_sub", description = "subagent-only registry tool", input_schema = { type = "object", properties = {} } },
                { name = "pr5_audience_ceiling_unpublished", description = "unadvertised registry tool", input_schema = { type = "object", properties = {} } },
            },"#
        } else {
            ""
        };
        let fixture = Fixture::start_with_options(
            "pr5_audience_ceiling",
            FixtureOptions {
                audience_ceiling: true,
                ..Default::default()
            },
            &format!(
                r#"
                local callable = assert(makima.agent.callable_tools(ctx))
                for _, tool in ipairs(callable) do
                    assert(tool.name ~= "pr5_audience_ceiling_sub")
                    assert(tool.name ~= "pr5_audience_ceiling_unpublished")
                end
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, audience = "general_sub", {tools}
                    local_tools = {{ fresh = {{
                        description = "new local tool remains available",
                        input_schema = {{ type = "object", properties = {{}} }},
                        handler = function() return "fresh local tool ran" end,
                    }} }},
                }}))
                assert(assert(assert(child:send(ctx, "audience ceiling", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                assert(child:close(ctx))
            "#
            ),
        );
        let first = fixture.request().await;
        let names = support::tool_names(&first.tools);
        assert!(names.iter().any(|name| name == "fresh"));
        assert!(!names.iter().any(|name| name == "pr5_audience_ceiling_sub"));
        assert!(
            !names
                .iter()
                .any(|name| name == "pr5_audience_ceiling_unpublished")
        );
        first
            .reply
            .send(support::canned_tool_use("fresh", json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(second.mentions("fresh local tool ran"));
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn managed_sibling_tool_call_cannot_use_another_calls_ctx() {
    const TOOL: &str = "pr5_managed_sibling";
    const FOREIGN_CONTEXT: &str = "context belongs to another invocation";
    smol::block_on(async {
        let (sibling, sibling_result) = flume::bounded(1);
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                plugin_source: "local gate, held, shared = makima.async.semaphore(1)".into(),
                sibling: Some(sibling),
                ..Default::default()
            },
            &format!(
                r#"
                if shared == nil then
                    shared = ctx
                    held = gate:acquire()
                    gate:acquire():release()
                else
                    local listed, err = makima.agent.list(shared)
                    assert(listed == nil and err == "{FOREIGN_CONTEXT}", err)
                    assert(makima.agent.list(ctx))
                    held:release()
                end
            "#
            ),
        );
        assert_eq!(
            bounded_at("sibling invocation", sibling_result.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        fixture.finish().await;
    });
}

#[test]
fn retained_tool_context_cannot_authorize_another_invocation() {
    const TOOL: &str = "pr5_origin_check";
    const PROMPT: &str = "fresh managed context";
    const REPLY: &str = "fresh reply";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                plugin_source: "local retained".into(),
                ..Default::default()
            },
            &format!(
                r#"
                if retained == nil then
                    retained = ctx
                else
                    local before = #assert(makima.agent.list(ctx))
                    local stale, stale_err = makima.agent.spawn(retained, {{ inherit_provider = true, tools = {{}} }})
                    assert(stale == nil and stale_err == {INVOCATION_EXPIRED:?}, stale_err)
                    assert(#assert(makima.agent.list(ctx)) == before)
                    local fresh = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                    local ticket = assert(fresh:send(ctx, "{PROMPT}", {{ when = "idle" }}))
                    assert(assert(ticket:wait(ctx)).text == "{REPLY}")
                    assert(fresh:close(ctx))
                end
            "#
            ),
        );
        assert_eq!(
            bounded_at("context capture", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded_at("context capture settlement", fixture.root_ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert!(fixture.requests.is_empty());
        assert_eq!(fixture.manager.snapshot().len(), 1);
        let ticket = fixture
            .manager
            .root()
            .unwrap()
            .actor()
            .unwrap()
            .submit(
                AgentInput {
                    message: PROMPT.into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                    resend: None,
                },
                None,
                TOOL.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = fixture.request().await;
        assert!(request.mentions(PROMPT));
        request.reply.send(support::canned_reply(REPLY)).unwrap();
        assert!(matches!(
            bounded_at("fresh context settlement", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        fixture.finish().await;
    });
}

#[test_case::test_case("error('reject candidate')"; "execution_failure")]
#[test_case::test_case(r#"
    makima.api.register_tool({
        name = "pr5_reload_root", description = "conflicting candidate",
        schema = { type = "object", properties = {} }, handler = function() end,
    })
"#; "publication_failure")]
fn rejected_reload_preserves_agents_and_subscriptions(candidate: &str) {
    smol::block_on(async {
        const OWNER: &str = "pr5_reload_resources";
        const BEGIN: &str = "/pr5_reload_begin";
        const EXERCISE: &str = "/pr5_reload_exercise";
        const REPLY: &str = "resources survived";
        const AGENTS_PER_BEGIN: usize = 2;
        let fixture = Fixture::start("pr5_reload_root", "");
        assert_eq!(
            bounded_at("reload root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        fixture._host.load_source(OWNER, r#"
            local child, observer, subscription, ticket, observer_ticket
            makima.api.register_command({
                name = "/pr5_reload_begin", tui_only = false,
                handler = function(_, ctx)
                    child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    observer = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    subscription = assert(child:on_turn_start(ctx, function(_, callback_ctx)
                        observer_ticket = assert(observer:send(callback_ctx, "subscription after rejected reload", { when = "idle" }))
                        assert(observer_ticket:wait(callback_ctx))
                    end))
                    ticket = assert(child:send(ctx, "work across rejected reload", { when = "idle" }))
                end,
            })
            makima.api.register_command({
                name = "/pr5_reload_exercise", tui_only = false,
                handler = function(_, ctx)
                    assert(assert(ticket:wait(ctx)).text == "resources survived")
                    assert(observer_ticket:wait(ctx))
                    local next_ticket = assert(child:send(ctx, "child after rejected reload", { when = "idle" }))
                    assert(assert(next_ticket:wait(ctx)).text == "resources survived")
                end,
            })
        "#).unwrap();
        let run = |command: &str| run_command(&fixture._host.command_registry(), command, 0, None);
        assert_eq!(run(BEGIN).recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        let first = bounded_at("persistent reload request", fixture.requests.recv_async())
            .await
            .unwrap();
        let second = bounded_at("parked callback request", fixture.requests.recv_async())
            .await
            .unwrap();
        let (active, callback_work) = if first.mentions("work across rejected reload") {
            (first, second)
        } else {
            (second, first)
        };
        let rejected = fixture
            ._host
            .queue_load_source_for_test(OWNER, candidate)
            .unwrap();
        assert!(rejected.recv_timeout(HANG_GUARD).unwrap().is_err());
        assert!(
            !callback_work.reply.is_disconnected(),
            "rejected reload cancelled callback work"
        );
        callback_work
            .reply
            .send(support::canned_reply(REPLY))
            .unwrap();
        assert!(
            !active.reply.is_disconnected(),
            "rejected reload cancelled old work"
        );
        active.reply.send(support::canned_reply(REPLY)).unwrap();
        let command = run(EXERCISE);
        let first = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "first preserved resource request",
        )
        .await;
        let second = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "second preserved resource request",
        )
        .await;
        let messages =
            [&first, &second].map(|request| serde_json::to_string(&request.messages).unwrap());
        assert!(
            messages
                .iter()
                .any(|text| text.contains("child after rejected reload"))
        );
        assert!(
            messages
                .iter()
                .any(|text| text.contains("subscription after rejected reload"))
        );
        first.reply.send(support::canned_reply(REPLY)).unwrap();
        second.reply.send(support::canned_reply(REPLY)).unwrap();
        assert_eq!(command.recv_timeout(HANG_GUARD).unwrap(), Ok(()));

        assert_eq!(run(BEGIN).recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        let replacement_work =
            bounded_at("work before accepted reload", fixture.requests.recv_async())
                .await
                .unwrap();
        let replacement_callback = bounded_at(
            "parked callback before accepted reload",
            fixture.requests.recv_async(),
        )
        .await
        .unwrap();
        let children: Vec<_> = fixture
            .manager
            .snapshot()
            .into_iter()
            .filter(|node| node.parent_id.is_some())
            .map(|node| node.agent_id)
            .collect();
        assert_eq!(children.len(), AGENTS_PER_BEGIN * 2);
        fixture
            ._host
            .queue_load_source_for_test(OWNER, "")
            .unwrap()
            .recv_timeout(HANG_GUARD)
            .unwrap()
            .unwrap();
        wait_for_gate_drop(&replacement_work, "accepted reload cancellation").await;
        wait_for_gate_drop(
            &replacement_callback,
            "accepted reload callback cancellation",
        )
        .await;
        wait_for_retained_children(
            &fixture.manager,
            &children,
            GraphLifecycle::Dormant,
            StoredAgentLifecycle::Open,
            "accepted reload retains detached owned agents",
        )
        .await;
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn reload_settles_running_child_once_before_wake() {
    const OWNER: &str = "reload_running_child";
    const START: &str = "/reload_running_child_start";
    const WAKE: &str = "/reload_running_child_wake";
    const NEXT_PROMPT: &str = "fresh turn after reload";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "reload_running_child_root",
            FixtureOptions {
                real_orchestration: true,
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded_at("root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        fixture._host.load_source(OWNER, r#"
            makima.api.register_command({
                name = "/reload_running_child_start", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    assert(child:send(ctx, "running before reload", { when = "idle" }))
                end,
            })
        "#).unwrap();
        let run = |command: &str| {
            run_command(
                &fixture._host.command_registry(),
                command,
                0,
                Some(fixture.root_target.clone()),
            )
        };
        assert_eq!(run(START).recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        let active_request = fixture.request().await;
        let child_id = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let child = fixture.manager.lookup(child_id).unwrap();
        let ticket = fixture
            .manager
            .latest_retained_turn_ticket(&child)
            .unwrap()
            .unwrap();
        let turn = ticket.turn_id();
        assert!(ticket.peek().is_none());
        fixture._host.queue_load_source_for_test(OWNER, &format!(r#"
            makima.api.register_command({{
                name = "{WAKE}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.get(ctx, "{child_id}"))
                    assert(child:send(ctx, "{NEXT_PROMPT}", {{ when = "idle", after_turn = "{turn}" }}))
                end,
            }})
        "#)).unwrap().recv_timeout(HANG_GUARD).unwrap().unwrap();
        wait_for_gate_drop(&active_request, "reload cancellation").await;
        let result = bounded_at("retained child ticket", ticket.wait_result()).await;
        assert!(matches!(
            result.outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::Shutdown,
                ..
            }
        ));
        wait_for_retained_children(
            &fixture.manager,
            &[child_id],
            GraphLifecycle::Dormant,
            StoredAgentLifecycle::Open,
            "reload detach",
        )
        .await;
        assert_eq!(
            child.turn_ticket(turn).unwrap().peek_result(),
            Some(result.clone())
        );

        let command = run(WAKE);
        let fresh = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "fresh request after wake",
        )
        .await;
        assert_eq!(
            fresh.messages.last().and_then(Message::first_text_content),
            Some(NEXT_PROMPT)
        );
        fresh
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(command.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        let next = child.actor().unwrap().latest_ticket().unwrap();
        assert_ne!(next.turn_id(), turn);
        assert!(matches!(
            bounded_at("fresh turn settlement", next.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(child.turn_ticket(turn).unwrap().peek_result(), Some(result));
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn saturated_event_callbacks_can_dispatch_a_child_lua_tool() {
    smol::block_on(async {
        const CALLBACKS: usize = makima_lua::test_support::MAX_INFLIGHT_TOOLS;
        const TOOL: &str = "pr5_saturation_child_tool";
        let fixture = Fixture::start("pr5_saturation_root", "");
        assert_eq!(
            bounded_at("saturation root completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let requests = fixture.requests.clone();
        let (mut template, _events, _cancel) = support::ctx_with_canned_provider();
        let effective = fixture
            .manager
            .root()
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        template.provider = Arc::clone(&effective.settings.provider);
        template.model = Arc::new(effective.settings.model.clone());
        template.mode = effective.mode.clone();
        template.mode_def = effective.mode_def.clone().map(Arc::new);
        let handle = fixture._host.event_handle();
        fixture._host.load_source("pr5_saturation", &format!(r#"
            local subscriptions = {{}}
            local observed, worker, checkpoint, worker_turn
            local entered = 0
            local errors = {{}}
            local tool_entered = 0
            makima.api.register_command({{
                name = "/pr5_saturation_diagnostic", tui_only = false,
                handler = function()
                    error("entered=" .. entered .. " tool_entered=" .. tool_entered .. " errors=" .. table.concat(errors, " | "))
                end,
            }})
            makima.api.register_tool({{
                name = "{TOOL}", description = "saturation child tool", audiences = {{ "main", "general_sub" }},
                schema = {{ type = "object", properties = {{}} }},
                handler = function() tool_entered = tool_entered + 1; return "child tool reached" end,
            }})
            makima.api.register_command({{
                name = "/pr5_saturation_begin", tui_only = false,
                handler = function(_, ctx)
                    observed = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                    worker = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, audience = "general_sub",
                        tools = {{{{ name = "{TOOL}", description = "saturation child tool",
                            input_schema = {{ type = "object", properties = {{}} }} }}}} }}))
                    checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                    worker_turn = assert(worker:send(ctx, "worker callback", {{ when = "idle" }}))
                    for i = 1, {CALLBACKS} do
                        subscriptions[i] = assert(observed:on_turn_start(ctx, function(_, callback_ctx)
                            local ok, err = pcall(function()
                                entered = entered + 1
                                if entered == {CALLBACKS} then
                                    assert(assert(checkpoint:send(callback_ctx, "all callbacks entered", {{ when = "idle" }})):wait(callback_ctx))
                                end
                                assert(worker_turn:wait(callback_ctx))
                            end)
                            if not ok then errors[#errors + 1] = tostring(err) end
                        end))
                    end
                    assert(assert(observed:send(ctx, "observed callback trigger", {{ when = "idle" }})):wait(ctx))
                end,
            }})
            makima.api.register_command({{
                name = "/pr5_saturation_close", tui_only = false,
                handler = function(_, ctx)
                    for _, subscription in ipairs(subscriptions) do assert(subscription:close()) end
                    assert(observed:close(ctx))
                    assert(worker:close(ctx))
                    assert(checkpoint:close(ctx))
                end,
            }})
        "#)).unwrap();
        template.registry = Arc::clone(&fixture.registry);
        assert!(
            template.registry.get(TOOL).is_some(),
            "saturation tool must be in parent registry"
        );
        let request_tools = makima_agent::tools::RequestTools::assembled(
            json!([
                { "name": "pr5_saturation_root", "description": "saturation driver", "input_schema": { "type": "object", "properties": {} } },
                { "name": TOOL, "description": "saturation child tool", "input_schema": { "type": "object", "properties": {} } },
            ]),
            &template.config,
            &template.model,
        );
        template.mode_def = Some(Arc::new(template.modes.current(&template.mode)));
        template.tool_filter = Arc::clone(request_tools.filter());
        template.request_tools = Some(request_tools);
        template.turn_bindings = Arc::new(makima_agent::tools::TurnToolBindings::capture(
            &template.registry,
            &template.local_tools,
            template.mcp.as_ref(),
        ));
        let callable = makima_agent::agent::tool_dispatch::callable(&template);
        assert!(
            callable.iter().any(|tool| tool.name == TOOL),
            "parent saturation capability missing: callable={:?}, audience={:?}, filter={}, mode={:?}, binding={}, registered_audience={:?}",
            callable.iter().map(|tool| &tool.name).collect::<Vec<_>>(),
            template.audience,
            template.tool_filter.matches(TOOL),
            template.mode_def,
            template.turn_bindings.get(TOOL).is_some(),
            template
                .registry
                .get(TOOL)
                .map(|entry| entry.tool.audience())
        );
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![TrustedTarget {
            target: fixture.manager.root().unwrap(),
            template,
        }]));
        handle.install_orchestration_services(services.clone());
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_saturation_begin",
            0,
            None,
        );
        let received = Mutex::new(Vec::<String>::new());
        let receive = || {
            futures_lite::future::race(
                async {
                    let request = requests.recv_async().await.unwrap();
                    received.lock().unwrap().push(format!(
                        "model={} tools={} messages={}",
                        request.model,
                        request.tools,
                        serde_json::to_string(&request.messages).unwrap()
                    ));
                    request
                },
                async {
                    smol::Timer::after(HANG_GUARD).await;
                    let diagnostic = run_command(
                        &fixture._host.command_registry(),
                        "/pr5_saturation_diagnostic",
                        0,
                        None,
                    )
                    .recv_timeout(HANG_GUARD);
                    panic!(
                        "saturated callback timeout: command={:?}, diagnostic={diagnostic:?}, received={:?}",
                        command.try_recv(),
                        received.lock().unwrap()
                    )
                },
            )
        };
        let mut observed = None;
        let mut worker = None;
        let mut checkpoint = None;
        for _ in 0..3 {
            let request = receive().await;
            let messages = serde_json::to_string(&request.messages).unwrap();
            if messages.contains("all callbacks entered") {
                checkpoint = Some(request);
            } else if messages.contains("observed callback trigger") {
                observed = Some(request);
            } else {
                assert!(
                    messages.contains("worker callback"),
                    "unclassified saturation request: {messages}"
                );
                assert!(
                    request
                        .tools
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|definition| definition["name"] == TOOL),
                    "worker missing saturation tool: {}",
                    request.tools
                );
                assert!(
                    worker.is_none(),
                    "duplicate worker initial request: {messages}"
                );
                worker = Some(request);
            }
        }
        // Reloading an unrelated plugin must not wait on these callbacks or block their child tool.
        let release = fixture._host.pause_worker_for_test();
        let reloaded = fixture
            ._host
            .queue_load_source_for_test("pr5_unrelated_reload", "")
            .unwrap();
        worker
            .unwrap()
            .reply
            .send(support::canned_tool_use(TOOL, json!({})))
            .unwrap();
        release.send(()).unwrap();
        reloaded
            .recv_timeout(HANG_GUARD)
            .expect("unrelated plugin reload waited on callback child tool")
            .unwrap();
        let after_tool = receive().await;
        let history = serde_json::to_string(&after_tool.messages).unwrap();
        let capabilities = services.targets.lock().unwrap().iter().map(|target| {
            let ctx = &target.template;
            format!("id={} audience={:?} filter={} mode_tools={:?} binding={} registry_audience={:?} effective={:?}", target.target.id(), ctx.audience, ctx.tool_filter.matches(TOOL), ctx.mode_def.as_ref().map(|mode| &mode.tools), ctx.turn_bindings.get(TOOL).is_some(), ctx.registry.get(TOOL).map(|entry| entry.tool.audience()), target.target.effective_config().ok().flatten().map(|config| config.mode_def.clone()))
        }).collect::<Vec<_>>();
        assert!(
            history.contains("child tool reached"),
            "worker tool history: {history}; capabilities={capabilities:?}"
        );
        assert_eq!(command.try_recv(), Err(flume::TryRecvError::Empty));
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr5_saturation_close",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        drop(after_tool);
        drop(checkpoint);
        drop(observed);
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn inherited_local_capture_belongs_to_executing_grandchild() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr6_nested_capture",
            FixtureOptions {
                nested_capture: true,
                ..Default::default()
            },
            r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true,
                tools = { { name = "pr6_spawn_grandchild", description = "spawn grandchild", input_schema = { type = "object" } } },
                local_tools = { inherited_capture = {
                    description = "capture answer", input_schema = { type = "object" },
                    capture_input = true,
                    handler = function() return "captured" end,
                } },
            }))
            local result = assert(assert(child:send(ctx, "spawn grandchild", { when = "idle" })):wait(ctx))
            assert(result.captured == nil and #result.output == 0, "grandchild capture leaked into parent")
            assert(child:close(ctx))
        "#,
        );
        fixture
            .request()
            .await
            .reply
            .send(support::canned_tool_use("pr6_spawn_grandchild", json!({})))
            .unwrap();
        let grandchild = fixture.request().await;
        assert!(support::tool_names(&grandchild.tools).contains(&"inherited_capture".to_owned()));
        grandchild
            .reply
            .send(support::canned_tool_use(
                "inherited_capture",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("grandchild complete"))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_tool_use(
                "inherited_capture",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("grandchild second turn complete"))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("parent complete"))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn managed_task_spawn_survives_origin_invocation_completion() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr6_persistent_spawn",
            FixtureOptions {
                bundled_tasks: true,
                ..Default::default()
            },
            r#"
            local text, err = makima.agent.call_tool(ctx, "task_spawn", {
                description = "persistent child", prompt = "wait forever", subagent_type = "general",
            })
            assert(text ~= nil and err == nil, err)
        "#,
        );
        let gate = bounded_at("persistent child request", fixture.requests.recv_async())
            .await
            .unwrap();
        assert!(gate.system.contains(BUNDLED_TASK_INSTRUCTIONS));
        assert_eq!(
            bounded_at("spawn caller completion", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(!gate.reply.is_disconnected());
        assert_eq!(fixture.manager.list().len(), 2);
        gate.reply
            .send(support::canned_reply("persistent complete"))
            .unwrap();
        shutdown_manager(&fixture.manager).await;
    });
}

/// The context an agent spawns its own agents from outlives the call that
/// spawned it.
#[test]
fn an_agent_spawns_its_own_after_the_call_that_spawned_it_ended() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "spawn_and_end",
            FixtureOptions {
                bundled_tasks: true,
                ..Default::default()
            },
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true,
                tools = { { name = "task_spawn", description = "spawn", input_schema = { type = "object" } } },
            }))
            assert(child:send(ctx, "go on", { when = "join" }))
        "#,
        );
        let request = || async {
            bounded_at("agent request", fixture.requests.recv_async())
                .await
                .unwrap()
        };
        let child = request().await;
        let ended = bounded_at("spawning turn", fixture.root_ticket.wait()).await;
        assert!(matches!(ended, TurnOutcome::Completed { .. }));

        let input = json!({ "description": "scout", "prompt": "look", "subagent_type": "general" });
        child
            .reply
            .send(support::canned_tool_use("task_spawn", input))
            .unwrap();
        // The next requests are those of the child, told what it spawned, and
        // of its own child.
        for _ in 0..2 {
            let next = request().await;
            next.reply.send(support::canned_reply("done")).unwrap();
        }
        let root = fixture.manager.root().unwrap().id();
        let nodes = fixture.manager.snapshot();
        let nested = nodes
            .iter()
            .filter(|node| node.parent_id.is_some_and(|parent| parent != root));
        assert_eq!(nested.count(), 1, "the child has an agent of its own");
        shutdown_manager(&fixture.manager).await;
    });
}

/// Replacing a plugin in place drops the pre-tool-call hooks it installed
/// from the dispatch index at once, as unloading it does, so no call goes
/// through the hook path of a plugin generation that is gone.
#[test]
fn plugin_replacement_drops_its_agent_hooks() {
    const PLUGIN: &str = "pr_hook_replacement";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            PLUGIN,
            FixtureOptions {
                plugin_source: r#"
                    makima.api.register_command({
                        name = "/pr_hook", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.spawn(ctx, {
                                inherit_provider = true, silent = true, tools = {},
                            }))
                            assert(child:set_pre_tool_call_hook(ctx, function() end))
                        end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_hook", 0, None);
        command_result(&fixture, &command).await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let hook = fixture.registry.pre_tool_call_hook().unwrap();
        assert!(hook.hooks(child));
        fixture._host.load_source(PLUGIN, "").unwrap();
        assert!(!hook.hooks(child));
        shutdown_manager(&fixture.manager).await;
    });
}

const DELEGATED_FOCUS: &str = AgentApiError::DelegatedFocus.message();

const DELEGATED_HOST_MUTATION: &str = AgentApiError::DelegatedHostMutation.message();

const DELEGATED_REGISTRATION: &str = AgentApiError::DelegatedRegistration.message();

const FOREIGN_AGENT_REFERENCE: &str = AgentApiError::ForeignAgentReference.message();

const INVOCATION_EXPIRED: &str = AgentApiError::InvocationExpired.message();

const NO_FOCUSED_AGENT: &str = AgentApiError::NoFocusedAgent.message();

const NOT_DESCENDANT_OF_CALLER: &str = AgentApiError::NotDescendantOfCaller.message();

const ORCHESTRATION_CONTEXT_EXPIRED: &str = AgentApiError::OrchestrationContextExpired.message();

const OTHER_RUNTIME: &str = AgentApiError::OtherRuntime.message();

const RESTRICTED_MODE_CHANGE: &str = AgentApiError::RestrictedModeChange.message();

const SELF_TURN_WAIT: &str = AgentApiError::SelfTurnWait.message();

const TRUSTED_RUN_COMMAND_REQUIRED: &str = AgentApiError::TrustedRunCommandRequired.message();

const TRUSTED_SUBSCRIPTION_REQUIRED: &str = AgentApiError::TrustedSubscriptionRequired.message();

const TRUSTED_TIMER_REQUIRED: &str = AgentApiError::TrustedTimerRequired.message();
