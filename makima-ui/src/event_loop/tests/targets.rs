use super::*;
use crate::BUNDLE;
use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::model_id;
use makima_lua::{CompleteParams, Loopback};
use makima_providers::test_util::offline_models;
use makima_providers::{ModelSelectionPatch, ModelSettingsPatch, PreparedProvider};
use test_case::test_case;

enum ForwardedEffect {
    Compact,
    Workflow,
    Directory,
    Model,
    OpenPicker,
    Turn,
    PickerConfirmation,
}

#[test_case(ForwardedEffect::Compact; "compact")]
#[test_case(ForwardedEffect::Workflow; "workflow")]
#[test_case(ForwardedEffect::Directory; "directory")]
#[test_case(ForwardedEffect::Model; "model")]
#[test_case(ForwardedEffect::OpenPicker; "open_picker")]
#[test_case(ForwardedEffect::Turn; "turn")]
#[test_case(ForwardedEffect::PickerConfirmation; "picker_confirmation")]
fn queued_command_rejects_reactivated_target(effect: ForwardedEffect) {
    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let original = manager.actor(root).unwrap();
        let config = (*original.effective_config().unwrap()).clone();
        let pinned = PinnedCommandTarget::pin(TrustedTarget {
            target: manager.lookup(root).unwrap(),
            template: event_loop.sessions[0]
                .handles
                .orchestration_template
                .clone(),
        })
        .unwrap();
        if matches!(effect, ForwardedEffect::PickerConfirmation) {
            event_loop.sessions[0]
                .app
                .open_agent_model_picker(pinned.incarnation())
                .unwrap();
        }
        let act = match effect {
            ForwardedEffect::Turn => ProbeFor::Turn(makima_commands::AgentTurn {
                content: OBSERVATION.into(),
                prompt: None,
            }),
            _ => ProbeFor::Host(HostRequest::Builtin(match effect {
                ForwardedEffect::Compact => BuiltinOperation::Compact(None),
                ForwardedEffect::Workflow => BuiltinOperation::ToggleWorkflow,
                ForwardedEffect::Directory => BuiltinOperation::ChangeDirectory {
                    path: config.context.cwd().to_path_buf(),
                },
                ForwardedEffect::Model | ForwardedEffect::PickerConfirmation => {
                    BuiltinOperation::SelectModel(ModelSelectionPatch {
                        settings: ModelSettingsPatch {
                            fast: Some(!config.fast),
                            ..Default::default()
                        },
                        ..Default::default()
                    })
                }
                ForwardedEffect::OpenPicker => BuiltinOperation::OpenModelPicker,
                ForwardedEffect::Turn => unreachable!(),
            })),
        };
        let probe = (!matches!(effect, ForwardedEffect::PickerConfirmation)).then(|| {
            let probe = probe(event_loop, act);
            start_command(event_loop, 0, PROBE_COMMAND);
            probe.entered();
            probe
        });
        manager.detach_incarnation(&pinned.incarnation()).unwrap();
        let (_start, wait) = flume::bounded(1);
        let replacement = smol::block_on(manager.ensure_resident_with(root, |_| async move {
            Ok(ResidentAgent {
                backend: Box::new(ForwardedCommandBackend),
                config,
                shared_messages: None,
                start: Some(wait),
                initialize: None,
            })
        }))
        .unwrap()
        .actor()
        .unwrap();
        assert_ne!(original.identity(), replacement.identity());
        assert!(pinned.validate().is_err());
        let before = replacement.config_snapshot().unwrap();
        let history = replacement.committed_history();
        if matches!(effect, ForwardedEffect::PickerConfirmation) {
            let actions = event_loop.sessions[0]
                .app
                .update(crate::app::Msg::Key(crate::components::key(KeyCode::Enter)));
            assert!(matches!(
                actions.as_slice(),
                [Action::SelectPinnedModel { .. }]
            ));
            event_loop.dispatch(0, actions);
            loop {
                let event = event_loop
                    .internal_rx
                    .recv_timeout(SESSION_OP_TIMEOUT)
                    .unwrap();
                if let InternalEvent::SessionOp { result, .. } = &event {
                    assert!(result.is_err());
                    event_loop.handle_internal(event);
                    break;
                }
                event_loop.handle_internal(event);
            }
        }
        if let Some(probe) = probe {
            probe.release();
            assert!(command_outcome(event_loop, 0).is_err());
            if !matches!(effect, ForwardedEffect::Turn) {
                assert_eq!(
                    probe.response.recv().unwrap(),
                    Err(CommandError::StaleTarget)
                );
            }
            assert!(!event_loop.sessions[0].app.model_picker.is_open());
        }
        let snapshot = replacement.snapshot();
        assert!(snapshot.active_turn.is_none());
        assert_eq!(snapshot.queued, 0);
        assert!(replacement.pending_queue().is_empty());
        assert_eq!(
            replacement.config_snapshot().unwrap().generation,
            before.generation
        );
        assert!(Arc::ptr_eq(&replacement.committed_history(), &history));
    });
}

#[test_case(false; "bare_model")]
#[test_case(true; "explicit_model")]
fn initial_cli_model_prompt_syncs_admission_before_submission(explicit_model: bool) {
    const MODEL: &str = "anthropic/claude-sonnet-4-6";

    with_event_loop(|event_loop| {
        set_preparer(
            &event_loop.ctx,
            sync_preparer(|model| {
                Ok(PreparedProvider {
                    model,
                    provider: Arc::new(StubProvider),
                })
            }),
        );
        let initial_prompt = if explicit_model {
            format!("/model {MODEL}")
        } else {
            "/model".into()
        };

        event_loop.start(Some(initial_prompt));

        assert_eq!(
            command_outcome(event_loop, 0),
            Ok(CommandOutcome::Completed)
        );
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        if explicit_model {
            assert_eq!(
                manager
                    .actor(root)
                    .unwrap()
                    .effective_config()
                    .unwrap()
                    .model
                    .id,
                model_id(MODEL)
            );
        } else {
            let app = &event_loop.sessions[0].app;
            assert!(app.model_picker.is_open());
            assert_eq!(app.model_picker_target.as_ref().unwrap().agent_id, root);
        }
    });
}

fn pinned(event_loop: &EventLoop<'_>, target: makima_agent::AgentRef) -> PinnedCommandTarget {
    let template = event_loop.ctx.orchestration.template(&target).unwrap();
    PinnedCommandTarget::pin(TrustedTarget { target, template }).unwrap()
}

#[test_case(true; "closed_task_selected_before_dispatch")]
#[test_case(false; "pinned_task_closed_before_handler")]
fn lua_command_runs_without_authority_for_closed_task(closed_before_dispatch: bool) {
    const SPAWNED: &str = "task spawned";
    const OBSERVED: &str = "ordinary handler executed without authority";
    const TASK_NAME: &str = "command regression task";

    with_event_loop(|event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let registry = command_runtime.registry.clone();
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.ctx.orchestration.clone());
        host.load_source(
            "closed_task_command",
            &format!(
                r#"
                    makima.api.register_command({{
                        name = "/spawn-command-task", tui_only = false,
                        handler = function(_, ctx)
                            assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, silent = true,
                            }}))
                            makima.notify("{SPAWNED}")
                        end,
                    }})
                    makima.api.register_command({{
                        name = "/ordinary-command", tui_only = false,
                        handler = function(_, ctx)
                            assert(ctx == nil)
                            local ok, child = pcall(makima.agent.spawn, ctx, {{
                                inherit_provider = true, silent = true,
                            }})
                            assert(not ok or child == nil)
                            makima.notify("{OBSERVED}")
                        end,
                    }})
                    "#
            ),
        )
        .unwrap();
        let actions = host.ui_action_rx();
        event_loop.sync_orchestration();
        smol::block_on(registry.dispatch_input(
            event_loop.sessions[0].commands.target_for_test(),
            "/spawn-command-task".into(),
        ));
        assert!(matches!(
            actions.recv_timeout(HANG_GUARD).unwrap(),
            UiAction::Notice { text, .. } if text == SPAWNED
        ));
        let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
        let child_id = manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id == Some(root_id))
            .unwrap()
            .agent_id;
        let app = &mut event_loop.sessions[0].app;
        let mut chat = crate::chat::Chat::new(
            TASK_NAME.into(),
            app.ui_config.clone(),
            app.lua_event_handle.clone(),
            Arc::clone(&app.theme_provider),
        );
        chat.agent_id = Some(child_id);
        chat.mark_finished(crate::components::DisplayRole::Assistant, "done");
        app.chats.push(chat);
        app.active_chat = 1;
        assert_eq!(app.selected_agent_id(), Some(child_id));
        if closed_before_dispatch {
            manager.close_subtree(child_id).unwrap();
        }
        event_loop.sync_orchestration();
        let target = event_loop.sessions[0].commands.target_for_test();
        let admission: Arc<dyn std::any::Any + Send + Sync> = match live_agent(event_loop, 0) {
            Some(agent) => Arc::new(pinned(event_loop, agent)),
            None => Arc::new(()),
        };
        let queued =
            registry.dispatch_input_with_admission(target, "/ordinary-command".into(), admission);
        if !closed_before_dispatch {
            manager.close_subtree(child_id).unwrap();
        }
        assert!(manager.lookup(child_id).unwrap().validate_live().is_err());
        assert!(matches!(
            smol::block_on(queued),
            makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Completed)
        ));
        assert!(matches!(
            actions.recv_timeout(HANG_GUARD).unwrap(),
            UiAction::Notice { text, .. } if text == OBSERVED
        ));
        assert!(manager.lookup(root_id).unwrap().validate_live().is_ok());
        smol::block_on(futures_lite::future::race(
            async {
                while !manager.runner_finished(child_id).unwrap() {
                    smol::future::yield_now().await;
                }
            },
            async {
                smol::Timer::after(RUNTIME_SHUTDOWN_TIMEOUT).await;
                panic!("closed child runner did not finish");
            },
        ));
        let child = manager.node(child_id).unwrap();
        assert_eq!(child.graph_lifecycle, makima_agent::GraphLifecycle::Closed);
        assert_eq!(
            child.residency,
            makima_agent::manager::AgentResidency::Dormant
        );
        assert!(child.actor.is_none());
        assert!(manager.actor(child_id).is_err());
        assert!(manager.lookup(root_id).unwrap().validate_live().is_ok());
    });
}

/// A plugin that hangs while it loads holds a reload up for a minute.
#[test]
fn a_quit_goes_before_a_reload() {
    with_event_loop(|event_loop| {
        event_loop
            .sessions
            .push(test_runtime(model_named("other-model")));
        for (reloads, quits) in [(0, 1), (1, 0)] {
            event_loop.sessions[reloads].app.exit_request = ExitRequest::Reload;
            assert_eq!(event_loop.leaving(), Some(reloads));
            event_loop.sessions[quits].app.exit_request = ExitRequest::Success;
            assert_eq!(event_loop.leaving(), Some(quits));
            for tab in &mut event_loop.sessions {
                tab.app.exit_request = ExitRequest::None;
            }
        }
    });
}

#[test_case(false ; "working_directory")]
#[test_case(true ; "fast_support")]
fn delayed_agent_context_request_keeps_admitted_target(fast_support: bool) {
    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let expected = manager.actor(root).unwrap().effective_config().unwrap();
        let request = if fast_support {
            makima_commands::HostContextRequest::FastModeSupported
        } else {
            makima_commands::HostContextRequest::WorkingDirectory
        };
        let probe = probe(event_loop, ProbeFor::Host(HostRequest::Context(request)));
        start_command(event_loop, 0, PROBE_COMMAND);
        probe.entered();
        let other = test_runtime(model_named("other-model"));
        event_loop.sessions.push(other);
        event_loop.set_focused(1);
        probe.release();
        command_outcome(event_loop, 0).unwrap();
        let response = probe.response.recv().unwrap().unwrap();
        match response {
            HostResponse::Context(makima_commands::HostContextResponse::WorkingDirectory(path)) => {
                assert!(!fast_support);
                assert_eq!(path, expected.context.cwd());
            }
            HostResponse::Context(makima_commands::HostContextResponse::FastModeSupported(
                supported,
            )) => {
                assert!(fast_support);
                assert_eq!(
                    supported,
                    expected.model.supports_fast() || expected.model.fast_pending()
                );
            }
            _ => panic!("unexpected agent context response"),
        }
    });
}

#[test_case(false; "fast")]
#[test_case(true; "workflow")]
fn delayed_agent_toggle_keeps_admitted_target(workflow: bool) {
    with_event_loop(|event_loop| {
        if !workflow {
            let mut model = model_named("fast-model");
            model.fast_support = Some(FastSupport::Supported);
            let replacement = runtime_on(event_loop, model);
            let old = std::mem::replace(&mut event_loop.sessions[0], replacement);
            release_runtime(old);
        }
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let original = actor.effective_config().unwrap();
        let operation = if workflow {
            BuiltinOperation::ToggleWorkflow
        } else {
            BuiltinOperation::ToggleFast
        };
        let probe = probe(event_loop, ProbeFor::Host(HostRequest::Builtin(operation)));
        start_command(event_loop, 0, PROBE_COMMAND);
        probe.entered();
        event_loop
            .sessions
            .push(test_runtime(model_named("other-model")));
        let (other_manager, other_root) = event_loop.sessions[1].handles.manager_and_root();
        let other = other_manager.actor(other_root).unwrap();
        let other_original = other.effective_config().unwrap();
        let commits = actor.subscribe_config_commits();
        event_loop.set_focused(1);
        probe.release();
        assert_eq!(
            command_outcome(event_loop, 0),
            Ok(CommandOutcome::Completed)
        );
        let commit = commits.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
        if workflow {
            assert_eq!(commit.config.workflow, !original.workflow);
            assert_eq!(commit.config.fast, original.fast);
        } else {
            assert_eq!(commit.config.fast, !original.fast);
            assert_eq!(commit.config.workflow, original.workflow);
        }
        assert!(Arc::ptr_eq(
            &other_original,
            &other.effective_config().unwrap()
        ));
    });
}

/// Which file, and whether the agent still runs, is for the worker to say:
/// see `worker_path`. The loop only has to find the tab.
#[test]
fn an_editor_for_a_closed_session_is_refused() {
    with_event_loop(|event_loop| {
        let (reply_tx, response) = flume::bounded(1);
        event_loop.render_in(
            event_loop.focused,
            UiAction::EditCopy {
                session_id: Some(MakimaId::generate()),
                path: PathBuf::from("plan.md"),
                copy: None,
                reply_tx,
            },
        );
        assert_eq!(response.recv().unwrap(), -1);
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.notices(), [Notice::error(CLOSED_TARGET_ERR)]);
    });
}

#[test]
fn focused_operations_reject_foreign_and_closed_targets() {
    with_event_loop(|event_loop| {
        let foreign = test_runtime(model_named("other-model"));
        let foreign_root = foreign.handles.manager_and_root().1;
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let client = event_loop.sessions[0].handles.events.clone();
        let refuses = |agent| {
            let change = client.configure(agent, None, ConfigureChange::ToggleWorkflow);
            assert!(smol::block_on(change).is_err());
            let approval = client.approve_plan(agent, false, Default::default(), false, false);
            loop {
                if let Some(SessionNews::Approval(news)) = smol::block_on(client.next()) {
                    assert_eq!(news.approval, approval);
                    assert!(news.result.is_err());
                    return;
                }
            }
        };
        refuses(foreign_root);
        manager.actor(root).unwrap().close();
        refuses(root);
        release_runtime(foreign);
    });
}

#[test]
fn session_prompt_rejects_empty_input_without_admission() {
    let mut runtime = test_runtime(model_named("test-model"));
    assert_eq!(
        runtime.submit_text("  ".into()).err().as_deref(),
        Some(EMPTY_PROMPT_ERR)
    );
    assert!(runtime.handles.queue.is_empty());
    release_runtime(runtime);
}

#[test]
fn model_spec_requests_follow_the_pinned_target_policy() {
    const ALLOWED: &str = "anthropic/claude-opus-4-6";
    const EXCLUDED: &str = "openai/gpt-5";
    let providers = Arc::new(offline_models(&[ALLOWED, EXCLUDED]));
    with_event_loop_providers(providers, |event_loop| {
        limit_models(
            event_loop,
            0,
            Arc::new(ModelPolicy::new(&[], &[EXCLUDED.into()]).unwrap()),
        );
        event_loop.sync_orchestration();
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let target = manager.lookup(root).unwrap();
        let request = HostRequest::Context(makima_commands::HostContextRequest::Models);
        let probe = probe(event_loop, ProbeFor::Host(request));
        probe.release();
        run_command(event_loop, 0, PROBE_COMMAND).unwrap();
        let Ok(HostResponse::Context(makima_commands::HostContextResponse::Models {
            listed, ..
        })) = probe.response.recv().unwrap()
        else {
            panic!("models request failed");
        };
        assert_eq!(&*listed, [model_id(ALLOWED)]);
        let complete = |event_loop: &EventLoop<'_>, idx: usize| {
            let events = &event_loop.sessions[idx].handles.events;
            let updates = events.complete(CompleteParams {
                session_id: String::new(),
                completion: 1,
                question: 1,
                agent: Some(event_loop.sessions[idx].handles.manager_and_root().1),
                name: "/model".into(),
                arguments: String::new(),
                argument: String::new(),
                index: 0,
                range: 0..0,
                mode: String::new(),
            });
            loop {
                match events.poll_completion(&updates) {
                    Ok(update) if update.finished => {
                        break update
                            .items
                            .into_iter()
                            .map(|item| item.insertion)
                            .collect::<Vec<_>>();
                    }
                    Ok(_) | Err(flume::TryRecvError::Empty) => std::thread::yield_now(),
                    Err(flume::TryRecvError::Disconnected) => {
                        panic!("expected model completions")
                    }
                }
            }
        };
        let items = complete(event_loop, 0);
        assert!(items.iter().any(|spec| spec == ALLOWED));
        assert!(!items.iter().any(|spec| spec == EXCLUDED));
        let config = target.actor().unwrap().effective_config().unwrap();
        assert_eq!(
            items.iter().any(|spec| spec == "thinking=high"),
            config.model.supports_thinking() == Some(true)
        );
        assert_eq!(
            items.iter().any(|spec| spec == "fast=true"),
            config.model.supports_fast()
        );
        let current = |model: &str| {
            let mut selection = config.model_selection();
            selection.model = model_id(model);
            selection
        };
        let picker = &mut event_loop.sessions[0].app.model_picker;
        picker.set_recents(vec![model_id(EXCLUDED)]);
        picker.open(
            current(EXCLUDED),
            ModelCapabilities::NONE,
            &ModelSelectionPatch::default(),
        );
        assert_eq!(picker.highlighted_model(), Some(&model_id(EXCLUDED)));
        assert!(matches!(
            picker.handle_key(crate::components::key(KeyCode::Enter)),
            crate::components::model_picker::ModelPickerAction::Select(selection)
                if selection == ModelSelectionPatch::default()
        ));

        picker.open(
            current(ALLOWED),
            ModelCapabilities::NONE,
            &ModelSelectionPatch::default(),
        );
        limit_models(
            event_loop,
            0,
            Arc::new(ModelPolicy::new(&[], &[ALLOWED.into()]).unwrap()),
        );
        event_loop.sync_orchestration();
        assert_eq!(
            event_loop.sessions[0].app.model_picker.highlighted_model(),
            Some(&model_id(ALLOWED))
        );
        assert!(matches!(
            event_loop.sessions[0].app.model_picker.handle_key(crate::components::key(KeyCode::Enter)),
            crate::components::model_picker::ModelPickerAction::Select(selection)
                if selection == ModelSelectionPatch::default()
        ));

        let second = runtime_on(event_loop, model_named("other-model"));
        let policy = Arc::new(ModelPolicy::new(&[], &[EXCLUDED.into()]).unwrap());
        event_loop
            .ctx
            .host()
            .set_model_policy_for_test(second.id(), policy);
        event_loop.sessions.push(second);
        event_loop.set_focused(1);
        event_loop.sync_orchestration();
        let original_items = complete(event_loop, 0);
        assert!(!original_items.iter().any(|spec| spec == ALLOWED));
        assert!(original_items.iter().any(|spec| spec == EXCLUDED));
        let focused_items = complete(event_loop, 1);
        assert!(focused_items.iter().any(|spec| spec == ALLOWED));
        assert!(!focused_items.iter().any(|spec| spec == EXCLUDED));
    });
}

struct ReplyProvider;

impl Provider for ReplyProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_providers::AgentError>,
    > {
        Box::pin(async {
            Ok(makima_providers::StreamResponse {
                message: Message {
                    role: makima_providers::Role::Assistant,
                    content: vec![makima_providers::ContentBlock::Text {
                        text: "child reply".into(),
                    }],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }
}

/// Both children run a turn; the durable one, started after the temporary
/// one settled, gets its chat through the same event stream, so the
/// temporary child had its chance to create one.
#[test]
fn temporary_child_creates_no_chat() {
    with_event_loop_runtime(
        |harness| {
            let session = harness.session();
            harness
                .ctx
                .as_mut()
                .unwrap()
                .spawn_runtime_with_provider(
                    session,
                    Some(PreparedProvider {
                        model: crate::components::test_model(),
                        provider: Arc::new(ReplyProvider),
                    }),
                )
                .unwrap()
        },
        |event_loop| {
            let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
            let host = makima_lua::PluginHost::with_command_registry(
                BUNDLE,
                Arc::clone(makima_agent::tools::ToolRegistry::global()),
                command_runtime.registry.clone(),
                false,
                makima_lua::ui_sink::HostUi::Frontend,
            )
            .unwrap();
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            host.load_source(
                "temporary_child_chat",
                r#"
                makima.api.register_command({
                    name = "/spawn-temporary-child", tui_only = false,
                    handler = function(_, ctx)
                        local temporary = assert(makima.agent.spawn(ctx, {
                            inherit_provider = true, tools = {}, temporary = true,
                        }))
                        assert(assert(temporary:send(ctx, "run", { when = "idle" })):wait(ctx))
                        local shown = assert(makima.agent.spawn(ctx, {
                            inherit_provider = true, tools = {}, show = false,
                        }))
                        assert(shown:send(ctx, "run", { when = "idle" }))
                        makima.notify(temporary:id() .. " " .. shown:id())
                    end,
                })
                "#,
            )
            .unwrap();
            event_loop.sync_orchestration();
            let chats = event_loop.sessions[0].app.chats.len();
            smol::block_on(command_runtime.registry.dispatch_input(
                event_loop.sessions[0].commands.target_for_test(),
                "/spawn-temporary-child".into(),
            ));
            let UiAction::Notice { text: ids, .. } = host
                .ui_action_rx()
                .recv_timeout(SESSION_OP_TIMEOUT)
                .unwrap()
            else {
                panic!("expected the spawned ids");
            };
            let (temporary, shown) = ids.split_once(' ').unwrap();
            let (temporary, shown) = (
                temporary.parse::<AgentId>().unwrap(),
                shown.parse::<AgentId>().unwrap(),
            );
            pump_until(event_loop, |event_loop| {
                event_loop.sessions[0]
                    .app
                    .agent_chat_index
                    .contains_key(&shown)
            });
            let app = &event_loop.sessions[0].app;
            assert!(!app.agent_chat_index.contains_key(&temporary));
            assert_eq!(app.chats.len(), chats + 1);
        },
    );
}

#[test]
fn tasks_selection_routes_keyboard_submission_through_child_actor() {
    const SPAWNED: &str = "tasks child spawned";
    const CHILD_NAME: &str = "tasks child";
    const INPUT: &str = "continue selected child work";

    with_event_loop(|event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.ctx.orchestration.clone());
        host.load_source(
                "tasks_child_input",
                &format!(
                    r#"
                    makima.api.register_command({{
                        name = "/spawn-tasks-child", tui_only = false,
                        handler = function(_, ctx)
                            assert(makima.agent.spawn(ctx, {{ inherit_provider = true, show = false }}))
                            makima.notify("{SPAWNED}")
                        end,
                    }})
                    "#
                ),
            )
            .unwrap();
        event_loop.sync_orchestration();
        smol::block_on(command_runtime.registry.dispatch_input(
            event_loop.sessions[0].commands.target_for_test(),
            "/spawn-tasks-child".into(),
        ));
        assert!(matches!(
            host.ui_action_rx().recv_timeout(SESSION_OP_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == SPAWNED
        ));
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let child = manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id == Some(root))
            .unwrap()
            .agent_id;
        let root_actor = manager.actor(root).unwrap();
        let child_actor = manager.actor(child).unwrap();
        pump_until(event_loop, |_| {
            root_actor.prepare_idle().is_ok() && child_actor.prepare_idle().is_ok()
        });
        let _root_guard = root_actor.prepare_idle().unwrap();
        let child_guard = child_actor.prepare_idle().unwrap();
        let app = &mut event_loop.sessions[0].app;
        let mut chat = crate::chat::Chat::new(
            CHILD_NAME.into(),
            app.ui_config.clone(),
            app.lua_event_handle.clone(),
            Arc::clone(&app.theme_provider),
        );
        chat.agent_id = Some(child);
        app.agent_chat_index.insert(child, app.chats.len());
        app.chats.push(chat);

        event_loop.handle_input(Event::Key(
            crate::components::keybindings::key::TASKS.to_key_event(),
        ));
        event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Down)));
        event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
        assert_eq!(event_loop.sessions[0].app.selected_agent_id(), Some(child));
        for character in INPUT.chars() {
            event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Char(character))));
        }
        event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
        let pending = child_actor.pending_submissions();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].text, INPUT);
        assert!(root_actor.pending_submissions().is_empty());
        assert!(
            event_loop.sessions[0]
                .app
                .queue
                .root_text_messages()
                .is_empty()
        );

        drop(child_guard);
        let deadline = Instant::now() + SESSION_OP_TIMEOUT;
        loop {
            let news = smol::block_on(bounded_session_op(
                async {
                    event_loop.sessions[0]
                        .handles
                        .events
                        .next()
                        .await
                        .ok_or_else(|| {
                            "session event stream closed before consuming child input".to_owned()
                        })
                },
                deadline.saturating_duration_since(Instant::now()),
            ))
            .expect("child input must reach the session event stream");
            let SessionNews::Agent(envelope) = news else {
                panic!("nobody asked anything");
            };
            let consumed = matches!(
                &envelope.event,
                AgentEvent::QueueItemConsumed { text, .. } if text == INPUT
            );
            if consumed {
                assert_eq!(envelope.subagent.as_ref().unwrap().agent_id, child);
            }
            event_loop.handle_agent(0, envelope);
            if consumed {
                break;
            }
        }
        let app = &event_loop.sessions[0].app;
        let child_chat = app
            .chats
            .iter()
            .find(|chat| chat.agent_id == Some(child))
            .unwrap();
        assert_eq!(child_chat.last_message_text(), INPUT);
        assert_ne!(app.chats[0].last_message_text(), INPUT);
        assert_eq!(app.selected_agent_id(), Some(child));
        assert!(root_actor.pending_submissions().is_empty());
        assert!(app.queue.root_text_messages().is_empty());
    });
}

#[test_case(false, false, false ; "direct_action")]
#[test_case(true, false, false ; "slash_command")]
#[test_case(false, true, false ; "direct_closed_target")]
#[test_case(true, true, false ; "slash_closed_target")]
#[test_case(false, false, true ; "direct_closed_before_open")]
#[test_case(true, false, true ; "slash_closed_before_handle")]
fn model_picker_keeps_admitted_child_through_confirmation(
    slash_command: bool,
    close_child: bool,
    close_before_open: bool,
) {
    const CHILD_MODEL: &str = "anthropic/child-model";
    const NEXT_MODEL: &str = "anthropic/claude-sonnet-4-6";
    const CHILD_CHAT: &str = "picker child";
    const SPAWNED: &str = "picker child spawned";
    let open_picker = |event_loop: &mut EventLoop<'_>| {
        if slash_command {
            start_command(event_loop, 0, "/model");
            let command = next_command_event(event_loop, 0);
            if close_before_open {
                let target = live_agent(event_loop, 0).unwrap();
                target.close_subtree().unwrap();
                event_loop.sync_orchestration();
            }
            event_loop.sessions[0].app.active_chat = 0;
            event_loop.sync_orchestration();
            event_loop.handle_command(0, command);
            let outcome = command_outcome(event_loop, 0);
            if close_before_open {
                assert_eq!(outcome, Err(CommandError::StaleTarget.to_string()));
            } else {
                assert_eq!(outcome, Ok(CommandOutcome::Completed));
            }
        } else {
            if close_before_open {
                let target = live_agent(event_loop, 0).unwrap();
                target.manager().actor(target.id()).unwrap().close();
                event_loop.sync_orchestration();
                assert!(event_loop.sessions[0].app.selected_activation().is_none());
            }
            event_loop.sessions[0]
                .app
                .run_builtin(BuiltinAction::ModelPicker);
        }
    };
    let root_model = crate::components::test_model().id.to_string();
    let providers = Arc::new(offline_models(&[&root_model, CHILD_MODEL, NEXT_MODEL]));
    with_event_loop_providers(providers, |event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        set_preparer(
            &event_loop.ctx,
            sync_preparer(|model| {
                Ok(PreparedProvider {
                    model,
                    provider: Arc::new(StubProvider),
                })
            }),
        );
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.ctx.orchestration.clone());
        host.load_source(
                "model_picker_child",
                &format!(
                    r#"
                    makima.api.register_command({{
                        name = "/spawn-picker-child", tui_only = false,
                        handler = function(_, ctx)
                            assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
                            makima.notify("{SPAWNED}")
                        end,
                    }})
                    "#
                ),
            )
            .unwrap();
        event_loop.sync_orchestration();
        smol::block_on(command_runtime.registry.dispatch_input(
            event_loop.sessions[0].commands.target_for_test(),
            "/spawn-picker-child".into(),
        ));
        assert!(matches!(
            host.ui_action_rx().recv_timeout(SESSION_OP_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == SPAWNED
        ));
        limit_models(
            event_loop,
            0,
            Arc::new(ModelPolicy::new(&[], &[NEXT_MODEL.into()]).unwrap()),
        );
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let child = manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id == Some(root))
            .unwrap()
            .agent_id;
        let actor = manager.actor(child).unwrap();
        smol::block_on(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                    model: Some(PreparedProvider {
                        provider: Arc::new(StubProvider),
                        model: model_named("child-model"),
                    }),
                    ..Default::default()
                }))),
        )
        .unwrap();
        select_child_chat(event_loop, child, CHILD_CHAT);
        let root_model = event_loop.sessions[0].app.root_config().model.id.clone();
        assert_ne!(root_model, model_id(CHILD_MODEL));
        event_loop.sync_orchestration();
        open_picker(event_loop);
        if close_before_open {
            assert!(!event_loop.sessions[0].app.model_picker.is_open());
            assert!(event_loop.sessions[0].app.model_picker_target.is_none());
            event_loop.sessions[0].app.active_chat = 0;
            event_loop.sync_orchestration();
            let actions = event_loop.sessions[0]
                .app
                .update(crate::app::Msg::Key(crate::components::key(KeyCode::Enter)));
            assert!(!actions.iter().any(|action| matches!(
                action,
                Action::ChangeModel(_)
                    | Action::SelectPinnedModel { .. }
                    | Action::SelectModel { .. }
            )));
            assert_eq!(
                manager
                    .actor(root)
                    .unwrap()
                    .effective_config()
                    .unwrap()
                    .model
                    .id,
                root_model
            );
            return;
        }
        event_loop.sessions[0].app.active_chat = 1;
        event_loop.sync_orchestration();
        event_loop.sessions[0].app.active_chat = 0;
        event_loop.sync_orchestration();
        let _ = event_loop.sessions[0].app.poll_models();
        let app = &mut event_loop.sessions[0].app;
        let actions = app.update(crate::app::Msg::Key(crate::components::key(KeyCode::Enter)));
        assert!(
            matches!(actions.as_slice(), [Action::SelectPinnedModel { target, selection }]
                if target.agent_id == child && selection.is_empty())
        );
        assert_eq!(app.root_config().model.id, root_model);
        assert_eq!(
            actor.effective_config().unwrap().model.id,
            model_id(CHILD_MODEL)
        );

        app.active_chat = 1;
        event_loop.sync_orchestration();
        open_picker(event_loop);
        event_loop.sessions[0].app.active_chat = 0;
        event_loop.sync_orchestration();
        let _ = event_loop.sessions[0].app.poll_models();
        if close_child {
            actor.close();
        }
        let app = &mut event_loop.sessions[0].app;
        app.update(crate::app::Msg::Paste(
            NEXT_MODEL.split_once('/').unwrap().1.into(),
        ));
        let actions = app.update(crate::app::Msg::Key(crate::components::key(KeyCode::Enter)));
        assert!(
            matches!(actions.as_slice(), [Action::SelectPinnedModel { target, selection }]
                if target.agent_id == child && selection.model_id() == Some(model_id(NEXT_MODEL))
                    && !selection.has_option_overrides())
        );
        event_loop.dispatch(0, actions);
        let completion = event_loop
            .internal_rx
            .recv_timeout(SESSION_OP_TIMEOUT)
            .unwrap();
        assert!(
            matches!(&completion, InternalEvent::SessionOp { result, .. } if result.is_err() == close_child),
            "{:?}",
            match &completion {
                InternalEvent::SessionOp { result, .. } => Some(result),
                _ => None,
            },
        );
        event_loop.handle_internal(completion);
        assert_eq!(
            manager
                .actor(root)
                .unwrap()
                .effective_config()
                .unwrap()
                .model
                .id,
            root_model
        );
        if !close_child {
            assert_eq!(
                actor.effective_config().unwrap().model.id,
                model_id(NEXT_MODEL)
            );
        }
    });
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn keymap_run_command_addresses_its_pinned_target_after_focus_moves(wire: bool) {
    const PINNED_THINKING: &str = "high";
    const CHILD_CHAT: &str = "keymap pin child";
    const SPAWNED: &str = "keymap pin child spawned";
    const INNER_DONE: &str = "keymap pin command finished";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const ACTION_TIMEOUT: Duration = Duration::from_secs(30);

    with_event_loop(|event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let registry = command_runtime.registry.clone();
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        let loopback = wire.then(|| Loopback::spawn(&host).unwrap());
        let port = loopback
            .as_ref()
            .map_or_else(|| host.event_handle().into(), Loopback::port);
        open_on(event_loop, 0, &port);
        host.load_source(
                "keymap_pin_command",
                &format!(
                    r#"
                    makima.api.register_command({{
                        name = "/spawn-keymap-child", tui_only = false,
                        handler = function(_, ctx)
                            assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
                            makima.notify("{SPAWNED}")
                        end,
                    }})
                    makima.api.register_command({{
                        name = "/keymap-inner", tui_only = false,
                        handler = function(_, ctx)
                            local target = assert(ctx:agent())
                            assert(target:set_model(ctx, {{ thinking = "{PINNED_THINKING}" }}))
                            makima.notify("{INNER_DONE}")
                        end,
                    }})
                    makima.keymap.set("n", "<C-y>", function(_, ctx)
                        assert(makima.api.run_command(ctx, "/keymap-inner"))
                    end)
                    "#
                ),
            )
            .unwrap();
        let actions = loopback
            .as_ref()
            .map_or_else(|| host.ui_action_rx(), Loopback::actions);
        event_loop.sync_orchestration();
        let command_target = event_loop.sessions[0].commands.target_for_test().clone();
        smol::block_on(registry.dispatch_input(&command_target, "/spawn-keymap-child".into()));
        assert!(matches!(
            actions.recv_timeout(ACTION_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == SPAWNED
        ));
        let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
        let child_id = manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id == Some(root_id))
            .unwrap()
            .agent_id;
        let thinking = |id| {
            manager
                .actor(id)
                .unwrap()
                .effective_config()
                .unwrap()
                .thinking
        };
        let pinned_thinking = DomainThinkingConfig::Effort(Effort::High);
        let root_thinking = thinking(root_id);
        assert_ne!(root_thinking, pinned_thinking);
        assert_ne!(thinking(child_id), pinned_thinking);

        select_child_chat(event_loop, child_id, CHILD_CHAT);
        let keymap = host.keymap_reader().load().entries[0].id;
        event_loop.run_keybind(0, keymap);
        event_loop.sessions[0].app.active_chat = 0;
        event_loop.sync_orchestration();
        assert!(matches!(
            actions.recv_timeout(ACTION_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == INNER_DONE
        ));
        assert_eq!(thinking(child_id), pinned_thinking);
        assert_eq!(thinking(root_id), root_thinking);
    });
}

#[test]
fn nested_lua_command_acts_on_target_pinned_before_selection_changes() {
    const PINNED_THINKING: &str = "high";
    const CHILD_CHAT: &str = "nested pin child";
    const SPAWNED: &str = "nested pin child spawned";
    const INNER_DONE: &str = "nested pin inner command finished";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const ACTION_TIMEOUT: Duration = Duration::from_secs(30);

    with_event_loop(|event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let registry = command_runtime.registry.clone();
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.ctx.orchestration.clone());
        host.load_source(
                "nested_pin_command",
                &format!(
                    r#"
                    makima.api.register_command({{
                        name = "/spawn-pin-child", tui_only = false,
                        handler = function(_, ctx)
                            assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
                            makima.notify("{SPAWNED}")
                        end,
                    }})
                    makima.api.register_command({{
                        name = "/pin-outer", tui_only = false,
                        handler = function(_, ctx)
                            assert(makima.fn.winsaveview())
                            assert(makima.api.run_command(ctx, "/pin-inner"))
                        end,
                    }})
                    makima.api.register_command({{
                        name = "/pin-inner", tui_only = false,
                        handler = function(_, ctx)
                            local target = assert(ctx:agent())
                            assert(target:set_model(ctx, {{ thinking = "{PINNED_THINKING}" }}))
                            makima.notify("{INNER_DONE}")
                        end,
                    }})
                    "#
                ),
            )
            .unwrap();
        let actions = host.ui_action_rx();
        event_loop.sync_orchestration();
        let command_target = event_loop.sessions[0].commands.target_for_test().clone();
        smol::block_on(registry.dispatch_input(&command_target, "/spawn-pin-child".into()));
        assert!(matches!(
            actions.recv_timeout(ACTION_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == SPAWNED
        ));
        let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
        let child_id = manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id == Some(root_id))
            .unwrap()
            .agent_id;
        let thinking = |id| {
            manager
                .actor(id)
                .unwrap()
                .effective_config()
                .unwrap()
                .thinking
        };
        let pinned_thinking = DomainThinkingConfig::Effort(Effort::High);
        let child_thinking = thinking(child_id);
        assert_ne!(thinking(root_id), pinned_thinking);
        assert_ne!(child_thinking, pinned_thinking);

        let outer = smol::spawn(registry.dispatch_input(&command_target, "/pin-outer".into()));
        let UiAction::WinSaveView { reply_tx } = actions.recv_timeout(ACTION_TIMEOUT).unwrap()
        else {
            panic!("outer command did not reach its gate");
        };
        let app = &mut event_loop.sessions[0].app;
        let mut chat = crate::chat::Chat::new(
            CHILD_CHAT.into(),
            app.ui_config.clone(),
            app.lua_event_handle.clone(),
            Arc::clone(&app.theme_provider),
        );
        chat.agent_id = Some(child_id);
        app.chats.push(chat);
        app.active_chat = 1;
        assert_eq!(app.selected_agent_id(), Some(child_id));
        event_loop.sync_orchestration();
        reply_tx
            .send(makima_lua::WinView {
                scroll_top: 0,
                line_count: 0,
                height: 0,
                auto_scroll: false,
            })
            .unwrap();
        assert!(matches!(
            actions.recv_timeout(ACTION_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == INNER_DONE
        ));
        smol::block_on(outer);
        assert_eq!(thinking(root_id), pinned_thinking);
        assert_eq!(thinking(child_id), child_thinking);
    });
}

#[test]
fn queued_command_admission_keeps_agent_after_ui_selection_changes() {
    struct Probe(Arc<Mutex<Option<makima_agent::AgentId>>>);
    impl makima_commands::CommandBehavior for Probe {
        fn execute(
            &self,
            invocation: makima_commands::CommandInvocation,
        ) -> makima_commands::CommandFuture<Result<makima_commands::CommandOutcome, CommandError>>
        {
            *self.0.lock().unwrap() = Some(
                invocation
                    .admission_context::<PinnedCommandTarget>()
                    .unwrap()
                    .target
                    .id(),
            );
            Box::pin(async { Ok(makima_commands::CommandOutcome::Completed) })
        }
    }
    let harness = RuntimeHarness::new();
    let first = harness.runtime(harness.session());
    let second = harness.runtime(harness.session());
    let command_runtime = &harness.ctx().command_runtime;
    let (first_manager, first_id) = first.handles.manager_and_root();
    let seen = Arc::new(Mutex::new(None));
    let producer = command_runtime
        .registry
        .create_producer(makima_commands::ProducerPrecedence::Application);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/admission-race"),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::raw(false),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("Admission race probe"),
                    argument_hint: None,
                },
                required_capabilities: makima_commands::TargetCapabilities::NONE,
            },
            behavior: Arc::new(Probe(seen.clone())),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    harness.ctx().orchestration.register_root(
        TrustedTarget {
            target: first_manager.lookup(first_id).unwrap(),
            template: first.handles.orchestration_template.clone(),
        },
        None,
    );
    let mut first = first;
    let target = first.app.selected_activation();
    let events = first.handles.events.clone();
    let target = target.map(|target| target.agent_id);
    first
        .app
        .run_command(target, "/admission-race".into(), Vec::new());
    first.app.active_chat = 1;
    assert_eq!(first.app.selected_activation(), None);
    while first.app.next_ran().is_none() {
        assert!(
            events
                .try_next()
                .is_none_or(|news| !matches!(news, SessionNews::Ask(_)))
        );
        first.app.hear_lines();
        thread::yield_now();
    }
    assert_eq!(*seen.lock().unwrap(), Some(first_id));
    release_runtime(first);
    release_runtime(second);
}

/// Nobody can see or stop what a closed session left running.
#[test]
fn background_commands_end_with_their_session() {
    const COMMANDS: usize = 2;
    const COMMAND: &str = "/watch";

    struct Watch {
        started: flume::Sender<()>,
        running: flume::Sender<()>,
    }

    impl makima_commands::CommandBehavior for Watch {
        fn execute(
            &self,
            invocation: makima_commands::CommandInvocation,
        ) -> makima_commands::CommandFuture<Result<makima_commands::CommandOutcome, CommandError>>
        {
            let (started, running) = (self.started.clone(), self.running.clone());
            let command = makima_commands::BackgroundCommand {
                name: invocation.canonical_name,
                arguments: invocation.arguments,
                reply: Box::pin(async move {
                    let _running = running;
                    started.send(()).unwrap();
                    pending().await
                }),
            };
            Box::pin(async { Ok(makima_commands::CommandOutcome::Background(command)) })
        }
    }

    let (started, starts) = flume::unbounded();
    let (running, ends) = flume::unbounded::<()>();
    with_event_loop(|event_loop| {
        let producer = event_loop
            .ctx
            .command_runtime
            .registry
            .create_producer(makima_commands::ProducerPrecedence::Application);
        producer
            .replace(vec![makima_commands::Registration {
                spec: makima_commands::CommandSpec {
                    name: Arc::from(COMMAND),
                    aliases: Arc::from([]),
                    arguments: makima_commands::CommandArguments::raw(false),
                    docs: makima_commands::CommandDocs {
                        summary: Arc::from(COMMAND),
                        argument_hint: None,
                    },
                    required_capabilities: makima_commands::TargetCapabilities::NONE,
                },
                behavior: Arc::new(Watch { started, running }),
                argument_completions: Vec::new(),
            }])
            .unwrap();
        for _ in 0..COMMANDS {
            assert_eq!(
                run_command(event_loop, 0, COMMAND),
                Ok(CommandOutcome::Completed)
            );
            starts.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
        }
    });
    assert_eq!(
        ends.recv_timeout(SESSION_OP_TIMEOUT),
        Err(flume::RecvTimeoutError::Disconnected)
    );
}
