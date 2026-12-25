use super::*;
use crate::BUNDLE;
use crate::event_loop::commands::target_models;
use crate::model_id;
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
                .open_pinned_model_picker(pinned.clone())
                .unwrap();
        }
        let target = event_loop.sessions[0].app.command_target.id();
        let (reply, response) = flume::bounded(1);
        let event = match effect {
            ForwardedEffect::Turn => CommandEvent::Outcome {
                target,
                outcome: makima_commands::CommandOutcome::AgentTurn(makima_commands::AgentTurn {
                    content: OBSERVATION.into(),
                    prompt: None,
                }),
                admission: Some(Box::new(pinned.clone())),
            },
            _ => CommandEvent::Host {
                target,
                request: makima_commands::HostRequest::Builtin(match effect {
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
                }),
                admission: Some(Box::new(pinned.clone())),
                reply,
            },
        };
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
        } else {
            event_loop.handle_command(event);
            if !matches!(effect, ForwardedEffect::Turn) {
                assert!(matches!(
                    response.recv_timeout(SESSION_OP_TIMEOUT).unwrap(),
                    Err(CommandError::StaleTarget)
                ));
                assert!(!event_loop.sessions[0].app.model_picker.is_open());
            }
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
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let app = &mut event_loop.sessions[0].app;
        app.command_runtime = Arc::clone(&command_runtime);
        app.command_target = command_runtime.bind_target();
        let target = app.command_target.clone();
        assert!(command_runtime.target_agent(&target).is_none());
        assert!(event_loop.orchestration_revisions.is_empty());
        event_loop.ctx.prepare_provider = sync_preparer(|model| {
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        });
        let initial_prompt = if explicit_model {
            format!("/model {MODEL}")
        } else {
            "/model".into()
        };

        event_loop.start(Some(initial_prompt));

        let command = command_runtime
            .recv_timeout_for_test(RUNTIME_SHUTDOWN_TIMEOUT)
            .unwrap();
        let CommandEvent::Host {
            target: captured_target,
            admission: Some(admission),
            ..
        } = &command
        else {
            panic!("initial model prompt must capture admission before dispatch");
        };
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        assert_eq!(*captured_target, target.id());
        assert_eq!(admission.target.id(), root);
        assert!(
            admission
                .target
                .same_manager(&manager.lookup(root).unwrap())
        );
        event_loop.handle_command(command);
        assert!(matches!(
            command_runtime
                .recv_timeout_for_test(RUNTIME_SHUTDOWN_TIMEOUT)
                .unwrap(),
            CommandEvent::Outcome {
                outcome: makima_commands::CommandOutcome::Completed,
                ..
            }
        ));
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
            assert_eq!(app.model_picker_target.as_ref().unwrap().target.id(), root);
        }
    });
}

#[test_case(true; "closed_task_selected_before_dispatch")]
#[test_case(false; "pinned_task_closed_before_handler")]
fn lua_command_runs_without_authority_for_closed_task(closed_before_dispatch: bool) {
    const SPAWNED: &str = "task spawned";
    const OBSERVED: &str = "ordinary handler executed without authority";
    const TASK_NAME: &str = "command regression task";

    with_event_loop(|event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        event_loop.sessions[0].app.command_target = command_runtime.bind_target();
        event_loop.sessions[0].app.command_runtime = Arc::clone(&command_runtime);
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
            .install_orchestration_services(event_loop.orchestration.clone());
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
            &event_loop.sessions[0].app.command_target,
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
        let queued = registry.dispatch_input(
            &event_loop.sessions[0].app.command_target,
            "/ordinary-command".into(),
        );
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

#[test_case(false ; "working_directory")]
#[test_case(true ; "fast_support")]
fn delayed_agent_context_request_keeps_admitted_target(fast_support: bool) {
    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let target = manager.lookup(root).unwrap();
        let expected = manager.actor(root).unwrap().effective_config().unwrap();
        let template = event_loop.sessions[0]
            .handles
            .orchestration_template
            .clone();
        let other = test_runtime(model_named("other-model"));
        event_loop.sessions.push(other);
        event_loop.set_focused(1);
        let (reply, response) = flume::bounded(1);
        event_loop.handle_command(CommandEvent::Host {
            target: event_loop.sessions[0].app.command_target.id(),
            request: makima_commands::HostRequest::Context(if fast_support {
                makima_commands::HostContextRequest::FastModeSupported
            } else {
                makima_commands::HostContextRequest::WorkingDirectory
            }),
            admission: Some(Box::new(
                PinnedCommandTarget::pin(TrustedTarget { target, template }).unwrap(),
            )),
            reply,
        });
        let response = response.recv().unwrap().unwrap();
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
            let replacement = test_runtime(model);
            let old = std::mem::replace(&mut event_loop.sessions[0], replacement);
            release_runtime(old);
        }
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let original = actor.effective_config().unwrap();
        let target = manager.lookup(root).unwrap();
        let template = event_loop.sessions[0]
            .handles
            .orchestration_template
            .clone();
        event_loop
            .sessions
            .push(test_runtime(model_named("other-model")));
        let (other_manager, other_root) = event_loop.sessions[1].handles.manager_and_root();
        let other = other_manager.actor(other_root).unwrap();
        let other_original = other.effective_config().unwrap();
        let commits = actor.subscribe_config_commits();
        event_loop.set_focused(1);
        let (reply, response) = flume::bounded(1);
        event_loop.handle_command(CommandEvent::Host {
            target: event_loop.sessions[0].app.command_target.id(),
            request: makima_commands::HostRequest::Builtin(if workflow {
                BuiltinOperation::ToggleWorkflow
            } else {
                BuiltinOperation::ToggleFast
            }),
            admission: Some(Box::new(
                PinnedCommandTarget::pin(TrustedTarget { target, template }).unwrap(),
            )),
            reply,
        });
        assert!(matches!(
            response.recv().unwrap().unwrap(),
            HostResponse::Completed
        ));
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

#[test]
fn editor_path_keeps_pinned_runtime_and_rejects_closed_target() {
    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let target = manager.lookup(root).unwrap();
        let cwd = manager
            .actor(root)
            .unwrap()
            .effective_config()
            .unwrap()
            .context
            .cwd()
            .to_path_buf();
        event_loop
            .sessions
            .push(test_runtime(model_named("other-model")));
        event_loop.set_focused(1);
        let (index, path) = event_loop
            .pinned_editor_path(&target, Path::new("plan.md"))
            .unwrap();
        assert_eq!(index, 0);
        assert_eq!(path, cwd.join("plan.md"));
        manager.actor(root).unwrap().close();
        assert!(
            event_loop
                .pinned_editor_path(&target, Path::new("plan.md"))
                .is_err()
        );
        let (reply_tx, response) = flume::bounded(1);
        event_loop.render(UiAction::OpenEditor {
            target: None,
            path: PathBuf::from("plan.md"),
            reply_tx,
        });
        assert_eq!(response.recv().unwrap(), -1);
    });
}

#[test]
fn focused_operations_reject_foreign_and_closed_targets() {
    with_event_loop(|event_loop| {
        let foreign = test_runtime(model_named("other-model"));
        let (foreign_manager, foreign_root) = foreign.handles.manager_and_root();
        let target = foreign_manager.lookup(foreign_root).unwrap();
        assert!(
            event_loop
                .target_actor(0, ConfigTarget::Live(&target))
                .is_err()
        );
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let target = manager.lookup(root).unwrap();
        manager.actor(root).unwrap().close();
        assert!(
            event_loop
                .target_actor(0, ConfigTarget::Live(&target))
                .is_err()
        );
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
    with_event_loop_providers(Arc::clone(&providers), |event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let app = &mut event_loop.sessions[0].app;
        app.command_runtime = Arc::clone(&command_runtime);
        app.command_target = command_runtime.bind_target();
        event_loop.sessions[0]
            .handles
            .orchestration_template
            .model_policy = Arc::new(ModelPolicy::new(&[], &[EXCLUDED.into()]).unwrap());
        event_loop.sync_orchestration();
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let target = manager.lookup(root).unwrap();
        let Ok(HostResponse::Context(makima_commands::HostContextResponse::Models {
            listed, ..
        })) = target_models(
            &command_runtime
                .target_admission(&event_loop.sessions[0].app.command_target)
                .unwrap(),
        )
        else {
            panic!("models request failed");
        };
        assert_eq!(&*listed, [model_id(ALLOWED)]);
        let complete = |target: &makima_commands::TargetHandle| {
            let registry = &command_runtime.registry;
            let command = registry.resolve_for(target, "/model").unwrap();
            let completion = registry.open_completion(command, target.id()).unwrap();
            let makima_commands::CompletionResult::Items(items) = smol::block_on(
                completion.complete(Arc::from(""), Arc::from(""), 0, Arc::from("insert")),
            ) else {
                panic!("expected model completions");
            };
            items
                .iter()
                .map(|item| item.item().insertion.to_string())
                .collect::<Vec<_>>()
        };
        let original = event_loop.sessions[0].app.command_target.clone();
        let items = complete(&original);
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
        event_loop.sessions[0]
            .handles
            .orchestration_template
            .model_policy = Arc::new(ModelPolicy::new(&[], &[ALLOWED.into()]).unwrap());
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

        let mut second = test_runtime(model_named("other-model"));
        second.app.command_runtime = Arc::clone(&command_runtime);
        second.app.command_target = command_runtime.bind_target();
        second.handles.orchestration_template.providers = Arc::clone(&providers);
        second.handles.orchestration_template.model_policy =
            Arc::new(ModelPolicy::new(&[], &[EXCLUDED.into()]).unwrap());
        event_loop.sessions.push(second);
        event_loop.set_focused(1);
        event_loop.sync_orchestration();
        let original_items = complete(&original);
        assert!(!original_items.iter().any(|spec| spec == ALLOWED));
        assert!(original_items.iter().any(|spec| spec == EXCLUDED));
        let focused_items = complete(&event_loop.sessions[1].app.command_target);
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
            let app = &mut event_loop.sessions[0].app;
            app.command_target = command_runtime.bind_target();
            app.command_runtime = Arc::clone(&command_runtime);
            let host = makima_lua::PluginHost::with_command_registry(
                BUNDLE,
                Arc::clone(makima_agent::tools::ToolRegistry::global()),
                command_runtime.registry.clone(),
                false,
                makima_lua::ui_sink::HostUi::Frontend,
            )
            .unwrap();
            host.event_handle()
                .install_orchestration_services(event_loop.orchestration.clone());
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
                &event_loop.sessions[0].app.command_target,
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
        let app = &mut event_loop.sessions[0].app;
        app.command_target = command_runtime.bind_target();
        app.command_runtime = Arc::clone(&command_runtime);
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.orchestration.clone());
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
            &event_loop.sessions[0].app.command_target,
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
            let SessionEvent::Agent(envelope) = smol::block_on(bounded_session_op(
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
            let consumed = matches!(
                &envelope.event,
                AgentEvent::QueueItemConsumed { text, .. } if text == INPUT
            );
            if consumed {
                assert_eq!(envelope.subagent.as_ref().unwrap().agent_id, child);
            }
            event_loop.handle_agent(0, Box::new(envelope));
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
            let target = event_loop.sessions[0].app.command_target.clone();
            let dispatch = smol::spawn(
                event_loop
                    .ctx
                    .command_runtime
                    .registry
                    .dispatch_input(&target, "/model".into()),
            );
            let command = event_loop
                .ctx
                .command_runtime
                .recv_timeout_for_test(RUNTIME_SHUTDOWN_TIMEOUT)
                .unwrap();
            if close_before_open {
                let target = event_loop.sessions[0].selected_live_agent().unwrap();
                target.manager().actor(target.id()).unwrap().close();
                event_loop.sync_orchestration();
            }
            event_loop.sessions[0].app.active_chat = 0;
            event_loop.sync_orchestration();
            event_loop.handle_command(command);
            let outcome = smol::block_on(dispatch);
            if close_before_open {
                assert!(matches!(
                    outcome,
                    makima_commands::InputDispatch::Dispatched(
                        makima_commands::CommandOutcome::Failed(CommandError::StaleTarget)
                    )
                ));
            } else {
                assert!(matches!(
                    outcome,
                    makima_commands::InputDispatch::Dispatched(
                        makima_commands::CommandOutcome::Completed
                    )
                ));
            }
        } else {
            if close_before_open {
                let target = event_loop.sessions[0].selected_live_agent().unwrap();
                target.manager().actor(target.id()).unwrap().close();
                event_loop.sync_orchestration();
                assert!(
                    event_loop
                        .ctx
                        .command_runtime
                        .target_agent(&event_loop.sessions[0].app.command_target)
                        .is_none()
                );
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
        event_loop.ctx.prepare_provider = sync_preparer(|model| {
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        });
        let app = &mut event_loop.sessions[0].app;
        app.command_target = command_runtime.bind_target();
        app.command_runtime = Arc::clone(&command_runtime);
        let host = makima_lua::PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(makima_agent::tools::ToolRegistry::global()),
            command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.orchestration.clone());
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
            &event_loop.sessions[0].app.command_target,
            "/spawn-picker-child".into(),
        ));
        assert!(matches!(
            host.ui_action_rx().recv_timeout(SESSION_OP_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == SPAWNED
        ));
        event_loop.sessions[0]
            .handles
            .orchestration_template
            .model_policy = Arc::new(ModelPolicy::new(&[], &[NEXT_MODEL.into()]).unwrap());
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
        event_loop.sync_model_discovery();
        let app = &mut event_loop.sessions[0].app;
        let actions = app.update(crate::app::Msg::Key(crate::components::key(KeyCode::Enter)));
        assert!(
            matches!(actions.as_slice(), [Action::SelectPinnedModel { target, selection }]
                if target.target.id() == child && selection.is_empty())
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
        event_loop.sync_model_discovery();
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
                if target.target.id() == child && selection.model_id() == Some(model_id(NEXT_MODEL))
                    && !selection.has_option_overrides())
        );
        event_loop.dispatch(0, actions);
        let completion = std::iter::repeat_with(|| {
            event_loop
                .internal_rx
                .recv_timeout(SESSION_OP_TIMEOUT)
                .unwrap()
        })
        .find(|event| !matches!(event, InternalEvent::ModelsDiscovered))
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

#[test]
fn keymap_run_command_addresses_its_pinned_target_after_focus_moves() {
    const PINNED_THINKING: &str = "high";
    const CHILD_CHAT: &str = "keymap pin child";
    const SPAWNED: &str = "keymap pin child spawned";
    const INNER_DONE: &str = "keymap pin command finished";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const ACTION_TIMEOUT: Duration = Duration::from_secs(30);

    with_event_loop(|event_loop| {
        let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
        event_loop.sessions[0].app.command_target = command_runtime.bind_target();
        event_loop.sessions[0].app.command_runtime = Arc::clone(&command_runtime);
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
            .install_orchestration_services(event_loop.orchestration.clone());
        event_loop.sessions[0].app.lua_event_handle = host.event_handle();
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
        let actions = host.ui_action_rx();
        event_loop.sync_orchestration();
        let command_target = event_loop.sessions[0].app.command_target.clone();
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
        event_loop.sessions[0].app.command_target = command_runtime.bind_target();
        event_loop.sessions[0].app.command_runtime = Arc::clone(&command_runtime);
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
            .install_orchestration_services(event_loop.orchestration.clone());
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
        let command_target = event_loop.sessions[0].app.command_target.clone();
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
fn unchanged_orchestration_keeps_registered_templates() {
    with_event_loop(|event_loop| {
        event_loop.sync_orchestration();
        let revision = &event_loop.orchestration_revisions[0];
        let original = revision.root_config.clone().unwrap();
        let revisions = event_loop.orchestration_revisions.as_ptr();
        event_loop.sync_orchestration();
        assert_eq!(event_loop.orchestration_revisions.as_ptr(), revisions);
        assert!(Arc::ptr_eq(
            event_loop.orchestration_revisions[0]
                .root_config
                .as_ref()
                .unwrap(),
            &original,
        ));
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let reservation = reserve_config_change(
            ConfigTarget::Live(&manager.lookup(root).unwrap()),
            &event_loop.sessions[0].coordinator,
            None,
        )
        .unwrap();
        smol::block_on(reservation.commit_change(ConfigChange::ToggleWorkflow)).unwrap();
        event_loop.sync_orchestration();
        assert!(!Arc::ptr_eq(
            event_loop.orchestration_revisions[0]
                .root_config
                .as_ref()
                .unwrap(),
            &original,
        ));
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
    let (second_manager, second_id) = second.handles.manager_and_root();
    let target_id = first.app.command_target.id();
    command_runtime.sync_admissions(std::collections::HashMap::from([(
        target_id,
        makima_lua::orchestration::TrustedTarget {
            target: first_manager.lookup(first_id).unwrap(),
            template: first.handles.orchestration_template.clone(),
        },
    )]));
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
    let queued = command_runtime
        .registry
        .dispatch_input(&first.app.command_target, "/admission-race".into());
    command_runtime.sync_admissions(std::collections::HashMap::from([(
        target_id,
        makima_lua::orchestration::TrustedTarget {
            target: second_manager.lookup(second_id).unwrap(),
            template: second.handles.orchestration_template.clone(),
        },
    )]));
    smol::block_on(queued);
    assert_eq!(*seen.lock().unwrap(), Some(first_id));
    release_runtime(first);
    release_runtime(second);
}

struct FakeHost;

impl makima_commands::CommandHost for FakeHost {
    fn request(
        &self,
        _request: makima_commands::HostRequest,
    ) -> makima_commands::CommandFuture<Result<HostResponse, CommandError>> {
        Box::pin(async { Ok(HostResponse::Completed) })
    }
}

#[test]
fn command_routing_rejects_retired_target_after_session_replacement() {
    let registry = makima_commands::CommandRegistry::new();
    let retired = registry
        .bind_target(
            makima_commands::TargetCapabilities::default(),
            Arc::new(FakeHost),
        )
        .id();
    let live = registry
        .bind_target(
            makima_commands::TargetCapabilities::default(),
            Arc::new(FakeHost),
        )
        .id();

    assert_eq!(command_target_index([live], retired), None);
    assert_eq!(command_target_index([live], live), Some(0));
}

/// Nobody can see or stop what a closed session left running.
#[test]
fn background_commands_end_with_their_session() {
    const COMMANDS: usize = 2;
    let (started, starts) = flume::unbounded();
    let (running, ends) = flume::unbounded::<()>();
    with_event_loop(|event_loop| {
        for _ in 0..COMMANDS {
            let (started, running) = (started.clone(), running.clone());
            event_loop.handle_command(CommandEvent::Outcome {
                target: event_loop.sessions[0].app.command_target.id(),
                outcome: makima_commands::CommandOutcome::Background(
                    makima_commands::BackgroundCommand {
                        name: "/watch".into(),
                        arguments: "".into(),
                        reply: Box::pin(async move {
                            let _running = running;
                            started.send(()).unwrap();
                            pending().await
                        }),
                    },
                ),
                admission: None,
            });
        }
        for _ in 0..COMMANDS {
            starts.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
        }
    });
    drop(running);
    assert_eq!(
        ends.recv_timeout(SESSION_OP_TIMEOUT),
        Err(flume::RecvTimeoutError::Disconnected)
    );
}
