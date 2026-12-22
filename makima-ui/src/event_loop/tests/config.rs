use super::*;
use crate::BUNDLE;
use crate::model_id;
use makima_lua::test_support::{EventHandleTestExt, PluginHostTestExt};
use makima_providers::PreparedProvider;
use makima_storage::session_state::StateChange;
use test_case::test_case;

fn spawn_root_workflow_toggle(
    runtime: &SessionRuntime,
) -> smol::Task<Result<ConfigCommit, ConfigChangeError>> {
    let (manager, root) = runtime.handles.manager_and_root();
    let target = manager.lookup(root).unwrap();
    let reservation =
        reserve_config_change(ConfigTarget::Live(&target), &runtime.coordinator, None).unwrap();
    smol::spawn(reservation.commit_change(ConfigChange::ToggleWorkflow))
}

async fn wait_projected_option(runtime: &SessionRuntime, id: &str, value: &str) {
    let read = runtime.coordinator.read();
    let mut subscription = read.subscribe();
    loop {
        if read.options().options.iter().any(|option| {
            option.definition.id.as_ref() == id && option.current_value.as_ref() == value
        }) {
            return;
        }
        subscription.changed().await;
    }
}

const PENDING_FAST_MODEL: &str = "pending-fast-model";

const SWITCHED_FAST_MODEL: &str = "switched-fast-model";

const CWD_OBSERVER_PLUGIN: &str = "cwd-observer";

const CWD_OBSERVED_PREFIX: &str = "/cwd-observed-";

const CWD_OBSERVER: &str = r#"
local fires = 0
makima.api.create_autocmd("SessionCwdChanged", { callback = function(ev)
    fires = fires + 1
    makima.api.register_command({
        name = "/cwd-observed-" .. tostring(fires),
        description = ev.data.cwd,
        tui_only = false,
        handler = function() end,
    })
end })
"#;

#[test]
fn ui_queue_and_mode_model_projection() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let initial = actor.effective_config().unwrap();
        let lease = actor.reserve_prepared_operation(None).unwrap();
        let toggle = spawn_root_workflow_toggle(&runtime);
        runtime.handles.queue.push(QueueItem {
            input: makima_agent::AgentInput {
                message: "after barrier".into(),
                images: Vec::new(),
                preamble: Vec::new(),
                prompt: None,
            },
            displayed: None,
        });
        assert_eq!(runtime.handles.queue.text_messages(), vec!["after barrier"]);
        drop(lease);
        toggle.await.unwrap();
        let selected = actor.effective_config().unwrap();
        assert!(!initial.workflow);
        assert!(selected.workflow);
        assert_eq!(selected.model.id, runtime.model_slot.load().model.id);
        assert_eq!(
            runtime.app.state.projection.model(),
            Some(&selected.model.id)
        );
        release_runtime(runtime);
    });
}

#[test]
fn workflow_toggle_completion_does_not_mutate_another_runtime() {
    smol::block_on(async {
        let changed = test_runtime(model_named("changed"));
        let untouched = test_runtime(model_named("untouched"));
        let (changed_manager, changed_root) = changed.handles.manager_and_root();
        let changed_actor = changed_manager.actor(changed_root).unwrap();
        let (untouched_manager, untouched_root) = untouched.handles.manager_and_root();
        let untouched_actor = untouched_manager.actor(untouched_root).unwrap();
        let initial_actor_config = untouched_actor.effective_config().unwrap();
        let initial_actor_model = initial_actor_config.settings.model.id.clone();
        let initial_actor_mode = initial_actor_config.mode.clone();
        let initial_actor_workflow = initial_actor_config.settings.workflow;
        wait_projected_option(
            &untouched,
            "model",
            &initial_actor_config.model.id.to_string(),
        )
        .await;
        let initial_options = untouched.coordinator.read().options();
        let initial_app_model = untouched.app.state.projection.model().to_owned();

        spawn_root_workflow_toggle(&changed).await.unwrap();

        assert!(changed.app.root_config().workflow);
        assert!(changed_actor.effective_config().unwrap().workflow);
        assert!(!untouched.app.root_config().workflow);
        assert_eq!(untouched.app.state.projection.model(), initial_app_model);
        let untouched_config = untouched_actor.effective_config().unwrap();
        assert_eq!(untouched_config.settings.model.id, initial_actor_model);
        assert_eq!(untouched_config.mode, initial_actor_mode);
        assert_eq!(untouched_config.settings.workflow, initial_actor_workflow);
        let values = |snapshot: SessionOptionsSnapshot| {
            snapshot
                .options
                .iter()
                .map(|option| (option.definition.id.clone(), option.current_value.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            values(untouched.coordinator.read().options()),
            values(initial_options)
        );

        release_runtime(changed);
        release_runtime(untouched);
    });
}

#[test_case(true, false; "closed_before_reservation")]
#[test_case(false, false; "closed_before_mutation")]
#[test_case(false, true; "reactivated_before_mutation")]
fn child_config_adapter_rejects_closed_or_replaced_incarnation(
    close_before_reservation: bool,
    reactivate: bool,
) {
    use makima_agent::tools::ToolAudience;
    use makima_storage::session_state::{StoredAgentSpec, StoredModeCeiling};

    with_event_loop(|event_loop| {
        event_loop.sync_orchestration();
        let runtime = &event_loop.sessions[0];
        let (manager, root) = runtime.handles.manager_and_root();
        let root = manager.lookup(root).unwrap();
        let config = (*root.effective_config().unwrap().unwrap()).clone();
        let child = smol::block_on(manager.spawn_child_trusted_with_config(
            &root,
            config.clone(),
            makima_agent::manager::AgentMetadata {
                transcript_key: Some(OBSERVATION.into()),
                ..Default::default()
            },
            Vec::new(),
            None,
            |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
        ))
        .unwrap();
        let reserve = runtime_config_mutations(runtime, Arc::clone(&event_loop.orchestration));
        if close_before_reservation {
            child.close_subtree().unwrap();
            assert!(reserve(&child, CheckpointPublication::default()).is_err());
            return;
        }
        let mutation = reserve(&child, CheckpointPublication::default()).unwrap();
        if reactivate {
            let incarnation = child.incarnation().unwrap();
            let identity = child.actor().unwrap().identity();
            manager
                .set_agent_restoration(
                    &incarnation,
                    StoredAgentSpec {
                        model: Default::default(),
                        system: String::new(),
                        replace_system: false,
                        tools: Vec::new(),
                        audience: ToolAudience::MAIN.name().unwrap().into(),
                        mcp: false,
                        output_schema: None,
                        name: None,
                        silent: true,
                        auto_deliver: false,
                        inherit_provider: false,
                        mode_ceiling: StoredModeCeiling {
                            restrict_write_to: None,
                            tools: None,
                        },
                        plugin: None,
                        fork: None,
                    },
                    Ok(()),
                )
                .unwrap();
            manager.detach_incarnation(&incarnation).unwrap();
            let replacement = config.clone();
            smol::block_on(manager.ensure_resident_with(child.id(), |_| async move {
                Ok(ResidentAgent {
                    backend: Box::new(ForwardedCommandBackend),
                    config: replacement,
                    shared_messages: None,
                    start: None,
                    initialize: None,
                })
            }))
            .unwrap();
            assert_ne!(child.incarnation().unwrap(), incarnation);
            assert_ne!(child.actor().unwrap().identity(), identity);
        } else {
            child.close_subtree().unwrap();
        }
        let before = manager.journal().snapshot();
        assert!(mutation(Arc::new(config), publication_claim()).is_err());
        assert_eq!(manager.journal().snapshot().state, before.state);
    });
}

#[test]
fn queued_config_retry_rejects_reactivated_target() {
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
        let guard = original.prepare_idle().unwrap();
        let ticket = reserve_config_change(
            ConfigTarget::Pinned(&pinned),
            &event_loop.sessions[0].coordinator,
            None,
        )
        .unwrap();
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
        let before = replacement.config_snapshot().unwrap();
        assert!(pinned.validate().is_err());
        drop(guard);
        let result = smol::block_on(bounded_session_op(
            async {
                ticket
                    .commit_change(ConfigChange::ToggleWorkflow)
                    .await
                    .map_err(|error| error.to_string())
            },
            SESSION_OP_TIMEOUT,
        ));
        assert_eq!(result.err(), Some(ActorError::Shutdown.to_string()));
        assert_eq!(
            replacement.config_snapshot().unwrap().generation,
            before.generation
        );
        assert_eq!(
            replacement.effective_config().unwrap().workflow,
            before.config.workflow
        );
        assert!(replacement.pending_queue().is_empty());
    });
}

#[test_case(false ; "workflow_host_command_commits_on_the_pinned_actor")]
#[test_case(true ; "workflow_host_command_waits_for_a_held_idle_guard")]
fn workflow_host_command_on_the_pinned_actor(held: bool) {
    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let guard = held.then(|| actor.prepare_idle().unwrap());
        let commits = actor.subscribe_config_commits();
        let (reply, response) = flume::bounded(1);
        event_loop.handle_command(CommandEvent::Host {
            target: event_loop.sessions[0].app.command_target.id(),
            request: makima_commands::HostRequest::Builtin(BuiltinOperation::ToggleWorkflow),
            admission: Some(Box::new(
                PinnedCommandTarget::pin(TrustedTarget {
                    target: manager.lookup(root).unwrap(),
                    template: event_loop.sessions[0]
                        .handles
                        .orchestration_template
                        .clone(),
                })
                .unwrap(),
            )),
            reply,
        });
        if held {
            assert!(commits.is_empty());
        }
        drop(guard);
        let response = response.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
        assert_eq!(response.unwrap(), HostResponse::Completed);
        loop {
            let commit = commits.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
            if commit.config.workflow {
                break;
            }
        }
        assert!(actor.effective_config().unwrap().workflow);
    });
}

#[test_case(false; "live_child_reloads_session_context")]
#[test_case(true; "closed_child_is_rejected")]
fn context_reload_from_pinned_child(closed: bool) {
    const UPDATED_INSTRUCTIONS: &str = "Reload these session instructions from the child tab.";
    with_event_loop(|event_loop| {
        let runtime = &event_loop.sessions[0];
        let (manager, root) = runtime.handles.manager_and_root();
        let root = manager.lookup(root).unwrap();
        let config = root.effective_config().unwrap().unwrap();
        let access = root.state_access();
        smol::block_on(runtime.coordinator.reload_context()).unwrap();
        let before = root_context(&access).unwrap().unwrap();
        assert!(!before.instructions.text.contains(UPDATED_INSTRUCTIONS));
        std::fs::write(config.context.cwd().join("AGENTS.md"), UPDATED_INSTRUCTIONS).unwrap();
        let child = smol::block_on(manager.spawn_child_trusted_with_config(
            &root,
            (*config).clone(),
            Default::default(),
            Vec::new(),
            None,
            |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
        ))
        .unwrap();
        let admission = PinnedCommandTarget::pin(TrustedTarget {
            target: child.clone(),
            template: runtime.handles.orchestration_template.clone(),
        })
        .unwrap();
        if closed {
            child.close_subtree().unwrap();
        }
        let (reply, response) = flume::bounded(1);
        event_loop.handle_command(CommandEvent::Host {
            target: runtime.app.command_target.id(),
            request: makima_commands::HostRequest::Builtin(BuiltinOperation::ReloadContext),
            admission: Some(Box::new(admission)),
            reply,
        });
        let result = response.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
        let recorded = root_context(&access).unwrap().unwrap();
        if closed {
            assert!(matches!(result, Err(CommandError::StaleTarget)));
            assert_eq!(recorded.instructions.text, before.instructions.text);
        } else {
            assert_eq!(result.unwrap(), HostResponse::Completed);
            assert!(recorded.instructions.text.contains(UPDATED_INSTRUCTIONS));
            let child_context = root_context(&child.state_access()).unwrap().unwrap();
            assert_eq!(child_context.instructions.text, recorded.instructions.text);
        }
    });
}

#[test]
fn reserved_mode_change_waits_for_predecessor_before_committing() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let initial_mode = runtime.app.root_config().mode.clone();
        let predecessor = actor.reserve_prepared_operation(None).unwrap();
        let (internal_tx, internal_rx) = flume::unbounded();
        let temp_dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(temp_dir.path().to_path_buf());
        dispatch_mode_commit(
            &runtime,
            Ok(manager.lookup(root).unwrap()),
            &storage,
            LuaPort::disconnected_for_test().mode_registry(),
            None,
            internal_tx,
            "plan".into(),
        );

        assert_eq!(runtime.app.root_config().mode, initial_mode);
        assert!(internal_rx.is_empty());
        drop(predecessor);
        let InternalEvent::SessionOp { kind, result, .. } = internal_rx.recv_async().await.unwrap()
        else {
            panic!("expected mode change completion");
        };
        result.unwrap();
        assert!(matches!(kind, SessionOpKind::ModeChanged));
        let config = actor.effective_config().unwrap();
        let plan = config.mode.plan_path().unwrap();
        assert!(plan.starts_with(storage.path().join(makima_storage::plans::PLANS_DIR)));
        assert_eq!(
            config.mode_def,
            LuaPort::disconnected_for_test()
                .mode_registry()
                .get(&makima_agent::ModeId::Plan)
        );
        drop(temp_dir);
        release_runtime(runtime);
    });
}

#[test]
fn yolo_toggle_commits_while_actor_operation_is_pending() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let pending = manager
            .actor(root)
            .unwrap()
            .reserve_prepared_operation(None)
            .unwrap();
        let (internal_tx, internal_rx) = flume::unbounded();

        dispatch_option_change(&runtime, YOLO_OPTION_ID, None, &internal_tx);

        let event = bounded_session_op(
            async {
                internal_rx
                    .recv_async()
                    .await
                    .map_err(|error| error.to_string())
            },
            RUNTIME_SHUTDOWN_TIMEOUT,
        )
        .await
        .expect("YOLO toggle must not wait for the pending actor operation");
        let InternalEvent::SessionOp {
            kind: SessionOpKind::OptionToggled { committed, .. },
            result,
            ..
        } = event
        else {
            panic!("expected option toggle completion");
        };
        result.unwrap();
        assert_eq!(committed.lock().unwrap().take(), Some(true));
        assert_eq!(
            runtime
                .coordinator
                .read()
                .options()
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == YOLO_OPTION_ID)
                .unwrap()
                .current_value
                .as_ref(),
            ENABLED_VALUE
        );
        drop(pending);
        release_runtime(runtime);
    });
}

#[test_case(true ; "set_yolo")]
#[test_case(false ; "set_normal")]
fn permission_selection_sets_session_option_without_toggling(enabled: bool) {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let untouched = test_runtime(model_named("test-model"));
        let untouched_snapshot = untouched.coordinator.read().options();
        let (internal_tx, internal_rx) = flume::unbounded();
        for _ in 0..2 {
            dispatch_option_change(&runtime, YOLO_OPTION_ID, Some(enabled), &internal_tx);
            let InternalEvent::SessionOp {
                kind: SessionOpKind::OptionToggled { committed, .. },
                result,
                ..
            } = internal_rx.recv_async().await.unwrap()
            else {
                panic!("expected option selection completion");
            };
            result.unwrap();
            assert_eq!(committed.lock().unwrap().take(), Some(enabled));
        }
        let session = runtime.handles.manager_and_root().0.journal().snapshot();
        assert_eq!(
            session
                .fold()
                .unwrap()
                .scopes
                .get(&None)
                .and_then(|scope| scope.yolo),
            Some(enabled)
        );
        assert_eq!(
            untouched.coordinator.read().options().options,
            untouched_snapshot.options,
        );
        release_runtime(runtime);
        release_runtime(untouched);
    });
}

fn fast_model(id: &str, support: FastSupport) -> Model {
    let mut model = model_named(id);
    model.fast_support = Some(support);
    model
}

fn model_change(model: Model) -> ConfigChange {
    ConfigChange::Patch(ConfigPatch {
        model: Some(PreparedProvider {
            provider: Arc::new(StubProvider),
            model,
        }),
        ..Default::default()
    })
}

fn pending_fast_runtime() -> SessionRuntime {
    let runtime = test_runtime(fast_model(PENDING_FAST_MODEL, FastSupport::Pending));
    let (manager, root) = runtime.handles.manager_and_root();
    let journal = manager.journal();
    let snapshot = journal.snapshot();
    let mut config = snapshot
        .state
        .iter()
        .rev()
        .find_map(|record| match &record.change {
            makima_storage::session_state::StateChange::Config(config)
                if record.agent == Some(root) =>
            {
                Some(config.clone())
            }
            _ => None,
        })
        .unwrap();
    config.options.pending_fast_model = Some(config.model.clone());
    journal
        .commit(makima_agent::journal::JournalCommit {
            changes: vec![makima_agent::journal::JournalChange {
                agent: Some(root),
                generation: 0,
                change: makima_storage::session_state::StateChange::Config(config),
            }],
            ..Default::default()
        })
        .unwrap();
    runtime
}

async fn discover_fast_support(
    actor: &makima_agent::AgentActorHandle,
) -> makima_agent::actor::ConfigCommit {
    let current = actor.effective_config().unwrap();
    actor
        .reserve_prepared_operation(None)
        .unwrap()
        .commit_when_ready(Some(ConfigChange::Refresh {
            expected: PreparedProvider {
                provider: Arc::clone(&current.provider),
                model: current.model.clone(),
            },
            replacement: PreparedProvider {
                provider: Arc::clone(&current.provider),
                model: fast_model(PENDING_FAST_MODEL, FastSupport::Supported),
            },
        }))
        .await
        .unwrap()
        .config
}

#[test_case(None, PENDING_FAST_MODEL; "queued_change_restores_once")]
#[test_case(Some(SWITCHED_FAST_MODEL), SWITCHED_FAST_MODEL; "queued_model_switch_inherits_committed_fast")]
fn restored_fast_lands_on_the_discovered_model_once(switch: Option<&str>, settled_model: &str) {
    smol::block_on(async {
        let mut runtime = pending_fast_runtime();
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let commits = actor.subscribe_config_commits();
        let discovered = discover_fast_support(&actor).await;
        let queued = actor.reserve_prepared_operation(None).unwrap();
        assert!(runtime.project_config(&discovered));
        let change = match switch {
            Some(id) => model_change(fast_model(id, FastSupport::Supported)),
            None => ConfigChange::Patch(ConfigPatch {
                workflow: Some(true),
                ..Default::default()
            }),
        };
        let queued = queued.commit_when_ready(Some(change)).await.unwrap().config;
        assert!(runtime.project_config(&queued));
        let settled = settled_config(&actor).await;
        assert_eq!(&*settled.model.id.id, settled_model);
        assert!(settled.fast);
        assert_eq!(commits.try_iter().count(), 2);
        assert!(pending_fast_model(&runtime).is_none());
        release_runtime(runtime);
    });
}

#[test]
fn model_switch_supersedes_pending_fast_before_stale_discovery() {
    smol::block_on(async {
        let mut runtime = pending_fast_runtime();
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let original = actor.effective_config().unwrap();
        let switch = actor.reserve_prepared_operation(None).unwrap();
        let discovery = actor.reserve_prepared_operation(None).unwrap();
        let switched = switch
            .commit_when_ready(Some(model_change(fast_model(
                SWITCHED_FAST_MODEL,
                FastSupport::Supported,
            ))))
            .await
            .unwrap()
            .config;
        assert!(runtime.project_config(&switched));
        assert!(!switched.config.fast);
        assert!(pending_fast_model(&runtime).is_none());
        let discovered = discovery
            .commit_when_ready(Some(ConfigChange::Refresh {
                expected: PreparedProvider {
                    provider: Arc::clone(&original.provider),
                    model: original.model.clone(),
                },
                replacement: PreparedProvider {
                    provider: Arc::clone(&original.provider),
                    model: fast_model(PENDING_FAST_MODEL, FastSupport::Supported),
                },
            }))
            .await
            .unwrap()
            .config;
        assert_eq!(discovered.generation, switched.generation);
        assert!(!runtime.project_config(&discovered));
        let settled = settled_config(&actor).await;
        assert_eq!(&*settled.model.id.id, SWITCHED_FAST_MODEL);
        assert!(!settled.fast);
        assert!(pending_fast_model(&runtime).is_none());
        release_runtime(runtime);
    });
}

#[test]
fn explicit_fast_toggle_replaces_the_restored_wish() {
    with_event_loop_runtime(
        |_| pending_fast_runtime(),
        |event_loop| {
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let actor = manager.actor(root).unwrap();
            let (reply, _response) = flume::bounded(1);
            event_loop
                .dispatch_toggle(0, &pin_root(event_loop, 0), FAST_OPTION_ID, reply)
                .unwrap();
            smol::block_on(async {
                assert!(!settled_config(&actor).await.fast);
                assert!(pending_fast_model(&event_loop.sessions[0]).is_none());
                let discovered = discover_fast_support(&actor).await;
                assert!(event_loop.sessions[0].project_config(&discovered));
                assert!(!settled_config(&actor).await.fast);
            });
        },
    );
}

#[test]
fn combined_model_thinking_toggle_uses_predecessor_atomically() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let predecessor = actor.reserve_prepared_operation(None).unwrap();
        let combined = actor.reserve_prepared_operation(None).unwrap();
        let mut model = model_named("replacement");
        model.thinking_support = Some(makima_providers::ThinkingSupport::Yes);
        let combined = smol::spawn(combined.commit_when_ready(Some(ConfigChange::Patch(
            ConfigPatch {
                model: Some(PreparedProvider {
                    provider: Arc::new(StubProvider),
                    model,
                }),
                toggle_thinking: true,
                ..Default::default()
            },
        ))));
        predecessor
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                workflow: Some(true),
                ..Default::default()
            })))
            .await
            .unwrap();
        let commit = combined.await.unwrap().config;
        assert!(commit.config.workflow);
        assert!(commit.config.thinking.is_enabled());
        assert_eq!(&*commit.config.model.id.id, "replacement");
        release_runtime(runtime);
    });
}

#[test]
fn managed_read_observes_committed_option() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        spawn_root_workflow_toggle(&runtime).await.unwrap();
        assert!(runtime.config().unwrap().workflow);
        release_runtime(runtime);
    });
}

#[test]
fn expired_provider_preparation_releases_successors() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let target = manager.lookup(root).unwrap();
        let ticket =
            reserve_config_change(ConfigTarget::Live(&target), &runtime.coordinator, None).unwrap();
        let (started_tx, started_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let (finished_tx, finished_rx) = flume::bounded(1);
        let (expire_tx, expire_rx) = flume::bounded(1);
        let pending = smol::spawn(prepare_config_change(
            ticket,
            async move {
                smol::unblock(move || {
                    started_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    finished_tx.send(()).unwrap();
                    Ok(ConfigChange::ToggleWorkflow)
                })
                .await
            },
            async move {
                expire_rx.recv_async().await.unwrap();
            },
        ));
        started_rx.recv_async().await.unwrap();
        let successor = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        expire_tx.send(()).unwrap();
        assert_eq!(
            pending.await.err().unwrap(),
            ConfigChangeError::from(CONFIG_EXPIRED_ERR)
        );
        assert!(successor.await.unwrap().config.config.workflow);
        release_tx.send(()).unwrap();
        finished_rx.recv_async().await.unwrap();
        assert!(actor.effective_config().unwrap().workflow);
        release_runtime(runtime);
    });
}

#[test_case::test_case(false; "successful_completion")]
#[test_case::test_case(true; "failed_completion")]
fn completion_snapshot_cannot_be_regressed_by_queued_commit(failed: bool) {
    with_event_loop(|event_loop| {
        smol::block_on(async {
            const FAILURE: &str = "configuration operation failed";
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let actor = manager.actor(root).unwrap();
            let (queued_tx, queued_rx) = flume::unbounded();
            let observer = std::mem::replace(&mut event_loop.sessions[0].config_commits, queued_rx);
            let reservation = reserve_config_change(
                ConfigTarget::Live(&manager.lookup(root).unwrap()),
                &event_loop.sessions[0].coordinator,
                None,
            )
            .unwrap();
            let older = reservation
                .commit_change(ConfigChange::Patch(ConfigPatch {
                    workflow: Some(true),
                    ..Default::default()
                }))
                .await
                .unwrap();
            commit_root_plan_mode(event_loop);
            let mut completion = event_loop.internal_rx.recv_async().await.unwrap();
            if failed {
                let InternalEvent::SessionOp { result, .. } = &mut completion else {
                    panic!("session operation");
                };
                *result = Err(FAILURE.into());
            }
            let latest = actor.config_snapshot().unwrap();
            assert!(latest.generation > older.generation);
            event_loop.handle_internal(completion);
            assert_eq!(
                event_loop.sessions[0]
                    .projected_config
                    .as_ref()
                    .map(|commit| commit.generation),
                Some(latest.generation)
            );
            assert_eq!(event_loop.sessions[0].app.root_mode().id_key(), "plan");
            queued_tx.send(older).unwrap();
            let _ = event_loop.tick();
            assert_eq!(
                event_loop.sessions[0]
                    .projected_config
                    .as_ref()
                    .map(|commit| commit.generation),
                Some(latest.generation)
            );
            assert_eq!(event_loop.sessions[0].app.root_mode().id_key(), "plan");
            assert!(event_loop.sessions[0].app.root_config().workflow);
            drop(observer);
        })
    });
}

fn commit_root_plan_mode(event_loop: &EventLoop<'_>) {
    let runtime = &event_loop.sessions[0];
    let (manager, root) = runtime.handles.manager_and_root();
    dispatch_mode_commit(
        runtime,
        Ok(manager.lookup(root).unwrap()),
        &event_loop.ctx.storage,
        event_loop.ctx.lua_event_handle.mode_registry(),
        None,
        event_loop.internal_tx.clone(),
        "plan".into(),
    );
}

#[test]
fn retired_runtime_completion_and_projection_are_ignored() {
    with_event_loop(|event_loop| {
        smol::block_on(async {
            let old = &event_loop.sessions[0];
            let (manager, root) = old.handles.manager_and_root();
            let commit = reserve_config_change(
                ConfigTarget::Live(&manager.lookup(root).unwrap()),
                &old.coordinator,
                None,
            )
            .unwrap()
            .commit_change(ConfigChange::Patch(ConfigPatch {
                model: Some(PreparedProvider {
                    model: model_named("retired-model"),
                    provider: Arc::new(StubProvider),
                }),
                workflow: Some(true),
                ..Default::default()
            }))
            .await
            .unwrap();
            let session = old.id();
            commit_root_plan_mode(event_loop);
            let completion = event_loop.internal_rx.recv_async().await.unwrap();
            event_loop.sessions[0].coordinator.retire();
            let mut replacement = test_runtime_with_id(model_named("replacement-model"), session);
            let replacement_thinking = replacement.app.root_config().thinking;
            let (replacement_manager, replacement_root) = replacement.handles.manager_and_root();
            let replacement_actor = replacement_manager.actor(replacement_root).unwrap();
            let initial_config = replacement_actor.config_snapshot().unwrap();
            let (queued_tx, queued_rx) = flume::unbounded();
            replacement.config_commits = queued_rx;
            let old = std::mem::replace(&mut event_loop.sessions[0], replacement);
            event_loop.handle_internal(completion);
            queued_tx.send(commit).unwrap();
            let _ = event_loop.tick();
            let app = &event_loop.sessions[0].app;
            assert_eq!(
                app.state.projection.model(),
                Some(&model_named("replacement-model").id)
            );
            assert_eq!(app.root_mode().id_key(), "build");
            assert_eq!(app.root_config().thinking, replacement_thinking);
            assert!(!app.root_config().workflow);
            assert_eq!(
                event_loop.sessions[0]
                    .projected_config
                    .as_ref()
                    .map(|commit| commit.generation),
                None
            );
            let final_config = replacement_actor.config_snapshot().unwrap();
            assert_eq!(final_config.generation, initial_config.generation);
            assert_eq!(final_config.identity, initial_config.identity);
            assert!(Arc::ptr_eq(&final_config.config, &initial_config.config));
            release_runtime(old);
        })
    });
}

#[test]
fn lua_model_option_updates_actor_policy() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let reservation = actor.reserve_prepared_operation(None).unwrap();
        let coordinator = runtime.coordinator.clone();
        let target_model = model_named("test-model");
        let version = coordinator.read().options().version;
        let value = target_model.id.to_string();
        let setter = smol::spawn(async move {
            coordinator
                .set_option_if_version("model", value, Some(version))
                .await
        });
        reservation
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                model: Some(PreparedProvider {
                    provider: Arc::new(StubProvider),
                    model: target_model.clone(),
                }),
                ..Default::default()
            })))
            .await
            .unwrap();
        setter.await.unwrap();
        runtime.config_commits.recv_async().await.unwrap();
        assert_eq!(actor.effective_config().unwrap().model.id, target_model.id);
        assert_eq!(
            runtime.coordinator.read().model(),
            Some(target_model.id.clone())
        );
        release_runtime(runtime);
    });
}

#[test]
fn reserved_option_change_precedes_root_admission() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let lease = actor.reserve_prepared_operation(None).unwrap();
        let toggle = spawn_root_workflow_toggle(&runtime);
        runtime.handles.queue.push(QueueItem {
            input: makima_agent::AgentInput {
                message: "queued root".into(),
                images: Vec::new(),
                preamble: Vec::new(),
                prompt: None,
            },
            displayed: None,
        });
        assert!(!runtime.handles.queue.is_empty());
        drop(lease);
        toggle.await.unwrap();
        assert!(
            runtime
                .handles
                .manager_and_root()
                .0
                .effective_config(root)
                .unwrap()
                .unwrap()
                .workflow
        );
        wait_projected_option(&runtime, WORKFLOW_OPTION_ID, ENABLED_VALUE).await;
        assert!(
            runtime
                .coordinator
                .read()
                .options()
                .options
                .iter()
                .any(|option| {
                    option.definition.id.as_ref() == WORKFLOW_OPTION_ID
                        && option.current_value.as_ref() == ENABLED_VALUE
                })
        );
        release_runtime(runtime);
    });
}

#[test]
fn toggle_behind_a_held_lease_waits_and_keeps_both_intents() {
    smol::block_on(async {
        let runtime = test_runtime(model_named("test-model"));
        let id = runtime.id();
        let coordinator = runtime.coordinator.clone();
        let (internal_tx, internal_rx) = flume::unbounded();

        let reservation = coordinator
            .reserve_transaction(CheckpointPublication::default())
            .unwrap();
        dispatch_option_change(&runtime, YOLO_OPTION_ID, None, &internal_tx);
        drop(reservation);

        let mut committed = Vec::new();
        for index in 0..2 {
            if index > 0 {
                dispatch_option_change(&runtime, YOLO_OPTION_ID, None, &internal_tx);
            }
            let InternalEvent::SessionOp {
                session,
                kind:
                    SessionOpKind::OptionToggled {
                        committed: value, ..
                    },
                result,
                ..
            } = internal_rx.recv_async().await.unwrap()
            else {
                panic!("expected option toggle completion");
            };
            assert_eq!(session, id);
            result.unwrap();
            committed.push(value.lock().unwrap().take().unwrap());
        }
        assert_eq!(committed, [true, false]);
        let yolo = coordinator
            .read()
            .options()
            .options
            .iter()
            .find(|option| {
                option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
            })
            .unwrap()
            .current_value
            .clone();
        assert_eq!(
            yolo.as_ref(),
            makima_agent::session::options::DISABLED_VALUE
        );
        release_runtime(runtime);
    });
}

fn pin_root(event_loop: &EventLoop<'_>, idx: usize) -> PinnedCommandTarget {
    let (manager, root) = event_loop.sessions[idx].handles.manager_and_root();
    PinnedCommandTarget::pin(TrustedTarget {
        target: manager.lookup(root).unwrap(),
        template: event_loop.sessions[idx]
            .handles
            .orchestration_template
            .clone(),
    })
    .unwrap()
}

#[test]
fn direct_option_changes_project_into_tui_and_reload_state() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    smol::block_on(
        runtime
            .coordinator
            .set_option(YOLO_OPTION_ID, ENABLED_VALUE),
    )
    .unwrap();
    smol::block_on(async {
        spawn_root_workflow_toggle(&runtime).await.unwrap();
        wait_projected_option(&runtime, WORKFLOW_OPTION_ID, ENABLED_VALUE).await;
    });

    drain_config_commits(&mut runtime);

    assert!(runtime.app.permissions.is_yolo());
    assert!(runtime.app.root_config().workflow);
    let (manager, root) = runtime.handles.manager_and_root();
    let policy = manager.effective_config(root).unwrap().unwrap();
    assert_eq!(policy.model.id, runtime.model_slot.load().model.id);
    assert!(policy.workflow);
    assert!(!policy.fast);

    let view = manager.journal().snapshot().fold().unwrap();
    assert_eq!(view.scopes[&None].yolo, Some(true));
    assert!(view.scopes[&Some(root)].config.as_ref().unwrap().workflow);
    release_runtime(runtime);
}

#[test]
fn coordinator_directory_adopter_rejects_files() {
    const FILE_NAME: &str = "not-a-directory";

    let harness = RuntimeHarness::new();
    let path = harness._temp_dir.path().join(FILE_NAME);
    std::fs::write(&path, []).unwrap();
    let runtime = harness.runtime(harness.session());
    let expected_cwd = runtime.coordinator.read().cwd().unwrap();

    let error = smol::block_on(runtime.coordinator.change_directory(path)).unwrap_err();

    assert!(error.to_string().contains("not a directory"));
    assert_eq!(runtime.coordinator.read().cwd().unwrap(), expected_cwd);
    assert_eq!(*runtime.handles.cwd_slot().load_full(), expected_cwd);
    release_runtime(runtime);
}

#[test_case(false, false; "fresh_startup")]
#[test_case(true, false; "resumed_startup")]
#[test_case(true, true; "same_session_replacement")]
fn startup_publishes_complete_options_before_first_turn(resumed: bool, replace: bool) {
    use makima_storage::session_state::{StateChange, StoredStateRecord};

    const PLUGIN: &str = "startup_options";
    const PERSISTENT: &str = "startup_options.persistent";
    const TRANSIENT: &str = "startup_options.transient";
    const NEW_DEFAULT: &str = "startup_options.new_default";
    let harness = RuntimeHarness::new();
    let catalog = harness.ctx().lua_event_handle.session_option_catalog();
    let definitions = [PERSISTENT, TRANSIENT, NEW_DEFAULT]
        .into_iter()
        .map(|id| SessionOptionDefinition {
            id: id.into(),
            owner: SessionOptionOwner::Plugin {
                plugin: PLUGIN.into(),
                generation: 1,
            },
            name: id.into(),
            description: id.into(),
            category: SessionOptionCategory::Mode,
            values: [DISABLED_VALUE, ENABLED_VALUE]
                .into_iter()
                .map(|value| SessionOptionValue {
                    value: value.into(),
                    name: value.into(),
                })
                .collect(),
            free_value: None,
            initial_value: DISABLED_VALUE.into(),
            persistent: id != TRANSIENT,
        })
        .collect();
    smol::block_on(catalog.replace_plugin_options(PLUGIN, definitions)).unwrap();
    let mut current = replace.then(|| harness.runtime(harness.session()));
    let session = if resumed {
        let prepared = current.is_none().then(|| harness.prepare());
        let (mut session, guard) = if let Some(current) = &current {
            (
                AppSession::load(current.id(), &harness.ctx().storage).unwrap(),
                current
                    .session_lock
                    .as_ref()
                    .unwrap()
                    .publication_guard()
                    .unwrap(),
            )
        } else {
            let prepared = prepared.as_ref().unwrap();
            (
                prepared.prepared.stored().unwrap().clone(),
                prepared.lease.as_ref().unwrap().publication_guard(),
            )
        };
        let root = session.root_agent_id().unwrap();
        let folded = session.latest_state().unwrap();
        let mut stored = folded.scopes[&Some(root)].config.clone().unwrap();
        stored
            .options
            .values
            .insert(PERSISTENT.into(), ENABLED_VALUE.into());
        stored
            .options
            .values
            .insert(TRANSIENT.into(), ENABLED_VALUE.into());
        stored.options.values.remove(NEW_DEFAULT);
        session.push_state(StoredStateRecord {
            seq: session.state().last().unwrap().seq + 1,
            agent: Some(root),
            generation: folded.scopes[&Some(root)].generation,
            change: StateChange::Config(stored),
        });
        harness.append_fixture(&session, guard);
        drop(prepared);
        AppSession::load(session.id, &harness.ctx().storage).unwrap()
    } else {
        harness.session()
    };
    let prepared = match &current {
        Some(current) => harness
            .ctx()
            .prepare_replacement_runtime(session, None, current)
            .unwrap(),
        None => harness.ctx().prepare_runtime(session).unwrap(),
    };
    let runtime = if let Some(mut current) = current.take() {
        let outgoing =
            replace_and_activate(&mut current, prepared, &harness.ctx().model_slot).unwrap();
        release_runtime(outgoing);
        current
    } else {
        prepared.activate(&harness.ctx().model_slot, None).unwrap()
    };
    let (manager, root) = runtime.handles.manager_and_root();
    assert!(manager.actor(root).unwrap().latest_ticket().is_none());
    let expected = runtime.coordinator.read().options().config_values();
    assert_eq!(
        expected.values[PERSISTENT],
        if resumed {
            ENABLED_VALUE
        } else {
            DISABLED_VALUE
        }
    );
    assert_eq!(expected.values[TRANSIENT], DISABLED_VALUE);
    assert_eq!(expected.values[NEW_DEFAULT], DISABLED_VALUE);
    let snapshot = manager.journal().snapshot();
    assert_eq!(manager.journal().published_revision(), snapshot.revision);
    let folded = snapshot.fold().unwrap();
    assert_eq!(
        folded.scopes[&Some(root)].config.as_ref().unwrap().options,
        expected
    );
    let disk = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    assert_eq!(
        disk.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref()
            .unwrap()
            .options,
        expected
    );
    release_runtime(runtime);
}

#[test_case(true, false ; "persisted_enabled_wins_over_startup_disabled")]
#[test_case(false, true ; "persisted_disabled_wins_over_startup_enabled")]
fn resumed_session_yolo_wins_over_startup(persisted_yolo: bool, startup_yolo: bool) {
    let harness = RuntimeHarness::new();
    harness.ctx().permissions.set_yolo(startup_yolo);
    let mut session = harness.session();
    session.meta.yolo = Some(persisted_yolo);
    session.push_message(Message::user("resumed".into()));

    let runtime = harness.runtime(session);

    assert_eq!(runtime.app.permissions.is_yolo(), persisted_yolo);
    assert_eq!(
        runtime
            .coordinator
            .read()
            .options()
            .options
            .iter()
            .find(|option| {
                option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
            })
            .unwrap()
            .current_value
            .as_ref(),
        if persisted_yolo {
            makima_agent::session::options::ENABLED_VALUE
        } else {
            makima_agent::session::options::DISABLED_VALUE
        }
    );
    release_runtime(runtime);
}

#[test]
fn startup_yolo_seeds_new_session_and_coordinator() {
    let harness = RuntimeHarness::new();
    harness.set_startup_yolo();

    let runtime = harness
        .prepare()
        .activate(&harness.ctx().model_slot, None)
        .unwrap();

    assert!(runtime.app.permissions.is_yolo());
    assert_eq!(runtime.app.permissions.snapshot().yolo, Some(true));
    assert_eq!(
        runtime
            .app
            .state
            .projection
            .fold()
            .unwrap()
            .scopes
            .get(&None)
            .and_then(|scope| scope.yolo),
        Some(true)
    );
    let stored = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    assert_eq!(
        stored.latest_state().unwrap().scopes[&None].yolo,
        Some(true)
    );
    let options = runtime.coordinator.read().options();
    let yolo = options
        .options
        .iter()
        .find(|option| {
            option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
        })
        .unwrap();
    assert_eq!(
        yolo.current_value.as_ref(),
        makima_agent::session::options::ENABLED_VALUE
    );
    release_runtime(runtime);
}

#[test]
fn startup_yolo_seed_applies_without_marking_session() {
    let harness = RuntimeHarness::with_permissions_config(PermissionsConfig {
        yolo: true,
        ..Default::default()
    });

    let runtime = harness
        .prepare()
        .activate(&harness.ctx().model_slot, None)
        .unwrap();

    assert!(runtime.app.permissions.is_yolo());
    assert_eq!(
        runtime
            .app
            .state
            .projection
            .fold()
            .unwrap()
            .scopes
            .get(&None)
            .and_then(|scope| scope.yolo),
        None
    );
    let options = runtime.coordinator.read().options();
    let yolo = options
        .options
        .iter()
        .find(|option| {
            option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
        })
        .unwrap();
    assert_eq!(
        yolo.current_value.as_ref(),
        makima_agent::session::options::ENABLED_VALUE
    );

    smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
    let stored = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    assert_eq!(stored.meta.yolo, None);
    release_runtime(runtime);
}

#[test_case(false, true, false ; "same_session_preserves_enabled")]
#[test_case(true, false, false ; "same_session_preserves_disabled")]
#[test_case(false, true, true ; "reset_preserves_enabled")]
#[test_case(true, false, true ; "reset_preserves_disabled")]
fn replacement_preserves_outgoing_yolo(startup_yolo: bool, current_yolo: bool, reset: bool) {
    let harness = RuntimeHarness::new();
    if startup_yolo {
        harness.ctx().permissions.toggle_yolo();
    }
    let session = harness.session();
    let mut runtime = harness.runtime(session);
    if runtime.app.permissions.is_yolo() != current_yolo {
        runtime.app.permissions.toggle_yolo();
    }
    runtime.app.permissions.apply_decision(
        &makima_config::ToolKey::native("bash"),
        &["outgoing".into()],
        &PermissionAnswer::AllowSession,
    );
    let mut replacement = if reset {
        harness.session()
    } else {
        current_seed(&runtime)
    };
    replacement.model = runtime.app.root_config().model.id.clone();
    // Rules in the state would win over the ones in the meta record.
    let state = replacement.state().to_vec();
    replacement.replace_state(
        state
            .into_iter()
            .filter(|record| !matches!(record.change, StateChange::Rules { .. }))
            .collect(),
    );
    replacement.meta.session_rules = vec![makima_storage::sessions::StoredRule {
        tool: "bash".into(),
        scope: Some("target".into()),
        effect: makima_storage::sessions::StoredEffect::Allow,
    }];
    let prepared = harness
        .ctx()
        .prepare_replacement_runtime(replacement, None, &runtime)
        .unwrap();

    let old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();

    assert_eq!(runtime.app.permissions.is_yolo(), current_yolo);
    assert_eq!(
        runtime
            .coordinator
            .read()
            .options()
            .options
            .iter()
            .find(|option| {
                option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
            })
            .unwrap()
            .current_value
            .as_ref(),
        if current_yolo {
            makima_agent::session::options::ENABLED_VALUE
        } else {
            makima_agent::session::options::DISABLED_VALUE
        }
    );
    let rules = runtime.app.permissions.session_rules_snapshot();
    assert!(
        rules
            .iter()
            .any(|rule| rule.scope.as_deref() == Some("target"))
    );
    assert!(
        !rules
            .iter()
            .any(|rule| rule.scope.as_deref() == Some("outgoing"))
    );
    release_runtime(old);
    release_runtime(runtime);
}

#[test]
fn queued_relative_directory_uses_fifo_predecessor() {
    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let base = directory.path().canonicalize().unwrap();
        let child = base.join("child");
        std::fs::create_dir(&child).unwrap();
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        event_loop
            .dispatch_directory(0, &pin_root(event_loop, 0), PathBuf::from("child"))
            .unwrap();
        barrier
            .resolve(Some(ConfigChange::WorkingDirectory(base)))
            .unwrap();
        smol::block_on(barrier.wait_ready()).unwrap();
        barrier.commit().unwrap();
        let mut completed = 0;
        while completed < 1 {
            let event = event_loop
                .internal_rx
                .recv_timeout(SESSION_OP_TIMEOUT)
                .unwrap();
            if let InternalEvent::SessionOp {
                kind: SessionOpKind::DirectoryChanged { .. },
                result,
                ..
            } = &event
            {
                assert!(result.is_ok(), "{result:?}");
                completed += 1;
            }
            event_loop.handle_internal(event);
        }
        assert_eq!(actor.effective_config().unwrap().context.cwd(), child);
        assert_eq!(
            event_loop.sessions[0].coordinator.read().cwd().unwrap(),
            child
        );
    });
}

/// A plugin that tracks the working directory refreshes on this event, so
/// it has to fire once per real move and never on a rejected one.
#[test]
fn cwd_changed_fires_only_when_the_move_succeeds() {
    with_event_loop(|event_loop| {
        let host = PluginHost::with_command_registry(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            event_loop.ctx.command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.event_handle()
            .install_orchestration_services(event_loop.orchestration.clone());
        host.load_source(CWD_OBSERVER_PLUGIN, CWD_OBSERVER).unwrap();
        event_loop.ctx.lua_event_handle = host.event_handle().into();
        event_loop.sessions[0].app.lua_event_handle = host.event_handle().into();

        let moved = tempfile::tempdir().unwrap();
        let moved = moved.path().canonicalize().unwrap();
        let expected = [moved.to_string_lossy().into_owned()];

        dispatch_cd(event_loop, moved.clone());
        pump_directory_change(event_loop).unwrap();
        assert_eq!(observed_cwds(event_loop, &host), expected);
        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.app.state.projection.cwd(), expected[0]);
        let stored = AppSession::load(runtime.id(), &event_loop.ctx.storage).unwrap();
        assert_eq!(stored.cwd, expected[0]);

        dispatch_cd(event_loop, moved.join("missing"));
        assert!(pump_directory_change(event_loop).is_err());
        assert_eq!(observed_cwds(event_loop, &host), expected);
        assert_eq!(
            event_loop.sessions[0].app.state.projection.cwd(),
            expected[0]
        );
    });
}

fn dispatch_cd(event_loop: &mut EventLoop<'_>, path: PathBuf) {
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let target = manager.lookup(root).unwrap();
    let template = event_loop.sessions[0]
        .handles
        .orchestration_template
        .clone();
    let (reply, response) = flume::bounded(1);
    event_loop.handle_command(CommandEvent::Host {
        target: event_loop.sessions[0].app.command_target.id(),
        request: makima_commands::HostRequest::Builtin(BuiltinOperation::ChangeDirectory { path }),
        admission: Some(Box::new(
            PinnedCommandTarget::pin(TrustedTarget { target, template }).unwrap(),
        )),
        reply,
    });
    assert!(matches!(
        response.recv().unwrap().unwrap(),
        HostResponse::Completed
    ));
}

fn pump_directory_change(event_loop: &mut EventLoop<'_>) -> Result<(), String> {
    loop {
        let event = event_loop
            .internal_rx
            .recv_timeout(SESSION_OP_TIMEOUT)
            .expect(SESSION_OP_TIMEOUT_ERR);
        if let InternalEvent::SessionOp {
            kind: SessionOpKind::DirectoryChanged { .. },
            result,
            ..
        } = &event
        {
            let result = result.clone();
            event_loop.handle_internal(event);
            return result;
        }
        event_loop.handle_internal(event);
    }
}

fn observed_cwds(event_loop: &EventLoop<'_>, host: &PluginHost) -> Vec<String> {
    host.drain_tasks_for_test();
    event_loop
        .ctx
        .command_runtime
        .registry
        .snapshot_for(&event_loop.sessions[0].app.command_target)
        .unwrap()
        .commands()
        .iter()
        .map(|command| command.spec())
        .filter(|spec| spec.name.starts_with(CWD_OBSERVED_PREFIX))
        .map(|spec| spec.docs.summary.to_string())
        .collect()
}

#[test]
fn failed_directory_persistence_does_not_publish_actor_context() {
    with_event_loop(|event_loop| {
        let model = event_loop.sessions[0].app.root_config().model.clone();
        let session = AppSession::new(model.id.clone(), &event_loop.ctx.workspace_cwd);
        let prepared = event_loop
            .ctx
            .prepare_runtime_with_provider(
                session,
                Some(PreparedProvider {
                    model,
                    provider: Arc::new(StubProvider),
                }),
            )
            .unwrap();
        event_loop.replace_prepared_runtime(0, prepared).unwrap();
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let original = actor.effective_config().unwrap();
        let directory = tempfile::tempdir().unwrap();
        event_loop.sessions[0].coordinator.retire();
        assert!(
            event_loop
                .dispatch_directory(0, &pin_root(event_loop, 0), directory.path().to_path_buf(),)
                .is_err()
        );
        assert!(Arc::ptr_eq(&original, &actor.effective_config().unwrap()));
        assert_eq!(
            event_loop.sessions[0].app.state.projection.cwd(),
            original.context.cwd().to_string_lossy()
        );
    });
}

#[test_case("high", true ; "enabled_options")]
#[test_case("off", false ; "explicit_disabled_options")]
fn session_model_picker_commits_provider_and_options_together(thinking: &str, fast: bool) {
    use crate::components::model_picker::ModelPicker;
    use crate::model_capabilities::test_support::seeded;
    use makima_providers::{ModelSettings, ThinkingSupport};

    const MODEL: &str = "anthropic/picker-committed-model";
    const PROMPT: &str = "record picker selection";

    struct RecordingProvider(flume::Sender<(ModelId, ModelSettings)>);

    impl Provider for RecordingProvider {
        fn stream_message<'a>(
            &'a self,
            model: &'a Model,
            _messages: &'a [Message],
            _system: &'a str,
            _tools: &'a serde_json::Value,
            _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
            options: ModelSettings,
            _session_id: Option<&'a SessionRef>,
            _invocation: &'a makima_providers::Invocation,
            _delivery: makima_providers::RequestDelivery,
        ) -> makima_providers::provider::BoxFuture<
            'a,
            Result<makima_providers::StreamResponse, makima_providers::AgentError>,
        > {
            Box::pin(async move {
                self.0.send((model.id.clone(), options)).unwrap();
                std::future::pending().await
            })
        }
    }

    fn adjusted(mut model: Model) -> Model {
        model.thinking_support = Some(ThinkingSupport::Yes);
        model.fast_support = Some(FastSupport::Supported);
        model
    }

    fn finish_selection(event_loop: &mut EventLoop<'_>) {
        loop {
            let event = event_loop
                .internal_rx
                .recv_timeout(SESSION_OP_TIMEOUT)
                .unwrap();
            let done = match &event {
                InternalEvent::SessionOp {
                    result: Err(error), ..
                } => panic!("picker selection failed: {error}"),
                InternalEvent::SessionOp {
                    kind: SessionOpKind::ProviderRefreshed,
                    ..
                } => true,
                _ => false,
            };
            event_loop.handle_internal(event);
            if done {
                return;
            }
        }
    }

    with_event_loop(|event_loop| {
        let (requests, received) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(RecordingProvider(requests));
        event_loop.ctx.prepare_provider = sync_preparer(move |model| {
            Ok(PreparedProvider {
                model: adjusted(model),
                provider: Arc::clone(&provider),
            })
        });
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let before = actor.config_snapshot().unwrap();
        event_loop
            .ctx
            .catalog
            .models()
            .store(Some(Arc::new(vec![model_id(MODEL)])));
        event_loop.sync_orchestration();
        event_loop.sync_model_discovery();
        let app = &mut event_loop.sessions[0].app;
        app.model_picker = ModelPicker::new(
            Arc::clone(&app.available_models),
            Arc::new(makima_providers::test_util::offline_ids(&["anthropic"])),
            seeded(
                &[(
                    MODEL,
                    ModelCapabilities::from(&adjusted(Model::from_id(model_id(MODEL)))),
                )],
                &[],
            ),
        );
        app.run_builtin(BuiltinAction::ModelPicker);
        app.update(Msg::Paste(MODEL.split_once('/').unwrap().1.into()));
        assert_eq!(app.model_picker.highlighted_model(), Some(&model_id(MODEL)));
        app.update(Msg::Key(crate::components::key(KeyCode::Tab)));
        app.update(Msg::Paste(thinking.into()));
        app.update(Msg::Key(crate::components::key(KeyCode::Tab)));
        app.update(Msg::Key(crate::components::key(KeyCode::Right)));
        if !fast {
            app.update(Msg::Key(crate::components::key(KeyCode::Right)));
        }
        event_loop.sync_orchestration();
        let unchanged = actor.config_snapshot().unwrap();
        assert_eq!(unchanged.generation, before.generation);

        let actions = event_loop.sessions[0]
            .app
            .update(Msg::Key(crate::components::key(KeyCode::Enter)));
        let expected_thinking = thinking.parse::<DomainThinkingConfig>().unwrap();
        assert!(
            matches!(actions.as_slice(), [Action::SelectPinnedModel { target, selection }]
                if target.target.id() == root && selection.model_id() == Some(model_id(MODEL))
                    && selection.settings.thinking == Some(expected_thinking)
                    && selection.settings.fast == Some(fast))
        );
        event_loop.dispatch(0, actions);
        finish_selection(event_loop);
        drain_config_commits(&mut event_loop.sessions[0]);
        let after = actor.config_snapshot().unwrap();
        assert_eq!(after.generation, before.generation + 1);
        let runtime = &event_loop.sessions[0];
        let tracked = Arc::clone(&runtime.model_slot.load().provider) as Arc<dyn Provider>;
        assert!(Arc::ptr_eq(&after.config.provider, &tracked));
        let view = runtime.app.state.projection.fold().unwrap();
        let projected = view.scopes[&Some(root)].config.as_ref().unwrap();
        assert_eq!(runtime.app.state.projection.model(), Some(&model_id(MODEL)));
        assert_eq!(projected.model, model_id(MODEL));
        let stored = AppSession::load(runtime.id(), &event_loop.ctx.storage).unwrap();
        let stored_view = stored.latest_state().unwrap();
        assert_eq!(
            stored_view.scopes[&Some(root)].config.as_ref(),
            Some(projected)
        );
        assert_eq!(after.config.model.id, model_id(MODEL));
        let expected = after.config.model.clamp(ModelSettings {
            thinking: expected_thinking,
            fast,
        });
        assert_eq!(projected.thinking, Some(expected.thinking.into()));
        assert_eq!(projected.fast, expected.fast);
        assert_eq!(after.config.thinking, expected.thinking);
        assert_eq!(after.config.fast, expected.fast);

        event_loop.submit_text(0, PROMPT.into()).unwrap();
        assert_eq!(
            received.recv_timeout(SESSION_OP_TIMEOUT).unwrap(),
            (model_id(MODEL), expected)
        );
    });
}

#[test]
fn confirming_the_running_model_in_the_picker_saves_it_over_another_default() {
    use std::sync::atomic::AtomicUsize;

    const SAVED_MODEL: &str = "openai/saved-default-model";

    with_event_loop(|event_loop| {
        let preparations = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&preparations);
        event_loop.ctx.prepare_provider = sync_preparer(move |model| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        });
        let storage = event_loop.ctx.storage.clone();
        DefaultsStore::shared(&storage).record(Some(&model_id(SAVED_MODEL)), None);
        let running = event_loop.sessions[0].app.root_config().model.id.clone();
        assert_ne!(running, model_id(SAVED_MODEL));
        event_loop
            .ctx
            .catalog
            .models()
            .store(Some(Arc::new(vec![running.clone(), model_id(SAVED_MODEL)])));
        event_loop.sync_orchestration();
        event_loop.sync_model_discovery();
        let app = &mut event_loop.sessions[0].app;
        app.run_builtin(BuiltinAction::ModelPicker);
        app.update(Msg::Paste(running.id.to_string()));
        assert_eq!(app.model_picker.highlighted_model(), Some(&running));
        let actions = app.update(Msg::Key(crate::components::key(KeyCode::Enter)));
        assert!(matches!(
            actions.as_slice(),
            [Action::SelectPinnedModel { selection, .. }] if selection.model_id().is_none()
        ));
        let prepared = preparations.load(Ordering::SeqCst);
        event_loop.dispatch(0, actions);
        pump_until(event_loop, |_| {
            DefaultsStore::shared(&storage).current().model.as_ref() == Some(&running)
        });
        assert_eq!(preparations.load(Ordering::SeqCst), prepared);
    });
}
