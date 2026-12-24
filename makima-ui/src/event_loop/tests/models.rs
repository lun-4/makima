use super::*;
use crate::components::{Action, TEST_MODEL_PROVIDER, key};
use crate::model_id;
use makima_providers::test_util::offline_registry;
use makima_providers::{ModelInfo, ModelSelectionPatch, PreparedProvider};
use makima_storage::model::push_recent;
use test_case::test_case;

const STARTUP_MODEL_ID: &str = "tui-discovery-startup";

const RESUMED_MODEL_ID: &str = "tui-discovery-resumed";

const UNRELATED_MODEL_ID: &str = "tui-discovery-unrelated";

const BUSY_MODEL_ID: &str = "tui-discovery-busy";

const DISCOVERED_WINDOW: u32 = 524_000;

#[test_case(STARTUP_MODEL_ID, STARTUP_MODEL_ID, true ; "startup_spec")]
#[test_case(RESUMED_MODEL_ID, RESUMED_MODEL_ID, true ; "resumed_spec")]
#[test_case(STARTUP_MODEL_ID, UNRELATED_MODEL_ID, false ; "unrelated_spec_is_unchanged")]
fn models_discovered_refreshes_live_context_window(
    session_model: &str,
    discovered: &str,
    refreshed: bool,
) {
    let (models, providers) = discovery_providers();
    let discovery_model = |id: &str| ModelId::new(DISCOVERY_PROVIDER, id);
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            let startup = providers.model(&discovery_model(STARTUP_MODEL_ID)).unwrap();
            harness.ctx.as_mut().unwrap().model_slot =
                ProviderSlot::new(startup, Arc::new(StubProvider)).0;
            let resumed = (session_model != STARTUP_MODEL_ID).then(|| PreparedProvider {
                model: providers.model(&discovery_model(session_model)).unwrap(),
                provider: Arc::new(StubProvider),
            });
            harness
                .ctx()
                .spawn_runtime_with_provider(harness.session(), resumed)
                .unwrap()
        },
        |event_loop| {
            let runtime = &event_loop.sessions[0];
            let before = runtime.config().unwrap();
            assert_eq!(before.model.id, discovery_model(session_model));
            assert_ne!(before.model.context_window, DISCOVERED_WINDOW);
            let identity = runtime.model_slot.load().provider.identity();
            discover_window(&models, &providers, discovered);

            event_loop.sync_orchestration();
            smol::block_on(
                event_loop
                    .ctx
                    .catalog
                    .apply(Vec::new(), Some(DISCOVERY_PROVIDER.into())),
            );
            event_loop.handle_internal(InternalEvent::ModelsDiscovered);
            let mut awaiting = refreshed;
            while awaiting {
                let event = event_loop.internal_rx.recv().unwrap();
                awaiting = !matches!(event, InternalEvent::ModelRediscovered { .. });
                event_loop.handle_internal(event);
            }

            let runtime = &event_loop.sessions[0];
            if refreshed {
                let commit = smol::block_on(runtime.config_commits.recv_async()).unwrap();
                assert_eq!(commit.config.model.context_window, DISCOVERED_WINDOW);
            }
            let window = |model: &Model| model.context_window == DISCOVERED_WINDOW;
            assert_eq!(window(&runtime.config().unwrap().model), refreshed);
            let slot = runtime.model_slot.load();
            assert_eq!(window(&slot.model), refreshed);
            assert_eq!(slot.provider.identity(), identity);
            assert_eq!(window(&event_loop.ctx.model_slot.load().model), refreshed);
        },
    );
}

#[test_case(true ; "idle_guard")]
#[test_case(false ; "session_lease")]
fn busy_discovery_refresh_applies_once_released(idle_guard: bool) {
    let (models, providers) = discovery_providers();
    let model = ModelId::new(DISCOVERY_PROVIDER, BUSY_MODEL_ID);
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            let startup = providers.model(&model).unwrap();
            harness.ctx.as_mut().unwrap().model_slot =
                ProviderSlot::new(startup, Arc::new(StubProvider)).0;
            harness
                .ctx()
                .spawn_runtime_with_provider(harness.session(), None)
                .unwrap()
        },
        |event_loop| {
            event_loop.sync_orchestration();
            discover_window(&models, &providers, BUSY_MODEL_ID);
            let runtime = &event_loop.sessions[0];
            let (manager, root) = runtime.handles.manager_and_root();
            let guard = idle_guard.then(|| manager.actor(root).unwrap().prepare_idle().unwrap());
            let lease = (!idle_guard).then(|| {
                runtime
                    .coordinator
                    .reserve_transaction(CheckpointPublication::default())
                    .unwrap()
            });
            let mut refresh = Box::pin(
                event_loop
                    .ctx
                    .catalog
                    .apply(Vec::new(), Some(DISCOVERY_PROVIDER.into())),
            );

            assert!(smol::block_on(futures_lite::future::poll_once(&mut refresh)).is_none());
            drop((guard, lease));
            smol::block_on(refresh);

            let window = runtime.config().unwrap().model.context_window;
            assert_eq!(window, DISCOVERED_WINDOW);
        },
    );
}

/// Discovery reports {model_id} with the discovered window.
fn discover_window(models: &DiscoveredModels, providers: &ProviderRegistry, model_id: &str) {
    *models.lock().unwrap() = vec![makima_providers::ModelInfo {
        context_window: Some(DISCOVERED_WINDOW),
        ..makima_providers::ModelInfo::id_only(model_id.into())
    }];
    smol::block_on(providers.fetch_all(&ModelPolicy::default(), false, |_| {}));
}

#[test]
fn login_refresh_reprepares_the_originating_session() {
    const FOCUSED: &str = "anthropic/claude-sonnet-4-6";
    const BACKGROUND: &str = "anthropic/claude-opus-4-6";
    const PROVIDER: &str = "anthropic";

    with_event_loop(|event_loop| {
        for model in [FOCUSED, BACKGROUND] {
            let runtime = event_loop
                .ctx
                .spawn_runtime_with_provider(
                    AppSession::new(model_id(model), &event_loop.ctx.workspace_cwd),
                    Some(PreparedProvider {
                        model: Model::from_id(model_id(model)),
                        provider: Arc::new(StubProvider),
                    }),
                )
                .unwrap();
            event_loop.push_runtime(runtime);
        }
        let (prepared_tx, prepared_rx) = flume::unbounded();
        event_loop.ctx.prepare_provider = sync_preparer(move |requested| {
            prepared_tx.send(requested.id.clone()).unwrap();
            Ok(PreparedProvider {
                model: requested.clone(),
                provider: Arc::new(StubProvider),
            })
        });
        event_loop.set_focused(1);
        event_loop.dispatch(
            2,
            vec![Action::RefreshProvider {
                slug: PROVIDER.into(),
            }],
        );
        assert_eq!(
            prepared_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            model_id(BACKGROUND)
        );
    });
}

#[test]
fn startup_draws_and_quits_while_saved_model_is_preparing() {
    let (started_tx, started) = flume::bounded(1);
    let (release, gate) = flume::bounded::<()>(1);
    let (finished_tx, finished) = flume::bounded(1);
    let (keys, input) = flume::unbounded();
    let worker = std::thread::spawn(move || {
        let mut harness = RuntimeHarness::new();
        let mut session = harness.session();
        session.model = model_id(PREPARED_MODEL);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        let ctx = harness.ctx.take().unwrap();
        session.save(&ctx.storage).unwrap();
        let prepare: ModelPreparer = Arc::new(move |model| {
            let gate = gate.clone();
            let started = started_tx.clone();
            Box::pin(async move {
                if model == model_id(PREPARED_MODEL) {
                    started.send(()).unwrap();
                    let _ = gate.recv_async().await;
                }
                Ok(PreparedProvider {
                    model: Model::from_id(model),
                    provider: Arc::new(StubProvider),
                })
            })
        });
        let mut terminal = test_tty();
        let event_loop = EventLoop::new_with(
            &mut terminal,
            EventLoopParams {
                cwd: PathBuf::from(ctx.workspace_cwd),
                model: ctx.model_slot.load().model.clone(),
                needs_login: false,
                explicit_model: false,
                commands: Vec::new(),
                sessions: StartupSessions::Open(Box::new(session)),
                focused: 0,
                startup_warnings: Vec::new(),
                storage: ctx.storage,
                config: ctx.config,
                ui_config: ctx.ui_config,
                input_history_size: ctx.input_history_size,
                permissions: ctx.permissions,
                timeouts: ctx.timeouts,
                exit_on_done: false,
                command_registry: makima_commands::CommandRegistry::new(),
                session_picker: false,
                keymap_reader: ctx.keymap_reader,
                hint_reader: ctx.hint_reader,
                bar_reader: ctx.bar_reader,
                toast_reader: ctx.toast_reader,
                ui_action_rx: harness._host.ui_action_rx(),
                lua_event_handle: ctx.lua_event_handle,
                model_policy: ctx.model_policy,
                providers: ctx.providers,
                session_defaults: ctx.session_defaults,
                project_config: ctx.project_config,
                trust_question: None,
                startup_notice: None,
                system_prompt_override: None,
                append_system_prompt: None,
            },
            prepare,
            || InputReader::from_receiver(input),
        )
        .unwrap();
        assert_eq!(
            event_loop.sessions[0].app.root_config().model.id,
            model_id(PREPARED_MODEL)
        );
        let report = event_loop.run(None).unwrap();
        finished_tx
            .send((report.exit, terminal.get_frame().count()))
            .unwrap();
    });
    let preparing = started.recv_timeout(PUMP_TIMEOUT);
    let _ = keys.send(Event::Key(KeyEvent::new(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
    )));
    let result = finished.recv_timeout(PUMP_TIMEOUT);
    drop(release);
    drop(keys);
    worker.join().unwrap();
    preparing.unwrap();
    let (exit, frames) = result.unwrap();
    assert_eq!(exit, ExitRequest::Success);
    assert!(frames > 0);
}

#[test]
fn gated_tab_open_prepare_keeps_loop_running_then_opens_tab() {
    with_event_loop(|event_loop| {
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        event_loop.ctx.prepare_provider = prepare;
        assert_ne!(
            event_loop.ctx.model_slot.load().model.id,
            model_id(PREPARED_MODEL)
        );
        let mut stored = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        stored.push_message(Message::user(STARTUP_PROMPT.into()));
        stored.save(&event_loop.ctx.storage).unwrap();
        event_loop.sessions[0]
            .app
            .input_box
            .set_input(STARTUP_PROMPT.into());

        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::Focus {
                id: stored.id.to_string(),
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !started.is_empty());
        started.recv().unwrap();
        let _ = event_loop.tick();
        assert!(reply_rx.is_empty());
        assert!(event_loop.position(stored.id).is_none());

        release.send(()).unwrap();
        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap().unwrap(), json!(true));
        let index = event_loop.position(stored.id).unwrap();
        assert_eq!(event_loop.focused, index);
        assert_eq!(event_loop.sessions.len(), 2);
        assert_eq!(
            event_loop.sessions[index].model_slot.load().model.id,
            model_id(PREPARED_MODEL)
        );
    });
}

#[test]
fn startup_provider_preparation_saves_no_defaults() {
    with_event_loop(|event_loop| {
        let pending = Arc::new(PendingProvider::default());
        let runtime = event_loop
            .ctx
            .spawn_runtime_with_provider(
                AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd),
                Some(PreparedProvider {
                    model: Model::from_id(model_id(PREPARED_MODEL)),
                    provider: Arc::clone(&pending) as Arc<dyn Provider>,
                }),
            )
            .unwrap();
        let index = event_loop.push_runtime(runtime);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let seeded = actor.effective_config().unwrap();
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        StartupPrepare {
            model: model_id(PREPARED_MODEL),
            pending,
            root: false,
            targets: vec![(
                event_loop.sessions[index].id(),
                PreparedProvider {
                    model: seeded.model.clone(),
                    provider: Arc::clone(&seeded.provider),
                },
            )],
        }
        .spawn(prepare, event_loop.internal_tx.clone())
        .detach();
        started.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        release.send(()).unwrap();
        pump_until(event_loop, |_| {
            !Arc::ptr_eq(
                &actor.effective_config().unwrap().provider,
                &seeded.provider,
            )
        });
        let store = DefaultsStore::shared(&event_loop.ctx.storage);
        assert_eq!(store.current(), SavedDefaults::default());
        store.persist().unwrap();
        assert_eq!(read_model(&event_loop.ctx.storage), None);
        assert_eq!(read_prefs(&event_loop.ctx.storage).default_thinking, None);
        shutdown_manager(&manager);
    });
}

#[test]
fn resumed_session_uses_its_stored_model_and_provider() {
    const STORED_MODEL: &str = "openai/gpt-5";

    let mut harness = RuntimeHarness::new();
    harness.ctx.as_mut().unwrap().prepare_provider = sync_preparer(|model| {
        Ok(PreparedProvider {
            model,
            provider: Arc::new(FocusedProvider),
        })
    });
    assert_ne!(
        harness.ctx().model_slot.load().model.id,
        model_id(STORED_MODEL)
    );
    let mut session = harness.session();
    session.model = model_id(STORED_MODEL);
    session.push_message(Message::user("stored history".into()));
    let provider = PreparedProvider {
        model: Model::from_id(model_id(STORED_MODEL)),
        provider: Arc::new(FocusedProvider),
    };
    let runtime = harness
        .ctx()
        .spawn_runtime_with_provider(session, Some(provider))
        .unwrap();

    assert_eq!(runtime.model_slot.load().model.id, model_id(STORED_MODEL));
    assert_eq!(
        runtime.model_slot.load().provider.key_count(),
        FOCUSED_KEY_COUNT
    );
    assert_eq!(
        runtime.coordinator.read().model(),
        Some(model_id(STORED_MODEL))
    );
    let options = runtime.coordinator.read().options();
    assert_eq!(
        options
            .options
            .iter()
            .find(|option| {
                option.definition.id.as_ref() == makima_agent::session::options::MODEL_OPTION_ID
            })
            .unwrap()
            .current_value
            .as_ref(),
        STORED_MODEL
    );
    smol::block_on(
        runtime
            .coordinator
            .set_model(ModelSelectionPatch::from(model_id(STORED_MODEL))),
    )
    .unwrap();
    assert_eq!(runtime.model_slot.load().model.id, model_id(STORED_MODEL));
    release_runtime(runtime);
}

#[test_case(false; "session_prepare")]
#[test_case(true; "startup_prepare")]
fn startup_prepare_does_not_retarget_an_authoritative_runtime(root_prepare: bool) {
    const STALE_SPEC: &str = "openai/stale-startup-preparation";
    with_event_loop(|event_loop| {
        let runtime = &event_loop.sessions[0];
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let current = actor.effective_config().unwrap();
        let target = (
            runtime.id(),
            PreparedProvider {
                model: current.model.clone(),
                provider: Arc::clone(&current.provider),
            },
        );
        assert_ne!(current.model.id, model_id(STALE_SPEC));
        event_loop.complete_startup_prepare(
            model_id(STALE_SPEC),
            root_prepare,
            vec![target],
            Ok(PreparedProvider {
                model: Model::from_id(model_id(STALE_SPEC)),
                provider: Arc::new(StubProvider),
            }),
            None,
        );
        let settled = smol::block_on(settled_config(&actor));
        assert_eq!(settled.model.id, current.model.id);
        assert!(Arc::ptr_eq(&settled.provider, &current.provider));
        drain_config_commits(&mut event_loop.sessions[0]);
        assert_eq!(
            event_loop.sessions[0].app.root_config().model.id,
            current.model.id
        );
    });
}

#[test]
fn replacement_preparation_installs_the_session_provider_on_activation() {
    const REPLACEMENT_MODEL: &str = "ollama/hf:test-model";

    let harness = RuntimeHarness::new();
    let previous_provider = harness.ctx().model_slot.load().provider.identity();
    let mut session = harness.session();
    session.model = model_id(REPLACEMENT_MODEL);
    let provider = PreparedProvider {
        model: Model::from_id(model_id(REPLACEMENT_MODEL)),
        provider: Arc::new(StubProvider),
    };
    let prepared = harness
        .ctx()
        .prepare_runtime_with_provider(session, Some(provider))
        .unwrap();
    let runtime = prepared.activate(&harness.ctx().model_slot, None).unwrap();
    let installed = harness.ctx().model_slot.load();

    assert_eq!(
        runtime.app.root_config().model.id,
        model_id(REPLACEMENT_MODEL)
    );
    assert_eq!(installed.model.id, model_id(REPLACEMENT_MODEL));
    assert_ne!(installed.provider.identity(), previous_provider);

    drop(installed);
    release_runtime(runtime);
}

#[test]
fn replacement_with_unavailable_saved_model_uses_startup() {
    const INVALID_MODEL: &str = "unsupported-provider/test-model";

    with_event_loop(|event_loop| {
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model_id(INVALID_MODEL), &event_loop.ctx.workspace_cwd);
        session.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.bring_up(RuntimeTarget::Open { reply: reply_tx }, session.clone());
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        let runtime = &event_loop.sessions[event_loop.position(session.id).unwrap()];
        assert_eq!(runtime.config().unwrap().model.id, startup);
        assert!(
            runtime
                .app
                .state
                .warnings
                .iter()
                .any(|warning| warning.contains(INVALID_MODEL))
        );
    });
}

#[test]
fn saved_provider_preparation_failure_uses_startup_without_retrying() {
    const PREPARE_FAILURE: &str = "test provider unavailable";
    with_event_loop(|event_loop| {
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let (attempt_tx, attempts) = flume::unbounded();
        event_loop.ctx.prepare_provider = Arc::new(move |model| {
            attempt_tx.send(model).unwrap();
            Box::pin(async { Err(ConfigChangeError::from(PREPARE_FAILURE)) })
        });
        let mut session = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        session.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.bring_up(RuntimeTarget::Open { reply: reply_tx }, session.clone());
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        let runtime = &event_loop.sessions[event_loop.position(session.id).unwrap()];
        assert_eq!(runtime.config().unwrap().model.id, startup);
        assert!(runtime.app.state.warnings.iter().any(|warning| {
            warning.contains(PREPARED_MODEL) && warning.contains(PREPARE_FAILURE)
        }));
        assert_eq!(attempts.try_recv().unwrap(), model_id(PREPARED_MODEL));
        assert!(attempts.is_empty());
    });
}

fn popup_begins_with(event_loop: &EventLoop<'_>, model: &ModelId) -> bool {
    let palette = &event_loop.sessions[0].app.command_palette;
    let rows = palette.argument_match_items();
    rows.first()
        .is_some_and(|row| *row.insertion == *model.to_string())
}

/// Runs {test} with the `/model ` popup open. {test} gets the model an earlier
/// run stored as recent, which is the first row, and one that was never used.
fn with_model_popup(test: impl FnOnce(&mut EventLoop<'_>, &ModelId, &ModelId)) {
    let models = ["last-run", "switched", "unused"].map(|id| ModelId::new(TEST_MODEL_PROVIDER, id));
    let [last_run, switched, _] = &models;
    let infos = models
        .iter()
        .map(|model| ModelInfo::id_only(model.id.to_string()))
        .collect();
    let providers = Arc::new(offline_registry(vec![(TEST_MODEL_PROVIDER, infos)]));
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            push_recent(&harness.ctx().storage, last_run).unwrap();
            harness.runtime(harness.session())
        },
        |event_loop| {
            for character in "/model ".chars() {
                event_loop.handle_input(Event::Key(key(KeyCode::Char(character))));
            }
            pump_until(event_loop, |event_loop| {
                popup_begins_with(event_loop, last_run)
            });
            test(event_loop, last_run, switched);
        },
    );
}

/// The popup reads the recents the model picker does, so its order survives a
/// restart and follows a switch that lands while it is open.
#[test]
fn model_popup_begins_with_the_last_used_model() {
    with_model_popup(|event_loop, _, switched| {
        event_loop.handle_action(0, Action::ChangeModel(switched.clone()));
        pump_until(event_loop, |event_loop| {
            popup_begins_with(event_loop, switched)
        });
    });
}

#[test_case(|event_loop, _| event_loop.sync_model_discovery() ; "model_discovery")]
#[test_case(|event_loop, model| event_loop.sessions[0].app.record_recent_model(model) ; "recent_models")]
fn refresh_between_keys_keeps_the_chosen_model(refresh: fn(&mut EventLoop<'_>, &ModelId)) {
    let unused = ModelId::new(TEST_MODEL_PROVIDER, "unused");
    with_model_popup(|event_loop, _, switched| {
        for code in [KeyCode::Down, KeyCode::Enter] {
            event_loop.handle_input(Event::Key(key(code)));
            refresh(event_loop, &unused);
            pump_until(event_loop, |event_loop| {
                let palette = &event_loop.sessions[0].app.command_palette;
                !palette.is_active() || palette.has_argument_selectable()
            });
        }
        event_loop.handle_input(Event::Key(key(KeyCode::Enter)));

        assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), "");
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].config().unwrap().model.id == *switched
        });
    });
}
