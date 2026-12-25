use super::*;
use makima_agent::ModeId;
use makima_agent::session::recovery::{OpenSessionError, continuation_notice};
use makima_commands::{CommandOutcome, InputDispatch};
use makima_domain::{ModelSelectionPatch, ModelSettingsPatch};
use makima_lua::test_support::PluginHostTestExt;
use makima_providers::PreparedProvider;
use makima_storage::session_state::{StoredCall, StoredCallOp};
use makima_storage::sessions::{SessionError, journal_records};
use makima_storage::store::fault::FaultStore;
use makima_storage::store::install;
use test_case::test_case;

use super::super::lifecycle::{LOAD_FOCUS_ACTION, LOAD_PLANNING_ACTION, LOAD_SESSION_FAILED};
use super::super::runtime::{disconnected_flash, session_store_disconnected};
use crate::app::Mode;
use crate::model_id;

#[test_case(false; "session_picker")]
#[test_case(true; "back_to_planning")]
fn in_tui_switch_rejects_a_session_from_another_workspace(planning: bool) {
    with_event_loop(|event_loop| {
        let current = event_loop.sessions[0].id();
        let other = tempfile::tempdir().unwrap();
        let model = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model, &other.path().to_string_lossy());
        session.save(&event_loop.ctx.storage).unwrap();
        let expected = session_lock::ResumeBlock::OtherCwd(session.cwd.clone()).to_string();

        if planning {
            event_loop.back_to_planning(0, session.id);
            pump_until(event_loop, |event_loop| {
                event_loop.sessions[0].app.last_notice().is_some()
            });
            assert_eq!(
                event_loop.sessions[0].app.last_notice(),
                Some(expected.as_str())
            );
        } else {
            let (reply, result) = flume::bounded(1);
            event_loop.handle_session_request(
                SessionRequest::Focus {
                    id: session.id.to_string(),
                },
                reply,
            );
            pump_until(event_loop, |_| !result.is_empty());
            assert_eq!(result.try_recv().unwrap().unwrap_err(), expected);
        }
        assert_eq!(event_loop.sessions.len(), 1);
        assert_eq!(event_loop.sessions[event_loop.focused].id(), current);
    });
}

#[test_case(true; "back_to_planning")]
#[test_case(false; "focus")]
fn disconnected_store_notifies_when_a_stored_session_cannot_load(planning: bool) {
    with_event_loop(|event_loop| {
        let current = event_loop.sessions[0].id();
        let storage = event_loop.ctx.storage.clone();
        let model = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model, &event_loop.ctx.workspace_cwd);
        session.save(&storage).unwrap();
        let inner = storage.store().unwrap();
        let fault = Arc::new(FaultStore::new(Arc::clone(&inner)));
        fault.fail_reads(Some(StoreError::Disconnected));
        install(&storage, fault);
        let (reply, result) = flume::bounded(1);
        if planning {
            event_loop.back_to_planning(0, session.id);
        } else {
            event_loop.handle_session_request(
                SessionRequest::Focus {
                    id: session.id.to_string(),
                },
                reply,
            );
        }
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.last_notice().is_some()
        });
        install(&storage, inner);

        let expected = disconnected_flash(if planning {
            LOAD_PLANNING_ACTION
        } else {
            LOAD_FOCUS_ACTION
        });
        assert_eq!(
            event_loop.sessions[0].app.last_notice(),
            Some(expected.as_str())
        );
        if !planning {
            assert_eq!(result.try_recv().unwrap(), Err(expected));
        }
        assert_eq!(event_loop.sessions.len(), 1);
        assert_eq!(event_loop.sessions[0].id(), current);
    });
}

#[test]
fn offload_uses_supplied_storage_root_and_session_deletion() {
    const BODY: &str = "saved in the supplied state directory";
    let mut harness = RuntimeHarness::new();
    let mut session = harness.session();
    session.push_message(Message::user(BODY.into()));
    let id = session.id;
    let runtime = harness.runtime(session);
    smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
    let store = Arc::clone(runtime.handles.offload.as_ref().unwrap());
    let expected =
        makima_storage::sessions::offload_dir(&harness.ctx().storage.path().join(SESSIONS_DIR), id);
    assert_eq!(store.dir(), expected);
    let saved = store.put(BODY).unwrap();
    let artifact = store.path_of(&saved);
    assert_eq!(artifact.parent(), Some(expected.as_path()));
    assert_eq!(std::fs::read_to_string(&artifact).unwrap(), BODY);
    release_runtime(runtime);
    let storage = harness.shutdown_writer();
    AppSession::load(id, &storage).unwrap();
    AppSession::delete(id, &storage).unwrap();
    assert!(!artifact.exists());
    assert!(!expected.exists());
}

struct GatedDiskBackend {
    dir: PathBuf,
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
}

impl OffloadBackend for GatedDiskBackend {
    fn create_new(&self, name: &str, bytes: &[u8]) -> io::Result<bool> {
        self.entered.send(()).unwrap();
        self.release.recv().unwrap();
        std::fs::create_dir_all(&self.dir)?;
        std::fs::write(self.path(name), bytes)?;
        Ok(true)
    }

    fn total_bytes(&self) -> io::Result<u64> {
        Ok(0)
    }

    fn remove_all(&self) -> io::Result<()> {
        match std::fs::remove_dir_all(&self.dir) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

#[test_case(false; "offline")]
#[test_case(true; "live")]
fn session_set_title_persists_without_checkpoint(live: bool) {
    const RAW_TITLE: &str = "  renamed\n session  ";
    const TITLE: &str = "renamed session";
    with_saved_event_loop(|event_loop| {
        let storage = &event_loop.ctx.storage;
        let id = if live {
            event_loop.sessions[event_loop.focused].id()
        } else {
            let mut session = AppSession::new(
                event_loop.ctx.model_slot.load().model.id.clone(),
                &event_loop.ctx.workspace_cwd,
            );
            session.save(storage).unwrap();
            session.id
        };
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::SetTitle {
                id: id.to_string(),
                title: RAW_TITLE.into(),
            },
            reply_tx,
        );
        assert_eq!(
            reply_rx.recv_timeout(PUMP_TIMEOUT).unwrap(),
            Ok(json!(true))
        );
        if live {
            let runtime = &event_loop.sessions[event_loop.focused];
            assert_eq!(runtime.app.title(), TITLE);
            smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
        }
        assert_eq!(
            AppSession::load(id, &event_loop.ctx.storage).unwrap().title,
            TITLE
        );
    });
}

#[test_case(false; "deletion_completes")]
#[test_case(true; "ownership_loss_preserves_transcript_and_artifacts")]
fn background_deletion_drains_in_flight_offload_persistence(lose_ownership: bool) {
    const BODY: &str = "pending background session output";
    const EXISTING_BODY: &str = "referenced output retained if deletion is rejected";
    const ARTIFACT_NAME: &str = "existing-output.txt";
    with_event_loop(|event_loop| {
        let mut session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        let id = session.id;
        let dir = makima_storage::sessions::offload_dir(
            &event_loop.ctx.storage.path().join(SESSIONS_DIR),
            id,
        );
        let artifact = dir.join(ARTIFACT_NAME);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&artifact, EXISTING_BODY).unwrap();
        session.push_message(Message::observation(artifact.display().to_string()));
        session.save(&event_loop.ctx.storage).unwrap();
        let (entered_tx, entered_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        let store = Arc::new(OffloadStore::new(Box::new(GatedDiskBackend {
            dir: dir.clone(),
            entered: entered_tx,
            release: release_rx,
        })));
        let prepared = event_loop
            .ctx
            .prepare_runtime_with_options(
                session,
                None,
                PrepareOptions {
                    offload: Some(Arc::clone(&store)),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let runtime = prepared.activate(&event_loop.ctx.model_slot, None).unwrap();
        event_loop.push_runtime(runtime);
        let worker = std::thread::spawn({
            let store = Arc::clone(&store);
            move || store.put(BODY)
        });
        entered_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        let (reply_tx, reply_rx) = flume::unbounded();
        event_loop.handle_session_request(SessionRequest::Delete { id: id.to_string() }, reply_tx);
        assert!(event_loop.position(id).is_none());
        assert!(matches!(store.put(BODY), Err(OffloadError::Closed)));
        assert!(reply_rx.is_empty());
        assert!(AppSession::load(id, &event_loop.ctx.storage).is_ok());
        assert!(
            session_lock::claim(&event_loop.ctx.storage, &id)
                .unwrap()
                .is_none()
        );
        assert_eq!(std::fs::read_to_string(&artifact).unwrap(), EXISTING_BODY);
        if lose_ownership {
            hand_lease_to_another_process(&event_loop.ctx.storage, &id);
            assert!(session_lock::open_elsewhere(&event_loop.ctx.storage, &id).unwrap());
        }
        release_tx.send(()).unwrap();
        let saved = worker.join().unwrap().unwrap();
        let reply = reply_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        if lose_ownership {
            assert!(reply.is_err());
            let stored = AppSession::load(id, &event_loop.ctx.storage).unwrap();
            assert_eq!(
                stored.messages()[0].user_text(),
                Some(artifact.display().to_string().as_str())
            );
            assert_eq!(std::fs::read_to_string(&artifact).unwrap(), EXISTING_BODY);
            assert_eq!(
                std::fs::read_to_string(store.path_of(&saved)).unwrap(),
                BODY
            );
        } else {
            assert_eq!(reply, Ok(json!(true)));
            assert!(AppSession::load(id, &event_loop.ctx.storage).is_err());
            assert!(!dir.exists());
        }
        assert!(matches!(store.put(BODY), Err(OffloadError::Closed)));
    });
}

#[test_case(false; "last_session")]
#[test_case(true; "next_session")]
fn deleting_the_focused_session_leaves_a_live_session(next: bool) {
    with_event_loop(|event_loop| {
        let original = event_loop.sessions[0].id();
        if next {
            let mut session = AppSession::new(
                event_loop.ctx.model_slot.load().model.id.clone(),
                &event_loop.ctx.workspace_cwd,
            );
            session.save(&event_loop.ctx.storage).unwrap();
            let runtime = event_loop.ctx.spawn_active_runtime(session).unwrap();
            let idx = event_loop.push_runtime(runtime);
            event_loop.set_focused(idx);
        }
        let id = event_loop.sessions[event_loop.focused].id();
        // The last tab is blank, so its session was never saved.
        assert_eq!(AppSession::load(id, &event_loop.ctx.storage).is_ok(), next);

        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(SessionRequest::Delete { id: id.to_string() }, reply_tx);
        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap(), Ok(json!(true)));

        assert_eq!(event_loop.sessions.len(), 1);
        let live_id = event_loop.sessions[event_loop.focused].id();
        assert_ne!(live_id, id);
        if next {
            assert_eq!(live_id, original);
        }

        let (live_tx, live_rx) = flume::bounded(1);
        event_loop.handle_session_request(SessionRequest::Live, live_tx);
        let rows = live_rx.recv_timeout(PUMP_TIMEOUT).unwrap().unwrap();
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], json!(live_id.to_string()));
        assert_eq!(rows[0]["focused"], json!(true));

        assert!(matches!(
            AppSession::load(id, &event_loop.ctx.storage),
            Err(SessionError::Storage(StorageError::NotFound(_)))
        ));
        let lease = session_lock::claim(&event_loop.ctx.storage, &id)
            .unwrap()
            .expect("deleted session lock released");
        lease.release().unwrap();
    });
}

#[test]
fn background_deletion_lease_failure_cancels_and_drains_active_turn() {
    use makima_agent::actor::ActorLifecycle;

    const PROMPT: &str = "hold the background turn";
    const BODY: &str = "retained output after lease failure";

    struct TurnDrop(Arc<AtomicBool>);

    impl Drop for TurnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    struct GatedProvider {
        entered: flume::Sender<()>,
        release: flume::Receiver<()>,
        dropped: Arc<AtomicBool>,
    }

    impl Provider for GatedProvider {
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
            Box::pin(async move {
                let _turn_drop = TurnDrop(Arc::clone(&self.dropped));
                self.entered.send(()).unwrap();
                self.release.recv_async().await.unwrap();
                std::future::pending().await
            })
        }
    }

    with_event_loop(|event_loop| {
        let mut session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        let id = session.id;
        session.save(&event_loop.ctx.storage).unwrap();
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (_release_tx, release_rx) = flume::bounded(1);
        let dropped = Arc::new(AtomicBool::new(false));
        let mut runtime = event_loop
            .ctx
            .spawn_runtime_with_provider(
                session,
                Some(PreparedProvider {
                    model: model_named("test-model"),
                    provider: Arc::new(GatedProvider {
                        entered: entered_tx,
                        release: release_rx,
                        dropped: Arc::clone(&dropped),
                    }),
                }),
            )
            .unwrap();
        let store = Arc::clone(runtime.handles.offload.as_ref().unwrap());
        let saved = store.put(BODY).unwrap();
        let artifact = store.path_of(&saved);
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let Some(SessionLockState::Held(lease)) = runtime.session_lock.take() else {
            panic!("expected held session lock");
        };
        let (completion_tx, completion_rx) = flume::bounded(1);
        assert!(
            completion_tx
                .send(HeartbeatCompletion {
                    result: Ok(session_lock::LockBeat::Lost),
                    lease: Some(lease),
                    deleted: false,
                })
                .is_ok()
        );
        runtime.session_lock = Some(SessionLockState::InFlight(completion_rx));
        let index = event_loop.push_runtime(runtime);
        event_loop.submit_text(index, PROMPT.into()).unwrap();
        entered_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        assert!(actor.snapshot().active_turn.is_some());
        assert!(!dropped.load(Ordering::Acquire));

        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(SessionRequest::Delete { id: id.to_string() }, reply_tx);
        assert!(event_loop.position(id).is_none());
        assert_eq!(
            reply_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            Err(LOCK_LOST_MSG.into())
        );
        assert!(dropped.load(Ordering::Acquire));
        let snapshot = actor.snapshot();
        assert_eq!(snapshot.lifecycle, ActorLifecycle::Shutdown);
        assert!(snapshot.active_turn.is_none());
        assert!(matches!(
            snapshot.latest,
            Some(TurnOutcome::Cancelled { .. })
        ));
        let node = manager.node(root).unwrap();
        assert_eq!(
            node.residency,
            makima_agent::manager::AgentResidency::Dormant
        );
        let retained = node.actor.as_ref().expect("retained shutdown snapshot");
        assert_eq!(retained.lifecycle, ActorLifecycle::Shutdown);
        assert!(retained.active_turn.is_none());
        assert_eq!(retained.queued, 0);
        assert!(manager.lookup(root).unwrap().validate_live().is_err());
        assert!(manager.actor(root).is_err());
        assert!(manager.runner_finished(root).unwrap());
        assert!(matches!(
            actor.submit(
                makima_agent::AgentInput::new(PROMPT.into(), Vec::new()),
                None,
                PROMPT.into(),
                Default::default(),
            ),
            Err(makima_agent::ActorError::Shutdown)
        ));
        for node in manager.snapshot() {
            assert_eq!(
                node.residency,
                makima_agent::manager::AgentResidency::Dormant
            );
            assert!(manager.runner_finished(node.agent_id).unwrap());
            assert!(
                manager
                    .lookup(node.agent_id)
                    .unwrap()
                    .validate_live()
                    .is_err()
            );
            if let Some(actor) = node.actor {
                assert_eq!(actor.lifecycle, ActorLifecycle::Shutdown);
                assert!(actor.active_turn.is_none());
                assert_eq!(actor.queued, 0);
            }
        }
        assert!(AppSession::load(id, &event_loop.ctx.storage).is_ok());
        assert_eq!(std::fs::read_to_string(&artifact).unwrap(), BODY);
        assert!(matches!(store.put(BODY), Err(OffloadError::Closed)));
    });
}

#[test]
fn new_session_inherits_focused_model_and_provider() {
    const FOCUSED_MODEL: &str = "openai/gpt-5";

    let harness = RuntimeHarness::new();
    let focused_model = Model::from_id(model_id(FOCUSED_MODEL));
    let (focused_slot, _) = ProviderSlot::new(focused_model, Arc::new(FocusedProvider));

    let (session, provider) = new_session_from_slot(&focused_slot, "/tmp");
    assert_eq!(provider.provider.key_count(), FOCUSED_KEY_COUNT);
    let runtime = harness
        .ctx()
        .spawn_runtime_with_provider(session, Some(provider))
        .unwrap();

    let runtime_slot = runtime.model_slot.load();
    assert_eq!(runtime_slot.model.id, model_id(FOCUSED_MODEL));
    assert_eq!(
        runtime.coordinator.read().model(),
        Some(model_id(FOCUSED_MODEL))
    );
    drop(runtime_slot);
    release_runtime(runtime);
}

#[test_case("/model anthropic/claude-opus-4-6 thinking=high fast=false"; "trailing_options")]
#[test_case("/model anthropic/claude-opus-4-6{thinking=high,fast=false}"; "embedded_options")]
fn live_session_requests_remain_independent_during_changes_and_restore(command: &str) {
    use makima_providers::{ModelSettings, Role, StopReason, StreamResponse};

    const FIRST: &str = "anthropic/claude-opus-4-6";
    const SECOND: &str = "openai/gpt-5";
    const THIRD: &str = "anthropic/claude-sonnet-4-6";
    const PROMPT: &str = "request isolation";
    const RESPONSE: &str = "complete";

    struct RecordingProvider {
        name: &'static str,
        requests: flume::Sender<(&'static str, ModelId, ModelSettings)>,
        release: flume::Receiver<()>,
    }

    impl Provider for RecordingProvider {
        fn stream_message<'a>(
            &'a self,
            model: &'a Model,
            _messages: &'a [Message],
            _system: &'a str,
            _tools: &'a serde_json::Value,
            _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
            opts: ModelSettings,
            _session_id: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> makima_providers::provider::BoxFuture<
            'a,
            Result<StreamResponse, makima_providers::AgentError>,
        > {
            Box::pin(async move {
                self.requests
                    .send((self.name, model.id.clone(), opts))
                    .unwrap();
                self.release.recv_async().await.unwrap();
                Ok(StreamResponse {
                    message: Message {
                        role: Role::Assistant,
                        content: vec![makima_providers::ContentBlock::Text {
                            text: RESPONSE.into(),
                        }],
                        ..Message::user(String::new())
                    },
                    usage: TokenUsage::default(),
                    stop_reason: Some(StopReason::EndTurn),
                })
            })
        }
    }

    fn model(id: ModelId) -> Model {
        let mut model = Model::from_id(id);
        model.fast_support = Some(FastSupport::Supported);
        model.thinking_support = Some(makima_providers::ThinkingSupport::Yes);
        model
    }

    fn send(event_loop: &mut EventLoop<'_>, index: usize) {
        event_loop.submit_text(index, PROMPT.into()).unwrap();
    }

    with_event_loop(|event_loop| {
        let (requests_tx, requests_rx) = flume::unbounded();
        let mut releases = Vec::new();
        for spec in [FIRST, SECOND] {
            let (release, gate) = flume::unbounded();
            releases.push(release);
            let mut session = AppSession::new(model_id(spec), &event_loop.ctx.workspace_cwd);
            session.meta.thinking = Some(DomainThinkingConfig::Off.into());
            session.meta.fast = spec == FIRST;
            let runtime = event_loop
                .ctx
                .spawn_runtime_with_provider(
                    session,
                    Some(PreparedProvider {
                        model: model(model_id(spec)),
                        provider: Arc::new(RecordingProvider {
                            name: spec,
                            requests: requests_tx.clone(),
                            release: gate,
                        }),
                    }),
                )
                .unwrap();
            event_loop.push_runtime(runtime);
        }
        let first = event_loop.sessions[1].handles.manager_and_root();
        let first = first.0.actor(first.1).unwrap();
        let original = first.effective_config().unwrap();
        let expected = |spec: &str, fast| {
            model(model_id(spec)).clamp(ModelSettings {
                thinking: DomainThinkingConfig::Off,
                fast,
            })
        };
        let changed = |fast| {
            model(model_id(FIRST)).clamp(ModelSettings {
                thinking: DomainThinkingConfig::Effort(makima_providers::Effort::High),
                fast,
            })
        };
        assert_ne!(changed(false), expected(FIRST, false));
        send(event_loop, 1);
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            (FIRST, model_id(FIRST), expected(FIRST, true))
        );
        send(event_loop, 2);
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            (SECOND, model_id(SECOND), expected(SECOND, false))
        );

        let (changed_release, changed_gate) = flume::unbounded();
        let (restored_release, restored_gate) = flume::unbounded();
        event_loop.ctx.prepare_provider = sync_preparer(move |requested| {
            let (name, release) = if requested.id == model_id(FIRST) {
                ("changed", changed_gate.clone())
            } else if requested.id == model_id(THIRD) {
                ("restored", restored_gate.clone())
            } else {
                panic!("unexpected provider preparation: {}", requested.id)
            };
            Ok(PreparedProvider {
                model: model(requested.id),
                provider: Arc::new(RecordingProvider {
                    name,
                    requests: requests_tx.clone(),
                    release,
                }),
            })
        });
        event_loop.set_focused(2);
        event_loop.sync_orchestration();
        let command_target = event_loop.sessions[2].app.command_target.clone();
        let dispatch = event_loop
            .ctx
            .command_runtime
            .registry
            .dispatch_input(&command_target, command.into());
        let dispatch = smol::spawn(dispatch);
        let command = event_loop
            .ctx
            .command_runtime
            .recv_timeout_for_test(RUNTIME_SHUTDOWN_TIMEOUT)
            .unwrap();
        event_loop.set_focused(1);
        event_loop.handle_command(command);
        smol::block_on(dispatch);
        let _ = event_loop.tick();
        releases[1].send(()).unwrap();
        send(event_loop, 2);
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            ("changed", model_id(FIRST), changed(false))
        );

        event_loop.set_focused(2);
        event_loop.sync_orchestration();
        let dispatch = smol::spawn(
            event_loop
                .ctx
                .command_runtime
                .registry
                .dispatch_input(&command_target, "/model fast=true".into()),
        );
        let command = event_loop
            .ctx
            .command_runtime
            .recv_timeout_for_test(RUNTIME_SHUTDOWN_TIMEOUT)
            .unwrap();
        event_loop.set_focused(1);
        event_loop.handle_command(command);
        assert!(matches!(
            smol::block_on(dispatch),
            makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Completed)
        ));
        changed_release.send(()).unwrap();
        send(event_loop, 2);
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            ("changed", model_id(FIRST), changed(true))
        );

        let saved = Some(StoredThinking::Effort {
            level: Effort::High,
        });
        assert_eq!(
            DefaultsStore::shared(&event_loop.ctx.storage)
                .current()
                .thinking,
            saved
        );
        let mut stored = AppSession::new(model_id(THIRD), &event_loop.ctx.workspace_cwd);
        stored.push_message(Message::user(PROMPT.into()));
        stored.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::Focus {
                id: stored.id.to_string(),
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap().unwrap(), json!(true));
        let _ = event_loop.tick();
        let restored_index = event_loop.position(stored.id).unwrap();
        assert_eq!(event_loop.focused, restored_index);
        assert_eq!(event_loop.sessions.len(), 4);
        assert_eq!(
            event_loop.sessions[2].app.state.projection.model(),
            Some(&model_id(FIRST))
        );
        send(event_loop, restored_index);
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            ("restored", model_id(THIRD), changed(false))
        );
        assert!(Arc::ptr_eq(&original, &first.effective_config().unwrap()));
        assert_eq!(
            event_loop.sessions[1].coordinator.read().model(),
            Some(model_id(FIRST))
        );
        assert_eq!(
            event_loop.sessions[1].model_slot.load().model.id,
            model_id(FIRST)
        );
        releases[0].send(()).unwrap();
        send(event_loop, 1);
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            (FIRST, model_id(FIRST), expected(FIRST, true))
        );
        releases[0].send(()).unwrap();
        changed_release.send(()).unwrap();
        restored_release.send(()).unwrap();
    });
}

#[test]
fn resuming_a_session_saves_nothing_as_the_defaults() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        event_loop.ctx.prepare_provider = sync_preparer(|model| {
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        });
        let mut stored = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        stored.meta.thinking = Some(StoredThinking::Effort {
            level: Effort::High,
        });
        stored.bind_root_id(AgentId::generate()).unwrap();
        stored
            .resolve_legacy_mode(
                ModeDef::default_for(ModeId::Build).stored_snapshot(&AgentMode::Build),
            )
            .unwrap();
        stored.push_message(Message::user(STARTUP_PROMPT.into()));
        stored.save(&storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::Focus {
                id: stored.id.to_string(),
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap().unwrap(), json!(true));
        let store = DefaultsStore::shared(&storage);
        assert_eq!(store.current(), SavedDefaults::default());
        store.persist().unwrap();
        assert_eq!(read_model(&storage), None);
        assert_eq!(read_prefs(&storage).default_thinking, None);
    });
}

#[test]
fn a_blank_tab_whose_saved_provider_fails_opens_on_the_startup_model() {
    const REVOKED: &str = "credentials revoked";
    with_event_loop(|event_loop| {
        event_loop.ctx.prepare_provider = sync_preparer(|_| Err(REVOKED.into()));
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), None);
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::New {
                prompt: None,
                focus: true,
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !reply_rx.is_empty());
        reply_rx.try_recv().unwrap().unwrap();
        assert_eq!(event_loop.sessions.len(), 2);
        assert_eq!(event_loop.sessions[1].app.root_config().model.id, startup);
    });
}

#[test]
fn a_tab_opened_meanwhile_spares_the_deleted_last_tab_a_replacement() {
    with_event_loop(|event_loop| {
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        event_loop.ctx.prepare_provider = prepare;
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), None);
        let deleted = event_loop.sessions[0].id();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::Delete {
                id: deleted.to_string(),
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !started.is_empty());
        started.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let other = event_loop
            .ctx
            .spawn_runtime_with_provider(
                AppSession::new(startup, &event_loop.ctx.workspace_cwd),
                None,
            )
            .unwrap();
        let other_id = other.id();
        event_loop.push_runtime(other);

        release.send(()).unwrap();
        pump_until(event_loop, |_| !reply_rx.is_empty());
        reply_rx.try_recv().unwrap().unwrap();
        assert_eq!(event_loop.sessions.len(), 1);
        assert_eq!(event_loop.sessions[0].id(), other_id);
    });
}

/// No turn tells the user about the calls, as none starts because of them.
#[test]
fn a_reopened_session_shows_that_background_calls_were_interrupted() {
    const CALL: &str = "call";
    with_event_loop(|event_loop| {
        let ctx = event_loop.ctx.clone();
        let root = AgentId::generate();
        let mut stored = AppSession::new(model_id(PREPARED_MODEL), &ctx.workspace_cwd);
        stored.bind_root_id(root).unwrap();
        stored.push_message(Message::user(STARTUP_PROMPT.into()));
        stored.push_state(StoredStateRecord {
            seq: stored.next_state_seq(),
            agent: Some(root),
            generation: 0,
            change: StateChange::BackgroundCall {
                id: MakimaId::generate(),
                op: StoredCallOp::Moved {
                    call: StoredCall {
                        tool_use_id: CALL.into(),
                        tool: CALL.into(),
                        summary: CALL.into(),
                    },
                },
            },
        });
        stored.save(&ctx.storage).unwrap();
        let mut runtime = ctx
            .prepare_runtime(AppSession::load(stored.id, &ctx.storage).unwrap())
            .and_then(|prepared| prepared.activate(&ctx.model_slot, None))
            .unwrap();

        runtime.activate_deferred();
        let notice = continuation_notice(0, 1);
        assert_eq!(
            runtime.app.notices().last(),
            notice.map(Notice::warn).as_ref()
        );
        let (manager, root) = runtime.handles.manager_and_root();
        smol::block_on(manager.wait_settled());
        let actor = manager.reference(root).actor().unwrap();
        assert!(actor.latest_ticket().is_none());
    });
}

#[test_case(false; "default_launch")]
#[test_case(true; "explicit_launch_model")]
fn new_command_starts_on_the_saved_defaults(explicit_model: bool) {
    with_event_loop(|event_loop| {
        event_loop.ctx.initial_model_override = explicit_model;
        event_loop.ctx.prepare_provider = sync_preparer(|mut model| {
            model.thinking_support = Some(makima_providers::ThinkingSupport::Yes);
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        });
        let high = StoredThinking::Effort {
            level: Effort::High,
        };
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), Some(high));
        let ended_id = event_loop.sessions[0].id();
        let carried = event_loop.sessions[0].app.root_config().model.id.clone();
        assert_ne!(carried, model_id(PREPARED_MODEL));
        let request = SessionReplacementRequest {
            session: AppSession::new(carried, &event_loop.ctx.workspace_cwd),
            kind: SessionReplacementKind::Reset { ended_id },
            provider: None,
        };
        guard_store(&event_loop.ctx.storage);
        let ui = ForbidStoreCalls::on_this_thread();
        event_loop.request_replacement(0, request);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != ended_id
        });
        drop(ui);
        let config = event_loop.sessions[0].app.root_config();
        assert_eq!(config.model.id, model_id(PREPARED_MODEL));
        assert_eq!(StoredThinking::from(config.thinking), high);
    });
}

/// A tab whose root switched model saves it; `/new` from an older tab
/// still on the startup model starts on the saved one.
#[test]
fn new_tab_starts_on_the_saved_defaults_not_the_focused_model() {
    with_event_loop(|event_loop| {
        event_loop.ctx.prepare_provider = sync_preparer(|mut model| {
            model.thinking_support = Some(makima_providers::ThinkingSupport::Yes);
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        });
        fn new_tab(event_loop: &mut EventLoop<'_>) -> usize {
            let (reply_tx, reply_rx) = flume::bounded(1);
            event_loop.handle_session_request(
                SessionRequest::New {
                    prompt: None,
                    focus: false,
                },
                reply_tx,
            );
            pump_until(event_loop, |_| !reply_rx.is_empty());
            reply_rx.try_recv().unwrap().unwrap();
            event_loop.sessions.len() - 1
        }
        let startup = event_loop.sessions[0].model_slot.load().model.id.clone();
        let switched = new_tab(event_loop);
        let high = DomainThinkingConfig::Effort(Effort::High);
        smol::block_on(
            event_loop.sessions[switched]
                .coordinator
                .set_model(ModelSelectionPatch {
                    model: model_id(PREPARED_MODEL).into(),
                    settings: ModelSettingsPatch {
                        thinking: Some(high),
                        ..Default::default()
                    },
                }),
        )
        .unwrap();
        assert_eq!(event_loop.focused, 0);
        let opened = new_tab(event_loop);
        let config = event_loop.sessions[opened]
            .handles
            .session
            .root()
            .effective_config()
            .unwrap()
            .unwrap();
        assert_eq!(config.model.id, model_id(PREPARED_MODEL));
        assert_eq!(config.thinking, high);
        assert_eq!(event_loop.sessions[0].model_slot.load().model.id, startup);
    });
}

#[test]
fn deferred_blank_tab_replacement_keeps_a_tab_that_gained_a_draft() {
    const MODEL: &str = "ollama/hf:test-model";
    const DRAFT: &str = "typed while the model was prepared";

    with_event_loop(|event_loop| {
        let current_id = event_loop.sessions[0].id();
        let session = AppSession::new(model_id(MODEL), &event_loop.ctx.workspace_cwd);
        let loaded_id = session.id;
        let (reply_tx, reply_rx) = flume::bounded(1);
        let target = RuntimeTarget::Replace {
            runtime: event_loop.sessions[0].handles.identity(),
            kind: None,
            reply: Some(reply_tx),
            saved_thinking: None,
        };
        event_loop.sessions[0].app.input_box.set_input(DRAFT.into());
        let provider = PreparedProvider {
            model: Model::from_id(model_id(MODEL)),
            provider: Arc::new(StubProvider),
        };

        event_loop.complete_bring_up(target, session, Ok(provider));
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        assert_eq!(event_loop.sessions.len(), 2);
        assert_eq!(event_loop.sessions[0].id(), current_id);
        assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), DRAFT);
        assert_eq!(event_loop.sessions[event_loop.focused].id(), loaded_id);
    });
}

#[test]
fn live_session_response_counts_committed_root_history() {
    with_event_loop_runtime(
        |harness| {
            let mut session = harness.session();
            session.push_message(Message::user(STARTUP_PROMPT.into()));
            harness.runtime(session)
        },
        |event_loop| {
            let runtime = &mut event_loop.sessions[0];
            let row = live_session_row(&runtime.app, true);
            assert_eq!(row["message_count"], 1);
            assert_eq!(row["focused"], true);
            assert_eq!(row["status"], "idle");

            runtime
                .handles
                .history
                .store(Arc::new(HistorySnapshot::new(vec![
                    Message::user(STARTUP_PROMPT.into()),
                    Message::observation(OBSERVATION.into()),
                ])));
            assert_eq!(live_session_row(&runtime.app, true)["message_count"], 1);
        },
    );
}

/// The event loop owns its sessions' histories, so it answers a plugin's
/// transcript read itself: the newest `last` of the session asked for, focused
/// or not, and the not-live error for an id it does not have.
#[test]
fn messages_request_reads_the_session_it_names() {
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    with_event_loop(|event_loop| {
        let mut session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        session.save(&event_loop.ctx.storage).unwrap();
        let runtime = event_loop.ctx.spawn_active_runtime(session).unwrap();
        let background = event_loop.push_runtime(runtime);
        assert_ne!(background, event_loop.focused);
        let runtime = &event_loop.sessions[background];
        let id = runtime.id();
        runtime
            .handles
            .history
            .store(Arc::new(HistorySnapshot::new(vec![
                Message::user(FIRST.into()),
                Message::user(SECOND.into()),
            ])));
        let (reply_tx, reply_rx) = flume::bounded(2);
        event_loop.handle_session_request(
            SessionRequest::Messages { id, last: Some(1) },
            reply_tx.clone(),
        );
        event_loop.handle_session_request(
            SessionRequest::Messages {
                id: MakimaId::generate(),
                last: None,
            },
            reply_tx,
        );

        let messages = reply_rx.try_recv().unwrap().unwrap();
        let messages = messages.as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["content"][0]["text"], SECOND);
        assert_eq!(reply_rx.try_recv().unwrap(), Err(NOT_LIVE_ERR.into()));
    });
}

/// What a new session can hold.
#[derive(Clone, Copy, PartialEq)]
enum Holding {
    Nothing,
    Draft,
    QueuedPrompt,
    Mode,
    Message,
}

/// A session is saved once a message was sent, so neither the picker nor
/// `--last` finds an empty one, and a message that still waits is not lost.
#[test_case(Holding::Nothing, false; "blank")]
#[test_case(Holding::Draft, false; "draft")]
#[test_case(Holding::QueuedPrompt, true; "queued_prompt")]
#[test_case(Holding::Mode, false; "mode")]
#[test_case(Holding::Message, true; "message")]
fn new_session_is_listed_once_it_has_a_message(holding: Holding, listed: bool) {
    const TYPED: &str = "typed into a new session";
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let _idle = (holding == Holding::QueuedPrompt).then(|| actor.prepare_idle().unwrap());
        match holding {
            Holding::Nothing => {}
            Holding::Draft => event_loop.sessions[0].app.input_box.set_input(TYPED.into()),
            Holding::QueuedPrompt => {
                event_loop.submit_text(0, TYPED.into()).unwrap();
                assert_eq!(actor.snapshot().queued, 1);
            }
            Holding::Mode => {
                event_loop.dispatch(0, vec![Action::ChangeMode(ModeId::Plan.key().into())]);
                pump_until(event_loop, |event_loop| {
                    event_loop.sessions[0].app.root_mode() == Mode::Plan
                });
            }
            Holding::Message => {
                event_loop.submit_text(0, TYPED.into()).unwrap();
                pump_until(event_loop, |event_loop| {
                    let history = event_loop.sessions[0].handles.history.load_full();
                    !history.messages.is_empty()
                });
            }
        }
        event_loop.sessions[0].app.persist_input();
        smol::block_on(manager.journal().flush()).unwrap();

        let saved = AppSession::list_all(&storage).unwrap();
        assert_eq!(saved.len(), usize::from(listed));
    });
}

#[test_case(|event_loop| { event_loop.set_focused(1); None }; "tab_change")]
#[test_case(|event_loop| Some(event_loop.remove_runtime(0)); "tab_close")]
#[test_case(|event_loop| { event_loop.store_drafts(); None }; "suspend")]
fn typing_is_saved_at_once_when_left(leave: fn(&mut EventLoop<'_>) -> Option<SessionRuntime>) {
    const DRAFT: &str = "typed a moment ago";
    with_saved_event_loop(|event_loop| {
        let id = event_loop.sessions[0].id();
        let (spare, _) = event_loop.blank_seed(None);
        let spare = event_loop.ctx.spawn_active_runtime(spare).unwrap();
        event_loop.push_runtime(spare);
        let (manager, _) = event_loop.sessions[0].handles.manager_and_root();
        event_loop.sessions[0].app.input_box.set_input(DRAFT.into());

        let closed = leave(event_loop);

        assert_eq!(manager.journal().projection().draft(None), Some(DRAFT));
        smol::block_on(manager.journal().flush()).unwrap();
        let saved = AppSession::load(id, &event_loop.ctx.storage).unwrap();
        assert_eq!(saved.meta.input_draft.as_deref(), Some(DRAFT));
        closed.into_iter().for_each(release_runtime);
    });
}

#[derive(Clone, Copy, PartialEq)]
enum Subagent {
    None,
    Finished,
    AtWork,
}

/// Lets a plugin of {host} spawn a subagent of the first tab, and waits until
/// it is as far as {subagent} says.
fn run_subagent(event_loop: &mut EventLoop<'_>, host: &PluginHost, subagent: Subagent) {
    const COMMAND: &str = "/run-subagent";
    let wait = match subagent {
        Subagent::None => return,
        Subagent::Finished => "assert(ticket:wait(ctx))",
        Subagent::AtWork => "",
    };
    host.event_handle()
        .install_orchestration_services(event_loop.orchestration.clone());
    host.load_source(
        "runs_a_subagent",
        &format!(
            r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true }}))
                    local ticket = assert(child:send(ctx, "{STARTUP_PROMPT}", {{ when = "idle" }}))
                    {wait}
                end,
            }})
            "#
        ),
    )
    .unwrap();
    event_loop.sync_orchestration();
    let dispatched = smol::block_on(
        event_loop
            .ctx
            .command_runtime
            .registry
            .dispatch_input(&event_loop.sessions[0].app.command_target, COMMAND.into()),
    );
    assert!(
        matches!(
            dispatched,
            InputDispatch::Dispatched(CommandOutcome::Completed)
        ),
        "{dispatched:?}"
    );
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let actor = manager.actor(subagent_of(&manager, root)).unwrap();
    let there = smol::block_on(poll_until(HANG_GUARD, || {
        let working = actor.snapshot().active_turn.is_some();
        (working == (subagent == Subagent::AtWork)).then_some(())
    }));
    assert!(there.is_some());
}

/// The plugin that spawned the subagent has dropped its handle, so only the
/// manager still leads to it.
#[test]
fn cancel_reaches_a_subagent_no_plugin_holds() {
    let harness = RuntimeHarness::new();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            run_subagent(event_loop, host, Subagent::AtWork);
            host.collect_garbage_for_test().unwrap();
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let child = subagent_of(&manager, root);

            manager.cancel_agent(child).unwrap();

            let outcome = smol::block_on(poll_until(HANG_GUARD, || {
                manager.actor(child).unwrap().snapshot().latest
            }));
            assert!(matches!(outcome, Some(TurnOutcome::Cancelled { .. })));
        },
    );
}

fn subagent_of(manager: &makima_agent::AgentManagerHandle, root: AgentId) -> AgentId {
    let nodes = manager.snapshot();
    let child = nodes.iter().find(|node| node.parent_id == Some(root));
    child.unwrap().agent_id
}

/// A reload hands its tabs over as snapshots and drops the old plugin host.
/// The views published last lead back to the old session, whose agents hold
/// handles of that host, and nothing of the two may keep the other. Its tasks
/// end on the executor, some after the host is gone.
#[test_case(Subagent::None; "without_subagent")]
#[test_case(Subagent::Finished; "with_a_finished_subagent")]
#[test_case(Subagent::AtWork; "with_a_subagent_at_work")]
fn reload_ends_the_old_session(subagent: Subagent) {
    let mut harness = RuntimeHarness::new();
    let _requests = (subagent == Subagent::Finished).then(|| answer_every_request(&mut harness));
    let runtime = harness.runtime(harness.session_with_message());
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    run_subagent(&mut event_loop, &harness._host, subagent);
    event_loop.publish_views();
    let old = &event_loop.sessions[0];
    let writer_lives = old.checkpoint.liveness();
    let journal = Arc::downgrade(&old.handles.manager_and_root().0.journal());
    event_loop.sessions[0].app.exit_request = ExitRequest::Reload;

    let report = event_loop.shutdown();
    assert_eq!(report.tabs.len(), 1);
    drop((report, harness));

    let ended = smol::block_on(poll_until(HANG_GUARD, || {
        (journal.strong_count() == 0 && !writer_lives()).then_some(())
    }));
    assert!(ended.is_some(), "{} still hold it", journal.strong_count());
}

fn answer_every_request(harness: &mut RuntimeHarness) -> flume::Receiver<ModelId> {
    let ctx = harness.ctx.as_mut().unwrap();
    let (requests, received) = flume::unbounded();
    let provider = AnsweringProvider {
        requests,
        usage: TokenUsage::default(),
    };
    let model = ctx.model_slot.load().model.clone();
    ctx.model_slot = ProviderSlot::new(model, Arc::new(provider)).0;
    received
}

/// The last keys before a reload are in no log yet.
#[test]
fn reload_keeps_the_draft_of_every_chat() {
    const ROOT_DRAFT: &str = "for the root";
    const CHILD_DRAFT: &str = "for the child";
    const CHILD_NAME: &str = "drafting child";
    let mut harness = RuntimeHarness::new();
    let runtime = harness.runtime(harness.session());
    let (manager, root) = runtime.handles.manager_and_root();
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    let root = manager.lookup(root).unwrap();
    let config = (*root.effective_config().unwrap().unwrap()).clone();
    let child = smol::block_on(manager.spawn_child_trusted_with_config(
        &root,
        config,
        AgentMetadata {
            transcript_key: Some(CHILD_NAME.into()),
            ..Default::default()
        },
        Vec::new(),
        None,
        |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
    ))
    .unwrap()
    .id();
    event_loop.sync_orchestration();
    event_loop.handle_input(Event::Paste(ROOT_DRAFT.into()));
    select_child_chat(&mut event_loop, child, CHILD_NAME);
    event_loop.handle_input(Event::Paste(CHILD_DRAFT.into()));
    event_loop.sessions[0].app.exit_request = ExitRequest::Reload;
    let tabs = event_loop.shutdown().tabs;

    let temp_dir = mem::replace(&mut harness._temp_dir, tempfile::tempdir().unwrap());
    let harness = RuntimeHarness::in_dir(temp_dir, PermissionsConfig::default());
    let ctx = harness.ctx();
    let model = ctx.model_slot.load().model.clone();
    let (mut runtimes, _) =
        startup::open_runtimes(ctx, StartupSessions::Reload(tabs), &model, None).unwrap();
    let mut runtime = runtimes.pop().unwrap();
    runtime.activate_deferred();
    let app = &mut runtime.app;
    assert_eq!(app.input_box.buffer.value(), ROOT_DRAFT);
    app.active_chat = app.agent_chat_index[&child];
    app.sync_focused_queue();
    assert_eq!(app.input_box.buffer.value(), CHILD_DRAFT);
    release_runtime(runtime);
}

/// Opening loads the session under its lease. What looks it up before that
/// must not hold a second copy of the history.
#[test_case(true; "back_to_planning")]
#[test_case(false; "focus")]
fn looking_up_a_stored_session_reads_no_history(planning: bool) {
    with_event_loop(|event_loop| {
        let model = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model, &event_loop.ctx.workspace_cwd);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        session.save(&event_loop.ctx.storage).unwrap();
        if planning {
            event_loop.back_to_planning(0, session.id);
        } else {
            event_loop.request_focus(session.id, flume::bounded(1).0);
        }
        let found = match event_loop.internal_rx.recv_timeout(PUMP_TIMEOUT).unwrap() {
            InternalEvent::PlanningLoaded { result, .. } => result.unwrap(),
            InternalEvent::FocusLoaded { result, .. } => result.ok().unwrap().0,
            _ => panic!("unexpected event"),
        };
        assert_eq!(found.id, session.id);
        assert!(found.messages().is_empty());
    });
}

#[test]
fn unreadable_session_says_that_it_failed_to_load() {
    with_event_loop(|event_loop| {
        let model = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model, &event_loop.ctx.workspace_cwd);
        session.save(&event_loop.ctx.storage).unwrap();
        append_unreadable_record(&event_loop.ctx.storage, session.id);
        let (reply, result) = flume::bounded(1);
        event_loop.request_focus(session.id, reply);
        pump_until(event_loop, |_| !result.is_empty());
        let error = result.try_recv().unwrap().unwrap_err();
        assert!(error.starts_with(LOAD_SESSION_FAILED), "{error}");
    });
}

/// A header has no history, so taking it over would empty the live session.
#[test]
fn header_cannot_replace_its_live_session() {
    let harness = RuntimeHarness::new();
    let session = harness.session_with_message();
    let id = session.id;
    let runtime = harness.runtime(session);
    smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
    let header = AppSession::load_header(id, &harness.ctx().storage).unwrap();
    let replacement = harness
        .ctx()
        .prepare_replacement_runtime(header, None, &runtime);
    assert!(replacement.is_err());
    release_runtime(runtime);
}

#[derive(Clone, Copy)]
enum Refused {
    OpenElsewhere,
    StoreGone,
}

/// Only a log that cannot be read is worth a new session. For any other
/// reason the last one is still there, and the user has to know why it did
/// not open.
#[test_case(Refused::OpenElsewhere; "open_elsewhere")]
#[test_case(Refused::StoreGone; "store_gone")]
fn last_session_that_is_refused_starts_no_other(refused: Refused) {
    let mut harness = RuntimeHarness::new();
    let ctx = harness.ctx();
    let storage = ctx.storage.clone();
    let mut session = harness.session_with_message();
    session.save(&storage).unwrap();
    let header = Box::new(AppSession::load_header(session.id, &storage).unwrap());
    let inner = storage.store().unwrap();
    let fault = Arc::new(FaultStore::new(Arc::clone(&inner)));
    match refused {
        Refused::OpenElsewhere => drop(claim_as_another_process(&storage, &session.id)),
        Refused::StoreGone => fault.fail_reads(Some(StoreError::Disconnected)),
    }
    let claimed = Arc::new(Mutex::new(Vec::new()));
    let claims = Arc::clone(&claimed);
    let gate = GateStore::new(fault, move |call| {
        if let GateCall::Claim(id) = call {
            claims.lock().unwrap().push(id.to_owned());
        }
        Ok(())
    });
    install(&storage, Arc::new(gate));
    let model = ctx.model_slot.load().model.clone();
    let opened = startup::open_runtimes(ctx, StartupSessions::Latest(header), &model, None);
    install(&storage, inner);
    let error = opened.err().unwrap();
    let expected = match refused {
        Refused::OpenElsewhere => {
            matches!(error.downcast_ref(), Some(OpenSessionError::Busy(_)))
        }
        Refused::StoreGone => {
            matches!(error.downcast_ref(), Some(OpenSessionError::Load(error)) if session_store_disconnected(error))
        }
    };
    assert!(expected, "{error}");
    assert_eq!(*claimed.lock().unwrap(), [session.id.to_string()]);
    harness.shutdown_writer();
}

/// `-l` must not lock the user out when this build cannot read the last
/// session. Asking for a session by its id reports the reason.
#[test_case(true; "last_session")]
#[test_case(false; "session_by_id")]
fn startup_on_an_unreadable_session(last: bool) {
    let mut harness = RuntimeHarness::new();
    let ctx = harness.ctx();
    let mut session = harness.session_with_message();
    session.save(&ctx.storage).unwrap();
    append_unreadable_record(&ctx.storage, session.id);
    let header = Box::new(AppSession::load_header(session.id, &ctx.storage).unwrap());
    let sessions = if last {
        StartupSessions::Latest(header)
    } else {
        StartupSessions::Open(header)
    };
    let model = ctx.model_slot.load().model.clone();
    let opened = startup::open_runtimes(ctx, sessions, &model, None);
    if last {
        let runtime = opened.unwrap().0.pop().unwrap();
        assert_ne!(runtime.id(), session.id);
        release_runtime(runtime);
    } else {
        let error = opened.err().unwrap();
        assert!(matches!(
            error.downcast_ref(),
            Some(OpenSessionError::Load(
                SessionError::UnreadableRecord { .. }
            ))
        ));
    }
    harness.shutdown_writer();
}

fn append_unreadable_record(storage: &StateDir, id: MakimaId) {
    const UNKNOWN_CHANGE: &str = r#"{"t":"state","d":{"seq":99,"agent":null,"generation":0,"change":{"kind":"from_later"}}}"#;
    let store = storage.store().unwrap();
    let id = id.to_string();
    let lease = store.claim(&id, std::process::id(), None).unwrap().unwrap();
    let head = store.journal_head(&id).unwrap().unwrap();
    let records = journal_records(UNKNOWN_CHANGE.as_bytes()).unwrap();
    store.append(&lease, &id, head.next_ord, records).unwrap();
    store.release(&lease).unwrap();
}

/// A reload opens a tab that was never saved again as it was.
#[test]
fn reload_keeps_an_unsaved_tab() {
    const DRAFT: &str = "not sent yet";
    let mut harness = RuntimeHarness::new();
    let runtime = harness.runtime(harness.session());
    let id = runtime.id();
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    event_loop.dispatch(0, vec![Action::ChangeMode(ModeId::Plan.key().into())]);
    pump_until(&mut event_loop, |event_loop| {
        event_loop.sessions[0].app.root_mode() == Mode::Plan
    });
    let app = &mut event_loop.sessions[0].app;
    app.input_box.set_input(DRAFT.into());
    app.exit_request = ExitRequest::Reload;
    let tabs = event_loop.shutdown().tabs;

    let temp_dir = mem::replace(&mut harness._temp_dir, tempfile::tempdir().unwrap());
    let harness = RuntimeHarness::in_dir(temp_dir, PermissionsConfig::default());
    let ctx = harness.ctx();
    let model = ctx.model_slot.load().model.clone();
    let (mut runtimes, _) =
        startup::open_runtimes(ctx, StartupSessions::Reload(tabs), &model, None).unwrap();
    let mut runtime = runtimes.pop().unwrap();
    runtime.activate_deferred();
    assert_eq!(runtime.id(), id);
    assert_eq!(runtime.app.root_mode(), Mode::Plan);
    assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
    release_runtime(runtime);
}
