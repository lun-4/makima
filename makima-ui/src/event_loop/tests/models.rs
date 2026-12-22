use super::*;
use crate::model_id;
use makima_providers::PreparedProvider;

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
        set_preparer(
            &event_loop.ctx,
            sync_preparer(move |requested| {
                prepared_tx.send(requested.id.clone()).unwrap();
                Ok(PreparedProvider {
                    model: requested.clone(),
                    provider: Arc::new(StubProvider),
                })
            }),
        );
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
        set_preparer(
            &ctx,
            Arc::new(move |model| {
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
            }),
        );
        let mut terminal = test_tty();
        let event_loop = EventLoop::new_with(
            &mut terminal,
            EventLoopParams {
                needs_login: false,
                sessions: StartupSessions::Resume(session.id),
                focused: 0,
                startup_warnings: Vec::new(),
                storage: ctx.storage,
                config: ctx.config,
                ui_config: ctx.ui_config,
                input_history_size: ctx.input_history_size,
                exit_on_done: false,
                command_menu: CommandMenuReader::empty(),
                session_picker: false,
                keymap_reader: ctx.keymap_reader,
                hint_reader: ctx.hint_reader,
                bar_reader: ctx.bar_reader,
                toast_reader: ctx.toast_reader,
                mcp_reader: ctx.mcp_reader,
                ui_action_rx: harness._host.ui_action_rx(),
                lua_event_handle: ctx.lua_event_handle,
                model_policy: ctx.model_policy,
                trust_question: None,
                startup_notice: None,
            },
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
        set_preparer(&event_loop.ctx, prepare);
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
fn replacement_with_unavailable_saved_model_uses_startup() {
    const INVALID_MODEL: &str = "unsupported-provider/test-model";

    with_event_loop(|event_loop| {
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model_id(INVALID_MODEL), &event_loop.ctx.workspace_cwd);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        session.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.open_at(RuntimeTarget::Open { reply: reply_tx }, stored(session.id));
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        let runtime = &event_loop.sessions[event_loop.position(session.id).unwrap()];
        assert_eq!(runtime.config().unwrap().model.id, startup);
        assert!(
            runtime
                .app
                .notices()
                .iter()
                .any(|notice| notice.text.contains(INVALID_MODEL))
        );
    });
}

#[test]
fn saved_provider_preparation_failure_uses_startup_without_retrying() {
    const PREPARE_FAILURE: &str = "test provider unavailable";
    with_event_loop(|event_loop| {
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let (attempt_tx, attempts) = flume::unbounded();
        set_preparer(
            &event_loop.ctx,
            Arc::new(move |model| {
                attempt_tx.send(model).unwrap();
                Box::pin(async { Err(ConfigChangeError::from(PREPARE_FAILURE)) })
            }),
        );
        let mut session = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        session.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.open_at(RuntimeTarget::Open { reply: reply_tx }, stored(session.id));
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        let runtime = &event_loop.sessions[event_loop.position(session.id).unwrap()];
        assert_eq!(runtime.config().unwrap().model.id, startup);
        assert!(runtime.app.notices().iter().any(|notice| {
            notice.text.contains(PREPARED_MODEL) && notice.text.contains(PREPARE_FAILURE)
        }));
        assert_eq!(attempts.try_recv().unwrap(), model_id(PREPARED_MODEL));
        assert!(attempts.is_empty());
    });
}
