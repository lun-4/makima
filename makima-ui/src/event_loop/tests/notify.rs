use super::*;
use crate::app::RUN_ERROR_KEY;
use makima_config::{PluginFileConfig, PluginsConfig};
use makima_lua::test_support::{PluginHostTestExt, probed_event_handle};
use makima_lua::{NoticeLevel, SessionView, ToastReader, ToastScope};
use makima_providers::PreparedProvider;
use std::collections::HashMap;
use std::iter;
use std::sync::Mutex;
use test_case::test_case;

const SESSION_STATUS_CHANGED: &str = "SessionStatusChanged";

const STATUS_COMPLETED: &str = "completed";

const NOTICE_TEXT: &str = "the host has something to say";
const NOTICE_RECORD: &str = "notice";
const NOTIFY_REQUEST: &str = "notify";
const NIL: &str = "nil";
const RUN: u64 = 1;
const TOASTS_PLUGIN: &str = "toasts";
const WARN_LOG_LEVEL: &str = "WARN";
/// Echoes what `makima.notify` hands its handler into the window title, the
/// one UI action that carries free text.
const NOTICE_RECORDER: &str = r#"
    assert(makima.set_notify_handler(function(msg, level, opts)
        makima.ui.set_window_title(table.concat({
            "notice", msg, level, tostring(opts.key), tostring(opts.session_id),
            tostring(opts.agent_id), tostring(opts.turn_id), tostring(opts.timeout_ms),
        }, "|"))
    end))
"#;

enum HostNoticeSource {
    Warning,
    RunError,
}

#[test_case(HostNoticeSource::Warning ; "warning_expires_after_the_flash_duration")]
#[test_case(HostNoticeSource::RunError ; "run_error_is_keyed_to_its_agent_and_sticky")]
fn host_notice_reaches_notify_handler_with_opts(source: HostNoticeSource) {
    let harness = RuntimeHarness::new();
    harness
        ._host
        .load_source("notice_recorder", NOTICE_RECORDER)
        .unwrap();
    let actions = harness._host.ui_action_rx();
    run_event_loop(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop| {
            let session = event_loop.sessions[0].id().to_string();
            let (_, root) = event_loop.sessions[0].handles.manager_and_root();
            let root = root.to_string();
            let turn_id = TurnId::generate();
            let turn = turn_id.to_string();
            let timeout = event_loop.sessions[0]
                .app
                .ui_config
                .flash_duration_ms
                .to_string();
            let expected = match source {
                HostNoticeSource::Warning => {
                    event_loop
                        .handle_wake(Wake::Warn(NOTICE_TEXT.into()))
                        .unwrap();
                    ["warn", NIL, &session, NIL, NIL, &timeout]
                }
                HostNoticeSource::RunError => {
                    let app = &mut event_loop.sessions[0].app;
                    app.status = Status::Streaming;
                    app.run_id = RUN;
                    app.update(Msg::Agent(Box::new(Envelope {
                        event: AgentEvent::ControlError {
                            message: NOTICE_TEXT.into(),
                        },
                        subagent: None,
                        identity: Some(ActorWorkIdentity::new(
                            AgentId::generate(),
                            ActorWorkKind::Turn {
                                operation_id: RUN,
                                turn_id,
                            },
                            RUN,
                        )),
                    })));
                    ["error", RUN_ERROR_KEY, &session, &root, &turn, NIL]
                }
            };
            let recorded = loop {
                match actions
                    .recv_timeout(PUMP_TIMEOUT)
                    .expect("the notify handler never ran")
                {
                    UiAction::SetWindowTitle(title) if title.starts_with(NOTICE_RECORD) => {
                        break title;
                    }
                    _ => {}
                }
            };
            let expected = [NOTICE_RECORD, NOTICE_TEXT].iter().chain(&expected);
            assert_eq!(recorded, expected.copied().collect::<Vec<_>>().join("|"));
        },
    );
}

/// Captures what the tracing subscriber writes.
#[derive(Clone, Default)]
struct SharedLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for SharedLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test_case(NoticeLevel::Info, "INFO" ; "info")]
#[test_case(NoticeLevel::Warn, "WARN" ; "warn")]
#[test_case(NoticeLevel::Error, "ERROR" ; "error")]
fn tui_notice_without_handler_logs_and_does_not_repost(level: NoticeLevel, logged_level: &str) {
    with_event_loop(|event_loop| {
        let (handle, probe) = probed_event_handle();
        event_loop.ctx.lua_event_handle = handle.clone();
        event_loop.sessions[0].app.lua_event_handle = handle;
        let log = SharedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            event_loop
                .handle_wake(Wake::Ui(UiAction::Notice {
                    text: NOTICE_TEXT.into(),
                    level,
                }))
                .unwrap();
        });

        let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(
            logged
                .lines()
                .any(|line| line.contains(logged_level) && line.contains(NOTICE_TEXT)),
            "{logged}"
        );
        assert!(event_loop.focused_app().notices().is_empty());
        let requests: Vec<_> = iter::from_fn(|| probe.try_recv())
            .map(|(kind, _)| kind)
            .collect();
        assert!(!requests.contains(&NOTIFY_REQUEST), "{requests:?}");
    });
}

/// A harness with every bundled plugin loaded, `toasts` as {toasts_enabled} says,
/// and a toast renderer attached.
fn bundled_plugins_harness(toasts_enabled: bool) -> (RuntimeHarness, ToastReader) {
    let mut harness = RuntimeHarness::new();
    let toasts = harness._host.attach_toast_renderer();
    let plugins = HashMap::from([(
        TOASTS_PLUGIN.to_owned(),
        PluginFileConfig {
            enabled: Some(toasts_enabled),
            ..Default::default()
        },
    )]);
    harness
        ._host
        .load_builtins(&PluginsConfig::from_plugins(plugins))
        .unwrap();
    (harness, toasts)
}

#[test]
fn toasts_enabled_host_notice_opens_session_toast() {
    let (harness, toasts) = bundled_plugins_harness(true);
    run_event_loop(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop| {
            event_loop
                .handle_wake(Wake::Warn(NOTICE_TEXT.into()))
                .unwrap();
            pump_until(event_loop, |_| !toasts.load_full().entries.is_empty());
            let snapshot = toasts.load_full();
            let spec = &snapshot.entries[0].spec;
            assert_eq!(spec.level, NoticeLevel::Warn);
            assert_eq!(
                spec.scope,
                ToastScope::Session(event_loop.sessions[0].id().to_string())
            );
        },
    );
}

#[test]
fn toasts_disabled_notices_logged() {
    let (harness, toasts) = bundled_plugins_harness(false);
    let actions = harness._host.ui_action_rx();
    run_event_loop(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop| {
            event_loop
                .handle_wake(Wake::Warn(NOTICE_TEXT.into()))
                .unwrap();
            let notice = loop {
                let action = actions
                    .recv_timeout(PUMP_TIMEOUT)
                    .expect("the notice never reached the default path");
                if matches!(action, UiAction::Notice { .. }) {
                    break action;
                }
            };
            let log = SharedLog::default();
            let writer = log.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                event_loop.handle_wake(Wake::Ui(notice)).unwrap();
            });

            let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
            assert!(
                logged
                    .lines()
                    .any(|line| line.contains(WARN_LOG_LEVEL) && line.contains(NOTICE_TEXT)),
                "{logged}"
            );
            assert!(toasts.load_full().entries.is_empty());
        },
    );
}

#[test]
fn real_turn_autocmds_reach_the_tui() {
    const PROMPT: &str = "run a turn through the TUI";
    const OBSERVER: &str = r#"
            assert(makima.api.create_autocmd("TurnEnd", { callback = function(ev)
                local data = ev.data
                makima.notify(table.concat({ ev.event, data.agent_id, data.turn_id, data.status }, ":"))
            end }))
            assert(makima.api.create_autocmd("SessionStatusChanged", { callback = function(ev)
                local data = ev.data
                makima.notify(table.concat({ ev.event, data.session_id, data.status }, ":"))
            end }))
        "#;

    let harness = RuntimeHarness::new();
    harness
        ._host
        .load_source("turn_observer", OBSERVER)
        .unwrap();
    let actions = harness._host.ui_action_rx();
    let pending = Arc::new(PendingProvider::default());
    let receive_flash = |event_loop: &mut EventLoop<'_>| {
        let action = actions
            .recv_timeout(PUMP_TIMEOUT)
            .expect("autocmd did not send a UI action");
        let UiAction::Notice { text, .. } = &action else {
            panic!("autocmd sent a UI action that is not a notice");
        };
        let text = text.clone();
        event_loop.handle_wake(Wake::Ui(action)).unwrap();
        text
    };
    run_event_loop(
        harness,
        |harness| {
            let runtime = harness
                .ctx()
                .spawn_runtime_with_provider(
                    harness.session(),
                    Some(PreparedProvider {
                        model: crate::components::test_model(),
                        provider: pending.clone(),
                    }),
                )
                .unwrap();
            harness._host.wait_for_worker_barrier_for_test();
            runtime
        },
        |event_loop| {
            event_loop
                .ctx
                .lua_event_handle
                .install_orchestration_services(event_loop.orchestration.clone());
            let session = event_loop.sessions[0].id();
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let actor = manager.actor(root).unwrap();

            event_loop.start(Some(PROMPT.into()));
            event_loop.emit_status_changes();
            assert_eq!(
                receive_flash(event_loop),
                format!("{SESSION_STATUS_CHANGED}:{session}:{STATUS_WORKING}")
            );

            let (requests, _received) = flume::unbounded();
            smol::block_on(pending.fill(Ok(PreparedProvider {
                model: event_loop.sessions[0].app.root_config().model.clone(),
                provider: Arc::new(AnsweringProvider {
                    requests,
                    usage: TokenUsage::default(),
                }),
            })));
            pump_until(event_loop, |event_loop| {
                SessionStatus::of(&event_loop.sessions[0].app) == SessionStatus::Idle
                    && matches!(actor.snapshot().latest, Some(TurnOutcome::Completed { .. }))
            });
            let turn = actor.snapshot().latest.unwrap().turn_id();

            event_loop.emit_status_changes();
            let mut flashes = [receive_flash(event_loop), receive_flash(event_loop)];
            flashes.sort();
            assert_eq!(
                flashes,
                [
                    format!("{SESSION_STATUS_CHANGED}:{session}:{STATUS_IDLE}"),
                    format!("{TURN_END_EVENT}:{root}:{turn}:{STATUS_COMPLETED}"),
                ]
            );
        },
    );
}

#[test]
fn session_total_cost_grows_after_actor_turns() {
    const CHILD_NAME: &str = "other chat";
    const CHILD_KEY: &str = "cost-test-child";
    const PROMPT: &str = "bill this request";
    const INPUT_TOKENS: u32 = 1_000;
    const TURN_COST: f64 = 0.003;

    let (requests, requests_rx) = flume::unbounded();
    with_event_loop_runtime(
        |harness| {
            let model = crate::components::test_model();
            harness
                .ctx()
                .spawn_runtime_with_provider(
                    harness.session(),
                    Some(PreparedProvider {
                        model,
                        provider: Arc::new(AnsweringProvider {
                            requests,
                            usage: TokenUsage {
                                input: INPUT_TOKENS,
                                ..TokenUsage::default()
                            },
                        }),
                    }),
                )
                .unwrap()
        },
        |event_loop| {
            let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
            let root = manager.lookup(root_id).unwrap();
            let config = (*root.actor().unwrap().effective_config().unwrap()).clone();
            let child = smol::block_on(manager.spawn_child_trusted_with_config(
                &root,
                config,
                AgentMetadata {
                    transcript_key: Some(CHILD_KEY.into()),
                    ..Default::default()
                },
                Vec::new(),
                None,
                |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
            ))
            .unwrap();
            event_loop.sync_orchestration();
            select_child_chat(event_loop, child.id(), CHILD_NAME);
            let child_chat = event_loop.sessions[0].app.active_chat;
            let total_cost = |app: &App| {
                let mut view = SessionView::default();
                app.fill_session_view(true, &mut view);
                view.total_cost.map(|cost| format!("{cost:.3}"))
            };
            assert_eq!(total_cost(&event_loop.sessions[0].app), None);

            for turns in 1..=2 {
                let cost = TURN_COST * f64::from(turns);
                event_loop.sessions[0].app.active_chat = 0;
                event_loop.submit_text(0, PROMPT.into()).unwrap();
                pump_until(event_loop, |event_loop| {
                    let app = &event_loop.sessions[0].app;
                    matches!(app.status, Status::Idle) && app.chats[0].cost == Some(cost)
                });
                let snapshot = event_loop.session_snapshot_json(0);
                assert_eq!(snapshot["usage"]["total"]["cost"], json!(cost));
                assert_eq!(
                    requests_rx.try_recv().unwrap(),
                    crate::components::test_model().id
                );
                let app = &mut event_loop.sessions[0].app;
                app.active_chat = child_chat;
                assert_eq!(total_cost(app), Some(format!("{cost:.3}")));
                assert_eq!(app.chats[child_chat].cost, None);
            }
        },
    );
}

fn done_event() -> AgentEvent {
    AgentEvent::TurnOutcome(TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        DoneReason::EndTurn,
    ))
}

fn due_completion() -> RunNotificationState {
    let mut state = RunNotificationState::default();
    state.on_done(&done_event());
    state.on_drain();
    state
}

#[test]
fn completion_waits_for_queue_drain() {
    let mut state = RunNotificationState {
        response_candidate: Some("done".into()),
        ..RunNotificationState::default()
    };

    state.on_done(&done_event());
    assert!(state.waiting_for_drain());
    assert_eq!(
        state.reconcile(None, SessionStatus::Idle, true, false),
        None
    );

    state.on_drain();
    assert!(!state.waiting_for_drain());
    assert_eq!(
        state.reconcile(None, SessionStatus::Idle, true, false),
        Some(Notification::TurnComplete {
            response: Some("done".into())
        })
    );
}

#[test_case(SessionStatus::Idle, true, false, true ; "fires_when_settled_and_unfocused")]
#[test_case(SessionStatus::Idle, true, true, false ; "focused_terminal_swallows")]
#[test_case(SessionStatus::Idle, false, false, false ; "queued_message_swallows")]
#[test_case(SessionStatus::Working, true, false, false ; "busy_session_swallows")]
fn due_completion_is_decided_on_first_reconcile(
    status: SessionStatus,
    queue_empty: bool,
    terminal_focused: bool,
    fires: bool,
) {
    let mut state = due_completion();

    let first = state.reconcile(None, status, queue_empty, terminal_focused);
    assert_eq!(first.is_some(), fires);
    assert_eq!(
        state.reconcile(None, SessionStatus::Idle, true, false),
        None
    );
}

#[test]
fn prompt_wins_over_completion_and_is_not_repeated_unchanged() {
    let prompt = Notification::QuestionRequested;
    let mut state = due_completion();

    assert_eq!(
        state.reconcile(Some(prompt.clone()), SessionStatus::Idle, true, false),
        Some(prompt.clone())
    );
    assert_eq!(
        state.reconcile(Some(prompt), SessionStatus::NeedsInput, true, false),
        None
    );
    assert_eq!(
        state.reconcile(None, SessionStatus::Idle, true, false),
        None
    );
}

#[test]
fn notification_selection_prefers_priority_then_session_order() {
    let completion = Notification::TurnComplete { response: None };
    let first_prompt = Notification::QuestionRequested;
    let second_prompt = Notification::AuthenticationRequired;

    let selected = select_notification(None, Some(completion));
    let selected = select_notification(selected, Some(first_prompt.clone()));
    let selected = select_notification(selected, Some(second_prompt));

    assert_eq!(selected, Some(first_prompt));
}
