use super::*;
use makima_lua::test_support::PluginHostTestExt;
use makima_providers::PreparedProvider;
use test_case::test_case;

const SESSION_STATUS_CHANGED: &str = "SessionStatusChanged";

const STATUS_COMPLETED: &str = "completed";

#[test]
fn real_turn_autocmds_reach_the_tui() {
    const PROMPT: &str = "run a turn through the TUI";
    const OBSERVER: &str = r#"
            assert(makima.api.create_autocmd("TurnEnd", { callback = function(ev)
                local data = ev.data
                makima.ui.flash(table.concat({ ev.event, data.agent_id, data.turn_id, data.status }, ":"))
            end }))
            assert(makima.api.create_autocmd("SessionStatusChanged", { callback = function(ev)
                local data = ev.data
                makima.ui.flash(table.concat({ ev.event, data.session_id, data.status }, ":"))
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
        assert!(matches!(action, UiAction::Flash(_)));
        event_loop.handle_wake(Wake::Ui(action)).unwrap();
        event_loop.focused_app().flash_text().unwrap().to_owned()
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
fn status_bar_global_cost_grows_after_actor_turns() {
    const CHILD_NAME: &str = "other chat";
    const CHILD_KEY: &str = "cost-test-child";
    const PROMPT: &str = "bill this request";
    const INPUT_TOKENS: u32 = 1_000;
    const TURN_COST: f64 = 0.003;
    const WIDTH: u16 = 120;
    const HEIGHT: u16 = 24;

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
            let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
            let render = |terminal: &mut Terminal<TestBackend>, app: &mut App| {
                terminal.draw(|frame| app.view(frame)).unwrap();
                crate::components::buffer_text(terminal.backend().buffer())
            };
            assert!(!render(&mut terminal, &mut event_loop.sessions[0].app).contains("Σ$"));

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
                    crate::components::test_model().spec()
                );
                let app = &mut event_loop.sessions[0].app;
                app.active_chat = child_chat;
                assert!(render(&mut terminal, app).contains(&format!("Σ${cost:.3}")));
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
