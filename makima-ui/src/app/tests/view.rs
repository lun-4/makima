use super::*;
use crate::BUNDLE;
use crate::update::LatestVersion;
use test_case::test_case;

const SPLASH_LOGO: &str = "makima";
const SPLASH_TIMELINE_STEP: Duration = Duration::from_millis(100);
const SPLASH_TIMELINE_END: Duration = Duration::from_millis(2200);

fn splash_text(app: &mut App) -> String {
    app.main_chat()
        .splash_frame()
        .map(|lines| {
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect()
        })
        .unwrap_or_default()
}

/// Renders and ticks once, waits for the splash pull that tick sent, then
/// ticks again so the answer lands.
fn next_splash_text(app: &mut App) -> String {
    rendered(app);
    let _ = app.tick();
    app.main_chat().await_splash_reply(SETTLE_TIMEOUT);
    let _ = app.tick();
    splash_text(app)
}

/// The whole point of issue 778: a settled session paints nothing at all. Any
/// poller that starts reporting a change on every tick trips this.
#[test]
fn settled_app_owes_no_frame_and_does_not_animate() {
    let mut app = app_without_splash();
    let _ = app.tick();

    assert_eq!(app.cadence(), Cadence::IDLE);
    assert_eq!(app.tick(), Dirty::NO, "{QUIET}");
}

/// A plugin publishes hints from the Lua thread, and the loop never hears back
/// from that thread. The footer they draw in is on screen the whole time, so a
/// publish nobody polled for shows up on some later, unrelated keypress, or
/// never.
#[test_case(false ; "main_chat")]
#[test_case(true ; "subagent_chat")]
fn status_hints_published_by_a_plugin_reach_the_screen(subagent: bool) {
    let (mut app, plugin) = app_with_hints();
    if subagent {
        app = with_subagent(app, TASK_ID);
        app.active_chat = 1;
        let _ = app.tick();
    }
    plugin.publish(vec![(
        Arc::from(HINT_PLUGIN),
        vec![(HINT_TEXT.into(), HINT_STYLE.into())],
    )]);

    assert!(
        !rendered(&mut app).contains(HINT_TEXT),
        "a hint no poller has seen must not be on screen"
    );
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    assert!(rendered(&mut app).contains(HINT_TEXT));

    plugin.publish(vec![]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    assert!(!rendered(&mut app).contains(HINT_TEXT));
}

/// A waiting tool draws a spinner, which changes once per `SPINNER_FRAME`.
/// Claiming `SMOOTH` here paints five identical frames for every visible one,
/// for as long as the tool runs.
#[test]
fn waiting_tool_animates_at_the_spinner_rate() {
    let mut app = app_without_splash();
    app.update(agent_msg(tool_start("t1", "bash")));

    assert_eq!(app.cadence(), Cadence::SPINNER);
}

/// `App::cadence` asks `overlays()` as a group, so a moving overlay only
/// reaches the loop through that fold.
#[test]
fn open_overlay_motion_reaches_app_cadence() {
    let mut app = app_without_splash();
    assert_eq!(app.cadence(), Cadence::IDLE);

    let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.screen.floats.open(
        Arc::new(makima_agent::SharedBuf::new()),
        makima_lua::FloatConfig::default(),
        true,
        event_tx,
        cmd_rx,
    );
    assert_eq!(
        app.cadence(),
        Cadence::SPINNER,
        "an open float's spinners only turn if the app keeps painting"
    );

    app.close_all_overlays();
    assert_eq!(app.cadence(), Cadence::IDLE);
}

/// The run error goes out as a sticky notice for the root agent; the view
/// the bars draw from shows what it shows on a healthy run.
#[test]
fn run_error_is_not_bar_text() {
    const FAILURE: &str = "provider refused the request";
    let mut app = test_app();
    app.status = Status::Streaming;
    app.run_id = 1;
    app.update(agent_msg(AgentEvent::TurnOutcome(TurnOutcome::failed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        TurnFailure {
            kind: TurnFailureKind::Provider,
            diagnostic: FAILURE.into(),
            user_message: FAILURE.into(),
            retryable: false,
        },
    ))));

    assert!(
        matches!(app.status, Status::Error { .. }),
        "{:?}",
        app.status
    );
    assert_eq!(
        app.notices(),
        [Notice::error(FAILURE)
            .key(RUN_ERROR_KEY)
            .agent(app.chats[0].agent_id)
            .sticky()]
    );
    let view = agent_view(&app, 0);
    assert_eq!(view.status, AgentStatus::Idle);
    assert_eq!(view.model.id, app.root_config().model.id.to_string());
    assert!(view.retry.is_none());
}

#[test_case(Duration::ZERO,          true  ; "keeps_fresh_error")]
#[test_case(Duration::from_secs(60), false ; "clears_stale_error")]
fn tick_error_expiry(age: Duration, expect_error: bool) {
    let mut app = test_app();
    app.status = Status::Error {
        since: Instant::now() - age,
    };
    let _ = app.tick_error_expiry();
    assert_eq!(matches!(app.status, Status::Error { .. }), expect_error);
}

#[test]
fn slow_splash_renderer_does_not_block_tick_or_input() {
    let (handle, probe) = makima_lua::test_support::probed_port();
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle);
    rendered(&mut app);

    let _ = app.tick();
    let _ = app.tick();
    app.update(Msg::Key(key(KeyCode::Char('x'))));
    assert_eq!(app.input_box.buffer.value(), "x");

    let frame = makima_lua::SplashFrame {
        width: 80,
        height: 1,
        rows: vec![makima_lua::SplashRow {
            glyphs: SPLASH_LOGO.into(),
            style: makima_lua::SplashStyle::Field,
        }],
    };
    assert!(
        probe.try_finish_splash_frame(Some(frame)).is_some(),
        "the ticks above returned while their splash request was unanswered"
    );
    let _ = app.tick();
    assert!(splash_text(&mut app).contains(SPLASH_LOGO));
}

/// The worker draws a frame ahead at most, so a chat that is off screen has
/// to say that nobody looks, and goes on where it was once it is back.
#[test]
fn a_splash_off_screen_is_not_drawn_until_it_is_back() {
    let (handle, probe) = makima_lua::test_support::probed_port();
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle);
    rendered(&mut app);
    let _ = app.tick();
    assert!(probe.try_finish_splash_frame(None).is_some());

    app.hide_splash();
    let _ = app.tick();
    let _ = app.tick();
    assert!(probe.try_finish_splash_frame(None).is_none());

    rendered(&mut app);
    let _ = app.tick();
    assert!(probe.try_finish_splash_frame(None).is_some());
}

#[test]
fn test_splash_lifecycle_events() {
    let (handle, probe) = makima_lua::test_support::probed_port();
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle);
    bind_root(&mut app, parked_root());

    let _ = app.tick();
    let ev = probe.try_recv_autocmd();
    assert_eq!(
        ev.as_ref().map(|(e, _)| e.as_str()),
        Some("SplashShown"),
        "startup: {ev:?}"
    );

    app.status = Status::Streaming;
    app.run_id = 1;
    app.update(agent_msg(AgentEvent::TextDelta { text: "hi".into() }));
    let _ = app.tick();
    let ev = probe.try_recv_autocmd();
    assert_eq!(
        ev.as_ref().map(|(e, _)| e.as_str()),
        Some("SplashHidden"),
        "on message: {ev:?}"
    );
}

#[test]
fn test_splash_survives_reset_to_empty_session() {
    // Regression: a reset (or a switch to an empty session) swaps in a fresh
    // chat with a fresh splash clock and `splash_shown: false`. The reported
    // bug blanked the splash ~1s later; walk the fresh clock past the 1.6s
    // entry fade and fail the moment a frame goes missing.
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle.clone().into());
    app.main_chat().advance_splash_past_fade();
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    while !next_splash_text(&mut app).contains(SPLASH_LOGO) {
        assert!(Instant::now() < deadline, "idle splash missed the logo");
    }

    // The event loop fires these around a session switch; include them so the
    // Lua side sees the same traffic as production.
    handle.fire_autocmd(
        "SessionFocusChanged",
        serde_json::json!({ "session_id": app.session_projection().id }),
    );
    handle.fire_autocmd(
        "SessionStatusChanged",
        serde_json::json!({ "session_id": app.session_projection().id, "status": "idle", "focused": true }),
    );
    app.reset_session();
    handle.fire_autocmd(
        "SessionFocusChanged",
        serde_json::json!({ "session_id": app.session_projection().id }),
    );
    handle.fire_autocmd(
        "SessionStatusChanged",
        serde_json::json!({ "session_id": app.session_projection().id, "status": "idle", "focused": true }),
    );
    let mut elapsed = Duration::ZERO;
    while elapsed <= SPLASH_TIMELINE_END {
        let text = next_splash_text(&mut app);
        assert!(
            text.contains(SPLASH_LOGO),
            "splash vanished {elapsed:?} after the reset to an empty session: {text:?}"
        );
        app.main_chat().advance_splash(SPLASH_TIMELINE_STEP);
        elapsed += SPLASH_TIMELINE_STEP;
    }
}

#[test]
fn test_splash_off_settles_idle() {
    // A still splash only ever animates during its entry fade; after that the
    // cadence is IDLE and no frame is owed. Use a disconnected handle so this
    // test is about the cadence/tick, not host behavior.
    let (handle, _guard) = (makima_lua::LuaPort::disconnected_for_test(), ());
    let dir = StateDir::from_path(env::temp_dir());
    let ui = UiConfig {
        splash_animation: false,
        ..Default::default()
    };
    let mut app = build_app_with_full(
        dir,
        None,
        makima_commands::CommandRegistry::new(),
        handle,
        ui,
    );
    rendered(&mut app); // start the entry fade
    app.main_chat().advance_splash_past_fade();
    let _ = app.tick(); // settle: fade over, still splash is IDLE
    assert_eq!(
        app.tick(),
        Dirty::NO,
        "settled still splash owes no repaint"
    );
}

#[test]
fn test_splash_still_repulls_once_on_version_change() {
    const NOTICE: &str = "run makima update to get v9.9.9";
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let dir = StateDir::from_path(env::temp_dir());
    let ui = UiConfig {
        splash_animation: false,
        ..Default::default()
    };
    let mut app = build_app_with_full(
        dir,
        None,
        makima_commands::CommandRegistry::new(),
        handle.into(),
        ui,
    );
    let latest = LatestVersion::isolated();
    app.main_chat().set_latest_version(latest);
    let _ = next_splash_text(&mut app); // consume SplashShown, pull the fading still frame
    app.main_chat().advance_splash_past_fade();
    let _ = app.tick(); // settle to IDLE, no further pulls

    latest.publish("9.9.9");
    // A single pull can still come back `Unknown` under load (the force stays
    // armed), so converge on the notice rather than expecting the first frame.
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        let text = next_splash_text(&mut app);
        if text.contains(NOTICE) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "notice never reached the settled still splash: {text}"
        );
    }
}

#[test_case(|app: &mut App| app.run_builtin(BuiltinAction::ModelPicker) ; "builtin_action")]
#[test_case(|app: &mut App| app.update(Msg::Key(kb::MODEL_PICKER.to_key_event())) ; "keybinding")]
fn model_picker_opens_and_refreshes(open: fn(&mut App) -> Vec<Action>) {
    let mut app = test_app();
    let actions = open(&mut app);
    assert!(app.model_picker.is_open());
    assert!(matches!(&actions[..], [Action::RefreshModels]));
}
