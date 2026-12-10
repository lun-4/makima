use super::*;
use crate::BUNDLE;
use test_case::test_case;

#[test]
fn top_bar_is_always_one_row() {
    let area = Rect::new(0, 0, 80, 24);
    // Persistent even with no subagents.
    assert_eq!(test_app().top_bar_rect(area).height, 1);

    // Stays one row regardless of how many subagents are running.
    let mut app = app_with_subagent();
    assert_eq!(app.top_bar_rect(area).height, 1);
    for i in 2..=6 {
        app.update(subagent_msg(
            AgentEvent::TextDelta { text: "x".into() },
            &format!("task{i}"),
            Some("name"),
        ));
    }
    assert_eq!(app.top_bar_rect(area).height, 1, "top bar stays one row");
}

/// The whole point of issue 778: a settled session paints nothing at all. Any
/// poller that starts reporting a change on every tick trips this.
#[test]
fn settled_app_owes_no_frame_and_does_not_animate() {
    let mut app = app_without_splash();

    assert_eq!(app.cadence(), Cadence::IDLE);
    assert_eq!(app.tick(), Dirty::NO, "{QUIET}");
}

/// A plugin publishes hints from the Lua thread, and the loop never hears back
/// from that thread. The footer they draw in is on screen the whole time, so a
/// publish nobody polled for shows up on some later, unrelated keypress, or
/// never.
#[test]
fn status_hints_published_by_a_plugin_reach_the_screen() {
    let (mut app, plugin) = app_with_hints();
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

/// The bar spins for a whole streaming turn, again while a restore is in
/// flight, and once more for a retry countdown. The old `is_animating` only
/// knew about the restore, so the other two froze mid turn.
#[test_case(Status::Streaming, false, false => Cadence::SPINNER ; "streaming_turn")]
#[test_case(Status::Idle, true, false => Cadence::SPINNER ; "restoring_session")]
#[test_case(Status::Idle, false, true => Cadence::SPINNER ; "retry_countdown")]
#[test_case(Status::Idle, false, false => Cadence::IDLE ; "nothing_in_flight")]
fn status_bar_motion_reaches_app_cadence(
    status: Status,
    restoring: bool,
    retrying: bool,
) -> Cadence {
    let mut app = app_without_splash();
    app.status = status;
    app.restoring.store(restoring, Ordering::Relaxed);
    if retrying {
        app.chats[0].retry_info = Some(RetryInfo {
            attempt: 1,
            message: RETRY_MESSAGE.into(),
            deadline: Instant::now() + RETRY_DELAY,
        });
    }
    app.cadence()
}

/// `App::cadence` asks `overlays()` as a group, so a moving overlay only
/// reaches the loop through that fold.
#[test]
fn open_overlay_motion_reaches_app_cadence() {
    let mut app = app_without_splash();
    assert_eq!(app.cadence(), Cadence::IDLE);

    let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.float_mgr.open(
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

#[test_case(Duration::ZERO,          true  ; "keeps_fresh_error")]
#[test_case(Duration::from_secs(60), false ; "clears_stale_error")]
fn tick_error_expiry(age: Duration, expect_error: bool) {
    let mut app = test_app();
    app.status = Status::Error {
        message: "fail".into(),
        since: Instant::now() - age,
    };
    let _ = app.tick_error_expiry();
    assert_eq!(matches!(app.status, Status::Error { .. }), expect_error);
}

#[test]
fn slow_splash_renderer_does_not_block_tick_or_input() {
    // Wall-clock spin (os.time): bounded even under CPU starvation, unlike
    // os.clock whose CPU-time wait stretches with load and hogs a core. The
    // render is many times MAX_TICK, so a tick that waits on it trips loudly.
    const RENDER_WALL_SECS: u64 = 2;
    const MAX_TICK: Duration = Duration::from_millis(300);

    let (handle, guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    guard
        .host()
        .load_source(
            "slow_splash",
            &format!(
                r##"
makima.api.set_slot("splash.render", function(prev, w, h, t, fade)
  local deadline = os.time() + {RENDER_WALL_SECS}
  while os.time() < deadline do end
  return {{ {{ {{ glyphs = string.rep("x", w), style = "#ffffff" }} }} }}
end)
"##
            ),
        )
        .unwrap();
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle);
    rendered(&mut app);

    let started = std::time::Instant::now();
    let _ = app.tick();
    assert!(
        started.elapsed() < MAX_TICK,
        "tick waited for splash render"
    );

    let started = std::time::Instant::now();
    let _ = app.tick();
    assert!(started.elapsed() < MAX_TICK, "pending splash blocked tick");
    app.update(Msg::Key(key(KeyCode::Char('x'))));
    assert_eq!(app.input_box.buffer.value(), "x");
}

#[test]
fn test_splash_lifecycle_events() {
    let (handle, probe) = makima_lua::test_support::probed_event_handle();
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle);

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
    // bug blanked the splash ~1s later; hold it up past the 1.6s entry fade
    // and fail the moment a frame goes missing.
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle.clone());
    warm_splash_host(&handle);
    rendered(&mut app); // assigns the splash area in view
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let _ = app.tick();
        let Some(frame) = app.main_chat().splash_frame() else {
            assert!(
                std::time::Instant::now() < deadline,
                "no splash frame pulled"
            );
            std::thread::sleep(std::time::Duration::from_millis(100));
            continue;
        };
        let all: String = frame.rows.iter().map(|r| r.glyphs.as_str()).collect();
        if all.contains("makima") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "idle splash missed the logo"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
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
    let reset_at = std::time::Instant::now();
    let mut timeline = Vec::new();
    loop {
        rendered(&mut app);
        let _ = app.tick();
        let chat = app.main_chat();
        let frame = chat.splash_frame();
        let rows = frame.map(|f| f.rows.len()).unwrap_or(0);
        timeline.push(format!(
            "{:4.1}s rows={} suppressed={} shown={}",
            reset_at.elapsed().as_secs_f32(),
            rows,
            chat.splash_pull_suppressed(),
            chat.splash_shown_flag()
        ));
        let all: String = frame
            .map(|f| f.rows.iter().map(|r| r.glyphs.as_str()).collect())
            .unwrap_or_default();
        assert!(
            all.contains("makima"),
            "splash vanished {}s after the reset to an empty session\n{timeline:?}",
            reset_at.elapsed().as_secs_f32()
        );
        if reset_at.elapsed() > std::time::Duration::from_millis(2200) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

#[test]
fn test_splash_off_settles_idle() {
    // A still splash only ever animates during its entry fade; after that the
    // cadence is IDLE and no frame is owed. Use a disconnected handle so this
    // test is about the cadence/tick, not host behavior (and immune to the
    // parallel version-change test that bumps the shared update global).
    let (handle, _guard) = (makima_lua::EventHandle::disconnected_for_test(), ());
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
        handle.clone(),
        ui,
    );
    // Warm the Lua JIT so the still-splash pull and the forced repull below
    // fit inside the pull timeout even under parallel test load.
    warm_splash_host(&handle);
    rendered(&mut app);
    let _ = app.tick(); // consume SplashShown, pull the fading still frame
    app.main_chat().advance_splash_past_fade();
    let _ = app.tick(); // settle to IDLE, no further pulls

    assert!(
        crate::update::set_latest_for_test("9.9.9"),
        "changed untouched by prior tests"
    );
    // A newer version forces a repull; a single pull can still come back
    // `Unknown` under load (the force stays armed), so converge on the
    // notice appearing rather than expecting the very first frame.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let _ = app.tick();
        let frame = app.main_chat().splash_frame();
        let all: String = frame
            .map(|f| f.rows.iter().map(|r| r.glyphs.as_str()).collect())
            .unwrap_or_default();
        if all.contains("run makima update to get v9.9.9") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "notice never reached the settled still splash: {all}"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

#[test]
fn run_builtin_model_picker_opens_and_refreshes() {
    let mut app = test_app();
    let actions = app.run_builtin(BuiltinAction::ModelPicker);
    assert!(app.model_picker.is_open());
    assert!(matches!(&actions[..], [Action::RefreshModels]));
}

#[test]
fn alt_m_opens_model_picker() {
    let mut app = test_app();
    let key = KeyEvent {
        code: KeyCode::Char('m'),
        modifiers: KeyModifiers::CONTROL,
        kind: crossterm::event::KeyEventKind::Press,
        state: crossterm::event::KeyEventState::NONE,
    };
    app.update(Msg::Key(key));
    assert!(app.model_picker.is_open());
}
