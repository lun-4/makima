use super::bar::{entry, show_bar};
use super::*;
use crate::app::Notification;
use crate::app::view::QUESTION_WAITS;
use crate::components::ToolStatus;
use makima_agent::CallRef;
use makima_lua::BarScope;
use test_case::test_case;

const PROMPT_WIDTH: u16 = 80;
/// The columns a prompt [`PROMPT_WIDTH`] wide leaves an agent's name beside its
/// borders, indent and label.
const NAME_ROOM: usize = PROMPT_WIDTH as usize - 2 - 2 - MODEL_NAMED.len();
/// Names the main agent, whose name is makima's own.
const MAIN_NAMED: &str = "agent ";
/// Names any other agent, whose name the model wrote.
const MODEL_NAMED: &str = "agent named by the model: ";
const BOTTOM_BAR_HANDLE: u32 = 1;
const BOTTOM_BAR_TEXT: &str = "BOTTOMBAR";
const STALE_RUN: u64 = 99;

#[test]
fn permission_deferred_while_typing() {
    let mut app = test_app();
    app.last_input = Some(Instant::now());
    let defer = app.begin_input_demand(bash_perm_demand());
    assert!(defer, "demand queued while typing");
    assert_eq!(app.input_queue.len(), 1);
    assert!(!app.permission_active());
    assert!(
        !app.permission_prompt.is_open(),
        "queued prompt is not opened (no overlay side effects)"
    );
    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(
        !app.permission_prompt.is_open(),
        "deferred prompt is not answered by typing"
    );
    assert_eq!(app.input_queue.len(), 1, "deferred demand survives the key");
}

#[test]
fn permission_promotes_after_idle() {
    let mut app = test_app();
    app.last_input = Some(Instant::now());
    assert!(app.begin_input_demand(bash_perm_demand()));
    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(
        app.input_queue.is_empty(),
        "queue drained on idle promotion"
    );
    assert!(app.permission_active(), "permission promoted and opened");
    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(
        !app.permission_prompt.is_open(),
        "y answers the active prompt"
    );
}

#[test]
fn permission_promotes_on_modal_close() {
    let mut app = test_app();
    app.run_builtin(BuiltinAction::ModelPicker);
    assert!(app.has_blocking_modal());
    app.last_input = Some(Instant::now());
    let mut demand = bash_perm_demand();
    demand.blocked_by_modal = true;
    assert!(app.begin_input_demand(demand));
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(
        app.input_queue.is_empty(),
        "demand promoted when the modal closed"
    );
    assert!(app.permission_active());
}

#[test]
fn permission_immediate_when_idle() {
    let mut app = test_app();
    app.last_input = None;
    let defer = app.begin_input_demand(bash_perm_demand());
    assert!(!defer, "idle demand activates immediately");
    assert!(app.input_queue.is_empty());
    assert!(app.permission_active());
    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(
        !app.permission_prompt.is_open(),
        "y answers the active prompt"
    );
}

/// An open prompt of the agent in chat {asker} called {name}, seen from the
/// chat {viewed}, as {width} by {height} cells show it.
fn asked_by(asker: usize, name: &str, viewed: usize, (width, height): (u16, u16)) -> Vec<String> {
    let mut app = app_with_subagent();
    app.active_chat = viewed;
    app.chats[asker].name = name.into();
    let agent = app.chats[asker].agent_id.unwrap();
    let mut demand = bash_perm_demand();
    demand.perm.as_mut().unwrap().ask = AnswerRouter::default().register(agent).key();
    assert!(!app.begin_input_demand(demand));
    rendered_rows(&mut app, width, height)
}

fn asker_row(rows: &[String]) -> Option<&str> {
    rows.iter()
        .map(|row| row.trim_matches(['│', ' ']))
        .find(|row| row.starts_with(MAIN_NAMED))
}

/// A prompt names its agent only when another chat is on screen, and says
/// which names are the model's.
#[test_case(0, 1, Some(MODEL_NAMED) ; "subagent_seen_from_main")]
#[test_case(1, 0, Some(MAIN_NAMED) ; "main_seen_from_subagent")]
#[test_case(0, 0, None ; "main_in_its_own_chat")]
#[test_case(1, 1, None ; "subagent_in_its_own_chat")]
fn permission_names_an_asker_from_another_chat(viewed: usize, asker: usize, label: Option<&str>) {
    const NAME: &str = "Main";
    let rows = asked_by(asker, NAME, viewed, (100, 40));
    let expected = label.map(|label| format!("{label}{NAME}"));
    assert_eq!(asker_row(&rows), expected.as_deref());
}

/// The model writes an agent's name, so whatever it is, only the agent's row
/// changes.
#[test_case(&"word ".repeat(1_000) ; "long")]
#[test_case(&"line\n".repeat(1_000) ; "many_lines")]
#[test_case(&format!("a{}", "\u{ff9e}".repeat(70)).repeat(30) ; "sound_marks")]
#[test_case(&"\u{644}\u{627}".repeat(500) ; "ligatures")]
#[test_case(&"\u{2800}".repeat(500) ; "blanks")]
#[test_case("\u{202e}\u{2066}\u{1b}[2J\u{1b}[H\u{7}" ; "control_and_direction")]
#[test_case("" ; "empty")]
fn agent_name_never_hides_what_a_permission_asks(name: &str) {
    for size in [(100, 40), (PROMPT_WIDTH, 24), (40, 24), (20, 24), (12, 24)] {
        let plain = asked_by(1, "x", 0, size);
        let named = asked_by(1, name, 0, size);
        let changed: Vec<_> = plain.iter().zip(&named).filter(|(a, b)| a != b).collect();
        assert!(changed.len() <= 1, "{size:?}: {changed:#?}");
    }
}

/// What a name cannot do to its row: start it, lay out rows of its own or
/// leave it empty.
#[test_case("check handlers", "check handlers" ; "plain")]
#[test_case("a\u{2800}\u{2800}tool \u{2800}read\n  scope x", "a tool read scope x" ; "fake_rows")]
#[test_case("\u{202e}daer\u{1b}[31m", "daer[31m" ; "control_and_direction")]
#[test_case(" \u{2800}\u{3164}\u{115f}\u{200b}\u{1d159}", "(blank)" ; "nothing_visible")]
fn agent_name_stays_plain_text(name: &str, shown: &str) {
    let rows = asked_by(1, name, 0, (100, 24));
    assert_eq!(
        asker_row(&rows),
        Some(format!("{MODEL_NAMED}{shown}").as_str())
    );
}

/// The name takes its whole row and is cut only when it needs more.
#[test_case(NAME_ROOM, NAME_ROOM ; "fits_exactly")]
#[test_case(NAME_ROOM + 1, NAME_ROOM - 1 ; "one_column_too_long")]
fn agent_name_is_cut_only_when_the_row_is_full(length: usize, shown: usize) {
    let rows = asked_by(1, &"n".repeat(length), 0, (PROMPT_WIDTH, 24));
    let cut = if shown < length { "…" } else { "" };
    let expected = format!("{MODEL_NAMED}{}{cut}", "n".repeat(shown));
    assert_eq!(asker_row(&rows), Some(expected.as_str()));
}

/// A prompt without a row of its own leaves the rest of the screen alone.
#[test]
fn tiny_terminal_draws_no_mark_outside_the_prompt() {
    for (width, height) in [(80, 1), (80, 2), (80, 3), (80, 4), (80, 5), (3, 24), (1, 1)] {
        let mut app = test_app();
        assert!(!app.begin_input_demand(bash_perm_demand()));
        let rows = rendered_rows(&mut app, width, height);
        let outside = rows
            .iter()
            .filter(|row| row.contains("more rows") && !row.contains('│'));
        assert_eq!(outside.count(), 0, "{width}x{height}: {rows:#?}");
    }
}

#[test]
fn wheel_scrolls_a_request_that_does_not_fit() {
    const TAIL: &str = "tail-of-the-command";
    let mut app = test_app();
    let mut demand = bash_perm_demand();
    demand.perm.as_mut().unwrap().scopes = vec![format!("{}{TAIL}", "word ".repeat(1_000))];
    assert!(!app.begin_input_demand(demand));
    let rows = rendered_rows(&mut app, 80, 24);
    assert!(!rows.concat().contains(TAIL), "{rows:#?}");

    app.update(Msg::Scroll {
        column: 40,
        row: 12,
        delta: -1_000,
    });

    let rows = rendered_rows(&mut app, 80, 24);
    assert!(rows.concat().contains(TAIL), "{rows:#?}");
}

#[test]
fn permission_drawn_on_top_of_model_picker() {
    let mut app = app_with_tall_model_picker();
    app.permission_prompt.open(
        makima_config::ToolKey::native(PERM_TOOL),
        vec![PERM_SCOPE.into()],
    );
    app.active_input = Some(InputKind::Permission);
    assert!(app.permission_active());

    let (_msg, bottom, _status, _input, _splits) = app.layout_geometry(RENDER_AREA);
    assert!(
        bottom.height > 0,
        "active permission reserves the bottom area"
    );

    let both_rows = rendered_area(&mut app);
    let both_bottom: String =
        both_rows[bottom.y as usize..(bottom.y + bottom.height) as usize].join("");
    assert!(
        both_bottom.contains("Permission Required"),
        "permission painted on top in the bottom area"
    );
    assert!(
        both_bottom.contains("defer"),
        "Alt+M defer hint is shown on the active prompt"
    );

    app.permission_prompt.close();
    app.active_input = None;
    let picker_rows = rendered_area(&mut app);
    let picker_bottom: String =
        picker_rows[bottom.y as usize..(bottom.y + bottom.height) as usize].join("");
    assert!(
        picker_bottom.contains("model-"),
        "picker content occupies the overlap without the prompt"
    );
    assert!(
        !both_bottom.contains("model-"),
        "permission painted over the picker in the overlap"
    );
}

#[test]
fn permission_hidden_while_deferred() {
    let mut app = test_app();
    let (_msg, _bottom, _status, baseline_input, _splits) = app.layout_geometry(RENDER_AREA);
    app.last_input = Some(Instant::now());
    app.begin_input_demand(bash_perm_demand());
    let text = rendered(&mut app);
    assert!(
        !text.contains("Permission Required"),
        "deferred prompt is not drawn"
    );
    let (_m, _b, _s, input, _sp) = app.layout_geometry(RENDER_AREA);
    assert!(input.height > 0, "input box visible");
    assert_eq!(
        input.height, baseline_input.height,
        "deferred prompt reserves no bottom area"
    );
}

#[test]
fn question_float_deferred_then_promoted() {
    let mut app = test_app();
    app.last_input = Some(Instant::now());
    let (active, event_rx, _cmd_tx) = open_question_win(&mut app, true);
    assert!(!active, "queued while busy");
    assert!(
        !app.float_mgr.is_focused(),
        "a deferred question float takes no focus"
    );
    assert_eq!(app.input_queue.len(), 1);
    assert!(!app.question_active());

    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(
        event_rx.try_recv().is_err(),
        "deferred float does not receive keys"
    );

    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(
        app.float_mgr.is_focused(),
        "focus_input_window ran on promotion"
    );
    assert!(app.question_active());

    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(event_rx.try_recv().is_ok(), "promoted float receives keys");
}

/// How many keys a window got since the last call.
fn keys_in(events: &flume::Receiver<makima_lua::WinEvent>) -> usize {
    events
        .drain()
        .filter(|event| matches!(event, makima_lua::WinEvent::Key { .. }))
        .count()
}

/// The keys belong to the window the user is in, so Esc or Enter meant for it
/// must not dismiss or answer a question that arrives meanwhile.
#[test_case(None ; "arrives_while_idle")]
#[test_case(Some(Duration::ZERO) ; "arrives_while_typing")]
fn a_question_waits_until_the_focused_popup_closes(since_input: Option<Duration>) {
    let mut app = test_app();
    app.ui_config.bell.ask = true;
    let (popup_events, popup) = open_popup(&mut app);
    app.last_input = since_input.map(|age| Instant::now() - age);

    let (active, form_events, _form) = open_question_win(&mut app, true);
    assert!(!active);
    assert!(app.take_pending_bell(), "the user may be away");
    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(!app.question_active(), "idle time does not end the wait");
    assert!(rendered(&mut app).contains(QUESTION_WAITS));
    assert!(app.awaiting_input());
    assert_eq!(app.attention(), Some(Notification::QuestionRequested));
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert_eq!(keys_in(&popup_events), 1);
    assert_eq!(keys_in(&form_events), 0);

    popup.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.tick();
    assert!(app.question_active());
    assert!(!rendered(&mut app).contains(QUESTION_WAITS));
    app.update(Msg::Key(key(KeyCode::Enter)));
    assert_eq!(keys_in(&form_events), 1);
}

/// Neither ends with the clock, and a due deadline would spin the event loop.
#[test_case(false ; "behind_a_popup")]
#[test_case(true ; "held_with_alt_m")]
fn a_question_that_waits_for_the_user_sets_no_deadline(held: bool) {
    let mut app = test_app();
    let _popup = (!held).then(|| open_popup(&mut app));
    let _form = open_question_win(&mut app, true);
    if held {
        app.update(Msg::Key(alt_m()));
    }
    app.last_input = Some(Instant::now() - IDLE_AGE);
    assert_eq!(app.input_queue.len(), 1);
    assert_ne!(app.cadence().frame(), Some(Duration::ZERO));
}

#[test]
fn question_drawn_on_top_when_active() {
    let mut app = app_with_tall_model_picker();
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.append(makima_agent::SnapshotLine::plain(QUESTION_TEXT.into()));
    let config = below_input_config(8);
    let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.float_mgr.open(buf, config, true, event_tx, cmd_rx);
    app.active_input = Some(InputKind::Question);
    assert!(app.question_active());

    let (_msg, _bottom, _status, _input, splits) = app.layout_geometry(RENDER_AREA);
    let below = splits
        .rect(makima_lua::Split::Below)
        .expect("active question split reserves space");

    let both_rows = rendered_area(&mut app);
    let both_below: String =
        both_rows[below.y as usize..(below.y + below.height) as usize].join("");
    assert!(
        both_below.contains(QUESTION_TEXT),
        "question painted on top in the below split"
    );
    assert!(
        both_below.contains("defer"),
        "Alt+M defer hint is shown on the active question float"
    );

    app.float_mgr.close_all();
    app.active_input = None;
    let picker_rows = rendered_area(&mut app);
    let picker_below: String =
        picker_rows[below.y as usize..(below.y + below.height) as usize].join("");
    let overwritten_row = (below.y..below.y + below.height).find(|&row| {
        let row = row as usize;
        !picker_rows[row].trim().is_empty() && picker_rows[row] != both_rows[row]
    });
    assert!(
        overwritten_row.is_some(),
        "question replaces nonempty picker content in the overlap"
    );
    assert!(
        !picker_below.contains(QUESTION_TEXT),
        "question content disappears without the question float"
    );
}

#[test]
fn bell_deferred_until_idle_promotion() {
    let mut app = streaming_app();
    app.last_input = Some(Instant::now());
    let answer = register_root_answer(&mut app);
    let actions = app.update(agent_msg(permission_request_event(answer.key())));
    assert!(
        actions.iter().all(|a| !matches!(a, Action::Bell)),
        "no Action::Bell on arrival while deferred"
    );
    assert!(
        !app.take_pending_bell(),
        "no bell on arrival while deferred"
    );
    assert_eq!(app.input_queue.len(), 1);
    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(app.permission_active());
    assert!(app.take_pending_bell(), "bell fires on idle promotion");
}

#[test]
fn bell_deferred_until_modal_close_promotion() {
    let mut app = test_app();
    app.run_builtin(BuiltinAction::ModelPicker);
    app.last_input = Some(Instant::now());
    app.status = Status::Streaming;
    app.run_id = 1;
    let answer = register_root_answer(&mut app);
    let actions = app.update(agent_msg(permission_request_event(answer.key())));
    assert!(
        actions.iter().all(|a| !matches!(a, Action::Bell)),
        "no Action::Bell on arrival behind a modal"
    );
    assert!(
        !app.take_pending_bell(),
        "no bell on arrival while deferred behind a modal"
    );
    assert_eq!(app.input_queue.len(), 1);
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(app.permission_active(), "promoted when the modal closed");
    assert!(
        app.take_pending_bell(),
        "bell fires on modal-close promotion"
    );
}

#[test]
fn active_surface_survives_typing_ticks() {
    let mut app = test_app();
    let (active, _event_rx, _cmd_tx) = open_question_win(&mut app, true);
    assert!(active, "idle question activates immediately");
    assert!(app.question_active());
    app.last_input = Some(Instant::now());
    for _ in 0..3 {
        app.update(Msg::Key(key(KeyCode::Char('a'))));
        let _ = app.tick();
    }
    assert!(
        app.question_active(),
        "active surface is not re-deferred by typing ticks"
    );
    assert!(app.float_mgr.is_focused(), "focus retained across ticks");
    assert!(
        app.input_queue.is_empty(),
        "active surface is not re-queued"
    );
}

#[test]
fn non_input_window_not_deferred() {
    fn open_non_input(split: makima_lua::Split, focus: bool) -> App {
        let mut app = test_app();
        app.last_input = Some(Instant::now());
        // Plan mode with a ready plan: `transition_plan(InteractivePrompt)`
        // would flip it back to drafting, so a ready plan afterwards proves the
        // non-input path never invokes it.
        set_root_mode(&mut app, Mode::Plan);
        app.state.plan = PlanState::Ready(PathBuf::from("test-plan.md"));
        let buf = Arc::new(makima_agent::SharedBuf::new());
        let config = makima_lua::FloatConfig {
            split,
            height: makima_lua::Dimension::Abs(4),
            ..makima_lua::FloatConfig::default()
        };
        let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
        let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
        let active = app.handle_open_win(buf, config, focus, event_tx, cmd_rx);
        assert!(active, "non-input window is never deferred");
        assert!(app.input_queue.is_empty(), "queue untouched");
        assert!(!app.take_pending_bell(), "no bell for a non-input window");
        assert!(
            app.state.plan.is_ready(),
            "non-input window does not trigger transition_plan"
        );
        app
    }

    let below = open_non_input(makima_lua::Split::Below, true);
    assert!(
        below.float_mgr.is_focused(),
        "tool-output below split keeps focus"
    );
    let panel = open_non_input(makima_lua::Split::Panel, false);
    assert!(
        !panel.float_mgr.is_focused(),
        "panel with focus=false stays unfocused"
    );
    let popup = open_non_input(makima_lua::Split::None, true);
    assert!(popup.float_mgr.is_focused(), "centered popup keeps focus");
}

#[test]
fn second_demand_enqueues_not_zombie() {
    let mut app = test_app();
    app.last_input = Some(Instant::now());
    app.begin_input_demand(bash_perm_demand());
    let (active, _event_rx, _cmd_tx) = open_question_win(&mut app, true);
    assert!(!active, "second demand queues while the first is queued");
    assert_eq!(app.input_queue.len(), 2);
    assert!(matches!(app.input_queue[0].kind, InputKind::Permission));
    assert!(matches!(app.input_queue[1].kind, InputKind::Question));
    assert!(!app.permission_active());
    assert!(!app.question_active());
    assert!(
        !app.float_mgr.is_focused(),
        "queued question float is not focused"
    );
    assert!(!app.permission_prompt.is_open());
    assert!(
        !app.take_pending_bell(),
        "no zombie bell on the second arrival"
    );

    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(app.permission_active(), "head permission promotes first");
    assert_eq!(app.input_queue.len(), 1, "question still queued");

    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(!app.permission_active(), "answering closes the permission");
    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(
        app.question_active(),
        "question promotes after the permission resolves"
    );
    assert!(app.input_queue.is_empty());
}

#[test]
fn queued_permission_no_overlay_side_effects() {
    let mut app = test_app();
    app.last_input = Some(Instant::now());
    app.begin_input_demand(bash_perm_demand());
    assert!(
        !app.any_overlay_open(),
        "queued prompt does not count as an overlay"
    );
    assert!(!app.permission_prompt.is_open());
    assert!(!app.has_modal_overlay(), "no modal blocks input clicks");
    let (_msg, _bottom, _status, input, _splits) = app.layout_geometry(RENDER_AREA);
    assert!(input.height > 0, "input box present");
    let _ = rendered(&mut app);
    let zone = app
        .zone_at(input.y + 1, input.x + 1)
        .expect("input position has a zone");
    assert_eq!(
        zone.zone,
        SelectionZone::Input,
        "Input zone is not shadowed by an Overlay while a permission is queued"
    );
}

#[test]
fn alt_m_when_nothing_active_is_noop() {
    let mut app = test_app();
    app.last_input = None;
    let actions = app.update(Msg::Key(alt_m()));
    assert!(actions.is_empty(), "Alt+M is consumed without side effects");
    assert!(app.input_queue.is_empty());
    assert!(!app.permission_active());
    assert!(!app.question_active());
}

#[test]
fn alt_m_defers_active_permission_until_submit() {
    let mut app = test_app();
    app.last_input = None;
    assert!(
        !app.begin_input_demand(bash_perm_demand()),
        "idle demand activates immediately"
    );
    assert!(app.permission_active());

    app.update(Msg::Key(alt_m()));
    assert!(!app.permission_active(), "Alt+M hides the active prompt");
    assert!(!app.permission_prompt.is_open(), "prompt closed on defer");
    assert_eq!(app.input_queue.len(), 1, "deferred demand is queued");
    assert!(
        app.input_queue[0].hold_until_submit,
        "manual defer holds until submit"
    );

    // The 2s idle timer must NOT release a manual hold.
    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(!app.permission_active(), "hold ignores the idle timer");
    assert!(!app.permission_prompt.is_open(), "prompt still hidden");
    assert_eq!(app.input_queue.len(), 1);

    // Typing in the freed input box must not answer the deferred prompt.
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    assert!(
        !app.permission_prompt.is_open(),
        "typing does not misanswer"
    );

    // Submitting the focused input box releases the hold and re-promotes.
    let actions = app.handle_submit(Submission::empty());
    assert!(actions.is_empty(), "empty submit yields nothing");
    assert!(app.submit_released, "submit arms the release");
    let _ = app.promote_deferred_if_ready();
    assert!(app.input_queue.is_empty());
    assert!(app.permission_active(), "prompt re-promotes after submit");
}

#[test]
fn alt_m_defers_active_question_until_submit() {
    let mut app = test_app();
    app.last_input = None;
    let (active, _event_rx, _cmd_tx) = open_question_win(&mut app, true);
    assert!(active, "idle question activates immediately");
    assert!(app.question_active());
    assert!(app.float_mgr.is_focused());

    app.update(Msg::Key(alt_m()));
    assert!(!app.question_active(), "Alt+M defers the question float");
    assert!(!app.float_mgr.is_focused(), "float releases focus on defer");
    assert_eq!(app.input_queue.len(), 1);
    assert!(app.input_queue[0].hold_until_submit);

    // The 2s idle timer must NOT release a manual hold either.
    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(!app.question_active(), "hold ignores the idle timer");
    assert!(!app.float_mgr.is_focused(), "float stays unfocused");
    assert_eq!(app.input_queue.len(), 1);

    let _ = app.handle_submit(Submission::empty());
    let _ = app.promote_deferred_if_ready();
    assert!(app.input_queue.is_empty());
    assert!(app.question_active(), "float re-promotes after submit");
    assert!(
        app.float_mgr.is_focused(),
        "focus restored on question promotion"
    );
}

/// Opens a focused centered popup and returns what its plugin holds.
fn open_popup(
    app: &mut App,
) -> (
    flume::Receiver<makima_lua::WinEvent>,
    flume::Sender<makima_lua::WinCommand>,
) {
    let (event_tx, event_rx) = flume::bounded(8);
    let (cmd_tx, cmd_rx) = flume::bounded(8);
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let config = makima_lua::FloatConfig::default();
    assert!(app.handle_open_win(buf, config, true, event_tx, cmd_rx));
    (event_rx, cmd_tx)
}

/// Enter in a form submits its first option, so a form nobody sees must never
/// get the keys.
#[test]
fn closing_a_popup_never_focuses_a_held_question() {
    let mut app = test_app();
    let (active, form_events, _form) = open_question_win(&mut app, true);
    assert!(active);
    app.update(Msg::Key(alt_m()));
    let (_popup_events, popup) = open_popup(&mut app);
    assert!(app.float_mgr.is_focused());

    popup.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.tick();
    app.update(Msg::Key(key(KeyCode::Char('h'))));

    assert!(form_events.is_empty(), "the hidden form got a key");
    assert_eq!(app.input_box.buffer.value(), "h");
    assert!(app.held_input_pending(), "the question is still held");
}

#[test]
fn closing_a_popup_gives_the_keys_back_to_the_active_question() {
    let mut app = test_app();
    let (active, form_events, _form) = open_question_win(&mut app, true);
    assert!(active);
    let (_popup_events, popup) = open_popup(&mut app);
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    assert!(form_events.is_empty(), "the popup has the keys");

    popup.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.tick();
    app.update(Msg::Key(key(KeyCode::Char('h'))));

    assert_eq!(form_events.len(), 1);
}

#[test]
fn alt_m_toggles_back_to_the_held_permission() {
    let mut app = test_app();
    app.last_input = None;
    assert!(!app.begin_input_demand(bash_perm_demand()));
    assert!(app.permission_active());

    app.update(Msg::Key(alt_m()));
    assert!(!app.permission_active());
    assert!(app.held_input_pending(), "held demand reports pending");

    let actions = app.update(Msg::Key(alt_m()));
    assert!(actions.is_empty(), "toggle yields no agent actions");
    assert!(
        app.permission_active(),
        "second Alt+M restores the held prompt"
    );
    assert!(app.input_queue.is_empty());
    assert!(!app.held_input_pending());
}

#[test]
fn alt_m_toggle_ignores_auto_deferred_head() {
    // An auto-deferral (typing window) at the head promotes via the idle
    // timer; Alt+M must not force it, nor reach past FIFO order.
    let mut app = test_app();
    app.last_input = Some(Instant::now());
    assert!(app.begin_input_demand(bash_perm_demand()));
    assert!(!app.held_input_pending());

    app.update(Msg::Key(alt_m()));
    assert!(
        !app.permission_active(),
        "auto-deferred head is not promoted by Alt+M"
    );
    assert_eq!(app.input_queue.len(), 1);

    app.last_input = Some(Instant::now() - IDLE_AGE);
    let _ = app.tick();
    assert!(app.permission_active(), "idle timer still releases it");
}

#[test]
fn defer_hint_pins_above_the_bottom_bar_until_restored() {
    let hint_row = |rows: &[String]| rows[RENDER_AREA.height as usize - 2].clone();

    let mut app = test_app();
    show_bar(
        &mut app,
        vec![entry(BOTTOM_BAR_HANDLE, BOTTOM_BAR_TEXT, BarScope::Global)],
    );
    app.last_input = None;
    assert!(!app.begin_input_demand(bash_perm_demand()));
    let baseline = rendered_area(&mut app);
    assert!(
        !hint_row(&baseline).contains("Undefer"),
        "no hint while the prompt is active"
    );

    app.update(Msg::Key(alt_m()));
    let deferred = rendered_area(&mut app);
    let row = hint_row(&deferred);
    assert!(
        row.contains("Undefer pending model input"),
        "hint appears once the demand is deferred"
    );
    assert!(
        row.starts_with('('),
        "the hint sits flush with the left edge: {row:?}"
    );
    assert!(deferred.last().unwrap().contains(BOTTOM_BAR_TEXT));

    app.update(Msg::Key(alt_m()));
    let restored = rendered_area(&mut app);
    assert!(
        !hint_row(&restored).contains("Undefer"),
        "hint clears once the demand is restored"
    );
}

#[test]
fn plan_ready_fires_once_per_draft() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = StateDir::from_path(tmp.path().to_path_buf());
    app.state.plan = PlanState::Drafting(makima_storage::plans::new_plan_path(&state_dir).unwrap());
    assert!(!app.state.plan.is_ready());

    // First WriteDone marks plan ready
    app.transition_plan(PlanTrigger::WriteDone);
    assert!(app.state.plan.is_ready());

    // Duplicate WriteDone while still ready does not transition again
    app.transition_plan(PlanTrigger::WriteDone);
    assert!(app.state.plan.is_ready());

    // Interactive prompt marks plan drafting again
    app.transition_plan(PlanTrigger::InteractivePrompt);
    assert!(!app.state.plan.is_ready());

    // Subsequent WriteDone marks plan ready for the new draft
    app.transition_plan(PlanTrigger::WriteDone);
    assert!(app.state.plan.is_ready());
}

#[test_case(Some(1) ; "focused_queue")]
#[test_case(None ; "unfocused_queue")]
fn ctrl_b_backgrounds_the_running_call_without_changing_the_queue(focus: Option<usize>) {
    let mut app = app_with_queued_message();
    app.update(agent_msg(tool_start("call", "bash")));
    app.queue_and_notify(queued_msg("second"));
    if let Some(index) = focus {
        app.queue.set_focus_at(index);
    }

    let actions = app.update(Msg::Key(kb::BACKGROUND.to_key_event()));

    assert!(matches!(
        actions.as_slice(),
        [Action::MoveToBackground { agent }] if *agent == app.selected_agent_id()
    ));
    assert_eq!(app.queue.text_messages(), ["queued", "second"]);
    assert_eq!(app.queue.focus(), focus);
}

#[test]
fn focused_queue_ctrl_b_respects_override_and_picker_precedence() {
    let mut app = app_with_queued_message();
    app.queue.set_focus_at(0);
    let key = kb::BACKGROUND.to_key_event();
    let _probe = install_override(&mut app, key.code, key.modifiers);

    let actions = app.update(Msg::Key(key));
    assert!(matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]));

    app.open_tasks();
    assert!(app.update(Msg::Key(key)).is_empty());
}

#[test]
fn a_running_tool_hints_the_background_key_until_it_moves() {
    const HINT: &str = "Ctrl+B to background";
    let mut app = streaming_app();
    app.update(agent_msg(tool_start("call_hint", "bash")));
    assert!(
        rendered(&mut app).contains(HINT),
        "a running call must name the key that moves it"
    );

    app.update(agent_msg(AgentEvent::ToolMoved {
        call: "call_hint".into(),
        tool: "bash".into(),
        summary: "call_hint".into(),
    }));
    assert!(
        !rendered(&mut app).contains(HINT),
        "a moved call must drop the hint"
    );
}

#[test]
fn a_moved_call_appears_in_tasks_until_it_finishes() {
    let mut app = test_app();
    app.update(agent_msg(AgentEvent::ToolMoved {
        call: "call_moved".into(),
        tool: "bash".into(),
        summary: "cargo test".into(),
    }));

    let entry = app
        .task_entries()
        .into_iter()
        .find(|entry| matches!(&entry.identity, TaskIdentity::Background(id) if id == "call_moved"))
        .expect("a moved call is a task");
    assert_eq!(entry.name, "cargo test");
    assert_eq!(entry.finished, Some(false), "a running call spins");

    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "call_moved".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("done".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Answers::Background,
    }))));

    let entry = app
        .task_entries()
        .into_iter()
        .find(|entry| matches!(&entry.identity, TaskIdentity::Background(id) if id == "call_moved"))
        .expect("a finished call stays listed");
    assert_eq!(entry.finished, Some(true));
}

#[test]
fn a_lost_background_call_reads_as_failed() {
    let mut app = test_app();
    app.update(agent_msg(AgentEvent::ToolMoved {
        call: "call_lost".into(),
        tool: "bash".into(),
        summary: "cargo test".into(),
    }));
    let lost = ToolDoneEvent {
        answers: Answers::Background,
        ..ToolDoneEvent::failed("call_lost", "bash".into(), "worker died")
    };
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(lost))));

    let entry = app
        .task_entries()
        .into_iter()
        .find(|entry| matches!(&entry.identity, TaskIdentity::Background(id) if id == "call_lost"))
        .expect("a lost call stays listed");
    assert_eq!(entry.finished, Some(true));
    assert_eq!(entry.context, "failed");
}

#[test]
fn background_calls_nest_under_their_agent() {
    const CHILD: &str = "child";
    const GRANDCHILD: &str = "grandchild";
    const COMMANDS: [&str; 2] = ["cargo test", "cargo build"];
    let mut app = test_app();
    let root = AgentId::generate();
    app.chats[0].agent_id = Some(root);
    let child = AgentId::generate();
    add_picker_agent(&mut app, child, root, CHILD);
    for (index, command) in COMMANDS.into_iter().enumerate() {
        let mut info = subagent_info_for_agent(child, CHILD, CHILD);
        info.parent_agent_id = Some(root);
        app.update(Msg::Agent(Box::new(Envelope {
            event: AgentEvent::ToolMoved {
                call: format!("call_{index}").into(),
                tool: "bash".into(),
                summary: command.into(),
            },
            subagent: Some(info),
            identity: Some(work_identity(1)),
        })));
    }
    add_picker_agent(&mut app, AgentId::generate(), child, GRANDCHILD);

    let rows: Vec<_> = app
        .task_entries()
        .into_iter()
        .skip(1)
        .map(|entry| (entry.name, entry.depth))
        .collect();
    assert_eq!(
        rows,
        [
            (CHILD.to_owned(), 1),
            (GRANDCHILD.to_owned(), 2),
            (COMMANDS[0].to_owned(), 2),
            (COMMANDS[1].to_owned(), 2),
        ]
    );
}

#[test]
fn selecting_a_background_task_row_renders_its_chat() {
    let mut app = test_app();
    app.update(agent_msg(AgentEvent::ToolMoved {
        call: "call_moved".into(),
        tool: "bash".into(),
        summary: "cargo test".into(),
    }));
    app.open_tasks();
    let index = app
        .task_picker
        .items()
        .unwrap()
        .iter()
        .position(|entry| matches!(&entry.identity, TaskIdentity::Background(_)))
        .expect("the moved call is listed");
    app.task_picker.select(index);
    assert_eq!(app.resolve_render_chat(), 0);
}

/// Where the prompt of a call is when the call stops waiting for the answer.
#[derive(Clone, Copy)]
enum Prompt {
    Open,
    /// Until the user stops typing.
    Queued,
    /// By the user, until the next submit.
    PutOff,
}

/// The run that asked can be gone by then, as after a cancel.
#[test_case(Prompt::Open, 1 ; "open")]
#[test_case(Prompt::Queued, 1 ; "queued")]
#[test_case(Prompt::PutOff, 1 ; "put_off")]
#[test_case(Prompt::Open, STALE_RUN ; "open_of_an_old_run")]
#[test_case(Prompt::Queued, STALE_RUN ; "queued_of_an_old_run")]
fn a_withdrawn_prompt_goes_and_the_next_one_stays(prompt: Prompt, run: u64) {
    let mut app = streaming_app();
    if matches!(prompt, Prompt::Queued) {
        app.last_input = Some(Instant::now());
    }
    let (gone, stays) = (bash_perm_demand(), bash_perm_demand());
    let ask_of = |demand: &InputDemand| demand.perm.as_ref().unwrap().ask.clone();
    let (gone_ask, stays_ask) = (ask_of(&gone), ask_of(&stays));
    app.begin_input_demand(gone);
    if matches!(prompt, Prompt::PutOff) {
        assert!(app.defer_active_input());
    }
    app.begin_input_demand(stays);

    let withdrawn = AgentEvent::PermissionWithdrawn {
        call: "call".into(),
        ask: gone_ask,
    };
    app.update(agent_msg_with_run_id(withdrawn, run));
    app.last_input = None;
    let _ = app.tick();
    assert!(app.input_queue.is_empty());
    assert!(app.permission_active());
    assert_eq!(app.permission_prompt.answer_key(), Some(&stays_ask));
}

/// What the turn that made a call does after the call moved.
#[derive(Clone, Copy)]
enum TurnEnds {
    Done,
    Failed,
    Cancelled,
}

/// The color of a row is all that tells its state, so a call that runs on after
/// its turn, and the calls under it, must not look failed. Their own end counts.
#[test_case(TurnEnds::Done, false ; "done_then_ok")]
#[test_case(TurnEnds::Done, true ; "done_then_failed")]
#[test_case(TurnEnds::Failed, false ; "failed_turn")]
#[test_case(TurnEnds::Cancelled, false ; "cancelled_then_ok")]
#[test_case(TurnEnds::Cancelled, true ; "cancelled_then_failed")]
fn a_moved_call_runs_until_its_own_end(turn: TurnEnds, fails: bool) {
    const CALL: &str = "call";
    const LEFT: &str = "left_behind";
    let nested = || CallRef::outermost(CALL).child("nested".to_owned());
    let (mut app, _rx) = running_root_app();
    app.update(agent_msg(tool_start(LEFT, "bash")));
    app.update(agent_msg(tool_start(CALL, "batch")));
    let AgentEvent::ToolStart(start) = tool_start("nested", "bash") else {
        unreachable!()
    };
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: nested(),
        ..*start
    }))));
    app.update(agent_msg(AgentEvent::ToolMoved {
        call: CALL.into(),
        tool: "batch".into(),
        summary: "x".into(),
    }));
    match turn {
        TurnEnds::Done => {
            app.update(done_event());
        }
        TurnEnds::Failed => {
            app.update(agent_msg(AgentEvent::ControlError {
                message: "down".into(),
            }));
        }
        TurnEnds::Cancelled => cancel_app(&mut app),
    }
    let status = |app: &App, id: &str| {
        let chat = &app.chats[0];
        let mut rows = (0..chat.message_count()).filter_map(|index| chat.message_at(index));
        rows.find_map(|row| find_status(row, id)).unwrap()
    };
    assert_eq!(status(&app, LEFT), ToolStatus::Error);
    assert_eq!(status(&app, CALL), ToolStatus::InProgress);
    assert_eq!(status(&app, "nested"), ToolStatus::InProgress);

    for call in [nested(), CALL.into()] {
        let answers = if call.is_nested() {
            Answers::Parent
        } else {
            Answers::Background
        };
        app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            is_error: fails,
            answers,
            ..ToolDoneEvent::failed(call, "bash".into(), "said")
        }))));
    }
    let ended = if fails {
        ToolStatus::Error
    } else {
        ToolStatus::Success
    };
    assert_eq!(status(&app, CALL), ended);
    assert_eq!(status(&app, "nested"), ended);
}

fn find_status(row: &DisplayMessage, id: &str) -> Option<ToolStatus> {
    match &row.role {
        DisplayRole::Tool(tool) if tool.id == id => Some(tool.status),
        _ => row.calls.iter().find_map(|call| find_status(call, id)),
    }
}

/// Closing an agent cancels its background calls as well.
#[test]
fn a_closed_agent_ends_the_rows_of_its_background_calls() {
    let mut app = streaming_app();
    app.update(subagent_msg(tool_start("call", "bash"), "task", None));
    app.update(subagent_msg(
        AgentEvent::ToolMoved {
            call: "call".into(),
            tool: "bash".into(),
            summary: "x".into(),
        },
        "task",
        None,
    ));
    assert_eq!(app.chats[1].in_progress_count(), 1);
    app.update(subagent_msg(AgentEvent::SubagentClosed, "task", None));
    assert_eq!(app.chats[1].in_progress_count(), 0);
}
