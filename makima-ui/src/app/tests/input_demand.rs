use super::bar::{entry, show_bar};
use super::*;
use crate::app::Notification;
use crate::app::view::QUESTION_WAITS;
use crate::components::ToolStatus;
use crate::components::front::PAUSE_TO_ANSWER;
use crate::components::session_screen::SOON;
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
const PROMPT_TITLE: &str = "Permission Required";

/// An open prompt of the agent in chat {asker} called {name}, seen from the
/// chat {viewed}, as {width} by {height} cells show it.
fn asked_by(asker: usize, name: &str, viewed: usize, (width, height): (u16, u16)) -> Vec<String> {
    let mut app = app_with_subagent();
    app.active_chat = viewed;
    app.chats[asker].name = name.into();
    let agent = app.chats[asker].agent_id.unwrap();
    ask_and_read(&mut app, permission_of(agent, PERM_SCOPE.into()));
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
        ask_and_read(&mut app, bash_perm_demand());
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
    let command = format!("{}{TAIL}", "word ".repeat(1_000));
    ask_and_read(&mut app, permission_of(AgentId::generate(), command));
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

fn press(app: &mut App, code: KeyCode) {
    app.update(Msg::Key(key(code)));
}

fn close(app: &mut App, window: &flume::Sender<makima_lua::WinCommand>) {
    window.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.tick();
}

#[test]
fn a_permission_shows_once_the_user_stops_writing() {
    let mut app = test_app();
    let (_, _, _, empty, _) = app.layout_geometry(RENDER_AREA);
    app.keep_writing();
    ask_and_read(&mut app, bash_perm_demand());
    let screen = rendered(&mut app);
    assert!(!screen.contains(PROMPT_TITLE), "{screen}");
    assert!(screen.contains(PAUSE_TO_ANSWER.trim()), "{screen}");
    let (_, _, _, input, _) = app.layout_geometry(RENDER_AREA);
    assert_eq!(input.height, empty.height, "the field stays");
    assert!(!app.any_overlay_open() && !app.has_modal_overlay());
    let zone = app.screen.pointer.zones.zone_at(input.y + 1, input.x + 1);
    assert_eq!(zone.unwrap().zone, SelectionZone::Input);

    press(&mut app, KeyCode::Char('y'));
    assert_eq!(app.input_box.buffer.value(), "y");
    assert!(app.permission_prompt.is_open(), "it was not answered");

    app.pause();
    assert!(app.permission_active());
    press(&mut app, KeyCode::Char('y'));
    assert!(!app.permission_prompt.is_open());
}

/// asks-10
#[test]
fn what_comes_up_takes_nothing_for_a_moment() {
    let mut app = test_app();
    app.ask_user(bash_perm_demand());
    assert!(app.permission_active(), "it shows at once");
    assert!(app.cadence().frame().is_some(), "wakes up for its end");
    press(&mut app, KeyCode::Char('y'));
    assert!(app.permission_prompt.is_open());
    assert_eq!(app.input_box.buffer.value(), "y", "it was for the field");
    assert!(!app.permission_active(), "the user writes");
}

#[test]
fn an_enter_that_is_held_answers_nothing() {
    let mut app = test_app();
    app.ask_user(Demand::Permission {
        ask: shown_key(&AnswerRouter::default().register(AgentId::generate())),
        tool: makima_config::ToolKey::native(PERM_TOOL),
        scopes: Vec::new(),
    });
    press(&mut app, KeyCode::Enter);
    app.asks.pass(makima_client::view::MOMENT);
    // For a session of the allowed kind it takes an Enter to confirm.
    press(&mut app, KeyCode::Char('s'));
    press(&mut app, KeyCode::Enter);
    assert!(app.permission_prompt.is_open());
    app.read_asks();
    press(&mut app, KeyCode::Enter);
    assert!(!app.permission_prompt.is_open());
}

/// asks-11: what the user opened keeps the keys, whatever comes up meanwhile and however long that is there.
#[test_case(|app| { app.run_builtin(BuiltinAction::ModelPicker); }, |app| app.model_picker.is_open() ; "a_list")]
#[test_case(|app| { app.run_builtin(BuiltinAction::Search); }, |app| app.screen.search.is_open() ; "the_search")]
#[test_case(|app| { app.run_builtin(BuiltinAction::Help); }, |app| app.help_modal.is_open() ; "the_help")]
fn a_permission_waits_below_what_the_user_opened(open: fn(&mut App), is_open: fn(&App) -> bool) {
    let mut app = test_app();
    open(&mut app);
    ask_and_read(&mut app, bash_perm_demand());
    press(&mut app, KeyCode::Char('y'));
    assert!(is_open(&app) && app.permission_prompt.is_open());

    press(&mut app, KeyCode::Esc);
    assert!(!is_open(&app));
    press(&mut app, KeyCode::Char('y'));
    assert!(app.permission_prompt.is_open(), "it just came up anew");
    app.pause();
    press(&mut app, KeyCode::Char('y'));
    assert!(!app.permission_prompt.is_open());
}

/// One `y` closed the menu of the mode and allowed a command.
#[test]
fn a_key_that_closes_a_menu_does_not_answer_what_is_below() {
    let mut app = test_app();
    ask_and_read(&mut app, bash_perm_demand());
    app.run_builtin(BuiltinAction::PermissionMenu);
    app.read_asks();
    press(&mut app, KeyCode::Char('y'));
    assert!(!app.screen.menu.is_open());
    assert!(app.permission_prompt.is_open());
    assert_eq!(app.input_box.buffer.value(), "y", "as for any that came up");
    app.pause();
    press(&mut app, KeyCode::Char('y'));
    assert!(!app.permission_prompt.is_open());
}

fn confirmed_permission(app: &mut App) {
    ask_and_read(app, bash_perm_demand());
    press(app, KeyCode::Char('s'));
}

/// asks-10. The second Enter sent what was half written.
#[test_case(confirmed_permission ; "a_permission")]
#[test_case(|app| { app.run_builtin(BuiltinAction::PermissionMenu); } ; "a_menu")]
fn an_enter_right_behind_one_that_closed_a_box_sends_nothing(open: fn(&mut App)) {
    const DRAFT: &str = "half written";
    let mut app = test_app();
    app.input_box.edit_input(DRAFT, DRAFT.len());
    open(&mut app);
    for _ in 0..3 {
        press(&mut app, KeyCode::Enter);
    }
    assert!(!app.permission_prompt.is_open() && !app.screen.menu.is_open());
    assert_eq!(app.input_box.buffer.value(), DRAFT);

    press(&mut app, KeyCode::Char('!'));
    press(&mut app, KeyCode::Enter);
    assert!(app.input_box.is_empty(), "the user went on writing");
}

/// With `/theme` open, Down and Enter began to implement a plan.
#[test]
fn a_plan_waits_below_a_list() {
    let mut app = test_app();
    app.theme_picker.open();
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, "test-plan.md");
    press(&mut app, KeyCode::Down);
    let actions = app.update(Msg::Key(key(KeyCode::Enter)));
    assert!(!app.plan_approval_pending, "{}", actions.len());
    assert!(!app.theme_picker.is_open() && app.plan_form.is_visible());
}

/// The keys do nothing then, so the user has to see why.
#[test]
fn what_comes_up_says_that_it_takes_nothing_yet() {
    let mut plan = test_app();
    set_root_mode(&mut plan, Mode::Plan);
    plan.state.plan = PlanState::Drafting("test-plan.md".into());
    plan.plan_form.on_plan_ready();
    let mut permission = test_app();
    permission.ask_user(bash_perm_demand());
    for mut app in [plan, permission] {
        let _ = app.follow_asks();
        assert!(rendered(&mut app).contains(SOON));
        app.pause();
        assert!(!rendered(&mut app).contains(SOON));
    }
}

/// A letter for the filter of `/history` allowed a command.
#[test]
fn a_permission_waits_while_the_user_writes_in_a_window() {
    let mut app = test_app();
    let (events, window) = open_popup(&mut app);
    press(&mut app, KeyCode::Char('q'));
    ask_and_read(&mut app, bash_perm_demand());
    press(&mut app, KeyCode::Char('y'));
    assert_eq!(keys_in(&events), 2);
    assert!(app.permission_prompt.is_open() && !app.permission_active());

    app.pause();
    press(&mut app, KeyCode::Char('y'));
    assert_eq!(keys_in(&events), 0, "a permission goes before a window");
    assert!(!app.permission_prompt.is_open());
    close(&mut app, &window);
}

#[test]
fn a_list_is_drawn_above_a_permission() {
    let mut app = app_with_tall_model_picker();
    open_permission(&mut app, PERM_TOOL);
    let (_, bottom, _, _, _) = app.layout_geometry(RENDER_AREA);
    let rows = rendered_area(&mut app);
    let covered = rows[bottom.y as usize..bottom.bottom() as usize].concat();
    assert!(covered.contains("model-"), "{covered}");
}

/// On a small terminal they overlap.
#[test]
fn a_permission_is_drawn_above_a_window() {
    let mut app = test_app();
    let _window = open_popup(&mut app);
    open_permission(&mut app, PERM_TOOL);
    let (_, bottom, _, _, _) = app.layout_geometry(RENDER_AREA);
    let rows = rendered_area(&mut app);
    let prompt = rows[bottom.y as usize..bottom.bottom() as usize].concat();
    assert!(prompt.contains(PROMPT_TITLE) && prompt.contains("defer"));
}

#[test]
fn a_question_in_a_window_gets_the_focus_once_the_user_stops_writing() {
    let mut app = test_app();
    app.keep_writing();
    let (events, _window) = open_question_win(&mut app, true);
    assert!(!app.question_active() && !app.screen.floats.is_focused());
    press(&mut app, KeyCode::Char('y'));
    assert_eq!(keys_in(&events), 0);

    app.pause();
    assert!(app.question_active() && app.screen.floats.is_focused());
    press(&mut app, KeyCode::Char('y'));
    assert_eq!(keys_in(&events), 1);
}

/// How many keys a window got since the last call.
pub(super) fn keys_in(events: &flume::Receiver<makima_lua::WinEvent>) -> usize {
    events
        .drain()
        .filter(|event| matches!(event, makima_lua::WinEvent::Key { .. }))
        .count()
}

/// The keys belong to the window the user is in, so Esc or Enter meant for it
/// must not dismiss or answer a question that arrives meanwhile.
#[test_case(false ; "arrives_while_idle")]
#[test_case(true ; "arrives_while_typing")]
fn a_question_waits_until_the_focused_popup_closes(writes: bool) {
    let mut app = test_app();
    app.ui_config.bell.ask = true;
    let (popup_events, popup) = open_popup(&mut app);
    if writes {
        app.keep_writing();
    }
    let (form_events, _form) = open_question_win(&mut app, true);
    app.pause();
    assert!(app.take_pending_bell(), "the user may be away");
    assert!(rendered(&mut app).contains(QUESTION_WAITS));
    assert!(app.awaiting_input());
    assert_eq!(app.attention(), Some(Notification::QuestionRequested));
    press(&mut app, KeyCode::Esc);
    assert_eq!(keys_in(&popup_events), 1);
    assert_eq!(keys_in(&form_events), 0);

    close(&mut app, &popup);
    assert!(app.question_active());
    assert!(!rendered(&mut app).contains(QUESTION_WAITS));
    press(&mut app, KeyCode::Enter);
    assert_eq!(keys_in(&form_events), 0, "it just came up anew");
    app.pause();
    press(&mut app, KeyCode::Enter);
    assert_eq!(keys_in(&form_events), 1);
}

/// Neither ends with the clock, and a due deadline would spin the event loop.
#[test_case(false ; "behind_a_popup")]
#[test_case(true ; "put_off")]
fn a_question_that_waits_for_the_user_sets_no_deadline(put_off: bool) {
    let mut app = test_app();
    let _popup = (!put_off).then(|| open_popup(&mut app));
    let _form = open_question_win(&mut app, true);
    if put_off {
        app.update(Msg::Key(alt_m()));
    }
    app.pause();
    assert_ne!(app.cadence().frame(), Some(Duration::ZERO));
}

#[test]
fn a_question_in_a_window_is_drawn_below_a_list() {
    let mut app = app_with_tall_model_picker();
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.append(makima_agent::SnapshotLine::plain(QUESTION_TEXT.into()));
    let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.handle_open_win(buf, below_input_config(8), true, event_tx, cmd_rx);
    app.read_asks();
    let (_, _, _, _, splits) = app.layout_geometry(RENDER_AREA);
    let below = splits.rect(makima_lua::Split::Below).unwrap();
    let below = below.y as usize..below.bottom() as usize;
    let covered = rendered_area(&mut app)[below.clone()].concat();
    assert!(covered.contains("Enter confirm"), "{covered}");

    app.model_picker.close();
    app.read_asks();
    let shown = rendered_area(&mut app)[below].concat();
    assert!(
        shown.contains(QUESTION_TEXT) && shown.contains("defer"),
        "{shown}"
    );
}

#[test]
fn the_bell_rings_when_something_that_is_asked_shows() {
    let mut app = streaming_app();
    app.keep_writing();
    let answer = register_root_answer(&mut app);
    let actions = ask(&mut app, permission_request_event(answer.key()), None);
    assert!(actions.iter().all(|it| !matches!(it, Action::Bell)));
    assert!(!app.take_pending_bell());
    app.pause();
    assert!(app.permission_active() && app.take_pending_bell());
    app.pause();
    assert!(!app.take_pending_bell(), "once");
}

/// Also below a list: the user may look away from it.
#[test]
fn the_bell_rings_for_a_permission_below_a_list() {
    let mut app = streaming_app();
    app.run_builtin(BuiltinAction::ModelPicker);
    let answer = register_root_answer(&mut app);
    ask(&mut app, permission_request_event(answer.key()), None);
    assert!(app.take_pending_bell());
}

#[test]
fn writing_does_not_hide_a_question_that_is_there() {
    let mut app = test_app();
    let (_events, _window) = open_question_win(&mut app, true);
    app.keep_writing();
    let _ = app.tick();
    assert!(app.question_active() && app.screen.floats.is_focused());
}

/// It asks nothing, so it never waits, and the plan stays as it is.
#[test_case(makima_lua::Split::Below, true ; "below")]
#[test_case(makima_lua::Split::Panel, false ; "panel")]
#[test_case(makima_lua::Split::None, true ; "popup")]
fn a_window_that_asks_nothing_opens_at_once(split: makima_lua::Split, focus: bool) {
    let mut app = test_app();
    app.keep_writing();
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
    app.handle_open_win(buf, config, focus, event_tx, cmd_rx);
    assert_eq!(app.screen.floats.is_focused(), focus);
    assert!(!app.awaiting_input() && !app.take_pending_bell());
    assert!(app.state.plan.is_ready());
}

#[test]
fn one_ask_shows_after_the_other() {
    let mut app = test_app();
    app.keep_writing();
    app.ask_user(bash_perm_demand());
    let (_events, _window) = open_question_win(&mut app, true);
    assert!(!app.screen.floats.is_focused() && !app.take_pending_bell());

    app.pause();
    assert!(app.permission_active() && !app.question_active());
    press(&mut app, KeyCode::Char('y'));
    assert!(app.question_active());
    assert!(!app.screen.floats.is_focused(), "not under a finger");
    app.pause();
    assert!(app.screen.floats.is_focused());
}

/// Nothing was sent, so the user did not write yet what they put it off for.
#[test]
fn an_enter_without_a_message_leaves_what_was_put_off() {
    let mut app = test_app();
    ask_and_read(&mut app, bash_perm_demand());
    app.update(Msg::Key(alt_m()));
    app.pause();
    press(&mut app, KeyCode::Enter);
    assert!(app.is_put_off() && !app.permission_active());
}

/// asks-11: what is pasted goes where the keys go.
#[test]
fn a_menu_takes_what_is_pasted() {
    let mut app = test_app();
    app.run_builtin(BuiltinAction::PermissionMenu);
    app.update(Msg::Paste("pasted".into()));
    assert!(app.screen.menu.is_open() && app.input_box.is_empty());
}

#[test]
fn alt_m_does_nothing_without_an_ask() {
    let mut app = test_app();
    assert!(app.update(Msg::Key(alt_m())).is_empty());
    assert!(!app.is_put_off());
}

#[derive(Clone, Copy)]
enum ComesBack {
    WithAltM,
    WithTheNextMessage,
}

/// What was typed for the model stays, as it was typed for this very prompt.
#[test_case(ComesBack::WithAltM ; "with_alt_m")]
#[test_case(ComesBack::WithTheNextMessage ; "with_the_next_message")]
fn a_permission_that_was_put_off_comes_back(how: ComesBack) {
    let mut app = test_app();
    ask_and_read(&mut app, bash_perm_demand());
    for code in ['n', 'n', 'o'] {
        press(&mut app, KeyCode::Char(code));
    }
    let row = |app: &mut App| {
        let rows = rendered_area(app);
        rows.into_iter().find(|row| row.contains("guide"))
    };
    let typed = row(&mut app).expect("the advice is on screen");

    app.update(Msg::Key(alt_m()));
    app.pause();
    assert!(!app.permission_active() && app.is_put_off());
    assert!(!app.awaiting_input());
    press(&mut app, KeyCode::Char('h'));
    assert_eq!(app.input_box.buffer.value(), "h");

    match how {
        ComesBack::WithAltM => {
            app.update(Msg::Key(alt_m()));
        }
        ComesBack::WithTheNextMessage => {
            app.press_enter();
        }
    }
    let _ = app.tick();
    assert!(app.permission_active() && !app.is_put_off());
    app.pause();
    assert_eq!(row(&mut app).unwrap(), typed);
}

#[test]
fn a_question_in_a_window_that_was_put_off_comes_back_with_the_focus() {
    let mut app = test_app();
    let (_events, _window) = open_question_win(&mut app, true);
    app.update(Msg::Key(alt_m()));
    app.pause();
    assert!(!app.question_active() && !app.screen.floats.is_focused());

    press(&mut app, KeyCode::Char('h'));
    app.press_enter();
    app.pause();
    assert!(app.question_active() && app.screen.floats.is_focused());
}

/// Opens a focused centered popup and returns what its plugin holds.
pub(super) fn open_popup(
    app: &mut App,
) -> (
    flume::Receiver<makima_lua::WinEvent>,
    flume::Sender<makima_lua::WinCommand>,
) {
    let (event_tx, event_rx) = flume::bounded(8);
    let (cmd_tx, cmd_rx) = flume::bounded(8);
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let config = makima_lua::FloatConfig::default();
    app.handle_open_win(buf, config, true, event_tx, cmd_rx);
    (event_rx, cmd_tx)
}

/// Enter in a form submits its first option, so a form nobody sees must never
/// get the keys.
#[test]
fn closing_a_popup_never_focuses_a_question_that_was_put_off() {
    let mut app = test_app();
    let (events, _window) = open_question_win(&mut app, true);
    app.update(Msg::Key(alt_m()));
    let (_popup_events, popup) = open_popup(&mut app);
    assert!(app.screen.floats.is_focused());

    close(&mut app, &popup);
    app.pause();
    press(&mut app, KeyCode::Char('h'));
    assert!(events.is_empty(), "the hidden form got a key");
    assert_eq!(app.input_box.buffer.value(), "h");
    assert!(app.is_put_off());
}

#[test]
fn closing_a_popup_gives_the_keys_back_to_the_question() {
    let mut app = test_app();
    let (events, _window) = open_question_win(&mut app, true);
    let (_popup_events, popup) = open_popup(&mut app);
    press(&mut app, KeyCode::Down);
    assert!(events.is_empty(), "the popup has the keys");

    close(&mut app, &popup);
    app.pause();
    press(&mut app, KeyCode::Down);
    assert_eq!(events.len(), 1);
}

#[test]
fn the_hint_of_what_was_put_off_is_above_the_bottom_bar_until_it_comes_back() {
    let hint_row = |app: &mut App| rendered_area(app)[RENDER_AREA.height as usize - 2].clone();
    let mut app = test_app();
    show_bar(
        &mut app,
        vec![entry(BOTTOM_BAR_HANDLE, BOTTOM_BAR_TEXT, BarScope::Global)],
    );
    ask_and_read(&mut app, bash_perm_demand());
    assert!(!hint_row(&mut app).contains("Undefer"));

    app.update(Msg::Key(alt_m()));
    let row = hint_row(&mut app);
    assert!(row.contains("Undefer pending model input"));
    assert!(row.starts_with('('), "flush with the left edge: {row:?}");
    let rows = rendered_area(&mut app);
    assert!(rows.last().unwrap().contains(BOTTOM_BAR_TEXT));

    app.update(Msg::Key(alt_m()));
    assert!(!hint_row(&mut app).contains("Undefer"));
}

#[test]
fn plan_ready_fires_once_per_draft() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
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
    app.update(agent_msg(AgentEvent::Post(Post {
        text: "I run it".into(),
        level: PostLevel::Info,
        agent: None,
    })));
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
        .find(|entry| matches!(&entry.of.identity, TaskIdentity::Background(id) if id == "call_moved"))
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
        .find(|entry| matches!(&entry.of.identity, TaskIdentity::Background(id) if id == "call_moved"))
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
        ..ToolDoneEvent::failed("call_lost", "bash", "worker died")
    };
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(lost))));

    let entry = app
        .task_entries()
        .into_iter()
        .find(
            |entry| matches!(&entry.of.identity, TaskIdentity::Background(id) if id == "call_lost"),
        )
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
        .position(|entry| matches!(&entry.of.identity, TaskIdentity::Background(_)))
        .expect("the moved call is listed");
    app.task_picker.select(index);
    assert_eq!(app.resolve_render_chat(), 0);
}

/// Where the prompt of a call is when the call stops waiting for the answer.
#[derive(Clone, Copy)]
enum Prompt {
    Open,
    /// Until the user stops writing.
    HeldBack,
    /// By the user, until the next message.
    PutOff,
}

/// The run that asked can be gone by then, as after a cancel.
#[test_case(Prompt::PutOff ; "put_off")]
#[test_case(Prompt::Open ; "open")]
#[test_case(Prompt::HeldBack ; "held_back")]
fn a_withdrawn_prompt_goes_and_the_next_one_stays(prompt: Prompt) {
    let mut app = streaming_app();
    if matches!(prompt, Prompt::HeldBack) {
        app.keep_writing();
    }
    ask_and_read(&mut app, bash_perm_demand());
    let gone = app.permission_prompt.answer_key().unwrap();
    if matches!(prompt, Prompt::PutOff) {
        app.update(Msg::Key(alt_m()));
    }
    app.ask_user(bash_perm_demand());
    app.update(Msg::Ask(AskNews::Withdrawn(gone)));
    app.pause();
    assert!(app.permission_active() && app.asks.waiting.is_empty());
    assert_ne!(app.permission_prompt.answer_key(), Some(gone));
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
            ..ToolDoneEvent::failed(call, "bash", "said")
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
