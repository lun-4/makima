use super::*;
use crate::clipboard::ClipboardState;
use crate::components::event_rows::format_child_result_notice;
use makima_lua::test_support::keymap_reader_with;
use makima_lua::{KeymapEntry, KeymapRhs};
use test_case::test_case;

const PROMPT: &str = "fix the flaky test";
const COPY_ERROR: &str = "no display";
const MOVED_TO: (KeyCode, KeyModifiers) = (KeyCode::Char('c'), KeyModifiers::ALT);
const MODE_MOVED_TO: (KeyCode, KeyModifiers) = (KeyCode::Char('g'), KeyModifiers::ALT);
const CTRL_SHIFT: KeyModifiers = KeyModifiers::CONTROL.union(KeyModifiers::SHIFT);
const PLAN_MODE: &str = "plan";
const CTRL_G: (KeyCode, KeyModifiers) = (KeyCode::Char('g'), KeyModifiers::CONTROL);
const CTRL_V: (KeyCode, KeyModifiers) = (KeyCode::Char('v'), KeyModifiers::CONTROL);
const CTRL_TAB: (KeyCode, KeyModifiers) = (KeyCode::Tab, KeyModifiers::CONTROL);
const ESC: (KeyCode, KeyModifiers) = (KeyCode::Esc, KeyModifiers::NONE);
const WAITS_FOR_SECOND_ESC_MS: u64 = 3_600_000;
const PLAN_TEXT: &str = "the plan";
const PLAN_FILE: &str = "plan.md";
const EDITOR_HINT: &str = "to open in editor";
const TASKS_HINT: &str = "for Tasks";
const CHILD: &str = "reviewer";
const PERM_TOOL: &str = "bash";
const CTRL_C: (KeyCode, KeyModifiers) = (KeyCode::Char('c'), KeyModifiers::CONTROL);
const CUT_KEY: (KeyCode, KeyModifiers) = (KeyCode::Char('y'), CTRL_SHIFT);
const PLUGIN_DESC: &str = "Say hello";
const PLUGIN_KEY: (KeyCode, KeyModifiers) = (KeyCode::F(5), KeyModifiers::NONE);
const PLUGIN_LABEL: &str = "F5";
const MOVED_LABEL: &str = "Alt+C";
const BACKGROUND_HINT: &str = "to background";
const COPY_ROW: &str = "Copy the whole prompt";
const CUT_ROW: &str = "Cut the whole prompt";
const HELP_WIDTH: u16 = 120;
const HELP_HEIGHT: u16 = 300;

fn app_with_prompt(copy_error: Option<&'static str>) -> App {
    let mut app = test_app();
    app.clipboard = ClipboardState::stub(copy_error);
    app.input_box.handle_paste(PROMPT);
    app.update(Msg::Key(key(KeyCode::Home)));
    app
}

fn press(app: &mut App, (code, modifiers): (KeyCode, KeyModifiers)) -> Vec<Action> {
    app.update(Msg::Key(KeyEvent::new(code, modifiers)))
}

fn entry((key, modifiers): (KeyCode, KeyModifiers), rhs: KeymapRhs, desc: &str) -> KeymapEntry {
    KeymapEntry {
        key,
        modifiers,
        desc: desc.to_owned(),
        plugin: Arc::from("init"),
        id: OVERRIDE_ID,
        wakes_agent: false,
        rhs,
    }
}

fn bind_all(app: &mut App, entries: Vec<KeymapEntry>) {
    app.keymap_reader = keymap_reader_with(entries);
}

fn bind(app: &mut App, key: (KeyCode, KeyModifiers), rhs: KeymapRhs) {
    bind_all(app, vec![entry(key, rhs, "")]);
}

fn notices(app: &App) -> Vec<&str> {
    app.fixture
        .notices
        .iter()
        .map(|notice| notice.text.as_str())
        .collect()
}

#[test]
fn ctrl_y_copies_the_whole_prompt() {
    let mut app = app_with_prompt(None);

    press(&mut app, (KeyCode::Char('y'), KeyModifiers::CONTROL));

    assert_eq!(app.clipboard.copied(), [PROMPT]);
    assert_eq!(app.input_box.buffer.value(), PROMPT);
    assert_eq!(notices(&app), [FLASH_PROMPT_COPIED]);
}

#[test_case(KeyCode::Char('y'), CTRL_SHIFT ; "small_letter")]
#[test_case(KeyCode::Char('Y'), CTRL_SHIFT ; "capital_letter")]
#[test_case(KeyCode::Char('Y'), KeyModifiers::CONTROL ; "capital_letter_without_shift")]
fn ctrl_shift_y_cuts_the_prompt(code: KeyCode, modifiers: KeyModifiers) {
    let mut app = app_with_prompt(None);

    press(&mut app, (code, modifiers));

    assert_eq!(app.clipboard.copied(), [PROMPT]);
    assert!(app.input_box.buffer.value().is_empty());
}

#[test]
fn cut_keeps_the_prompt_when_the_copy_fails() {
    let mut app = app_with_prompt(Some(COPY_ERROR));

    press(&mut app, (KeyCode::Char('y'), CTRL_SHIFT));

    assert_eq!(app.input_box.buffer.value(), PROMPT);
    let [notice] = notices(&app)[..] else {
        panic!("one notice expected, got {:?}", notices(&app));
    };
    assert!(notice.starts_with(COPY_FAILED_PREFIX), "{notice}");
    assert!(notice.contains(COPY_ERROR), "{notice}");
}

/// OSC 52 is all that is left, and the terminal never says whether it took it.
#[test]
fn cut_keeps_the_prompt_when_only_the_terminal_may_have_it() {
    let mut app = app_with_prompt(None);
    app.clipboard = ClipboardState::stub_terminal_only();

    press(&mut app, (KeyCode::Char('y'), CTRL_SHIFT));

    assert_eq!(app.input_box.buffer.value(), PROMPT);
    assert_eq!(notices(&app), [FLASH_PROMPT_SENT_KEPT]);
}

#[test_case(BuiltinAction::CopyPrompt ; "copy")]
#[test_case(BuiltinAction::CutPrompt ; "cut")]
fn an_empty_prompt_copies_nothing(action: BuiltinAction) {
    let mut app = test_app();
    app.clipboard = ClipboardState::stub(None);

    app.run_builtin(action);

    assert!(app.clipboard.copied().is_empty());
    assert!(notices(&app).is_empty());
}

#[test_case(BuiltinAction::CopyPrompt, (KeyCode::Char('y'), KeyModifiers::CONTROL), PROMPT ; "copy")]
#[test_case(BuiltinAction::CutPrompt, (KeyCode::Char('y'), CTRL_SHIFT), "" ; "cut")]
fn a_keymap_moves_the_action_and_frees_its_old_key(
    action: BuiltinAction,
    old_key: (KeyCode, KeyModifiers),
    left: &str,
) {
    let mut app = app_with_prompt(None);
    bind(&mut app, MOVED_TO, KeymapRhs::Action(action));

    press(&mut app, old_key);
    assert!(app.clipboard.copied().is_empty());
    assert_eq!(app.input_box.buffer.value(), PROMPT);

    press(&mut app, MOVED_TO);
    assert_eq!(app.clipboard.copied(), [PROMPT]);
    assert_eq!(app.input_box.buffer.value(), left);
}

#[test]
fn a_keymap_moves_the_mode_toggle_off_shift_tab() {
    let mut app = test_app();
    bind(
        &mut app,
        MODE_MOVED_TO,
        KeymapRhs::Action(BuiltinAction::ToggleMode),
    );

    assert!(app.update(Msg::Key(key(KeyCode::BackTab))).is_empty());
    let actions = press(&mut app, MODE_MOVED_TO);
    assert!(matches!(&actions[..], [Action::ChangeMode(id)] if id == PLAN_MODE));
}

#[test]
fn a_released_default_reaches_no_field() {
    let mut app = app_with_prompt(None);
    app.update(Msg::Key(key(KeyCode::End)));
    bind(
        &mut app,
        (kb::DELETE_WORD.code, kb::DELETE_WORD.modifiers),
        KeymapRhs::Released,
    );

    assert!(
        app.update(Msg::Key(kb::DELETE_WORD.to_key_event()))
            .is_empty()
    );
    assert_eq!(app.input_box.buffer.value(), PROMPT);
}

#[test]
fn an_editing_action_edits_the_prompt() {
    let mut app = app_with_prompt(None);
    app.update(Msg::Key(key(KeyCode::End)));

    app.run_builtin(BuiltinAction::DeleteWord);

    assert_eq!(app.input_box.buffer.value(), "fix the flaky ");
}

#[test_case(CTRL_G ; "a_ctrl_key")]
#[test_case(MODE_MOVED_TO ; "an_alt_key")]
#[test_case(CTRL_TAB ; "ctrl_tab")]
fn the_mode_toggle_runs_on_any_key_it_moves_to(moved_to: (KeyCode, KeyModifiers)) {
    let mut app = test_app();
    bind(
        &mut app,
        moved_to,
        KeymapRhs::Action(BuiltinAction::ToggleMode),
    );

    let actions = press(&mut app, moved_to);

    assert!(matches!(&actions[..], [Action::ChangeMode(id)] if id == PLAN_MODE));
}

#[test]
fn an_action_on_ctrl_c_runs_in_its_place() {
    let mut app = app_with_prompt(None);
    bind(
        &mut app,
        CTRL_C,
        KeymapRhs::Action(BuiltinAction::CopyPrompt),
    );

    press(&mut app, CTRL_C);

    assert_eq!(app.clipboard.copied(), [PROMPT]);
    assert_eq!(app.input_box.buffer.value(), PROMPT);
}

#[test]
fn cut_leaves_the_images_it_did_not_copy() {
    let mut app = app_with_prompt(None);
    with_image(&mut app);

    press(&mut app, CUT_KEY);

    assert_eq!(app.input_box.buffer.value(), "[Image 1]");
    assert_eq!(app.input_box.take_pending_images().len(), 1);
}

#[test]
fn cut_keeps_a_prompt_that_waits_for_its_agent() {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    app.clipboard = ClipboardState::stub(None);
    app.update(Msg::Paste(PROMPT.into()));
    let agent = app.selected_agent_id().unwrap();
    app.waking_agents.insert(agent);

    app.run_builtin(BuiltinAction::CutPrompt);

    assert_eq!(app.input_box.buffer.value(), PROMPT);
}

#[test_case(MOVED_TO, KeymapRhs::Action(BuiltinAction::MoveToBackground), Some(MOVED_LABEL) ; "moved")]
#[test_case((kb::BACKGROUND.code, kb::BACKGROUND.modifiers), KeymapRhs::Released, None ; "released")]
fn the_background_hint_follows_its_key(
    key: (KeyCode, KeyModifiers),
    rhs: KeymapRhs,
    label: Option<&str>,
) {
    let mut app = streaming_app();
    bind(&mut app, key, rhs);
    rendered(&mut app);
    app.update(agent_msg(AgentEvent::Post(Post {
        text: PROMPT.into(),
        level: PostLevel::Info,
        agent: None,
    })));
    app.update(agent_msg(tool_start("call_hint", "bash")));

    let text = rendered(&mut app);

    match label {
        Some(label) => assert!(
            text.contains(&format!("{label} {BACKGROUND_HINT}")),
            "{text}"
        ),
        None => assert!(!text.contains(BACKGROUND_HINT), "{text}"),
    }
}

#[test]
fn the_help_window_shows_the_keys_as_they_are_bound() {
    let mut app = test_app();
    bind_all(
        &mut app,
        vec![
            entry(PLUGIN_KEY, KeymapRhs::Callback, PLUGIN_DESC),
            entry(MOVED_TO, KeymapRhs::Action(BuiltinAction::CopyPrompt), ""),
            entry(CUT_KEY, KeymapRhs::Released, ""),
        ],
    );
    keybindings::follow(app.keymap_reader.load_full());
    app.help_modal.toggle();

    let backend = ratatui::backend::TestBackend::new(HELP_WIDTH, HELP_HEIGHT);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| _ = app.help_modal.view(frame, frame.area()))
        .unwrap();
    let text = buffer_text(terminal.backend().buffer());
    let row_of = |needle: &str| {
        text.lines()
            .find(|line| line.contains(needle))
            .map(str::to_owned)
    };

    assert!(row_of(PLUGIN_DESC).is_some_and(|row| row.contains(PLUGIN_LABEL)));
    assert!(row_of(COPY_ROW).is_some_and(|row| row.contains(MOVED_LABEL)));
    assert!(row_of(CUT_ROW).is_none(), "a released action has no row");
}

#[test_case(ESC, BuiltinAction::Help ; "esc_help")]
#[test_case(ESC, BuiltinAction::DeferInput ; "esc_defer_input")]
#[test_case(ESC, BuiltinAction::ResumeAutoScroll ; "esc_resume_auto_scroll")]
#[test_case(CTRL_C, BuiltinAction::Help ; "ctrl_c_help")]
#[test_case(CTRL_C, BuiltinAction::DeferInput ; "ctrl_c_defer_input")]
#[test_case(CTRL_C, BuiltinAction::ResumeAutoScroll ; "ctrl_c_resume_auto_scroll")]
fn stop_key_stops_a_turn_whatever_it_is_bound_to(
    key: (KeyCode, KeyModifiers),
    action: BuiltinAction,
) {
    let mut app = streaming_app();
    app.ui_config.flash_duration_ms = WAITS_FOR_SECOND_ESC_MS;
    app.last_esc = Some(Instant::now());
    bind(&mut app, key, KeymapRhs::Action(action));

    let actions = press(&mut app, key);

    assert!(matches!(actions.first(), Some(Action::CancelAgent)));
    assert!(!app.help_modal.is_open());
}

/// What is asked takes the key first; once it is put off, the key stops the turn.
#[test_case(ESC ; "esc")]
#[test_case(CTRL_C ; "ctrl_c")]
fn stop_key_bound_to_defer_input_puts_off_what_is_asked(key: (KeyCode, KeyModifiers)) {
    let mut app = streaming_app();
    bind(&mut app, key, KeymapRhs::Action(BuiltinAction::DeferInput));
    open_permission(&mut app, PERM_TOOL);

    press(&mut app, key);
    assert!(app.is_put_off());

    app.ui_config.flash_duration_ms = WAITS_FOR_SECOND_ESC_MS;
    app.last_esc = Some(Instant::now());
    let actions = press(&mut app, key);
    assert!(matches!(actions.first(), Some(Action::CancelAgent)));
}

#[test_case(ESC ; "esc")]
#[test_case(CTRL_C ; "ctrl_c")]
fn stop_key_stops_a_turn_while_a_plan_is_ready(key: (KeyCode, KeyModifiers)) {
    let mut app = streaming_app();
    app.ui_config.flash_duration_ms = WAITS_FOR_SECOND_ESC_MS;
    app.last_esc = Some(Instant::now());
    app.state.plan = PlanState::Ready(PathBuf::from(PLAN_FILE));
    set_root_mode(&mut app, Mode::Plan);
    bind(&mut app, key, KeymapRhs::Action(BuiltinAction::PlanToggle));

    let actions = press(&mut app, key);

    assert!(matches!(actions.first(), Some(Action::CancelAgent)));
}

#[test]
fn transcript_hints_follow_a_key_that_moved_after_they_were_drawn() {
    let mut app = test_app();
    app.main_chat()
        .push(DisplayMessage::plan(PLAN_TEXT.into(), PLAN_FILE.into()));
    app.main_chat()
        .push(format_child_result_notice(CHILD, PROMPT, &[], None));
    let before = rendered(&mut app);
    assert!(
        before.contains(&format!("{} {EDITOR_HINT}", kb::OPEN_EDITOR.label)),
        "{before}"
    );
    assert!(
        before.contains(&format!("{} {TASKS_HINT}", kb::TASKS.label)),
        "{before}"
    );

    bind_all(
        &mut app,
        vec![
            entry(MOVED_TO, KeymapRhs::Action(BuiltinAction::PlanEditor), ""),
            entry(MODE_MOVED_TO, KeymapRhs::Action(BuiltinAction::Tasks), ""),
        ],
    );
    let after = rendered(&mut app);

    assert!(
        after.contains(&format!("{MOVED_LABEL} {EDITOR_HINT}")),
        "{after}"
    );
    assert!(after.contains(&format!("Alt+G {TASKS_HINT}")), "{after}");
}

#[test]
fn a_keymap_moves_the_image_paste_off_ctrl_v() {
    let mut app = test_app();
    bind(
        &mut app,
        MOVED_TO,
        KeymapRhs::Action(BuiltinAction::PasteImage),
    );

    press(&mut app, CTRL_V);
    assert!(notices(&app).is_empty(), "{:?}", notices(&app));

    press(&mut app, MOVED_TO);
    assert_eq!(notices(&app).len(), 1, "the paste starts and says so");
}
