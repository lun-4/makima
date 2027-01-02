use super::*;
use crate::clipboard::ClipboardState;
use makima_lua::KeymapRhs;
use test_case::test_case;

const PROMPT: &str = "fix the flaky test";
const COPY_ERROR: &str = "no display";
const MOVED_TO: (KeyCode, KeyModifiers) = (KeyCode::Char('c'), KeyModifiers::ALT);
const MODE_MOVED_TO: (KeyCode, KeyModifiers) = (KeyCode::Char('g'), KeyModifiers::ALT);
const CTRL_SHIFT: KeyModifiers = KeyModifiers::CONTROL.union(KeyModifiers::SHIFT);
const PLAN_MODE: &str = "plan";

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

fn bind(app: &mut App, (key, modifiers): (KeyCode, KeyModifiers), rhs: KeymapRhs) {
    app.keymap_reader =
        makima_lua::test_support::keymap_reader_with(vec![makima_lua::KeymapEntry {
            key,
            modifiers,
            desc: String::new(),
            plugin: Arc::from("init"),
            id: OVERRIDE_ID,
            wakes_agent: false,
            rhs,
        }]);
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
