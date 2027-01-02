use std::thread;

use super::input_demand::{keys_in, open_popup};
use super::*;
use crate::app::view::QUESTION_WAITS;
use crate::components::front::Front;
use makima_agent::AgentContextSnapshot;
use makima_lua::{Answered, AskNews, InputSurface, ItemSpec};
use serde_json::from_str;
use test_case::test_case;

const QUESTION: &str = "Which colour?";
const FIRST: &str = "Blue";
const SECOND: &str = "Red";
const OWN: &str = "by hand";
const OTHER_CLIENT: &str = "phone";
const PLAN: &str = "test-plan.md";
const MANY_OPTIONS: usize = 40;
const EVERYWHERE: &str = "model:zai/glm-5";
const PROMPT_ONLY: &str = "skill:review";
const SHORT_LINE: &str = "qj";
const MULTIBYTE_LINE: &str = "ééééé";
const LONG_PREFIX: &str = "wxyzvw ";

fn question_event(pending: &PendingAnswer, questions: Value) -> AgentEvent {
    AgentEvent::Question {
        call: "question-1".into(),
        ask: pending.key(),
        questions,
    }
}

fn colours(multiple: bool) -> Value {
    json!([{
        "question": QUESTION,
        "multiSelect": multiple,
        "options": [{ "label": FIRST }, { "label": SECOND }],
    }])
}

fn ask_colour(app: &mut App, multiple: bool) -> PendingAnswer {
    let pending = register_root_answer(app);
    ask(app, question_event(&pending, colours(multiple)), None);
    pending
}

fn press(app: &mut App, codes: &[KeyCode]) {
    for &code in codes {
        assert!(app.update(Msg::Key(key(code))).is_empty());
    }
}

fn answer_to(app: &App, pending: &PendingAnswer) -> Value {
    from_str(&answer_of(app, pending).expect("the question was answered")).unwrap()
}

#[test]
fn the_second_enter_on_a_question_does_not_send_the_draft() {
    let mut app = test_app();
    app.input_box.edit_input(OWN, OWN.len());
    let pending = ask_colour(&mut app, false);
    press(&mut app, &[KeyCode::Enter; 3]);
    answer_to(&app, &pending);
    assert_eq!(app.input_box.buffer.value(), OWN);
}

/// Esc in it would dismiss the question, and Enter would answer it.
#[test]
fn a_popup_over_the_form_has_the_keys_until_it_closes() {
    let mut app = test_app();
    let pending = ask_colour(&mut app, false);
    let (popup_events, popup) = open_popup(&mut app);
    press(&mut app, &[KeyCode::Down, KeyCode::Enter, KeyCode::Esc]);
    app.update(Msg::Paste("pasted".into()));
    assert_eq!(answer_of(&app, &pending), None, "the popup has the keys");
    assert_eq!(keys_in(&popup_events), 3);
    assert_eq!(app.front(), Front::Window);

    popup.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.tick();
    app.pause();
    assert_eq!(app.front(), Front::Question);
    press(&mut app, &[KeyCode::Esc]);
    assert!(answer_of(&app, &pending).is_some());
}

/// Where {text} is on screen.
fn find(app: &mut App, text: &str) -> (u16, u16) {
    let screen = rendered_area(app);
    position(&screen, text)
        .unwrap_or_else(|| panic!("{text} is not on screen:\n{}", screen.join("\n")))
}

fn position(screen: &[String], text: &str) -> Option<(u16, u16)> {
    screen.iter().enumerate().find_map(|(y, row)| {
        let before = row.find(text)?;
        Some((row[..before].chars().count() as u16, y as u16))
    })
}

/// As [`find`], once {text} is drawn: answers that come late are taken meanwhile.
fn find_once_drawn(app: &mut App, text: &str) -> (u16, u16) {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        app.hear_lines();
        app.take_late_answers();
        let _ = app.file_completion.tick();
        let screen = rendered_area(app);
        if let Some(at) = position(&screen, text) {
            return at;
        }
        let matches: Vec<_> = app
            .file_completion
            .match_items()
            .into_iter()
            .map(|it| it.label)
            .collect();
        assert!(
            Instant::now() < deadline,
            "{text} never came on screen; the popup has {matches:?}:\n{}",
            screen.join("\n")
        );
        thread::sleep(SETTLE_POLL);
    }
}

fn idle_tick(app: &mut App) {
    app.pause();
    let _ = app.tick();
}

#[test_case(false, &[KeyCode::Enter], json!({ "answers": [[FIRST]] }); "single")]
#[test_case(false, &[KeyCode::Down, KeyCode::Enter], json!({ "answers": [[SECOND]] }); "second_option")]
#[test_case(
    true,
    &[KeyCode::Enter, KeyCode::Down, KeyCode::Enter, KeyCode::Tab, KeyCode::Enter],
    json!({ "answers": [[FIRST, SECOND]] });
    "multi"
)]
#[test_case(true, &[KeyCode::Tab, KeyCode::Enter], json!({ "answers": [[]] }); "skipped")]
#[test_case(false, &[KeyCode::Esc], json!({ "dismissed": true, "answers": [[]] }); "dismissed")]
#[test_case(
    true,
    &[KeyCode::Enter, KeyCode::Esc],
    json!({ "dismissed": true, "answers": [[FIRST]] });
    "dismissed_with_what_was_chosen"
)]
fn keys_answer_the_question(multiple: bool, keys: &[KeyCode], expected: Value) {
    let mut app = test_app();
    let pending = ask_colour(&mut app, multiple);
    assert!(app.question_active());
    press(&mut app, keys);
    assert_eq!(answer_to(&app, &pending), expected);
    assert!(!app.question_active());
    assert!(!app.awaiting_input());
}

#[test]
fn an_own_answer_takes_typed_and_pasted_text() {
    let mut app = test_app();
    let pending = ask_colour(&mut app, false);
    app.update(Msg::Paste(OWN.into()));
    press(&mut app, &[KeyCode::Down, KeyCode::Down, KeyCode::Enter]);
    app.update(Msg::Paste(OWN.into()));
    press(&mut app, &[KeyCode::Char('!'), KeyCode::Enter]);
    assert_eq!(
        answer_to(&app, &pending),
        json!({ "answers": [["by hand!"]] })
    );
    assert_eq!(app.input_box.buffer.value(), "", "the form took it all");
}

/// Esc and Enter are for the window that the user is in.
#[test]
fn a_question_waits_until_the_focused_popup_closes() {
    let mut app = test_app();
    let (popup_events, popup) = open_popup(&mut app);
    let pending = ask_colour(&mut app, false);
    assert!(app.take_pending_bell(), "the user may be away");
    idle_tick(&mut app);
    assert!(app.awaiting_input());
    find(&mut app, QUESTION_WAITS);
    press(&mut app, &[KeyCode::Esc]);
    assert_eq!(keys_in(&popup_events), 1);
    assert_eq!(answer_of(&app, &pending), None);

    popup.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.tick();
    assert!(app.question_active());
    find(&mut app, QUESTION);
}

#[test]
fn an_open_question_takes_the_keyboard_and_asks_for_attention() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, PLAN);
    let pending = ask_colour(&mut app, false);
    assert!(!app.state.plan.is_ready(), "the plan is not final yet");
    assert!(app.take_pending_bell());
    assert_eq!(app.attention(), Some(Notification::QuestionRequested));
    assert!(app.awaiting_input());
    press(&mut app, &[KeyCode::Char('x'), KeyCode::Tab]);
    assert_eq!(app.input_box.buffer.value(), "");
    assert!(app.question_active());
    assert_eq!(answer_of(&app, &pending), None);
    find(&mut app, QUESTION);
}

#[test]
fn a_question_asked_while_the_user_types_waits_until_they_pause() {
    let mut app = test_app();
    app.keep_writing();
    let _pending = ask_colour(&mut app, false);
    assert!(!app.question_active());
    assert!(!app.awaiting_input());
    assert!(!app.take_pending_bell());
    assert!(!rendered(&mut app).contains(QUESTION));
    press(&mut app, &[KeyCode::Char('x')]);
    assert_eq!(app.input_box.buffer.value(), "x");
    idle_tick(&mut app);
    assert!(app.question_active());
    assert!(app.take_pending_bell());
}

#[test]
fn a_deferred_question_keeps_what_was_typed() {
    let mut app = test_app();
    let pending = ask_colour(&mut app, false);
    press(&mut app, &[KeyCode::Down, KeyCode::Down, KeyCode::Enter]);
    app.update(Msg::Paste(OWN.into()));
    app.update(Msg::Key(alt_m()));
    assert!(!app.question_active());
    assert!(app.is_put_off());
    assert!(!rendered(&mut app).contains(QUESTION));
    idle_tick(&mut app);
    assert!(!app.question_active(), "it waits for the user");
    app.update(Msg::Key(alt_m()));
    assert!(app.question_active());
    app.pause();
    press(&mut app, &[KeyCode::Enter]);
    assert_eq!(answer_to(&app, &pending), json!({ "answers": [[OWN]] }));
}

#[test]
fn a_click_picks_an_option() {
    let mut app = test_app();
    let pending = ask_colour(&mut app, false);
    let (x, y) = find(&mut app, SECOND);
    for kind in [MouseEventKind::Down, MouseEventKind::Up] {
        app.update(mouse_event(kind(MouseButton::Left), x, y));
    }
    assert_eq!(answer_to(&app, &pending), json!({ "answers": [[SECOND]] }));
}

#[test]
fn the_wheel_and_the_scrollbar_move_a_long_form() {
    let mut app = test_app();
    let pending = register_root_answer(&mut app);
    let options: Vec<Value> = (0..MANY_OPTIONS)
        .map(|index| json!({ "label": format!("option {index}") }))
        .collect();
    let questions = json!([{ "question": QUESTION, "options": options }]);
    ask(&mut app, question_event(&pending, questions), None);
    let (column, row) = find(&mut app, "option 1");
    app.update(Msg::Scroll {
        column,
        row,
        delta: -3,
    });
    assert_eq!(app.scroll_line(ScrollOwner::Question), 3);
    rendered(&mut app);
    let bar = ClickTarget::Scrollbar(ScrollOwner::Question);
    let bar = app.screen.pointer.hits.rect_of(bar).unwrap();
    let bottom = bar.bottom() - 1;
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        bar.x,
        bottom,
    ));
    assert!(app.scroll_line(ScrollOwner::Question) > 3);
    assert_eq!(answer_of(&app, &pending), None);
}

#[derive(Clone, Copy)]
enum Kind {
    Permission,
    Question,
}

fn ask_kind(app: &mut App, kind: Kind) -> PendingAnswer {
    match kind {
        Kind::Question => ask_colour(app, false),
        Kind::Permission => {
            let pending = register_root_answer(app);
            ask(app, permission_request_event(pending.key()), None);
            pending
        }
    }
}

#[test_case(Kind::Permission, false; "active_permission")]
#[test_case(Kind::Permission, true; "deferred_permission")]
#[test_case(Kind::Question, false; "active_question")]
#[test_case(Kind::Question, true; "deferred_question")]
fn an_ask_that_is_over_closes(kind: Kind, deferred: bool) {
    for elsewhere in [false, true] {
        let mut app = test_app();
        let pending = ask_kind(&mut app, kind);
        if deferred {
            app.update(Msg::Key(alt_m()));
        }
        assert_eq!(app.awaiting_input(), !deferred);
        if elsewhere {
            app.update(Msg::Ask(AskNews::Answered(Answered {
                session_id: app.state.id.to_string(),
                ask: shown_key(&pending),
                client: OTHER_CLIENT.into(),
            })));
        } else {
            give_up(&mut app, pending);
        }
        assert!(!app.awaiting_input());
        assert!(app.asks.waiting.is_empty());
        assert!(!app.is_put_off());
        let notice = elsewhere.then(|| format!("answered on {OTHER_CLIENT}"));
        assert_eq!(app.last_notice(), notice.as_deref());
    }
}

/// An answer would go nowhere, and the text of it with it.
#[test_case(Kind::Permission; "permission")]
#[test_case(Kind::Question; "question")]
fn an_ask_closes_when_nobody_can_take_the_answer(kind: Kind) {
    let mut app = test_app();
    let _pending = ask_kind(&mut app, kind);
    assert!(app.awaiting_input());
    app.worker_lost();
    assert!(!app.awaiting_input());
    assert!(app.asks.waiting.is_empty());
}

/// The child goes on while the root stops, and it waits for good without an
/// answer.
#[test_case(false; "active")]
#[test_case(true; "deferred")]
fn a_child_permission_survives_a_root_cancel(deferred: bool) {
    let mut app = app_with_subagent();
    let child = register_answer(&app, app.chats[1].agent_id.unwrap());
    let root = register_root_answer(&mut app);
    let info = subagent_info(TASK_ID, "research");
    ask(&mut app, permission_request_event(child.key()), Some(info));
    ask(&mut app, permission_request_event(root.key()), None);
    if deferred {
        app.update(Msg::Key(alt_m()));
    }
    app.handle_cancel();
    give_up(&mut app, root);

    idle_tick(&mut app);
    if !app.permission_active() {
        app.update(Msg::Key(alt_m()));
        app.pause();
    }
    assert_eq!(app.permission_prompt.answer_key(), Some(shown_key(&child)));
    press(&mut app, &[KeyCode::Char('y')]);
    assert_eq!(
        answer_of(&app, &child).unwrap(),
        PermissionAnswer::AllowOnce.encode()
    );
    assert!(app.asks.waiting.is_empty());
}

#[test]
fn a_plugin_window_waits_behind_the_question() {
    let mut app = test_app();
    let pending = ask_colour(&mut app, false);
    let (events, _commands) = open_question_win(&mut app, true);
    find(&mut app, QUESTION);
    press(&mut app, &[KeyCode::Enter]);
    assert_eq!(answer_to(&app, &pending), json!({ "answers": [[FIRST]] }));
    idle_tick(&mut app);
    assert!(app.question_active());
    assert!(!app.form_active());
    press(&mut app, &[KeyCode::Char('y')]);
    assert!(
        events
            .drain()
            .any(|event| matches!(event, makima_lua::WinEvent::Key { .. }))
    );
}

#[test]
fn a_question_that_cannot_be_shown_is_left_for_another_client() {
    let mut app = test_app();
    let pending = register_root_answer(&mut app);
    ask(&mut app, question_event(&pending, json!([])), None);
    assert!(!app.awaiting_input());
    assert!(app.last_notice().unwrap().starts_with(UNSHOWABLE_QUESTION));
    assert_eq!(answer_of(&app, &pending), None);
}

fn reference(label: &str) -> ItemSpec {
    let (kind, _) = label.split_once(':').unwrap();
    ItemSpec {
        label: label.to_owned(),
        kind: kind.to_owned(),
        insertion: format!("@{label}"),
        description: None,
    }
}

/// A form with {keys} pressed on {questions}, where the last of them opened the popup.
fn typing_a_reference_in(questions: Value, keys: &[KeyCode]) -> (TempDir, App, PendingAnswer) {
    let (tmp, mut app, backend) = completion_app();
    // Elsewhere the files of the folder would come first and hide the references.
    let in_tmp = root_config().with_context(AgentContextSnapshot::new(tmp.path().into()));
    bind_root(&mut app, parked_root_with(in_tmp));
    backend.register_source("model", vec![reference(EVERYWHERE)]);
    backend.register_source_in("skill", vec![reference(PROMPT_ONLY)], InputSurface::Prompt);
    let pending = register_root_answer(&mut app);
    ask(&mut app, question_event(&pending, questions), None);
    press(&mut app, keys);
    wait_for_references(&mut app);
    (tmp, app, pending)
}

fn wait_for_references(app: &mut App) {
    wait_for(
        || {
            app.hear_lines();
            app.take_late_answers();
            let _ = app.file_completion.tick();
            let items = app.file_completion.match_items();
            app.file_completion.has_selectable() && items.iter().any(|it| it.label == EVERYWHERE)
        },
        "the popup never offered a reference",
    );
}

/// A form whose own answer has `@` typed in it, with the popup that it opened.
fn typing_a_reference() -> (TempDir, App, PendingAnswer) {
    typing_a_reference_in(
        colours(false),
        &[
            KeyCode::Down,
            KeyCode::Down,
            KeyCode::Enter,
            KeyCode::Char('@'),
        ],
    )
}

fn own_answer(app: &App) -> String {
    let form = &app.question.as_ref().unwrap().form;
    form.typing().unwrap().value()
}

#[test]
fn the_own_answer_offers_what_a_question_may_hold() {
    let (_tmp, mut app, pending) = typing_a_reference();
    let screen = rendered_area(&mut app).join("\n");
    assert!(screen.contains(EVERYWHERE), "{screen}");
    assert!(!screen.contains(PROMPT_ONLY), "{screen}");
    // The files of the folder come first, so the reference is picked by name.
    press(&mut app, &[KeyCode::Char('m')]);
    wait_for_references(&mut app);
    press(&mut app, &[KeyCode::Enter]);
    assert_eq!(own_answer(&app), format!("@{EVERYWHERE}"));
    assert_eq!(answer_of(&app, &pending), None, "Enter took the reference");
    press(&mut app, &[KeyCode::Enter]);
    let expected = json!({ "answers": [[format!("@{EVERYWHERE}")]] });
    assert_eq!(answer_to(&app, &pending), expected);
}

#[test]
fn a_click_on_the_popup_takes_the_reference() {
    let (_tmp, mut app, pending) = typing_a_reference();
    let (x, y) = find_once_drawn(&mut app, EVERYWHERE);
    for kind in [MouseEventKind::Down, MouseEventKind::Up] {
        app.update(mouse_event(kind(MouseButton::Left), x, y));
    }
    assert_eq!(own_answer(&app), format!("@{EVERYWHERE}"));
    assert_eq!(answer_of(&app, &pending), None);
}

#[test]
fn the_popup_goes_with_the_form() {
    let (_tmp, mut app, pending) = typing_a_reference();
    press(&mut app, &[KeyCode::Esc]);
    assert!(
        !app.file_completion.is_active(),
        "Esc closes the popup first"
    );
    assert_eq!(own_answer(&app), "@");
    press(&mut app, &[KeyCode::Char('m')]);
    assert!(app.file_completion.is_active());
    assert!(app.drop_ask(shown_key(&pending)));
    assert!(!app.file_completion.is_active());
}

#[test]
fn the_feedback_offers_what_a_question_may_hold() {
    let two_questions = json!([colours(false)[0], colours(false)[0]]);
    let (_tmp, mut app, pending) = typing_a_reference_in(
        two_questions,
        &[KeyCode::Enter, KeyCode::Enter, KeyCode::Char('@')],
    );
    let screen = rendered_area(&mut app).join("\n");
    assert!(screen.contains(EVERYWHERE), "{screen}");
    assert!(!screen.contains(PROMPT_ONLY), "{screen}");
    // The files of the folder come first, so the reference is picked by name.
    press(&mut app, &[KeyCode::Char('m')]);
    wait_for_references(&mut app);
    press(&mut app, &[KeyCode::Enter]);
    assert_eq!(own_answer(&app), format!("@{EVERYWHERE}"));
    assert_eq!(answer_of(&app, &pending), None, "Enter took the reference");
}

/// The popup was opened on the first line, and the caret went to another one.
#[test_case(SHORT_LINE, true; "short_line_clicked")]
#[test_case(MULTIBYTE_LINE, true; "multibyte_line_clicked")]
#[test_case(SHORT_LINE, false; "short_line_unsynced")]
#[test_case(MULTIBYTE_LINE, false; "multibyte_line_unsynced")]
fn a_reference_is_not_taken_on_another_line(line: &str, through_click: bool) {
    let (_tmp, mut app, pending) = typing_a_reference();
    press(&mut app, &[KeyCode::Esc, KeyCode::Backspace]);
    for typed in format!("{LONG_PREFIX}\n{line}").chars() {
        let key = match typed {
            '\n' => KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT),
            typed => key(KeyCode::Char(typed)),
        };
        assert!(app.update(Msg::Key(key)).is_empty());
    }
    press(&mut app, &[KeyCode::Up, KeyCode::End, KeyCode::Char('@')]);
    wait_for_references(&mut app);
    let typed = own_answer(&app);
    let (x, y) = find(&mut app, line);
    let pos = Position::new(x + 1, y);
    if through_click {
        for kind in [MouseEventKind::Down, MouseEventKind::Up] {
            app.update(mouse_event(kind(MouseButton::Left), pos.x, pos.y));
        }
        assert!(
            !app.file_completion.is_active(),
            "the popup went with the caret"
        );
    } else {
        app.act_on_question(|form| form.click(pos));
    }
    press(&mut app, &[KeyCode::Enter]);
    assert!(!app.file_completion.is_active());
    if through_click {
        assert_eq!(answer_to(&app, &pending), json!({ "answers": [[typed]] }));
    } else {
        assert_eq!(own_answer(&app), typed);
    }
}
