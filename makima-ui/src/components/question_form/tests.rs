use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::Span;
use serde_json::{Value, json};
use test_case::test_case;
use unicode_width::UnicodeWidthStr;

use super::{
    BORDER_CELLS, CHROME_ROWS, CUSTOM_LABEL, DRAFT, DRAFT_FEEDBACK, FEEDBACK_HINT, INPUT_PREFIX,
    INPUT_PREFIX_WIDTH, MULTIPLE_HINT, Mode, NO_ANSWER, NO_QUESTIONS, NOT_AN_ARRAY, QuestionAction,
    QuestionForm, REVIEW_TAB, RULE, Row, SINGLE_HINT, Tab, Target, wrap_spans,
};
use crate::click::{ClickTarget, HitTarget};
use crate::components::key;
use crate::theme;

const WIDTH: u16 = 80;
const HEIGHT: u16 = 30;
const LONG_DESCRIPTION: &str = "alpha beta gamma delta epsilon zeta eta theta";
const LONG_LABEL: &str = "A long option label";
const FITS: &str = "a row is wider than the form";
const REBUILT: &str = "the wrapped text must add up to the input";
const SELECTION_VISIBLE: &str = "the selected choice must be on screen";
const ACTIVE_VISIBLE: &str = "the active tab must be in the tab bar";
const FEEDBACK: &str = "Do not start yet.\nShow me the plan first.";
const TABS: usize = 16;
const TABS_WIDTH: u16 = 40;
const WHEEL_KEPT: &str = "a redraw must not undo the wheel";

fn form(questions: Value) -> QuestionForm {
    QuestionForm::new(&questions, None).unwrap()
}

fn yes_no(multiple: bool) -> QuestionForm {
    form(json!([{
        "question": "Pick one",
        "multiSelect": multiple,
        "options": [{ "label": "Yes", "description": "the yes" }, { "label": "No" }],
    }]))
}

fn single() -> QuestionForm {
    yes_no(false)
}

fn multi_select() -> QuestionForm {
    yes_no(true)
}

fn two_questions() -> QuestionForm {
    form(json!([
        { "question": "A?", "header": "a", "options": [{ "label": "a1" }, { "label": "a2" }] },
        { "question": "B?", "header": "b", "options": [{ "label": "b1" }, { "label": "b2" }] },
    ]))
}

fn many_choices(count: usize) -> QuestionForm {
    let options: Vec<Value> = (0..count)
        .map(|index| json!({ "label": format!("choice{index:02}") }))
        .collect();
    form(json!([{ "question": "Pick", "options": options }]))
}

fn press(form: &mut QuestionForm, codes: &[KeyCode]) {
    for &code in codes {
        form.handle_key(key(code));
    }
}

fn type_text(form: &mut QuestionForm, text: &str) {
    for c in text.chars() {
        form.handle_key(key(KeyCode::Char(c)));
    }
}

fn editing(mut form: QuestionForm) -> QuestionForm {
    press(&mut form, &[KeyCode::Down, KeyCode::Down, KeyCode::Enter]);
    assert!(form.is_editing());
    form
}

fn reviewing() -> QuestionForm {
    let mut form = two_questions();
    press(&mut form, &[KeyCode::Enter, KeyCode::Enter]);
    assert_eq!(form.mode, Mode::Reviewing);
    form
}

fn typing_feedback() -> QuestionForm {
    let mut form = reviewing();
    press(&mut form, &[KeyCode::Down]);
    assert_eq!(form.mode, Mode::Feedback);
    form
}

fn shift_tab() -> KeyEvent {
    KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT)
}

fn tabbed(headers: &[&str]) -> QuestionForm {
    let questions = headers
        .iter()
        .map(|header| json!({ "question": "?", "header": header, "options": [{ "label": "x" }] }));
    form(questions.collect())
}

fn many_tabs() -> QuestionForm {
    let headers: Vec<String> = (1..=TABS)
        .map(|index| match index % 2 {
            0 => format!("界面{index}"),
            _ => format!("Topic {index}"),
        })
        .collect();
    tabbed(&headers.iter().map(String::as_str).collect::<Vec<_>>())
}

fn active_tab(form: &QuestionForm) -> Tab {
    if form.on_review() {
        Tab::Review
    } else {
        Tab::Question(form.tab)
    }
}

fn tab_label(form: &QuestionForm, tab: Tab) -> String {
    match tab {
        Tab::Question(index) => format!(" {} ", form.questions[index].header),
        Tab::Review => REVIEW_TAB.to_owned(),
    }
}

fn editing_single() -> QuestionForm {
    editing(single())
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
}

fn answered(answers: Value) -> QuestionAction {
    QuestionAction::Answered(json!({ "answers": answers }))
}

fn answered_with(answers: Value, feedback: &str) -> QuestionAction {
    QuestionAction::Answered(json!({ "answers": answers, "feedback": feedback }))
}

fn row_text(row: &Row) -> String {
    row.spans.iter().map(|span| span.content.as_ref()).collect()
}

fn row_texts(form: &QuestionForm, width: u16) -> Vec<String> {
    form.screen(width).rows.iter().map(row_text).collect()
}

fn assert_fits(form: &QuestionForm, width: u16) {
    for text in row_texts(form, width) {
        assert!(text.width() <= usize::from(width), "{FITS}: {text:?}");
    }
}

fn draw(form: &mut QuestionForm, width: u16, height: u16) -> (Buffer, Vec<HitTarget>) {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    let mut hits = Vec::new();
    terminal
        .draw(|frame| hits = form.view(frame, frame.area()))
        .unwrap();
    (terminal.backend().buffer().clone(), hits)
}

fn locate(buffer: &Buffer, text: &str) -> Option<Position> {
    let area = buffer.area;
    (area.y..area.bottom()).find_map(|y| {
        let mut row = String::new();
        let mut starts = Vec::new();
        for x in area.x..area.right() {
            starts.push(row.len());
            row.push_str(buffer[(x, y)].symbol());
        }
        let at = row.find(text)?;
        let x = starts.iter().position(|&start| start == at)?;
        Some(Position::new(area.x + x as u16, y))
    })
}

fn click_text(form: &mut QuestionForm, text: &str) -> QuestionAction {
    let (buffer, _) = draw(form, WIDTH, HEIGHT);
    let pos = locate(&buffer, text).unwrap();
    form.click(pos)
}

fn target_rects(form: &QuestionForm, wanted: Target) -> Vec<Rect> {
    form.targets
        .iter()
        .filter(|(_, target)| *target == wanted)
        .map(|(rect, _)| *rect)
        .collect()
}

#[test_case(json!({ "questions": [] }), NOT_AN_ARRAY ; "object")]
#[test_case(Value::Null, NOT_AN_ARRAY ; "null")]
#[test_case(json!([]), NO_QUESTIONS ; "empty")]
fn unusable_questions_are_refused(questions: Value, expected: &str) {
    assert_eq!(
        QuestionForm::new(&questions, None).err().as_deref(),
        Some(expected)
    );
}

#[test_case(json!({ "question": "Q" }), false, 0 ; "only_the_text")]
#[test_case(json!({ "question": "Q", "header": null, "options": null }), false, 0 ; "nulls")]
#[test_case(json!({ "question": "Q", "options": {} }), false, 0 ; "empty_lua_table")]
#[test_case(json!({ "question": "Q", "multiSelect": true, "options": [{ "label": "a" }] }), true, 1 ; "multi_select")]
#[test_case(json!({ "question": "Q", "multiple": true, "options": [{ "label": "a" }] }), true, 1 ; "multiple")]
#[test_case(json!({ "question": "Q", "options": [{ "description": "x" }, { "label": "a" }] }), false, 1 ; "option_without_label")]
fn missing_fields_get_defaults(question: Value, multiple: bool, choices: usize) {
    let form = form(json!([question]));
    assert_eq!(form.questions[0].multiple, multiple);
    assert_eq!(form.questions[0].choices.len(), choices);
    assert!(form.questions[0].header.is_empty());
}

#[test_case(single(), key(KeyCode::Esc) ; "selecting_esc")]
#[test_case(single(), ctrl('c') ; "selecting_ctrl_c")]
#[test_case(editing_single(), ctrl('c') ; "editing_ctrl_c")]
#[test_case(reviewing(), key(KeyCode::Esc) ; "reviewing_esc")]
#[test_case(reviewing(), ctrl('c') ; "reviewing_ctrl_c")]
#[test_case(typing_feedback(), ctrl('c') ; "feedback_ctrl_c")]
fn dismiss_keys_per_mode(mut form: QuestionForm, event: KeyEvent) {
    assert_eq!(form.handle_key(event), QuestionAction::Dismissed);
}

/// Ctrl+C right away, or Esc held down: the first Esc only leaves the own answer.
#[test_case(&[ctrl('c')] ; "ctrl_c")]
#[test_case(&[key(KeyCode::Esc), key(KeyCode::Esc)] ; "held_esc")]
fn a_dismissal_keeps_what_was_entered(keys: &[KeyEvent]) {
    const OWN: &str = "my own";
    let mut form = two_questions();
    assert_eq!(
        form.dismissal(),
        json!({ "dismissed": true, "answers": [[], []] })
    );
    press(
        &mut form,
        &[KeyCode::Enter, KeyCode::Down, KeyCode::Down, KeyCode::Enter],
    );
    type_text(&mut form, OWN);
    let actions: Vec<QuestionAction> = keys.iter().map(|&key| form.handle_key(key)).collect();
    assert_eq!(actions.last(), Some(&QuestionAction::Dismissed));
    let entered = json!({ "dismissed": true, "answers": [["a1"], [OWN]] });
    assert_eq!(form.dismissal(), entered);
}

/// An own answer that was left, and then replaced by a choice, is gone.
#[test]
fn a_choice_takes_the_place_of_an_own_answer_that_was_left() {
    let mut form = two_questions();
    press(&mut form, &[KeyCode::Down, KeyCode::Down, KeyCode::Enter]);
    type_text(&mut form, "my own");
    press(
        &mut form,
        &[KeyCode::Esc, KeyCode::Up, KeyCode::Up, KeyCode::Enter],
    );
    assert_eq!(
        form.handle_key(key(KeyCode::Esc)),
        QuestionAction::Dismissed
    );
    let chosen = json!({ "dismissed": true, "answers": [["a1"], []] });
    assert_eq!(form.dismissal(), chosen);
}

/// Ctrl+C while the field shows no own answer: there is none.
#[test]
fn an_own_answer_that_was_emptied_is_gone() {
    const OWN: &str = "mine";
    let mut form = form(json!([
        { "question": "A?", "options": [{ "label": "a1" }], (DRAFT): [OWN] },
    ]));
    press(&mut form, &[KeyCode::Down, KeyCode::Enter]);
    assert!(form.is_editing());
    press(&mut form, &[KeyCode::Backspace; OWN.len()]);
    assert_eq!(form.handle_key(ctrl('c')), QuestionAction::Dismissed);
    assert_eq!(
        form.dismissal(),
        json!({ "dismissed": true, "answers": [[]] })
    );
}

#[test]
fn a_draft_is_what_the_form_begins_with() {
    let form = form(json!([
        {
            "question": "A?",
            "options": [{ "label": "a1" }, { "label": "a2" }],
            (DRAFT): ["a2"],
            (DRAFT_FEEDBACK): FEEDBACK,
        },
        { "question": "B?", "options": [{ "label": "b1" }] },
    ]));
    let draft = json!({ "dismissed": true, "answers": [["a2"], []], "feedback": FEEDBACK });
    assert_eq!(form.dismissal(), draft);
}

#[test]
fn single_question_answers_on_enter() {
    let mut form = single();
    press(&mut form, &[KeyCode::Down]);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["No"]]))
    );
}

#[test]
fn multiple_choice_toggles_then_tab_reviews_and_submits() {
    let mut form = multi_select();
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(form.answers[0], ["Yes"]);
    assert_eq!(form.mode, Mode::Selecting);
    press(&mut form, &[KeyCode::Enter]);
    assert!(form.answers[0].is_empty());
    press(&mut form, &[KeyCode::Enter, KeyCode::Tab]);
    assert_eq!(form.mode, Mode::Reviewing);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["Yes"]]))
    );
}

#[test_case(KeyCode::Right, KeyCode::Left ; "arrows")]
#[test_case(KeyCode::Tab, KeyCode::BackTab ; "tabs")]
fn tab_keys_move_between_questions_and_clamp(next: KeyCode, back: KeyCode) {
    let mut form = two_questions();
    press(&mut form, &[back]);
    assert_eq!(form.tab, 0);
    press(&mut form, &[KeyCode::Down, next]);
    assert_eq!((form.tab, form.cursor), (1, 0));
    press(&mut form, &[next]);
    assert_eq!(form.mode, Mode::Reviewing);
    press(&mut form, &[back]);
    assert_eq!((form.mode, form.tab), (Mode::Selecting, 1));
    form.handle_key(KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT));
    assert_eq!(form.tab, 0);
}

#[test_case(key(KeyCode::Tab) ; "tab_without_review")]
#[test_case(key(KeyCode::Char('1')) ; "digit")]
#[test_case(KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT) ; "shift_enter")]
#[test_case(KeyEvent::new(KeyCode::Down, KeyModifiers::CONTROL) ; "ctrl_down")]
fn unused_keys_are_ignored_while_selecting(event: KeyEvent) {
    let mut form = single();
    assert_eq!(form.handle_key(event), QuestionAction::Ignored);
    assert_eq!((form.mode, form.cursor), (Mode::Selecting, 0));
}

#[test]
fn up_and_down_clamp_at_the_ends() {
    let mut form = single();
    press(&mut form, &[KeyCode::Up]);
    assert_eq!(form.cursor, 0);
    press(&mut form, &[KeyCode::Down; 5]);
    assert_eq!(form.cursor, 2);
}

#[test]
fn enter_advances_through_questions_then_reviews() {
    let mut form = two_questions();
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(form.tab, 1);
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(form.mode, Mode::Reviewing);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["a1"], ["b1"]]))
    );
}

#[test]
fn skipped_question_is_an_empty_array() {
    let mut form = two_questions();
    press(&mut form, &[KeyCode::Tab, KeyCode::Enter]);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([[], ["b1"]]))
    );
}

#[test]
fn esc_leaves_the_editor_without_dismissing() {
    let mut form = editing_single();
    type_text(&mut form, "draft");
    assert_eq!(form.handle_key(key(KeyCode::Esc)), QuestionAction::Consumed);
    assert_eq!(form.mode, Mode::Selecting);
    assert!(form.answers[0].is_empty());
}

#[test_case("" ; "empty")]
#[test_case("  " ; "whitespace")]
fn blank_own_answer_returns_to_the_list(text: &str) {
    let mut form = editing_single();
    type_text(&mut form, text);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        QuestionAction::Consumed
    );
    assert_eq!(form.mode, Mode::Selecting);
    assert!(form.answers[0].is_empty());
}

#[test]
fn own_answer_is_trimmed_and_finishes_a_single_question() {
    let mut form = editing_single();
    type_text(&mut form, " hi ");
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["hi"]]))
    );
}

#[test_case(KeyEvent::new(KeyCode::Enter, KeyModifiers::ALT) ; "alt_enter")]
#[test_case(KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT) ; "shift_enter")]
#[test_case(KeyEvent::new(KeyCode::Enter, KeyModifiers::CONTROL) ; "ctrl_enter")]
#[test_case(ctrl('j') ; "ctrl_j")]
fn newline_keys_insert_instead_of_submitting(event: KeyEvent) {
    let mut form = editing_single();
    type_text(&mut form, "a");
    form.handle_key(event);
    type_text(&mut form, "b");
    assert!(form.is_editing());
    assert_eq!(form.editor.value(), "a\nb");
}

#[test]
fn backslash_enter_inserts_a_newline() {
    let mut form = editing_single();
    type_text(&mut form, "a\\");
    press(&mut form, &[KeyCode::Enter]);
    type_text(&mut form, "b");
    assert_eq!(form.editor.value(), "a\nb");
}

#[test]
fn shifted_motion_starts_no_hidden_selection() {
    let mut form = editing_single();
    type_text(&mut form, "ab");
    let shifted = KeyEvent::new(KeyCode::Left, KeyModifiers::SHIFT);
    assert_eq!(form.handle_key(shifted), QuestionAction::Ignored);
    type_text(&mut form, "c");
    assert_eq!(form.editor.value(), "abc");
}

#[test]
fn paste_only_lands_in_the_editor() {
    let mut form = single();
    assert!(!form.handle_paste("ignored"));
    let mut form = editing(form);
    assert!(form.handle_paste("one\ntwo"));
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["one\ntwo"]]))
    );
}

#[test]
fn own_answer_joins_the_picks_and_is_replaced_alone() {
    let mut form = multi_select();
    press(&mut form, &[KeyCode::Enter, KeyCode::Down, KeyCode::Enter]);
    let mut form = editing(form);
    type_text(&mut form, "foo");
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        QuestionAction::Consumed
    );
    assert_eq!(form.answers[0], ["Yes", "No", "foo"]);

    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(form.editor.value(), "foo", "reopening prefills the editor");
    press(&mut form, &[KeyCode::Backspace; 3]);
    type_text(&mut form, "bar");
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(form.answers[0], ["Yes", "No", "bar"]);
}

#[test]
fn clearing_the_own_answer_keeps_the_picks() {
    let mut form = multi_select();
    press(&mut form, &[KeyCode::Enter]);
    let mut form = editing(form);
    type_text(&mut form, "hi");
    press(
        &mut form,
        &[
            KeyCode::Enter,
            KeyCode::Enter,
            KeyCode::Backspace,
            KeyCode::Backspace,
            KeyCode::Enter,
        ],
    );
    assert_eq!(form.answers[0], ["Yes"]);
}

#[test]
fn single_question_rows() {
    let rule = RULE.repeat(39);
    let custom = format!("  ○ {CUSTOM_LABEL}");
    assert_eq!(
        row_texts(&single(), 40),
        [
            " Pick one",
            SINGLE_HINT,
            "",
            "▸ ○ Yes — the yes",
            rule.as_str(),
            "  ○ No",
            rule.as_str(),
            custom.as_str(),
            "",
        ]
    );
}

#[test]
fn tab_bar_only_with_a_review() {
    assert!(single().screen(WIDTH).tabs.is_empty());
    assert_eq!(multi_select().screen(WIDTH).tabs.len(), 2);
    assert_eq!(two_questions().screen(WIDTH).tabs.len(), 3);
}

#[test_case(false, SINGLE_HINT, "● Yes" ; "radio")]
#[test_case(true, MULTIPLE_HINT, "✓ Yes" ; "check")]
fn picked_choice_mark(multiple: bool, hint: &str, picked: &str) {
    let mut form = yes_no(multiple);
    press(&mut form, &[KeyCode::Enter]);
    let rows = row_texts(&form, WIDTH);
    assert!(rows.iter().any(|row| row == hint));
    assert!(rows.iter().any(|row| row.contains(picked)));
}

#[test]
fn long_question_wraps_within_the_width() {
    let form = form(json!([{ "question": "foo bar ".repeat(20) }]));
    assert_fits(&form, 40);
}

#[test]
fn review_wraps_long_question_and_answer_within_the_width() {
    let mut form = form(json!([
        { "question": "Q1", "options": [{ "label": "answerword ".repeat(15) }] },
        { "question": "promptword ".repeat(15), "options": [{ "label": "y" }] },
    ]));
    press(&mut form, &[KeyCode::Enter, KeyCode::Enter]);
    assert_eq!(form.mode, Mode::Reviewing);
    assert_fits(&form, 40);
}

#[test]
fn review_shows_every_question_line_and_skipped_answers() {
    let mut form = form(json!([
        { "question": "first\n\nsecond", "options": [{ "label": "x" }] },
        { "question": "other", "options": [{ "label": "y" }] },
    ]));
    press(&mut form, &[KeyCode::Enter, KeyCode::Tab]);
    let rows = row_texts(&form, WIDTH);
    for expected in [" 1. first", "    second", "    → x", " 2. other"] {
        assert!(rows.iter().any(|row| row == expected), "{expected:?}");
    }
    assert!(rows.iter().any(|row| row.ends_with(NO_ANSWER)));
}

#[test_case("abcdefghij", 4 ; "ascii")]
#[test_case("ééééééé", 3 ; "two_byte_chars")]
#[test_case("a你b", 2 ; "mixed_widths")]
#[test_case("你好世界", 4 ; "wide")]
fn oversize_word_is_cut_between_chars(word: &str, width: usize) {
    let lines = wrap_spans(&[Span::raw(word.to_owned())], width);
    let mut rebuilt = String::new();
    for line in &lines {
        assert!(line.iter().map(Span::width).sum::<usize>() <= width);
        rebuilt.extend(line.iter().map(|span| span.content.as_ref()));
    }
    assert_eq!(rebuilt, word, "{REBUILT}");
}

#[test_case("你", 1, &["你"] ; "glyph_wider_than_the_column")]
#[test_case("foo 你 bar", 3, &["foo", "你", "bar"] ; "spaces_vanish_at_breaks")]
#[test_case("a bcdefg", 4, &["a bc", "defg"] ; "space_before_a_cut_word_stays")]
#[test_case("a\nb", 4, &["a b"] ; "newline_is_a_space")]
#[test_case("", 4, &[""] ; "empty")]
fn wrap_spans_lines(text: &str, width: usize, expected: &[&str]) {
    let lines: Vec<String> = wrap_spans(&[Span::raw(text.to_owned())], width)
        .into_iter()
        .map(|spans| row_text(&Row::plain(spans)))
        .collect();
    assert_eq!(lines, expected);
}

#[test]
fn wrap_spans_keeps_the_style_across_a_break() {
    let style = Style::new().bold();
    let lines = wrap_spans(&[Span::styled("alpha beta gamma delta", style)], 11);
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1][0].style, style);
}

#[test]
fn question_markdown_is_styled_and_follows_the_width() {
    let _guard = theme::theme_test_guard();
    let form = form(json!([{ "question": format!("**strong** {}", "word ".repeat(12)) }]));
    let wide = form.screen(WIDTH);
    let strong = wide.rows[0]
        .spans
        .iter()
        .find(|span| span.content.contains("strong"))
        .unwrap();
    assert!(!strong.content.contains('*'));
    let bold = theme::current().bold;
    assert_eq!(
        (strong.style.fg, strong.style.add_modifier),
        (bold.fg, bold.add_modifier)
    );
    assert!(form.screen(30).rows.len() > wide.rows.len());
    assert_eq!(form.screen(WIDTH).rows.len(), wide.rows.len());
}

#[test]
fn review_tab_is_highlighted_only_while_reviewing() {
    let _guard = theme::theme_test_guard();
    let review_style = |form: &QuestionForm| {
        let screen = form.screen(WIDTH);
        let span = screen.rows[0].spans.last().unwrap();
        assert_eq!(span.content, REVIEW_TAB);
        span.style
    };
    let t = theme::current();
    assert_eq!(review_style(&two_questions()), t.tool_dim);
    assert_eq!(review_style(&reviewing()), t.active);
}

#[test]
fn tab_labels_fall_back_to_the_number_and_mark_answers() {
    let mut form = form(json!([
        { "question": "A?", "options": [{ "label": "a1" }] },
        { "question": "B?", "header": "abc", "options": [{ "label": "b1" }] },
    ]));
    assert_eq!(row_texts(&form, WIDTH)[0], " Q1 │ abc │ Review ");
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(row_texts(&form, WIDTH)[0], " Q1 ✓ │ abc │ Review ");
}

#[test]
fn focus_follows_the_cursor() {
    let mut form = many_choices(3);
    let mut last = form.screen(WIDTH).focus;
    for _ in 0..3 {
        press(&mut form, &[KeyCode::Down]);
        let screen = form.screen(WIDTH);
        assert!(screen.focus > last);
        assert_eq!(
            screen.rows[screen.focus].target,
            Some(Target::Choice(form.cursor))
        );
        last = screen.focus;
    }
}

#[test_case("foo" ; "ascii")]
#[test_case("café" ; "accented")]
fn wrapped_description_lines_up_past_the_label(label: &str) {
    let form = form(json!([{
        "question": "Pick",
        "options": [{ "label": label, "description": LONG_DESCRIPTION }],
    }]));
    let rows = row_texts(&form, 30);
    let first = rows.iter().position(|row| row.contains("alpha")).unwrap();
    let column = rows[first][..rows[first].find("alpha").unwrap()].width();
    let continuation = &rows[first + 1];
    let indent = continuation.len() - continuation.trim_start().len();
    assert_eq!(indent, column);
}

#[test_case("longword ".repeat(8), "visible desc".into() ; "long_label")]
#[test_case("labelword ".repeat(6), "descword ".repeat(10) ; "both_long")]
fn long_label_and_description_wrap_within_the_width(label: String, description: String) {
    let word = description.split(' ').next().unwrap().to_owned();
    let form = form(json!([{
        "question": "Pick",
        "options": [{ "label": label, "description": description }],
    }]));
    assert_fits(&form, 50);
    assert!(row_texts(&form, 50).iter().any(|row| row.contains(&word)));
}

#[test]
fn tabs_are_clickable_where_they_are_drawn() {
    let mut form = form(json!([
        { "question": "A?", "header": "界", "options": [{ "label": "a1" }] },
        { "question": "B?", "header": "b", "options": [{ "label": "b1" }] },
    ]));
    press(&mut form, &[KeyCode::Enter]);
    draw(&mut form, WIDTH, HEIGHT);
    let first = target_rects(&form, Target::Tab(Tab::Question(0)))[0];
    assert_eq!(usize::from(first.width), " 界 ✓ ".width());
    for miss in [
        Position::new(first.right(), first.y),
        Position::new(WIDTH - 2, first.y),
        Position::new(first.x, 0),
    ] {
        assert_eq!(form.click(miss), QuestionAction::Ignored);
        assert_eq!(form.tab, 1);
    }
    assert_eq!(form.click(first.as_position()), QuestionAction::Consumed);
    assert_eq!(form.tab, 0);

    draw(&mut form, WIDTH, HEIGHT);
    let review = target_rects(&form, Target::Tab(Tab::Review))[0];
    form.click(review.as_position());
    assert_eq!(form.mode, Mode::Reviewing);

    draw(&mut form, WIDTH, HEIGHT);
    form.click(first.as_position());
    assert_eq!((form.mode, form.tab), (Mode::Selecting, 0));
}

#[test]
fn every_row_of_a_wrapped_choice_picks_it_over_the_draft() {
    let build = || {
        let mut form = form(json!([{
            "question": "Pick",
            "options": [{ "label": LONG_LABEL, "description": "description ".repeat(12) }],
        }]));
        press(&mut form, &[KeyCode::Down, KeyCode::Enter]);
        type_text(&mut form, "unsaved");
        draw(&mut form, 30, 60);
        form
    };
    let rects = target_rects(&build(), Target::Choice(0));
    assert!(rects.len() > 1);
    for rect in rects {
        assert_eq!(
            build().click(rect.as_position()),
            answered(json!([[LONG_LABEL]]))
        );
    }
}

#[test]
fn clicking_the_own_answer_row_opens_the_editor() {
    let mut form = single();
    assert_eq!(
        click_text(&mut form, CUSTOM_LABEL),
        QuestionAction::Consumed
    );
    assert!(form.is_editing());
}

#[test_case("abc\n界xyz", WIDTH, "界", 2, (1, 1) ; "past_a_wide_char")]
#[test_case("abc\n界xyz", WIDTH, "abc", 20, (0, 3) ; "past_the_end")]
#[test_case("abcdefgh", 12, "fgh", 1, (0, 6) ; "wrapped_row")]
fn click_places_the_caret(text: &str, width: u16, row: &str, cells: u16, expected: (usize, usize)) {
    let mut form = editing_single();
    form.handle_paste(text);
    let (buffer, _) = draw(&mut form, width, 60);
    let pos = locate(&buffer, row).unwrap();
    form.click(Position::new(pos.x + cells, pos.y));
    assert_eq!((form.editor.y(), form.editor.x()), expected);
    assert!(form.is_editing());
}

#[test]
fn caret_is_drawn_on_the_char_under_it() {
    let _guard = theme::theme_test_guard();
    let mut form = editing_single();
    type_text(&mut form, "ab");
    press(&mut form, &[KeyCode::Left]);
    let screen = form.screen(WIDTH);
    let row = &screen.rows[screen.focus];
    assert_eq!(row_text(row), format!("{INPUT_PREFIX}ab"));
    let caret = row
        .spans
        .iter()
        .find(|span| span.style == theme::current().cursor)
        .unwrap();
    assert_eq!(caret.content, "b");
}

#[test]
fn a_click_before_the_redraw_hits_nothing() {
    let mut form = two_questions();
    let (buffer, _) = draw(&mut form, WIDTH, HEIGHT);
    let pos = locate(&buffer, "a2").unwrap();
    press(&mut form, &[KeyCode::Tab]);
    assert_eq!(form.click(pos), QuestionAction::Ignored);
    assert!(form.answers[1].is_empty());
}

#[test]
fn footer_hints_act_as_their_keys() {
    let mut form = two_questions();
    assert!(locate(&draw(&mut form, WIDTH, HEIGHT).0, "Shift+Tab").is_none());
    click_text(&mut form, "Tab next");
    assert_eq!(form.tab, 1);
    click_text(&mut form, "Shift+Tab back");
    assert_eq!(form.tab, 0);
    click_text(&mut form, "Enter submit");
    assert_eq!(form.answers[0], ["a1"]);
    assert_eq!(
        click_text(&mut form, "Esc dismiss"),
        QuestionAction::Dismissed
    );

    let mut form = editing_single();
    click_text(&mut form, "Shift+Enter newline");
    assert_eq!(form.editor.value(), "\n");
    click_text(&mut form, "Esc back");
    assert_eq!(form.mode, Mode::Selecting);

    let mut form = reviewing();
    click_text(&mut form, "Tab feedback");
    assert_eq!(form.mode, Mode::Feedback);
    click_text(&mut form, "Shift+Enter newline");
    assert_eq!(form.feedback.value(), "\n");
    click_text(&mut form, "Shift+Tab back");
    assert_eq!(form.mode, Mode::Reviewing);
    press(&mut form, &[KeyCode::Down]);
    click_text(&mut form, "Enter/Esc done");
    assert_eq!(form.mode, Mode::Reviewing);
}

#[test]
fn defer_hint_is_left_to_the_app() {
    let mut form = single();
    let (buffer, hits) = draw(&mut form, WIDTH, HEIGHT);
    let [hit] = hits.as_slice() else {
        panic!("only the defer hint belongs to the app");
    };
    assert_eq!(hit.target, ClickTarget::DeferInput);
    let pos = locate(&buffer, "Alt+M defer").unwrap();
    assert!(hit.rect.contains(pos));
    assert_eq!(form.click(pos), QuestionAction::Ignored);
}

#[test]
fn height_fits_the_rows_up_to_three_quarters_of_the_frame() {
    let form = single();
    let rows = form.screen(WIDTH - BORDER_CELLS).rows.len() + CHROME_ROWS;
    assert_eq!(usize::from(form.height(WIDTH, 100)), rows);
    assert_eq!(form.height(WIDTH, 9), 6);
    assert!(form.height(20, 100) >= form.height(WIDTH, 100));
}

#[test]
fn scrolling_keeps_the_selection_visible() {
    let mut form = many_choices(20);
    let (width, height) = (40, 10);
    draw(&mut form, width, height);
    for index in 1..20 {
        press(&mut form, &[KeyCode::Down]);
        let (buffer, _) = draw(&mut form, width, height);
        let label = format!("▸ ○ choice{index:02}");
        assert!(locate(&buffer, &label).is_some(), "{SELECTION_VISIBLE}");
    }
    let (buffer, _) = draw(&mut form, width, height - 4);
    assert!(
        locate(&buffer, "▸ ○ choice19").is_some(),
        "{SELECTION_VISIBLE}"
    );
}

#[test]
fn wheel_scroll_survives_redraws_until_the_next_key() {
    let mut form = many_choices(20);
    draw(&mut form, 40, 10);
    form.scroll(-8);
    let scrolled = form.scroll_line();
    assert_eq!(scrolled, 8);
    draw(&mut form, 40, 10);
    assert_eq!(form.scroll_line(), scrolled, "{WHEEL_KEPT}");
    press(&mut form, &[KeyCode::Down]);
    let (buffer, _) = draw(&mut form, 40, 10);
    assert!(
        locate(&buffer, "▸ ○ choice01").is_some(),
        "{SELECTION_VISIBLE}"
    );

    form.scroll_to_line(u32::MAX);
    let visible = form.content_len() - form.scroll_line();
    assert!(visible > 0 && visible < 10);
    form.scroll(i32::MAX);
    assert_eq!(form.scroll_line(), 0);
}

#[test]
fn tab_bar_stays_while_the_content_scrolls() {
    let mut form = form(json!([
        { "question": "line\n\n".repeat(20), "header": "first" },
        { "question": "B?", "header": "second" },
    ]));
    let (buffer, _) = draw(&mut form, 60, 12);
    assert!(form.scroll_line() > 0);
    assert!(locate(&buffer, " first │ second │ Review ").is_some());
    assert!(locate(&buffer, CUSTOM_LABEL).is_some());
}

#[test_case(single ; "selecting")]
#[test_case(two_questions ; "with_tabs")]
#[test_case(editing_single ; "editing")]
#[test_case(reviewing ; "review")]
#[test_case(typing_feedback ; "feedback")]
fn tiny_areas_do_not_panic(build: fn() -> QuestionForm) {
    let mut form = build();
    for width in 1..14 {
        for height in 1..9 {
            draw(&mut form, width, height);
            form.height(width, height);
        }
    }
}

#[test_case(13 ; "review_and_both_ellipses")]
#[test_case(14 ; "narrow")]
#[test_case(TABS_WIDTH ; "some_fit")]
#[test_case(81 ; "wide")]
fn tab_bar_keeps_the_active_tab_in_view_in_both_directions(width: u16) {
    let _guard = theme::theme_test_guard();
    let mut form = many_tabs();
    let assert_active_in_view = |form: &QuestionForm| {
        let bar = &form.screen(width).rows[0];
        let text = row_text(bar);
        assert!(text.width() <= usize::from(width), "{FITS}: {text:?}");
        let label = tab_label(form, active_tab(form));
        let shown = bar.spans.iter().find(|span| span.content == label);
        let style = shown.map(|span| span.style);
        assert_eq!(style, Some(theme::current().active), "{ACTIVE_VISIBLE}");
    };
    for code in [KeyCode::Enter, KeyCode::Left] {
        for _ in 0..TABS {
            assert_active_in_view(&form);
            press(&mut form, &[code]);
        }
    }
    assert_active_in_view(&form);
    assert_eq!(active_tab(&form), Tab::Question(0));
}

#[test_case(&["a", "b"], 0, 16, " a │ b │ Review " ; "all_fit")]
#[test_case(&["a", "b"], 0, 15, " a │ b …" ; "hidden_after")]
#[test_case(&["a", "b"], 1, 15, "… b │ Review " ; "hidden_before")]
#[test_case(&["a", "b"], 1, 12, " a │ b …" ; "previous_when_the_next_is_too_wide")]
#[test_case(&["a", "b", "c"], 1, 11, "… b │ c …" ; "hidden_on_both_sides")]
#[test_case(&["a", "too wide"], 1, 8, "… too w…" ; "active_is_cut")]
#[test_case(&["a", "界界界界"], 1, 8, "… 界界…" ; "wide_char_is_not_split")]
#[test_case(&["a", "界界界界"], 1, 9, "… 界界界…" ; "wide_chars_fill_the_width")]
fn tab_bar_puts_an_ellipsis_where_tabs_are_hidden(
    headers: &[&str],
    tab: usize,
    width: u16,
    expected: &str,
) {
    let mut form = tabbed(headers);
    form.tab = tab;
    assert_eq!(row_texts(&form, width)[0], expected);
}

#[test]
fn clicks_select_the_tab_drawn_under_them_when_some_are_hidden() {
    for presses in 0..=TABS {
        let open = || {
            let mut form = many_tabs();
            press(&mut form, &vec![KeyCode::Right; presses]);
            form
        };
        let form = open();
        let active = active_tab(&form);
        let tabs: Vec<Tab> = (0..TABS).map(Tab::Question).chain([Tab::Review]).collect();
        let mut drawn = Vec::new();
        for span in &form.screen(TABS_WIDTH).rows[0].spans {
            let tab = tabs
                .iter()
                .find(|&&tab| tab_label(&form, tab) == span.content);
            drawn.extend(vec![tab.copied(); span.width()]);
        }
        for column in 0..TABS_WIDTH {
            let mut form = open();
            draw(&mut form, TABS_WIDTH + BORDER_CELLS, HEIGHT);
            form.click(Position::new(1 + column, 1));
            let expected = drawn.get(usize::from(column)).copied().flatten();
            assert_eq!(
                active_tab(&form),
                expected.unwrap_or(active),
                "column {column} while on {active:?}"
            );
        }
    }
}

#[test_case(&[] ; "untouched")]
#[test_case(&[KeyCode::Down, KeyCode::Enter] ; "opened")]
#[test_case(&[KeyCode::Char(' '), KeyCode::Esc] ; "blank")]
fn review_submits_on_one_enter_without_feedback(keys: &[KeyCode]) {
    let mut form = reviewing();
    for &code in keys {
        assert_eq!(form.handle_key(key(code)), QuestionAction::Consumed);
    }
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["a1"], ["b1"]]))
    );
}

#[test_case(key(KeyCode::Enter) ; "enter")]
#[test_case(key(KeyCode::Esc) ; "esc")]
#[test_case(key(KeyCode::BackTab) ; "back_tab")]
#[test_case(KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT) ; "shift_tab")]
fn typing_on_review_opens_the_feedback_and_leaving_it_keeps_the_text(leave: KeyEvent) {
    let mut form = reviewing();
    type_text(&mut form, "wait");
    assert_eq!(form.mode, Mode::Feedback);
    assert_eq!(form.handle_key(leave), QuestionAction::Consumed);
    assert_eq!(form.mode, Mode::Reviewing);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered_with(json!([["a1"], ["b1"]]), "wait")
    );
}

#[test_case(KeyCode::Tab ; "tab")]
#[test_case(KeyCode::Down ; "down")]
fn review_goes_on_to_the_feedback_and_shift_tab_goes_back(open: KeyCode) {
    let mut form = reviewing();
    press(&mut form, &[open]);
    assert_eq!(form.mode, Mode::Feedback);
    form.handle_key(shift_tab());
    assert_eq!(form.mode, Mode::Reviewing);
    form.handle_key(shift_tab());
    assert_eq!((form.mode, form.tab), (Mode::Selecting, 1));
}

#[test_case(KeyCode::Up ; "up")]
#[test_case(KeyCode::Right ; "right")]
#[test_case(KeyCode::Backspace ; "backspace")]
#[test_case(KeyCode::F(5) ; "function_key")]
fn keys_that_type_nothing_leave_the_feedback_closed(code: KeyCode) {
    let mut form = reviewing();
    assert_eq!(form.handle_key(key(code)), QuestionAction::Ignored);
    assert_eq!(form.mode, Mode::Reviewing);
}

#[test]
fn left_moves_the_caret_in_the_feedback() {
    let mut form = typing_feedback();
    type_text(&mut form, "ac");
    press(&mut form, &[KeyCode::Left]);
    type_text(&mut form, "b");
    assert_eq!(form.mode, Mode::Feedback);
    assert_eq!(form.feedback.value(), "abc");
}

#[test_case("a", KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT) ; "shift_enter")]
#[test_case("a\\", key(KeyCode::Enter) ; "backslash_enter")]
fn newline_keys_insert_into_the_feedback(typed: &str, event: KeyEvent) {
    let mut form = typing_feedback();
    type_text(&mut form, typed);
    form.handle_key(event);
    type_text(&mut form, "b");
    assert_eq!(form.mode, Mode::Feedback);
    assert_eq!(form.feedback.value(), "a\nb");
}

#[test]
fn paste_on_review_becomes_the_feedback() {
    let mut form = reviewing();
    assert!(form.handle_paste(&format!("{FEEDBACK}\n")));
    assert_eq!(form.mode, Mode::Feedback);
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered_with(json!([["a1"], ["b1"]]), FEEDBACK)
    );
}

#[test]
fn feedback_stays_when_the_user_goes_back_to_a_question() {
    let mut form = reviewing();
    type_text(&mut form, "wait");
    press(&mut form, &[KeyCode::Enter, KeyCode::Left]);
    let mut form = editing(form);
    type_text(&mut form, "x");
    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(form.mode, Mode::Reviewing);
    type_text(&mut form, "!");
    draw(&mut form, WIDTH, HEIGHT);
    let first = target_rects(&form, Target::Tab(Tab::Question(0)))[0];
    form.click(first.as_position());
    assert_eq!((form.mode, form.tab), (Mode::Selecting, 0));
    press(&mut form, &[KeyCode::Tab, KeyCode::Tab]);
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered_with(json!([["a1"], ["x"]]), "wait!")
    );
}

#[test]
fn feedback_keeps_the_caret_in_view_and_takes_clicks() {
    let _guard = theme::theme_test_guard();
    let width = 40;
    let last_row = |form: &QuestionForm| {
        let rows = row_texts(form, width);
        rows.iter().position(|row| row.trim() == "last")
    };
    let mut form = reviewing();
    click_text(&mut form, FEEDBACK_HINT);
    assert_eq!(form.mode, Mode::Feedback);

    form.handle_paste(&format!("{}\nlast", "long word ".repeat(10)));
    let screen = form.screen(width);
    let review = screen.rows[0].spans.last().unwrap();
    assert_eq!(review.style, theme::current().active);
    assert_eq!(Some(screen.focus), last_row(&form));
    assert_fits(&form, width);

    let (buffer, _) = draw(&mut form, width, 12);
    let pos = locate(&buffer, "last").unwrap();
    form.click(Position::new(pos.x + 1, pos.y));
    assert_eq!((form.feedback.y(), form.feedback.x()), (1, 1));

    press(&mut form, &[KeyCode::Enter]);
    assert_eq!(Some(form.screen(width).focus), last_row(&form));
    assert_fits(&form, width);
}

#[test]
fn review_shows_the_feedback_line_by_line() {
    let mut form = reviewing();
    let hint = format!("{INPUT_PREFIX}{FEEDBACK_HINT}");
    assert!(row_texts(&form, WIDTH).contains(&hint));
    form.handle_paste(FEEDBACK);
    press(&mut form, &[KeyCode::Enter]);
    let rows = row_texts(&form, WIDTH);
    assert!(!rows.contains(&hint));
    let indent = " ".repeat(INPUT_PREFIX_WIDTH);
    let (first, second) = FEEDBACK.split_once('\n').unwrap();
    assert!(rows.contains(&format!("{INPUT_PREFIX}{first}")));
    assert!(rows.contains(&format!("{indent}{second}")));
}

#[test]
fn a_form_without_feedback_neither_shows_nor_takes_any() {
    let mut form = reviewing().without_feedback();
    assert!(!form.handle_paste(FEEDBACK));
    for code in [KeyCode::Tab, KeyCode::Down, KeyCode::Char('a')] {
        assert_eq!(form.handle_key(key(code)), QuestionAction::Ignored);
    }
    let (buffer, _) = draw(&mut form, WIDTH, HEIGHT);
    assert!(locate(&buffer, FEEDBACK_HINT).is_none());
    assert!(locate(&buffer, "Tab feedback").is_none());
    assert_eq!(
        form.handle_key(key(KeyCode::Enter)),
        answered(json!([["a1"], ["b1"]]))
    );
}

/// The colours of the terminal may be those of a light one.
#[test]
fn every_text_has_a_colour_of_its_own_on_the_background_of_the_form() {
    let (buffer, _) = draw(&mut single(), 60, 20);
    let written = buffer.content().iter().filter(|cell| cell.symbol() != " ");
    let bare: String = written
        .filter(|cell| cell.fg == Color::Reset)
        .map(|cell| cell.symbol())
        .collect();
    assert_eq!(bare, "");
}
