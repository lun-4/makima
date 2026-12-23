use std::cell::{Ref, RefCell};
use std::mem;
use std::ops::Range;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_markdown::render::render as render_markdown;
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph};
use serde_json::{Value, json};
use unicode_width::UnicodeWidthStr;

use crate::click::{ClickTarget, HitTarget};
use crate::components::keybindings::key;
use crate::components::lua_float::hint_footer;
use crate::components::modal::panel_block;
use crate::components::scrollbar::{render_vertical_scrollbar, saturating_u16};
use crate::components::truncate::head;
use crate::markdown::paint_semantic;
use crate::text_buffer::{EditResult, TextBuffer, is_newline_key};
use crate::theme::{self, Theme};

const TITLE: &str = "Question";
const CUSTOM_LABEL: &str = "Type your own answer";
const SINGLE_HINT: &str = "  (single answer)";
const MULTIPLE_HINT: &str = "  (multiple answers)";
const REVIEW_TAB: &str = " Review ";
const REVIEW_HEADING: &str = " Review your answers:";
const NO_ANSWER: &str = "(no answer)";
const ANSWER_SEPARATOR: &str = ", ";
const DEFER_DESC: &str = "defer";

const NOT_AN_ARRAY: &str = "questions must be an array";
const NO_QUESTIONS: &str = "at least one question is required";

const POINTER: &str = "▸ ";
const NO_POINTER: &str = "  ";
const CHECKED: &str = "✓ ";
const UNCHECKED: &str = "  ";
const RADIO_ON: &str = "● ";
const RADIO_OFF: &str = "○ ";
const TAB_DIVIDER: &str = "│";
const RULE: &str = "─";
const DESC_SEPARATOR: &str = " — ";
const DESC_SEPARATOR_WIDTH: usize = 3;
const ANSWER_PREFIX: &str = "    → ";
const QUESTION_PREFIX: &str = " ";
const INPUT_PREFIX: &str = "  ❯ ";
const INPUT_PREFIX_WIDTH: usize = 4;
const NEWLINE_ESCAPE: char = '\\';

/// A label next to a description gets at most one part in this many.
const LABEL_COLUMN_DIVISOR: usize = 2;
const MAX_HEIGHT_NUMERATOR: u32 = 3;
const MAX_HEIGHT_DENOMINATOR: u32 = 4;
const BORDER_CELLS: u16 = 2;
/// The borders, and one row of air above the pinned blank last row.
const CHROME_ROWS: usize = 3;
const TAB_BAR_ROWS: u16 = 2;
const BOTTOM_ROWS: u16 = 1;

const NAV_MODIFIERS: KeyModifiers = KeyModifiers::CONTROL
    .union(KeyModifiers::ALT)
    .union(KeyModifiers::SHIFT);

#[derive(Clone, Copy)]
struct Hint {
    label: &'static str,
    desc: &'static str,
    code: KeyCode,
    modifiers: KeyModifiers,
}

impl Hint {
    const fn new(label: &'static str, desc: &'static str, code: KeyCode) -> Self {
        Self {
            label,
            desc,
            code,
            modifiers: KeyModifiers::NONE,
        }
    }

    const fn shifted(label: &'static str, desc: &'static str, code: KeyCode) -> Self {
        Self {
            modifiers: KeyModifiers::SHIFT,
            ..Self::new(label, desc, code)
        }
    }
}

const SUBMIT: Hint = Hint::new("Enter", "submit", KeyCode::Enter);
const TOGGLE: Hint = Hint::new("Enter", "toggle", KeyCode::Enter);
const NEWLINE: Hint = Hint::shifted("Shift+Enter", "newline", KeyCode::Enter);
const NEXT: Hint = Hint::new("Tab", "next", KeyCode::Tab);
const BACK: Hint = Hint::shifted("Shift+Tab", "back", KeyCode::BackTab);
const CANCEL: Hint = Hint::new("Esc", "cancel", KeyCode::Esc);
const DISMISS: Hint = Hint::new("Esc", "dismiss", KeyCode::Esc);

#[derive(Debug, PartialEq)]
pub enum QuestionAction {
    Consumed,
    Ignored,
    /// `{"answers": [["label"], ...]}`, one array per question.
    Answered(Value),
    Dismissed,
}

impl QuestionAction {
    /// The JSON the `question` tool reads back, `None` while the form stays
    /// open.
    pub fn into_answer(self) -> Option<Value> {
        match self {
            Self::Answered(answer) => Some(answer),
            Self::Dismissed => Some(json!({ "dismissed": true })),
            Self::Consumed | Self::Ignored => None,
        }
    }
}

struct Choice {
    label: String,
    description: Option<String>,
}

#[derive(Default)]
struct RenderedQuestion {
    width: u16,
    theme_generation: u64,
    lines: Vec<Line<'static>>,
}

struct Question {
    text: String,
    header: String,
    choices: Vec<Choice>,
    multiple: bool,
    rendered: RefCell<RenderedQuestion>,
}

impl Question {
    fn parse(value: &Value) -> Self {
        let text = |name: &str| {
            value
                .get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let flag = |name: &str| value.get(name).and_then(Value::as_bool).unwrap_or(false);
        let choices = value
            .get("options")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|option| {
                let field = |name: &str| option.get(name).and_then(Value::as_str);
                Some(Choice {
                    label: field("label")?.to_owned(),
                    description: field("description")
                        .filter(|text| !text.is_empty())
                        .map(str::to_owned),
                })
            })
            .collect();
        Self {
            text: text("question"),
            header: text("header"),
            choices,
            multiple: flag("multiSelect") || flag("multiple"),
            rendered: RefCell::default(),
        }
    }

    /// Where the user's own answer sits among `answers`.
    fn custom_index(&self, answers: &[String]) -> Option<usize> {
        answers
            .iter()
            .position(|answer| !self.choices.iter().any(|choice| choice.label == *answer))
    }

    fn lines(&self, width: u16) -> Ref<'_, Vec<Line<'static>>> {
        let theme_generation = makima_highlight::theme_generation();
        let stale = {
            let rendered = self.rendered.borrow();
            rendered.lines.is_empty()
                || rendered.width != width
                || rendered.theme_generation != theme_generation
        };
        if stale {
            *self.rendered.borrow_mut() = RenderedQuestion {
                width,
                theme_generation,
                lines: markdown_or_plain(&self.text, width),
            };
        }
        Ref::map(self.rendered.borrow(), |rendered| &rendered.lines)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Selecting,
    Editing,
    Reviewing,
}

#[derive(Clone, Copy)]
enum Nav {
    Up,
    Down,
    Enter,
    Next,
    Back,
    Esc,
    Interrupt,
}

impl Nav {
    fn from_key(event: KeyEvent) -> Option<Self> {
        if key::QUIT.matches(event) {
            return Some(Self::Interrupt);
        }
        let modifiers = event.modifiers.intersection(NAV_MODIFIERS);
        let shifted = modifiers == KeyModifiers::SHIFT;
        if !shifted && !modifiers.is_empty() {
            return None;
        }
        match event.code {
            KeyCode::BackTab => Some(Self::Back),
            KeyCode::Tab if shifted => Some(Self::Back),
            _ if shifted => None,
            KeyCode::Up => Some(Self::Up),
            KeyCode::Down => Some(Self::Down),
            KeyCode::Enter => Some(Self::Enter),
            KeyCode::Tab | KeyCode::Right => Some(Self::Next),
            KeyCode::Left => Some(Self::Back),
            KeyCode::Esc => Some(Self::Esc),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Question(usize),
    Review,
}

/// The bytes `start..end` of one line of the own answer, drawn as one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InputRow {
    line: usize,
    start: usize,
    end: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    Tab(Tab),
    /// A row of the choice list; the index past the choices is the own answer.
    Choice(usize),
    Input(InputRow),
    Hint(KeyEvent),
}

struct Row {
    spans: Vec<Span<'static>>,
    target: Option<Target>,
}

impl Row {
    fn plain(spans: Vec<Span<'static>>) -> Self {
        Self {
            spans,
            target: None,
        }
    }
}

/// Everything the form shows, before it is cut to the area. The last row is
/// blank and stays pinned to the bottom, the tab bar stays pinned to the top.
#[derive(Default)]
struct Screen {
    rows: Vec<Row>,
    /// The row that scrolling keeps visible.
    focus: usize,
    /// Columns of each tab in the first row, empty without a tab bar.
    tabs: Vec<(Range<u16>, Tab)>,
    hints: Vec<Hint>,
}

#[derive(Default)]
struct Viewport {
    offset: usize,
    height: u16,
    content: usize,
    /// Scroll to the focused row on the next draw. Only input sets it, so the
    /// wheel can look away from the selection.
    follow: bool,
}

impl Viewport {
    fn max_offset(&self) -> usize {
        self.content.saturating_sub(usize::from(self.height))
    }

    fn update(&mut self, height: u16, content: usize, focus: usize) {
        self.follow |= self.height != height;
        self.height = height;
        self.content = content;
        self.offset = self.offset.min(self.max_offset());
        if mem::take(&mut self.follow) && height > 0 {
            let lowest = (focus + 1).saturating_sub(usize::from(height));
            self.offset = self.offset.max(lowest).min(focus);
        }
    }
}

/// The form of the `question` tool.
pub struct QuestionForm {
    title: String,
    questions: Vec<Question>,
    /// One list per question, empty while it has no answer.
    answers: Vec<Vec<String>>,
    mode: Mode,
    tab: usize,
    cursor: usize,
    editor: TextBuffer,
    viewport: Viewport,
    /// What the last draw put where. Dropped on every change, so a click never
    /// acts on rows that moved.
    targets: Vec<(Rect, Target)>,
    scrollbar: Option<Rect>,
}

impl QuestionForm {
    /// {asker} is the subagent that asks, `None` for the main agent.
    pub fn new(questions: &Value, asker: Option<&str>) -> Result<Self, String> {
        let questions: Vec<Question> = questions
            .as_array()
            .ok_or(NOT_AN_ARRAY)?
            .iter()
            .map(Question::parse)
            .collect();
        if questions.is_empty() {
            return Err(NO_QUESTIONS.to_owned());
        }
        Ok(Self {
            title: match asker {
                Some(asker) => format!(" {TITLE} from {asker} "),
                None => format!(" {TITLE} "),
            },
            answers: vec![Vec::new(); questions.len()],
            questions,
            mode: Mode::Selecting,
            tab: 0,
            cursor: 0,
            editor: TextBuffer::new(String::new()),
            viewport: Viewport::default(),
            targets: Vec::new(),
            scrollbar: None,
        })
    }

    pub fn is_editing(&self) -> bool {
        self.mode == Mode::Editing
    }

    pub fn handle_key(&mut self, event: KeyEvent) -> QuestionAction {
        let action = match self.mode {
            Mode::Selecting => self.key_selecting(event),
            Mode::Editing => self.key_editing(event),
            Mode::Reviewing => self.key_reviewing(event),
        };
        if action == QuestionAction::Consumed {
            self.changed();
        }
        action
    }

    /// Reports whether the form took the text, which it does only while the
    /// own answer is being typed.
    pub fn handle_paste(&mut self, text: &str) -> bool {
        if !self.is_editing() {
            return false;
        }
        self.editor.insert_text(text);
        self.changed();
        true
    }

    /// Acts on whatever the last [`Self::view`] drew at `pos`.
    pub fn click(&mut self, pos: Position) -> QuestionAction {
        let Some(&(rect, target)) = self.targets.iter().find(|(rect, _)| rect.contains(pos)) else {
            return QuestionAction::Ignored;
        };
        let action = match target {
            Target::Hint(event) => return self.handle_key(event),
            Target::Tab(tab) => {
                self.cursor = 0;
                match tab {
                    Tab::Question(index) => {
                        self.tab = index;
                        self.mode = Mode::Selecting;
                    }
                    Tab::Review => self.mode = Mode::Reviewing,
                }
                QuestionAction::Consumed
            }
            Target::Choice(index) => {
                self.cursor = index;
                self.mode = Mode::Selecting;
                self.choose()
            }
            Target::Input(row) => {
                self.place_caret(row, usize::from(pos.x - rect.x));
                QuestionAction::Consumed
            }
        };
        self.changed();
        action
    }

    /// Positive `delta` scrolls up.
    pub fn scroll(&mut self, delta: i32) {
        let distance = delta.unsigned_abs() as usize;
        let offset = if delta >= 0 {
            self.viewport.offset.saturating_sub(distance)
        } else {
            self.viewport.offset.saturating_add(distance)
        };
        self.set_offset(offset);
    }

    pub fn scroll_to_line(&mut self, line: u16) {
        self.set_offset(usize::from(line));
    }

    pub fn scroll_line(&self) -> u16 {
        saturating_u16(self.viewport.offset)
    }

    pub fn content_len(&self) -> u16 {
        saturating_u16(self.viewport.content)
    }

    /// Where the last [`Self::view`] drew the scrollbar.
    pub fn scrollbar(&self) -> Option<Rect> {
        self.scrollbar
    }

    /// Rows the form wants at `width`, borders included, and never more than
    /// three quarters of `frame_height`.
    pub fn height(&self, width: u16, frame_height: u16) -> u16 {
        let rows = self.screen(width.saturating_sub(BORDER_CELLS)).rows.len() + CHROME_ROWS;
        let max = u32::from(frame_height) * MAX_HEIGHT_NUMERATOR / MAX_HEIGHT_DENOMINATOR;
        saturating_u16(rows.min(max as usize))
    }

    /// Draws the form. The hits hold only what the app itself acts on; every
    /// other click inside `area` goes to [`Self::click`].
    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Vec<HitTarget> {
        self.targets.clear();
        self.scrollbar = None;
        if area.is_empty() {
            return Vec::new();
        }
        let t = theme::current();
        let Screen {
            mut rows,
            focus,
            tabs,
            hints,
        } = self.screen(area.width.saturating_sub(BORDER_CELLS));

        let pairs: Vec<_> = hints.iter().map(|hint| (hint.label, hint.desc)).collect();
        let footer = hint_footer(&pairs);
        let footer_width = footer.width();
        let block = panel_block(&self.title)
            .style(Style::new().bg(t.background))
            .title_bottom(footer.right_aligned());
        let inner = block.inner(area);
        frame.render_widget(Clear, area);
        frame.render_widget(block, area);

        let top = if tabs.is_empty() { 0 } else { TAB_BAR_ROWS };
        let pinned = top + BOTTOM_ROWS;
        let scroll_area = if inner.height > pinned {
            for (columns, tab) in tabs {
                let rect = Rect::new(
                    inner.x.saturating_add(columns.start),
                    inner.y,
                    columns.end - columns.start,
                    1,
                )
                .intersection(inner);
                self.targets.push((rect, Target::Tab(tab)));
            }
            if top > 0 {
                let bar = Line::from(mem::take(&mut rows[0].spans));
                frame.render_widget(Paragraph::new(bar), Rect { height: 1, ..inner });
            }
            Rect {
                y: inner.y + top,
                height: inner.height - pinned,
                ..inner
            }
        } else {
            inner
        };

        let top = usize::from(top);
        let content = rows.len().saturating_sub(top + usize::from(BOTTOM_ROWS));
        self.viewport
            .update(scroll_area.height, content, focus.saturating_sub(top));
        let shown = usize::from(scroll_area.height).min(content - self.viewport.offset);
        let mut lines = Vec::with_capacity(shown);
        for (y, row) in (scroll_area.y..).zip(
            rows.into_iter()
                .skip(top + self.viewport.offset)
                .take(shown),
        ) {
            if let Some(target) = row.target {
                let rect = Rect {
                    y,
                    height: 1,
                    ..scroll_area
                };
                self.targets.push((rect, target));
            }
            lines.push(Line::from(row.spans));
        }
        frame.render_widget(Paragraph::new(lines), scroll_area);
        if self.viewport.max_offset() > 0 {
            self.scrollbar = render_vertical_scrollbar(
                frame,
                scroll_area,
                self.content_len(),
                self.scroll_line(),
            )
            .map(|hit| hit.area);
        }

        let bottom = Rect::new(
            area.x + 1,
            area.bottom() - 1,
            area.width.saturating_sub(BORDER_CELLS),
            1,
        );
        self.push_hint_targets(&hints, footer_width, bottom);
        let defer = hint_footer(&[(key::DEFER_INPUT.label, DEFER_DESC)]);
        let rect = Rect {
            width: saturating_u16(defer.width()).min(bottom.width),
            ..bottom
        };
        frame.render_widget(Paragraph::new(defer), rect);
        vec![HitTarget {
            rect,
            target: ClickTarget::DeferInput,
        }]
    }

    /// `footer_width` is the width of the [`hint_footer`] drawn at the right
    /// end of `bottom`, which loses its left part when it does not fit.
    fn push_hint_targets(&mut self, hints: &[Hint], footer_width: usize, bottom: Rect) {
        let (first, last) = (i32::from(bottom.x), i32::from(bottom.right()));
        let mut left = last - i32::from(saturating_u16(footer_width)) + 1;
        for hint in hints {
            let right = left + (hint.label.width() + 1 + hint.desc.width()) as i32;
            let (start, end) = (left.clamp(first, last), right.clamp(first, last));
            if start < end {
                let rect = Rect::new(start as u16, bottom.y, (end - start) as u16, 1);
                let event = KeyEvent::new(hint.code, hint.modifiers);
                self.targets.push((rect, Target::Hint(event)));
            }
            left = right + 1;
        }
    }

    fn changed(&mut self) {
        self.viewport.follow = true;
        self.targets.clear();
    }

    fn set_offset(&mut self, offset: usize) {
        self.viewport.offset = offset.min(self.viewport.max_offset());
        self.targets.clear();
    }

    /// Whether the answers are reviewed before they are sent, which is also
    /// when there is a tab bar.
    fn has_review(&self) -> bool {
        self.questions.len() > 1 || self.questions[0].multiple
    }

    fn submit(&self) -> QuestionAction {
        QuestionAction::Answered(json!({ "answers": self.answers }))
    }

    fn next_tab(&mut self) {
        if self.tab + 1 < self.questions.len() {
            self.tab += 1;
            self.cursor = 0;
            self.mode = Mode::Selecting;
        } else {
            self.mode = Mode::Reviewing;
        }
    }

    fn advance(&mut self) -> QuestionAction {
        if !self.has_review() {
            return self.submit();
        }
        self.next_tab();
        QuestionAction::Consumed
    }

    fn key_selecting(&mut self, event: KeyEvent) -> QuestionAction {
        let Some(nav) = Nav::from_key(event) else {
            return QuestionAction::Ignored;
        };
        match nav {
            Nav::Up => self.cursor = self.cursor.saturating_sub(1),
            Nav::Down => {
                self.cursor = (self.cursor + 1).min(self.questions[self.tab].choices.len());
            }
            Nav::Enter => return self.choose(),
            Nav::Next | Nav::Back if !self.has_review() => return QuestionAction::Ignored,
            Nav::Next => self.next_tab(),
            Nav::Back => {
                if self.tab > 0 {
                    self.tab -= 1;
                    self.cursor = 0;
                }
            }
            Nav::Esc | Nav::Interrupt => return QuestionAction::Dismissed,
        }
        QuestionAction::Consumed
    }

    /// Enter on the row under the cursor.
    fn choose(&mut self) -> QuestionAction {
        let question = &self.questions[self.tab];
        let answers = &mut self.answers[self.tab];
        let Some(choice) = question.choices.get(self.cursor) else {
            self.editor = TextBuffer::new(String::new());
            if let Some(index) = question.custom_index(answers) {
                self.editor.insert_text(&answers[index]);
            }
            self.mode = Mode::Editing;
            return QuestionAction::Consumed;
        };
        if !question.multiple {
            *answers = vec![choice.label.clone()];
            return self.advance();
        }
        match answers.iter().position(|answer| *answer == choice.label) {
            Some(index) => {
                answers.remove(index);
            }
            None => answers.push(choice.label.clone()),
        }
        QuestionAction::Consumed
    }

    fn key_editing(&mut self, event: KeyEvent) -> QuestionAction {
        if is_newline_key(&event) {
            self.editor.add_line();
            return QuestionAction::Consumed;
        }
        match Nav::from_key(event) {
            Some(Nav::Enter) if self.escapes_newline() => {
                self.editor.remove_char();
                self.editor.add_line();
                QuestionAction::Consumed
            }
            Some(Nav::Enter) => self.submit_custom(),
            Some(Nav::Esc) => {
                self.mode = Mode::Selecting;
                QuestionAction::Consumed
            }
            Some(Nav::Interrupt) => QuestionAction::Dismissed,
            Some(Nav::Up | Nav::Down | Nav::Next | Nav::Back) | None => self.edit(event),
        }
    }

    fn escapes_newline(&self) -> bool {
        let line = self.editor.line(self.editor.y());
        let caret = TextBuffer::char_to_byte(line, self.editor.x());
        line[..caret].ends_with(NEWLINE_ESCAPE)
    }

    /// Shift with a motion key would start a selection, which the form does
    /// not draw.
    fn edit(&mut self, event: KeyEvent) -> QuestionAction {
        let selects = event.modifiers.contains(KeyModifiers::SHIFT)
            && matches!(
                event.code,
                KeyCode::Left
                    | KeyCode::Right
                    | KeyCode::Up
                    | KeyCode::Down
                    | KeyCode::Home
                    | KeyCode::End
            );
        if selects {
            return QuestionAction::Ignored;
        }
        match self.editor.handle_key(event) {
            EditResult::Ignored => QuestionAction::Ignored,
            EditResult::Moved | EditResult::Changed => QuestionAction::Consumed,
        }
    }

    fn submit_custom(&mut self) -> QuestionAction {
        self.mode = Mode::Selecting;
        let text = self.editor.value().trim_matches(is_space).to_owned();
        let question = &self.questions[self.tab];
        let answers = &mut self.answers[self.tab];
        let custom = question.custom_index(answers);
        if text.is_empty() {
            if let Some(index) = custom {
                answers.remove(index);
            }
            return QuestionAction::Consumed;
        }
        if !question.multiple {
            *answers = vec![text];
            return self.advance();
        }
        match custom {
            Some(index) => answers[index] = text,
            None => answers.push(text),
        }
        QuestionAction::Consumed
    }

    fn key_reviewing(&mut self, event: KeyEvent) -> QuestionAction {
        match Nav::from_key(event) {
            Some(Nav::Enter) => self.submit(),
            Some(Nav::Back) => {
                self.tab = self.questions.len() - 1;
                self.cursor = 0;
                self.mode = Mode::Selecting;
                QuestionAction::Consumed
            }
            Some(Nav::Esc | Nav::Interrupt) => QuestionAction::Dismissed,
            Some(Nav::Up | Nav::Down | Nav::Next) | None => QuestionAction::Ignored,
        }
    }

    /// Puts the caret `cells` columns into a drawn input row.
    fn place_caret(&mut self, row: InputRow, cells: usize) {
        let line = self.editor.line(row.line);
        let before = head(
            &line[row.start..row.end],
            cells.saturating_sub(INPUT_PREFIX_WIDTH),
        );
        let x = TextBuffer::byte_to_char(line, row.start + before.len());
        self.editor.set_cursor(row.line, x);
    }

    fn screen(&self, width: u16) -> Screen {
        let t = theme::current();
        match self.mode {
            Mode::Selecting | Mode::Editing => self.question_screen(&t, width),
            Mode::Reviewing => self.review_screen(&t, width),
        }
    }

    fn push_tab_bar(&self, t: &Theme, screen: &mut Screen) {
        let mut spans = Vec::with_capacity(self.questions.len() * 2 + 1);
        let mut column = 0u16;
        for (index, question) in self.questions.iter().enumerate() {
            let label = if question.header.is_empty() {
                format!("Q{}", index + 1)
            } else {
                question.header.clone()
            };
            let span = if index == self.tab && self.mode != Mode::Reviewing {
                Span::styled(format!(" {label} "), t.active)
            } else if self.answers[index].is_empty() {
                Span::styled(format!(" {label} "), t.tool_dim)
            } else {
                Span::styled(format!(" {label} {CHECKED}"), t.todo_completed)
            };
            let end = column.saturating_add(saturating_u16(span.width()));
            screen.tabs.push((column..end, Tab::Question(index)));
            column = end.saturating_add(saturating_u16(TAB_DIVIDER.width()));
            spans.push(span);
            spans.push(Span::styled(TAB_DIVIDER, t.tool_dim));
        }
        let style = if self.mode == Mode::Reviewing {
            t.active
        } else {
            t.tool_dim
        };
        let end = column.saturating_add(saturating_u16(REVIEW_TAB.width()));
        screen.tabs.push((column..end, Tab::Review));
        spans.push(Span::styled(REVIEW_TAB, style));
        screen.rows.push(Row::plain(spans));
        screen.rows.push(Row::plain(Vec::new()));
    }

    fn question_screen(&self, t: &Theme, width: u16) -> Screen {
        let question = &self.questions[self.tab];
        let answers = &self.answers[self.tab];
        let usable = width.saturating_sub(1);
        let mut screen = Screen {
            hints: self.question_hints(question),
            ..Screen::default()
        };
        if self.has_review() {
            self.push_tab_bar(t, &mut screen);
        }

        let rows = &mut screen.rows;
        for line in question.lines(usable).iter() {
            push_wrapped(rows, &line.spans, usable, Span::raw(QUESTION_PREFIX));
        }
        let hint = if question.multiple {
            MULTIPLE_HINT
        } else {
            SINGLE_HINT
        };
        rows.push(Row::plain(vec![Span::styled(hint, t.tool_dim)]));
        rows.push(Row::plain(Vec::new()));

        for (index, choice) in question.choices.iter().enumerate() {
            let choice = ChoiceView {
                label: &choice.label,
                description: choice.description.as_deref(),
                current: index == self.cursor,
                checked: answers.contains(&choice.label),
                multiple: question.multiple,
            };
            choice.push_rows(t, usize::from(usable), index, rows);
            if choice.current {
                screen.focus = rows.len() - 1;
            }
            rows.push(separator_row(t, width));
        }

        if self.is_editing() {
            let first = rows.len();
            screen.focus = first + self.push_input_rows(t, usize::from(usable), rows);
        } else {
            let index = question.choices.len();
            let custom = question
                .custom_index(answers)
                .map(|index| answers[index].as_str());
            let choice = ChoiceView {
                label: CUSTOM_LABEL,
                description: custom,
                current: index == self.cursor,
                checked: custom.is_some(),
                multiple: question.multiple,
            };
            choice.push_rows(t, usize::from(usable), index, rows);
            if choice.current {
                screen.focus = rows.len() - 1;
            }
        }
        rows.push(Row::plain(Vec::new()));
        screen
    }

    fn question_hints(&self, question: &Question) -> Vec<Hint> {
        if self.is_editing() {
            return vec![SUBMIT, NEWLINE, CANCEL];
        }
        let mut hints = vec![if question.multiple { TOGGLE } else { SUBMIT }];
        if self.has_review() {
            hints.push(NEXT);
            if self.tab > 0 {
                hints.push(BACK);
            }
        }
        hints.push(DISMISS);
        hints
    }

    /// Returns which of the pushed rows holds the caret.
    fn push_input_rows(&self, t: &Theme, usable: usize, rows: &mut Vec<Row>) -> usize {
        let first = rows.len();
        let text_width = usable.saturating_sub(INPUT_PREFIX_WIDTH).max(1);
        let mut caret_row = 0;
        for (index, line) in self.editor.lines().iter().enumerate() {
            let caret =
                (index == self.editor.y()).then(|| TextBuffer::char_to_byte(line, self.editor.x()));
            let mut start = 0;
            loop {
                let end = start + forced_head(&line[start..], text_width).len();
                let mut spans = vec![if rows.len() == first {
                    Span::styled(INPUT_PREFIX, t.tool_dim)
                } else {
                    padding(INPUT_PREFIX_WIDTH)
                }];
                match caret.filter(|&at| at >= start && (at < end || end == line.len())) {
                    Some(at) => {
                        caret_row = rows.len() - first;
                        let under = line[at..end].chars().next();
                        let after = at + under.map_or(0, char::len_utf8);
                        spans.push(Span::raw(line[start..at].to_owned()));
                        spans.push(Span::styled(under.unwrap_or(' ').to_string(), t.cursor));
                        spans.push(Span::raw(line[after..end].to_owned()));
                    }
                    None => spans.push(Span::raw(line[start..end].to_owned())),
                }
                rows.push(Row {
                    spans,
                    target: Some(Target::Input(InputRow {
                        line: index,
                        start,
                        end,
                    })),
                });
                start = end;
                if start >= line.len() {
                    break;
                }
            }
        }
        caret_row
    }

    fn review_screen(&self, t: &Theme, width: u16) -> Screen {
        let mut screen = Screen {
            hints: vec![SUBMIT, BACK, DISMISS],
            ..Screen::default()
        };
        self.push_tab_bar(t, &mut screen);
        let rows = &mut screen.rows;
        rows.push(Row::plain(vec![Span::styled(REVIEW_HEADING, t.bold)]));
        rows.push(Row::plain(Vec::new()));

        for (index, (question, answers)) in self.questions.iter().zip(&self.answers).enumerate() {
            if index > 0 {
                rows.push(separator_row(t, width));
            }
            let number = format!(" {}. ", index + 1);
            let number_width = number.width();
            let text_width = width.saturating_sub(saturating_u16(number_width));
            let mut prefix = Span::raw(number);
            for line in question.lines(text_width).iter() {
                let prefix = mem::replace(&mut prefix, padding(number_width));
                push_wrapped(rows, &line.spans, text_width, prefix);
            }
            let answer = if answers.is_empty() {
                NO_ANSWER.to_owned()
            } else {
                answers.join(ANSWER_SEPARATOR)
            };
            push_wrapped(
                rows,
                &[Span::styled(answer, t.todo_completed)],
                width.saturating_sub(saturating_u16(ANSWER_PREFIX.width())),
                Span::styled(ANSWER_PREFIX, t.tool_dim),
            );
        }
        rows.push(Row::plain(Vec::new()));
        screen
    }
}

/// One entry of the choice list, the own answer included.
struct ChoiceView<'a> {
    label: &'a str,
    description: Option<&'a str>,
    current: bool,
    checked: bool,
    multiple: bool,
}

impl ChoiceView<'_> {
    fn push_rows(&self, t: &Theme, usable: usize, index: usize, rows: &mut Vec<Row>) {
        rows.extend(self.lines(t, usable).into_iter().map(|spans| Row {
            spans,
            target: Some(Target::Choice(index)),
        }));
    }

    /// The description sits right of the label. A label too long for its
    /// column wraps inside it, next to the description.
    fn lines(&self, t: &Theme, usable: usize) -> Vec<Vec<Span<'static>>> {
        let pointer = if self.current { POINTER } else { NO_POINTER };
        let mark = match (self.multiple, self.checked) {
            (true, true) => CHECKED,
            (true, false) => UNCHECKED,
            (false, true) => RADIO_ON,
            (false, false) => RADIO_OFF,
        };
        let mark_style = if self.checked {
            t.todo_completed
        } else {
            Style::default()
        };
        let label_style = if self.current {
            t.active
        } else {
            Style::default()
        };
        let prefix = vec![
            Span::styled(pointer, t.tool_dim),
            Span::styled(mark, mark_style),
        ];
        let prefix_width = pointer.width() + mark.width();
        let label = vec![Span::styled(self.label.to_owned(), label_style)];
        let Some(description) = self.description else {
            return vec![[prefix, label].concat()];
        };

        let label_width = self.label.width();
        let label_column = usable / LABEL_COLUMN_DIVISOR;
        let label_max = label_column.saturating_sub(prefix_width);
        let (labels, column) = if label_width > label_max {
            (wrap_spans(&label, label_max), label_column)
        } else {
            (vec![label], prefix_width + label_width)
        };
        let descriptions = wrap_spans(
            &[Span::styled(description.to_owned(), t.tool_dim)],
            usable.saturating_sub(column + DESC_SEPARATOR_WIDTH),
        );

        (0..labels.len().max(descriptions.len()))
            .map(|index| {
                let mut row = if index == 0 {
                    prefix.clone()
                } else {
                    vec![padding(prefix_width)]
                };
                row.extend(labels.get(index).into_iter().flatten().cloned());
                if let Some(description) = descriptions.get(index) {
                    let filled: usize = row.iter().map(Span::width).sum();
                    row.push(padding(column.saturating_sub(filled)));
                    row.push(if index == 0 {
                        Span::styled(DESC_SEPARATOR, t.tool_dim)
                    } else {
                        padding(DESC_SEPARATOR_WIDTH)
                    });
                    row.extend(description.iter().cloned());
                }
                row
            })
            .collect()
    }
}

/// Wraps styled text at word boundaries, cutting words wider than a line.
struct SpanWrapper {
    max_width: usize,
    lines: Vec<Vec<Span<'static>>>,
    current: Vec<Span<'static>>,
    width: usize,
    /// Cells of whitespace since the last word, dropped when the line breaks
    /// there.
    gap: usize,
}

impl SpanWrapper {
    fn flush(&mut self) {
        self.lines.push(mem::take(&mut self.current));
        self.width = 0;
        self.gap = 0;
    }

    fn push(&mut self, text: &str, style: Style) {
        if text.is_empty() {
            return;
        }
        self.width += text.width();
        match self.current.last_mut() {
            Some(last) if last.style == style => last.content.to_mut().push_str(text),
            _ => self.current.push(Span::styled(text.to_owned(), style)),
        }
    }

    fn push_gap(&mut self, style: Style) {
        let gap = " ".repeat(mem::take(&mut self.gap));
        self.push(&gap, style);
    }

    fn space(&mut self, cells: usize) {
        if self.width > 0 {
            self.gap += cells;
        }
    }

    fn word(&mut self, word: &str, style: Style) {
        let width = word.width();
        if self.width + self.gap + width <= self.max_width {
            self.push_gap(style);
            self.push(word, style);
        } else if width <= self.max_width {
            self.flush();
            self.push(word, style);
        } else {
            self.split_word(word, style);
        }
    }

    fn split_word(&mut self, word: &str, style: Style) {
        if self.width + self.gap < self.max_width {
            self.push_gap(style);
        } else {
            self.flush();
        }
        let mut rest = word;
        while !rest.is_empty() {
            let room = self.max_width.saturating_sub(self.width);
            if self.width > 0 && head(rest, room).is_empty() {
                self.flush();
                continue;
            }
            let piece = forced_head(rest, room);
            self.push(piece, style);
            rest = &rest[piece.len()..];
        }
    }
}

fn wrap_spans(spans: &[Span<'static>], max_width: usize) -> Vec<Vec<Span<'static>>> {
    if spans.is_empty() || max_width == 0 {
        return vec![spans.to_vec()];
    }
    let mut wrapper = SpanWrapper {
        max_width,
        lines: Vec::new(),
        current: Vec::new(),
        width: 0,
        gap: 0,
    };
    for span in spans {
        let mut rest: &str = &span.content;
        while !rest.is_empty() {
            let text = rest.trim_start_matches(is_space);
            wrapper.space(rest.len() - text.len());
            let (word, tail) = text.split_at(text.find(is_space).unwrap_or(text.len()));
            if !word.is_empty() {
                wrapper.word(word, span.style);
            }
            rest = tail;
        }
    }
    wrapper.flush();
    wrapper.lines
}

/// `prefix` goes before the first row, the rows below it are indented by its
/// width.
fn push_wrapped(
    rows: &mut Vec<Row>,
    spans: &[Span<'static>],
    max_width: u16,
    mut prefix: Span<'static>,
) {
    let indent = prefix.width();
    for line in wrap_spans(spans, usize::from(max_width)) {
        let mut row = vec![mem::replace(&mut prefix, padding(indent))];
        row.extend(line);
        rows.push(Row::plain(row));
    }
}

fn separator_row(t: &Theme, width: u16) -> Row {
    let rule = RULE.repeat(usize::from(width.saturating_sub(1)));
    Row::plain(vec![Span::styled(rule, t.tool_dim)])
}

fn padding(cells: usize) -> Span<'static> {
    Span::raw(" ".repeat(cells))
}

/// [`head`], but at least one char, so a glyph wider than the column still
/// moves the caller forward.
fn forced_head(text: &str, max_width: usize) -> &str {
    let fitting = head(text, max_width);
    if !fitting.is_empty() {
        return fitting;
    }
    &text[..text.chars().next().map_or(0, char::len_utf8)]
}

/// ASCII whitespace only: a no-break space holds its words together.
fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t'..='\r')
}

fn markdown_or_plain(text: &str, width: u16) -> Vec<Line<'static>> {
    let semantic = render_markdown(text, width);
    if semantic.is_empty() {
        return vec![Line::raw(text.to_owned())];
    }
    paint_semantic(&semantic, "", Style::default(), Style::default())
}

#[cfg(test)]
mod tests;
