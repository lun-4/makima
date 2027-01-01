//! What the screens are made of: rows with columns, and the boxes above them.

use crossterm::event::{KeyCode, KeyEvent};
use jiff::Timestamp;
use jiff::tz::TimeZone;
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ukai_core_host::RevokeAction;
use ukai_core_host::view::{Fate, Revocation};
use ukai_protocol::{Invitation, Request};
use unicode_width::UnicodeWidthStr;

use makima_lua::{WindowKind, WindowSize};
use makima_ui::components::keybindings::key;
use makima_ui::components::list_picker::{ListPicker, PickerAction, PickerItem};
use makima_ui::components::list_view::{ListViewport, SearchLine};
use makima_ui::components::modal::{CHROME_LINES, Modal};
use makima_ui::components::scrollbar::{render_vertical_scrollbar, saturating_u16, saturating_u32};
use makima_ui::components::truncate::{ELLIPSIS, ellipsize_end};
use makima_ui::components::{hint_line, is_ctrl};
use makima_ui::text_buffer::TextBuffer;
use makima_ui::theme;
use makima_ui::wrap::total_rows;

use super::compose::Field;
use super::qr;

const DATE_FORMAT: &str = "%Y-%m-%d %H:%M";
const GAP: &str = "  ";
/// The chevron before the text and the caret after it.
const CARET_ROOM: usize = 3;
const CONFIRM_HINT: &[(&str, &str)] = &[("Enter", "yes"), ("Esc", "no")];
const PROMPT_HINT: &[(&str, &str)] = &[("Enter", "go on"), ("Esc", "leave it")];
const NOTE_HINT: &[(&str, &str)] = &[("Esc", "close")];
/// Below a text that is longer than its box, behind the number of rows that are cut off.
const MORE_ROWS: &str = " more rows";
const MODEL_HINT: &[(&str, &str)] = &[
    ("Enter", "choose"),
    (key::REFRESH.label, "refresh"),
    ("Esc", "close"),
];
const REVOKE_HINT: &[(&str, &str)] = &[("Space", "keep"), ("Enter", "revoke"), ("Esc", "leave")];
const REVOKE_HELP: &[&str] = &[
    "  It is shut out of all your machines for good.",
    "  It can only come back as a new machine.",
];
const REVOKE_ASKING: &str = "  Asking what that changes...";
const REVOKE_TITLE: &str = " Revoke this machine? ";
const REVOKE_ALONE_HELP: &str = "It is shut out of all your machines for good, for example because it was stolen. What it has open ends at once. It can only come back as a new machine, with a new ticket.";
pub(super) const COPY_HINT: &[(&str, &str)] = &[("c", "copy the command"), ("Esc", "close")];

pub(super) fn percent(bytes: u64, total: u64) -> u64 {
    (bytes * 100).checked_div(total).unwrap_or(0).min(100)
}

pub(super) fn date(ms: u64) -> String {
    let at = i64::try_from(ms).ok();
    let at = at.and_then(|at| Timestamp::from_millisecond(at).ok());
    at.map_or_else(String::new, |at| {
        at.to_zoned(TimeZone::system())
            .strftime(DATE_FORMAT)
            .to_string()
    })
}

/// A part of a row, {width} columns wide. The first one without a width takes
/// what the others leave.
pub(super) struct Cell {
    pub(super) text: String,
    pub(super) style: Style,
    pub(super) width: Option<u16>,
}

impl Cell {
    pub(super) fn fixed(text: impl Into<String>, style: Style, width: u16) -> Self {
        Self {
            text: text.into(),
            style,
            width: Some(width),
        }
    }

    pub(super) fn rest(text: impl Into<String>, style: Style) -> Self {
        Self {
            text: text.into(),
            style,
            width: None,
        }
    }
}

pub(super) fn row(cells: Vec<Cell>, width: u16) -> Line<'static> {
    let gaps = cells.len().saturating_sub(1) * GAP.len();
    let fixed: usize = cells
        .iter()
        .filter_map(|cell| cell.width)
        .map(usize::from)
        .sum();
    let rest = usize::from(width).saturating_sub(fixed + gaps);
    let last = cells.len().saturating_sub(1);
    let mut spans = Vec::with_capacity(cells.len() * 2);
    for (index, cell) in cells.into_iter().enumerate() {
        let room = cell.width.map_or(rest, usize::from);
        let text = ellipsize_end(&cell.text, room, ELLIPSIS).into_owned();
        let pad = room.saturating_sub(text.width());
        spans.push(Span::styled(text, cell.style));
        if index < last {
            spans.push(Span::raw(" ".repeat(pad) + GAP));
        }
    }
    Line::from(spans)
}

/// A list over the whole screen, of which one row is selected.
#[derive(Default)]
pub(super) struct Rows {
    view: ListViewport,
    area: Rect,
}

impl Rows {
    pub(super) fn selected(&self) -> usize {
        self.view.selected
    }

    pub(super) fn select(&mut self, index: usize, len: usize) {
        self.view.select(index, len, len);
    }

    /// The selection stays on its row, if that is still there.
    pub(super) fn follow(&mut self, before: &[String], now: &[String]) {
        let selected = before.get(self.selected());
        if let Some(at) = selected.and_then(|key| now.iter().position(|other| other == key)) {
            self.select(at, now.len());
        }
    }

    pub(super) fn step(&mut self, delta: isize, len: usize) {
        self.view.move_clamped(delta, len, len);
    }

    /// True when {key} moves the selection.
    pub(super) fn handle_key(&mut self, key: KeyEvent, len: usize) -> bool {
        let page = self.view.half_page();
        let all = isize::try_from(len).unwrap_or(isize::MAX);
        let delta = match key.code {
            KeyCode::Up => -1,
            KeyCode::Down => 1,
            KeyCode::PageUp => -page,
            KeyCode::PageDown => page,
            KeyCode::Home => -all,
            KeyCode::End => all,
            KeyCode::Char('u') if is_ctrl(&key) => -page,
            KeyCode::Char('d') if is_ctrl(&key) => page,
            _ => return false,
        };
        self.step(delta, len);
        true
    }

    /// The row under {position}, and whether it was selected already.
    pub(super) fn click(&mut self, position: Position, len: usize) -> Option<bool> {
        if !self.area.contains(position) {
            return None;
        }
        let index = self.view.offset + usize::from(position.y - self.area.y);
        if index >= len {
            return None;
        }
        let again = index == self.view.selected;
        self.select(index, len);
        Some(again)
    }

    /// How wide a row is when there are {len}: a scrollbar takes a column.
    pub(super) fn row_width(area: Rect, len: usize) -> u16 {
        area.width
            .saturating_sub(u16::from(len > usize::from(area.height)))
    }

    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, rows: Vec<Line<'static>>) {
        self.area = area;
        self.view.height = usize::from(area.height);
        self.view.clamp_selection(rows.len(), rows.len());
        self.view.reveal(self.view.selected, rows.len());
        let len = rows.len();
        let selected = theme::current().item_selected;
        let shown = rows
            .into_iter()
            .enumerate()
            .skip(self.view.offset)
            .take(self.view.height);
        for (line, (index, row)) in shown.enumerate() {
            let area = Rect {
                y: area.y + saturating_u16(line),
                height: 1,
                ..area
            };
            let row = Paragraph::new(row);
            let row = if index == self.view.selected {
                row.style(selected)
            } else {
                row
            };
            frame.render_widget(row, area);
        }
        if len > self.view.height {
            render_vertical_scrollbar(
                frame,
                area,
                saturating_u32(len),
                saturating_u32(self.view.offset),
            );
        }
    }
}

/// What the user agreed to.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Deed {
    Send {
        request: Request,
        /// What to say once it is done.
        done: String,
    },
    /// The new thread gets the copy that it needs.
    CopyAndStart,
}

/// What a line of text is for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Wanted {
    Message {
        machine: String,
        thread: String,
    },
    Folder,
    /// The new folder of a project.
    MovedTo {
        project: String,
    },
    Ticket,
    Arguments {
        command: String,
    },
}

/// What a choice is for.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Purpose {
    /// Of the form for a new thread.
    Field(Field),
    /// The copy that stands in for a primary that is offline.
    SourceOfThread,
    SourceOfCopy {
        project: String,
        to: String,
    },
    CopyTo {
        project: String,
    },
    Command,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Choice {
    pub(super) label: String,
    pub(super) detail: Option<String>,
    /// `None` for the default.
    pub(super) value: Option<String>,
}

impl PickerItem for Choice {
    fn label(&self) -> &str {
        &self.label
    }

    fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }
}

/// One that comes or goes with the machine.
struct FateRow(Fate);

fn fate_rows(shown: &Revocation) -> Vec<FateRow> {
    shown.fates.iter().cloned().map(FateRow).collect()
}

impl PickerItem for FateRow {
    fn label(&self) -> &str {
        &self.0.label
    }
}

/// The question before a machine is shut out, as the core shows it.
pub(super) struct Revoking {
    shown: Revocation,
    picker: Box<ListPicker<FateRow>>,
}

impl Revoking {
    pub(super) fn new(shown: Revocation) -> Self {
        let mut picker = ListPicker::new();
        let title = format!(" Revoke {}? ", shown.name);
        picker.open_toggleable(fate_rows(&shown), kept(&shown), title);
        Self {
            shown,
            picker: Box::new(picker),
        }
    }

    pub(super) fn update(&mut self, shown: &Revocation) {
        if self.shown != *shown {
            self.shown.clone_from(shown);
            self.picker
                .replace_toggleable(fate_rows(shown), kept(shown));
        }
    }

    pub(super) fn handle_key(&mut self, key: KeyEvent) -> Option<RevokeAction> {
        let has_fates = !self.shown.fates.is_empty();
        match key.code {
            KeyCode::Enter => return Some(RevokeAction::Confirm),
            KeyCode::Char('y') if !has_fates => return Some(RevokeAction::Confirm),
            KeyCode::Char('n') if !has_fates => return Some(RevokeAction::Close),
            _ => {}
        }
        let key = match key.code {
            KeyCode::Char(' ') => KeyCode::Enter.into(),
            _ => key,
        };
        let PickerAction::Toggle(at, is_kept) = self.picker.handle_key(key) else {
            return None;
        };
        let key = self.shown.fates.get(at)?.key.clone();
        Some(RevokeAction::Choose { key, is_kept })
    }

    fn draw(&mut self, frame: &mut Frame, area: Rect) {
        if self.shown.fates.is_empty() {
            let help = format!("{REVOKE_ALONE_HELP} {}", self.shown.goes_on);
            let text = [self.shown.name.clone(), help];
            return boxed(frame, area, REVOKE_TITLE, &text, CONFIRM_HINT);
        }
        let mut foot: Vec<Line> = REVOKE_HELP.iter().copied().map(Line::raw).collect();
        foot.push(Line::raw(format!("{GAP}{}", self.shown.goes_on)));
        let width = usize::from(Modal::inner_width(area)).saturating_sub(GAP.len());
        let after_keeping = self.shown.after_keeping.iter();
        let rows = after_keeping.flat_map(|text| word_rows(text, width));
        foot.extend(rows.map(|row| Line::raw(format!("{GAP}{row}"))));
        foot.push(match self.shown.is_asking {
            true => Line::raw(REVOKE_ASKING),
            false => hint_line(REVOKE_HINT),
        });
        self.picker.view_with_footer_lines(frame, area, foot);
    }
}

/// {text} in rows of at most {width} columns, broken between words.
fn word_rows(text: &str, width: usize) -> Vec<String> {
    let mut rows = Vec::new();
    let mut row = String::new();
    for word in text.split_whitespace() {
        if !row.is_empty() && row.width() + 1 + word.width() > width {
            rows.push(std::mem::take(&mut row));
        }
        if !row.is_empty() {
            row.push(' ');
        }
        row.push_str(word);
    }
    if !row.is_empty() {
        rows.push(row);
    }
    rows
}

fn kept(revocation: &Revocation) -> Vec<bool> {
    let fates = revocation.fates.iter();
    fates.map(|fate| fate.is_kept).collect()
}

/// A box above a screen, which takes every key.
pub(super) enum Above {
    Confirm {
        title: &'static str,
        text: Vec<String>,
        deed: Deed,
    },
    Prompt {
        title: String,
        hint: &'static str,
        text: TextBuffer,
        wanted: Wanted,
    },
    Pick {
        picker: Box<ListPicker<Choice>>,
        purpose: Purpose,
    },
    Revoke(Revoking),
    Note {
        title: String,
        text: Vec<String>,
        /// What a key copies, if there is something to copy.
        copies: Option<String>,
    },
    /// What lets a machine or a phone in.
    Invite(Invitation),
}

impl Above {
    pub(super) fn note(
        title: impl Into<String>,
        text: Vec<String>,
        copies: Option<String>,
    ) -> Self {
        Self::Note {
            title: title.into(),
            text,
            copies,
        }
    }

    pub(super) fn prompt(title: String, hint: &'static str, text: String, wanted: Wanted) -> Self {
        let mut text = TextBuffer::new(text);
        text.move_to_end();
        Self::Prompt {
            title,
            hint,
            text,
            wanted,
        }
    }

    pub(super) fn pick(title: &str, choices: Vec<Choice>, purpose: Purpose) -> Self {
        let mut picker = ListPicker::new();
        if purpose == Purpose::Field(Field::Model) {
            picker = picker.with_footer_line(hint_line(MODEL_HINT));
        }
        picker.open(choices, title);
        Self::Pick {
            picker: Box::new(picker),
            purpose,
        }
    }

    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect) {
        match self {
            Self::Confirm { title, text, .. } => boxed(frame, area, title, text, CONFIRM_HINT),
            Self::Note {
                title,
                text,
                copies,
            } => {
                let hint = match copies {
                    Some(_) => COPY_HINT,
                    None => NOTE_HINT,
                };
                boxed(frame, area, title, text, hint);
            }
            Self::Prompt {
                title, hint, text, ..
            } => {
                let modal = Modal {
                    title,
                    size: &mut WindowSize::new(WindowKind::Dialog),
                };
                let (_, inner) = modal.render(frame, area, 3);
                let t = theme::current();
                let mut lines = vec![Line::styled(*hint, t.tool_dim)];
                lines.push(Line::default());
                lines.push(hint_line(PROMPT_HINT));
                frame.render_widget(Paragraph::new(lines), inner);
                let input = Rect {
                    y: inner.y.saturating_add(1),
                    height: 1.min(inner.height.saturating_sub(1)),
                    ..inner
                };
                // The caret stays in view of a text that is longer than the box.
                let caret = text.line(0).chars().take(text.x()).collect::<String>();
                let room = usize::from(input.width).saturating_sub(CARET_ROOM);
                let hidden = saturating_u16(caret.width().saturating_sub(room));
                let line = SearchLine::chevron().line(&text.value(), text.x());
                frame.render_widget(Paragraph::new(line).scroll((0, hidden)), input);
            }
            Self::Pick { picker, .. } => {
                picker.view(frame, area);
            }
            Self::Revoke(revoking) => revoking.draw(frame, area),
            Self::Invite(invitation) => qr::draw(frame, area, invitation),
        }
    }
}

fn boxed(frame: &mut Frame, area: Rect, title: &str, text: &[String], hint: &[(&str, &str)]) {
    let modal = Modal {
        title,
        size: &mut WindowSize::new(WindowKind::Dialog),
    };
    let lines: Vec<Line> = text.iter().map(|line| Line::raw(line.clone())).collect();
    let wrapped = total_rows(&lines, Modal::inner_width(area));
    let text = Paragraph::new(lines).wrap(Wrap { trim: false });
    let (_, inner) = modal.render(frame, area, wrapped.saturating_add(u32::from(CHROME_LINES)));
    let foot = Rect {
        y: inner.bottom().saturating_sub(1),
        height: 1.min(inner.height),
        ..inner
    };
    let room = inner.height.saturating_sub(CHROME_LINES);
    let is_cut = wrapped > u32::from(room);
    let body = Rect {
        height: room.saturating_sub(u16::from(is_cut)),
        ..inner
    };
    frame.render_widget(text, body);
    if is_cut {
        let missing = wrapped.saturating_sub(u32::from(body.height));
        let more = Rect {
            y: body.bottom(),
            height: 1,
            ..inner
        };
        let said = format!("{ELLIPSIS} {missing}{MORE_ROWS}");
        let said = Line::styled(said, theme::current().tool_dim);
        frame.render_widget(Paragraph::new(said), more);
    }
    frame.render_widget(Paragraph::new(hint_line(hint)), foot);
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use test_case::test_case;

    use super::*;

    /// Nothing scrolls in such a box.
    #[test]
    fn a_note_that_is_too_long_says_how_much_is_cut_off() {
        const ROWS: usize = 100;
        let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
        let text: Vec<String> = (0..ROWS).map(|row| format!("row {row}")).collect();
        terminal
            .draw(|frame| boxed(frame, frame.area(), "a note", &text, NOTE_HINT))
            .unwrap();
        let shown = format!("{:?}", terminal.backend().buffer());
        let last = (0..ROWS).rfind(|row| shown.contains(&format!("row {row} ")));
        let missing = ROWS - 1 - last.unwrap();
        assert!(shown.contains(&format!("{missing}{MORE_ROWS}")), "{shown}");
    }

    #[test_case(20 ; "narrow")]
    #[test_case(60 ; "wide")]
    fn a_row_keeps_its_columns(width: u16) {
        let plain = Style::new();
        let cells = |title: &str| {
            row(
                vec![Cell::rest(title, plain), Cell::fixed("desk", plain, 6)],
                width,
            )
        };
        let column = |line: &Line| {
            let text = line.to_string();
            text[..text.find("desk").unwrap()].width()
        };
        let short = column(&cells("a"));
        assert_eq!(short, column(&cells(&"long ".repeat(20))));
        assert_eq!(short, usize::from(width) - 6);
    }
}
