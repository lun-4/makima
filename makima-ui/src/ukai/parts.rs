//! What the screens are made of: rows with columns, and the boxes above them.

use crossterm::event::{KeyCode, KeyEvent};
use jiff::Timestamp;
use jiff::tz::TimeZone;
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ukai_protocol::{NewThread, Request, TransferState};
use unicode_width::UnicodeWidthStr;

use crate::components::keybindings::key;
use crate::components::list_picker::{ListPicker, PickerAction, PickerItem};
use crate::components::list_view::{ListViewport, SearchLine};
use crate::components::modal::{CHROME_LINES, Modal, ModalSize};
use crate::components::scrollbar::{render_vertical_scrollbar, saturating_u16};
use crate::components::truncate::{ELLIPSIS, ellipsize_end};
use crate::components::{hint_line, is_ctrl};
use crate::text_buffer::TextBuffer;
use crate::theme;

use super::qr;

const DATE_FORMAT: &str = "%Y-%m-%d %H:%M";
const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
const UNIT: f64 = 1024.0;
const GAP: &str = "  ";
/// The chevron before the text and the caret after it.
const CARET_ROOM: usize = 3;
const CONFIRM_HINT: &[(&str, &str)] = &[("Enter", "yes"), ("Esc", "no")];
const PROMPT_HINT: &[(&str, &str)] = &[("Enter", "go on"), ("Esc", "leave it")];
const NOTE_HINT: &[(&str, &str)] = &[("Esc", "close")];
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
const LET_IN: &str = "Machines it let in";
const REVOKED: &str = "Machines revoked by what goes";
const TICKET_HINT: &[(&str, &str)] = &[("c", "copy the command"), ("Esc", "close")];

pub fn format_size(bytes: u64) -> String {
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= UNIT && unit + 1 < UNITS.len() {
        value /= UNIT;
        unit += 1;
    }
    match unit {
        0 => format!("{bytes} {}", UNITS[0]),
        _ => format!("{value:.1} {}", UNITS[unit]),
    }
}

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

pub(super) fn transfer(state: &TransferState) -> Option<(String, Style)> {
    let t = theme::current();
    match state {
        TransferState::Copying { bytes, total } => Some((
            format!(
                "copying {}% of {}",
                percent(*bytes, *total),
                format_size(*total)
            ),
            t.active,
        )),
        TransferState::Copied { .. } => None,
        TransferState::Failed { message } => Some((format!("copy failed: {message}"), t.error)),
    }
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
                saturating_u16(len),
                saturating_u16(self.view.offset),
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
    /// A thread whose copy the user was asked about.
    Start(Box<NewThread>),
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
    Project,
    Machine,
    Model,
    /// The copy that stands in for a primary that is offline.
    SourceOfThread(Box<NewThread>),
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

/// A machine that the revoked one had let in or revoked itself.
#[derive(Clone, Debug)]
pub(super) struct Fate {
    pub(super) node: String,
    pub(super) name: String,
    pub(super) was_let_in: bool,
    /// Whether what the revoked one did stays so.
    pub(super) kept: bool,
}

impl PickerItem for Fate {
    fn label(&self) -> &str {
        &self.name
    }

    fn section(&self) -> Option<&str> {
        Some(if self.was_let_in { LET_IN } else { REVOKED })
    }

    fn detail(&self) -> Option<&str> {
        Some(match (self.was_let_in, self.kept) {
            (true, true) => "stays",
            (true, false) => "is revoked too",
            (false, true) => "stays out",
            (false, false) => "comes back",
        })
    }
}

/// The machines that stay although they would go too, and those that come back.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Decided {
    pub(super) kept: Vec<String>,
    pub(super) declined: Vec<String>,
}

/// A machine to revoke, with what the user decides about the others.
pub(super) struct Revocation {
    node: String,
    picker: Box<ListPicker<Fate>>,
    /// The user decided something, and what that means for the others is not known yet.
    outdated: bool,
}

impl Revocation {
    pub(super) fn new(node: String, name: &str, fates: Vec<Fate>) -> Self {
        let kept = fates.iter().map(|fate| fate.kept).collect();
        let mut picker = ListPicker::new();
        picker.open_toggleable(fates, kept, format!(" Revoke {name}? "));
        Self {
            node,
            picker: Box::new(picker),
            outdated: false,
        }
    }

    /// Whether something was decided. Then the daemon has to be asked again.
    pub(super) fn handle_key(&mut self, key: KeyEvent) -> bool {
        let key = match key.code {
            KeyCode::Char(' ') => KeyCode::Enter.into(),
            _ => key,
        };
        if let PickerAction::Toggle(at, kept) = self.picker.handle_key(key) {
            let mut fates = self.fates().to_vec();
            fates[at].kept = kept;
            self.outdated = true;
            self.show(fates);
        }
        self.outdated
    }

    fn show(&mut self, fates: Vec<Fate>) {
        let kept = fates.iter().map(|fate| fate.kept).collect();
        self.picker.replace_toggleable(fates, kept);
    }

    pub(super) fn node(&self) -> &str {
        &self.node
    }

    pub(super) fn is_outdated(&self) -> bool {
        self.outdated
    }

    /// Takes what the revocation means after that was `decided`, unless the user went on meanwhile.
    /// What was decided so far stays decided.
    pub(super) fn update(&mut self, decided: &Decided, mut fates: Vec<Fate>) {
        if self.decided() != *decided {
            return;
        }
        for fate in &mut fates {
            let known = self
                .fates()
                .iter()
                .find(|known| known.node == fate.node && known.was_let_in == fate.was_let_in);
            fate.kept = known.map_or(fate.kept, |known| known.kept);
        }
        self.outdated = false;
        self.show(fates);
    }

    pub(super) fn decided(&self) -> Decided {
        Decided {
            kept: self.nodes(true, true),
            declined: self.nodes(false, false),
        }
    }

    fn nodes(&self, was_let_in: bool, kept: bool) -> Vec<String> {
        let fates = self.fates().iter();
        fates
            .filter(|fate| fate.was_let_in == was_let_in && fate.kept == kept)
            .map(|fate| fate.node.clone())
            .collect()
    }

    fn fates(&self) -> &[Fate] {
        self.picker.items().unwrap_or_default()
    }

    pub(super) fn request(&self) -> Request {
        let Decided { kept, declined } = self.decided();
        Request::RevokeNode {
            node: self.node.clone(),
            keep_nodes: kept,
            decline_revocations: declined,
        }
    }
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
    Revoke {
        revocation: Revocation,
        /// What to say once it is done.
        done: String,
    },
    Note {
        title: String,
        text: Vec<String>,
        /// What a key copies, if there is something to copy.
        copies: Option<String>,
    },
    /// Something for a phone to scan.
    Code {
        text: String,
        /// Whether it opens the web client, or is only the ticket.
        opens: bool,
    },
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
        if purpose == Purpose::Model {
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
                    Some(_) => TICKET_HINT,
                    None => NOTE_HINT,
                };
                boxed(frame, area, title, text, hint);
            }
            Self::Prompt {
                title, hint, text, ..
            } => {
                let modal = Modal {
                    title,
                    size: ModalSize::PICKER,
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
            Self::Revoke { revocation, .. } => {
                let mut foot: Vec<Line> = REVOKE_HELP.iter().copied().map(Line::raw).collect();
                foot.push(hint_line(REVOKE_HINT));
                let picker = &mut revocation.picker;
                picker.view_with_footer_lines(frame, area, foot);
            }
            Self::Code { text, opens } => qr::draw(frame, area, text, *opens),
        }
    }
}

fn boxed(frame: &mut Frame, area: Rect, title: &str, text: &[String], hint: &[(&str, &str)]) {
    let modal = Modal {
        title,
        size: ModalSize::PICKER,
    };
    let lines: Vec<Line> = text.iter().map(|line| Line::raw(line.clone())).collect();
    let text = Paragraph::new(lines).wrap(Wrap { trim: false });
    let wrapped = saturating_u16(text.line_count(modal.inner_width(area)));
    let (_, inner) = modal.render(frame, area, wrapped + CHROME_LINES);
    let foot = Rect {
        y: inner.bottom().saturating_sub(1),
        height: 1.min(inner.height),
        ..inner
    };
    let body = Rect {
        height: inner.height.saturating_sub(CHROME_LINES),
        ..inner
    };
    frame.render_widget(text, body);
    frame.render_widget(Paragraph::new(hint_line(hint)), foot);
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case(0 => "0 B")]
    #[test_case(1023 => "1023 B")]
    #[test_case(1536 => "1.5 KiB")]
    #[test_case(3 << 30 => "3.0 GiB")]
    #[test_case(5 << 30 => "5.0 GiB")]
    fn sizes_are_short(bytes: u64) -> String {
        format_size(bytes)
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
