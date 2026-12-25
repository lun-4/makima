//! What the core has open in a thread: a prompt to go back to, a plan, an answer beside the
//! conversation, a login, MCP servers. Something to choose from is a picker, and the rest a box. A
//! plan is below the conversation, which stays in sight.

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ukai_core_host::view::{Dialog, DialogKind, DialogOption};
use ukai_core_host::{DialogAction, ThreadAction};

use crate::click::{ClickTarget, HitTarget};
use crate::components::ModalScroll;
use crate::components::hint_line;
use crate::components::keybindings::key;
use crate::components::list_picker::{ListPicker, PickerAction, PickerItem};
use crate::components::list_view::SearchLine;
use crate::components::modal::{CHROME_LINES, Modal, panel_block};
use crate::components::scrollbar::saturating_u16;
use crate::components::streaming_content::StreamingContent;
use crate::text_buffer::TextBuffer;
use crate::theme;
use crate::wrap::{total_rows, window};
use makima_lua::{WindowKind, WindowSize};

const WAITING: &str = "Waiting... (Esc to cancel)";
const SECRET_MASK: &str = "*";
/// Of the plan, above what there is to do with it.
const PLAN_ROWS: u16 = 12;
const PLAN_HINTS: &[(&str, &str)] = &[
    ("↑↓", "select"),
    ("Space", "in parallel"),
    ("Enter", "confirm"),
    (key::OPEN_EDITOR.label, "edit"),
    ("PageUp/PageDown", "read"),
    ("Esc", "hide"),
];

struct Row(DialogOption);

impl PickerItem for Row {
    fn label(&self) -> &str {
        &self.0.label
    }

    fn detail(&self) -> Option<&str> {
        self.0.detail.as_deref()
    }

    fn section(&self) -> Option<&str> {
        self.0.section.as_deref()
    }
}

pub(super) struct Shown {
    dialog: Dialog,
    /// For everything to choose from but a plan.
    list: Option<ListPicker<Row>>,
    /// Of a plan.
    selected: usize,
    input: TextBuffer,
    text: StreamingContent,
    scroll: ModalScroll,
}

/// Whether each can be switched, and is on.
fn switches(dialog: &Dialog) -> Option<Vec<bool>> {
    dialog.options.iter().map(|option| option.is_on).collect()
}

fn list_of(dialog: &Dialog) -> Option<ListPicker<Row>> {
    let is_empty = dialog.options.is_empty() && dialog.kind != DialogKind::Rewind;
    if is_empty || dialog.kind == DialogKind::Plan || dialog.is_waiting {
        return None;
    }
    let mut list = ListPicker::new();
    if !dialog.text.is_empty() {
        let note = dialog.text.replace("\n\n", " · ").replace('\n', " ");
        list = list.with_footer_line(Line::styled(format!(" {note}"), theme::current().tool_dim));
    }
    let rows = dialog.options.iter().cloned().map(Row).collect();
    let title = format!(" {} ", dialog.title);
    match switches(dialog) {
        Some(on) => list.open_toggleable(rows, on, title),
        None => list.open(rows, title),
    }
    Some(list)
}

impl Shown {
    pub(super) fn new(dialog: Dialog) -> Self {
        let style = theme::current().assistant;
        let mut text = StreamingContent::new("", style, style, 0);
        text.push(&dialog.text);
        let typed = dialog.field.as_ref().map(|field| field.text.clone());
        let mut input = TextBuffer::new(typed.unwrap_or_default());
        input.move_to_end();
        Self {
            list: list_of(&dialog),
            selected: 0,
            input,
            text,
            scroll: ModalScroll::new_top(),
            dialog,
        }
    }

    /// The same step may say more now. Another one begins anew.
    pub(super) fn update(&mut self, dialog: Dialog) {
        let is_plan = dialog.kind == DialogKind::Plan && self.dialog.kind == DialogKind::Plan;
        if dialog.id != self.dialog.id && !is_plan {
            *self = Self::new(dialog);
            return;
        }
        if dialog.text != self.dialog.text {
            match dialog.text.strip_prefix(&self.dialog.text) {
                Some(more) => self.text.push(more),
                None => {
                    self.text.clear();
                    self.text.push(&dialog.text);
                }
            }
        }
        let is_same =
            dialog.options == self.dialog.options && dialog.is_waiting == self.dialog.is_waiting;
        if !is_same {
            match (&mut self.list, switches(&dialog)) {
                (Some(list), Some(on)) => {
                    let rows = dialog.options.iter().cloned().map(Row).collect();
                    list.replace_toggleable(rows, on);
                }
                (Some(list), None) if !dialog.options.is_empty() && !dialog.is_waiting => {
                    list.replace_items(dialog.options.iter().cloned().map(Row).collect());
                }
                _ => self.list = list_of(&dialog),
            }
        }
        self.selected = self.selected.min(dialog.options.len().saturating_sub(1));
        self.dialog = dialog;
    }

    pub(super) fn is_plan(&self) -> bool {
        self.dialog.kind == DialogKind::Plan
    }

    /// To be opened in a browser.
    pub(super) fn url(&self) -> Option<&str> {
        self.dialog.url.as_deref()
    }

    fn act(&self, act: DialogAction) -> Option<ThreadAction> {
        let id = self.dialog.id;
        Some(ThreadAction::Dialog { id, act })
    }

    fn choose(&self, option: usize) -> Option<ThreadAction> {
        let option = option as u32;
        self.act(DialogAction::Choose { option })
    }

    pub(super) fn handle_key(&mut self, pressed: KeyEvent) -> Option<ThreadAction> {
        if self.is_plan() {
            return self.plan_key(pressed);
        }
        if let Some(list) = &mut self.list {
            let before = list.selected_index();
            return match list.handle_key(pressed) {
                PickerAction::Select(_) => self.choose(before?),
                PickerAction::Toggle(option, _) => self.choose(option),
                PickerAction::Close => self.act(DialogAction::Close),
                PickerAction::Consumed | PickerAction::Delete(_) => None,
            };
        }
        let is_closed = pressed.code == KeyCode::Esc || key::QUIT.matches(pressed);
        if is_closed {
            return self.act(DialogAction::Close);
        }
        if self.dialog.field.is_some() {
            if pressed.code == KeyCode::Enter {
                let text = self.input.value();
                return self.act(DialogAction::Write { text });
            }
            self.input.handle_key(pressed);
            return None;
        }
        // An answer that is still written is not closed by accident.
        let is_read = !self.dialog.is_waiting || self.dialog.kind == DialogKind::Aside;
        if is_read && matches!(pressed.code, KeyCode::Enter | KeyCode::Char(' ')) {
            return self.act(DialogAction::Close);
        }
        self.scroll.handle_key(pressed);
        None
    }

    fn plan_key(&mut self, pressed: KeyEvent) -> Option<ThreadAction> {
        let last = self.dialog.options.len().saturating_sub(1);
        let is_closed = pressed.code == KeyCode::Esc
            || key::QUIT.matches(pressed)
            || key::PLAN_TOGGLE.matches(pressed);
        match pressed.code {
            _ if is_closed => return self.act(DialogAction::Close),
            _ if key::OPEN_EDITOR.matches(pressed) => return Some(ThreadAction::EditPlan),
            KeyCode::Up => self.selected = self.selected.saturating_sub(1),
            KeyCode::Down => self.selected = (self.selected + 1).min(last),
            KeyCode::PageUp => self.scroll.scroll(i32::from(PLAN_ROWS / 2)),
            KeyCode::PageDown => self.scroll.scroll(-i32::from(PLAN_ROWS / 2)),
            KeyCode::Enter => return self.choose(self.selected),
            KeyCode::Char(' ') => {
                let mut options = self.dialog.options.iter();
                return self.choose(options.position(|option| option.is_on.is_some())?);
            }
            _ => {}
        }
        None
    }

    pub(super) fn paste(&mut self, text: &str) {
        if let Some(list) = &mut self.list {
            list.handle_paste(text);
        } else if self.dialog.field.is_some() {
            self.input.insert_text(text.trim_end_matches('\n'));
        }
    }

    pub(super) fn wheel(&mut self, rows: i32) {
        match &mut self.list {
            Some(list) => list.scroll(rows),
            None => self.scroll.scroll(rows),
        }
    }

    /// The user clicked an option of the plan.
    pub(super) fn click(&mut self, option: usize) -> Option<ThreadAction> {
        self.selected = option;
        self.choose(option)
    }

    fn option_rows(&self) -> Vec<Line<'static>> {
        let t = theme::current();
        let options = self.dialog.options.iter().enumerate();
        let rows = options.map(|(index, option)| {
            let is_at = index == self.selected;
            let (mark, style) = match is_at {
                true => (" ❯ ", t.item_selected),
                false => ("   ", t.item),
            };
            let state = match option.is_on {
                Some(true) => "[x] ",
                Some(false) => "[ ] ",
                None => "",
            };
            let detail = option.detail.as_deref().unwrap_or_default();
            Line::from(vec![
                Span::styled(mark, t.tool_dim),
                Span::styled(format!("{state}{}", option.label), style),
                Span::styled(format!("  {detail}"), t.tool_dim),
            ])
        });
        rows.collect()
    }

    /// Of a plan, with its frame.
    pub(super) fn height(&mut self, width: u16, theme: u64) -> u16 {
        let text = self.text_rows(width.saturating_sub(CHROME_LINES), theme);
        let options = self.dialog.options.len() as u16;
        saturating_u16(text).min(PLAN_ROWS) + options + CHROME_LINES + 2
    }

    fn text_rows(&mut self, width: u16, theme: u64) -> u32 {
        total_rows(self.text.render_lines(width, theme), width)
    }

    /// In `area`, which is as high as [`Self::height`] if there was room.
    pub(super) fn draw_plan(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        theme: u64,
    ) -> Vec<HitTarget> {
        let block = panel_block(&format!(" {} ", self.dialog.title));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let mut below = self.option_rows();
        let options = below.len();
        below.push(Line::default());
        below.push(match self.dialog.is_waiting {
            true => Line::styled(WAITING, theme::current().input_placeholder),
            false => hint_line(PLAN_HINTS),
        });
        let below_rows = (below.len() as u16).min(inner.height);
        let above = Rect {
            height: inner.height - below_rows,
            ..inner
        };
        let total = self.text_rows(inner.width, theme);
        self.scroll.update_dimensions(total, above.height);
        let lines = self.text.render_lines(inner.width, theme);
        let (lines, top) = window(lines, inner.width, self.scroll.offset(), above.height);
        let text = Paragraph::new(lines.to_vec()).wrap(Wrap { trim: false });
        frame.render_widget(text.scroll((top, 0)), above);
        let rows = Rect {
            y: inner.y + above.height,
            height: below_rows,
            ..inner
        };
        frame.render_widget(Paragraph::new(below), rows);
        let hits = (0..options.min(usize::from(below_rows))).map(|option| HitTarget {
            rect: Rect::new(rows.x, rows.y + option as u16, rows.width, 1),
            target: ClickTarget::PlanRow(option as u16),
        });
        hits.collect()
    }

    /// Above everything else.
    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, theme: u64) -> Rect {
        if let Some(list) = &mut self.list {
            return list.view(frame, area);
        }
        let t = theme::current();
        let title = match self.dialog.kind {
            DialogKind::Aside => " /btw ".to_owned(),
            _ => format!(" {} ", self.dialog.title),
        };
        let modal = Modal {
            title: &title,
            size: &mut WindowSize::new(WindowKind::Dialog),
        };
        let width = Modal::inner_width(area);
        let mut lines = Vec::new();
        if self.dialog.kind == DialogKind::Aside {
            let question = format!("Q: {}", self.dialog.title);
            lines.extend([Line::styled(question, t.tool_dim), Line::default()]);
        }
        lines.extend_from_slice(self.text.render_lines(width, theme));
        match &self.dialog.field {
            Some(field) => {
                let typed = self.input.value();
                let typed = match field.is_secret {
                    true => SECRET_MASK.repeat(typed.chars().count()),
                    false => typed,
                };
                lines.push(Line::styled(field.prompt.clone(), t.input_placeholder));
                lines.push(SearchLine::chevron().line(&typed, self.input.x()));
            }
            None if self.dialog.is_waiting => {
                lines.push(Line::styled(WAITING, t.input_placeholder));
            }
            None => {}
        }
        let total = total_rows(&lines, width);
        let room = area.height.saturating_sub(CHROME_LINES);
        let (popup, inner) = modal.render(frame, area, total.min(u32::from(room)));
        self.scroll.update_dimensions(total, inner.height);
        // Where the user writes is the last row.
        let top = match self.dialog.field {
            Some(_) => total.saturating_sub(u32::from(inner.height)),
            None => self.scroll.offset(),
        };
        let (lines, top) = window(&lines, inner.width, top, inner.height);
        let text = Paragraph::new(lines.to_vec()).wrap(Wrap { trim: false });
        frame.render_widget(text.scroll((top, 0)), inner);
        popup
    }
}
