use std::mem;

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthChar;

use crate::components::keybindings::key;
use crate::components::scrollbar::saturating_u16;
use crate::text_buffer::TextBuffer;
use crate::theme::{self, Theme};

const ROW_INDENT: &str = "  ";
const NO_MATCHES: &str = "  No matches";

/// Selection and scroll window over a list of rows. Every method takes the
/// current row count because the owner, not the viewport, holds the items.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ListViewport {
    pub selected: usize,
    pub offset: usize,
    pub height: usize,
}

impl ListViewport {
    pub fn reset(&mut self) {
        self.selected = 0;
        self.offset = 0;
    }

    pub fn move_clamped(&mut self, delta: isize, len: usize, content_rows: usize) {
        if len == 0 {
            return;
        }
        self.selected = self.selected.saturating_add_signed(delta).min(len - 1);
        self.reveal(self.selected, content_rows);
    }

    pub fn move_wrapping(&mut self, delta: isize, len: usize, content_rows: usize) {
        if len == 0 {
            return;
        }
        self.selected = (self.selected as isize + delta).rem_euclid(len as isize) as usize;
        self.reveal(self.selected, content_rows);
    }

    pub fn half_page(&self) -> isize {
        (self.height / 2).max(1) as isize
    }

    pub fn select(&mut self, index: usize, len: usize, content_rows: usize) -> bool {
        if index >= len {
            return false;
        }
        self.selected = index;
        self.reveal(index, content_rows);
        true
    }

    pub fn clamp_selection(&mut self, len: usize, content_rows: usize) {
        if len == 0 {
            self.reset();
        } else {
            self.selected = self.selected.min(len - 1);
            self.clamp_scroll(content_rows);
        }
    }

    pub fn is_visible(&self, row: usize) -> bool {
        row >= self.offset && row < self.offset + self.height
    }

    pub fn reveal(&mut self, row: usize, content_rows: usize) {
        if self.height == 0 {
            return;
        }
        if row < self.offset {
            self.offset = row;
        } else if row >= self.offset + self.height {
            self.offset = row + 1 - self.height;
        }
        self.clamp_scroll(content_rows);
    }

    pub fn max_offset(&self, content_rows: usize) -> usize {
        content_rows.saturating_sub(self.height)
    }

    pub fn clamp_scroll(&mut self, content_rows: usize) {
        self.offset = self.offset.min(self.max_offset(content_rows));
    }

    pub fn scroll(&mut self, delta: i32, content_rows: usize) {
        self.offset = scroll_by(self.offset, delta);
        self.clamp_scroll(content_rows);
    }

    pub fn scroll_to(&mut self, line: u16, content_rows: usize) {
        self.offset = usize::from(line).min(self.max_offset(content_rows));
    }
}

/// Positive `delta` scrolls toward the top, like a mouse wheel.
fn scroll_by(offset: usize, delta: i32) -> usize {
    let distance = delta.unsigned_abs() as usize;
    if delta > 0 {
        offset.saturating_sub(distance)
    } else {
        offset.saturating_add(distance)
    }
}

pub(crate) fn apply_scroll_delta(offset: u16, delta: i32) -> u16 {
    saturating_u16(scroll_by(offset.into(), delta))
}

pub(crate) struct ModalScroll {
    offset: u16,
    max_offset: u16,
    viewport_h: u16,
    auto_scroll: bool,
}

impl ModalScroll {
    pub fn new() -> Self {
        Self {
            offset: 0,
            max_offset: 0,
            viewport_h: 0,
            auto_scroll: true,
        }
    }

    pub fn new_top() -> Self {
        Self {
            auto_scroll: false,
            ..Self::new()
        }
    }

    pub fn reset(&mut self) {
        let auto_scroll = self.auto_scroll;
        *self = Self::new();
        self.auto_scroll = auto_scroll;
    }

    pub fn offset(&self) -> u16 {
        self.offset
    }

    pub fn update_dimensions(&mut self, total: u16, viewport_h: u16) {
        self.viewport_h = viewport_h;
        self.max_offset = total.saturating_sub(viewport_h);
        if self.auto_scroll {
            self.offset = self.max_offset;
        } else {
            self.clamp();
            if self.offset >= self.max_offset {
                self.auto_scroll = true;
            }
        }
    }

    pub fn scroll(&mut self, delta: i32) {
        self.offset = apply_scroll_delta(self.offset, delta);
        self.clamp();
        self.auto_scroll = self.offset >= self.max_offset;
    }

    pub fn scroll_to(&mut self, offset: u16) {
        self.offset = offset.min(self.max_offset);
        self.auto_scroll = self.offset >= self.max_offset;
    }

    pub fn content_len(&self) -> u16 {
        self.max_offset.saturating_add(self.viewport_h)
    }

    pub fn handle_key(&mut self, key_event: KeyEvent) -> bool {
        match key_event.code {
            KeyCode::Up => self.scroll(1),
            KeyCode::Down => self.scroll(-1),
            _ if key::SCROLL_HALF_UP.matches(key_event) => self.scroll(self.half_page()),
            _ if key::SCROLL_HALF_DOWN.matches(key_event) => self.scroll(-self.half_page()),
            _ if key::SCROLL_LINE_UP.matches(key_event) => self.scroll(1),
            _ if key::SCROLL_LINE_DOWN.matches(key_event) => self.scroll(-1),
            _ if key::SCROLL_TOP.matches(key_event) => {
                self.offset = 0;
                self.auto_scroll = false;
            }
            _ if key::SCROLL_BOTTOM.matches(key_event) => {
                self.auto_scroll = true;
                self.offset = self.max_offset;
            }
            _ => return false,
        }
        true
    }

    fn half_page(&self) -> i32 {
        (self.viewport_h / 2).max(1) as i32
    }

    fn clamp(&mut self) {
        self.offset = self.offset.min(self.max_offset);
    }
}

/// The query row of a search overlay: a lead (prompt glyph, spinner) and
/// the query with its cursor. Rendering and click mapping share the lead,
/// so a click lands on the character drawn under it.
pub(crate) struct SearchLine {
    lead: Vec<Span<'static>>,
}

impl SearchLine {
    pub fn new(prefix: Span<'static>) -> Self {
        Self { lead: vec![prefix] }
    }

    pub fn chevron() -> Self {
        Self::new(super::chevron_span())
    }

    pub fn with_spinner(mut self, frame: Option<char>) -> Self {
        if let Some(ch) = frame {
            self.lead
                .push(Span::styled(format!("{ch} "), theme::current().item_desc));
        }
        self
    }

    fn lead_width(&self) -> u16 {
        self.lead.iter().map(|span| span.width() as u16).sum()
    }

    pub fn line(self, value: &str, cursor_x: usize) -> Line<'static> {
        let cursor_byte = TextBuffer::char_to_byte(value, cursor_x);
        let (before, rest) = value.split_at(cursor_byte);
        let mut chars = rest.chars();
        let cursor_char = chars.next().unwrap_or(' ');
        let after = chars.as_str();
        let mut spans = self.lead;
        spans.extend([
            Span::raw(before.to_owned()),
            Span::styled(cursor_char.to_string(), theme::current().cursor),
            Span::raw(after.to_owned()),
        ]);
        Line::from(spans)
    }

    pub fn render(self, frame: &mut Frame, area: Rect, search: &TextBuffer) {
        let line = self.line(&search.value(), search.x());
        frame.render_widget(Paragraph::new(line), area);
    }

    pub fn click(&self, search: &mut TextBuffer, area: Rect, pos: Position) -> bool {
        if !area.contains(pos) {
            return false;
        }
        let column = pos.x.saturating_sub(area.x + self.lead_width()) as usize;
        let query = search.value();
        let mut width = 0;
        let mut offset = query.len();
        for (index, ch) in query.char_indices() {
            width += ch.width().unwrap_or(0);
            if width > column {
                offset = index;
                break;
            }
        }
        search.set_cursor_byte_offset(offset);
        true
    }
}

pub(crate) fn accent_match(base: Style, t: &Theme) -> Style {
    base.fg(t.accent.fg.unwrap_or_default())
        .add_modifier(Modifier::BOLD)
}

pub(crate) fn no_matches_line() -> Line<'static> {
    Line::from(Span::styled(NO_MATCHES, theme::current().item_desc))
}

/// An indented result row with the fuzzy-matched characters in the accent.
pub(crate) fn match_row(text: &str, indices: &[u32], width: u16, selected: bool) -> Line<'static> {
    let t = theme::current();
    let base = if selected { t.item_selected } else { t.item };
    let max_width = usize::from(width).saturating_sub(ROW_INDENT.len());
    let (spans, _) = highlighted_spans(text, indices, base, accent_match(base, &t), max_width);
    let mut line = vec![Span::styled(ROW_INDENT, base)];
    line.extend(spans);
    Line::from(line)
}

pub(crate) fn indented(text: String) -> String {
    format!("{ROW_INDENT}{text}")
}

/// Splits `text` into runs styled `matched` at the sorted char `indices` and
/// `base` elsewhere, cut at `max_width` display columns. Returns the spans
/// and the width they fill.
pub(crate) fn highlighted_spans(
    text: &str,
    indices: &[u32],
    base: Style,
    matched: Style,
    max_width: usize,
) -> (Vec<Span<'static>>, usize) {
    let mut spans = Vec::new();
    let mut used = 0usize;
    let mut in_match = false;
    let mut run = String::new();
    for (index, ch) in text.chars().enumerate() {
        let cw = ch.width().unwrap_or(0);
        if used + cw > max_width {
            break;
        }
        used += cw;
        let is_match = indices.binary_search(&(index as u32)).is_ok();
        if is_match != in_match && !run.is_empty() {
            spans.push(Span::styled(
                mem::take(&mut run),
                if in_match { matched } else { base },
            ));
        }
        in_match = is_match;
        run.push(ch);
    }
    if !run.is_empty() {
        spans.push(Span::styled(run, if in_match { matched } else { base }));
    }
    (spans, used)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    fn viewport(selected: usize, offset: usize, height: usize) -> ListViewport {
        ListViewport {
            selected,
            offset,
            height,
        }
    }

    #[test_case(0, 1, 10, 1, 0 ; "down_inside")]
    #[test_case(9, 1, 10, 9, 5 ; "down_at_end_stays")]
    #[test_case(4, 1, 10, 5, 1 ; "down_past_window_scrolls")]
    #[test_case(0, -1, 10, 0, 0 ; "up_at_top_stays")]
    #[test_case(3, 100, 10, 9, 5 ; "page_past_end")]
    fn move_clamped_keeps_selection_in_window(
        start: usize,
        delta: isize,
        len: usize,
        selected: usize,
        offset: usize,
    ) {
        let mut v = viewport(start, 0, 5);
        v.move_clamped(delta, len, len);
        assert_eq!((v.selected, v.offset), (selected, offset));
    }

    #[test_case(0, -1, 9, 5 ; "up_from_top_wraps_to_end")]
    #[test_case(9, 1, 0, 0 ; "down_from_end_wraps_to_top")]
    fn move_wrapping_wraps(start: usize, delta: isize, selected: usize, offset: usize) {
        let mut v = viewport(start, if start > 4 { 5 } else { 0 }, 5);
        v.move_wrapping(delta, 10, 10);
        assert_eq!((v.selected, v.offset), (selected, offset));
    }

    #[test]
    fn clamp_selection_follows_shrinking_list() {
        let mut v = viewport(8, 5, 5);
        v.clamp_selection(3, 3);
        assert_eq!((v.selected, v.offset), (2, 0));
        v.clamp_selection(0, 0);
        assert_eq!((v.selected, v.offset), (0, 0));
    }

    #[test_case(3, 0 ; "up_to_top")]
    #[test_case(-100, 5 ; "down_clamps_to_bottom")]
    fn scroll_stays_in_bounds(delta: i32, expected: usize) {
        let mut v = viewport(0, 2, 5);
        v.scroll(delta, 10);
        assert_eq!(v.offset, expected);
    }

    #[test_case("hello", &[], 5, 5 ; "fits")]
    #[test_case("verylongfilename.rs", &[], 5, 5 ; "truncates_at_width")]
    #[test_case("日本語.rs", &[], 6, 6 ; "wide_chars_count_double")]
    #[test_case("日本語.rs", &[], 5, 4 ; "wide_char_never_split")]
    #[test_case("hello", &[0, 9], 3, 3 ; "indices_past_cut_ignored")]
    fn highlighted_spans_fit_width(text: &str, indices: &[u32], max: usize, used: usize) {
        let (spans, width) =
            highlighted_spans(text, indices, Style::new(), Style::new().bold(), max);
        assert_eq!(width, used);
        assert_eq!(spans.iter().map(Span::width).sum::<usize>(), used);
    }

    #[test]
    fn highlighted_spans_split_runs_at_matches() {
        let matched = Style::new().bold();
        let (spans, _) = highlighted_spans("abcd", &[1, 2], Style::new(), matched, usize::MAX);
        let runs: Vec<(&str, bool)> = spans
            .iter()
            .map(|s| (s.content.as_ref(), s.style == matched))
            .collect();
        assert_eq!(runs, [("a", false), ("bc", true), ("d", false)]);
    }

    #[test_case(0, 0 ; "on_lead_moves_to_start")]
    #[test_case(3, 1 ; "inside_query")]
    #[test_case(39, 3 ; "past_end_moves_to_end")]
    fn click_maps_column_past_lead(column: u16, expected_x: usize) {
        let mut search = TextBuffer::new("abc".into());
        let line = SearchLine::new(Span::raw("❯ "));
        let area = Rect::new(0, 0, 40, 1);
        assert!(line.click(&mut search, area, Position::new(column, 0)));
        assert_eq!(search.x(), expected_x);
    }
}
