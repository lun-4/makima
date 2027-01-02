//! Mouse selection + clipboard copy.
//!
//! Enabling mouse capture (for scroll) kills the terminal's native text
//! selection, so we reimplement it here. A few things that are easy to get
//! wrong:
//!
//! Positions are stored in doc space (`DocPos`), not screen space, because
//! screen coords go stale the moment the user scrolls.
//!
//! Copy runs inside `view()`, not on mouse-up. The terminal buffer only
//! holds valid cell data during rendering, so that is the only moment we
//! can scrape the text. Code and quote bar prefixes (`│ `) are stripped
//! during scraping so you get clean source.
//!
//! While a selection is active, `has_selection` freezes auto-scroll in the
//! messages panel so the viewport stays put while the user drags.
//!
//! The rightmost column of each area is reserved for the scrollbar, so
//! `highlight_area()` / `msg_area()` are 1 column narrower than the full
//! area and all column math uses `width - 1`.
//!
//! When text is word-wrapped, ratatui eats the space at the break point,
//! so the copied text would lose that space unless we put it back. But we
//! should only add a space for word-boundary wraps, not mid-word ones
//! (where a long token just overflows the column). `LineBreaks` tracks
//! both line starts and wrap types: `compute_wrap_types()` walks each
//! line the same way ratatui does and classifies every break, then
//! `append_rows` calls `needs_space()` to decide.

use std::cmp::Ordering;
use std::ops::{Range, RangeInclusive};
use std::time::Instant;

use ratatui::buffer::{Buffer, Cell};
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use unicode_width::UnicodeWidthStr;

use crate::repaint::Cadence;
use crate::theme;
use crate::wrap::{self, Break};
use makima_markdown::render::{CODE_BAR, CODE_BAR_WRAP};

/// Position in doc space (full logical document, not just visible window).
/// Stored as (row, col) where col is a screen x coordinate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DocPos {
    pub row: u32,
    pub col: u16,
}

impl DocPos {
    fn new(row: u32, col: u16) -> Self {
        Self { row, col }
    }
}

impl PartialOrd for DocPos {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DocPos {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.row, self.col).cmp(&(other.row, other.col))
    }
}

/// Selection is locked to one zone for its entire lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionZone {
    Messages,
    Input,
    Overlay,
}

#[derive(Clone, Copy, Debug)]
pub struct SelectableZone {
    pub area: Rect,
    pub zone: SelectionZone,
}

const ZONE_CAP: usize = 20;

const EMPTY_ZONE: SelectableZone = SelectableZone {
    area: Rect::new(0, 0, 0, 0),
    zone: SelectionZone::Messages,
};

pub struct ZoneRegistry {
    entries: [SelectableZone; ZONE_CAP],
    len: u8,
}

impl Default for ZoneRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ZoneRegistry {
    pub fn new() -> Self {
        Self {
            entries: [EMPTY_ZONE; ZONE_CAP],
            len: 0,
        }
    }

    /// Returns whether the zone was dropped because the registry is full.
    pub fn push(&mut self, zone: SelectableZone) -> bool {
        let i = self.len as usize;
        if i >= ZONE_CAP {
            tracing::warn!(cap = ZONE_CAP, "selection zone registry overflowed");
            return true;
        }
        self.entries[i] = zone;
        self.len += 1;
        false
    }

    pub fn push_overlay(&mut self, area: Rect) {
        self.push(SelectableZone {
            area,
            zone: SelectionZone::Overlay,
        });
    }

    pub fn zone_at(&self, row: u16, col: u16) -> Option<SelectableZone> {
        let pos = ratatui::layout::Position::new(col, row);
        self.entries[..self.len as usize]
            .iter()
            .rev()
            .find(|z| z.area.contains(pos))
            .copied()
    }

    pub fn find(&self, zone: SelectionZone) -> Option<&SelectableZone> {
        self.entries[..self.len as usize]
            .iter()
            .find(|z| z.zone == zone)
    }

    pub fn find_area(&self, area: Rect) -> Option<&SelectableZone> {
        self.entries[..self.len as usize]
            .iter()
            .find(|z| z.area == area)
    }
}

/// Anchor + cursor in doc space. `area` and `zone` are captured at mouse-down
/// so layout changes mid-drag don't break the selection.
#[derive(Clone, Copy, Debug)]
pub struct Selection {
    anchor: DocPos,
    cursor: DocPos,
    pub area: Rect,
    pub zone: SelectionZone,
}

fn screen_to_doc(screen_row: u16, area: Rect, scroll_offset: u32) -> u32 {
    let clamped = screen_row.clamp(area.y, area.y + area.height.saturating_sub(1));
    // Before the first row is there, the offset is the largest one.
    scroll_offset.saturating_add(u32::from(clamped - area.y))
}

fn clamp_col(col: u16, area: Rect) -> u16 {
    col.clamp(area.x, area.x + area.width.saturating_sub(1))
}

impl Selection {
    pub fn start(row: u16, col: u16, area: Rect, zone: SelectionZone, scroll_offset: u32) -> Self {
        let doc_row = screen_to_doc(row, area, scroll_offset);
        let doc_col = clamp_col(col, area);
        let pos = DocPos::new(doc_row, doc_col);
        Self {
            anchor: pos,
            cursor: pos,
            area,
            zone,
        }
    }

    pub fn update(&mut self, row: u16, col: u16, scroll_offset: u32) {
        self.cursor = DocPos::new(
            screen_to_doc(row, self.area, scroll_offset),
            clamp_col(col, self.area),
        );
    }

    pub fn is_empty(&self) -> bool {
        self.anchor == self.cursor
    }

    pub fn highlight_area(&self) -> Rect {
        match self.zone {
            SelectionZone::Messages => Rect::new(
                self.area.x,
                self.area.y,
                self.area.width.saturating_sub(1),
                self.area.height,
            ),
            _ => self.area,
        }
    }

    pub fn normalized(&self) -> (DocPos, DocPos) {
        if self.anchor <= self.cursor {
            (self.anchor, self.cursor)
        } else {
            (self.cursor, self.anchor)
        }
    }

    pub fn to_screen(self, scroll_offset: u32) -> Option<ScreenSelection> {
        let (start, end) = self.normalized();
        if start == end {
            return None;
        }

        let view_top = scroll_offset;
        let view_bottom = scroll_offset + self.area.height as u32;

        if end.row < view_top || start.row >= view_bottom {
            return None;
        }

        let project_row = |doc_row: u32| -> u16 {
            if doc_row < view_top {
                self.area.y
            } else if doc_row >= view_bottom {
                self.area.y + self.area.height.saturating_sub(1)
            } else {
                self.area.y + (doc_row - view_top) as u16
            }
        };

        let start_row = project_row(start.row);
        let start_col = if start.row < view_top {
            self.area.x
        } else {
            start.col
        };
        let end_row = project_row(end.row);
        let end_col = if end.row >= view_bottom {
            self.area.x + self.area.width.saturating_sub(1)
        } else {
            end.col
        };

        Some(ScreenSelection {
            start_row,
            start_col,
            end_row,
            end_col,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScreenSelection {
    pub start_row: u16,
    pub start_col: u16,
    pub end_row: u16,
    pub end_col: u16,
}

pub struct EdgeScroll {
    pub dir: i32,
    pub last_tick: Instant,
}

/// Two-phase lifecycle: `Dragging` while the mouse is held, then
/// `PendingCopy` on release so the next `view()` can scrape the buffer.
pub enum SelectionState {
    Dragging {
        sel: Selection,
        edge_scroll: Option<EdgeScroll>,
        last_drag_col: u16,
    },
    PendingCopy {
        sel: Selection,
    },
}

impl SelectionState {
    pub fn sel(&self) -> &Selection {
        match self {
            Self::Dragging { sel, .. } | Self::PendingCopy { sel } => sel,
        }
    }

    pub fn is_pending_copy(&self) -> bool {
        matches!(self, Self::PendingCopy { .. })
    }

    /// Edge scroll advances on a timer while a drag rests against the edge of
    /// the viewport, with no further mouse events to wake the loop.
    pub fn cadence(&self) -> Cadence {
        Cadence::when(self.is_edge_scrolling(), Cadence::SMOOTH)
    }

    pub fn is_edge_scrolling(&self) -> bool {
        matches!(
            self,
            Self::Dragging {
                edge_scroll: Some(_),
                ..
            }
        )
    }
}

#[derive(Clone, Debug, Default)]
pub enum LineBreaks {
    #[default]
    EveryRow,
    Bitmap {
        line_starts: Vec<u64>,
        word_wraps: Vec<u64>,
        /// The rows that open with more than one bar of code, those of documents in code
        /// blocks, and how many. In ascending order.
        code_bars: Vec<(u32, u16)>,
    },
}

fn set_bit(bits: &mut Vec<u64>, row: u32) {
    let idx = (row / 64) as usize;
    if idx >= bits.len() {
        bits.resize(idx + 1, 0u64);
    }
    bits[idx] |= 1 << (row % 64);
}

fn get_bit(bits: &[u64], row: u32) -> bool {
    bits.get((row / 64) as usize)
        .is_some_and(|word| word & (1 << (row % 64)) != 0)
}

impl LineBreaks {
    pub fn from_heights(heights: impl Iterator<Item = u32>) -> Self {
        let mut line_starts = Vec::new();
        let mut row = 0;
        for h in heights {
            if h == 0 {
                continue;
            }
            set_bit(&mut line_starts, row);
            row += h;
        }
        Self::Bitmap {
            line_starts,
            word_wraps: Vec::new(),
            code_bars: Vec::new(),
        }
    }

    pub fn from_lines(lines: &[Line<'_>], width: u16) -> Self {
        if width == 0 {
            return Self::EveryRow;
        }
        let mut line_starts = Vec::new();
        let mut word_wraps = Vec::new();
        let mut code_bars = Vec::new();
        let mut row = 0;
        let (quote_bar, code_gutter) = {
            let theme = theme::current();
            (theme.quote_bar(), theme.code_gutter)
        };
        for line in lines {
            let bars = leading_code_bars(line, quote_bar, code_gutter);
            if bars > 1 {
                code_bars.push((row, bars));
            }
            // Continuation rows belong to the line above, so they do not start
            // one. They are still walked at their real height: a stale segment
            // holds rows wrapped for a wider terminal, and counting one row
            // each slides every later bit off its row.
            if !is_bar_continuation(line, quote_bar) {
                set_bit(&mut line_starts, row);
            }
            let mut last_row = row;
            wrap::breaks(line, width, |kind| {
                last_row += 1;
                if kind == Break::Word {
                    set_bit(&mut word_wraps, last_row);
                }
            });
            row = last_row + 1;
        }
        Self::Bitmap {
            line_starts,
            word_wraps,
            code_bars,
        }
    }

    /// How many bars of code the row can open with. Only the drawn spans tell those of
    /// code apart from code that starts with the same character in the same colour.
    fn code_bars(&self, row: u32) -> u16 {
        match self {
            Self::Bitmap { code_bars, .. } => code_bars
                .binary_search_by_key(&row, |&(start, _)| start)
                .map_or(1, |found| code_bars[found].1),
            Self::EveryRow => 1,
        }
    }

    pub fn is_line_start(&self, row: u32) -> bool {
        match self {
            Self::EveryRow => true,
            Self::Bitmap { line_starts, .. } => get_bit(line_starts, row),
        }
    }

    pub fn needs_space(&self, row: u32) -> bool {
        match self {
            Self::EveryRow => false,
            Self::Bitmap { word_wraps, .. } => get_bit(word_wraps, row),
        }
    }
}

/// The bars of code that `line` opens with, behind the bars and blanks of quotes. A span of
/// them holds nothing else.
fn leading_code_bars(line: &Line<'_>, quote_bar: Style, code_gutter: Style) -> u16 {
    let mut bars = 0;
    for span in &line.spans {
        if span.style == quote_bar {
            continue;
        }
        let is_bars = span
            .content
            .chars()
            .all(|c| c == ' ' || CODE_BAR_WRAP.starts_with(c));
        if span.style != code_gutter || !is_bars {
            break;
        }
        let count = span.content.matches(CODE_BAR_WRAP).count();
        bars += u16::try_from(count).unwrap_or(u16::MAX);
    }
    bars
}

/// In a list, the indentation comes before the bar and is styled as part of it.
fn is_bar_continuation(line: &Line<'_>, quote_bar: Style) -> bool {
    line.spans
        .iter()
        .find(|s| s.style != quote_bar || !s.content.trim().is_empty())
        .is_some_and(|s| s.content.as_ref() == CODE_BAR_WRAP)
}

/// When `raw_text` is set and the region is fully selected we use the
/// source text verbatim instead of scraping cells.
#[derive(Default)]
pub struct ContentRegion<'a> {
    pub area: Rect,
    pub raw_text: &'a str,
    pub line_breaks: LineBreaks,
}

pub fn inset_border(area: Rect) -> Rect {
    Rect::new(
        area.x + 1,
        area.y + 1,
        area.width.saturating_sub(2),
        area.height.saturating_sub(2),
    )
}

pub(crate) fn range_covers(
    sel_start: DocPos,
    sel_end: DocPos,
    rect_top: u32,
    rect_bottom_incl: u32,
    rect_left: u16,
    rect_right_incl: u16,
) -> bool {
    rect_top >= sel_start.row
        && rect_bottom_incl <= sel_end.row
        && (rect_top != sel_start.row || sel_start.col <= rect_left)
        && (rect_bottom_incl != sel_end.row || sel_end.col >= rect_right_incl)
}

impl ScreenSelection {
    pub fn covers_rect(&self, area: Rect) -> bool {
        if area.width == 0 || area.height == 0 {
            return false;
        }
        range_covers(
            DocPos::new(self.start_row as u32, self.start_col),
            DocPos::new(self.end_row as u32, self.end_col),
            area.y as u32,
            area.bottom().saturating_sub(1) as u32,
            area.x,
            area.x + area.width.saturating_sub(1),
        )
    }
}

#[inline]
pub(crate) fn col_range(ss: &ScreenSelection, left: u16, right: u16, row: u16) -> (u16, u16) {
    let col_start = if row == ss.start_row {
        ss.start_col.max(left)
    } else {
        left
    };
    let col_end = if row == ss.end_row {
        ss.end_col.min(right)
    } else {
        right
    };
    (col_start, col_end)
}

/// A selection carries the geometry of the frame it was dragged in, and by the
/// time we read it back that frame can be smaller, after a resize or a split
/// opening. Clipping once here is what lets the loops below index cells
/// without testing every one.
#[inline]
fn clip(buf: &Buffer, area: Rect) -> Rect {
    area.intersection(*buf.area())
}

/// Last column is the scrollbar, so we skip it.
pub fn apply_highlight(buf: &mut Buffer, area: Rect, ss: &ScreenSelection) {
    let area = clip(buf, area);
    if area.is_empty() {
        return;
    }
    let row_start = ss.start_row.max(area.y);
    let row_end = ss.end_row.min(area.bottom().saturating_sub(1));
    let right = area.right().saturating_sub(1);
    for row in row_start..=row_end {
        let (col_start, col_end) = col_range(ss, area.x, right, row);
        for col in col_start..=col_end {
            let cell = &mut buf[(col, row)];
            cell.set_style(cell.style().add_modifier(Modifier::REVERSED));
        }
    }
}

fn is_quote_bar(cell: &Cell, bar: Style) -> bool {
    matches!(cell.symbol(), "│" | " ")
        && cell.style().fg == bar.fg
        && cell.modifier.contains(bar.add_modifier)
}

fn is_code_bar(cell: &Cell, symbol: &str, bar: Style) -> bool {
    cell.symbol() == symbol && cell.style().fg == bar.fg
}

/// The bars of quotes, code and nested documents in front of the text of a row, and
/// whether one of code is among them. Those of code count only where the row is copied
/// from its start, and at most `max_code_bars` of them, as code can start with a bar too.
///
/// The bar of code takes a blank after it where a line starts, `CODE_BAR`, and none
/// where it goes on, `CODE_BAR_WRAP`: a blank there is the code's own. The blanks beside
/// the bar of a nested document are drawn as those of a quote.
fn bar_columns(
    buf: &Buffer,
    row: u16,
    columns: RangeInclusive<u16>,
    opens_row: bool,
    is_new_line: bool,
    max_code_bars: u16,
) -> (u16, bool) {
    let (quote_bar, code_bar) = {
        let theme = theme::current();
        (theme.quote_bar(), theme.code_gutter)
    };
    let (start, end) = columns.into_inner();
    let mut col = start;
    let mut code_bars = 0;
    while col <= end {
        let cell = &buf[(col, row)];
        if is_quote_bar(cell, quote_bar) {
            col += 1;
        } else if opens_row
            && code_bars < max_code_bars
            && is_code_bar(cell, CODE_BAR_WRAP, code_bar)
        {
            code_bars += 1;
            col += 1;
            let blank = &CODE_BAR[CODE_BAR_WRAP.len()..];
            if is_new_line && col <= end && is_code_bar(&buf[(col, row)], blank, code_bar) {
                col += 1;
            }
        } else {
            break;
        }
    }
    (col - start, code_bars > 0)
}

/// What [`append_rows`] hands to itself when one block of text is copied in
/// several passes: whether anything was emitted yet, so a later pass does not
/// mistake its first row for the start of the text, and the blank lines still
/// held back in case content follows.
#[derive(Default)]
pub(crate) struct RowCarry {
    started: bool,
    pending_newlines: usize,
}

/// Trailing whitespace is trimmed per line. Consecutive blank lines are
/// collapsed so we don't emit a wall of empty newlines.
pub(crate) fn append_rows(
    buf: &Buffer,
    area: Rect,
    ss: &ScreenSelection,
    rows: Range<u16>,
    out: &mut String,
    breaks: &LineBreaks,
    carry: &mut RowCarry,
) {
    let top = area.y;
    let area = clip(buf, area);
    if area.is_empty() {
        return;
    }
    let right = area.right().saturating_sub(1);
    let row_start = rows.start.max(area.y);
    let row_end = rows.end.min(area.bottom());
    for row in row_start..row_end {
        let rel_row = u32::from(row - top);
        let is_new_line = breaks.is_line_start(rel_row);

        let (mut col_start, col_end) = col_range(ss, area.x, right, row);
        let opens_row = col_start == area.x;
        let max_code_bars = breaks.code_bars(rel_row);
        let (bars, has_code_bar) = bar_columns(
            buf,
            row,
            col_start..=col_end,
            opens_row,
            is_new_line,
            max_code_bars,
        );
        col_start += bars;
        let line_start = out.len();
        // Wide chars (CJK, emoji) leave continuation cells with " "; skip them.
        // An empty column range copies nothing from this row, so there is no
        // cell to its left worth measuring.
        let mut skip_next: usize = if col_start > area.x && col_start <= col_end {
            UnicodeWidthStr::width(buf[(col_start - 1, row)].symbol()).saturating_sub(1)
        } else {
            0
        };
        for col in col_start..=col_end {
            if skip_next > 0 {
                skip_next -= 1;
                continue;
            }
            let sym = buf[(col, row)].symbol();
            let w = UnicodeWidthStr::width(sym);
            out.push_str(sym);
            skip_next = w.saturating_sub(1);
        }

        let trimmed_len = out[line_start..].trim_end().len() + line_start;
        out.truncate(trimmed_len);
        let has_content = out.len() > line_start;
        let is_first_row = !carry.started;
        carry.started |= has_content;

        if is_new_line {
            if !has_content && !is_first_row {
                carry.pending_newlines += 1;
            } else if !is_first_row {
                for _ in 0..carry.pending_newlines {
                    out.insert(line_start, '\n');
                }
                carry.pending_newlines = 0;
                out.insert(line_start, '\n');
            }
        } else if has_content && !is_first_row && !has_code_bar && breaks.needs_space(rel_row) {
            out.insert(line_start, ' ');
        }
    }
}

/// Searched in reverse so overlays win over what is behind them.
pub fn extract_selected_text(
    buf: &Buffer,
    ss: &ScreenSelection,
    regions: &[ContentRegion<'_>],
) -> String {
    let mut out = String::new();
    let mut row = ss.start_row;

    while row <= ss.end_row {
        let region = regions
            .iter()
            .rev()
            .find(|r| r.area.y <= row && row < r.area.bottom());

        let Some(region) = region else {
            row += 1;
            continue;
        };

        let region_end = region.area.bottom();
        let fully_selected = ss.covers_rect(region.area);

        if !out.is_empty() {
            out.push('\n');
        }
        if fully_selected && !region.raw_text.is_empty() {
            out.push_str(region.raw_text);
        } else {
            let chunk_end = region_end.min(ss.end_row + 1);
            append_rows(
                buf,
                region.area,
                ss,
                row..chunk_end,
                &mut out,
                &region.line_breaks,
                &mut RowCarry::default(),
            );
        }
        row = region_end;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::style::Style;
    use test_case::test_case;

    fn doc(row: u32, col: u16) -> DocPos {
        DocPos::new(row, col)
    }

    #[test_case(doc(0, 0), doc(5, 10), (doc(0, 0), doc(5, 10)) ; "forward_selection")]
    #[test_case(doc(5, 10), doc(0, 0), (doc(0, 0), doc(5, 10)) ; "backward_selection")]
    #[test_case(doc(3, 5), doc(3, 5), (doc(3, 5), doc(3, 5))   ; "same_point")]
    fn normalized(a: DocPos, c: DocPos, expected: (DocPos, DocPos)) {
        let sel = Selection {
            anchor: a,
            cursor: c,
            area: Rect::default(),
            zone: SelectionZone::Messages,
        };
        assert_eq!(sel.normalized(), expected);
    }

    fn test_buffer() -> (Buffer, Rect) {
        let area = Rect::new(0, 0, 10, 3);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "Hello     ", Style::default());
        buf.set_string(0, 1, "World     ", Style::default());
        buf.set_string(0, 2, "Test      ", Style::default());
        (buf, area)
    }

    fn ss(sr: u16, sc: u16, er: u16, ec: u16) -> ScreenSelection {
        ScreenSelection {
            start_row: sr,
            start_col: sc,
            end_row: er,
            end_col: ec,
        }
    }

    #[test_case(ss(0, 0, 0, 4), "# Hello\n\nWorld\nTest", "Hello"         ; "single_row_partial")]
    #[test_case(ss(0, 0, 2, 9), "# Hello\n\nWorld\nTest", "# Hello\n\nWorld\nTest" ; "fully_selected_uses_raw")]
    #[test_case(ss(0, 0, 1, 4), "raw",                    "Hello\nWorld"   ; "multi_row_partial")]
    #[test_case(ss(0, 2, 2, 9), "should not use this",    "llo\nWorld\nTest" ; "partial_column_skips_raw")]
    fn extract_basic(sel: ScreenSelection, raw: &str, expected: &str) {
        let (buf, area) = test_buffer();
        let region = ContentRegion {
            area,
            raw_text: raw,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &sel, &[region]);
        assert_eq!(text, expected);
    }

    #[test]
    fn extract_skips_uncovered_rows() {
        let area = Rect::new(0, 0, 10, 5);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "Line 0    ", Style::default());
        buf.set_string(0, 1, "──────────", Style::default());
        buf.set_string(0, 2, "Line 2    ", Style::default());
        buf.set_string(0, 3, "──────────", Style::default());
        buf.set_string(0, 4, "Line 4    ", Style::default());

        let regions = vec![
            ContentRegion {
                area: Rect::new(0, 0, 10, 1),
                raw_text: "Line 0",
                ..Default::default()
            },
            ContentRegion {
                area: Rect::new(0, 2, 10, 1),
                raw_text: "Line 2",
                ..Default::default()
            },
            ContentRegion {
                area: Rect::new(0, 4, 10, 1),
                raw_text: "Line 4",
                ..Default::default()
            },
        ];
        let text = extract_selected_text(&buf, &ss(0, 0, 4, 7), &regions);
        assert_eq!(text, "Line 0\nLine 2\nLine 4");
    }

    #[test]
    fn extract_overlay_wins_over_base() {
        let area = Rect::new(0, 0, 10, 3);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "base 0    ", Style::default());
        buf.set_string(0, 1, "overlay 1 ", Style::default());
        buf.set_string(0, 2, "base 2    ", Style::default());

        let base = ContentRegion {
            area: Rect::new(0, 0, 10, 3),
            raw_text: "base raw text",
            ..Default::default()
        };
        let overlay = ContentRegion {
            area: Rect::new(0, 0, 10, 3),
            raw_text: "overlay raw text",
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 2, 9), &[base, overlay]);
        assert_eq!(text, "overlay raw text");
    }

    #[test]
    fn extract_multi_region_mixed_full_and_partial() {
        let area = Rect::new(0, 0, 20, 4);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "msg0 rendered       ", Style::default());
        buf.set_string(0, 1, "msg0 line2          ", Style::default());
        buf.set_string(0, 2, "msg1 rendered       ", Style::default());
        buf.set_string(0, 3, "msg1 line2          ", Style::default());

        let regions = vec![
            ContentRegion {
                area: Rect::new(0, 0, 20, 2),
                raw_text: "# msg0 raw",
                ..Default::default()
            },
            ContentRegion {
                area: Rect::new(0, 2, 20, 2),
                raw_text: "# msg1 raw",
                ..Default::default()
            },
        ];
        let text = extract_selected_text(&buf, &ss(1, 0, 2, 18), &regions);
        assert_eq!(text, "msg0 line2\nmsg1 rendered");
    }

    #[test]
    fn extract_no_matching_region_returns_empty() {
        let (buf, _) = test_buffer();
        assert_eq!(extract_selected_text(&buf, &ss(0, 0, 2, 7), &[]), "");

        let region = ContentRegion {
            area: Rect::new(0, 5, 10, 1),
            raw_text: "far away",
            ..Default::default()
        };
        assert_eq!(extract_selected_text(&buf, &ss(0, 0, 2, 7), &[region]), "");
    }

    #[test]
    fn fully_selected_empty_raw_text_extracts_from_buffer() {
        let area = Rect::new(0, 0, 10, 1);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "Status    ", Style::default());
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 0, 9), &[region]);
        assert_eq!(text, "Status");
    }

    #[test_case(Rect::new(0,3,80,20), 15, 5, 10, 22 ; "normal_offset")]
    #[test_case(Rect::new(0,2,80,10), 15, 5,  0,  9 ; "clamped_below_area")]
    #[test_case(Rect::new(0,5,80,10),  2, 5,  7,  7 ; "clamped_above_area")]
    fn selection_start_doc_row(
        area: Rect,
        screen_row: u16,
        screen_col: u16,
        scroll: u32,
        expected_row: u32,
    ) {
        let sel = Selection::start(
            screen_row,
            screen_col,
            area,
            SelectionZone::Messages,
            scroll,
        );
        assert_eq!(sel.normalized().0.row, expected_row);
    }

    #[test_case(doc(5,2),  doc(8,10),  Rect::new(0,0,80,20),  0, Some(ss(5,2,8,10))    ; "fully_visible")]
    #[test_case(doc(2,5),  doc(12,8),  Rect::new(0,0,80,20),  5, Some(ss(0,0,7,8))     ; "partially_off_top")]
    #[test_case(doc(0,0),  doc(3,5),   Rect::new(0,0,80,20), 10, None                   ; "entirely_off_screen")]
    #[test_case(doc(5,5),  doc(5,5),   Rect::new(0,0,80,20),  0, None                   ; "empty_selection")]
    #[test_case(doc(5,3),  doc(12,8),  Rect::new(0,0,80,10),  0, Some(ss(5,3,9,79))     ; "cursor_below_area")]
    #[test_case(doc(12,5), doc(3,2),   Rect::new(0,0,80,10),  0, Some(ss(3,2,9,79))     ; "backward_from_below")]
    #[test_case(doc(58,5), doc(55,3),  Rect::new(0,2,80,20), 50, Some(ss(7,3,10,5))     ; "edge_scroll_reversal")]
    #[test_case(doc(9,0),  doc(9,5),   Rect::new(0,0,80,10),  0, Some(ss(9,0,9,5))      ; "at_viewport_bottom")]
    #[test_case(doc(9,0),  doc(9,5),   Rect::new(0,0,80,10), 10, None                   ; "scrolled_past_bottom")]
    #[test_case(doc(3,10), doc(12,50), Rect::new(0,0,80,10),  5, Some(ss(0,0,7,50))     ; "start_above_viewport")]
    #[test_case(doc(2,5),  doc(25,70), Rect::new(0,0,80,10),  5, Some(ss(0,0,9,79))     ; "both_ends_outside")]
    #[test_case(doc(0,8),  doc(5,20),  Rect::new(5,3,40,10),  0, Some(ss(3,8,8,20))     ; "nonzero_area_offset")]
    fn to_screen_cases(
        anchor: DocPos,
        cursor: DocPos,
        area: Rect,
        scroll: u32,
        expected: Option<ScreenSelection>,
    ) {
        let sel = Selection {
            anchor,
            cursor,
            area,
            zone: SelectionZone::Messages,
        };
        assert_eq!(sel.to_screen(scroll), expected);
    }

    #[test_case(Rect::new(0,2,80,20), 10, 5, 25, 5, 0, 19, 5 ; "clamp_row_to_bottom")]
    #[test_case(Rect::new(5,0,40,20), 10,10, 10,50, 0, 10,44 ; "clamp_col_to_right")]
    #[test_case(Rect::new(5,0,40,20), 10,10, 10, 2, 0, 10, 5 ; "clamp_col_to_left")]
    #[allow(clippy::too_many_arguments)]
    fn update_clamps(
        area: Rect,
        start_row: u16,
        start_col: u16,
        upd_row: u16,
        upd_col: u16,
        scroll: u32,
        expected_row: u32,
        expected_col: u16,
    ) {
        let mut sel = Selection::start(start_row, start_col, area, SelectionZone::Messages, 0);
        sel.update(upd_row, upd_col, scroll);
        assert_eq!(sel.cursor.row, expected_row);
        assert_eq!(sel.cursor.col, expected_col);
    }

    fn code_bar_buffer() -> (Buffer, Rect) {
        let area = Rect::new(0, 0, 20, 2);
        let mut buf = Buffer::empty(area);
        let code_bar_style = theme::current().code_gutter;
        buf.set_string(0, 0, CODE_BAR, code_bar_style);
        buf.set_string(2, 0, "fn main() {}        ", Style::default());
        buf.set_string(0, 1, CODE_BAR, code_bar_style);
        buf.set_string(2, 1, "let x = 1;          ", Style::default());
        (buf, area)
    }

    #[test]
    fn strips_code_bar_prefix_from_partial_selection() {
        let (buf, area) = code_bar_buffer();
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 1, 18), &[region]);
        assert_eq!(text, "fn main() {}\nlet x = 1;");
    }

    #[test]
    fn does_not_strip_table_border_prefix() {
        let area = Rect::new(0, 0, 20, 1);
        let mut buf = Buffer::empty(area);
        let table_style = theme::current().table_border;
        buf.set_string(0, 0, "│", table_style);
        buf.set_string(2, 0, "cell content        ", Style::default());
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 0, 18), &[region]);
        assert_eq!(text, "│ cell content");
    }

    #[test]
    fn no_strip_when_selection_starts_mid_line() {
        let (buf, area) = code_bar_buffer();
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 5, 0, 13), &[region]);
        assert_eq!(text, "main() {}");
    }

    #[test]
    fn strips_code_bar_wrap_prefix() {
        let area = Rect::new(0, 0, 12, 1);
        let mut buf = Buffer::empty(area);
        let code_bar_style = theme::current().code_gutter;
        buf.set_string(0, 0, "│", code_bar_style);
        buf.set_string(1, 0, "continued  ", Style::default());
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 0, 10), &[region]);
        assert_eq!(text, "continued");
    }

    #[test_case(&[1, 1, 1], &[0, 1, 2]    ; "no_wrapping")]
    #[test_case(&[1, 3, 1], &[0, 1, 4]    ; "middle_line_wraps")]
    #[test_case(&[3, 3],    &[0, 3]        ; "all_lines_wrap")]
    fn line_breaks_from_heights(heights: &[u32], expected_starts: &[u32]) {
        let lb = LineBreaks::from_heights(heights.iter().copied());
        for row in 0..heights.iter().sum::<u32>().max(1) {
            let should_be_start = expected_starts.contains(&row);
            assert_eq!(
                lb.is_line_start(row),
                should_be_start,
                "row {row}: expected is_line_start={should_be_start}"
            );
        }
    }

    #[test]
    fn line_breaks_beyond_64_rows() {
        let lb = LineBreaks::from_heights([65, 1].iter().copied());
        assert!(lb.is_line_start(0));
        assert!(!lb.is_line_start(64));
        assert!(lb.is_line_start(65));
    }

    #[test]
    fn zone_at_overlay_wins_over_messages() {
        let msg_area = Rect::new(0, 0, 80, 20);
        let overlay_area = Rect::new(10, 5, 60, 10);
        let mut zones = ZoneRegistry::new();
        zones.push(SelectableZone {
            area: msg_area,
            zone: SelectionZone::Messages,
        });
        zones.push(SelectableZone {
            area: overlay_area,
            zone: SelectionZone::Overlay,
        });

        assert_eq!(zones.zone_at(7, 20).unwrap().zone, SelectionZone::Overlay);
        assert_eq!(zones.zone_at(2, 20).unwrap().zone, SelectionZone::Messages);
        assert_eq!(zones.zone_at(7, 5).unwrap().zone, SelectionZone::Messages);
    }

    #[test_case(doc(0, 0), doc(2, 9), 0, 2, 0, 9, true  ; "exact_match")]
    #[test_case(doc(0, 0), doc(5, 9), 1, 3, 0, 9, true  ; "selection_exceeds_rect")]
    #[test_case(doc(0, 0), doc(2, 8), 0, 2, 0, 9, false ; "end_col_one_short")]
    #[test_case(doc(0, 1), doc(2, 9), 0, 2, 0, 9, false ; "start_col_one_past")]
    #[test_case(doc(1, 0), doc(2, 9), 0, 2, 0, 9, false ; "start_row_one_past")]
    #[test_case(doc(0, 0), doc(1, 9), 0, 2, 0, 9, false ; "end_row_one_short")]
    #[test_case(doc(5, 3), doc(5, 3), 5, 5, 3, 3, true  ; "single_cell")]
    fn range_covers_cases(
        sel_start: DocPos,
        sel_end: DocPos,
        rt: u32,
        rb: u32,
        rl: u16,
        rr: u16,
        expected: bool,
    ) {
        assert_eq!(range_covers(sel_start, sel_end, rt, rb, rl, rr), expected);
    }

    #[test]
    fn char_wrap_continuation_no_space_from_heights() {
        let area = Rect::new(0, 0, 20, 2);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "hello               ", Style::default());
        buf.set_string(0, 1, "world               ", Style::default());
        let breaks = LineBreaks::from_heights([2].iter().copied());
        let region = ContentRegion {
            area,
            line_breaks: breaks,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 1, 19), &[region]);
        assert_eq!(text, "helloworld");
    }

    #[test]
    fn code_wrap_continuation_no_space() {
        let area = Rect::new(0, 0, 20, 2);
        let mut buf = Buffer::empty(area);
        let code_style = theme::current().code_gutter;
        buf.set_string(0, 0, CODE_BAR, code_style);
        buf.set_string(2, 0, "long_variable_na", Style::default());
        buf.set_string(0, 1, CODE_BAR_WRAP, code_style);
        buf.set_string(1, 1, "me_here         ", Style::default());
        let breaks = LineBreaks::from_heights([2].iter().copied());
        let region = ContentRegion {
            area,
            line_breaks: breaks,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 1, 19), &[region]);
        assert_eq!(text, "long_variable_name_here");
    }

    #[test]
    fn continued_code_keeps_the_blank_after_its_bar() {
        let area = Rect::new(0, 0, 12, 2);
        let mut buf = Buffer::empty(area);
        let code_style = theme::current().code_gutter;
        buf.set_string(0, 0, CODE_BAR, code_style);
        buf.set_string(2, 0, "let x =", Style::default());
        buf.set_string(0, 1, CODE_BAR_WRAP, code_style);
        buf.set_string(1, 1, " 1;", Style::default());
        let region = ContentRegion {
            area,
            line_breaks: LineBreaks::from_heights([2].into_iter()),
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 1, 11), &[region]);
        assert_eq!(text, "let x = 1;");
    }

    #[test]
    fn selection_start_col_clamped() {
        let area = Rect::new(10, 5, 40, 20);
        let right = Selection::start(8, 200, area, SelectionZone::Messages, 0);
        assert_eq!(right.normalized().0.col, 49, "clamped to area right edge");
        let left = Selection::start(8, 0, area, SelectionZone::Messages, 0);
        assert_eq!(left.normalized().0.col, 10, "clamped to area left edge");
    }

    #[test]
    fn covers_rect_empty_area() {
        let sel = ss(0, 0, 10, 10);
        assert!(!sel.covers_rect(Rect::new(0, 0, 0, 5)));
        assert!(!sel.covers_rect(Rect::new(0, 0, 5, 0)));
        assert!(!sel.covers_rect(Rect::ZERO));
    }

    #[test]
    fn line_breaks_bitmap_zero_height_ignored() {
        let lb = LineBreaks::from_heights([1, 0, 0, 1].iter().copied());
        assert!(lb.is_line_start(0));
        assert!(lb.is_line_start(1));
        assert!(!lb.is_line_start(2));
    }

    #[test]
    fn line_breaks_query_beyond_stored_bits() {
        let lb = LineBreaks::from_heights([1].iter().copied());
        assert!(!lb.is_line_start(100));
        assert!(!lb.needs_space(200));
    }

    #[test]
    fn extract_trailing_blank_lines_collapsed() {
        let area = Rect::new(0, 0, 10, 4);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "Line A    ", Style::default());
        buf.set_string(0, 1, "          ", Style::default());
        buf.set_string(0, 2, "          ", Style::default());
        buf.set_string(0, 3, "Line D    ", Style::default());
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 3, 9), &[region]);
        assert_eq!(
            text, "Line A\n\n\nLine D",
            "two blank rows produce two pending newlines"
        );
    }

    #[test]
    fn extract_single_cell_selection() {
        let (buf, area) = test_buffer();
        let region = ContentRegion {
            area,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, 0, 0), &[region]);
        assert_eq!(text, "H");
    }

    #[test_case(ss(5, 10, 5, 20), 5, (10, 20) ; "single_row")]
    #[test_case(ss(3, 10, 7, 50), 5, (0, 79)   ; "mid_row_full_width")]
    fn col_range_cases(sel: ScreenSelection, row: u16, expected: (u16, u16)) {
        assert_eq!(col_range(&sel, 0, 79, row), expected);
    }

    #[test]
    fn zone_at_returns_none_when_outside() {
        let mut zones = ZoneRegistry::new();
        assert!(zones.zone_at(10, 10).is_none(), "no zones registered");
        zones.push(SelectableZone {
            area: Rect::new(0, 0, 80, 20),
            zone: SelectionZone::Messages,
        });
        assert!(zones.zone_at(25, 10).is_none(), "outside all zones");
    }

    fn wrap_extract(input: &str, width: u16) -> String {
        use ratatui::widgets::{Paragraph, Widget, Wrap};
        let lines = vec![Line::from(input)];
        let p = Paragraph::new(lines.clone()).wrap(Wrap { trim: false });
        let height = p.line_count(width) as u16;
        let area = Rect::new(0, 0, width, height);
        let mut buf = Buffer::empty(area);
        Paragraph::new(lines.clone())
            .wrap(Wrap { trim: false })
            .render(area, &mut buf);
        let breaks = LineBreaks::from_lines(&lines, width);
        let region = ContentRegion {
            area,
            line_breaks: breaks,
            ..Default::default()
        };
        extract_selected_text(&buf, &ss(0, 0, height - 1, width - 1), &[region])
    }

    #[test_case("hello world", 5, "hello world" ; "word_wrap_at_exact_boundary")]
    #[test_case("helloworld",  5, "helloworld"  ; "char_wrap_mid_word")]
    #[test_case("hello world", 6, "hello world" ; "word_wrap_space_not_at_boundary")]
    #[test_case("aa bb cc",    3, "aa bb cc"    ; "multi_word_three_rows")]
    #[test_case("abc ",        4, "abc"         ; "trailing_space_not_duplicated")]
    #[test_case("ab",          1, "ab"          ; "single_col_width")]
    #[test_case("abcdefgh ij", 5, "abcdefgh ij" ; "long_word_then_short")]
    #[test_case("abcde fghij", 5, "abcde fghij" ; "word_fills_row_exactly")]
    #[test_case("ab cd ef",    3, "ab cd ef"    ; "three_short_words")]
    #[test_case("a    b",      4, "a b"         ; "many_spaces_between_words")]
    #[test_case("你好世界",    4, "你好世界"   ; "cjk_wraps_no_extra_spaces")]
    #[test_case("你好world",  10, "你好world"  ; "cjk_mixed_ascii")]
    #[test_case("a你b好",     10, "a你b好"     ; "mixed_single_double_width")]
    fn wrap_copy(input: &str, width: u16, expected: &str) {
        assert_eq!(wrap_extract(input, width), expected);
    }

    #[test_case("" => vec![0, 2] ; "continuation_fits_one_row")]
    #[test_case("abcdefghij" => vec![0, 3] ; "continuation_wraps_again")]
    fn from_lines_skips_every_row_a_code_continuation_takes(tail: &str) -> Vec<u32> {
        const WIDTH: u16 = 6;
        let lines = vec![
            Line::from("first"),
            Line::from(vec![
                ratatui::text::Span::raw(CODE_BAR_WRAP),
                ratatui::text::Span::raw(tail),
            ]),
            Line::from("second"),
        ];
        let lb = LineBreaks::from_lines(&lines, WIDTH);
        (0..wrap::total_rows(&lines, WIDTH))
            .filter(|&row| lb.is_line_start(row))
            .collect()
    }

    #[test]
    fn from_lines_no_wrap_marks_each_line_as_start() {
        let lines = vec![Line::from("abc"), Line::from("def"), Line::from("ghi")];
        let lb = LineBreaks::from_lines(&lines, 80);
        assert!(lb.is_line_start(0));
        assert!(lb.is_line_start(1));
        assert!(lb.is_line_start(2));
        assert!(!lb.needs_space(0));
        assert!(!lb.needs_space(1));
        assert!(!lb.needs_space(2));
    }

    #[test]
    fn from_lines_word_wrap_marks_continuation_rows() {
        let lines = vec![Line::from("hello world")];
        let lb = LineBreaks::from_lines(&lines, 6);
        assert!(lb.is_line_start(0));
        assert!(!lb.is_line_start(1), "continuation row is not a line start");
        assert!(lb.needs_space(1), "word-boundary continuation needs space");
    }

    #[test]
    fn from_lines_across_64_row_boundary() {
        let lines: Vec<Line<'_>> = (0..70).map(|_| Line::from("x")).collect();
        let lb = LineBreaks::from_lines(&lines, 80);
        assert!(lb.is_line_start(0));
        assert!(lb.is_line_start(63));
        assert!(lb.is_line_start(64));
        assert!(lb.is_line_start(69));
    }

    #[test]
    fn word_wrap_across_64_row_boundary_needs_space() {
        let long = (0..66).map(|_| "xx").collect::<Vec<_>>().join(" ");
        let lines = vec![Line::from(long.as_str())];
        let lb = LineBreaks::from_lines(&lines, 3);
        assert!(lb.is_line_start(0));
        assert!(!lb.is_line_start(1));
        assert!(lb.needs_space(1), "first continuation needs space");
        assert!(lb.needs_space(65), "continuation past row 64 needs space");
    }

    #[test_case(Rect::new(0, 0, 0, 5), Rect::new(0, 0, 1, 5), ss(0, 0, 4, 0), 0, 5 ; "zero_width")]
    #[test_case(Rect::new(0, 0, 10, 0), Rect::new(0, 0, 10, 1), ss(0, 0, 0, 9), 0, 1 ; "zero_height")]
    #[test_case(Rect::new(0, 0, 40, 5), Rect::new(0, 0, 8, 5), ss(0, 20, 4, 30), 0, 5 ; "area_wider_than_buffer")]
    #[test_case(Rect::new(0, 0, 40, 9), Rect::new(0, 0, 8, 2), ss(0, 39, 8, 39), 0, 9 ; "area_taller_than_buffer")]
    fn append_rows_degenerate_area_no_panic(
        area: Rect,
        buf_area: Rect,
        sel: ScreenSelection,
        from: u16,
        to: u16,
    ) {
        let buf = Buffer::empty(buf_area);
        let mut out = String::new();
        append_rows(
            &buf,
            area,
            &sel,
            from..to,
            &mut out,
            &LineBreaks::EveryRow,
            &mut RowCarry::default(),
        );
        assert!(out.is_empty());
    }

    #[test]
    fn from_lines_mixed_wrapping_and_non_wrapping() {
        let lines = vec![
            Line::from("hello world"),
            Line::from("ok"),
            Line::from("foo bar baz"),
        ];
        let lb = LineBreaks::from_lines(&lines, 6);
        // row layout: "hello world" wraps to rows 0-1, "ok" is row 2,
        // "foo bar baz" wraps to rows 3-5
        assert!(lb.is_line_start(0));
        assert!(!lb.is_line_start(1));
        assert!(lb.needs_space(1));
        assert!(lb.is_line_start(2));
        assert!(lb.is_line_start(3));
        assert!(!lb.is_line_start(4));
        assert!(lb.needs_space(4));
        assert!(!lb.is_line_start(5));
        assert!(lb.needs_space(5));
    }

    #[test]
    fn wrap_extract_two_lines_first_wraps_second_doesnt() {
        use ratatui::widgets::{Paragraph, Widget, Wrap};
        let lines = vec![Line::from("hello world"), Line::from("ok")];
        let p = Paragraph::new(lines.clone()).wrap(Wrap { trim: false });
        let height = p.line_count(6) as u16;
        let area = Rect::new(0, 0, 6, height);
        let mut buf = Buffer::empty(area);
        Paragraph::new(lines.clone())
            .wrap(Wrap { trim: false })
            .render(area, &mut buf);
        let breaks = LineBreaks::from_lines(&lines, 6);
        let region = ContentRegion {
            area,
            line_breaks: breaks,
            ..Default::default()
        };
        let text = extract_selected_text(&buf, &ss(0, 0, height - 1, 5), &[region]);
        assert_eq!(text, "hello world\nok");
    }

    #[test]
    fn append_rows_partial_from_wide_continuation() {
        use ratatui::widgets::{Paragraph, Widget, Wrap};
        let lines = vec![Line::from("你好")];
        let area = Rect::new(0, 0, 4, 1);
        let mut buf = Buffer::empty(area);
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .render(area, &mut buf);
        let mut out = String::new();
        // selection starts on the continuation cell of 你 (col 1)
        append_rows(
            &buf,
            area,
            &ss(0, 1, 0, 3),
            0..1,
            &mut out,
            &LineBreaks::EveryRow,
            &mut RowCarry::default(),
        );
        assert_eq!(out, "好");
    }
}
