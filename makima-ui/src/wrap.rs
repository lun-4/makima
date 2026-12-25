//! Allocation-free line wrap measuring.
//!
//! Replays ratatui's `WordWrapper` (`ratatui-widgets/src/reflow.rs`) for the
//! `Wrap { trim: false }` case makima always uses, so row counts match what
//! `Paragraph` really draws without cloning a single line or span. With `trim`
//! pinned to false the machine shrinks to a few scalars plus the queue of
//! pending whitespace widths, the only scratch we keep.

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;

use ratatui::buffer::CellWidth;
use ratatui::style::Style;
use ratatui::text::Line;

/// Why a row ended: `Word` when the renderer swallowed whitespace at the
/// boundary, `Char` when the break cut through a word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Break {
    Word,
    Char,
}

/// Rows `lines` occupy at `width`. A zero width reports one row per line where
/// ratatui reports nothing, because that is what makima's layout expects.
///
/// Public so `benches/wrap.rs` can race it against `Paragraph::line_count`.
pub fn total_rows(lines: &[Line<'_>], width: u16) -> u32 {
    let mut measure = Measure::new(width);
    lines.iter().map(|line| measure.rows(line)).sum()
}

/// The part of `lines` that draws `height` rows from row `top` on, and how far
/// to scroll into it. ratatui scrolls by `u16`, so taller text has to be cut to
/// what is on screen before it is drawn.
pub(crate) fn window<'a, 'b>(
    lines: &'a [Line<'b>],
    width: u16,
    top: u32,
    height: u16,
) -> (&'a [Line<'b>], u16) {
    let mut measure = Measure::new(width);
    let mut scroll = top;
    let mut start = 0;
    while let Some(line) = lines.get(start) {
        let rows = measure.rows(line);
        if rows > scroll {
            break;
        }
        scroll -= rows;
        start += 1;
    }
    // Every line draws at least one row, so this many reach the last row even
    // when only the end of the first one shows.
    let end = lines.len().min(start + usize::from(height) + 1);
    (
        &lines[start..end],
        u16::try_from(scroll).unwrap_or(u16::MAX),
    )
}

/// Measures one line at a time, keeping the scan machine between them, so a
/// caller that walks a segment in pieces pays for measuring it once instead of
/// once per piece.
pub(crate) struct Measure {
    /// Absent at zero width, where every line counts as one row.
    scan: Option<Scan>,
}

impl Measure {
    pub(crate) fn new(width: u16) -> Self {
        Self {
            scan: (width > 0).then(|| Scan::new(u32::from(width))),
        }
    }

    pub(crate) fn rows(&mut self, line: &Line<'_>) -> u32 {
        self.scan
            .as_mut()
            .map_or(1, |scan| scan.run(line, &mut |_| {}))
    }
}

/// Calls `on_break` once per row boundary inside `line`, so exactly one less
/// than the rows the line draws as.
///
/// The scan reports one break too many when a row ends on whitespace the
/// renderer swallows: that break closes the line instead of opening a row, so a
/// caller walking rows would run ahead of what is drawn. Only the last break can
/// be spurious and the row count is what gives it away, so every break waits
/// here until the next one vouches for it. This stays out of [`Scan::run`]
/// because [`total_rows`] runs on every resize and pays nothing for it.
pub(crate) fn breaks(line: &Line<'_>, width: u16, mut on_break: impl FnMut(Break)) {
    if width == 0 {
        return;
    }
    let mut pending = None;
    let mut seen = 0;
    let rows = Scan::new(u32::from(width)).run(line, &mut |kind| {
        seen += 1;
        if let Some(prev) = pending.replace(kind) {
            on_break(prev);
        }
    });
    if let Some(kind) = pending
        && seen < rows
    {
        on_break(kind);
    }
}

pub(crate) fn index_at(line: &Line<'_>, width: u16, row: u32, col: u16) -> usize {
    grapheme_at(line, width, row, col).start
}

/// The bytes of `line` that are drawn in one cell. Past the end of a row, an empty range
/// after its last grapheme.
pub(crate) fn grapheme_at(line: &Line<'_>, width: u16, row: u32, col: u16) -> Range<usize> {
    if width == 0 {
        return 0..0;
    }
    let max = u32::from(width);
    let mut pending_line: Vec<IndexedGrapheme> = Vec::new();
    let mut word: Vec<IndexedGrapheme> = Vec::new();
    let mut whitespace: VecDeque<IndexedGrapheme> = VecDeque::new();
    let mut line_width = 0;
    let mut word_width = 0;
    let mut whitespace_width = 0;
    let mut prev_was_word = false;
    let mut current_row = 0;
    let mut offset = 0;
    let mut last_end = 0;

    for span in &line.spans {
        for grapheme in span.styled_graphemes(Style::default()) {
            let symbol_width = u32::from(grapheme.symbol.cell_width());
            if symbol_width > max {
                continue;
            }
            let is_whitespace = grapheme.is_whitespace();
            let index = offset + grapheme.symbol.as_ptr() as usize - span.content.as_ptr() as usize;
            let indexed = IndexedGrapheme {
                index,
                end: index + grapheme.symbol.len(),
                width: symbol_width,
            };
            if (prev_was_word && is_whitespace)
                || (pending_line.is_empty() && word_width + whitespace_width + symbol_width > max)
            {
                pending_line.extend(whitespace.drain(..));
                pending_line.append(&mut word);
                line_width += whitespace_width + word_width;
                whitespace_width = 0;
                word_width = 0;
            }
            if line_width >= max
                || (symbol_width > 0 && line_width + whitespace_width + word_width >= max)
            {
                if current_row == row {
                    return row_grapheme(&pending_line, col, last_end);
                }
                if let Some(last) = pending_line.last() {
                    last_end = last.end;
                }
                pending_line.clear();
                current_row += 1;
                let mut remaining = max.saturating_sub(line_width);
                line_width = 0;
                while let Some(front) = whitespace.front() {
                    if front.width > remaining {
                        break;
                    }
                    remaining -= front.width;
                    whitespace_width -= front.width;
                    whitespace.pop_front();
                }
                if is_whitespace && whitespace.is_empty() {
                    continue;
                }
            }
            if is_whitespace {
                whitespace_width += symbol_width;
                whitespace.push_back(indexed);
            } else {
                word_width += symbol_width;
                word.push(indexed);
            }
            prev_was_word = !is_whitespace;
        }
        offset += span.content.len();
    }
    pending_line.extend(whitespace);
    pending_line.extend(word);
    if current_row == row {
        row_grapheme(&pending_line, col, last_end)
    } else {
        let end = pending_line.last().map_or(last_end, |last| last.end);
        end..end
    }
}

struct IndexedGrapheme {
    index: usize,
    end: usize,
    width: u32,
}

fn row_grapheme(graphemes: &[IndexedGrapheme], col: u16, fallback: usize) -> Range<usize> {
    let mut x = 0;
    for grapheme in graphemes {
        x += grapheme.width;
        if u32::from(col) < x {
            return grapheme.index..grapheme.end;
        }
    }
    let end = graphemes.last().map_or(fallback, |last| last.end);
    end..end
}

/// The whitespace widths ratatui parks in a `VecDeque`, plus the scalars its
/// `process_input` keeps on the stack. The `_empty` flags stand in for
/// `Vec::is_empty` on ratatui's grapheme buffers, which is not the same as a
/// zero width: a zero width grapheme fills no cell yet still fills a buffer.
struct Scan {
    whitespace: Vec<u32>,
    whitespace_width: u32,
    word_width: u32,
    word_empty: bool,
    line_width: u32,
    line_empty: bool,
    prev_was_word: bool,
    max: u32,
}

impl Scan {
    fn new(max: u32) -> Self {
        Self {
            whitespace: Vec::new(),
            whitespace_width: 0,
            word_width: 0,
            word_empty: true,
            line_width: 0,
            line_empty: true,
            prev_was_word: false,
            max,
        }
    }

    /// Fresh machine for the next line, reusing the whitespace allocation.
    fn reset(&mut self) {
        let mut scratch = mem::take(&mut self.whitespace);
        scratch.clear();
        *self = Self {
            whitespace: scratch,
            ..Self::new(self.max)
        };
    }

    fn run(&mut self, line: &Line<'_>, on_break: &mut impl FnMut(Break)) -> u32 {
        self.reset();

        let mut rows = 0;
        let mut broke = |kind| {
            rows += 1;
            on_break(kind);
        };

        for span in &line.spans {
            let content = span.content.as_ref();
            // Grapheme segmentation is 80x a byte walk and buys nothing here:
            // every non control ASCII byte is one grapheme of width 1, and space
            // is the only ASCII whitespace left after the control filter. `\r\n`
            // is a single cluster, but it gets dropped either way.
            if content.is_ascii() {
                for &byte in content.as_bytes() {
                    if !byte.is_ascii_control() {
                        self.step(1, byte == b' ', &mut broke);
                    }
                }
            } else {
                for grapheme in span.styled_graphemes(Style::default()) {
                    let width = u32::from(grapheme.symbol.cell_width());
                    self.step(width, grapheme.is_whitespace(), &mut broke);
                }
            }
        }

        if !self.line_empty || !self.whitespace.is_empty() || !self.word_empty {
            rows += 1;
        }
        rows.max(1)
    }

    fn step(&mut self, symbol_width: u32, is_whitespace: bool, on_break: &mut impl FnMut(Break)) {
        if symbol_width > self.max {
            return;
        }

        let word_found = self.prev_was_word && is_whitespace;
        let untrimmed_overflow =
            self.line_empty && self.word_width + self.whitespace_width + symbol_width > self.max;
        if word_found || untrimmed_overflow {
            self.flush_segment();
        }

        let line_full = self.line_width >= self.max;
        let word_overflow = symbol_width > 0
            && self.line_width + self.whitespace_width + self.word_width >= self.max;
        if line_full || word_overflow {
            let mut remaining = self.max.saturating_sub(self.line_width);
            self.line_width = 0;
            self.line_empty = true;

            // Indexed on purpose: iterating `&self.whitespace` while writing
            // `self.whitespace_width` costs the whole scan 30%, because the
            // live borrow stops the other fields from staying in registers.
            let mut dropped = 0;
            while let Some(&width) = self.whitespace.get(dropped) {
                if width > remaining {
                    break;
                }
                self.whitespace_width -= width;
                remaining -= width;
                dropped += 1;
            }
            self.whitespace.drain(..dropped);

            // A row ending on whitespace swallows it, and swallows the grapheme
            // that forced the break too when that one is whitespace as well.
            if is_whitespace && self.whitespace.is_empty() {
                on_break(Break::Word);
                return;
            }
            on_break(if dropped > 0 {
                Break::Word
            } else {
                Break::Char
            });
        }

        if is_whitespace {
            self.whitespace_width += symbol_width;
            self.whitespace.push(symbol_width);
        } else {
            self.word_width += symbol_width;
            self.word_empty = false;
        }
        self.prev_was_word = !is_whitespace;
    }

    fn flush_segment(&mut self) {
        self.line_width += self.whitespace_width + self.word_width;
        self.line_empty &= self.whitespace.is_empty() && self.word_empty;
        self.whitespace.clear();
        self.whitespace_width = 0;
        self.word_width = 0;
        self.word_empty = true;
    }
}

#[cfg(test)]
mod tests {
    use super::{Break, breaks, index_at, total_rows, window};
    use ratatui::buffer::{Buffer, CellWidth};
    use ratatui::layout::{Position, Rect};
    use ratatui::style::{Color, Style};
    use ratatui::text::{Line, Span};
    use ratatui::widgets::{Paragraph, Widget, Wrap};
    use std::slice;
    use test_case::test_case;

    const CORPUS: &[&str] = &[
        "",
        " ",
        "   ",
        "a",
        "🎉",
        "你",
        "hello world",
        "the quick brown fox jumps over the lazy dog",
        "supercalifragilisticexpialidociousandthensome",
        "   leading whitespace",
        "trailing whitespace   ",
        "many     spaces     between     words",
        "\ttabbed\tcolumns\there",
        "你好世界，这是一段中文文本",
        "a你b好c世d界",
        "emoji 🎉 party 👨‍👩‍👧‍👦 family",
        "nbsp\u{00a0}joined\u{00a0}words",
        "zwsp\u{200b}split\u{200b}here",
        "ideographic\u{3000}space\u{3000}wide",
        "mixed 漢字 and ascii words together",
        "xx xx xx xx xx xx xx xx",
        "control\u{7}chars\u{7f}stripped",
        "carriage\r\nreturn cluster",
    ];

    fn ratatui_rows(lines: &[Line<'_>], width: u16) -> u32 {
        Paragraph::new(lines.to_vec())
            .wrap(Wrap { trim: false })
            .line_count(width) as u32
    }

    fn corpus_lines() -> Vec<Line<'static>> {
        let mut lines: Vec<Line<'static>> = CORPUS.iter().copied().map(Line::from).collect();
        lines.push(Line::from(vec![
            Span::raw("super"),
            Span::raw("cali"),
            Span::raw("fragilistic "),
            Span::raw("expi"),
            Span::raw("alidocious and "),
            Span::raw("more"),
        ]));
        lines
    }

    /// Line by line pins the state machine, the whole corpus in one call pins
    /// that nothing leaks from a line into the next, and every break has to open
    /// a row, else [`crate::selection`] marks the wrong ones.
    #[test]
    fn matches_ratatui_wrapping() {
        let lines = corpus_lines();
        for width in (1..=40).chain([80, 200]) {
            for line in &lines {
                let rows = total_rows(slice::from_ref(line), width);
                assert_eq!(
                    rows,
                    ratatui_rows(slice::from_ref(line), width),
                    "line {line:?} at width {width}"
                );
                assert_eq!(
                    kinds(line, width).len() + 1,
                    rows as usize,
                    "breaks of {line:?} at width {width}"
                );
            }
            assert_eq!(
                total_rows(&lines, width),
                ratatui_rows(&lines, width),
                "corpus at width {width}"
            );
        }
    }

    fn drawn(lines: &[Line<'_>], scroll: u16, area: Rect) -> Buffer {
        let mut buffer = Buffer::empty(Rect::new(0, 0, area.width * 2, area.height));
        Paragraph::new(lines.to_vec())
            .wrap(Wrap { trim: false })
            .scroll((scroll, 0))
            .render(area, &mut buffer);
        buffer
    }

    #[test]
    fn window_draws_what_scrolling_all_the_lines_draws() {
        let lines = corpus_lines();
        for width in [3, 10, 40] {
            for height in [1, 7] {
                let area = Rect::new(0, 0, width, height);
                for top in 0..=total_rows(&lines, width) as u16 {
                    let (visible, scroll) = window(&lines, width, top.into(), height);
                    assert_eq!(
                        drawn(visible, scroll, area),
                        drawn(&lines, top, area),
                        "width {width}, height {height}, top {top}"
                    );
                }
            }
        }
    }

    #[test]
    fn window_reaches_rows_past_u16() {
        let last = usize::from(u16::MAX) + 10;
        let lines: Vec<Line<'_>> = (0..=last).map(|i| Line::from(i.to_string())).collect();
        let (visible, scroll) = window(&lines, 80, last as u32, 5);
        assert_eq!((visible, scroll), (&lines[last..], 0));
    }

    /// Canaries for a ratatui change the differential test would happily follow,
    /// plus the zero width case where we differ on purpose.
    #[test_case(&["hello", "world"],  0, 2 ; "zero_width_returns_line_count")]
    #[test_case(&["", "a", ""],      40, 3 ; "empty_lines_count_as_one")]
    #[test_case(&[&"a".repeat(80)],  80, 1 ; "exactly_width_no_wrap")]
    #[test_case(&[&"a".repeat(81)],  80, 2 ; "one_over_width_wraps")]
    fn total_rows_cases(input: &[&str], width: u16, expected: u32) {
        let lines: Vec<Line<'_>> = input.iter().copied().map(Line::from).collect();
        assert_eq!(total_rows(&lines, width), expected);
    }

    #[test_case("hello world",    5, &[Break::Word] ; "space_swallowed_at_boundary")]
    #[test_case("helloworld",     5, &[Break::Char] ; "cut_through_word")]
    #[test_case("a    b",         4, &[Break::Word] ; "run_of_spaces_dropped")]
    #[test_case("   ",            2, &[]            ; "swallowed_trailing_space_opens_no_row")]
    #[test_case("ab\tcd",         3, &[Break::Char] ; "tab_is_stripped_as_control")]
    #[test_case("漢 字字",         3, &[Break::Word] ; "cjk_with_space_word_wrap")]
    #[test_case("漢字漢字",        3, &[Break::Char, Break::Char] ; "cjk_double_width_overflows")]
    #[test_case("hi worldaaaaaa", 5, &[Break::Word, Break::Char, Break::Char] ; "word_then_char")]
    fn break_kinds(input: &str, width: u16, expected: &[Break]) {
        assert_eq!(kinds(&Line::from(input), width), expected);
    }

    #[test]
    fn breaks_see_through_span_boundaries() {
        let line = Line::from(vec![Span::raw("hello "), Span::raw("world")]);
        assert_eq!(kinds(&line, 6), [Break::Word]);
    }

    #[test]
    fn indices_match_rendered_graphemes() {
        for text in CORPUS.iter().copied().chain([
            "e\u{301}cole 👩‍💻 a\u{301}b",
            "\u{301}a \u{200b} b",
            "     a     b     ",
            "a\u{3000}\u{3000}b",
        ]) {
            let source = Span::raw(text);
            let mut starts = Vec::new();
            let mut ends = Vec::new();
            let spans = source
                .styled_graphemes(Style::default())
                .enumerate()
                .map(|(id, grapheme)| {
                    let start = grapheme.symbol.as_ptr() as usize - text.as_ptr() as usize;
                    starts.push(start);
                    ends.push(start + grapheme.symbol.len());
                    Span::styled(grapheme.symbol, Style::new().fg(Color::Indexed(id as u8)))
                })
                .collect::<Vec<_>>();
            let line = Line::from(spans);
            for width in 1..=40 {
                let height = Paragraph::new(line.clone())
                    .wrap(Wrap { trim: false })
                    .line_count(width) as u16;
                let area = Rect::new(0, 0, width, height);
                let mut rendered = Buffer::empty(Rect::new(0, 0, width * 2, height));
                Paragraph::new(line.clone())
                    .wrap(Wrap { trim: false })
                    .render(area, &mut rendered);
                let mut last_end = 0;
                for row in 0..height {
                    let mut col = 0;
                    while col < width {
                        let cell = &rendered[Position::new(col, row)];
                        let Color::Indexed(id) = cell.fg else {
                            break;
                        };
                        let start = starts[usize::from(id)];
                        last_end = ends[usize::from(id)];
                        let grapheme_width = cell.symbol().cell_width();
                        for inside in col..col + grapheme_width {
                            let expected = text[..start]
                                .chars()
                                .filter(|ch| !ch.is_control())
                                .collect::<String>()
                                .len();
                            assert_eq!(
                                index_at(&line, width, row.into(), inside),
                                expected,
                                "{text:?}, width {width}, row {row}, col {inside}"
                            );
                        }
                        col += grapheme_width;
                    }
                    if col < width {
                        let expected = text[..last_end]
                            .chars()
                            .filter(|ch| !ch.is_control())
                            .collect::<String>()
                            .len();
                        assert_eq!(
                            index_at(&line, width, row.into(), width),
                            expected,
                            "row end of {text:?}, width {width}, row {row}"
                        );
                    }
                }
            }
        }
    }

    fn kinds(line: &Line<'_>, width: u16) -> Vec<Break> {
        let mut kinds = Vec::new();
        breaks(line, width, |kind| kinds.push(kind));
        kinds
    }
}
