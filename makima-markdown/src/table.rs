//! Boxed tables. Cells come as spans, so both markdown and a caller with
//! data of its own can draw one.

use crate::Emphasis;
use crate::render::{Line, LineKind, Span, StyleToken, spans_width, wrap_spans};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Align {
    #[default]
    Left,
    Right,
}

#[derive(Clone, Copy, Debug)]
pub struct Column {
    pub align: Align,
    /// The column wraps its cells to get narrower, but not below this.
    pub min_width: usize,
}

/// The lines of a cell, before they are wrapped.
pub type TableCell = Vec<Vec<Span>>;

#[derive(Clone, Debug)]
pub struct TableRow {
    pub cells: Vec<TableCell>,
    pub header: bool,
    /// Belongs to the row above, with no line between them.
    pub joined: bool,
}

/// Draws {rows} in at most {max_width} columns of a terminal, as wide as they
/// need without one. `None` when the columns do not get that narrow.
pub fn render_table(
    columns: &[Column],
    rows: &[TableRow],
    max_width: Option<usize>,
) -> Option<Vec<Line>> {
    let mut widths = natural_widths(columns.len(), rows);
    if let Some(max_width) = max_width {
        let available = max_width.checked_sub(border_width(columns.len()))?;
        constrain_widths(&mut widths, columns, available);
        if widths.iter().sum::<usize>() > available {
            return None;
        }
    }
    Some(draw(columns, &widths, rows))
}

/// What the borders and the blanks next to them take.
pub(crate) fn border_width(columns: usize) -> usize {
    columns * 3 + 1
}

pub(crate) fn natural_widths(columns: usize, rows: &[TableRow]) -> Vec<usize> {
    let mut widths = vec![0; columns];
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(&row.cells) {
            let lines = cell.iter().map(|line| spans_width(line));
            *width = lines.fold(*width, usize::max);
        }
    }
    widths
}

pub(crate) fn constrain_widths(widths: &mut [usize], columns: &[Column], available: usize) {
    let total: usize = widths.iter().sum();
    if total <= available {
        return;
    }
    let min_widths = || columns.iter().map(|column| column.min_width);
    for (width, min) in widths.iter_mut().zip(min_widths()) {
        *width = (*width * available / total).max(min).min(*width);
    }
    let mut excess = widths.iter().sum::<usize>().saturating_sub(available);
    while excess > 0 {
        let shrinkable = widths.iter().zip(min_widths());
        let Some(widest) = shrinkable
            .filter_map(|(width, min)| (*width > min).then_some(*width))
            .max()
        else {
            break;
        };
        for (width, min) in widths.iter_mut().zip(min_widths()) {
            if excess > 0 && *width == widest && *width > min {
                *width -= 1;
                excess -= 1;
            }
        }
    }
}

pub(crate) fn draw(columns: &[Column], widths: &[usize], rows: &[TableRow]) -> Vec<Line> {
    let border = |left: &str, mid: &str, right: &str| {
        let mut spans = vec![Span::new(left, StyleToken::TableBorder)];
        for (i, width) in widths.iter().enumerate() {
            if i > 0 {
                spans.push(Span::new(mid, StyleToken::TableBorder));
            }
            spans.push(Span::new("─".repeat(width + 2), StyleToken::TableBorder));
        }
        spans.push(Span::new(right, StyleToken::TableBorder));
        Line {
            kind: LineKind::TableBorder,
            spans,
        }
    };

    let mut lines = vec![border("╭", "┬", "╮")];
    for (i, row) in rows.iter().enumerate() {
        if i > 0 && !row.joined {
            lines.push(border("├", "┼", "┤"));
        }
        draw_row(columns, widths, row, &mut lines);
    }
    lines.push(border("╰", "┴", "╯"));
    lines
}

fn draw_row(columns: &[Column], widths: &[usize], row: &TableRow, lines: &mut Vec<Line>) {
    let wrapped: Vec<Vec<Vec<Span>>> = widths
        .iter()
        .enumerate()
        .map(|(c, width)| {
            let cell = row.cells.get(c).into_iter().flatten();
            cell.flat_map(|line| wrap_spans(line.clone(), *width))
                .collect()
        })
        .collect();
    let emphasis = if row.header {
        Emphasis::BOLD
    } else {
        Emphasis::default()
    };
    let blank = |len| Span::with_emphasis(" ".repeat(len), StyleToken::Text, emphasis);
    let height = wrapped.iter().map(Vec::len).max().unwrap_or(1);
    for i in 0..height {
        let mut spans = vec![Span::new("│ ", StyleToken::TableBorder)];
        for (c, (width, column)) in widths.iter().zip(columns).enumerate() {
            let content = wrapped[c].get(i).map(Vec::as_slice).unwrap_or_default();
            let pad = width.saturating_sub(spans_width(content));
            let (before, after) = match column.align {
                Align::Left => (0, pad),
                Align::Right => (pad, 0),
            };
            if before > 0 {
                spans.push(blank(before));
            }
            spans.extend(content.iter().cloned());
            spans.push(blank(after + 1));
            let border = if c + 1 < widths.len() { "│ " } else { "│" };
            spans.push(Span::new(border, StyleToken::TableBorder));
        }
        lines.push(Line {
            kind: LineKind::TableRow,
            spans,
        });
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const NAME_MIN: usize = 6;
    const NUMBER_MIN: usize = 5;
    const COLUMNS: [Column; 2] = [
        Column {
            align: Align::Left,
            min_width: NAME_MIN,
        },
        Column {
            align: Align::Right,
            min_width: NUMBER_MIN,
        },
    ];

    fn row(header: bool, cells: &[&[&str]]) -> TableRow {
        let line = |text: &&str| vec![Span::new(*text, StyleToken::Text)];
        TableRow {
            cells: cells
                .iter()
                .map(|cell| cell.iter().map(line).collect())
                .collect(),
            header,
            joined: false,
        }
    }

    fn rows() -> [TableRow; 3] {
        [
            row(true, &[&["Name"], &["Token count"]]),
            row(false, &[&["日本語 project", "second"], &["1,234"]]),
            row(false, &[&["x"], &["7"]]),
        ]
    }

    fn text(lines: &[Line]) -> Vec<String> {
        let line = |line: &Line| line.spans.iter().map(|span| span.text.as_str()).collect();
        lines.iter().map(line).collect()
    }

    #[test]
    fn numbers_are_flush_right_and_cells_keep_their_lines() {
        let lines = render_table(&COLUMNS, &rows(), None).unwrap();
        assert_eq!(
            text(&lines),
            [
                "╭────────────────┬─────────────╮",
                "│ Name           │ Token count │",
                "├────────────────┼─────────────┤",
                "│ 日本語 project │       1,234 │",
                "│ second         │             │",
                "├────────────────┼─────────────┤",
                "│ x              │           7 │",
                "╰────────────────┴─────────────╯",
            ]
        );
    }

    #[test]
    fn a_joined_row_has_no_line_above() {
        let mut rows = rows();
        rows[2].joined = true;
        let lines = text(&render_table(&COLUMNS, &rows, None).unwrap());
        assert_eq!(
            lines[4..],
            [
                "│ second         │             │",
                "│ x              │           7 │",
                "╰────────────────┴─────────────╯",
            ]
        );
    }

    #[test_case(18 ; "narrowest")]
    #[test_case(24 ; "narrow")]
    #[test_case(200 ; "wider_than_needed")]
    fn every_line_is_as_wide_as_the_others_and_fits(max_width: usize) {
        let lines = render_table(&COLUMNS, &rows(), Some(max_width)).unwrap();
        let width = lines[0].width();
        assert!(width <= max_width, "{width}");
        for line in &lines {
            assert_eq!(line.width(), width, "{:?}", text(&lines));
        }
        assert!(text(&lines).concat().contains("1,234"));
    }

    #[test_case(17 ; "one_too_narrow")]
    #[test_case(0 ; "no_room_for_borders")]
    fn columns_that_do_not_fit_are_not_drawn(max_width: usize) {
        assert_eq!(render_table(&COLUMNS, &rows(), Some(max_width)), None);
    }
}
