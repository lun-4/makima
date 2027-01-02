//! The one size rule of centered windows. The windows the TUI draws itself and
//! the ones a plugin opens with `kind` both ask here.

use serde::Deserialize;

use crate::api::util::command::Dimension;

const WIDTH: Dimension = Dimension::Percent(65);
const MAX_HEIGHT: Dimension = Dimension::Percent(70);
const LIST_MIN_HEIGHT: Dimension = Dimension::Percent(40);
/// One row of content inside a border.
const SMALLEST_HEIGHT: u16 = 3;

/// What a centered window is, which decides its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowKind {
    /// Rows to browse or pick from. It has a least height and never shrinks
    /// while it is open, so typing a filter does not move it.
    List,
    /// Anything else. It always fits its content.
    Dialog,
}

/// The size of one open window. A list remembers its tallest content here, so
/// every opening needs a new one.
#[derive(Debug, Clone)]
pub struct WindowSize {
    kind: WindowKind,
    tallest: u16,
}

impl WindowSize {
    pub fn new(kind: WindowKind) -> Self {
        Self { kind, tallest: 0 }
    }

    /// Columns the window takes on a terminal {cols} wide, border included.
    pub fn width(cols: u16) -> u16 {
        WIDTH.resolve(cols)
    }

    /// The most rows a window takes on a terminal {rows} tall, border
    /// included.
    pub fn tallest(rows: u16) -> u16 {
        MAX_HEIGHT.resolve(rows).max(SMALLEST_HEIGHT).min(rows)
    }

    /// Width and height on a terminal of {cols} by {rows}, for content that
    /// needs {height} rows. The border counts in all of them.
    pub fn fit(&mut self, cols: u16, rows: u16, height: u16) -> (u16, u16) {
        let wanted = match self.kind {
            WindowKind::List => {
                self.tallest = self.tallest.max(height);
                self.tallest.max(LIST_MIN_HEIGHT.resolve(rows))
            }
            WindowKind::Dialog => height,
        };
        let height = wanted
            .min(MAX_HEIGHT.resolve(rows))
            .max(SMALLEST_HEIGHT)
            .min(rows);
        (Self::width(cols), height)
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::{WindowKind, WindowSize};

    const COLS: u16 = 140;
    const ROWS: u16 = 50;

    #[test_case(WindowKind::List, 140, 50, 4 => (91, 20) ; "short_list_gets_the_least_height")]
    #[test_case(WindowKind::List, 140, 50, 20 => (91, 20) ; "list_at_the_least_height")]
    #[test_case(WindowKind::List, 140, 50, 27 => (91, 27) ; "list_between_the_limits")]
    #[test_case(WindowKind::List, 140, 50, 35 => (91, 35) ; "list_at_the_limit")]
    #[test_case(WindowKind::List, 140, 50, u16::MAX => (91, 35) ; "long_list_stops_at_the_limit")]
    #[test_case(WindowKind::List, 100, 30, 200 => (65, 21) ; "medium_terminal")]
    #[test_case(WindowKind::List, 40, 20, 200 => (26, 14) ; "small_terminal")]
    #[test_case(WindowKind::List, 40, 20, 0 => (26, 8) ; "small_terminal_empty_list")]
    #[test_case(WindowKind::Dialog, 140, 50, 3 => (91, 3) ; "dialog_has_no_least_height")]
    #[test_case(WindowKind::Dialog, 140, 50, 27 => (91, 27) ; "dialog_fits_its_content")]
    #[test_case(WindowKind::Dialog, 140, 50, 200 => (91, 35) ; "long_dialog_stops_at_the_limit")]
    #[test_case(WindowKind::Dialog, 140, 50, 0 => (91, 3) ; "empty_dialog_keeps_one_row")]
    fn size_follows_the_content(kind: WindowKind, cols: u16, rows: u16, height: u16) -> (u16, u16) {
        WindowSize::new(kind).fit(cols, rows, height)
    }

    /// Each step is the height the content needs and the one the window gets.
    #[test_case(WindowKind::List, &[(10, 20), (25, 25), (90, 35)] ; "list_grows")]
    #[test_case(WindowKind::List, &[(27, 27), (3, 27), (0, 27), (28, 28)] ; "list_keeps_its_height_when_filtered")]
    #[test_case(WindowKind::Dialog, &[(5, 5), (12, 12), (4, 4)] ; "dialog_follows_both_ways")]
    fn size_while_open(kind: WindowKind, steps: &[(u16, u16)]) {
        let mut size = WindowSize::new(kind);
        for &(height, expected) in steps {
            assert_eq!(size.fit(COLS, ROWS, height).1, expected, "for {height}");
        }
    }

    #[test_case(30, 21 ; "shrinks_with_the_terminal")]
    #[test_case(100, 60 ; "takes_the_room_it_wanted")]
    #[test_case(200, 80 ; "keeps_the_least_height")]
    fn a_resize_applies_the_limits_to_the_new_size(rows: u16, expected: u16) {
        const FILTERED: u16 = 3;
        let mut size = WindowSize::new(WindowKind::List);
        size.fit(COLS, ROWS, 60);
        assert_eq!(size.fit(COLS, rows, FILTERED).1, expected);
        assert_eq!(size.fit(COLS, ROWS, FILTERED).1, 35, "back again");
    }

    #[test_case(WindowKind::List ; "list")]
    #[test_case(WindowKind::Dialog ; "dialog")]
    fn no_size_is_larger_than_the_terminal(kind: WindowKind) {
        const EDGES: [u16; 7] = [0, 1, 2, 3, 4, 7, u16::MAX];
        for cols in EDGES {
            for rows in EDGES {
                for height in EDGES {
                    let (w, h) = WindowSize::new(kind).fit(cols, rows, height);
                    assert!(w <= cols && h <= rows, "{w}x{h} on {cols}x{rows}");
                }
            }
        }
    }
}
