use std::borrow::Cow;

use ratatui::buffer::CellWidth;
use unicode_segmentation::UnicodeSegmentation;

pub(crate) const ELLIPSIS: &str = "…";

/// `s` on one line, each run of whitespace a single space.
pub(crate) fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The columns ratatui draws `s` in. It counts each grapheme on its own and a
/// half-width sound mark as a column, so the width of the string as a whole
/// can be smaller.
pub(crate) fn drawn_width(s: &str) -> usize {
    if s.is_ascii() {
        return s.bytes().filter(|byte| !byte.is_ascii_control()).count();
    }
    s.graphemes(true).map(grapheme_width).sum()
}

fn grapheme_width(grapheme: &str) -> usize {
    if grapheme.contains(char::is_control) {
        return 0;
    }
    usize::from(grapheme.cell_width())
}

/// Longest prefix of `s` that is drawn in at most `max_width` columns.
pub(crate) fn head(s: &str, max_width: usize) -> &str {
    let mut width = 0;
    let cut = s.grapheme_indices(true).find(|(_, grapheme)| {
        width += grapheme_width(grapheme);
        width > max_width
    });
    cut.map_or(s, |(end, _)| &s[..end])
}

/// Longest suffix of `s` that is drawn in at most `max_width` columns.
pub(crate) fn tail(s: &str, max_width: usize) -> &str {
    let mut width = 0;
    let cut = s.grapheme_indices(true).rev().find(|(_, grapheme)| {
        width += grapheme_width(grapheme);
        width > max_width
    });
    cut.map_or(s, |(start, grapheme)| &s[start + grapheme.len()..])
}

/// `s` cut at the end to `max_width` columns, `ellipsis` marking the cut.
/// When even the ellipsis does not fit, the plain head is returned.
pub(crate) fn ellipsize_end<'a>(s: &'a str, max_width: usize, ellipsis: &str) -> Cow<'a, str> {
    if drawn_width(s) <= max_width {
        return Cow::Borrowed(s);
    }
    match max_width.checked_sub(drawn_width(ellipsis)) {
        Some(budget) => Cow::Owned(format!("{}{ellipsis}", head(s, budget))),
        None => Cow::Borrowed(head(s, max_width)),
    }
}

/// `s` cut at the start to `max_width` columns, `ellipsis` marking the cut.
/// When even the ellipsis does not fit, the plain tail is returned.
pub(crate) fn ellipsize_start<'a>(s: &'a str, max_width: usize, ellipsis: &str) -> Cow<'a, str> {
    if drawn_width(s) <= max_width {
        return Cow::Borrowed(s);
    }
    match max_width.checked_sub(drawn_width(ellipsis)) {
        Some(budget) => Cow::Owned(format!("{ellipsis}{}", tail(s, budget))),
        None => Cow::Borrowed(tail(s, max_width)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    #[test_case("hello", 10, "hello" ; "fits")]
    #[test_case("hello", 3, "hel" ; "cut")]
    #[test_case("日本語", 5, "日本" ; "wide_char_not_split")]
    #[test_case("abc", 0, "" ; "zero")]
    #[test_case("\u{ff8a}\u{ff9e}\u{ff78}\u{ff9e}", 3, "\u{ff8a}\u{ff9e}" ; "sound_mark_takes_a_column")]
    fn head_cases(s: &str, max: usize, expected: &str) {
        assert_eq!(head(s, max), expected);
    }

    #[test_case("hello", 10, "hello" ; "fits")]
    #[test_case("hello", 3, "llo" ; "cut")]
    #[test_case("日本語", 5, "本語" ; "wide_char_not_split")]
    #[test_case("abc", 0, "" ; "zero")]
    #[test_case("\u{ff8a}\u{ff9e}\u{ff78}\u{ff9e}", 3, "\u{ff78}\u{ff9e}" ; "sound_mark_takes_a_column")]
    fn tail_cases(s: &str, max: usize, expected: &str) {
        assert_eq!(tail(s, max), expected);
    }

    #[test_case("hello", 5, "hello" ; "exact_fit")]
    #[test_case("hello world", 6, "hello…" ; "cut")]
    #[test_case("日本語テキスト", 7, "日本語…" ; "wide_chars")]
    #[test_case("hello", 0, "" ; "no_room_for_ellipsis")]
    #[test_case("❤\u{fe0f}❤\u{fe0f}❤\u{fe0f} love", 4, "❤\u{fe0f}…" ; "emoji_presentation")]
    fn ellipsize_end_cases(s: &str, max: usize, expected: &str) {
        let cut = ellipsize_end(s, max, ELLIPSIS);
        assert_eq!(cut, expected);
        assert!(drawn_width(&cut) <= max);
    }

    #[test_case("/home/user/project", 18, "/home/user/project" ; "fits")]
    #[test_case("/home/user/project", 9, "…/project" ; "cut")]
    #[test_case("日本語テキスト", 7, "…キスト" ; "wide_chars")]
    #[test_case("hello", 0, "" ; "no_room_for_ellipsis")]
    fn ellipsize_start_cases(s: &str, max: usize, expected: &str) {
        let cut = ellipsize_start(s, max, ELLIPSIS);
        assert_eq!(cut, expected);
        assert!(drawn_width(&cut) <= max);
    }
}
