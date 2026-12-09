use std::borrow::Cow;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

pub(crate) const ELLIPSIS: &str = "…";

/// Longest prefix of `s` that fits in `max_width` display columns.
pub(crate) fn head(s: &str, max_width: usize) -> &str {
    let mut width = 0;
    for (index, ch) in s.char_indices() {
        width += ch.width().unwrap_or(0);
        if width > max_width {
            return &s[..index];
        }
    }
    s
}

/// Longest suffix of `s` that fits in `max_width` display columns.
pub(crate) fn tail(s: &str, max_width: usize) -> &str {
    let mut width = 0;
    let mut start = s.len();
    for (index, ch) in s.char_indices().rev() {
        width += ch.width().unwrap_or(0);
        if width > max_width {
            break;
        }
        start = index;
    }
    &s[start..]
}

/// `s` cut at the end to `max_width` columns, `ellipsis` marking the cut.
/// When even the ellipsis does not fit, the plain head is returned.
pub(crate) fn ellipsize_end<'a>(s: &'a str, max_width: usize, ellipsis: &str) -> Cow<'a, str> {
    if s.width() <= max_width {
        return Cow::Borrowed(s);
    }
    match max_width.checked_sub(ellipsis.width()) {
        Some(budget) => Cow::Owned(format!("{}{ellipsis}", head(s, budget))),
        None => Cow::Borrowed(head(s, max_width)),
    }
}

/// `s` cut at the start to `max_width` columns, `ellipsis` marking the cut.
/// When even the ellipsis does not fit, the plain tail is returned.
pub(crate) fn ellipsize_start<'a>(s: &'a str, max_width: usize, ellipsis: &str) -> Cow<'a, str> {
    if s.width() <= max_width {
        return Cow::Borrowed(s);
    }
    match max_width.checked_sub(ellipsis.width()) {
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
    fn head_cases(s: &str, max: usize, expected: &str) {
        assert_eq!(head(s, max), expected);
    }

    #[test_case("hello", 10, "hello" ; "fits")]
    #[test_case("hello", 3, "llo" ; "cut")]
    #[test_case("日本語", 5, "本語" ; "wide_char_not_split")]
    #[test_case("abc", 0, "" ; "zero")]
    fn tail_cases(s: &str, max: usize, expected: &str) {
        assert_eq!(tail(s, max), expected);
    }

    #[test_case("hello", 5, "hello" ; "exact_fit")]
    #[test_case("hello world", 6, "hello…" ; "cut")]
    #[test_case("日本語テキスト", 7, "日本語…" ; "wide_chars")]
    #[test_case("hello", 0, "" ; "no_room_for_ellipsis")]
    fn ellipsize_end_cases(s: &str, max: usize, expected: &str) {
        let cut = ellipsize_end(s, max, ELLIPSIS);
        assert_eq!(cut, expected);
        assert!(cut.width() <= max);
    }

    #[test_case("/home/user/project", 18, "/home/user/project" ; "fits")]
    #[test_case("/home/user/project", 9, "…/project" ; "cut")]
    #[test_case("日本語テキスト", 7, "…キスト" ; "wide_chars")]
    #[test_case("hello", 0, "" ; "no_room_for_ellipsis")]
    fn ellipsize_start_cases(s: &str, max: usize, expected: &str) {
        let cut = ellipsize_start(s, max, ELLIPSIS);
        assert_eq!(cut, expected);
        assert!(cut.width() <= max);
    }
}
