//! Session titles: the first thing the user said, on one line.

const MAX_TITLE_LEN: usize = 60;

/// A message a session title can be generated from.
pub trait TitleSource {
    fn first_user_text(&self) -> Option<&str>;
}

/// A pasted code block bakes `\n` into a title and skews width-based padding
/// in single-line UI like the picker, so every title entry point calls this.
pub fn normalize_title(title: &str) -> String {
    title.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn generate_title<M: TitleSource>(messages: &[M]) -> Option<String> {
    let text = messages
        .iter()
        .filter_map(|message| message.first_user_text().map(str::trim))
        .find(|text| !text.is_empty())?;
    let text = normalize_title(text);
    if text.len() <= MAX_TITLE_LEN {
        return Some(text);
    }

    let boundary = text.floor_char_boundary(MAX_TITLE_LEN);
    let truncated = &text[..boundary];
    Some(match truncated.rfind(' ') {
        Some(pos) if pos > MAX_TITLE_LEN / 2 => format!("{}…", &truncated[..pos]),
        _ => format!("{truncated}…"),
    })
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    struct UserText<'a>(&'a str);

    impl TitleSource for UserText<'_> {
        fn first_user_text(&self) -> Option<&str> {
            Some(self.0)
        }
    }

    #[test_case("short title", Some("short title") ; "short_passthrough")]
    #[test_case("  ", None ; "blank_has_no_title")]
    #[test_case(
        "This is a very long title that exceeds the sixty character limit and should be truncated at a word boundary",
        Some("This is a very long title that exceeds the sixty character…")
        ; "long_truncates_at_word"
    )]
    #[test_case("one\n\ntwo\t three", Some("one two three") ; "whitespace_collapses")]
    fn title_extraction(input: &str, expected: Option<&str>) {
        assert_eq!(generate_title(&[UserText(input)]).as_deref(), expected);
    }

    #[test]
    fn title_unicode_safe() {
        let input = "あ".repeat(100);
        let title = generate_title(&[UserText(&input)]).unwrap();
        assert!(title.len() <= MAX_TITLE_LEN * 4);
        assert!(title.is_char_boundary(title.len()));
    }
}
