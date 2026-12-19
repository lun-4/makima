//! Finds bare URLs in prose. Markdown knows them only as text.

use std::ops::Range;

const SCHEMES: [&str; 2] = ["https", "http"];
const AFTER_SCHEME: &str = "://";
/// Where a URL ends, besides blanks and the punctuation of other scripts.
const DELIMITERS: &str = "<>[]\"`|*\\";
/// Belongs to the sentence when it is the last character.
const TRAILING_PUNCTUATION: &str = ".,:;!?'_~";
/// A URL can follow these directly. After anything else it is part of a longer token.
const OPENING: &str = "([{<>\"'*_~|,;";

/// The first URL in `range`, which must not hold more than one line.
pub(crate) fn next_url(text: &str, range: Range<usize>) -> Option<Range<usize>> {
    let mut at = range.start;
    while let Some(found) = text[at..range.end].find(':') {
        let scheme_end = at + found;
        at = scheme_end + 1;
        let Some(rest) = text[scheme_end..range.end].strip_prefix(AFTER_SCHEME) else {
            continue;
        };
        let before = &text[..scheme_end];
        let Some(scheme) = SCHEMES.iter().find(|scheme| before.ends_with(**scheme)) else {
            continue;
        };
        let start = scheme_end - scheme.len();
        let opens = |c: char| !c.is_ascii() || c.is_whitespace() || OPENING.contains(c);
        if start >= range.start
            && text[..start].chars().next_back().is_none_or(opens)
            && rest.starts_with(char::is_alphanumeric)
        {
            return Some(start..scheme_end + AFTER_SCHEME.len() + url_len(rest));
        }
    }
    None
}

fn url_len(rest: &str) -> usize {
    let mut open_brackets = 0;
    let mut ends = |c: char| match c {
        '(' | '{' => {
            open_brackets += 1;
            false
        }
        // Closes something around the URL, like the link it is in.
        ')' | '}' if open_brackets == 0 => true,
        ')' | '}' => {
            open_brackets -= 1;
            false
        }
        _ => {
            let is_foreign_punctuation = !c.is_ascii() && !c.is_alphanumeric();
            c.is_whitespace() || DELIMITERS.contains(c) || is_foreign_punctuation
        }
    };
    let end = rest.find(&mut ends).unwrap_or(rest.len());
    rest[..end]
        .trim_end_matches(|c| TRAILING_PUNCTUATION.contains(c))
        .len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    #[test_case("see https://a.b/c now" => Some("https://a.b/c"); "in_a_sentence")]
    #[test_case("http://a.b." => Some("http://a.b"); "full_stop")]
    #[test_case("(https://a.b/c_(d)), e" => Some("https://a.b/c_(d)"); "brackets")]
    #[test_case("[a](https://a.b)c" => Some("https://a.b"); "in_a_link")]
    #[test_case("\"https://a.b/{id}/?c=d&e#f\"" => Some("https://a.b/{id}/?c=d&e#f"); "template_and_query")]
    #[test_case("**https://a.b**" => Some("https://a.b"); "bold")]
    #[test_case("见https://a.b/c。好" => Some("https://a.b/c"); "chinese")]
    #[test_case("git+https://a.b" => None; "part_of_a_longer_token")]
    #[test_case("a?u=https://a.b" => None; "query_of_something_else")]
    #[test_case("https:// a ftp://a.b" => None; "no_host_or_other_scheme")]
    #[test_case("xhttps://a.b http://c.d" => Some("http://c.d"); "second_one")]
    fn finds_bare_urls(text: &str) -> Option<&str> {
        next_url(text, 0..text.len()).map(|url| &text[url])
    }
}
