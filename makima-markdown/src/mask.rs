//! Where Makima reads Markdown differently from CommonMark on purpose.
//!
//! `pulldown-cmark` has no options for these, so it gets a copy of the text in which
//! the bytes that cause the unwanted reading are replaced. The copy has the same
//! length, so its ranges are valid in the original, and only the original is drawn.

use std::borrow::Cow;
use std::ops::Range;

use crate::url::next_url;

/// Punctuation without a meaning in Markdown.
const INERT: &str = ",";
const INERT_LETTER: &str = "x";
const CLOSING_PUNCTUATION: &str = ".,:;!?)]}`\"'%。，、：；！？）】》」』”’…";
const OPENING_PUNCTUATION: &str = "([{`\"'（【《「『“‘";

/// What can stand between the start of a line and a tag that opens an HTML block.
const CONTAINER_MARKERS: &str = " \t>-+*.)0123456789";

pub(crate) fn mask(text: &str) -> String {
    let mut masked = text.to_owned();
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let without_urls = mask_urls(line);
        if let Cow::Owned(line) = &without_urls {
            masked.replace_range(offset..offset + line.len(), line);
        }
        let line = without_urls.as_ref();
        let mut replace = |range: Range<usize>, with: &str| {
            let with = with.repeat(range.len());
            masked.replace_range(offset + range.start..offset + range.end, &with);
        };
        mask_carriage_returns(line, &mut replace);
        mask_underline(line, &mut replace);
        mask_html_block(line, &mut replace);
        mask_inline(line, &mut replace);
        offset += line.len();
    }
    debug_assert_eq!(masked.len(), text.len());
    masked
}

pub(crate) fn is_line_break(tag: &str) -> bool {
    tag.strip_prefix('<')
        .and_then(|tag| tag.strip_suffix('>'))
        .is_some_and(|tag| tag.trim_end_matches(['/', ' ']).eq_ignore_ascii_case("br"))
}

/// Emphasis in a bare URL would take characters out of it. In angle brackets it is read as
/// a URL already.
fn mask_urls(line: &str) -> Cow<'_, str> {
    let mut masked = Cow::Borrowed(line);
    let mut at = 0;
    while let Some(url) = next_url(line, at..line.len()) {
        at = url.end;
        if !line[..url.start].ends_with('<') {
            let with = INERT_LETTER.repeat(url.len());
            masked.to_mut().replace_range(url, &with);
        }
    }
    masked
}

/// On its own, a carriage return does not end a line.
fn mask_carriage_returns(line: &str, mut replace: impl FnMut(Range<usize>, &str)) {
    let line = line.strip_suffix("\r\n").unwrap_or(line);
    for (at, _) in line.match_indices('\r') {
        replace(at..at + 1, " ");
    }
}

/// A line of `-` or `=` would turn the text above it into a heading, even while the `-`
/// is the start of a list that is still streaming in. Written with `*`, a rule is still
/// a rule and an empty list item still an item.
fn mask_underline(line: &str, mut replace: impl FnMut(Range<usize>, &str)) {
    let end = line.trim_end().len();
    let start = end - line[..end].trim_start_matches([' ', '\t', '>']).len();
    let underline = &line[start..end];
    if underline.bytes().all(|byte| byte == b'=') || underline == "--" {
        replace(start..end, INERT);
    } else if underline.bytes().all(|byte| byte == b'-') {
        replace(start..end, "*");
    }
}

/// A tag at the start of a line would open an HTML block, in which Markdown is not read.
fn mask_html_block(line: &str, mut replace: impl FnMut(Range<usize>, &str)) {
    let html = line.trim_start_matches(|c| CONTAINER_MARKERS.contains(c));
    let Some(tag) = html.strip_prefix('<') else {
        return;
    };
    let name = tag.trim_start_matches('/');
    let after_name = name.trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '-');
    let is_tag = after_name.len() < name.len()
        && (after_name.is_empty() || after_name.starts_with([' ', '\t', '\r', '\n', '/', '>']));
    if !is_tag && !tag.starts_with(['!', '?']) {
        return;
    }
    let start = line.len() - html.len();
    let tag = html.find('>').map_or("<", |end| &html[..=end]);
    let len = if tag.contains('`') { 1 } else { tag.len() };
    if is_line_break(tag) && !html[len..].trim().is_empty() {
        return;
    }
    replace(start..start + len, INERT);
}

fn mask_inline(line: &str, mut replace: impl FnMut(Range<usize>, &str)) {
    let is_word = |byte: Option<&u8>| byte.is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    let is_blank = |byte: Option<&u8>| byte.is_none_or(u8::is_ascii_whitespace);
    let bytes = line.as_bytes();
    let mut in_italics = false;
    let mut open_stars = 0;
    // A run without a closing run of its length has none further on either.
    let mut unclosed_backticks = Vec::new();
    let mut at = 0;
    let is_markup = |byte: &u8| matches!(byte, b'\\' | b'`' | b'~' | b'_' | b'*');
    while let Some(found) = bytes[at..].iter().position(is_markup) {
        let start = at + found;
        let len = run_len(&bytes[start..]);
        let before = start.checked_sub(1).map(|i| &bytes[i]);
        at = start + len;
        let after = bytes.get(at);
        match (bytes[start], len) {
            (b'\\', _) if len % 2 == 1 && after.is_some_and(u8::is_ascii) => at += 1,
            // A `|` in code does not end a table cell.
            (b'`', _) if !unclosed_backticks.contains(&len) => {
                match closing_backticks(line, at, len) {
                    Some(close) => {
                        for (pipe, _) in line[at..close].match_indices('|') {
                            replace(at + pipe..at + pipe + 1, INERT);
                        }
                        at = close + len;
                    }
                    None => unclosed_backticks.push(len),
                }
            }
            (b'~', 1) => replace(start..at, INERT),
            // `__init__` is a name.
            (b'_', 2) => replace(start..at, INERT),
            (b'*', 1) if in_italics && !is_blank(before) => {
                in_italics = false;
                mask_glued_letter(line, start..at, &mut replace);
            }
            // The rest of a closing `**` is still streaming in.
            (b'*', _) if len < open_stars && at == line.len() => replace(start..at, INERT),
            // `2*3*4` is a product.
            (b'*', 1) if is_word(before) && is_word(after) => replace(start..at, INERT),
            (b'*', 1) => in_italics = !is_blank(after),
            (b'*', _) => {
                open_stars = if open_stars > 0 || is_blank(after) {
                    0
                } else {
                    len
                };
                mask_glued_letter(line, start..at, &mut replace);
            }
            (b'~', _) => mask_glued_letter(line, start..at, &mut replace),
            _ => {}
        }
    }
}

/// `**note:**text` is not bold in CommonMark, because of the letter right after the
/// closing `**`. With punctuation in its place it is. An opening `**` is the mirror image.
fn mask_glued_letter(
    line: &str,
    delimiter: Range<usize>,
    mut replace: impl FnMut(Range<usize>, &str),
) {
    let before = line[..delimiter.start].chars().next_back();
    let after = line[delimiter.end..].chars().next();
    let (Some(before), Some(after)) = (before, after) else {
        return;
    };
    if CLOSING_PUNCTUATION.contains(before) && after.is_alphanumeric() {
        replace(delimiter.end..delimiter.end + after.len_utf8(), INERT);
    } else if before.is_alphanumeric() && OPENING_PUNCTUATION.contains(after) {
        replace(delimiter.start - before.len_utf8()..delimiter.start, INERT);
    }
}

fn run_len(bytes: &[u8]) -> usize {
    bytes.iter().take_while(|byte| **byte == bytes[0]).count()
}

fn closing_backticks(line: &str, mut at: usize, len: usize) -> Option<usize> {
    while let Some(found) = line[at..].find('`') {
        at += found;
        let run = run_len(&line.as_bytes()[at..]);
        if run == len {
            return Some(at);
        }
        at += run;
    }
    None
}
