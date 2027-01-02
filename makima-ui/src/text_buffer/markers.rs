//! `[Image N]` in a prompt stands for its Nth image. It is plain text to the
//! model, and the images go after the text in the order of N, so N is always
//! the order they are sent in.

use std::ops::Range;

const HEAD: &str = "[Image ";
const TAIL: char = ']';
/// What starts a command or a `!` command.
const COMMAND_PREFIXES: [char; 2] = ['/', '!'];
/// How the markdown of an image starts, which is no `!` command.
const IMAGE_LINK: &str = "![";

pub fn marker(number: usize) -> String {
    format!("{HEAD}{number}{TAIL}")
}

/// The markers in {text} of images 1 to {count}, with the bytes they take.
pub fn markers(text: &str, count: usize) -> impl Iterator<Item = (Range<usize>, usize)> + '_ {
    text.match_indices(HEAD).filter_map(move |(start, _)| {
        let digits_at = start + HEAD.len();
        let rest = &text[digits_at..];
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let is_closed = rest[digits..].starts_with(TAIL);
        if digits == 0 || rest.starts_with('0') || !is_closed {
            return None;
        }
        let number: usize = rest[..digits].parse().ok()?;
        (number <= count).then_some((start..digits_at + digits + TAIL.len_utf8(), number))
    })
}

/// {text} with each marker of images 1 to {count} replaced by what {by} makes
/// of its number, and where byte {offset} of {text} went. An offset inside a
/// marker goes behind what replaced it.
pub fn replace_markers(
    text: &str,
    count: usize,
    offset: usize,
    mut by: impl FnMut(usize) -> String,
) -> (String, usize) {
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    let mut moved = None;
    for (range, number) in markers(text, count) {
        if moved.is_none() && offset <= range.start {
            moved = Some(out.len() + offset - last);
        }
        out.push_str(&text[last..range.start]);
        out.push_str(&by(number));
        if moved.is_none() && offset < range.end {
            moved = Some(out.len());
        }
        last = range.end;
    }
    let moved = moved.unwrap_or(out.len() + offset.max(last) - last);
    out.push_str(&text[last..]);
    (out, moved)
}

/// {text} without the markers of images 1 to {count} that {gone} names, each
/// with a space beside it, and where byte {offset} of {text} went.
pub fn remove_markers(
    text: &str,
    count: usize,
    offset: usize,
    gone: impl Fn(usize) -> bool,
) -> (String, usize) {
    let mut cuts: Vec<Range<usize>> = Vec::new();
    for (mut range, _) in markers(text, count).filter(|(_, number)| gone(*number)) {
        let after_last = cuts.last().is_none_or(|last| last.end < range.start);
        if after_last && text[..range.start].ends_with(' ') {
            range.start -= 1;
        } else if text[range.end..].starts_with(' ') {
            range.end += 1;
        }
        cuts.push(range);
    }
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    let mut moved = offset;
    for cut in &cuts {
        out.push_str(&text[last..cut.start]);
        if offset >= cut.end {
            moved -= cut.len();
        } else if offset > cut.start {
            moved -= offset - cut.start;
        }
        last = cut.end;
    }
    out.push_str(&text[last..]);
    (out, moved)
}

/// {text} without the markers of images 1 to {count}.
pub fn without_markers(text: &str, count: usize) -> String {
    let (left, _) = remove_markers(text, count, 0, |_| true);
    left
}

/// {text} with the markers that it starts with behind the rest, when the rest
/// is a command or a `!` command: an image pasted before `/btw` is one that the
/// command takes.
pub fn commands_first(text: String, count: usize) -> String {
    let mut rest = text.trim_start();
    let mut leading = Vec::new();
    let first = |rest: &str| {
        markers(rest, count)
            .next()
            .filter(|(range, _)| range.start == 0)
    };
    while let Some((range, _)) = first(rest) {
        leading.push(&rest[range.clone()]);
        rest = rest[range.end..].trim_start();
    }
    let is_command = rest.starts_with(COMMAND_PREFIXES) && !rest.starts_with(IMAGE_LINK);
    if leading.is_empty() || !is_command {
        return text;
    }
    format!("{rest} {}", leading.join(" "))
}

/// {text} without markers of images beyond {count}, which another client or
/// an older save may have left, and which the next image would take.
pub fn without_markers_beyond(text: &str, count: usize) -> String {
    let (left, _) = remove_markers(text, usize::MAX, 0, |number| number > count);
    left
}

/// {text} with a marker at its end for each of images 1 to {count} that it
/// has none for, as text that comes from elsewhere may lack them.
pub fn with_all_markers(text: String, count: usize) -> String {
    let mut has = vec![false; count];
    for (_, number) in markers(&text, count) {
        has[number - 1] = true;
    }
    let mut text = text;
    for number in (1..=count).filter(|number| !has[number - 1]) {
        if text.chars().next_back().is_some_and(|c| !c.is_whitespace()) {
            text.push(' ');
        }
        text.push_str(&marker(number));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    #[test_case("[Image 1]", 1, &[1] ; "alone")]
    #[test_case("a [Image 2] b [Image 1]", 2, &[2, 1] ; "out_of_order")]
    #[test_case("[Image 3]", 2, &[] ; "beyond_the_count")]
    #[test_case("[Image 0] [Image 01] [Image ] [Image 1", 2, &[] ; "not_markers")]
    #[test_case("[Image [Image 1]]", 1, &[1] ; "nested_head")]
    fn markers_are_found(text: &str, count: usize, expected: &[usize]) {
        let found: Vec<usize> = markers(text, count).map(|(_, number)| number).collect();
        assert_eq!(found, expected);
    }

    #[test_case(0, 0 ; "before")]
    #[test_case(3, 3 ; "at_the_start")]
    #[test_case(6, 13 ; "inside")]
    #[test_case(12, 13 ; "at_the_end")]
    #[test_case(14, 15 ; "after")]
    fn an_offset_moves_with_the_text(offset: usize, expected: usize) {
        let (text, moved) = replace_markers("ab [Image 1] c", 1, offset, |_| "[Image 10]".into());
        assert_eq!(text, "ab [Image 10] c");
        assert_eq!(moved, expected);
    }

    #[test_case("see [Image 1] [Image 2]", 2, "see [Image 1]" ; "with_the_space_before")]
    #[test_case("[Image 2] x", 2, "x" ; "with_the_space_after")]
    #[test_case("[Image 2] [Image 2] x", 2, "x" ; "side_by_side")]
    fn a_marker_goes_with_a_space(text: &str, count: usize, expected: &str) {
        let (left, _) = remove_markers(text, count, 0, |number| number == 2);
        assert_eq!(left, expected);
    }

    #[test_case("[Image 1]/btw why", "/btw why [Image 1]" ; "a_command")]
    #[test_case("[Image 1] [Image 2] !ls", "!ls [Image 1] [Image 2]" ; "a_shell_command")]
    #[test_case("[Image 1] look", "[Image 1] look" ; "a_message")]
    #[test_case("/btw [Image 1]", "/btw [Image 1]" ; "a_command_before")]
    #[test_case("[Image 1] ![](https://a.b/c.png)", "[Image 1] ![](https://a.b/c.png)" ; "a_link")]
    fn a_command_goes_before_the_markers_it_follows(text: &str, expected: &str) {
        assert_eq!(commands_first(text.into(), 2), expected);
    }

    #[test_case("a [Image 2] b [Image 1]", 1, "a b [Image 1]" ; "one_too_many")]
    #[test_case("[Image 3]", 0, "" ; "no_images")]
    fn markers_of_images_that_are_not_there_go(text: &str, count: usize, expected: &str) {
        assert_eq!(without_markers_beyond(text, count), expected);
    }

    #[test_case("", 2, "[Image 1] [Image 2]" ; "empty")]
    #[test_case("see [Image 2]", 2, "see [Image 2] [Image 1]" ; "one_missing")]
    #[test_case("both [Image 1][Image 2]", 2, "both [Image 1][Image 2]" ; "none_missing")]
    #[test_case("line\n", 1, "line\n[Image 1]" ; "after_a_line_break")]
    fn missing_markers_are_added(text: &str, count: usize, expected: &str) {
        assert_eq!(with_all_markers(text.into(), count), expected);
    }
}
