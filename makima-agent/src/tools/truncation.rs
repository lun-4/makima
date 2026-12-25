//! The markers tool output carries where it was cut, and the one parser that
//! recognizes them (the Lua write guards ask it through `makima.text`).

pub const LINE_TRUNCATED_PREFIX: &str = "[line truncated";
pub const LEGACY_LINE_TRUNCATED_MARKER: &str = "[line truncated]";
pub const FILE_TRUNCATED_MARKER: &str = "[file truncated]";
/// Starts each form of the note about a cut file.
pub(crate) const FILE_TRUNCATED_PREFIX: &str = "[file truncated";
/// Sets a note about a cut apart from the text above it.
pub(crate) const NOTE_SEPARATOR: &str = "\n\n";
pub const LINE_CUT_PREFIX: &str = "[line cut: ";

pub fn format_line_truncated_marker(hidden_bytes: usize) -> String {
    format!("{LINE_TRUNCATED_PREFIX}, +{hidden_bytes} bytes]")
}

pub fn truncate_line(line: &str, max_bytes: usize) -> String {
    if line.len() <= max_bytes {
        return line.to_owned();
    }
    // The hidden count is at most the whole line, so its marker is the widest
    // one this cut can need.
    let reserve = format_line_truncated_marker(line.len()).len();
    let boundary = line.floor_char_boundary(max_bytes.saturating_sub(reserve));
    format!(
        "{}{}",
        &line[..boundary],
        format_line_truncated_marker(line.len() - boundary)
    )
}

/// Which tool output a line-ending truncation marker came from, so a
/// mutation guard can reject pasted markers with the right recovery advice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruncationMarker {
    ReadLine,
    PreviewCut,
}

impl TruncationMarker {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadLine => "read",
            Self::PreviewCut => "preview",
        }
    }
}

pub fn trailing_truncation_marker(line: &str) -> Option<TruncationMarker> {
    let line = line.trim_end();
    if line.ends_with(LEGACY_LINE_TRUNCATED_MARKER) {
        return Some(TruncationMarker::ReadLine);
    }
    let counted = line.strip_suffix(" bytes]")?;
    let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if let Some((head, hidden)) = counted.rsplit_once(", +")
        && head.ends_with(LINE_TRUNCATED_PREFIX)
        && all_digits(hidden)
    {
        return Some(TruncationMarker::ReadLine);
    }
    let (_, cut) = counted.rsplit_once(LINE_CUT_PREFIX)?;
    let (end, counts) = cut.split_once(' ')?;
    let (kept, of) = counts.split_once(" of ")?;
    (matches!(end, "first" | "last") && all_digits(kept) && all_digits(of))
        .then_some(TruncationMarker::PreviewCut)
}

pub fn format_line_cut(kept: usize, of: usize, from_start: bool) -> String {
    let end = if from_start { "first" } else { "last" };
    format!("{LINE_CUT_PREFIX}{end} {kept} of {of} bytes]")
}

/// For strings that stored rules match against, such as MCP permission
/// scopes: a fixed suffix keeps them stable across inputs of any length.
pub fn truncate_scope(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let boundary =
        text.floor_char_boundary(max_bytes.saturating_sub(LEGACY_LINE_TRUNCATED_MARKER.len()));
    format!("{}{}", &text[..boundary], LEGACY_LINE_TRUNCATED_MARKER)
}

pub fn truncate_file(
    text: &str,
    max_lines: usize,
    max_bytes: usize,
    remaining_lines: Option<usize>,
) -> String {
    let mut result = String::new();
    let mut truncated = remaining_lines.is_some_and(|lines| lines > 0);
    let mut emitted = 0;
    for (index, line) in text.split('\n').enumerate() {
        if index >= max_lines
            || result.len() + line.len() + usize::from(!result.is_empty()) > max_bytes
        {
            truncated = true;
            break;
        }
        if !result.is_empty() {
            result.push('\n');
        }
        result.push_str(line);
        emitted += 1;
    }
    if truncated {
        if !result.is_empty() {
            result.push_str(NOTE_SEPARATOR);
        }
        let cut_here = text.split('\n').count() - emitted;
        result.push_str(&format_file_truncated_marker(
            remaining_lines.map(|lines| lines + cut_here),
        ));
    }
    result
}

pub fn format_file_truncated_marker(remaining_lines: Option<usize>) -> String {
    match remaining_lines {
        Some(lines) => format!("{FILE_TRUNCATED_PREFIX}, {lines} lines remaining]"),
        None => FILE_TRUNCATED_MARKER.to_owned(),
    }
}

pub fn truncate_output(text: String, max_lines: usize, max_bytes: usize) -> String {
    truncate_file(&text, max_lines, max_bytes, None)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const LINE_LIMIT: usize = 500;

    #[test_case("short",                            "short"                             ; "short_passthrough")]
    #[test_case(&"x".repeat(LINE_LIMIT),       &"x".repeat(LINE_LIMIT)        ; "exact_boundary")]
    #[test_case(&"x".repeat(1000), &format!("{}{}", "x".repeat(471), format_line_truncated_marker(529)) ; "ascii_reports_hidden_bytes")]
    #[test_case(&"é".repeat(500), &format!("{}{}", "é".repeat(235), format_line_truncated_marker(530)) ; "multibyte_reports_hidden_bytes")]
    fn truncate_line_cases(input: &str, expected: &str) {
        let result = truncate_line(input, LINE_LIMIT);
        assert_eq!(result, expected);
        assert!(result.len() <= LINE_LIMIT);
    }

    #[test_case("plain line", None ; "no_marker")]
    #[test_case(&format!("abc{}", format_line_truncated_marker(42)), Some(TruncationMarker::ReadLine) ; "current_marker")]
    #[test_case("abc[line truncated]", Some(TruncationMarker::ReadLine) ; "legacy_marker")]
    #[test_case("abc[line truncated, +42 bytes] tail", None ; "marker_mid_line")]
    #[test_case("abc[line truncated, +x bytes]", None ; "non_numeric_count")]
    #[test_case("abc[line truncated, + bytes]", None ; "empty_count")]
    #[test_case("abc[line truncated, +42 bytes]  ", Some(TruncationMarker::ReadLine) ; "trailing_whitespace")]
    #[test_case(&format!("abc{}", format_line_cut(3, 900, true)), Some(TruncationMarker::PreviewCut) ; "preview_head_cut")]
    #[test_case(&format!("abc{}", format_line_cut(3, 900, false)), Some(TruncationMarker::PreviewCut) ; "preview_tail_cut")]
    #[test_case("abc[line cut: middle 3 of 900 bytes]", None ; "preview_unknown_end")]
    fn trailing_truncation_marker_cases(line: &str, expected: Option<TruncationMarker>) {
        assert_eq!(trailing_truncation_marker(line), expected);
    }

    #[test_case("short", "short" ; "short_passthrough")]
    #[test_case(&"x".repeat(LINE_LIMIT + 500), &format!("{}{}", "x".repeat(LINE_LIMIT - LEGACY_LINE_TRUNCATED_MARKER.len()), LEGACY_LINE_TRUNCATED_MARKER) ; "long_keeps_fixed_suffix")]
    fn truncate_scope_cases(input: &str, expected: &str) {
        assert_eq!(truncate_scope(input, LINE_LIMIT), expected);
    }

    #[test]
    fn truncate_file_counts_byte_cut_lines_when_none_remained() {
        let result = truncate_file("aaaa\nbbbb\ncccc", usize::MAX, 9, Some(0));
        assert!(
            result.ends_with(&format_file_truncated_marker(Some(1))),
            "{result}"
        );
        assert_eq!(truncate_file("aaaa", usize::MAX, 9, Some(0)), "aaaa");
    }

    #[test]
    fn truncate_file_counts_byte_cut_lines_as_remaining() {
        let result = truncate_file("aaaa\nbbbb\ncccc\ndddd", usize::MAX, 9, Some(3));
        assert_eq!(
            result,
            format!("aaaa\nbbbb\n\n{}", format_file_truncated_marker(Some(5)))
        );
    }

    #[test]
    fn truncate_file_includes_remaining_line_count() {
        let result = truncate_file("a\nb\nc", 2, usize::MAX, Some(7));
        assert!(result.ends_with(&format_file_truncated_marker(Some(8))));
    }

    #[test]
    fn truncate_output_respects_line_and_byte_limits() {
        const MAX_LINES: usize = 2000;
        const MAX_BYTES: usize = 50 * 1024;

        let many_lines: String = (0..MAX_LINES + 500)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let result = truncate_output(many_lines, MAX_LINES, MAX_BYTES);
        assert!(result.ends_with(FILE_TRUNCATED_MARKER));

        let many_bytes = "x".repeat(MAX_BYTES + 1000);
        let result = truncate_output(many_bytes, MAX_LINES, MAX_BYTES);
        assert!(result.ends_with(FILE_TRUNCATED_MARKER));
    }
}
