use std::borrow::Cow;
#[cfg(test)]
use std::cell::Cell;

use crate::theme;
use crate::theme::Theme;
use makima_markdown::Emphasis;
use makima_markdown::render::{self, Line as RLine, LineKind, Span as RSpan, StyleToken};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

pub const TRUNCATION_PREFIX: &str = "...";
const MIN_TRUNCATABLE_LINES: usize = 2;

#[cfg(test)]
thread_local! {
    /// How many texts this thread painted.
    pub(crate) static PAINTED: Cell<usize> = const { Cell::new(0) };
}

/// Add `over`'s modifiers on top of `base`, keeping `base`'s colors.
fn apply_modifiers(base: Style, over: Style) -> Style {
    base.add_modifier(over.add_modifier)
        .remove_modifier(over.sub_modifier)
}

/// Recolor `base` with `over`'s colors and OR the modifiers.
fn overlay_style(base: Style, over: Style) -> Style {
    let mut out = base;
    if let Some(fg) = over.fg {
        out.fg = Some(fg);
    }
    if let Some(bg) = over.bg {
        out.bg = Some(bg);
    }
    apply_modifiers(out, over)
}

/// When `preserve_base_color` is set (headings), emphasis only adds modifiers
/// so the heading colour survives. Otherwise it recolors from the theme.
fn apply_emphasis(base: Style, emphasis: Emphasis, preserve_base_color: bool, t: &Theme) -> Style {
    let emph_style = match (emphasis.bold, emphasis.italic) {
        (true, true) => Some(t.bold_italic),
        (true, false) => Some(t.bold),
        (false, true) => Some(t.italic),
        (false, false) => None,
    };
    let combine = |s: Style, over: Style| {
        if preserve_base_color {
            apply_modifiers(s, over)
        } else {
            overlay_style(s, over)
        }
    };
    let mut style = base;
    if let Some(es) = emph_style {
        style = combine(style, es);
    }
    if emphasis.strike {
        style = combine(style, t.strikethrough);
    }
    style
}

fn style_for_token(
    token: &StyleToken,
    emphasis: Emphasis,
    base: Style,
    preserve_base_color: bool,
    t: &Theme,
) -> Style {
    match token {
        StyleToken::Text => apply_emphasis(base, emphasis, preserve_base_color, t),
        StyleToken::InlineCode => {
            let style = apply_emphasis(base, emphasis, preserve_base_color, t);
            overlay_style(style, t.inline_code)
        }
        StyleToken::Link => {
            let style = apply_emphasis(base, emphasis, preserve_base_color, t);
            overlay_style(style, t.link)
        }
        StyleToken::LinkTarget => t.tool_dim,
        StyleToken::Heading => apply_emphasis(t.heading, emphasis, true, t),
        StyleToken::Highlight {
            fg,
            bold,
            italic,
            underline,
        } => {
            let mut s = Style::default().fg(ratatui::style::Color::Rgb(fg.0, fg.1, fg.2));
            if *bold {
                s = s.add_modifier(Modifier::BOLD);
            }
            if *italic {
                s = s.add_modifier(Modifier::ITALIC);
            }
            if *underline {
                s = s.add_modifier(Modifier::UNDERLINED);
            }
            s
        }
        StyleToken::CodeBar => t.code_gutter,
        StyleToken::QuoteBar => t.quote_bar(),
        StyleToken::ListMarker => t.list_marker,
        StyleToken::TableBorder => t.table_border,
        StyleToken::HorizontalRule => t.horizontal_rule,
    }
}

/// Heading lines preserve heading colour through emphasis. Code lines start
/// from `Style::default()` so highlighter colours stand alone.
fn paint_line(line: &RLine, text_style: Style, t: &Theme) -> Line<'static> {
    let (base, preserve_color) = match line.kind {
        LineKind::Heading => (t.heading, true),
        LineKind::Code => (Style::default(), false),
        _ => (text_style, false),
    };
    let spans = line
        .spans
        .iter()
        .map(
            |RSpan {
                 text,
                 style,
                 emphasis,
                 ..
             }| {
                Span::styled(
                    text.clone(),
                    style_for_token(style, *emphasis, base, preserve_color, t),
                )
            },
        )
        .collect::<Vec<_>>();
    Line::from(spans)
}

pub fn should_truncate(hidden: usize) -> bool {
    hidden >= MIN_TRUNCATABLE_LINES
}

pub fn truncation_notice(count: usize) -> String {
    debug_assert!(
        should_truncate(count),
        "truncation_notice called with count={count} below threshold"
    );
    format!("{TRUNCATION_PREFIX} ({count} lines) click to expand")
}

pub struct Truncated<'a> {
    pub kept: &'a str,
    pub skipped: usize,
}

pub(crate) fn hr_line(width: u16, style: Style) -> Line<'static> {
    Line::from(Span::styled(render::hr_text(width), style))
}

fn prefix_span(prefix: &str, style: Style) -> Span<'static> {
    Span::styled(prefix.to_owned(), style.add_modifier(Modifier::BOLD))
}

/// Returns `Line::default()` when the prefix is empty so callers can use it
/// as a blank first line without an empty styled span sneaking in.
fn prefix_line(prefix: &str, style: Style) -> Line<'static> {
    if prefix.is_empty() {
        Line::default()
    } else {
        Line::from(prefix_span(prefix, style))
    }
}

/// Inline block kinds (paragraph, heading, list) share line 1 with their
/// prefix. Standalone kinds (code, table, hr) and quotes need a separate leader
/// line.
pub(crate) fn shares_line_with_prefix(line: &RLine) -> bool {
    matches!(
        line.kind,
        LineKind::Paragraph | LineKind::Heading | LineKind::ListItem | LineKind::Blank
    ) && line
        .spans
        .first()
        .is_none_or(|s| s.style != StyleToken::QuoteBar)
}

pub fn plain_lines(
    text: &str,
    prefix: &str,
    text_style: Style,
    prefix_style: Style,
) -> Vec<Line<'static>> {
    let text = text.trim_start_matches('\n');
    let mut lines: Vec<Line<'static>> = Vec::new();
    let mut first_line = true;

    for line in text.split('\n') {
        let mut spans: Vec<Span<'static>> = Vec::new();
        if first_line {
            if !prefix.is_empty() {
                spans.push(prefix_span(prefix, prefix_style));
            }
            first_line = false;
        }
        spans.push(Span::styled(line.to_owned(), text_style));
        lines.push(Line::from(spans));
    }

    if lines.is_empty() {
        lines.push(prefix_line(prefix, prefix_style));
    }

    lines
}

/// Paint semantic lines into ratatui lines, splicing the prefix onto
/// the first line (or as a standalone leader for non-inline blocks).
pub(crate) fn paint_semantic(
    semantic: &[RLine],
    prefix: &str,
    text_style: Style,
    prefix_style: Style,
) -> Vec<Line<'static>> {
    #[cfg(test)]
    PAINTED.set(PAINTED.get() + 1);
    let t = theme::current();
    let mut lines: Vec<Line<'static>> = semantic
        .iter()
        .map(|l| paint_line(l, text_style, &t))
        .collect();

    if lines.is_empty() {
        lines.push(prefix_line(prefix, prefix_style));
        return lines;
    }

    if shares_line_with_prefix(&semantic[0]) {
        if !prefix.is_empty() {
            lines[0].spans.insert(0, prefix_span(prefix, prefix_style));
        }
    } else if !prefix.is_empty() {
        lines.insert(0, prefix_line(prefix, prefix_style));
    }

    lines
}

pub fn text_to_lines(
    text: &str,
    prefix: &str,
    text_style: Style,
    prefix_style: Style,
    width: u16,
    max_line_bytes: Option<usize>,
) -> Vec<Line<'static>> {
    let (_, semantic) = render_message(text, width, max_line_bytes);
    paint_semantic(&semantic, prefix, text_style, prefix_style)
}

/// The lines of a message before they are painted, and the text they are drawn from,
/// in which long lines can be cut.
pub(crate) fn render_message(
    text: &str,
    width: u16,
    max_line_bytes: Option<usize>,
) -> (Cow<'_, str>, Vec<RLine>) {
    let text = match max_line_bytes {
        Some(limit) => render::truncate_long_lines_at(text, limit),
        None => Cow::Borrowed(text),
    };
    let lines = render::Renderer::unwrapped().render(&text, width);
    (text, lines)
}

pub struct TruncatedOutput<'a> {
    pub kept: Cow<'a, str>,
    pub skipped: usize,
}

pub fn truncate_output(text: &str, max: usize) -> TruncatedOutput<'_> {
    let tr = truncate_lines(text, max);
    TruncatedOutput {
        kept: render::truncate_long_lines(tr.kept),
        skipped: tr.skipped,
    }
}

/// Keeps the head. Tools that want tail truncation do it in Lua instead
/// (ToolView `keep = "tail"`).
pub fn truncate_lines(s: &str, max: usize) -> Truncated<'_> {
    let Some((i, _)) = s.match_indices('\n').nth(max.saturating_sub(1)) else {
        return Truncated {
            kept: s,
            skipped: 0,
        };
    };
    let tail = &s[i..];
    let newlines = tail.matches('\n').count();
    let has_content = tail.bytes().any(|b| b != b'\n');
    let result = Truncated {
        kept: &s[..i],
        skipped: if has_content { newlines } else { 0 },
    };
    if result.skipped > 0 && !should_truncate(result.skipped) {
        return Truncated {
            kept: s,
            skipped: 0,
        };
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::{InMemoryThemesProvider, ThemesProvider};
    use makima_markdown::render::CODE_BAR;
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use ratatui::style::Color;
    use ratatui::widgets::{Paragraph, Widget};
    use test_case::test_case;

    const TEST_WIDTH: u16 = 80;
    const STYLED_THEME: &str = "dracula";

    fn text_to_lines(
        text: &str,
        prefix: &str,
        text_style: Style,
        prefix_style: Style,
        width: u16,
    ) -> Vec<Line<'static>> {
        super::text_to_lines(text, prefix, text_style, prefix_style, width, None)
    }

    fn lines_text(lines: &[Line<'_>]) -> Vec<String> {
        lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect()
    }

    fn find_span<'a>(lines: &'a [Line<'_>], needle: &str) -> &'a Span<'a> {
        lines
            .iter()
            .flat_map(|l| &l.spans)
            .find(|s| s.content == needle)
            .unwrap_or_else(|| panic!("span {needle:?} not found in {:?}", lines_text(lines)))
    }

    #[test_case("# hello", "hello", |t| t.heading.fg, Modifier::empty() ; "heading")]
    #[test_case("**bold**", "bold", |t| t.bold.fg, Modifier::BOLD ; "bold")]
    #[test_case("*italic*", "italic", |t| t.italic.fg, Modifier::ITALIC ; "italic")]
    #[test_case("***bold italic***", "bold italic", |t| t.bold.fg, Modifier::BOLD | Modifier::ITALIC ; "bold_italic_keeps_bold_style")]
    #[test_case("~~struck~~", "struck", |t| t.strikethrough.fg, Modifier::CROSSED_OUT ; "strikethrough")]
    #[test_case("## ***hi***", "hi", |t| t.heading.fg, Modifier::BOLD | Modifier::ITALIC ; "heading_emphasis_keeps_heading_color")]
    #[test_case("## foo `bar`", "bar", |t| t.inline_code.fg, Modifier::empty() ; "heading_inline_code_uses_code_color")]
    #[test_case("[docs](https://x.y)", "docs", |t| t.link.fg, Modifier::empty() ; "link")]
    #[test_case("[docs](https://x.y)", "(https://x.y)", |t| t.tool_dim.fg, Modifier::empty() ; "link_target")]
    #[test_case("see **https://x.y**", "https://x.y", |t| t.link.fg, Modifier::BOLD ; "bold_bare_url")]
    #[test_case("**a `code` b**", "code", |t| t.inline_code.fg, Modifier::BOLD ; "inline_code_inside_bold_keeps_bold")]
    fn inline_span_uses_theme_style(
        input: &str,
        needle: &str,
        expected_fg: fn(&Theme) -> Option<Color>,
        modifiers: Modifier,
    ) {
        let _guard = theme::theme_test_guard();
        InMemoryThemesProvider::bundled()
            .install(STYLED_THEME)
            .unwrap();
        let style = Style::default();
        let lines = text_to_lines(input, "", style, style, TEST_WIDTH);
        let span = find_span(&lines, needle);
        assert_eq!(span.style.fg, expected_fg(&theme::current()));
        assert!(span.style.add_modifier.contains(modifiers));
    }

    #[test]
    fn code_block_emits_code_bar_with_theme_color() {
        let _guard = theme::theme_test_guard();
        let style = Style::default();
        let lines = text_to_lines("```\nhello\n```", "", style, style, TEST_WIDTH);
        let bar = lines
            .iter()
            .flat_map(|l| &l.spans)
            .find(|s| s.content.as_ref() == CODE_BAR)
            .expect("code bar span");
        assert_eq!(bar.style, theme::current().code_gutter);
    }

    #[test]
    fn list_marker_uses_list_marker_style() {
        let _guard = theme::theme_test_guard();
        let style = Style::default();
        let lines = text_to_lines("- item", "", style, style, TEST_WIDTH);
        let marker = lines[0]
            .spans
            .iter()
            .find(|s| s.style == theme::current().list_marker)
            .expect("list marker span");
        assert_eq!(marker.content, "• ");
    }

    #[test_case("hello", "p> hello"           ; "paragraph_inline")]
    #[test_case("# title", "p> title"         ; "heading_inline")]
    #[test_case("- item", "p> • item"         ; "list_inline")]
    fn prefix_inlined_on_first_line_blocks(input: &str, expected: &str) {
        let style = Style::default();
        let lines = text_to_lines(input, "p> ", style, style, TEST_WIDTH);
        assert_eq!(lines_text(&lines)[0], expected);
    }

    #[test]
    fn prefix_emits_standalone_line_for_code_block() {
        let style = Style::default();
        let lines = text_to_lines("```\ncode\n```", "p> ", style, style, TEST_WIDTH);
        assert_eq!(lines[0].spans[0].content, "p> ");
    }

    #[test]
    fn prefix_emits_standalone_line_for_table() {
        let style = Style::default();
        let input = "| a | b |\n| --- | --- |\n| 1 | 2 |";
        let lines = text_to_lines(input, "p> ", style, style, TEST_WIDTH);
        assert_eq!(lines[0].spans[0].content, "p> ");
    }

    #[test]
    fn prefix_emits_standalone_line_for_quote() {
        let style = Style::default();
        let lines = text_to_lines("> quoted", "p> ", style, style, TEST_WIDTH);
        assert_eq!(lines_text(&lines), ["p> ", "│ quoted"]);
    }

    #[test]
    fn empty_input_yields_single_prefix_line() {
        let style = Style::default();
        let lines = text_to_lines("", "p> ", style, style, TEST_WIDTH);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].spans[0].content, "p> ");
    }

    #[test]
    fn no_phantom_empty_bold_span_when_prefix_empty() {
        let style = Style::default();
        let lines = text_to_lines("hello", "", style, style, TEST_WIDTH);
        for span in &lines[0].spans {
            assert!(
                !(span.content.is_empty() && span.style.add_modifier.contains(Modifier::BOLD)),
                "phantom empty bold span: {:?}",
                lines[0].spans
            );
        }
    }

    #[test_case("a\nb\nc", 5, "a\nb\nc", 0     ; "under_limit")]
    #[test_case("a\nb\nc\nd", 2, "a\nb", 2     ; "over_limit_keeps_head")]
    fn truncate_lines_cases(input: &str, max: usize, expected_kept: &str, expected_skipped: usize) {
        let tr = truncate_lines(input, max);
        assert_eq!(tr.kept, expected_kept);
        assert_eq!(tr.skipped, expected_skipped);
    }

    #[test_case(
        "**bold** `code` ```fences```",
        &["p> **bold** `code` ```fences```"]
        ; "plain_ignores_all_markdown"
    )]
    #[test_case(
        "before\n```rust\nfn main() {}\n```\nafter",
        &["p> before", "```rust", "fn main() {}", "```", "after"]
        ; "plain_preserves_code_fences_literally"
    )]
    fn plain_content(input: &str, expected: &[&str]) {
        let base = Style::new().fg(ratatui::style::Color::Cyan);
        let lines = plain_lines(input, "p> ", base, base);
        assert_eq!(lines_text(&lines), expected);
    }

    #[test_case(5,  "click to expand"   ; "collapsed_shows_expand")]
    #[test_case(2,  "(2 lines)"         ; "collapsed_plural")]
    fn truncation_notice_text(count: usize, expected_substr: &str) {
        let notice = truncation_notice(count);
        assert!(
            notice.contains(expected_substr),
            "expected {expected_substr:?} in {notice:?}"
        );
    }

    #[test]
    fn table_border_uses_theme_table_border_style() {
        let _guard = theme::theme_test_guard();
        let style = Style::default();
        let input = "| a | b |\n| --- | --- |\n| 1 | 2 |";
        let lines = text_to_lines(input, "", style, style, TEST_WIDTH);
        let border_span = lines
            .iter()
            .flat_map(|l| &l.spans)
            .find(|s| {
                let c = s.content.as_ref();
                c.contains('╭') || c.contains('│')
            })
            .expect("box-drawing border span");
        assert_eq!(border_span.style, theme::current().table_border);
    }

    /// Cells are padded by the width that `makima-markdown` measures, so it has to be the
    /// width that ratatui draws.
    #[test_case("\u{26a0}\u{fe0f} partly"; "emoji_presentation")]
    #[test_case("\u{644}\u{627} \u{644}\u{627} \u{644}\u{627}"; "arabic_ligatures")]
    #[test_case("ﾃﾞｰﾀ ﾃﾞｰﾀ"; "halfwidth_sound_marks")]
    #[test_case("a\tb\tc"; "tabs")]
    fn table_borders_are_drawn_in_straight_columns(cell: &str) {
        const BORDERS: &str = "╭┬╮├┼┤╰┴╯│";
        let style = Style::default();
        let table = format!("| {cell} | b |\n|---|---|\n| a | {cell} |");
        for width in 17..40 {
            let lines = text_to_lines(&table, "", style, style, width);
            let area = Rect::new(0, 0, width, lines.len() as u16);
            let mut drawn = Buffer::empty(area);
            Paragraph::new(lines).render(area, &mut drawn);
            let mut rows = (0..area.height).map(|y| {
                (0..width)
                    .filter(|&x| BORDERS.contains(drawn[(x, y)].symbol()))
                    .collect::<Vec<_>>()
            });
            let top = rows.find(|borders| borders.len() == 3).unwrap();
            assert!(rows.all(|borders| borders == top), "{drawn:?}");
        }
    }

    #[test]
    fn horizontal_rule_uses_theme_style_and_fill_char() {
        let _guard = theme::theme_test_guard();
        let style = Style::default();
        let lines = text_to_lines("---", "", style, style, TEST_WIDTH);
        assert_eq!(lines.len(), 1);
        let hr = &lines[0].spans[0];
        assert_eq!(hr.style, theme::current().horizontal_rule);
        assert!(
            hr.content.chars().all(|c| c == '─'),
            "HR should be filled with ─ chars, got {:?}",
            hr.content
        );
    }

    #[test]
    fn prefix_on_hr_gets_standalone_leader_line() {
        let style = Style::default();
        let lines = text_to_lines("---", "p> ", style, style, TEST_WIDTH);
        assert_eq!(lines[0].spans[0].content, "p> ");
        assert!(
            lines[1].spans[0].content.chars().all(|c| c == '─'),
            "second line should be the HR"
        );
    }

    #[test]
    fn code_block_highlight_spans_have_rgb_color() {
        let style = Style::default();
        let lines = text_to_lines("```rust\nfn x() {}\n```", "", style, style, TEST_WIDTH);
        let code_spans: Vec<_> = lines
            .iter()
            .flat_map(|l| &l.spans)
            .filter(|s| {
                s.content.as_ref() != CODE_BAR && !s.content.is_empty() && s.content.as_ref() != "│"
            })
            .collect();
        let has_rgb = code_spans
            .iter()
            .any(|s| matches!(s.style.fg, Some(ratatui::style::Color::Rgb(_, _, _))));
        assert!(
            has_rgb,
            "expected at least one Rgb-colored span in code block, got: {:?}",
            code_spans
                .iter()
                .map(|s| (&s.content, s.style.fg))
                .collect::<Vec<_>>()
        );
    }
}
