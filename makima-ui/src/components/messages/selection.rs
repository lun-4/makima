use std::borrow::Cow;
use std::mem;
use std::ops::Range;

use super::segment::{RowName, Segment, SegmentCache};
use super::{
    DisplayMessage, IMAGE_PLACEHOLDER, is_image_only, message_prefix, message_style,
    visible_message_text,
};
use crate::components::DisplayRole;
use crate::components::scrollbar::saturating_u16;
use crate::markdown::{render_message, shares_line_with_prefix};
use crate::selection::{self, DocPos, LineBreaks, ScreenSelection, Selection};
use crate::wrap::total_rows;

use makima_lua::intent_tokens;
use makima_markdown::{Position, Selection as MarkdownSelection, starts_with_text};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::widgets::{Paragraph, Widget, Wrap};

/// Rows re-rendered per pass of the copy path. A `Cell` is 40 bytes, so at a
/// usual terminal width this holds the scratch buffer near a megabyte however
/// tall the selected segment is.
const COPY_CHUNK_ROWS: u32 = 256;
const PART_SEPARATOR: &str = "\n\n";

/// A segment the selection touches, with the selected rows counted from its top.
struct Selected<'a> {
    segment: &'a Segment,
    /// The first and last selected cell, both included.
    from: DocPos,
    to: DocPos,
    rows: Range<u32>,
}

fn selected_segments<'a>(
    cache: &'a SegmentCache,
    width: u16,
    sel: &Selection,
    msg_area: Rect,
) -> impl Iterator<Item = Selected<'a>> {
    let (doc_start, doc_end) = sel.normalized();
    let mut doc_row: u32 = 0;
    cache.segments().iter().filter_map(move |segment| {
        let seg_start = doc_row;
        let seg_end = doc_row + segment.height(width);
        doc_row = seg_end;

        if seg_end <= doc_start.row || seg_start > doc_end.row {
            return None;
        }

        let drawn = segment.drawn_height(width);
        let rel_start = doc_start.row.saturating_sub(seg_start).min(drawn);
        let rel_end = if doc_end.row + 1 >= seg_end {
            drawn
        } else {
            (doc_end.row + 1 - seg_start).min(drawn)
        };

        let left = msg_area.x.saturating_add(segment.indent);
        let start_col = if seg_start > doc_start.row {
            0
        } else {
            doc_start.col.saturating_sub(left)
        };
        let end_col = if seg_end < doc_end.row + 1 {
            segment.text_width(width).saturating_sub(1)
        } else {
            doc_end.col.saturating_sub(left)
        };

        Some(Selected {
            segment,
            from: DocPos {
                row: rel_start,
                col: start_col,
            },
            to: DocPos {
                row: rel_end.saturating_sub(1),
                col: end_col,
            },
            rows: rel_start..rel_end,
        })
    })
}

/// Copies the segments the selection spans as they are drawn. The streaming tail
/// lives past the cache, so text still arriving is not copyable.
pub(super) fn extract_selection_text(
    cache: &SegmentCache,
    viewport_width: u16,
    sel: &Selection,
    msg_area: Rect,
) -> String {
    let mut out = String::new();
    for selected in selected_segments(cache, viewport_width, sel, msg_area) {
        if !out.is_empty() {
            out.push('\n');
        }
        selected.append_drawn(selected.rows.clone(), viewport_width, &mut out);
    }
    out
}

/// Like [`extract_selection_text`], with the messages as Markdown.
///
/// The transcript is the outermost context. A selection inside one message leaves out
/// the prefix of the message, as it leaves out the `#` of a heading. Over several
/// messages every one keeps its prefix.
pub(super) fn extract_markdown(
    cache: &SegmentCache,
    messages: &[DisplayMessage],
    viewport_width: u16,
    sel: &Selection,
    msg_area: Rect,
) -> String {
    let mut parts: Vec<Part<'_>> = selected_segments(cache, viewport_width, sel, msg_area)
        .map(|selected| selected.part(messages, viewport_width))
        .filter(|part| !part.is_empty())
        .collect();
    let has_message = parts
        .iter()
        .any(|part| matches!(part, Part::Message { .. }));
    match parts.as_mut_slice() {
        [Part::Message { copy, .. }] => mem::take(copy),
        parts if has_message => {
            let parts: Vec<String> = parts.iter().map(Part::copy_with_prefix).collect();
            parts.join(PART_SEPARATOR)
        }
        _ => extract_selection_text(cache, viewport_width, sel, msg_area),
    }
}

enum Part<'a> {
    Message {
        message: SelectedMessage<'a>,
        /// The copy when the message is the only part.
        copy: String,
    },
    Drawn(String),
}

impl Part<'_> {
    fn is_empty(&self) -> bool {
        match self {
            Self::Message { copy, .. } => copy.is_empty(),
            Self::Drawn(text) => text.trim().is_empty(),
        }
    }

    fn copy_with_prefix(&self) -> String {
        match self {
            Self::Message { message, .. } => message.copy_with_prefix(),
            Self::Drawn(text) => text.trim_matches('\n').to_owned(),
        }
    }
}

struct SelectedMessage<'a> {
    prefix: String,
    text: Cow<'a, str>,
    selection: Option<MarkdownSelection>,
    /// Lines around the text that have no source, such as the rules of a plan.
    above: String,
    below: String,
}

impl<'a> SelectedMessage<'a> {
    /// All of `text`, however much of the message was selected.
    fn whole(prefix: &str, text: Cow<'a, str>, width: u16) -> Self {
        let (_, lines) = render_message(&text, width, None);
        let start = Position { line: 0, offset: 0 };
        let end = Position {
            line: lines.len().saturating_sub(1),
            offset: usize::MAX,
        };
        Self {
            prefix: prefix.to_owned(),
            selection: MarkdownSelection::new(&lines, &start, &end),
            text,
            above: String::new(),
            below: String::new(),
        }
    }

    fn copy(&self) -> String {
        let markdown = self.selection.as_ref().map(|s| s.copy(&self.text));
        self.between_drawn_lines(markdown)
    }

    fn copy_with_prefix(&self) -> String {
        let markdown = self.selection.clone().map(|selection| {
            let markdown = selection.in_document().copy(&self.text);
            if self.prefix.is_empty() || starts_with_text(&markdown) {
                format!("{}{markdown}", self.prefix)
            } else {
                format!("{}{PART_SEPARATOR}{markdown}", self.prefix.trim_end())
            }
        });
        self.between_drawn_lines(markdown)
    }

    fn between_drawn_lines(&self, markdown: Option<String>) -> String {
        let markdown = markdown.unwrap_or_default();
        let parts = [self.above.as_str(), &markdown, &self.below];
        let parts = parts.into_iter().filter(|part| !part.is_empty());
        parts.collect::<Vec<_>>().join("\n")
    }
}

impl Selected<'_> {
    fn part<'a>(&self, messages: &'a [DisplayMessage], width: u16) -> Part<'a> {
        match self.message(messages, width) {
            Some(message) => Part::Message {
                copy: message.copy(),
                message,
            },
            None => Part::Drawn(self.drawn(self.rows.clone(), width)),
        }
    }

    /// `None` if the segment shows something other than the Markdown of a message, such
    /// as a tool or the collapsed view of thinking.
    fn message<'a>(
        &self,
        messages: &'a [DisplayMessage],
        width: u16,
    ) -> Option<SelectedMessage<'a>> {
        let segment = self.segment;
        let Some(RowName::Message(index)) = segment.name else {
            return None;
        };
        let message = messages.get(index)?;
        let style = message_style(&message.role);
        if !style.use_markdown || message.result_preview.is_some() {
            return None;
        }
        let prefix = message_prefix(message, &style);
        if is_image_only(message) {
            let image =
                SelectedMessage::whole(prefix, IMAGE_PLACEHOLDER.into(), segment.layout_width);
            return Some(image);
        }
        let text = visible_message_text(message);
        // Its intent tokens are drawn in columns that the Markdown of the text does not have, so any
        // part of it stands for all of it, with the text that stands in for each token.
        if message.role == DisplayRole::User && intent_tokens(text).next().is_some() {
            let text = makima_client::plain(text, &message.references);
            return Some(SelectedMessage::whole(prefix, text, segment.layout_width));
        }
        let (text, lines) = render_message(text, segment.layout_width, style.max_line_bytes);

        // A plan has a rule above it. A prefix that does not share the first line has
        // one of its own.
        let above = usize::from(message.plan_path.is_some());
        let shares_line = lines.first().is_some_and(shares_line_with_prefix);
        let first = above + usize::from(!shares_line && !prefix.is_empty());
        let prefix_len = if shares_line { prefix.len() } else { 0 };
        let end = first + lines.len();
        let drawn = segment.lines().get(first..end)?;
        let is_same = drawn
            .iter()
            .zip(&lines)
            .enumerate()
            .all(|(i, (drawn, line))| {
                let prefix = if i == 0 && shares_line { prefix } else { "" };
                let text = line.spans.iter().flat_map(|span| span.text.chars());
                let drawn = drawn.spans.iter().flat_map(|span| span.content.chars());
                drawn.eq(prefix.chars().chain(text))
            });
        if !is_same {
            return None;
        }

        let position = |line: usize, offset: usize| match line.checked_sub(first) {
            Some(0) => Position {
                line: 0,
                offset: offset.saturating_sub(prefix_len),
            },
            Some(line) => Position { line, offset },
            None => Position { line: 0, offset: 0 },
        };
        let (from_line, from) = segment.grapheme_at(self.from.row, self.from.col, width)?;
        let (to_line, to) = segment.grapheme_at(self.to.row, self.to.col, width)?;
        Some(SelectedMessage {
            prefix: prefix.to_owned(),
            text,
            selection: MarkdownSelection::new(
                &lines,
                &position(from_line, from.start),
                &position(to_line, to.end),
            ),
            above: self.drawn_lines(0..above, width),
            below: self.drawn_lines(end..segment.lines().len(), width),
        })
    }

    /// The selection as seen from a buffer that holds only the rows of `chunk`.
    /// It takes whole rows where it goes on past either end.
    fn columns_in(&self, chunk: &Range<u32>, width: u16) -> ScreenSelection {
        let last_row = self.to.row.min(chunk.end - 1);
        ScreenSelection {
            start_row: saturating_u16(self.from.row.saturating_sub(chunk.start)),
            start_col: if self.from.row < chunk.start {
                0
            } else {
                self.from.col
            },
            end_row: saturating_u16(last_row.saturating_sub(chunk.start)),
            end_col: if self.to.row >= chunk.end {
                width.saturating_sub(1)
            } else {
                self.to.col
            },
        }
    }

    fn drawn_lines(&self, lines: Range<usize>, width: u16) -> String {
        let all = self.segment.lines();
        let start = total_rows(&all[..lines.start], width);
        let end = start + total_rows(&all[lines], width);
        self.drawn(start.max(self.rows.start)..end.min(self.rows.end), width)
    }

    fn drawn(&self, rows: Range<u32>, width: u16) -> String {
        let mut out = String::new();
        self.append_drawn(rows, width, &mut out);
        out
    }

    /// Only the selected rows are re-rendered, a chunk at a time. The cursor measures
    /// the segment once for all the chunks it hands out.
    fn append_drawn(&self, rows: Range<u32>, width: u16, out: &mut String) {
        let mut carry = selection::RowCarry::default();
        let text_width = self.segment.text_width(width);
        let mut walk = self.segment.rows_from(rows.start, width);
        while let Some((lines, chunk)) = walk.next_chunk(COPY_CHUNK_ROWS) {
            if chunk.start >= rows.end {
                break;
            }
            let area = Rect::new(0, 0, text_width, saturating_u16(chunk.end - chunk.start));
            let in_chunk = |row: u32| saturating_u16(row.saturating_sub(chunk.start));
            // A double width grapheme landing on the last column makes ratatui
            // write one past the area it wrapped to, so the scratch buffer
            // holds a spare column for that write. `area` keeps the real width,
            // which is what decides the wrap and the columns copied.
            let mut tmp = Buffer::empty(Rect {
                width: text_width.saturating_add(1),
                ..area
            });
            Paragraph::new(lines.to_vec())
                .wrap(Wrap { trim: false })
                .render(area, &mut tmp);

            // The chunk runs to a line boundary, so it can reach past the
            // selection on either side. `append_rows` clips to the rows this
            // buffer actually holds.
            selection::append_rows(
                &tmp,
                area,
                &self.columns_in(&chunk, text_width),
                in_chunk(rows.start)..in_chunk(rows.end),
                out,
                &LineBreaks::from_lines(lines, text_width),
                &mut carry,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::segment::{RowName, Segment};
    use super::super::{DisplayMessage, MessagesPanel, build_message_lines};
    use super::{COPY_CHUNK_ROWS, SegmentCache, extract_markdown, extract_selection_text};
    use crate::components::scrollbar::saturating_u16;
    use crate::components::{DisplayRole, IMAGE_PLACEHOLDER};
    use crate::markdown::text_to_lines;
    use crate::selection::{Selection, SelectionZone};
    use crate::theme::{self, InMemoryThemesProvider};
    use makima_config::UiConfig;
    use makima_lua::LuaPort;
    use makima_lua::test_support::EventHandleTestExt;
    use makima_markdown::render::CODE_BAR;
    use makima_providers::{ImageMediaType, ImageSource};
    use ratatui::layout::Rect;
    use ratatui::style::Style;
    use ratatui::text::{Line, Span};
    use std::sync::Arc;
    use test_case::test_case;

    /// What dragging the mouse over one whole segment copies.
    fn copy_whole_segment(lines: Vec<Line<'static>>, width: u16) -> String {
        let mut cache = SegmentCache::new();
        cache.push(Segment::drawn(None, lines));
        let last_row = cache
            .get(0)
            .expect("segment")
            .height(width)
            .saturating_sub(1);
        let last_row = saturating_u16(last_row);
        let area = Rect::new(0, 0, width, last_row.saturating_add(1));

        let mut sel = Selection::start(0, 0, area, SelectionZone::Messages, 0);
        sel.update(last_row, width, 0);
        extract_selection_text(&cache, width, &sel, area)
    }

    /// A stale segment can hold a line far wider than the terminal now is, and
    /// at two columns ratatui writes a double width grapheme one cell past the
    /// area it wrapped to. The scrape used to hand that write a buffer exactly
    /// as wide as the area, so releasing the mouse took the whole UI down.
    ///
    /// The last grapheme is the one ratatui shoved over the edge, so it is off
    /// screen and copying it back would not match what the user sees.
    #[test]
    fn copying_into_two_columns_gives_back_what_is_on_screen() {
        assert_eq!(
            copy_whole_segment(vec![Line::from("a\u{4f60}\u{597d}")], 2),
            "a\u{4f60}"
        );
    }

    #[test_case("> one two three four", "one two three four"; "word_wrap")]
    #[test_case("> abcdefghijklmnopqrst", "abcdefghijklmnopqrst"; "cut_through_word")]
    #[test_case(">> one two three\n> four", "one two three\nfour"; "nested")]
    #[test_case("> - one two three four", "• one two three four"; "list_indent")]
    #[test_case("> one\n>\n> two", "one\n\ntwo"; "blank_line")]
    #[test_case("> a\n> ```\n> abcdefghijklmn\n> ```", "a\n\nabcdefghijklmn"; "code_block")]
    #[test_case("> | a |\n> |---|", "╭───╮\n│ a │\n╰───╯"; "table_keeps_its_border")]
    #[test_case("- a\n  ```\n  bcdefghijklmn\n    o\n  ```", "• a\n\nbcdefghijklmn\n  o"; "code_block_in_list")]
    #[test_case("- a\n  > one two three", "• a\none two three"; "quote_in_list")]
    #[test_case("> - a\n>   ```\n>   bcdefghijklmn\n>   ```", "• a\n\nbcdefghijklmn"; "code_block_in_quoted_list")]
    #[test_case("- a\n  │\n  └ b", "• a\n  │\n  └ b"; "drawing_in_list")]
    #[test_case("> a\n> │\n> └ b", "a\n│\n└ b"; "drawing_in_quote")]
    #[test_case("```\nabcdefghij klm\n```", "abcdefghij klm"; "code_wrapped_before_a_space")]
    #[test_case("```md\none two three four\n```", "one two three four"; "nested_document")]
    #[test_case("```md\nabcdefghijklmn\n```", "abcdefghijklmn"; "nested_document_cut_through_word")]
    #[test_case("```md\n- one two three\n```", "• one two three"; "list_in_nested_document")]
    #[test_case("```md\n```\nabcdefghij k\n```\n```", "abcdefghij k"; "code_in_nested_document")]
    fn copying_drops_bars(text: &str, expected: &str) {
        const WIDTH: u16 = 12;
        let _guard = theme::theme_test_guard();
        let style = Style::default();
        let lines = text_to_lines(text, "", style, style, WIDTH, None);
        assert_eq!(copy_whole_segment(lines, WIDTH), expected);
    }

    /// In some themes code is drawn in the colour of the gutter, and only the bold of
    /// the bar tells a drawing in the code apart from it.
    #[test_case("│   └── a"; "drawing")]
    #[test_case("│"; "bar_alone")]
    #[test_case("│   │"; "bars_alone")]
    fn code_that_starts_with_a_bar_keeps_it(code: &str) {
        let _guard = theme::theme_test_guard();
        let theme = theme::current();
        let line = Line::from(vec![
            Span::styled(CODE_BAR, theme.code_bar()),
            Span::styled(code.to_owned(), theme.code_gutter),
        ]);
        assert_eq!(copy_whole_segment(vec![line], 40), code);
    }

    /// A resize leaves segments off screen wrapped for the old width.
    #[test_case("> ", "", 24, 12; "quote_narrower_now")]
    #[test_case("> ", "", 12, 24; "quote_wider_now")]
    #[test_case("```\n", "\n```", 24, 12; "code_narrower_now")]
    fn copying_a_stale_segment_keeps_its_spaces(
        open: &str,
        close: &str,
        wrapped_for: u16,
        width: u16,
    ) {
        const TEXT: &str = "abcdefghijklmnopqrstuvwxyz one two three";
        let _guard = theme::theme_test_guard();
        let style = Style::default();
        let text = format!("{open}{TEXT}{close}");
        let lines = text_to_lines(&text, "", style, style, wrapped_for, None);
        assert_eq!(copy_whole_segment(lines, width), TEXT);
    }

    /// Blank rows are held back until content follows them, and the first row
    /// copied never gets a newline in front. Both live in state that only
    /// survives if it is carried across a chunk boundary, and with this many
    /// lead lines the boundary falls right between the two blanks.
    #[test]
    fn blank_rows_survive_a_chunk_boundary() {
        const WIDTH: u16 = 40;
        const LEAD: usize = COPY_CHUNK_ROWS as usize - 1;

        let mut lines: Vec<Line<'static>> =
            (0..LEAD).map(|i| Line::from(format!("l{i}"))).collect();
        lines.push(Line::default());
        lines.push(Line::default());
        lines.push(Line::from("tail"));

        let body = (0..LEAD)
            .map(|i| format!("l{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            copy_whole_segment(lines, WIDTH),
            format!("{body}\n\n\ntail")
        );
    }

    /// Only the first and last row are cut to the selected columns, however many
    /// chunks lie between them.
    #[test_case(10, 20; "inside_the_first_chunk")]
    #[test_case(COPY_CHUNK_ROWS - 1, COPY_CHUNK_ROWS; "over_a_chunk_boundary")]
    #[test_case(COPY_CHUNK_ROWS + 1, 3 * COPY_CHUNK_ROWS + 1; "over_whole_chunks")]
    #[test_case(u16::MAX as u32 + 5, u16::MAX as u32 + 7; "past_u16_rows")]
    fn a_partial_selection_keeps_its_columns(first: u32, last: u32) {
        const WIDTH: u16 = 20;
        let mut cache = SegmentCache::new();
        let lines = (0..last + 10).map(|_| Line::from("abcdef")).collect();
        cache.push(Segment::drawn(None, lines));
        let height = saturating_u16(last - first + 1);
        let area = Rect::new(0, 0, WIDTH, height);
        let mut sel = Selection::start(0, 2, area, SelectionZone::Messages, first);
        sel.update(height - 1, 3, first);

        let mut expected = vec!["abcdef"; usize::from(height)];
        expected[0] = "cdef";
        expected[usize::from(height) - 1] = "abcd";
        assert_eq!(
            extract_selection_text(&cache, WIDTH, &sel, area),
            expected.join("\n")
        );
    }

    const TOOL: &str = "tool output";
    const IMAGE_DATA: &str = "dGVzdA==";

    /// A transcript laid out for one width, and then shown at another one.
    struct Transcript {
        cache: SegmentCache,
        messages: Vec<DisplayMessage>,
        width: u16,
    }

    impl Transcript {
        fn new(messages: Vec<DisplayMessage>, layout_width: u16, width: u16) -> Self {
            let mut cache = SegmentCache::new();
            for (i, message) in messages.iter().enumerate() {
                if i > 0 {
                    cache.push(Segment::spacer(i));
                }
                let lines =
                    build_message_lines(message, layout_width, super::super::mark::chip_end(false));
                let mut segment = Segment::drawn(Some(RowName::Message(i)), lines);
                segment.layout_width = layout_width;
                cache.push(segment);
            }
            Self {
                cache,
                messages,
                width,
            }
        }

        fn selection(&self, from: (u16, u16), to: (u16, u16)) -> (Selection, Rect) {
            let height = self.cache.total_height(self.width) as u16;
            let area = Rect::new(0, 0, self.width, height);
            let mut sel = Selection::start(from.0, from.1, area, SelectionZone::Messages, 0);
            sel.update(to.0, to.1, 0);
            (sel, area)
        }

        /// What dragging the mouse from one row and column to another copies.
        fn copy(&self, from: (u16, u16), to: (u16, u16)) -> String {
            let (sel, area) = self.selection(from, to);
            extract_markdown(&self.cache, &self.messages, self.width, &sel, area)
        }

        fn copy_drawn(&self, from: (u16, u16), to: (u16, u16)) -> String {
            let (sel, area) = self.selection(from, to);
            extract_selection_text(&self.cache, self.width, &sel, area)
        }

        fn copy_all(&self) -> String {
            let last_row = self.cache.total_height(self.width) as u16 - 1;
            self.copy((0, 0), (last_row, self.width))
        }
    }

    fn message(role: DisplayRole, label: &str, text: &str) -> DisplayMessage {
        let mut message = DisplayMessage::new(role, text.to_owned());
        message.label = Some(label.into());
        message
    }

    #[test_case("a **b**", "a **b**"; "text")]
    #[test_case("# a", "a"; "heading")]
    #[test_case("- a\n- b", "- a\n- b"; "list")]
    #[test_case("```rs\na\n```", "a"; "code")]
    #[test_case("> a", "> a"; "quote")]
    #[test_case("> a\n> │\n> └ b", "> a\n> │\n> └ b"; "drawing_in_quote")]
    fn one_message_is_copied_without_its_prefix(text: &str, expected: &str) {
        let _guard = theme::theme_test_guard();
        let messages = vec![message(DisplayRole::Assistant, "bot> ", text)];
        assert_eq!(Transcript::new(messages, 40, 40).copy_all(), expected);
    }

    #[test_case("a **b**", "bot> a **b**"; "text")]
    #[test_case("# a", "bot>\n\n# a"; "heading")]
    #[test_case("- a\n- b", "bot>\n\n- a\n- b"; "list")]
    #[test_case("```rs\na\n```", "bot>\n\n```rs\na\n```"; "code")]
    #[test_case("> a", "bot>\n\n> a"; "quote")]
    fn several_messages_keep_their_prefixes(text: &str, expected: &str) {
        let _guard = theme::theme_test_guard();
        let messages = vec![
            message(DisplayRole::User, "you> ", "hi *there*"),
            message(DisplayRole::Assistant, "bot> ", text),
        ];
        let transcript = Transcript::new(messages, 40, 40);
        assert_eq!(
            transcript.copy_all(),
            format!("you> hi *there*\n\n{expected}")
        );
    }

    #[test_case(true => "**a**"; "as_markdown")]
    #[test_case(false => "bot> a"; "as_drawn")]
    fn the_setting_decides_how_messages_are_copied(copy_markdown: bool) -> String {
        let _guard = theme::theme_test_guard();
        let config = UiConfig {
            copy_markdown,
            ..UiConfig::default()
        };
        let themes = Arc::new(InMemoryThemesProvider::bundled());
        let mut panel = MessagesPanel::new(config, LuaPort::disconnected_for_test(), themes);
        panel.push(message(DisplayRole::Assistant, "bot> ", "**a**"));
        panel.rebuild_line_cache();
        let area = Rect::new(0, 0, panel.viewport_width, 1);
        let mut sel = Selection::start(0, 0, area, SelectionZone::Messages, 0);
        sel.update(0, area.width, 0);
        panel.extract_selection_text(&sel, area)
    }

    #[test]
    fn part_of_the_first_message_keeps_its_prefix_too() {
        let _guard = theme::theme_test_guard();
        let messages = vec![
            message(DisplayRole::User, "you> ", "one two"),
            message(DisplayRole::Assistant, "bot> ", "three four"),
        ];
        let transcript = Transcript::new(messages, 40, 40);
        assert_eq!(transcript.copy((0, 9), (2, 9)), "you> two\n\nbot> three");
    }

    #[test]
    fn tools_are_copied_as_drawn_between_messages() {
        let _guard = theme::theme_test_guard();
        let messages = vec![message(DisplayRole::Assistant, "bot> ", "- a")];
        let mut transcript = Transcript::new(messages, 40, 40);
        transcript.cache.push(Segment::spacer(1));
        let tool = Segment::drawn(Some(RowName::Call(TOOL.into())), vec![Line::from(TOOL)]);
        transcript.cache.push(tool);
        assert_eq!(transcript.copy_all(), format!("bot>\n\n- a\n\n{TOOL}"));
        assert_eq!(transcript.copy((3, 0), (3, 39)), TOOL);
    }

    #[test]
    fn images_are_copied_as_their_placeholder() {
        let _guard = theme::theme_test_guard();
        let mut image = message(DisplayRole::User, "you> ", IMAGE_PLACEHOLDER);
        let source = ImageSource::new(ImageMediaType::Png, Arc::from(IMAGE_DATA));
        image.images.push(source);
        let alone = Transcript::new(vec![image.clone()], 40, 40);
        assert_eq!(alone.copy_all(), IMAGE_PLACEHOLDER);
        let messages = vec![image, message(DisplayRole::Assistant, "bot> ", "a")];
        assert_eq!(
            Transcript::new(messages, 40, 40).copy_all(),
            format!("you> {IMAGE_PLACEHOLDER}\n\nbot> a")
        );
    }

    #[test]
    fn lines_without_a_source_are_copied_as_drawn() {
        let _guard = theme::theme_test_guard();
        let mut annotated = message(DisplayRole::User, "you> ", "**a**");
        annotated.annotation = Some("note".into());
        let mut plan = message(DisplayRole::Assistant, "", "# b");
        plan.plan_path = Some("plan.md".into());
        assert_eq!(
            Transcript::new(vec![annotated], 40, 40).copy_all(),
            "**a**\nnote"
        );
        let plan = Transcript::new(vec![plan], 4, 40);
        assert!(plan.copy_all().starts_with("────\nb\n────\n\nplan.md\n"));
    }

    #[test]
    fn collapsed_thinking_is_copied_as_drawn() {
        let _guard = theme::theme_test_guard();
        let messages = vec![message(DisplayRole::Thinking, "thinking> ", "**a**")];
        let mut transcript = Transcript::new(messages, 40, 40);
        let segment = transcript.cache.get_mut(0).unwrap();
        segment.set_message_lines(vec![Line::from("thinking> ... (9 lines)")], 40);
        assert_eq!(transcript.copy_all(), "thinking> ... (9 lines)");
    }

    /// "你" is drawn in the columns 0 and 1, and "好" in 2 and 3.
    #[test_case(0, 0 => "你"; "first_half")]
    #[test_case(1, 1 => "你"; "second_half")]
    #[test_case(1, 2 => "你好"; "from_half_to_half")]
    #[test_case(5, 9 => ""; "past_the_end")]
    fn wide_characters_are_copied_whole(from: u16, to: u16) -> String {
        let _guard = theme::theme_test_guard();
        let messages = vec![message(DisplayRole::Assistant, "", "你好")];
        Transcript::new(messages, 10, 10).copy((0, from), (0, to))
    }

    const DOCUMENT: &str = "Ab **cde fgh** `ij kl`\n\n- m\n  - n *op*\n\n> q\n> r\n\n```\ns  t uvwxyz\n\tB\n```\n\n1. C\n   > D E";
    const SECOND_DOCUMENT: &str = "## αβ\n\nγ **δ** `ε`\n\n- ζ";

    fn one_message() -> Vec<DisplayMessage> {
        vec![message(DisplayRole::Assistant, "", DOCUMENT)]
    }

    /// The prefixes hold no letters. The first shares a line with its text, the second
    /// has one of its own.
    fn two_messages() -> Vec<DisplayMessage> {
        vec![
            message(DisplayRole::Assistant, "1> ", DOCUMENT),
            message(DisplayRole::Assistant, "2> ", SECOND_DOCUMENT),
        ]
    }

    /// Every letter of the documents occurs once, so the letters show what was copied.
    #[test_case(one_message(), 12, 12; "narrow")]
    #[test_case(one_message(), 30, 30; "wide")]
    #[test_case(one_message(), 30, 9; "narrower_now")]
    #[test_case(one_message(), 12, 30; "wider_now")]
    #[test_case(two_messages(), 12, 12; "two_narrow_messages")]
    #[test_case(two_messages(), 30, 9; "two_messages_narrower_now")]
    fn any_drag_copies_the_letters_it_covers(
        messages: Vec<DisplayMessage>,
        layout_width: u16,
        width: u16,
    ) {
        let _guard = theme::theme_test_guard();
        let transcript = Transcript::new(messages, layout_width, width);
        let height = transcript.cache.total_height(width) as u16;
        let letters =
            |text: &str| -> String { text.chars().filter(|c| c.is_alphabetic()).collect() };
        let mut rng = fastrand::Rng::with_seed(0xC0FFEE);
        for _ in 0..2_000 {
            let mut cell = || (rng.u16(..height), rng.u16(..width));
            let (a, b) = (cell(), cell());
            let (from, to) = (a.min(b), a.max(b));
            let copied = transcript.copy(from, to);
            let drawn = transcript.copy_drawn(from, to);
            assert_eq!(
                letters(&copied),
                letters(&drawn),
                "{from:?} to {to:?}: {copied:?}"
            );
        }
    }
}
