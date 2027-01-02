//! Copies a selection of drawn text as Markdown.
//!
//! What is copied depends on the innermost context that holds the whole selection: the
//! document, a quote or list item, the text of one block, a table cell, a code block or
//! a code span. Markup inside that context is kept, also where it is only partly
//! selected. The markup of the context itself, and of everything around it, is left out.
//! Bold, italics, strikethrough and links are no contexts but belong to the text, so they
//! are always kept. Only the URL of a link is a context, so that it can be copied alone.

use std::iter;
use std::ops::Range;

use pulldown_cmark::{Event, Tag, TagEnd};

use crate::mask::mask;
use crate::nested::{Nested, holds_document};
use crate::parse::{ESCAPED_PIPE, code_in_span, events, has_url, link_target, parse};
use crate::render::{Line, Source, rendered_text};
use crate::{Block, InlineLine, InlineSpan, Row, SpanKind, code_lines, split_fence};

const CODE_INDENT: &str = "    ";
const QUOTE_MARKER: &str = "> ";

/// A place in drawn text, with `offset` in bytes from the start of the line. It must not be
/// inside a character.
#[derive(Clone, Debug)]
pub struct Position {
    pub line: usize,
    pub offset: usize,
}

/// The source of a part of the drawn text.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    range: Range<usize>,
    /// The context can be this many quotes and list items deep. One that is less deep
    /// than the text means that the selection starts at a marker.
    max_depth: usize,
}

impl Selection {
    /// `None` if there is only padding, borders or the like between the two places.
    pub fn new(lines: &[Line], from: &Position, to: &Position) -> Option<Self> {
        let mut selection: Option<Self> = None;
        let mut max_depth = None;
        for (i, line) in lines.iter().enumerate().take(to.line + 1).skip(from.line) {
            let first = if i == from.line { from.offset } else { 0 };
            let last = if i == to.line { to.offset } else { usize::MAX };
            let mut offset = 0;
            for span in &line.spans {
                let len = span.text.len();
                let start = first.saturating_sub(offset);
                let end = last.saturating_sub(offset).min(len);
                offset += len;
                if start >= end {
                    continue;
                }
                let range = match span.source.slice(start..end, len) {
                    Source::None => continue,
                    Source::Marker { depth, start } => {
                        max_depth.get_or_insert(depth);
                        match start {
                            // Later on, a marker counts only if text follows it.
                            Some(start) if selection.is_none() => start..start + 1,
                            _ => continue,
                        }
                    }
                    Source::Text(range) => range,
                };
                let max_depth = *max_depth.get_or_insert(usize::MAX);
                let range = selection.map_or(range.clone(), |selection| {
                    selection.range.start.min(range.start)..selection.range.end.max(range.end)
                });
                selection = Some(Self { range, max_depth });
            }
        }
        selection
    }

    /// The same text as part of a whole document, so that all of its markup is kept.
    pub fn in_document(self) -> Self {
        Self {
            max_depth: 0,
            ..self
        }
    }

    /// `text` is what the drawn lines were rendered from.
    pub fn copy(&self, text: &str) -> String {
        let text = rendered_text(text);
        let copier = Copier::new(text, self.range.clone(), 0);
        copier.copy(&parse(text), self.max_depth).join("\n")
    }
}

/// Whether Markdown can follow other text on its line and is still read the same.
pub fn starts_with_text(markdown: &str) -> bool {
    matches!(parse(markdown).first(), None | Some(Block::Line(_)))
}

/// The delimiters of emphasis, a code span or a link.
struct Formatting {
    open: Range<usize>,
    close: Range<usize>,
    /// Code or a URL. Alone, it is copied without any formatting.
    verbatim: Range<usize>,
}

fn formatting(text: &str) -> Vec<Formatting> {
    let mut found: Vec<Formatting> = Vec::new();
    let mut links = Vec::new();
    // Where the text of a link ends.
    let mut inner_end = 0;
    for (event, range) in events(&mask(text)) {
        let mut add = |inner: Range<usize>, verbatim| {
            found.push(Formatting {
                open: range.start..inner.start,
                close: inner.end..range.end,
                verbatim,
            });
        };
        match &event {
            Event::Code(_) => {
                let code = code_in_span(text, range.clone());
                add(code.clone(), code);
            }
            Event::Start(Tag::Strong | Tag::Strikethrough) => {
                add(range.start + 2..range.end - 2, 0..0);
            }
            Event::Start(Tag::Emphasis) => add(range.start + 1..range.end - 1, 0..0),
            Event::Start(Tag::Link { link_type, .. }) if has_url(*link_type) => {
                inner_end = range.start + 1;
                add(inner_end..inner_end, 0..0);
                links.push(found.len() - 1);
            }
            Event::End(TagEnd::Link) => {
                let is_link = |&mut link: &mut usize| found[link].open.start == range.start;
                if let Some(link) = links.pop_if(is_link) {
                    let link = &mut found[link];
                    link.close = inner_end..range.end;
                    let target = link_target(text, link.open.end, link.close.clone());
                    link.verbatim = target.unwrap_or(link.open.end..inner_end);
                }
            }
            _ => {}
        }
        if !matches!(event, Event::Start(_)) {
            inner_end = range.end;
        }
    }
    found
}

struct Copier<'a> {
    text: &'a str,
    /// The selected source.
    range: Range<usize>,
    formatting: Vec<Formatting>,
    /// How many documents in code blocks are around `text`.
    documents: usize,
}

impl<'a> Copier<'a> {
    fn new(text: &'a str, range: Range<usize>, documents: usize) -> Self {
        Self {
            text,
            range,
            formatting: formatting(text),
            documents,
        }
    }

    /// The copier of the Markdown in a code block.
    fn nested<'b>(&self, nested: &'b Nested) -> Copier<'b> {
        let range = nested.inner_range(&self.range);
        Copier::new(&nested.text, range, self.documents + 1)
    }

    fn holds_document(&self, fence: &Range<usize>) -> bool {
        holds_document(&self.text[fence.clone()], self.documents)
    }

    /// The context can be `max_depth` containers deep.
    fn copy(&self, blocks: &[Block], max_depth: usize) -> Vec<String> {
        let mut context = self.selected(blocks);
        let mut depth = 0;
        while depth < max_depth {
            match context {
                [Block::Quote(inner) | Block::Item { blocks: inner, .. }] => {
                    context = self.selected(inner);
                    depth += 1;
                }
                [
                    Block::Code {
                        fence: Some(fence),
                        code,
                    },
                ] if self.holds_document(fence) => {
                    let nested = Nested::new(self.text, code);
                    let blocks = parse(&nested.text);
                    return self.nested(&nested).copy(&blocks, max_depth - depth - 1);
                }
                _ => break,
            }
        }
        let lines = (depth < max_depth)
            .then(|| self.inside_block(context))
            .flatten();
        lines.unwrap_or_else(|| self.blocks(context))
    }

    fn is_selected(&self, range: &Range<usize>) -> bool {
        range.start < self.range.end && self.range.start < range.end
    }

    fn selected<'b>(&self, blocks: &'b [Block]) -> &'b [Block] {
        let is_selected = |block: &Block| self.is_selected(&block_range(block));
        let first = blocks.iter().position(is_selected);
        let last = blocks.iter().rposition(is_selected);
        match (first, last) {
            (Some(first), Some(last)) => &blocks[first..=last],
            _ => &[],
        }
    }

    /// The text of a block without its markup, if the selection does not leave it.
    fn inside_block(&self, blocks: &[Block]) -> Option<Vec<String>> {
        let text_lines: Option<Vec<&InlineLine>> = blocks
            .iter()
            .map(|block| text_line(block).filter(|line| !line.range.is_empty()))
            .collect();
        let is_verbatim = self
            .formatting
            .iter()
            .any(|f| f.verbatim.start <= self.range.start && self.range.end <= f.verbatim.end);
        match (blocks, text_lines) {
            (_, Some(lines)) if is_verbatim => {
                let ranges = lines.into_iter().map(|line| &line.range);
                Some(ranges.map(|range| self.part(range).to_owned()).collect())
            }
            ([Block::Heading { line, .. }], _) => Some(vec![self.line(&line.range)]),
            (blocks, Some(_)) if blocks.iter().all(|b| matches!(b, Block::Line(_))) => {
                Some(self.lines_of_text(blocks, false))
            }
            ([Block::Code { code, .. }], _) => Some(self.code(code)),
            ([Block::Table { rows, .. }], _) => {
                let mut cells = rows
                    .iter()
                    .flat_map(|row| &row.cells)
                    .map(|cell| cell_range(cell))
                    .filter(|cell| self.is_selected(cell));
                let (Some(cell), None) = (cells.next(), cells.next()) else {
                    return None;
                };
                let copied = if is_verbatim {
                    self.part(&cell).to_owned()
                } else {
                    self.line(&cell)
                };
                Some(vec![copied.replace(ESCAPED_PIPE, "|")])
            }
            _ => None,
        }
    }

    fn blocks(&self, blocks: &[Block]) -> Vec<String> {
        let blocks = self.selected(blocks);
        let mut lines = Vec::new();
        for run in blocks.chunk_by(|a, b| text_line(a).is_some() && text_line(b).is_some()) {
            match run {
                [Block::Rule(range)] => lines.push(self.text[range.clone()].trim_end().to_owned()),
                [Block::Code { fence, code }] => {
                    let Some(fence) = fence.clone() else {
                        let code = self.code(code);
                        lines.extend(code.iter().map(|line| format!("{CODE_INDENT}{line}")));
                        continue;
                    };
                    let holds_document = self.holds_document(&fence);
                    let fence = &self.text[fence];
                    lines.push(fence.to_owned());
                    if holds_document {
                        let nested = Nested::new(self.text, code);
                        lines.extend(self.nested(&nested).blocks(&parse(&nested.text)));
                    } else {
                        lines.extend(self.code(code));
                    }
                    lines.push(split_fence(fence).0.to_owned());
                }
                [
                    Block::Table {
                        separator,
                        rows,
                        header_end,
                    },
                ] => lines.extend(self.table(separator, rows, *header_end)),
                [Block::Quote(inner)] => {
                    lines.extend(nest(self.blocks(inner), QUOTE_MARKER, QUOTE_MARKER));
                }
                [Block::Item { marker, blocks }] => {
                    let bullet = &self.text[marker.range.clone()];
                    let mut marker = marker.text(self.text, bullet);
                    let indent = " ".repeat(marker.len());
                    if let Some(checkbox) = checkbox(blocks) {
                        marker.push_str(&self.text[checkbox.range.clone()]);
                        marker.push(' ');
                    }
                    lines.extend(nest(self.blocks(blocks), &marker, &indent));
                }
                text => lines.extend(self.lines_of_text(text, true)),
            }
        }
        lines
    }

    fn lines_of_text(&self, blocks: &[Block], with_markup: bool) -> Vec<String> {
        let mut copied: Vec<String> = Vec::new();
        let mut before: Option<&InlineLine> = None;
        let mut lines = blocks.iter().peekable();
        while let Some(block) = lines.next() {
            let Some(line) = text_line(block) else {
                continue;
            };
            // Lines broken by a `<br>` are still one line in the source.
            let continues =
                before.is_some_and(|b| !self.text[b.range.end..line.range.start].contains('\n'));
            let mut part = self.line(&line.range);
            let rest = &self.text[line.range.end..];
            if self.range.end > line.range.end {
                let next = lines.peek().and_then(|block| text_line(block));
                let end = rest.find('\n').unwrap_or(rest.len());
                let end = next.map_or(end, |next| end.min(next.range.start - line.range.end));
                part.push_str(&rest[..end]);
            }
            match (block, copied.last_mut()) {
                (_, Some(last)) if continues => last.push_str(&part),
                (Block::Heading { level, .. }, _) if with_markup => {
                    copied.push(format!("{} {part}", "#".repeat(*level)));
                }
                _ if with_markup => {
                    let is_first = copied.is_empty();
                    copied.push(self.as_text(part, line, is_first));
                }
                _ => copied.push(part),
            }
            before = Some(line);
        }
        copied
    }

    /// Escapes a line that would be read as something else where it is now, like the `- b`
    /// of `a - b`. In its paragraph it was text because of what was around it.
    fn as_text(&self, part: String, line: &InlineLine, is_first: bool) -> String {
        let reads_as_text = |line: &str| starts_with_text(&format!("{line}\n"));
        let is_cut = self.range.end < line.range.end;
        let is_moved = is_first || is_cut && reads_as_text(&self.text[line.range.clone()]);
        if !is_moved || reads_as_text(&part) {
            return part;
        }
        let part = part.trim_start();
        match part.find(|c: char| c.is_ascii_punctuation()) {
            Some(markup) if !reads_as_text(part) => {
                let (before, after) = part.split_at(markup);
                format!("{before}\\{after}")
            }
            _ => part.to_owned(),
        }
    }

    /// Whole rows, and always the header, without which there is no table.
    fn table(&self, separator: &Range<usize>, rows: &[Row], header_end: usize) -> Vec<String> {
        let (header, body) = rows.split_at(header_end);
        let body = body.iter().filter(|row| self.is_selected(&row.range));
        header
            .iter()
            .map(|row| &row.range)
            .chain(iter::once(separator).filter(|separator| !separator.is_empty()))
            .chain(body.map(|row| &row.range))
            .map(|range| self.text[range.clone()].to_owned())
            .collect()
    }

    fn code(&self, code: &[Range<usize>]) -> Vec<String> {
        let lines = code_lines(self.text, code);
        lines
            .iter()
            .filter(|line| self.is_selected(line))
            .map(|line| self.part(line).to_owned())
            .collect()
    }

    fn part(&self, range: &Range<usize>) -> &str {
        let start = self.range.start.max(range.start);
        let end = self.range.end.min(range.end).max(start);
        &self.text[start..end]
    }

    /// The selected part of a line of text. Formatting that is cut is opened or closed
    /// again, but not next to a blank, where its delimiters would be read as text.
    fn line(&self, range: &Range<usize>) -> String {
        let mut start = self.range.start.max(range.start);
        let mut end = self.range.end.min(range.end);
        if start >= end {
            return String::new();
        }
        if start > range.start {
            let part = &self.text[start..end];
            start = end - part.trim_start().len();
        }
        end = start + self.text[start..end].trim_end().len();
        if start == end {
            return String::new();
        }

        // A link that is cut in its URL is copied as a whole.
        let is_cut = |close: &Range<usize>| start < close.start && close.contains(&end);
        if self.range.end <= range.end
            && let Some(link) = self.formatting.iter().find(|f| is_cut(&f.close))
        {
            end = link.close.start;
        }

        let mut copied = String::new();
        if self.range.start >= range.start {
            for f in &self.formatting {
                if f.open.end <= start && start < f.close.start {
                    copied.push_str(&self.text[f.open.clone()]);
                }
            }
        }
        let is_verbatim = |at: usize| self.formatting.iter().any(|f| f.verbatim.contains(&at));
        if is_escaped(self.text, start) && !is_verbatim(start) {
            start -= 1;
        }
        copied.push_str(&self.text[start..end]);
        if self.range.end <= range.end {
            for f in self.formatting.iter().rev() {
                if f.open.end < end && end <= f.close.start {
                    copied.push_str(&self.text[f.close.clone()]);
                }
            }
        }
        copied
    }
}

fn is_escaped(text: &str, at: usize) -> bool {
    let before = &text[..at];
    let backslashes = before.len() - before.trim_end_matches('\\').len();
    backslashes % 2 == 1 && text[at..].starts_with(|c: char| c.is_ascii_punctuation())
}

fn text_line(block: &Block) -> Option<&InlineLine> {
    match block {
        Block::Line(line) | Block::Heading { line, .. } => Some(line),
        _ => None,
    }
}

fn checkbox(blocks: &[Block]) -> Option<&InlineSpan> {
    let span = blocks.first().and_then(text_line)?.spans.first()?;
    matches!(span.kind, SpanKind::Checkbox { .. }).then_some(span)
}

fn cell_range(cell: &[InlineLine]) -> Range<usize> {
    let start = cell.first().map_or(0, |line| line.range.start);
    start..cell.last().map_or(start, |line| line.range.end)
}

fn block_range(block: &Block) -> Range<usize> {
    let span = |ranges: &mut dyn Iterator<Item = Range<usize>>| {
        ranges
            .reduce(|all, range| all.start.min(range.start)..all.end.max(range.end))
            .unwrap_or_default()
    };
    match block {
        Block::Line(line) | Block::Heading { line, .. } => line.range.clone(),
        Block::Rule(range) => range.clone(),
        Block::Code { fence, code } => span(&mut fence.iter().chain(code).cloned()),
        Block::Table { rows, .. } => span(&mut rows.iter().map(|row| row.range.clone())),
        Block::Quote(blocks) => span(&mut blocks.iter().map(block_range)),
        Block::Item { marker, blocks } => {
            let marker = iter::once(marker.range.clone());
            span(&mut marker.chain(blocks.iter().map(block_range)))
        }
    }
}

/// Puts the marker of a container in front of its first line, and `indent` in front of
/// the others.
fn nest(lines: Vec<String>, marker: &str, indent: &str) -> Vec<String> {
    if lines.is_empty() {
        return vec![marker.trim_end().to_owned()];
    }
    let prefixes = iter::once(marker).chain(iter::repeat(indent));
    prefixes
        .zip(lines)
        .map(|(prefix, line)| match line.as_str() {
            "" => prefix.trim_end().to_owned(),
            line => format!("{prefix}{line}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Emphasis;
    use crate::render::{Renderer, StyleToken};
    use crate::test_documents::random_documents;
    use test_case::test_case;

    const NO_WRAP: u16 = 0;

    fn drawn(lines: &[Line]) -> String {
        let lines: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        lines.join("\n")
    }

    fn position(drawn: &str, at: usize) -> Position {
        let before = &drawn[..at];
        Position {
            line: before.matches('\n').count(),
            offset: at - before.rfind('\n').map_or(0, |newline| newline + 1),
        }
    }

    /// Copies the part `selected` of what `markdown` is drawn as.
    fn copy_drawn(markdown: &str, width: u16, selected: &str) -> String {
        let lines = Renderer::unwrapped().render(markdown, width);
        let drawn = drawn(&lines);
        let start = drawn.find(selected).unwrap_or_else(|| panic!("{drawn}"));
        let (from, to) = (start, start + selected.len());
        let selection = Selection::new(&lines, &position(&drawn, from), &position(&drawn, to));
        selection.map_or_else(String::new, |selection| selection.copy(markdown))
    }

    const CODE: &str = "run `cargo test` now";
    #[test_case(CODE, "cargo test", "cargo test"; "code")]
    #[test_case(CODE, "run cargo test", "run `cargo test`"; "code_and_the_word_before")]
    #[test_case(CODE, "n cargo te", "n `cargo te`"; "part_of_code_and_text")]
    #[test_case("a **word** b", "word", "**word**"; "bold_word")]
    #[test_case("a **word** b", "wo", "**wo**"; "half_a_bold_word")]
    #[test_case("a **word** b", "rd b", "**rd** b"; "end_of_a_bold_word")]
    #[test_case("**two words**", "two ", "**two**"; "no_blank_before_a_delimiter")]
    #[test_case("**a *b* c** ~~d~~", "b", "***b***"; "nested_emphasis")]
    #[test_case("**a *b* c** ~~d~~", "c d", "**c** ~~d~~"; "two_kinds")]
    #[test_case("**a\nb** c", "b c", "**b** c"; "bold_from_the_line_above")]
    #[test_case("\\*a\\* &amp; b", "*a* &amp;", "\\*a\\* &amp;"; "escapes_and_entities")]
    #[test_case("# Heading\n\ntext", "Heading", "Heading"; "heading")]
    #[test_case("# Heading\n\ntext", "Headi", "Headi"; "part_of_a_heading")]
    #[test_case("# Heading\n\ntext", "ing\n\nte", "# ing\n\nte"; "heading_and_paragraph")]
    #[test_case("a\n- item\n- b", "item", "item"; "item_from_its_text")]
    #[test_case("a\n- item\n- b", "• item", "- item"; "item_from_its_bullet")]
    #[test_case("a\n* item\n- b", "tem\n• b", "* tem\n- b"; "items")]
    #[test_case("a\n- item\n- b", "• item\n•", "- item"; "bullet_without_its_text")]
    #[test_case("- a\n  - b\n  - c", "b\n  • c", "- b\n- c"; "nested_items")]
    #[test_case("- a\n  - b\n  - c", "a\n  • b", "a\n- b"; "text_and_list_in_an_item")]
    #[test_case("- a\n  - b\n  - c\n- d", "c\n• d", "- - c\n- d"; "out_of_a_nested_list")]
    #[test_case("1. a\n1. b\n1. c", "2. b\n3. c", "2. b\n3. c"; "numbers_as_drawn")]
    #[test_case("- [ ] task\n- [x] b", "☐ task", "- [ ] task"; "task_from_its_box")]
    #[test_case("- [ ] task\n- [x] b", "task", "task"; "task_from_its_text")]
    #[test_case("- [ ] task\n- [x] b", "sk\n• ☑ b", "- [ ] sk\n- [x] b"; "tasks")]
    #[test_case("> a\n> b\n\nc", "a\n│ b", "a\nb"; "quote_from_its_text")]
    #[test_case("> a\n> b\n\nc", "│ b", "> b"; "quote_from_its_bar")]
    #[test_case("> a\nb\n\nc", "a\n│ b\n\nc", "> a\n> b\n\nc"; "quote_and_paragraph")]
    #[test_case("> a\n> > b\n> > c", "b\n│ │ c", "b\nc"; "nested_quote")]
    #[test_case("> a\n> > b\n> > c", "│ b", "> b"; "nested_quote_from_its_bar")]
    #[test_case("see - a\n\nb", "- a\n\nb", "\\- a\n\nb"; "text_that_would_become_a_list")]
    #[test_case("see - a\n\nb", "- a", "- a"; "text_alone_is_not_escaped")]
    #[test_case("a\n14. b\n\nc", "14. b\n\nc", "14\\. b\n\nc"; "line_that_would_become_a_list")]
    #[test_case("a\n      b\n\nc", "      b\n\nc", "b\n\nc"; "line_that_would_become_code")]
    #[test_case("a\n\n1.5 b", "a\n\n1.", "a\n\n1\\."; "cut_line_that_would_become_a_list")]
    #[test_case("a<br>b  \nc\\\nd", "a\nb\nc\nd", "a<br>b  \nc\\\nd"; "line_breaks")]
    #[test_case("a\n\n---\n\nb", "a\n\n────────────\n\nb", "a\n\n---\n\nb"; "rule")]
    fn copied_text(markdown: &str, selected: &str, expected: &str) {
        assert_eq!(copy_drawn(markdown, 12, selected), expected);
    }

    const FENCED: &str = "```rs\nlet a;\n\n  b();\n```\nafter";
    #[test_case(FENCED, "let a;\n│ \n│   b", "let a;\n\n  b"; "lines_of_code")]
    #[test_case(FENCED, "b();\n\nafter", "```rs\nb();\n```\nafter"; "code_and_paragraph")]
    #[test_case("- a\n  ```\n  b\n  ```\n- c", "b\n\n• c", "- ```\n  b\n  ```\n- c"; "code_in_a_list")]
    #[test_case("- a\n  ```\n  b\n   c\n  ```", "b\n  │  c", "b\n c"; "code_in_a_list_alone")]
    #[test_case("a\n\n    b\n\nc", "b\n\nc", "    b\n\nc"; "indented_code")]
    #[test_case("```\n\ta\tb\n```", "a  b", "a\tb"; "tabs")]
    #[test_case("```\nabcdefghijklmn\n```", "fghij\n│klm", "fghijklm"; "wrapped_code")]
    fn copied_code(markdown: &str, selected: &str, expected: &str) {
        assert_eq!(copy_drawn(markdown, 12, selected), expected);
    }

    const NESTED: &str = "a\n\n```md\n# B **c**\n\nd `e` f\n- g\n```";
    #[test_case(NESTED, "c", "**c**"; "bold")]
    #[test_case(NESTED, "B c", "B **c**"; "heading_text")]
    #[test_case(NESTED, "d e f", "d `e` f"; "code_span_and_text")]
    #[test_case(NESTED, "e", "e"; "code_span")]
    #[test_case(NESTED, "• g", "- g"; "item_from_its_bullet")]
    #[test_case(NESTED, "f\n│ • g", "f\n- g"; "text_and_item")]
    #[test_case(NESTED, "a\n\n│ B", "a\n\n```md\n# B\n```"; "text_and_document")]
    #[test_case("```md\none two three\n```", "two\n│ three", "two three"; "wrapped_text")]
    #[test_case("- x\n  ```md\n  **y** z\n  ```", "y z", "**y** z"; "in_a_list")]
    fn copied_nested_markdown(markdown: &str, selected: &str, expected: &str) {
        assert_eq!(copy_drawn(markdown, 12, selected), expected);
    }

    #[test]
    fn a_long_run_of_markdown_fences_keeps_the_stack() {
        const FENCES: usize = 5_000;
        let markdown = format!("{}x", "```md\n".repeat(FENCES));
        assert_eq!(copy_drawn(&markdown, NO_WRAP, "x"), "x");
    }

    const TABLE: &str = "| a | b |\n|:--|---|\n| c | `d\\|e` f |\n| g | h |\ni";
    #[test_case("d|e f", "`d|e` f"; "cell")]
    #[test_case("d|e", "d|e"; "code_in_a_cell")]
    #[test_case("c │ d", "| a | b |\n|:--|---|\n| c | `d\\|e` f |"; "cells")]
    #[test_case("h     │\n╰───┴───────╯\n\ni", "| a | b |\n|:--|---|\n| g | h |\ni"; "cell_and_text")]
    #[test_case("─┴─", ""; "border")]
    fn copied_table(selected: &str, expected: &str) {
        assert_eq!(copy_drawn(TABLE, 40, selected), expected);
    }

    /// Every letter occurs once, so that what is copied can be told apart.
    const DOCUMENTS: &[&str] = &[
        "Ab: **cd** `ef`.\ng *h*\n\n- i\n- **j** k\n\n  l\n  - [ ] m\n- n \\*o\\*\n\np",
        "## A `b` *c*\n\n1. d\n   ```\n   e;\n\n     f\n   ```\n2. g\n\n> h\n> - i\n>\n> **j\n> k** l\n\nm",
        "a <e> **`f` g** _h_ i~~j~~<br>k\n\n    l\n\n    m\n\n***n** o* \\_p_ q",
        "a **b**\n\n````md\nc **d** `e`\n\n- f\n  > *g*\n\n```\nh\n```\n````\n\ni",
    ];
    /// Here, the header of a table and the URL of a link are copied without being selected.
    const TABLES_AND_LINKS: &[&str] = &[
        "a [b *c*](d) ![e](f) **[g`h`](i \"j\")**\n- [k][l] <mn:o>\n\n[L]: p",
        "a\n\n| b | c |\n|---|---|\n| **d** e | `f` |\n| g<br>h | |\ni\n\n- j\n\n  | k |\n  |---|\n  | l |",
    ];

    /// Calls `check` with every selection of every document.
    fn each_selection(
        documents: &[&str],
        mut check: impl FnMut(&str, &[Line], &Position, &Position),
    ) {
        for document in documents {
            let lines = Renderer::unwrapped().render(document, NO_WRAP);
            let mut places = Vec::new();
            for (line, drawn) in lines.iter().enumerate() {
                let text: String = drawn.spans.iter().map(|s| s.text.as_str()).collect();
                let ends = text
                    .char_indices()
                    .map(|(offset, _)| offset)
                    .chain([text.len()]);
                places.extend(ends.map(|offset| Position { line, offset }));
            }
            for (i, from) in places.iter().enumerate() {
                for to in &places[i + 1..] {
                    check(document, &lines, from, to);
                }
            }
        }
    }

    /// The letters between two places and how they are drawn.
    fn letters(lines: &[Line], from: &Position, to: &Position) -> Vec<(char, Emphasis, bool)> {
        let mut letters = Vec::new();
        for (i, line) in lines.iter().enumerate().take(to.line + 1).skip(from.line) {
            let mut offset = 0;
            for span in &line.spans {
                for c in span.text.chars() {
                    let after_start = i > from.line || offset >= from.offset;
                    let before_end = i < to.line || offset < to.offset;
                    if after_start && before_end && c.is_alphabetic() {
                        let is_text = matches!(span.style, StyleToken::Text | StyleToken::Heading);
                        letters.push((c, span.emphasis, !is_text));
                    }
                    offset += c.len_utf8();
                }
            }
        }
        letters
    }

    fn all_letters(markdown: &str) -> Vec<(char, Emphasis, bool)> {
        let lines = Renderer::unwrapped().render(markdown, NO_WRAP);
        let start = Position { line: 0, offset: 0 };
        let end = Position {
            line: lines.len(),
            offset: 0,
        };
        letters(&lines, &start, &end)
    }

    #[test]
    fn copied_markdown_is_drawn_as_what_was_selected() {
        each_selection(DOCUMENTS, |document, lines, from, to| {
            let selection = Selection::new(lines, from, to);
            let selected = letters(lines, from, to);
            let in_document = selection.clone().map(|s| s.in_document().copy(document));
            let in_document = in_document.unwrap_or_default();
            assert_eq!(
                all_letters(&in_document),
                selected,
                "{in_document:?} from {document:?}"
            );

            // Code alone is copied without its markup, so it is not drawn as code again.
            let copied = selection.map_or_else(String::new, |s| s.copy(document));
            let is_code = selected.iter().all(|letter| letter.2);
            let mut drawn = all_letters(&copied);
            if is_code {
                let plain = |(c, ..): &(char, Emphasis, bool)| *c;
                assert!(
                    drawn.iter().map(plain).eq(selected.iter().map(plain)),
                    "{copied:?}"
                );
                drawn = selected.clone();
            }
            assert_eq!(drawn, selected, "{copied:?} from {document:?}");
        });
    }

    #[test]
    fn copied_tables_and_links_hold_what_was_selected() {
        each_selection(TABLES_AND_LINKS, |document, lines, from, to| {
            let selection = Selection::new(lines, from, to);
            let copied = selection.map_or_else(String::new, |s| s.copy(document));
            for (letter, ..) in letters(lines, from, to) {
                assert!(
                    copied.contains(letter),
                    "{letter} of {document:?} in {copied:?}"
                );
            }
        });
    }

    const LINK: &str = "a [b **c**](https://d.e/f) g";
    #[test_case(LINK, "b", "[b](https://d.e/f)"; "text")]
    #[test_case(LINK, "b c", "[b **c**](https://d.e/f)"; "all_of_its_text")]
    #[test_case(LINK, "c (htt", "[**c**](https://d.e/f)"; "cut_in_the_url")]
    #[test_case(LINK, "a b c (https://d.e/f) g", LINK; "with_text_around_it")]
    #[test_case(LINK, "https://d.e/f", "https://d.e/f"; "url")]
    #[test_case(LINK, "d.e/f) g", "d.e/f) g"; "url_and_text")]
    #[test_case("[https://a.b](https://a.b) c", "https://a.b", "https://a.b"; "shown_once")]
    #[test_case("[https://a.b](https://a.b) c", "b c", "[b](https://a.b) c"; "shown_once_and_text")]
    #[test_case("a <https://b.c> d", "https://b.c", "https://b.c"; "angle_brackets")]
    #[test_case("a <https://b.c> d", "a https://b.c", "a <https://b.c>"; "angle_brackets_and_text")]
    #[test_case("[a <bc:d> e](f) g", "a bc:d", "[a <bc:d>](f)"; "url_in_the_text")]
    #[test_case("a https://b.c/_d_ e", "b.c/_d_ e", "b.c/_d_ e"; "bare_url")]
    #[test_case("[a][b] c\n\n[b]: d", "a", "a"; "reference")]
    #[test_case("[a][b] c\n\n[b]: d", "a][b] c\n\n[b]: d", "a][b] c\n\n[b]: d"; "cut_reference")]
    #[test_case("- [a](b)\n- c", "a (b)\n• c", "- [a](b)\n- c"; "in_a_list")]
    #[test_case("|a|\n|-|\n|[b](c)|", "b", "[b](c)"; "in_a_cell")]
    fn copied_links(markdown: &str, selected: &str, expected: &str) {
        assert_eq!(copy_drawn(markdown, NO_WRAP, selected), expected);
    }

    /// Delimiters and the blanks in front of them can follow the last character.
    const CLOSING: &[char] = &['*', '`', '~', '_', ' ', '\n'];

    #[test]
    fn one_more_character_changes_nothing_else() {
        let mut before: Option<(Position, Position, String)> = None;
        each_selection(DOCUMENTS, |document, lines, from, to| {
            let selection = Selection::new(lines, from, to);
            // Where code and the text after it are selected, the context is another one.
            if letters(lines, from, to).iter().all(|letter| letter.2) {
                return;
            }
            let copied = selection.map_or_else(String::new, |s| s.copy(document));
            if let Some((last_from, last_to, last)) = &before
                && last_from.line == from.line
                && last_from.offset == from.offset
                && last_to.line == from.line
                && to.line == from.line
            {
                let kept = last.trim_end_matches(CLOSING);
                assert!(copied.starts_with(kept), "{last:?} and then {copied:?}");
            }
            before = Some((from.clone(), to.clone(), copied));
        });
    }

    #[test_case(|text| text.to_owned(); "as_they_are")]
    #[test_case(|text| format!("````md\n{text}\n````"); "in_a_markdown_block")]
    fn random_selections_lose_and_add_no_word(document: fn(&str) -> String) {
        let mut rng = fastrand::Rng::with_seed(0xC0FFEE);
        for (text, words) in random_documents() {
            let text = document(&text);
            let lines = Renderer::unwrapped().render(&text, NO_WRAP);
            let drawn = drawn(&lines);
            let mut place = || {
                let at = rng.usize(..=drawn.len());
                (0..=at)
                    .rev()
                    .find(|&at| drawn.is_char_boundary(at))
                    .unwrap_or(0)
            };
            let (a, b) = (place(), place());
            let (from, to) = (a.min(b), a.max(b));
            let selection = Selection::new(&lines, &position(&drawn, from), &position(&drawn, to));
            let Some(selection) = selection else {
                assert!(
                    !words
                        .iter()
                        .any(|word| drawn[from..to].contains(word.as_str()))
                );
                continue;
            };
            for copied in [selection.copy(&text), selection.in_document().copy(&text)] {
                let has_table = copied.contains("|-");
                for word in &words {
                    let is_selected = drawn[from..to].contains(word.as_str());
                    let is_language = drawn.find(word.as_str()).is_none();
                    let is_copied = copied.contains(word.as_str());
                    assert!(
                        is_copied || !is_selected,
                        "{word} of {text:?} is not in {copied:?}"
                    );
                    assert!(
                        is_selected || !is_copied || has_table || is_language,
                        "{word} of {text:?} is in {copied:?}"
                    );
                }
            }
        }
    }
}
