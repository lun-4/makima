use std::iter::Peekable;
use std::mem;
use std::ops::Range;

use pulldown_cmark::{CodeBlockKind, Event, LinkType, OffsetIter, Options, Parser, Tag, TagEnd};

use crate::mask::{is_line_break, mask};
use crate::url::next_url;
use crate::{Block, Emphasis, InlineLine, InlineSpan, Marker, Row, SpanKind};

/// Quotes and list items recurse, so a long run of markers must not set the stack depth.
const MAX_DEPTH: usize = 16;
const BLANKS: [char; 2] = [' ', '\t'];
const LINE_ENDS: [char; 2] = ['\n', '\r'];
const TAB_STOP: usize = 4;
/// With more blanks than this after a list marker, the item starts with indented code.
const MAX_MARKER_PADDING: usize = 4;
pub(crate) const ESCAPED_PIPE: &str = "\\|";

pub fn parse(text: &str) -> Vec<Block> {
    let masked = mask(text);
    let mut reader = Reader {
        text,
        masked: &masked,
        events: events(&masked).peekable(),
        cursor: 0,
        depth: 0,
        quotes: 0,
        column: 0,
        in_table: false,
    };
    reader.blocks(text.len())
}

/// Where parsing can start and gives the same blocks from there on: every block that is
/// not inside another one and has a blank line above it.
pub fn block_starts(text: &str) -> Vec<usize> {
    let mut starts = Vec::new();
    let mut depth = 0;
    for (event, range) in events(&mask(text)) {
        if depth == 0 {
            let start = line_start(text, range.start);
            let above = text[..start].lines().next_back().unwrap_or_default();
            if above.trim_matches(BLANKS).is_empty() {
                starts.push(start);
            }
        }
        match event {
            Event::Start(_) => depth += 1,
            Event::End(_) => depth -= 1,
            _ => {}
        }
    }
    starts
}

pub(crate) fn events(masked: &str) -> OffsetIter<'_> {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    Parser::new_ext(masked, options).into_offset_iter()
}

fn line_start(text: &str, offset: usize) -> usize {
    text[..offset].rfind('\n').map_or(0, |end| end + 1)
}

fn columns(text: &str) -> usize {
    text.chars().fold(0, |column, c| match c {
        '\t' => column + TAB_STOP - column % TAB_STOP,
        _ => column + 1,
    })
}

fn blanks(text: &str) -> usize {
    text.len() - text.trim_start_matches(BLANKS).len()
}

/// A reference has its URL elsewhere, often further down than the text has streamed in, so
/// it does not count as a link.
pub(crate) fn has_url(link: LinkType) -> bool {
    matches!(
        link,
        LinkType::Inline | LinkType::Autolink | LinkType::Email
    )
}

/// The part in parentheses of a link with its text from `start` to `close`, unless the text
/// is the URL already.
pub(crate) fn link_target(text: &str, start: usize, close: Range<usize>) -> Option<Range<usize>> {
    let url = text[close.clone()].strip_prefix("](")?.strip_suffix(')')?;
    (url != &text[start..close.start]).then_some(close.start + 1..close.end)
}

fn text_kind(links: &[usize]) -> SpanKind {
    if links.is_empty() {
        SpanKind::Text
    } else {
        SpanKind::Link
    }
}

/// A code span without its backticks, and without the blank on each side that is only
/// padding, as in "`` ` ``".
pub(crate) fn code_in_span(text: &str, range: Range<usize>) -> Range<usize> {
    let source = &text[range.clone()];
    let ticks = source.len() - source.trim_start_matches('`').len();
    let code = range.start + ticks..range.end - ticks;
    let inner = &text[code.clone()];
    if inner.starts_with(' ') && inner.ends_with(' ') && !inner.trim_matches(' ').is_empty() {
        code.start + 1..code.end - 1
    } else {
        code
    }
}

fn empty_line(start: usize) -> InlineLine {
    InlineLine {
        range: start..start,
        spans: Vec::new(),
    }
}

/// Where the source of the first event of a line starts. The range of an escaped
/// character leaves out its backslash.
fn inline_start(text: &str, event: &Range<usize>) -> usize {
    event.start - usize::from(text[..event.start].ends_with('\\'))
}

fn is_inline(event: &Event<'_>) -> bool {
    match event {
        Event::Start(tag) => is_inline_tag(tag.to_end()),
        Event::End(tag) => is_inline_tag(*tag),
        Event::Rule => false,
        _ => true,
    }
}

fn is_inline_tag(tag: TagEnd) -> bool {
    matches!(
        tag,
        TagEnd::Emphasis | TagEnd::Strong | TagEnd::Strikethrough | TagEnd::Link | TagEnd::Image
    )
}

struct Reader<'a> {
    text: &'a str,
    masked: &'a str,
    events: Peekable<OffsetIter<'a>>,
    /// Everything before it is in a block already, or is markup.
    cursor: usize,
    depth: usize,
    /// How many of the open containers are quotes.
    quotes: usize,
    /// Where the text of the innermost container starts on its line.
    column: usize,
    in_table: bool,
}

impl Reader<'_> {
    /// Reads the rest of a container that ends at `end`.
    fn blocks(&mut self, end: usize) -> Vec<Block> {
        let mut blocks = Vec::new();
        while let Some((event, range)) = self.events.peek() {
            if is_inline(event) {
                let start = inline_start(self.text, range);
                self.gap(start, &mut blocks);
                blocks.extend(self.paragraph(start).into_iter().map(Block::Line));
                continue;
            }
            let Some((event, range)) = self.events.next() else {
                break;
            };
            match event {
                Event::End(TagEnd::Paragraph) => continue,
                Event::End(_) => break,
                _ => self.gap(range.start, &mut blocks),
            }
            let can_nest = self.depth < MAX_DEPTH;
            match event {
                // Its text follows, as it does right in the item of a tight list.
                Event::Start(Tag::Paragraph) => {}
                Event::Start(Tag::Heading { level, .. }) => {
                    let start = match self.events.peek() {
                        Some((event, text)) if is_inline(event) => inline_start(self.text, text),
                        _ => range.start,
                    };
                    let lines = self.inline(vec![empty_line(start)]);
                    self.events.next();
                    self.cursor = range.end;
                    blocks.extend(lines.into_iter().map(|line| Block::Heading {
                        level: level as usize,
                        line,
                    }));
                }
                Event::Rule => {
                    self.cursor = range.end;
                    blocks.push(Block::Rule(range));
                }
                Event::Start(Tag::CodeBlock(kind)) => blocks.push(self.code_block(kind, range)),
                Event::Start(Tag::Table(_)) => self.table(range.end, &mut blocks),
                Event::Start(Tag::BlockQuote(_)) if can_nest => {
                    let marker_end = range.start + 1;
                    self.quotes += 1;
                    let column = self.column_of(marker_end) + 1;
                    blocks.push(Block::Quote(self.container(column, marker_end, range.end)));
                    self.quotes -= 1;
                }
                Event::Start(Tag::List(number)) if can_nest => {
                    self.list(number, range.start, &mut blocks);
                }
                // A container that is nested too deep is shown as written.
                _ => {
                    if matches!(event, Event::Start(_)) {
                        self.skip_to_end();
                    }
                    self.cursor = range.end;
                    let text = &self.text[range.clone()];
                    let mut lines = vec![empty_line(range.start)];
                    self.push_text(&mut lines, range.start..range.start + text.trim_end().len());
                    blocks.extend(lines.into_iter().map(Block::Line));
                }
            }
        }
        self.gap(end, &mut blocks);
        blocks
    }

    fn container(&mut self, column: usize, start: usize, end: usize) -> Vec<Block> {
        let outer = mem::replace(&mut self.column, column);
        self.depth += 1;
        self.cursor = start;
        let blocks = self.blocks(end);
        self.depth -= 1;
        self.column = outer;
        blocks
    }

    fn skip_to_end(&mut self) {
        let mut open = 1;
        while open > 0
            && let Some((event, _)) = self.events.next()
        {
            match event {
                Event::Start(_) => open += 1,
                Event::End(_) => open -= 1,
                _ => {}
            }
        }
    }

    /// Reads the source up to the next block, which has no events. That is blank lines,
    /// the markers of containers, and link reference definitions.
    fn gap(&mut self, to: usize, blocks: &mut Vec<Block>) {
        let Some(gap) = self.text.get(self.cursor..to) else {
            return;
        };
        for line in gap.split_inclusive('\n') {
            let start = self.cursor;
            let end = start + line.trim_end().len();
            self.cursor += line.len();
            let opens_line = line_start(self.text, start) == start;
            let indent = if opens_line {
                self.indent(start)
            } else {
                let text_start = start + blanks(line);
                text_start..text_start
            };
            if indent.end < end {
                let mut lines = vec![empty_line(indent.start)];
                self.push_text(&mut lines, indent.start..end);
                blocks.extend(lines.into_iter().map(Block::Line));
            } else if opens_line && line.ends_with('\n') {
                let line_end = start + line.trim_end_matches(LINE_ENDS).len();
                blocks.push(Block::Line(empty_line(line_end)));
            }
        }
    }

    fn list(&mut self, mut number: Option<u64>, start: usize, blocks: &mut Vec<Block>) {
        let indent = blanks(&self.text[start..]);
        while let Some((_, range)) = self
            .events
            .next_if(|(event, _)| matches!(event, Event::Start(Tag::Item)))
        {
            self.gap(range.start, blocks);
            blocks.push(self.item(indent, number, range));
            number = number.map(|number| number + 1);
        }
        self.events.next();
    }

    fn item(&mut self, indent: usize, number: Option<u64>, range: Range<usize>) -> Block {
        let source = self.text[range.start..].trim_start();
        let digits = source.len()
            - source
                .trim_start_matches(|c: char| c.is_ascii_digit())
                .len();
        let marker_end = self.text.len() - source.len() + digits + 1;
        let marker = Marker {
            indent,
            number,
            range: marker_end - digits - 1..marker_end,
        };

        let padding = blanks(&self.text[marker_end..]);
        let marker_column = self.column_of(marker_end);
        let text_column = self.column_of(marker_end + padding);
        let is_blank = self.text[marker_end + padding..].starts_with(LINE_ENDS);
        let column = if is_blank || text_column - marker_column > MAX_MARKER_PADDING {
            marker_column + 1
        } else {
            text_column
        };
        Block::Item {
            marker,
            blocks: self.container(column, marker_end, range.end),
        }
    }

    fn code_block(&mut self, kind: CodeBlockKind<'_>, range: Range<usize>) -> Block {
        let mut code = Vec::new();
        while let Some((_, piece)) = self
            .events
            .next_if(|(event, _)| matches!(event, Event::Text(_)))
        {
            // An empty one stands for the columns of a tab that the container did not use.
            code.push(if piece.is_empty() {
                piece.start - 1..piece.start
            } else {
                piece
            });
        }
        self.events.next();
        self.cursor = range.end;
        let fence = match kind {
            CodeBlockKind::Indented => None,
            CodeBlockKind::Fenced(_) => {
                let Some((fence, _)) = self.text[range.start..].split_once('\n') else {
                    // The fence is still streaming in, or is all there is.
                    let mut lines = vec![empty_line(range.start)];
                    self.push_text(&mut lines, range);
                    return Block::Line(lines.remove(0));
                };
                Some(range.start..range.start + fence.trim_end().len())
            }
        };
        Block::Code { fence, code }
    }

    fn table(&mut self, end: usize, blocks: &mut Vec<Block>) {
        let mut is_header = true;
        self.in_table = true;
        while let Some((_, range)) = self
            .events
            .next_if(|(event, _)| matches!(event, Event::Start(_)))
        {
            let mut cells = Vec::new();
            while let Some((_, cell)) = self
                .events
                .next_if(|(event, _)| matches!(event, Event::Start(_)))
            {
                self.cursor = cell.start;
                let start = cell.start + blanks(&self.text[cell]);
                cells.push(self.inline(vec![empty_line(start)]));
                self.events.next();
            }
            self.events.next();

            // Cells beyond the last column have no events. They stay in that column.
            let rest = self.text[self.cursor..range.end].trim_end();
            let rest = rest.strip_suffix('|').unwrap_or(rest).trim_end();
            if rest.contains(|c: char| c != '|' && !c.is_whitespace())
                && let Some(last) = cells.last_mut()
            {
                self.push_text(last, self.cursor..self.cursor + rest.len());
            }

            let has_pipe = self.masked[range.clone()].contains('|');
            let row_end = range.start + self.text[range.clone()].trim_end().len();
            let row = Row {
                range: range.start..row_end,
                cells,
            };
            match blocks.last_mut() {
                _ if mem::take(&mut is_header) => blocks.push(Block::Table {
                    separator: self.line_at(range.end),
                    rows: vec![row],
                    header_end: 1,
                }),
                Some(Block::Table { rows, .. }) if has_pipe => rows.push(row),
                _ if has_pipe => blocks.push(Block::Table {
                    separator: range.end..range.end,
                    rows: vec![row],
                    header_end: 0,
                }),
                // Text right below a table is not part of it.
                _ => blocks.extend(row.cells.into_iter().take(1).flatten().map(Block::Line)),
            }
        }
        self.in_table = false;
        self.events.next();
        self.cursor = end;

        // The first `|` of a row that is streaming in is not a row to the parser yet.
        let row_start = self.indent(end).end;
        if let Some(Block::Table { rows, .. }) = blocks.last_mut()
            && self.text[row_start..].trim_end() == "|"
            && let Some((_, next)) = self.events.peek()
            && next.start == row_start
        {
            rows.push(Row {
                range: row_start..self.text.len(),
                cells: vec![vec![empty_line(row_start)]],
            });
            self.events
                .next_if(|(event, _)| matches!(event, Event::Start(Tag::Paragraph)));
            self.inline(Vec::new());
        }
    }

    fn paragraph(&mut self, start: usize) -> Vec<InlineLine> {
        let indent = self.indent(line_start(self.text, start));
        let mut lines = vec![empty_line(start)];
        if indent.end == start {
            lines = vec![empty_line(indent.start)];
            self.push_text(&mut lines, indent);
        }
        self.inline(lines)
    }

    fn inline(&mut self, mut lines: Vec<InlineLine>) -> Vec<InlineLine> {
        let mut emphasis = Emphasis::default();
        let mut outer = Vec::new();
        // Where the texts of the open links start. A link can have a URL in its text.
        let mut links = Vec::new();
        while let Some((event, range)) = self.events.next_if(|(event, _)| is_inline(event)) {
            match event {
                Event::Start(tag) => {
                    outer.push(emphasis);
                    match tag {
                        Tag::Strong => emphasis = emphasis.merge(Emphasis::BOLD),
                        Tag::Emphasis => emphasis = emphasis.merge(Emphasis::ITALIC),
                        Tag::Strikethrough => emphasis = emphasis.merge(Emphasis::STRIKE),
                        Tag::Link { link_type, .. } if has_url(link_type) => {
                            self.cursor = range.start + 1;
                            links.push(self.cursor);
                        }
                        // An image or a reference is shown as written, around what its
                        // text says.
                        _ => {
                            let bracket = self.text[range.clone()].find('[').unwrap_or(0);
                            self.cursor = range.start + bracket + 1;
                            let open = range.start..self.cursor;
                            self.push(&mut lines, open, text_kind(&links), emphasis);
                        }
                    }
                    continue;
                }
                Event::End(tag) => {
                    emphasis = outer.pop().unwrap_or_default();
                    let close = self.cursor..range.end;
                    match tag {
                        TagEnd::Link if links.last() == Some(&(range.start + 1)) => {
                            links.pop();
                            if let Some(target) = link_target(self.text, range.start + 1, close) {
                                self.push(&mut lines, target, SpanKind::LinkTarget, emphasis);
                            }
                        }
                        TagEnd::Link | TagEnd::Image => {
                            self.push(&mut lines, close, text_kind(&links), emphasis);
                        }
                        _ => {}
                    }
                }
                Event::Code(_) => self.push_code(&mut lines, range.clone(), emphasis),
                Event::TaskListMarker(checked) => {
                    let kind = SpanKind::Checkbox { checked };
                    self.push(&mut lines, range.clone(), kind, emphasis);
                    // It belongs to the marker of the item, so the text starts after it.
                    if let Some(line) = lines.last_mut() {
                        let start = range.end + blanks(&self.text[range.end..]);
                        line.range = start..start;
                    }
                }
                Event::SoftBreak | Event::HardBreak => {
                    end_line(&mut lines, range.start);
                    self.break_line(&mut lines, range.end);
                }
                _ if self.is_line_break(&event, &range) => {
                    // At the end of a line, the tag and the line end are one break.
                    let rest = self.text[range.end..].trim_start_matches(BLANKS);
                    if !rest.is_empty() && !rest.starts_with(LINE_ENDS) {
                        end_line(&mut lines, range.end);
                        lines.push(empty_line(self.text.len() - rest.len()));
                    }
                }
                _ => {
                    let at_start = lines.last().is_none_or(|line| line.spans.is_empty());
                    let skip = if at_start {
                        blanks(&self.text[range.clone()])
                    } else {
                        0
                    };
                    let mut text = range.start + skip..range.end;
                    let is_prose = links.is_empty() && matches!(event, Event::Text(_));
                    while is_prose && let Some(url) = next_url(self.text, text.clone()) {
                        self.push(&mut lines, text.start..url.start, SpanKind::Text, emphasis);
                        text.start = url.end;
                        self.push(&mut lines, url, SpanKind::Link, emphasis);
                    }
                    self.push(&mut lines, text, text_kind(&links), emphasis);
                }
            }
            self.cursor = range.end;
        }
        end_line(&mut lines, self.cursor);
        lines
    }

    fn is_line_break(&self, event: &Event<'_>, range: &Range<usize>) -> bool {
        let is_tag = match event {
            Event::InlineHtml(_) => true,
            // A masked tag, unlike an escaped one.
            Event::Text(masked) => !masked.starts_with('<'),
            _ => false,
        };
        is_tag && is_line_break(&self.text[range.clone()])
    }

    fn push_code(&self, lines: &mut Vec<InlineLine>, range: Range<usize>, emphasis: Emphasis) {
        let mut code = code_in_span(self.text, range);
        while self.in_table
            && let Some(pipe) = self.text[code.clone()].find(ESCAPED_PIPE)
        {
            let before = code.start..code.start + pipe;
            self.push(lines, before, SpanKind::Code, emphasis);
            code.start += pipe + 1;
        }
        self.push(lines, code, SpanKind::Code, emphasis);
    }

    fn push_text(&self, lines: &mut Vec<InlineLine>, range: Range<usize>) {
        self.push(lines, range, SpanKind::Text, Emphasis::default());
    }

    /// Adds `range` to the last line, and to more lines if the source breaks inside it.
    fn push(
        &self,
        lines: &mut Vec<InlineLine>,
        mut range: Range<usize>,
        kind: SpanKind,
        emphasis: Emphasis,
    ) {
        while let Some(newline) = self.text[range.clone()].find('\n') {
            let newline = range.start + newline;
            let line = self.text[range.start..newline].trim_end_matches('\r');
            push_span(
                lines,
                InlineSpan {
                    range: range.start..range.start + line.len(),
                    kind,
                    emphasis,
                },
            );
            end_line(lines, range.start + line.len());
            range.start = self.break_line(lines, newline + 1).min(range.end);
        }
        push_span(
            lines,
            InlineSpan {
                range,
                kind,
                emphasis,
            },
        );
    }

    /// Starts the line at `start` and returns where its text begins.
    fn break_line(&self, lines: &mut Vec<InlineLine>, start: usize) -> usize {
        let indent = self.indent(start);
        let text_start = indent.end;
        lines.push(empty_line(indent.start));
        self.push_text(lines, indent);
        text_start
    }

    /// The blanks in front of a line beyond what its containers ask for. It ends where the
    /// text of the line begins.
    fn indent(&self, line_start: usize) -> Range<usize> {
        let mut rest = &self.text[line_start..];
        for _ in 0..self.quotes {
            let Some(inner) = rest.trim_start_matches(BLANKS).strip_prefix('>') else {
                break;
            };
            rest = inner;
        }
        let blanks = blanks(rest);
        let end = self.text.len() - rest.len() + blanks;
        let extra = columns(&self.text[line_start..end]).saturating_sub(self.column);
        end - extra.min(blanks)..end
    }

    /// The rest of a line without what its containers put in front of it.
    fn line_at(&self, line_start: usize) -> Range<usize> {
        let start = self.indent(line_start).end;
        let line = self.text[start..].lines().next().unwrap_or_default();
        start..start + line.trim_end().len()
    }

    fn column_of(&self, offset: usize) -> usize {
        columns(&self.text[line_start(self.text, offset)..offset])
    }
}

fn end_line(lines: &mut [InlineLine], end: usize) {
    if let Some(line) = lines.last_mut() {
        line.range.end = end.max(line.range.start);
    }
}

fn push_span(lines: &mut [InlineLine], span: InlineSpan) {
    let Some(line) = lines.last_mut() else {
        return;
    };
    if span.range.is_empty() {
        return;
    }
    line.range.end = span.range.end;
    match line.spans.last_mut() {
        Some(last)
            if last.range.end == span.range.start
                && last.kind == span.kind
                && last.emphasis == span.emphasis =>
        {
            last.range.end = span.range.end;
        }
        _ => line.spans.push(span),
    }
}
