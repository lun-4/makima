use std::iter::Peekable;
use std::mem;
use std::ops::Range;

use pulldown_cmark::{CodeBlockKind, Event, OffsetIter, Options, Parser, Tag, TagEnd};

use crate::mask::{is_line_break, mask};
use crate::{Block, Emphasis, InlineLine, InlineSpan, SpanKind};

const BULLET: &str = "• ";
/// Quotes and list items recurse, so a long run of markers must not set the stack depth.
const MAX_DEPTH: usize = 16;
const BLANKS: [char; 2] = [' ', '\t'];
const LINE_ENDS: [char; 2] = ['\n', '\r'];
const TAB_STOP: usize = 4;
/// With more blanks than this after a list marker, the item starts with indented code.
const MAX_MARKER_PADDING: usize = 4;
const ESCAPED_PIPE: &str = "\\|";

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

fn events(masked: &str) -> OffsetIter<'_> {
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
                // The range of an escaped character leaves out its backslash.
                let escape = usize::from(self.text[..range.start].ends_with('\\'));
                let start = range.start - escape;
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
                Event::Start(Tag::Heading { .. }) => {
                    let lines = self.inline(vec![InlineLine::new()]);
                    self.events.next();
                    self.cursor = range.end;
                    blocks.extend(lines.into_iter().map(Block::Heading));
                }
                Event::Rule => {
                    self.cursor = range.end;
                    blocks.push(Block::Rule);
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
                    let mut lines = vec![InlineLine::new()];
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
                let mut lines = vec![InlineLine::new()];
                self.push_text(&mut lines, indent.start..end);
                blocks.extend(lines.into_iter().map(Block::Line));
            } else if opens_line && line.ends_with('\n') {
                blocks.push(Block::Line(InlineLine::new()));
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
        let marker = match number {
            Some(number) => {
                let delimiter = &self.text[marker_end - 1..marker_end];
                format!("{:indent$}{number}{delimiter} ", "")
            }
            None => format!("{:indent$}{BULLET}", ""),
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
        let lang = match kind {
            CodeBlockKind::Indented => String::new(),
            CodeBlockKind::Fenced(_) => {
                let Some((fence, _)) = self.text[range.start..].split_once('\n') else {
                    // The fence is still streaming in, or is all there is.
                    let mut line = vec![InlineLine::new()];
                    self.push_text(&mut line, range);
                    return Block::Line(line.remove(0));
                };
                fence.trim_start_matches(['`', '~']).trim().to_owned()
            }
        };
        Block::Code { lang, code }
    }

    fn table(&mut self, end: usize, blocks: &mut Vec<Block>) {
        blocks.push(Block::Table {
            rows: Vec::new(),
            header_end: 1,
        });
        self.in_table = true;
        while let Some((_, range)) = self
            .events
            .next_if(|(event, _)| matches!(event, Event::Start(_)))
        {
            let mut row = Vec::new();
            while let Some((_, cell)) = self
                .events
                .next_if(|(event, _)| matches!(event, Event::Start(_)))
            {
                self.cursor = cell.start;
                row.push(self.inline(vec![InlineLine::new()]));
                self.events.next();
            }
            self.events.next();

            // Cells beyond the last column have no events. They stay in that column.
            let rest = self.text[self.cursor..range.end].trim_end();
            let rest = rest.strip_suffix('|').unwrap_or(rest).trim_end();
            if rest.contains(|c: char| c != '|' && !c.is_whitespace())
                && let Some(last) = row.last_mut()
            {
                self.push_text(last, self.cursor..self.cursor + rest.len());
            }

            let has_pipe = self.masked[range].contains('|');
            match blocks.last_mut() {
                Some(Block::Table { rows, .. }) if has_pipe || rows.is_empty() => rows.push(row),
                _ if has_pipe => blocks.push(Block::Table {
                    rows: vec![row],
                    header_end: 0,
                }),
                // Text right below a table is not part of it.
                _ => blocks.extend(row.into_iter().take(1).flatten().map(Block::Line)),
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
            rows.push(vec![vec![InlineLine::new()]]);
            self.events
                .next_if(|(event, _)| matches!(event, Event::Start(Tag::Paragraph)));
            self.inline(Vec::new());
        }
    }

    fn paragraph(&mut self, start: usize) -> Vec<InlineLine> {
        let mut lines = vec![InlineLine::new()];
        let indent = self.indent(line_start(self.text, start));
        if indent.end == start {
            self.push_text(&mut lines, indent);
        }
        self.inline(lines)
    }

    fn inline(&mut self, mut lines: Vec<InlineLine>) -> Vec<InlineLine> {
        let mut emphasis = Emphasis::default();
        let mut outer = Vec::new();
        while let Some((event, range)) = self.events.next_if(|(event, _)| is_inline(event)) {
            match event {
                Event::Start(tag) => {
                    outer.push(emphasis);
                    match tag {
                        Tag::Strong => emphasis = emphasis.merge(Emphasis::BOLD),
                        Tag::Emphasis => emphasis = emphasis.merge(Emphasis::ITALIC),
                        Tag::Strikethrough => emphasis = emphasis.merge(Emphasis::STRIKE),
                        // A link is shown as written, around what its text says.
                        _ => {
                            let bracket = self.text[range.clone()].find(['[', '<']).unwrap_or(0);
                            self.cursor = range.start + bracket + 1;
                            let open = range.start..self.cursor;
                            self.push(&mut lines, open, SpanKind::Text, emphasis);
                        }
                    }
                    continue;
                }
                Event::End(tag) => {
                    emphasis = outer.pop().unwrap_or_default();
                    if matches!(tag, TagEnd::Link | TagEnd::Image) {
                        let close = self.cursor..range.end;
                        self.push(&mut lines, close, SpanKind::Text, emphasis);
                    }
                }
                Event::Code(_) => self.push_code(&mut lines, range.clone(), emphasis),
                Event::TaskListMarker(checked) => {
                    let kind = SpanKind::Checkbox { checked };
                    self.push(&mut lines, range.clone(), kind, emphasis);
                }
                Event::SoftBreak | Event::HardBreak => {
                    self.break_line(&mut lines, range.end);
                }
                _ if self.is_line_break(&event, &range) => {
                    // At the end of a line, the tag and the line end are one break.
                    let rest = self.text[range.end..].trim_start_matches(BLANKS);
                    if !rest.is_empty() && !rest.starts_with(LINE_ENDS) {
                        lines.push(InlineLine::new());
                    }
                }
                _ => {
                    let at_start = lines.last().is_none_or(Vec::is_empty);
                    let skip = if at_start {
                        blanks(&self.text[range.clone()])
                    } else {
                        0
                    };
                    let text = range.start + skip..range.end;
                    self.push(&mut lines, text, SpanKind::Text, emphasis);
                }
            }
            self.cursor = range.end;
        }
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
        let source = &self.text[range.clone()];
        let ticks = source.len() - source.trim_start_matches('`').len();
        let mut code = range.start + ticks..range.end - ticks;
        // One blank on each side is padding, as in "`` ` ``".
        let inner = &self.text[code.clone()];
        if inner.starts_with(' ') && inner.ends_with(' ') && !inner.trim_matches(' ').is_empty() {
            code = code.start + 1..code.end - 1;
        }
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
        lines.push(InlineLine::new());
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

    fn column_of(&self, offset: usize) -> usize {
        columns(&self.text[line_start(self.text, offset)..offset])
    }
}

fn push_span(lines: &mut [InlineLine], span: InlineSpan) {
    let Some(line) = lines.last_mut() else {
        return;
    };
    if span.range.is_empty() {
        return;
    }
    match line.last_mut() {
        Some(last)
            if last.range.end == span.range.start
                && last.kind == span.kind
                && last.emphasis == span.emphasis =>
        {
            last.range.end = span.range.end;
        }
        _ => line.push(span),
    }
}
