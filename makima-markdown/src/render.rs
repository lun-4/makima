//! Width-aware markdown renderer. Theme-free: outputs semantic style
//! tokens that consumers (`makima-ui`, `makima-lua`) map to their own colours.
//!
//! Single source of truth for layout: tables, code bars, wrapping, blank
//! lines. Everyone consumes `Line` values from here.

use std::borrow::Cow;
use std::iter;
use std::mem;
use std::ops::Range;

use makima_highlight::{CodeHighlighter, StyledSegment, TAB_SPACES};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::nested::{Nested, holds_document};
use crate::table::{Align, Column, TableRow, border_width, constrain_widths, draw, natural_widths};
use crate::{
    Block, Cell, Emphasis, InlineLine, InlineSpan, Marker, Row, SpanKind, code_lines, parse,
    split_fence,
};

pub const CODE_BAR: &str = "│ ";
pub const CODE_BAR_WRAP: &str = "│";
/// Lines longer than this get truncated with `...` to protect the parser
/// and terminal from runaway output.
pub const TOOL_OUTPUT_MAX_LINE_BYTES: usize = 1_500;
const HR_CHAR: char = '─';
const MIN_COL_WIDTH: usize = 5;
const LONG_LINE_SUFFIX: &str = "...";
/// The voicing marks of halfwidth katakana, as in `ﾃﾞ`. ratatui draws them in a column of their
/// own, which `unicode-width` does not count.
const HALFWIDTH_SOUND_MARKS: [char; 2] = ['\u{ff9e}', '\u{ff9f}'];
const BULLET: &str = "•";
const CHECKED_BOX: &str = "☑ ";
const UNCHECKED_BOX: &str = "☐ ";

/// Semantic style token. Emphasis (bold/italic/strike/underline) lives on
/// the `Span`, not here, so they compose independently.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StyleToken {
    Text,
    InlineCode,
    /// Syntax-highlighted token. Carries resolved rgb + modifiers so the
    /// consumer doesn't need to know the language.
    Highlight {
        fg: (u8, u8, u8),
        bold: bool,
        italic: bool,
        underline: bool,
    },
    CodeBar,
    QuoteBar,
    Heading,
    /// The text of a link, or a bare URL.
    Link,
    /// The URL behind the text of a link.
    LinkTarget,
    ListMarker,
    TableBorder,
    HorizontalRule,
}

/// Where a span comes from in the rendered text.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Source {
    /// Added by the renderer: padding, table borders, the bars of code.
    None,
    /// Draws this part of the text as it is, or stands for all of it if the lengths differ.
    Text(Range<usize>),
    /// A bullet, number, checkbox or quote bar. It is drawn outside the text of its
    /// container, which has `depth` other containers around it.
    Marker { depth: usize, start: Option<usize> },
}

impl Source {
    /// The source of the part `drawn` of a span that is `len` bytes long.
    pub(crate) fn slice(&self, drawn: Range<usize>, len: usize) -> Self {
        match self {
            Self::Text(range) if range.len() == len => {
                Self::Text(range.start + drawn.start..range.start + drawn.end)
            }
            _ => self.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Span {
    pub text: String,
    pub style: StyleToken,
    pub emphasis: Emphasis,
    pub source: Source,
}

impl Span {
    pub fn new(text: impl Into<String>, style: StyleToken) -> Self {
        Self {
            text: text.into(),
            style,
            emphasis: Emphasis::default(),
            source: Source::None,
        }
    }

    pub fn with_emphasis(text: impl Into<String>, style: StyleToken, emphasis: Emphasis) -> Self {
        Self {
            emphasis,
            ..Self::new(text, style)
        }
    }

    fn with_source(self, source: Source) -> Self {
        Self { source, ..self }
    }

    /// The first `len` bytes of `rest`, which is what is left of this span.
    fn take_front(&self, rest: &str, len: usize) -> Self {
        let start = self.text.len() - rest.len();
        self.slice(start..start + len)
    }

    fn slice(&self, range: Range<usize>) -> Self {
        Self {
            text: self.text[range.clone()].to_owned(),
            style: self.style.clone(),
            emphasis: self.emphasis,
            source: self.source.slice(range, self.text.len()),
        }
    }
}

/// The index of a span and a byte of its text.
type Place = (usize, usize);

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LineKind {
    Paragraph,
    Heading,
    ListItem,
    Code,
    TableBorder,
    TableRow,
    HorizontalRule,
    Blank,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Line {
    pub kind: LineKind,
    pub spans: Vec<Span>,
}

impl Line {
    pub fn blank() -> Self {
        Self {
            kind: LineKind::Blank,
            spans: Vec::new(),
        }
    }

    pub fn width(&self) -> usize {
        spans_width(&self.spans)
    }

    pub fn is_blank(&self) -> bool {
        self.spans.is_empty() || self.spans.iter().all(|s| s.text.is_empty())
    }

    /// Whether this is a further row of the code or quote line above it. In a list, the
    /// indentation comes before its bar.
    fn is_bar_continuation(&self) -> bool {
        let is_bar = |s: &Span| matches!(s.style, StyleToken::CodeBar | StyleToken::QuoteBar);
        let mut spans = self.spans.iter();
        let bar = spans.find(|s| !is_bar(s) || !s.text.trim().is_empty());
        bar.is_some_and(|s| is_bar(s) && s.text == CODE_BAR_WRAP)
    }
}

/// Empty lines at the start are not drawn. The sources of spans count from after them.
pub(crate) fn rendered_text(text: &str) -> &str {
    text.trim_start_matches('\n')
}

pub fn render(text: &str, width: u16) -> Vec<Line> {
    Renderer::new().render(text, width)
}

/// Reuses highlighter and table-width caches across calls so streaming
/// (successive prefixes of a growing message) doesn't re-highlight completed
/// code lines. Caches are flushed automatically when the syntax theme changes.
pub struct Renderer {
    highlighters: Vec<CodeHighlighter>,
    table_col_widths: Vec<Vec<usize>>,
    theme_gen: u64,
    wrap_paragraphs: bool,
    incremental: bool,
}

impl Default for Renderer {
    fn default() -> Self {
        Self {
            highlighters: Vec::new(),
            table_col_widths: Vec::new(),
            theme_gen: makima_highlight::theme_generation(),
            wrap_paragraphs: true,
            incremental: false,
        }
    }
}

impl Renderer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Skip paragraph/heading/list wrapping (ratatui re-wraps those at
    /// paint time). Code blocks, tables and quotes still wrap.
    pub fn unwrapped() -> Self {
        Self {
            wrap_paragraphs: false,
            ..Self::default()
        }
    }

    /// For successive prefixes of one growing message: keeps per-block
    /// highlighter state so a new token costs one line, not one block.
    pub fn streaming() -> Self {
        Self {
            wrap_paragraphs: false,
            incremental: true,
            ..Self::default()
        }
    }

    pub fn streaming_wrapped() -> Self {
        Self {
            incremental: true,
            ..Self::default()
        }
    }

    pub fn render(&mut self, text: &str, width: u16) -> Vec<Line> {
        let theme_gen = makima_highlight::theme_generation();
        if theme_gen != self.theme_gen {
            self.highlighters.clear();
            self.theme_gen = theme_gen;
        }
        let text = rendered_text(text);
        let blocks = parse(text);
        let mut lines: Vec<Line> = Vec::new();
        let mut state = RenderState {
            code_idx: 0,
            table_idx: 0,
            highlighters: &mut self.highlighters,
            table_col_widths: &mut self.table_col_widths,
            incremental: self.incremental,
        };
        let ctx = RenderCtx {
            text,
            width,
            wrap_paragraphs: self.wrap_paragraphs,
            depth: 0,
            documents: 0,
        };

        for block in &blocks {
            render_block(block, &mut lines, &mut state, &ctx);
        }

        state.highlighters.truncate(state.code_idx);
        state.table_col_widths.truncate(state.table_idx);
        finalize_lines(&mut lines);
        lines
    }
}

struct RenderCtx<'a> {
    text: &'a str,
    width: u16,
    wrap_paragraphs: bool,
    /// How many quotes and list items are around what is drawn.
    depth: usize,
    /// How many documents in code blocks are around what is drawn.
    documents: usize,
}

struct RenderState<'a> {
    code_idx: usize,
    table_idx: usize,
    highlighters: &'a mut Vec<CodeHighlighter>,
    table_col_widths: &'a mut Vec<Vec<usize>>,
    incremental: bool,
}

impl RenderState<'_> {
    /// A streaming block keeps growing, so it advances its own highlighter and
    /// pays only for the lines that just arrived. Everyone else renders text
    /// that is already finished, where the shared content cache turns a
    /// re-render at a new width into a lookup.
    fn code_segments(&mut self, lang: &str, code: &str) -> Vec<Vec<StyledSegment>> {
        if !self.incremental {
            return makima_highlight::highlight_block(lang, code)
                .as_ref()
                .clone();
        }
        if self.code_idx >= self.highlighters.len() {
            self.highlighters.push(CodeHighlighter::new(lang));
        }
        self.highlighters[self.code_idx].update(code).to_vec()
    }
}

/// Streaming can split tokens differently than a oneshot render because the
/// highlighter sees partial input. Merging identical neighbours keeps the
/// span shape stable.
fn coalesce_adjacent_spans(spans: &mut Vec<Span>) {
    if spans.len() < 2 {
        return;
    }
    let mut write = 0;
    for read in 1..spans.len() {
        if spans[write].style == spans[read].style
            && spans[write].emphasis == spans[read].emphasis
            && let Some(source) = joined_source(&spans[write], &spans[read])
        {
            let tail = mem::take(&mut spans[read].text);
            spans[write].text.push_str(&tail);
            spans[write].source = source;
        } else {
            write += 1;
            if write != read {
                spans.swap(write, read);
            }
        }
    }
    spans.truncate(write + 1);
}

fn joined_source(a: &Span, b: &Span) -> Option<Source> {
    match (&a.source, &b.source) {
        (Source::None, Source::None) => Some(Source::None),
        (Source::Text(first), Source::Text(second))
            if first.end == second.start
                && first.len() == a.text.len()
                && second.len() == b.text.len() =>
        {
            Some(Source::Text(first.start..second.end))
        }
        _ => None,
    }
}

fn render_block(
    block: &Block,
    lines: &mut Vec<Line>,
    state: &mut RenderState<'_>,
    ctx: &RenderCtx<'_>,
) {
    match block {
        Block::Line(line) => render_line(line, LineKind::Paragraph, lines, ctx),
        Block::Heading { line, .. } => render_line(line, LineKind::Heading, lines, ctx),
        Block::Rule(range) => {
            let rule = Span::new(hr_text(ctx.width), StyleToken::HorizontalRule)
                .with_source(Source::Text(range.clone()));
            lines.push(Line {
                kind: LineKind::HorizontalRule,
                spans: vec![rule],
            });
        }
        Block::Code {
            fence: Some(fence),
            code,
        } if holds_document(&ctx.text[fence.clone()], ctx.documents) => {
            ensure_blank_line(lines);
            render_nested(code, lines, state, ctx);
            ensure_blank_line(lines);
        }
        Block::Code { fence, code } => {
            ensure_blank_line(lines);
            let fence = fence.clone().map_or("", |fence| &ctx.text[fence]);
            let source_lines = code_lines(ctx.text, code);
            let code: String = code.iter().map(|piece| &ctx.text[piece.clone()]).collect();
            let segments = state.code_segments(split_fence(fence).1, &code);
            let start = lines.len();
            for (segments, source) in segments.into_iter().zip(source_lines) {
                let mut spans = vec![Span::new(CODE_BAR, StyleToken::CodeBar)];
                push_code(&mut spans, segments, ctx.text, source);
                coalesce_adjacent_spans(&mut spans);
                lines.push(Line {
                    kind: LineKind::Code,
                    spans,
                });
            }
            wrap_code_lines(lines, start, ctx.width);
            ensure_blank_line(lines);
            state.code_idx += 1;
        }
        Block::Table {
            rows, header_end, ..
        } => {
            ensure_blank_line(lines);
            if state.table_idx >= state.table_col_widths.len() {
                state
                    .table_col_widths
                    .resize_with(state.table_idx + 1, Vec::new);
            }
            let pw = &mut state.table_col_widths[state.table_idx];
            lines.extend(render_table(rows, *header_end, ctx, pw));
            ensure_blank_line(lines);
            state.table_idx += 1;
        }
        Block::Item { marker, blocks } => render_item(marker, blocks, lines, state, ctx),
        Block::Quote(blocks) => {
            let width = ctx.width.saturating_sub(CODE_BAR.width() as u16);
            let ctx = RenderCtx {
                text: ctx.text,
                width,
                wrap_paragraphs: false,
                depth: ctx.depth + 1,
                documents: ctx.documents,
            };
            let mut quoted = Vec::new();
            for block in blocks {
                render_block(block, &mut quoted, state, &ctx);
            }
            finalize_lines(&mut quoted);
            let bar = Bar {
                style: StyleToken::QuoteBar,
                source: Source::Marker {
                    depth: ctx.depth - 1,
                    start: None,
                },
            };
            lines.extend(
                quoted
                    .into_iter()
                    .skip_while(Line::is_blank)
                    .flat_map(|line| bar.draw(line, width as usize)),
            );
        }
    }
}

/// Markdown in a code block, drawn as a document behind the bar of the code. The
/// document counts as one more container around what it holds.
fn render_nested(
    code: &[Range<usize>],
    lines: &mut Vec<Line>,
    state: &mut RenderState<'_>,
    ctx: &RenderCtx<'_>,
) {
    let nested = Nested::new(ctx.text, code);
    let width = ctx.width.saturating_sub(CODE_BAR.width() as u16);
    let inner_ctx = RenderCtx {
        text: &nested.text,
        width,
        wrap_paragraphs: false,
        depth: ctx.depth + 1,
        documents: ctx.documents + 1,
    };
    let mut document = Vec::new();
    for block in &parse(&nested.text) {
        render_block(block, &mut document, state, &inner_ctx);
    }
    finalize_lines(&mut document);
    for span in document.iter_mut().flat_map(|line| &mut line.spans) {
        span.source = nested.outer_source(&span.source);
    }
    let bar = Bar {
        style: StyleToken::CodeBar,
        source: Source::None,
    };
    lines.extend(
        document
            .into_iter()
            .skip_while(Line::is_blank)
            .flat_map(|line| bar.draw(line, width as usize)),
    );
}

/// Tabs are drawn as blanks, so a run of them is a span of its own.
fn push_code(
    spans: &mut Vec<Span>,
    segments: Vec<StyledSegment>,
    text: &str,
    mut source: Range<usize>,
) {
    for segment in segments {
        let style = StyleToken::Highlight {
            fg: segment.fg,
            bold: segment.bold,
            italic: segment.italic,
            underline: segment.underline,
        };
        let mut drawn = segment.text;
        while !drawn.is_empty() {
            let rest = &text.as_bytes()[source.clone()];
            let rest = &rest[..rest.len().min(drawn.len())];
            let is_tab = |byte: &u8| *byte == b'\t';
            let tabs = rest.iter().take_while(|byte| is_tab(byte)).count();
            let (drawn_len, len) = if tabs > 0 {
                let drawn_len = drawn.len().min(tabs * TAB_SPACES.len());
                (drawn_len, drawn_len.div_ceil(TAB_SPACES.len()))
            } else {
                let len = rest.iter().position(is_tab).unwrap_or(rest.len());
                (if len == 0 { drawn.len() } else { len }, len)
            };
            let range = source.start..source.start + len;
            source.start = range.end;
            let after = drawn.split_off(drawn_len);
            let span = Span::new(mem::replace(&mut drawn, after), style.clone());
            spans.push(span.with_source(Source::Text(range)));
        }
    }
}

fn render_item(
    marker: &Marker,
    blocks: &[Block],
    lines: &mut Vec<Line>,
    state: &mut RenderState<'_>,
    ctx: &RenderCtx<'_>,
) {
    let source = Source::Marker {
        depth: ctx.depth,
        start: Some(marker.range.start),
    };
    let marker = marker.text(ctx.text, BULLET);
    // A marker wider than the line gets its own row. Otherwise it shares the first one,
    // and the others are indented to align.
    let fits = ctx.width == 0 || marker.width() < ctx.width as usize;
    let indent = if fits { marker.width() } else { 0 };
    let ctx = RenderCtx {
        text: ctx.text,
        width: ctx.width.saturating_sub(indent as u16),
        wrap_paragraphs: ctx.wrap_paragraphs,
        depth: ctx.depth + 1,
        documents: ctx.documents,
    };
    let mut item = Vec::new();
    for block in blocks {
        render_block(block, &mut item, state, &ctx);
    }
    if item.is_empty() || !fits {
        item.insert(0, Line::blank());
    }

    let first = &mut item[0];
    if matches!(first.kind, LineKind::Paragraph | LineKind::Blank) {
        first.kind = LineKind::ListItem;
    }
    let marker = if fits { &marker } else { marker.trim_start() };
    first.spans.insert(
        0,
        Span::new(marker, StyleToken::ListMarker).with_source(source),
    );
    if fits {
        let indent = " ".repeat(indent);
        for line in item.iter_mut().skip(1).filter(|line| !line.is_blank()) {
            // Copying drops a bar, so the blanks in front of it are dropped too.
            let style = match line.spans[0].style {
                StyleToken::CodeBar | StyleToken::QuoteBar => StyleToken::QuoteBar,
                _ => StyleToken::ListMarker,
            };
            prepend(line, &indent, style);
        }
    }
    lines.append(&mut item);
}

fn prepend(line: &mut Line, text: &str, style: StyleToken) {
    match line.spans.first_mut() {
        Some(first) if first.style == style && style == StyleToken::ListMarker => {
            first.text.insert_str(0, text);
        }
        _ => line.spans.insert(0, Span::new(text, style)),
    }
}

fn render_line(line: &InlineLine, kind: LineKind, lines: &mut Vec<Line>, ctx: &RenderCtx<'_>) {
    let style = if kind == LineKind::Heading {
        StyleToken::Heading
    } else {
        StyleToken::Text
    };
    let spans = inline_spans(line, ctx, &style);
    if ctx.width == 0 || !ctx.wrap_paragraphs {
        lines.push(Line { kind, spans });
        return;
    }
    lines.extend(
        wrap_spans(spans, ctx.width as usize)
            .into_iter()
            .map(|spans| Line {
                kind: kind.clone(),
                spans,
            }),
    );
}

/// Code keeps its own token inside headings so consumers can layer code colours on
/// top. The Lua bridge collapses to one name per span.
fn inline_spans(line: &InlineLine, ctx: &RenderCtx<'_>, style: &StyleToken) -> Vec<Span> {
    let mut spans = Vec::new();
    for InlineSpan {
        range,
        kind,
        emphasis,
    } in &line.spans
    {
        let (text, style) = match kind {
            SpanKind::Checkbox { checked } => {
                let text = if *checked { CHECKED_BOX } else { UNCHECKED_BOX };
                let source = Source::Marker {
                    depth: ctx.depth.saturating_sub(1),
                    start: Some(range.start),
                };
                spans.push(Span::new(text, style.clone()).with_source(source));
                continue;
            }
            SpanKind::Text => (&ctx.text[range.clone()], style.clone()),
            SpanKind::Code => (&ctx.text[range.clone()], StyleToken::InlineCode),
            SpanKind::Link => (&ctx.text[range.clone()], StyleToken::Link),
            SpanKind::LinkTarget => {
                let text = &ctx.text[range.clone()];
                if text.starts_with('(') {
                    spans.push(Span::new(" ", style.clone()));
                }
                (text, StyleToken::LinkTarget)
            }
        };
        let source = Source::Text(range.clone());
        spans.push(Span::with_emphasis(text, style, *emphasis).with_source(source));
    }
    spans
}

/// The bar in front of a quote or a nested document. The blanks beside it are drawn as
/// those of a quote whatever the bar, so that copying drops them.
struct Bar {
    style: StyleToken,
    source: Source,
}

impl Bar {
    /// Draws the bar in front of `line`, wrapping it if needed.
    ///
    /// As in code, only continuation rows open with `CODE_BAR_WRAP`, which is how
    /// copying rejoins them. A space swallowed at the break goes in the last column
    /// of the gutter, styled as text, so that copying keeps it.
    fn draw(&self, mut line: Line, width: usize) -> Vec<Line> {
        let blank = |text: &str| Span::new(text, StyleToken::QuoteBar);
        let bar = |text: &str| Span::new(text, self.style.clone()).with_source(self.source.clone());
        if width == 0 || line.width() <= width {
            if line.is_bar_continuation() {
                line.spans.splice(0..0, [bar(CODE_BAR_WRAP), blank(" ")]);
            } else {
                line.spans.insert(0, bar(CODE_BAR));
            }
            return vec![line];
        }

        let markers = line
            .spans
            .iter()
            .take_while(|s| s.style == StyleToken::ListMarker)
            .count();
        let mut markers: Vec<Span> = line.spans.drain(..markers).collect();
        if spans_width(&markers) >= width {
            line.spans.splice(0..0, markers.drain(..));
        }
        let indent = " ".repeat(spans_width(&markers));
        let width = width - indent.len();

        let mut rows = Vec::new();
        let mut spans: Vec<Span> = iter::once(bar(CODE_BAR)).chain(markers).collect();
        let mut start = (0, 0);
        while let Some((end, next)) = row_end(&line.spans, start, width) {
            spans.extend(clip_spans(&line.spans, start..end));
            rows.push(Line {
                kind: line.kind.clone(),
                spans,
            });
            let last_column = if next > end {
                Span::new(" ", StyleToken::Text)
            } else {
                blank(" ")
            };
            spans = vec![bar(CODE_BAR_WRAP), blank(&indent), last_column];
            start = next;
        }
        rows
    }
}

/// Where the row that starts at `start` ends, and where the next one starts. `None` if no text
/// is left.
///
/// Rows end at a space, and the next one starts at the word after it, however many spaces are
/// between them. A word too long for any row is cut where a span starts, if the rest of it fits
/// on a row, or else where the row is full.
fn row_end(spans: &[Span], start: Place, width: usize) -> Option<(Place, Place)> {
    let mut clusters = clusters_from(spans, start);
    let ((first_span, _), _, mut used) = clusters.next()?;
    let text_end = (spans.len(), 0);
    let mut last_space = None;
    for ((i, at), cluster, columns) in clusters {
        if cluster == " " {
            last_space = Some((i, at));
        }
        used += columns;
        if used > width {
            let break_at_space = last_space.map(|space| {
                let next_word = clusters_from(spans, space).find(|(_, cluster, _)| *cluster != " ");
                (space, next_word.map_or(text_end, |(place, ..)| place))
            });
            return break_at_space.or_else(|| {
                let later_spans = (first_span + 1..=i).rev();
                let cut = later_spans
                    .take_while(|&i| word_fits(&spans[i..], width))
                    .last()
                    .map_or((i, at), |i| (i, 0));
                Some((cut, cut))
            });
        }
    }
    Some((text_end, text_end))
}

/// Whether the word that `spans` start with, which can go on over several of them, fits.
fn word_fits(spans: &[Span], width: usize) -> bool {
    let mut used = 0;
    clusters_from(spans, (0, 0))
        .take_while(|(_, cluster, _)| *cluster != " ")
        .all(|(.., columns)| {
            used += columns;
            used <= width
        })
}

/// The clusters in the text of `spans` from `start` on, each with its place.
fn clusters_from(spans: &[Span], start: Place) -> impl Iterator<Item = (Place, &str, usize)> {
    let spans = spans.iter().enumerate().skip(start.0);
    spans.flat_map(move |(i, span)| {
        let mut at = if i == start.0 { start.1 } else { 0 };
        clusters(&span.text[at..]).map(move |(cluster, columns)| {
            let place = (i, at);
            at += cluster.len();
            (place, cluster, columns)
        })
    })
}

fn clip_spans(spans: &[Span], range: Range<Place>) -> impl Iterator<Item = Span> {
    let Range { start, end } = range;
    let touched = spans.iter().enumerate().take(end.0 + 1).skip(start.0);
    touched.filter_map(move |(i, span)| {
        let from = if i == start.0 { start.1 } else { 0 };
        let to = if i == end.0 { end.1 } else { span.text.len() };
        (from < to).then(|| span.slice(from..to))
    })
}

fn finalize_lines(lines: &mut Vec<Line>) {
    let mut write = 0;
    let mut prev_blank = false;
    for read in 0..lines.len() {
        let blank = lines[read].is_blank();
        if blank && prev_blank {
            continue;
        }
        if write != read {
            lines.swap(write, read);
        }
        write += 1;
        prev_blank = blank;
    }
    lines.truncate(write);
    while lines.last().is_some_and(Line::is_blank) {
        lines.pop();
    }
}

fn ensure_blank_line(lines: &mut Vec<Line>) {
    if !lines.last().is_some_and(Line::is_blank) {
        lines.push(Line::blank());
    }
}

/// The grapheme clusters of `text`, each with the columns that ratatui draws it in. Their sum
/// can differ from the width of the whole `text`: Arabic lam and alef are one column together
/// and two apart. Control characters are not drawn.
fn clusters(text: &str) -> impl Iterator<Item = (&str, usize)> {
    let mut rest = text;
    iter::from_fn(move || {
        let (first, after) = rest.as_bytes().split_first()?;
        // Segmenting is slow, and ASCII characters never join each other in a line.
        let (len, columns) = if first.is_ascii() && after.first().is_none_or(u8::is_ascii) {
            (1, usize::from(!first.is_ascii_control()))
        } else {
            let cluster = rest.graphemes(true).next()?;
            let columns = if cluster.contains(char::is_control) {
                0
            } else {
                cluster.width() + cluster.matches(HALFWIDTH_SOUND_MARKS).count()
            };
            (cluster.len(), columns)
        };
        let (cluster, after) = rest.split_at(len);
        rest = after;
        Some((cluster, columns))
    })
}

/// The bytes of `text` that fit in `max_width` columns, and the columns they take up.
fn fit_width(text: &str, max_width: usize) -> (usize, usize) {
    let mut len = 0;
    let mut width = 0;
    for (cluster, columns) in clusters(text) {
        if width + columns > max_width {
            break;
        }
        len += cluster.len();
        width += columns;
    }
    (len, width)
}

fn wrap_code_lines(lines: &mut Vec<Line>, start: usize, width: u16) {
    let width = width as usize;
    if width == 0 {
        return;
    }
    let tail = lines.split_off(start);
    for line in tail {
        if line.width() <= width {
            lines.push(line);
        } else {
            lines.extend(split_line_with_bar(line, width));
        }
    }
}

fn split_line_with_bar(line: Line, width: usize) -> Vec<Line> {
    if line.spans.is_empty() {
        return vec![line];
    }

    let bar_span = line.spans[0].clone();
    let content_spans = &line.spans[1..];
    let first_avail = width.saturating_sub(CODE_BAR.width());
    let cont_avail = width.saturating_sub(CODE_BAR_WRAP.width());

    let mut result: Vec<Line> = Vec::new();
    let mut current_spans: Vec<Span> = vec![bar_span];
    let mut remaining = first_avail;

    for span in content_spans {
        let mut text = span.text.as_str();

        while !text.is_empty() {
            let (fits, columns) = fit_width(text, remaining);
            if fits == 0 {
                if current_spans.len() > 1 {
                    result.push(Line {
                        kind: LineKind::Code,
                        spans: mem::take(&mut current_spans),
                    });
                    current_spans = vec![Span::new(CODE_BAR_WRAP, StyleToken::CodeBar)];
                    remaining = cont_avail;
                    continue;
                }
                let cluster_len = clusters(text)
                    .next()
                    .map_or(1, |(cluster, _)| cluster.len());
                current_spans.push(span.take_front(text, cluster_len));
                text = &text[cluster_len..];
                result.push(Line {
                    kind: LineKind::Code,
                    spans: mem::take(&mut current_spans),
                });
                current_spans = vec![Span::new(CODE_BAR_WRAP, StyleToken::CodeBar)];
                remaining = cont_avail;
                continue;
            }
            current_spans.push(span.take_front(text, fits));
            remaining -= columns;
            text = &text[fits..];
            if !text.is_empty() {
                result.push(Line {
                    kind: LineKind::Code,
                    spans: mem::take(&mut current_spans),
                });
                current_spans = vec![Span::new(CODE_BAR_WRAP, StyleToken::CodeBar)];
                remaining = cont_avail;
            }
        }
    }

    if current_spans.len() > 1 || result.is_empty() {
        result.push(Line {
            kind: LineKind::Code,
            spans: current_spans,
        });
    }

    result
}

pub(crate) fn wrap_spans(spans: Vec<Span>, max_width: usize) -> Vec<Vec<Span>> {
    let first_row = row_end(&spans, (0, 0), max_width);
    if max_width == 0 || first_row.is_none_or(|(end, _)| end == (spans.len(), 0)) {
        return vec![spans];
    }
    let mut rows = Vec::new();
    let mut start = (0, 0);
    while let Some((end, next)) = row_end(&spans, start, max_width) {
        rows.push(clip_spans(&spans, start..end).collect());
        start = next;
    }
    rows
}

pub(crate) fn spans_width(spans: &[Span]) -> usize {
    clusters_from(spans, (0, 0))
        .map(|(.., columns)| columns)
        .sum()
}

fn cell_spans(line: &InlineLine, ctx: &RenderCtx<'_>, header: bool) -> Vec<Span> {
    let mut spans = inline_spans(line, ctx, &StyleToken::Text);
    for span in &mut spans {
        span.emphasis.bold |= header;
    }
    spans
}

fn render_table(
    rows: &[Row],
    header_end: usize,
    ctx: &RenderCtx<'_>,
    persistent_widths: &mut Vec<usize>,
) -> Vec<Line> {
    let col_count = rows.iter().map(|r| r.cells.len()).max().unwrap_or(0);
    if col_count == 0 {
        return Vec::new();
    }

    let column = Column {
        align: Align::Left,
        min_width: MIN_COL_WIDTH,
    };
    let columns = vec![column; col_count];
    let width = usize::from(ctx.width);
    let borders = border_width(col_count);
    if width < borders + col_count * MIN_COL_WIDTH {
        return render_table_compact(rows, header_end, ctx);
    }

    let rows: Vec<TableRow> = rows
        .iter()
        .enumerate()
        .map(|(ri, row)| {
            let header = ri < header_end;
            let cell = |cell: &Cell| {
                cell.iter()
                    .map(|line| cell_spans(line, ctx, header))
                    .collect()
            };
            TableRow {
                cells: row.cells.iter().map(cell).collect(),
                header,
                joined: false,
            }
        })
        .collect();

    let mut widths = natural_widths(col_count, &rows);
    persistent_widths.resize(persistent_widths.len().max(col_count), 0);
    for (width, persistent) in widths.iter_mut().zip(persistent_widths) {
        *persistent = (*persistent).max(*width);
        *width = *persistent;
    }
    constrain_widths(&mut widths, &columns, width - borders);
    draw(&columns, &widths, &rows)
}

pub fn hr_text(width: u16) -> String {
    iter::repeat_n(HR_CHAR, width as usize).collect()
}

pub fn truncate_long_lines(text: &str) -> Cow<'_, str> {
    truncate_long_lines_at(text, TOOL_OUTPUT_MAX_LINE_BYTES)
}

pub fn truncate_long_lines_at(text: &str, max_bytes: usize) -> Cow<'_, str> {
    if !text.lines().any(|l| l.len() > max_bytes) {
        return Cow::Borrowed(text);
    }
    let mut result = String::with_capacity(text.len());
    for (i, line) in text.lines().enumerate() {
        if i > 0 {
            result.push('\n');
        }
        if line.len() > max_bytes {
            let mut boundary = max_bytes;
            while !line.is_char_boundary(boundary) {
                boundary -= 1;
            }
            result.push_str(&line[..boundary]);
            result.push_str(LONG_LINE_SUFFIX);
        } else {
            result.push_str(line);
        }
    }
    if text.ends_with('\n') {
        result.push('\n');
    }
    Cow::Owned(result)
}

/// Fallback when the terminal is too narrow for box-drawing borders.
fn render_table_compact(rows: &[Row], header_end: usize, ctx: &RenderCtx<'_>) -> Vec<Line> {
    const CELL_SEP: &str = " | ";
    let mut lines = Vec::new();
    for (ri, row) in rows.iter().enumerate() {
        let header = ri < header_end;
        let mut spans: Vec<Span> = Vec::new();
        for (c, cell) in row.cells.iter().enumerate() {
            if c > 0 {
                spans.push(Span::new(CELL_SEP, StyleToken::TableBorder));
            }
            for (i, line) in cell.iter().enumerate() {
                if i > 0 {
                    spans.push(Span::new(" ", StyleToken::Text));
                }
                spans.extend(cell_spans(line, ctx, header));
            }
        }
        for row_spans in wrap_spans(spans, ctx.width as usize) {
            lines.push(Line {
                kind: LineKind::TableRow,
                spans: row_spans,
            });
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_starts;
    use crate::test_documents::random_documents;
    use test_case::test_case;

    const TEST_WIDTH: u16 = 80;
    const PLAIN: Emphasis = Emphasis {
        bold: false,
        ..Emphasis::BOLD
    };
    const BOLD_ITALIC: Emphasis = Emphasis {
        italic: true,
        ..Emphasis::BOLD
    };

    fn lines_text(lines: &[Line]) -> Vec<String> {
        lines
            .iter()
            .map(|l| l.spans.iter().map(|s| s.text.as_str()).collect())
            .collect()
    }

    fn without_source(lines: &[Line]) -> Vec<Vec<Span>> {
        let span = |span: &Span| span.clone().with_source(Source::None);
        lines
            .iter()
            .map(|line| line.spans.iter().map(span).collect())
            .collect()
    }

    fn find_span<'a>(lines: &'a [Line], text: &str) -> Option<&'a Span> {
        lines
            .iter()
            .flat_map(|l| &l.spans)
            .find(|s| s.text.trim() == text)
    }

    #[test]
    fn render_empty_input_yields_no_lines() {
        assert!(render("", TEST_WIDTH).is_empty());
    }

    #[test]
    fn render_bold_emits_text_with_bold_emphasis() {
        let lines = render("**bold**", TEST_WIDTH);
        let span = find_span(&lines, "bold").expect("bold span");
        assert_eq!(span.style, StyleToken::Text);
        assert_eq!(span.emphasis, Emphasis::BOLD);
    }

    #[test]
    fn render_inline_code_emits_inline_code_token() {
        let lines = render("a `b` c", TEST_WIDTH);
        let code = find_span(&lines, "b").expect("code span");
        assert_eq!(code.style, StyleToken::InlineCode);
    }

    #[test_case(1; "h1")]
    #[test_case(3; "h3")]
    #[test_case(6; "h6")]
    fn render_heading_emits_heading_kind_and_token(level: u8) {
        let input = format!("{} hello", "#".repeat(level as usize));
        let lines = render(&input, TEST_WIDTH);
        assert_eq!(lines[0].kind, LineKind::Heading);
        let hello = lines[0]
            .spans
            .iter()
            .find(|s| s.text == "hello")
            .expect("hello span");
        assert_eq!(hello.style, StyleToken::Heading);
    }

    #[test]
    fn render_heading_preserves_inline_styles() {
        let lines = render("## **bold** and `code`", TEST_WIDTH);
        assert_eq!(
            find_span(&lines, "code").unwrap().style,
            StyleToken::InlineCode
        );
        assert_eq!(
            find_span(&lines, "bold").unwrap().style,
            StyleToken::Heading
        );
    }

    #[test]
    fn render_horizontal_rule_emits_hr_token() {
        let lines = render("---", TEST_WIDTH);
        assert_eq!(lines[0].kind, LineKind::HorizontalRule);
        assert_eq!(lines[0].spans[0].style, StyleToken::HorizontalRule);
    }

    #[test]
    fn render_unordered_list_marker_then_content() {
        let lines = render("- item", TEST_WIDTH);
        assert_eq!(lines[0].kind, LineKind::ListItem);
        assert_eq!(lines[0].spans[0].text, "• ");
        assert_eq!(lines[0].spans[0].style, StyleToken::ListMarker);
        assert_eq!(lines[0].spans[1].text, "item");
    }

    #[test]
    fn render_code_block_emits_code_bar_then_highlight_tokens() {
        let lines = render("```rust\nfn x() {}\n```", TEST_WIDTH);
        let code_lines: Vec<_> = lines.iter().filter(|l| l.kind == LineKind::Code).collect();
        assert!(!code_lines.is_empty());
        assert_eq!(code_lines[0].spans[0].style, StyleToken::CodeBar);
        assert!(
            code_lines[0]
                .spans
                .iter()
                .skip(1)
                .all(|s| matches!(s.style, StyleToken::Highlight { .. })),
            "code line content spans must be highlight tokens"
        );
    }

    #[test]
    fn render_code_block_wraps_long_lines_with_continuation_bar() {
        let code = "a".repeat(40);
        let input = format!("```\n{code}\n```");
        let lines = render(&input, 15);
        let code_lines: Vec<_> = lines.iter().filter(|l| l.kind == LineKind::Code).collect();
        assert!(code_lines.len() > 1, "long code line should wrap");
        for line in &code_lines {
            assert!(line.width() <= 15);
            assert_eq!(line.spans[0].style, StyleToken::CodeBar);
        }
        let bar_text: Vec<_> = code_lines
            .iter()
            .map(|l| l.spans[0].text.as_str())
            .collect();
        assert_eq!(bar_text[0], CODE_BAR);
        assert_eq!(bar_text[1], CODE_BAR_WRAP);
    }

    #[test]
    fn render_code_block_narrow_width_does_not_loop() {
        let input = "```\n\u{4e16}\u{754c}\n```";
        for w in 1..=3 {
            let lines = render(input, w);
            let code_lines: Vec<_> = lines.iter().filter(|l| l.kind == LineKind::Code).collect();
            assert!(
                !code_lines.is_empty(),
                "width={w} should produce code lines"
            );
        }
    }

    #[test]
    fn render_table_emits_borders_and_rows() {
        let lines = render("| H |\n| --- |\n| d |", TEST_WIDTH);
        assert!(
            lines
                .iter()
                .filter(|l| l.kind == LineKind::TableBorder)
                .count()
                >= 2
        );
        assert!(lines.iter().any(|l| l.kind == LineKind::TableRow));
    }

    #[test]
    fn render_table_wraps_overflowing_cells_within_width() {
        let long = "x".repeat(60);
        let input = format!("| Col1 | Col2 |\n| --- | --- |\n| short | {long} |");
        let width: u16 = 40;
        let lines = render(&input, width);
        assert!(
            lines.iter().all(|l| l.width() <= width as usize),
            "line overflow"
        );
        let x_count: usize = lines_text(&lines).join("").matches('x').count();
        assert_eq!(x_count, 60, "wrap must preserve content");
    }

    #[test]
    fn render_never_emits_consecutive_blanks() {
        let lines = render("before\n```\ncode\n```\nafter", TEST_WIDTH);
        let consecutive = lines.windows(2).any(|w| w[0].is_blank() && w[1].is_blank());
        assert!(!consecutive, "should never have two consecutive blanks");
    }

    #[test]
    fn renderer_caches_table_column_widths_across_calls() {
        let mut r = Renderer::new();
        r.render("| A | B |\n| --- | --- |\n| hi | there |", 120);
        let widths_before = r.table_col_widths[0].clone();
        r.render(
            "| A | B |\n| --- | --- |\n| hi | there |\n| longer | x |",
            120,
        );
        for (i, (&old, &new)) in widths_before.iter().zip(&r.table_col_widths[0]).enumerate() {
            assert!(new >= old, "table width shrank at col {i}: {old} -> {new}");
        }
    }

    #[test]
    fn render_table_header_row_cells_are_bold() {
        let lines = render("| Header |\n| --- |\n| Data |", TEST_WIDTH);
        let header = find_span(&lines, "Header").expect("header span");
        assert!(header.emphasis.bold, "header cells must be bold");
    }

    #[test]
    fn truncate_long_lines_behavior() {
        let max = TOOL_OUTPUT_MAX_LINE_BYTES;

        assert_eq!(&*truncate_long_lines("short\nlines\n"), "short\nlines\n");
        assert_eq!(&*truncate_long_lines(&"a".repeat(max)), "a".repeat(max));
        assert_eq!(
            &*truncate_long_lines(&"a".repeat(max + 1)),
            format!("{}{LONG_LINE_SUFFIX}", "a".repeat(max))
        );

        let mut multibyte = "a".repeat(max - 1);
        multibyte.push('\u{00e9}');
        let result = truncate_long_lines(&multibyte);
        assert!(result.ends_with(LONG_LINE_SUFFIX));
        assert!(!result.contains('\u{00e9}'));

        let with_nl = format!("{}\n", "z".repeat(max + 10));
        assert!(truncate_long_lines(&with_nl).ends_with('\n'));
        let without_nl = "z".repeat(max + 10);
        assert!(!truncate_long_lines(&without_nl).ends_with('\n'));
    }

    #[test]
    fn streaming_matches_oneshot() {
        const CORPUS: &[&str] = &[
            "hello world\n# heading\n\npara",
            "```rust\nfn main() {}\n```",
            "| H1 | H2 |\n| --- | --- |\n| a | b |\n| c | d |",
            "## title with `code`\n\n- one\n- two\n- three\n\n```py\nx=1\ny=2\n```\nend",
            "> quoted words that wrap\n>\n> ```py\n> x=1\n> y=2\n> ```\n>> | a |\n>> | --- |\n>> | b |\n\nend",
        ];
        const WIDTHS: &[u16] = &[20, 40, 80];
        for text in CORPUS {
            for &w in WIDTHS {
                let oneshot = Renderer::new().render(text, w);
                let mut streamer = Renderer::streaming();
                for end in 1..text.len() {
                    if !text.is_char_boundary(end) {
                        continue;
                    }
                    let _ = streamer.render(&text[..end], w);
                }
                let final_streamed = streamer.render(text, w);
                assert_eq!(final_streamed, oneshot, "mismatch text={text:?} width={w}");
            }
        }
    }

    #[test]
    fn finalize_lines_collapses_consecutive_blanks() {
        let para = |t| Line {
            kind: LineKind::Paragraph,
            spans: vec![Span::new(t, StyleToken::Text)],
        };
        let mut lines = vec![
            para("a"),
            Line::blank(),
            Line::blank(),
            Line::blank(),
            para("b"),
            Line::blank(),
            para("c"),
            Line::blank(),
            Line::blank(),
        ];
        finalize_lines(&mut lines);
        assert!(!lines.last().is_some_and(Line::is_blank));
        assert!(!lines.windows(2).any(|w| w[0].is_blank() && w[1].is_blank()));
        assert_eq!(lines_text(&lines), vec!["a", "", "b", "", "c"]);
    }

    #[test]
    fn theme_gen_change_clears_highlighter_cache() {
        let mut r = Renderer::streaming();
        let code = "```rust\nlet x = 42;\n```";
        let initial_gen = r.theme_gen;
        r.render(code, TEST_WIDTH);
        assert_eq!(r.highlighters.len(), 1);
        makima_highlight::set_theme(makima_highlight::Theme::default());
        r.render(code, TEST_WIDTH);
        assert_eq!(r.theme_gen, initial_gen + 1);
        assert_eq!(r.highlighters.len(), 1);
    }

    #[test]
    fn unwrapped_mode_skips_paragraph_wrap_but_wraps_code() {
        let long_para = "word ".repeat(50);
        let mut r = Renderer::unwrapped();
        let para_lines = r.render(long_para.trim(), 30);
        assert_eq!(
            para_lines
                .iter()
                .filter(|l| l.kind == LineKind::Paragraph)
                .count(),
            1
        );

        let long_code = "a".repeat(60);
        let input = format!("```\n{long_code}\n```");
        let code_lines = r.render(&input, 20);
        assert!(
            code_lines
                .iter()
                .filter(|l| l.kind == LineKind::Code)
                .count()
                > 1
        );
    }

    #[test]
    fn table_compact_fallback_at_small_width() {
        let lines = render("| aa | bb |\n| --- | --- |\n| cc | dd |", 10);
        assert!(
            !lines.iter().any(|l| l.kind == LineKind::TableBorder),
            "compact: no borders"
        );
        assert!(
            lines.iter().any(|l| l.kind == LineKind::TableRow),
            "compact: has rows"
        );
    }

    #[test]
    fn multiple_code_blocks_get_separate_highlighters() {
        let mut r = Renderer::streaming();
        r.render(
            "```rust\nfn a() {}\n```\n\n```python\nx = 1\n```",
            TEST_WIDTH,
        );
        assert_eq!(r.highlighters.len(), 2);
        r.render("```rust\nfn a() {}\n```", TEST_WIDTH);
        assert_eq!(r.highlighters.len(), 1);
    }

    #[test]
    fn paragraph_wrapping_preserves_all_content() {
        const INPUT: &str = "The **quick** brown _fox_ jumps over the `lazy` dog repeatedly";
        let rendered = lines_text(&render(INPUT, 20)).join(" ");
        let expected = INPUT.replace("**", "").replace(['_', '`'], "");
        assert_eq!(
            rendered, expected,
            "wrapped output must preserve all visible text"
        );
    }

    #[test]
    fn coalesce_merges_same_style_splits_different() {
        let mut spans = vec![
            Span::new("aa", StyleToken::Text),
            Span::new("bb", StyleToken::Text),
            Span::new("cc", StyleToken::InlineCode),
            Span::new("dd", StyleToken::InlineCode),
            Span::new("plain", StyleToken::Text),
            Span::with_emphasis("bold", StyleToken::Text, Emphasis::BOLD),
        ];
        coalesce_adjacent_spans(&mut spans);
        assert_eq!(spans.len(), 4);
        assert_eq!(spans[0].text, "aabb");
        assert_eq!(spans[1].text, "ccdd");
        assert_eq!(spans[2].text, "plain");
        assert_eq!(spans[3].text, "bold");
    }

    #[test_case(10 ; "narrow")]
    #[test_case(40 ; "medium")]
    #[test_case(120 ; "wide")]
    fn table_with_empty_cell_does_not_panic(width: u16) {
        let lines = render("| a | | c |\n| --- | --- | --- |\n| d | | f |", width);
        assert!(
            lines
                .iter()
                .filter(|l| l.kind == LineKind::TableRow)
                .count()
                >= 2
        );
    }

    #[test]
    fn ordered_list_emits_correct_marker() {
        let lines = render("1. first", TEST_WIDTH);
        assert_eq!(lines[0].kind, LineKind::ListItem);
        assert_eq!(lines[0].spans[0].style, StyleToken::ListMarker);
        assert!(find_span(&lines, "first").is_some());
    }

    #[test]
    fn wrap_spans_hard_breaks_unbreakable_run() {
        let long_word = "x".repeat(30);
        let wrapped = wrap_spans(vec![Span::new(long_word.clone(), StyleToken::Text)], 10);
        assert!(wrapped.len() >= 3);
        let reassembled: String = wrapped
            .iter()
            .flat_map(|row| row.iter())
            .map(|s| s.text.as_str())
            .collect();
        assert_eq!(reassembled, long_word);
        assert!(wrapped.iter().all(|row| spans_width(row) <= 10));
    }

    #[test]
    fn quote_levels_wrap_behind_their_gutters() {
        const QUOTE_WIDTH: u16 = 12;
        for mut renderer in [Renderer::new(), Renderer::unwrapped()] {
            let lines = renderer.render("> quoted text\n>> quoted once more", QUOTE_WIDTH);
            assert_eq!(
                lines_text(&lines),
                ["│ quoted", "│ text", "│ │ quoted", "│ │ once", "│ │ more"]
            );
        }
    }

    #[test_case("> a", &["│ a"]; "one_level")]
    #[test_case(">a", &["│ a"]; "no_space_after_marker")]
    #[test_case(">> a", &["│ │ a"]; "two_levels")]
    #[test_case("> > a", &["│ │ a"]; "two_levels_spaced")]
    #[test_case("   > a", &["│ a"]; "indented_marker")]
    #[test_case("    > a", &["", "│ > a"]; "indented_too_far")]
    #[test_case("a > b", &["a > b"]; "mid_line")]
    #[test_case("```\n> a\n```", &["", "│ > a"]; "inside_code_block")]
    #[test_case("a\n> b\nc", &["a", "│ b", "│ c"]; "tight_neighbours")]
    #[test_case("a\n\n> b\n\nc", &["a", "", "│ b", "", "c"]; "spaced_neighbours")]
    #[test_case("> a\n\n> b", &["│ a", "", "│ b"]; "separate_quotes")]
    #[test_case("> a\n>\n>\n> b\n>", &["│ a", "│ ", "│ b"]; "blank_lines")]
    #[test_case("> - a\n>   - b", &["│ • a", "│   • b"]; "list")]
    #[test_case("> ```\n> > a\n> ```\n> b", &["│ │ > a", "│ ", "│ b"]; "code_block")]
    #[test_case("> | a |\n> |---|\n> | b |", &["│ a", "│ b"]; "table_in_narrow_quote")]
    #[test_case("> - one two three", &["│ • one", "│   two", "│   three"]; "wrapped_list_item")]
    fn quote_layout(text: &str, expected: &[&str]) {
        assert_eq!(lines_text(&render(text, 10)), expected);
    }

    /// The rows of `text` in a paragraph, a quote and a table cell, all `width` columns wide.
    fn wrapped_rows(text: &str, width: u16) -> [Vec<String>; 3] {
        let rows = |markdown: &str, width: u16| {
            let mut lines = render(markdown, width);
            lines.retain(|line| !line.is_blank() && line.kind != LineKind::TableBorder);
            lines_text(&lines)
                .iter()
                .map(|row| row.trim_matches(['│', ' ']).to_owned())
                .collect()
        };
        [
            rows(text, width),
            rows(&format!("> {text}"), width + 2),
            rows(&format!("|{text}|\n|-|"), width + 4),
        ]
    }

    #[test_case("one `two` three", &["one two", "three"]; "word_after_code")]
    #[test_case("one `cargo` two", &["one", "cargo", "two"]; "code_after_a_space")]
    #[test_case("one tw**ice** three", &["one", "twice", "three"]; "word_across_spans")]
    #[test_case("one t**wi**`ce` three", &["one", "twice", "three"]; "word_across_three_spans")]
    #[test_case("ab cdefg hi", &["ab cdefg", "hi"]; "word_that_fills_the_row")]
    #[test_case("abcdefghijkl", &["abcdefgh", "ijkl"]; "long_word")]
    #[test_case("one `abcdefghijkl`", &["one", "abcdefgh", "ijkl"]; "long_code")]
    #[test_case("path/`names` one", &["path/", "names", "one"]; "code_in_a_long_word")]
    #[test_case("path/`na`**mes** one", &["path/", "names", "one"]; "spans_in_a_long_word")]
    #[test_case("(`abcdefghijk`)", &["(abcdefg", "hijk)"]; "long_code_in_a_long_word")]
    #[test_case("abcdefgh  ijklmnop", &["abcdefgh", "ijklmnop"]; "two_spaces")]
    #[test_case("abcdefgh  **ijklmnop**", &["abcdefgh", "ijklmnop"]; "two_spaces_before_a_span")]
    #[test_case("`abcdefgh ` ijklmnop", &["abcdefgh", "ijklmnop"]; "second_space_in_the_next_span")]
    #[test_case("one 1234\u{26a0}\u{fe0f}", &["one", "1234\u{26a0}\u{fe0f}"]; "emoji_presentation")]
    #[test_case("abcd\tefghijkl", &["abcd\tefgh", "ijkl"]; "tab")]
    fn text_wraps_between_words(text: &str, expected: &[&str]) {
        for rows in wrapped_rows(text, 8) {
            assert_eq!(rows, expected);
        }
    }

    #[test_case("\u{26a0}\u{fe0f}"; "emoji_presentation")]
    #[test_case("e\u{301}"; "combining_mark")]
    #[test_case("\u{1f1fa}\u{1f1f8}"; "flag")]
    #[test_case("\u{1f469}\u{200d}\u{1f4bb}"; "joined_emoji")]
    fn rows_end_between_grapheme_clusters(cluster: &str) {
        const CLUSTERS: usize = 30;
        let run = cluster.repeat(CLUSTERS);
        for markdown in [
            run.clone(),
            format!("> {run}"),
            format!("|{run}|\n|-|"),
            format!("```\n{run}\n```"),
        ] {
            for width in 9..20 {
                let lines = render(&markdown, width);
                let rows = lines_text(&lines);
                let whole: usize = rows.iter().map(|row| row.matches(cluster).count()).sum();
                assert_eq!(whole, CLUSTERS, "{rows:?}");
                assert!(lines.iter().all(|line| line.width() <= width as usize));
            }
        }
    }

    #[test_case("a\nb  \nc\\\nd", &["a", "b", "c", "d"]; "line_breaks")]
    #[test_case("a\r\nb\r\n\r\nc\rd", &["a", "b", "", "c\rd"]; "carriage_returns")]
    #[test_case("a\n\n\n \nb", &["a", "", "b"]; "blank_lines")]
    #[test_case("a/\n  b\n      c", &["a/", "  b", "      c"]; "indented_lines_of_a_paragraph")]
    #[test_case("a\n\n      b\n    c", &["a", "", "│   b", "│ c"]; "indented_code")]
    #[test_case("a\n---\nb", &["a", "────────────", "b"]; "rule_below_text")]
    #[test_case("a\n===\nb\n--\nc\n-", &["a", "===", "b", "--", "c", "-"]; "underlines_stay_text")]
    #[test_case("# a ##\n#b", &["a", "#b"]; "headings")]
    #[test_case("Vec<T>\n<b>c</b>", &["Vec<T>", "<b>c</b>"]; "html")]
    #[test_case("<a>\n- *b*\n\n</a>", &["<a>", "• b", "", "</a>"]; "markdown_below_a_tag")]
    #[test_case("<a x=\"*b*\">", &["<a x=\"*b*\">"]; "markup_in_a_tag")]
    #[test_case("<!-- a -->\n<details>\n\n*b*\n</details>", &["<!-- a -->", "<details>", "", "b", "</details>"]; "comments_and_details")]
    #[test_case("a<br>b <BR /> c<br>\nd", &["a", "b ", "c", "d"]; "br")]
    #[test_case("a\n<br>\nb \\<br>", &["a", "", "b <br>"]; "br_alone_and_escaped")]
    #[test_case("![`a`](b)\n[c][d]", &["![a](b)", "[c][d]"]; "images_and_missing_references")]
    #[test_case("[a]\n\n[a]: _b_\n'c'\n\nd", &["[a]", "", "[a]: _b_", "'c'", "", "d"]; "link_definition")]
    #[test_case("> - [a]: b\n>\n> c", &["│ • [a]: b", "│ ", "│ c"]; "link_definition_in_containers")]
    #[test_case("&amp; \\*a\\*", &["&amp; *a*"]; "entities_and_escapes")]
    #[test_case("\\*a", &["*a"]; "escape_first")]
    #[test_case("~~~ c\na\n~~~", &["", "│ a"]; "tilde_fence")]
    #[test_case("```\na\n\n```", &["", "│ a", "│ "]; "blank_last_line_of_code")]
    #[test_case("```rust", &["```rust"]; "fence_without_a_line_end")]
    fn layout(text: &str, expected: &[&str]) {
        assert_eq!(lines_text(&render(text, 12)), expected);
    }

    #[test_case("[a](b)", &[("a", StyleToken::Link), (" ", StyleToken::Text), ("(b)", StyleToken::LinkTarget)]; "link")]
    #[test_case("[a `b`](<c d> \"e\")", &[("a ", StyleToken::Link), ("b", StyleToken::InlineCode), (" ", StyleToken::Text), ("(<c d> \"e\")", StyleToken::LinkTarget)]; "code_and_title")]
    #[test_case("# [a](b)", &[("a", StyleToken::Link), (" ", StyleToken::Heading), ("(b)", StyleToken::LinkTarget)]; "heading")]
    #[test_case("[a:b](a:b) <cd:e>", &[("a:b", StyleToken::Link), (" ", StyleToken::Text), ("cd:e", StyleToken::Link)]; "text_is_the_url")]
    #[test_case("<ab:c> d", &[("ab:c", StyleToken::Link), (" d", StyleToken::Text)]; "angle_brackets_at_the_start")]
    #[test_case("[a][b] [b]\n\n[b]: c", &[("[a][b] [b]", StyleToken::Text)]; "references")]
    #[test_case("[![a](b)](c)", &[("![a](b)", StyleToken::Link), (" ", StyleToken::Text), ("(c)", StyleToken::LinkTarget)]; "image_in_a_link")]
    #[test_case("[a <bc:d> e](f)", &[("a ", StyleToken::Link), ("bc:d", StyleToken::Link), (" e", StyleToken::Link), (" ", StyleToken::Text), ("(f)", StyleToken::LinkTarget)]; "url_in_the_text")]
    #[test_case("[a](https://b.c)d", &[("a", StyleToken::Link), (" ", StyleToken::Text), ("(https://b.c)", StyleToken::LinkTarget), ("d", StyleToken::Text)]; "letter_after_a_link")]
    #[test_case("a https://b.c/_d_/e. f", &[("a ", StyleToken::Text), ("https://b.c/_d_/e", StyleToken::Link), (". f", StyleToken::Text)]; "bare_url")]
    #[test_case("`https://a.b` c", &[("https://a.b", StyleToken::InlineCode), (" c", StyleToken::Text)]; "url_in_code")]
    #[test_case("https://a.b/__init__.py **c**", &[("https://a.b/__init__.py", StyleToken::Link), (" ", StyleToken::Text), ("c", StyleToken::Text)]; "url_and_bold")]
    fn link_styles(text: &str, expected: &[(&str, StyleToken)]) {
        let lines = render(text, 0);
        let spans = lines[0].spans.iter();
        let spans: Vec<_> = spans.map(|s| (s.text.as_str(), s.style.clone())).collect();
        assert_eq!(spans, expected);
    }

    #[test_case("1. a\n1. b\n5) c", &["1. a", "2. b", "5) c"]; "numbers_count_up")]
    #[test_case("- a\n\n  - b\n\n\n- c", &["• a", "", "  • b", "", "• c"]; "blank_lines_as_in_the_source")]
    #[test_case("1. a\n    - b\n      c", &["1. a", "    • b", "      c"]; "nested_four_spaces")]
    #[test_case("1. a\n   - b\n2. c", &["1. a", "   • b", "2. c"]; "nested_three_spaces")]
    #[test_case("1. a\n  - b\n2. c", &["1. a", "  • b", "2. c"]; "two_spaces_below_a_number")]
    #[test_case("  - a\n  - b", &["  • a", "  • b"]; "indented_list")]
    #[test_case("- a\n\t- b", &["• a", "  • b"]; "tab")]
    #[test_case("-   a\nb\n      c", &["• a", "  b", "    c"]; "lazy_and_deeper_lines")]
    #[test_case("- one two three", &["• one two", "  three"]; "wrapped")]
    #[test_case("- [ ] a\n- [x] b\n- [y] c", &["• ☐ a", "• ☑ b", "• [y] c"]; "checkboxes")]
    #[test_case("- a\n  ```\n  b\n\n   c\n  ```\n- d", &["• a", "", "  │ b", "  │ ", "  │  c", "", "• d"]; "fence")]
    #[test_case("1. ```\n   a\n   ```", &["1. ", "   │ a"]; "fence_first")]
    #[test_case("- ```\n\ta\n  ```", &["• ", "  │   a"]; "tab_in_code")]
    #[test_case("- a\n  > b\n  c", &["• a", "  │ b", "  │ c"]; "quote")]
    #[test_case("> - a\n>   ```\n>   bcdefghijk\n>   ```", &["│ • a", "│ ", "│   │ bcdefg", "│   │hijk"]; "wrapped_code_in_quote")]
    #[test_case("-\n- b", &["• ", "• b"]; "empty_item")]
    #[test_case("- a\n-\n- b", &["• a", "• ", "• b"]; "empty_item_between")]
    fn list_layout(text: &str, expected: &[&str]) {
        assert_eq!(lines_text(&render(text, 12)), expected);
    }

    #[test_case("```md\n# A `b`\n\n- c\n```", &["", "│ A b", "│ ", "│ • c"]; "heading_and_list")]
    #[test_case("```markdown\none two three\n```", &["", "│ one two", "│ three"]; "wrapped_text")]
    #[test_case("````md\n```rs\na\n```\n````", &["", "│ │ a"]; "code_in_the_document")]
    #[test_case("> ```md\n> *a*\n> ```", &["│ │ a"]; "in_a_quote")]
    #[test_case("- ```md\n  a\n  b\n  ```", &["• ", "  │ a", "  │ b"]; "in_a_list")]
    fn nested_markdown_layout(text: &str, expected: &[&str]) {
        assert_eq!(lines_text(&render(text, 12)), expected);
    }

    #[test]
    fn documents_in_code_blocks_nest_only_so_deep() {
        use crate::nested::MAX_DOCUMENTS;
        let text = format!("{}x", "```md\n".repeat(MAX_DOCUMENTS + 2));
        let rows = lines_text(&render(&text, 0));
        let bars = CODE_BAR.repeat(MAX_DOCUMENTS + 1);
        assert_eq!(rows.last(), Some(&format!("{bars}x")), "{rows:?}");
    }

    #[test]
    fn nested_markdown_keeps_its_styles() {
        let lines = render("```md\n**a** `b` [c](d)\n```", TEST_WIDTH);
        assert_eq!(find_span(&lines, "│").unwrap().style, StyleToken::CodeBar);
        assert_eq!(find_span(&lines, "a").unwrap().emphasis, Emphasis::BOLD);
        assert_eq!(
            find_span(&lines, "b").unwrap().style,
            StyleToken::InlineCode
        );
        assert_eq!(find_span(&lines, "c").unwrap().style, StyleToken::Link);
    }

    #[test_case("a\n|b|\n|-|", &["a", "", "╭───╮", "│ b │", "╰───╯"]; "header_only")]
    #[test_case("|a|\n|-|\nb\nc", &["", "╭───╮", "│ a │", "╰───╯", "", "b", "c"]; "text_below")]
    #[test_case("|a|\n|-|\n|[b](c)|", &["", "╭───────╮", "│ a     │", "├───────┤", "│ b (c) │", "╰───────╯"]; "link")]
    #[test_case("|a|\n|-|\n|b<br>c|", &["", "╭───╮", "│ a │", "├───┤", "│ b │", "│ c │", "╰───╯"]; "br")]
    #[test_case("|a|\n|-|\n|b|c|", &["", "╭─────╮", "│ a   │", "├─────┤", "│ b|c │", "╰─────╯"]; "extra_cell")]
    #[test_case("|`a|b`|\n|-|\n|`c\\|d`|", &["", "╭─────╮", "│ a|b │", "├─────┤", "│ c|d │", "╰─────╯"]; "pipe_in_code")]
    #[test_case("- a\n\n  |b|\n  |-|", &["• a", "", "  ╭───╮", "  │ b │", "  ╰───╯"]; "in_list")]
    #[test_case("|a|\n|-|\n|", &["", "╭───╮", "│ a │", "├───┤", "│   │", "╰───╯"]; "row_that_has_only_begun")]
    fn table_layout(text: &str, expected: &[&str]) {
        assert_eq!(lines_text(&render(text, 20)), expected);
    }

    #[test_case("a **b** *c* _d_ ~~e~~", &[("a ", PLAIN), ("b", Emphasis::BOLD), (" ", PLAIN), ("c", Emphasis::ITALIC), (" ", PLAIN), ("d", Emphasis::ITALIC), (" ", PLAIN), ("e", Emphasis::STRIKE)]; "each_kind")]
    #[test_case("*a **b** c*", &[("a ", Emphasis::ITALIC), ("b", BOLD_ITALIC), (" c", Emphasis::ITALIC)]; "nested")]
    #[test_case("***a** b*", &[("a", BOLD_ITALIC), (" b", Emphasis::ITALIC)]; "nested_at_the_start")]
    #[test_case("**a `*b*` c**", &[("a ", Emphasis::BOLD), ("*b*", Emphasis::BOLD), (" c", Emphasis::BOLD)]; "code_in_bold")]
    #[test_case("``a ` b`` ` `` `", &[("a ` b", PLAIN), (" ", PLAIN), ("``", PLAIN)]; "backticks_in_code")]
    #[test_case("**a:**b **`c`**d 好**“e”**好", &[("a:", Emphasis::BOLD), ("b ", PLAIN), ("c", Emphasis::BOLD), ("d 好", PLAIN), ("“e”", Emphasis::BOLD), ("好", PLAIN)]; "bold_next_to_a_letter")]
    #[test_case("~~a:~~b *c:*d", &[("a:", Emphasis::STRIKE), ("b ", PLAIN), ("c:", Emphasis::ITALIC), ("d", PLAIN)]; "strike_and_italics_next_to_a_letter")]
    #[test_case("a*b*c *d*e ~f~ __g__ h_i_j", &[("a*b*c ", PLAIN), ("d", Emphasis::ITALIC), ("e ~f~ __g__ h_i_j", PLAIN)]; "names_and_products")]
    #[test_case("f(**a) g(**b) c ** d", &[("f(**a) g(**b) c ** d", PLAIN)]; "stars_of_arguments")]
    #[test_case("**a*", &[("**a*", PLAIN)]; "closing_stars_still_streaming")]
    fn inline_emphasis(text: &str, expected: &[(&str, Emphasis)]) {
        let lines = render(text, 0);
        let spans: Vec<_> = lines[0]
            .spans
            .iter()
            .map(|span| (span.text.as_str(), span.emphasis))
            .collect();
        assert_eq!(spans, expected);
    }

    #[test]
    fn emphasis_and_code_continue_on_the_next_line() {
        let lines = render("> **a\n> b** `c\n> d`", TEST_WIDTH);
        assert_eq!(lines_text(&lines), ["│ a", "│ b c", "│ d"]);
        assert_eq!(find_span(&lines, "a").unwrap().emphasis, Emphasis::BOLD);
        assert_eq!(find_span(&lines, "b").unwrap().emphasis, Emphasis::BOLD);
        assert_eq!(
            find_span(&lines, "d").unwrap().style,
            StyleToken::InlineCode
        );
    }

    #[test_case("Intro:\n- a\n- b\n\nc"; "list_below_text")]
    #[test_case("- a\n  ```rs\n  b\n  ```\n- c"; "code_in_list")]
    #[test_case("a\n---\nb\n===\nc"; "underlines")]
    #[test_case("> a\n> - b\n>\n> c\n\nd"; "quote")]
    #[test_case("<a>\n- b\n\n[c]: d\n\n**e** f"; "tags_and_definitions")]
    #[test_case("````md\n# a\n- b\n```rs\nc\n```\ne\n````\n\nd"; "nested_markdown")]
    fn finished_lines_keep_their_look_while_streaming(text: &str) {
        let mut streamer = Renderer::streaming();
        let mut shown: Vec<Line> = Vec::new();
        for end in 1..=text.len() {
            let lines = streamer.render(&text[..end], TEST_WIDTH);
            assert_eq!(
                lines,
                Renderer::unwrapped().render(&text[..end], TEST_WIDTH)
            );
            // The last line may still change.
            let finished = shown.len().saturating_sub(1);
            let same = shown.iter().zip(&lines).take_while(|(a, b)| a == b).count();
            assert!(same >= finished, "{:?}", &text[..end]);
            shown = lines;
        }
    }

    #[test]
    fn no_word_disappears() {
        for (text, words) in random_documents() {
            let shown = lines_text(&render(&text, 0)).concat();
            for word in words {
                // What follows a fence on its line names the language, which is not shown.
                let before = text.lines().find_map(|line| line.split_once(&word));
                let is_language =
                    before.is_some_and(|(line, _)| line.contains("```") || line.contains("~~~"));
                assert!(shown.contains(&word) || is_language, "{word} in {text:?}");
            }
        }
    }

    #[test]
    fn rendering_can_start_at_any_block_start() {
        for (text, _) in random_documents() {
            let full = render(&text, TEST_WIDTH);
            for start in block_starts(&text) {
                let tail = render(&text[start..], TEST_WIDTH);
                let tail: Vec<_> = tail.into_iter().skip_while(Line::is_blank).collect();
                assert!(
                    without_source(&full).ends_with(&without_source(&tail)),
                    "{start} in {text:?}"
                );
            }
        }
    }

    #[test]
    fn quote_content_keeps_its_own_styles() {
        let lines = render("> # **h** `c`", TEST_WIDTH);
        assert_eq!(lines[0].kind, LineKind::Heading);
        assert_eq!(lines[0].spans[0].style, StyleToken::QuoteBar);
        let bold = find_span(&lines, "h").unwrap();
        assert_eq!(bold.style, StyleToken::Heading);
        assert_eq!(bold.emphasis, Emphasis::BOLD);
        assert_eq!(
            find_span(&lines, "c").unwrap().style,
            StyleToken::InlineCode
        );
    }

    #[test]
    fn streamed_quote_never_shows_its_marker() {
        const TEXT: &str = "a\n> **b** c\n>\n>> d\n> - e";
        let mut streamer = Renderer::streaming();
        for end in 1..=TEXT.len() {
            let rows = lines_text(&streamer.render(&TEXT[..end], TEST_WIDTH));
            assert!(!rows.concat().contains('>'), "{rows:?}");
        }
    }

    #[test_case(">", ">"; "quotes")]
    #[test_case("+ ", "+"; "lists")]
    #[test_case("> 1. ", "1."; "both")]
    fn long_marker_run_does_not_exhaust_the_stack(marker: &str, end: &str) {
        let lines = render(&marker.repeat(50_000), 0);
        assert!(lines_text(&lines)[0].ends_with(end));
    }

    #[test]
    fn render_leading_newlines_are_stripped() {
        let lines = render("\n\n\nhello", TEST_WIDTH);
        assert!(!lines.is_empty());
        assert_eq!(find_span(&lines, "hello").unwrap().text, "hello");
    }

    #[test]
    fn truncate_long_line_preserves_table_detection() {
        let long_cell = "A".repeat(500);
        let text = format!("| What | Why |\n| --- | --- |\n| Short cell | {long_cell} |");

        let full = Renderer::unwrapped().render(&text, 120);
        assert!(
            full.iter().any(|l| l.kind == LineKind::TableBorder),
            "full text must parse as a table"
        );

        let truncated = truncate_long_lines_at(&text, 500);
        assert_ne!(truncated.as_ref(), text, "truncation must modify the text");

        let trunc = Renderer::unwrapped().render(&truncated, 120);
        assert!(
            trunc.iter().any(|l| l.kind == LineKind::TableBorder),
            "table detection survives truncation (parser is lenient about missing closing |)"
        );
    }
}
