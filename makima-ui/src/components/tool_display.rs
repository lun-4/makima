use super::keybindings;
use super::{AGENT_LINK, DisplayMessage, ToolStatus};

use super::code_view;
use crate::animation::spinner_str;
use crate::theme;
use code_view::RenderLimits;
use code_view::SectionFlags;
use makima_config::DEFAULT_IDENTITY_NAME;
use makima_config::{ClockFormat, ToolOutputLines};
use makima_lua::BuiltinAction;

use std::borrow::Cow;
use std::fmt::Write;
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Instant;

use unicode_width::UnicodeWidthStr;

use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::markdown::{should_truncate, text_to_lines, truncate_output, truncation_notice};
use makima_agent::{
    BufferSnapshot, InstructionBlock, PostLevel, SnapshotSpan, SpanStyle, ToolInput, ToolOutput,
};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use crate::render_worker::RenderWorker;

pub struct RenderCtx<'a> {
    pub started_at: Instant,
    pub width: u16,
    pub tool_output_lines: &'a ToolOutputLines,
}

/// Follows a label without a chip.
const LABEL_SEPARATOR: &str = "> ";
/// Follows a label that is drawn as a chip, and is as wide as what the chip adds
/// to it: a space, the arrow and another space.
pub(crate) const CHIP_SEPARATOR: &str = " > ";
/// Takes the place of the spinner that a plugin drew, once the call is done.
const CALL_DONE_GLYPH: &str = "● ";
/// Spans of this style show the live spinner.
pub(crate) const SPINNER_STYLE: &str = "spinner";
pub(crate) const SPINNER_STYLE_PREFIX: &str = "spinner:";

const CODE_OUTPUT_DIVIDER: &str = "────────────";
/// Instruction blocks have no tool of their own, so they render under this name.
const INSTRUCTIONS_TOOL: &str = "load";
/// Stands in for a tool message whose role carries no name.
const UNNAMED_TOOL: &str = "?";
const THINKING_EXPAND_HINT: &str = " (click to expand)";

const USER_LABEL: &str = "you";
const THINKING_LABEL: &str = "thinking";
const CLOSED_MARKER: &str = "▸";
const OPEN_MARKER: &str = "▾";
const ELLIPSIS: &str = "…";

static ASSISTANT_PREFIX: OnceLock<Arc<str>> = OnceLock::new();
static USER_PREFIX: LazyLock<Arc<str>> = LazyLock::new(|| chip_prefix(USER_LABEL));
static THINKING_PREFIX: LazyLock<Arc<str>> = LazyLock::new(|| label_prefix(THINKING_LABEL));

pub fn label_prefix(label: &str) -> Arc<str> {
    Arc::from(format!("{label}{LABEL_SEPARATOR}"))
}

pub fn chip_prefix(label: &str) -> Arc<str> {
    Arc::from(format!("{label}{CHIP_SEPARATOR}"))
}

/// The assistant label when no plugin policy answers: the configured
/// `identity_name`, lowercased. Static per process, so the first call wins.
pub fn init_assistant_label(identity_name: &str) {
    let _ = ASSISTANT_PREFIX.set(chip_prefix(&identity_name.to_lowercase()));
}

pub fn assistant_prefix() -> Arc<str> {
    Arc::clone(ASSISTANT_PREFIX.get_or_init(|| chip_prefix(DEFAULT_IDENTITY_NAME)))
}

pub fn thinking_prefix() -> Arc<str> {
    Arc::clone(&THINKING_PREFIX)
}

pub struct RoleStyle {
    pub prefix: Arc<str>,
    pub text_style: Style,
    pub prefix_style: Style,
    pub use_markdown: bool,
    pub max_line_bytes: Option<usize>,
}

pub fn assistant_style() -> RoleStyle {
    RoleStyle {
        prefix: assistant_prefix(),
        text_style: theme::current().assistant,
        prefix_style: theme::current().assistant_prefix,
        use_markdown: true,
        max_line_bytes: None,
    }
}

pub fn user_style() -> RoleStyle {
    RoleStyle {
        prefix: Arc::clone(&USER_PREFIX),
        text_style: theme::current().assistant,
        prefix_style: theme::current().user,
        use_markdown: true,
        max_line_bytes: None,
    }
}

pub fn thinking_style() -> RoleStyle {
    RoleStyle {
        prefix: thinking_prefix(),
        text_style: theme::current().thinking,
        prefix_style: theme::current().thinking,
        use_markdown: true,
        max_line_bytes: None,
    }
}

pub fn thinking_indicator(prefix: &str, line_count: usize) -> Vec<Line<'static>> {
    let theme = theme::current();
    vec![Line::from(vec![
        Span::styled(format!("{prefix}... "), theme.thinking),
        Span::styled(format!("({line_count} lines) "), theme.tool_dim),
        Span::styled(THINKING_EXPAND_HINT, theme.thinking),
    ])]
}

pub fn error_style() -> RoleStyle {
    RoleStyle {
        prefix: Arc::from(""),
        text_style: theme::current().error,
        prefix_style: theme::current().tool_error,
        use_markdown: false,
        max_line_bytes: None,
    }
}

pub fn post_style(level: PostLevel) -> RoleStyle {
    let theme = theme::current();
    let (text_style, prefix_style) = match level {
        PostLevel::Info => (theme.tool, theme.tool_dim),
        PostLevel::Warn => (theme.status_notice, theme.status_notice),
        PostLevel::Error => (theme.error, theme.tool_error),
    };
    RoleStyle {
        prefix: Arc::from(""),
        text_style,
        prefix_style,
        use_markdown: false,
        max_line_bytes: None,
    }
}

pub fn system_note_style() -> RoleStyle {
    let dim = theme::current().tool_dim;
    RoleStyle {
        prefix: Arc::from(""),
        text_style: dim,
        prefix_style: dim,
        use_markdown: false,
        max_line_bytes: None,
    }
}

pub fn done_style() -> RoleStyle {
    RoleStyle {
        prefix: Arc::from(""),
        text_style: theme::current()
            .tool_success
            .add_modifier(ratatui::style::Modifier::BOLD),
        prefix_style: theme::current().tool_success,
        use_markdown: false,
        max_line_bytes: None,
    }
}

pub struct ToolLines {
    pub lines: Vec<Line<'static>>,
    pub highlight: Option<HighlightRequest>,
    pub spinner_lines: Vec<(usize, usize)>,
    /// Index of the first live-buffer snapshot line, recorded in the same
    /// pass that lays out `lines`, so click rows can never drift from them.
    pub snapshot_base: Option<usize>,
    pub status: ToolStatus,
    pub truncation: SectionFlags,
}

pub struct HighlightRequest {
    pub range: (usize, usize),
    pub input: Option<Arc<ToolInput>>,
    pub output: Option<Arc<ToolOutput>>,
    pub limits: RenderLimits,
}

impl HighlightRequest {
    fn new(
        range: (usize, usize),
        input: Option<Arc<ToolInput>>,
        output: Option<Arc<ToolOutput>>,
        limits: RenderLimits,
    ) -> Option<Self> {
        if range.0 == range.1 {
            return None;
        }
        let output = output.and_then(|o| match *o {
            ToolOutput::ReadCode { .. }
            | ToolOutput::Diff { .. }
            | ToolOutput::GrepResult { .. }
            | ToolOutput::Instructions { .. } => Some(o),
            ToolOutput::Plain(_)
            | ToolOutput::Markdown(_)
            | ToolOutput::ReadDir(_)
            | ToolOutput::TodoList(_)
            | ToolOutput::Image { .. } => None,
        });
        if input.is_none() && output.is_none() {
            return None;
        }
        Some(Self {
            range,
            input,
            output,
            limits,
        })
    }
}

impl ToolLines {
    /// Keeps the header, and as much of it as fits in one row.
    pub fn into_header(mut self, width: u16) -> Self {
        self.lines.truncate(1);
        if let Some(header) = self.lines.first_mut() {
            cut_to_width(header, width);
        }
        self.spinner_lines.retain(|(line, _)| *line == 0);
        Self {
            highlight: None,
            snapshot_base: None,
            truncation: SectionFlags::default(),
            ..self
        }
    }

    pub fn send_highlight(&self, worker: &RenderWorker) -> Option<u64> {
        let hl = self.highlight.as_ref()?;
        Some(worker.send(hl.input.clone(), hl.output.clone(), hl.limits))
    }
}

fn cut_to_width(line: &mut Line<'static>, width: u16) {
    let width = usize::from(width);
    if line.width() <= width {
        return;
    }
    let mut left = width.saturating_sub(ELLIPSIS.width());
    let mut cut = false;
    let mut kept = Vec::with_capacity(line.spans.len() + 1);
    for span in line.spans.drain(..) {
        let mut text = String::with_capacity(span.content.len());
        // Leaves out control characters, which are not drawn.
        for grapheme in span.styled_graphemes(Style::default()) {
            let Some(rest) = left.checked_sub(grapheme.symbol.width()) else {
                cut = true;
                break;
            };
            left = rest;
            text.push_str(grapheme.symbol);
        }
        kept.push(Span::styled(text, span.style));
        if cut {
            kept.push(Span::styled(ELLIPSIS, theme::current().tool_dim));
            break;
        }
    }
    line.spans = kept;
}

/// The line that stands for the calls {msg} made on the way to its result.
pub fn build_steps_line(msg: &DisplayMessage, open: bool) -> Line<'static> {
    let theme = theme::current();
    let mut spans = vec![Span::styled(steps_summary(msg, open), theme.tool_dim)];
    let failed = failed_calls(msg);
    if failed > 0 {
        spans.push(Span::styled(", ", theme.tool_dim));
        spans.push(Span::styled(format!("{failed} failed"), theme.tool_error));
    }
    Line::from(spans)
}

fn steps_summary(msg: &DisplayMessage, open: bool) -> String {
    let marker = if open { OPEN_MARKER } else { CLOSED_MARKER };
    let shown = msg.calls.len();
    match shown + msg.calls_before {
        1 => format!("{marker} 1 call"),
        calls if calls > shown => format!("{marker} {calls} calls, the last {shown} are shown"),
        calls => format!("{marker} {calls} calls"),
    }
}

fn failed_calls(msg: &DisplayMessage) -> usize {
    let calls = msg.calls.iter();
    calls
        .filter(|call| call.role.tool_status() == Some(ToolStatus::Error))
        .count()
}

pub fn format_timestamp_now(format: ClockFormat) -> String {
    let zoned = Timestamp::now().to_zoned(TimeZone::system());
    zoned.strftime(crate::clock::hms(format)).to_string()
}

/// Names the key that moves a running call off its turn, if one does.
pub fn append_background_hint(line: &mut Line<'static>) {
    if let Some(key) = keybindings::key_of(BuiltinAction::MoveToBackground) {
        line.spans.push(Span::styled(
            format!(" ({key} to background)"),
            theme::current().tool_dim,
        ));
    }
}

pub fn append_right_info(
    line: &mut Line<'static>,
    usage: Option<&str>,
    timestamp: Option<&str>,
    width: u16,
) {
    if usage.is_none() && timestamp.is_none() {
        return;
    }
    let separator = if usage.is_some() && timestamp.is_some() {
        2
    } else {
        0
    };
    let suffix_len =
        usage.map_or(0, UnicodeWidthStr::width) + timestamp.map_or(0, str::len) + separator + 1;
    let header_width: usize = line
        .spans
        .iter()
        .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
        .sum();
    let w = width as usize;
    if header_width + 1 + suffix_len > w {
        return;
    }
    let pad = w - header_width - suffix_len;
    line.spans.push(Span::raw(" ".repeat(pad)));
    if let Some(u) = usage {
        line.spans
            .push(Span::styled(u.to_owned(), theme::current().tool_dim));
        if timestamp.is_some() {
            line.spans.push(Span::raw("  "));
        }
    }
    if let Some(ts) = timestamp {
        line.spans
            .push(Span::styled(ts.to_owned(), theme::current().timestamp));
    }
}

struct ResolvedOutput<'a> {
    text: Option<Cow<'a, str>>,
    skipped: usize,
}

fn resolve_output<'a>(
    output: Option<&'a ToolOutput>,
    body: Option<&'a str>,
    live_output: Option<&'a str>,
    pre_truncated: usize,
    limits: RenderLimits,
) -> ResolvedOutput<'a> {
    let full_text: Option<Cow<'a, str>> = output.and_then(plain_output_text).map(Cow::Borrowed);

    let expanded = limits.is_output_expanded();
    let (raw_text, already_truncated): (Option<Cow<'a, str>>, usize) = if expanded {
        match &full_text {
            Some(t) => (Some(t.clone()), 0),
            None if output.is_some() => {
                return ResolvedOutput {
                    text: None,
                    skipped: 0,
                };
            }
            None => match live_output {
                Some(live) => (Some(Cow::Borrowed(live)), 0),
                None => match body {
                    Some(b) => (Some(Cow::Borrowed(b)), pre_truncated),
                    None => (None, 0),
                },
            },
        }
    } else {
        match (body, &full_text) {
            (Some(b), _) => (Some(Cow::Borrowed(b)), pre_truncated),
            (None, Some(t)) => (Some(t.clone()), 0),
            (None, None) if output.is_some() => {
                return ResolvedOutput {
                    text: None,
                    skipped: 0,
                };
            }
            (None, None) => (None, 0),
        }
    };

    let (text, skipped) = match raw_text {
        Some(t) if !t.is_empty() => {
            let tr = truncate_output(&t, limits.output);
            let s = if tr.skipped > 0 {
                tr.skipped
            } else {
                already_truncated
            };
            (Some(Cow::Owned(tr.kept.into_owned())), s)
        }
        _ => (None, already_truncated),
    };

    ResolvedOutput { text, skipped }
}

struct ToolLineBuilder {
    lines: Vec<Line<'static>>,
    spinner_lines: Vec<(usize, usize)>,
    snapshot_base: Option<usize>,
    content_range: (usize, usize),
    width: u16,
    truncation: SectionFlags,
    limits: RenderLimits,
    markdown: bool,
    status: ToolStatus,
}

impl ToolLineBuilder {
    fn new(
        width: u16,
        expanded: SectionFlags,
        max_output_lines: usize,
        status: ToolStatus,
    ) -> Self {
        let limits = RenderLimits::new(expanded, max_output_lines);
        Self {
            lines: Vec::new(),
            spinner_lines: Vec::new(),
            snapshot_base: None,
            content_range: (0, 0),
            width,
            truncation: SectionFlags::default(),
            limits,
            markdown: false,
            status,
        }
    }

    fn apply_output_format(&mut self, output: Option<&ToolOutput>) {
        if output.is_some_and(ToolOutput::is_markdown) {
            self.markdown = true;
        }
    }

    fn push_header(
        &mut self,
        tool_name: &str,
        header: &str,
        annotation: Option<&str>,
        render_header: Option<&BufferSnapshot>,
        linked: bool,
    ) {
        let mut spans = vec![Span::styled(
            format!("{tool_name}{CHIP_SEPARATOR}"),
            theme::current().tool_prefix,
        )];
        let header_start = spans.len();
        if let Some(snapshot) = render_header {
            if let Some(first_line) = snapshot.lines.first() {
                let line_idx = self.lines.len();
                let spinners = &mut self.spinner_lines;
                bake_spans(
                    &first_line.spans,
                    &mut spans,
                    spinner_str(0),
                    self.status,
                    |span_idx| {
                        spinners.push((line_idx, span_idx));
                    },
                );
            }
        } else {
            spans.push(Span::styled(header.to_owned(), theme::current().tool));
        }
        if linked {
            for span in &mut spans[header_start..] {
                span.style = span.style.add_modifier(AGENT_LINK);
            }
        }
        if let Some(ann) = annotation {
            spans.push(Span::styled(
                format!(" ({ann})"),
                theme::current().tool_annotation,
            ));
        }
        self.lines.push(Line::from(spans));
    }

    fn push_code_content(&mut self, input: Option<&ToolInput>, output: Option<&ToolOutput>) {
        let content = code_view::render_tool_content(input, output, false, self.limits);
        self.truncation.script |= content.truncation.script;
        self.truncation.output |= content.truncation.output;
        let start = self.lines.len();
        self.lines.extend(content.lines);
        self.content_range = (start, self.lines.len());
    }

    fn push_resolved_output(&mut self, resolved: &ResolvedOutput<'_>) {
        if resolved.text.is_none() {
            return;
        }

        if self.content_range.1 > self.content_range.0 {
            self.lines.push(Line::from(Span::styled(
                CODE_OUTPUT_DIVIDER,
                theme::current().tool_dim,
            )));
        }

        if let Some(text) = &resolved.text {
            if self.markdown {
                self.push_markdown_body(text);
            } else {
                push_text_lines(&mut self.lines, text);
            }
            self.push_truncation_count(resolved.skipped);
        }
    }

    fn push_markdown_body(&mut self, text: &str) {
        let style = theme::current().assistant;
        self.lines.extend(text_to_lines(
            text,
            "",
            style,
            style,
            self.width,
            Some(makima_markdown::render::TOOL_OUTPUT_MAX_LINE_BYTES),
        ));
    }

    fn push_truncation_count(&mut self, skipped: usize) {
        if should_truncate(skipped) {
            self.truncation.output = true;
            let text = truncation_notice(skipped);
            self.lines
                .push(Line::from(Span::styled(text, theme::current().tool_dim)));
        }
    }

    fn push_snapshot(&mut self, snapshot: &BufferSnapshot, started_at: Instant) {
        let base = self.lines.len();
        self.snapshot_base = Some(base);
        let total = snapshot.lines.len();
        let frame = spinner_str(started_at.elapsed().as_millis());
        let (lines, spinners) = snapshot_to_lines_range(snapshot, 0..total, frame, self.status);
        self.lines.extend(lines);
        self.spinner_lines
            .extend(spinners.into_iter().map(|(line, span)| (base + line, span)));
    }

    fn finish(self, input: Option<Arc<ToolInput>>, output: Option<Arc<ToolOutput>>) -> ToolLines {
        let highlight = HighlightRequest::new(self.content_range, input, output, self.limits);
        ToolLines {
            lines: self.lines,
            highlight,
            spinner_lines: self.spinner_lines,
            snapshot_base: self.snapshot_base,
            status: self.status,
            truncation: self.truncation,
        }
    }
}

fn push_text_lines(lines: &mut Vec<Line<'static>>, text: &str) {
    let style = theme::current().tool;
    for line in text.lines() {
        lines.push(Line::from(Span::styled(line.to_owned(), style)));
    }
}

/// Bakes snapshot spans onto `out`. `"spinner"`-styled spans bake to the
/// current frame while a tool is in progress, and `on_spinner` gets their
/// span index in the same pass, so animation offsets can never drift from
/// the baked spans. Finished tools bake a static dot instead and record no
/// spinner position, so a stale `"spinner"` span can never keep animating.
fn bake_spans(
    src: &[SnapshotSpan],
    out: &mut Vec<Span<'static>>,
    spinner_frame: &'static str,
    status: ToolStatus,
    mut on_spinner: impl FnMut(usize),
) {
    for span in src {
        if matches!(&span.style, SpanStyle::Named(n) if n == SPINNER_STYLE) {
            let glyph = if status == ToolStatus::InProgress {
                on_spinner(out.len());
                spinner_frame
            } else {
                CALL_DONE_GLYPH
            };
            out.push(Span::styled(glyph, status_style(status)));
        } else {
            out.push(Span::styled(
                span.text.clone(),
                resolve_span_style(&span.style),
            ));
        }
    }
}

pub(crate) fn status_style(status: ToolStatus) -> Style {
    let theme = theme::current();
    match status {
        ToolStatus::InProgress => theme.spinner,
        ToolStatus::Success => theme.tool_success,
        ToolStatus::Error => theme.tool_error,
    }
}

fn snapshot_to_lines_range(
    snapshot: &BufferSnapshot,
    range: std::ops::Range<usize>,
    spinner_frame: &'static str,
    status: ToolStatus,
) -> (Vec<Line<'static>>, Vec<(usize, usize)>) {
    let mut spinners = Vec::new();
    let lines = snapshot.lines[range]
        .iter()
        .enumerate()
        .map(|(i, sline)| {
            let mut spans = Vec::with_capacity(sline.spans.len());
            bake_spans(
                &sline.spans,
                &mut spans,
                spinner_frame,
                status,
                |span_idx| {
                    spinners.push((i, span_idx));
                },
            );
            Line::from(spans)
        })
        .collect();
    (lines, spinners)
}

pub(crate) fn resolve_span_style(style: &SpanStyle) -> Style {
    match style {
        SpanStyle::Default => theme::current().tool,
        SpanStyle::Named(name) => theme::style_by_name(name),
        SpanStyle::Inline(inline) => {
            let mut s = Style::default();
            if let Some((r, g, b)) = inline.fg {
                s = s.fg(Color::Rgb(r, g, b));
            }
            if let Some((r, g, b)) = inline.bg {
                s = s.bg(Color::Rgb(r, g, b));
            }
            if inline.bold {
                s = s.bold();
            }
            if inline.italic {
                s = s.italic();
            }
            if inline.underline {
                s = s.underlined();
            }
            if inline.dim {
                s = s.dim();
            }
            if inline.strikethrough {
                s = s.crossed_out();
            }
            if inline.reversed {
                s = s.reversed();
            }
            s
        }
    }
}

/// [`resolve_span_style`] for spans drawn over a base style: an unstyled
/// span keeps the base instead of taking the tool style.
pub(crate) fn resolve_overlay_span_style(style: &SpanStyle) -> Style {
    match style {
        SpanStyle::Default => Style::new(),
        style => resolve_span_style(style),
    }
}

pub fn build_tool_lines(
    msg: &DisplayMessage,
    status: ToolStatus,
    rctx: &RenderCtx,
    expanded: SectionFlags,
) -> ToolLines {
    let tool_name = msg.role.tool_name().unwrap_or(UNNAMED_TOOL);
    let (header, body) = match msg.text.split_once('\n') {
        Some((h, b)) => (h, Some(b)),
        None => (msg.text.as_str(), None),
    };
    let mut b = ToolLineBuilder::new(
        rctx.width,
        expanded,
        rctx.tool_output_lines.get(tool_name),
        status,
    );
    b.apply_output_format(msg.tool_output.as_deref());
    b.push_header(
        tool_name,
        header,
        msg.annotation.as_deref(),
        msg.render_header.as_ref(),
        msg.agent_link.is_some(),
    );
    let has_snapshot = msg.render_snapshot.is_some();
    b.push_code_content(
        msg.tool_input.as_deref(),
        if has_snapshot {
            None
        } else {
            msg.tool_output.as_deref()
        },
    );
    let show_output = if let Some(ref snapshot) = msg.render_snapshot {
        b.push_snapshot(snapshot, rctx.started_at);
        // A denial can land while the snapshot still shows only the
        // pre-permission script preview, so the error goes below it.
        // But a collapsed snapshot keeps just a window of the output,
        // so checking the full text would duplicate long outputs. The
        // last line is a reliable probe: a tail-keep view always shows
        // it, a bare script preview never does.
        matches!(status, ToolStatus::Error) && {
            let err_text = msg.tool_output.as_deref().map(|o| o.as_text());
            let tail = err_text
                .as_deref()
                .or(body)
                .map_or("", str::trim)
                .lines()
                .next_back()
                .map_or("", str::trim);
            !tail.is_empty() && !snapshot.text().contains(tail)
        }
    } else {
        true
    };
    if show_output {
        let resolved = resolve_output(
            msg.tool_output.as_deref(),
            body,
            msg.live_output.as_deref(),
            msg.truncated_lines,
            b.limits,
        );
        b.push_resolved_output(&resolved);
    }
    b.finish(msg.tool_input.clone(), msg.tool_output.clone())
}

/// What `/` searches for one tool message, built on demand instead of kept
/// beside every rendered segment. It follows the same order
/// [`build_tool_lines`] draws in, except the output is never truncated: a
/// collapsed tool would otherwise hide its own body from search, and a tool
/// still running is searched through its live buffer.
pub fn search_text_for(msg: &DisplayMessage) -> String {
    let (header, body) = match msg.text.split_once('\n') {
        Some((h, b)) => (h, Some(b)),
        None => (msg.text.as_str(), None),
    };
    let mut out = header_search_text(
        msg.role.tool_name().unwrap_or(UNNAMED_TOOL),
        header,
        msg.annotation.as_deref(),
    );

    let output = msg.tool_output.as_deref();
    if let Some(ToolInput::Code { code, .. }) = msg.tool_input.as_deref() {
        push_section(&mut out, code.trim_end());
    }
    if let Some(text) = output.and_then(ToolOutput::structured_display_text) {
        push_section(&mut out, &text);
    }
    if let Some(snapshot) = &msg.render_snapshot {
        push_section(&mut out, &snapshot.text());
    }
    if let Some(text) = output
        .and_then(plain_output_text)
        .or(body)
        .or(msg.live_output.as_deref())
    {
        push_section(&mut out, text);
    }
    out
}

/// An instruction segment sits beside its tool but draws its own blocks, so it
/// searches on its own text.
pub fn instructions_search_text(blocks: &[InstructionBlock]) -> String {
    let (header, annotation) = instructions_header(blocks);
    let mut out = header_search_text(INSTRUCTIONS_TOOL, header, annotation.as_deref());
    for block in blocks {
        push_section(&mut out, &block.content);
    }
    out
}

fn header_search_text(tool: &str, header: &str, annotation: Option<&str>) -> String {
    match annotation {
        Some(ann) => format!("{tool}> {header} ({ann})"),
        None => format!("{tool}> {header}"),
    }
}

fn push_section(out: &mut String, text: &str) {
    out.push('\n');
    out.push_str(text);
}

/// The untruncated output text, for the variants that carry one.
fn plain_output_text(output: &ToolOutput) -> Option<&str> {
    match output {
        ToolOutput::Plain(t) | ToolOutput::Markdown(t) | ToolOutput::ReadDir(t) => {
            Some(t.text.as_str())
        }
        _ => None,
    }
}

pub fn truncate_to_header(text: &mut String) {
    let end = text.find('\n').unwrap_or(text.len());
    text.truncate(end);
}

pub fn append_annotation(ann: &mut Option<String>, suffix: &str) {
    match ann {
        Some(a) => write!(a, " · {suffix}").unwrap(),
        None => *ann = Some(suffix.to_owned()),
    }
}

fn instructions_header(blocks: &[InstructionBlock]) -> (&str, Option<String>) {
    let path = blocks.first().map_or("", |b| b.path.as_str());
    let extra = (blocks.len() > 1).then(|| format!("+{}", blocks.len() - 1));
    (path, extra)
}

pub fn build_instructions_lines(
    blocks: &[InstructionBlock],
    width: u16,
    expanded: bool,
) -> ToolLines {
    let (header, annotation) = instructions_header(blocks);
    let exp = SectionFlags {
        script: false,
        output: expanded,
    };
    let mut b = ToolLineBuilder::new(
        width,
        exp,
        code_view::instruction_limit(expanded),
        ToolStatus::Success,
    );
    b.push_header(
        INSTRUCTIONS_TOOL,
        header,
        annotation.as_deref(),
        None,
        false,
    );

    let start = b.lines.len();
    let has_truncation =
        code_view::render_instructions(blocks, &mut b.lines, b.limits.output, false);
    b.truncation.output |= has_truncation;
    b.content_range = (start, b.lines.len());

    let output = Arc::new(ToolOutput::Instructions {
        blocks: blocks.to_vec(),
    });
    b.finish(None, Some(output))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::theme::ThemesProvider;

    const TOL: ToolOutputLines = ToolOutputLines::DEFAULT;
    const EXPAND_NOTICE: &str = "click to expand";
    use crate::components::{DisplayRole, ToolRole};
    use crate::markdown::TRUNCATION_PREFIX;
    use makima_agent::tools::{BASH_TOOL_NAME, READ_TOOL_NAME, TASK_SPAWN_TOOL_NAME};
    use makima_agent::{SnapshotLine, SnapshotSpan, TextOutput, ToolInput, ToolOutput};
    use test_case::test_case;

    fn test_rctx(width: u16) -> RenderCtx<'static> {
        RenderCtx {
            started_at: Instant::now(),
            width,
            tool_output_lines: &TOL,
        }
    }

    fn exp(both: bool) -> SectionFlags {
        SectionFlags {
            script: both,
            output: both,
        }
    }

    fn code_input() -> Option<ToolInput> {
        Some(ToolInput::Code {
            language: "sh".into(),
            code: "echo hi\n".into(),
        })
    }

    fn code_output() -> Option<ToolOutput> {
        Some(ToolOutput::ReadCode {
            path: "test.rs".into(),
            start_line: 1,
            lines: vec!["fn main() {}".into()],
            total_lines: 1,
            instructions: None,
        })
    }

    fn tool_role(status: ToolStatus, name: &str) -> DisplayRole {
        DisplayRole::Tool(Box::new(ToolRole {
            id: "t1".into(),
            status,
            name: name.into(),
        }))
    }

    fn plain_output() -> Option<ToolOutput> {
        Some(ToolOutput::Plain("ok".into()))
    }

    fn bash_msg(
        text: &str,
        status: ToolStatus,
        input: Option<ToolInput>,
        output: Option<ToolOutput>,
    ) -> DisplayMessage {
        DisplayMessage {
            tool_input: input.map(Arc::new),
            tool_output: output.map(Arc::new),
            ..DisplayMessage::new(tool_role(status, BASH_TOOL_NAME), text.into())
        }
    }

    #[test_case(code_input(),  code_output(),   true,  true  ; "code_input_keeps_code_output")]
    #[test_case(None,          code_output(),   true,  true  ; "code_output_only")]
    #[test_case(None,          plain_output(),  false, false ; "no_content_no_highlight")]
    fn highlight_request(
        input: Option<ToolInput>,
        output: Option<ToolOutput>,
        expect_highlight: bool,
        expect_output: bool,
    ) {
        let msg = bash_msg("header\nbody", ToolStatus::Success, input, output);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        assert_eq!(tl.highlight.is_some(), expect_highlight);
        if let Some(hl) = &tl.highlight {
            assert_eq!(hl.output.is_some(), expect_output);
        }
    }

    fn has_styled_span(spans: &[Span<'_>], text: &str, style: Style) -> bool {
        spans
            .iter()
            .any(|s| s.content.contains(text) && s.style == style)
    }

    fn lines_text(tl: &ToolLines) -> String {
        tl.lines
            .iter()
            .flat_map(|l| l.spans.iter())
            .map(|s| s.content.as_ref())
            .collect::<Vec<_>>()
            .join("")
    }

    #[test_case(ToolStatus::InProgress, None           ; "live_streaming_shows_body")]
    #[test_case(ToolStatus::Success,    plain_output() ; "done_with_plain_output_shows_body")]
    fn bash_body_visible(status: ToolStatus, output: Option<ToolOutput>) {
        let msg = bash_msg("echo hi\nline1\nline2", status, code_input(), output);
        let tl = build_tool_lines(&msg, status, &test_rctx(80), SectionFlags::default());
        let text = lines_text(&tl);
        assert!(text.contains("line1"));
        assert!(text.contains("line2"));
    }

    fn line_has_styled(tl: &ToolLines, text: &str, style: Style) -> bool {
        tl.lines
            .iter()
            .any(|l| has_styled_span(&l.spans, text, style))
    }

    #[test_case("header\nbody\nmore", "header" ; "multiline")]
    #[test_case("header",            "header" ; "single_line")]
    fn truncate_to_header_cases(input: &str, expected: &str) {
        let mut text = input.to_string();
        truncate_to_header(&mut text);
        assert_eq!(text, expected);
    }

    fn tool_msg() -> DisplayMessage {
        bash_msg("cmd", ToolStatus::Success, None, None)
    }

    #[test_case(80, true  ; "shown_when_width_sufficient")]
    #[test_case(10, false ; "hidden_when_too_narrow")]
    fn append_right_info_timestamp_visibility(width: u16, expect_timestamp: bool) {
        let msg = tool_msg();
        let mut tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let span_count_before = tl.lines[0].spans.len();
        append_right_info(&mut tl.lines[0], None, Some("12:34:56"), width);
        if expect_timestamp {
            let last = tl.lines[0].spans.last().unwrap();
            assert_eq!(last.style, theme::current().timestamp);
            assert!(tl.lines[0].spans.len() > span_count_before);
        } else {
            assert_eq!(tl.lines[0].spans.len(), span_count_before);
        }
    }

    #[test]
    fn annotation_rendered_on_header() {
        let mut msg = tool_msg();
        msg.annotation = Some("2m timeout".into());
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        assert!(text.contains("(2m timeout)"));
    }

    #[test]
    fn task_output_body_visible() {
        let msg = task_msg("**bold** and `code`".into());
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        assert!(text.contains("bold"));
        assert!(text.contains("code"));
    }

    fn task_msg(output: String) -> DisplayMessage {
        DisplayMessage {
            tool_output: Some(Arc::new(ToolOutput::Markdown(output.into()))),
            ..DisplayMessage::new(
                tool_role(ToolStatus::Success, TASK_SPAWN_TOOL_NAME),
                "Find auth".into(),
            )
        }
    }

    fn n_lines(n: usize) -> String {
        (0..n)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn assert_truncation_styled(tl: &ToolLines) {
        let last = tl.lines.last().unwrap();
        let span = last
            .spans
            .iter()
            .find(|s| s.content.contains(TRUNCATION_PREFIX));
        assert!(span.is_some(), "expected truncation prefix");
        assert_eq!(span.unwrap().style, theme::current().tool_dim);
    }

    fn task_truncation_tl(output: String) -> ToolLines {
        let msg = task_msg(output);
        build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        )
    }

    #[test]
    fn task_output_truncated_and_styled() {
        let task_max = TOL.task_spawn;
        let tl = task_truncation_tl(n_lines(200));
        let body_lines = tl.lines.len() - 1;
        assert!(
            body_lines <= task_max + 1,
            "expected at most {} body lines, got {body_lines}",
            task_max + 1,
        );
        assert_truncation_styled(&tl);
    }

    fn assert_hr_fits(tl: &ToolLines, width: u16) {
        let hr_line = tl
            .lines
            .iter()
            .find(|l| l.spans.iter().any(|s| s.content.contains('─')));
        assert!(hr_line.is_some());
        let total_width: usize = hr_line
            .unwrap()
            .spans
            .iter()
            .map(|s| s.content.chars().count())
            .sum();
        assert!(
            total_width <= width as usize,
            "HR ({total_width} chars) should fit in {width} cols"
        );
    }

    #[test]
    fn task_hr_fits_within_indented_width() {
        let width: u16 = 60;
        let msg = task_msg("before\n\n---\n\nafter".into());
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(width),
            SectionFlags::default(),
        );
        assert_hr_fits(&tl, width);
    }

    fn index_msg(body: &str) -> DisplayMessage {
        DisplayMessage {
            tool_output: Some(Arc::new(ToolOutput::Plain(body.to_owned().into()))),
            ..DisplayMessage::new(
                tool_role(ToolStatus::Success, "index"),
                format!("src/lib.rs\n{body}"),
            )
        }
    }

    #[test]
    fn index_output_truncated_at_max_lines() {
        let body: String = (0..150).map(|i| format!("  line_{i}\n")).collect();
        let msg = index_msg(&body);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        assert!(text.contains("line_0"));
        assert!(!text.contains("line_149"));
        assert!(text.contains(TRUNCATION_PREFIX));
    }

    fn snapshot_msg(snapshot: BufferSnapshot) -> DisplayMessage {
        DisplayMessage {
            tool_output: Some(Arc::new(ToolOutput::Plain("plain fallback".into()))),
            render_snapshot: Some(snapshot),
            ..DisplayMessage::new(
                tool_role(ToolStatus::Success, "index"),
                "src/lib.rs\nplain fallback".into(),
            )
        }
    }

    fn make_snapshot(lines: Vec<Vec<SnapshotSpan>>) -> BufferSnapshot {
        BufferSnapshot {
            lines: Arc::new(
                lines
                    .into_iter()
                    .map(|spans| SnapshotLine { spans })
                    .collect(),
            ),
        }
    }

    #[test]
    fn snapshot_search_text_derives_from_rendered_lines() {
        let snapshot = make_snapshot(vec![vec![SnapshotSpan {
            text: "import asyncio".into(),
            style: SpanStyle::Named("keyword".into()),
        }]]);
        let text = search_text_for(&snapshot_msg(snapshot));
        assert!(
            text.contains("import asyncio"),
            "search must index the rendered snapshot body, got: {text}"
        );
    }

    #[test]
    fn snapshot_base_recorded_where_snapshot_lines_start() {
        let snapshot = make_snapshot(vec![
            vec![SnapshotSpan {
                text: "child one".into(),
                style: SpanStyle::Default,
            }],
            vec![SnapshotSpan {
                text: "child two".into(),
                style: SpanStyle::Default,
            }],
        ]);
        let tl = build_tool_lines(
            &snapshot_msg(snapshot),
            ToolStatus::InProgress,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let base = tl.snapshot_base.expect("snapshot must record its base");
        let line_text = |i: usize| {
            tl.lines[i]
                .spans
                .iter()
                .map(|s| s.content.as_ref())
                .collect::<String>()
        };
        assert!(line_text(base).contains("child one"));
        assert!(line_text(base + 1).contains("child two"));
    }

    #[test]
    fn snapshot_base_absent_without_snapshot() {
        let msg = DisplayMessage {
            render_snapshot: None,
            ..snapshot_msg(make_snapshot(vec![]))
        };
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        assert_eq!(tl.snapshot_base, None);
    }

    #[test]
    fn header_spinner_span_is_recorded_after_the_label() {
        let header = make_snapshot(vec![vec![
            SnapshotSpan {
                text: "3 tools ".into(),
                style: SpanStyle::Default,
            },
            SnapshotSpan {
                text: "· ".into(),
                style: SpanStyle::Named(SPINNER_STYLE.into()),
            },
        ]]);
        let msg = DisplayMessage {
            render_header: Some(header),
            render_snapshot: None,
            ..snapshot_msg(make_snapshot(vec![]))
        };
        let tl = build_tool_lines(
            &msg,
            ToolStatus::InProgress,
            &test_rctx(80),
            SectionFlags::default(),
        );
        // `tool> ` prefix + "3 tools " sit before the header spinner.
        assert_eq!(tl.spinner_lines, vec![(0, 2)]);
    }

    const DENIAL_MSG: &str = "Permission denied: user rejected";

    fn error_snapshot_msg(snapshot_lines: &[&str], output: &str) -> DisplayMessage {
        DisplayMessage {
            role: tool_role(ToolStatus::Error, "code_execution"),
            text: "2 lines".into(),
            tool_output: Some(Arc::new(ToolOutput::Plain(output.into()))),
            ..snapshot_msg(make_snapshot(
                snapshot_lines
                    .iter()
                    .map(|t| {
                        vec![SnapshotSpan {
                            text: (*t).into(),
                            style: SpanStyle::Default,
                        }]
                    })
                    .collect(),
            ))
        }
    }

    #[test_case(
        &["1 print('hi')"], DENIAL_MSG,
        Some("1 print('hi')"), None
        ; "denial_shown_below_script_preview")]
    #[test_case(
        &[DENIAL_MSG], DENIAL_MSG,
        None, None
        ; "denial_in_snapshot_not_duplicated")]
    #[test_case(
        &["... (15 lines) (click to expand)", "tail line", "Exit code: 2"],
        "head line\ntail line\nExit code: 2",
        None, Some("head line")
        ; "collapsed_tail_view_not_duplicated")]
    fn error_snapshot_output_renders_once(
        snapshot: &[&str],
        output: &str,
        shown: Option<&str>,
        hidden: Option<&str>,
    ) {
        let msg = error_snapshot_msg(snapshot, output);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Error,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        let tail = output.lines().next_back().unwrap();
        assert_eq!(
            text.matches(tail).count(),
            1,
            "output tail must render exactly once: {text}"
        );
        if let Some(shown) = shown {
            assert!(text.contains(shown), "snapshot content must stay: {text}");
        }
        if let Some(hidden) = hidden {
            assert!(
                !text.contains(hidden),
                "hidden lines must stay hidden: {text}"
            );
        }
    }

    #[test]
    fn snapshot_renders_styled_spans() {
        let snapshot = make_snapshot(vec![vec![
            SnapshotSpan {
                text: "pub".into(),
                style: SpanStyle::Named("keyword".into()),
            },
            SnapshotSpan {
                text: " fn main()".into(),
                style: SpanStyle::Named("tool".into()),
            },
        ]]);
        let msg = snapshot_msg(snapshot);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let t = theme::current();
        assert!(line_has_styled(&tl, "pub", t.index_keyword));
        assert!(line_has_styled(&tl, " fn main()", t.tool));
    }

    #[test]
    fn snapshot_overrides_text_output() {
        let snapshot = make_snapshot(vec![vec![SnapshotSpan {
            text: "from_snapshot".into(),
            style: SpanStyle::Default,
        }]]);
        let msg = snapshot_msg(snapshot);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        assert!(text.contains("from_snapshot"));
        assert!(!text.contains("plain fallback"));
        assert!(
            search_text_for(&msg).contains("plain fallback"),
            "search must reach the tool output the snapshot hides"
        );
    }

    #[test_case(None,       None,    "bash",  false ; "none_output_none_body")]
    #[test_case(None,       Some("hello"), "bash", true ; "none_output_with_body")]
    #[test_case(
        Some(ToolOutput::Plain("world".into())), None, "bash", true
        ; "plain_no_body_uses_plain"
    )]
    #[test_case(
        Some(ToolOutput::Plain("world".into())), Some("override"), "bash", true
        ; "body_takes_priority_over_plain"
    )]
    #[test_case(
        Some(ToolOutput::Plain(String::new().into())), None, "bash", false
        ; "empty_plain_resolves_to_none"
    )]
    #[test_case(
        Some(ToolOutput::ReadDir(TextOutput { text: "dir listing".into(), instructions: None, state: None })),
        None, "read", true
        ; "readdir_uses_text_field"
    )]
    #[test_case(
        Some(ToolOutput::ReadCode { path: "a.rs".into(), start_line: 1, lines: vec![], total_lines: 0, instructions: None }),
        None, "read", false
        ; "structured_output_resolves_to_none"
    )]
    fn resolve_output_text_presence(
        output: Option<ToolOutput>,
        body: Option<&str>,
        tool: &str,
        expect_text: bool,
    ) {
        let limits = RenderLimits::new(SectionFlags::default(), TOL.get(tool));
        let resolved = resolve_output(output.as_ref(), body, None, 0, limits);
        assert_eq!(resolved.text.is_some(), expect_text);
    }

    #[test]
    fn resolve_output_pre_truncated_forwarded() {
        let limits = RenderLimits::new(SectionFlags::default(), TOL.get("bash"));
        let resolved = resolve_output(None, Some("short"), None, 42, limits);
        assert_eq!(resolved.skipped, 42);
    }

    #[test]
    fn resolve_output_truncation_overrides_pre_truncated() {
        let long = n_lines(200);
        let limits = RenderLimits::new(SectionFlags::default(), TOL.get("bash"));
        let resolved = resolve_output(None, Some(&long), None, 5, limits);
        assert!(resolved.skipped > 5);
    }

    fn bash_output_msg(line_count: usize, live: bool) -> DisplayMessage {
        let full_body = n_lines(line_count);
        let tr = truncate_output(&full_body, TOL.get("bash"));
        let text = if tr.kept.is_empty() {
            "header".into()
        } else {
            format!("header\n{}", tr.kept)
        };
        let truncated_lines = tr.skipped;
        let (status, tool_output, live_output) = if live {
            (ToolStatus::InProgress, None, Some(full_body))
        } else {
            (
                ToolStatus::Success,
                Some(Arc::new(ToolOutput::Plain(full_body.into()))),
                None,
            )
        };
        DisplayMessage {
            tool_output,
            live_output,
            truncated_lines,
            ..DisplayMessage::new(tool_role(status, BASH_TOOL_NAME), text)
        }
    }

    #[test]
    fn bash_expanded_live_output() {
        let msg = bash_output_msg(200, true);
        let collapsed = build_tool_lines(&msg, ToolStatus::InProgress, &test_rctx(80), exp(false));
        let expanded = build_tool_lines(&msg, ToolStatus::InProgress, &test_rctx(80), exp(true));
        let collapsed_text = lines_text(&collapsed);
        let expanded_text = lines_text(&expanded);
        assert!(collapsed.truncation.any());
        assert!(!expanded.truncation.any());
        assert!(expanded_text.contains("line 0"));
        assert!(expanded_text.contains("line 199"));
        assert!(collapsed_text.contains("line 0"));
        assert!(!collapsed_text.contains("line 199"));
    }

    fn bash_lines_msg(line_count: usize) -> DisplayMessage {
        bash_output_msg(line_count, false)
    }

    fn read_output_msg(line_count: usize) -> DisplayMessage {
        read_output_msg_with(line_count, "line", None)
    }

    #[test_case(bash_lines_msg, 200, true, false ; "bash_expanded_shows_all")]
    #[test_case(bash_lines_msg, 200, false, true ; "bash_collapsed_truncates")]
    #[test_case(bash_lines_msg, 3, false, false ; "bash_short_no_truncation")]
    #[test_case(read_output_msg, 20, false, true ; "read_collapsed_truncates")]
    #[test_case(read_output_msg, 20, true, false ; "read_expanded_shows_all")]
    #[test_case(read_output_msg, 3, false, false ; "read_short_no_truncation")]
    fn output_truncation(
        make_msg: fn(usize) -> DisplayMessage,
        line_count: usize,
        expanded: bool,
        truncated: bool,
    ) {
        let msg = make_msg(line_count);
        let tl = build_tool_lines(&msg, ToolStatus::Success, &test_rctx(80), exp(expanded));
        assert_eq!(tl.truncation.any(), truncated);
        assert_eq!(lines_text(&tl).contains(EXPAND_NOTICE), truncated);
    }

    fn read_msg_with_instructions(code_lines: usize, instruction_lines: usize) -> DisplayMessage {
        let inst_content: String = (0..instruction_lines)
            .map(|i| format!("inst {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        read_output_msg_with(
            code_lines,
            "code",
            Some(vec![InstructionBlock {
                path: "AGENTS.md".into(),
                content: inst_content,
            }]),
        )
    }

    fn read_output_msg_with(
        line_count: usize,
        prefix: &str,
        instructions: Option<Vec<InstructionBlock>>,
    ) -> DisplayMessage {
        let lines: Vec<String> = (0..line_count).map(|i| format!("{prefix} {i}")).collect();
        DisplayMessage {
            tool_output: Some(Arc::new(ToolOutput::ReadCode {
                path: "main.rs".into(),
                start_line: 1,
                lines,
                total_lines: line_count,
                instructions,
            })),
            ..DisplayMessage::new(
                tool_role(ToolStatus::Success, READ_TOOL_NAME),
                "read /src/main.rs".into(),
            )
        }
    }

    #[test_case(false, true,  false ; "collapsed_truncates_instructions")]
    #[test_case(true,  false, true  ; "expanded_shows_all_instructions")]
    fn instructions_segment(expanded: bool, expect_truncation: bool, expect_all_visible: bool) {
        let msg = read_msg_with_instructions(3, 30);
        let output = msg.tool_output.as_deref().unwrap();
        let blocks = output.instructions().unwrap();
        let tl = build_instructions_lines(blocks, 80, expanded);
        assert_eq!(tl.truncation.any(), expect_truncation);
        let text = lines_text(&tl);
        assert_eq!(text.contains("inst 29"), expect_all_visible);
    }

    #[test]
    fn read_code_tool_lines_exclude_instructions() {
        let msg = read_msg_with_instructions(3, 30);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        assert!(
            !text.contains("inst 0"),
            "instruction content should not appear in read tool lines"
        );
    }

    #[test]
    fn instructions_has_highlight_request() {
        let blocks = vec![InstructionBlock {
            path: "agents.md".into(),
            content: "follow style guide".into(),
        }];
        let tl = build_instructions_lines(&blocks, 80, false);
        assert!(tl.highlight.is_some());
        let text = lines_text(&tl);
        assert!(text.contains("follow style guide"));
    }

    #[test]
    fn snapshot_empty_has_no_content_lines() {
        let snapshot = make_snapshot(vec![]);
        let msg = snapshot_msg(snapshot);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        assert!(
            !lines_text(&tl).contains("plain fallback"),
            "snapshot present means text path should not be used"
        );
        assert_eq!(tl.lines.len(), 1, "only the header line");
    }

    #[test]
    fn snapshot_within_limit_no_truncation() {
        let lines: Vec<Vec<SnapshotSpan>> = (0..3)
            .map(|i| {
                vec![SnapshotSpan {
                    text: format!("row_{i}"),
                    style: SpanStyle::Default,
                }]
            })
            .collect();
        let snapshot = make_snapshot(lines);
        let msg = snapshot_msg(snapshot);
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        let text = lines_text(&tl);
        assert!(text.contains("row_0"));
        assert!(text.contains("row_2"));
        assert!(!text.contains(TRUNCATION_PREFIX));
    }

    #[test]
    fn snapshot_search_text_uses_tool_output_not_body() {
        let snapshot = make_snapshot(vec![vec![SnapshotSpan {
            text: "visible".into(),
            style: SpanStyle::Default,
        }]]);
        let msg = DisplayMessage {
            tool_output: Some(Arc::new(ToolOutput::Plain("llm_output_here".into()))),
            render_snapshot: Some(snapshot),
            ..DisplayMessage::new(
                tool_role(ToolStatus::Success, "index"),
                "src/lib.rs\nbody_text_here".into(),
            )
        };
        let _tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        assert!(
            search_text_for(&msg).contains("llm_output_here"),
            "search text should come from ToolOutput::Plain, not body text"
        );
    }

    #[test]
    fn snapshot_search_text_falls_back_to_body_when_no_plain_output() {
        let snapshot = make_snapshot(vec![vec![SnapshotSpan {
            text: "visible".into(),
            style: SpanStyle::Default,
        }]]);
        let msg = DisplayMessage {
            render_snapshot: Some(snapshot),
            ..DisplayMessage::new(
                tool_role(ToolStatus::Success, "index"),
                "header\nbody_fallback".into(),
            )
        };
        assert!(
            search_text_for(&msg).contains("body_fallback"),
            "search text should fall back to msg body when no plain output"
        );
    }

    #[test]
    fn search_text_reaches_the_live_buffer_of_a_running_tool() {
        const LIVE_TEXT: &str = "streaming_line";
        let msg = DisplayMessage {
            live_output: Some(LIVE_TEXT.into()),
            ..DisplayMessage::new(
                tool_role(ToolStatus::InProgress, "bash"),
                "cargo build".into(),
            )
        };
        assert!(
            search_text_for(&msg).contains(LIVE_TEXT),
            "a tool still running is only searchable through its live buffer"
        );
    }

    #[test]
    fn resolve_span_style_inline_all_modifiers() {
        use makima_agent::types::InlineStyle;
        let style = SpanStyle::Inline(InlineStyle {
            fg: Some((10, 20, 30)),
            bg: Some((40, 50, 60)),
            bold: true,
            italic: true,
            underline: true,
            dim: true,
            strikethrough: true,
            reversed: true,
        });
        let resolved = resolve_span_style(&style);
        assert_eq!(resolved.fg, Some(Color::Rgb(10, 20, 30)));
        assert_eq!(resolved.bg, Some(Color::Rgb(40, 50, 60)));
        use ratatui::style::Modifier;
        assert!(resolved.add_modifier.contains(Modifier::BOLD));
        assert!(resolved.add_modifier.contains(Modifier::ITALIC));
        assert!(resolved.add_modifier.contains(Modifier::UNDERLINED));
        assert!(resolved.add_modifier.contains(Modifier::DIM));
        assert!(resolved.add_modifier.contains(Modifier::CROSSED_OUT));
        assert!(resolved.add_modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn default_span_resolves_to_theme_tool() {
        let _guard = theme::theme_test_guard();
        theme::InMemoryThemesProvider::bundled()
            .install("dracula")
            .unwrap();
        assert_eq!(
            resolve_span_style(&SpanStyle::Default),
            theme::current().tool
        );
    }

    #[test]
    fn snapshot_multi_span_line_preserves_order() {
        let snapshot = make_snapshot(vec![vec![
            SnapshotSpan {
                text: "aaa".into(),
                style: SpanStyle::Default,
            },
            SnapshotSpan {
                text: "bbb".into(),
                style: SpanStyle::Named("dim".into()),
            },
            SnapshotSpan {
                text: "ccc".into(),
                style: SpanStyle::Default,
            },
        ]]);
        let (lines, _) = snapshot_to_lines_range(&snapshot, 0..1, "⠋ ", ToolStatus::InProgress);
        let texts: Vec<&str> = lines[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(texts, vec!["aaa", "bbb", "ccc"]);
    }

    #[test]
    fn spinner_spans_bake_to_frame_and_record_positions() {
        let snapshot = make_snapshot(vec![
            vec![SnapshotSpan {
                text: "plain".into(),
                style: SpanStyle::Default,
            }],
            vec![
                SnapshotSpan {
                    text: "before ".into(),
                    style: SpanStyle::Default,
                },
                SnapshotSpan {
                    text: "· ".into(),
                    style: SpanStyle::Named(SPINNER_STYLE.into()),
                },
            ],
        ]);
        let (lines, spinners) =
            snapshot_to_lines_range(&snapshot, 0..2, "⠹ ", ToolStatus::InProgress);
        assert_eq!(spinners, vec![(1, 1)]);
        assert_eq!(lines[1].spans[1].content.as_ref(), "⠹ ");
    }

    #[test_case(ToolStatus::Success ; "success_bakes_dot")]
    #[test_case(ToolStatus::Error ; "error_bakes_dot")]
    fn done_snapshot_with_spinner_span_bakes_dot_and_records_no_spinner(status: ToolStatus) {
        let snapshot = make_snapshot(vec![vec![
            SnapshotSpan {
                text: "child ".into(),
                style: SpanStyle::Default,
            },
            SnapshotSpan {
                text: "· ".into(),
                style: SpanStyle::Named(SPINNER_STYLE.into()),
            },
        ]]);
        let tl = build_tool_lines(
            &snapshot_msg(snapshot),
            status,
            &test_rctx(80),
            SectionFlags::default(),
        );
        assert_eq!(tl.spinner_lines, vec![]);
        let body = tl.lines.get(1).expect("snapshot body line");
        let dot = body.spans.last().expect("baked dot span");
        assert_eq!(dot.content.as_ref(), CALL_DONE_GLYPH);
    }

    #[test]
    fn done_header_with_spinner_span_bakes_dot_and_records_no_spinner() {
        let header = make_snapshot(vec![vec![
            SnapshotSpan {
                text: "3 tools ".into(),
                style: SpanStyle::Default,
            },
            SnapshotSpan {
                text: "· ".into(),
                style: SpanStyle::Named(SPINNER_STYLE.into()),
            },
        ]]);
        let msg = DisplayMessage {
            render_header: Some(header),
            render_snapshot: None,
            ..snapshot_msg(make_snapshot(vec![]))
        };
        let tl = build_tool_lines(
            &msg,
            ToolStatus::Success,
            &test_rctx(80),
            SectionFlags::default(),
        );
        assert_eq!(tl.spinner_lines, vec![]);
        let header_line = tl.lines.first().expect("header line");
        let dot = header_line.spans.last().expect("baked dot span");
        assert_eq!(dot.content.as_ref(), CALL_DONE_GLYPH);
    }

    /// A cut header is as wide as the row and keeps the spans in front of the
    /// cut. Characters that are not drawn, such as a tab, take no room.
    #[test_case(&["\té"], "éé" ; "tab_in_the_cut_span")]
    #[test_case(&["a\tb", "SECOND", "x"], "abSECONDx" ; "tab_in_an_earlier_span")]
    #[test_case(&["\u{1b}[31m", "日本"], "[31m日本" ; "escape_before_double_width")]
    fn cut_header_ends_where_the_row_does(spans: &[&str], start: &str) {
        const WIDTH: u16 = 20;
        const REPEATS: usize = 100;
        let (last, spans) = spans.split_last().unwrap();
        let mut line: Line<'static> = spans.iter().map(|text| (*text).to_owned()).collect();
        line.push_span(last.repeat(REPEATS));
        cut_to_width(&mut line, WIDTH);

        let text = line.to_string();
        assert!(text.starts_with(start), "{text:?}");
        assert!(text.ends_with(ELLIPSIS), "{text:?}");
        let width = line.width();
        assert!((WIDTH - 1..=WIDTH).contains(&(width as u16)), "{width}");
    }

    #[test]
    fn header_that_fits_without_its_control_characters_is_whole() {
        const WIDTH: u16 = 20;
        let mut line = Line::from(format!("{}ls", "\t".repeat(WIDTH.into())));
        cut_to_width(&mut line, WIDTH);
        assert_eq!(line.to_string(), "ls");
    }
}
