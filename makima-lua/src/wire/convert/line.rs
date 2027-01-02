use std::sync::Arc;

use makima_agent::types::InlineStyle;
use makima_agent::{SnapshotLine, SnapshotSpan, SpanStyle};
use makima_protocol::buffer::{self, Line, Span, Style};
use makima_protocol::reference::Rendering;

use crate::api::renderer::RenderedToken;

/// The wire form of {new}, sharing every line that {old} already has in the
/// same place from the top or from the bottom. Only the others are copied.
pub(in crate::wire) fn wire_lines(old: &[Arc<Line>], new: &[SnapshotLine]) -> Vec<Arc<Line>> {
    new.iter()
        .enumerate()
        .map(|(row, line)| {
            let from_bottom = (row + old.len()).checked_sub(new.len());
            [Some(row), from_bottom]
                .into_iter()
                .flatten()
                .filter_map(|row| old.get(row))
                .find(|known| same_line(known, line))
                .map_or_else(|| Arc::new(wire_line(line)), Arc::clone)
        })
        .collect()
}

fn same_line(wire: &Line, line: &SnapshotLine) -> bool {
    let Line { spans } = wire;
    spans.len() == line.spans.len()
        && spans.iter().zip(&line.spans).all(|(wire, span)| {
            let Span { text, style } = wire;
            *text == span.text && same_style(style, &span.style)
        })
}

fn same_style(wire: &Style, style: &SpanStyle) -> bool {
    match style {
        SpanStyle::Default => *wire == Style::Default,
        SpanStyle::Named(name) => matches!(wire, Style::Named(known) if known == name),
        SpanStyle::Inline(inline) => {
            matches!(wire, Style::Inline(known) if *known == wire_inline(inline))
        }
    }
}

pub(super) fn wire_line(line: &SnapshotLine) -> Line {
    let SnapshotLine { spans } = line;
    Line {
        spans: spans
            .iter()
            .map(|SnapshotSpan { text, style }| Span {
                text: text.clone(),
                style: wire_style(style),
            })
            .collect(),
    }
}

pub(super) fn wire_style(style: &SpanStyle) -> Style {
    match style {
        SpanStyle::Default => Style::Default,
        SpanStyle::Named(name) => Style::Named(name.clone()),
        SpanStyle::Inline(inline) => Style::Inline(wire_inline(inline)),
    }
}

fn wire_inline(style: &InlineStyle) -> buffer::InlineStyle {
    let InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    } = *style;
    buffer::InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    }
}

pub(in crate::wire) fn snapshot_line(line: &Line) -> SnapshotLine {
    let Line { spans } = line;
    SnapshotLine {
        spans: spans
            .iter()
            .map(|Span { text, style }| SnapshotSpan {
                text: text.clone(),
                style: span_style(style),
            })
            .collect(),
    }
}

pub(super) fn span_style(style: &Style) -> SpanStyle {
    match style {
        Style::Default => SpanStyle::Default,
        Style::Named(name) => SpanStyle::Named(name.clone()),
        Style::Inline(inline) => SpanStyle::Inline(snapshot_inline(inline)),
    }
}

fn snapshot_inline(style: &buffer::InlineStyle) -> InlineStyle {
    let buffer::InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    } = *style;
    InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unchanged_lines_are_shared_not_copied() {
        let line = |text: &str| SnapshotLine::plain(text.into());
        let old = wire_lines(&[], &[line("a"), line("b"), line("c")]);
        let new = wire_lines(&old, &[line("a"), line("new"), line("b"), line("c")]);
        let shared: Vec<bool> = new
            .iter()
            .map(|line| old.iter().any(|known| Arc::ptr_eq(known, line)))
            .collect();
        assert_eq!(shared, [true, false, true, true]);
    }
}

pub(in crate::wire) fn rendering(rendered: RenderedToken) -> Rendering {
    let RenderedToken { text, spans, chip } = rendered;
    Rendering {
        text,
        spans: wire_line(&spans).spans,
        chip,
    }
}
