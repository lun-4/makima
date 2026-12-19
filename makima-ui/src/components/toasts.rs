//! The toast stack: plugins describe toasts as data, and this lays them out
//! top-right, newest first, and draws them over everything else.

use std::cell::OnceCell;
use std::sync::Arc;

use makima_agent::{SnapshotLine, SpanStyle};
use makima_domain::id::MakimaId;
use makima_lua::{NoticeLevel, ToastEntry, ToastScope, ToastSnapshot};
use ratatui::Frame;
use ratatui::layout::{Margin, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Clear};
use unicode_width::UnicodeWidthStr;

use super::tool_display::resolve_span_style;
use super::truncate;
use crate::theme;

pub(crate) const MAX_BODY_ROWS: usize = 5;
pub(crate) const MIN_WIDTH: u16 = 24;
/// Below this, half the frame is too thin for a toast, so it spans the frame.
const NARROW_FRAME: u16 = 48;
pub(crate) const NARROW_MARGIN: u16 = 1;
pub(crate) const BORDERS: u16 = 2;
pub(crate) const CUT_MARK: &str = "..";
pub(crate) const CLOSE_MARK: &str = "\u{d7}";
const TITLE_PAD: &str = " ";
const WORD_GAP: char = ' ';
const HARD_BREAK: char = '\n';

/// One run of body text on one row, borrowed from the toast it shows.
struct Piece<'a> {
    row: u16,
    col: u16,
    text: &'a str,
    style: Style,
}

pub(crate) struct PlacedToast<'a> {
    pub(crate) entry: &'a ToastEntry,
    pub(crate) rect: Rect,
    body: Vec<Piece<'a>>,
}

impl PlacedToast<'_> {
    /// The top-right border cell, which holds `×` when the toast can be
    /// dismissed.
    pub(crate) fn close_rect(&self) -> Option<Rect> {
        self.entry
            .spec
            .dismissible
            .then(|| Rect::new(self.rect.right() - 1, self.rect.y, 1, 1))
    }
}

/// The toasts {session} shows: global ones and its own, in opening order.
pub(crate) fn visible(
    snapshot: &ToastSnapshot,
    session: MakimaId,
) -> impl DoubleEndedIterator<Item = &ToastEntry> {
    let session_key = OnceCell::new();
    snapshot
        .entries
        .iter()
        .map(Arc::as_ref)
        .filter(move |entry| match &entry.spec.scope {
            ToastScope::Global => true,
            ToastScope::Session(id) => *id == *session_key.get_or_init(|| session.to_string()),
        })
}

/// Stacks {toasts} (in opening order) down the right edge of {area}, newest
/// on top, until the next one no longer fits.
pub(crate) fn layout<'a>(
    toasts: impl DoubleEndedIterator<Item = &'a ToastEntry>,
    area: Rect,
) -> Vec<PlacedToast<'a>> {
    let (min_width, max_width) = width_bounds(area.width);
    let inner_max = max_width.saturating_sub(BORDERS);
    if inner_max == 0 {
        return Vec::new();
    }
    let mut placed = Vec::new();
    let mut y = area.y;
    for entry in toasts.rev() {
        let (body, rows, widest) = wrap_body(&entry.spec.body, inner_max);
        let title_width = entry
            .spec
            .title
            .as_deref()
            .map_or(0, |title| title.width() + 2 * TITLE_PAD.width());
        let content = u16::try_from(widest.max(title_width)).unwrap_or(u16::MAX);
        let width = content.saturating_add(BORDERS).clamp(min_width, max_width);
        let height = rows + BORDERS;
        if y + height > area.bottom() {
            break;
        }
        placed.push(PlacedToast {
            entry,
            rect: Rect::new(area.right() - width, y, width, height),
            body,
        });
        y += height;
    }
    placed
}

/// The smallest rect covering every toast, if any shows.
pub(crate) fn union(toasts: &[PlacedToast]) -> Option<Rect> {
    toasts
        .iter()
        .map(|toast| toast.rect)
        .reduce(|a, b| a.union(b))
}

pub(crate) fn render(frame: &mut Frame, toasts: &[PlacedToast]) {
    let t = theme::current();
    let body_style = Style::new().fg(t.foreground);
    for toast in toasts {
        let spec = &toast.entry.spec;
        let level = level_style(spec.level);
        let mut block = Block::bordered()
            .border_type(BorderType::Rounded)
            .border_style(level)
            .style(Style::new().bg(t.background));
        if let Some(title) = &spec.title {
            block = block.title(Line::from(vec![
                Span::raw(TITLE_PAD),
                Span::styled(title.as_str(), level),
                Span::raw(TITLE_PAD),
            ]));
        }
        frame.render_widget(Clear, toast.rect);
        frame.render_widget(block, toast.rect);
        let inner = toast.rect.inner(Margin::new(1, 1));
        let buf = frame.buffer_mut();
        for piece in &toast.body {
            let x = inner.x + piece.col;
            buf.set_stringn(
                x,
                inner.y + piece.row,
                piece.text,
                usize::from(inner.right() - x),
                body_style.patch(piece.style),
            );
        }
        if let Some(close) = toast.close_rect() {
            buf[(close.x, close.y)]
                .set_symbol(CLOSE_MARK)
                .set_style(level);
        }
    }
}

fn level_style(level: NoticeLevel) -> Style {
    theme::style_by_name(match level {
        NoticeLevel::Info => "status_dim",
        NoticeLevel::Warn => "warning",
        NoticeLevel::Error => "error",
    })
}

fn span_style(style: &SpanStyle) -> Style {
    match style {
        SpanStyle::Default => Style::new(),
        style => resolve_span_style(style),
    }
}

/// The frame's toast width range: a narrow frame gets one fixed width.
fn width_bounds(frame_width: u16) -> (u16, u16) {
    if frame_width < NARROW_FRAME {
        let width = frame_width.saturating_sub(NARROW_MARGIN);
        (width, width)
    } else {
        (MIN_WIDTH, frame_width / 2)
    }
}

/// Word-wraps {body} to {width} columns over at most [`MAX_BODY_ROWS`] rows;
/// the last ends in [`CUT_MARK`] when text remains. Answers the pieces, the
/// rows they use and the widest row.
fn wrap_body(body: &SnapshotLine, width: u16) -> (Vec<Piece<'_>>, u16, usize) {
    let mut wrap = Wrap {
        pieces: Vec::new(),
        width: usize::from(width),
        row: 0,
        used: 0,
        widest: 0,
    };
    let complete = body.spans.iter().all(|span| {
        let style = span_style(&span.style);
        span.text
            .split(HARD_BREAK)
            .enumerate()
            .all(|(index, line)| (index == 0 || wrap.break_row()) && wrap.line(line, style))
    });
    if !complete {
        wrap.mark_cut();
    }
    (wrap.pieces, wrap.row + 1, wrap.widest)
}

struct Wrap<'a> {
    pieces: Vec<Piece<'a>>,
    width: usize,
    row: u16,
    used: usize,
    widest: usize,
}

impl<'a> Wrap<'a> {
    /// False once the rows run out with text left.
    fn line(&mut self, line: &'a str, style: Style) -> bool {
        line.split_inclusive(WORD_GAP)
            .all(|word| self.word(word, style))
    }

    fn word(&mut self, mut word: &'a str, style: Style) -> bool {
        loop {
            let visible = word.trim_end_matches(WORD_GAP).width();
            if self.used + visible <= self.width {
                self.push(truncate::head(word, self.width - self.used), style);
                return true;
            }
            if self.used == 0 {
                let head = truncate::head(word, self.width);
                if head.is_empty() {
                    return true;
                }
                self.push(head, style);
                word = &word[head.len()..];
            }
            if !self.break_row() {
                return false;
            }
        }
    }

    fn push(&mut self, text: &'a str, style: Style) {
        if text.is_empty() {
            return;
        }
        self.pieces.push(Piece {
            row: self.row,
            col: self.used as u16,
            text,
            style,
        });
        self.used += text.width();
        self.widest = self.widest.max(self.used);
    }

    fn break_row(&mut self) -> bool {
        if usize::from(self.row) + 1 == MAX_BODY_ROWS {
            return false;
        }
        self.row += 1;
        self.used = 0;
        true
    }

    /// Shortens the last row so [`CUT_MARK`] fits after it.
    fn mark_cut(&mut self) {
        let budget = self.width.saturating_sub(CUT_MARK.width());
        while self.used > budget
            && let Some(last) = self.pieces.last_mut()
            && last.row == self.row
        {
            let over = self.used - budget;
            let piece_width = last.text.width();
            if piece_width > over {
                last.text = truncate::head(last.text, piece_width - over);
                self.used = usize::from(last.col) + last.text.width();
            } else {
                self.used = usize::from(last.col);
                self.pieces.pop();
            }
        }
        let style = self
            .pieces
            .last()
            .filter(|piece| piece.row == self.row)
            .map_or_else(Style::new, |piece| piece.style);
        self.push(CUT_MARK, style);
    }
}
