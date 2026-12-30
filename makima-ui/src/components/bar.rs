//! The bar widget: plugins describe bar items as data, and this filters them
//! for the chat on screen, fits them to the width, and draws them.

use std::cmp::Ordering;
use std::fmt::{self, Write};
use std::str;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use makima_domain::id::AgentId;
use makima_lua::{
    BarEntry, BarRow, BarScope, BarSide, BarSnapshot, BarSpan, BarSpanKind, BarTruncate,
};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};

use super::split_layout::MIN_CHAT_ROWS;
use super::tool_display::resolve_overlay_span_style;
use super::truncate::{self, drawn_width};
use crate::animation::{animation_elapsed_ms, spinner_frame};
use crate::click::ClickTarget;
use crate::repaint::Cadence;
use crate::theme;

pub(crate) const CUT_MARK: &str = "..";
const GAP: usize = 1;
const MS_PER_SEC: u64 = 1000;
const SECS_PER_MINUTE: u64 = 60;
const SECS_PER_HOUR: u64 = 3600;
/// Room for the longest dynamic label: `u64::MAX` hours and their minutes.
const SHORT_CAPACITY: usize = 32;

/// Who is looking: the focused session (its id as plugins write it) and the
/// agent whose chat is on screen, and whether provider-scoped items wait for
/// plugins to catch up.
pub struct Viewer<'a> {
    pub session: &'a str,
    pub agent: Option<AgentId>,
    pub suppress_provider: bool,
}

/// The items {viewer} sees, in either bar.
pub fn visible<'a>(
    items: &'a [Arc<BarEntry>],
    viewer: &Viewer,
) -> impl Iterator<Item = &'a BarEntry> {
    let (session, agent, suppress_provider) =
        (viewer.session, viewer.agent, viewer.suppress_provider);
    items.iter().map(Arc::as_ref).filter(move |entry| {
        !(suppress_provider && entry.item.provider_scoped)
            && match &entry.item.scope {
                BarScope::Global => true,
                BarScope::Session(id) => id == session,
                BarScope::Agent(id) => agent == Some(*id),
            }
    })
}

/// Which bars take a row.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct BarRows {
    pub top: bool,
    pub bottom: bool,
}

/// The rows the bars take in a frame with {room} rows left for them and the
/// chat. A bar keeps its row while any item names it, whoever sees it, so
/// switching chats or suppressing provider items never moves the chat. The
/// top bar yields to [`MIN_CHAT_ROWS`], and then its pinned items need the
/// bottom row.
pub fn rows(items: &[Arc<BarEntry>], room: u16) -> BarRows {
    let in_bar = |bar| items.iter().any(|entry| entry.item.bar == bar);
    let bottom = in_bar(BarRow::Bottom);
    let top = in_bar(BarRow::Top) && room.saturating_sub(u16::from(bottom)) > MIN_CHAT_ROWS;
    let pinned_top = items
        .iter()
        .any(|entry| entry.item.bar == BarRow::Top && entry.item.pinned);
    BarRows {
        top,
        bottom: bottom || (pinned_top && !top),
    }
}

/// What the clock shows this frame, so a line measures and draws the same.
pub struct Clock {
    pub(crate) unix_ms: u64,
    pub(crate) spinner: char,
}

impl Clock {
    pub fn now() -> Self {
        Self {
            unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_millis() as u64),
            spinner: spinner_frame(animation_elapsed_ms()),
        }
    }
}

/// How an item gave way: cut to a number of columns, or to one of its
/// `shorter` contents.
#[derive(Clone, Copy)]
enum Shrunk {
    Cut(BarTruncate, usize),
    Shorter(usize),
}

/// One item the line shows, `x` columns from the bar's left edge.
pub struct Placed<'a> {
    pub(crate) entry: &'a BarEntry,
    x: u16,
    width: usize,
    shrunk: Option<Shrunk>,
    shown: bool,
}

impl Placed<'_> {
    pub(crate) fn rect(&self, area: Rect) -> Rect {
        Rect::new(area.x + self.x, area.y, self.width as u16, 1)
    }

    pub(crate) fn drawn(&self, area: Rect) -> Drawn {
        Drawn {
            handle: self.entry.handle,
            rect: self.rect(area),
            shrunk: self.shrunk,
        }
    }

    /// Hands {emit} where a click on the item lands: on each span with an id,
    /// or anywhere on contents without one.
    pub fn hits(&self, area: Rect, clock: &Clock, mut emit: impl FnMut(Rect, ClickTarget)) {
        let (rect, handle) = (self.rect(area), self.entry.handle);
        if !self.entry.clickable {
            return;
        }
        let (content, _) = shown(self.entry, self.shrunk);
        if content.iter().all(|span| span.id.is_none()) {
            return emit(rect, ClickTarget::BarItem(handle));
        }
        let mut x = rect.x;
        pieces(self.entry, clock, self.shrunk, |index, span, text| {
            let width = (drawn_width(text) as u16).min(rect.right().saturating_sub(x));
            if span.id.is_some() {
                let target = ClickTarget::BarSpan {
                    handle,
                    span: index,
                };
                emit(Rect::new(x, rect.y, width, 1), target);
            }
            x += width;
        });
    }

    /// How the item gives up {over} columns, or `None` when it cannot shrink
    /// or already did.
    fn shrink(&self, over: usize, clock: &Clock) -> Option<Shrunk> {
        if self.shrunk.is_some() {
            return None;
        }
        let item = &self.entry.item;
        let target = self.width.saturating_sub(over);
        if let Some(last) = item.shorter.len().checked_sub(1) {
            let fits = (0..last)
                .find(|&index| measure(self.entry, clock, Some(Shrunk::Shorter(index))) <= target);
            return Some(Shrunk::Shorter(fits.unwrap_or(last)));
        }
        item.truncate
            .map(|mode| Shrunk::Cut(mode, target.max(usize::from(item.min_width))))
    }

    /// The columns between the item and {next}, which the line shows after it.
    fn gap(&self, next: &Placed) -> usize {
        let item = &self.entry.item;
        if item.joined && item.side == next.entry.item.side {
            0
        } else {
            GAP
        }
    }
}

/// Where the last frame drew the item with {handle}, and in which form.
pub(crate) struct Drawn {
    pub(crate) handle: u32,
    pub(crate) rect: Rect,
    shrunk: Option<Shrunk>,
}

impl Drawn {
    /// The contents of {entry}, the item as it was drawn, that the frame shows.
    pub(crate) fn content<'a>(&self, entry: &'a BarEntry) -> &'a [BarSpan] {
        shown(entry, self.shrunk).0
    }
}

/// Lays the {items} that belong in {row} out on a line {width} columns wide,
/// left to right. When the top bar has no row (`top_row` false), its pinned
/// items join the bottom bar as the outermost items of their side.
///
/// Each side runs in ascending `order`, then plugin and id. Both sides sit
/// flush with their edge, items sit one space apart unless `joined`, and
/// spare width widens the gap between the sides. A line too wide gives way
/// one item at a time, lowest priority first and, among equals, the one
/// nearest the gap: a `truncate` item shrinks toward its `min_width`, one
/// with `shorter` contents takes the first that fits, and any item that still
/// leaves the line too wide hides.
pub fn layout_bar<'a>(
    items: impl IntoIterator<Item = &'a BarEntry>,
    row: BarRow,
    top_row: bool,
    width: u16,
    clock: &Clock,
) -> Vec<Placed<'a>> {
    let guests = row == BarRow::Bottom && !top_row;
    let mut slots: Vec<Placed> = items
        .into_iter()
        .filter(|entry| entry.item.bar == row || (guests && entry.item.pinned))
        .map(|entry| Placed {
            entry,
            x: 0,
            width: measure(entry, clock, None),
            shrunk: None,
            shown: true,
        })
        .filter(|slot| slot.width > 0)
        .collect();
    slots.sort_by(|a, b| line_order(a.entry, b.entry, row));
    fit(&mut slots, usize::from(width), clock);
    slots.retain(|slot| slot.shown);
    place(&mut slots, width);
    slots
}

fn line_order(a: &BarEntry, b: &BarEntry, row: BarRow) -> Ordering {
    // Guests are outermost: first on the left, last on the right.
    let key = |entry: &BarEntry| {
        let side = entry.item.side;
        let guest = entry.item.bar != row;
        let leads = (side == BarSide::Left) == guest;
        (side == BarSide::Right, !leads, entry.item.order)
    };
    key(a)
        .cmp(&key(b))
        .then_with(|| a.plugin.cmp(&b.plugin))
        .then_with(|| a.id.cmp(&b.id))
}

fn line_width(slots: &[Placed]) -> usize {
    let mut shown = slots.iter().filter(|slot| slot.shown).peekable();
    let mut width = 0;
    while let Some(slot) = shown.next() {
        width += slot.width + shown.peek().map_or(0, |next| slot.gap(next));
    }
    width
}

/// How many of the sorted {slots} sit on the left side.
fn left_count(slots: &[Placed]) -> usize {
    slots
        .iter()
        .take_while(|slot| slot.entry.item.side == BarSide::Left)
        .count()
}

fn fit(slots: &mut [Placed], width: usize, clock: &Clock) {
    let lefts = left_count(slots);
    let gap_distance = |index: usize| {
        if index < lefts {
            (lefts - 1 - index, false)
        } else {
            (index - lefts, true)
        }
    };
    while line_width(slots) > width {
        let Some(next) = (0..slots.len())
            .filter(|&index| slots[index].shown)
            .min_by_key(|&index| (slots[index].entry.item.priority, gap_distance(index)))
        else {
            return;
        };
        let over = line_width(slots) - width;
        let slot = &mut slots[next];
        if let Some(shrunk) = slot.shrink(over, clock) {
            slot.shrunk = Some(shrunk);
            slot.width = measure(slot.entry, clock, slot.shrunk);
            slot.shown = slot.width > 0;
        } else {
            slot.shown = false;
        }
    }
}

fn place(slots: &mut [Placed], width: u16) {
    let lefts = left_count(slots);
    let (left, right) = slots.split_at_mut(lefts);
    let right_start = usize::from(width).saturating_sub(line_width(right));
    place_from(left, 0);
    place_from(right, right_start);
}

fn place_from(slots: &mut [Placed], mut x: usize) {
    for index in 0..slots.len() {
        slots[index].x = x as u16;
        let gap = slots
            .get(index + 1)
            .map_or(0, |next| slots[index].gap(next));
        x += slots[index].width + gap;
    }
}

pub fn render(
    buf: &mut Buffer,
    area: Rect,
    placed: &[Placed],
    clock: &Clock,
    hovered: Option<ClickTarget>,
) {
    let base = Style::new().fg(theme::current().foreground);
    for item in placed {
        let rect = item.rect(area);
        let handle = item.entry.handle;
        let mut x = rect.x;
        pieces(item.entry, clock, item.shrunk, |index, span, text| {
            let mut style = base.patch(resolve_overlay_span_style(&span.style));
            let under_pointer = match hovered {
                Some(ClickTarget::BarItem(item)) => item == handle,
                Some(ClickTarget::BarSpan { handle: item, span }) => {
                    item == handle && span == index
                }
                _ => false,
            };
            for (set, modifier) in [
                (span.bold, Modifier::BOLD),
                (span.dim, Modifier::DIM),
                (under_pointer, Modifier::UNDERLINED),
            ] {
                if set {
                    style = style.add_modifier(modifier);
                }
            }
            let room = usize::from(rect.right().saturating_sub(x));
            x = buf.set_stringn(x, rect.y, text, room, style).0;
        });
    }
}

/// The items as they are once nothing goes on: those that a spinner is in say that something does.
pub(crate) fn at_rest(news: Arc<BarSnapshot>) -> Arc<BarSnapshot> {
    let turns = |entry: &Arc<BarEntry>| {
        let mut spans = entry.item.content.iter();
        spans.any(|span| span.kind == BarSpanKind::Spinner)
    };
    if !news.items.iter().any(turns) {
        return news;
    }
    let mut rest = BarSnapshot::clone(&news);
    rest.items.retain(|entry| !turns(entry));
    Arc::new(rest)
}

/// What the clock alone changes in {spans}: a spinner turns every frame, and
/// a countdown or elapsed time owes a frame at its next whole second.
pub(crate) fn cadence<'a>(spans: impl IntoIterator<Item = &'a BarSpan>, unix_ms: u64) -> Cadence {
    Cadence::any(spans.into_iter().map(|span| match span.kind {
        BarSpanKind::Text(_) => Cadence::IDLE,
        BarSpanKind::Spinner => Cadence::SPINNER,
        BarSpanKind::CountdownTo(at) => {
            let left = at.saturating_sub(unix_ms);
            Cadence::when(
                left >= MS_PER_SEC,
                Cadence::paint_in(Duration::from_millis(left % MS_PER_SEC + 1)),
            )
        }
        BarSpanKind::ElapsedSince(since) => Cadence::paint_in(Duration::from_millis(
            MS_PER_SEC - unix_ms.saturating_sub(since) % MS_PER_SEC,
        )),
    }))
}

fn measure(entry: &BarEntry, clock: &Clock, shrunk: Option<Shrunk>) -> usize {
    let mut width = 0;
    pieces(entry, clock, shrunk, |_, _, text| {
        width += drawn_width(text)
    });
    width
}

/// The contents {entry} shows, and the [`BarItem::span`] index of the first of
/// their spans.
///
/// [`BarItem::span`]: makima_lua::BarItem::span
fn shown(entry: &BarEntry, shrunk: Option<Shrunk>) -> (&[BarSpan], usize) {
    let item = &entry.item;
    match shrunk {
        Some(Shrunk::Shorter(chosen)) => (
            &item.shorter[chosen],
            item.content.len() + item.shorter[..chosen].iter().map(Vec::len).sum::<usize>(),
        ),
        _ => (&item.content, 0),
    }
}

/// Hands {emit} the text {entry} shows, piece by piece and left to right, each
/// with its span and that span's [`BarItem::span`] index. A cut is
/// marked with [`CUT_MARK`] unless even that does not fit, as
/// [`truncate::ellipsize_end`] and [`truncate::ellipsize_start`] do.
///
/// [`BarItem::span`]: makima_lua::BarItem::span
fn pieces(
    entry: &BarEntry,
    clock: &Clock,
    shrunk: Option<Shrunk>,
    mut emit: impl FnMut(usize, &BarSpan, &str),
) {
    let (content, first) = shown(entry, shrunk);
    let (mode, columns) = match shrunk {
        Some(Shrunk::Cut(mode, columns)) if measure(entry, clock, None) > columns => {
            (mode, columns)
        }
        _ => {
            for (index, span) in content.iter().enumerate() {
                emit(first + index, span, span_text(&span.kind, clock).as_str());
            }
            return;
        }
    };
    let (mut budget, marked) = match columns.checked_sub(drawn_width(CUT_MARK)) {
        Some(budget) => (budget, true),
        None => (columns, false),
    };
    match mode {
        BarTruncate::End => {
            for (index, span) in content.iter().enumerate() {
                let text = span_text(&span.kind, clock);
                let width = drawn_width(text.as_str());
                if width > budget {
                    emit(index, span, truncate::head(text.as_str(), budget));
                    if marked {
                        emit(index, span, CUT_MARK);
                    }
                    return;
                }
                emit(index, span, text.as_str());
                budget -= width;
            }
        }
        BarTruncate::Start => {
            let mut whole = content.len();
            for span in content.iter().rev() {
                let width = drawn_width(span_text(&span.kind, clock).as_str());
                if width > budget {
                    break;
                }
                budget -= width;
                whole -= 1;
            }
            if let Some(index) = whole.checked_sub(1) {
                let span = &content[index];
                if marked {
                    emit(index, span, CUT_MARK);
                }
                let text = span_text(&span.kind, clock);
                emit(index, span, truncate::tail(text.as_str(), budget));
            }
            for (index, span) in content.iter().enumerate().skip(whole) {
                emit(index, span, span_text(&span.kind, clock).as_str());
            }
        }
    }
}

/// A span's text this frame: borrowed for plain text, formatted on the stack
/// for the clock-driven kinds.
enum SpanText<'a> {
    Borrowed(&'a str),
    Short(Short),
}

impl SpanText<'_> {
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(text) => text,
            Self::Short(short) => short.as_str(),
        }
    }
}

fn span_text<'a>(kind: &'a BarSpanKind, clock: &Clock) -> SpanText<'a> {
    let short = match *kind {
        BarSpanKind::Text(ref text) => return SpanText::Borrowed(text),
        BarSpanKind::Spinner => Short::of(format_args!("{}", clock.spinner)),
        BarSpanKind::CountdownTo(at) => {
            let secs = at.saturating_sub(clock.unix_ms) / MS_PER_SEC;
            Short::of(format_args!("{secs}s"))
        }
        BarSpanKind::ElapsedSince(since) => {
            elapsed_label(clock.unix_ms.saturating_sub(since) / MS_PER_SEC)
        }
    };
    SpanText::Short(short)
}

fn elapsed_label(secs: u64) -> Short {
    if secs < SECS_PER_MINUTE {
        Short::of(format_args!("{secs}s"))
    } else if secs < SECS_PER_HOUR {
        Short::of(format_args!(
            "{}m{}s",
            secs / SECS_PER_MINUTE,
            secs % SECS_PER_MINUTE
        ))
    } else {
        Short::of(format_args!(
            "{}h{}m",
            secs / SECS_PER_HOUR,
            secs % SECS_PER_HOUR / SECS_PER_MINUTE
        ))
    }
}

/// A label short enough to format without allocating.
struct Short {
    bytes: [u8; SHORT_CAPACITY],
    len: usize,
}

impl Short {
    fn of(args: fmt::Arguments) -> Self {
        let mut short = Self {
            bytes: [0; SHORT_CAPACITY],
            len: 0,
        };
        let _ = short.write_fmt(args);
        short
    }

    fn as_str(&self) -> &str {
        str::from_utf8(&self.bytes[..self.len]).unwrap_or_default()
    }
}

impl Write for Short {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let end = self.len + text.len();
        self.bytes
            .get_mut(self.len..end)
            .ok_or(fmt::Error)?
            .copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::slice;

    use makima_agent::SpanStyle;
    use makima_lua::BarItem;
    use ratatui::style::Color;
    use test_case::test_case;

    use super::*;
    use crate::components::buffer_text;

    const NOW_MS: u64 = 1_800_000_000_000;
    const SPINNER: char = '\u{280b}';
    const PLUGIN: &str = "bars";
    const OTHER_PLUGIN: &str = "usage";
    const TIGHT_ROOM: u16 = MIN_CHAT_ROWS;
    const ROOMY: u16 = 24;
    const SESSION: &str = "other-session";
    const VIEWER_SESSION: &str = "viewer-session";
    const STYLE: &str = "#112233";
    const STYLE_FG: Color = Color::Rgb(0x11, 0x22, 0x33);
    const CUT_STYLE: &str = "#445566";
    const CUT_STYLE_FG: Color = Color::Rgb(0x44, 0x55, 0x66);

    fn clock() -> Clock {
        Clock {
            unix_ms: NOW_MS,
            spinner: SPINNER,
        }
    }

    fn text(text: &str) -> BarSpan {
        BarSpan {
            kind: BarSpanKind::Text(text.into()),
            style: SpanStyle::Default,
            bold: false,
            dim: false,
            id: None,
        }
    }

    fn segment(name: &str) -> BarSpan {
        BarSpan {
            id: Some(name.into()),
            ..text(name)
        }
    }

    fn item(id: &str, side: BarSide, order: i64, content: &str) -> BarEntry {
        BarEntry {
            handle: 0,
            plugin: PLUGIN.into(),
            id: id.into(),
            clickable: false,
            item: BarItem {
                bar: BarRow::Bottom,
                side,
                order,
                content: vec![text(content)],
                shorter: Vec::new(),
                priority: 0,
                truncate: None,
                min_width: 0,
                joined: false,
                pinned: false,
                over_tasks: false,
                scope: BarScope::Global,
                provider_scoped: false,
            },
        }
    }

    fn with(mut entry: BarEntry, change: impl FnOnce(&mut BarEntry)) -> BarEntry {
        change(&mut entry);
        entry
    }

    fn left(id: &str, order: i64) -> BarEntry {
        item(id, BarSide::Left, order, id)
    }

    fn right(id: &str, order: i64) -> BarEntry {
        item(id, BarSide::Right, order, id)
    }

    fn top(entry: BarEntry, pinned: bool) -> BarEntry {
        with(entry, |entry| {
            entry.item.bar = BarRow::Top;
            entry.item.pinned = pinned;
        })
    }

    fn ranked(entry: BarEntry, priority: i64) -> BarEntry {
        with(entry, |entry| entry.item.priority = priority)
    }

    fn truncated(entry: BarEntry, mode: BarTruncate, min_width: u16) -> BarEntry {
        with(entry, |entry| {
            entry.item.truncate = Some(mode);
            entry.item.min_width = min_width;
        })
    }

    fn shared(items: Vec<BarEntry>) -> Vec<Arc<BarEntry>> {
        items.into_iter().map(Arc::new).collect()
    }

    fn draw(items: &[BarEntry], row: BarRow, top_row: bool, width: u16) -> Buffer {
        let clock = clock();
        let placed = layout_bar(items, row, top_row, width, &clock);
        let area = Rect::new(0, 0, width, 1);
        let mut buf = Buffer::empty(area);
        render(&mut buf, area, &placed, &clock, None);
        buf
    }

    fn line(items: &[BarEntry], width: u16) -> String {
        buffer_text(&draw(items, BarRow::Bottom, true, width))
    }

    /// The bottom bar of the retired Rust status bar's fixture, at the orders and
    /// priorities the `bars` plugin published before its new layout, frozen
    /// here so the fit keeps the old narrow bars' guarantees.
    fn old_bar(plugin: bool, thinking_and_restricted: bool) -> Vec<BarEntry> {
        let mut items = vec![
            ranked(item("mode", BarSide::Left, 10, "build"), 50),
            ranked(item("spinner", BarSide::Left, 20, " "), 50),
            ranked(item("context", BarSide::Right, 10, "12.0k/200.0k (6%)"), 30),
            ranked(item("cost", BarSide::Right, 20, "$0.250"), 25),
            truncated(
                ranked(item("model", BarSide::Right, 60, "test-model"), 10),
                BarTruncate::Start,
                8,
            ),
            with(
                ranked(item("permission", BarSide::Right, 90, "[normal]"), 60),
                |entry| entry.item.pinned = true,
            ),
        ];
        if plugin {
            items.push(with(
                truncated(
                    ranked(item("usage", BarSide::Right, 50, "PLUGIN"), 20),
                    BarTruncate::End,
                    0,
                ),
                |entry| entry.plugin = OTHER_PLUGIN.into(),
            ));
        }
        if thinking_and_restricted {
            items.push(ranked(item("thinking", BarSide::Right, 70, "[high]"), 40));
            items.push(ranked(
                item("restricted", BarSide::Right, 85, "[restricted]"),
                40,
            ));
        }
        items
    }

    #[test_case(true, false, 58, "build   12.0k/200.0k (6%) $0.250 PLUGIN ..t-model [normal]" ; "plugin_at_58")]
    #[test_case(false, true, 40, "build       [high] [restricted] [normal]" ; "thinking_and_restricted_at_40")]
    fn layout_fits_the_old_bar_at_58_and_40_columns(
        plugin: bool,
        thinking_and_restricted: bool,
        width: u16,
        expected: &str,
    ) {
        assert_eq!(
            line(&old_bar(plugin, thinking_and_restricted), width),
            expected
        );
    }

    #[test_case(vec![left("a", 1), left("b", 2)], 8, "a b     " ; "left_starts_at_the_edge")]
    #[test_case(vec![right("c", 1), right("d", 2)], 8, "     c d" ; "right_ends_at_the_edge")]
    #[test_case(vec![left("a", 1), right("c", 1)], 8, "a      c" ; "spare_width_widens_the_gap")]
    #[test_case(vec![left("ab", 1), right("cd", 1)], 5, "ab cd" ; "one_space_between_sides")]
    #[test_case(vec![left("a", 1), left("", 2), left("b", 3)], 5, "a b  " ; "empty_items_take_no_space")]
    fn spacing_is_flush_at_both_edges(items: Vec<BarEntry>, width: u16, expected: &str) {
        assert_eq!(line(&items, width), expected);
    }

    #[test]
    fn orders_sides_and_breaks_ties() {
        let tied = |plugin: &str, id: &str, side: BarSide, order: i64, content: &str| {
            with(item(id, side, order, content), |entry| {
                entry.plugin = plugin.into();
            })
        };
        let items = [
            tied("beta", "x", BarSide::Right, 5, "R3"),
            tied("beta", "x", BarSide::Left, 5, "L4"),
            tied("alpha", "y", BarSide::Left, 5, "L3"),
            tied("alpha", "x", BarSide::Left, 5, "L2"),
            tied("beta", "a", BarSide::Left, -1, "L1"),
            tied("alpha", "z", BarSide::Right, 5, "R2"),
            tied("gamma", "a", BarSide::Right, 1, "R1"),
        ];
        assert_eq!(line(&items, 24), "L1 L2 L3 L4     R1 R2 R3");
    }

    #[test_case(14, "abcdefghij XYZ" ; "both_fit")]
    #[test_case(13, "   abcdefghij" ; "lower_hides_first")]
    #[test_case(8, "abcdef.." ; "higher_shrinks_once_lower_is_gone")]
    fn higher_priority_shrinks_only_after_lower_hidden(width: u16, expected: &str) {
        let items = [
            truncated(ranked(right("abcdefghij", 1), 20), BarTruncate::End, 0),
            ranked(right("XYZ", 2), 10),
        ];
        assert_eq!(line(&items, width), expected);
    }

    #[test_case(vec![text("/home/user/project")] ; "one_span")]
    #[test_case(vec![text("/home/"), text("user/"), text("project")] ; "across_spans")]
    fn truncate_start_keeps_tail(content: Vec<BarSpan>) {
        let entry = truncated(
            with(right("path", 1), |entry| entry.item.content = content),
            BarTruncate::Start,
            0,
        );
        assert_eq!(line(&[entry], 9), "..project");
    }

    #[test]
    fn truncate_end_keeps_head_and_styles_the_cut() {
        let styled = |content: &str, style: &str| BarSpan {
            style: SpanStyle::Named(style.into()),
            ..text(content)
        };
        let entry = truncated(
            with(right("path", 1), |entry| {
                entry.item.content =
                    vec![styled("/home/", STYLE), styled("user/project", CUT_STYLE)];
            }),
            BarTruncate::End,
            0,
        );
        let buf = draw(&[entry], BarRow::Bottom, true, 9);
        assert_eq!(buffer_text(&buf), "/home/u..");
        let style_at = |x: u16| buf[(x, 0)].fg;
        assert_eq!(style_at(0), STYLE_FG);
        for x in 6..9 {
            assert_eq!(style_at(x), CUT_STYLE_FG);
        }
    }

    #[test]
    fn unstyled_span_uses_theme_foreground() {
        let _guard = crate::theme::theme_test_guard();
        let buf = draw(&[left("plain", 1)], BarRow::Bottom, true, 9);
        assert_eq!(buf[(0, 0)].fg, theme::current().foreground);
    }

    #[test_case(8, 18, "..t-model [normal]" ; "shrinks_above_the_floor")]
    #[test_case(8, 17, "..-model [normal]" ; "stops_at_the_floor")]
    #[test_case(8, 16, "        [normal]" ; "hides_below_the_floor")]
    #[test_case(0, 12, "..l [normal]" ; "zero_floor_shrinks_further")]
    fn min_width_floor(min_width: u16, width: u16, expected: &str) {
        let items = [
            truncated(
                ranked(right("test-model", 1), 10),
                BarTruncate::Start,
                min_width,
            ),
            ranked(right("[normal]", 2), 60),
        ];
        assert_eq!(line(&items, width), expected);
    }

    /// `ab > cdef`, or without the first segment when that is too wide.
    fn path() -> BarEntry {
        with(left("path", 1), |entry| {
            entry.clickable = true;
            entry.item.content = vec![segment("ab"), text(" > "), segment("cdef")];
            entry.item.shorter = vec![
                vec![segment("a"), text(" > "), segment("cdef")],
                vec![segment("cdef")],
            ];
        })
    }

    #[test_case(9, "ab > cdef" ; "content_first")]
    #[test_case(8, "a > cdef" ; "then_the_first_that_fits")]
    #[test_case(7, "cdef   " ; "then_the_last")]
    #[test_case(3, "   " ; "hides_when_none_fits")]
    fn shorter_contents_give_way_in_order(width: u16, expected: &str) {
        assert_eq!(line(&[path()], width), expected);
    }

    /// `dir:` and `branch` read as one label until the first one hides, and
    /// the space before the next item stays.
    #[test_case(BarSide::Left, 14, "dir:branch x  " ; "left")]
    #[test_case(BarSide::Right, 14, "  dir:branch x" ; "right")]
    #[test_case(BarSide::Left, 11, "..:branch x" ; "cut")]
    #[test_case(BarSide::Right, 9, " branch x" ; "hidden")]
    fn joined_item_leaves_no_space_before_the_next(side: BarSide, width: u16, expected: &str) {
        let dir = truncated(item("dir", side, 1, "dir:"), BarTruncate::Start, 3);
        let items = [
            with(dir, |entry| entry.item.joined = true),
            ranked(item("branch", side, 2, "branch"), 1),
            ranked(item("x", side, 3, "x"), 1),
        ];
        assert_eq!(line(&items, width), expected);
    }

    /// The two sides never touch, so a line without room for the space between
    /// them loses an item.
    #[test_case(3, "a b" ; "room_for_the_gap")]
    #[test_case(2, " b" ; "no_room_for_the_gap")]
    fn joined_item_at_the_end_of_its_side_keeps_the_gap(width: u16, expected: &str) {
        let joined = with(left("a", 1), |entry| entry.item.joined = true);
        assert_eq!(line(&[joined, right("b", 1)], width), expected);
    }

    #[test_case(9, &[(0, 2, "ab"), (5, 4, "cdef")] ; "whole")]
    #[test_case(8, &[(0, 1, "a"), (4, 4, "cdef")] ; "shortened")]
    fn each_span_with_an_id_is_its_own_target(width: u16, expected: &[(u16, u16, &str)]) {
        let items = [path()];
        let clock = clock();
        let placed = layout_bar(&items, BarRow::Bottom, true, width, &clock);
        let mut hits: Vec<(u16, u16, &str)> = Vec::new();
        placed[0].hits(Rect::new(0, 0, width, 1), &clock, |rect, target| {
            let ClickTarget::BarSpan { span, .. } = target else {
                panic!("{target:?}");
            };
            let id = items[0].item.span(span).unwrap().id.as_deref().unwrap();
            hits.push((rect.x, rect.width, id));
        });
        assert_eq!(hits, expected);
    }

    /// Ratatui counts a ligature letter by letter and a half-width sound mark as
    /// a column of its own, unlike the width of the whole string. A name is
    /// still drawn whole, and the click targets sit where the spans are drawn.
    #[test_case("\u{633}\u{644}\u{627}\u{645}" ; "lam_alef")]
    #[test_case("\u{ff8a}\u{ff9e}\u{ff78}\u{ff9e}" ; "sound_marks")]
    fn measured_as_drawn(name: &str) {
        const COLUMNS: u16 = 4;
        const NEXT: &str = "next";
        let items = [with(left(name, 1), |entry| {
            entry.clickable = true;
            entry.item.content.push(segment(NEXT));
        })];
        let clock = clock();
        let area = Rect::new(0, 0, 20, 1);
        let placed = layout_bar(&items, BarRow::Bottom, true, area.width, &clock);
        let mut buf = Buffer::empty(area);
        render(&mut buf, area, &placed, &clock, None);
        // A wide grapheme leaves the cells behind it blank.
        let symbols = buf.content().iter().map(|cell| cell.symbol().trim());
        assert_eq!(symbols.collect::<String>(), format!("{name}{NEXT}"));

        let mut targets = Vec::new();
        placed[0].hits(area, &clock, |rect, _| targets.push(rect));
        assert_eq!(targets, [Rect::new(COLUMNS, 0, NEXT.len() as u16, 1)]);
    }

    /// Whether the item or its spans take clicks follows the contents shown.
    #[test]
    fn shorter_contents_without_ids_are_one_target() {
        let items = [with(path(), |entry| {
            entry.item.shorter = vec![vec![text("path")]];
        })];
        let clock = clock();
        let placed = layout_bar(&items, BarRow::Bottom, true, 5, &clock);
        let mut hits = Vec::new();
        placed[0].hits(Rect::new(0, 0, 5, 1), &clock, |rect, target| {
            hits.push((rect, target));
        });
        assert_eq!(hits, [(Rect::new(0, 0, 4, 1), ClickTarget::BarItem(0))]);
    }

    #[test]
    fn span_modifiers_and_hover_stay_on_their_span() {
        let items = [with(path(), |entry| {
            entry.item.content[1].dim = true;
            entry.item.content[2].bold = true;
        })];
        let clock = clock();
        let area = Rect::new(0, 0, 9, 1);
        let placed = layout_bar(&items, BarRow::Bottom, true, area.width, &clock);
        let mut buf = Buffer::empty(area);
        let hovered = ClickTarget::BarSpan { handle: 0, span: 0 };
        render(&mut buf, area, &placed, &clock, Some(hovered));
        let modifiers: Vec<Modifier> = (0..area.width).map(|x| buf[(x, 0)].modifier).collect();
        let expected = [
            [Modifier::UNDERLINED].repeat(2),
            [Modifier::DIM].repeat(3),
            [Modifier::BOLD].repeat(4),
        ]
        .concat();
        assert_eq!(modifiers, expected);
    }

    #[test_case(vec![], ROOMY, BarRows::default() ; "no_items")]
    #[test_case(vec![top(left("t", 1), false)], ROOMY, BarRows { top: true, bottom: false } ; "top_only")]
    #[test_case(vec![left("b", 1)], ROOMY, BarRows { top: false, bottom: true } ; "bottom_only")]
    fn empty_bar_takes_no_row(items: Vec<BarEntry>, room: u16, expected: BarRows) {
        assert_eq!(rows(&shared(items), room), expected);
    }

    #[test]
    fn pinned_items_fall_back_to_bottom() {
        let pinned_only = shared(vec![top(right("N", 2), true)]);
        assert_eq!(
            rows(&pinned_only, TIGHT_ROOM),
            BarRows {
                top: false,
                bottom: true
            }
        );
        assert_eq!(
            rows(&pinned_only, ROOMY),
            BarRows {
                top: true,
                bottom: false
            }
        );

        let items = [
            top(left("T", 1), false),
            top(left("PL", 2), true),
            top(right("R", 1), true),
            top(right("N", 2), true),
            left("m", 1),
            right("x", 1),
        ];
        let bottom = |top_row| buffer_text(&draw(&items, BarRow::Bottom, top_row, 16));
        assert_eq!(bottom(false), "PL m       x R N");
        assert_eq!(bottom(true), "m              x");
    }

    #[test]
    fn row_kept_across_scope_switch_and_suppression() {
        let items = shared(vec![
            top(
                with(left("session", 1), |entry| {
                    entry.item.scope = BarScope::Session(SESSION.into());
                }),
                false,
            ),
            with(left("agent", 1), |entry| {
                entry.item.scope = BarScope::Agent(AgentId::generate());
            }),
            with(right("usage", 1), |entry| entry.item.provider_scoped = true),
        ]);
        let viewer = Viewer {
            session: VIEWER_SESSION,
            agent: Some(AgentId::generate()),
            suppress_provider: true,
        };
        assert_eq!(visible(&items, &viewer).count(), 0);
        assert_eq!(
            rows(&items, ROOMY),
            BarRows {
                top: true,
                bottom: true
            }
        );
    }

    #[test_case(BarSpanKind::CountdownTo(NOW_MS + 5_500), "5s", Some(501) ; "countdown_mid_second")]
    #[test_case(BarSpanKind::CountdownTo(NOW_MS + 5_000), "5s", Some(1) ; "countdown_on_the_second")]
    #[test_case(BarSpanKind::CountdownTo(NOW_MS + 500), "0s", None ; "countdown_last_second")]
    #[test_case(BarSpanKind::CountdownTo(NOW_MS - 500), "0s", None ; "countdown_past")]
    #[test_case(BarSpanKind::ElapsedSince(NOW_MS - 9_250), "9s", Some(750) ; "elapsed_seconds")]
    #[test_case(BarSpanKind::ElapsedSince(NOW_MS - 61_000), "1m1s", Some(1_000) ; "elapsed_minutes")]
    #[test_case(BarSpanKind::ElapsedSince(NOW_MS - 3_725_000), "1h2m", Some(1_000) ; "elapsed_hours")]
    #[test_case(BarSpanKind::Spinner, "\u{280b}", Some(80) ; "spinner")]
    fn countdown_and_elapsed_tick_each_second(
        kind: BarSpanKind,
        label: &str,
        paint_ms: Option<u64>,
    ) {
        let entry = with(right("clock", 1), |entry| {
            entry.item.content = vec![BarSpan { kind, ..text("") }];
        });
        assert_eq!(
            line(slice::from_ref(&entry), drawn_width(label) as u16),
            label
        );
        assert_eq!(
            cadence(&entry.item.content, NOW_MS).paint(),
            paint_ms.map(Duration::from_millis)
        );
    }

    #[test]
    fn text_only_items_owe_no_frames() {
        let bar = old_bar(true, true);
        let spans = bar.iter().flat_map(|entry| &entry.item.content);
        assert_eq!(cadence(spans, NOW_MS), Cadence::IDLE);
    }
}
