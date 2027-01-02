use std::{
    mem,
    sync::Arc,
    time::{Duration, Instant},
};

use crossterm::event::KeyEvent;
use makima_agent::{SharedBuf, SnapshotLine, SpanStyle};
use makima_lua::{
    Anchor, Axis, Border, BuiltinAction, FloatConfig, Split, TitlePos, WinCommand, WinEvent,
    WindowSize,
};
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};

use crate::animation::{animation_elapsed_ms, spinner_str};
use crate::click::{ClickTarget, HitTarget, ScrollOwner, Surface};
use crate::components::Overlay;
use crate::components::modal::centered;
use crate::components::scrollbar::{
    ScrollbarHit, render_vertical_scrollbar, saturating_u16, saturating_u32,
};
use crate::components::split_layout::SplitReq;
use crate::components::tool_display::{SPINNER_STYLE, SPINNER_STYLE_PREFIX, resolve_span_style};
use crate::keybindings::{self, key_event_to_string};
use crate::repaint::{Cadence, Dirty};
use crate::theme;
use unicode_width::UnicodeWidthStr;

const DEFER_DESC: &str = "defer";
/// Blank rows kept between two windows of the same stack.
/// How long the cursor of a window waits for its plugin to hear of a scroll.
const HEARD_LIMIT: Duration = Duration::from_secs(2);
const STACK_GAP: u16 = 1;

/// A top band, a bottom band, and the scrollable middle. When the window is too
/// short for both bands the bottom wins, so footers like keybind hints survive
/// even when the header gets squeezed out. Of a band that is cut, the last rows
/// stay, because text typed in it ends there.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct Layout {
    reserved_top: usize,
    reserved_bot: usize,
    scrollable: usize,
}

impl Layout {
    fn new(reserved_top: usize, reserved_bottom: usize, line_count: usize) -> Self {
        let reserved_bot = reserved_bottom.min(line_count);
        let reserved_top = reserved_top.min(line_count - reserved_bot);
        Self {
            reserved_top,
            reserved_bot,
            scrollable: line_count - reserved_top - reserved_bot,
        }
    }

    fn max_offset(self, viewport_h: u16) -> usize {
        self.scrollable.saturating_sub(viewport_h as usize)
    }
}

/// A floating window managed by lua.
///
/// Every public method leaves these promises intact:
///
/// 1. `cursor` stays in bounds while `cached_lines` is non-empty.
/// 2. `scroll_offset` stays at or below `layout().max_offset(viewport_h)`.
/// 3. [`set_cursor`] and [`bring_cursor_into_view`] place the cursor inside
///    the visible band and slide the offset to follow it when the cursor row
///    moves or content shrink clamps it. Re-asserting an unchanged cursor row
///    never moves the offset, so wheel scrolls survive re-renders; the offset
///    still stays at or below `max_offset`. An assert of a raw row differing
///    from the stored clamped cursor still counts as a move.
/// 4. [`refresh_layout`] only ever clamps the offset down to fit. It never
///    drags it back toward the cursor, which is the bug that ate wheel input
///    on every frame.
struct FloatWindow {
    id: u32,
    buf: Arc<SharedBuf>,
    config: FloatConfig,
    /// Set for a window with a `kind`.
    size: Option<WindowSize>,
    scroll_offset: usize,
    /// Cells hidden on the left, for lines that a wider client has room for.
    left: u16,
    cached_lines: Arc<Vec<SnapshotLine>>,
    /// Locked at the last render. Only [`refresh_layout`] writes here, so
    /// scroll math stays consistent between frames.
    viewport_h: u16,
    last_content: Rect,
    scroll_area: Rect,
    pinned_top: Rect,
    pinned_bot: Rect,
    scrollbar_hit: Option<ScrollbarHit>,
    cursor: usize,
    /// How often the user scrolled that the plugin did not hear of yet, and
    /// until when that is waited for: one that reads no events never does.
    unheard_scrolls: usize,
    hears_until: Option<Instant>,
    visible: bool,
    /// An agent opened it to get an answer from the user.
    awaited: bool,
    event_tx: flume::Sender<WinEvent>,
    cmd_rx: flume::Receiver<WinCommand>,
}

impl FloatWindow {
    fn layout(&self) -> Layout {
        Layout::new(
            self.config.reserved_top,
            self.config.reserved_bottom,
            self.cached_lines.len(),
        )
    }

    /// A question form. The app decides when it shows and has the keys.
    fn is_form(&self) -> bool {
        self.config.split == Split::Below && self.config.needs_input
    }

    fn rect(&mut self, area: Rect, stack_offset: u16) -> Rect {
        let Some(size) = &mut self.size else {
            return resolve_rect(&self.config, area, stack_offset);
        };
        let height = self.config.content_height(self.cached_lines.len());
        let (width, height) = size.fit(area.width, area.height, height);
        centered(area, width, height)
    }

    /// Positive `delta` scrolls up (closer to the top of the buffer, smaller
    /// `scroll_offset`), negative scrolls down. The cursor is left alone on
    /// purpose so the user can scroll past it and scroll back.
    fn scroll_by(&mut self, delta: i32) {
        let max_offset = self.layout().max_offset(self.viewport_h);
        if delta >= 0 {
            self.scroll_offset = self.scroll_offset.saturating_sub(delta as usize);
        } else {
            self.scroll_offset =
                (self.scroll_offset + delta.unsigned_abs() as usize).min(max_offset);
        }
    }

    fn max_left(&self) -> u16 {
        let widest = self.cached_lines.iter().map(|line| {
            let spans = line.spans.iter();
            spans.map(|span| span.text.width()).sum::<usize>()
        });
        saturating_u16(widest.max().unwrap_or(0)).saturating_sub(self.last_content.width)
    }

    /// Takes in what the plugin wrote and asked for. False once the plugin has
    /// closed the window.
    fn sync(&mut self, dirty: &mut Dirty) -> bool {
        if let Some(lines) = self.buf.read_if_dirty() {
            self.cached_lines = lines;
            self.bring_cursor_into_view(false);
            *dirty = Dirty::YES;
        }
        loop {
            match self.cmd_rx.try_recv() {
                Ok(WinCommand::SetConfig(patch)) => self.config.apply_patch(patch),
                Ok(WinCommand::SetCursor(row)) => self.set_cursor(row),
                Ok(WinCommand::SetVisible(visible)) => self.visible = visible,
                Ok(WinCommand::ScrollHeard(_)) => {
                    self.unheard_scrolls = self.unheard_scrolls.saturating_sub(1);
                }
                Ok(WinCommand::Close) | Err(flume::TryRecvError::Disconnected) => return false,
                Err(flume::TryRecvError::Empty) => return true,
            }
            *dirty = Dirty::YES;
        }
    }

    /// A plugin moves the cursor to show a row. One that does not know yet
    /// where the user scrolled to would take the view away from there.
    fn set_cursor(&mut self, row: usize) {
        if self
            .hears_until
            .is_some_and(|until| until <= Instant::now())
        {
            (self.unheard_scrolls, self.hears_until) = (0, None);
        }
        let cursor_moved = row != self.cursor && self.unheard_scrolls == 0;
        self.cursor = row;
        self.bring_cursor_into_view(cursor_moved);
    }

    /// Called once per frame from the render path. Only shrinks the offset
    /// when it falls off the end, never nudges it toward the cursor. That
    /// restraint is what keeps mouse wheel scroll from snapping back.
    fn refresh_layout(&mut self, viewport_h: u16) -> Layout {
        self.viewport_h = viewport_h;
        let layout = self.layout();
        let max_offset = layout.max_offset(viewport_h);
        if self.scroll_offset > max_offset {
            self.scroll_offset = max_offset;
        }
        layout
    }

    /// Pulls the cursor into the scrollable band and then slides the offset
    /// to follow it when `cursor_moved` is set, keeping a wheel-scrolled view
    /// steady across re-renders that re-assert an unchanged cursor row. The
    /// cursor itself is always clamped into bounds.
    fn bring_cursor_into_view(&mut self, cursor_moved: bool) {
        let layout = self.layout();
        let effective_cursor = self.cursor.saturating_sub(layout.reserved_top);
        let clamped = effective_cursor.min(layout.scrollable.saturating_sub(1));
        self.cursor = clamped + layout.reserved_top;
        if cursor_moved || clamped != effective_cursor {
            self.scroll_offset = adjust_scroll(
                clamped,
                self.scroll_offset,
                layout.scrollable,
                self.viewport_h,
            );
        } else {
            self.scroll_offset = self.scroll_offset.min(layout.max_offset(self.viewport_h));
        }
    }
}

pub struct FloatManager {
    windows: Vec<FloatWindow>,
    focused_id: Option<u32>,
    focused_rect: Option<Rect>,
    next_id: u32,
    hits: Vec<HitTarget>,
}

impl FloatManager {
    pub fn new() -> Self {
        Self {
            windows: Vec::new(),
            focused_id: None,
            focused_rect: None,
            next_id: 0,
            hits: Vec::new(),
        }
    }

    fn split_window_idx(&self, dir: Split) -> Option<usize> {
        self.windows.iter().position(|w| w.config.split == dir)
    }

    /// The one path windows take to leave the manager. Routing every removal
    /// here is what keeps the close event, the window list, and `focused_id`
    /// from ever drifting apart. Focus never falls back to a question form:
    /// one that waits its turn is hidden, and would take keys unseen.
    fn remove_windows(&mut self, should_remove: impl Fn(&FloatWindow) -> bool) {
        let focus_lost = self
            .focused_id
            .and_then(|fid| self.windows.iter().find(|w| w.id == fid))
            .is_some_and(&should_remove);

        self.windows.retain(|w| {
            let remove = should_remove(w);
            if remove {
                let _ = w.event_tx.try_send(WinEvent::Close);
            }
            !remove
        });

        if focus_lost {
            self.focused_id = self
                .windows
                .iter()
                .rev()
                .find(|w| w.config.split != Split::Panel && !w.is_form())
                .map(|w| w.id);
            self.focused_rect = None;
        }
    }

    pub fn open(
        &mut self,
        buf: Arc<SharedBuf>,
        config: FloatConfig,
        focus: bool,
        event_tx: flume::Sender<WinEvent>,
        cmd_rx: flume::Receiver<WinCommand>,
    ) {
        let cached_lines = buf.read_if_dirty().unwrap_or_default();
        let id = self.next_id;
        self.next_id += 1;

        // One split per direction, so evicting the old same-direction window
        // goes through the same removal path that guarantees it hears its close.
        if config.split != Split::None && config.split != Split::Panel {
            let dir = config.split;
            self.remove_windows(|w| w.config.split == dir);
        }

        let visible = config.visible;
        let win = FloatWindow {
            id,
            buf,
            size: config.kind.map(WindowSize::new),
            config,
            scroll_offset: 0,
            left: 0,
            cached_lines,
            viewport_h: 1,
            last_content: Rect::default(),
            scroll_area: Rect::default(),
            pinned_top: Rect::default(),
            pinned_bot: Rect::default(),
            scrollbar_hit: None,
            cursor: 0,
            unheard_scrolls: 0,
            hears_until: None,
            visible,
            awaited: false,
            event_tx,
            cmd_rx,
        };

        self.windows.push(win);
        self.windows.sort_by_key(|w| w.config.zindex);

        if focus {
            self.focused_id = Some(id);
        }
    }

    /// Runs for backgrounded sessions too, or a plugin writing to a window
    /// nobody is looking at would lose its output.
    pub fn tick(&mut self) -> Dirty {
        let mut closed_ids = Vec::new();
        let mut dirty = Dirty::NO;

        for win in &mut self.windows {
            if !win.sync(&mut dirty) {
                closed_ids.push(win.id);
            }
        }

        if !closed_ids.is_empty() {
            self.remove_windows(|w| closed_ids.contains(&w.id));
            dirty = Dirty::YES;
        }
        dirty
    }

    /// Float snapshots bake spinner spans at render time, so an open float has
    /// to keep painting for plugin spinners to turn.
    pub fn cadence(&self) -> Cadence {
        Cadence::when(self.is_open(), Cadence::SPINNER)
    }

    /// True when a below-split input window (the ask form) is live. Mirrors
    /// the `visible` gate so a hidden window does not count.
    pub fn below_is_input(&self) -> bool {
        self.form().is_some()
    }

    pub fn form(&self) -> Option<u32> {
        let mut windows = self.windows.iter();
        windows
            .find(|w| w.visible && w.is_form())
            .map(|window| window.id)
    }

    pub fn focused_form(&self) -> Option<u32> {
        self.focused_id
            .filter(|id| self.windows.iter().any(|w| w.id == *id && w.is_form()))
    }

    /// Promotes the below-split input window to focused (used on deferral
    /// promotion). No-op if none exists.
    pub fn focus_input_window(&mut self) {
        if let Some(form) = self.form() {
            self.focused_id = Some(form);
            self.focused_rect = None;
        }
    }

    /// Drops focus so the input box regains the keyboard (Alt+M defer). The
    /// window stays open; `focus_input_window` restores focus on promotion.
    pub fn release_focus(&mut self) {
        self.focused_id = None;
        self.focused_rect = None;
    }

    /// A stacked window sits below (or above, for the south anchors) every
    /// stacked window opened before it in the same corner, so its offset can
    /// only be known here, where the whole list is in scope. Recomputing it
    /// each frame is what makes survivors close the hole left by a window
    /// that went away, with nothing to keep in sync.
    fn stack_offset(&self, idx: usize, area: Rect) -> u16 {
        let win = &self.windows[idx];
        if !Self::stacks(win) {
            return 0;
        }
        self.windows
            .iter()
            .filter(|w| Self::stacks(w) && w.config.anchor == win.config.anchor && w.id < win.id)
            .fold(0, |acc, w| {
                acc.saturating_add(w.config.height.resolve(area.height).min(area.height))
                    .saturating_add(STACK_GAP)
            })
    }

    /// Deliberately blind to `visible`: `view` paints every float whatever
    /// that flag says, and a window that is drawn but left out of the stack
    /// would land right on top of whoever took its slot.
    fn stacks(win: &FloatWindow) -> bool {
        win.config.stack && win.config.split == Split::None
    }

    /// Notes that an agent waits for the user in the window opened last.
    pub fn await_newest(&mut self) {
        if let Some(newest) = self.windows.iter_mut().max_by_key(|win| win.id) {
            newest.awaited = true;
        }
    }

    /// Whether an awaited window has the keys. A window that never asked for
    /// them can get them when another one closes, and nobody waits in it.
    pub fn is_awaited(&self) -> bool {
        self.windows
            .iter()
            .any(|win| win.awaited && self.focused_id == Some(win.id))
    }

    /// Whether any window is focused, i.e. the manager owns the keyboard.
    pub fn is_focused(&self) -> bool {
        self.focused_id.is_some()
    }

    /// Whether a free-standing window, not a split, has the keys.
    pub fn popup_focused(&self) -> bool {
        self.windows
            .iter()
            .any(|w| Some(w.id) == self.focused_id && w.config.split == Split::None)
    }

    pub fn handle_key(&mut self, key_event: KeyEvent) -> bool {
        let Some(fid) = self.focused_id else {
            return false;
        };
        let Some(win) = self.windows.iter().find(|w| w.id == fid) else {
            return false;
        };

        let key_str = key_event_to_string(&key_event);
        if !key_str.is_empty() {
            let _ = win.event_tx.try_send(WinEvent::Key { key: key_str });
        }
        true
    }

    pub fn handle_paste(&self, text: &str) -> bool {
        let Some(fid) = self.focused_id else {
            return false;
        };
        let Some(win) = self.windows.iter().find(|w| w.id == fid) else {
            return false;
        };
        let _ = win.event_tx.try_send(WinEvent::Paste {
            text: text.to_owned(),
        });
        true
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        let mut union = Rect::default();

        for idx in 0..self.windows.len() {
            if self.windows[idx].config.split != Split::None {
                continue;
            }
            let stack_offset = self.stack_offset(idx, area);
            let popup = self.windows[idx].rect(area, stack_offset);
            if popup.width == 0 || popup.height == 0 {
                continue;
            }
            self.render_window(frame, idx, popup);
            union = union_rect(union, popup);
        }

        union
    }

    /// Turns each open split's requested Dimension into a cell count. `carve`
    /// then clamps that against the chat minimum.
    pub fn split_reqs(&self, area: Rect) -> Vec<SplitReq> {
        self.windows
            .iter()
            .filter_map(|w| {
                let split = w.config.split;
                let edge = split.edge()?;
                let extent = match edge.axis {
                    Axis::Vertical => w.config.height.resolve(area.height),
                    Axis::Horizontal => w.config.width.resolve(area.width),
                };
                Some(SplitReq { split, extent })
            })
            .collect()
    }

    /// The layout owns the geometry; we only fill the rect it carved.
    /// render_window records focused_rect for the focused window alone, so a
    /// mouse click never lands on an unfocused split.
    pub fn view_split(&mut self, frame: &mut Frame, dir: Split, rect: Rect) {
        let Some(idx) = self.split_window_idx(dir) else {
            return;
        };
        if rect.width == 0 || rect.height == 0 {
            return;
        }
        self.render_window(frame, idx, rect);
    }

    pub fn focused_rect(&self) -> Option<Rect> {
        self.focused_rect
    }

    pub fn begin_frame(&mut self) {
        self.hits.clear();
        self.focused_rect = None;
    }

    pub fn take_hits(&mut self) -> Vec<HitTarget> {
        mem::take(&mut self.hits)
    }

    pub fn focused_window(&self) -> Option<u32> {
        self.focused_id
    }

    pub fn scroll_window(&mut self, id: u32, delta: i32) {
        self.user_scroll(id, |win| win.scroll_by(delta));
    }

    /// Runs {scroll} for the user, and tells the plugin the new place. What the
    /// plugin sent before counts first: it was meant for the old place.
    fn user_scroll(&mut self, id: u32, scroll: impl FnOnce(&mut FloatWindow)) {
        let Some(win) = self.windows.iter_mut().find(|win| win.id == id) else {
            return;
        };
        let mut dirty = Dirty::NO;
        if !win.sync(&mut dirty) {
            self.remove_windows(|win| win.id == id);
            return;
        }
        let before = win.scroll_offset;
        scroll(win);
        if win.scroll_offset != before {
            let top = saturating_u32(1 + win.layout().reserved_top + win.scroll_offset);
            if win.event_tx.try_send(WinEvent::Scroll { top }).is_ok() {
                win.unheard_scrolls += 1;
                win.hears_until = Some(Instant::now() + HEARD_LIMIT);
            }
        }
    }

    /// A click outside the focused window {id}.
    pub fn dismiss(&mut self, id: u32) {
        self.remove_windows(|win| win.id == id && win.config.close_on_click_outside);
    }

    #[cfg(test)]
    pub(crate) fn is_moved(&self, id: u32) -> bool {
        self.windows.iter().any(|win| win.id == id && win.left > 0)
    }

    /// Whether the lines of {id} are wider than it is, or are moved to the side.
    pub fn is_wide(&self, id: u32) -> bool {
        let win = self.windows.iter().find(|win| win.id == id);
        win.is_some_and(|win| win.left > 0 || win.max_left() > 0)
    }

    /// Positive {cells} show what is further right.
    pub fn scroll_window_sideways(&mut self, id: u32, cells: i16) -> Dirty {
        let Some(win) = self.windows.iter_mut().find(|win| win.id == id) else {
            return Dirty::NO;
        };
        let before = win.left;
        win.left = before.saturating_add_signed(cells).min(win.max_left());
        Dirty::from(win.left != before)
    }

    /// Delivers a click to the focused float, translating the pointer to a
    /// 1-based content row. `row = 0` means the click landed on chrome or
    /// outside the content, such as an empty row below a short list.
    pub fn click_at(&mut self, id: u32, pos: Position) {
        if self.focused_id != Some(id) {
            return;
        }
        let Some(win) = self.windows.iter_mut().find(|w| w.id == id) else {
            return;
        };
        let Layout {
            reserved_top: top,
            scrollable,
            ..
        } = win.layout();
        let scrolled_row = win.scroll_offset + usize::from(pos.y.saturating_sub(win.scroll_area.y));
        let below_content = win.scroll_area.contains(pos) && scrolled_row >= scrollable;
        let (row, col) = if !win.last_content.contains(pos) || below_content {
            (0, 1)
        } else {
            // The buffer can have changed since the frame that was clicked.
            let from_end = |band: Rect, end: usize| {
                (1 + end).saturating_sub(usize::from(band.bottom() - pos.y))
            };
            let lines = win.cached_lines.len();
            let row = if win.pinned_top.contains(pos) {
                from_end(win.pinned_top, top)
            } else if win.pinned_bot.contains(pos) {
                from_end(win.pinned_bot, lines)
            } else {
                1 + top + scrolled_row
            };
            let col = 1 + pos.x.saturating_sub(win.last_content.x);
            (
                saturating_u32(row.clamp(1, lines.max(1))),
                col.min(win.last_content.width.max(1)) + win.left,
            )
        };
        let _ = win.event_tx.try_send(WinEvent::Click { row, col });
    }

    pub fn click_footer(&self, id: u32, index: usize) {
        let Some(win) = self.windows.iter().find(|win| win.id == id) else {
            return;
        };
        if self.focused_id != Some(id) {
            return;
        }
        if let Some((label, _)) = win.config.footer.get(index)
            && let Some(key) = footer_key(label)
        {
            let _ = win.event_tx.try_send(WinEvent::Key { key });
        }
    }

    pub fn scroll_line(&self, id: u32) -> Option<u32> {
        self.windows
            .iter()
            .find(|w| w.id == id)
            .map(|w| saturating_u32(w.scroll_offset))
    }

    pub fn content_len(&self, id: u32) -> Option<u32> {
        self.windows
            .iter()
            .find(|w| w.id == id)
            .map(|w| saturating_u32(w.layout().scrollable))
    }

    pub fn scroll_to_line(&mut self, id: u32, line: u32) {
        self.user_scroll(id, |win| {
            let max_offset = win.layout().max_offset(win.viewport_h);
            win.scroll_offset = (line as usize).min(max_offset);
        });
    }

    pub fn panel_reqs(&self) -> Vec<(usize, u16)> {
        let mut reqs: Vec<(usize, u16)> = self
            .windows
            .iter()
            .enumerate()
            .filter(|(_, w)| w.config.split == Split::Panel && w.visible)
            .map(|(i, w)| (i, w.config.height.resolve(100)))
            .collect();
        reqs.sort_by_key(|(i, _)| self.windows[*i].config.order);
        reqs
    }

    pub fn view_panel(&mut self, frame: &mut Frame, idx: usize, rect: Rect) {
        if rect.width == 0 || rect.height == 0 {
            return;
        }
        self.render_window(frame, idx, rect);
    }

    fn render_window(&mut self, frame: &mut Frame, idx: usize, popup: Rect) {
        let t = theme::current();
        let base = Style::new().fg(t.foreground).bg(t.background);
        let win = &mut self.windows[idx];

        frame.render_widget(Clear, popup);

        let border_type = match win.config.border {
            Border::None => None,
            Border::Single => Some(BorderType::Plain),
            Border::Double => Some(BorderType::Double),
            Border::Rounded => Some(BorderType::Rounded),
        };

        let block = if let Some(bt) = border_type {
            let mut b = Block::default()
                .borders(Borders::ALL)
                .border_type(bt)
                .border_style(t.panel_border)
                .style(base);

            if !win.config.title.is_empty() {
                let alignment = match win.config.title_pos {
                    TitlePos::Left => ratatui::layout::Alignment::Left,
                    TitlePos::Center => ratatui::layout::Alignment::Center,
                    TitlePos::Right => ratatui::layout::Alignment::Right,
                };
                b = b
                    .title(win.config.title.as_str())
                    .title_alignment(alignment)
                    .title_style(t.panel_title);
            }
            if !win.config.footer.is_empty() {
                b = b.title_bottom(hint_footer(&win.config.footer).right_aligned());
            }
            // The active input window is the one surface that can be
            // deferred, so advertise the key that does it on it.
            if win.is_form()
                && let Some(key) = keybindings::key_of(BuiltinAction::DeferInput)
            {
                b = b.title_bottom(hint_footer(&[(key, DEFER_DESC)]).left_aligned());
            }
            b
        } else {
            Block::default().style(base)
        };

        let inner = block.inner(popup);
        frame.render_widget(block, popup);

        let content_area = inner;

        // A window that only moved has no news for its plugin.
        if win.last_content.as_size() != content_area.as_size() {
            let _ = win.event_tx.try_send(WinEvent::Resize {
                width: content_area.width,
                height: content_area.height,
            });
        }
        win.last_content = content_area;
        win.left = win.left.min(win.max_left());
        let sideways = (0, win.left);

        let layout = win.layout();
        let pinnable = content_area.height.saturating_sub(1);
        let bot_h = saturating_u16(layout.reserved_bot).min(pinnable);
        let top_h = saturating_u16(layout.reserved_top).min(pinnable - bot_h);
        let scroll_area = Rect {
            y: content_area.y + top_h,
            height: content_area.height - top_h - bot_h,
            ..content_area
        };
        win.scroll_area = scroll_area;
        win.pinned_top = Rect {
            height: top_h,
            ..content_area
        };
        win.pinned_bot = Rect {
            y: scroll_area.bottom(),
            height: bot_h,
            ..content_area
        };
        win.refresh_layout(scroll_area.height);
        let top = layout.reserved_top;
        let scrollable = layout.scrollable;

        let vh = win.viewport_h as usize;
        let end = (top + win.scroll_offset + vh).min(top + scrollable);
        let visible = &win.cached_lines[top + win.scroll_offset..end];

        let lines: Vec<Line<'_>> = visible
            .iter()
            .enumerate()
            .map(|(i, sline)| {
                let mut line = snapshot_to_line(sline);
                if win.config.cursor_line && top + win.scroll_offset + i == win.cursor {
                    line = line.style(t.item_selected);
                }
                line
            })
            .collect();

        frame.render_widget(Paragraph::new(lines).scroll(sideways), scroll_area);

        for (area, end) in [
            (win.pinned_top, top),
            (win.pinned_bot, win.cached_lines.len()),
        ] {
            let pinned: Vec<Line<'_>> = win.cached_lines[end - usize::from(area.height)..end]
                .iter()
                .map(snapshot_to_line)
                .collect();
            frame.render_widget(Paragraph::new(pinned).scroll(sideways), area);
        }

        win.scrollbar_hit = if scrollable > usize::from(win.viewport_h) {
            render_vertical_scrollbar(
                frame,
                scroll_area,
                saturating_u32(scrollable),
                saturating_u32(win.scroll_offset),
            )
        } else {
            None
        };

        self.hits.push(HitTarget {
            rect: popup,
            target: ClickTarget::Surface(Surface::Float(win.id)),
        });
        if Some(win.id) == self.focused_id {
            self.focused_rect = Some(popup);
            self.hits.push(HitTarget {
                rect: popup,
                target: ClickTarget::WindowChrome(win.id),
            });
            self.hits.push(HitTarget {
                rect: content_area,
                target: ClickTarget::WindowContent(win.id),
            });
        }
        if Some(win.id) == self.focused_id && border_type.is_some() {
            let row = Rect::new(
                popup.x + 1,
                popup.bottom().saturating_sub(1),
                popup.width.saturating_sub(2),
                1,
            );
            let footer_width = hint_footer(&win.config.footer)
                .width()
                .min(usize::from(u16::MAX)) as u16;
            let mut x = i32::from(row.right()) - i32::from(footer_width) + 1;
            for (index, (label, desc)) in win.config.footer.iter().enumerate() {
                let width = (label.width() + 1 + desc.width()).min(usize::from(u16::MAX)) as u16;
                let left = x.clamp(i32::from(row.x), i32::from(row.right())) as u16;
                let right =
                    (x + i32::from(width)).clamp(i32::from(row.x), i32::from(row.right())) as u16;
                if left < right && footer_key(label).is_some() {
                    self.hits.push(HitTarget {
                        rect: Rect::new(left, row.y, right - left, 1),
                        target: ClickTarget::WindowFooter { id: win.id, index },
                    });
                }
                x += i32::from(width) + 1;
            }
        }
        if Some(win.id) == self.focused_id
            && win.config.split == Split::Below
            && win.config.needs_input
            && border_type.is_some()
            && let Some(key) = keybindings::key_of(BuiltinAction::DeferInput)
        {
            let line = hint_footer(&[(key, DEFER_DESC)]);
            let rect = Rect::new(
                popup.x + 1,
                popup.bottom().saturating_sub(1),
                saturating_u16(line.width()).min(popup.width.saturating_sub(2)),
                1,
            );
            frame.render_widget(Paragraph::new(line), rect);
            self.hits.push(HitTarget {
                rect,
                target: ClickTarget::DeferInput,
            });
        }
        if let Some(hit) = win.scrollbar_hit {
            self.hits.push(HitTarget {
                rect: hit.area,
                target: ClickTarget::Scrollbar(ScrollOwner::Float(win.id)),
            });
        }
    }

    #[cfg(test)]
    pub fn contains(&self, pos: Position) -> bool {
        self.focused_rect.is_some_and(|r| r.contains(pos))
    }

    #[cfg(test)]
    pub fn scroll(&mut self, delta: i32) {
        let Some(fid) = self.focused_id else {
            return;
        };
        let Some(win) = self.windows.iter_mut().find(|w| w.id == fid) else {
            return;
        };
        win.scroll_by(delta);
    }

    pub fn is_open(&self) -> bool {
        !self.windows.is_empty()
    }

    pub fn close_all(&mut self) {
        self.remove_windows(|_| true);
    }
}

fn footer_key(label: &str) -> Option<String> {
    let key = label.split('/').next()?.trim().to_lowercase();
    let base = key.rsplit('+').next()?;
    let valid_base = base.chars().count() == 1
        || matches!(
            base,
            "enter"
                | "esc"
                | "tab"
                | "space"
                | "backspace"
                | "delete"
                | "left"
                | "right"
                | "up"
                | "down"
                | "home"
                | "end"
                | "pageup"
                | "pagedown"
        );
    let valid_modifiers = key
        .split('+')
        .rev()
        .skip(1)
        .all(|part| matches!(part, "ctrl" | "alt" | "shift"));
    (valid_base && valid_modifiers).then_some(key)
}

pub(crate) fn hint_footer<K: AsRef<str>, V: AsRef<str>>(pairs: &[(K, V)]) -> Line<'static> {
    let t = crate::theme::current();
    let mut spans = Vec::with_capacity(pairs.len() * 3);
    for (key, desc) in pairs {
        spans.push(Span::raw(" "));
        for (i, part) in key.as_ref().split('/').enumerate() {
            if i > 0 {
                spans.push(Span::styled("/", t.tool_dim));
            }
            spans.push(Span::styled(part.to_string(), t.keybind_key));
        }
        spans.push(Span::styled(format!(" {}", desc.as_ref()), t.tool_dim));
    }
    spans.push(Span::raw(" "));
    Line::from(spans)
}

fn resolve_rect(config: &FloatConfig, area: Rect, stack_offset: u16) -> Rect {
    let w = config.width.resolve(area.width).min(area.width);
    let h = config.height.resolve(area.height).min(area.height);

    let (x, y) = match (config.col, config.row) {
        (None, None) => {
            let Rect { x, y, .. } = centered(area, w, h);
            (x, y)
        }
        (col, row) => {
            let c = col.unwrap_or(0);
            let r = row.unwrap_or(0);

            let x = match config.anchor {
                Anchor::NW | Anchor::SW => {
                    (area.x as i16 + c).clamp(area.x as i16, (area.x + area.width) as i16) as u16
                }
                Anchor::NE | Anchor::SE => ((area.x + area.width) as i16 - w as i16 + c)
                    .clamp(area.x as i16, (area.x + area.width) as i16)
                    as u16,
            };
            let y = match config.anchor {
                Anchor::NW | Anchor::NE => {
                    (area.y as i16 + r).clamp(area.y as i16, (area.y + area.height) as i16) as u16
                }
                Anchor::SW | Anchor::SE => ((area.y + area.height) as i16 - h as i16 + r)
                    .clamp(area.y as i16, (area.y + area.height) as i16)
                    as u16,
            };
            (x, y)
        }
    };

    let y = match config.anchor {
        Anchor::NW | Anchor::NE => y.saturating_add(stack_offset),
        Anchor::SW | Anchor::SE => y.saturating_sub(stack_offset),
    }
    .clamp(area.y, area.y + area.height);

    let clamped_w = w.min(area.x + area.width - x);
    let clamped_h = h.min(area.y + area.height - y);

    Rect::new(x, y, clamped_w, clamped_h)
}

fn adjust_scroll(
    cursor: usize,
    scroll_offset: usize,
    scrollable_count: usize,
    viewport_h: u16,
) -> usize {
    let vh = viewport_h as usize;
    if vh == 0 {
        return scroll_offset;
    }
    let max_offset = scrollable_count.saturating_sub(vh);
    let mut offset = scroll_offset.min(max_offset);
    if cursor < offset {
        offset = cursor;
    } else if cursor >= offset + vh {
        offset = cursor + 1 - vh;
    }
    offset
}

/// Same convention as tool snapshots: spinner-named spans bake to the live
/// animation frame, so plugins animate without redrawing (floats already
/// repaint every tick while open). `"spinner:<style>"` takes `<style>`, so
/// rows can keep the glyph on e.g. their selection background.
fn snapshot_to_line(sline: &SnapshotLine) -> Line<'_> {
    Line::from(
        sline
            .spans
            .iter()
            .map(|span| match &span.style {
                SpanStyle::Named(n)
                    if n == SPINNER_STYLE || n.starts_with(SPINNER_STYLE_PREFIX) =>
                {
                    Span::styled(
                        spinner_str(animation_elapsed_ms()),
                        theme::style_by_name(n.strip_prefix(SPINNER_STYLE_PREFIX).unwrap_or(n)),
                    )
                }
                style => Span::styled(span.text.clone(), resolve_span_style(style)),
            })
            .collect::<Vec<_>>(),
    )
}

fn union_rect(a: Rect, b: Rect) -> Rect {
    if a.width == 0 || a.height == 0 {
        return b;
    }
    if b.width == 0 || b.height == 0 {
        return a;
    }
    let x = a.x.min(b.x);
    let y = a.y.min(b.y);
    let x2 = (a.x + a.width).max(b.x + b.width);
    let y2 = (a.y + a.height).max(b.y + b.height);
    Rect::new(x, y, x2 - x, y2 - y)
}

impl Drop for FloatManager {
    fn drop(&mut self) {
        self.close_all();
    }
}

impl Overlay for FloatManager {
    fn is_open(&self) -> bool {
        self.focused_id.is_some()
    }

    fn close(&mut self) {
        self.remove_windows(|w| w.config.split != Split::Panel);
    }

    fn cadence(&self) -> Cadence {
        self.cadence()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keybindings::key;
    use crate::{
        click::HitRegistry,
        repaint::expect::{OWED, QUIET},
    };
    use makima_agent::SnapshotSpan;
    use makima_lua::{Dimension, FloatConfigPatch, WindowKind};
    use ratatui::{Terminal, backend::TestBackend, buffer::Buffer};
    use test_case::test_case;

    const EXPECT_OPEN: &str = "expected manager to have open windows";
    const EXPECT_CLOSED: &str = "expected manager to have no open windows";
    const EXPECT_CURSOR: &str = "unexpected cursor position";
    const EXPECT_PASTE_TRUE: &str = "handle_paste should return true when focused";
    const EXPECT_PASTE_FALSE: &str = "handle_paste should return false with no focus";
    const PASTE_TEXT: &str = "hello";
    const NO_STACK_OFFSET: u16 = 0;
    const EXPECT_FOOTER_TEXT: &str = "expected footer text in rendered buffer";
    const EXPECT_FOOTER_HIT: &str = "expected hit for rendered footer text";
    const FOOTER_ACCEPT: &str = "Enter accept";
    const FOOTER_PREVIOUS: &str = "Shift+Tab previous";
    const FOOTER_CLOSE: &str = "Esc/q close";

    fn render_footer(
        config: FloatConfig,
        width: u16,
        focus: bool,
    ) -> (FloatManager, Buffer, flume::Receiver<WinEvent>) {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, event_rx, _cmd_tx) = make_channels();
        mgr.open(make_buf(&[]), config, focus, event_tx, cmd_rx);
        let mut terminal = Terminal::new(TestBackend::new(width + 6, 10)).unwrap();
        terminal
            .draw(|frame| mgr.render_window(frame, 0, Rect::new(3, 2, width, 5)))
            .unwrap();
        (mgr, terminal.backend().buffer().clone(), event_rx)
    }

    fn footer_config() -> FloatConfig {
        FloatConfig {
            border: Border::Single,
            footer: vec![
                ("Enter".into(), "accept".into()),
                ("Shift+Tab".into(), "previous".into()),
                ("Esc/q".into(), "close".into()),
            ],
            ..FloatConfig::default()
        }
    }

    fn footer_text_rect(buffer: &Buffer, text: &str) -> Rect {
        let y = 6;
        let row: String = (0..buffer.area.width)
            .map(|x| buffer[(x, y)].symbol())
            .collect();
        let offset = row.find(text).expect(EXPECT_FOOTER_TEXT);
        let x = row[..offset].chars().count() as u16;
        Rect::new(x, y, text.width() as u16, 1)
    }

    fn footer_registry(mgr: &mut FloatManager) -> HitRegistry {
        let mut registry = HitRegistry::default();
        for hit in mgr.take_hits() {
            registry.push(hit.rect, hit.target);
        }
        registry
    }

    #[test_case(80, " Enter accept Shift+Tab previous Esc/q close ", &[(0, FOOTER_ACCEPT), (1, FOOTER_PREVIOUS), (2, FOOTER_CLOSE)] ; "normal")]
    #[test_case(28, "+Tab previous Esc/q close ", &[(1, "+Tab previous"), (2, FOOTER_CLOSE)] ; "clipped_label")]
    #[test_case(20, "vious Esc/q close ", &[(1, "vious"), (2, FOOTER_CLOSE)] ; "clipped_description")]
    #[test_case(10, "q close ", &[(2, "q close")] ; "only_last_action")]
    fn footer_hits_match_rendered_text(width: u16, visible: &str, fragments: &[(usize, &str)]) {
        let (mut mgr, buffer, _event_rx) = render_footer(footer_config(), width, true);
        footer_text_rect(&buffer, visible);
        let id = mgr.windows[0].id;
        let hits = mgr.take_hits();
        let footer_count = hits
            .iter()
            .filter(|hit| matches!(hit.target, ClickTarget::WindowFooter { .. }))
            .count();
        assert_eq!(footer_count, fragments.len());
        let mut registry = HitRegistry::default();
        for hit in hits {
            registry.push(hit.rect, hit.target);
        }
        for &(index, text) in fragments {
            let rect = footer_text_rect(&buffer, text);
            let target = ClickTarget::WindowFooter { id, index };
            assert_eq!(registry.rect_of(target), Some(rect), "{EXPECT_FOOTER_HIT}");
            for x in rect.x..rect.right() {
                assert_eq!(registry.target_at(Position::new(x, rect.y)), Some(target));
            }
        }
    }

    #[test_case("Enter", "enter" ; "enter")]
    #[test_case("Shift+Tab", "shift+tab" ; "shift_tab")]
    #[test_case("Esc/q", "esc" ; "first_alias")]
    #[test_case("Ctrl+X", "ctrl+x" ; "control")]
    #[test_case("Alt+M", "alt+m" ; "alt")]
    fn footer_hit_dispatches_key(label: &str, expected: &str) {
        let config = FloatConfig {
            footer: vec![(label.into(), "action".into())],
            ..footer_config()
        };
        let (mut mgr, buffer, event_rx) = render_footer(config, 40, true);
        let rect = footer_text_rect(&buffer, &format!("{label} action"));
        let registry = footer_registry(&mut mgr);
        let Some(ClickTarget::WindowFooter { id, index }) =
            registry.target_at(Position::new(rect.x, rect.y))
        else {
            panic!("{EXPECT_FOOTER_HIT}");
        };
        mgr.click_footer(id, index);
        let keys: Vec<_> = event_rx
            .drain()
            .filter_map(|event| match event {
                WinEvent::Key { key } => Some(key),
                _ => None,
            })
            .collect();
        assert_eq!(keys, [expected]);
    }

    #[test]
    fn informational_footer_has_no_action_hit_or_key_event() {
        let config = FloatConfig {
            footer: vec![
                ("3 items".into(), "loaded".into()),
                ("Enter".into(), "accept".into()),
                ("read-only".into(), "buffer".into()),
            ],
            ..footer_config()
        };
        let (mut mgr, buffer, event_rx) = render_footer(config, 80, true);
        let id = mgr.windows[0].id;
        let registry = footer_registry(&mut mgr);
        for (index, text) in [(0, "3 items loaded"), (2, "read-only buffer")] {
            let rect = footer_text_rect(&buffer, text);
            assert_eq!(
                registry.rect_of(ClickTarget::WindowFooter { id, index }),
                None
            );
            for x in rect.x..rect.right() {
                assert!(!matches!(
                    registry.target_at(Position::new(x, rect.y)),
                    Some(ClickTarget::WindowFooter { .. })
                ));
            }
            mgr.click_footer(id, index);
        }
        let rect = footer_text_rect(&buffer, FOOTER_ACCEPT);
        assert_eq!(
            registry.rect_of(ClickTarget::WindowFooter { id, index: 1 }),
            Some(rect)
        );
        assert!(
            !event_rx
                .drain()
                .any(|event| matches!(event, WinEvent::Key { .. }))
        );
    }

    #[test_case(80 ; "separate_hints")]
    #[test_case(28 ; "overlapping_hints")]
    fn question_defer_takes_priority_over_footer(width: u16) {
        let config = FloatConfig {
            split: Split::Below,
            needs_input: true,
            ..footer_config()
        };
        let (mut mgr, buffer, _event_rx) = render_footer(config, width, true);
        let defer = footer_text_rect(&buffer, &format!("{} {DEFER_DESC}", key::DEFER_INPUT.label));
        let registry = footer_registry(&mut mgr);
        for x in defer.x..defer.right() {
            assert_eq!(
                registry.target_at(Position::new(x, defer.y)),
                Some(ClickTarget::DeferInput)
            );
        }
        let close = footer_text_rect(&buffer, FOOTER_CLOSE);
        let id = mgr.windows[0].id;
        for x in close.x..close.right() {
            assert_eq!(
                registry.target_at(Position::new(x, close.y)),
                Some(ClickTarget::WindowFooter { id, index: 2 })
            );
        }
        if width == 28 {
            let previous = registry
                .rect_of(ClickTarget::WindowFooter { id, index: 1 })
                .expect(EXPECT_FOOTER_HIT);
            assert!(!previous.intersection(defer).is_empty());
        }
    }

    fn make_line(text: &str) -> SnapshotLine {
        SnapshotLine {
            spans: vec![SnapshotSpan {
                text: text.to_string(),
                style: SpanStyle::Default,
            }],
        }
    }

    fn make_channels() -> (
        flume::Sender<WinEvent>,
        flume::Receiver<WinCommand>,
        flume::Receiver<WinEvent>,
        flume::Sender<WinCommand>,
    ) {
        let (event_tx, event_rx) = flume::bounded::<WinEvent>(8);
        let (cmd_tx, cmd_rx) = flume::bounded::<WinCommand>(8);
        (event_tx, cmd_rx, event_rx, cmd_tx)
    }

    fn make_config() -> FloatConfig {
        FloatConfig {
            cursor_line: true,
            ..FloatConfig::default()
        }
    }

    fn make_buf(lines: &[&str]) -> Arc<SharedBuf> {
        let buf = Arc::new(SharedBuf::new());
        for l in lines {
            buf.append(make_line(l));
        }
        buf
    }

    #[test]
    fn below_is_input_and_focus_input_window() {
        let mut mgr = FloatManager::new();
        let (etx, crx, _erx, _ctx) = make_channels();
        mgr.open(
            make_buf(&["plain"]),
            FloatConfig {
                split: Split::Below,
                ..FloatConfig::default()
            },
            false,
            etx,
            crx,
        );
        assert!(
            !mgr.below_is_input(),
            "plain below split is not an input window"
        );
        assert!(!mgr.is_focused());

        let (etx, crx, _erx, _ctx) = make_channels();
        mgr.open(
            make_buf(&["input"]),
            FloatConfig {
                split: Split::Below,
                needs_input: true,
                ..FloatConfig::default()
            },
            false,
            etx,
            crx,
        );
        assert!(mgr.below_is_input(), "below+needs_input window counts");
        assert!(!mgr.is_focused(), "opened without focus");
        mgr.focus_input_window();
        assert!(
            mgr.is_focused(),
            "focus_input_window focuses the below input window"
        );
    }

    #[test_case("spinner", "spinner" ; "bare_name_takes_spinner_style")]
    #[test_case("spinner:match_selected", "match_selected" ; "prefixed_name_takes_suffix_style")]
    fn spinner_span_bakes_to_live_glyph(span_style: &str, expected_style: &str) {
        let placeholder = "· ";
        let line = SnapshotLine {
            spans: vec![SnapshotSpan {
                text: placeholder.to_string(),
                style: SpanStyle::Named(span_style.into()),
            }],
        };
        let baked = snapshot_to_line(&line);
        assert_ne!(baked.spans[0].content, placeholder);
        assert_eq!(baked.spans[0].style, theme::style_by_name(expected_style));
    }

    /// A window has the theme's background, so its text must not keep the
    /// terminal's own colour, which can be just as dark.
    #[test_case("", true ; "plain")]
    #[test_case("error", false ; "style_with_a_colour")]
    fn text_without_a_colour_takes_the_themes(style: &str, takes_foreground: bool) {
        const TEXT: &str = "answer";
        let buf = Arc::new(SharedBuf::new());
        buf.append(SnapshotLine {
            spans: vec![SnapshotSpan {
                text: TEXT.into(),
                style: SpanStyle::Named(style.into()),
            }],
        });
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _events, _commands) = make_channels();
        mgr.open(buf, FloatConfig::default(), true, event_tx, cmd_rx);
        let mut terminal = Terminal::new(TestBackend::new(40, 10)).unwrap();
        terminal
            .draw(|frame| {
                mgr.view(frame, frame.area());
            })
            .unwrap();
        let screen = terminal.backend().buffer();
        let cell = screen
            .content
            .iter()
            .find(|cell| cell.symbol() == &TEXT[..1])
            .unwrap();
        let theme = theme::current();
        assert_eq!(cell.bg, theme.background);
        assert_eq!(cell.fg == theme.foreground, takes_foreground);
    }

    fn open_with_lines(
        mgr: &mut FloatManager,
        lines: &[&str],
    ) -> (flume::Receiver<WinEvent>, flume::Sender<WinCommand>) {
        let (event_tx, cmd_rx, event_rx, cmd_tx) = make_channels();
        let buf = make_buf(lines);
        mgr.open(buf, make_config(), true, event_tx, cmd_rx);
        (event_rx, cmd_tx)
    }

    fn scrolls(events: &flume::Receiver<WinEvent>) -> Vec<u32> {
        events
            .drain()
            .filter_map(|event| match event {
                WinEvent::Scroll { top } => Some(top),
                _ => None,
            })
            .collect()
    }

    /// {top} counts rows as a click does, so the pinned ones come first.
    #[test]
    fn a_plugin_hears_where_the_user_scrolled() {
        const PINNED: usize = 2;
        const ROWS: usize = 20;
        const LAST: u32 = (ROWS - PINNED + 1 - VIEWPORT as usize + PINNED) as u32;
        const VIEWPORT: u16 = 5;
        let mut mgr = FloatManager::new();
        let (events, _commands) = open_with_lines(&mut mgr, &["row"; ROWS]);
        mgr.windows[0].config.reserved_top = PINNED;
        mgr.windows[0].refresh_layout(VIEWPORT);

        mgr.scroll_window(0, 1);
        assert!(scrolls(&events).is_empty(), "already at the top");
        mgr.scroll_window(0, -3);
        mgr.scroll_to_line(0, 1);
        mgr.scroll_to_line(0, u32::MAX);
        assert_eq!(scrolls(&events), [6, 4, LAST]);
    }

    /// Commands wait for the next tick, so a plugin that follows its output
    /// has often just moved the cursor when the user scrolls away.
    #[test]
    fn a_cursor_move_from_before_a_scroll_does_not_undo_it() {
        const ROWS: usize = 20;
        let mut mgr = FloatManager::new();
        let (events, commands) = open_with_lines(&mut mgr, &["row"; ROWS]);
        mgr.windows[0].refresh_layout(5);
        commands.send(WinCommand::SetCursor(ROWS - 1)).unwrap();

        mgr.scroll_window(0, 2);
        let _ = mgr.tick();

        assert_eq!(scrolls(&events), [14]);
        assert_eq!(mgr.scroll_line(0), Some(13));
    }

    /// The plugin is behind a socket, so it can move the cursor for a while
    /// before it knows where the user is.
    #[test]
    fn a_cursor_move_from_before_the_plugin_heard_of_a_scroll_does_not_undo_it() {
        const ROWS: usize = 20;
        let mut mgr = FloatManager::new();
        let (_events, commands) = open_with_lines(&mut mgr, &["row"; ROWS]);
        mgr.windows[0].refresh_layout(5);
        for _ in 0..2 {
            mgr.scroll_window(0, -3);
        }
        for heard in 0..2 {
            for row in [ROWS - 5, ROWS - 1] {
                commands.send(WinCommand::SetCursor(row)).unwrap();
            }
            let _ = mgr.tick();
            assert_eq!(mgr.scroll_line(0), Some(6), "{heard} heard");
            commands.send(WinCommand::ScrollHeard(None)).unwrap();
        }
        commands.send(WinCommand::SetCursor(ROWS - 5)).unwrap();
        commands.send(WinCommand::SetCursor(ROWS - 1)).unwrap();
        let _ = mgr.tick();
        assert_eq!(mgr.scroll_line(0), Some(15));
    }

    /// Such as a log that only writes lines and marks the last one.
    #[test]
    fn a_window_whose_plugin_reads_no_events_follows_its_cursor_again() {
        const ROWS: usize = 20;
        let mut mgr = FloatManager::new();
        let (_events, commands) = open_with_lines(&mut mgr, &["row"; ROWS]);
        mgr.windows[0].refresh_layout(5);
        mgr.scroll_window(0, -3);
        mgr.windows[0].hears_until = Some(Instant::now());
        commands.send(WinCommand::SetCursor(ROWS - 1)).unwrap();
        let _ = mgr.tick();
        assert_eq!(mgr.scroll_line(0), Some(15));
    }

    #[test]
    fn scrolling_a_window_its_plugin_just_closed_removes_it() {
        let mut mgr = FloatManager::new();
        let (events, commands) = open_with_lines(&mut mgr, &["row"; 20]);
        commands.send(WinCommand::Close).unwrap();
        mgr.scroll_window(0, -1);
        assert!(!mgr.is_open());
        assert!(matches!(events.drain().last(), Some(WinEvent::Close)));
    }

    /// Opens a window of {kind} on {lines}, the first and the last pinned.
    fn open_kind(
        mgr: &mut FloatManager,
        kind: WindowKind,
        lines: usize,
    ) -> (
        Arc<SharedBuf>,
        flume::Receiver<WinEvent>,
        flume::Sender<WinCommand>,
    ) {
        let (event_tx, cmd_rx, event_rx, cmd_tx) = make_channels();
        let buf = make_buf(&vec!["row"; lines]);
        let config = FloatConfig {
            kind: Some(kind),
            reserved_top: 1,
            reserved_bottom: 1,
            ..FloatConfig::default()
        };
        mgr.open(Arc::clone(&buf), config, true, event_tx, cmd_rx);
        (buf, event_rx, cmd_tx)
    }

    /// The window in front on a terminal of {width} by {height}.
    fn drawn_rect(mgr: &mut FloatManager, width: u16, height: u16) -> Rect {
        let _ = mgr.tick();
        mgr.begin_frame();
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| {
                mgr.view(frame, frame.area());
            })
            .unwrap();
        mgr.focused_rect().unwrap()
    }

    #[test_case(WindowKind::List, 27 ; "a_list_keeps_its_height")]
    #[test_case(WindowKind::Dialog, 5 ; "a_dialog_follows_its_content")]
    fn a_window_with_a_kind_follows_its_buffer(kind: WindowKind, when_filtered: u16) {
        let mut mgr = FloatManager::new();
        let (buf, _events, commands) = open_kind(&mut mgr, kind, 25);
        assert_eq!(drawn_rect(&mut mgr, 140, 50), Rect::new(24, 11, 91, 27));

        buf.set_lines(vec![make_line("row"); 3]);
        assert_eq!(drawn_rect(&mut mgr, 140, 50).height, when_filtered);
        let patch = FloatConfigPatch {
            content_rows: Some(28),
            ..FloatConfigPatch::default()
        };
        commands.send(WinCommand::SetConfig(patch)).unwrap();
        assert_eq!(drawn_rect(&mut mgr, 140, 50).height, 30, "asks for more");
        assert_eq!(drawn_rect(&mut mgr, 100, 30), Rect::new(17, 4, 65, 21));

        commands.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();
        let _next = open_kind(&mut mgr, WindowKind::List, 3);
        assert_eq!(drawn_rect(&mut mgr, 140, 50).height, 20, "starts fresh");
    }

    /// Four lines in 18 rows, the first pinned at the top and the last at the
    /// bottom.
    #[test_case(1 => 1 ; "pinned_top")]
    #[test_case(2 => 2 ; "first_row")]
    #[test_case(3 => 3 ; "last_row")]
    #[test_case(4 => 0 ; "empty_row_below_the_last")]
    #[test_case(17 => 0 ; "last_empty_row")]
    #[test_case(18 => 4 ; "pinned_bottom")]
    #[test_case(19 => 0 ; "border")]
    fn a_click_hits_only_rows_that_are_there(y: u16) -> u32 {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, events, _commands) = make_channels();
        let config = FloatConfig {
            height: Dimension::Abs(20),
            row: Some(0),
            reserved_top: 1,
            reserved_bottom: 1,
            ..FloatConfig::default()
        };
        mgr.open(make_buf(&["row"; 4]), config, true, event_tx, cmd_rx);
        let mut terminal = Terminal::new(TestBackend::new(100, 50)).unwrap();
        terminal
            .draw(|frame| {
                mgr.view(frame, frame.area());
            })
            .unwrap();
        mgr.click_at(0, Position::new(30, y));
        events
            .drain()
            .find_map(|event| match event {
                WinEvent::Click { row, .. } => Some(row),
                _ => None,
            })
            .unwrap()
    }

    /// A window of {rows} content rows with one entry between {top} and {bottom}
    /// pinned rows. A click has to report the row that is drawn there.
    #[test_case(3, 2, 6 => "t0 t1 t2 entry b0 b1" ; "all_fit")]
    #[test_case(3, 2, 5 => "t1 t2 entry b0 b1" ; "top_one_too_many")]
    #[test_case(0, 9, 4 => "entry b6 b7 b8" ; "tall_bottom")]
    #[test_case(9, 0, 4 => "t6 t7 t8 entry" ; "tall_top")]
    #[test_case(3, 9, 4 => "entry b6 b7 b8" ; "bottom_wins")]
    #[test_case(3, 2, 1 => "entry" ; "one_row")]
    fn the_last_pinned_rows_stay_when_not_all_fit(top: usize, bottom: usize, rows: u16) -> String {
        const CHROME: u16 = 2;
        let mut lines: Vec<_> = (0..top).map(|n| format!("t{n}")).collect();
        lines.push("entry".into());
        lines.extend((0..bottom).map(|n| format!("b{n}")));
        let buf = make_buf(&lines.iter().map(String::as_str).collect::<Vec<_>>());
        let config = FloatConfig {
            height: Dimension::Abs(rows + CHROME),
            reserved_top: top,
            reserved_bottom: bottom,
            ..FloatConfig::default()
        };
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, events, _commands) = make_channels();
        mgr.open(buf, config, true, event_tx, cmd_rx);
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                mgr.view(frame, frame.area());
            })
            .unwrap();
        let content = mgr.windows[0].last_content;
        events.drain();

        let drawn: Vec<String> = (content.y..content.bottom())
            .map(|y| {
                let cells = content.x..content.right();
                let text: String = cells
                    .map(|x| terminal.backend().buffer()[(x, y)].symbol())
                    .collect();
                mgr.click_at(0, Position::new(content.x, y));
                let Some(WinEvent::Click { row, .. }) = events.drain().next() else {
                    panic!("expected a click");
                };
                assert_eq!(lines[row as usize - 1], text.trim_end());
                text.trim_end().to_owned()
            })
            .collect();
        drawn.join(" ")
    }

    #[test_case(true ; "visible")]
    #[test_case(false ; "hidden")]
    fn below_is_input_requires_visibility(visible: bool) {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _, _) = make_channels();
        let config = FloatConfig {
            visible,
            needs_input: true,
            split: Split::Below,
            ..FloatConfig::default()
        };
        mgr.open(make_buf(&[]), config, false, event_tx, cmd_rx);
        assert_eq!(mgr.below_is_input(), visible);
    }

    #[test]
    fn release_focus_drops_only_focus_the_window_stays() {
        let mut mgr = FloatManager::new();
        let (etx, crx, _erx, _ctx) = make_channels();
        mgr.open(
            make_buf(&["input"]),
            FloatConfig {
                split: Split::Below,
                needs_input: true,
                ..FloatConfig::default()
            },
            true,
            etx,
            crx,
        );
        assert!(mgr.is_focused(), "opened focused");
        assert!(mgr.below_is_input(), "window open");
        mgr.release_focus();
        assert!(!mgr.is_focused(), "release_focus clears focus");
        assert!(
            mgr.below_is_input(),
            "window remains open so promotion can refocus it"
        );
    }

    #[test_case(Rect::new(0, 0, 200, 100), Dimension::Percent(50), Dimension::Percent(40), None, None, Anchor::NW => Rect::new(50, 30, 100, 40) ; "percent_centered")]
    #[test_case(Rect::new(0, 0, 80, 40), Dimension::Abs(20), Dimension::Abs(10), Some(5), Some(10), Anchor::NW => Rect::new(10, 5, 20, 10) ; "absolute_positioned")]
    #[test_case(Rect::new(0, 0, 100, 50), Dimension::Abs(20), Dimension::Abs(10), Some(0), Some(0), Anchor::SE => Rect::new(80, 40, 20, 10) ; "anchor_se")]
    #[test_case(Rect::new(0, 0, 100, 50), Dimension::Abs(20), Dimension::Abs(10), Some(5), Some(0), Anchor::NE => Rect::new(80, 5, 20, 10) ; "anchor_ne")]
    #[test_case(Rect::new(0, 0, 100, 50), Dimension::Abs(20), Dimension::Abs(10), Some(0), Some(5), Anchor::SW => Rect::new(5, 40, 20, 10) ; "anchor_sw")]
    #[test_case(Rect::new(0, 0, 100, 50), Dimension::Abs(20), Dimension::Abs(10), Some(-5), Some(-10), Anchor::SE => Rect::new(70, 35, 20, 10) ; "negative_offset")]
    #[test_case(Rect::new(0, 0, 100, 50), Dimension::Abs(20), Dimension::Abs(10), None, Some(10), Anchor::NW => Rect::new(10, 0, 20, 10) ; "col_only_defaults_row_zero")]
    #[test_case(Rect::new(0, 0, 30, 20), Dimension::Abs(50), Dimension::Abs(50), None, None, Anchor::NW => Rect::new(0, 0, 30, 20) ; "clamps_to_area")]
    #[test_case(Rect::new(10, 5, 80, 40), Dimension::Abs(20), Dimension::Abs(10), None, None, Anchor::NW => Rect::new(40, 20, 20, 10) ; "nonzero_area_origin")]
    #[test_case(Rect::new(0, 0, 0, 0), Dimension::Abs(20), Dimension::Abs(10), None, None, Anchor::NW => Rect::new(0, 0, 0, 0) ; "zero_size_area")]
    fn resolve_rect_places_float(
        area: Rect,
        width: Dimension,
        height: Dimension,
        row: Option<i16>,
        col: Option<i16>,
        anchor: Anchor,
    ) -> Rect {
        let config = FloatConfig {
            width,
            height,
            row,
            col,
            anchor,
            ..FloatConfig::default()
        };
        resolve_rect(&config, area, NO_STACK_OFFSET)
    }

    const STACK_AREA: Rect = Rect::new(0, 0, 100, 50);
    const STACK_ROW: i16 = 1;
    const STACK_HEIGHT: u16 = 4;
    const EXPECT_STACK_STEPS: &str =
        "a stacked float must clear every earlier float in its corner, plus the gap";
    const EXPECT_STACK_CLOSES_GAP: &str = "survivors must take over the closed float's slot";
    const EXPECT_PLAIN_UNSTACKED: &str =
        "a float without stack must neither move nor take up stack room";

    fn stack_config(anchor: Anchor, stack: bool) -> FloatConfig {
        FloatConfig {
            width: Dimension::Abs(20),
            height: Dimension::Abs(STACK_HEIGHT),
            row: Some(STACK_ROW),
            col: Some(0),
            anchor,
            stack,
            ..FloatConfig::default()
        }
    }

    fn open_float(mgr: &mut FloatManager, config: FloatConfig) -> u32 {
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        mgr.open(make_buf(&["x"]), config, false, event_tx, cmd_rx);
        mgr.next_id - 1
    }

    fn rows_by_id(mgr: &FloatManager) -> Vec<(u32, u16)> {
        let mut rows: Vec<(u32, u16)> = (0..mgr.windows.len())
            .map(|idx| {
                let win = &mgr.windows[idx];
                let offset = mgr.stack_offset(idx, STACK_AREA);
                (win.id, resolve_rect(&win.config, STACK_AREA, offset).y)
            })
            .collect();
        rows.sort_by_key(|(id, _)| *id);
        rows
    }

    #[test_case(Anchor::NE, [1, 6, 11] ; "ne_grows_downwards")]
    #[test_case(Anchor::SE, [47, 42, 37] ; "se_grows_upwards")]
    fn stacked_floats_offset_past_earlier_windows(anchor: Anchor, expected: [u16; 3]) {
        let mut mgr = FloatManager::new();
        for _ in 0..expected.len() {
            open_float(&mut mgr, stack_config(anchor, true));
        }

        let rows: Vec<u16> = rows_by_id(&mgr).into_iter().map(|(_, y)| y).collect();
        assert_eq!(rows, expected, "{EXPECT_STACK_STEPS}");
    }

    #[test]
    fn closing_first_stacked_float_moves_survivors_up() {
        let mut mgr = FloatManager::new();
        let first = open_float(&mut mgr, stack_config(Anchor::NE, true));
        let second = open_float(&mut mgr, stack_config(Anchor::NE, true));
        let third = open_float(&mut mgr, stack_config(Anchor::NE, true));

        mgr.remove_windows(|w| w.id == first);

        assert_eq!(
            rows_by_id(&mgr),
            vec![(second, 1), (third, 6)],
            "{EXPECT_STACK_CLOSES_GAP}",
        );
    }

    #[test]
    fn plain_float_neither_shifts_nor_joins_the_stack() {
        let mut mgr = FloatManager::new();
        let first = open_float(&mut mgr, stack_config(Anchor::NE, true));
        let plain = open_float(&mut mgr, stack_config(Anchor::NE, false));
        let second = open_float(&mut mgr, stack_config(Anchor::NE, true));

        assert_eq!(
            rows_by_id(&mgr),
            vec![(first, 1), (plain, 1), (second, 6)],
            "{EXPECT_PLAIN_UNSTACKED}",
        );
    }

    #[test_case(0, 5, 0, 10 => 0 ; "empty_content")]
    #[test_case(3, 5, 10, 0 => 5 ; "zero_viewport_is_noop")]
    #[test_case(2, 5, 20, 5 => 2 ; "cursor_above_viewport")]
    #[test_case(15, 0, 20, 5 => 11 ; "cursor_below_viewport")]
    #[test_case(7, 0, 10, 1 => 7 ; "single_line_viewport")]
    #[test_case(7, 0, 8, 5 => 3 ; "reserved_bottom_limits_max_offset")]
    #[test_case(4, 0, 10, 5 => 0 ; "cursor_exactly_at_viewport_bottom_edge")]
    #[test_case(5, 0, 10, 5 => 1 ; "cursor_one_past_viewport_bottom")]
    #[test_case(0, 0, 3, 10 => 0 ; "content_smaller_than_viewport")]
    #[test_case(0, 99, 5, 3 => 0 ; "scroll_offset_past_max_cursor_pulls_down")]
    fn adjust_scroll_cases(
        cursor: usize,
        scroll: usize,
        scrollable_count: usize,
        vh: u16,
    ) -> usize {
        adjust_scroll(cursor, scroll, scrollable_count, vh)
    }

    #[test_case(0, 0, 0 => (0, 0, 0) ; "empty_lines")]
    #[test_case(2, 3, 10 => (2, 3, 5) ; "both_fit")]
    #[test_case(5, 5, 6 => (1, 5, 0) ; "bottom_wins_when_tight")]
    #[test_case(5, 10, 3 => (0, 3, 0) ; "bottom_caps_at_line_count")]
    #[test_case(0, 0, 7 => (0, 0, 7) ; "no_chrome")]
    fn layout_chrome_cases(top: usize, bot: usize, lines: usize) -> (usize, usize, usize) {
        let l = Layout::new(top, bot, lines);
        (l.reserved_top, l.reserved_bot, l.scrollable)
    }

    #[test]
    fn open_close_lifecycle() {
        let mut mgr = FloatManager::new();
        assert!(!mgr.is_open(), "{}", EXPECT_CLOSED);

        let (event_rx, _cmd_tx) = open_with_lines(&mut mgr, &["hello"]);
        assert!(mgr.is_open(), "{}", EXPECT_OPEN);

        mgr.close_all();
        assert!(!mgr.is_open(), "{}", EXPECT_CLOSED);
        assert!(
            event_rx.drain().any(|e| matches!(e, WinEvent::Close)),
            "expected Close event on close_all"
        );
    }

    #[test]
    fn multi_window_zindex_ordering() {
        let mut mgr = FloatManager::new();

        let mut cfg_low = make_config();
        cfg_low.zindex = 10;
        let (event_tx1, cmd_rx1, _event_rx1, _cmd_tx1) = make_channels();
        mgr.open(make_buf(&["low"]), cfg_low, true, event_tx1, cmd_rx1);

        let mut cfg_high = make_config();
        cfg_high.zindex = 90;
        let (event_tx2, cmd_rx2, _event_rx2, _cmd_tx2) = make_channels();
        mgr.open(make_buf(&["high"]), cfg_high, true, event_tx2, cmd_rx2);

        assert_eq!(mgr.windows.len(), 2);
        assert_eq!(mgr.windows[0].config.zindex, 10);
        assert_eq!(mgr.windows[1].config.zindex, 90);
    }

    #[test]
    fn focus_transfer() {
        let mut mgr = FloatManager::new();

        let cfg1 = make_config();
        let (tx1, rx1, _, _) = make_channels();
        mgr.open(make_buf(&["a"]), cfg1, true, tx1, rx1);
        assert_eq!(mgr.focused_id, Some(0));

        let cfg2 = make_config();
        let (tx2, rx2, _, _) = make_channels();
        mgr.open(make_buf(&["b"]), cfg2, false, tx2, rx2);
        assert_eq!(mgr.focused_id, Some(0), "focus=false keeps old focus");

        let cfg3 = make_config();
        let (tx3, rx3, _, _) = make_channels();
        mgr.open(make_buf(&["c"]), cfg3, true, tx3, rx3);
        assert_eq!(mgr.focused_id, Some(2), "focus=true steals focus");
    }

    #[test]
    fn set_cursor_command() {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a", "b", "c", "d", "e"]);

        cmd_tx.send(WinCommand::SetCursor(3)).unwrap();
        let _ = mgr.tick();
        assert_eq!(mgr.windows[0].cursor, 3, "{}", EXPECT_CURSOR);
    }

    #[test]
    fn apply_config_patch() {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a"]);

        cmd_tx
            .send(WinCommand::SetConfig(FloatConfigPatch {
                title: Some("Updated".to_string()),
                zindex: Some(99),
                ..FloatConfigPatch::default()
            }))
            .unwrap();
        let _ = mgr.tick();

        assert_eq!(mgr.windows[0].config.title, "Updated");
        assert_eq!(mgr.windows[0].config.zindex, 99);
    }

    #[test]
    fn below_is_input_tracks_window_lifecycle_and_config() {
        let mut mgr = FloatManager::new();
        assert!(!mgr.below_is_input());

        let (event_tx, cmd_rx, _, cmd_tx) = make_channels();
        let config = FloatConfig {
            split: Split::Below,
            ..FloatConfig::default()
        };
        mgr.open(make_buf(&["a"]), config, false, event_tx, cmd_rx);
        assert!(
            !mgr.below_is_input(),
            "below split without needs_input does not count"
        );

        cmd_tx
            .send(WinCommand::SetConfig(FloatConfigPatch {
                needs_input: Some(true),
                ..FloatConfigPatch::default()
            }))
            .unwrap();
        let _ = mgr.tick();
        assert!(mgr.below_is_input(), "SetConfig needs_input flips it on");

        cmd_tx.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();
        assert!(!mgr.below_is_input(), "Close clears it");
    }

    #[test]
    fn close_command_from_lua() {
        let mut mgr = FloatManager::new();
        let (event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a"]);

        cmd_tx.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();
        assert!(!mgr.is_open(), "{}", EXPECT_CLOSED);
        assert!(event_rx.drain().any(|e| matches!(e, WinEvent::Close)));
    }

    #[test]
    fn key_forwarded_to_lua() {
        let mut mgr = FloatManager::new();
        let (event_rx, _cmd_tx) = open_with_lines(&mut mgr, &["line1"]);

        let key_event = KeyEvent::new(
            crossterm::event::KeyCode::Char('a'),
            crossterm::event::KeyModifiers::NONE,
        );
        let handled = mgr.handle_key(key_event);
        assert!(handled, "true when a window has focus");

        let evt = event_rx.drain().find(|e| matches!(e, WinEvent::Key { .. }));
        assert!(evt.is_some(), "key forwarded to lua");
    }

    #[test]
    fn handle_key_returns_false_when_empty() {
        let mut mgr = FloatManager::new();
        let key_event = KeyEvent::new(
            crossterm::event::KeyCode::Char('a'),
            crossterm::event::KeyModifiers::NONE,
        );
        assert!(
            !mgr.handle_key(key_event),
            "handle_key should return false with no windows"
        );
    }

    #[test]
    fn buf_content_update() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = Arc::new(SharedBuf::new());
        buf.append(make_line("initial"));
        mgr.open(buf.clone(), make_config(), true, event_tx, cmd_rx);
        assert_eq!(mgr.windows[0].cached_lines.len(), 1);

        buf.append(make_line("second"));
        let _ = mgr.tick();
        assert_eq!(mgr.windows[0].cached_lines.len(), 2);
    }

    #[test]
    fn cursor_clamps_on_content_shrink() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = Arc::new(SharedBuf::new());
        for i in 0..5 {
            buf.append(make_line(&format!("line{i}")));
        }
        mgr.open(buf.clone(), make_config(), true, event_tx, cmd_rx);
        mgr.windows[0].cursor = 4;

        buf.set_lines(vec![make_line("only")]);
        let _ = mgr.tick();
        assert_eq!(mgr.windows[0].cursor, 0, "{}", EXPECT_CURSOR);
    }

    #[test_case(Rect::new(0, 0, 0, 0), Rect::new(10, 20, 30, 40) => Rect::new(10, 20, 30, 40) ; "zero_left_is_identity")]
    #[test_case(Rect::new(10, 20, 30, 40), Rect::new(0, 0, 0, 0) => Rect::new(10, 20, 30, 40) ; "zero_right_is_identity")]
    #[test_case(Rect::new(10, 10, 20, 20), Rect::new(20, 20, 20, 20) => Rect::new(10, 10, 30, 30) ; "overlapping")]
    #[test_case(Rect::new(0, 0, 5, 5), Rect::new(50, 50, 10, 10) => Rect::new(0, 0, 60, 60) ; "disjoint")]
    #[test_case(Rect::new(0, 0, 100, 100), Rect::new(10, 10, 20, 20) => Rect::new(0, 0, 100, 100) ; "contained")]
    fn union_rect_bounds_both(a: Rect, b: Rect) -> Rect {
        union_rect(a, b)
    }

    #[test]
    fn close_focused_falls_back_to_last_by_zindex() {
        let mut mgr = FloatManager::new();

        let (tx1, rx1, _, _cmd_tx1) = make_channels();
        let mut cfg1 = make_config();
        cfg1.zindex = 10;
        mgr.open(make_buf(&["a"]), cfg1, true, tx1, rx1);

        let (tx2, rx2, _, cmd_tx2) = make_channels();
        let mut cfg2 = make_config();
        cfg2.zindex = 50;
        mgr.open(make_buf(&["b"]), cfg2, true, tx2, rx2);

        let (tx3, rx3, _, _cmd_tx3) = make_channels();
        let mut cfg3 = make_config();
        cfg3.zindex = 30;
        mgr.open(make_buf(&["c"]), cfg3, false, tx3, rx3);

        assert_eq!(mgr.focused_id, Some(1));
        cmd_tx2.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();

        assert_eq!(mgr.windows.len(), 2);
        let fallback_id = mgr.focused_id.expect("should have fallback focus");
        let fallback_win = mgr.windows.iter().find(|w| w.id == fallback_id);
        assert!(
            fallback_win.is_some(),
            "fallback id should exist in windows"
        );
    }

    #[test]
    fn multiple_windows_close_in_same_tick() {
        let mut mgr = FloatManager::new();

        let (tx1, rx1, erx1, cmd_tx1) = make_channels();
        mgr.open(make_buf(&["a"]), make_config(), true, tx1, rx1);

        let (tx2, rx2, erx2, cmd_tx2) = make_channels();
        mgr.open(make_buf(&["b"]), make_config(), true, tx2, rx2);

        cmd_tx1.send(WinCommand::Close).unwrap();
        cmd_tx2.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();

        assert!(!mgr.is_open(), "{}", EXPECT_CLOSED);
        assert!(erx1.drain().any(|e| matches!(e, WinEvent::Close)));
        assert!(erx2.drain().any(|e| matches!(e, WinEvent::Close)));
        assert_eq!(mgr.focused_id, None);
    }

    #[test]
    fn set_cursor_on_empty_buf() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, cmd_tx) = make_channels();
        let buf = Arc::new(SharedBuf::new());
        mgr.open(buf, make_config(), true, event_tx, cmd_rx);

        cmd_tx.send(WinCommand::SetCursor(5)).unwrap();
        let _ = mgr.tick();
        assert_eq!(mgr.windows[0].cursor, 0, "cursor clamps to 0 on empty buf");
    }

    #[test]
    fn multiple_commands_in_single_tick() {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a", "b", "c", "d", "e"]);

        cmd_tx
            .send(WinCommand::SetConfig(FloatConfigPatch {
                title: Some("Updated".to_string()),
                ..FloatConfigPatch::default()
            }))
            .unwrap();
        cmd_tx.send(WinCommand::SetCursor(3)).unwrap();
        let _ = mgr.tick();

        assert_eq!(mgr.windows[0].config.title, "Updated");
        assert_eq!(mgr.windows[0].cursor, 3, "{}", EXPECT_CURSOR);
    }

    #[test]
    fn cursor_does_not_enter_reserved_bottom() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, cmd_tx) = make_channels();
        let buf = make_buf(&["a", "b", "c", "d", "e"]);
        let mut cfg = make_config();
        cfg.reserved_bottom = 2;
        mgr.open(buf, cfg, true, event_tx, cmd_rx);

        cmd_tx.send(WinCommand::SetCursor(99)).unwrap();
        let _ = mgr.tick();
        assert_eq!(
            mgr.windows[0].cursor, 2,
            "cursor stops before reserved bottom rows"
        );
    }

    #[test]
    fn reserved_bottom_clamp_on_shrink() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = Arc::new(SharedBuf::new());
        for i in 0..5 {
            buf.append(make_line(&format!("line{i}")));
        }
        let mut cfg = make_config();
        cfg.reserved_bottom = 1;
        mgr.open(buf.clone(), cfg, true, event_tx, cmd_rx);
        mgr.windows[0].cursor = 3;

        buf.set_lines(vec![make_line("a"), make_line("b")]);
        let _ = mgr.tick();
        assert_eq!(
            mgr.windows[0].cursor, 0,
            "cursor clamps accounting for reserved rows"
        );
    }

    #[test]
    fn key_only_goes_to_focused_window() {
        let mut mgr = FloatManager::new();

        let (tx1, rx1, erx1, _) = make_channels();
        mgr.open(make_buf(&["a"]), make_config(), true, tx1, rx1);

        let (tx2, rx2, erx2, _) = make_channels();
        mgr.open(make_buf(&["b"]), make_config(), true, tx2, rx2);

        assert_eq!(mgr.focused_id, Some(1), "latest focused window");

        let key_event = KeyEvent::new(
            crossterm::event::KeyCode::Char('x'),
            crossterm::event::KeyModifiers::NONE,
        );
        mgr.handle_key(key_event);

        let win1_keys: Vec<_> = erx1
            .drain()
            .filter(|e| matches!(e, WinEvent::Key { .. }))
            .collect();
        let win2_keys: Vec<_> = erx2
            .drain()
            .filter(|e| matches!(e, WinEvent::Key { .. }))
            .collect();
        assert!(win1_keys.is_empty(), "unfocused window gets nothing");
        assert_eq!(win2_keys.len(), 1, "only focused window gets the key");
    }

    #[test]
    fn zindex_insertion_order_preserved_for_equal_zindex() {
        let mut mgr = FloatManager::new();

        let (tx1, rx1, _, _) = make_channels();
        let mut cfg1 = make_config();
        cfg1.zindex = 50;
        mgr.open(make_buf(&["first"]), cfg1, true, tx1, rx1);

        let (tx2, rx2, _, _) = make_channels();
        let mut cfg2 = make_config();
        cfg2.zindex = 50;
        mgr.open(make_buf(&["second"]), cfg2, true, tx2, rx2);

        assert!(mgr.windows[0].config.zindex <= mgr.windows[1].config.zindex);
        assert_eq!(mgr.windows.len(), 2);
    }

    #[test]
    fn tick_reads_dirty_buf_before_processing_set_cursor() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, cmd_tx) = make_channels();
        let buf = Arc::new(SharedBuf::new());
        mgr.open(buf.clone(), make_config(), true, event_tx, cmd_rx);
        assert_eq!(mgr.windows[0].cached_lines.len(), 0);

        cmd_tx.send(WinCommand::SetCursor(5)).unwrap();
        for i in 0..10 {
            buf.append(make_line(&format!("line{i}")));
        }

        let _ = mgr.tick();

        assert_eq!(mgr.windows[0].cached_lines.len(), 10);
        assert_eq!(
            mgr.windows[0].cursor, 5,
            "{EXPECT_CURSOR}: SetCursor must be applied after the dirty buf is consumed",
        );
    }

    #[test]
    fn handle_paste_forwards_event_to_focused_window() {
        let mut mgr = FloatManager::new();
        let (event_rx, _cmd_tx) = open_with_lines(&mut mgr, &["a"]);

        assert!(mgr.handle_paste(PASTE_TEXT), "{EXPECT_PASTE_TRUE}");
        let found = event_rx
            .drain()
            .any(|e| matches!(e, WinEvent::Paste { text } if text == PASTE_TEXT));
        assert!(found, "expected Paste event with matching text");
    }

    #[test]
    fn handle_paste_returns_false_when_empty() {
        let mgr = FloatManager::new();
        assert!(!mgr.handle_paste("x"), "{EXPECT_PASTE_FALSE}");
    }

    #[test]
    fn paste_only_goes_to_focused_window() {
        let mut mgr = FloatManager::new();

        let (tx1, rx1, erx1, _) = make_channels();
        mgr.open(make_buf(&["a"]), make_config(), true, tx1, rx1);

        let (tx2, rx2, erx2, _) = make_channels();
        mgr.open(make_buf(&["b"]), make_config(), true, tx2, rx2);

        assert_eq!(mgr.focused_id, Some(1), "latest focused window");
        assert!(mgr.handle_paste(PASTE_TEXT), "{EXPECT_PASTE_TRUE}");

        let win1_pastes: Vec<_> = erx1
            .drain()
            .filter(|e| matches!(e, WinEvent::Paste { .. }))
            .collect();
        let win2_pastes: Vec<_> = erx2
            .drain()
            .filter(|e| matches!(e, WinEvent::Paste { .. }))
            .collect();
        assert!(win1_pastes.is_empty(), "unfocused window gets nothing");
        assert_eq!(win2_pastes.len(), 1, "only focused window gets the paste");
    }

    #[test]
    fn reserved_top_clamps_cursor_down() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, cmd_tx) = make_channels();
        let buf = make_buf(&["a", "b", "c", "d", "e"]);
        let mut cfg = make_config();
        cfg.reserved_top = 2;
        mgr.open(buf, cfg, true, event_tx, cmd_rx);

        cmd_tx.send(WinCommand::SetCursor(0)).unwrap();
        let _ = mgr.tick();
        assert_eq!(
            mgr.windows[0].cursor, 2,
            "{EXPECT_CURSOR}: cursor cannot enter reserved top rows",
        );
    }

    #[test]
    fn reserved_top_and_bottom_leave_single_scrollable_row() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, cmd_tx) = make_channels();
        let buf = make_buf(&["a", "b", "c", "d", "e"]);
        let mut cfg = make_config();
        cfg.reserved_top = 2;
        cfg.reserved_bottom = 2;
        mgr.open(buf, cfg, true, event_tx, cmd_rx);

        cmd_tx.send(WinCommand::SetCursor(99)).unwrap();
        let _ = mgr.tick();
        assert_eq!(
            mgr.windows[0].cursor, 2,
            "{EXPECT_CURSOR}: only row 2 is scrollable",
        );
    }

    #[test]
    fn reserved_top_yields_when_bottom_exceeds_content() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = make_buf(&["a", "b", "c", "d", "e"]);
        let mut cfg = make_config();
        cfg.reserved_top = 10;
        cfg.reserved_bottom = 10;
        mgr.open(buf, cfg, true, event_tx, cmd_rx);

        let layout = mgr.windows[0].layout();
        assert_eq!(
            layout.reserved_top, 0,
            "top yields when bottom consumes everything"
        );
        assert_eq!(layout.reserved_bot, 5);
        assert_eq!(layout.scrollable, 0);
    }

    #[test]
    fn scroll_clamps_at_max_offset_with_reserved_bottom() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let lines: Vec<String> = (0..10).map(|i| format!("line{i}")).collect();
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        let buf = make_buf(&refs);
        let mut cfg = make_config();
        cfg.reserved_bottom = 3;
        mgr.open(buf, cfg, true, event_tx, cmd_rx);

        mgr.scroll(-1000);

        let win = &mgr.windows[0];
        let expected_max = win.layout().max_offset(win.viewport_h);
        assert_eq!(
            win.scroll_offset, expected_max,
            "scroll_offset must clamp at scrollable - viewport_h",
        );
    }

    #[test]
    fn tick_consumes_all_appends_accumulated_between_ticks() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = make_buf(&["initial"]);
        mgr.open(buf.clone(), make_config(), true, event_tx, cmd_rx);
        assert_eq!(mgr.windows[0].cached_lines.len(), 1);

        buf.append(make_line("second"));
        buf.append(make_line("third"));
        let _ = mgr.tick();

        assert_eq!(
            mgr.windows[0].cached_lines.len(),
            3,
            "all appends since last read must be visible after one tick",
        );
    }

    /// Plugin output lands in the buffer behind the UI's back, so an append is
    /// only ever seen because `tick` reports it. Exactly once, though: this
    /// poller runs for every session, so a manager that keeps reporting dirty
    /// with nothing to show would keep the whole loop awake forever.
    #[test]
    fn buffer_append_owes_exactly_one_frame() {
        let mut mgr = FloatManager::new();
        assert_eq!(mgr.tick(), Dirty::NO, "{QUIET}");

        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = make_buf(&["initial"]);
        mgr.open(buf.clone(), make_config(), true, event_tx, cmd_rx);
        assert_eq!(mgr.tick(), Dirty::NO, "{QUIET}");

        buf.append(make_line("second"));
        assert_eq!(mgr.tick(), Dirty::YES, "{OWED}");
        assert_eq!(mgr.tick(), Dirty::NO, "{QUIET}");
    }

    /// Every command changes what is drawn, and `Close` reports through a
    /// different branch than the rest because it breaks out of the drain loop.
    #[test_case(WinCommand::SetCursor(2) ; "set_cursor")]
    #[test_case(WinCommand::SetVisible(false) ; "set_visible")]
    #[test_case(WinCommand::Close ; "close")]
    fn window_command_owes_exactly_one_frame(cmd: WinCommand) {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a", "b", "c"]);

        cmd_tx.send(cmd).unwrap();
        assert_eq!(mgr.tick(), Dirty::YES, "{OWED}");
        assert_eq!(mgr.tick(), Dirty::NO, "{QUIET}");
    }

    /// A plugin that goes away drops its sender and the window goes with it.
    /// Nothing else wakes the loop, so that removal is only painted if this
    /// tick reports it.
    #[test]
    fn disconnected_cmd_channel_closes_the_window_and_owes_one_frame() {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a"]);
        assert!(mgr.is_open(), "{EXPECT_OPEN}");

        drop(cmd_tx);
        assert_eq!(mgr.tick(), Dirty::YES, "{OWED}");
        assert!(!mgr.is_open(), "{EXPECT_CLOSED}");
        assert_eq!(mgr.tick(), Dirty::NO, "{QUIET}");
    }

    /// `visible` only gates panel windows in [`FloatManager::panel_reqs`]; a
    /// popup is drawn either way, spinner spans and all, so gating the cadence
    /// on it would freeze a plugin's spinner instead of saving frames.
    #[test]
    fn cadence_spins_while_any_window_is_open_visible_or_not() {
        let mut mgr = FloatManager::new();
        assert_eq!(mgr.cadence(), Cadence::IDLE);

        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a"]);
        assert_eq!(mgr.cadence(), Cadence::SPINNER);

        cmd_tx.send(WinCommand::SetVisible(false)).unwrap();
        let _ = mgr.tick();
        assert!(!mgr.windows[0].visible);
        assert_eq!(
            mgr.cadence(),
            Cadence::SPINNER,
            "an invisible window still counts as open, so the loop keeps painting it"
        );

        mgr.close_all();
        assert_eq!(mgr.cadence(), Cadence::IDLE);
    }

    #[test]
    fn close_before_set_cursor_in_same_tick_is_safe() {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a", "b", "c"]);

        cmd_tx.send(WinCommand::Close).unwrap();
        cmd_tx.send(WinCommand::SetCursor(2)).unwrap();
        let _ = mgr.tick();

        assert!(!mgr.is_open(), "{EXPECT_CLOSED}");
    }

    #[test]
    fn close_all_is_idempotent() {
        let mut mgr = FloatManager::new();
        let (_event_rx, _cmd_tx) = open_with_lines(&mut mgr, &["a"]);

        mgr.close_all();
        mgr.close_all();
        assert!(!mgr.is_open(), "{EXPECT_CLOSED}");
        assert_eq!(mgr.focused_id, None);
    }

    #[test]
    fn handle_key_after_focused_window_closed_returns_false() {
        let mut mgr = FloatManager::new();
        let (_event_rx, cmd_tx) = open_with_lines(&mut mgr, &["a"]);

        cmd_tx.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();

        let key_event = KeyEvent::new(
            crossterm::event::KeyCode::Char('a'),
            crossterm::event::KeyModifiers::NONE,
        );
        assert!(
            !mgr.handle_key(key_event),
            "no windows remain, so handle_key must return false",
        );
    }

    #[test]
    fn drop_sends_close_to_all_windows() {
        let (tx1, rx1, erx1, _cmd_tx1) = make_channels();
        let (tx2, rx2, erx2, _cmd_tx2) = make_channels();
        {
            let mut mgr = FloatManager::new();
            mgr.open(make_buf(&["a"]), make_config(), true, tx1, rx1);
            mgr.open(make_buf(&["b"]), make_config(), true, tx2, rx2);
        }

        assert!(
            erx1.drain().any(|e| matches!(e, WinEvent::Close)),
            "Drop must send Close to window 1",
        );
        assert!(
            erx2.drain().any(|e| matches!(e, WinEvent::Close)),
            "Drop must send Close to window 2",
        );
    }

    const SCROLL_PRESERVED: &str = "refresh_layout must not pull offset toward cursor";
    const CURSOR_VISIBLE: &str = "cursor must be inside the viewport";
    const OFFSET_IN_RANGE: &str = "scroll_offset must be <= max_offset";
    const CURSOR_REASSERT_PRESERVED: &str =
        "re-asserting an unchanged cursor must not pull the offset toward it";

    fn make_window_n(line_count: usize) -> FloatWindow {
        let (event_tx, _event_rx) = flume::bounded::<WinEvent>(8);
        let (_cmd_tx, cmd_rx) = flume::bounded::<WinCommand>(8);
        let lines: Vec<String> = (0..line_count).map(|i| format!("l{i}")).collect();
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        let buf = make_buf(&refs);
        let cached_lines = buf.read_if_dirty().unwrap_or_default();
        FloatWindow {
            id: 0,
            buf,
            config: make_config(),
            size: None,
            scroll_offset: 0,
            left: 0,
            cached_lines,
            viewport_h: 1,
            last_content: Rect::default(),
            scroll_area: Rect::default(),
            pinned_top: Rect::default(),
            pinned_bot: Rect::default(),
            scrollbar_hit: None,
            cursor: 0,
            unheard_scrolls: 0,
            hears_until: None,
            visible: true,
            awaited: false,
            event_tx,
            cmd_rx,
        }
    }

    fn assert_invariants(win: &FloatWindow) {
        if !win.cached_lines.is_empty() {
            assert!(
                win.cursor < win.cached_lines.len(),
                "cursor {} out of bounds for {} lines",
                win.cursor,
                win.cached_lines.len(),
            );
        }
        let max_offset = win.layout().max_offset(win.viewport_h);
        assert!(
            win.scroll_offset <= max_offset,
            "{OFFSET_IN_RANGE}: got {} > max {max_offset}",
            win.scroll_offset,
        );
    }

    fn assert_cursor_visible(win: &FloatWindow) {
        let lo = win.layout().reserved_top + win.scroll_offset;
        let hi = lo + win.viewport_h as usize;
        assert!(
            win.cursor >= lo && win.cursor < hi,
            "{CURSOR_VISIBLE}: cursor {} not in [{lo}, {hi})",
            win.cursor,
        );
    }

    /// Regression: `view()` used to re-snap the offset toward the cursor on
    /// every frame, so wheel scrolls were silently undone before the next
    /// paint.
    #[test_case(-3 ; "small_delta")]
    #[test_case(-7 ; "large_delta")]
    fn scroll_by_persists_across_refresh_layout(delta: i32) {
        let mut win = make_window_n(20);
        win.refresh_layout(5);
        win.scroll_by(delta);
        let after_scroll = win.scroll_offset;
        assert_eq!(win.cursor, 0, "cursor stayed put");

        win.refresh_layout(5);
        assert_eq!(win.scroll_offset, after_scroll, "{SCROLL_PRESERVED}");
    }

    #[test]
    fn set_cursor_brings_cursor_into_view() {
        let mut win = make_window_n(20);
        win.refresh_layout(5);
        win.set_cursor(19);
        assert_cursor_visible(&win);
    }

    #[test]
    fn bring_cursor_into_view_after_content_grows() {
        let mut win = make_window_n(3);
        win.refresh_layout(3);
        win.set_cursor(2);

        win.cached_lines = Arc::new((0..30).map(|i| make_line(&format!("l{i}"))).collect());
        win.bring_cursor_into_view(false);

        assert_cursor_visible(&win);
        assert_invariants(&win);
    }

    #[test]
    fn set_cursor_same_row_preserves_wheel_scroll() {
        let mut win = make_window_n(20);
        win.config.reserved_top = 2;
        win.refresh_layout(5);
        win.set_cursor(2);
        win.scroll_by(-8);
        let scrolled = win.scroll_offset;

        win.set_cursor(2);

        assert_eq!(win.scroll_offset, scrolled, "{CURSOR_REASSERT_PRESERVED}");
        assert_invariants(&win);
    }

    #[test]
    fn set_cursor_new_row_after_wheel_scroll_brings_it_into_view() {
        let mut win = make_window_n(20);
        win.config.reserved_top = 2;
        win.refresh_layout(5);
        win.set_cursor(2);
        win.scroll_by(-8);

        win.set_cursor(5);

        assert_cursor_visible(&win);
        assert_invariants(&win);
    }

    #[test]
    fn sessions_age_snapshots_reach_terminal_buffer() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, _cmd_tx) = make_channels();
        let buf = make_buf(&["Sessions", "first 1s", "second 2s", "third 3s"]);
        let mut config = make_config();
        config.reserved_top = 1;
        mgr.open(buf.clone(), config, true, event_tx, cmd_rx);
        mgr.windows[0].refresh_layout(2);
        mgr.windows[0].set_cursor(2);
        mgr.windows[0].scroll_by(-1);

        let area = Rect::new(0, 0, 40, 10);
        let render = |mgr: &mut FloatManager| {
            let mut terminal = Terminal::new(TestBackend::new(area.width, area.height)).unwrap();
            terminal
                .draw(|frame| mgr.render_window(frame, 0, area))
                .unwrap();
            let buffer = terminal.backend().buffer();
            (0..area.height)
                .map(|y| {
                    (0..area.width)
                        .map(|x| {
                            buffer
                                .cell(Position::new(x, y))
                                .map(|c| c.symbol())
                                .unwrap_or(" ")
                        })
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };

        let rows = render(&mut mgr);
        assert!(rows.iter().any(|row| row.contains("1s")));
        assert!(rows.iter().any(|row| row.contains("2s")));
        let scrolled = mgr.windows[0].scroll_offset;

        buf.set_lines(vec![
            make_line("Sessions"),
            make_line("first 2s"),
            make_line("second 3s"),
            make_line("third 4s"),
        ]);
        let mut dirty = mgr.tick();
        assert!(dirty.take(), "the buffer update must dirty the float");
        let rows = render(&mut mgr);
        assert!(rows.iter().any(|row| row.contains("2s")));
        assert!(rows.iter().any(|row| row.contains("3s")));
        assert_eq!(
            mgr.windows[0].scroll_offset, scrolled,
            "age snapshots keep the wheel scroll stable"
        );
    }

    #[test]
    fn tick_preserves_wheel_scroll_across_periodic_rereder() {
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, _event_rx, cmd_tx) = make_channels();
        let lines: Vec<String> = (0..20).map(|i| format!("line{i}")).collect();
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        let buf = make_buf(&refs);
        let mut cfg = make_config();
        cfg.reserved_top = 2;
        mgr.open(buf.clone(), cfg, true, event_tx, cmd_rx);
        mgr.windows[0].refresh_layout(5);
        mgr.windows[0].set_cursor(2);
        mgr.windows[0].scroll_by(-8);
        let scrolled = mgr.windows[0].scroll_offset;

        cmd_tx.send(WinCommand::SetCursor(2)).unwrap();
        buf.set_lines((0..20).map(|i| make_line(&format!("line{i}"))).collect());
        let _ = mgr.tick();

        let win = &mgr.windows[0];
        assert_eq!(win.scroll_offset, scrolled, "{CURSOR_REASSERT_PRESERVED}");
        assert_invariants(win);
    }

    #[test]
    fn refresh_layout_clamps_when_viewport_grows() {
        let mut win = make_window_n(10);
        win.refresh_layout(3);
        win.scroll_by(-7);
        assert_eq!(win.scroll_offset, 7);

        win.refresh_layout(8);
        assert_eq!(win.scroll_offset, 2, "{OFFSET_IN_RANGE}");
    }

    #[test_case(0, 0, 5 => 0 ; "zero_delta")]
    #[test_case(3, 2, 5 => 1 ; "positive_delta_scrolls_up")]
    #[test_case(1, -2, 5 => 3 ; "negative_delta_scrolls_down")]
    #[test_case(1, 99, 5 => 0 ; "overshoot_up_clamps_to_zero")]
    #[test_case(1, -99, 5 => 5 ; "overshoot_down_clamps_to_max")]
    #[test_case(0, -3, 0 => 0 ; "no_room_to_scroll")]
    fn scroll_by_clamps_at_bounds(initial_offset: usize, delta: i32, max_offset: usize) -> usize {
        let mut win = make_window_n(max_offset + 1);
        win.refresh_layout(1);
        win.scroll_offset = initial_offset;
        win.scroll_by(delta);
        win.scroll_offset
    }

    #[test]
    fn invariants_hold_across_action_sequence() {
        let mut win = make_window_n(20);
        win.refresh_layout(4);

        for op in [
            &|w: &mut FloatWindow| w.scroll_by(-5) as _,
            &|w| w.set_cursor(15),
            &|w| {
                w.refresh_layout(8);
            },
            &|w| w.scroll_by(-100),
            &|w| w.set_cursor(0),
            &|w| {
                w.refresh_layout(2);
            },
            &|w| w.scroll_by(100),
            &|w| {
                w.refresh_layout(30);
            },
            &|w| w.set_cursor(19),
            &|w| w.scroll_by(-3),
        ] as [&dyn Fn(&mut FloatWindow); 10]
        {
            op(&mut win);
            assert_invariants(&win);
        }
    }

    const EXPECT_NO_REQS: &str = "expected no split reqs without a split window";
    const EXPECT_SINGLE_SPLIT: &str = "expected exactly one same-direction window after re-open";
    const EXPECT_SPLIT_DRAWN: &str = "expected the split window to receive its layout rect";

    fn split_config(dir: Split, extent: Dimension) -> FloatConfig {
        FloatConfig {
            width: extent,
            height: extent,
            border: Border::None,
            split: dir,
            ..FloatConfig::default()
        }
    }

    fn open_split(mgr: &mut FloatManager, dir: Split, extent: u16, focus: bool) -> SplitChannels {
        let (event_tx, cmd_rx, event_rx, cmd_tx) = make_channels();
        mgr.open(
            make_buf(&["split"]),
            split_config(dir, Dimension::Abs(extent)),
            focus,
            event_tx,
            cmd_rx,
        );
        (event_rx, cmd_tx)
    }

    type SplitChannels = (flume::Receiver<WinEvent>, flume::Sender<WinCommand>);

    fn render_into(
        mgr: &mut FloatManager,
        area: Rect,
        f: impl FnOnce(&mut FloatManager, &mut Frame),
    ) {
        let backend = ratatui::backend::TestBackend::new(area.width, area.height);
        let mut terminal = ratatui::Terminal::new(backend).unwrap();
        terminal.draw(|frame| f(mgr, frame)).unwrap();
    }

    #[test]
    fn split_reqs_empty_without_split_window() {
        let mut mgr = FloatManager::new();
        open_with_lines(&mut mgr, &["a"]);
        let area = Rect::new(0, 0, 80, 40);
        assert!(mgr.split_reqs(area).is_empty(), "{EXPECT_NO_REQS}");
    }

    #[test_case(Split::Below, 10 ; "vertical_uses_height")]
    #[test_case(Split::Left, 30 ; "horizontal_uses_width")]
    fn split_reqs_resolves_extent_per_axis(dir: Split, extent: u16) {
        let mut mgr = FloatManager::new();
        let _ = open_split(&mut mgr, dir, extent, true);
        let area = Rect::new(0, 0, 80, 40);
        let reqs = mgr.split_reqs(area);
        assert_eq!(reqs, vec![SplitReq { split: dir, extent }]);
    }

    #[test]
    fn view_skips_split_window() {
        let mut mgr = FloatManager::new();
        let (event_rx, _ctx) = open_split(&mut mgr, Split::Below, 10, true);
        let area = Rect::new(0, 0, 80, 40);
        render_into(&mut mgr, area, |m, f| {
            let u = m.view(f, area);
            assert_eq!(u, Rect::default(), "overlay pass must not draw the split");
        });
        assert!(
            !event_rx
                .drain()
                .any(|e| matches!(e, WinEvent::Resize { .. })),
            "{EXPECT_SPLIT_DRAWN}: overlay pass must leave it undrawn",
        );
    }

    #[test]
    fn view_split_draws_into_given_rect() {
        let mut mgr = FloatManager::new();
        let dir = Split::Below;
        let rect = Rect::new(0, 30, 80, 10);
        let (event_rx, _ctx) = open_split(&mut mgr, dir, 10, true);
        let area = Rect::new(0, 0, 80, 40);
        render_into(&mut mgr, area, |m, f| m.view_split(f, dir, rect));

        let resize = event_rx
            .drain()
            .find_map(|e| match e {
                WinEvent::Resize { width, height } => Some((width, height)),
                _ => None,
            })
            .expect(EXPECT_SPLIT_DRAWN);
        assert_eq!(resize, (rect.width, rect.height), "{EXPECT_SPLIT_DRAWN}");
        assert!(
            mgr.contains(ratatui::layout::Position::new(rect.x + 1, rect.y + 1)),
            "scroll/contains must target the carved area",
        );
    }

    #[test]
    fn second_split_of_same_direction_replaces_first() {
        let mut mgr = FloatManager::new();
        let dir = Split::Below;
        let (erx1, _ctx1) = open_split(&mut mgr, dir, 5, true);
        let _ = open_split(&mut mgr, dir, 5, true);

        let split_count = mgr.windows.iter().filter(|w| w.config.split == dir).count();
        assert_eq!(split_count, 1, "{EXPECT_SINGLE_SPLIT}");
        assert!(
            erx1.drain().any(|e| matches!(e, WinEvent::Close)),
            "the replaced split must receive a Close event",
        );
    }

    #[test]
    fn splits_of_different_directions_coexist() {
        let mut mgr = FloatManager::new();
        let (erx_left, _) = open_split(&mut mgr, Split::Left, 20, true);
        let (erx_below, _) = open_split(&mut mgr, Split::Below, 10, true);

        assert!(
            mgr.split_window_idx(Split::Left).is_some(),
            "left split must survive opening a below split",
        );
        assert!(mgr.split_window_idx(Split::Below).is_some());
        assert!(
            !erx_left.drain().any(|e| matches!(e, WinEvent::Close)),
            "a different-direction split must not evict the left split",
        );
        let _ = erx_below;
    }

    const EXPECT_UNFOCUSED_NO_RECT: &str =
        "an unfocused split must not claim focused_rect (mouse hit-testing target)";
    const EXPECT_FOCUS_RECOVERS: &str =
        "removing the focused window must hand focus to a surviving window";

    #[test]
    fn unfocused_split_does_not_claim_focused_rect() {
        let mut mgr = FloatManager::new();
        let _ = open_split(&mut mgr, Split::Below, 10, false);
        let area = Rect::new(0, 0, 80, 40);
        let rect = Rect::new(0, 30, 80, 10);
        render_into(&mut mgr, area, |m, f| m.view_split(f, Split::Below, rect));
        assert!(
            !mgr.contains(ratatui::layout::Position::new(rect.x + 1, rect.y + 1)),
            "{EXPECT_UNFOCUSED_NO_RECT}",
        );
    }

    #[test]
    fn removing_focused_window_recovers_focus_to_survivor() {
        let mut mgr = FloatManager::new();
        let (tx1, rx1, _erx1, _ctx1) = make_channels();
        mgr.open(make_buf(&["a"]), FloatConfig::default(), false, tx1, rx1);
        let survivor = mgr.windows[0].id;

        let _ = open_split(&mut mgr, Split::Below, 5, true);

        mgr.remove_windows(|w| w.config.split == Split::Below);
        assert_eq!(mgr.focused_id, Some(survivor), "{EXPECT_FOCUS_RECOVERS}");
    }

    const EXPECT_ZERO_RECT_NOOP: &str =
        "a zero-size rect must skip drawing: no Resize, no focused_rect";
    const EXPECT_CLOSE_TO_SPLIT: &str = "close_all must send Close to the split window";

    #[test_case(Rect::new(0, 30, 80, 0) ; "zero_height")]
    #[test_case(Rect::new(0, 30, 0, 10) ; "zero_width")]
    fn view_split_zero_size_rect_is_noop(rect: Rect) {
        let mut mgr = FloatManager::new();
        let (event_rx, _ctx) = open_split(&mut mgr, Split::Below, 10, true);
        let area = Rect::new(0, 0, 80, 40);
        render_into(&mut mgr, area, |m, f| m.view_split(f, Split::Below, rect));

        assert!(
            !event_rx
                .drain()
                .any(|e| matches!(e, WinEvent::Resize { .. })),
            "{EXPECT_ZERO_RECT_NOOP}",
        );
        assert!(
            !mgr.contains(ratatui::layout::Position::new(rect.x, rect.y)),
            "{EXPECT_ZERO_RECT_NOOP}",
        );
    }

    #[test]
    fn view_overlays_float_and_skips_coexisting_split() {
        let mut mgr = FloatManager::new();
        let (ftx, frx, ferx, _fctx) = make_channels();
        mgr.open(
            make_buf(&["float"]),
            FloatConfig {
                width: Dimension::Abs(20),
                height: Dimension::Abs(10),
                ..FloatConfig::default()
            },
            true,
            ftx,
            frx,
        );

        let (serx, _sctx) = open_split(&mut mgr, Split::Below, 10, false);

        let area = Rect::new(0, 0, 80, 40);
        render_into(&mut mgr, area, |m, f| {
            let u = m.view(f, area);
            assert_ne!(u, Rect::default(), "overlay pass must draw the float");
        });

        assert!(
            ferx.drain().any(|e| matches!(e, WinEvent::Resize { .. })),
            "the float must be drawn by the overlay pass",
        );
        assert!(
            !serx.drain().any(|e| matches!(e, WinEvent::Resize { .. })),
            "{EXPECT_SPLIT_DRAWN}: overlay pass must skip the split",
        );

        let rect = Rect::new(0, 30, 80, 10);
        render_into(&mut mgr, area, |m, f| m.view_split(f, Split::Below, rect));
        assert!(
            serx.drain().any(|e| matches!(e, WinEvent::Resize { .. })),
            "{EXPECT_SPLIT_DRAWN}: split joins layout via view_split",
        );
    }

    /// A window is as wide as the client that opened it wants. Others have to get at the rest.
    #[test]
    fn a_line_wider_than_the_window_scrolls_sideways() {
        const WIDE: &str = "0123456789abcdef";
        let mut mgr = FloatManager::new();
        let (event_tx, cmd_rx, event_rx, _cmd_tx) = make_channels();
        let mut config = make_config();
        config.width = Dimension::Abs(12);
        mgr.open(make_buf(&["short", WIDE]), config, true, event_tx, cmd_rx);
        let area = Rect::new(0, 0, 40, 10);
        let draw = |mgr: &mut FloatManager| {
            let mut terminal = Terminal::new(TestBackend::new(area.width, area.height)).unwrap();
            terminal
                .draw(|frame| {
                    mgr.begin_frame();
                    mgr.view(frame, area);
                })
                .unwrap();
            let cells = terminal.backend().buffer().content().iter();
            cells.map(|cell| cell.symbol()).collect::<String>()
        };
        assert!(draw(&mut mgr).contains("0123456789│"));
        assert_eq!(mgr.scroll_window_sideways(0, 4), Dirty::YES);
        assert!(draw(&mut mgr).contains("│456789abcd"));
        event_rx.drain();
        let content = mgr.windows[0].last_content;
        mgr.click_at(0, Position::new(content.x, content.y + 1));
        let clicked = event_rx.try_recv();
        assert!(matches!(clicked, Ok(WinEvent::Click { row: 2, col: 5 })));
        let _ = mgr.scroll_window_sideways(0, i16::MAX);
        assert!(draw(&mut mgr).contains("6789abcdef│"));
        assert_eq!(mgr.scroll_window_sideways(0, 1), Dirty::NO);
        let _ = mgr.scroll_window_sideways(0, i16::MIN);
        assert!(draw(&mut mgr).contains("0123456789│"));
    }

    #[test]
    fn close_all_notifies_split_window() {
        let mut mgr = FloatManager::new();
        let (event_rx, _ctx) = open_split(&mut mgr, Split::Below, 10, true);

        mgr.close_all();
        assert!(!mgr.is_open(), "{EXPECT_CLOSED}");
        assert!(
            event_rx.drain().any(|e| matches!(e, WinEvent::Close)),
            "{EXPECT_CLOSE_TO_SPLIT}",
        );
    }

    #[test]
    fn panel_reqs_returns_visible_panels_sorted_by_order() {
        let mut mgr = FloatManager::new();
        let (tx1, rx1, _, _) = make_channels();
        let (tx2, rx2, _, _) = make_channels();

        let cfg1 = FloatConfig {
            split: Split::Panel,
            height: Dimension::Abs(5),
            order: 20,
            ..FloatConfig::default()
        };
        let cfg2 = FloatConfig {
            split: Split::Panel,
            height: Dimension::Abs(3),
            order: 10,
            ..FloatConfig::default()
        };

        mgr.open(make_buf(&["a"]), cfg1, false, tx1, rx1);
        mgr.open(make_buf(&["b"]), cfg2, false, tx2, rx2);

        let reqs = mgr.panel_reqs();
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0].1, 3, "order=10 should come first");
        assert_eq!(reqs[1].1, 5, "order=20 should come second");
    }

    #[test]
    fn panel_window_not_evicted_on_second_open() {
        let mut mgr = FloatManager::new();
        let (tx1, rx1, _, _) = make_channels();
        let (tx2, rx2, _, _) = make_channels();

        let cfg = FloatConfig {
            split: Split::Panel,
            height: Dimension::Abs(3),
            ..FloatConfig::default()
        };

        mgr.open(make_buf(&["a"]), cfg.clone(), false, tx1, rx1);
        mgr.open(make_buf(&["b"]), cfg, false, tx2, rx2);

        assert_eq!(mgr.panel_reqs().len(), 2);
    }

    #[test]
    fn hidden_panel_excluded_from_reqs() {
        let mut mgr = FloatManager::new();
        let (tx, _rx, _, _) = make_channels();
        let (cmd_tx, cmd_rx) = flume::bounded::<WinCommand>(8);

        let cfg = FloatConfig {
            split: Split::Panel,
            height: Dimension::Abs(5),
            ..FloatConfig::default()
        };

        mgr.open(make_buf(&["a"]), cfg, false, tx, cmd_rx);
        assert_eq!(mgr.panel_reqs().len(), 1);

        cmd_tx.send(WinCommand::SetVisible(false)).unwrap();
        let _ = mgr.tick();
        assert_eq!(mgr.panel_reqs().len(), 0);

        cmd_tx.send(WinCommand::SetVisible(true)).unwrap();
        let _ = mgr.tick();
        assert_eq!(mgr.panel_reqs().len(), 1);
    }

    #[test]
    fn overlay_close_preserves_panel_window() {
        let mut mgr = FloatManager::new();

        let (tx_panel, rx_panel, _, _cmd_tx_panel) = make_channels();
        let panel_cfg = FloatConfig {
            split: Split::Panel,
            height: Dimension::Abs(5),
            ..FloatConfig::default()
        };
        mgr.open(make_buf(&["panel"]), panel_cfg, false, tx_panel, rx_panel);

        let (tx_modal, rx_modal, _, _cmd_tx_modal) = make_channels();
        mgr.open(
            make_buf(&["modal"]),
            make_config(),
            true,
            tx_modal,
            rx_modal,
        );
        assert_eq!(mgr.focused_id, Some(1));

        mgr.close();

        assert_eq!(
            mgr.windows.len(),
            1,
            "panel window must survive overlay close"
        );
        assert_eq!(mgr.panel_reqs().len(), 1, "panel dock stays rendered");
        assert!(
            mgr.windows[0].config.split == Split::Panel,
            "the surviving window is the panel dock"
        );
        assert_eq!(
            mgr.focused_id, None,
            "focus must settle to None after the transient closes"
        );
    }

    #[test]
    fn focus_fallback_skips_panel_windows() {
        let mut mgr = FloatManager::new();

        let (tx_panel, rx_panel, _, _cmd_tx_panel) = make_channels();
        let panel_cfg = FloatConfig {
            split: Split::Panel,
            height: Dimension::Abs(5),
            ..FloatConfig::default()
        };
        mgr.open(make_buf(&["panel"]), panel_cfg, false, tx_panel, rx_panel);

        let (tx_modal, rx_modal, _, cmd_tx_modal) = make_channels();
        mgr.open(
            make_buf(&["modal"]),
            make_config(),
            true,
            tx_modal,
            rx_modal,
        );

        assert_eq!(mgr.focused_id, Some(1));

        cmd_tx_modal.send(WinCommand::Close).unwrap();
        let _ = mgr.tick();

        assert_eq!(
            mgr.focused_id, None,
            "focus must not fall back to a panel window"
        );
        assert_eq!(mgr.windows.len(), 1, "panel window must survive");
    }
}
