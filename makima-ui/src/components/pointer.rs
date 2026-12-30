//! The mouse on the screen of a session: what is pressed, dragged, hovered and selected, and what of the
//! last frame is under it. Every TUI that shows a session has its rules from here.
//!
//! It scrolls and selects by itself, over what its holder says is [beneath](Beneath) it, and gives back a
//! [`Hit`] for whatever the holder has to do.

use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use makima_lua::{BarEntry, BarRow, BarSnapshot, Split};
use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;

use super::bar;
use super::input::InputBox;
use super::scrollbar::{grab_at, position_at, thumb};
use super::session_layout::SessionLayout;
use super::toasts::{self, PlacedToast};
use crate::click::{ClickTarget, HitRegistry, HitTarget, ScrollOwner, Surface};
use crate::repaint::Dirty;
use crate::selection::{
    self, ContentRegion, EdgeScroll, SelectableZone, Selection, SelectionState, SelectionZone,
    ZoneRegistry,
};
use crate::theme;

/// How far a window moves with one notch.
const SIDEWAYS_CELLS: i16 = 4;
pub const EDGE_SCROLL_LINES: i32 = 1;
pub const EDGE_SCROLL_INTERVAL: Duration = Duration::from_millis(25);

pub const MIDDLE_SCROLL_INTERVAL: Duration = Duration::from_millis(25);
const MIDDLE_SCROLL_DEAD_ZONE: i32 = 1;
const MIDDLE_SCROLL_RATE: f64 = 2.0;
const MIDDLE_SCROLL_EXPONENT: f64 = 1.5;
const MIDDLE_SCROLL_MAX_RATE: f64 = 120.0;
const MIDDLE_SCROLL_MAX_ELAPSED: Duration = Duration::from_millis(100);
const MIDDLE_SCROLL_ANCHOR: &str = "+";

/// What covers the conversation.
#[derive(Clone, Copy, Default)]
pub struct Cover {
    /// Something takes all keys until it is closed.
    pub is_modal: bool,
    /// Something is above the field.
    pub is_any: bool,
    /// Something belongs to the field and would go with the conversation.
    pub is_by_field: bool,
}

/// What the holder has on screen.
pub trait Beneath {
    /// Names the conversation. What was begun on another one is over.
    fn conversation(&self) -> String;
    fn cover(&self) -> Cover;
    /// How long something with a scrollbar is.
    fn length(&self, owner: ScrollOwner) -> Option<u32>;
    fn line(&self, owner: ScrollOwner) -> u32;
    fn scroll_to(&mut self, owner: ScrollOwner, line: u32);
    fn offset(&self, zone: SelectionZone) -> u32;
    fn scroll(&mut self, zone: SelectionZone, rows: i32);
    fn field(&self) -> &InputBox;
    /// What of the conversation in `area` is selected.
    fn selected(&self, sel: &Selection, area: Rect) -> String;
    /// The wheel over something that lies above the conversation and the field.
    fn wheel(&mut self, surface: Surface, rows: i32);
    /// Whether the window scrolls sideways.
    fn is_wide(&self, window: u32) -> bool;
    fn wheel_sideways(&mut self, window: u32, cells: i16) -> Dirty;
    /// The cursor goes there.
    fn press_field(&mut self, area: Rect, at: Position);
    fn close_menu(&mut self);
    fn is_menu_open(&self) -> bool;
}

/// What a frame has on it, for [`Pointer::set_zones`].
pub struct OnScreen<'a> {
    pub layout: &'a SessionLayout,
    /// Empty while something is in its place.
    pub field: Rect,
    /// A form that is no question is in place of the field.
    pub is_form: bool,
    /// The split below is not drawn, or for something else.
    pub hides_below: bool,
    /// The lists and windows above the session, all together.
    pub above: Rect,
    pub menu: Option<Rect>,
    pub asked: Option<Rect>,
    pub toasts: &'a [PlacedToast<'a>],
}

/// What the holder has to do.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Hit {
    On(ClickTarget, Position),
    /// A click beside something that goes by that.
    Beside(Surface),
    /// On the conversation, with nothing selected.
    Conversation(Position),
}

/// A left press that a release on the same target turns into a click.
pub(crate) struct Pressed {
    target: ClickTarget,
    at: Position,
    /// The id of the bar segment pressed, whose index can change with a frame drawn before the release.
    segment: Option<String>,
}

pub struct MiddleScroll {
    pub origin: Position,
    conversation: String,
    area: Rect,
    displacement: i32,
    last_update: Instant,
    fractional_lines: f64,
}

pub(crate) struct ScrollDrag {
    owner: ScrollOwner,
    area: Rect,
    content_len: u32,
    grab: u16,
    conversation: String,
}

#[derive(Default)]
pub struct Pointer {
    pub hits: HitRegistry,
    pub zones: ZoneRegistry,
    pub(crate) pressed: Option<Pressed>,
    pub(crate) drag: Option<ScrollDrag>,
    hover: Option<ClickTarget>,
    /// Where it moved last, so hover follows what is drawn under a still pointer. `None` until it moves,
    /// and after focus loss.
    pub(crate) at: Option<Position>,
    pub selection: Option<SelectionState>,
    pub(crate) middle: Option<MiddleScroll>,
    /// Every bar item the last frame placed, so an action can anchor to one that takes no clicks.
    bar_items: Vec<bar::Drawn>,
    /// What the bars in the last frame were drawn from.
    bar_drawn: Option<Arc<BarSnapshot>>,
}

impl MiddleScroll {
    fn rate(&self) -> f64 {
        let distance = (self.displacement.abs() - MIDDLE_SCROLL_DEAD_ZONE).max(0);
        -(self.displacement.signum() as f64)
            * ((distance as f64).powf(MIDDLE_SCROLL_EXPONENT) * MIDDLE_SCROLL_RATE)
                .min(MIDDLE_SCROLL_MAX_RATE)
    }

    pub(crate) fn move_to(&mut self, row: u16, now: Instant) {
        let old_rate = self.rate();
        self.displacement = i32::from(row) - i32::from(self.origin.y);
        if self.rate().signum() != old_rate.signum() || self.rate() == 0.0 {
            self.fractional_lines = 0.0;
        }
        self.last_update = now;
    }

    pub(crate) fn delta(&mut self, now: Instant) -> i32 {
        let elapsed = now
            .saturating_duration_since(self.last_update)
            .min(MIDDLE_SCROLL_MAX_ELAPSED);
        self.last_update = now;
        self.fractional_lines += self.rate() * elapsed.as_secs_f64();
        let delta = self.fractional_lines.trunc() as i32;
        self.fractional_lines -= f64::from(delta);
        delta
    }
}

impl Pointer {
    pub fn handle(
        &mut self,
        event: MouseEvent,
        beneath: &mut impl Beneath,
    ) -> (Dirty, Option<Hit>) {
        let mut dirty = Dirty::NO;
        let at = Position::new(event.column, event.row);
        match event.kind {
            MouseEventKind::Down(MouseButton::Middle) => {
                return (self.middle_down(at, beneath), None);
            }
            MouseEventKind::Moved | MouseEventKind::Drag(MouseButton::Middle) => {
                let now = Instant::now();
                dirty |= self.tick_middle(now, beneath);
                if let Some(middle) = &mut self.middle {
                    middle.move_to(event.row, now);
                }
                if event.kind == MouseEventKind::Moved {
                    self.at = Some(at);
                    dirty |= self.refresh_hover();
                }
                return (dirty, None);
            }
            MouseEventKind::Down(MouseButton::Left | MouseButton::Right)
            | MouseEventKind::ScrollUp
            | MouseEventKind::ScrollDown
            | MouseEventKind::ScrollLeft
            | MouseEventKind::ScrollRight => dirty |= self.cancel_middle(),
            _ => {}
        }
        match event.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                self.left_down(at, beneath);
                (dirty, None)
            }
            MouseEventKind::Drag(MouseButton::Left) => (
                dirty | self.left_drag(event.row, event.column, beneath),
                None,
            ),
            MouseEventKind::Up(MouseButton::Left) => {
                let (done, hit) = self.left_up(at, beneath);
                (dirty | done, hit)
            }
            MouseEventKind::ScrollLeft | MouseEventKind::ScrollRight => {
                if let Some(Surface::Float(window)) = self.hits.surface_at(at) {
                    let cells = match event.kind {
                        MouseEventKind::ScrollLeft => -SIDEWAYS_CELLS,
                        _ => SIDEWAYS_CELLS,
                    };
                    dirty |= beneath.wheel_sideways(window, cells);
                }
                (dirty, None)
            }
            _ => (dirty, None),
        }
    }

    /// The wheel with Shift goes sideways, as few devices do by themselves, but only in a window that has more
    /// there. Everything else scrolls as without it.
    pub fn turned(&self, event: MouseEvent, beneath: &impl Beneath) -> MouseEvent {
        let kind = match event.kind {
            MouseEventKind::ScrollUp => MouseEventKind::ScrollLeft,
            MouseEventKind::ScrollDown => MouseEventKind::ScrollRight,
            _ => return event,
        };
        let at = Position::new(event.column, event.row);
        match self.hits.surface_at(at) {
            Some(Surface::Float(window))
                if event.modifiers.contains(KeyModifiers::SHIFT) && beneath.is_wide(window) =>
            {
                MouseEvent { kind, ..event }
            }
            _ => event,
        }
    }

    pub fn wheel(&mut self, at: Position, rows: i32, beneath: &mut impl Beneath) {
        let mut zone = None;
        if let Some(surface) = self.hits.scroll_surface_at(at) {
            beneath.wheel(surface, rows);
        } else {
            let zones = [SelectionZone::Input, SelectionZone::Messages];
            zone = zones.into_iter().find(|zone| {
                let there = self.zones.find(*zone);
                there.is_some_and(|there| there.area.contains(at))
            });
        }
        if let Some(zone) = zone {
            beneath.scroll(zone, rows);
        }
        if let Some(SelectionState::Dragging { sel, .. }) = &mut self.selection
            && zone == Some(sel.zone)
        {
            return sel.update(at.y, at.x, beneath.offset(sel.zone));
        }
        self.let_go();
    }

    /// Nothing is selected any more, but for what is to be copied with the next frame.
    pub fn let_go(&mut self) {
        let is_copied = |it: &SelectionState| matches!(it, SelectionState::PendingCopy { .. });
        self.selection.take_if(|selection| !is_copied(selection));
    }

    fn left_down(&mut self, at: Position, beneath: &mut impl Beneath) {
        self.pressed = None;
        self.selection = None;
        let modal = self.hits.modal();
        if (modal.is_some() || beneath.cover().is_modal)
            && !self.hits.inside_modal(at)
            && self.hits.surface_at(at).is_none()
        {
            self.pressed = modal.map(|(surface, _)| Pressed {
                target: ClickTarget::DismissSurface(surface),
                at,
                segment: None,
            });
            return;
        }
        let target = self.hits.target_at(at);
        // A press outside the menu, its anchor included, only closes it, so a second press on the anchor
        // never opens it again.
        let is_of_menu = matches!(
            target,
            Some(
                ClickTarget::MenuRow(_)
                    | ClickTarget::Surface(Surface::Menu | Surface::Toasts)
                    | ClickTarget::Toast(_)
                    | ClickTarget::ToastClose(_)
            )
        );
        if beneath.is_menu_open() && !is_of_menu {
            beneath.close_menu();
            return;
        }
        if let Some(ClickTarget::Scrollbar(owner)) = target {
            return self.begin_drag(owner, at, beneath);
        }
        self.pressed = target.map(|target| Pressed {
            target,
            at,
            segment: self.bar_span_id(target).map(str::to_owned),
        });
        if !matches!(
            target,
            Some(ClickTarget::Toast(_) | ClickTarget::ToastClose(_))
        ) {
            self.begin_selection(at, beneath);
        }
    }

    fn begin_selection(&mut self, at: Position, beneath: &mut impl Beneath) {
        let Some(zone) = self.zones.zone_at(at.y, at.x) else {
            return;
        };
        if zone.zone == SelectionZone::Input {
            beneath.press_field(zone.area, at);
        }
        let offset = beneath.offset(zone.zone);
        self.selection = Some(SelectionState::Dragging {
            sel: Selection::start(at.y, at.x, zone.area, zone.zone, offset),
            edge_scroll: None,
            last_drag_col: at.x,
        });
    }

    fn left_drag(&mut self, row: u16, col: u16, beneath: &mut impl Beneath) -> Dirty {
        if self.drag.is_some() {
            return self.go_on_dragging(row, beneath) | Dirty::YES;
        }
        self.select_to(row, col, beneath);
        Dirty::NO
    }

    /// Whether a release on `target` completes `pressed`.
    fn completes(&self, pressed: &Pressed, target: Option<ClickTarget>) -> bool {
        match (pressed.target, target) {
            (
                ClickTarget::BarSpan { handle, .. },
                Some(released @ ClickTarget::BarSpan { handle: other, .. }),
            ) => handle == other && pressed.segment.as_deref() == self.bar_span_id(released),
            (pressed, target) => target == Some(pressed),
        }
    }

    fn left_up(&mut self, at: Position, beneath: &mut impl Beneath) -> (Dirty, Option<Hit>) {
        if self.drag.is_some() {
            let dirty = self.go_on_dragging(at.y, beneath);
            self.drag = None;
            return (dirty | Dirty::YES, None);
        }
        let target = self.hits.target_at(at);
        let is_beside = |it: &mut Pressed| matches!(it.target, ClickTarget::DismissSurface(_));
        if let Some(Pressed {
            target: ClickTarget::DismissSurface(surface),
            ..
        }) = self.pressed.take_if(is_beside)
        {
            let modal = self.hits.modal();
            let is_still = modal.is_some_and(|(now, rect)| now == surface && !rect.contains(at));
            let hit = is_still && self.hits.surface_at(at).is_none();
            return (Dirty::from(hit), hit.then_some(Hit::Beside(surface)));
        }
        let pressed = self.pressed.take();
        let pressed = pressed.filter(|pressed| self.completes(pressed, target));
        let selection = match &self.selection {
            Some(SelectionState::Dragging { sel, .. }) if sel.is_empty() => None,
            selection => selection.as_ref(),
        };
        if let (Some(Pressed { at, .. }), Some(target), None) = (pressed, target, selection) {
            self.selection = None;
            return (Dirty::NO, Some(Hit::On(target, at)));
        }
        let Some(SelectionState::Dragging { sel, .. }) = self.selection else {
            return (Dirty::NO, None);
        };
        self.selection = (!sel.is_empty()).then_some(SelectionState::PendingCopy { sel });
        let hit = sel.is_empty() && sel.zone == SelectionZone::Messages;
        (Dirty::NO, hit.then_some(Hit::Conversation(at)))
    }

    /// Hover follows whatever the last frame drew under the pointer, so something that slides under a still
    /// pointer takes it over.
    pub fn refresh_hover(&mut self) -> Dirty {
        let target = self.at.and_then(|at| self.hits.target_at(at));
        Dirty::from(mem::replace(&mut self.hover, target) != target)
    }

    /// The terminal reports no pointer while it is unfocused, so nothing stays hovered.
    pub fn forget(&mut self) -> Dirty {
        self.at = None;
        self.refresh_hover()
    }

    pub fn hover(&self) -> Option<ClickTarget> {
        self.hover
    }

    pub fn hovered_toast(&self) -> Option<u32> {
        match self.hover {
            Some(ClickTarget::Toast(id) | ClickTarget::ToastClose(id)) => Some(id),
            _ => None,
        }
    }

    // The scrollbars

    fn begin_drag(&mut self, owner: ScrollOwner, at: Position, beneath: &mut impl Beneath) {
        let Some(area) = self.hits.rect_of(ClickTarget::Scrollbar(owner)) else {
            return;
        };
        let Some(content_len) = beneath.length(owner) else {
            return;
        };
        let current = beneath.line(owner);
        let y = at.y.saturating_sub(area.y);
        let (thumb_len, thumb_start) = thumb(area.height, content_len, current);
        let is_on_thumb = (thumb_start..thumb_start + thumb_len).contains(&y);
        let grab = grab_at(area.height, content_len, current, y);
        let line = match is_on_thumb {
            true => current,
            false => position_at(area.height, content_len, grab, y, current),
        };
        self.drag = Some(ScrollDrag {
            owner,
            area,
            content_len,
            grab,
            conversation: beneath.conversation(),
        });
        beneath.scroll_to(owner, line);
    }

    fn go_on_dragging(&mut self, row: u16, beneath: &mut impl Beneath) -> Dirty {
        let dirty = self.check_drag(beneath);
        if let Some(drag) = &self.drag {
            let ScrollDrag {
                owner,
                area,
                content_len,
                grab,
                ..
            } = *drag;
            let y = row.saturating_sub(area.y);
            let y = y.min(area.height.saturating_sub(1));
            let current = beneath.line(owner);
            beneath.scroll_to(
                owner,
                position_at(area.height, content_len, grab, y, current),
            );
        }
        dirty
    }

    /// Lets go of a scrollbar that is not there any more, or not the same. For after each frame.
    pub fn check_drag(&mut self, beneath: &impl Beneath) -> Dirty {
        let hits = &self.hits;
        let is_over = self.drag.take_if(|drag| {
            let target = ClickTarget::Scrollbar(drag.owner);
            let is_covered = |row| {
                let at = Position::new(drag.area.x, row);
                hits.target_at(at) != Some(target)
            };
            drag.conversation != beneath.conversation()
                || hits.rect_of(target) != Some(drag.area)
                || beneath.length(drag.owner) != Some(drag.content_len)
                || (drag.area.y..drag.area.bottom()).any(is_covered)
        });
        is_over.is_some().into()
    }

    // Scrolling with the middle button

    pub fn is_middle_scrolling(&self) -> bool {
        self.middle.is_some()
    }

    pub fn cancel_middle(&mut self) -> Dirty {
        self.middle.take().is_some().into()
    }

    fn is_obstructed(beneath: &impl Beneath) -> bool {
        let cover = beneath.cover();
        cover.is_any || cover.is_by_field
    }

    fn middle_down(&mut self, at: Position, beneath: &mut impl Beneath) -> Dirty {
        if self.middle.is_some() {
            return self.cancel_middle();
        }
        let zone = self.zones.zone_at(at.y, at.x);
        let zone = zone.filter(|zone| zone.zone == SelectionZone::Messages);
        let Some(zone) = zone.filter(|_| self.selection.is_none()) else {
            return Dirty::NO;
        };
        if Self::is_obstructed(beneath) {
            return Dirty::NO;
        }
        // It does not follow its end any more.
        let line = beneath.line(ScrollOwner::Messages);
        beneath.scroll_to(ScrollOwner::Messages, line);
        self.middle = Some(MiddleScroll {
            origin: at,
            conversation: beneath.conversation(),
            area: zone.area,
            displacement: 0,
            last_update: Instant::now(),
            fractional_lines: 0.0,
        });
        Dirty::YES
    }

    /// Ends it once something else is there.
    pub fn check_middle(&mut self, beneath: &impl Beneath) -> Dirty {
        let (zones, selection) = (&self.zones, &self.selection);
        let is_over = self.middle.take_if(|middle| {
            let messages = zones.find(SelectionZone::Messages);
            let there = zones.zone_at(middle.origin.y, middle.origin.x);
            middle.conversation != beneath.conversation()
                || Self::is_obstructed(beneath)
                || selection.is_some()
                || messages.is_none_or(|zone| zone.area != middle.area)
                || there.is_none_or(|zone| zone.zone != SelectionZone::Messages)
        });
        is_over.is_some().into()
    }

    pub fn tick_middle(&mut self, now: Instant, beneath: &mut impl Beneath) -> Dirty {
        let dirty = self.check_middle(beneath);
        let Some(middle) = &mut self.middle else {
            return dirty;
        };
        let rows = middle.delta(now);
        if rows == 0 {
            return dirty;
        }
        let before = beneath.line(ScrollOwner::Messages);
        beneath.scroll(SelectionZone::Messages, rows);
        let after = beneath.line(ScrollOwner::Messages);
        if before.abs_diff(after) < rows.unsigned_abs() {
            middle.fractional_lines = 0.0;
        }
        dirty | Dirty::from(before != after)
    }

    // Selecting

    fn select_to(&mut self, row: u16, col: u16, beneath: &mut impl Beneath) {
        let Some(SelectionState::Dragging {
            sel,
            edge_scroll,
            last_drag_col,
        }) = &mut self.selection
        else {
            return;
        };
        *last_drag_col = col;
        let (zone, area) = (sel.zone, sel.area);
        let is_at_top = row <= area.y;
        if !is_at_top && row + 1 < area.bottom() {
            *edge_scroll = None;
            return sel.update(row, col, beneath.offset(zone));
        }
        let dir = match is_at_top {
            true => EDGE_SCROLL_LINES,
            false => -EDGE_SCROLL_LINES,
        };
        match edge_scroll {
            Some(edge) => edge.dir = dir,
            None => {
                *edge_scroll = Some(EdgeScroll {
                    dir,
                    last_tick: Instant::now(),
                });
                beneath.scroll(zone, dir);
            }
        }
        self.select_to_edge(col, beneath);
    }

    fn select_to_edge(&mut self, col: u16, beneath: &impl Beneath) {
        if let Some(SelectionState::Dragging {
            sel, edge_scroll, ..
        }) = &mut self.selection
        {
            let row = match edge_scroll.as_ref().is_some_and(|edge| edge.dir > 0) {
                true => sel.area.y,
                false => sel.area.bottom().saturating_sub(1),
            };
            sel.update(row, col, beneath.offset(sel.zone));
        }
    }

    pub fn tick_edge(&mut self, beneath: &mut impl Beneath) -> Dirty {
        let Some(SelectionState::Dragging {
            sel,
            edge_scroll: Some(edge),
            last_drag_col,
        }) = &mut self.selection
        else {
            return Dirty::NO;
        };
        if edge.last_tick.elapsed() < EDGE_SCROLL_INTERVAL {
            return Dirty::NO;
        }
        edge.last_tick = Instant::now();
        beneath.scroll(sel.zone, edge.dir);
        let col = *last_drag_col;
        self.select_to_edge(col, beneath);
        Dirty::YES
    }

    /// For before the conversation is drawn in `area`. It takes the middle button only where it was.
    pub fn check_messages(&mut self, area: Rect, beneath: &impl Beneath) -> Dirty {
        let messages = self.zones.find(SelectionZone::Messages);
        match messages.is_some_and(|zone| zone.area == area) {
            true => self.check_middle(beneath),
            false => self.cancel_middle(),
        }
    }

    /// Whether the conversation has to stay where it is.
    pub fn holds_conversation(&self) -> bool {
        self.selection.is_some() || self.is_middle_scrolling()
    }

    /// Marks what is selected, and where the middle button went down. Gives the text that is to be copied,
    /// which is let go of with that. For once the [zones](Self::set_zones) are set.
    pub fn draw(&mut self, buffer: &mut Buffer, beneath: &impl Beneath) -> (Dirty, Option<String>) {
        let dirty = self.check_middle(beneath);
        let copied = self.draw_selection(buffer, beneath);
        let messages = self.zones.find(SelectionZone::Messages);
        if let Some((middle, zone)) = self.middle.as_ref().zip(messages)
            && zone.area.contains(middle.origin)
        {
            let style = Style::new().fg(theme::current().mode_build);
            let cell = &mut buffer[middle.origin];
            cell.set_symbol(MIDDLE_SCROLL_ANCHOR).set_style(style);
        }
        (dirty, copied)
    }

    fn draw_selection(&mut self, buffer: &mut Buffer, beneath: &impl Beneath) -> Option<String> {
        let state = self.selection.as_ref()?;
        let sel = *state.sel();
        let on_screen = sel.to_screen(beneath.offset(sel.zone));
        if let Some(on_screen) = &on_screen {
            selection::apply_highlight(buffer, sel.highlight_area(), on_screen);
        }
        self.selection.take_if(|state| state.is_pending_copy())?;
        if sel.zone == SelectionZone::Messages {
            return Some(beneath.selected(&sel, self.conversation_area()));
        }
        let field = beneath.field();
        let typed = field.copy_text();
        let region = match sel.zone {
            SelectionZone::Input => ContentRegion {
                area: sel.area,
                raw_text: &typed,
                line_breaks: field.line_breaks(sel.area.width),
            },
            _ => ContentRegion {
                area: sel.area,
                ..Default::default()
            },
        };
        Some(selection::extract_selected_text(
            buffer,
            &on_screen?,
            &[region],
        ))
    }

    /// Where something can be selected in this frame. The later ones win. A selection in something that
    /// went goes too.
    pub fn set_zones(&mut self, shown: &OnScreen<'_>) {
        let layout = shown.layout;
        let zones = &mut self.zones;
        *zones = ZoneRegistry::new();
        zones.push(SelectableZone {
            area: layout.messages,
            zone: SelectionZone::Messages,
        });
        if shown.field.height > 0 {
            let area = Rect {
                y: shown.field.y + 1,
                height: shown.field.height.saturating_sub(2),
                ..shown.field
            };
            let zone = SelectionZone::Input;
            zones.push(SelectableZone { area, zone });
        }
        for area in [layout.bar_top, layout.bar_bottom] {
            if area.height > 0 {
                zones.push_overlay(area);
            }
        }
        if shown.is_form {
            zones.push_overlay(layout.bottom);
        }
        for &(_, panel) in &layout.panels {
            zones.push_overlay(selection::inset_border(panel));
        }
        if layout.queue.height > 0 && !layout.is_taken {
            zones.push_overlay(layout.queue);
        }
        for split in Split::ALL {
            if let Some(area) = layout.splits.rect(split)
                && !(split == Split::Below && shown.hides_below)
            {
                zones.push_overlay(selection::inset_border(area));
            }
        }
        if shown.above.width > 0 {
            zones.push_overlay(selection::inset_border(shown.above));
        }
        // What is asked goes before a list that lies over it.
        for area in shown.menu.into_iter().chain(shown.asked) {
            zones.push_overlay(area);
        }
        for toast in shown.toasts {
            zones.push_overlay(toast.rect);
        }
        let zones = &self.zones;
        self.selection.take_if(|state| {
            let sel = state.sel();
            sel.zone == SelectionZone::Overlay && zones.find_area(sel.area).is_none()
        });
    }

    /// How soon it goes on by itself.
    pub fn pace(&self) -> Option<Duration> {
        let is_at_edge = |state: &SelectionState| state.is_edge_scrolling();
        if self.selection.as_ref().is_some_and(is_at_edge) {
            return Some(EDGE_SCROLL_INTERVAL);
        }
        self.is_middle_scrolling().then_some(MIDDLE_SCROLL_INTERVAL)
    }

    /// The conversation without its scrollbar.
    pub fn conversation_area(&self) -> Rect {
        let zone = self.zones.find(SelectionZone::Messages);
        zone.map_or_else(Rect::default, |zone| Rect {
            width: zone.area.width.saturating_sub(1),
            ..zone.area
        })
    }

    // The bars

    pub fn begin_frame(&mut self) {
        self.hits.clear();
        self.bar_items.clear();
    }

    /// Takes what a part of the screen drew. The window with the keys keeps clicks from what is below it.
    pub fn absorb(&mut self, hits: Vec<HitTarget>, window: Option<u32>) {
        for hit in hits {
            match hit.target {
                ClickTarget::Surface(surface) => {
                    let is_modal = window.is_some_and(|id| surface == Surface::Float(id));
                    self.hits.surface(surface, hit.rect, is_modal);
                }
                target => self.hits.push(hit.rect, target),
            }
        }
    }

    /// Toasts lie over everything, lists and menus too, so what they take goes last and wins.
    pub fn draw_toasts(&mut self, frame: &mut Frame, stack: &[PlacedToast<'_>]) {
        toasts::render(frame, stack);
        for toast in stack {
            let id = toast.entry.id;
            self.hits.surface(Surface::Toasts, toast.rect, false);
            self.hits.push(toast.rect, ClickTarget::Toast(id));
            if let Some(close) = toast.close_rect() {
                self.hits.push(close, ClickTarget::ToastClose(id));
            }
        }
    }

    /// Draws both bars for whoever looks at them.
    pub fn draw_bars(
        &mut self,
        buffer: &mut Buffer,
        [top, bottom]: [Rect; 2],
        snapshot: &Arc<BarSnapshot>,
        viewer: &bar::Viewer<'_>,
    ) {
        let clock = bar::Clock::now();
        for (row, area) in [(BarRow::Top, top), (BarRow::Bottom, bottom)] {
            if area.height == 0 {
                continue;
            }
            let items = bar::visible(&snapshot.items, viewer);
            let placed = bar::layout_bar(items, row, top.height > 0, area.width, &clock);
            bar::render(buffer, area, &placed, &clock, self.hover);
            for item in &placed {
                self.bar_items.push(item.drawn(area));
                item.hits(area, &clock, |rect, target| self.hits.push(rect, target));
            }
        }
        self.bar_drawn = Some(Arc::clone(snapshot));
    }

    /// The bar items in the last frame, each with its data as it was drawn, which a newer snapshot may have
    /// replaced since.
    pub(crate) fn drawn_bar_items(&self) -> impl Iterator<Item = (&bar::Drawn, &BarEntry)> {
        let drawn = self.bar_drawn.as_deref();
        let entries = drawn.map_or(&[][..], |snapshot| &snapshot.items[..]);
        self.bar_items.iter().filter_map(move |drawn| {
            let entry = entries.iter().find(|entry| entry.handle == drawn.handle)?;
            Some((drawn, entry.as_ref()))
        })
    }

    /// Keeps the `over_tasks` bar items live beside the popup of the task list.
    pub fn raise_bar_items(&mut self, popup: Rect) {
        let raised = self
            .drawn_bar_items()
            .filter(|(drawn, entry)| entry.item.over_tasks && !drawn.rect.intersects(popup));
        let raised: Vec<_> = raised
            .map(|(drawn, _)| (drawn.handle, drawn.rect))
            .collect();
        for (handle, rect) in raised {
            self.hits.raise_bar_item(handle, rect);
        }
    }

    /// The id of the bar item span that `target` stands for in the last frame.
    pub fn bar_span_id(&self, target: ClickTarget) -> Option<&str> {
        let ClickTarget::BarSpan { handle, span } = target else {
            return None;
        };
        let mut items = self.drawn_bar_items();
        let (_, entry) = items.find(|(drawn, _)| drawn.handle == handle)?;
        entry.item.span(span)?.id.as_deref()
    }

    /// Where a bar item is in the last frame, clickable or not.
    pub fn bar_item_rect(&self, handle: u32) -> Option<Rect> {
        let item = self.bar_items.iter().find(|drawn| drawn.handle == handle);
        item.map(|drawn| drawn.rect)
    }
}
