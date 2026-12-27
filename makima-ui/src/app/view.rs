use std::sync::Arc;

use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner, Surface};
use crate::components::bar::{self, BarRows};
use crate::components::input::Placeholder;
use crate::components::keybindings::key;
use crate::components::queue_panel;
use crate::components::session_layout::{Bottom, SessionLayout, Wanted};
use crate::components::toasts::{self, PlacedToast};
use crate::selection::{self, SelectableZone, SelectionZone, ZoneRegistry};
use crate::theme;
use makima_lua::{BarEntry, BarRow, Split};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Widget};

use super::{App, Mode, mouse::MIDDLE_SCROLL_ANCHOR};

#[cfg(test)]
mod test_support;

pub(super) const QUESTION_WAITS: &str = "A question is waiting: close the window to answer it";

impl App {
    pub fn view(&mut self, frame: &mut Frame) {
        self.hits.clear();
        self.bar_items.clear();
        self.float_mgr.begin_frame();
        self.sync_focused_queue();
        let layout = self.layout(frame.area());
        let render_chat = self.resolve_render_chat();

        self.render_background(frame);
        self.render_messages(frame, &layout, render_chat);
        self.render_bottom_panel(frame, &layout);
        self.render_splits(frame, &layout);
        self.render_bars(frame, &layout, render_chat);
        let mut modal_rects = self.render_picker_overlays(frame);
        if self.menu.is_open() && !self.has_modal_overlay() && !self.permission_active() {
            let hits = self.menu.view(frame, frame.area(), self.hover);
            if let Some(rect) = self.menu.area() {
                self.hits.surface(Surface::Menu, rect, false);
            }
            self.absorb_hits(hits);
        }
        self.render_defer_hint(frame, layout.hint);
        self.render_top_modals(frame, &mut modal_rects);
        if self.permission_active() {
            modal_rects.push(layout.bottom);
        } else if self.question_active()
            && let Some(rect) = layout.splits.rect(Split::Below)
        {
            modal_rects.push(selection::inset_border(rect));
        }
        let overlay_rect = modal_rects
            .iter()
            .copied()
            .reduce(|a, b| {
                let x = a.x.min(b.x);
                let y = a.y.min(b.y);
                let right = a.right().max(b.right());
                let bottom = a.bottom().max(b.bottom());
                Rect::new(x, y, right.saturating_sub(x), bottom.saturating_sub(y))
            })
            .unwrap_or_default();
        let menu_rect = self
            .menu
            .area()
            .filter(|_| !self.has_modal_overlay() && !self.permission_active());
        let shared: Vec<_> = self.shared_toasts.entries().cloned().collect();
        let toast_snapshot = self.toasts.shared();
        let own = toast_snapshot.as_deref().into_iter();
        let own = own.flat_map(|snapshot| toasts::visible(snapshot, &self.session_key));
        let stack = toasts::layout(shared.iter().chain(own), layout.content);
        self.register_zones(&layout, overlay_rect, menu_rect, &stack);
        let dirty = self.validate_middle_scroll();
        self.pending_dirty |= dirty;
        self.apply_selection(frame, render_chat);
        if let Some(state) = &self.middle_scroll
            && layout.messages.contains(state.origin)
        {
            frame.buffer_mut()[state.origin]
                .set_symbol(MIDDLE_SCROLL_ANCHOR)
                .set_style(Style::new().fg(theme::current().mode_build));
        }
        self.render_active_input(frame, &layout);
        self.render_toasts(frame, &stack);
        let dirty = self.validate_scroll_drag() | self.refresh_hover();
        self.pending_dirty |= dirty;
    }

    /// Toasts sit over everything, modals and menus included, so their hits
    /// go last and win.
    fn render_toasts(&mut self, frame: &mut Frame, stack: &[PlacedToast]) {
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

    fn layout(&self, area: Rect) -> SessionLayout {
        // A manually deferred (Alt+M) input demand pins an undefer hint on the row above the bottom
        // bar, and a question that waits for a popup says so there.
        let hint_rows = u16::from(self.held_input_pending() || self.question_waits());
        let bars = self.bar.get().map_or_else(BarRows::default, |snapshot| {
            bar::rows(&snapshot.items, area.height.saturating_sub(hint_rows))
        });
        let question = self.question.as_ref().filter(|_| self.form_active());
        let permission_rows = |width| {
            let asker = self.permission_asker();
            self.permission_prompt.height(width, asker.as_ref())
        };
        let question_rows = |width| question.map_or(0, |it| it.form.height(width, area.height));
        let plan_rows = |width| self.plan_form.height(width, &self.focused_model());
        let input_rows = |width| self.input_box.height(width);
        let bottom = if self.permission_active() {
            Bottom::Permission(&permission_rows)
        } else if question.is_some() {
            Bottom::Question(&question_rows)
        } else if self.plan_form_active() {
            Bottom::Form(&plan_rows)
        } else {
            Bottom::Field {
                queued: self.queue.len(),
                rows: &input_rows,
            }
        };
        let wanted = Wanted {
            bars,
            hint_rows,
            note_rows: &|_| 0,
            bottom,
            hides_below: self.below_input_hidden(),
        };
        SessionLayout::of(area, &wanted, &self.float_mgr)
    }

    /// Who the bars are drawn for: the focused session and the chat on screen.
    pub(super) fn bar_viewer(&self, render_chat: usize) -> bar::Viewer<'_> {
        bar::Viewer {
            session: &self.session_key,
            agent: self.chats[render_chat].agent_id,
            suppress_provider: self.bar.get().is_some_and(|bar| bar.provider_stale),
        }
    }

    fn render_bars(&mut self, frame: &mut Frame, layout: &SessionLayout, render_chat: usize) {
        let Some(snapshot) = self.bar.shared() else {
            return;
        };
        let clock = bar::Clock::now();
        let top_row = layout.bar_top.height > 0;
        let viewer = self.bar_viewer(render_chat);
        let bars = [
            (BarRow::Top, layout.bar_top),
            (BarRow::Bottom, layout.bar_bottom),
        ]
        .map(|(row, area)| {
            let placed = if area.height == 0 {
                Vec::new()
            } else {
                let items = bar::visible(&snapshot.items, &viewer);
                bar::layout_bar(items, row, top_row, area.width, &clock)
            };
            (area, placed)
        });
        for (area, placed) in &bars {
            bar::render(frame.buffer_mut(), *area, placed, &clock, self.hover);
            for item in placed {
                self.bar_items.push(item.drawn(*area));
                item.hits(*area, &clock, |rect, target| self.hits.push(rect, target));
            }
        }
        self.bar_drawn = Some(Arc::clone(&snapshot));
    }

    /// The bar items in the last frame, each with its data as it was drawn,
    /// which a newer snapshot may have replaced since.
    pub(crate) fn drawn_bar_items(&self) -> impl Iterator<Item = (&bar::Drawn, &BarEntry)> {
        let entries = self
            .bar_drawn
            .as_deref()
            .map_or(&[][..], |snapshot| &snapshot.items[..]);
        self.bar_items.iter().filter_map(move |drawn| {
            let entry = entries.iter().find(|entry| entry.handle == drawn.handle)?;
            Some((drawn, entry.as_ref()))
        })
    }

    /// Keeps the `over_tasks` bar items live beside the task switcher's
    /// {popup}.
    fn raise_bar_items(&mut self, popup: Rect) {
        let raised: Vec<(u32, Rect)> = self
            .drawn_bar_items()
            .filter(|(drawn, entry)| entry.item.over_tasks && !drawn.rect.intersects(popup))
            .map(|(drawn, _)| (drawn.handle, drawn.rect))
            .collect();
        for (handle, rect) in raised {
            self.hits.raise_bar_item(handle, rect);
        }
    }

    /// The id of the bar item span {target} stands for in the last frame.
    pub(super) fn bar_span_id(&self, target: ClickTarget) -> Option<&str> {
        let ClickTarget::BarSpan { handle, span } = target else {
            return None;
        };
        let (_, entry) = self
            .drawn_bar_items()
            .find(|(drawn, _)| drawn.handle == handle)?;
        entry.item.span(span)?.id.as_deref()
    }

    /// Where the bar item with {handle} sits in the last frame, clickable or
    /// not.
    pub(super) fn bar_item_rect(&self, handle: u32) -> Option<Rect> {
        self.bar_items
            .iter()
            .find(|drawn| drawn.handle == handle)
            .map(|drawn| drawn.rect)
    }

    pub(crate) fn resolve_render_chat(&self) -> usize {
        self.task_picker
            .selected_item()
            .map_or(self.active_chat, |entry| entry.of.chat_index)
    }

    fn render_background(&self, frame: &mut Frame) {
        let bg =
            Block::default().style(ratatui::style::Style::new().bg(theme::current().background));
        bg.render(frame.area(), frame.buffer_mut());
    }

    fn render_messages(&mut self, frame: &mut Frame, layout: &SessionLayout, render_chat: usize) {
        let accent = self.effective_mode_color();
        self.chats[render_chat].set_accent(accent);
        let dirty = self.validate_middle_scroll();
        self.pending_dirty |= dirty;
        if self.middle_scroll.is_some()
            && self
                .zones
                .find(SelectionZone::Messages)
                .is_none_or(|zone| zone.area != layout.messages)
        {
            let dirty = self.cancel_middle_scroll();
            self.pending_dirty |= dirty;
        }
        let images_visible = !self.any_overlay_open();
        self.chats[render_chat].view(
            frame,
            layout.messages,
            self.selection_state.is_some() || self.middle_scroll.is_some(),
            images_visible,
        );
        if let Some(hit) = self.chats[render_chat].scrollbar_hit() {
            self.hits
                .push(hit.area, ClickTarget::Scrollbar(ScrollOwner::Messages));
        }
    }

    fn render_bottom_panel(&mut self, frame: &mut Frame, layout: &SessionLayout) {
        if self.permission_active() {
            // The active permission form is painted by the topmost pass
            // (`render_active_input`) so it lands above pickers/modals.
        } else if self.plan_form_active() {
            let model = self.focused_model();
            self.hits.surface(Surface::Plan, layout.bottom, false);
            let hits = self.plan_form.view(frame, layout.bottom, &model);
            self.absorb_hits(hits);
        } else if layout.bottom.height > 0 {
            let queue_entries = self.queue.panel_entries();
            self.hits.surface(Surface::Queue, layout.queue, false);
            let hits = queue_panel::view(frame, layout.queue, &queue_entries, self.queue.focus());
            self.absorb_hits(hits);
            for &(idx, rect) in &layout.panels {
                self.float_mgr.view_panel(frame, idx, rect);
                let hits = self.float_mgr.take_hits();
                self.absorb_hits(hits);
            }
            let streaming = self.focused_streaming();
            let placeholder = if streaming {
                Placeholder::Queue
            } else if self.chats[self.active_chat].message_count() == 0 {
                Placeholder::Suggestion
            } else {
                Placeholder::Blank
            };
            let panel_hint = (self.focused_mode() == Mode::Plan)
                .then(|| self.plan_form.hint_line())
                .flatten()
                .or_else(|| self.lua_hint_line());
            let cwd = self.focused_cwd().to_string_lossy().into_owned();
            let focused = !self.any_overlay_open();
            let buffer = &self.input_box.buffer;
            let ghost = (focused
                && buffer.line_count() == 1
                && buffer.cursor_byte_offset() == buffer.line(0).len())
            .then(|| self.command_palette.argument_ghost(buffer.line(0)))
            .flatten();
            self.input_box.view(
                frame,
                layout.input,
                placeholder,
                self.separator_style(),
                focused,
                panel_hint,
                &cwd,
                ghost.as_deref(),
            );
            if let Some(hit) = self.input_box.scrollbar_hit() {
                self.hits
                    .push(hit.area, ClickTarget::Scrollbar(ScrollOwner::Input));
            }
            if !self.command_palette.is_active() && !self.any_overlay_open() {
                self.file_completion.view(frame, layout.input);
                let hits = self.file_completion.hits();
                self.absorb_hits(hits);
            }
            if !self.any_overlay_open() {
                let popup = self.command_palette.view(
                    frame,
                    layout.input,
                    self.ui_config.autocomplete_height,
                );
                if let Some(rect) = popup {
                    self.hits.surface(Surface::Completion, rect, false);
                }
                let hits = self.command_palette.hits();
                self.absorb_hits(hits);
            }
        }
    }

    fn render_splits(&mut self, frame: &mut Frame, layout: &SessionLayout) {
        for dir in Split::ALL {
            // The active question split is painted topmost by `render_active_input`;
            // a queued one is hidden. Either way, skip it here.
            if dir == Split::Below && (self.form_active() || self.float_mgr.below_is_input()) {
                continue;
            }
            if let Some(rect) = layout.splits.rect(dir) {
                self.float_mgr.view_split(frame, dir, rect);
                let hits = self.float_mgr.take_hits();
                self.absorb_hits(hits);
            }
        }
    }

    /// Topmost pass: paints the single active input surface last so it wins
    /// every overlap with pickers/modals.
    fn render_active_input(&mut self, frame: &mut Frame, layout: &SessionLayout) {
        if self.permission_active() {
            // Clear then re-fill the theme background so the prompt occludes any
            // picker/modal drawn beneath it in this rect (the form has no fill).
            frame.render_widget(Clear, layout.bottom);
            frame.render_widget(
                Block::default().style(Style::new().bg(theme::current().background)),
                layout.bottom,
            );
            self.hits.surface(Surface::Permission, layout.bottom, false);
            let asker = self.permission_asker();
            let hits = self
                .permission_prompt
                .view(frame, layout.bottom, asker.as_ref());
            self.absorb_hits(hits);
        } else if self.question_active()
            && let Some(rect) = layout.splits.rect(Split::Below)
        {
            let Some(question) = &mut self.question else {
                self.float_mgr.view_split(frame, Split::Below, rect);
                let hits = self.float_mgr.take_hits();
                return self.absorb_hits(hits);
            };
            let hits = question.form.view(frame, rect);
            let scrollbar = question.form.scrollbar();
            self.hits.surface(Surface::Question, rect, false);
            self.hits.push(rect, ClickTarget::Question);
            self.absorb_hits(hits);
            if let Some(rect) = scrollbar {
                self.hits
                    .push(rect, ClickTarget::Scrollbar(ScrollOwner::Question));
            }
        }
    }

    fn render_picker_overlays(&mut self, frame: &mut Frame) -> Vec<Rect> {
        let mut rects = Vec::new();
        let full = frame.area();

        for id in PickerId::DRAW_ORDER {
            let picker = self.picker_mut(id);
            if !picker.is_open() {
                continue;
            }
            let rect = picker.view(frame, full);
            let hits = picker.hits();
            self.hits.surface(Surface::Picker(id), rect, true);
            rects.push(rect);
            self.absorb_hits(hits);
            if id == PickerId::Task {
                self.raise_bar_items(rect);
            }
        }

        rects
    }

    fn absorb_hits(&mut self, hits: Vec<HitTarget>) {
        for hit in hits {
            if let ClickTarget::Surface(surface) = hit.target {
                let modal = matches!(surface, Surface::Float(id) if self.float_mgr.is_focused_window(id) && !self.question_active());
                self.hits.surface(surface, hit.rect, modal);
            } else {
                self.hits.push(hit.rect, hit.target);
            }
        }
    }

    fn render_top_modals(&mut self, frame: &mut Frame, rects: &mut Vec<Rect>) {
        let full = frame.area();
        let r = self.help_modal.view(frame, full);
        if r.width > 0 {
            self.hits.surface(Surface::Help, r, true);
            if let Some(hit) = self.help_modal.scrollbar_hit() {
                self.hits
                    .push(hit.area, ClickTarget::Scrollbar(ScrollOwner::Help));
            }
            rects.push(r);
        }
        self.float_mgr.view(frame, full);
        if let Some(rect) = self.float_mgr.focused_rect() {
            rects.push(rect);
        }
        let hits = self.float_mgr.take_hits();
        self.absorb_hits(hits);
    }

    /// Left-aligned affordance pinned on the row above the bottom bar while
    /// a prompt waits: how to bring back one deferred with Alt+M without
    /// submitting, or that a question shows once the popup closes.
    fn render_defer_hint(&mut self, frame: &mut Frame, area: Rect) {
        if area.height == 0 {
            return;
        }
        let t = theme::current();
        if !self.held_input_pending() {
            frame.render_widget(Line::styled(QUESTION_WAITS, t.tool_dim), area);
            return;
        }
        let line = Line::from(vec![
            Span::styled("(", t.tool_dim),
            Span::styled(key::DEFER_INPUT.label, t.keybind_key),
            Span::styled(" Undefer pending model input)", t.tool_dim),
        ]);
        let width = (line.width() as u16).min(area.width);
        self.hits.push(
            Rect::new(area.x, area.y, width, area.height),
            ClickTarget::DeferInput,
        );
        frame.render_widget(Paragraph::new(line), area);
    }

    fn register_zones(
        &mut self,
        layout: &SessionLayout,
        overlay_rect: Rect,
        menu_rect: Option<Rect>,
        toasts: &[PlacedToast],
    ) {
        // Push order = z-order. zone_at() walks in reverse, so later entries win.
        self.zones = ZoneRegistry::new();

        self.zones.push(SelectableZone {
            area: layout.messages,
            zone: SelectionZone::Messages,
        });

        if layout.input.height > 0 && !layout.is_taken {
            let input_inner = Rect::new(
                layout.input.x,
                layout.input.y + 1,
                layout.input.width,
                layout.input.height.saturating_sub(2),
            );
            self.zones.push(SelectableZone {
                area: input_inner,
                zone: SelectionZone::Input,
            });
        }

        for area in [layout.bar_top, layout.bar_bottom] {
            if area.height > 0 {
                self.zones.push_overlay(area);
            }
        }

        if self.plan_form_active() {
            self.zones.push_overlay(layout.bottom);
        }

        for &(_, rect) in &layout.panels {
            self.zones.push_overlay(selection::inset_border(rect));
        }

        if layout.queue.height > 0 && !layout.is_taken {
            self.zones.push_overlay(layout.queue);
        }

        for dir in Split::ALL {
            // The active question split is pushed topmost below; a queued one
            // pushes nothing.
            if dir == Split::Below && (self.form_active() || self.float_mgr.below_is_input()) {
                continue;
            }
            if let Some(rect) = layout.splits.rect(dir) {
                self.zones.push_overlay(selection::inset_border(rect));
            }
        }

        if overlay_rect.width > 0 {
            self.zones
                .push_overlay(selection::inset_border(overlay_rect));
        }

        if let Some(rect) = menu_rect {
            self.zones.push_overlay(rect);
        }

        // The active input surface is the single topmost zone so it wins clicks
        // over any picker/modal that overlaps it.
        if self.permission_active() {
            self.zones.push_overlay(layout.bottom);
        } else if self.question_active()
            && let Some(rect) = layout.splits.rect(Split::Below)
        {
            self.zones.push_overlay(selection::inset_border(rect));
        }

        for toast in toasts {
            self.zones.push_overlay(toast.rect);
        }

        // Overlay zone was removed (e.g. dialog closed), drop the dangling selection
        if let Some(ref state) = self.selection_state
            && state.sel().zone == SelectionZone::Overlay
            && self.zones.find_area(state.sel().area).is_none()
        {
            self.selection_state = None;
        }
    }

    fn apply_selection(&mut self, frame: &mut Frame, render_chat: usize) {
        let Some(ref state) = self.selection_state else {
            return;
        };

        let sel = state.sel();
        let scroll = self.scroll_offset(sel.zone);
        if let Some(screen_sel) = sel.to_screen(scroll) {
            selection::apply_highlight(frame.buffer_mut(), sel.highlight_area(), &screen_sel);
        }
        if state.is_pending_copy() {
            let sel = *sel;
            self.copy_selection(frame.buffer_mut(), &sel, render_chat);
        }
    }

    fn lua_hint_line(&self) -> Option<Line<'static>> {
        let snap = self.hints.get()?;
        if snap.entries.is_empty() {
            return None;
        }
        let mut spans = Vec::new();
        for (_, pairs) in &snap.entries {
            for (text, style_name) in pairs {
                let style = theme::style_by_name(style_name);
                spans.push(Span::styled(text.clone(), style));
            }
        }
        Some(Line::from(spans))
    }
}
