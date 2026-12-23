use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner, Surface};
use crate::components::Overlay;
use crate::components::bar::{self, BarRows};
use crate::components::input::Placeholder;
use crate::components::keybindings::key;
use crate::components::queue_panel;
use crate::components::split_layout::{MIN_CHAT_ROWS, SplitLayout, SplitReq, carve};
use crate::components::toasts::{self, PlacedToast};
use crate::selection::{self, SelectableZone, SelectionZone, ZoneRegistry};
use crate::theme;
use makima_lua::{BarRow, Split};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Widget};

use super::{App, Mode, mouse::MIDDLE_SCROLL_ANCHOR};

#[cfg(test)]
mod test_support;

const SUBAGENT_INPUT_HINT: &str = "sends to this subagent \u{b7} TAB mode \u{b7} ESC cancel";
const DESPAWNED_SUBAGENT_INPUT_HINT: &str =
    "DESPAWNED \u{b7} sends to this subagent \u{b7} TAB mode \u{b7} ESC cancel";

/// Target hint shown under the input box so a user typing on a subagent chat
/// knows their Enter goes to that subagent, not the main agent.
fn subagent_input_hint(is_subagent: bool, despawned: bool) -> Option<Line<'static>> {
    is_subagent.then(|| {
        Line::from(if despawned {
            DESPAWNED_SUBAGENT_INPUT_HINT
        } else {
            SUBAGENT_INPUT_HINT
        })
    })
}

struct ViewLayout {
    /// The row for [`App::banner`], above everything.
    banner_area: Rect,
    msg_area: Rect,
    bottom_area: Rect,
    defer_hint_area: Rect,
    queue_area: Rect,
    panel_windows: Vec<(usize, Rect)>,
    input_area: Rect,
    splits: SplitLayout,
    bottom_takeover: bool,
    /// The bar widget's rows, at the very top and bottom of the frame.
    bar_top_area: Rect,
    bar_bottom_area: Rect,
    /// Everything between the top bar row and the defer hint.
    toast_area: Rect,
}

impl App {
    pub fn view(&mut self, frame: &mut Frame) {
        self.hits.clear();
        self.bar_rects.clear();
        self.float_mgr.begin_frame();
        self.sync_focused_queue();
        let form_visible = self.permission_active() || self.plan_form_active();
        let layout = self.compute_layout(frame.area(), form_visible);
        let render_chat = self.resolve_render_chat();

        self.render_background(frame);
        if let Some(banner) = &self.banner {
            frame.render_widget(banner, layout.banner_area);
        }
        self.render_messages(frame, &layout, render_chat);
        self.render_bottom_panel(frame, &layout);
        self.render_splits(frame, &layout);
        self.render_bars(frame, &layout, render_chat);
        let mut modal_rects = self.render_picker_overlays(frame, &layout);
        if self.menu.is_open() && !self.has_modal_overlay() && !self.permission_active() {
            let hits = self.menu.view(frame, frame.area(), self.hover);
            if let Some(rect) = self.menu.area() {
                self.hits.surface(Surface::Menu, rect, false);
            }
            self.absorb_hits(hits);
        }
        self.render_defer_hint(frame, layout.defer_hint_area);
        self.render_top_modals(frame, &mut modal_rects);
        if self.permission_active() {
            modal_rects.push(layout.bottom_area);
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
        let toast_snapshot = self.toasts.shared();
        let stack = toast_snapshot.as_deref().map_or_else(Vec::new, |snapshot| {
            toasts::layout(
                toasts::visible(snapshot, &self.session_key),
                layout.toast_area,
            )
        });
        self.register_zones(&layout, overlay_rect, menu_rect, &stack);
        let dirty = self.validate_middle_scroll();
        self.pending_dirty |= dirty;
        self.apply_selection(frame, render_chat);
        if let Some(state) = &self.middle_scroll
            && layout.msg_area.contains(state.origin)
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

    fn compute_layout(&self, area: Rect, form_visible: bool) -> ViewLayout {
        let permission_open = self.permission_active();
        let banner = Constraint::Length(u16::from(self.banner.is_some()));
        let [banner_area, area] = Layout::vertical([banner, Constraint::Min(1)]).areas(area);

        // Carve the full-width bar rows first so the split carving below only
        // ever deals with the content region between them. A manually
        // deferred (Alt+M) input demand pins an undefer hint on the row above
        // the bottom bar.
        let defer_hint_h = u16::from(self.held_input_pending());
        let bar_rows = self.bar.get().map_or_else(BarRows::default, |snapshot| {
            bar::rows(&snapshot.items, area.height.saturating_sub(defer_hint_h))
        });
        let [bar_top_area, content, defer_hint_area, bar_bottom_area] = Layout::vertical([
            Constraint::Length(u16::from(bar_rows.top)),
            Constraint::Min(1),
            Constraint::Length(defer_hint_h),
            Constraint::Length(u16::from(bar_rows.bottom)),
        ])
        .areas(area);

        // The active permission prompt owns the bottom area, and a deferred
        // (queued) below-input split reserves nothing, so drop `below` splits
        // for either case at the source.
        let question = self.question.as_ref().filter(|_| self.form_active());
        let mut reqs: Vec<_> = self
            .float_mgr
            .split_reqs(content)
            .into_iter()
            .filter(|r| {
                !(r.split == Split::Below
                    && (permission_open || question.is_some() || self.below_input_hidden()))
            })
            .collect();
        if let Some(question) = question {
            // The columns at the sides are carved first.
            let width = carve(content, &reqs).inner.width;
            reqs.push(SplitReq {
                split: Split::Below,
                extent: question.form.height(width, area.height),
            });
        }
        let splits = carve(content, &reqs);
        let inner = splits.inner;

        let below_active = splits.rect(Split::Below).is_some();
        let bottom_takeover = form_visible || below_active;
        let max_bottom = inner.height.saturating_sub(MIN_CHAT_ROWS);
        let bottom_height = if permission_open {
            self.permission_prompt.height(inner.width).min(max_bottom)
        } else if below_active {
            0
        } else if form_visible {
            self.plan_form
                .height(inner.width, &self.focused_model())
                .min(max_bottom)
        } else {
            let panel_h: u16 = self.float_mgr.panel_reqs().iter().map(|(_, h)| *h).sum();
            queue_panel::height(self.queue.len())
                + panel_h
                + self.input_box.height(inner.width).min(max_bottom)
        };

        // The `below` split lives outside `inner` (drawn by render_splits), so
        // the bottom panel only ever splits the chat region.
        let [msg_area, bottom_area] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(bottom_height)]).areas(inner);

        let panel_reqs = if bottom_takeover {
            Vec::new()
        } else {
            self.float_mgr.panel_reqs()
        };

        let queue_height = if bottom_takeover {
            0
        } else {
            queue_panel::height(self.queue.len())
        };

        let mut constraints = vec![Constraint::Length(queue_height)];
        for &(_, h) in &panel_reqs {
            constraints.push(Constraint::Length(h));
        }
        constraints.push(Constraint::Min(1));

        let areas = Layout::vertical(constraints).split(bottom_area);
        let queue_area = areas[0];
        let panel_windows: Vec<(usize, Rect)> = panel_reqs
            .iter()
            .enumerate()
            .map(|(i, &(idx, _))| (idx, areas[1 + i]))
            .collect();
        let input_area = areas[areas.len() - 1];

        ViewLayout {
            banner_area,
            msg_area,
            bottom_area,
            defer_hint_area,
            queue_area,
            panel_windows,
            input_area,
            splits,
            bottom_takeover,
            bar_top_area,
            bar_bottom_area,
            toast_area: content,
        }
    }

    /// Who the bars are drawn for: the focused session and the chat on screen.
    pub(super) fn bar_viewer(&self, render_chat: usize) -> bar::Viewer<'_> {
        bar::Viewer {
            session: &self.session_key,
            agent: self.chats[render_chat].agent_id,
            suppress_provider: self.bar.get().is_some_and(|bar| bar.provider_stale),
        }
    }

    fn render_bars(&mut self, frame: &mut Frame, layout: &ViewLayout, render_chat: usize) {
        let Some(snapshot) = self.bar.shared() else {
            return;
        };
        let clock = bar::Clock::now();
        let top_row = layout.bar_top_area.height > 0;
        let viewer = self.bar_viewer(render_chat);
        let bars = [
            (BarRow::Top, layout.bar_top_area),
            (BarRow::Bottom, layout.bar_bottom_area),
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
        let hovered = match self.hover {
            Some(ClickTarget::BarItem(handle)) => Some(handle),
            _ => None,
        };
        for (area, placed) in &bars {
            bar::render(frame.buffer_mut(), *area, placed, &clock, hovered);
            for item in placed {
                let rect = item.rect(*area);
                self.bar_rects.push((item.entry.handle, rect));
                if item.entry.clickable {
                    self.hits
                        .push(rect, ClickTarget::BarItem(item.entry.handle));
                }
            }
        }
    }

    /// Where the bar item with {handle} sits in the last frame, clickable or
    /// not.
    pub(super) fn bar_item_rect(&self, handle: u32) -> Option<Rect> {
        self.bar_rects
            .iter()
            .find(|(placed, _)| *placed == handle)
            .map(|(_, rect)| *rect)
    }

    pub(super) fn resolve_render_chat(&self) -> usize {
        self.task_picker
            .selected_item()
            .map_or(self.active_chat, |entry| entry.chat_index)
    }

    fn render_background(&self, frame: &mut Frame) {
        let bg =
            Block::default().style(ratatui::style::Style::new().bg(theme::current().background));
        bg.render(frame.area(), frame.buffer_mut());
    }

    fn render_messages(&mut self, frame: &mut Frame, layout: &ViewLayout, render_chat: usize) {
        let accent = self.effective_mode_color();
        self.chats[render_chat].set_accent(accent);
        let dirty = self.validate_middle_scroll();
        self.pending_dirty |= dirty;
        if self.middle_scroll.is_some()
            && self
                .zones
                .find(SelectionZone::Messages)
                .is_none_or(|zone| zone.area != layout.msg_area)
        {
            let dirty = self.cancel_middle_scroll();
            self.pending_dirty |= dirty;
        }
        let images_visible = !self.any_overlay_open();
        self.chats[render_chat].view(
            frame,
            layout.msg_area,
            self.selection_state.is_some() || self.middle_scroll.is_some(),
            images_visible,
        );
        if let Some(hit) = self.chats[render_chat].scrollbar_hit() {
            self.hits
                .push(hit.area, ClickTarget::Scrollbar(ScrollOwner::Messages));
        }
    }

    fn render_bottom_panel(&mut self, frame: &mut Frame, layout: &ViewLayout) {
        if self.permission_active() {
            // The active permission form is painted by the topmost pass
            // (`render_active_input`) so it lands above pickers/modals.
        } else if self.plan_form_active() {
            let model = self.focused_model();
            self.hits.surface(Surface::Plan, layout.bottom_area, false);
            let hits = self.plan_form.view(frame, layout.bottom_area, &model);
            self.absorb_hits(hits);
        } else if layout.bottom_area.height > 0 {
            let queue_entries = self.queue.panel_entries();
            self.hits.surface(Surface::Queue, layout.queue_area, false);
            let hits =
                queue_panel::view(frame, layout.queue_area, &queue_entries, self.queue.focus());
            self.absorb_hits(hits);
            for &(idx, rect) in &layout.panel_windows {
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
            let panel_hint =
                subagent_input_hint(!self.is_main_chat(), self.active_subagent_closed())
                    .or_else(|| {
                        (self.focused_mode() == Mode::Plan)
                            .then(|| self.plan_form.hint_line())
                            .flatten()
                    })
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
                layout.input_area,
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
                self.file_completion.view(frame, layout.input_area);
                let hits = self.file_completion.hits();
                self.absorb_hits(hits);
            }
            if !self.any_overlay_open() {
                let popup = self.command_palette.view(
                    frame,
                    layout.input_area,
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

    fn render_splits(&mut self, frame: &mut Frame, layout: &ViewLayout) {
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
    fn render_active_input(&mut self, frame: &mut Frame, layout: &ViewLayout) {
        if self.permission_active() {
            // Clear then re-fill the theme background so the prompt occludes any
            // picker/modal drawn beneath it in this rect (the form has no fill).
            frame.render_widget(Clear, layout.bottom_area);
            frame.render_widget(
                Block::default().style(Style::new().bg(theme::current().background)),
                layout.bottom_area,
            );
            self.hits
                .surface(Surface::Permission, layout.bottom_area, false);
            let hits = self.permission_prompt.view(frame, layout.bottom_area);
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

    fn render_picker_overlays(&mut self, frame: &mut Frame, layout: &ViewLayout) -> Vec<Rect> {
        let mut rects = Vec::new();
        let full = frame.area();

        if self.search_modal.is_open() {
            let rect = self.search_modal.view(frame, layout.msg_area);
            self.hits
                .surface(Surface::Picker(PickerId::Search), rect, true);
            rects.push(rect);
            let hits = self.search_modal.hits();
            self.absorb_hits(hits);
        }

        if self.rewind_picker.is_open() {
            let rect = self.rewind_picker.view(frame, full);
            self.hits
                .surface(Surface::Picker(PickerId::Rewind), rect, true);
            rects.push(rect);
            let hits = self.rewind_picker.hits();
            self.absorb_hits(hits);
        }

        if self.task_picker.is_open() {
            let rect = self.task_picker.view(frame, full);
            self.hits
                .surface(Surface::Picker(PickerId::Task), rect, true);
            rects.push(rect);
            let hits = self.task_picker.hits();
            self.absorb_hits(hits);
        }

        if self.lua_picker.is_open() {
            let rect = self.lua_picker.view(frame, full);
            self.hits
                .surface(Surface::Picker(PickerId::Lua), rect, true);
            rects.push(rect);
            let hits = self.lua_picker.hits();
            self.absorb_hits(hits);
        }

        if self.file_picker.is_open() {
            let rect = self.file_picker.view(frame, full);
            self.hits
                .surface(Surface::Picker(PickerId::File), rect, true);
            rects.push(rect);
            let hits = self.file_picker.hits();
            self.absorb_hits(hits);
        }

        macro_rules! render_if_open {
            ($overlay:expr, $id:ident) => {
                if $overlay.is_open() {
                    let rect = $overlay.view(frame, full);
                    self.hits
                        .surface(Surface::Picker(PickerId::$id), rect, true);
                    rects.push(rect);
                    let hits = $overlay.hits();
                    self.absorb_hits(hits);
                }
            };
        }

        render_if_open!(self.theme_picker, Theme);
        render_if_open!(self.model_picker, Model);
        render_if_open!(self.login_picker, Login);
        render_if_open!(self.mcp_picker, Mcp);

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
        let r = self
            .btw_modal
            .view(frame, full, self.theme_provider.generation());
        if r.width > 0 {
            self.hits.surface(Surface::Btw, r, true);
            if let Some(hit) = self.btw_modal.scrollbar_hit() {
                self.hits
                    .push(hit.area, ClickTarget::Scrollbar(ScrollOwner::Btw));
            }
            rects.push(r);
        }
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
    /// an Alt+M-deferred prompt waits: how to bring it back without
    /// submitting.
    fn render_defer_hint(&mut self, frame: &mut Frame, area: Rect) {
        if area.height == 0 {
            return;
        }
        let t = theme::current();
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
        layout: &ViewLayout,
        overlay_rect: Rect,
        menu_rect: Option<Rect>,
        toasts: &[PlacedToast],
    ) {
        // Push order = z-order. zone_at() walks in reverse, so later entries win.
        self.zones = ZoneRegistry::new();

        self.zones.push(SelectableZone {
            area: layout.msg_area,
            zone: SelectionZone::Messages,
        });

        if layout.input_area.height > 0 && !layout.bottom_takeover {
            let input_inner = Rect::new(
                layout.input_area.x,
                layout.input_area.y + 1,
                layout.input_area.width,
                layout.input_area.height.saturating_sub(2),
            );
            self.zones.push(SelectableZone {
                area: input_inner,
                zone: SelectionZone::Input,
            });
        }

        for area in [
            layout.banner_area,
            layout.bar_top_area,
            layout.bar_bottom_area,
        ] {
            if area.height > 0 {
                self.zones.push_overlay(area);
            }
        }

        if self.plan_form_active() {
            self.zones.push_overlay(layout.bottom_area);
        }

        for &(_, rect) in &layout.panel_windows {
            self.zones.push_overlay(selection::inset_border(rect));
        }

        if layout.queue_area.height > 0 && !layout.bottom_takeover {
            self.zones.push_overlay(layout.queue_area);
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
            self.zones.push_overlay(layout.bottom_area);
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

#[cfg(test)]
mod tests {
    use ratatui::text::Line;

    use super::{DESPAWNED_SUBAGENT_INPUT_HINT, SUBAGENT_INPUT_HINT, subagent_input_hint};

    #[test]
    fn subagent_input_hint_cases() {
        assert_eq!(
            subagent_input_hint(true, false),
            Some(Line::from(SUBAGENT_INPUT_HINT))
        );
        assert_eq!(
            subagent_input_hint(true, true),
            Some(Line::from(DESPAWNED_SUBAGENT_INPUT_HINT))
        );
        assert!(subagent_input_hint(false, false).is_none());
    }
}
