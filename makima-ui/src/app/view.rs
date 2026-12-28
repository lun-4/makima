use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner, Surface};
use crate::components::bar::{self, BarRows};
use crate::components::input::Placeholder;
use crate::components::keybindings::key;
use crate::components::pointer::OnScreen;
use crate::components::queue_panel;
use crate::components::session_layout::{Bottom, SessionLayout, Wanted};
use crate::components::toasts;
use crate::selection::{self, SelectionZone};
use crate::theme;
use makima_lua::Split;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Widget};

use super::{App, Mode};

#[cfg(test)]
mod test_support;

pub(super) const QUESTION_WAITS: &str = "A question is waiting: close the window to answer it";

impl App {
    pub fn view(&mut self, frame: &mut Frame) {
        self.pointer.begin_frame();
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
            let hits = self.menu.view(frame, frame.area(), self.pointer.hover());
            if let Some(rect) = self.menu.area() {
                self.pointer.hits.surface(Surface::Menu, rect, false);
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
        let below = layout.splits.rect(Split::Below);
        let asked = match self.permission_active() {
            true => Some(layout.bottom),
            false => below
                .filter(|_| self.question_active())
                .map(selection::inset_border),
        };
        self.pointer.set_zones(&OnScreen {
            layout: &layout,
            field: match layout.is_taken {
                true => Rect::default(),
                false => layout.input,
            },
            is_form: self.plan_form_active(),
            hides_below: self.form_active() || self.float_mgr.below_is_input(),
            above: overlay_rect,
            menu: menu_rect,
            asked,
            toasts: &stack,
        });
        let dirty = self.point(|pointer, app| pointer.check_middle(app));
        self.pending_dirty |= dirty;
        let buffer = frame.buffer_mut();
        if let Some(sel) = self.point(|pointer, app| pointer.draw_selection(buffer, app)) {
            self.copy_selection(buffer, &sel, render_chat);
        }
        let anchor = Style::new().fg(theme::current().mode_build);
        self.pointer.draw_anchor(buffer, anchor);
        self.render_active_input(frame, &layout);
        self.pointer.draw_toasts(frame, &stack);
        let dirty = self.point(|pointer, app| pointer.check_drag(app) | pointer.refresh_hover());
        self.pending_dirty |= dirty;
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
        let areas = [layout.bar_top, layout.bar_bottom];
        self.point(|pointer, app| {
            let viewer = app.bar_viewer(render_chat);
            pointer.draw_bars(frame.buffer_mut(), areas, &snapshot, &viewer);
        });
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
        let messages = self.pointer.zones.find(SelectionZone::Messages);
        let is_moved = messages.is_none_or(|zone| zone.area != layout.messages);
        let dirty = match is_moved {
            true => self.pointer.cancel_middle(),
            false => self.point(|pointer, app| pointer.check_middle(app)),
        };
        self.pending_dirty |= dirty;
        let images_visible = !self.any_overlay_open();
        self.chats[render_chat].view(
            frame,
            layout.messages,
            self.pointer.selection.is_some() || self.pointer.is_middle_scrolling(),
            images_visible,
        );
        if let Some(hit) = self.chats[render_chat].scrollbar_hit() {
            self.pointer
                .hits
                .push(hit.area, ClickTarget::Scrollbar(ScrollOwner::Messages));
        }
    }

    fn render_bottom_panel(&mut self, frame: &mut Frame, layout: &SessionLayout) {
        if self.permission_active() {
            // The active permission form is painted by the topmost pass
            // (`render_active_input`) so it lands above pickers/modals.
        } else if self.plan_form_active() {
            let model = self.focused_model();
            self.pointer
                .hits
                .surface(Surface::Plan, layout.bottom, false);
            let hits = self.plan_form.view(frame, layout.bottom, &model);
            self.absorb_hits(hits);
        } else if layout.bottom.height > 0 {
            let queue_entries = self.queue.panel_entries();
            self.pointer
                .hits
                .surface(Surface::Queue, layout.queue, false);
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
                self.pointer
                    .hits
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
                    self.pointer.hits.surface(Surface::Completion, rect, false);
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
            self.pointer
                .hits
                .surface(Surface::Permission, layout.bottom, false);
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
            self.pointer.hits.surface(Surface::Question, rect, false);
            self.pointer.hits.push(rect, ClickTarget::Question);
            self.absorb_hits(hits);
            if let Some(rect) = scrollbar {
                self.pointer
                    .hits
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
            self.pointer.hits.surface(Surface::Picker(id), rect, true);
            rects.push(rect);
            self.absorb_hits(hits);
            if id == PickerId::Task {
                self.pointer.raise_bar_items(rect);
            }
        }

        rects
    }

    fn absorb_hits(&mut self, hits: Vec<HitTarget>) {
        let window = self.float_mgr.focused_window();
        let window = window.filter(|_| !self.question_active());
        self.pointer.absorb(hits, window);
    }

    fn render_top_modals(&mut self, frame: &mut Frame, rects: &mut Vec<Rect>) {
        let full = frame.area();
        let r = self.help_modal.view(frame, full);
        if r.width > 0 {
            self.pointer.hits.surface(Surface::Help, r, true);
            if let Some(hit) = self.help_modal.scrollbar_hit() {
                self.pointer
                    .hits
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
        self.pointer.hits.push(
            Rect::new(area.x, area.y, width, area.height),
            ClickTarget::DeferInput,
        );
        frame.render_widget(Paragraph::new(line), area);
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
