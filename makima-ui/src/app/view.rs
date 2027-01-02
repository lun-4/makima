use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner, Surface};
use crate::components::bar::{self, BarRows};
use crate::components::front::{Front, PAUSE_TO_ANSWER};
use crate::components::input::Placeholder;
use crate::components::keybindings;
use crate::components::pointer::OnScreen;
use crate::components::queue_panel;
use crate::components::session_layout::{Bottom, SessionLayout, Wanted};
use crate::components::session_screen::{AskOnScreen, SessionScreen};
use crate::components::toasts;
use crate::image;
use crate::selection;
use crate::theme;
use makima_lua::{BuiltinAction, Split};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Widget};

use super::{App, AtField, Mode};

#[cfg(test)]
mod test_support;

const PUT_OFF: &str = " Undefer pending model input)";
pub(super) const QUESTION_WAITS: &str = "A question is waiting: close the window to answer it";

impl App {
    pub fn view(&mut self, frame: &mut Frame) {
        keybindings::follow(self.keymap_reader.load_full());
        self.screen.begin_frame();
        self.sync_focused_queue();
        // The strip of the images takes its rows in the layout.
        let loading = self.image_paste_rx.iter();
        let loading = loading.filter_map(|paste| paste.url.as_deref().map(image::url_name));
        self.input_box.set_loading(loading.collect());
        let layout = self.layout(frame.area());
        let render_chat = self.resolve_render_chat();

        self.render_background(frame);
        self.render_messages(frame, &layout, render_chat);
        self.render_bottom_panel(frame, &layout);
        self.render_splits(frame, &layout);
        self.render_bars(frame, &layout, render_chat);
        self.render_defer_hint(frame, layout.hint);
        let mut modal_rects = Vec::new();
        modal_rects.extend(self.render_question(frame, &layout));
        let is_window = self.front() == Front::Window;
        let window = self.screen.draw_windows(frame, frame.area(), is_window);
        modal_rects.extend(window);
        modal_rects.extend(self.render_permission(frame, &layout));
        self.render_pickers(frame, &mut modal_rects);
        self.render_help(frame, &mut modal_rects);
        let viewer = self.image_viewer.view(frame, frame.area());
        if !viewer.is_empty() {
            self.screen
                .pointer
                .hits
                .surface(Surface::Image, viewer, true);
            modal_rects.push(viewer);
        }
        self.screen.draw_menu(frame, frame.area());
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
        let menu_rect = self.screen.menu.area();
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
        self.screen.pointer.set_zones(&OnScreen {
            layout: &layout,
            field: match layout.is_taken {
                true => Rect::default(),
                false => below_images(
                    layout.input,
                    self.input_box
                        .strip_rows(layout.input.width, layout.input.height),
                ),
            },
            is_form: self.plan_form_active(),
            hides_below: self.form_active() || self.screen.floats.below_is_input(),
            above: overlay_rect,
            menu: menu_rect,
            asked,
            toasts: &stack,
        });
        let buffer = frame.buffer_mut();
        let (dirty, copied) = self.point(|pointer, app| pointer.draw(buffer, app));
        self.pending_dirty |= dirty;
        if let Some(text) = copied {
            self.copy(&text);
        }
        self.screen.pointer.draw_toasts(frame, &stack);
        let dirty = self.point(|pointer, app| pointer.check_drag(app) | pointer.refresh_hover());
        self.pending_dirty |= dirty;
    }

    fn layout(&self, area: Rect) -> SessionLayout {
        let hint_rows = u16::from(self.waiting_hint().is_some());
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
        SessionLayout::of(area, &wanted, &self.screen.floats)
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
        let area = layout.messages;
        let dirty = self.point(|pointer, app| pointer.check_messages(area, app));
        self.pending_dirty |= dirty;
        let images_visible = !self.any_overlay_open();
        self.chats[render_chat].view(
            frame,
            layout.messages,
            self.screen.pointer.holds_conversation(),
            images_visible,
        );
        let hit = self.chats[render_chat].scrollbar_hit();
        self.screen.push_scrollbar(hit, ScrollOwner::Messages);
    }

    fn render_bottom_panel(&mut self, frame: &mut Frame, layout: &SessionLayout) {
        if self.permission_active() {
            // The active permission form is painted by the topmost pass
            // (`render_permission`) so it lands above the windows of plugins.
        } else if self.plan_form_active() {
            let model = self.focused_model();
            self.screen
                .pointer
                .hits
                .surface(Surface::Plan, layout.bottom, false);
            let hits = self.plan_form.view(frame, layout.bottom, &model);
            self.absorb_hits(hits);
            self.render_soon(frame, layout.bottom);
        } else if layout.bottom.height > 0 {
            let queue_entries = self.queue.panel_entries();
            self.screen
                .pointer
                .hits
                .surface(Surface::Queue, layout.queue, false);
            let hits = queue_panel::view(frame, layout.queue, &queue_entries, self.queue.focus());
            self.absorb_hits(hits);
            let is_window = self.front() == Front::Window;
            self.screen.draw_panels(frame, layout, is_window);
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
            let hit = self.input_box.scrollbar_hit();
            self.screen.push_scrollbar(hit, ScrollOwner::Input);
            let hits = self.input_box.image_hits();
            self.absorb_hits(hits);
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
                    self.screen
                        .pointer
                        .hits
                        .surface(Surface::Completion, rect, false);
                }
                let hits = self.command_palette.hits();
                self.absorb_hits(hits);
            }
        }
    }

    fn render_splits(&mut self, frame: &mut Frame, layout: &SessionLayout) {
        // `render_question` draws the split of the question of now, and one that waits is hidden.
        let hides_below = self.form_active() || self.screen.floats.below_is_input();
        let is_window = self.front() == Front::Window;
        self.screen
            .draw_splits(frame, layout, hides_below, is_window);
    }

    /// Below the windows that stand free, which have the keys before it. Gives its place.
    fn render_question(&mut self, frame: &mut Frame, layout: &SessionLayout) -> Option<Rect> {
        let rect = layout.splits.rect(Split::Below)?;
        if !self.question_active() {
            return None;
        }
        if let Some(question) = &mut self.question {
            let ask = AskOnScreen::Question(&mut question.form);
            self.screen.draw_ask(frame, rect, ask);
            let caret_row = question.form.caret_row();
            self.render_soon(frame, rect);
            if let Some(row) = caret_row.filter(|_| self.completing == AtField::Question) {
                self.file_completion.view(frame, row);
                let hits = self.file_completion.hits();
                self.absorb_hits(hits);
            }
        } else {
            self.screen.floats.view_split(frame, Split::Below, rect);
            let hits = self.screen.floats.take_hits();
            self.absorb_hits(hits);
        }
        Some(selection::inset_border(rect))
    }

    fn render_permission(&mut self, frame: &mut Frame, layout: &SessionLayout) -> Option<Rect> {
        if !self.permission_active() {
            return None;
        }
        let asker = self.permission_asker();
        let ask = AskOnScreen::Permission(&mut self.permission_prompt, asker.as_ref());
        self.screen.draw_ask(frame, layout.bottom, ask);
        self.render_soon(frame, layout.bottom);
        Some(layout.bottom)
    }

    fn render_soon(&self, frame: &mut Frame, area: Rect) {
        if self.answers_soon() {
            SessionScreen::draw_soon(frame, area);
        }
    }

    fn render_pickers(&mut self, frame: &mut Frame, rects: &mut Vec<Rect>) {
        let full = frame.area();

        for id in PickerId::DRAW_ORDER {
            let picker = self.picker_mut(id);
            if !picker.is_open() {
                continue;
            }
            let rect = picker.view(frame, full);
            let hits = picker.hits();
            self.screen
                .pointer
                .hits
                .surface(Surface::Picker(id), rect, true);
            rects.push(rect);
            self.absorb_hits(hits);
            if id == PickerId::Task {
                self.screen.pointer.raise_bar_items(rect);
            }
        }
    }

    fn absorb_hits(&mut self, hits: Vec<HitTarget>) {
        let is_window = self.front() == Front::Window;
        self.screen.absorb(hits, is_window);
    }

    fn render_help(&mut self, frame: &mut Frame, rects: &mut Vec<Rect>) {
        let full = frame.area();
        let r = self.help_modal.view(frame, full);
        if r.width > 0 {
            self.screen.pointer.hits.surface(Surface::Help, r, true);
            let hit = self.help_modal.scrollbar_hit();
            self.screen.push_scrollbar(hit, ScrollOwner::Help);
            rects.push(r);
        }
    }

    /// What there is to say on the row above the bottom bar about something that is asked and does not
    /// take the keys.
    fn waiting_hint(&self) -> Option<&'static str> {
        if self.is_put_off() {
            Some(PUT_OFF)
        } else if self.holds_back() {
            Some(PAUSE_TO_ANSWER)
        } else {
            self.question_waits().then_some(QUESTION_WAITS)
        }
    }

    fn render_defer_hint(&mut self, frame: &mut Frame, area: Rect) {
        let Some(hint) = self.waiting_hint().filter(|_| area.height > 0) else {
            return;
        };
        let t = theme::current();
        if !self.is_put_off() {
            frame.render_widget(Line::styled(hint, t.tool_dim), area);
            return;
        }
        let key =
            keybindings::key_of(BuiltinAction::DeferInput).filter(|_| !self.defer_key_stops_turn());
        let line = match key {
            Some(key) => Line::from(vec![
                Span::styled("(", t.tool_dim),
                Span::styled(key, t.keybind_key),
                Span::styled(hint, t.tool_dim),
            ]),
            None => Line::styled(format!("({}", hint.trim_start()), t.tool_dim),
        };
        let width = (line.width() as u16).min(area.width);
        self.screen.pointer.hits.push(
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

/// {field} without the rows of the images above its text, which are no text
/// to select or to place the cursor in.
fn below_images(field: Rect, rows: u16) -> Rect {
    Rect {
        y: field.y + rows,
        height: field.height - rows,
        ..field
    }
}
