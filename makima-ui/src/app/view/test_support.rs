use std::time::Duration;

use ratatui::layout::Rect;

use crate::app::App;
use crate::app::asked::Over;
use crate::components::front::Front;
use crate::components::keybindings::KeybindContext;
use crate::components::split_layout::SplitLayout;

/// Longer than the user has to stop writing.
const PAUSE: Duration = Duration::from_secs(3);

impl App {
    /// Layout geometry for tests: `(msg_area, bottom_area, bar_bottom_area,
    /// input_area, splits)`.
    pub(crate) fn layout_geometry(&self, area: Rect) -> (Rect, Rect, Rect, Rect, SplitLayout) {
        let layout = self.layout(area);
        (
            layout.messages,
            layout.bottom,
            layout.bar_bottom,
            layout.input,
            layout.splits,
        )
    }

    pub(crate) fn top_bar_rect(&self, area: Rect) -> Rect {
        self.layout(area).bar_top
    }

    /// What is asked just came up because of that.
    pub(crate) fn stop_writing(&mut self) {
        self.asks.pass(PAUSE);
        let _ = self.follow_asks();
    }

    /// The user stops writing, and reads what is asked. From here on it takes answers.
    pub(crate) fn pause(&mut self) {
        self.stop_writing();
        self.stop_writing();
        self.screen.early_enter = None;
    }

    /// The same, but whoever writes goes on with it.
    pub(crate) fn read_asks(&mut self) {
        let _ = self.follow_asks();
        if self.answers_soon() {
            self.pause();
        }
        self.screen.early_enter = None;
    }

    /// The user writes, and time stands still.
    pub(crate) fn keep_writing(&mut self) {
        self.wrote();
    }

    pub(crate) fn active_keybind_contexts(&self) -> Vec<KeybindContext> {
        let mut contexts = vec![KeybindContext::General];
        let front = self.front();
        let is_other = matches!(
            front,
            Front::Permission
                | Front::Question
                | Front::Window
                | Front::Above(Over::Help | Over::Image)
        );
        if is_other || self.plan_approval_pending {
            return contexts;
        }
        if front == Front::Plan {
            contexts.push(KeybindContext::FormInput);
        } else if self.queue.focus().is_some() {
            contexts.push(KeybindContext::QueueFocus);
        } else if self.task_picker.is_open() {
            contexts.push(KeybindContext::TaskPicker);
        } else if self.theme_picker.is_open() {
            contexts.push(KeybindContext::ThemePicker);
        } else if self.model_picker.is_open() {
            contexts.push(KeybindContext::ModelPicker);
        } else if self.command_palette.is_active() {
            contexts.push(KeybindContext::CommandPalette);
        } else if self.screen.search.is_open() {
            contexts.push(KeybindContext::Search);
        } else if self.file_picker.is_open() {
            contexts.push(KeybindContext::FilePicker);
        } else {
            if self.focused_streaming() {
                contexts.push(KeybindContext::Streaming);
            }
            contexts.push(KeybindContext::Editing);
        }
        contexts
    }
}
