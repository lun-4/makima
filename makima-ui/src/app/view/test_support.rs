use ratatui::layout::Rect;

use crate::app::App;
use crate::components::keybindings::KeybindContext;
use crate::components::split_layout::SplitLayout;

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

    /// As if the user typed here long ago.
    pub(crate) fn forget_last_input(&mut self) {
        self.last_input = None;
    }

    pub(crate) fn active_keybind_contexts(&self) -> Vec<KeybindContext> {
        let mut contexts = vec![KeybindContext::General];
        if self.permission_active()
            || self.help_modal.is_open()
            || self.screen.floats.is_focused()
            || self.form_active()
            || self.plan_approval_pending
        {
            return contexts;
        }
        if self.model_picker.is_open() && self.plan_form_active() {
            contexts.push(KeybindContext::ModelPicker);
        } else if self.plan_form_active() {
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
