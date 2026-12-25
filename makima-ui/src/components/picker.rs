//! What every picker does for the app, which finds one by its
//! [`PickerId`](crate::click::PickerId).

use ratatui::Frame;
use ratatui::layout::{Position, Rect};

use crate::click::HitTarget;
use crate::components::Overlay;

/// The scrolling, clickable list inside a picker. A closed list has no hits
/// and no content, and takes no input.
pub(crate) trait PickerList {
    fn hits(&self) -> Vec<HitTarget>;
    fn select(&mut self, index: usize) -> bool;
    fn click_input(&mut self, pos: Position) -> bool;
    fn scroll(&mut self, delta: i32);
    fn content_len(&self) -> Option<u32>;
    fn scroll_line(&self) -> u32;
    fn scroll_to_line(&mut self, line: u32);
}

pub(crate) trait Picker: Overlay {
    /// `None` while the picker shows no list.
    fn list(&self) -> Option<&dyn PickerList>;
    fn list_mut(&mut self) -> Option<&mut dyn PickerList>;
    fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect;
    /// Whether the picker took the text. An open one always does, or the text
    /// would land in the input box behind it.
    fn handle_paste(&mut self, text: &str) -> bool;

    fn hits(&self) -> Vec<HitTarget> {
        self.list().map(|list| list.hits()).unwrap_or_default()
    }

    fn select(&mut self, index: usize) -> bool {
        self.list_mut().is_some_and(|list| list.select(index))
    }

    fn click_input(&mut self, pos: Position) -> bool {
        self.list_mut().is_some_and(|list| list.click_input(pos))
    }

    fn scroll(&mut self, delta: i32) {
        if let Some(list) = self.list_mut() {
            list.scroll(delta);
        }
    }

    fn content_len(&self) -> Option<u32> {
        self.list().and_then(|list| list.content_len())
    }

    fn scroll_line(&self) -> Option<u32> {
        self.list().map(|list| list.scroll_line())
    }

    fn scroll_to_line(&mut self, line: u32) {
        if let Some(list) = self.list_mut() {
            list.scroll_to_line(line);
        }
    }
}
