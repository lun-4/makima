//! What the mouse does in a tab: the rules are in [`Pointer`], and here is what lies beneath it and what a
//! click means.

use std::mem;
use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseEvent};
use makima_agent::AgentId;
use ratatui::layout::{Position, Rect};

use super::{Action, App, FLASH_NO_AGENT_CHAT, InputAction, Notice};
use crate::click::{ScrollOwner, Surface};
use crate::components::Overlay;
use crate::components::input::InputBox;
use crate::components::pointer::{Beneath, Cover, Hit, Pointer};
use crate::repaint::Dirty;
use crate::selection::{Selection, SelectionZone};

impl Beneath for App {
    fn conversation(&self) -> String {
        let index = self.resolve_render_chat();
        let id = self.chats[index].subagent_id.as_deref();
        format!("{index}:{}", id.unwrap_or_default())
    }

    fn cover(&self) -> Cover {
        Cover {
            is_modal: self.has_modal_overlay(),
            is_any: self.any_overlay_open(),
            is_by_field: self.command_palette.is_active()
                || self.file_completion.is_active()
                || self.plan_form_active(),
        }
    }

    fn length(&self, owner: ScrollOwner) -> Option<u32> {
        self.scroll_content_len(owner)
    }

    fn line(&self, owner: ScrollOwner) -> u32 {
        self.scroll_line(owner)
    }

    fn scroll_to(&mut self, owner: ScrollOwner, line: u32) {
        self.scroll_owner_to(owner, line);
    }

    fn offset(&self, zone: SelectionZone) -> u32 {
        match zone {
            SelectionZone::Messages => self.chats[self.active_chat].win_view().scroll_top,
            SelectionZone::Input => self.input_box.scroll_y(),
            SelectionZone::Overlay => 0,
        }
    }

    fn scroll(&mut self, zone: SelectionZone, rows: i32) {
        match zone {
            SelectionZone::Messages => self.chats[self.active_chat].scroll(rows),
            SelectionZone::Input => self.input_box.scroll(rows),
            SelectionZone::Overlay => {}
        }
    }

    fn field(&self) -> &InputBox {
        &self.input_box
    }

    fn selected(&self, sel: &Selection, area: Rect) -> String {
        self.chats[self.resolve_render_chat()].extract_selection_text(sel, area)
    }

    fn wheel(&mut self, surface: Surface, rows: i32) {
        self.scroll_surface(surface, rows);
    }

    fn is_wide(&self, window: u32) -> bool {
        self.screen.floats.is_wide(window)
    }

    fn wheel_sideways(&mut self, window: u32, cells: i16) -> Dirty {
        self.screen.floats.scroll_window_sideways(window, cells)
    }

    fn press_field(&mut self, area: Rect, at: Position) {
        let focused = !self.any_overlay_open();
        self.input_box.handle_click(area, at.y, at.x, focused);
        if focused {
            self.handle_input_action(InputAction::CursorMoved);
        }
    }

    fn is_menu_open(&self) -> bool {
        self.screen.menu.is_open()
    }

    fn close_menu(&mut self) {
        self.screen.menu.close();
    }
}

impl App {
    /// The pointer is not in `self` meanwhile.
    pub(super) fn point<T>(&mut self, act: impl FnOnce(&mut Pointer, &mut Self) -> T) -> T {
        let mut pointer = mem::take(&mut self.screen.pointer);
        let done = act(&mut pointer, self);
        self.screen.pointer = pointer;
        done
    }

    pub(super) fn handle_mouse(&mut self, event: MouseEvent) -> (Dirty, Vec<Action>) {
        let (dirty, hit) = self.point(|pointer, app| pointer.handle(event, app));
        match hit {
            None => (dirty, vec![]),
            Some(Hit::On(target, at)) => (dirty, self.dispatch_click(target, at)),
            Some(Hit::Beside(surface)) => (dirty, self.dismiss_surface(surface)),
            Some(Hit::Conversation(at)) => (dirty | self.click_conversation(at), vec![]),
        }
    }

    pub(crate) fn tick_middle_scroll_at(&mut self, now: Instant) -> Dirty {
        self.point(|pointer, app| pointer.tick_middle(now, app))
    }

    pub fn tick_edge_scroll(&mut self) -> Dirty {
        self.point(|pointer, app| pointer.tick_edge(app))
    }

    /// Lets go of what is not there any more.
    pub(super) fn check_pointer(&mut self) {
        let dirty = self.point(|pointer, app| pointer.check_middle(app) | pointer.check_drag(app));
        self.pending_dirty |= dirty;
    }

    fn click_conversation(&mut self, at: Position) -> Dirty {
        let area = self.screen.pointer.conversation_area();
        let chat = &mut self.chats[self.active_chat];
        let agent = match chat.result_navigation_at(at.y, area) {
            Some(_) if !chat.is_text_at(at.y, at.x, area) => return Dirty::NO,
            Some(agent) => Some(agent),
            None => chat.agent_link_at(at.y, area),
        };
        let Some(agent) = agent else {
            chat.handle_click(at.y, area);
            return Dirty::NO;
        };
        self.open_agent_chat(agent);
        Dirty::YES
    }

    /// The chat of agent {id}, the main one included.
    pub(super) fn chat_of(&self, id: AgentId) -> Option<usize> {
        self.agent_chat_index
            .get(&id)
            .copied()
            .or_else(|| (self.chats[0].agent_id == Some(id)).then_some(0))
    }

    /// Switches to {id}'s chat, which settles an open task switcher.
    pub(crate) fn open_agent_chat(&mut self, id: AgentId) {
        if let Some(index) = self.chat_of(id) {
            self.task_picker.close();
            self.task_picker_original = None;
            self.active_chat = index;
            // A plugin may go on with the input, with no `update` in between.
            self.sync_loaded_chat();
        } else {
            self.notify(Notice::warn(FLASH_NO_AGENT_CHAT));
        }
    }

    fn dismiss_surface(&mut self, surface: Surface) -> Vec<Action> {
        let key = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
        match surface {
            Surface::Picker(picker) => self.handle_picker_key(picker, key),
            Surface::Help => {
                self.help_modal.handle_key(key);
                vec![]
            }
            Surface::Float(id) => {
                self.screen.floats.dismiss(id);
                vec![]
            }
            Surface::Image => {
                self.image_viewer.close();
                vec![]
            }
            _ => vec![],
        }
    }
}
