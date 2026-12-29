//! What lies on and above a conversation on the screen of a session: windows of plugins, the menu, the
//! search, what an agent asks, and the mouse on all of them. makima's tabs and the threads of ukai-tui each
//! have one, and what it does is the same in both.
//!
//! It knows neither a worker nor the core. What is for these comes back to the holder: a [`Hit`], a
//! [`MenuKey`], an answer of the form or prompt that it gave to [`SessionScreen::draw_ask`].

use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent};
use makima_client::view::MOMENT;
use makima_lua::Split;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Span;
use ratatui::widgets::{Block, Clear};

use super::front::Front;
use super::lua_float::FloatManager;
use super::menu::{Menu, MenuAction};
use super::messages::MessagesPanel;
use super::permission_prompt::{Asker, PermissionPrompt};
use super::picker::Picker;
use super::pointer::Pointer;
use super::question_form::QuestionForm;
use super::scrollbar::ScrollbarHit;
use super::search_modal::{SearchAction, SearchModal};
use super::session_layout::SessionLayout;
use crate::click::{ClickTarget, HitTarget, ScrollOwner, Surface};
use crate::theme;

pub const SOON: &str = "one moment...";

pub enum MenuKey {
    /// It was for the menu, which stays.
    Taken,
    Chosen(MenuAction),
    /// It closes the menu, and that is all.
    Closes,
    /// It closes the menu, and is for what is below too. Before that the holder lets what is asked come up
    /// anew, so that it answers nothing.
    Passes,
}

/// What an agent asks, as it is drawn.
pub enum AskOnScreen<'a> {
    Permission(&'a mut PermissionPrompt, Option<&'a Asker>),
    Question(&'a mut QuestionForm),
}

pub struct SessionScreen {
    pub floats: FloatManager,
    pub menu: Menu,
    pub search: SearchModal,
    pub pointer: Pointer,
    /// The row that the search found is marked. ukai does that, and makima only goes there.
    pub marks_found: bool,
    /// The last Enter that came too early for an answer, or when what was above the ask went. A terminal
    /// does not tell a held key from a new press.
    pub early_enter: Option<Instant>,
    /// The last Enter that something above the field took, or one right behind it. The user wrote nothing since.
    pub box_enter: Option<Instant>,
}

impl Default for SessionScreen {
    fn default() -> Self {
        Self {
            floats: FloatManager::new(),
            menu: Menu::default(),
            search: SearchModal::new(),
            pointer: Pointer::default(),
            marks_found: false,
            early_enter: None,
            box_enter: None,
        }
    }
}

impl SessionScreen {
    // Keys

    /// From now on an Enter answers only after a moment.
    pub fn pause_enter(&mut self) {
        self.early_enter = Some(Instant::now());
    }

    /// Whether this is an Enter that was hardly meant for what is asked, like the repeats of one that was
    /// held before that came up. Each begins the moment again. Only for a holder in which something that
    /// came up by itself is uncovered.
    pub fn is_enter_early(&mut self, key: KeyEvent, takes_answers: bool) -> bool {
        if key.code != KeyCode::Enter || !key.modifiers.is_empty() {
            return false;
        }
        let is_early = !takes_answers || self.early_enter.is_some_and(|at| at.elapsed() < MOMENT);
        if is_early {
            self.pause_enter();
        }
        is_early && takes_answers
    }

    /// Whether this Enter comes to the field right behind one that answered something above it. It would send
    /// what is half written there. Each begins the moment again.
    pub fn is_enter_of_a_box<L>(&mut self, key: KeyEvent, front: &Front<L>) -> bool {
        if key.code != KeyCode::Enter || !key.modifiers.is_empty() {
            self.box_enter = None;
            return false;
        }
        let is_for_field = matches!(front, Front::Field);
        let is_behind = self.box_enter.is_some_and(|at| at.elapsed() < MOMENT);
        if is_behind || !is_for_field {
            self.box_enter = Some(Instant::now());
        }
        is_for_field && is_behind
    }

    pub fn menu_key(&mut self, key: KeyEvent) -> MenuKey {
        match key.code {
            KeyCode::Up => self.menu.up(),
            KeyCode::Down => self.menu.down(),
            KeyCode::Enter => {
                return self
                    .menu
                    .take_action()
                    .map_or(MenuKey::Taken, MenuKey::Chosen);
            }
            KeyCode::Esc => return MenuKey::Closes,
            _ => return MenuKey::Passes,
        }
        MenuKey::Taken
    }

    pub fn open_search(&mut self, panel: &MessagesPanel) {
        self.search.open(panel.scroll_place());
    }

    pub fn search_key(&mut self, key: KeyEvent, panel: &mut MessagesPanel) {
        match self.search.handle_key(key) {
            SearchAction::Consumed => self.look_again(panel),
            SearchAction::Navigate => self.show_match(panel),
            SearchAction::Select(row) => {
                panel.scroll_to_row(&row);
                self.end_search(panel);
            }
            SearchAction::Close(place) => {
                if let Some(place) = place {
                    panel.return_to(place);
                }
                self.end_search(panel);
            }
        }
    }

    /// Whether the search is open and took it.
    pub fn paste_into_search(&mut self, text: &str, panel: &mut MessagesPanel) -> bool {
        let is_taken = self.search.handle_paste(text);
        if is_taken {
            self.look_again(panel);
        }
        is_taken
    }

    /// The conversation is read each time, as it may go on behind the search.
    pub fn look_again(&mut self, panel: &mut MessagesPanel) {
        self.search.update_matches(|| panel.search_texts());
        self.show_match(panel);
    }

    fn show_match(&self, panel: &mut MessagesPanel) {
        let row = self.search.current_row();
        if self.marks_found {
            panel.set_highlight_row(row.cloned());
        }
        if let Some(row) = row {
            panel.scroll_to_row(row);
        }
    }

    fn end_search(&mut self, panel: &mut MessagesPanel) {
        panel.set_highlight_row(None);
        self.search.close();
    }

    // Drawing. The holder calls these from the bottom to the top.

    pub fn begin_frame(&mut self) {
        self.pointer.begin_frame();
        self.floats.begin_frame();
    }

    pub fn push_scrollbar(&mut self, hit: Option<ScrollbarHit>, owner: ScrollOwner) {
        if let Some(hit) = hit {
            let target = ClickTarget::Scrollbar(owner);
            self.pointer.hits.push(hit.area, target);
        }
    }

    /// Takes what a part of the screen drew. `is_window` says whether the keys go to a window of a plugin,
    /// which then keeps clicks from what is below it.
    pub fn absorb(&mut self, hits: Vec<HitTarget>, is_window: bool) {
        let window = self.floats.focused_window().filter(|_| is_window);
        self.pointer.absorb(hits, window);
    }

    fn absorb_windows(&mut self, is_window: bool) {
        let hits = self.floats.take_hits();
        self.absorb(hits, is_window);
    }

    pub fn draw_panels(&mut self, frame: &mut Frame, layout: &SessionLayout, is_window: bool) {
        for &(panel, area) in &layout.panels {
            self.floats.view_panel(frame, panel, area);
        }
        self.absorb_windows(is_window);
    }

    /// `hides_below` for a question, which has the place of that split.
    pub fn draw_splits(
        &mut self,
        frame: &mut Frame,
        layout: &SessionLayout,
        hides_below: bool,
        is_window: bool,
    ) {
        for split in Split::ALL {
            if let Some(area) = layout.splits.rect(split)
                && !(split == Split::Below && hides_below)
            {
                self.floats.view_split(frame, split, area);
            }
        }
        self.absorb_windows(is_window);
    }

    /// The windows that stand free. Gives where the one with the keys is.
    pub fn draw_windows(&mut self, frame: &mut Frame, area: Rect, is_window: bool) -> Option<Rect> {
        self.floats.view(frame, area);
        self.absorb_windows(is_window);
        self.floats.focused_rect()
    }

    pub fn draw_menu(&mut self, frame: &mut Frame, area: Rect) {
        if !self.menu.is_open() {
            return;
        }
        let hits = self.menu.view(frame, area, self.pointer.hover());
        if let Some(area) = self.menu.area() {
            self.pointer.hits.surface(Surface::Menu, area, false);
        }
        self.pointer.absorb(hits, None);
    }

    /// In place of the keys that count in a moment.
    pub fn draw_soon(frame: &mut Frame, area: Rect) {
        if !area.is_empty() {
            let last = Rect::new(area.x, area.bottom() - 1, area.width, 1);
            frame.render_widget(Clear, last);
            frame.render_widget(Span::styled(SOON, theme::current().tool_dim), last);
        }
    }

    /// Covers what is there, as a window may lie below it.
    pub fn draw_ask(&mut self, frame: &mut Frame, area: Rect, ask: AskOnScreen<'_>) {
        match ask {
            AskOnScreen::Permission(prompt, asker) => {
                frame.render_widget(Clear, area);
                let background = Style::new().bg(theme::current().background);
                frame.render_widget(Block::default().style(background), area);
                let surface = Surface::Permission;
                self.pointer.hits.surface(surface, area, false);
                let hits = prompt.view(frame, area, asker);
                self.pointer.absorb(hits, None);
            }
            AskOnScreen::Question(form) => {
                let hits = form.view(frame, area);
                self.pointer.hits.surface(Surface::Question, area, false);
                self.pointer.hits.push(area, ClickTarget::Question);
                self.pointer.absorb(hits, None);
                if let Some(area) = form.scrollbar() {
                    let target = ClickTarget::Scrollbar(ScrollOwner::Question);
                    self.pointer.hits.push(area, target);
                }
            }
        }
    }
}
