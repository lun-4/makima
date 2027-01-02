//! A text that the user and the core both write, with what the core offers for the word at the caret.
//! The input is ahead of the core, so its text is replaced only by a new revision.

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use ukai_core_host::Written;
use ukai_core_host::view::{self, Choice};

use makima_ui::components::input::InputBox;
use makima_ui::text_buffer::TextBuffer;
use makima_ui::theme;

const INPUT_ROWS: u32 = 12;
const MAX_CHOICES: usize = 6;

/// What a key did to the choices.
pub(super) enum Picked {
    /// To this one.
    Moved(u32),
    Take(u32),
    Hidden,
}

pub(super) struct TextField {
    pub(super) input: InputBox,
    pub(super) revision: u32,
    /// What the core knows of the input: its text, and the letters before the caret.
    written: (String, u32),
    choices: Vec<Choice>,
    selected: usize,
    /// The user wants none of them.
    is_hidden: bool,
}

impl TextField {
    pub(super) fn new() -> Self {
        Self {
            input: InputBox::new(Default::default(), INPUT_ROWS, false),
            // The core counts from 1.
            revision: 0,
            written: Default::default(),
            choices: Vec::new(),
            selected: 0,
            is_hidden: false,
        }
    }

    pub(super) fn show(&mut self, field: &view::Field, choices: &[Choice]) {
        if field.revision != self.revision {
            self.revision = field.revision;
            let caret = TextBuffer::char_to_byte(&field.text, field.caret as usize);
            self.input.edit_input(&field.text, caret);
            self.written = self.now();
        }
        if choices != self.choices {
            self.selected = 0;
            self.choices = choices.to_vec();
        }
    }

    pub(super) fn text(&self) -> String {
        self.input.buffer.value()
    }

    fn now(&self) -> (String, u32) {
        let text = self.text();
        let before = &text[..self.input.buffer.cursor_byte_offset()];
        let caret = u32::try_from(before.chars().count()).unwrap_or(u32::MAX);
        (text, caret)
    }

    /// What the core has to hear, if anything was typed.
    pub(super) fn typed(&mut self) -> Option<Written> {
        let now = self.now();
        if now == self.written {
            return None;
        }
        self.is_hidden = false;
        self.written.clone_from(&now);
        let (text, caret) = now;
        let revision = self.revision;
        Some(Written {
            revision,
            text,
            caret,
        })
    }

    pub(super) fn choices(&self) -> &[Choice] {
        let shown = if self.is_hidden { 0 } else { MAX_CHOICES };
        &self.choices[..self.choices.len().min(shown)]
    }

    pub(super) fn chosen(&self) -> Option<&Choice> {
        self.choices().get(self.selected)
    }

    /// `None` for a key that is not for the choices.
    pub(super) fn pick(&mut self, key: KeyEvent) -> Option<Picked> {
        let last = self.choices().len().checked_sub(1)?;
        match key.code {
            KeyCode::Up => self.selected = self.selected.saturating_sub(1),
            KeyCode::Down => self.selected = (self.selected + 1).min(last),
            KeyCode::Tab | KeyCode::Enter => return Some(Picked::Take(self.selected as u32)),
            KeyCode::Esc => {
                self.is_hidden = true;
                return Some(Picked::Hidden);
            }
            _ => return None,
        }
        Some(Picked::Moved(self.selected as u32))
    }

    pub(super) fn draw_choices(&self, frame: &mut Frame, area: Rect) {
        let t = theme::current();
        let shown = self.choices().iter().enumerate();
        let rows: Vec<Line> = shown
            .map(|(index, choice)| {
                let style = match index == self.selected {
                    true => t.item_selected,
                    false => t.item,
                };
                Line::from(vec![
                    Span::styled(format!("  {}", choice.label), style),
                    Span::styled(format!("  {}", choice.detail), t.tool_dim),
                ])
            })
            .collect();
        frame.render_widget(Paragraph::new(rows), area);
    }
}
