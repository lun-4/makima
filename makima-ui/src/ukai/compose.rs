//! The form for a new thread. The core decides everything in it; this has the field in which the user
//! writes, and what is selected.

use std::borrow::Cow;
use std::iter;

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ukai_core_host::view::{self, NewThread, Placement};
use ukai_core_host::{NewThreadAction, Written};

use crate::components::input::{InputAction, InputBox, Placeholder};
use crate::text_buffer::TextBuffer;
use crate::theme;

use super::parts::{Choice, format_size};
use super::world::World;

const INPUT_ROWS: u32 = 12;
const LABEL_WIDTH: usize = 10;
const MAX_CHOICES: usize = 6;
pub(super) const NO_PROJECT: &str = "no project, an empty folder";
const DEFAULT_MODEL: &str = "the machine's default";
const ASKING: &str = "asking the daemon...";
const STARTING: &str = "starting...";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum Field {
    #[default]
    Message,
    Project,
    Machine,
    Model,
}

impl Field {
    const ALL: [Self; 4] = [Self::Message, Self::Project, Self::Machine, Self::Model];

    fn step(self, by: usize) -> Self {
        let at = Self::ALL.iter().position(|field| *field == self);
        Self::ALL[(at.unwrap_or_default() + by) % Self::ALL.len()]
    }
}

/// What a key in the form asks of the screen around it.
#[derive(Debug, PartialEq)]
pub(super) enum Wish {
    Act(NewThreadAction),
    Choose(Field),
}

pub(super) struct Compose {
    input: InputBox,
    pub(super) field: Field,
    /// As the core showed it last. The input is ahead of its text.
    pub(super) form: NewThread,
    /// What the core knows of the input: its text, and the letters before the caret.
    written: (String, u32),
    /// Of the choices for what is being typed.
    selected: usize,
    /// The user wants none of them.
    is_hidden: bool,
}

impl Compose {
    pub(super) fn new(form: NewThread) -> Self {
        let mut compose = Self {
            input: InputBox::new(Default::default(), INPUT_ROWS),
            field: Field::default(),
            form: NewThread::default(),
            written: Default::default(),
            selected: 0,
            is_hidden: false,
        };
        compose.replace(&form.field);
        compose.form = form;
        compose
    }

    pub(super) fn update(&mut self, form: &NewThread) {
        if form.field.revision != self.form.field.revision {
            self.replace(&form.field);
        }
        if form.choices != self.form.choices {
            self.selected = 0;
        }
        self.form.clone_from(form);
    }

    fn replace(&mut self, field: &view::Field) {
        let caret = TextBuffer::char_to_byte(&field.text, field.caret as usize);
        self.input.edit_input(&field.text, caret);
        self.written = self.now();
    }

    fn now(&self) -> (String, u32) {
        let text = self.input.buffer.value();
        let before = &text[..self.input.buffer.cursor_byte_offset()];
        let caret = u32::try_from(before.chars().count()).unwrap_or(u32::MAX);
        (text, caret)
    }

    /// Tells the core what was typed, if anything was.
    fn typed(&mut self) -> Option<Wish> {
        let now = self.now();
        if now == self.written {
            return None;
        }
        self.is_hidden = false;
        self.written.clone_from(&now);
        let (text, caret) = now;
        Some(Wish::Act(NewThreadAction::Write(Written {
            revision: self.form.field.revision,
            text,
            caret,
        })))
    }

    fn choices(&self) -> &[view::Choice] {
        let choices = self.form.choices.as_slice();
        let shown = if self.is_hidden { 0 } else { MAX_CHOICES };
        &choices[..choices.len().min(shown)]
    }

    pub(super) fn choose(
        &mut self,
        field: Field,
        value: Option<String>,
    ) -> Option<NewThreadAction> {
        self.field = Field::Message;
        Some(match field {
            Field::Message => return None,
            Field::Project => NewThreadAction::Project { project: value },
            Field::Machine => NewThreadAction::Machine { machine: value },
            Field::Model => NewThreadAction::Model { model: value },
        })
    }

    /// What there is to choose from in a field.
    pub(super) fn items(&self, field: Field, world: &World) -> Vec<Choice> {
        match field {
            Field::Message => Vec::new(),
            Field::Project => projects(world),
            Field::Machine => self.machines(),
            Field::Model => self.models(),
        }
    }

    fn machines(&self) -> Vec<Choice> {
        let machines = self.form.machines.iter();
        machines
            .map(|choice| Choice {
                label: choice.name.clone(),
                detail: Some(label_of(choice.placement).into_owned()),
                value: Some(choice.machine.clone()),
            })
            .collect()
    }

    fn models(&self) -> Vec<Choice> {
        let default = Choice {
            label: DEFAULT_MODEL.to_owned(),
            ..Choice::default()
        };
        let known = self.form.models.iter().flatten().map(|model| Choice {
            label: model.id.clone(),
            detail: Some(model.provider.clone()),
            value: Some(model.id.clone()),
        });
        iter::once(default).chain(known).collect()
    }

    pub(super) fn paste(&mut self, text: &str) -> Option<Wish> {
        if self.form.is_starting {
            return None;
        }
        self.field = Field::Message;
        self.input.handle_paste(text);
        self.typed()
    }

    pub(super) fn handle_key(&mut self, key: KeyEvent) -> Option<Wish> {
        if self.form.is_starting {
            return (key.code == KeyCode::Esc).then_some(Wish::Act(NewThreadAction::Close));
        }
        let choices = self.choices().len();
        if self.field == Field::Message && choices > 0 {
            match key.code {
                KeyCode::Up => {
                    self.selected = self.selected.saturating_sub(1);
                    return None;
                }
                KeyCode::Down => {
                    self.selected = (self.selected + 1).min(choices - 1);
                    return None;
                }
                KeyCode::Tab | KeyCode::Enter => {
                    let choice = self.selected as u32;
                    return Some(Wish::Act(NewThreadAction::Take { choice }));
                }
                KeyCode::Esc => {
                    self.is_hidden = true;
                    return None;
                }
                _ => {}
            }
        }
        match key.code {
            KeyCode::Tab => self.field = self.field.step(1),
            KeyCode::BackTab => self.field = self.field.step(Field::ALL.len() - 1),
            KeyCode::Esc => return Some(Wish::Act(NewThreadAction::Close)),
            _ if self.field != Field::Message => match key.code {
                KeyCode::Enter | KeyCode::Char(' ') => return Some(Wish::Choose(self.field)),
                KeyCode::Up => self.field = self.field.step(Field::ALL.len() - 1),
                KeyCode::Down => self.field = self.field.step(1),
                _ => {}
            },
            _ => {
                if let InputAction::Submit(_) = self.input.handle_key(key) {
                    return Some(Wish::Act(NewThreadAction::Start));
                }
                return self.typed();
            }
        }
        None
    }

    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, world: &World) {
        let t = theme::current();
        let warnings = self.form.warnings.iter();
        let mut notes: Vec<Line> = warnings
            .map(|warning| Line::styled(format!("! {warning}"), t.todo_in_progress))
            .collect();
        if let Some(problem) = &self.form.problem {
            notes.push(Line::styled(format!("✖ {problem}"), t.error));
        }
        if self.form.is_starting {
            notes.push(Line::styled(STARTING, t.active));
        }
        let notes = Paragraph::new(notes).wrap(Wrap { trim: false });
        let note_rows = notes.line_count(area.width) as u16;
        let input_rows = self.input.height(area.width);
        let choice_rows = self.choices().len() as u16;
        let [fields, _, note_area, input, choices, _] = Layout::vertical([
            Constraint::Length(3),
            Constraint::Length(1),
            Constraint::Length(note_rows),
            Constraint::Length(input_rows),
            Constraint::Length(choice_rows),
            Constraint::Min(0),
        ])
        .areas(area);
        frame.render_widget(Paragraph::new(self.fields(world)), fields);
        frame.render_widget(notes, note_area);
        self.input.view(
            frame,
            input,
            Placeholder::Suggestion,
            t.input_border,
            self.field == Field::Message,
            None,
            "",
            None,
        );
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
        frame.render_widget(Paragraph::new(rows), choices);
    }

    fn fields(&self, world: &World) -> Vec<Line<'static>> {
        let form = &self.form;
        let project = match &form.project {
            Some(id) => world
                .project(id)
                .map_or_else(|| id.clone(), |project| project.name.clone()),
            None => NO_PROJECT.to_owned(),
        };
        let machine = form.machine.as_ref().map_or_else(
            || ASKING.to_owned(),
            |id| {
                let mut machines = form.machines.iter();
                let chosen = machines.find(|choice| choice.machine == *id);
                let place = chosen.map(|choice| label_of(choice.placement));
                let name = world.machine(id);
                match place.filter(|place| !place.is_empty()) {
                    Some(place) => format!("{name} · {place}"),
                    None => name.to_owned(),
                }
            },
        );
        let model = form.model.clone();
        [
            (Field::Project, "Project", project),
            (Field::Machine, "Machine", machine),
            (
                Field::Model,
                "Model",
                model.unwrap_or_else(|| DEFAULT_MODEL.to_owned()),
            ),
        ]
        .map(|(field, label, value)| {
            let t = theme::current();
            let style = if self.field == field {
                t.item_selected
            } else {
                t.item
            };
            Line::from(vec![
                Span::styled(format!(" {label:<LABEL_WIDTH$}"), t.tool_dim),
                Span::styled(format!(" {value} "), style),
                Span::styled("▾", t.tool_dim),
            ])
        })
        .into()
    }
}

fn label_of(placement: Placement) -> Cow<'static, str> {
    match placement {
        Placement::Primary => "primary".into(),
        Placement::HasCopy => "has copy".into(),
        Placement::WillCopy { bytes: Some(bytes) } => {
            format!("will copy · {}", format_size(bytes)).into()
        }
        Placement::WillCopy { bytes: None } => "will copy".into(),
        Placement::Scratch => "".into(),
        Placement::Offline => "offline".into(),
    }
}

fn projects(world: &World) -> Vec<Choice> {
    let none = Choice {
        label: NO_PROJECT.to_owned(),
        ..Choice::default()
    };
    let known = world.projects.iter().map(|project| Choice {
        label: project.name.clone(),
        detail: Some(format!(
            "{}:{}",
            world.machine(&project.machine),
            project.path
        )),
        value: Some(project.id.clone()),
    });
    iter::once(none).chain(known).collect()
}
