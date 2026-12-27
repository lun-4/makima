//! The form for a new thread. The core decides everything in it; this has the field in which the user
//! writes, and what is selected.

use std::borrow::Cow;
use std::iter;

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ukai_core_host::NewThreadAction;
use ukai_core_host::view::{NewThread, Placement};

use makima_ui::components::input::{InputAction, Placeholder};
use makima_ui::theme;

use super::field::{Picked, TextField};
use super::parts::Choice;
use super::world::World;
use makima_ui::format_size;

const LABEL_WIDTH: usize = 10;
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
    text: TextField,
    pub(super) field: Field,
    /// As the core showed it last. The text is ahead of it.
    pub(super) form: NewThread,
}

impl Compose {
    pub(super) fn new(form: &NewThread) -> Self {
        let mut compose = Self {
            text: TextField::new(),
            field: Field::default(),
            form: NewThread::default(),
        };
        compose.update(form);
        compose
    }

    pub(super) fn update(&mut self, form: &NewThread) {
        self.text.show(&form.field, &form.choices);
        self.form.clone_from(form);
    }

    fn typed(&mut self) -> Option<Wish> {
        let written = self.text.typed()?;
        Some(Wish::Act(NewThreadAction::Write(written)))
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
        self.text.input.handle_paste(text);
        self.typed()
    }

    pub(super) fn handle_key(&mut self, key: KeyEvent) -> Option<Wish> {
        if self.form.is_starting {
            return (key.code == KeyCode::Esc).then_some(Wish::Act(NewThreadAction::Close));
        }
        if self.field == Field::Message
            && let Some(picked) = self.text.pick(key)
        {
            return match picked {
                Picked::Moved(_) | Picked::Hidden => None,
                Picked::Take(choice) => Some(Wish::Act(NewThreadAction::Take { choice })),
            };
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
                if let InputAction::Submit(_) = self.text.input.handle_key(key) {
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
        let input_rows = self.text.input.height(area.width);
        let choice_rows = self.text.choices().len() as u16;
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
        self.text.input.view(
            frame,
            input,
            Placeholder::Suggestion,
            t.input_border,
            self.field == Field::Message,
            None,
            "",
            None,
        );
        self.text.draw_choices(frame, choices);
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
