//! The message that starts a thread, with where it goes. The daemon decides
//! that (`Request::RouteMessage`); this only shows it and what may be chosen.

use std::borrow::Cow;
use std::iter;

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ukai_client::mentions;
use ukai_protocol::{MachineChoice, Message, ModelInfo, NewThread, Placement, Route};

use crate::components::input::{InputAction, InputBox, Placeholder};
use crate::theme;

use super::daemon::World;
use super::parts::{Choice, size};

const INPUT_ROWS: u32 = 12;
const LABEL_WIDTH: usize = 10;
const MAX_MENTIONS: usize = 6;
pub(super) const NO_PROJECT: &str = "no project, an empty folder";
const DEFAULT_MODEL: &str = "the machine's default";
const ASKING: &str = "asking the daemon...";
const STARTING: &str = "starting...";
const MARK: char = '@';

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
    /// Ask where this goes.
    Route(Message),
    Choose(Field),
    /// Ask where the whole message goes, then start it.
    Start(Message),
    Leave,
}

pub(super) struct Compose {
    input: InputBox,
    pub(super) field: Field,
    project: Option<String>,
    /// Only when the user chose it, or a mention did.
    machine: Option<String>,
    pub(super) model: Option<String>,
    route: Option<Route>,
    /// What a copy to the chosen machine would send, or why it cannot be made.
    copy: Option<Result<u64, String>>,
    pub(super) starting: bool,
    pub(super) problem: Option<String>,
    /// Mentions that left the text and that no answer of the daemon covers yet.
    unrouted: String,
    /// The mention that is being typed, as candidates.
    mentions: Vec<String>,
    mentioned: usize,
}

impl Compose {
    pub(super) fn new(project: Option<String>) -> Self {
        Self {
            input: InputBox::new(Default::default(), INPUT_ROWS),
            field: Field::default(),
            project,
            machine: None,
            model: None,
            route: None,
            copy: None,
            starting: false,
            problem: None,
            unrouted: String::new(),
            mentions: Vec::new(),
            mentioned: 0,
        }
    }

    fn message(&self, text: &str) -> Message {
        let parts = [text, &self.unrouted].into_iter();
        let parts: Vec<&str> = parts.filter(|part| !part.is_empty()).collect();
        Message {
            text: parts.join(" "),
            project: self.project.clone(),
            machine: self.machine.clone(),
            machine_chosen: self.machine.is_some(),
        }
    }

    /// What to ask to know where a message would go now.
    pub(super) fn question(&self) -> Message {
        self.message("")
    }

    pub(super) fn machine(&self) -> Option<&str> {
        self.route.as_ref().map(|route| route.machine.as_str())
    }

    pub(super) fn take_route(&mut self, route: Route) {
        self.project.clone_from(&route.project);
        self.machine = route.machine_chosen.then(|| route.machine.clone());
        if self.machine() != Some(route.machine.as_str()) {
            // Another machine has other models.
            self.model = None;
        }
        self.copy = None;
        self.unrouted.clear();
        self.route = Some(route);
    }

    pub(super) fn not_routed(&mut self, problem: String) {
        self.starting = false;
        self.unrouted.clear();
        self.problem = Some(problem);
    }

    /// The project and the machine that a copy would be made for.
    pub(super) fn needs_copy(&self) -> Option<(&str, &str)> {
        let route = self.route.as_ref()?;
        let will_copy = |choice: &&MachineChoice| {
            choice.machine == route.machine && choice.place == Placement::WillCopy
        };
        route.machines.iter().find(will_copy)?;
        Some((self.project.as_deref()?, &route.machine))
    }

    pub(super) fn take_copy(&mut self, copy: Result<u64, String>) {
        self.copy = Some(copy);
    }

    pub(super) fn choose(&mut self, field: Field, value: Option<String>) -> Option<Message> {
        self.problem = None;
        self.field = Field::Message;
        match field {
            Field::Message => return None,
            Field::Model => {
                self.model = value;
                return None;
            }
            // The daemon puts it on the primary unless the user chose a machine.
            Field::Project => self.project = value,
            Field::Machine => self.machine = value,
        }
        Some(self.question())
    }

    /// The thread to start once the daemon said where the message goes.
    pub(super) fn thread(&self, route: Route) -> NewThread {
        NewThread {
            machine: Some(route.machine),
            project: route.project,
            model: self.model.clone(),
            prompt: Some(route.text).filter(|text| !text.trim().is_empty()),
            ..NewThread::default()
        }
    }

    pub(super) fn machines(&self) -> Vec<Choice> {
        let machines = self.route.iter().flat_map(|route| &route.machines);
        machines
            .map(|choice| Choice {
                label: choice.name.clone(),
                detail: Some(self.label_of(choice.place).into_owned()),
                value: Some(choice.machine.clone()),
            })
            .collect()
    }

    fn label_of(&self, place: Placement) -> Cow<'static, str> {
        match place {
            Placement::Primary => "primary".into(),
            Placement::HasCopy => "has copy".into(),
            // A project is as big for one machine as for another.
            Placement::WillCopy => match &self.copy {
                Some(Ok(bytes)) => format!("will copy · {}", size(*bytes)).into(),
                Some(Err(_)) | None => "will copy".into(),
            },
            Placement::Scratch => "".into(),
            Placement::Offline => "offline".into(),
        }
    }

    pub(super) fn paste(&mut self, text: &str, world: &World) -> Option<Wish> {
        self.field = Field::Message;
        self.input.handle_paste(text);
        self.typed(world)
    }

    pub(super) fn handle_key(&mut self, key: KeyEvent, world: &World) -> Option<Wish> {
        if self.starting {
            return (key.code == KeyCode::Esc).then_some(Wish::Leave);
        }
        if self.field == Field::Message && !self.mentions.is_empty() {
            match key.code {
                KeyCode::Up => {
                    self.mentioned = self.mentioned.saturating_sub(1);
                    return None;
                }
                KeyCode::Down => {
                    self.mentioned = (self.mentioned + 1).min(self.mentions.len() - 1);
                    return None;
                }
                KeyCode::Tab | KeyCode::Enter => return self.accept_mention(),
                KeyCode::Esc => {
                    self.mentions.clear();
                    return None;
                }
                _ => {}
            }
        }
        match key.code {
            KeyCode::Tab => self.field = self.field.step(1),
            KeyCode::BackTab => self.field = self.field.step(Field::ALL.len() - 1),
            KeyCode::Esc => return Some(Wish::Leave),
            _ if self.field != Field::Message => match key.code {
                KeyCode::Enter | KeyCode::Char(' ') => return Some(Wish::Choose(self.field)),
                KeyCode::Up => self.field = self.field.step(Field::ALL.len() - 1),
                KeyCode::Down => self.field = self.field.step(1),
                _ => {}
            },
            _ => {
                self.problem = None;
                if let InputAction::Submit(submission) = self.input.handle_key(key) {
                    self.starting = true;
                    return Some(Wish::Start(self.message(&submission.text)));
                }
                return self.typed(world);
            }
        }
        None
    }

    /// The text changed. A whole mention in it is a choice, and leaves it.
    fn typed(&mut self, world: &World) -> Option<Wish> {
        let text = self.input.buffer.value();
        self.mentions = self
            .token()
            .map_or_else(Vec::new, |token| candidates(&token, world));
        self.mentioned = 0;
        let at = self.input.buffer.cursor_byte_offset();
        // Until a blank follows it, the user may still be typing it.
        let (done, rest) = text.split_at(at);
        if !done.ends_with(char::is_whitespace) {
            return None;
        }
        let taken = mentions::take(done);
        if taken.project.is_none() && taken.node.is_none() {
            return None;
        }
        let cursor = taken.text.len();
        self.input
            .edit_input(&format!("{}{rest}", taken.text), cursor);
        self.mention(taken.project, taken.node)
    }

    fn mention(&mut self, project: Option<String>, node: Option<String>) -> Option<Wish> {
        self.problem = None;
        let project = project.map(|name| mentions::project(&name));
        let node = node.map(|name| mentions::node(&name));
        for mention in project.into_iter().chain(node) {
            if !self.unrouted.is_empty() {
                self.unrouted.push(' ');
            }
            self.unrouted.push_str(&mention);
        }
        Some(Wish::Route(self.question()))
    }

    /// The word before the caret, if it begins a mention.
    fn token(&self) -> Option<String> {
        let line = self.input.buffer.line(self.input.buffer.y());
        let before: String = line.chars().take(self.input.buffer.x()).collect();
        let word = before.rsplit(char::is_whitespace).next()?;
        word.starts_with(MARK).then(|| word.to_owned())
    }

    fn accept_mention(&mut self) -> Option<Wish> {
        let mention = self.mentions.get(self.mentioned)?.clone();
        self.mentions.clear();
        let typed = self.token()?.len();
        let text = self.input.buffer.value();
        let at = self.input.buffer.cursor_byte_offset();
        let start = at - typed;
        self.input
            .edit_input(&format!("{}{}", &text[..start], &text[at..]), start);
        let taken = mentions::take(&mention);
        self.mention(taken.project, taken.node)
    }

    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, world: &World) {
        let t = theme::current();
        let mut notes: Vec<Line> = Vec::new();
        if let Some(warning) = self.route.as_ref().and_then(|route| route.warning.as_ref()) {
            notes.push(Line::styled(format!("! {warning}"), t.todo_in_progress));
        }
        if let Some(Err(error)) = &self.copy {
            notes.push(Line::styled(format!("! {error}"), t.error));
        }
        if let Some(problem) = &self.problem {
            notes.push(Line::styled(format!("✖ {problem}"), t.error));
        }
        if self.starting {
            notes.push(Line::styled(STARTING, t.active));
        }
        let notes = Paragraph::new(notes).wrap(Wrap { trim: false });
        let note_rows = notes.line_count(area.width) as u16;
        let input_rows = self.input.height(area.width);
        let mention_rows = self.mentions.len() as u16;
        let [fields, _, note_area, input, mentions, _] = Layout::vertical([
            Constraint::Length(3),
            Constraint::Length(1),
            Constraint::Length(note_rows),
            Constraint::Length(input_rows),
            Constraint::Length(mention_rows),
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
        let rows: Vec<Line> = self
            .mentions
            .iter()
            .enumerate()
            .map(|(index, mention)| {
                let style = match index == self.mentioned {
                    true => t.item_selected,
                    false => t.item,
                };
                Line::styled(format!("  {mention}"), style)
            })
            .collect();
        frame.render_widget(Paragraph::new(rows), mentions);
    }

    fn fields(&self, world: &World) -> Vec<Line<'static>> {
        let project = match &self.project {
            Some(id) => world
                .project(id)
                .map_or_else(|| id.clone(), |project| project.name.clone()),
            None => NO_PROJECT.to_owned(),
        };
        let machine = self.route.as_ref().map_or_else(
            || ASKING.to_owned(),
            |route| {
                let chosen = route
                    .machines
                    .iter()
                    .find(|choice| choice.machine == route.machine);
                let place = chosen.map(|choice| self.label_of(choice.place));
                let name = world.machine(&route.machine);
                match place.filter(|place| !place.is_empty()) {
                    Some(place) => format!("{name} · {place}"),
                    None => name.to_owned(),
                }
            },
        );
        let model = self.model.clone();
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

/// Mentions of the projects and machines that {token} may become.
fn candidates(token: &str, world: &World) -> Vec<String> {
    let projects = world
        .projects
        .iter()
        .map(|project| (&project.name, mentions::project(&project.name)));
    let nodes = world
        .nodes
        .iter()
        .filter(|node| !node.client_only)
        .map(|node| (&node.name, mentions::node(&node.name)));
    let wanted = token.to_lowercase();
    let name = wanted.trim_start_matches(MARK);
    let mut found: Vec<String> = projects
        .chain(nodes)
        .filter(|(known, mention)| {
            mention.to_lowercase().starts_with(&wanted) || known.to_lowercase().starts_with(name)
        })
        .map(|(_, mention)| mention)
        .collect();
    found.dedup();
    found.truncate(MAX_MENTIONS);
    found
}

pub(super) fn projects(world: &World) -> Vec<Choice> {
    let none = Choice {
        label: NO_PROJECT.to_owned(),
        ..Choice::default()
    };
    let known = world.projects.iter().map(|project| Choice {
        label: project.name.clone(),
        detail: Some(format!(
            "{}:{}",
            world.machine(&project.primary.machine),
            project.primary.path
        )),
        value: Some(project.id.clone()),
    });
    iter::once(none).chain(known).collect()
}

pub(super) fn models(models: Vec<ModelInfo>) -> Vec<Choice> {
    let default = Choice {
        label: DEFAULT_MODEL.to_owned(),
        ..Choice::default()
    };
    let known = models.into_iter().map(|model| Choice {
        label: model.id.clone(),
        detail: Some(model.provider),
        value: Some(model.id),
    });
    iter::once(default).chain(known).collect()
}
