//! What is on screen, from the last view of each part, in the form that scenarios are written in.

use std::{collections::BTreeMap, mem};

use serde::Serialize;
use serde_json::{Map, Value, json, to_value};
use ukai_core::view::{
    Agent, Answers, Choice, Contact, Dialog, Field, Item, Machine, NewThread, Notice, Place,
    Project, SessionLink, SessionPart, StartQuestion, Status, Surface, Thread, View, Waiting,
};

/// What the user has typed. The core only knows it once it was told.
#[derive(Default)]
pub struct Typed {
    pub revision: u32,
    pub text: String,
}

impl Typed {
    /// Only what the core changed by itself takes the place of what is there.
    fn show(&mut self, field: Field) {
        if field.revision != self.revision {
            self.revision = field.revision;
            self.text = field.text;
        }
    }
}

pub struct SeenThread {
    pub id: String,
    link: SessionLink,
    title: String,
    agents: Vec<Agent>,
    items: Vec<Option<Item>>,
    live: Map<String, Value>,
    bodies: BTreeMap<String, String>,
    asks: Vec<Value>,
    pub answers: Answers,
    status: Status,
    waiting: Waiting,
    pub dialog: Option<Dialog>,
    pub typed: Typed,
    pictures: usize,
    choices: Vec<Choice>,
    setup: Value,
    surfaces: BTreeMap<String, Value>,
    tasks: Value,
}

impl SeenThread {
    pub fn new(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            link: SessionLink::Opening,
            title: String::new(),
            agents: Vec::new(),
            items: Vec::new(),
            live: Map::new(),
            bodies: BTreeMap::new(),
            asks: Vec::new(),
            answers: Answers::Taken,
            status: Status::default(),
            waiting: Waiting::default(),
            dialog: None,
            typed: Typed::default(),
            pictures: 0,
            choices: Vec::new(),
            setup: Value::Null,
            surfaces: BTreeMap::new(),
            tasks: Value::Null,
        }
    }

    /// The id of the oldest ask.
    pub fn first_ask(&self) -> Option<&str> {
        self.asks.first()?["id"].as_str()
    }

    fn show(&mut self, part: SessionPart) {
        match part {
            SessionPart::Link(link) => self.link = link,
            SessionPart::Title(title) => self.title = title,
            SessionPart::Agents { agents, .. } => self.agents = agents,
            SessionPart::Items { total, at, items } => {
                self.items.resize(total as usize, None);
                for (place, item) in self.items.iter_mut().skip(at as usize).zip(items) {
                    *place = Some(item);
                }
            }
            SessionPart::Live(live) => {
                if live.is_anew {
                    self.live.clear();
                }
                for (key, added) in [("text", live.text), ("thinking", live.thinking)] {
                    let before = self.live.get(key).and_then(Value::as_str);
                    let text = before.unwrap_or_default().to_owned() + &added;
                    put(&mut self.live, key, (!text.is_empty()).then_some(text));
                }
                let coming = (!live.coming.is_empty()).then_some(live.coming);
                put(&mut self.live, "coming", coming);
                put(&mut self.live, "retry", live.retry);
            }
            SessionPart::Body { call, text, .. } => {
                self.bodies.insert(call, text);
            }
            SessionPart::Asks(asks) => {
                self.asks = asks.iter().map(|ask| named("kind", ask)).collect();
            }
            SessionPart::Answers(answers) => self.answers = answers,
            SessionPart::Status(status) => self.status = status,
            SessionPart::Waiting(waiting) => self.waiting = waiting,
            SessionPart::Draft(draft) => {
                self.pictures = draft.pictures.len();
                self.typed.show(draft.field);
                self.choices = draft.choices;
            }
            SessionPart::Dialog(dialog) => self.dialog = dialog,
            SessionPart::Tasks(tasks) => self.tasks = json!(tasks),
            SessionPart::Setup(setup) => self.setup = json!(setup),
            SessionPart::Surface(Surface { name, state, .. }) => {
                match state {
                    Some(state) => self.surfaces.insert(name, json!(state)),
                    None => self.surfaces.remove(&name),
                };
            }
        }
    }

    fn look(&self) -> Value {
        let waiting = self.waiting.queued.iter().map(|queued| {
            json!({ "text": queued.text, "goes_in": queued.goes_in, "pictures": queued.pictures })
        });
        let agents = self.agents.iter().map(|agent| &agent.name);
        json!({
            "link": named("state", &self.link),
            "title": self.title,
            "items": self.items.iter().map(|item| self.item(item.as_ref())).collect::<Vec<_>>(),
            "live": (!self.live.is_empty()).then_some(&self.live),
            "is_working": self.status.is_working,
            "failure": self.status.failure,
            "asks": self.asks,
            "answers": self.answers,
            "waiting": waiting.collect::<Vec<_>>(),
            "draft": { "text": self.typed.text, "pictures": self.pictures },
            "choices": self.choices.iter().map(|choice| &choice.label).collect::<Vec<_>>(),
            "setup": self.setup,
            "surfaces": self.surfaces,
            "tasks": self.tasks,
            "dialog": self.dialog,
            "agents": agents.collect::<Vec<_>>(),
        })
    }

    fn item(&self, item: Option<&Item>) -> Value {
        match item {
            None => Value::Null,
            Some(Item::User { text, pictures, .. }) => {
                json!({ "user": (!text.is_empty()).then_some(text), "pictures": pictures })
            }
            Some(Item::Agent { text, .. }) => json!({ "agent": text }),
            Some(Item::Thinking { text, .. }) => json!({ "thinking": text }),
            Some(Item::Milestone(milestone)) => json!({ "milestone": milestone }),
            Some(Item::Note { text, is_error }) => json!({ "note": text, "is_error": is_error }),
            Some(Item::SystemNote { text }) => json!({ "system_note": text }),
            Some(Item::Tool {
                call,
                name,
                header,
                state,
                lines,
                ..
            }) => {
                let body = self.bodies.get(call).cloned();
                json!({
                    "call": call,
                    "name": name,
                    "header": header,
                    "state": state,
                    "text": body.unwrap_or_else(|| lines.join("\n")),
                    "last_line": lines.iter().rfind(|line| !line.trim().is_empty()),
                })
            }
        }
    }
}

pub struct Seen {
    contact: Contact,
    warning: Option<String>,
    machines: Vec<Machine>,
    projects: Vec<Project>,
    pub threads: Vec<Thread>,
    new_thread: Option<NewThread>,
    pub new_text: Typed,
    pub thread: Option<SeenThread>,
    notices: Vec<Notice>,
}

impl Default for Seen {
    fn default() -> Self {
        Self {
            contact: Contact::Connecting,
            warning: None,
            machines: Vec::new(),
            projects: Vec::new(),
            threads: Vec::new(),
            new_thread: None,
            new_text: Typed::default(),
            thread: None,
            notices: Vec::new(),
        }
    }
}

impl Seen {
    /// Gives the thread that the core wants on screen.
    pub fn show(&mut self, views: Vec<View>) -> Option<String> {
        let mut wanted = None;
        for view in views {
            match view {
                View::Contact(contact) => self.contact = contact,
                View::Machines(machines) => self.machines = machines,
                View::Projects(projects) => self.projects = projects,
                View::Threads(threads) => self.threads = threads,
                View::Warning(warning) => self.warning = warning,
                View::NewThread(form) => {
                    if self.new_thread.is_none() {
                        self.new_text = Typed::default();
                    }
                    if let Some(form) = &form {
                        self.new_text.show(form.field.clone());
                    }
                    self.new_thread = form;
                }
                View::Thread { thread, part } => {
                    let open = self.thread.as_mut();
                    if let Some(open) = open.filter(|open| open.id == thread) {
                        open.show(part);
                    }
                }
                View::Notice(notice) => self.notices.push(notice),
                View::Go(Place::Thread { thread }) => wanted = Some(thread),
                View::Go(Place::NewThread) | View::Name(_) | View::Revocation(_) => {}
            }
        }
        wanted
    }

    pub fn take_notices(&mut self) -> Value {
        json!(mem::take(&mut self.notices))
    }

    pub fn look(&self) -> Value {
        let problem = match &self.contact {
            Contact::Out { problem, .. } => problem.as_ref(),
            _ => None,
        };
        let is_out = matches!(self.contact, Contact::Out { .. } | Contact::Enrolling);
        let threads = self.threads.iter().map(|thread| {
            let mut seen = json!(thread);
            seen["state"] = named("state", &thread.state)["state"].take();
            seen
        });
        let projects = self.projects.iter().map(|project| {
            let mut seen = json!(project);
            let copying = project.copying.iter().map(|copying| &copying.machine);
            seen["copying"] = json!(copying.collect::<Vec<_>>());
            seen
        });
        json!({
            "contact": named("state", &self.contact),
            "warning": self.warning.as_deref().unwrap_or_default(),
            "enrolled": !is_out,
            "code": { "ok": false, "problem": problem },
            "threads": threads.collect::<Vec<_>>(),
            "machines": self.machines,
            "projects": projects.collect::<Vec<_>>(),
            "new_thread": self.new_thread.as_ref().map(|it| form(it, &self.new_text.text)),
            "thread": self.thread.as_ref().map(SeenThread::look),
        })
    }
}

fn form(form: &NewThread, text: &str) -> Value {
    let question = form.question.as_ref().map(|question| match question {
        StartQuestion::Copy { .. } => json!(question),
        StartQuestion::ChooseSource { copies, .. } => {
            let machines = copies.iter().map(|copy| &copy.machine);
            json!({ "choose_source": machines.collect::<Vec<_>>() })
        }
    });
    json!({ "text": text, "problem": form.problem, "question": question })
}

fn put(fields: &mut Map<String, Value>, key: &str, value: Option<impl Serialize>) {
    match value {
        Some(value) => fields.insert(key.to_owned(), json!(value)),
        None => fields.remove(key),
    };
}

/// The fields of an enum, with the name of its variant as the field `tag`.
fn named(tag: &str, value: &impl Serialize) -> Value {
    let (name, mut fields) = match to_value(value).unwrap() {
        Value::Object(variant) => {
            let (name, fields) = variant.into_iter().next().unwrap();
            (json!(name), fields)
        }
        name => (name, json!({})),
    };
    fields[tag] = name;
    fields
}
