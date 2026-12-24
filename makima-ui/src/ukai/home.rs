//! The screens around a thread: what they show, and what each key does.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use std::{env, thread};

use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, MouseButton, MouseEventKind};
use futures_lite::future::{or, pending};
use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Margin, Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};
use serde::de::DeserializeOwned;
use serde_json::Value;
use smol::Timer;
use ukai_client::{ClientError, Failure};
use ukai_protocol::{
    Asks, CommandInfo, CopyInfo, CopyPlan, EntryState, Invitation, Message, ModelInfo, NewThread,
    ProjectInfo, Remedy, Request, RevocationImpact, Route, StartedThread, ThreadInfo, ThreadState,
    ask,
};
use unicode_width::UnicodeWidthStr;

use crate::animation::SPINNER_FRAME;
use crate::clipboard::ClipboardState;
use crate::components::keybindings::key;
use crate::components::list_picker::PickerAction;
use crate::components::truncate::{ELLIPSIS, ellipsize_end};
use crate::components::{hint_line, is_alt, is_ctrl};
use crate::event_loop::{Leaving, Left, Link, OpenedThread, Visit};
use crate::theme;

use super::compose::{self, Compose, Field, Wish};
use super::daemon::{Contact, Daemon, Heard, World, text_of};
use super::parts::{
    Above, Choice, Decided, Deed, Fate, Purpose, Revocation, Rows, Wanted, date, format_size,
};
use super::reader::{self, Reader};
use super::transcript::Said;
use super::views::{self, Spot, Tab};

const TITLE: &str = " ukai ";
const UNSENT_TITLE: &str = " What you sent ";
/// Ages are in minutes, and the daemon may be gone for a while.
const REFRESH: Duration = Duration::from_secs(1);
const OPENING: &str = "ukai-open";
const READING: &str = "Reading the thread...";
const FORM_HINTS: &[(&str, &str)] = &[
    ("Enter", "send"),
    ("Tab", "fields"),
    ("@", "project, machine"),
    ("Esc", "back"),
];
const OPEN_HINTS: &[(&str, &str)] = &[("Esc", "back to the threads")];
const LEAVE_HINTS: &[(&str, &str)] = &[("q", "quit")];
const WHEEL_ROWS: isize = 3;
pub(super) const LOOKING: &str = "Looking for this machine's daemon...";
pub(super) const NO_DAEMON: &str = "No daemon to talk to";
pub(super) const DAEMON_LOST: &str = "The daemon of this machine is gone";
const START_AGAIN: &str = "Start it again with `makima daemon`.";
const GOES_ON: &str = "This screen goes on by itself once there is one.";
const THREADS_WAIT: &str = "Its threads stopped with it, and go on when it runs again. Threads on other machines go on without it.";
const ASKING_MODELS: &str = "Asking for the models...";
pub(super) const ASKING_MODELS_AGAIN: &str = "Asking the providers for their models...";
const TICKET_HELP: &str = "Run this on the other machine, with a daemon running there. The ticket works once, for 10 minutes:";
const REVOKE_HELP: &str = "It is shut out of all your machines for good, for example because it was stolen. What it has open ends at once. It can only come back as a new machine, with a new ticket.";
const NOT_A_PROJECT: &str = "is not a project yet. Press a to add it.";
const NOWHERE_TO_COPY: &str = "every machine that is online has this project already";
const COPY_IS_THERE: &str = "a copy is not kept in sync: ask a thread on it to pull";
const LEFT_STARTED: &str = "The thread that you left started";
const LEFT_FAILED: &str = "The thread that you left did not start";
const MAYBE_LOST: &str = "The message may not have arrived";
const NO_COPIES: &str = "no other machine has a copy to start from";
const REMOVE_PRIMARY: &str =
    "the primary is the project itself: make a copy primary first, or remove the project";

/// What came of an errand.
pub(super) enum Answer {
    Done(String),
    Failed(String),
    Note {
        title: String,
        text: Vec<String>,
    },
    Ticket(String),
    Invitation(Invitation),
    /// What revoking {node} means after that was {decided}.
    Impact {
        node: String,
        decided: Decided,
        impact: RevocationImpact,
    },
    /// Where the message goes that the form had at question {asked}.
    Routed {
        asked: u64,
        route: Result<Route, String>,
        starts: bool,
    },
    Planned {
        project: String,
        machine: String,
        plan: Result<CopyPlan, String>,
    },
    /// What was said in a thread whose folder is gone.
    Read {
        thread: Box<ThreadInfo>,
        said: Vec<Said>,
    },
    /// What {machine} can run, or this one if there is none.
    Models {
        machine: Option<String>,
        models: Vec<ModelInfo>,
    },
    /// What form number {form} sent off.
    Started {
        form: u64,
        thread: String,
    },
    NotStarted {
        form: u64,
        thread: Box<NewThread>,
        error: ClientError,
    },
    Copy {
        project: String,
        to: String,
        plan: Result<CopyPlan, ClientError>,
    },
    Commands(Vec<CommandInfo>),
    /// {text} is nowhere but here, unless only the answer got lost.
    NotSent {
        text: String,
        error: String,
    },
}

/// Hands answers to the screen, and wakes it.
#[derive(Clone)]
struct Teller {
    answers: flume::Sender<Answer>,
    daemon: Daemon,
}

impl Teller {
    fn send(&self, answer: Answer) {
        let _ = self.answers.send(answer);
        self.daemon.ring();
    }
}

/// A thread that is being opened.
struct Opening {
    thread: ThreadInfo,
    link: Arc<Link>,
    opened: flume::Receiver<Result<OpenedThread, String>>,
}

pub(super) enum Go {
    Quit,
    Suspend,
    Visit(Box<Departure>),
}

/// To a thread, with all that its loop needs.
pub(super) struct Departure {
    pub(super) thread: ThreadInfo,
    pub(super) opened: OpenedThread,
    pub(super) visit: Visit,
}

pub(super) struct Home {
    daemon: Daemon,
    heard: Heard,
    world: Arc<World>,
    /// Where the user started this.
    cwd: PathBuf,
    tab: Tab,
    lists: [Rows; Tab::ALL.len()],
    above: Option<Above>,
    /// Boxes of late answers, which wait until the user is done typing.
    held: VecDeque<Above>,
    form: Option<Compose>,
    /// Counts the forms. An answer for an earlier one leaves the open one alone.
    forms: u64,
    reader: Option<Reader>,
    /// Counts the questions of the form, whose last answer alone counts.
    asked: u64,
    /// Opens once it can be: it may not be listed yet, or its project may still
    /// be on the way.
    awaited: Option<String>,
    opening: Option<Opening>,
    /// The last thing to say, and whether it is bad news.
    said: Option<(String, bool)>,
    clipboard: ClipboardState,
    tell: Teller,
    answers: flume::Receiver<Answer>,
    /// Where the tabs are drawn.
    tabs: Vec<Rect>,
}

pub(super) enum Wake {
    Input(Event),
    InputGone,
    News,
}

impl Home {
    pub(super) fn new(daemon: Daemon, heard: Heard, cwd: PathBuf) -> Self {
        let (tell, answers) = flume::unbounded();
        let tell = Teller {
            answers: tell,
            daemon: daemon.clone(),
        };
        Self {
            world: daemon.world(),
            daemon,
            heard,
            cwd,
            tab: Tab::default(),
            lists: Default::default(),
            above: None,
            held: VecDeque::new(),
            form: None,
            forms: 0,
            reader: None,
            asked: 0,
            awaited: None,
            opening: None,
            said: None,
            clipboard: ClipboardState::new(),
            tell,
            answers,
            tabs: Vec::new(),
        }
    }

    /// Resolves when there is something new, or something on screen moves.
    pub(super) async fn wake(&self, input: &flume::Receiver<Event>) -> Wake {
        let typed = async {
            let event = input.recv_async().await;
            event.map_or(Wake::InputGone, Wake::Input)
        };
        let news = async {
            match self.heard.bell.recv_async().await {
                Ok(()) => Wake::News,
                Err(_) => pending().await,
            }
        };
        let moves = async {
            let moving = views::is_moving(&self.world) || self.awaited.is_some();
            Timer::after(if moving { SPINNER_FRAME } else { REFRESH }).await;
            Wake::News
        };
        or(typed, or(news, moves)).await
    }

    fn list(&mut self) -> &mut Rows {
        &mut self.lists[self.tab.index()]
    }

    fn selected(&self) -> usize {
        self.lists[self.tab.index()].selected()
    }

    fn note(&mut self, title: String, text: Vec<String>, copies: Option<String>) {
        self.above = Some(Above::note(title, text, copies));
    }

    /// Opens {above} once no other box and no form is open, as a key may be
    /// meant for those.
    fn show(&mut self, above: Above) {
        self.held.push_back(above);
        self.show_held();
    }

    fn show_held(&mut self) {
        if self.above.is_none() && self.form.is_none() {
            self.above = self.held.pop_front();
        }
    }

    fn say(&mut self, text: impl Into<String>) {
        self.said = Some((text.into(), false));
    }

    fn complain(&mut self, text: impl Into<String>) {
        self.said = Some((text.into(), true));
    }

    /// Takes all that came meanwhile.
    pub(super) fn catch_up(&mut self) -> Option<Go> {
        let world = self.daemon.world();
        if !Arc::ptr_eq(&world, &self.world) {
            self.follow(world);
        }
        while let Ok(push) = self.heard.pushes.try_recv() {
            self.say(text_of(&push));
        }
        while let Ok(answer) = self.answers.try_recv() {
            self.take(answer);
        }
        self.show_held();
        self.open_awaited();
        self.go()
    }

    #[cfg(test)]
    pub(super) fn selected_thread(&self) -> Option<&ThreadInfo> {
        self.world.threads.get(self.selected())
    }

    /// Every list keeps the selection on its row.
    pub(super) fn follow(&mut self, world: Arc<World>) {
        for (tab, list) in Tab::ALL.into_iter().zip(&mut self.lists) {
            let (before, now) = (views::keys(&self.world, tab), views::keys(&world, tab));
            let selected = before.get(list.selected());
            let at = selected.and_then(|key| now.iter().position(|other| other == key));
            if let Some(at) = at {
                list.select(at, now.len());
            }
        }
        let was_up = matches!(self.world.contact, Contact::Up);
        self.world = world;
        self.follow_reader();
        if !was_up && matches!(self.world.contact, Contact::Up) {
            self.route();
        }
    }

    /// The thread on screen goes on once its folder is back.
    fn follow_reader(&mut self) {
        let Some(reader) = &mut self.reader else {
            return;
        };
        let Some(thread) = self.world.thread(&reader.thread.id) else {
            self.reader = None;
            return;
        };
        reader.thread = thread.clone();
        if thread.online && !thread.folder_missing {
            self.awaited = Some(thread.id.clone());
            self.reader = None;
        }
    }

    fn go(&mut self) -> Option<Go> {
        let opened = self.opening.as_ref()?.opened.try_recv();
        let result = match opened {
            Ok(result) => result,
            Err(flume::TryRecvError::Empty) => return None,
            Err(flume::TryRecvError::Disconnected) => Err("it could not be opened".to_owned()),
        };
        let Opening { thread, link, .. } = self.opening.take()?;
        match result {
            Ok(opened) => {
                let daemon = self.daemon.clone();
                let id = thread.id.clone();
                let visit = Visit {
                    link,
                    place: self.world.place_of(&thread),
                    news: self.daemon.give_news_to(&thread.id),
                    ask_daemon: Arc::new(move |request| daemon.answer(&id, request)),
                    leaving: Leaving::default(),
                };
                self.said = None;
                Some(Go::Visit(Box::new(Departure {
                    thread,
                    opened,
                    visit,
                })))
            }
            Err(error) => {
                self.complain(error);
                None
            }
        }
    }

    /// The user is back from {thread}.
    pub(super) fn come_back(&mut self, thread: &ThreadInfo, left: Left) {
        self.daemon.take_news_back();
        self.tab = Tab::Threads;
        self.follow(self.daemon.world());
        let keys = views::keys(&self.world, Tab::Threads);
        if let Some(at) = keys.iter().position(|id| *id == thread.id) {
            self.list().select(at, keys.len());
        }
        match (left.to, left.ended) {
            (_, Some(ended)) => self.complain(ended),
            (Leaving::ToThreads, None) => {}
            (Leaving::NewThread, None) => self.begin(thread.project.clone()),
            (Leaving::Thread(id), None) => self.awaited = Some(id),
            (Leaving::Again, None) => self.awaited = Some(thread.id.clone()),
        }
        if !left.unsent.is_empty() {
            let text = left.unsent.join("\n\n");
            let lines = text.lines().map(str::to_owned).collect();
            self.note(UNSENT_TITLE.to_owned(), lines, Some(text));
        }
    }

    fn open_awaited(&mut self) {
        let Some(id) = &self.awaited else {
            return;
        };
        let Some(thread) = self.world.thread(id).cloned() else {
            return;
        };
        match &thread.state {
            ThreadState::Copying { .. } => return,
            // Without a session there is nothing to look at.
            ThreadState::Failed { reason } if thread.title.is_empty() => {
                let text = format!("{reason}. Press m: the next message tries again");
                self.complain(text);
            }
            _ => self.open(thread),
        }
        self.awaited = None;
    }

    fn open(&mut self, thread: ThreadInfo) {
        if !thread.online {
            let machine = self.world.machine(&thread.machine).to_owned();
            return self.complain(format!(
                "{machine} is offline, and the thread's history is there"
            ));
        }
        if thread.folder_missing {
            return self.read(thread);
        }
        let (tell, opened) = flume::bounded(1);
        let link = Arc::<Link>::default();
        let (daemon, known, connection) = (self.daemon.clone(), thread.clone(), Arc::clone(&link));
        let opens = move || {
            // Nobody waits for it when the user went back meanwhile.
            let _ = tell.send(daemon.open(&known, connection));
            daemon.ring();
        };
        if let Err(error) = thread::Builder::new().name(OPENING.to_owned()).spawn(opens) {
            return self.complain(error.to_string());
        }
        self.opening = Some(Opening {
            thread,
            link,
            opened,
        });
    }

    /// Shows what was said in a thread that cannot run.
    fn read(&mut self, thread: ThreadInfo) {
        self.say(READING);
        let (daemon, tell) = (self.daemon.clone(), self.tell.clone());
        let reads = move || {
            tell.send(match daemon.read(&thread) {
                Ok(said) => Answer::Read {
                    thread: Box::new(thread),
                    said,
                },
                Err(error) => Answer::Failed(error),
            });
        };
        if let Err(error) = thread::Builder::new().name(OPENING.to_owned()).spawn(reads) {
            self.complain(error.to_string());
        }
    }

    fn reader_key(&mut self, key: KeyEvent) {
        let Some(reader) = &mut self.reader else {
            return;
        };
        if reader.handle_key(key) {
            return;
        }
        let world = Arc::clone(&self.world);
        let machine = reader.thread.machine.clone();
        match (key.code, reader.thread.remedy(&world.projects)) {
            (KeyCode::Esc | KeyCode::Char('q'), _) => self.reader = None,
            (KeyCode::Char('c'), Some(Remedy::CopyAgain(project))) => {
                self.copy(project.id.clone(), machine, None);
            }
            (KeyCode::Char('l'), Some(Remedy::Relocate(project))) => self.ask_where(project),
            _ => {}
        }
    }

    fn ask_where(&mut self, project: &ProjectInfo) {
        let machine = self.world.machine(&project.primary.machine);
        self.above = Some(Above::prompt(
            format!(" {} moved on {machine} ", project.name),
            "Its new folder there",
            project.primary.path.clone(),
            Wanted::MovedTo {
                project: project.id.clone(),
            },
        ));
    }

    /// Asks the daemon, and says {done} or what went wrong.
    fn send(&self, request: Request, done: String) {
        let tell = self.tell.clone();
        self.daemon.ask::<Value>(request, move |answer| {
            tell.send(match answer {
                Ok(_) => Answer::Done(done),
                Err(error) => Answer::Failed(error.to_string()),
            });
        });
    }

    fn message(&self, machine: String, thread: String, text: String) {
        let tell = self.tell.clone();
        let request = ask::PromptThread {
            machine,
            thread,
            text: text.clone(),
        };
        self.daemon.ask(request, move |answer| {
            tell.send(match answer {
                Ok(()) => Answer::Done("Sent".to_owned()),
                Err(error) => Answer::NotSent {
                    text,
                    error: error.to_string(),
                },
            });
        });
    }

    /// Asks the daemon for something to show.
    fn ask<T: DeserializeOwned + 'static>(
        &self,
        request: impl Asks<T>,
        then: impl FnOnce(T) -> Answer + Send + 'static,
    ) {
        let tell = self.tell.clone();
        self.daemon.ask(request, move |answer| {
            tell.send(match answer {
                Ok(answer) => then(answer),
                Err(error) => Answer::Failed(error.to_string()),
            });
        });
    }

    pub(super) fn take(&mut self, answer: Answer) {
        match answer {
            Answer::Done(text) => self.say(text),
            Answer::Failed(text) => self.complain(text),
            Answer::Note { title, text } => self.show(Above::note(title, text, None)),
            Answer::Ticket(ticket) => {
                let command = format!("makima daemon enroll {ticket}");
                let text = vec![TICKET_HELP.to_owned(), String::new(), command.clone()];
                self.show(Above::note(" Let a machine in ", text, Some(command)));
            }
            Answer::Invitation(Invitation { ticket, url }) => {
                self.said = None;
                let opens = url.is_some();
                let text = url.unwrap_or(ticket);
                self.show(Above::Code { text, opens });
            }
            Answer::Impact {
                node,
                decided,
                impact,
            } => {
                self.confirm_revocation(node, &decided, &impact);
            }
            Answer::Routed {
                asked,
                route,
                starts,
            } => self.routed(asked, route, starts),
            Answer::Planned {
                project,
                machine,
                plan,
            } => self.planned(project, machine, plan),
            Answer::Read { thread, said } => {
                self.said = None;
                self.reader = Some(Reader::new(*thread, said));
                self.follow_reader();
            }
            Answer::Models { machine, models } => {
                self.said = None;
                let wanted = self.form.as_ref().and_then(Compose::machine);
                if let Some(Above::Pick {
                    picker,
                    purpose: Purpose::Model,
                }) = &mut self.above
                    && wanted == machine.as_deref()
                {
                    picker.replace_items(compose::models(models));
                }
            }
            Answer::Started { form, thread } => {
                let Some(form) = self.form.take_if(|_| form == self.forms) else {
                    return self.say(LEFT_STARTED);
                };
                self.above = None;
                self.awaited = Some(thread);
                self.warn(form.copy_warnings());
            }
            Answer::NotStarted {
                form,
                thread,
                error,
            } => self.not_started(form, thread, error),
            Answer::Copy { project, to, plan } => self.copy_planned(project, to, plan),
            Answer::Commands(commands) => {
                let choices = commands.into_iter().map(|command| Choice {
                    detail: Some(command.description),
                    value: Some(command.name.clone()),
                    label: command.name,
                });
                let picked = Above::pick(" Command ", choices.collect(), Purpose::Command);
                self.show(picked);
            }
            Answer::NotSent { text, error } => {
                let why = format!("{MAYBE_LOST}: {error}");
                let mut lines = vec![why.clone(), String::new()];
                lines.extend(text.lines().map(str::to_owned));
                self.complain(why);
                self.show(Above::note(UNSENT_TITLE, lines, Some(text)));
            }
        }
    }

    // A new thread

    fn begin(&mut self, project: Option<String>) {
        self.form = Some(Compose::new(project));
        self.forms += 1;
        self.said = None;
        self.route();
    }

    /// Asks where the message of the form goes.
    fn route(&mut self) {
        let question = self.form.as_ref().map(Compose::question);
        if let Some(message) = question {
            self.ask_route(message, false);
        }
    }

    fn ask_route(&mut self, message: Message, starts: bool) {
        self.asked += 1;
        let (asked, tell) = (self.asked, self.tell.clone());
        let message = Box::new(message);
        let request = ask::RouteMessage { message };
        self.daemon.ask(request, move |route| {
            tell.send(Answer::Routed {
                asked,
                route: route.map_err(|error| error.to_string()),
                starts,
            });
        });
    }

    fn routed(&mut self, asked: u64, route: Result<Route, String>, starts: bool) {
        let Some(form) = self.form.as_mut().filter(|_| asked == self.asked) else {
            return;
        };
        let route = match route {
            Ok(route) => route,
            Err(error) => {
                form.not_routed(error);
                return;
            }
        };
        form.take_route(route.clone());
        if starts {
            let thread = form.thread(route);
            return self.start(thread);
        }
        if let Some(machine) = form.needs_copy().map(str::to_owned) {
            self.plan_copy(machine, None);
        }
    }

    /// Asks what a copy of the form's project would send, once per project.
    fn plan_copy(&mut self, machine: String, from: Option<String>) {
        let form = self.form.as_mut();
        let Some(project) = form.and_then(|form| form.asks_plan(&machine)) else {
            return;
        };
        let request = ask::PlanCopy {
            project: project.clone(),
            to: machine.clone(),
            from,
        };
        let tell = self.tell.clone();
        self.daemon.ask(request, move |plan| {
            tell.send(Answer::Planned {
                project,
                machine,
                plan: plan.map_err(|error| error.to_string()),
            });
        });
    }

    fn planned(&mut self, project: String, machine: String, plan: Result<CopyPlan, String>) {
        let Some(form) = &mut self.form else {
            // The thread was started before this was known.
            let awaited = self.awaited.as_deref();
            let is_its_copy = awaited.is_some_and(|id| {
                let thread = self.world.thread(id);
                thread.is_none_or(|thread| thread.machine == machine)
            });
            if let Ok(plan) = plan
                && is_its_copy
            {
                self.warn(&plan.warnings);
            }
            return;
        };
        form.take_plan(project, machine, plan);
        if let Some(Above::Pick {
            picker,
            purpose: Purpose::Machine,
        }) = &mut self.above
        {
            picker.replace_items(form.machines());
        }
        // It may have failed for a machine that is not the chosen one.
        if let Some(machine) = form.needs_copy().map(str::to_owned) {
            self.plan_copy(machine, None);
        }
    }

    fn warn(&mut self, warnings: &[String]) {
        if !warnings.is_empty() {
            self.say(format!("! {}", warnings.join("; ")));
        }
    }

    fn start(&mut self, thread: NewThread) {
        if let Some(form) = &mut self.form {
            form.starting = true;
        }
        if let Some(machine) = thread.machine.clone() {
            self.plan_copy(machine, thread.from.clone());
        }
        let (thread, form, tell) = (Box::new(thread), self.forms, self.tell.clone());
        let request = ask::StartThread {
            thread: thread.clone(),
        };
        self.daemon.ask(request, move |started| {
            tell.send(match started {
                Ok(StartedThread { thread, .. }) => Answer::Started { form, thread },
                Err(error) => Answer::NotStarted {
                    form,
                    thread,
                    error,
                },
            });
        });
    }

    fn not_started(&mut self, form: u64, mut thread: Box<NewThread>, error: ClientError) {
        let Some(form) = self.form.as_mut().filter(|_| form == self.forms) else {
            return self.complain(format!("{LEFT_FAILED}: {error}"));
        };
        form.starting = false;
        let ClientError::Daemon(error) = error else {
            form.problem = Some(error.to_string());
            return;
        };
        let to = thread.machine.clone().unwrap_or_default();
        match Failure::of(&error) {
            Some(Failure::Confirm(plan)) => {
                thread.confirmed = true;
                let text = plan_text(&self.world, &plan, &to);
                self.above = Some(Above::Confirm {
                    title: " Copy the project first? ",
                    text,
                    deed: Deed::Start(thread),
                });
            }
            Some(Failure::PrimaryOffline(copies)) => {
                let choices = sources(&self.world, &copies.unwrap_or_default(), &to);
                form.problem = Some(error.message);
                if !choices.is_empty() {
                    let purpose = Purpose::SourceOfThread(thread);
                    self.above = Some(Above::pick(SOURCES, choices, purpose));
                }
            }
            _ => form.problem = Some(error.message),
        }
    }

    fn choose_field(&mut self, field: Field) {
        if field == Field::Machine {
            let target = self.form.as_ref().and_then(Compose::copy_target);
            if let Some(machine) = target.map(str::to_owned) {
                self.plan_copy(machine, None);
            }
        }
        let Some(form) = &self.form else {
            return;
        };
        let (title, choices, purpose) = match field {
            Field::Message => return,
            Field::Project => (
                " Project ",
                compose::projects(&self.world),
                Purpose::Project,
            ),
            Field::Machine => (" Machine ", form.machines(), Purpose::Machine),
            Field::Model => {
                self.ask_models(false);
                // A worker may have to start for the answer, and the user types meanwhile.
                (" Model ", compose::models(Vec::new()), Purpose::Model)
            }
        };
        self.above = Some(Above::pick(title, choices, purpose));
    }

    fn ask_models(&mut self, refresh: bool) {
        let machine = self.form.as_ref().and_then(Compose::machine);
        let machine = machine.map(str::to_owned);
        self.say(match refresh {
            true => ASKING_MODELS_AGAIN,
            false => ASKING_MODELS,
        });
        let request = ask::ListModels {
            machine: machine.clone(),
            refresh,
        };
        self.ask(request, |models| Answer::Models { machine, models });
    }

    // Projects

    fn copy(&self, project: String, to: String, from: Option<String>) {
        let request = ask::PlanCopy {
            project: project.clone(),
            to: to.clone(),
            from,
        };
        let tell = self.tell.clone();
        self.daemon.ask(request, move |plan| {
            tell.send(Answer::Copy { project, to, plan });
        });
    }

    fn copy_planned(&mut self, project: String, to: String, plan: Result<CopyPlan, ClientError>) {
        match plan {
            Ok(plan) => {
                let request = Request::StartCopy {
                    project,
                    to: to.clone(),
                    from: Some(plan.from.clone()),
                };
                let done = format!("Copying to {}", self.world.machine(&to));
                if plan.confirm.is_none() {
                    if !plan.warnings.is_empty() {
                        let text = plan_text(&self.world, &plan, &to);
                        self.show(Above::note(" Copying ", text, None));
                    }
                    return self.send(request, done);
                }
                let text = plan_text(&self.world, &plan, &to);
                self.show(Above::Confirm {
                    title: " Copy it? ",
                    text,
                    deed: Deed::Send { request, done },
                });
            }
            Err(ClientError::Daemon(error))
                if matches!(Failure::of(&error), Some(Failure::PrimaryOffline(_))) =>
            {
                let known = self.world.project(&project);
                let copies = known.map_or(&[][..], |known| &known.copies);
                let choices = sources(&self.world, copies, &to);
                if choices.is_empty() {
                    return self.complain(format!("{}; {NO_COPIES}", error.message));
                }
                self.complain(error.message);
                let purpose = Purpose::SourceOfCopy { project, to };
                self.show(Above::pick(SOURCES, choices, purpose));
            }
            Err(error) => self.complain(error.to_string()),
        }
    }

    fn project_key(&mut self, key: char) {
        let world = Arc::clone(&self.world);
        let spots = views::spots(&world);
        let spot = spots.get(self.selected()).copied();
        if key == 'a' {
            let folder = self.cwd.display().to_string();
            let hint = "A folder of this machine";
            self.above = Some(Above::prompt(
                " Add a project ".to_owned(),
                hint,
                folder,
                Wanted::Folder,
            ));
            return;
        }
        let Some(spot) = spot else {
            return;
        };
        let project = spot.project();
        let id = project.id.clone();
        match (key, spot) {
            ('c', Spot::Copy(_, copy)) if project.missing.contains(&copy.place.machine) => {
                self.copy(id, copy.place.machine.clone(), None);
            }
            ('c', Spot::Copy(..)) => self.say(COPY_IS_THERE),
            ('c', Spot::Coming(_, machine)) => self.copy(id, machine.to_owned(), None),
            ('c', _) => {
                let has = |machine: &str| {
                    let mut copies = project.copies.iter();
                    project.primary.machine == *machine
                        || copies.any(|copy| copy.place.machine == *machine)
                };
                let nodes = world.nodes.iter();
                let choices: Vec<Choice> = nodes
                    .filter(|node| node.online && !node.client_only && !has(&node.id))
                    .map(|node| Choice {
                        label: node.name.clone(),
                        detail: None,
                        value: Some(node.id.clone()),
                    })
                    .collect();
                if choices.is_empty() {
                    return self.say(NOWHERE_TO_COPY);
                }
                let purpose = Purpose::CopyTo { project: id };
                self.above = Some(Above::pick(" Copy to ", choices, purpose));
            }
            ('p', Spot::Copy(_, copy)) => {
                let machine = copy.place.machine.clone();
                let name = world.machine(&machine);
                self.above = Some(Above::Confirm {
                    title: " Make it the primary? ",
                    text: vec![
                        format!("{name}:{}", copy.place.path),
                        format!(
                            "New threads and copies of {} start from there. The folder on {} becomes a copy and stays as it is.",
                            project.name,
                            world.machine(&project.primary.machine)
                        ),
                    ],
                    deed: Deed::Send {
                        done: format!("{name} has the primary of {}", project.name),
                        request: Request::MakePrimary {
                            project: id,
                            machine,
                        },
                    },
                });
            }
            ('p', _) => self.say("Select a copy to make it the primary"),
            ('l', _) => self.ask_where(project),
            ('x', Spot::Project(_)) => {
                self.above = Some(Above::Confirm {
                    title: " Forget the project? ",
                    text: vec![
                        project.name.clone(),
                        "Every folder stays where it is, on all machines.".to_owned(),
                    ],
                    deed: Deed::Send {
                        request: Request::RemoveProject { project: id },
                        done: format!("Forgot {}", project.name),
                    },
                });
            }
            ('x', Spot::Copy(_, copy)) => {
                let machine = world.machine(&copy.place.machine);
                let fate = if copy.created_by_ukai {
                    "This folder and everything in it is deleted."
                } else {
                    "ukai did not make this folder, so it stays."
                };
                self.above = Some(Above::Confirm {
                    title: " Remove the copy? ",
                    text: vec![format!("{machine}:{}", copy.place.path), fate.to_owned()],
                    deed: Deed::Send {
                        request: Request::RemoveCopy {
                            project: id,
                            machine: copy.place.machine.clone(),
                            path: copy.place.path.clone(),
                        },
                        done: format!("Removed the copy on {machine}"),
                    },
                });
            }
            ('x', Spot::Primary(_)) => self.say(REMOVE_PRIMARY),
            _ => {}
        }
    }

    // Machines and plugins

    fn ask_impact(&mut self, node: String, decided: Decided) {
        let request = ask::RevocationImpactOf {
            node: node.clone(),
            keep_nodes: decided.kept.clone(),
            decline_revocations: decided.declined.clone(),
        };
        self.ask(request, move |impact| Answer::Impact {
            node,
            decided,
            impact,
        });
    }

    fn confirm_revocation(&mut self, node: String, decided: &Decided, impact: &RevocationImpact) {
        let world = &self.world;
        let name = world.machine(&node).to_owned();
        let done = format!("Revoked {name}");
        let fate = |id: &String, was_let_in: bool| Fate {
            node: id.clone(),
            name: world.machine(id).to_owned(),
            was_let_in,
            kept: !was_let_in,
        };
        let let_in = impact.introduced.iter().map(|id| fate(id, true));
        let revoked = impact.revoked.iter().map(|id| fate(id, false));
        let fates: Vec<Fate> = let_in.chain(revoked).collect();
        if let Some(Above::Revoke { revocation, .. }) = &mut self.above
            && revocation.node() == node
        {
            return revocation.update(decided, fates);
        }
        if *decided != Decided::default() {
            // The question was taken back meanwhile.
            return;
        }
        if !fates.is_empty() {
            let revocation = Revocation::new(node, &name, fates);
            return self.show(Above::Revoke { revocation, done });
        }
        let text = vec![name, REVOKE_HELP.to_owned()];
        self.show(Above::Confirm {
            title: " Revoke this machine? ",
            text,
            deed: Deed::Send {
                request: Request::RevokeNode {
                    node,
                    keep_nodes: Vec::new(),
                    decline_revocations: Vec::new(),
                },
                done,
            },
        });
    }

    fn machine_key(&mut self, key: char) {
        match key {
            't' => self.ask(ask::CreateTicket {}, Answer::Ticket),
            'p' => {
                self.say("Asking for a way to reach this machine...");
                self.ask(ask::InvitePhone {}, Answer::Invitation);
            }
            'e' => {
                self.above = Some(Above::prompt(
                    " Join your other machines ".to_owned(),
                    "The ticket that one of them printed",
                    String::new(),
                    Wanted::Ticket,
                ));
            }
            'r' => {
                let Some(node) = self.world.nodes.get(self.selected()) else {
                    return;
                };
                if node.this {
                    return self.say("Revoke this machine from another one");
                }
                self.ask_impact(node.id.clone(), Decided::default());
            }
            _ => {}
        }
    }

    fn plugin_key(&mut self, key: char) {
        match key {
            'r' => self.send(Request::ReloadPlugins {}, "Reloaded".to_owned()),
            'c' => self.ask(ask::ListCommands {}, Answer::Commands),
            'f' => {
                let Some(entry) = self.world.plugins.entries.get(self.selected()) else {
                    return;
                };
                if entry.state != EntryState::Quarantined {
                    return self.say("Only an entry that could not clean up is released");
                }
                let entry = entry.path.clone();
                self.above = Some(Above::Confirm {
                    title: " Let go of the entry? ",
                    text: vec![
                        entry.clone(),
                        "It could not clean up. It stays off until its source or ukai.luau changes."
                            .to_owned(),
                        "Without your own spawner no worker starts.".to_owned(),
                    ],
                    deed: Deed::Send {
                        done: format!("Released {entry}"),
                        request: Request::ForceRelease { entry },
                    },
                });
            }
            _ => {}
        }
    }

    // Threads

    fn thread_key(&mut self, key: char) {
        if key == 'n' {
            return self.begin(self.project_here());
        }
        if key == 'a' {
            if let Some(folder) = self.unknown_folder() {
                let path = folder.display().to_string();
                let done = format!("{path} is a project now");
                let name = None;
                self.send(Request::AddProject { path, name }, done);
            }
            return;
        }
        let Some(thread) = self.world.threads.get(self.selected()).cloned() else {
            return;
        };
        let title = match thread.title.is_empty() {
            true => thread.id.clone(),
            false => thread.title.clone(),
        };
        let (machine, id) = (thread.machine.clone(), thread.id.clone());
        match key {
            'm' => {
                self.above = Some(Above::prompt(
                    " Message ".to_owned(),
                    "It goes to the thread without opening it",
                    String::new(),
                    Wanted::Message {
                        machine,
                        thread: id,
                    },
                ));
            }
            's' => {
                let request = Request::StopThread {
                    machine,
                    thread: id,
                };
                self.above = Some(Above::Confirm {
                    title: " Stop the thread? ",
                    text: vec![
                        title,
                        "What it does now is cut off, jobs in the background too.".into(),
                        "The next message goes on from there.".into(),
                    ],
                    deed: Deed::Send {
                        request,
                        done: "Stopped".to_owned(),
                    },
                });
            }
            'd' => {
                let request = Request::DeleteThread {
                    machine,
                    thread: id,
                };
                self.above = Some(Above::Confirm {
                    title: " Delete the thread? ",
                    text: vec![
                        title,
                        "Everything that was said in it is gone for good. The files it worked on stay."
                            .into(),
                    ],
                    deed: Deed::Send {
                        request,
                        done: "Deleted".to_owned(),
                    },
                });
            }
            _ => {}
        }
    }

    /// The project that has this folder on this machine.
    fn project_here(&self) -> Option<String> {
        let this = &self.world.this()?.id;
        let mut found: Option<(usize, &str)> = None;
        for project in &self.world.projects {
            let copies = project.copies.iter().map(|copy| &copy.place);
            for place in copies.chain([&project.primary]) {
                let depth = Path::new(&place.path).components().count();
                let is_here = place.machine == *this && self.cwd.starts_with(&place.path);
                if is_here && found.is_none_or(|(deepest, _)| depth > deepest) {
                    found = Some((depth, &project.id));
                }
            }
        }
        found.map(|(_, project)| project.to_owned())
    }

    /// This folder, if it could be a project and is in none.
    fn unknown_folder(&self) -> Option<&Path> {
        let is_known = !matches!(self.world.contact, Contact::Up) || self.project_here().is_some();
        let is_home = env::home_dir().is_some_and(|home| home.starts_with(&self.cwd));
        (!is_known && !is_home).then_some(self.cwd.as_path())
    }

    // Keys

    pub(super) fn handle(&mut self, event: Event) -> Option<Go> {
        match event {
            Event::Key(key) if key.kind == KeyEventKind::Press => return self.handle_key(key),
            Event::Paste(text) => match (&mut self.above, &mut self.form) {
                (Some(Above::Prompt { text: input, .. }), _) => {
                    input.insert_text(text.lines().next().unwrap_or_default());
                }
                (Some(Above::Pick { picker, .. }), _) => {
                    picker.handle_paste(&text);
                }
                (None, Some(form)) => {
                    let wish = form.paste(&text, &self.world);
                    self.grant(wish);
                }
                _ => {}
            },
            Event::Mouse(mouse) if self.above.is_none() && self.reader.is_some() => {
                let rows = match mouse.kind {
                    MouseEventKind::ScrollUp => -WHEEL_ROWS,
                    MouseEventKind::ScrollDown => WHEEL_ROWS,
                    _ => 0,
                };
                if let Some(reader) = &mut self.reader {
                    reader.scroll(rows as i32);
                }
            }
            Event::Mouse(mouse) if self.above.is_none() && self.form.is_none() => {
                let position = Position::new(mouse.column, mouse.row);
                self.handle_mouse(mouse.kind, position);
            }
            _ => {}
        }
        None
    }

    fn handle_mouse(&mut self, kind: MouseEventKind, position: Position) {
        let len = views::keys(&self.world, self.tab).len();
        match kind {
            MouseEventKind::ScrollUp => self.list().step(-WHEEL_ROWS, len),
            MouseEventKind::ScrollDown => self.list().step(WHEEL_ROWS, len),
            MouseEventKind::Down(MouseButton::Left) => {
                if let Some(at) = self.tabs.iter().position(|tab| tab.contains(position)) {
                    self.tab = Tab::ALL[at];
                } else if self.list().click(position, len) == Some(true) {
                    self.enter();
                }
            }
            _ => {}
        }
    }

    fn handle_key(&mut self, key: KeyEvent) -> Option<Go> {
        let quits = key.code == KeyCode::Char('c') && is_ctrl(&key);
        if key.code == KeyCode::Char('z') && is_ctrl(&key) {
            return Some(Go::Suspend);
        }
        if self.above.is_some() {
            self.handle_above(key, quits);
            return None;
        }
        if !matches!(self.world.contact, Contact::Up) {
            return (quits || key.code == KeyCode::Char('q')).then_some(Go::Quit);
        }
        if self.opening.is_some() || self.awaited.is_some() {
            if quits || key.code == KeyCode::Esc {
                self.opening = None;
                self.awaited = None;
            }
            return None;
        }
        if let Some(form) = &mut self.form {
            if quits {
                self.form = None;
                return None;
            }
            let wish = form.handle_key(key, &self.world);
            self.grant(wish);
            return None;
        }
        if self.reader.is_some() {
            if quits {
                self.reader = None;
            } else {
                self.reader_key(key);
            }
            return None;
        }
        self.said = None;
        let shortcut = is_ctrl(&key) || is_alt(&key);
        let len = views::keys(&self.world, self.tab).len();
        if self.list().handle_key(key, len) {
            return None;
        }
        match key.code {
            _ if quits => return Some(Go::Quit),
            KeyCode::Char('q') => return Some(Go::Quit),
            KeyCode::Tab | KeyCode::Right => self.tab = self.tab.step(1),
            KeyCode::BackTab | KeyCode::Left => self.tab = self.tab.step(Tab::ALL.len() - 1),
            KeyCode::Char(digit @ '1'..='4') => {
                self.tab = Tab::ALL[digit as usize - '1' as usize];
            }
            KeyCode::Enter => self.enter(),
            KeyCode::Char(key) if !shortcut => match self.tab {
                Tab::Threads => self.thread_key(key),
                Tab::Projects => self.project_key(key),
                Tab::Machines => self.machine_key(key),
                Tab::Plugins => self.plugin_key(key),
            },
            _ => {}
        }
        None
    }

    fn enter(&mut self) {
        match self.tab {
            Tab::Threads => {
                let thread = self.world.threads.get(self.selected());
                self.awaited = thread.map(|thread| thread.id.clone());
                self.open_awaited();
            }
            Tab::Plugins => {
                let Some(entry) = self.world.plugins.entries.get(self.selected()) else {
                    return;
                };
                let mut text = vec![format!("runs {}", entry.package)];
                match &entry.diagnostic {
                    Some(diagnostic) => text.extend(diagnostic.lines().map(str::to_owned)),
                    None => text.push("Nothing is wrong with it.".to_owned()),
                }
                let title = format!(" {} ", entry.path);
                self.note(title, text, None);
            }
            Tab::Projects | Tab::Machines => {}
        }
    }

    fn grant(&mut self, wish: Option<Wish>) {
        match wish {
            Some(Wish::Route(message)) => self.ask_route(message, false),
            Some(Wish::Start(message)) => self.ask_route(message, true),
            Some(Wish::Choose(field)) => self.choose_field(field),
            Some(Wish::Leave) => self.form = None,
            None => {}
        }
    }

    fn handle_above(&mut self, key: KeyEvent, quits: bool) {
        let closes = quits || key.code == KeyCode::Esc;
        match self.above.take() {
            Some(
                above @ Above::Pick {
                    purpose: Purpose::Model,
                    ..
                },
            ) if key::REFRESH.matches(key) => {
                self.above = Some(above);
                self.ask_models(true);
            }
            Some(Above::Pick {
                mut picker,
                purpose,
            }) => match picker.handle_key(key) {
                PickerAction::Select(choice) => self.chosen(purpose, choice.value),
                PickerAction::Close => {}
                _ if quits => {}
                _ => self.above = Some(Above::Pick { picker, purpose }),
            },
            _ if closes => {}
            Some(Above::Revoke {
                mut revocation,
                done,
            }) => {
                if key.code == KeyCode::Enter && !revocation.is_outdated() {
                    return self.send(revocation.request(), done);
                }
                if key.code != KeyCode::Enter && revocation.handle_key(key) {
                    self.ask_impact(revocation.node().to_owned(), revocation.decided());
                }
                self.above = Some(Above::Revoke { revocation, done });
            }
            Some(Above::Confirm { title, text, deed }) => match key.code {
                KeyCode::Enter | KeyCode::Char('y') => self.perform(deed),
                KeyCode::Char('n') => {}
                _ => self.above = Some(Above::Confirm { title, text, deed }),
            },
            Some(Above::Code { text, opens }) => {
                if key.code == KeyCode::Char('c') {
                    match self.clipboard.copy_text(&text) {
                        Ok(_) => self.say("Copied"),
                        Err(error) => self.complain(error),
                    }
                    self.above = Some(Above::Code { text, opens });
                }
            }
            Some(Above::Note {
                title,
                text,
                copies,
            }) => {
                if let Some(copied) = copies.as_ref().filter(|_| key.code == KeyCode::Char('c')) {
                    match self.clipboard.copy_text(copied) {
                        Ok(_) => self.say("Copied"),
                        Err(error) => self.complain(error),
                    }
                }
                if key.code != KeyCode::Enter {
                    self.note(title, text, copies);
                }
            }
            Some(Above::Prompt {
                title,
                hint,
                mut text,
                wanted,
            }) => {
                if key.code == KeyCode::Enter {
                    return self.wanted(wanted, text.value().trim().to_owned());
                }
                text.handle_key(key);
                self.above = Some(Above::Prompt {
                    title,
                    hint,
                    text,
                    wanted,
                });
            }
            None => {}
        }
    }

    fn perform(&mut self, deed: Deed) {
        match deed {
            Deed::Send { request, done } => self.send(request, done),
            Deed::Start(thread) => self.start(*thread),
        }
    }

    fn chosen(&mut self, purpose: Purpose, value: Option<String>) {
        let field = match purpose {
            Purpose::Project => Field::Project,
            Purpose::Machine => Field::Machine,
            Purpose::Model => Field::Model,
            Purpose::SourceOfThread(mut thread) => {
                thread.from = value;
                if let Some(form) = &mut self.form {
                    form.forget_plan();
                }
                return self.start(*thread);
            }
            Purpose::SourceOfCopy { project, to } => return self.copy(project, to, value),
            Purpose::CopyTo { project } => {
                return self.copy(project, value.unwrap_or_default(), None);
            }
            Purpose::Command => {
                let command = value.unwrap_or_default();
                self.above = Some(Above::prompt(
                    format!(" {command} "),
                    "Its arguments, if it takes any",
                    String::new(),
                    Wanted::Arguments { command },
                ));
                return;
            }
        };
        self.said = None;
        let question = self
            .form
            .as_mut()
            .and_then(|form| form.choose(field, value));
        if let Some(message) = question {
            self.ask_route(message, false);
        }
    }

    fn wanted(&mut self, wanted: Wanted, text: String) {
        if text.is_empty() && !matches!(wanted, Wanted::Arguments { .. }) {
            return;
        }
        let (request, done) = match wanted {
            Wanted::Message { machine, thread } => return self.message(machine, thread, text),
            Wanted::Folder => {
                let path = self.cwd.join(text).display().to_string();
                let done = format!("{path} is a project now");
                (Request::AddProject { path, name: None }, done)
            }
            Wanted::MovedTo { project } => {
                let done = format!("The primary is at {text}");
                let request = Request::RelocatePrimary {
                    project,
                    path: text,
                };
                (request, done)
            }
            Wanted::Ticket => (
                Request::Enroll { ticket: text },
                "This machine is one of yours now".to_owned(),
            ),
            Wanted::Arguments { command } => {
                let title = format!(" {command} ");
                let request = ask::RunCommand {
                    name: command,
                    arguments: text,
                };
                return self.ask(request, move |shown| match shown {
                    Some(text) => Answer::Note {
                        title,
                        text: text.lines().map(str::to_owned).collect(),
                    },
                    None => Answer::Done("Done".to_owned()),
                });
            }
        };
        self.send(request, done);
    }

    // Drawing

    pub(super) fn draw(&mut self, frame: &mut Frame) {
        let t = theme::current();
        let area = frame.area();
        frame.render_widget(Block::default().style(Style::new().bg(t.background)), area);
        let [head, _, body, said, hints] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .areas(area);
        self.draw_head(frame, head);
        let shown = self.draw_body(frame, body.inner(Margin::new(1, 0)));
        if let Some((text, is_bad)) = &self.said {
            let style = if *is_bad { t.error } else { t.item_desc };
            let text = format!(" {}", text.replace('\n', " "));
            let text = ellipsize_end(&text, usize::from(said.width), ELLIPSIS).into_owned();
            let line = Line::styled(text, style);
            frame.render_widget(Paragraph::new(line), said);
        }
        frame.render_widget(Paragraph::new(hint_line(shown)), hints);
        if let Some(above) = &mut self.above {
            above.draw(frame, area);
        }
    }

    fn draw_head(&mut self, frame: &mut Frame, area: Rect) {
        let t = theme::current();
        let mut spans = vec![Span::styled(TITLE, t.accent), Span::raw(" ")];
        let mut x = area.x + TITLE.len() as u16 + 1;
        self.tabs.clear();
        for tab in Tab::ALL {
            let label = format!(" {} ", tab.name());
            let width = label.width() as u16;
            self.tabs
                .push(Rect::new(x, area.y, width, 1).intersection(area));
            x += width + 1;
            let style = if tab == self.tab && self.form.is_none() {
                t.item_selected
            } else {
                t.item_desc
            };
            spans.extend([Span::styled(label, style), Span::raw(" ")]);
        }
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
        let name = self.world.this().map(|node| format!("{} ", node.name));
        let name = name.filter(|name| usize::from(area.right().saturating_sub(x)) > name.width());
        if let Some(name) = name {
            let name = Line::styled(name, t.tool_dim).right_aligned();
            frame.render_widget(Paragraph::new(name), area);
        }
    }

    /// Answers which keys there are.
    fn draw_body(
        &mut self,
        frame: &mut Frame,
        area: Rect,
    ) -> &'static [(&'static str, &'static str)] {
        let t = theme::current();
        let world = Arc::clone(&self.world);
        match &world.contact {
            Contact::Up => {}
            Contact::Looking => {
                page(frame, area, LOOKING, &[]);
                return LEAVE_HINTS;
            }
            Contact::None(reason) => {
                page(frame, area, NO_DAEMON, &[&capital(reason), GOES_ON]);
                return LEAVE_HINTS;
            }
            Contact::Lost { since, reason } => {
                let since = format!("For {} s now: {reason}.", since.elapsed().as_secs());
                let text = [since.as_str(), THREADS_WAIT, START_AGAIN, GOES_ON];
                page(frame, area, DAEMON_LOST, &text);
                return LEAVE_HINTS;
            }
        }
        if let Some(opening) = &self.opening {
            let place = world.place_of(&opening.thread);
            page(frame, area, "Opening the thread...", &[&place]);
            return OPEN_HINTS;
        }
        if let Some(id) = &self.awaited {
            let thread = world.thread(id);
            let state = thread.map(|thread| {
                let copied = match thread.state {
                    ThreadState::Copying { bytes, total } => {
                        format!(", {} of {}", format_size(bytes), format_size(total))
                    }
                    _ => String::new(),
                };
                format!("{}{copied}", views::state_of(thread).1)
            });
            let place = thread.map(|thread| world.place_of(thread));
            let text = [place.unwrap_or_default(), state.unwrap_or_default()];
            let help = "It opens once the copy is there. The thread goes on without this screen.";
            page(
                frame,
                area,
                "Starting the thread",
                &[&text[0], &text[1], help],
            );
            return OPEN_HINTS;
        }
        if let Some(form) = &mut self.form {
            form.draw(frame, area, &world);
            return FORM_HINTS;
        }
        if let Some(reader) = &mut self.reader {
            reader.draw(frame, area, &world);
            return reader::HINTS;
        }
        let mut notes: Vec<Line> = Vec::new();
        if let Some(warning) = &world.warning {
            notes.push(Line::styled(format!("! {warning}"), t.todo_in_progress));
        }
        if self.tab == Tab::Plugins
            && let Some(problem) = &world.plugins.problem
        {
            let problem = problem.lines().next().unwrap_or_default();
            notes.push(Line::styled(
                format!("! ukai.luau does not run as it is now: {problem}"),
                t.error,
            ));
        }
        if self.tab == Tab::Threads
            && let Some(folder) = self.unknown_folder()
        {
            notes.push(Line::styled(
                format!("{} {NOT_A_PROJECT}", folder.display()),
                t.tool_dim,
            ));
        }
        let notes = Paragraph::new(notes).wrap(Wrap { trim: false });
        let height = notes.line_count(area.width) as u16;
        let about = (self.tab == Tab::Projects)
            .then(|| views::about_folder(&world, self.selected()))
            .flatten();
        let about = Paragraph::new(about.unwrap_or_default())
            .style(t.item_desc)
            .wrap(Wrap { trim: false });
        let about_height = match self.tab {
            Tab::Projects => about.line_count(area.width) as u16,
            _ => 0,
        };
        let [above, list, below] = Layout::vertical([
            Constraint::Length(height),
            Constraint::Min(1),
            Constraint::Length(about_height),
        ])
        .areas(area);
        frame.render_widget(notes, above);
        frame.render_widget(about, below);
        let len = views::keys(&world, self.tab).len();
        let rows = views::rows(&world, self.tab, Rows::row_width(list, len));
        if rows.is_empty() || (self.tab == Tab::Machines && rows.len() == 1) {
            let foot = Rect {
                y: list.y.saturating_add(rows.len() as u16 + 1),
                height: 1,
                ..list
            };
            let empty = Line::styled(self.tab.empty(), t.tool_dim);
            frame.render_widget(Paragraph::new(empty), foot.intersection(list));
        }
        self.list().draw(frame, list, rows);
        self.tab.hints()
    }
}

const SOURCES: &str = " Copy from another copy? It may be older or differ ";

fn sources(world: &World, copies: &[CopyInfo], to: &str) -> Vec<Choice> {
    let others = copies.iter().filter(|copy| copy.place.machine != to);
    others
        .map(|copy| Choice {
            label: world.machine(&copy.place.machine).to_owned(),
            detail: Some(match world.is_online(&copy.place.machine) {
                true => format!("copied {}", date(copy.copied_at_ms)),
                false => "offline".to_owned(),
            }),
            value: Some(copy.place.machine.clone()),
        })
        .collect()
}

fn plan_text(world: &World, plan: &CopyPlan, to: &str) -> Vec<String> {
    let mut text = vec![
        format!(
            "{} files, {}, from {}",
            plan.files,
            format_size(plan.bytes),
            world.machine(&plan.from)
        ),
        format!("to {}:{}", world.machine(to), plan.path),
    ];
    text.extend(plan.warnings.iter().map(|warning| format!("! {warning}")));
    text.extend(plan.confirm.clone());
    text
}

fn capital(text: &str) -> String {
    let mut letters = text.chars();
    let first = letters.next().map(|first| first.to_uppercase().to_string());
    first.unwrap_or_default() + letters.as_str()
}

/// A few words in the middle of an empty screen.
fn page(frame: &mut Frame, area: Rect, title: &str, text: &[&str]) {
    let t = theme::current();
    let mut lines = vec![Line::styled(title.to_owned(), t.bold), Line::default()];
    let text = text.iter().filter(|line| !line.is_empty());
    lines.extend(text.map(|line| Line::styled((*line).to_owned(), t.item_desc)));
    let page = Paragraph::new(lines).centered().wrap(Wrap { trim: true });
    let [column] = Layout::horizontal([Constraint::Max(72)])
        .flex(Flex::Center)
        .areas(area);
    let height = page.line_count(column.width) as u16;
    let [middle] = Layout::vertical([Constraint::Length(height)])
        .flex(Flex::Center)
        .areas(column);
    frame.render_widget(page, middle);
}
