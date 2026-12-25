//! The screens around a thread: what they show, and what each key does.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{env, thread};

use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, MouseButton, MouseEventKind};
use futures_lite::future::{or, pending};
use makima_storage::{StateDir, now_millis};
use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Margin, Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};
use serde::de::DeserializeOwned;
use serde_json::Value;
use smol::Timer;
use ukai_core_host::view::{Contact, Project, ProjectCopy, StartQuestion, Thread, ThreadState};
use ukai_core_host::{Action, NewThreadAction, QuestionId, Raw, RevokeAction, SourceAnswer};
use ukai_protocol::{
    Asks, CommandInfo, CopyPlan, EntryState, Invitation, PluginsInfo, Request, ask,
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

use super::compose::{Compose, Field, Wish};
use super::daemon::Daemon;
use super::parts::{Above, Choice, Deed, Purpose, Revoking, Rows, Wanted, date, format_size};
use super::reader::{self, Reader};
use super::shell::{Away, Happened, NAMELESS, News, Shell};
use super::transcript::Said;
use super::views::{self, Spot, Tab};
use super::world::{Remedy, World};

const TITLE: &str = " ukai ";
const UNSENT_TITLE: &str = " What you sent ";
/// Ages are in minutes, the daemon may be gone for a while, and nobody tells when a plugin changed.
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
const SECOND_MS: u64 = 1_000;
const START_AGAIN: &str = "Start it again with `makima daemon`.";
const GOES_ON: &str = "This screen goes on by itself once there is one.";
const THREADS_WAIT: &str = "Its threads stopped with it, and go on when it runs again. Threads on other machines go on without it.";
pub(super) const ASKING_MODELS: &str = "Asking for the models...";
const UNUSABLE: &str = "ukai does not run here";
const NOT_A_PROJECT: &str = "is not a project yet. Press a to add it.";
const NOWHERE_TO_COPY: &str = "every machine that is online has this project already";
const COPY_IS_THERE: &str = "a copy is not kept in sync: ask a thread on it to pull";
const ALREADY_COMING: &str = "The copy is on its way";
const MAYBE_LOST: &str = "The message may not have arrived";
const NO_COPIES: &str = "no other machine has a copy to start from";
const REMOVE_PRIMARY: &str =
    "the primary is the project itself: make a copy primary first, or remove the project";

static NO_PLUGINS: PluginsInfo = PluginsInfo {
    entries: Vec::new(),
    problem: None,
};

/// What came of an errand.
pub(super) enum Answer {
    Done(String),
    Failed(String),
    Note {
        title: String,
        text: Vec<String>,
    },
    Invitation(Invitation),
    /// What was said in a thread whose folder is gone.
    Read {
        thread: Box<Thread>,
        said: Vec<Said>,
    },
    Copy {
        project: String,
        to: String,
        plan: Result<CopyPlan, String>,
    },
    Commands(Vec<CommandInfo>),
    Plugins(Result<PluginsInfo, String>),
    /// {text} is nowhere but here, unless only the answer got lost.
    NotSent {
        text: String,
        error: String,
    },
}

type Reply = Box<dyn FnOnce(Result<Raw, String>) -> Answer>;

/// Wakes the screen for what a thread found out.
#[derive(Clone)]
struct Bell(flume::Sender<()>);

impl Bell {
    fn ring(&self) {
        // One that rings already is enough.
        let _ = self.0.try_send(());
    }
}

struct Opening {
    thread: Thread,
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
    pub(super) thread: Thread,
    pub(super) opened: OpenedThread,
    pub(super) visit: Visit,
}

pub(super) struct Home {
    state: StateDir,
    /// Whoever has the core: this, or a task while a thread is on screen.
    shell: Option<Shell>,
    away: Option<Away>,
    world: Arc<World>,
    /// Who waits for an answer of the daemon.
    replies: BTreeMap<QuestionId, Reply>,
    /// Where the user started this.
    cwd: PathBuf,
    tab: Tab,
    lists: [Rows; Tab::ALL.len()],
    /// The core does not follow them, so they are asked for while they are on screen.
    plugins: Option<PluginsInfo>,
    plugins_asked: Option<Instant>,
    above: Option<Above>,
    /// Boxes of late answers, which wait until the user is done typing.
    held: VecDeque<Above>,
    form: Option<Compose>,
    reader: Option<Reader>,
    /// Opens once it can be: it may not be listed yet, or its project may still
    /// be on the way.
    awaited: Option<String>,
    opening: Option<Opening>,
    /// The last thing to say, and whether it is bad news.
    said: Option<(String, bool)>,
    clipboard: ClipboardState,
    tell: flume::Sender<Answer>,
    answers: flume::Receiver<Answer>,
    bell: Bell,
    rings: flume::Receiver<()>,
    /// Where the tabs are drawn.
    tabs: Vec<Rect>,
}

pub(super) enum Wake {
    Input(Event),
    InputGone,
    Core(News),
    Look,
}

impl Home {
    pub(super) fn new(state: StateDir, shell: Shell, cwd: PathBuf) -> Self {
        let (tell, answers) = flume::unbounded();
        let (bell, rings) = flume::bounded(1);
        Self {
            state,
            world: shell.world(),
            shell: Some(shell),
            away: None,
            replies: BTreeMap::new(),
            cwd,
            tab: Tab::default(),
            lists: Default::default(),
            plugins: None,
            plugins_asked: None,
            above: None,
            held: VecDeque::new(),
            form: None,
            reader: None,
            awaited: None,
            opening: None,
            said: None,
            clipboard: ClipboardState::new(),
            tell,
            answers,
            bell: Bell(bell),
            rings,
            tabs: Vec::new(),
        }
    }

    /// The threads go on, and what was typed is kept.
    pub(super) fn close(self) {
        if let Some(shell) = self.shell {
            shell.close();
        }
    }

    /// Resolves when there is something new, or something on screen moves.
    pub(super) async fn wake(&self, input: &flume::Receiver<Event>) -> Wake {
        let typed = async {
            let event = input.recv_async().await;
            event.map_or(Wake::InputGone, Wake::Input)
        };
        let core = async {
            match &self.shell {
                Some(shell) => Wake::Core(shell.heard().await),
                None => pending().await,
            }
        };
        let rung = async {
            match self.rings.recv_async().await {
                Ok(()) => Wake::Look,
                Err(_) => pending().await,
            }
        };
        let moves = async {
            let moving = views::is_moving(&self.world) || self.awaited.is_some();
            Timer::after(if moving { SPINNER_FRAME } else { REFRESH }).await;
            Wake::Look
        };
        or(typed, or(core, or(rung, moves))).await
    }

    pub(super) fn hear(&mut self, news: News) {
        if let Some(shell) = &mut self.shell {
            shell.hear(news);
        }
        self.follow_core();
    }

    /// What comes of it is on screen before the next key.
    fn act(&mut self, action: Action) {
        if let Some(shell) = &mut self.shell {
            shell.act(action);
        }
        self.follow_core();
    }

    fn follow_core(&mut self) {
        let Some(shell) = &mut self.shell else {
            return;
        };
        let (world, happened) = (shell.world(), shell.take_happened());
        if !Arc::ptr_eq(&world, &self.world) {
            self.follow(world);
        }
        for happened in happened {
            match happened {
                Happened::Notice(notice) => self.said = Some((notice.text, notice.is_error)),
                Happened::Started(thread) => self.awaited = Some(thread),
                Happened::Answer { question, answer } => {
                    if let Some(reply) = self.replies.remove(&question) {
                        self.take(reply(answer));
                    }
                }
            }
        }
        self.show_held();
    }

    fn plugins(&self) -> &PluginsInfo {
        self.plugins.as_ref().unwrap_or(&NO_PLUGINS)
    }

    fn follow_plugins(&mut self) {
        let is_fresh = self.plugins_asked.is_some_and(|at| at.elapsed() < REFRESH);
        if self.tab == Tab::Plugins && self.world.is_connected() && !is_fresh {
            self.plugins_asked = Some(Instant::now());
            self.ask(ask::ListPlugins {}, Answer::Plugins);
        }
    }

    /// How threads are reached.
    fn daemon(&self) -> Daemon {
        let this = self.world.this();
        Daemon {
            state: self.state.clone(),
            client: this.map_or_else(|| NAMELESS.to_owned(), |this| this.name.clone()),
        }
    }

    fn len(&self) -> usize {
        views::keys(&self.world, self.plugins(), self.tab).len()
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

    /// What the core asks goes first.
    fn show_held(&mut self) {
        if self.above.is_some() {
            return;
        }
        self.above = match &self.form {
            Some(Compose { form, .. }) => {
                let to = form.machine.as_deref().unwrap_or_default();
                let question = form.question.as_ref();
                question.map(|question| asked(&self.world, question, to))
            }
            None => match &self.world.revocation {
                Some(revocation) => Some(Above::Revoke(Revoking::new(revocation.clone()))),
                None => self.held.pop_front(),
            },
        };
    }

    fn say(&mut self, text: impl Into<String>) {
        self.said = Some((text.into(), false));
    }

    fn complain(&mut self, text: impl Into<String>) {
        self.said = Some((text.into(), true));
    }

    /// Takes all that came meanwhile.
    pub(super) fn catch_up(&mut self) -> Option<Go> {
        self.follow_core();
        self.follow_plugins();
        while let Ok(answer) = self.answers.try_recv() {
            self.take(answer);
        }
        self.show_held();
        self.open_awaited();
        self.go()
    }

    #[cfg(test)]
    pub(super) fn shell(&mut self) -> &mut Shell {
        self.shell.as_mut().expect("no thread is on screen")
    }

    #[cfg(test)]
    pub(super) fn selected_thread(&self) -> Option<&Thread> {
        self.world.threads.get(self.selected())
    }

    /// Every list keeps the selection on its row.
    pub(super) fn follow(&mut self, world: Arc<World>) {
        let plugins = self.plugins.as_ref().unwrap_or(&NO_PLUGINS);
        for (tab, list) in Tab::ALL.into_iter().zip(&mut self.lists) {
            let before = views::keys(&self.world, plugins, tab);
            list.follow(&before, &views::keys(&world, plugins, tab));
        }
        self.world = world;
        self.follow_reader();
        self.follow_form();
        self.follow_above();
    }

    fn follow_form(&mut self) {
        match (&self.world.form, &mut self.form) {
            (Some(form), Some(shown)) => shown.update(form),
            (Some(form), None) => self.form = Some(Compose::new(form.clone())),
            (None, Some(_)) => {
                self.form = None;
                self.above = None;
            }
            (None, None) => {}
        }
    }

    fn follow_above(&mut self) {
        match (&mut self.above, &self.form) {
            (Some(Above::Revoke(revoking)), _) => match &self.world.revocation {
                Some(revocation) => revoking.update(revocation),
                None => self.above = None,
            },
            (
                Some(Above::Pick {
                    picker,
                    purpose: Purpose::Field(field),
                }),
                Some(form),
            ) => {
                let items = form.items(*field, &self.world);
                if picker.items() != Some(items.as_slice()) {
                    picker.replace_items(items);
                }
            }
            _ => {}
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
        if thread.is_online && !thread.is_read_only {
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
                let (away, news) = self.shell.take()?.go_on_beside(thread.id.clone());
                self.away = Some(away);
                let (daemon, id) = (self.daemon(), thread.id.clone());
                let visit = Visit {
                    link,
                    place: self.world.place_of(&thread),
                    news,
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
    pub(super) fn come_back(&mut self, thread: &Thread, left: Left) {
        self.shell = self.away.take().map(Away::end);
        self.tab = Tab::Threads;
        self.follow_core();
        let keys = views::keys(&self.world, self.plugins(), Tab::Threads);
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

    fn open(&mut self, thread: Thread) {
        if !thread.is_online {
            let machine = self.world.machine(&thread.machine).to_owned();
            return self.complain(format!(
                "{machine} is offline, and the thread's history is there"
            ));
        }
        if thread.is_read_only {
            return self.read(thread);
        }
        let (tell, opened) = flume::bounded(1);
        let link = Arc::<Link>::default();
        let (daemon, bell) = (self.daemon(), self.bell.clone());
        let (known, connection) = (thread.clone(), Arc::clone(&link));
        let opens = move || {
            // Nobody waits for it when the user went back meanwhile.
            let _ = tell.send(daemon.open(&known, connection));
            bell.ring();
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
    fn read(&mut self, thread: Thread) {
        self.say(READING);
        let (daemon, tell, bell) = (self.daemon(), self.tell.clone(), self.bell.clone());
        let reads = move || {
            let _ = tell.send(match daemon.read(&thread) {
                Ok(said) => Answer::Read {
                    thread: Box::new(thread),
                    said,
                },
                Err(error) => Answer::Failed(error),
            });
            bell.ring();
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
        match (key.code, world.remedy(&reader.thread)) {
            (KeyCode::Esc | KeyCode::Char('q'), _) => self.reader = None,
            (KeyCode::Char('c'), Some(Remedy::CopyAgain(project))) => {
                self.copy(project.id.clone(), machine, None);
            }
            (KeyCode::Char('l'), Some(Remedy::Relocate(project))) => self.ask_where(project),
            _ => {}
        }
    }

    fn ask_where(&mut self, project: &Project) {
        let machine = self.world.machine(&project.machine);
        self.above = Some(Above::prompt(
            format!(" {} moved on {machine} ", project.name),
            "Its new folder there",
            project.path.clone(),
            Wanted::MovedTo {
                project: project.id.clone(),
            },
        ));
    }

    /// Asks the daemon, and says {done} or what went wrong.
    fn send(&mut self, request: Request, done: String) {
        self.ask::<Value>(request, move |answer| match answer {
            Ok(_) => Answer::Done(done),
            Err(error) => Answer::Failed(error),
        });
    }

    fn message(&mut self, machine: String, thread: String, text: String) {
        let request = ask::PromptThread {
            machine,
            thread,
            text: text.clone(),
        };
        self.ask(request, move |answer| match answer {
            Ok(()) => Answer::Done("Sent".to_owned()),
            Err(error) => Answer::NotSent { text, error },
        });
    }

    /// Asks the daemon for something to show.
    fn look_up<T: DeserializeOwned>(
        &mut self,
        request: impl Asks<T>,
        then: impl FnOnce(T) -> Answer + 'static,
    ) {
        self.ask(request, |answer| answer.map_or_else(Answer::Failed, then));
    }

    /// Asks through the core, which waits as long as it takes.
    fn ask<T: DeserializeOwned>(
        &mut self,
        request: impl Asks<T>,
        then: impl FnOnce(Result<T, String>) -> Answer + 'static,
    ) {
        let Some(shell) = &mut self.shell else {
            return;
        };
        let (method, params) = match wire(&request.into_request()) {
            Ok(wire) => wire,
            Err(error) => return self.complain(error.to_string()),
        };
        let question = shell.ask(method, params);
        let reply = move |answer: Result<Raw, String>| {
            let read = |answer: Raw| serde_json::from_str(answer.text());
            then(answer.and_then(|answer| read(answer).map_err(|error| error.to_string())))
        };
        self.replies.insert(question, Box::new(reply));
        self.follow_core();
    }

    pub(super) fn take(&mut self, answer: Answer) {
        match answer {
            Answer::Done(text) => self.say(text),
            Answer::Failed(text) => self.complain(text),
            Answer::Note { title, text } => self.show(Above::note(title, text, None)),
            Answer::Invitation(invitation) => {
                self.said = None;
                self.show(Above::Invite(invitation));
            }
            Answer::Read { thread, said } => {
                self.said = None;
                self.reader = Some(Reader::new(*thread, said));
                self.follow_reader();
            }
            Answer::Copy { project, to, plan } => self.copy_planned(project, to, plan),
            Answer::Plugins(Ok(plugins)) => {
                let list = &mut self.lists[Tab::Plugins.index()];
                let known = self.plugins.as_ref().unwrap_or(&NO_PLUGINS);
                let before = views::keys(&self.world, known, Tab::Plugins);
                list.follow(&before, &views::keys(&self.world, &plugins, Tab::Plugins));
                self.plugins = Some(plugins);
            }
            Answer::Plugins(Err(error)) => tracing::warn!(error, "the plugins are not known"),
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
        self.said = None;
        self.act(Action::NewThread(NewThreadAction::Open { project }));
    }

    fn choose_field(&mut self, field: Field) {
        let Some(form) = &self.form else {
            return;
        };
        let title = match field {
            Field::Message => return,
            Field::Project => " Project ",
            // Nobody knows them before the daemon said where the message goes.
            Field::Machine | Field::Model if form.form.machine.is_none() => return,
            Field::Machine => " Machine ",
            Field::Model => " Model ",
        };
        let choices = form.items(field, &self.world);
        self.above = Some(Above::pick(title, choices, Purpose::Field(field)));
        if field == Field::Model {
            // A worker may have to start for the answer, and the user types meanwhile.
            self.ask_models(false);
        }
    }

    fn ask_models(&mut self, refresh: bool) {
        self.act(Action::NewThread(NewThreadAction::Models { refresh }));
    }

    fn decide(&mut self, answer: SourceAnswer) {
        self.act(Action::NewThread(NewThreadAction::Answer(answer)));
    }

    /// Without {from}, the primary is the source.
    fn copy(&mut self, project: String, to: String, from: Option<String>) {
        let world = Arc::clone(&self.world);
        let known = world.project(&project).filter(|_| from.is_none());
        if let Some(known) = known.filter(|known| !world.is_online(&known.machine)) {
            let primary = world.machine(&known.machine);
            let reason = format!(
                "{primary} is offline, and has the primary of {}",
                known.name
            );
            let choices = sources(&world, &known.copies, &to);
            if choices.is_empty() {
                return self.complain(format!("{reason}; {NO_COPIES}"));
            }
            self.complain(reason);
            let purpose = Purpose::SourceOfCopy { project, to };
            return self.show(Above::pick(SOURCES, choices, purpose));
        }
        let request = ask::PlanCopy {
            project: project.clone(),
            to: to.clone(),
            from,
        };
        self.ask(request, |plan| Answer::Copy { project, to, plan });
    }

    fn copy_planned(&mut self, project: String, to: String, plan: Result<CopyPlan, String>) {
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
            Err(error) => self.complain(error),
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
            ('c', Spot::Copy(_, copy)) if project.missing.contains(&copy.machine) => {
                self.copy(id, copy.machine.clone(), None);
            }
            ('c', Spot::Copy(..)) => self.say(COPY_IS_THERE),
            ('c', Spot::Coming(..)) => self.say(ALREADY_COMING),
            ('c', _) => {
                let has = |machine: &str| {
                    let mut copies = project.copies.iter();
                    project.machine == *machine || copies.any(|copy| copy.machine == *machine)
                };
                let nodes = world.machines.iter();
                let choices: Vec<Choice> = nodes
                    .filter(|node| node.is_online && !node.is_client && !has(&node.id))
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
                let machine = copy.machine.clone();
                let name = world.machine(&machine);
                self.above = Some(Above::Confirm {
                    title: " Make it the primary? ",
                    text: vec![
                        format!("{name}:{}", copy.path),
                        format!(
                            "New threads and copies of {} start from there. The folder on {} becomes a copy and stays as it is.",
                            project.name,
                            world.machine(&project.machine)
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
                let machine = world.machine(&copy.machine);
                let fate = if copy.is_made_by_ukai {
                    "This folder and everything in it is deleted."
                } else {
                    "ukai did not make this folder, so it stays."
                };
                self.above = Some(Above::Confirm {
                    title: " Remove the copy? ",
                    text: vec![format!("{machine}:{}", copy.path), fate.to_owned()],
                    deed: Deed::Send {
                        request: Request::RemoveCopy {
                            project: id,
                            machine: copy.machine.clone(),
                            path: copy.path.clone(),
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

    fn machine_key(&mut self, key: char) {
        match key {
            'a' => {
                self.say("Asking for a way to reach this machine...");
                self.look_up(ask::Invite {}, Answer::Invitation);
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
                let Some(node) = self.world.machines.get(self.selected()) else {
                    return;
                };
                if node.answers {
                    return self.say("Revoke this machine from another one");
                }
                let machine = node.id.clone();
                self.act(Action::Revoke(RevokeAction::Open { machine }));
            }
            _ => {}
        }
    }

    fn plugin_key(&mut self, key: char) {
        match key {
            'r' => self.send(Request::ReloadPlugins {}, "Reloaded".to_owned()),
            'c' => self.look_up(ask::ListCommands {}, Answer::Commands),
            'f' => {
                let Some(entry) = self.plugins().entries.get(self.selected()) else {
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
            let copies = project
                .copies
                .iter()
                .map(|copy| (&copy.machine, &copy.path));
            for (machine, path) in copies.chain([(&project.machine, &project.path)]) {
                let depth = Path::new(path).components().count();
                let is_here = machine == this && self.cwd.starts_with(path);
                if is_here && found.is_none_or(|(deepest, _)| depth > deepest) {
                    found = Some((depth, &project.id));
                }
            }
        }
        found.map(|(_, project)| project.to_owned())
    }

    /// This folder, if it could be a project and is in none.
    fn unknown_folder(&self) -> Option<&Path> {
        let is_known = !self.world.is_connected() || self.project_here().is_some();
        let is_home = env::home_dir().is_some_and(|home| home.starts_with(&self.cwd));
        (!is_known && !is_home).then_some(self.cwd.as_path())
    }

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
                    let wish = form.paste(&text);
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
        let len = self.len();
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
        if !self.world.is_connected() {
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
            let wish = match quits {
                true => Some(Wish::Act(NewThreadAction::Close)),
                false => form.handle_key(key),
            };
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
        let len = self.len();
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
                let Some(entry) = self.plugins().entries.get(self.selected()) else {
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
            Some(Wish::Act(act)) => self.act(Action::NewThread(act)),
            Some(Wish::Choose(field)) => self.choose_field(field),
            None => {}
        }
    }

    fn handle_above(&mut self, key: KeyEvent, quits: bool) {
        let closes = quits || key.code == KeyCode::Esc;
        match self.above.take() {
            Some(
                above @ Above::Pick {
                    purpose: Purpose::Field(Field::Model),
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
                PickerAction::Close => self.refuse(&purpose),
                _ if quits => self.refuse(&purpose),
                _ => self.above = Some(Above::Pick { picker, purpose }),
            },
            Some(Above::Revoke(mut revoking)) => {
                let act = match closes {
                    true => Some(RevokeAction::Close),
                    false => revoking.handle_key(key),
                };
                self.above = Some(Above::Revoke(revoking));
                if let Some(act) = act {
                    self.act(Action::Revoke(act));
                }
            }
            Some(Above::Confirm {
                deed: Deed::CopyAndStart,
                ..
            }) if closes => self.decide(SourceAnswer::No),
            _ if closes => {}
            Some(Above::Confirm { title, text, deed }) => match key.code {
                KeyCode::Enter | KeyCode::Char('y') => self.perform(deed),
                KeyCode::Char('n') if deed == Deed::CopyAndStart => self.decide(SourceAnswer::No),
                KeyCode::Char('n') => {}
                _ => self.above = Some(Above::Confirm { title, text, deed }),
            },
            Some(Above::Invite(invitation)) => {
                if key.code == KeyCode::Char('c') {
                    match self.clipboard.copy_text(&invitation.command()) {
                        Ok(_) => self.say("Copied"),
                        Err(error) => self.complain(error),
                    }
                }
                if key.code != KeyCode::Enter {
                    self.above = Some(Above::Invite(invitation));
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
            Deed::CopyAndStart => self.decide(SourceAnswer::Copy),
        }
    }

    /// The user closed a list without a choice.
    fn refuse(&mut self, purpose: &Purpose) {
        if *purpose == Purpose::SourceOfThread {
            self.decide(SourceAnswer::No);
        }
    }

    fn chosen(&mut self, purpose: Purpose, value: Option<String>) {
        let field = match purpose {
            Purpose::Field(field) => field,
            Purpose::SourceOfThread => {
                let machine = value.unwrap_or_default();
                return self.decide(SourceAnswer::From { machine });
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
        let form = self.form.as_mut();
        if let Some(act) = form.and_then(|form| form.choose(field, value)) {
            self.act(Action::NewThread(act));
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
                return self.look_up(request, move |shown| match shown {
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
        let waits = self.waits_for_models().map(|text| (text, false));
        let last = self
            .said
            .as_ref()
            .map(|(text, is_bad)| (text.as_str(), *is_bad));
        if let Some((text, is_bad)) = waits.or(last) {
            let style = if is_bad { t.error } else { t.item_desc };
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

    fn waits_for_models(&self) -> Option<&str> {
        let is_open = matches!(
            &self.above,
            Some(Above::Pick {
                purpose: Purpose::Field(Field::Model),
                ..
            })
        );
        let form = &self.form.as_ref().filter(|_| is_open)?.form;
        let problem = form.problem.as_deref();
        form.models
            .is_none()
            .then(|| problem.unwrap_or(ASKING_MODELS))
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
        if let Some(fault) = &world.fault {
            page(frame, area, UNUSABLE, &[&capital(fault)]);
            return LEAVE_HINTS;
        }
        match &world.contact {
            Contact::Connected { .. } => {}
            Contact::Lost { since, reason } if world.was_connected => {
                let seconds = now_millis().saturating_sub(since.0) / SECOND_MS;
                let since = format!("For {seconds} s now: {reason}.");
                let text = [since.as_str(), THREADS_WAIT, START_AGAIN, GOES_ON];
                page(frame, area, DAEMON_LOST, &text);
                return LEAVE_HINTS;
            }
            Contact::Lost { reason, .. } | Contact::Refused { reason } => {
                page(frame, area, NO_DAEMON, &[&capital(reason), GOES_ON]);
                return LEAVE_HINTS;
            }
            Contact::Connecting | Contact::Out { .. } | Contact::Enrolling => {
                page(frame, area, LOOKING, &[]);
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
            && let Some(problem) = &self.plugins().problem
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
        let len = self.len();
        let rows = views::rows(&world, self.plugins(), self.tab, Rows::row_width(list, len));
        let is_known = self.tab != Tab::Plugins || self.plugins.is_some();
        if is_known && rows.is_empty() || (self.tab == Tab::Machines && rows.len() == 1) {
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

fn sources(world: &World, copies: &[ProjectCopy], to: &str) -> Vec<Choice> {
    let others = copies.iter().filter(|copy| copy.machine != to);
    others
        .map(|copy| Choice {
            label: world.machine(&copy.machine).to_owned(),
            detail: Some(match world.is_online(&copy.machine) {
                true => format!("copied {}", date(copy.copied_at.0)),
                false => "offline".to_owned(),
            }),
            value: Some(copy.machine.clone()),
        })
        .collect()
}

/// What the core wants to know before a thread starts on {to}.
fn asked(world: &World, question: &StartQuestion, to: &str) -> Above {
    match question {
        StartQuestion::Copy {
            from,
            files,
            bytes,
            warnings,
            question,
        } => {
            let from = world.machine(from);
            let size = format_size(*bytes);
            let mut text = vec![
                format!("{files} files, {size}, from {from}"),
                format!("to {}", world.machine(to)),
            ];
            text.extend(warnings.iter().map(|warning| format!("! {warning}")));
            text.extend(question.clone());
            Above::Confirm {
                title: " Copy the project first? ",
                text,
                deed: Deed::CopyAndStart,
            }
        }
        StartQuestion::ChooseSource { copies, .. } => {
            Above::pick(SOURCES, sources(world, copies, to), Purpose::SourceOfThread)
        }
    }
}

fn wire(request: &Request) -> serde_json::Result<(String, Raw)> {
    let wire = serde_json::to_value(request)?;
    let method = wire["method"].as_str().unwrap_or_default().to_owned();
    Ok((method, serde_json::from_str(&wire["params"].to_string())?))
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
