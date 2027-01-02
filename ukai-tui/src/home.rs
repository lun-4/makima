//! The screens around a thread: what they show, and what each key does.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{env, fs};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, MouseButton, MouseEventKind};
use futures_lite::future::{or, pending};
use makima_config::env::ClientEnv;
use makima_lua::as_json;
use makima_providers::{ImageMediaType, ImageSource};
use makima_storage::now_millis;
use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Margin, Position, Rect, Size};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use smol::Timer;
use ukai_client::work_in_copy;
use ukai_core_host::view::{
    Contact, MOMENT, PAUSE, Project, ProjectCopy, StartQuestion, ThreadState,
};
use ukai_core_host::{
    Action, ComposeAction, Failed, NewThreadAction, QuestionId, Raw, RevokeAction, SessionAction,
    SourceAnswer,
};
use ukai_protocol::{
    Asks, CommandInfo, CopyPlan, EntryState, Invitation, PluginsInfo, Request, ask,
};
use unicode_width::UnicodeWidthStr;

use makima_ui::animation::SPINNER_FRAME;
use makima_ui::app::pasted_lines;
use makima_ui::clipboard::{ClipboardState, CopyResult};
use makima_ui::components::keybindings::key;
use makima_ui::components::list_picker::PickerAction;
use makima_ui::components::login_picker::browse;
use makima_ui::components::scrollbar::saturating_u16;
use makima_ui::components::truncate::{ELLIPSIS, ellipsize_end};
use makima_ui::components::{hint_line, is_alt, is_ctrl};
use makima_ui::image::load_clipboard_image;
use makima_ui::theme::{self, ThemesProvider};
use makima_ui::ui_config_elsewhere;
use makima_ui::wrap::total_rows;

use super::compose::{Compose, Field, Wish};
use super::late::{LateCopies, LateNews, NotTaken, ReturnedCopy};
use super::parts::{Above, Choice, Deed, Purpose, Revoking, Rows, Wanted, date};
use super::shell::{Away, Happened, News, Shell};
use super::thread::{Edited, Open, Want};
use super::views::{self, Spot, Tab};
use super::world::{Remedy, World};
use makima_ui::format_size;

const TITLE: &str = " ukai ";
/// Of the terminal.
pub(super) const WINDOW_TITLE: &str = "ukai";
const UNSENT_TITLE: &str = " What you sent ";
/// The path of a copy follows.
pub(super) const ALSO_IN: &str = "It is also in";
const NOTICE_TITLE: &str = " Notice ";
/// Ages are in minutes, the daemon may be gone for a while, and nobody tells when a plugin changed.
const REFRESH: Duration = Duration::from_secs(1);
const COPY_AGAIN: &str =
    "The copy it worked in is gone, so nothing can run here. Press c to copy the project again.";
const RELOCATE: &str =
    "The project's folder is gone, so nothing can run here. Press l to say where it is now.";
const ONLY_READ: &str = "The folder it worked in is gone, so nothing can run here.";
const FORM_HINTS: &[(&str, &str)] = &[
    ("Enter", "send"),
    ("Tab", "fields"),
    ("@", "project, machine"),
    ("Esc", "back"),
];
const OPEN_HINTS: &[(&str, &str)] = &[("Esc", "back to the threads")];
const LEAVE_HINTS: &[(&str, &str)] = &[("q", "quit")];
const WHEEL_ROWS: isize = 3;
/// Of the height of the screen, for what there is to say.
const SAID_SHARE: u16 = 3;
pub(super) const LOOKING: &str = "Looking for this machine's daemon...";
const LOOKING_AT_COPY: &str = "Looking at what the copy has...";
pub(super) const NO_DAEMON: &str = "No daemon to talk to";
pub(super) const DAEMON_LOST: &str = "The daemon of this machine is gone";
const SECOND_MS: u64 = 1_000;
const START_AGAIN: &str = "Start it again with `makima ukai daemon`.";
const GOES_ON: &str = "This screen goes on by itself once there is one.";
const THREADS_WAIT: &str = "Its threads stopped with it, and go on when it runs again. Threads on other machines go on without it.";
pub(super) const ASKING_MODELS: &str = "Asking for the models...";
const UNUSABLE: &str = "ukai does not run here";
const NOT_A_PROJECT: &str = "is not a project yet. Press a to add it.";
const NOWHERE_TO_COPY: &str = "every machine that is online has this project already";
const COPY_IS_THERE: &str = "a copy is not kept in sync: ask a thread on it to pull";
const ALREADY_COMING: &str = "The copy is on its way";
const MAYBE_LOST: &str = "The message may not have arrived";
const NOT_SENT: &str = "Not sent";
pub(super) const LOADED_AGAIN: &str = "The thread was loaded again after an error";
const NO_COPIES: &str = "no other machine has a copy to start from";
const REMOVE_PRIMARY: &str =
    "the primary is the project itself: make a copy primary first, or remove the project";

const PLUGINS_UNKNOWN: &str = "the daemon does not say which plugins run";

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
    /// A question that waited for something to know.
    Ask(Above),
    /// One of the pictures of an item of {thread}, if it is there.
    Picture {
        thread: String,
        place: (u32, u32),
        source: Option<ImageSource>,
    },
    /// What came of reading a picture for the message in {thread}, in base64.
    Attached {
        thread: String,
        id: u32,
        data: Result<String, String>,
    },
    /// What came of a [save](LateNews::Save), with the reason if it is not in the file.
    SavedLate {
        save: u64,
        problem: Option<String>,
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
        error: Failed,
    },
}

type Reply = Box<dyn FnOnce(Result<Raw, Failed>) -> Answer>;

/// Wakes the screen for what a thread found out.
#[derive(Clone)]
struct Bell(flume::Sender<()>);

impl Bell {
    fn ring(&self) {
        // One that rings already is enough.
        let _ = self.0.try_send(());
    }
}

pub(super) enum Go {
    Quit,
    Suspend,
    /// Let the user write {text} in `$EDITOR`, where it is called {name}.
    Edit {
        what: Edited,
        name: String,
        text: String,
    },
}

/// As the core gives a picture.
#[derive(Deserialize)]
struct ShownPicture {
    r#type: String,
    data: String,
}

pub(super) struct Home {
    /// Whoever has the core: this, or a task while an editor has the terminal.
    shell: Option<Shell>,
    away: Option<Away>,
    themes: Arc<dyn ThemesProvider>,
    world: Arc<World>,
    /// Who waits for an answer of the daemon.
    replies: BTreeMap<QuestionId, Reply>,
    /// Where the user started this.
    cwd: PathBuf,
    tab: Tab,
    lists: [Rows; Tab::ALL.len()],
    /// The core does not follow them, so they are asked for while they are on screen.
    plugins: Option<PluginsInfo>,
    plugins_problem: Option<String>,
    plugins_asked: Option<Instant>,
    above: Option<Above>,
    /// Boxes of late answers, which wait until the user is done typing.
    held: VecDeque<Above>,
    /// When one of them opened by itself.
    came_up: Option<Instant>,
    /// When a thread on screen gave way to the form for a new one.
    form_came: Option<Instant>,
    /// When what the form for a new thread asks came up, or the user held Enter since then.
    asked: Option<Instant>,
    /// When the user closed a box above a thread, or held Enter since then.
    box_closed: Option<Instant>,
    /// Of the screen, as the core knows it.
    size: Option<(u16, u16)>,
    /// When the user last wrote in the thread on screen.
    wrote: Option<Instant>,
    form: Option<Compose>,
    thread: Option<Open>,
    /// What the window of the terminal is to be called.
    title: Option<String>,
    editing: Option<Go>,
    late: LateCopies,
    /// Opens once it can be: it may not be listed yet, or its project may still
    /// be on the way.
    awaited: Option<String>,
    /// The last thing to say, and whether it is bad news.
    said: Vec<(String, bool)>,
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
    pub(super) fn new(shell: Shell, themes: Arc<dyn ThemesProvider>, cwd: PathBuf) -> Self {
        let (tell, answers) = flume::unbounded();
        let (bell, rings) = flume::bounded(1);
        Self {
            world: shell.world(),
            shell: Some(shell),
            away: None,
            themes,
            replies: BTreeMap::new(),
            cwd,
            tab: Tab::default(),
            lists: Default::default(),
            plugins: None,
            plugins_problem: None,
            plugins_asked: None,
            above: None,
            held: VecDeque::new(),
            came_up: None,
            form_came: None,
            asked: None,
            box_closed: None,
            size: None,
            wrote: None,
            form: None,
            thread: None,
            title: None,
            editing: None,
            late: LateCopies::default(),
            awaited: None,
            said: Vec::new(),
            clipboard: ClipboardState::new(),
            tell,
            answers,
            bell: Bell(bell),
            rings,
            tabs: Vec::new(),
        }
    }

    /// The threads go on, and what was typed is kept.
    /// Gives what to tell on the terminal.
    pub(super) fn close(self) -> Vec<String> {
        if let Some(shell) = self.shell {
            shell.close();
        }
        self.late.end()
    }

    /// The user may go on in an editor that returned, and what they wrote may be refused.
    pub(super) fn watch_copy(&mut self, what: &Edited, copy: ReturnedCopy) {
        if let (Edited::File { id, .. }, Some(thread)) = (what, &self.thread) {
            let is_open = copy.at_once && !copy.is_changed;
            let said = is_open.then(|| copy.may_change());
            let dropped = self.late.watch(thread.id.clone(), *id, copy);
            if let Some(said) = said {
                self.say(said);
            }
            if let Some(dropped) = dropped {
                self.complain(dropped);
            }
        }
    }

    fn look_at_copies(&mut self) {
        let thread = self.thread.as_ref().map(|thread| thread.id.clone());
        for news in self.late.look(thread.as_deref()) {
            match news {
                LateNews::Save { editor, text, save } => {
                    let thread = thread.clone().unwrap_or_default();
                    let act = |question| Action::Thread {
                        thread,
                        act: SessionAction::SaveLate {
                            question,
                            editor,
                            text,
                        },
                    };
                    self.question(act, move |answer| Answer::SavedLate {
                        save,
                        problem: answer.err().map(|failed| failed.text),
                    });
                }
                LateNews::Unsaved(text) => self.complain(text),
            }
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
            let is_moving = views::is_moving(&self.world) || self.awaited.is_some();
            let pace = match &self.thread {
                Some(thread) => thread.pace(),
                None => is_moving.then_some(SPINNER_FRAME),
            };
            let pace = pace.or_else(|| (!self.held.is_empty()).then_some(SPINNER_FRAME));
            Timer::after(pace.unwrap_or(REFRESH)).await;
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
                Happened::Anew(fault) => {
                    if let Some(mut open) = self.thread.take() {
                        open.end();
                        self.late.opened(&open.id);
                        self.thread = Some(self.blank(open.id));
                        self.complain(format!("{LOADED_AGAIN}: {fault}"));
                    }
                }
                Happened::Notice(notice) => {
                    // More than a line is something to read.
                    if notice.is_kept || notice.text.trim_end().contains('\n') {
                        let lines = notice.text.lines().map(str::to_owned).collect();
                        let text = Some(notice.text.clone());
                        self.held.push_back(Above::note(NOTICE_TITLE, lines, text));
                    }
                    self.told(notice.text, notice.is_error);
                }
                Happened::Go(thread) => {
                    self.leave();
                    self.awaited = Some(thread);
                }
                Happened::NewThread => {
                    let from = self.thread.as_ref().map(|thread| thread.id.clone());
                    let from = from.and_then(|id| self.world.thread(&id)?.project.clone());
                    self.leave();
                    self.begin(from);
                    self.form_came = Some(Instant::now());
                }
                Happened::Part { thread, part } => {
                    let open = self.thread.as_mut().filter(|open| open.id == thread);
                    if let Some(open) = open {
                        open.take(*part);
                    }
                }
                Happened::Answer { question, answer } => {
                    if let Some(reply) = self.replies.remove(&question) {
                        self.take(reply(answer));
                    }
                }
            }
        }
        self.show_held();
        self.follow_thread();
    }

    /// Does what the thread on screen wants.
    fn follow_thread(&mut self) {
        let Some(thread) = &mut self.thread else {
            return;
        };
        let id = thread.id.clone();
        for want in thread.take_wants() {
            self.fulfil(&id, want);
        }
    }

    fn fulfil(&mut self, thread: &str, want: Want) {
        let thread = thread.to_owned();
        match want {
            Want::Act(act) => self.act(Action::Thread { thread, act }),
            Want::Leave => self.leave(),
            Want::Title(title) => self.title = Some(title),
            Want::Edit { what, name, text } => self.editing = Some(Go::Edit { what, name, text }),
            Want::Copy(text) => self.copy_text(&text),
            Want::Say(text) => self.say(text),
            Want::Browse(url) => {
                if let Err(error) = browse(&ClientEnv::of_global_file(), &url) {
                    tracing::warn!(%error, url, "the browser did not open");
                }
            }
            Want::Appear => {
                let appearance = as_json::appearance(ui_config_elsewhere().tool_output_lines);
                let appearance = appearance.and_then(|text| serde_json::from_str(&text));
                match appearance {
                    Ok(appearance) => self.act(Action::Appear { appearance }),
                    Err(error) => tracing::warn!(%error, "tools keep the colors that they had"),
                }
            }
            Want::Reopen => {
                self.leave();
                self.awaited = Some(thread);
            }
            Want::Saving(editor) => self.late.saving(&thread, editor),
            Want::EditorOver(editor) => self.late.over(&thread, editor),
            Want::Keep {
                editor,
                title,
                text,
            } => {
                let place = self.late.refused(&thread, editor);
                let above = unsaved(title, place, text);
                self.show(above);
            }
            Want::Picture(item, picture) => {
                let of = thread.clone();
                self.question(
                    |question| Action::Thread {
                        thread,
                        act: SessionAction::Picture {
                            question,
                            item,
                            picture,
                        },
                    },
                    move |answer| Answer::Picture {
                        thread: of,
                        place: (item, picture),
                        source: answer.ok().and_then(|answer| picture_of(&answer)),
                    },
                );
            }
            Want::Read(id, path) => self.read(thread, id, move || {
                let bytes = fs::read(path).map_err(|error| error.to_string())?;
                Ok(BASE64.encode(bytes))
            }),
            Want::ReadClipboard(id) => self.read(thread, id, || {
                load_clipboard_image().map(|image| image.data.to_string())
            }),
        }
    }

    /// Reads a picture off this thread.
    fn read(
        &self,
        thread: String,
        id: u32,
        read: impl FnOnce() -> Result<String, String> + Send + 'static,
    ) {
        let (tell, bell) = (self.tell.clone(), self.bell.clone());
        let reads = async move {
            let data = smol::unblock(read).await;
            let _ = tell.send(Answer::Attached { thread, id, data });
            bell.ring();
        };
        smol::spawn(reads).detach();
    }

    fn copy_text(&mut self, text: &str) {
        match self.clipboard.copy_text(text) {
            Ok(CopyResult::Copied) => self.say("Copied"),
            Ok(CopyResult::Noop) => {}
            Err(error) => self.complain(error),
        }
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

    /// Opens {above} once no other box and no form is open and nobody writes in
    /// a thread, as a key may be meant for those.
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
                self.asked = question.map(|_| Instant::now());
                question.map(|question| asked(&self.world, question, to))
            }
            None => match &self.world.revocation {
                Some(revocation) => Some(Above::Revoke(Revoking::new(revocation.clone()))),
                None if self.is_writing() => None,
                None => {
                    let held = self.held.pop_front();
                    self.came_up = held.as_ref().map(|_| Instant::now());
                    held
                }
            },
        };
    }

    fn is_writing(&self) -> bool {
        let thread = self.thread.as_ref();
        thread.is_some_and(|thread| !thread.is_read_only())
            && self.wrote.is_some_and(|at| at.elapsed() < PAUSE)
    }

    /// Takes a box back that came up under this very key.
    fn duck(&mut self) {
        if self.came_up.take().is_some_and(|at| at.elapsed() < MOMENT)
            && let Some(above) = self.above.take()
        {
            self.held.push_front(above);
            if let Some(thread) = &mut self.thread {
                thread.pause_escape();
            }
        }
    }

    #[cfg(test)]
    pub(super) fn set_early_enter(&mut self, at: Option<Instant>) {
        self.thread.as_mut().unwrap().set_early_enter(at);
    }

    #[cfg(test)]
    pub(super) fn set_escaped(&mut self, at: Option<Instant>) {
        self.thread.as_mut().unwrap().set_escaped(at);
    }

    /// What the last frame gave to the clipboard. It does not get there.
    #[cfg(test)]
    pub(super) fn take_copied(&mut self) -> Vec<String> {
        let wants = self.thread.as_mut().unwrap().take_wants().into_iter();
        let copied = wants.filter_map(|want| match want {
            Want::Copy(text) => Some(text),
            _ => None,
        });
        copied.collect()
    }

    #[cfg(test)]
    pub(super) fn is_enter_early(&self) -> bool {
        self.thread.as_ref().unwrap().early_enter().is_some()
    }

    #[cfg(test)]
    pub(super) fn pass_a_moment(&mut self) {
        (self.came_up, self.asked, self.box_closed, self.wrote) = (None, None, None, None);
        self.form_came = None;
        self.catch_up();
    }

    fn say(&mut self, text: impl Into<String>) {
        self.told(text.into(), false);
    }

    fn complain(&mut self, text: impl Into<String>) {
        self.told(text.into(), true);
    }

    /// What comes before the next key is read together.
    fn told(&mut self, text: String, is_bad: bool) {
        self.said.retain(|(said, _)| *said != text);
        self.said.push((text, is_bad));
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
        self.look_at_copies();
        self.follow_thread();
        self.editing.take()
    }

    #[cfg(test)]
    pub(super) fn shell(&mut self) -> &mut Shell {
        self.shell.as_mut().expect("no thread is on screen")
    }

    #[cfg(test)]
    pub(super) fn selected_thread(&self) -> Option<&ukai_core_host::view::Thread> {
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
        self.follow_form();
        self.follow_above();
    }

    fn follow_form(&mut self) {
        match (&self.world.form, &mut self.form) {
            (Some(form), Some(shown)) => shown.update(form),
            (Some(form), None) => self.form = Some(Compose::new(form)),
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

    /// Back to the list, where the thread is selected.
    fn leave(&mut self) {
        let Some(mut open) = self.thread.take() else {
            return;
        };
        open.end();
        let thread = open.id;
        self.title = Some(WINDOW_TITLE.to_owned());
        self.tab = Tab::Threads;
        let keys = views::keys(&self.world, self.plugins(), Tab::Threads);
        if let Some(at) = keys.iter().position(|id| *id == thread) {
            self.list().select(at, keys.len());
        }
        self.act(Action::Leave { thread });
    }

    /// The core goes on while an editor has the terminal.
    pub(super) fn go_away(&mut self) {
        self.away = self.shell.take().map(Shell::go_on);
    }

    pub(super) fn come_back(&mut self, what: Edited, text: Result<String, String>) {
        self.shell = self.away.take().map(Away::end);
        if let Err(error) = &text {
            self.complain(error.clone());
        }
        let Some(thread) = &mut self.thread else {
            return self.follow_core();
        };
        let id = thread.id.clone();
        thread.was_edited(what.clone(), text.clone());
        self.follow_core();
        let thread = self.thread.as_mut().filter(|thread| thread.id == id);
        if let (Some(thread), Edited::Message { revision, before }, Ok(text)) =
            (thread, &what, &text)
        {
            thread.keep_message(*revision, before, text);
            self.follow_thread();
        }
    }

    pub(super) fn take_title(&mut self) -> Option<String> {
        self.title.take()
    }

    /// After every frame.
    pub(super) fn drawn(&mut self) {
        if let Some(thread) = &mut self.thread {
            thread.drawn();
            if thread.is_ready()
                && let Some(shell) = &mut self.shell
            {
                shell.release_load_memory();
            }
        }
        self.follow_thread();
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
            _ => self.open(thread.id),
        }
        self.awaited = None;
    }

    fn open(&mut self, thread: String) {
        self.said.clear();
        self.late.opened(&thread);
        self.thread = Some(self.blank(thread.clone()));
        self.act(Action::Open { thread });
    }

    fn blank(&self, thread: String) -> Open {
        Open::new(thread, ui_config_elsewhere(), Arc::clone(&self.themes))
    }

    /// Whether the key brings back the folder of the thread on screen.
    fn remedy_key(&mut self, key: KeyEvent) -> bool {
        let world = Arc::clone(&self.world);
        let open = self.thread.as_ref().filter(|open| open.is_read_only());
        let Some(thread) = open.and_then(|open| world.thread(&open.id)) else {
            return false;
        };
        if !open.is_some_and(Open::is_plain) || is_ctrl(&key) || is_alt(&key) {
            return false;
        }
        match (key.code, world.remedy(thread)) {
            (KeyCode::Char('c'), Some(Remedy::CopyAgain(project))) => {
                self.copy(project.id.clone(), thread.machine.clone(), None);
            }
            (KeyCode::Char('l'), Some(Remedy::Relocate(project))) => self.ask_where(project),
            _ => return false,
        }
        true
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
        self.ask_for_deed(request, move |answer| match answer {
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
        self.ask_for_deed(request, |answer| then(answer.map_err(|failed| failed.text)));
    }

    /// As [`Self::ask`], for a deed that may have been done although it failed.
    fn ask_for_deed<T: DeserializeOwned>(
        &mut self,
        request: impl Asks<T>,
        then: impl FnOnce(Result<T, Failed>) -> Answer + 'static,
    ) {
        let (method, params) = match wire(&request.into_request()) {
            Ok(wire) => wire,
            Err(error) => return self.complain(error.to_string()),
        };
        let act = |question| Action::Ask {
            question: Some(question),
            method,
            params,
        };
        self.question(act, move |answer| {
            let read = |answer: Raw| serde_json::from_str(answer.text());
            // The daemon did it, and only its answer cannot be read.
            let unread = |error: serde_json::Error| Failed {
                text: error.to_string(),
                may_be_done: true,
            };
            then(answer.and_then(|answer| read(answer).map_err(unread)))
        });
    }

    fn question(
        &mut self,
        act: impl FnOnce(QuestionId) -> Action,
        reply: impl FnOnce(Result<Raw, Failed>) -> Answer + 'static,
    ) {
        if let Some(shell) = &mut self.shell {
            let question = shell.question(act);
            self.replies.insert(question, Box::new(reply));
            self.follow_core();
        }
    }

    pub(super) fn take(&mut self, answer: Answer) {
        match answer {
            Answer::Done(text) => self.say(text),
            Answer::Failed(text) => self.complain(text),
            Answer::Note { title, text } => self.show(Above::note(title, text, None)),
            Answer::Ask(above) => self.show(above),
            Answer::Invitation(invitation) => {
                self.said.clear();
                self.show(Above::Invite(invitation));
            }
            Answer::Picture {
                thread,
                place,
                source,
            } => {
                let open = self.thread.as_mut().filter(|open| open.id == thread);
                if let Some((open, source)) = open.zip(source) {
                    open.have_picture(place, source);
                }
            }
            Answer::Attached { thread, id, data } => {
                let act = SessionAction::Compose(match data {
                    Ok(data) => ComposeAction::Attached { id, data },
                    Err(reason) => ComposeAction::Unreadable { id, reason },
                });
                self.act(Action::Thread { thread, act });
            }
            Answer::SavedLate { save, problem } => {
                let not_taken = self.late.saved(save, problem.is_none());
                if let Some((NotTaken { name, text, path }, problem)) = not_taken.zip(problem) {
                    let title = format!(" {name}: {problem} ");
                    let above = unsaved(title, Some(path), text.to_owned());
                    self.show(above);
                }
            }
            Answer::Copy { project, to, plan } => self.copy_planned(project, to, plan),
            Answer::Plugins(Ok(plugins)) => {
                let list = &mut self.lists[Tab::Plugins.index()];
                let known = self.plugins.as_ref().unwrap_or(&NO_PLUGINS);
                let before = views::keys(&self.world, known, Tab::Plugins);
                list.follow(&before, &views::keys(&self.world, &plugins, Tab::Plugins));
                self.plugins = Some(plugins);
                self.plugins_problem = None;
            }
            Answer::Plugins(Err(error)) => {
                tracing::warn!(error, "the plugins are not known");
                self.plugins_problem = Some(error);
            }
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
                let what = if error.may_be_done {
                    MAYBE_LOST
                } else {
                    NOT_SENT
                };
                let why = format!("{what}: {}", error.text);
                let mut lines = vec![why.clone(), String::new()];
                lines.extend(text.lines().map(str::to_owned));
                self.complain(why);
                self.show(Above::note(UNSENT_TITLE, lines, Some(text)));
            }
        }
    }

    // A new thread

    fn begin(&mut self, project: Option<String>) {
        self.said.clear();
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
                let place = format!("{machine}:{}", copy.path);
                let deed = Deed::Send {
                    request: Request::RemoveCopy {
                        project: id.clone(),
                        machine: copy.machine.clone(),
                        path: copy.path.clone(),
                    },
                    done: format!("Removed the copy on {machine}"),
                };
                let look = ask::LookAtCopy {
                    project: id,
                    machine: copy.machine.clone(),
                    path: copy.path.clone(),
                };
                self.say(LOOKING_AT_COPY);
                // The machine with the copy says what it has that may be nowhere else.
                self.ask(look, move |looked| {
                    let work = work_in_copy(looked);
                    Answer::Ask(Above::Confirm {
                        title: " Remove the copy? ",
                        text: vec![place, work, fate.to_owned()],
                        deed,
                    })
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

    /// Before a frame of {size}.
    pub(super) fn resized(&mut self, Size { width, height }: Size) {
        if self.size.replace((width, height)) != Some((width, height)) {
            self.act(Action::Resize { width, height });
        }
    }

    pub(super) fn handle(&mut self, event: Event) -> Option<Go> {
        let event = match event {
            Event::Paste(text) => Event::Paste(pasted_lines(&text)),
            event => event,
        };
        if self.is_enter_of_a_box(&event) {
            self.box_closed = Some(Instant::now());
            return None;
        }
        if self.is_early_for_the_form(&event) || self.is_enter_of_a_thread(&event) {
            return None;
        }
        if matches!(event, Event::Key(_) | Event::Paste(_)) {
            self.duck();
        }
        let had_box = self.above.is_some();
        self.put_box_above(had_box);
        let go = self.handle_event(event);
        if had_box
            && self.above.is_none()
            && let Some(thread) = &mut self.thread
        {
            thread.pause_escape();
            self.box_closed = Some(Instant::now());
        }
        self.put_box_above(self.above.is_some());
        // What opened just now is what the user asked for.
        self.came_up = None;
        go
    }

    fn put_box_above(&mut self, is_there: bool) {
        if let Some(thread) = &mut self.thread {
            thread.set_below(is_there);
        }
        self.follow_thread();
    }

    /// Whether this was hardly meant for what the form for a new thread asks, like a second Enter
    /// that was to send the form. Each Enter begins the moment again, as one may be held.
    fn is_early_for_the_form(&mut self, event: &Event) -> bool {
        let is_early = matches!(event, Event::Key(_) | Event::Paste(_))
            && self.above.is_some()
            && self.asked.is_some_and(|at| at.elapsed() < MOMENT);
        if is_early && matches!(event, Event::Key(key) if key.code == KeyCode::Enter) {
            self.asked = Some(Instant::now());
        }
        is_early
    }

    /// Whether this is an Enter that was meant for the thread that was on screen before the form. With it, a
    /// thread would start with whatever is half written. It begins the moment again, as it may be held.
    fn is_enter_of_a_thread(&mut self, event: &Event) -> bool {
        let is_enter = matches!(event, Event::Key(key) if key.code == KeyCode::Enter);
        let is_new = self.form_came.is_some_and(|at| at.elapsed() < MOMENT);
        let is_early = is_enter && is_new && self.form.is_some() && self.above.is_none();
        if is_early {
            self.form_came = Some(Instant::now());
        }
        is_early
    }

    /// Whether this is an Enter right after one that closed a box. In the field below, it would send
    /// what is half written there.
    fn is_enter_of_a_box(&self, event: &Event) -> bool {
        let is_enter = matches!(event, Event::Key(key) if key.code == KeyCode::Enter);
        is_enter && self.box_closed.is_some_and(|at| at.elapsed() < MOMENT)
    }

    fn handle_event(&mut self, event: Event) -> Option<Go> {
        if self.above.is_none() && self.thread.is_some() {
            return self.handle_in_thread(event);
        }
        match event {
            Event::Key(key) if key.kind == KeyEventKind::Press => return self.handle_key(key),
            Event::Paste(text) => match (&mut self.above, &mut self.form) {
                (Some(Above::Prompt { text: input, .. }), _) => {
                    // It has one line, and nothing that was pasted is to be missing from it.
                    input.insert_text(&text.lines().collect::<Vec<_>>().join(" "));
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
            Event::Mouse(mouse) if self.above.is_none() && self.form.is_none() => {
                let position = Position::new(mouse.column, mouse.row);
                self.handle_mouse(mouse.kind, position);
            }
            _ => {}
        }
        None
    }

    fn handle_in_thread(&mut self, event: Event) -> Option<Go> {
        if let Event::Key(key) = event
            && key.kind == KeyEventKind::Press
        {
            if key::SUSPEND.matches(key) {
                return Some(Go::Suspend);
            }
            self.said.clear();
            if self.remedy_key(key) {
                return None;
            }
        }
        if matches!(event, Event::Key(_) | Event::Paste(_)) {
            self.wrote = Some(Instant::now());
        }
        if let Some(thread) = &mut self.thread {
            thread.handle(event);
        }
        self.follow_thread();
        self.editing.take()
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
        if self.awaited.is_some() {
            if quits || key.code == KeyCode::Esc {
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
        self.said.clear();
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
                    self.copy_text(&invitation.command());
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
                    self.copy_text(copied);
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
        if self.thread.is_some() && self.world.fault.is_none() {
            self.draw_thread(frame, area);
            if let Some(above) = &mut self.above {
                above.draw(frame, area);
            }
            return;
        }
        let (said, rows) = match self.waits_for_models() {
            Some(waits) => said(&[(waits.to_owned(), false)], area),
            None => said(&self.said, area),
        };
        let [head, _, body, below, hints] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(rows.max(1)),
            Constraint::Length(1),
        ])
        .areas(area);
        self.draw_head(frame, head);
        let shown = self.draw_body(frame, body.inner(Margin::new(1, 0)));
        frame.render_widget(said, below);
        frame.render_widget(Paragraph::new(hint_line(shown)), hints);
        if let Some(above) = &mut self.above {
            above.draw(frame, area);
        }
    }

    fn draw_thread(&mut self, frame: &mut Frame, area: Rect) {
        let t = theme::current();
        let world = Arc::clone(&self.world);
        let Some(open) = &mut self.thread else {
            return;
        };
        let known = world.thread(&open.id);
        let why = known.filter(|_| open.is_read_only()).map(|thread| {
            let why = match world.remedy(thread) {
                Some(Remedy::CopyAgain(_)) => COPY_AGAIN,
                Some(Remedy::Relocate(_)) => RELOCATE,
                None => ONLY_READ,
            };
            let why = format!("{}: {why}", thread.cwd);
            Paragraph::new(Line::styled(why, t.todo_in_progress)).wrap(Wrap { trim: false })
        });
        let place = known.map_or_else(String::new, |thread| world.place_of(thread));
        let (said, rows) = said(&self.said, area);
        let [body, below] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(rows)]).areas(area);
        open.tick();
        open.draw(frame, body, &place, why);
        frame.render_widget(said, below);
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
        let mut notes: Vec<Line> = Vec::new();
        if let Some(warning) = &world.warning {
            notes.push(Line::styled(format!("! {warning}"), t.todo_in_progress));
        }
        if self.tab == Tab::Machines {
            let problems = world
                .machines
                .iter()
                .filter_map(|node| node.problem.as_ref());
            notes.extend(
                problems.map(|problem| Line::styled(format!("! {problem}"), t.todo_in_progress)),
            );
        }
        if self.tab == Tab::Plugins
            && let Some(problem) = &self.plugins_problem
        {
            let problem = problem.lines().next().unwrap_or_default();
            notes.push(Line::styled(
                format!("! {PLUGINS_UNKNOWN}: {problem}"),
                t.error,
            ));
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

/// Each begins on a line of its own, and one that is in a box anyway has only that. If there is no
/// room for all of them, the newest stay.
fn said(told: &[(String, bool)], area: Rect) -> (Paragraph<'static>, u16) {
    let t = theme::current();
    let lines = told.iter().map(|(text, is_bad)| {
        let style = if *is_bad { t.error } else { t.item_desc };
        let mut text = format!(" {}", text.trim_end());
        if text.contains('\n') {
            text = text.replace('\n', " ");
            text = ellipsize_end(&text, usize::from(area.width), ELLIPSIS).into_owned();
        }
        Line::styled(text, style)
    });
    let mut lines: Vec<Line<'static>> = lines.collect();
    let most = area.height / SAID_SHARE;
    while lines.len() > 1 && total_rows(&lines, area.width) > u32::from(most) {
        lines.remove(0);
    }
    let rows = saturating_u16(total_rows(&lines, area.width)).min(most.max(1));
    (Paragraph::new(lines).wrap(Wrap { trim: false }), rows)
}

fn picture_of(answer: &Raw) -> Option<ImageSource> {
    let ShownPicture { r#type, data } = serde_json::from_str(answer.text()).ok()?;
    let media_type = ImageMediaType::from_mime(&r#type)?;
    Some(ImageSource::new(media_type, data.into()))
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

/// What the user wrote into a file that does not have it, and where else it is.
fn unsaved(title: String, place: Option<&Path>, text: String) -> Above {
    let place = place.map(|path| [format!("{ALSO_IN} {}", path.display()), String::new()]);
    let mut lines: Vec<String> = place.into_iter().flatten().collect();
    lines.extend(text.lines().map(str::to_owned));
    Above::note(title, lines, Some(text))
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
