//! What plugins show: windows, pickers, toasts, bars, hints, keymaps, the editor, and what they want
//! of the screen around a session. Each is a [`Surface`](crate::view::Surface) with a name of its
//! own, and what the user does with it comes as
//! [`SessionAction::Surface`](crate::SessionAction::Surface).
//!
//! What only passes through stays [`Raw`](crate::Raw). For a screen that is not
//! [rich](crate::Screen::is_rich), requests are refused and the rest is dropped.
//!
//! | Name | `id` | State | Events, by `type` |
//! |---|---|---|---|
//! | `window` | its own | `config`, `focus`, `buffer`, `size`, the first four as in `WindowOpen`, `cursor`, and where that was before, `cursor_before`: a screen brings both into sight, that one first, whenever `moves` is another one | a `WindowEvent` |
//! | `picker` | its own | a `ListPicker` | `change`, `choice`, `delete` with an `index`, and `close` |
//! | `menu` | 0 | `action`, a `BuiltinAction` or one of [`Screen::own_menus`](crate::Screen::own_menus), its `anchor`, and the `name` of a theme | `close` |
//! | `splash` | 0 | a `BufferSnapshot`, while there is one | `show` with `width`, `height` and `elapsed_secs`, and `hide` |
//! | `editor` | another one for each file | `path`, `file_name`, `field`, `is_saving`, `is_unsaved`, `is_refused`, `asks_to_discard`, `problem`, `earlier` | `write` with a [`Written`], `save`, `close` and `discard` |
//! | `view` | another one for each wish | `type`: `save`, `restore` with `scroll_top`, or `follow` | once it is done: the `WinView` for `save`, else anything |
//! | `toasts` | 0 | a list of `ToastEntry` | `dismissed` with an `id` |
//! | `bars` | 0 | `items`, a list of `BarEntry`, and `provider_stale` | `click` with a `handle`, and with the `id` of the `span` if that has one |
//! | `hints` | 0 | a list of `HintEntry` | |
//! | `keymaps` | 0 | a list of `KeymapEntry` | `press` with a `key`, a `KeyEvent`, or `run` with an `id` |
//! | `title` | 0 | what a plugin calls the window of the app | |
//!
//! A screen may have menus of its own. The worker names them with a `BuiltinAction`, such as
//! `search`, `edit_input` and `show_all_thinking`, or in a `FrontendRequest`: `open_theme_picker`,
//! `set_theme`, `focus_queue`, `exit`, `reload` and `trust`.
//!
//! With the link, windows, pickers, menus and wishes are gone: the worker opens them again. What the
//! user wrote into the editor stays until it is saved or given up:
//!
//! ```text
//! Open -- save --> Saving -- it is in the file --> gone, and the next file is there
//!  ^  \              | \-- link lost --> Waiting -- ready --> Saving
//!  |   \-- link lost, and it opens again with the same content --> Open, with what was written
//!  +--- it was refused
//! ```
//!
//! `close` ends it only if nothing is lost with it, as a tap beside it or Escape is easily a mistake.
//! Otherwise it asks, and `discard` is the answer.
//!
//! A screen that has the text in a program of its own writes it once, when the user is done. If
//! another file took the place of that one meanwhile, the text is kept in `earlier`.

use std::{
    collections::{BTreeMap, VecDeque},
    mem,
    time::Duration,
};

use makima_json::{from_str, record, tagged};
use makima_protocol::{
    method::{
        BAR, BAR_CLICK, COMMANDS_FRONTEND, EDITOR_SAVE, HINTS, KEYMAP_PRESS, KEYMAPS,
        MODELS_REFRESH, PICKER_EVENT, SPLASH_HIDE, SPLASH_SHOW, SPLASH_TAKEN, SPLASH_UPDATE, TOAST,
        TOAST_EVENT, UI_ACTION, WIN_COMMAND, WIN_EVENT, WIN_OPEN, WIN_RESYNC, WIN_UPDATE,
    },
    rpc::{METHOD_NOT_FOUND, NO_CLIENT_ATTACHED_CODE},
};
use serde::Serialize;

use crate::{
    action::Written,
    asks::Reply,
    buffer::Followed,
    connection::{Call, NOT_HERE},
    field::Writing,
    out::{Effect, Out, json, read},
    session::{NOT_CONNECTED, Screen, Word},
    time::Time,
    values::{QuestionId, Raw},
    view::{Field, SessionPart, Surface},
    wire::{
        Asker, Bars, CommandWants, CommandWish, Entries, Failure, HistoryEntry, Key, Keymap, Maybe,
        Scope, Scoped, ScreenAct, SessionsAsk, SplashFrame, Toast, Toasts, WindowChanged,
        WindowCommand, WindowOpened, WindowTold,
    },
};

const NO_WINDOWS: &str =
    "This opened a window, which cannot be shown here. Look at it on another client of this {it}.";
const WINDOW: &str = "window";
const PICKER: &str = "picker";
const MENU: &str = "menu";
const EDITOR: &str = "editor";
const VIEW: &str = "view";
const TOAST_LIST: &str = "toasts";
const BAR_LIST: &str = "bars";
const HINT_LIST: &str = "hints";
const KEYMAP_LIST: &str = "keymaps";
const TITLE: &str = "title";
const SPLASH: &str = "splash";
/// Of what there is only one.
const ONLY: u64 = 0;

const MODEL_PICKER: &str = "model_picker";
const TASKS: &str = "tasks";
const HELP: &str = "help";
/// What the screen has all data for, in [`Setup`](crate::view::Setup) or in the keymaps.
const MENUS: [&str; 6] = [
    MODEL_PICKER,
    "mode_menu",
    "thinking_menu",
    "permission_menu",
    TASKS,
    HELP,
];
const VISIBLE: &str = "visible";
/// As in the makima TUI.
const HEARD_LIMIT: Duration = Duration::from_secs(2);
const FALSE: &str = "false";
const NULL: &str = "null";
const NOTHING: &str = "{}";
const IS_OVER: &str = r#"{"exit_code":0}"#;
const ERROR_LEVEL: &str = "error";
const THINKING: &str = "thinking";
const SAVED_LATE: &str = "has now what you wrote after your editor returned";
const UNKNOWN_FILE: &str = "The file is not open any more";
const HAS_NEWER: &str = "There is a newer text";
/// As many as the worker knows.
const MOST_DONE: usize = 32;
const WAITS: &str =
    "Not connected. Your text stays here, and can be saved once the connection is back.";

/// What there is to do outside of here.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Todo {
    /// The user writes in a window.
    Writes,
    /// A notice to the worker.
    Tell(Call),
    /// A request, whose answer goes to [`Surfaces::saved`].
    Save(Call),
    /// With the editor that was over, and what it wrote.
    SaveLate {
        call: Call,
        id: u64,
        text: String,
    },
    Reply(Reply),
    Refuse {
        request: Raw,
        code: i64,
        message: String,
    },
    /// A plugin wants something of sessions.
    Session {
        request: Raw,
        asked: SessionsAsk,
    },
    /// Show the form for a new session.
    NewSession,
    /// Show the agent after or before the one on screen.
    Turn {
        is_next: bool,
    },
    /// Show this agent.
    Focus {
        agent: String,
    },
    /// Delete what waits last.
    DeleteNewest,
    /// Go through earlier messages.
    Recall {
        is_older: bool,
    },
    /// Put that one of `listed` in the field.
    RecallOne {
        request: Raw,
        id: u64,
        listed: Vec<HistoryEntry>,
    },
    /// The user deleted the earlier message with this id.
    HistoryChanged {
        id: u64,
    },
    /// Let the user choose a file for the message.
    Mention,
    /// Something that the core shows by itself.
    Dialog(Wanted),
    /// For [`Items::names_changed`](super::items::Items::names_changed).
    NamesChanged {
        is_thinking: bool,
    },
    /// Plugins draw intent tokens in another way now.
    LooksChanged,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Wanted {
    Login,
    Servers,
    PlanToggled,
    /// By this agent, or by the one on screen.
    PlanSubmitted(Option<String>),
    PlanEdited,
}

/// What an empty conversation shows, as the worker draws it.
struct Splash {
    show: u64,
    buffer: Followed,
}

struct Window {
    config: BTreeMap<String, Raw>,
    has_focus: bool,
    buffer: Followed,
    size: Option<Raw>,
    cursor: Option<u64>,
    /// Where it was before. A plugin moves it to both ends of what it wants in sight.
    cursor_before: Option<u64>,
    /// How often the cursor went somewhere that has to be in sight.
    moves: u64,
    /// How often the user scrolled that the plugin did not hear of yet. Until then the cursor is
    /// where it wants it for another place of the view.
    unheard_scrolls: u32,
    /// Until when that is waited for. A plugin that reads no events never hears of it.
    hears_until: Option<Time>,
}

struct Picker {
    shown: Raw,
    request: Raw,
    /// How long the user may do nothing before the plugin hears of it.
    idle_ms: Option<u64>,
    idle_at: Option<Time>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct File {
    /// Names it for the worker, also on another link.
    edit: String,
    session: Option<String>,
    path: Option<String>,
    name: String,
    content: String,
}

impl File {
    /// Many files are called the same.
    fn place(&self) -> &str {
        self.path.as_ref().unwrap_or(&self.name)
    }

    fn is_same(&self, other: &Self) -> bool {
        self.path.is_some() && self.path == other.path && self.session == other.session
    }
}

struct Editor {
    file: File,
    /// Somebody in the worker waits until the user is done. Absent after a lost link.
    request: Option<Raw>,
    writing: Writing,
    /// The user is done, and the worker did not say yet that it is in the file.
    is_saving: bool,
    /// The worker did not take the text, so it is only here.
    is_refused: bool,
    /// The user closed it, and would lose what is written.
    asks_to_discard: bool,
    problem: Option<String>,
    /// What the user wrote into other files, or into this one before it changed.
    earlier: Vec<Unsaved>,
}

impl Editor {
    fn is_unsaved(&self) -> bool {
        self.writing.field().text != self.file.content
    }
}

struct Done {
    file: File,
    /// What came late, until the worker has it.
    late: Option<Late>,
}

struct Late {
    question: QuestionId,
    text: String,
}

#[derive(Clone, Serialize)]
struct Unsaved {
    name: String,
    text: String,
}

struct Wish {
    state: String,
    request: Option<Raw>,
}

struct Shown {
    toast: Scoped<Toast>,
    ends_at: Option<Time>,
}

pub(crate) struct Surfaces {
    session: String,
    word: Word,
    is_rich: bool,
    themes: Vec<String>,
    own_menus: Vec<String>,
    splash: Option<Splash>,
    last_splash: u64,
    /// Whether there is a worker that hears what is told.
    is_linked: bool,
    windows: BTreeMap<u64, Window>,
    pickers: BTreeMap<u64, Picker>,
    /// In JSON.
    menu: Option<String>,
    editor: Option<Editor>,
    /// One after the other, as in a terminal.
    next_files: VecDeque<(File, Raw)>,
    last_editor: u64,
    /// Files that lost their place to another one, by their editor.
    replaced: BTreeMap<u64, File>,
    /// Files that the user was done with, by their editor. One that did not wait may still write.
    done: BTreeMap<u64, Done>,
    wishes: BTreeMap<u64, Wish>,
    last_wish: u64,
    toasts: Vec<Shown>,
    bars: Option<Bars>,
    hints: Vec<Raw>,
    keymaps: Vec<Raw>,
    title: Option<Raw>,
    todos: Vec<Todo>,
    is_changed: bool,
    /// The agent whose bars the screen has.
    told_agent: String,
    /// What the screen has, in JSON.
    told: BTreeMap<(String, u64), String>,
}

#[derive(Serialize)]
struct WindowState<'a> {
    config: &'a BTreeMap<String, Raw>,
    focus: bool,
    buffer: Option<Raw>,
    size: Option<&'a Raw>,
    cursor: Option<u64>,
    cursor_before: Option<u64>,
    moves: u64,
}

#[derive(Serialize)]
struct EditorState<'a> {
    path: Option<&'a str>,
    file_name: &'a str,
    field: &'a Field,
    is_saving: bool,
    is_unsaved: bool,
    is_refused: bool,
    asks_to_discard: bool,
    problem: Option<&'a str>,
    earlier: &'a [Unsaved],
}

#[derive(Serialize)]
struct MenuState<'a> {
    action: &'a str,
    anchor: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
}

#[derive(Serialize)]
struct Names<'a> {
    names: &'a [String],
}

#[derive(Serialize)]
struct SplashSize<'a> {
    show: u64,
    width: u32,
    height: u32,
    elapsed_secs: &'a Raw,
    /// Every frame of it would cross the network.
    animate: bool,
}

#[derive(Serialize)]
struct SplashOf {
    show: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<u64>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WishState<'a> {
    Save,
    Restore { scroll_top: &'a Raw },
    Follow,
}

#[derive(Serialize)]
struct BarState<'a> {
    items: Vec<&'a Raw>,
    provider_stale: bool,
}

#[derive(Serialize)]
struct WindowEvent<'a> {
    win: u64,
    event: &'a Raw,
}

#[derive(Serialize)]
struct Resync {
    win: u64,
}

#[derive(Serialize)]
struct PickerParams {
    picker: u64,
    event: PickerNews,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum PickerNews {
    Change { index: u64 },
    Timeout,
    Done,
}

#[derive(Serialize)]
struct ToastParams {
    id: u32,
    event: ToastNews,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ToastNews {
    Dismissed,
    Expired { epoch: u32 },
}

#[derive(Serialize)]
struct BarPart {
    handle: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    span: Option<String>,
}

#[derive(Serialize)]
struct Press<'a> {
    id: u64,
    target: Target<'a>,
}

#[derive(Serialize)]
struct Target<'a> {
    session_id: &'a str,
    agent: &'a str,
}

#[derive(Serialize)]
struct SaveParams<'a> {
    edit: &'a str,
    content: &'a str,
}

#[derive(Serialize)]
struct SessionParams<'a> {
    session_id: &'a str,
}

// What the user does.

tagged! {
    enum Picked by "type" {
        "change" => Change { index: u64 },
        "choice" => Choice,
        "delete" => Delete,
        "close" => Close,
    }
}

/// Whether a `makima_protocol::key::KeyEvent` writes or takes away a letter, and does not move, choose or
/// close.
fn writes(key: &Raw) -> bool {
    const WRITING: [&str; 3] = ["{\"char\"", "\"backspace\"", "\"delete\""];
    let code = key
        .text()
        .split_once("\"code\":")
        .map_or("", |(_, code)| code);
    WRITING.iter().any(|start| code.starts_with(start))
}

tagged! {
    /// In a window.
    enum Handled by "type" {
        "close" => Close,
        "scroll" => Scroll,
        "key" => Key { key: Raw },
        "paste" => Paste,
    }
}

tagged! {
    enum Edited by "type" {
        "write" => Write { revision: u32, text: String, caret: u32 },
        "save" => Save,
        "close" => Close,
        "discard" => Discard,
    }
}

tagged! {
    enum Splashed by "type" {
        "show" => Show { width: u32, height: u32, elapsed_secs: Raw },
        "hide" => Hide,
    }
}

record! {
    struct Dismissed {
        id: u32,
    }
}

record! {
    struct Clicked {
        handle: u32,
        /// The part of the item that has a name of its own.
        span: Option<String>,
    }
}

record! {
    struct Pressed {
        key: Maybe<Key> = default,
        id: Option<u64>,
    }
}

impl Surfaces {
    pub(crate) fn new(session: &str, screen: &Screen) -> Self {
        Self {
            session: session.to_owned(),
            is_rich: screen.is_rich,
            word: screen.word,
            themes: screen.themes.clone(),
            own_menus: screen.own_menus.clone(),
            splash: None,
            last_splash: 0,
            is_linked: false,
            windows: BTreeMap::new(),
            pickers: BTreeMap::new(),
            menu: None,
            editor: None,
            next_files: VecDeque::new(),
            last_editor: 0,
            replaced: BTreeMap::new(),
            done: BTreeMap::new(),
            wishes: BTreeMap::new(),
            last_wish: 0,
            toasts: Vec::new(),
            bars: None,
            hints: Vec::new(),
            keymaps: Vec::new(),
            title: None,
            todos: Vec::new(),
            is_changed: false,
            told_agent: String::new(),
            told: BTreeMap::new(),
        }
    }

    pub(crate) fn shows_windows(&self) -> bool {
        self.is_rich
    }

    /// Whether something of a plugin takes what the user types.
    pub(crate) fn has_the_keys(&self) -> bool {
        let is_visible = |window: &Window| {
            window
                .config
                .get(VISIBLE)
                .is_none_or(|it| it.text() != FALSE)
        };
        let mut windows = self.windows.values();
        self.menu.is_some()
            || self.editor.is_some()
            || !self.pickers.is_empty()
            || windows.any(|window| window.has_focus && is_visible(window))
    }

    /// After every call.
    pub(crate) fn take_todos(&mut self) -> Vec<Todo> {
        mem::take(&mut self.todos)
    }

    fn tell(&mut self, method: &str, params: &impl Serialize) {
        if self.is_linked {
            self.todos.push(Todo::Tell(Call::new(method, params)));
        }
    }

    fn reply(&mut self, request: Raw, result: &str) {
        let result = result.to_owned();
        self.todos.push(Todo::Reply(Reply { request, result }));
    }

    fn refuse(&mut self, request: Raw, code: i64, message: String) {
        self.todos.push(Todo::Refuse {
            request,
            code,
            message,
        });
    }

    // What the worker says

    /// A notice. Whether it is one of these.
    pub(crate) fn hear(&mut self, out: &mut Out, now: Time, method: &str, params: &Raw) -> bool {
        self.is_linked = true;
        if method == UI_ACTION {
            if let Some(act) = read(out, method, params) {
                self.act(out, now, None, params, act);
            }
            return true;
        }
        let is_known = matches!(
            method,
            WIN_OPEN | WIN_UPDATE | WIN_COMMAND | TOAST | BAR | HINTS | KEYMAPS | SPLASH_UPDATE
        );
        if method == TOAST
            && !self.is_rich
            && let Some(toasts) = read(out, method, params)
        {
            self.tell_toasts(out, now, toasts);
        }
        if method == WIN_OPEN
            && !self.is_rich
            && let Some(WindowOpened { focus: true, .. }) = read(out, method, params)
        {
            out.notice(self.word.within(NO_WINDOWS), false);
        }
        if !is_known || !self.is_rich {
            return is_known;
        }
        self.is_changed = true;
        match method {
            WIN_OPEN => {
                if let Some(opened) = read(out, method, params) {
                    self.open(opened);
                }
            }
            WIN_UPDATE => {
                if let Some(WindowChanged { win, update }) = read(out, method, params)
                    && let Some(window) = self.windows.get_mut(&win)
                    && window.buffer.update(update)
                {
                    self.tell(WIN_RESYNC, &Resync { win });
                }
            }
            WIN_COMMAND => {
                if let Some(told) = read(out, method, params) {
                    self.command(now, told);
                }
            }
            TOAST => {
                if let Some(toasts) = read(out, method, params) {
                    self.toast(now, toasts);
                }
            }
            SPLASH_UPDATE => {
                if let Some(frame) = read(out, method, params) {
                    self.draw_splash(frame);
                }
            }
            BAR => self.bars = read(out, method, params).or(self.bars.take()),
            _ => {
                if let Some(Entries { entries }) = read(out, method, params) {
                    let list = if method == HINTS {
                        &mut self.hints
                    } else {
                        &mut self.keymaps
                    };
                    *list = entries;
                }
            }
        }
        true
    }

    fn draw_splash(&mut self, SplashFrame { show, update }: SplashFrame) {
        let Some(splash) = self.splash.as_mut().filter(|splash| splash.show == show) else {
            return;
        };
        // Without a version, the next frame is a whole one.
        let does_fit = !splash.buffer.update(update);
        let buffer = splash.buffer.get().filter(|_| does_fit);
        let version = buffer.map(|buffer| buffer.version);
        if !does_fit {
            splash.buffer = Followed::default();
        }
        self.tell(SPLASH_TAKEN, &SplashOf { show, version });
    }

    fn splash(&mut self, wish: &Splashed) {
        let shown = self.splash.take().map(|splash| splash.show);
        self.is_changed = true;
        match wish {
            Splashed::Show {
                width,
                height,
                elapsed_secs,
            } => {
                self.last_splash += 1;
                let show = self.last_splash;
                self.splash = Some(Splash {
                    show,
                    buffer: Followed::default(),
                });
                let params = SplashSize {
                    show,
                    width: *width,
                    height: *height,
                    elapsed_secs,
                    animate: false,
                };
                self.tell(SPLASH_SHOW, &params);
            }
            Splashed::Hide | Splashed::Unknown => {
                if let Some(show) = shown {
                    let version = None;
                    self.tell(SPLASH_HIDE, &SplashOf { show, version });
                }
            }
        }
    }

    fn open(&mut self, opened: WindowOpened) {
        let mut buffer = Followed::default();
        buffer.draw(opened.buffer);
        let window = Window {
            config: opened.config,
            has_focus: opened.focus,
            buffer,
            size: opened.size,
            cursor: None,
            cursor_before: None,
            moves: 0,
            unheard_scrolls: 0,
            hears_until: None,
        };
        self.windows.insert(opened.win, window);
    }

    fn command(&mut self, now: Time, WindowTold { win, command }: WindowTold) {
        let Some(window) = self.windows.get_mut(&win) else {
            return;
        };
        match command {
            WindowCommand::Config { config } => {
                for (key, value) in config {
                    if value.text() == NULL {
                        window.config.remove(&key);
                    } else {
                        window.config.insert(key, value);
                    }
                }
            }
            WindowCommand::Cursor { line } => {
                if window.hears_until.is_some_and(|until| until <= now) {
                    (window.unheard_scrolls, window.hears_until) = (0, None);
                }
                let before = window.cursor.replace(line);
                let has_moved = before != Some(line) && window.unheard_scrolls == 0;
                if has_moved {
                    window.cursor_before = before;
                    window.moves += 1;
                }
            }
            WindowCommand::ScrollHeard => {
                window.unheard_scrolls = window.unheard_scrolls.saturating_sub(1);
            }
            WindowCommand::Visible { visible } => {
                window.config.insert(VISIBLE.to_owned(), visible);
            }
            WindowCommand::Size { size } => window.size = Some(size),
            WindowCommand::Close => {
                self.windows.remove(&win);
            }
            WindowCommand::Unknown => {}
        }
    }

    /// One that is still there keeps its time.
    fn toast(&mut self, now: Time, Toasts { entries }: Toasts) {
        let before = mem::take(&mut self.toasts);
        let is_here = |scope: &Maybe<Scope>| self.is_here(scope, None);
        let entries = entries.into_iter();
        let entries = entries.filter(|toast| is_here(&toast.known.spec.scope));
        let toasts = entries.map(|toast| {
            let is_it = |shown: &&Shown| {
                let shown = &shown.toast.known;
                (shown.id, shown.epoch) == (toast.known.id, toast.known.epoch)
            };
            let shown = before.iter().find(is_it);
            let ends_at = toast.known.spec.timeout_ms.map(|ms| after(now, ms));
            Shown {
                ends_at: shown.map_or(ends_at, |shown| shown.ends_at),
                toast,
            }
        });
        self.toasts = toasts.collect();
    }

    /// For a screen that has no place for them. Each is told once, and again when it says something
    /// else.
    fn tell_toasts(&mut self, out: &mut Out, now: Time, toasts: Toasts) {
        let said = |shown: &Shown| (shown.toast.known.id, shown.toast.known.epoch);
        let before: Vec<(u32, u32)> = self.toasts.iter().map(said).collect();
        self.toast(now, toasts);
        for shown in &mut self.toasts {
            // Whoever draws them says when they are over.
            shown.ends_at = None;
            if before.contains(&said(shown)) {
                continue;
            }
            let spec = &shown.toast.known.spec;
            let text = match &spec.title {
                Some(title) => format!("{title}: {}", spec.body.text),
                None => spec.body.text.clone(),
            };
            out.notice(text, spec.level == ERROR_LEVEL);
        }
    }

    /// `agent` is the one on screen, if that counts.
    fn is_here(&self, scope: &Maybe<Scope>, agent: Option<&str>) -> bool {
        // What is for everybody has no name.
        scope.0.as_ref().is_none_or(|scope| match &scope.agent {
            Some(of) => agent == Some(of),
            None => scope.session.as_ref().is_none_or(|of| *of == self.session),
        })
    }

    /// A request. Whether it is one of these.
    pub(crate) fn asked(
        &mut self,
        out: &mut Out,
        now: Time,
        request: Raw,
        method: &str,
        params: &Raw,
    ) -> bool {
        self.is_linked = true;
        match method {
            UI_ACTION => match read(out, method, params) {
                Some(act) => self.act(out, now, Some(request), params, act),
                None => self.refuse(request, METHOD_NOT_FOUND, NOT_HERE.to_owned()),
            },
            COMMANDS_FRONTEND => match read(out, method, params) {
                Some(CommandWants { request: wish }) => self.wish(request, wish),
                None => self.refuse(request, METHOD_NOT_FOUND, NOT_HERE.to_owned()),
            },
            _ => return false,
        }
        true
    }

    fn act(
        &mut self,
        out: &mut Out,
        now: Time,
        request: Option<Raw>,
        params: &Raw,
        act: ScreenAct,
    ) {
        match (act, request) {
            (ScreenAct::Notice { text, level }, None) => out.notice(text, level == ERROR_LEVEL),
            (ScreenAct::LooksChanged, None) => self.todos.push(Todo::LooksChanged),
            (ScreenAct::NamesChanged { label }, None) => {
                let is_thinking = label == THINKING;
                self.todos.push(Todo::NamesChanged { is_thinking });
            }
            (ScreenAct::Session { request: asked }, Some(request)) => {
                self.todos.push(Todo::Session { request, asked });
            }
            (ScreenAct::Recall { id, listed }, Some(request)) => {
                let recall = Todo::RecallOne {
                    request,
                    id,
                    listed,
                };
                self.todos.push(recall);
            }
            (ScreenAct::Focus { agent }, None) => self.todos.push(Todo::Focus { agent }),
            (ScreenAct::PromptRemoved { id }, None) => self.todos.push(Todo::HistoryChanged { id }),
            (_, Some(request)) if !self.is_rich => {
                self.refuse(request, NO_CLIENT_ATTACHED_CODE, NOT_HERE.to_owned());
            }
            (_, None) if !self.is_rich => {}
            (ScreenAct::Title { title }, None) => {
                self.title = Some(title);
                self.is_changed = true;
            }
            (
                ScreenAct::Builtin {
                    asker,
                    action,
                    anchor,
                },
                None,
            ) => self.builtin(out, asker, &action, anchor),
            (ScreenAct::Scroll { scroll_top }, request) => {
                let scroll_top = &scroll_top;
                self.want(&WishState::Restore { scroll_top }, None);
                if let Some(request) = request {
                    self.reply(request, NULL);
                }
            }
            (ScreenAct::Scrolled, Some(request)) => self.want(&WishState::Save, Some(request)),
            (
                ScreenAct::Pick {
                    picker,
                    cursor,
                    tells_first,
                    timeout_ms,
                },
                Some(request),
            ) => {
                let shown = Picker {
                    shown: params.clone(),
                    request,
                    idle_ms: timeout_ms,
                    idle_at: timeout_ms.map(|ms| after(now, ms)),
                };
                self.pickers.insert(picker, shown);
                self.is_changed = true;
                if tells_first {
                    let index = cursor.unwrap_or_default();
                    self.tell_picker(picker, PickerNews::Change { index });
                }
            }
            (
                ScreenAct::Edit {
                    edit,
                    session_id,
                    path,
                    file_name,
                    content,
                },
                Some(request),
            ) => {
                let file = File {
                    edit,
                    session: session_id,
                    path,
                    name: file_name,
                    content,
                };
                self.edit(file, request);
            }
            (_, Some(request)) => {
                self.refuse(request, METHOD_NOT_FOUND, NOT_HERE.to_owned());
            }
            (_, None) => {}
        }
    }

    fn builtin(&mut self, out: &mut Out, asker: Option<Asker>, action: &str, anchor: Option<u32>) {
        let turn = |is_next| Todo::Turn { is_next };
        match action {
            _ if MENUS.contains(&action) || self.has_own(action) => {
                self.open_menu(action, anchor, None);
            }
            "plan_toggle" => self.todos.push(Todo::Dialog(Wanted::PlanToggled)),
            "plan_submit" => {
                let agent = asker.map(|asker| asker.agent);
                self.todos.push(Todo::Dialog(Wanted::PlanSubmitted(agent)));
            }
            "plan_editor" => self.todos.push(Todo::Dialog(Wanted::PlanEdited)),
            "resume_auto_scroll" => self.want(&WishState::Follow, None),
            "file_picker" => self.todos.push(Todo::Mention),
            "pop_queue" => self.todos.push(Todo::DeleteNewest),
            "history_prev" => self.todos.push(Todo::Recall { is_older: true }),
            "history_next" => self.todos.push(Todo::Recall { is_older: false }),
            "prev_chat" => self.todos.push(turn(false)),
            "next_chat" => self.todos.push(turn(true)),
            _ => out.notice(cannot(action), true),
        }
    }

    fn has_own(&self, menu: &str) -> bool {
        self.own_menus.iter().any(|own| own == menu)
    }

    fn open_menu(&mut self, action: &str, anchor: Option<u32>, name: Option<&str>) {
        if action == MODEL_PICKER {
            let session_id = self.session.clone();
            let params = SessionParams {
                session_id: &session_id,
            };
            self.tell(MODELS_REFRESH, &params);
        }
        let state = MenuState {
            action,
            anchor,
            name,
        };
        self.menu = Some(json(&state));
        self.is_changed = true;
    }

    /// What a command of the worker wants of the client that ran it.
    fn wish(&mut self, request: Raw, wish: CommandWish) {
        let CommandWish { kind, name } = wish;
        let menu = match kind.as_str() {
            "open_model_picker" => Some(MODEL_PICKER),
            "open_tasks" => Some(TASKS),
            "toggle_help" => Some(HELP),
            own if self.has_own(own) => Some(own),
            _ => None,
        };
        let mut show = |wanted| self.todos.push(Todo::Dialog(wanted));
        match (kind.as_str(), menu.filter(|_| self.is_rich)) {
            (_, Some(menu)) => self.open_menu(menu, None, name.as_deref()),
            ("reset_session", ..) => self.todos.push(Todo::NewSession),
            ("open_login_picker", ..) => show(Wanted::Login),
            ("open_mcp_picker", ..) => show(Wanted::Servers),
            ("theme_names", ..) => {
                let names = json(&Names {
                    names: &self.themes,
                });
                return self.reply(request, &names);
            }
            _ => return self.refuse(request, NO_CLIENT_ATTACHED_CODE, cannot(&kind)),
        }
        self.reply(request, NOTHING);
    }

    fn want(&mut self, state: &WishState<'_>, request: Option<Raw>) {
        self.last_wish += 1;
        let state = json(state);
        self.wishes.insert(self.last_wish, Wish { state, request });
        self.is_changed = true;
    }

    fn tell_picker(&mut self, picker: u64, event: PickerNews) {
        self.tell(PICKER_EVENT, &PickerParams { picker, event });
    }

    // What the user does

    /// [`SessionAction::Surface`](crate::SessionAction::Surface), while `agent` is on screen.
    pub(crate) fn event(
        &mut self,
        out: &mut Out,
        now: Time,
        agent: &str,
        (name, id): (&str, u64),
        event: &Raw,
    ) {
        match name {
            WINDOW if self.windows.contains_key(&id) => {
                self.tell(WIN_EVENT, &WindowEvent { win: id, event });
                // The worker tells only the others that it is closed.
                match read(out, name, event) {
                    Some(Handled::Close) => {
                        self.windows.remove(&id);
                        self.is_changed = true;
                    }
                    Some(Handled::Scroll) => {
                        if let Some(window) = self.windows.get_mut(&id) {
                            window.unheard_scrolls += 1;
                            window.hears_until = Some(now.after(HEARD_LIMIT));
                        }
                    }
                    Some(Handled::Key { key }) if writes(&key) => self.todos.push(Todo::Writes),
                    Some(Handled::Paste) => self.todos.push(Todo::Writes),
                    Some(Handled::Key { .. } | Handled::Unknown) | None => {}
                }
            }
            PICKER => {
                if let Some(picked) = read(out, name, event) {
                    self.picked(now, id, &picked, event);
                }
            }
            MENU => {
                self.is_changed |= self.menu.take().is_some();
            }
            SPLASH => {
                if let Some(wish) = read(out, name, event) {
                    self.splash(&wish);
                }
            }
            EDITOR if self.editor.is_some() && id == self.last_editor => {
                if let Some(edited) = read(out, name, event) {
                    self.edited(out, edited);
                }
            }
            EDITOR => {
                if let Some(Edited::Write { text, .. }) = read(out, name, event) {
                    self.written_late(out, id, text);
                }
            }
            VIEW => {
                if let Some(Wish { request, .. }) = self.wishes.remove(&id) {
                    self.is_changed = true;
                    if let Some(request) = request {
                        self.reply(request, event.text());
                    }
                }
            }
            TOAST_LIST => {
                if let Some(Dismissed { id }) = read(out, name, event) {
                    self.toasts.retain(|shown| shown.toast.known.id != id);
                    self.is_changed = true;
                    let event = ToastNews::Dismissed;
                    self.tell(TOAST_EVENT, &ToastParams { id, event });
                }
            }
            BAR_LIST => {
                if let Some(Clicked { handle, span }) = read(out, name, event) {
                    self.tell(BAR_CLICK, &BarPart { handle, span });
                }
            }
            KEYMAP_LIST => {
                if let Some(pressed) = read(out, name, event) {
                    self.pressed(agent, &pressed);
                }
            }
            _ => {}
        }
    }

    fn picked(&mut self, now: Time, id: u64, picked: &Picked, event: &Raw) {
        let Some(picker) = self.pickers.get_mut(&id) else {
            return;
        };
        picker.idle_at = picker.idle_ms.map(|ms| after(now, ms));
        match picked {
            Picked::Change { index } => {
                let index = *index;
                self.tell_picker(id, PickerNews::Change { index });
            }
            Picked::Choice | Picked::Delete | Picked::Close => {
                if let Some(Picker { request, .. }) = self.pickers.remove(&id) {
                    self.is_changed = true;
                    self.reply(request, event.text());
                    self.tell_picker(id, PickerNews::Done);
                }
            }
            Picked::Unknown => {}
        }
    }

    fn pressed(&mut self, agent: &str, pressed: &Pressed) {
        let keymaps = self.keymaps.iter();
        let mut keymaps = keymaps
            .filter_map(|keymap| from_str::<Keymap>(keymap.text()).ok())
            .filter(Keymap::calls_back);
        let id = match &pressed.key {
            Maybe(Some(key)) => keymaps.find(|keymap| keymap.key == *key).map(|it| it.id),
            Maybe(None) => pressed.id,
        };
        let Some(id) = id else {
            return;
        };
        let session = self.session.clone();
        let target = Target {
            session_id: &session,
            agent,
        };
        self.tell(KEYMAP_PRESS, &Press { id, target });
    }

    // The editor

    fn edit(&mut self, file: File, request: Raw) {
        let before = match self.editor.take() {
            Some(editor) if editor.request.is_some() || editor.is_saving => {
                self.editor = Some(editor);
                self.next_files.push_back((file, request));
                return;
            }
            before => before,
        };
        self.is_changed = true;
        let last = self.last_editor;
        self.last_editor += 1;
        let mut editor = Editor {
            writing: Writing::default(),
            request: Some(request),
            is_saving: false,
            is_refused: false,
            asks_to_discard: false,
            problem: None,
            earlier: Vec::new(),
            file,
        };
        let mut text = editor.file.content.clone();
        if let Some(before) = before {
            let is_same = before.file.is_same(&editor.file);
            let written = before.writing.field().text.clone();
            // Only in that same file its text tells that it was saved after all.
            let is_unsaved = before.is_unsaved() && !(is_same && written == text);
            editor.earlier = before.earlier;
            if is_unsaved && is_same && before.file.content == text {
                let place = editor.file.place();
                editor.problem = Some(format!(
                    "This is what you wrote into {place} before, which was not saved yet."
                ));
                text = written;
            } else if is_unsaved {
                editor.earlier.push(Unsaved {
                    name: before.file.place().to_owned(),
                    text: written,
                });
            }
            self.replaced.insert(last, before.file);
        }
        editor.writing.change(text, 0);
        self.editor = Some(editor);
    }

    /// The user was not done with a file when another one took its place.
    fn written_late(&mut self, out: &mut Out, id: u64, text: String) {
        let file = self.replaced.remove(&id);
        let Some(file) = file.filter(|file| file.content != text) else {
            return;
        };
        let name = file.place().to_owned();
        let unsaved = Unsaved { name, text };
        match &mut self.editor {
            Some(editor) => {
                editor.earlier.push(unsaved);
                self.is_changed = true;
            }
            None => tell_unsaved(out, &[unsaved]),
        }
    }

    fn edited(&mut self, out: &mut Out, edited: Edited) {
        let Some(editor) = &mut self.editor else {
            return;
        };
        match edited {
            Edited::Write {
                revision,
                text,
                caret,
            } if !editor.is_saving => {
                let was_unsaved = editor.is_unsaved();
                editor.writing.write(Written {
                    revision,
                    text,
                    caret,
                });
                // The screen has the text itself.
                let was_asked = mem::take(&mut editor.asks_to_discard);
                self.is_changed |= was_asked || editor.is_unsaved() != was_unsaved;
            }
            Edited::Save if !editor.is_saving && editor.is_unsaved() => {
                editor.is_saving = true;
                self.save();
            }
            Edited::Save if editor.is_saving => {}
            Edited::Close if editor.is_unsaved() || !editor.earlier.is_empty() => {
                editor.asks_to_discard = true;
                self.is_changed = true;
            }
            Edited::Save | Edited::Close | Edited::Discard => self.end_edit(out),
            Edited::Write { .. } | Edited::Unknown => {}
        }
    }

    /// What an editor wrote that had returned before.
    pub(crate) fn save_late(
        &mut self,
        out: &mut Out,
        id: u64,
        (question, text): (QuestionId, String),
    ) {
        let Some(done) = self.done.get_mut(&id) else {
            return out.refuse(question, UNKNOWN_FILE);
        };
        // One that is on its way is followed by this one.
        match done.late.replace(Late { question, text }) {
            Some(before) => out.refuse(before.question, HAS_NEWER),
            None => self.send_late(id),
        }
    }

    fn send_late(&mut self, id: u64) {
        let late = self.done.get(&id).filter(|_| self.is_linked);
        if let Some(Done {
            file,
            late: Some(Late { text, .. }),
        }) = late
        {
            let params = SaveParams {
                edit: &file.edit,
                content: text,
            };
            let (call, text) = (Call::new(EDITOR_SAVE, &params), text.clone());
            self.todos.push(Todo::SaveLate { call, id, text });
        }
    }

    /// The answer to a [`Todo::SaveLate`].
    pub(crate) fn saved_late(
        &mut self,
        out: &mut Out,
        (id, text): (u64, String),
        answer: Result<(), &Failure>,
    ) {
        let Some(done) = self.done.get_mut(&id) else {
            return;
        };
        match answer {
            Ok(()) => {
                out.notice(format!("{} {SAVED_LATE}", done.file.place()), false);
                if let Some(late) = done.late.take_if(|late| late.text == text) {
                    out.push(Effect::Answer {
                        question: late.question,
                        answer: Ok(Raw::default()),
                    });
                }
                done.file.content = text;
                self.send_late(id);
            }
            Err(failure) => {
                if let Some(late) = done.late.take() {
                    out.refuse(late.question, &failure.message);
                }
            }
        }
    }

    /// The text stays until the worker has it in the file.
    fn save(&mut self) {
        let is_linked = self.is_linked;
        let editor = self.editor.as_mut().filter(|editor| editor.is_saving);
        if let Some(editor) = editor {
            self.is_changed = true;
            editor.is_refused = false;
            editor.asks_to_discard = false;
            editor.problem = (!is_linked).then(|| WAITS.to_owned());
            let params = SaveParams {
                edit: &editor.file.edit,
                content: &editor.writing.field().text,
            };
            if is_linked {
                let call = Call::new(EDITOR_SAVE, &params);
                self.todos.push(Todo::Save(call));
            }
        }
    }

    /// The answer to a [`Todo::Save`]. None comes if the link broke before it.
    pub(crate) fn saved(&mut self, out: &mut Out, answer: Result<(), &Failure>) {
        let Some(editor) = self.editor.as_mut().filter(|editor| editor.is_saving) else {
            return;
        };
        match answer {
            Ok(()) => {
                editor.file.content = editor.writing.field().text.clone();
                self.end_edit(out);
            }
            Err(failure) => {
                editor.is_saving = false;
                editor.is_refused = true;
                let reason = &failure.message;
                editor.problem = Some(format!(
                    "{reason}. Your text is only here now: copy it, or open the file again."
                ));
                self.is_changed = true;
            }
        }
    }

    /// The user is done with the file, saved or not. What was written before is nobody's any more.
    fn end_edit(&mut self, out: &mut Out) {
        let Some(editor) = self.editor.take() else {
            return;
        };
        self.is_changed = true;
        tell_unsaved(out, &editor.earlier);
        if !editor.is_unsaved() {
            let settled = self.done.iter().find(|(_, done)| done.late.is_none());
            let settled = settled.map(|(id, _)| *id);
            if let Some(oldest) = settled.filter(|_| self.done.len() >= MOST_DONE) {
                self.done.remove(&oldest);
            }
            let (file, late) = (editor.file, None);
            self.done.insert(self.last_editor, Done { file, late });
        }
        if let Some(request) = editor.request {
            self.reply(request, IS_OVER);
        }
        if let Some((file, request)) = self.next_files.pop_front() {
            self.edit(file, request);
        }
    }

    /// Nobody may close the link before the text is saved.
    pub(crate) fn is_saving(&self) -> bool {
        self.editor.as_ref().is_some_and(|editor| editor.is_saving)
            || self.done.values().any(|done| done.late.is_some())
    }

    /// The user leaves the session. What was not saved is told, since nobody else has it.
    pub(crate) fn left(&mut self, out: &mut Out) {
        for late in self.done.values_mut().filter_map(|done| done.late.take()) {
            out.refuse(late.question, NOT_CONNECTED);
        }
        if let Some(editor) = self.editor.take() {
            let mut unsaved = editor.earlier.clone();
            if editor.is_unsaved() {
                unsaved.push(Unsaved {
                    name: editor.file.place().to_owned(),
                    text: editor.writing.field().text.clone(),
                });
            }
            tell_unsaved(out, &unsaved);
        }
    }

    // The link and time

    /// The subscription is answered.
    pub(crate) fn ready(&mut self) {
        self.is_linked = true;
        if let Some(editor) = &mut self.editor {
            self.is_changed |= editor.problem.take_if(|it| it == WAITS).is_some();
        }
        self.save();
        let done: Vec<_> = self.done.keys().copied().collect();
        for id in done {
            self.send_late(id);
        }
    }

    pub(crate) fn lost(&mut self) {
        self.is_linked = false;
        self.is_changed = true;
        self.windows.clear();
        self.pickers.clear();
        self.menu = None;
        self.splash = None;
        self.wishes.clear();
        self.next_files.clear();
        self.todos.clear();
        if let Some(editor) = &mut self.editor {
            editor.request = None;
            editor.problem.get_or_insert_with(|| WAITS.to_owned());
        }
    }

    /// There is no worker any more, and no plugins.
    pub(crate) fn rest(&mut self) {
        self.lost();
        self.toasts.clear();
        self.bars = None;
        self.hints.clear();
        self.keymaps.clear();
        self.title = None;
    }

    pub(crate) fn deadline(&self) -> Option<Time> {
        let toasts = self.toasts.iter().filter_map(|shown| shown.ends_at);
        let pickers = self.pickers.values().filter_map(|picker| picker.idle_at);
        toasts.chain(pickers).min()
    }

    pub(crate) fn late(&mut self, now: Time) {
        let is_over = |at: Option<Time>| at.is_some_and(|at| at <= now);
        let toasts = mem::take(&mut self.toasts).into_iter();
        let (over, toasts) = toasts.partition(|shown| is_over(shown.ends_at));
        self.toasts = toasts;
        let over: Vec<Shown> = over;
        self.is_changed |= !over.is_empty();
        for Shown { toast, .. } in over {
            let Toast { id, epoch, .. } = toast.known;
            let event = ToastNews::Expired { epoch };
            self.tell(TOAST_EVENT, &ToastParams { id, event });
        }
        let pickers = self.pickers.iter_mut();
        let idle = pickers.filter(|(_, picker)| is_over(picker.idle_at));
        let idle = idle.map(|(id, picker)| {
            picker.idle_at = picker.idle_ms.map(|ms| after(now, ms));
            *id
        });
        for id in idle.collect::<Vec<_>>() {
            self.tell_picker(id, PickerNews::Timeout);
        }
    }

    // What the screen has

    /// On a new one, which has nothing yet.
    pub(crate) fn opens(&mut self) {
        self.told.clear();
        self.is_changed = true;
    }

    /// What changed, while `agent` is on screen.
    pub(crate) fn show(&mut self, agent: &str, parts: &mut Vec<SessionPart>) {
        if self.told_agent != agent {
            agent.clone_into(&mut self.told_agent);
            self.is_changed = true;
        }
        if !mem::take(&mut self.is_changed) {
            return;
        }
        let states = self.states(agent);
        let told = mem::replace(&mut self.told, states);
        let gone = told.keys().filter(|key| !self.told.contains_key(*key));
        let gone = gone.map(|key| (key, None));
        let new = self.told.iter();
        let new = new.filter(|(key, state)| told.get(*key) != Some(*state));
        let new = new.map(|(key, state)| (key, from_str(state).ok()));
        let changed = gone.chain(new).map(|((name, id), state)| Surface {
            name: name.clone(),
            id: *id,
            state,
        });
        parts.extend(changed.map(SessionPart::Surface));
    }

    fn states(&self, agent: &str) -> BTreeMap<(String, u64), String> {
        let windows = self.windows.iter().map(|(win, window)| {
            let state = WindowState {
                config: &window.config,
                focus: window.has_focus,
                buffer: window.buffer.get().and_then(|buffer| buffer.styled()),
                size: window.size.as_ref(),
                cursor: window.cursor,
                cursor_before: window.cursor_before,
                moves: window.moves,
            };
            ((WINDOW, *win), json(&state))
        });
        let pickers = self.pickers.iter();
        let pickers = pickers.map(|(id, picker)| ((PICKER, *id), picker.shown.text().to_owned()));
        let wishes = self.wishes.iter();
        let wishes = wishes.map(|(id, wish)| ((VIEW, *id), wish.state.clone()));
        let editor = self.editor.as_ref().map(|editor| {
            let state = EditorState {
                path: editor.file.path.as_deref(),
                file_name: &editor.file.name,
                field: editor.writing.field(),
                is_saving: editor.is_saving,
                is_unsaved: editor.is_unsaved(),
                is_refused: editor.is_refused,
                asks_to_discard: editor.asks_to_discard,
                problem: editor.problem.as_deref(),
                earlier: &editor.earlier,
            };
            ((EDITOR, self.last_editor), json(&state))
        });
        let menu = self.menu.clone().map(|menu| ((MENU, ONLY), menu));
        let splash = self.splash.as_ref();
        let splash = splash.and_then(|splash| splash.buffer.get()?.styled());
        let splash = splash.map(|splash| ((SPLASH, ONLY), splash.text().to_owned()));
        let title = self.title.as_ref();
        let title = title.map(|title| ((TITLE, ONLY), title.text().to_owned()));
        let bars = self.bars.as_ref().and_then(|bars| {
            let items = bars.items.iter();
            let items = items.filter(|bar| self.is_here(&bar.known.item.scope, Some(agent)));
            let state = BarState {
                items: items.map(|bar| &bar.raw).collect(),
                provider_stale: bars.provider_stale,
            };
            (!state.items.is_empty()).then(|| ((BAR_LIST, ONLY), json(&state)))
        });
        let toasts = self.toasts.iter().filter(|_| self.is_rich);
        let toasts: Vec<&Raw> = toasts.map(|shown| &shown.toast.raw).collect();
        let lists = [
            (TOAST_LIST, toasts),
            (HINT_LIST, self.hints.iter().collect()),
            (KEYMAP_LIST, self.keymaps.iter().collect()),
        ];
        let lists = lists.into_iter().filter(|(_, list)| !list.is_empty());
        let lists = lists.map(|(name, list)| ((name, ONLY), json(&list)));
        let states = windows.chain(pickers).chain(wishes).chain(editor);
        let states = states
            .chain(menu)
            .chain(splash)
            .chain(title)
            .chain(bars)
            .chain(lists);
        let named = states.map(|((name, id), state)| ((name.to_owned(), id), state));
        named.collect()
    }
}

fn after(now: Time, ms: u64) -> Time {
    now.after(std::time::Duration::from_millis(ms))
}

fn cannot(what: &str) -> String {
    format!("{NOT_HERE}: {}", what.replace('_', " "))
}

fn tell_unsaved(out: &mut Out, unsaved: &[Unsaved]) {
    for Unsaved { name, text } in unsaved {
        out.keep(format!("{name} was not saved:\n{text}"));
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::{
        buffer::{BufferDiff, BufferSnapshot, BufferUpdate, Line, Span, Splice, Style},
        command::{FrontendParams, FrontendRequest},
        hello::ClientId,
        key::{
            KeyCode, KeyEvent, KeymapEntry, KeymapPress, KeymapRhs, KeymapSnapshot, KeymapTarget,
        },
        splash::{SplashShow, SplashTaken, SplashUpdate},
        status::{
            BarClick, BarEntry, BarItem, BarRow, BarScope, BarSide, BarSnapshot, HintEntry,
            HintSnapshot, ToastEntry, ToastEvent, ToastEventParams, ToastScope, ToastSnapshot,
            ToastSpec,
        },
        ui::{
            BuiltinAction, EditorSave, ListPicker, MessageLabel, NoticeLevel, OpenEditor,
            PickerEvent, PickerEventParams, PickerItem, PickerResult, UiAction, WinView,
        },
        window::{
            Anchor, Border, Dimension, Size, Split, TitlePos, WindowCommand as Command,
            WindowCommandParams, WindowConfig, WindowConfigPatch, WindowEvent as UserEvent,
            WindowEventParams, WindowId, WindowOpen, WindowResync, WindowUpdate,
        },
    };
    use serde_json::{Value, json, to_value};
    use test_case::test_case;

    use super::*;

    const SESSION: &str = "session";
    const AGENT: &str = "CiM7WjYTqWDzhkpJRaNin";
    const OTHER: &str = "CiM72kr4c6mc7jweUKkGA";
    const EDIT: &str = "CiM73hctC74tVpBE38bvV";
    const NEXT_EDIT: &str = "CiM7Wjmrbk8ZCWNJAB3wB";
    const NOTE: &str = "/tmp/note.txt";
    const REFUSED: &str = "the file changed";
    const THEME: &str = "dark";
    const WIN: u64 = 3;
    const PICKED: u64 = 7;
    const TIMEOUT: u64 = 500;

    struct Worker {
        surfaces: Surfaces,
        out: Out,
        now: Time,
        agent: String,
        screen: BTreeMap<(String, u64), Value>,
        last_request: u32,
    }

    fn raw(value: &impl Serialize) -> Raw {
        from_str(&json(value)).unwrap()
    }

    impl Worker {
        fn new(is_rich: bool) -> Self {
            let screen = Screen {
                word: Word::default(),
                is_rich,
                has_milestones: is_rich,
                themes: vec![THEME.to_owned()],
                own_menus: vec!["set_theme".to_owned(), "search".to_owned()],
                appearance: Raw::default(),
            };
            let mut surfaces = Surfaces::new(SESSION, &screen);
            surfaces.ready();
            Self {
                surfaces,
                out: Out::default(),
                now: Time::default(),
                agent: AGENT.to_owned(),
                screen: BTreeMap::new(),
                last_request: 0,
            }
        }

        fn says(&mut self, method: &str, params: &impl Serialize) {
            let params = raw(params);
            let is_one = self.surfaces.hear(&mut self.out, self.now, method, &params);
            assert!(is_one);
        }

        /// Gives the id of the request.
        fn asks(&mut self, method: &str, params: &impl Serialize) -> Raw {
            self.last_request += 1;
            let request = raw(&self.last_request);
            let (out, now, params) = (&mut self.out, self.now, raw(params));
            assert!(
                self.surfaces
                    .asked(out, now, request.clone(), method, &params)
            );
            request
        }

        fn user(&mut self, name: &str, id: u64, event: &impl Serialize) {
            let event = raw(event);
            let out = &mut self.out;
            self.surfaces
                .event(out, self.now, &self.agent, (name, id), &event);
        }

        fn wait(&mut self, ms: u64) {
            self.now = after(self.now, ms);
            if self.surfaces.deadline().is_some_and(|at| at <= self.now) {
                self.surfaces.late(self.now);
            }
        }

        fn draw(&mut self) {
            let mut parts = Vec::new();
            self.surfaces.show(&self.agent, &mut parts);
            for part in parts {
                let SessionPart::Surface(Surface { name, id, state }) = part else {
                    panic!("{part:?}");
                };
                match state {
                    Some(state) => self.screen.insert((name, id), to_value(state).unwrap()),
                    None => self.screen.remove(&(name, id)),
                };
            }
        }

        fn sees(&mut self, name: &str, id: u64) -> Value {
            self.draw();
            let state = self.screen.get(&(name.to_owned(), id));
            state.cloned().unwrap_or_default()
        }

        fn names(&mut self) -> Vec<String> {
            self.draw();
            self.screen.keys().map(|(name, _)| name.clone()).collect()
        }

        fn editor(&mut self) -> Value {
            self.sees(EDITOR, self.surfaces.last_editor)
        }

        /// Writes into the editor as it is on screen.
        fn write(&mut self, text: &str) {
            let revision = self.editor()["field"]["revision"].clone();
            let id = self.surfaces.last_editor;
            let event = json!({ "type": "write", "revision": revision, "text": text, "caret": 0 });
            self.user(EDITOR, id, &event);
        }

        fn save(&mut self) {
            self.user(
                EDITOR,
                self.surfaces.last_editor,
                &json!({ "type": "save" }),
            );
        }

        fn todos(&mut self) -> Vec<Todo> {
            self.surfaces.take_todos()
        }

        fn notices(&mut self) -> Vec<String> {
            let notices = self.out.take_notices().into_iter();
            notices.map(|notice| notice.text).collect()
        }
    }

    fn tell(method: &str, params: &impl Serialize) -> Todo {
        Todo::Tell(Call::new(method, params))
    }

    fn reply(request: Raw, result: &impl Serialize) -> Todo {
        let result = json(result);
        Todo::Reply(Reply { request, result })
    }

    fn line(text: &str) -> Line {
        let span = Span {
            text: text.to_owned(),
            style: Style::Named("dim".to_owned()),
        };
        Line { spans: vec![span] }
    }

    fn snapshot(version: u64, texts: &[&str]) -> BufferSnapshot {
        let lines = texts.iter().map(|text| line(text).into()).collect();
        BufferSnapshot { version, lines }
    }

    fn config() -> WindowConfig {
        WindowConfig {
            kind: None,
            content_rows: 0,
            width: Dimension::Abs(40),
            height: Dimension::Percent(50),
            row: Some(1),
            col: Some(2),
            anchor: Anchor::NW,
            border: Border::Rounded,
            title: " Board ".to_owned(),
            title_pos: TitlePos::Left,
            footer: vec![("q".to_owned(), "go on".to_owned())],
            zindex: 50,
            cursor_line: false,
            reserved_bottom: 0,
            reserved_top: 0,
            split: Split::None,
            order: 0,
            visible: true,
            needs_input: false,
            stack: false,
            close_on_click_outside: true,
        }
    }

    fn window() -> WindowOpen {
        WindowOpen {
            asker: None,
            win: WindowId(WIN),
            config: config(),
            focus: true,
            buffer: snapshot(0, &["one", "two"]),
            sized_by: ClientId(1),
            size: None,
        }
    }

    fn change(base: u64, splice: Splice) -> WindowUpdate {
        WindowUpdate {
            win: WindowId(WIN),
            update: BufferUpdate::Diff(BufferDiff {
                base,
                version: base + 1,
                splices: vec![splice],
            }),
        }
    }

    fn command(command: Command) -> WindowCommandParams {
        let win = WindowId(WIN);
        WindowCommandParams { win, command }
    }

    fn picker(notify_initial: bool, timeout_ms: Option<u64>) -> UiAction {
        let items = ["alpha", "beta"].map(|label| PickerItem {
            label: label.to_owned(),
            detail: None,
            section: None,
            section_detail: None,
            since_ms: None,
        });
        UiAction::OpenListPicker(ListPicker {
            asker: None,
            picker: PICKED,
            items: items.into(),
            title: Some("Choose one".to_owned()),
            footer: None,
            cursor: Some(1),
            submit_keys: Vec::new(),
            notify_initial,
            timeout_ms,
        })
    }

    fn picker_event(event: PickerEvent) -> Todo {
        let picker = PICKED;
        tell(PICKER_EVENT, &PickerEventParams { picker, event })
    }

    fn file(edit: &str, path: &str, content: &str) -> UiAction {
        UiAction::OpenEditor(OpenEditor {
            edit: edit.parse().unwrap(),
            session_id: None,
            agent: None,
            path: Some(path.to_owned()),
            file_name: "note.txt".to_owned(),
            content: content.to_owned(),
        })
    }

    fn save_of(edit: &str, content: &str) -> Todo {
        let save = EditorSave {
            edit: edit.parse().unwrap(),
            content: content.to_owned(),
        };
        Todo::Save(Call::new(EDITOR_SAVE, &save))
    }

    #[test]
    fn a_window_follows_what_the_worker_draws() {
        let mut worker = Worker::new(true);
        worker.says(WIN_OPEN, &window());
        let shown = worker.sees(WINDOW, WIN);
        assert_eq!(shown["config"], to_value(config()).unwrap());
        assert_eq!(
            shown["buffer"],
            to_value(snapshot(0, &["one", "two"])).unwrap()
        );
        assert_eq!(
            (&shown["focus"], &shown["size"]),
            (&json!(true), &Value::Null)
        );
        assert!(worker.surfaces.has_the_keys());

        let splice = Splice {
            start: 1,
            delete: 1,
            insert: vec![line("it got k").into()],
        };
        worker.says(WIN_UPDATE, &change(0, splice));
        let patch = WindowConfigPatch {
            title: Some("Other".to_owned()),
            row: Some(None),
            ..WindowConfigPatch::default()
        };
        worker.says(WIN_COMMAND, &command(Command::SetConfig { config: patch }));
        worker.says(
            WIN_COMMAND,
            &command(Command::SetVisible { visible: false }),
        );
        for line in [1, 2] {
            worker.says(WIN_COMMAND, &command(Command::SetCursor { line }));
        }
        let size = Size {
            width: 30,
            height: 4,
        };
        let sized_by = ClientId(1);
        worker.says(WIN_COMMAND, &command(Command::SetSize { sized_by, size }));
        assert!(!worker.surfaces.has_the_keys(), "it is hidden");
        let shown = worker.sees(WINDOW, WIN);
        let expected = WindowConfig {
            title: "Other".to_owned(),
            row: None,
            visible: false,
            ..config()
        };
        assert_eq!(shown["config"], to_value(expected).unwrap());
        assert_eq!(
            shown["buffer"],
            to_value(snapshot(1, &["one", "it got k"])).unwrap()
        );
        assert_eq!(
            (&shown["cursor_before"], &shown["cursor"], &shown["size"]),
            (&json!(1), &json!(2), &to_value(size).unwrap())
        );

        worker.says(WIN_COMMAND, &command(Command::Close));
        assert!(worker.names().is_empty());
        assert!(worker.todos().is_empty());
    }

    #[test]
    fn a_change_of_a_window_that_does_not_fit_asks_for_all_of_it() {
        let mut worker = Worker::new(true);
        worker.says(WIN_OPEN, &window());
        let nothing = || Splice {
            start: 0,
            delete: 0,
            insert: Vec::new(),
        };
        worker.says(WIN_UPDATE, &change(5, nothing()));
        worker.says(WIN_UPDATE, &change(6, nothing()));
        let win = WindowId(WIN);
        assert_eq!(worker.todos(), [tell(WIN_RESYNC, &WindowResync { win })]);
        let update = BufferUpdate::Snapshot(snapshot(7, &["all"]));
        worker.says(WIN_UPDATE, &WindowUpdate { win, update });
        let shown = worker.sees(WINDOW, WIN);
        assert_eq!(shown["buffer"], to_value(snapshot(7, &["all"])).unwrap());
    }

    #[test]
    fn what_the_user_does_in_a_window_goes_to_the_worker() {
        let mut worker = Worker::new(true);
        let event = UserEvent::Paste {
            text: "x".to_owned(),
        };
        worker.user(WINDOW, WIN, &event);
        assert!(worker.todos().is_empty());
        worker.says(WIN_OPEN, &window());
        worker.user(WINDOW, WIN, &event);
        let win = WindowId(WIN);
        let expected = tell(WIN_EVENT, &WindowEventParams { win, event });
        assert_eq!(worker.todos(), [expected, Todo::Writes]);

        let event = UserEvent::Close;
        worker.user(WINDOW, WIN, &event);
        assert!(worker.names().is_empty());
        let expected = tell(WIN_EVENT, &WindowEventParams { win, event });
        assert_eq!(worker.todos(), [expected]);
    }

    #[test_case(KeyCode::Char('y'), true ; "a_letter")]
    #[test_case(KeyCode::Char('{'), true ; "a_brace")]
    #[test_case(KeyCode::Backspace, true ; "backspace")]
    #[test_case(KeyCode::F(5), false ; "a_function_key")]
    #[test_case(KeyCode::Down, false ; "an_arrow")]
    #[test_case(KeyCode::Enter, false ; "enter")]
    fn a_key_in_a_window_may_be_writing(code: KeyCode, writes: bool) {
        let mut worker = Worker::new(true);
        worker.says(WIN_OPEN, &window());
        let key = KeyEvent {
            code,
            ctrl: false,
            alt: false,
            shift: false,
        };
        worker.user(WINDOW, WIN, &UserEvent::Key { key });
        assert_eq!(worker.todos().contains(&Todo::Writes), writes);
    }

    /// Over a network the plugin moves its cursor for a while before it knows.
    #[test]
    fn a_scroll_counts_before_the_plugin_heard_of_it() {
        let mut worker = Worker::new(true);
        worker.says(WIN_OPEN, &window());
        let cursor = |worker: &mut Worker, line| {
            worker.says(WIN_COMMAND, &command(Command::SetCursor { line }));
            let shown = worker.sees(WINDOW, WIN);
            (shown["cursor"].clone(), shown["moves"].clone())
        };
        assert_eq!(cursor(&mut worker, 1), (json!(1), json!(1)));
        for _ in 0..2 {
            worker.user(WINDOW, WIN, &UserEvent::Scroll { top: 1 });
        }
        assert_eq!(cursor(&mut worker, 0), (json!(0), json!(1)));
        worker.says(WIN_COMMAND, &command(Command::ScrollHeard));
        assert_eq!(cursor(&mut worker, 1), (json!(1), json!(1)));
        worker.says(WIN_COMMAND, &command(Command::ScrollHeard));
        assert_eq!(cursor(&mut worker, 0), (json!(0), json!(2)));
        // One that reads no events never says so.
        worker.user(WINDOW, WIN, &UserEvent::Scroll { top: 1 });
        worker.wait(1_999);
        assert_eq!(cursor(&mut worker, 1), (json!(1), json!(2)));
        worker.wait(1);
        assert_eq!(cursor(&mut worker, 0), (json!(0), json!(3)));
    }

    #[test_case(PickerResult::Choice { index: 1 } ; "a_choice")]
    #[test_case(PickerResult::Delete { index: 0 } ; "one_to_delete")]
    #[test_case(PickerResult::Close ; "nothing")]
    fn a_picker_is_answered_once(result: PickerResult) {
        let mut worker = Worker::new(true);
        let request = worker.asks(UI_ACTION, &picker(true, None));
        let first = picker_event(PickerEvent::Change { index: 1 });
        assert_eq!(worker.todos(), [first]);
        assert_eq!(worker.sees(PICKER, PICKED)["items"][1]["label"], "beta");
        worker.user(PICKER, PICKED, &json!({ "type": "change", "index": 0 }));
        let changed = picker_event(PickerEvent::Change { index: 0 });
        assert_eq!(worker.todos(), [changed]);
        for _ in 0..2 {
            worker.user(PICKER, PICKED, &result);
        }
        let done = picker_event(PickerEvent::Done);
        assert_eq!(worker.todos(), [reply(request, &result), done]);
        assert!(worker.names().is_empty());
    }

    #[test]
    fn a_plugin_hears_when_the_user_does_nothing_in_its_picker() {
        let mut worker = Worker::new(true);
        worker.asks(UI_ACTION, &picker(false, Some(TIMEOUT)));
        worker.wait(TIMEOUT - 1);
        worker.user(PICKER, PICKED, &json!({ "type": "change", "index": 0 }));
        worker.todos();
        worker.wait(1);
        assert!(worker.todos().is_empty());
        for _ in 0..2 {
            worker.wait(TIMEOUT);
            assert_eq!(worker.todos(), [picker_event(PickerEvent::Timeout)]);
        }
    }

    #[test]
    fn a_file_is_edited_and_saved() {
        let mut worker = Worker::new(true);
        let request = worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        let shown = worker.editor();
        assert_eq!(
            (&shown["field"]["text"], &shown["path"]),
            (&json!("before"), &json!(NOTE))
        );
        worker.write("after");
        assert_eq!(worker.editor()["is_unsaved"], true);
        worker.save();
        assert!(worker.surfaces.is_saving());
        assert_eq!(worker.todos(), [save_of(EDIT, "after")]);
        // Nothing is written while it is saved.
        worker.write("too late");
        assert_eq!(worker.editor()["field"]["text"], "after");
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.saved(out, Ok(()));
        assert_eq!(worker.todos(), [reply(request, &json!({ "exit_code": 0 }))]);
        assert!(worker.names().is_empty() && worker.notices().is_empty());
    }

    #[test_case("after", true ; "with_a_text_that_is_not_saved")]
    #[test_case("before", false ; "with_nothing_to_lose")]
    fn an_editor_closes(text: &str, is_asked: bool) {
        let mut worker = Worker::new(true);
        let request = worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        worker.write(text);
        worker.todos();
        let id = worker.surfaces.last_editor;
        let over = [reply(request, &json!({ "exit_code": 0 }))];
        worker.user(EDITOR, id, &json!({ "type": "close" }));
        if !is_asked {
            assert_eq!(worker.todos(), over);
            return assert!(worker.names().is_empty());
        }
        let shown = worker.editor();
        assert_eq!(
            (&shown["field"]["text"], &shown["asks_to_discard"]),
            (&json!(text), &json!(true))
        );
        assert!(worker.todos().is_empty());
        // Whoever goes on writing does not want that.
        worker.write("more");
        assert_eq!(worker.editor()["asks_to_discard"], false);
        worker.user(EDITOR, id, &json!({ "type": "discard" }));
        assert_eq!(worker.todos(), over);
        assert!(worker.names().is_empty() && worker.notices().is_empty());
    }

    #[test]
    fn a_save_that_is_refused_leaves_the_text() {
        let mut worker = Worker::new(true);
        worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        worker.write("after");
        worker.save();
        let failure = Failure::here(REFUSED);
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.saved(out, Err(&failure));
        let shown = worker.editor();
        assert!(shown["problem"].as_str().unwrap().starts_with(REFUSED));
        assert_eq!(
            (&shown["field"]["text"], &shown["is_saving"]),
            (&json!("after"), &json!(false))
        );
        assert_eq!(shown["is_refused"], true);
        worker.save();
        assert_eq!(worker.editor()["is_refused"], false);
    }

    /// Like `code` without `--wait`.
    #[test]
    fn what_an_editor_writes_after_it_returned_is_saved() {
        let mut worker = Worker::new(true);
        worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        let id = worker.surfaces.last_editor;
        worker.save();
        worker.todos();
        let save_late = |text: &str| Todo::SaveLate {
            call: Call::new(
                EDITOR_SAVE,
                &EditorSave {
                    edit: EDIT.parse().unwrap(),
                    content: text.to_owned(),
                },
            ),
            id,
            text: text.to_owned(),
        };
        let (first, second) = (QuestionId(1), QuestionId(2));
        let late = |worker: &mut Worker, question, text: &str| {
            let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
            surfaces.save_late(out, id, (question, text.to_owned()));
        };
        let refused = |question, reason: &str| Effect::Answer {
            question,
            answer: Err(reason.to_owned()),
        };
        late(&mut worker, first, "one");
        assert_eq!(worker.todos(), [save_late("one")]);
        assert!(worker.surfaces.is_saving() && worker.out.take().is_empty());
        late(&mut worker, second, "two");
        assert!(worker.todos().is_empty());
        assert_eq!(worker.out.take(), [refused(first, HAS_NEWER)]);
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.saved_late(out, (id, "one".to_owned()), Ok(()));
        assert!(worker.out.take().is_empty());
        assert_eq!(worker.todos(), [save_late("two")]);
        // It goes out again after a lost link.
        worker.surfaces.lost();
        worker.surfaces.ready();
        assert_eq!(worker.todos(), [save_late("two")]);
        assert_eq!(worker.notices(), [format!("{NOTE} {SAVED_LATE}")]);
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.saved_late(out, (id, "two".to_owned()), Err(&Failure::here(REFUSED)));
        assert!(!worker.surfaces.is_saving());
        assert_eq!(worker.out.take(), [refused(second, REFUSED)]);
        assert!(worker.notices().is_empty());
        // Another try.
        late(&mut worker, QuestionId(3), "three");
        assert_eq!(worker.todos(), [save_late("three")]);
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.saved_late(out, (id, "three".to_owned()), Ok(()));
        let saved = Effect::Answer {
            question: QuestionId(3),
            answer: Ok(Raw::default()),
        };
        assert_eq!(worker.out.take(), [saved]);
        late(&mut worker, QuestionId(4), "four");
        worker.surfaces.left(&mut worker.out);
        assert_eq!(worker.out.take(), [refused(QuestionId(4), NOT_CONNECTED)]);
    }

    #[test]
    fn a_save_goes_out_again_after_a_lost_link() {
        let mut worker = Worker::new(true);
        worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        worker.write("after");
        worker.save();
        worker.surfaces.lost();
        let shown = worker.editor();
        assert_eq!(
            (&shown["problem"], &shown["is_refused"]),
            (&json!(WAITS), &json!(false))
        );
        assert!(worker.todos().is_empty());
        worker.surfaces.ready();
        assert_eq!(worker.editor()["problem"], Value::Null);
        assert_eq!(worker.todos(), [save_of(EDIT, "after")]);
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.saved(out, Ok(()));
        // Who asked is gone with the link.
        assert!(worker.todos().is_empty() && worker.names().is_empty());
    }

    #[test_case(NOTE, "before", "after", &[] ; "the_same_file_goes_on")]
    #[test_case(NOTE, "changed", "changed", &["after"] ; "that_changed_keeps_it_beside")]
    #[test_case(NOTE, "after", "after", &[] ; "that_was_saved_after_all")]
    #[test_case("/tmp/other.txt", "before", "before", &["after"] ; "another_file_keeps_it_beside")]
    fn what_was_written_outlives_a_link(path: &str, content: &str, text: &str, earlier: &[&str]) {
        let mut worker = Worker::new(true);
        worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        worker.write("after");
        worker.surfaces.lost();
        assert_eq!(worker.editor()["field"]["text"], "after");
        worker.asks(UI_ACTION, &file(NEXT_EDIT, path, content));
        let shown = worker.editor();
        assert_eq!(shown["field"]["text"], text);
        let kept = shown["earlier"].as_array().unwrap().iter();
        assert_eq!(kept.map(|it| &it["text"]).collect::<Vec<_>>(), earlier);
        // It is told when nobody has it any more.
        worker.user(
            EDITOR,
            worker.surfaces.last_editor,
            &json!({ "type": "discard" }),
        );
        assert_eq!(worker.notices().len(), earlier.len());
    }

    #[test_case("after", &["after"] ; "is_kept")]
    #[test_case("before", &[] ; "is_nothing_if_nothing_changed")]
    fn what_is_written_after_another_file_took_the_place(text: &str, expected: &[&str]) {
        let mut worker = Worker::new(true);
        worker.asks(UI_ACTION, &file(EDIT, NOTE, "before"));
        let id = worker.surfaces.last_editor;
        let write = json!({ "type": "write", "revision": worker.editor()["field"]["revision"],
            "text": text, "caret": 0 });
        worker.surfaces.lost();
        worker.surfaces.ready();
        worker.asks(UI_ACTION, &file(NEXT_EDIT, "/tmp/next", "other"));
        worker.user(EDITOR, id, &write);
        worker.user(EDITOR, id, &json!({ "type": "save" }));
        let shown = worker.editor();
        assert_eq!(shown["field"]["text"], "other");
        let kept = shown["earlier"].as_array().unwrap().iter();
        assert_eq!(kept.map(|it| &it["text"]).collect::<Vec<_>>(), expected);
        worker.save();
        let told = expected.iter();
        let told = told.map(|text| format!("{NOTE} was not saved:\n{text}"));
        assert_eq!(worker.notices(), told.collect::<Vec<_>>());
    }

    #[test]
    fn files_are_edited_one_after_the_other() {
        let mut worker = Worker::new(true);
        let first = worker.asks(UI_ACTION, &file(EDIT, NOTE, "one"));
        worker.asks(UI_ACTION, &file(NEXT_EDIT, "/tmp/next", "two"));
        assert_eq!(worker.editor()["field"]["text"], "one");
        // There is nothing to save.
        worker.save();
        assert_eq!(worker.todos(), [reply(first, &json!({ "exit_code": 0 }))]);
        assert_eq!(worker.editor()["field"]["text"], "two");
        assert_eq!(worker.names(), [EDITOR]);
        worker.write("unsaved");
        let (surfaces, out) = (&mut worker.surfaces, &mut worker.out);
        surfaces.left(out);
        assert_eq!(worker.notices(), ["/tmp/next was not saved:\nunsaved"]);
    }

    fn toast(id: u32, scope: ToastScope, timeout_ms: Option<u64>) -> ToastEntry {
        ToastEntry {
            id,
            epoch: 1,
            spec: ToastSpec {
                level: NoticeLevel::Info,
                title: None,
                body: line("number 2"),
                timeout_ms,
                dismissible: true,
                scope,
            },
        }
    }

    #[test]
    fn toasts_go_when_their_time_is_over_or_the_user_wants() {
        let mut worker = Worker::new(true);
        let toasts = ToastSnapshot {
            entries: vec![
                toast(1, ToastScope::Global, Some(TIMEOUT)),
                toast(2, ToastScope::Session(SESSION.to_owned()), None),
                toast(3, ToastScope::Session(OTHER.to_owned()), None),
            ],
            generation: 1,
        };
        worker.says(TOAST, &toasts);
        assert_eq!(
            worker.sees(TOAST_LIST, ONLY),
            to_value(&toasts.entries[..2]).unwrap()
        );
        worker.wait(TIMEOUT - 1);
        // The same one again does not begin anew.
        worker.says(TOAST, &toasts);
        worker.wait(1);
        let event = ToastEvent::Expired { epoch: 1 };
        let expired = tell(TOAST_EVENT, &ToastEventParams { id: 1, event });
        assert_eq!(worker.todos(), [expired]);
        worker.user(TOAST_LIST, ONLY, &json!({ "type": "dismissed", "id": 2 }));
        let event = ToastEvent::Dismissed;
        let dismissed = tell(TOAST_EVENT, &ToastEventParams { id: 2, event });
        assert_eq!(worker.todos(), [dismissed]);
        assert!(worker.names().is_empty() && worker.surfaces.deadline().is_none());
    }

    /// With the plugin that is on by default, nothing else comes of `makima.notify`.
    #[test]
    fn a_screen_without_toasts_tells_what_they_say() {
        let mut worker = Worker::new(false);
        let mut entries = vec![
            toast(1, ToastScope::Global, Some(TIMEOUT)),
            toast(3, ToastScope::Session(OTHER.to_owned()), None),
        ];
        for _ in 0..2 {
            let entries = entries.clone();
            let generation = 1;
            worker.says(
                TOAST,
                &ToastSnapshot {
                    entries,
                    generation,
                },
            );
        }
        assert_eq!(worker.notices(), ["number 2"]);
        entries[0].epoch += 1;
        entries[0].spec.title = Some("build".to_owned());
        entries[0].spec.level = NoticeLevel::Error;
        let generation = 2;
        worker.says(
            TOAST,
            &ToastSnapshot {
                entries,
                generation,
            },
        );
        assert_eq!(worker.notices(), ["build: number 2"]);
        assert!(worker.names().is_empty() && worker.surfaces.deadline().is_none());
    }

    #[test]
    fn bars_show_what_is_for_this_session_and_its_agent() {
        let entry = |handle, scope| BarEntry {
            handle,
            plugin: "mine".to_owned(),
            id: "it".to_owned(),
            clickable: true,
            item: BarItem {
                bar: BarRow::Top,
                side: BarSide::Left,
                order: 1,
                content: Vec::new(),
                shorter: Vec::new(),
                priority: 0,
                truncate: None,
                min_width: 0,
                joined: false,
                pinned: false,
                over_tasks: false,
                scope,
                provider_scoped: false,
            },
        };
        let bars = BarSnapshot {
            items: vec![
                entry(1, BarScope::Global),
                entry(2, BarScope::Session(OTHER.to_owned())),
                entry(3, BarScope::Agent(AGENT.parse().unwrap())),
                entry(4, BarScope::Agent(OTHER.parse().unwrap())),
            ],
            generation: 1,
            provider_stale: true,
        };
        let mut worker = Worker::new(true);
        worker.says(BAR, &bars);
        let handles = |worker: &mut Worker| {
            let shown = worker.sees(BAR_LIST, ONLY);
            assert_eq!(shown["provider_stale"], true);
            let items = shown["items"].as_array().unwrap().iter();
            items
                .map(|item| item["handle"].as_u64().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(handles(&mut worker), [1, 3]);
        OTHER.clone_into(&mut worker.agent);
        assert_eq!(handles(&mut worker), [1, 4]);
        for span in [None, Some("segment".to_owned())] {
            let click = json!({ "type": "click", "handle": 4, "span": span });
            worker.user(BAR_LIST, ONLY, &click);
            let expected = BarClick { handle: 4, span };
            assert_eq!(worker.todos(), [tell(BAR_CLICK, &expected)]);
        }
    }

    fn key(code: KeyCode, ctrl: bool, shift: bool) -> KeyEvent {
        KeyEvent {
            code,
            ctrl,
            alt: false,
            shift,
        }
    }

    #[test_case(key(KeyCode::Char('Y'), true, false), Some(1) ; "a_capital_letter")]
    #[test_case(key(KeyCode::Char('y'), true, true), Some(1) ; "with_shift")]
    #[test_case(key(KeyCode::Char('y'), true, false), None ; "without_shift")]
    #[test_case(key(KeyCode::Char('Y'), false, true), None ; "without_ctrl")]
    #[test_case(key(KeyCode::Enter, false, false), Some(2) ; "a_named_key")]
    #[test_case(key(KeyCode::Esc, false, false), None ; "another_named_key")]
    #[test_case(key(KeyCode::F(5), false, false), Some(3) ; "a_function_key")]
    #[test_case(key(KeyCode::F(6), false, false), None ; "another_function_key")]
    #[test_case(key(KeyCode::F(7), false, false), None ; "a_key_moved_to_an_action")]
    #[test_case(key(KeyCode::F(8), false, false), None ; "a_released_key")]
    fn a_key_runs_what_a_plugin_bound_to_it(pressed: KeyEvent, expected: Option<u64>) {
        let entry = |id, key, rhs| KeymapEntry {
            id,
            key,
            desc: "Says so".to_owned(),
            plugin: "mine".to_owned(),
            wakes_agent: false,
            rhs,
        };
        let callback = KeymapRhs::Callback;
        let action = KeymapRhs::Action {
            action: BuiltinAction::CopyPrompt,
        };
        let keymaps = KeymapSnapshot {
            entries: vec![
                entry(1, key(KeyCode::Char('Y'), true, false), callback),
                entry(2, key(KeyCode::Enter, false, false), callback),
                entry(3, key(KeyCode::F(5), false, false), callback),
                entry(4, key(KeyCode::F(7), false, false), action),
                entry(5, key(KeyCode::F(8), false, false), KeymapRhs::Released),
            ],
            generation: 1,
        };
        let mut worker = Worker::new(true);
        worker.says(KEYMAPS, &keymaps);
        assert_eq!(
            worker.sees(KEYMAP_LIST, ONLY),
            to_value(keymaps.entries).unwrap()
        );
        worker.user(
            KEYMAP_LIST,
            ONLY,
            &json!({ "type": "press", "key": pressed }),
        );
        let press = |id| {
            let target = KeymapTarget {
                session_id: SESSION.to_owned(),
                agent: AGENT.parse().unwrap(),
            };
            let target = Some(target);
            tell(KEYMAP_PRESS, &KeymapPress { id, target })
        };
        assert_eq!(worker.todos(), Vec::from_iter(expected.map(press)));
        worker.user(KEYMAP_LIST, ONLY, &json!({ "type": "run", "id": 2 }));
        assert_eq!(worker.todos(), [press(2)]);
    }

    #[test]
    fn hints_and_the_title_are_shown_as_they_are() {
        let hints = HintSnapshot {
            entries: vec![HintEntry {
                plugin: "mine".to_owned(),
                spans: vec![("^Y".to_owned(), "bold".to_owned())],
            }],
            generation: 1,
        };
        let mut worker = Worker::new(true);
        worker.says(HINTS, &hints);
        let title = SESSION.to_owned();
        worker.says(UI_ACTION, &UiAction::SetWindowTitle { title });
        assert_eq!(
            worker.sees(HINT_LIST, ONLY),
            to_value(hints.entries).unwrap()
        );
        assert_eq!(worker.sees(TITLE, ONLY), SESSION);
        worker.surfaces.rest();
        assert!(worker.names().is_empty());
    }

    #[test]
    fn a_plugin_reads_where_the_view_is_and_moves_it() {
        let mut worker = Worker::new(true);
        let request = worker.asks(UI_ACTION, &UiAction::WinSaveView);
        assert_eq!(worker.sees(VIEW, 1), json!({ "type": "save" }));
        let view = WinView {
            scroll_top: 5,
            line_count: 90,
            height: 40,
            auto_scroll: false,
        };
        worker.user(VIEW, 1, &view);
        assert_eq!(worker.todos(), [reply(request, &view)]);
        let request = worker.asks(UI_ACTION, &UiAction::WinRestView { scroll_top: 5 });
        assert_eq!(worker.todos(), [reply(request, &())]);
        assert_eq!(
            worker.sees(VIEW, 2),
            json!({ "type": "restore", "scroll_top": 5 })
        );
        worker.user(VIEW, 2, &json!(null));
        assert!(worker.todos().is_empty() && worker.names().is_empty());
    }

    #[test_case(BuiltinAction::ModelPicker, &[Todo::Tell(Call::new(MODELS_REFRESH, &json!({ "session_id": SESSION })))], Some(MODEL_PICKER) ; "models")]
    #[test_case(BuiltinAction::PermissionMenu, &[], Some("permission_menu") ; "permissions")]
    #[test_case(BuiltinAction::NextChat, &[Todo::Turn { is_next: true }], None ; "the_next_agent")]
    #[test_case(BuiltinAction::PopQueue, &[Todo::DeleteNewest], None ; "what_waits")]
    #[test_case(BuiltinAction::FilePicker, &[Todo::Mention], None ; "a_file")]
    #[test_case(BuiltinAction::PlanSubmit, &[Todo::Dialog(Wanted::PlanSubmitted(None))], None ; "the_plan")]
    #[test_case(BuiltinAction::Search, &[], Some("search") ; "a_menu_of_the_screen")]
    fn a_plugin_uses_what_the_client_has(
        action: BuiltinAction,
        todos: &[Todo],
        menu: Option<&str>,
    ) {
        let mut worker = Worker::new(true);
        let anchor = Some(4);
        worker.says(
            UI_ACTION,
            &UiAction::Builtin {
                asker: None,
                action,
                anchor,
            },
        );
        assert_eq!(worker.todos(), todos);
        let expected = menu.map(|action| json!({ "action": action, "anchor": 4 }));
        assert_eq!(worker.sees(MENU, ONLY), expected.unwrap_or_default());
        worker.user(MENU, ONLY, &json!({ "type": "close" }));
        assert!(worker.names().is_empty() && worker.notices().is_empty());
    }

    #[test]
    fn what_the_client_does_not_have_is_told() {
        let mut worker = Worker::new(true);
        let action = BuiltinAction::EditInput;
        let anchor = None;
        worker.says(
            UI_ACTION,
            &UiAction::Builtin {
                asker: None,
                action,
                anchor,
            },
        );
        assert_eq!(worker.notices(), [cannot("edit_input")]);
    }

    #[test]
    fn an_empty_conversation_shows_what_the_worker_draws() {
        let mut worker = Worker::new(true);
        let show = json!({ "type": "show", "width": 80, "height": 20, "elapsed_secs": 0.5 });
        worker.user(SPLASH, ONLY, &show);
        let size = SplashShow {
            show: 1,
            width: 80,
            height: 20,
            elapsed_secs: 0.5,
            animate: false,
        };
        assert_eq!(worker.todos(), [Todo::Tell(Call::new(SPLASH_SHOW, &size))]);
        let snapshot = BufferSnapshot {
            version: 4,
            lines: Vec::new(),
        };
        let update = BufferUpdate::Snapshot(snapshot);
        worker.says(SPLASH_UPDATE, &SplashUpdate { show: 1, update });
        let taken = SplashTaken {
            show: 1,
            version: Some(4),
        };
        assert_eq!(
            worker.todos(),
            [Todo::Tell(Call::new(SPLASH_TAKEN, &taken))]
        );
        assert_eq!(worker.sees(SPLASH, ONLY)["version"], 4);
        worker.user(SPLASH, ONLY, &json!({ "type": "hide" }));
        assert!(worker.names().is_empty());
    }

    #[test_case(FrontendRequest::OpenTasks, Some(json!({})), Some(TASKS) ; "a_menu")]
    #[test_case(FrontendRequest::ResetSession, Some(json!({})), None ; "a_new_session")]
    #[test_case(FrontendRequest::ThemeNames, Some(json!({ "names": [THEME] })), None ; "themes")]
    #[test_case(FrontendRequest::SetTheme { name: THEME.to_owned() }, Some(json!({})), Some("set_theme") ; "a_menu_of_the_screen")]
    #[test_case(FrontendRequest::Reload, None, None ; "something_else")]
    fn a_command_gets_what_it_wants_of_the_client(
        request: FrontendRequest,
        answer: Option<Value>,
        menu: Option<&str>,
    ) {
        let mut worker = Worker::new(true);
        let is_new_session = request == FrontendRequest::ResetSession;
        let params = FrontendParams {
            session_id: SESSION.to_owned(),
            request,
        };
        let request = worker.asks(COMMANDS_FRONTEND, &params);
        let todos = worker.todos();
        assert_eq!(todos.contains(&Todo::NewSession), is_new_session);
        let is_answered = match (todos.last(), &answer) {
            (Some(Todo::Reply(reply)), Some(answer)) => {
                reply.request == request && reply.result == json(answer)
            }
            (Some(Todo::Refuse { .. }), None) => true,
            _ => false,
        };
        assert!(is_answered, "{todos:?}");
        assert_eq!(worker.names(), Vec::from_iter(menu.map(|_| MENU)));
    }

    #[test]
    fn a_plain_screen_shows_nothing_of_plugins_but_their_notices() {
        let mut worker = Worker::new(false);
        worker.says(WIN_OPEN, &window());
        let title = SESSION.to_owned();
        worker.says(UI_ACTION, &UiAction::SetWindowTitle { title });
        for wanted in [
            picker(false, None),
            file(EDIT, NOTE, ""),
            UiAction::WinSaveView,
        ] {
            let request = worker.asks(UI_ACTION, &wanted);
            let refused = Todo::Refuse {
                request,
                code: NO_CLIENT_ATTACHED_CODE,
                message: NOT_HERE.to_owned(),
            };
            assert_eq!(worker.todos(), [refused]);
        }
        let (text, level) = (REFUSED.to_owned(), NoticeLevel::Error);
        worker.says(UI_ACTION, &UiAction::Notice { text, level });
        let label = MessageLabel::Thinking;
        worker.says(UI_ACTION, &UiAction::MessageLabelChanged { label });
        let is_thinking = true;
        assert_eq!(worker.todos(), [Todo::NamesChanged { is_thinking }]);
        let no_windows = Word::default().within(NO_WINDOWS);
        assert_eq!(worker.notices(), [no_windows.as_str(), REFUSED]);
        assert!(worker.names().is_empty());
    }

    #[test]
    fn with_the_link_goes_what_the_worker_opens_again() {
        let mut worker = Worker::new(true);
        worker.says(WIN_OPEN, &window());
        worker.asks(UI_ACTION, &picker(false, Some(TIMEOUT)));
        worker.asks(UI_ACTION, &UiAction::WinSaveView);
        assert_eq!(worker.names(), [PICKER, VIEW, WINDOW]);
        worker.surfaces.lost();
        assert!(worker.names().is_empty() && worker.surfaces.deadline().is_none());
        worker.user(PICKER, PICKED, &PickerResult::Close);
        assert!(worker.todos().is_empty());
        worker.says(WIN_OPEN, &window());
        assert_eq!(worker.names(), [WINDOW]);
    }
}
