//! One open session. This file has the link to its worker, and the files beside it have one state
//! machine each, with no link of their own.
//!
//! ```text
//! Away -- connected --> Subscribing --> Ready -- UNSUBSCRIBED, silence, lost --> Away
//!   +---- read_out ----> Read
//! ```
//!
//! - Every line goes to the files in the order it came: what a worker sends before an answer counts
//!   before it.
//! - During a replay nothing is shown. What was there before stays on screen until `Ready`.
//! - With the link, everything that was asked is void. A message without a confirmation goes back
//!   into the field, and a notice says that it may have arrived. [Asks](crate::asks) stay.
//! - Whoever [leaves](Session::leaves) it keeps the link while [`Session::is_busy`]. If the session is
//!   opened again before that, it can go on over a link of its own.
//! - A screen that opens a session begins with [`SessionLink::Opening`] and nothing else.

use std::{borrow::Cow, collections::BTreeMap, iter, mem, time::Duration};

use makima_domain::shell::shell_message_start;
use makima_json::from_str;
use makima_protocol::{
    acp::{SESSION_CANCEL, SESSION_PROMPT},
    input::TitleParams,
    method::{
        ANSWERED, APPEARANCE, ASK_WITHDRAWN, COMMANDS_COMPLETE_UPDATE, COMMANDS_LIST,
        COMMANDS_NEWS, COMMANDS_RUN, FILES_COMPLETE, FILES_LIST, JOURNAL, JOURNAL_SAVED,
        JOURNAL_START, LOGIN_NEWS, MCP_LIST, MESSAGE_LABEL, MODELS_LIST, MODES_LIST, QUEUE_REMOVE,
        REFERENCES_EXPAND, REFERENCES_LIST, REFERENCES_RENDER, SCREEN, SESSION_ADMITTED,
        SESSION_BACKGROUND, SESSION_CANCELLED, SESSION_CONFIG, SESSION_EVENT, SESSION_HOLD,
        SESSION_INPUT, SESSION_SAVE, SESSION_STATE, SESSION_SYNC, SESSION_TITLE, SESSION_WAKE,
        SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, STATE_GET, STATE_SET, SUBSCRIBE, TOOL_BUF,
        TOOL_HEADERS, TOOL_REDRAWN, UNSUBSCRIBED,
    },
    queue::{FIELD_IN_USE, RAN_ALREADY},
    reference::{ExpandParams, InputSurface},
    rpc::NO_CLIENT_ATTACHED_CODE,
    session::{HoldParams, SESSION_REFUSED_CODE},
    subscribe::{SessionParams, SubscribeParams},
};
use serde::{Deserialize, Serialize};

use crate::{
    action::{ComposeAction, SessionAction},
    asks::{self, Asks},
    attention::{Attention, Raised},
    calls::Calls,
    commands::{self, BLANK, Commands, ModelOf, Search, Wish, unescaped},
    composer::{
        Composer, MAIN, MAY_HAVE_ARRIVED, MOST_RECALLED, Message, Picture, refuse_pictures,
    },
    connection::{
        Call, Connection, Heard, NOT_HERE, Question, answer, notification, refusal,
        refusal_of_unknown,
    },
    conversations::{Conversations, Named, Shown},
    dialogs::{Asked, Dialogs, Do, Scene},
    items::Items,
    journal::{Cursor, Journal, ModelCall},
    live::Lives,
    looks::{self, Looks},
    out::{Effect, FieldNews, Go, Notice, Out, Reply, Why, json, read},
    queue::{Queue, Unsettled, Waits, Way},
    setup::Setups,
    surfaces::{Surfaces, Todo, Wanted},
    tasks::{Known, Tasks},
    time::Time,
    values::{QuestionId, Raw},
    view::{Agent, SessionLink, SessionPart},
    wire::{
        Admission, AdmittedAs, AskOver, Attachment, Body, BufferNews, CancelMeta, CancelOf,
        CommandList, CommandNews, CommandOutcome, CommandReport, Completion, ConfigNews, Content,
        Entry, Expansion, Failure, Happened, Headers, History, HistoryOf, PathCompletion,
        PromptMeta, PromptOf, Prompted, Queueing, Redrawn, References, Renderings, ReplayStart,
        RunOf, SavedUpTo, SessionNews, ShellNews, ShellReport, Standing, Stopped, Subscribed,
        UnqueueOf, Unqueued, Walked, Workplace, WriterName,
    },
    writers::Writer,
};

#[cfg(any(test, feature = "saved"))]
use crate::{
    saved::Saved,
    states::{Latest, States},
};

/// How long a worker may take to show that it is alive after the device woke up.
const ALIVE_LIMIT: Duration = Duration::from_secs(4);
/// How long a session that the user left waits for a worker that does not confirm a stop.
const STOP_LIMIT: Duration = Duration::from_secs(30);
const UNCONFIRMED: &str = "The machine did not confirm the stop";
/// Why nothing can be sent while there is no link.
pub const NOT_CONNECTED: &str = "not connected";
pub(crate) const IDLE: &str = "idle";
pub(crate) const RUNNING: &str = "running";
/// How long a notice may be, in characters, that goes by itself.
const READ_AT_ONCE: usize = 100;
/// A message joins the turn that runs.
const JOIN: &str = "join";
const USER: &str = "user";
const ANSWERED_ON: &str = "answered on";
const CLOSED_THERE: &str = "Another client closed this {it}";
const OPENING: &str = "The {it} is still being opened";
const READ_ONLY: &str = "The folder of this {it} is gone, so nothing can run there";
const DROPPED: &str = "The agent was stopped or went back, and did not get your message";
const NO_SUCH_AGENT: &str = "This agent has said nothing yet";
const UNKNOWN_PROMPT: &str = "This prompt is not in the history, or the field is not free";
const NOTHING: &str = "null";
const MAY_GO_ON: &str = "The machine did not confirm the stop, so the agent may not have stopped. Look at the {it} again.";
const LACKS_PICTURES: &str =
    "The link broke while a message was taken back, and its pictures did not come back with it";
const NO_PICTURE: &str = "this picture is not there";
const MAIN_AGENT: &str = "The main agent";
const NO_AGENT: &str = "The agent is not there yet";
const LOGIN_LOST: &str =
    "The connection broke, and the login ended with it. Begin it again with /login.";
const SHELL_LOST: &str = "The link broke while this ran";
const COMMAND_LOST: &str =
    "The link broke while this command ran, so it may have done its work or not";
const SHELL_LOST_BEHIND: &str =
    "The link broke, and the command that you left running in this {it} ended with it";
const SHELL_STOPPED: &str = "Stopped";
/// What counts for somebody who left a session. The link waits for some of it.
const OF_WHOEVER_LEFT: [&str; 4] = [
    SESSION_ADMITTED,
    SESSION_CANCELLED,
    SHELL_NEWS,
    COMMANDS_NEWS,
];
const LEFT: &str = "The user left the {it}";
const ONLY_CD: &str = "Only /cd can change the working directory";

/// What an answer of the worker is about.
enum About {
    Subscribe,
    /// All asks are here.
    Asked,
    /// It is alive, which is all there is to know.
    Alive,
    /// A message whose references plugins replace before it goes out.
    Expand {
        agent: String,
    },
    /// The agent is woken for a message, which goes to it as this text.
    Woken {
        agent: String,
        text: String,
    },
    /// Or for a change of its setup.
    WokenFor {
        agent: String,
        change: Raw,
        question: Option<QuestionId>,
    },
    Configured(QuestionId),
    Prompt {
        agent: String,
    },
    Run {
        agent: String,
        /// Of the message.
        number: u64,
        is_known: bool,
        /// It may put another session on screen.
        may_leave: bool,
    },
    /// The worker is past the command of this request.
    Ran(i64),
    /// Something that waits is to leave the queue.
    Delete,
    Edit,
    Stop,
    Headers(Vec<String>),
    Body(String),
    /// The same, once the call is over. What came meanwhile is at least as good.
    LateBody(String),
    Search(Search),
    History,
    /// What plugins call somebody who writes.
    Name(Writer),
    /// How plugins draw the tokens that were asked for.
    Looks(looks::Question),
    /// What the user wrote into a file.
    Saved,
    /// The same, after the editor with this number was over.
    SavedLate(u64, String),
    /// For what the core itself has open.
    Dialog(Asked),
    /// Only a failure is told.
    Told,
}

enum Step {
    /// There is no link.
    Away,
    Subscribing,
    Ready,
    /// Whoever holds the session reads the journal out, since no worker can run.
    Reading,
    Read,
}

/// What the screen has.
#[derive(Default)]
struct Told {
    link: Option<SessionLink>,
    title: String,
    agents: (Vec<Agent>, Option<String>),
}

/// What the user calls it, in what they are told of it.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Word {
    #[default]
    Session,
    Thread,
}

impl Word {
    const PLACE: &str = "{it}";

    /// `text` with the word where it has `{it}`.
    pub(crate) fn within(self, text: &str) -> String {
        let word = match self {
            Self::Session => "session",
            Self::Thread => "thread",
        };
        text.replace(Self::PLACE, word)
    }
}

/// What there is to show a session on.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Screen {
    #[serde(default)]
    pub word: Word,
    /// It draws styled lines and what plugins show. Otherwise the worker is refused those.
    pub is_rich: bool,
    /// It draws a [`Milestone`](crate::view::Milestone), and what was
    /// [spent](crate::view::Spent) on a call. Needs the feature `milestones`.
    #[serde(default)]
    pub has_milestones: bool,
    /// How tool output is drawn, in the shape of `makima_protocol::tool::Appearance`.
    pub appearance: Raw,
    /// The names of its themes, if the user can choose one.
    #[serde(default)]
    pub themes: Vec<String>,
    /// What it can do besides, by the names in `makima-client/src/surfaces.rs`. What is not in here is
    /// refused for it.
    #[serde(default)]
    pub own_menus: Vec<String>,
}

/// What whoever holds the session knows of it.
#[derive(Clone, Copy, Debug, Default)]
pub struct Around<'a> {
    /// Until the journal has one.
    pub title: &'a str,
    /// Until an agent runs.
    pub cwd: &'a str,
    /// What people call the machine that it runs on.
    pub machine: &'a str,
}

/// What a session has at hand while it handles something.
pub struct Turn<'a> {
    pub now: Time,
    pub around: Around<'a>,
    pub out: &'a mut Out,
}

/// As `makima_protocol::window::Size`.
#[derive(Clone, Copy, Eq, PartialEq, Serialize)]
pub struct Cells {
    pub width: u16,
    pub height: u16,
}

/// See the [crate] for what whoever holds it has to do.
pub struct Session {
    id: String,
    word: Word,
    /// See [`Self::without_fields`].
    has_fields: bool,
    /// The last run that the holder shows, if none goes on there. As
    /// `makima_protocol::acp::PromptMeta::shown`.
    shown: Option<u64>,
    /// No agent goes on by itself while its holder waits for something.
    is_held: bool,
    appearance: Raw,
    cells: Option<Cells>,
    /// Nobody looks at it any more.
    is_left: bool,
    step: Step,
    /// While there is a link.
    connection: Option<Connection<About>>,
    /// Since when nothing goes there, and why.
    lost: Option<(Time, String)>,
    alive_by: Option<Time>,
    /// The link of a session that was left ends then, if a stop is not confirmed.
    stopped_by: Option<Time>,
    journal: Journal,
    /// From a replay that started over. It takes the place of the other one once it is complete.
    coming: Option<Journal>,
    cursor: Cursor,
    lives: Lives,
    calls: Calls,
    items: Items,
    /// Empty unless its holder asks for [all of them](Self::show_all).
    conversations: Conversations,
    looks: Looks,
    asks: Asks,
    attention: Attention,
    /// The user put off this ask, until the next message.
    put_off: Option<String>,
    is_covered: bool,
    queue: Queue,
    commands: Commands,
    /// What was in the field once the last command that may leave had gone out of it.
    leaving: Option<String>,
    workplaces: BTreeMap<String, Workplace>,
    #[cfg(any(test, feature = "saved"))]
    states: Option<States>,
    setups: Setups,
    surfaces: Surfaces,
    dialogs: Dialogs,
    tasks: Tasks,
    /// Commands of the user that run, each with the agent that they are beside.
    shells: BTreeMap<String, String>,
    /// Agents that the user stopped, and that the worker said nothing about yet. Whether a turn ran.
    stopping: BTreeMap<String, bool>,
    last_shell: u32,
    /// Requests that somebody outside waits for.
    asked: Vec<QuestionId>,
    told: Told,
}

#[cfg(any(test, feature = "saved"))]
impl Session {
    /// For a holder that wants everything that is [`Saved`], which is large, and what the worker says of agents.
    #[must_use]
    pub fn keeping_all(self) -> Self {
        Self {
            journal: self.journal.keeping_all(),
            states: Some(States::default()),
            ..self
        }
    }

    /// All that is saved, for a holder that has it [kept](Self::keeping_all). Without the replay that is on
    /// its way.
    #[must_use]
    pub fn saved(&self) -> Option<&Saved> {
        self.journal.saved()
    }

    /// How an agent stands towards new input, as a `makima_protocol::input::InputState`. This and the
    /// next ones are for a holder that has all [kept](Self::keeping_all).
    #[must_use]
    pub fn input(&self, agent: &str) -> Option<Latest<'_>> {
        self.states.as_ref()?.input(agent)
    }

    /// What an agent runs with, if it does, as a `makima_protocol::config::AgentConfig`.
    #[must_use]
    pub fn config(&self, agent: &str) -> Option<Latest<'_>> {
        let version = self.states.as_ref()?.config(agent)?;
        let raw = self.setups.config(agent)?;
        Some(Latest { version, raw })
    }

    /// What all agents of the session have, as a `makima_protocol::session::SessionState`.
    #[must_use]
    pub fn shared(&self) -> Option<Latest<'_>> {
        self.states.as_ref()?.session()
    }

    /// As a `makima_protocol::model::ModelList`.
    #[must_use]
    pub fn models(&self) -> Option<Latest<'_>> {
        self.states.as_ref()?.models()
    }

    /// After a lost link the worker told all that it knows again. For a holder that subscribed
    /// [itself](Self::joins).
    pub fn is_told_again(&mut self) {
        if let Some(states) = &mut self.states {
            states.told_again();
        }
    }
}

impl Session {
    #[must_use]
    pub fn new(id: String, screen: &Screen) -> Self {
        let is_built = cfg!(any(test, feature = "milestones"));
        debug_assert!(is_built || !screen.has_milestones, "the feature is missing");
        let surfaces = Surfaces::new(&id, screen);
        let dialogs = Dialogs::new(&id, screen.is_rich, screen.word);
        Self {
            word: screen.word,
            has_fields: false,
            shown: None,
            is_held: false,
            id,
            appearance: screen.appearance.clone(),
            cells: None,
            is_left: false,
            step: Step::Away,
            connection: None,
            lost: None,
            alive_by: None,
            stopped_by: None,
            journal: Journal::new(screen.has_milestones),
            coming: None,
            cursor: Cursor::default(),
            lives: Lives::new(screen.word),
            calls: Calls::new(screen.is_rich, screen.has_milestones),
            items: Items::default(),
            conversations: Conversations::default(),
            looks: Looks::default(),
            asks: Asks::default(),
            attention: Attention::default(),
            put_off: None,
            is_covered: false,
            queue: Queue::default(),
            commands: Commands::new(screen.themes.clone()),
            leaving: None,
            workplaces: BTreeMap::new(),
            #[cfg(any(test, feature = "saved"))]
            states: None,
            setups: Setups::new(screen.is_rich),
            surfaces,
            dialogs,
            tasks: Tasks::default(),
            shells: BTreeMap::new(),
            stopping: BTreeMap::new(),
            last_shell: 0,
            asked: Vec::new(),
            told: Told::default(),
        }
    }

    /// For a holder that has the fields of the user itself, with their drafts and the history. So messages
    /// come with [`Self::send`], and what comes back goes out as [`FieldNews`].
    #[must_use]
    pub fn without_fields(self) -> Self {
        Self {
            has_fields: true,
            ..self
        }
    }

    /// Which run its holder showed last, if none goes on there. What is sent then may start one, and the
    /// holder draws the message itself.
    pub fn shows(&mut self, last_run: Option<u64>) {
        self.shown = last_run;
    }

    /// On a new screen, after it was left and its link stayed.
    pub fn opens(&mut self) {
        self.is_left = false;
        self.stopped_by = None;
        self.told = Told::default();
        self.attention = Attention::default();
        self.put_off = None;
        self.is_covered = false;
        self.items.opens();
        self.lives.opens();
        self.calls.opens();
        self.setups.opens();
        self.surfaces.opens();
        self.dialogs.opens();
        self.tasks.wanted(false);
        self.asks.opens();
        self.queue.opens();
    }

    /// Nobody looks at it any more.
    pub fn leaves(&mut self, now: Time) {
        self.is_left = true;
        if !self.stopping.is_empty() {
            self.stopped_by = Some(now.after(STOP_LIMIT));
        }
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self.step, Step::Ready)
    }

    /// Whether the user would miss something if the link ended now.
    #[must_use]
    pub fn is_busy(&self, composer: Option<&Composer>) -> bool {
        let is_held = composer.is_some_and(Composer::is_held);
        // The worker ends a command with the link of whoever runs it.
        let is_running = !self.shells.is_empty();
        let is_stopping = !self.stopping.is_empty();
        self.is_ready()
            && (is_held
                || is_running
                || is_stopping
                || !self.queue.is_settled()
                || self.surfaces.is_saving())
    }

    /// Commands of the user run over this link, and nobody but it can stop them.
    #[must_use]
    pub fn has_shells(&self) -> bool {
        !self.shells.is_empty()
    }

    /// Whether somebody is in a browser because of a login here.
    #[must_use]
    pub fn is_logging_in(&self) -> bool {
        self.dialogs.is_logging_in()
    }

    /// What no worker confirmed yet, with the agent as in [`Composer::take_drafts`]. Whoever [has the
    /// fields](Self::without_fields) gets its id.
    pub fn unsettled(&self) -> impl Iterator<Item = Unsettled<'_>> {
        let unsettled = self.queue.unsettled();
        unsettled.map(|unsettled| match self.has_fields {
            true => unsettled,
            false => Unsettled {
                agent: self.draft_of(unsettled.agent),
                ..unsettled
            },
        })
    }

    /// The agent on screen, once one is known.
    fn agent(&self) -> Option<String> {
        let agent = self.items.agent(&self.journal);
        (!agent.is_empty()).then(|| agent.to_owned())
    }

    /// What the draft for this agent is called.
    fn draft_of<'a>(&self, agent: &'a str) -> &'a str {
        if self.journal.root() == Some(agent) {
            MAIN
        } else {
            agent
        }
    }

    /// The draft of the agent on screen comes to the front.
    fn bring_draft(&self, composer: &mut Composer) {
        composer.turn_to(self.draft_of(self.items.agent(&self.journal)));
    }

    /// Why nothing can be sent.
    fn barred(&self) -> Option<String> {
        let reason = match self.step {
            Step::Ready => return None,
            Step::Reading | Step::Read => READ_ONLY,
            _ if self.lost.is_some() => NOT_CONNECTED,
            _ => OPENING,
        };
        Some(self.word.within(reason))
    }

    fn tell(&self, turn: &mut Turn<'_>, text: String, is_error: bool) {
        turn.out.tell(Notice {
            text,
            is_error,
            is_from_behind: self.is_left,
            is_kept: false,
        });
    }

    /// As [`Self::tell`], for what may concern an agent that is not on screen.
    fn tell_of(&self, turn: &mut Turn<'_>, agent: &str, text: &str, is_error: bool) {
        let (agent, shown) = (self.draft_of(agent), self.items.agent(&self.journal));
        let text = if agent == self.draft_of(shown) {
            text.to_owned()
        } else {
            format!("{}: {text}", self.name_of(agent))
        };
        self.tell(turn, text, is_error);
    }

    /// What the user calls an agent that is not on screen.
    fn name_of(&self, agent: &str) -> String {
        let mut agents = self.journal.agents().into_iter();
        let named = agents.find(|it| it.id == agent && !it.name.is_empty());
        named.map_or_else(|| MAIN_AGENT.to_owned(), |it| it.name)
    }

    fn ask(&mut self, turn: &mut Turn<'_>, call: &Call, about: About) -> Option<i64> {
        let connection = self.connection.as_mut()?;
        let (request, line) = connection.ask(call, about);
        turn.out.write(line);
        Some(request)
    }

    fn notify(&self, turn: &mut Turn<'_>, call: &Call) {
        self.write(turn, || notification(call));
    }

    fn write(&self, turn: &mut Turn<'_>, line: impl FnOnce() -> String) {
        if self.connection.is_some() {
            turn.out.write(line());
        }
    }

    fn session(&self) -> SessionParams {
        SessionParams {
            session_id: self.id.clone(),
        }
    }

    // The link

    /// After everything that may have changed something, while somebody looks at it.
    pub fn look_up(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        self.bring_draft(composer);
        if self.is_ready() {
            self.ask_around(turn);
            self.follow_plan(turn, composer);
        }
        let ask = self.asks.first();
        self.put_off
            .take_if(|put_off| ask != Some(put_off.as_str()));
        let raised = Raised {
            // It comes up anew once it is wanted again.
            ask: ask.filter(|_| self.put_off.is_none()).map(str::to_owned),
            has_plan: self.dialogs.has_raised_plan(),
            is_covered: self.is_covered
                || self.surfaces.has_the_keys()
                || self.dialogs.has_other_than_plan(),
        };
        self.attention.raise(turn.now, raised);
        let agent = self.items.agent(&self.journal);
        self.queue.look_up(turn.now, agent);
    }

    /// For what the screen lacks, and tells plugins what is on it.
    fn ask_around(&mut self, turn: &mut Turn<'_>) {
        let Self {
            id,
            journal,
            calls,
            items,
            ..
        } = self;
        if let Some((ids, call)) = items.ask_headers(id, journal, calls) {
            self.ask(turn, &call, About::Headers(ids));
        }
        for (call, asked) in self.calls.ask_refused(&self.journal) {
            self.ask(turn, &asked, About::LateBody(call));
        }
        for (writer, call) in self.items.ask_writers(&self.journal) {
            self.ask(turn, &call, About::Name(writer));
        }
        self.ask_looks(turn);
        let shown = self.agent().unwrap_or_default();
        let lives = &self.lives;
        let is_working = |agent: &str| lives.is_working(agent);
        let front = self.setups.front(&self.id);
        let views = self
            .setups
            .views(&self.id, &self.journal, &shown, is_working);
        if let Some(views) = views {
            self.notify(turn, &views);
            // A plugin may look at the views when it hears of it.
            if let Some(front) = front {
                self.notify(turn, &front);
            }
        }
    }

    /// Why nothing goes there, before there is a link or without one. The time does not start anew with
    /// each try.
    pub fn away(&mut self, now: Time, reason: String) {
        let since = self.lost.as_ref().map_or(now, |(since, _)| *since);
        self.lost = Some((since, reason));
    }

    /// Everything that was asked is void.
    fn void(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        self.alive_by = None;
        self.stopped_by = None;
        self.coming = None;
        #[cfg(any(test, feature = "saved"))]
        if let Some(states) = &mut self.states {
            states.lost();
        }
        self.setups.lost();
        self.surfaces.lost();
        if self.dialogs.is_logging_in() && !self.is_left {
            self.tell(turn, LOGIN_LOST.to_owned(), true);
        }
        self.dialogs.lost();
        if self.is_left && !self.shells.is_empty() {
            self.tell(turn, self.word.within(SHELL_LOST_BEHIND), true);
        }
        for (id, _) in mem::take(&mut self.shells) {
            self.cut_shell(&id, SHELL_LOST);
            if self.has_fields {
                turn.out.field_news(FieldNews::ShellLost { id });
            }
        }
        self.lives.lost();
        self.journal.lost();
        self.calls.lost();
        self.items.lost();
        self.conversations.lost();
        self.looks.changed();
        self.asks.lost();
        self.commands.lost();
        self.answer_none(turn.out);
        if !mem::take(&mut self.stopping).is_empty() {
            self.tell(turn, self.word.within(MAY_GO_ON), true);
        }
        if self.has_fields {
            for (agent, number) in self.queue.running_commands() {
                turn.out.field_news(FieldNews::Back {
                    agent,
                    messages: vec![Message {
                        number,
                        ..Message::default()
                    }],
                    why: Why::Failed(COMMAND_LOST.to_owned()),
                });
            }
        }
        let returned = self.queue.lost();
        let mut messages: BTreeMap<String, Vec<Message>> = BTreeMap::new();
        for (agent, message) in returned.messages {
            messages.entry(agent).or_default().push(message);
        }
        for (agent, messages) in messages {
            let why = Why::Lost(returned.may_have_arrived);
            self.comes_back(turn, composer, &agent, messages, why);
        }
        if returned.lacks_pictures {
            self.tell(turn, LACKS_PICTURES.to_owned(), true);
        }
    }

    /// The link is gone.
    pub fn lost(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, reason: String) {
        self.connection = None;
        self.let_go(turn, composer);
        self.away(turn.now, reason);
    }

    /// The holder has every message that [no worker confirmed](Self::unsettled) back, and an answer to
    /// one of them counts for nothing any more. Everything else goes on, as the holder may stay.
    pub fn forgets_messages(&mut self) {
        self.queue.lost();
    }

    /// Ends the link, for this reason.
    fn give_up(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, reason: String) {
        self.let_go(turn, composer);
        self.away(turn.now, reason);
    }

    /// Ends the link if there is one. What was read out needs none to stay on screen.
    pub fn let_go(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        if self.connection.take().is_some() {
            turn.out.push(Effect::HangUp);
        }
        self.void(turn, composer);
        if !matches!(self.step, Step::Read) {
            self.step = Step::Away;
        }
    }

    /// From here on a worker is at the other end, and got requests up to `last_id` before.
    pub fn connected(&mut self, turn: &mut Turn<'_>, last_id: i64) {
        self.connection = Some(Connection::after(last_id));
        self.notify(turn, &Call::new(APPEARANCE, &self.appearance));
        if let Some(cells) = &self.cells {
            self.notify(turn, &Call::new(SCREEN, cells));
        }
        let after_ord = self.cursor.after();
        let params = SubscribeParams {
            session_id: self.id.clone(),
            after_ord,
            log_version: after_ord.and(self.cursor.log_version),
            held: self.is_held,
        };
        self.ask(turn, &Call::new(SUBSCRIBE, &params), About::Subscribe);
        self.step = Step::Subscribing;
    }

    /// The holder follows the session already, over a connection that has other things on it too. It
    /// brings what is about the session from here on, and answers with a number above `last_id`.
    pub fn joins(&mut self, turn: &mut Turn<'_>, last_id: i64) {
        self.connection = Some(Connection::after(last_id));
        self.step = Step::Ready;
        self.lost = None;
        let sync = Call::new(SESSION_SYNC, &self.session());
        self.ask(turn, &sync, About::Asked);
    }

    /// Whether agents wait for the user from here on, also over the next link. It can be said before
    /// there is one, so that none goes on in between.
    pub fn hold(&mut self, turn: &mut Turn<'_>, is_held: bool) {
        if self.is_held == is_held {
            return;
        }
        self.is_held = is_held;
        let params = HoldParams {
            session_id: self.id.clone(),
            held: is_held,
        };
        self.notify(turn, &Call::new(SESSION_HOLD, &params));
    }

    /// The worker tells the new title to everybody. Without one the user hears why it stays.
    pub fn rename(&mut self, turn: &mut Turn<'_>, title: String) {
        let session_id = self.id.clone();
        let params = TitleParams { session_id, title };
        self.tell_worker(turn, &Call::new(SESSION_TITLE, &params));
    }

    /// Has it saved although nobody wrote anything in it yet.
    pub fn save(&mut self, turn: &mut Turn<'_>) {
        self.tell_worker(turn, &Call::new(SESSION_SAVE, &self.session()));
    }

    fn tell_worker(&self, turn: &mut Turn<'_>, call: &Call) {
        match self.barred() {
            Some(reason) => turn.out.notice(reason, true),
            None => self.notify(turn, call),
        }
    }

    /// The device slept, so whatever looks alive may not be.
    pub fn awake(&mut self, turn: &mut Turn<'_>) {
        if self.is_ready() && self.alive_by.is_none() {
            self.alive_by = Some(turn.now.after(ALIVE_LIMIT));
            let sync = Call::new(SESSION_SYNC, &self.session());
            self.ask(turn, &sync, About::Alive);
        }
    }

    /// Something came from the worker, even if it is no whole line yet.
    pub fn shows_life(&mut self) {
        self.alive_by = None;
    }

    /// Whether the worker did not show in time that it is alive.
    #[must_use]
    pub fn is_silent(&self, now: Time) -> bool {
        self.alive_by.is_some_and(|at| at <= now)
    }

    /// Tool output is drawn in another way, also what is on screen already.
    pub fn appear(&mut self, turn: &mut Turn<'_>, appearance: &Raw) {
        self.appearance.clone_from(appearance);
        if self.is_ready() {
            self.notify(turn, &Call::new(APPEARANCE, appearance));
            for (call, asked) in self.calls.ask_again(&self.journal) {
                self.ask(turn, &asked, About::Body(call));
            }
        }
    }

    /// The screen has this much room. Before there is a link it is told with that.
    pub fn resize(&mut self, turn: &mut Turn<'_>, cells: Cells) {
        let is_new = self.cells.replace(cells) != Some(cells);
        if is_new && matches!(self.step, Step::Ready | Step::Subscribing) {
            self.notify(turn, &Call::new(SCREEN, &cells));
        }
    }

    /// Everything up to now is here.
    fn subscribed(&mut self, turn: &mut Turn<'_>, how: &Subscribed) {
        self.cursor.caught_up(how.log_version, how.next_ord);
        self.catches_up();
        self.step = Step::Ready;
        self.lost = None;
        let sync = Call::new(SESSION_SYNC, &self.session());
        self.ask(turn, &sync, About::Asked);
        self.ask_history(turn);
        for (call, asked) in self.calls.ask_again(&self.journal) {
            self.ask(turn, &asked, About::Body(call));
        }
        self.surfaces.ready();
    }

    /// The replay is complete that the last `JOURNAL_START` began. For a holder that subscribed
    /// [itself](Self::joins).
    pub fn catches_up(&mut self) {
        if let Some(mut journal) = self.coming.take() {
            journal.takes_over(&self.journal);
            self.journal = journal;
            self.lives.replaced(&self.journal);
            self.items.replaced();
            self.conversations.replaced();
        }
        self.lives.ready();
    }

    /// Each call that the model of this agent made, the newest first.
    pub fn calls_of<'a>(&'a self, agent: &str) -> impl Iterator<Item = ModelCall<'a>> + use<'a> {
        self.journal.calls_of(agent)
    }

    fn ask_history(&mut self, turn: &mut Turn<'_>) {
        let limit = MOST_RECALLED;
        let call = Call::new(STATE_GET, &HistoryOf::List { limit });
        self.ask(turn, &call, About::History);
    }

    // Without a worker

    /// The journal comes from its beginning, in [pages](Self::read_page).
    pub fn reads(&mut self) {
        self.coming = Some(self.journal.anew());
        self.step = Step::Reading;
    }

    pub fn read_page<'a>(&mut self, out: &mut Out, records: impl Iterator<Item = &'a str>) {
        if let Some(journal) = &mut self.coming {
            for record in records {
                journal.read(out, record);
            }
        }
    }

    /// That was the last page.
    pub fn read_out(&mut self) {
        self.journal = self.coming.take().unwrap_or_default();
        self.cursor = Cursor::default();
        self.lives.rests(&self.journal);
        self.items.replaced();
        self.asks.rest();
        self.queue.rests();
        self.surfaces.rest();
        self.dialogs.rest();
        self.step = Step::Read;
        self.lost = None;
    }

    /// What was read out does not count any more: a worker can run again.
    pub fn is_back(&mut self) {
        self.step = Step::Away;
    }

    // What the worker says

    /// One line of the worker, without its end.
    pub fn hear(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, line: &[u8]) {
        let Some(connection) = &mut self.connection else {
            return;
        };
        let heard = match connection.hear(line) {
            Ok(Some(heard)) => heard,
            Ok(None) => return,
            Err(problem) => return turn.out.log(problem),
        };
        match heard {
            Heard::TurnedAway(failure) => self.give_up(turn, composer, failure.message),
            Heard::Notice { method, params } => {
                // A holder with fields tells the user itself what went wrong in a conversation.
                let is_dropped = (self.is_left && !OF_WHOEVER_LEFT.contains(&method.as_str()))
                    || (self.has_fields && method == SESSION_EVENT);
                let before = turn.out.notices();
                self.hear_notice(turn, composer, &method, &params);
                // The user may come back while the link is there, but is told nothing until then.
                if is_dropped {
                    turn.out.hush(before);
                }
            }
            Heard::Question(question) => self.hear_question(turn, composer, &question),
            Heard::Answer {
                request,
                about,
                answer,
            } => self.hear_answer(turn, composer, request, about, answer),
        }
    }

    fn hear_notice(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        method: &str,
        params: &Raw,
    ) {
        let out = &mut *turn.out;
        match method {
            JOURNAL_START => {
                if let Some(ReplayStart { after_ord }) = read(out, method, params) {
                    self.cursor.started(after_ord);
                    self.coming = after_ord.is_none().then(|| self.journal.anew());
                }
            }
            JOURNAL => {
                let Some(Entry {
                    ord,
                    is_live,
                    record,
                }) = read(out, method, params)
                else {
                    #[cfg(any(test, feature = "saved"))]
                    self.coming.as_mut().unwrap_or(&mut self.journal).save_gap();
                    return;
                };
                self.cursor.received(ord, is_live);
                #[cfg(any(test, feature = "saved"))]
                let journal = self.coming.as_mut().unwrap_or(&mut self.journal);
                #[cfg(any(test, feature = "saved"))]
                journal.save(out, record.raw, &record.it);
                if let Some(coming) = &mut self.coming {
                    coming.apply(out, record.it);
                    return;
                }
                let change = self.journal.apply(out, record.it);
                if self.has_fields {
                    for agent in &change.went_back {
                        let agent = agent.clone();
                        out.field_news(FieldNews::WentBack { agent });
                    }
                }
                self.lives.recorded(&change);
                self.calls.recorded(&change);
                self.calls.forget_drawn(&self.journal, &change);
                self.items.recorded(&self.journal, &change);
                self.conversations.recorded(&self.journal, &change);
                self.keep_unsaid();
            }
            JOURNAL_SAVED => {
                if let Some(SavedUpTo { ord, later }) = read(out, method, params) {
                    self.cursor.saved(ord, later);
                }
            }
            SESSION_EVENT => {
                if let Some(happened) = read(out, method, params) {
                    self.happened(turn, happened);
                }
            }
            SESSION_INPUT => {
                if let Some(standing) = read::<Standing>(out, method, params) {
                    let is_idle = standing.status == IDLE;
                    self.lives.stands(&standing.agent, is_idle);
                    if is_idle {
                        let change = self.journal.rests(&standing.agent);
                        self.calls.recorded(&change);
                    }
                    self.keep_unsaid();
                    #[cfg(any(test, feature = "saved"))]
                    if let Some(states) = &mut self.states {
                        states.stands(&standing.agent, standing.lifecycle.as_deref(), params);
                    }
                    self.queue.stands(standing);
                }
            }
            SESSION_CONFIG => {
                if let Some(news) = read::<ConfigNews>(out, method, params) {
                    let config = news.config.as_ref();
                    let workplace = config.and_then(|it| read::<Workplace>(out, method, it));
                    match workplace {
                        Some(workplace) => self.workplaces.insert(news.agent.clone(), workplace),
                        None => self.workplaces.remove(&news.agent),
                    };
                    #[cfg(any(test, feature = "saved"))]
                    if let Some(states) = &mut self.states {
                        states.configured(&news.agent, news.config.is_some());
                    }
                    self.setups.configured(news);
                }
            }
            SESSION_STATE => {
                if let Some(news) = read::<SessionNews>(out, method, params) {
                    self.lives.saves(news.save_error.as_deref());
                    #[cfg(any(test, feature = "saved"))]
                    if let Some(states) = &mut self.states {
                        states.shares(params);
                    }
                    self.setups.stands(news);
                }
            }
            MODES_LIST => {
                if let Some(modes) = read(out, method, params) {
                    self.setups.have_modes(modes);
                }
            }
            MODELS_LIST => {
                if let Some(models) = read(out, method, params) {
                    #[cfg(any(test, feature = "saved"))]
                    if let Some(states) = &mut self.states {
                        states.have_models(params);
                    }
                    self.setups.have_models(models);
                }
            }
            SESSION_ADMITTED => {
                // A refused one is answered with an error, and that gives it back.
                if let Some(Admission { request, outcome }) = read(out, method, params)
                    && let Some(admitted) = outcome.admitted
                    && let Ok(request) = request.text().parse()
                {
                    if self.has_fields
                        && let Some((agent, number, text)) = self.queue.sent(request)
                        && let Some(admitted) = read::<AdmittedAs>(out, method, &admitted)
                    {
                        out.field_news(FieldNews::Admitted {
                            agent: agent.to_owned(),
                            number,
                            text: text.to_owned(),
                            presentation: admitted.presentation,
                            is_starting: admitted.is_starting,
                        });
                    }
                    self.queue.confirmed(request);
                }
            }
            SESSION_CANCELLED => {
                if let Some(Stopped {
                    agent,
                    outcome,
                    dropped,
                }) = read(out, method, params)
                {
                    let stopping = self.stopping.remove(&agent);
                    self.stopped_by.take_if(|_| self.stopping.is_empty());
                    if let Some(fence) = outcome.fence {
                        self.lives.stopped(&agent, fence);
                        let change = self.journal.stopped(&agent);
                        self.calls.recorded(&change);
                        self.keep_unsaid();
                    }
                    let mut back = Vec::new();
                    if let Some(reason) = outcome.refused {
                        out.notice(reason, true);
                        back = self.queue.goes_on(&agent);
                    }
                    if let Some(has_turn) = stopping.filter(|_| self.has_fields) {
                        if let Some(fence) = outcome.fence {
                            out.field_news(FieldNews::Stopped {
                                agent: agent.clone(),
                                fence,
                                has_turn,
                            });
                        }
                        back.extend(dropped.into_iter().filter_map(message_of));
                        self.comes_back(turn, composer, &agent, back, Why::Dropped);
                    }
                }
            }
            ANSWERED => {
                if let Some(over) = read::<AskOver>(out, method, params)
                    && self.asks.is_over(&over).is_some()
                {
                    if self.has_fields {
                        let params = params.clone();
                        return out.field_news(FieldNews::Answered { params });
                    }
                    let client = over.client.as_deref().unwrap_or_default();
                    out.notice(format!("{ANSWERED_ON} {client}"), false);
                }
            }
            ASK_WITHDRAWN => {
                if let Some(over) = read(out, method, params)
                    && let Some(id) = self.asks.is_over(&over)
                    && self.has_fields
                {
                    out.field_news(FieldNews::Withdrawn { id });
                }
            }
            TOOL_BUF => {
                let news = read::<BufferNews>(out, method, params);
                let resync = news.and_then(|news| self.calls.updated(&self.id, news));
                if let Some(resync) = resync {
                    self.notify(turn, &resync);
                }
            }
            TOOL_REDRAWN => {
                if let Some(Redrawn { id, body, header }) = read(out, method, params) {
                    self.calls.drawn(&id, Body { body, header });
                }
            }
            COMMANDS_LIST => {
                if let Some(CommandList { commands }) = read(out, method, params) {
                    self.commands.listed(commands);
                }
            }
            COMMANDS_NEWS => {
                match read::<CommandReport>(out, method, params).map(|report| report.news) {
                    Some(CommandNews::Ran { outcome }) => self.ran(turn, outcome),
                    Some(CommandNews::Replied { command, text }) => {
                        self.reply_of(turn, format!("{command}\n\n{text}"), true);
                    }
                    Some(CommandNews::Failed { message }) => out.notice(message, true),
                    Some(CommandNews::Unknown) | None => {}
                }
            }
            COMMANDS_COMPLETE_UPDATE => {
                if let Some(completion) = read::<Completion>(out, method, params) {
                    self.commands.completed(composer.writing(), completion);
                }
            }
            MCP_LIST => {
                if let Some(servers) = read(out, method, params) {
                    self.dialogs.have_servers(servers);
                }
            }
            LOGIN_NEWS => {
                if let Some(report) = read(out, method, params) {
                    self.dialogs.hear_login(out, report);
                    self.do_dialogs(turn, composer);
                }
            }
            SHELL_NEWS => match read(out, method, params) {
                Some(ShellReport { id, news }) if self.shells.contains_key(&id) => match news {
                    ShellNews::Output { content } => self.calls.shell_printed(id, content),
                    ShellNews::Done { output, is_error } => {
                        self.shells.remove(&id);
                        self.end_shell(&id, output, is_error);
                    }
                    ShellNews::Unknown => {}
                },
                _ => {}
            },
            UNSUBSCRIBED => self.give_up(turn, composer, self.word.within(CLOSED_THERE)),
            _ => {
                if self.surfaces.hear(out, turn.now, method, params) {
                    self.do_todos(turn, composer);
                }
            }
        }
    }

    /// What plugins or the user want, as [`Surfaces`] understood it.
    fn do_todos(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        for todo in self.surfaces.take_todos() {
            match todo {
                Todo::Writes => self.attention.wrote(turn.now),
                Todo::Tell(call) => self.notify(turn, &call),
                Todo::Save(call) => {
                    self.ask(turn, &call, About::Saved);
                }
                Todo::SaveLate { call, id, text } => {
                    self.ask(turn, &call, About::SavedLate(id, text));
                }
                Todo::Reply(reply) => self.replies(turn, &reply),
                Todo::Refuse {
                    request,
                    code,
                    message,
                } => self.reply(turn, &request, &Reply::Refusal(code, message)),
                Todo::Session { request, asked } => {
                    turn.out.push(Effect::Sessions { request, asked });
                }
                Todo::NewSession => {
                    let before = self.leaving.as_deref().filter(|_| self.is_leaving());
                    let typed = before.and_then(|before| composer.take_behind(before));
                    let typed = typed.unwrap_or_default();
                    turn.out.go(Go::New { typed });
                }
                Todo::Turn { is_next } => self.turn_on(composer, is_next),
                Todo::Focus { agent } => {
                    if self.journal.agents().iter().any(|known| known.id == agent) {
                        self.turn_to(composer, Some(agent));
                    } else {
                        turn.out.notice(NO_SUCH_AGENT.to_owned(), true);
                    }
                }
                Todo::DeleteNewest => {
                    let agent = self.items.agent(&self.journal);
                    if let Some(id) = self.queue.newest(agent) {
                        self.unqueue(turn, &id, false);
                    }
                }
                Todo::Recall { is_older } => {
                    self.attention.wrote(turn.now);
                    composer.recall(is_older);
                }
                Todo::RecallOne {
                    request,
                    id,
                    listed,
                } => {
                    self.attention.wrote(turn.now);
                    let at = listed.iter().position(|entry| entry.id == id);
                    let listed = listed.into_iter().map(|entry| entry.text).collect();
                    let is_there = at.is_some_and(|at| composer.recall_one(listed, at));
                    let reply = match is_there {
                        true => Reply::Answer(NOTHING.to_owned()),
                        false => Reply::Refusal(SESSION_REFUSED_CODE, UNKNOWN_PROMPT.to_owned()),
                    };
                    self.reply(turn, &request, &reply);
                }
                Todo::HistoryChanged { id } => {
                    self.dialogs.prompt_removed(id);
                    self.ask_history(turn);
                }
                Todo::Mention => {
                    composer.mention();
                    self.look_for(turn, composer);
                }
                Todo::LooksChanged => self.looks.changed(),
                Todo::NamesChanged { is_thinking } => {
                    self.items.names_changed(is_thinking);
                    self.conversations.names_changed(is_thinking);
                }
                Todo::Dialog(wanted) => {
                    let (out, dialogs) = (&mut *turn.out, &mut self.dialogs);
                    match wanted {
                        Wanted::Login => dialogs.log_in(),
                        Wanted::Servers => dialogs.show_servers(),
                        Wanted::PlanToggled => dialogs.toggle_plan(out),
                        Wanted::PlanSubmitted(agent) => dialogs.show_plan(out, agent),
                        Wanted::PlanEdited => dialogs.edit_plan(out),
                    }
                    self.do_dialogs(turn, composer);
                }
            }
        }
    }

    fn do_dialogs(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        for todo in self.dialogs.take_todos() {
            match todo {
                Do::Ask(call, about) => {
                    self.ask(turn, &call, About::Dialog(about));
                }
                Do::Tell(call) => self.notify(turn, &call),
                Do::Draft { agent, text } => {
                    let prompt = Message {
                        text,
                        ..Message::default()
                    };
                    composer.take_back(self.draft_of(&agent), vec![prompt]);
                }
                Do::Recall { listed, at } => {
                    self.attention.wrote(turn.now);
                    composer.recall_one(listed, at);
                }
                Do::Plan { agent, path, text } => self.journal.show_plan(&agent, path, text),
                Do::Go(place) => turn.out.go(place),
            }
        }
        self.lives.has_plan(self.dialogs.has_plan_aside());
    }

    /// Offers the plan of the agent on screen once it is written.
    fn follow_plan(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        let Some(agent) = self.agent() else {
            return;
        };
        let workplace = self.workplaces.get(&agent);
        let models = if self.dialogs.wants_models() {
            let models = self.setups.models(&agent);
            let models = models.map(|model| format!("{}/{}", model.provider, model.id));
            models.collect()
        } else {
            Vec::new()
        };
        self.dialogs.follow(Scene {
            is_main: self.journal.root() == Some(&agent),
            is_working: self.lives.is_working(&agent),
            path: workplace.and_then(|it| it.mode.plan_path.clone()),
            plan: self.journal.plan(&agent).unwrap_or_default(),
            model: self.setups.model(&agent).unwrap_or_default(),
            models,
            agent,
        });
        self.do_dialogs(turn, composer);
    }

    /// Shows this agent, or the main one.
    fn turn_to(&mut self, composer: &mut Composer, agent: Option<String>) {
        let agent = agent.filter(|agent| self.journal.root() != Some(agent));
        self.items.turn_to(agent);
        self.bring_draft(composer);
    }

    /// Shows the agent after or before the one on screen.
    fn turn_on(&mut self, composer: &mut Composer, is_next: bool) {
        let agents = self.journal.agents();
        let shown = self.items.agent(&self.journal);
        let place = agents.iter().position(|agent| agent.id == shown);
        let place = place.and_then(|place| {
            if is_next {
                place.checked_add(1)
            } else {
                place.checked_sub(1)
            }
        });
        if let Some(agent) = place.and_then(|place| agents.into_iter().nth(place)) {
            self.turn_to(composer, Some(agent.id));
        }
    }

    fn happened(&mut self, turn: &mut Turn<'_>, happened: Happened) {
        let journal = self.coming.as_mut().unwrap_or(&mut self.journal);
        let agent = happened.agent().or(journal.root()).map(str::to_owned);
        let Some(agent) = agent else {
            return;
        };
        let subagent = happened.subagent.as_ref();
        if let Some(described) = subagent.and_then(|it| it.described.as_ref()) {
            journal.name(&agent, &described.name);
            self.calls.described(described);
        }
        self.lives.happened(turn.out, journal, &agent, &happened);
        self.setups.happened(&agent, &happened.event);
        let change = journal.happened(&agent, &happened.event);
        self.calls.recorded(&change);
        self.calls.happened(journal, &agent, happened.event);
        self.keep_unsaid();
    }

    /// What agents wrote for nothing stays on screen.
    fn keep_unsaid(&mut self) {
        for (agent, unsaid) in self.lives.take_unsaid() {
            let change = self.journal.keep(&agent, unsaid);
            self.calls.recorded(&change);
            self.items.recorded(&self.journal, &change);
            self.conversations.recorded(&self.journal, &change);
        }
    }

    /// What came of a command.
    fn ran(&self, turn: &mut Turn<'_>, outcome: CommandOutcome) {
        match outcome {
            CommandOutcome::Text { text } => {
                let is_long = text.contains('\n') || text.chars().count() > READ_AT_ONCE;
                self.reply_of(turn, text, is_long);
            }
            CommandOutcome::Unknown => {}
        }
    }

    /// Shows what a command said. It is nowhere else, so what is not read at once stays until the
    /// user closes it.
    fn reply_of(&self, turn: &mut Turn<'_>, text: String, is_kept: bool) {
        turn.out.tell(Notice {
            text,
            is_error: false,
            is_from_behind: self.is_left,
            is_kept,
        });
    }

    fn hear_question(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, question: &Question) {
        let Question { id, method, params } = question;
        let (out, now) = (&mut *turn.out, turn.now);
        if self.is_left && !asks::is_ask(method) {
            let reply = Reply::Refusal(NO_CLIENT_ATTACHED_CODE, self.word.within(LEFT));
            return self.reply(turn, id, &reply);
        }
        if self.surfaces.asked(out, now, id.clone(), method, params) {
            return self.do_todos(turn, composer);
        }
        let machine = turn.around.machine;
        let Some(ask) = asks::ask(turn.out, method, params, machine) else {
            return self.refuse(turn, id);
        };
        if self.has_fields && !self.asks.knows(&ask) {
            turn.out.field_news(FieldNews::Asked {
                id: asks::id(&ask).to_owned(),
                method: method.clone(),
                params: params.clone(),
            });
        }
        if let Some(reply) = self.asks.asked(id.clone(), ask) {
            self.replies(turn, &reply);
        }
    }

    fn refuse(&self, turn: &mut Turn<'_>, question: &Raw) {
        self.write(turn, || refusal_of_unknown(question));
    }

    /// To a request of the worker.
    pub fn reply(&self, turn: &mut Turn<'_>, question: &Raw, reply: &Reply) {
        self.write(turn, || match reply {
            Reply::Answer(result) => answer(question, result),
            Reply::Refusal(code, reason) => refusal(question, *code, reason),
        });
    }

    /// To something that was [asked](FieldNews::Asked): the result, in JSON, or why it cannot be shown,
    /// with a code. The first answer of the user counts.
    pub fn answer(
        &mut self,
        turn: &mut Turn<'_>,
        ask: &str,
        answer: Result<String, (i64, String)>,
    ) {
        match self.asks.answer_as(ask, answer) {
            Some(asks::Answer::Given(reply)) => self.replies(turn, &reply),
            Some(asks::Answer::Refused {
                request,
                code,
                reason,
            }) => self.reply(turn, &request, &Reply::Refusal(code, reason)),
            None => {}
        }
    }

    fn replies(&self, turn: &mut Turn<'_>, asks::Reply { request, result }: &asks::Reply) {
        self.write(turn, || answer(request, result));
    }

    fn hear_answer(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        request: i64,
        about: About,
        answer: Result<Raw, Failure>,
    ) {
        match (about, answer) {
            (About::Subscribe, Ok(answer)) => {
                match read::<Subscribed>(turn.out, SUBSCRIBE, &answer) {
                    Some(how) => {
                        self.subscribed(turn, &how);
                        self.do_todos(turn, composer);
                    }
                    None => self.give_up(turn, composer, NOT_HERE.to_owned()),
                }
            }
            (About::Subscribe, Err(failure)) => {
                self.give_up(turn, composer, failure.message);
            }
            (About::Asked, Ok(_)) => {
                let settled = self.asks.synced().into_iter();
                for id in settled.filter(|_| self.has_fields) {
                    turn.out.field_news(FieldNews::Withdrawn { id });
                }
            }
            (About::Expand { agent }, answer) => {
                let Some(message) = self.queue.answered(request) else {
                    return;
                };
                let expanded = answer.and_then(|answer| {
                    let expansion = read::<Expansion>(turn.out, REFERENCES_EXPAND, &answer);
                    expansion.ok_or_else(|| Failure::here(NOT_HERE))
                });
                match expanded {
                    Ok(Expansion { text }) => self.prompt(turn, agent, message, &text),
                    Err(failure) => self.give_back(turn, composer, &agent, message, &failure),
                }
            }
            (About::Woken { agent, text }, answer) => {
                let Some(message) = self.queue.answered(request) else {
                    return;
                };
                match answer {
                    Ok(_) => self.prompt_awake(turn, agent, message, &text),
                    Err(failure) => self.give_back(turn, composer, &agent, message, &failure),
                }
            }
            (
                About::WokenFor {
                    agent,
                    change,
                    question,
                },
                Ok(_),
            ) => self.configure_awake(turn, &agent, &change, question),
            (
                About::WokenFor {
                    question: Some(question),
                    ..
                },
                Err(failure),
            ) => self.configured(turn, question, Err(failure)),
            (About::WokenFor { .. }, Err(failure)) => self.tell(turn, failure.message, true),
            (About::Configured(question), answer) => self.configured(turn, question, answer),
            (About::Prompt { agent }, Ok(result)) => {
                let result = read::<Prompted>(turn.out, SESSION_PROMPT, &result);
                let dropped = match result.is_some_and(|result| result.meta.is_dropped) {
                    true => self.queue.dropped(request),
                    false => {
                        self.queue.answered(request);
                        None
                    }
                };
                let back = self.queue.decided(request, dropped);
                self.comes_back(turn, composer, &agent, back, Why::Dropped);
            }
            (About::Prompt { agent }, Err(failure)) => {
                match self.queue.answered(request) {
                    Some(message) => self.give_back(turn, composer, &agent, message, &failure),
                    // The agent had it, and its turn failed.
                    None => self.lives.failed(&agent, &failure.message),
                }
                let back = self.queue.decided(request, None);
                self.comes_back(turn, composer, &agent, back, Why::Dropped);
            }
            (About::Run { number, .. }, Ok(outcome)) => {
                self.queue.answered(request);
                if self.has_fields {
                    turn.out.field_news(FieldNews::Ran { number, outcome });
                } else if let Some(outcome) = read(turn.out, COMMANDS_RUN, &outcome) {
                    self.ran(turn, outcome);
                }
            }
            (About::Run { agent, number, .. }, Err(failure)) if self.has_fields => {
                let message = Message {
                    number,
                    ..self.queue.dropped(request).unwrap_or_default()
                };
                let why = Why::Failed(failure.message);
                let messages = vec![message];
                turn.out.field_news(FieldNews::Back {
                    agent,
                    messages,
                    why,
                });
            }
            (
                About::Run {
                    agent, is_known, ..
                },
                Err(failure),
            ) => {
                if let Some(mut message) = self.queue.dropped(request) {
                    if is_known {
                        // The history has it, and only the pictures are nowhere else.
                        message.text.clear();
                    }
                    if !(message.text.is_empty() && message.pictures.is_empty()) {
                        composer.take_back(self.draft_of(&agent), vec![message]);
                    }
                }
                self.tell_of(turn, &agent, &failure.message, true);
            }
            (About::Ran(command), _) => self.queue.confirmed(command),
            (about @ (About::Delete | About::Edit | About::Stop), answer) => {
                let is_stop = matches!(about, About::Stop);
                self.unqueued(turn, composer, request, is_stop, answer);
            }
            (About::Headers(asked), Ok(headers)) => {
                if let Some(headers) = read::<Headers>(turn.out, TOOL_HEADERS, &headers) {
                    let late = self.calls.headed(asked, headers);
                    if let Some((ids, call)) = self.calls.ask_headers(&self.id, late.into_iter()) {
                        self.ask(turn, &call, About::Headers(ids));
                    }
                }
            }
            (About::Body(call), Ok(body)) => {
                if let Some(body) = read::<Body>(turn.out, &call, &body) {
                    self.calls.drawn(&call, body);
                }
            }
            (About::LateBody(call), Ok(body)) => {
                if let Some(body) = read::<Body>(turn.out, &call, &body)
                    && !self.calls.has_body(&call)
                {
                    self.calls.drawn(&call, body);
                }
            }
            (About::Search(search), answer) => self.found(turn, composer, search, answer.ok()),
            (About::History, Ok(history)) => {
                if let Some(History { entries }) = read(turn.out, STATE_GET, &history) {
                    composer.remembers(entries.into_iter().map(|entry| entry.text).collect());
                }
            }
            (About::Looks(asked), answer) => {
                let drawn = answer.ok();
                let drawn =
                    drawn.and_then(|it| read::<Renderings>(turn.out, REFERENCES_RENDER, &it));
                let changed = self.looks.answered(asked, drawn.map(|it| it.renderings));
                self.items.relooked(&changed);
                self.conversations.relooked(&changed);
            }
            (About::Name(writer), Ok(name)) => {
                let name = read::<WriterName>(turn.out, MESSAGE_LABEL, &name);
                let name = name.and_then(|name| name.label);
                if self.has_fields {
                    self.conversations.named(writer, name);
                } else {
                    self.items.named(writer, name);
                }
            }
            (About::Saved, answer) => {
                self.surfaces.saved(turn.out, answer.as_ref().map(drop));
                self.do_todos(turn, composer);
            }
            (About::SavedLate(id, text), answer) => {
                let answer = answer.as_ref().map(drop);
                self.surfaces.saved_late(turn.out, (id, text), answer);
                self.do_todos(turn, composer);
            }
            (About::Dialog(about), answer) => {
                if let Some(notice) = self.dialogs.answered(turn.out, about, answer) {
                    self.tell(turn, notice.text, notice.is_error);
                }
                self.do_dialogs(turn, composer);
            }
            (About::Told, Err(failure)) => self.tell(turn, failure.message, true),
            (
                about @ (About::Asked
                | About::Headers(_)
                | About::Body(_)
                | About::LateBody(_)
                | About::History
                | About::Name(_)),
                Err(Failure { message, .. }),
            ) => {
                if let About::Body(call) = about {
                    self.calls.refused(&call);
                }
                turn.out.log(format!("a worker did not answer: {message}"));
            }
            (About::Alive | About::Told, _) => {}
        }
    }

    /// What went in before a stop is stopped with its turn, without a word. If nobody knows, the
    /// message comes back: twice is better than not at all.
    fn unqueued(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        request: i64,
        is_stop: bool,
        answer: Result<Raw, Failure>,
    ) {
        let answer = answer.map(|answer| read::<Unqueued>(turn.out, QUEUE_REMOVE, &answer));
        let found = match answer {
            Ok(Some(Unqueued {
                removed: Some(_),
                images,
            })) => Some(pictures(images)),
            Ok(Some(_)) => {
                if !is_stop {
                    self.tell(turn, RAN_ALREADY.to_owned(), false);
                }
                None
            }
            Ok(None) => Some(Vec::new()),
            Err(failure) => {
                if !is_stop {
                    self.tell(turn, failure.message, true);
                }
                is_stop.then(Vec::new)
            }
        };
        let (agent, messages) = self.queue.removed(request, found);
        if is_stop && !self.has_fields {
            return composer.take_back_stopped(self.draft_of(&agent), messages);
        }
        self.comes_back(turn, composer, &agent, messages, Why::Taken);
    }

    /// The user has them again.
    fn comes_back(
        &self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        agent: &str,
        messages: Vec<Message>,
        why: Why,
    ) {
        if messages.is_empty() {
            return;
        }
        if self.has_fields {
            let agent = agent.to_owned();
            return turn.out.field_news(FieldNews::Back {
                agent,
                messages,
                why,
            });
        }
        let draft = self.draft_of(agent);
        match why {
            Why::Dropped => composer.take_back_stopped(draft, messages),
            _ => composer.take_back(draft, messages),
        }
        match why {
            Why::Refused(reason) | Why::Failed(reason) => self.tell_of(turn, agent, &reason, true),
            Why::Lost(true) => self.tell_of(turn, agent, MAY_HAVE_ARRIVED, true),
            Why::Dropped => self.tell_of(turn, agent, DROPPED, false),
            Why::Lost(false) | Why::Taken | Why::Spare => {}
        }
    }

    fn give_back(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        agent: &str,
        message: Message,
        failure: &Failure,
    ) {
        let why = Why::Refused(failure.message.clone());
        self.comes_back(turn, composer, agent, vec![message], why);
    }

    fn found(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        search: Search,
        answer: Option<Raw>,
    ) {
        match search {
            Search::Walk(walk) => {
                let found = answer.and_then(|it| read::<Walked>(turn.out, FILES_LIST, &it));
                let wish = self.commands.walked(composer.writing(), walk, found);
                self.wish(turn, wish);
            }
            Search::References => {
                let found =
                    answer.and_then(|it| read::<References>(turn.out, REFERENCES_LIST, &it));
                self.commands.referenced(composer.writing(), found);
            }
            Search::Paths(question) => {
                let found =
                    answer.and_then(|it| read::<PathCompletion>(turn.out, FILES_COMPLETE, &it));
                if let Some(found) = found {
                    self.commands.pointed(composer.writing(), question, found);
                }
            }
        }
    }

    // What the user does

    pub fn act(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, act: SessionAction) {
        self.bring_draft(composer);
        match act {
            SessionAction::Earlier => self.items.earlier(),
            SessionAction::Agent { agent } => self.turn_to(composer, agent),
            SessionAction::Tasks { are_shown } => self.tasks.wanted(are_shown),
            SessionAction::Look { call, is_seen } => {
                let agent = self.agent().unwrap_or_default();
                self.look(turn, &agent, call, is_seen);
            }
            SessionAction::Click { call, line } => {
                if self.is_ready()
                    && let Some(clicked) = self.calls.click(&self.journal, &call, line)
                {
                    self.notify(turn, &clicked);
                }
            }
            SessionAction::Picture {
                question,
                item,
                picture,
            } => {
                let agent = self.agent().unwrap_or_default();
                let picture = self
                    .journal
                    .picture(&agent, item as usize, picture as usize);
                let picture = picture.map(|it| ShownPicture {
                    media_type: &it.media_type,
                    data: &it.data,
                });
                answer_picture(turn, question, picture);
            }
            SessionAction::Attachment { question, id } => {
                let picture = composer.picture(id).map(|it| ShownPicture {
                    media_type: &it.media_type,
                    data: &it.data,
                });
                answer_picture(turn, question, picture);
            }
            SessionAction::Compose(act) => self.compose(turn, composer, act),
            SessionAction::Escape if !self.attention.takes_escape(turn.now) => {}
            SessionAction::Stop | SessionAction::Escape => {
                if let Some(agent) = self.agent() {
                    self.stop(turn, composer, &agent);
                }
            }
            SessionAction::Permit { .. }
            | SessionAction::Answer { .. }
            | SessionAction::Done { .. }
            | SessionAction::StopAsker { .. }
                if !self.attention.takes_answers(turn.now) => {}
            SessionAction::Dialog { .. }
                if self.dialogs.has_raised_plan() && !self.attention.takes_answers(turn.now) => {}
            SessionAction::PutOff => {
                self.put_off = self.asks.first().map(str::to_owned);
            }
            SessionAction::TakeUp => {
                self.put_off = None;
                // The user wants to answer now.
                self.attention.sent(turn.now);
            }
            SessionAction::Cover { is_covered } => self.is_covered = is_covered,
            SessionAction::StopAsker { ask } => {
                if let Some(agent) = self.asks.asker(&ask).map(str::to_owned) {
                    self.stop(turn, composer, &agent);
                }
            }
            SessionAction::Background => {
                if self.is_ready() {
                    let agent = self.agent().unwrap_or_default();
                    let of = AgentOf {
                        session_id: &self.id,
                        agent: &agent,
                    };
                    let call = Call::new(SESSION_BACKGROUND, &of);
                    self.ask(turn, &call, About::Told);
                }
            }
            SessionAction::DeleteQueued { id } => self.unqueue(turn, &id, false),
            SessionAction::EditQueued { id } => {
                if composer.is_empty() {
                    self.unqueue(turn, &id, true);
                } else {
                    turn.out.notice(FIELD_IN_USE.to_owned(), false);
                }
            }
            SessionAction::Permit { ask, choice } => {
                let reply = self.asks.permit(&ask, choice);
                self.answer_all(turn, reply);
            }
            SessionAction::Answer {
                ask,
                answers,
                feedback,
            } => {
                let reply = self.asks.answer(&ask, answers, feedback.as_deref());
                self.answer_all(turn, reply);
            }
            SessionAction::Done { ask } => {
                let reply = self.asks.done(&ask);
                self.answer_all(turn, reply);
            }
            SessionAction::Configure(change) => {
                let agent = self.agent().unwrap_or_default();
                self.configure(turn, agent, change, None);
            }
            SessionAction::Rewind
            | SessionAction::History
            | SessionAction::Plan
            | SessionAction::EditPlan => {
                if let Some(reason) = self.barred() {
                    return turn.out.notice(reason, true);
                }
                match act {
                    SessionAction::Rewind => self.dialogs.rewind(),
                    SessionAction::History => self.dialogs.show_history(),
                    SessionAction::Plan => self.dialogs.toggle_plan(turn.out),
                    _ => self.dialogs.edit_plan(turn.out),
                }
                self.do_dialogs(turn, composer);
            }
            SessionAction::Dialog { id, act } => {
                if let Some(reason) = self.barred()
                    && self.dialogs.needs_the_worker(id, &act)
                {
                    return turn.out.notice(reason, true);
                }
                self.dialogs.act(turn.out, id, act);
                self.do_dialogs(turn, composer);
            }
            SessionAction::Tier {
                model,
                tier,
                is_assigned,
            } => {
                let call = Setups::assign(&self.id, &model, &tier, is_assigned);
                if let Some(call) = call.filter(|_| self.is_ready()) {
                    self.notify(turn, &call);
                }
            }
            SessionAction::Surface { name, id, event } => {
                let agent = self.items.agent(&self.journal);
                let (out, now) = (&mut *turn.out, turn.now);
                self.surfaces.event(out, now, agent, (&name, id), &event);
                self.do_todos(turn, composer);
            }
            SessionAction::SaveLate {
                question,
                editor,
                text,
            } => {
                self.surfaces.save_late(turn.out, editor, (question, text));
                self.do_todos(turn, composer);
            }
        }
    }

    /// Whether the whole body of a call of this agent is on screen.
    pub fn look(&mut self, turn: &mut Turn<'_>, agent: &str, call: String, is_seen: bool) {
        let asked = self.calls.look(&self.journal, agent, &call, is_seen);
        if let Some(asked) = asked.filter(|_| self.is_ready()) {
            self.ask(turn, &asked, About::Body(call));
        }
    }

    /// Changes the setup of an agent, in the shape of `makima_protocol::config::ConfigureChange`.
    /// With a question, [`Effect::Answer`] has what came of it, exactly once. Without one the user
    /// hears of a failure.
    pub fn configure(
        &mut self,
        turn: &mut Turn<'_>,
        agent: String,
        change: Raw,
        question: Option<QuestionId>,
    ) {
        if let Some(reason) = self.barred() {
            return match question {
                Some(question) => {
                    let answer = Err(reason);
                    turn.out.push(Effect::Answer { question, answer });
                }
                None => turn.out.notice(reason, true),
            };
        }
        self.asked.extend(question);
        if self.queue.is_dormant(&agent) {
            let about = About::WokenFor {
                agent: agent.clone(),
                change,
                question,
            };
            self.wake(turn, &agent, about);
        } else {
            self.configure_awake(turn, &agent, &change, question);
        }
    }

    /// Something that the holder asks for itself. It hears the answer as [`Effect::Answer`].
    pub fn request(&mut self, turn: &mut Turn<'_>, call: &Call, question: QuestionId) {
        if self.ask(turn, call, About::Configured(question)).is_some() {
            return self.asked.push(question);
        }
        let answer = Err(NOT_CONNECTED.to_owned());
        turn.out.push(Effect::Answer { question, answer });
    }

    fn configure_awake(
        &mut self,
        turn: &mut Turn<'_>,
        agent: &str,
        change: &Raw,
        question: Option<QuestionId>,
    ) {
        let call = Setups::configure(&self.id, agent, change);
        self.ask(turn, &call, question.map_or(About::Told, About::Configured));
    }

    fn configured(
        &mut self,
        turn: &mut Turn<'_>,
        question: QuestionId,
        answer: Result<Raw, Failure>,
    ) {
        self.asked.retain(|waiting| *waiting != question);
        let answer = answer.map_err(|failure| failure.message);
        turn.out.push(Effect::Answer { question, answer });
    }

    fn answer_all(&self, turn: &mut Turn<'_>, reply: Option<asks::Reply>) {
        if let Some(reply) = reply {
            self.replies(turn, &reply);
        }
    }

    fn compose(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, act: ComposeAction) {
        // It is for the session that comes, and goes there with the field.
        if matches!(act, ComposeAction::Send) && self.is_leaving() {
            return;
        }
        match act {
            ComposeAction::Write(_)
            | ComposeAction::Take { .. }
            | ComposeAction::Highlight { .. }
            | ComposeAction::Recall { .. }
            | ComposeAction::Unrecall => self.attention.wrote(turn.now),
            ComposeAction::Send if composer.has_message() => {
                self.put_off = None;
                self.attention.sent(turn.now);
            }
            _ => {}
        }
        match act {
            ComposeAction::Write(written) => {
                if composer.write(written) {
                    self.look_for(turn, composer);
                }
            }
            ComposeAction::Highlight { choice } => {
                if let Some(call) = self.commands.highlight(&self.id, choice, false) {
                    self.notify(turn, &call);
                }
            }
            ComposeAction::Take { choice } => {
                if composer.choose(choice) {
                    if let Some(call) = self.commands.highlight(&self.id, choice, true) {
                        self.notify(turn, &call);
                    }
                    self.look_for(turn, composer);
                }
            }
            ComposeAction::Recall { is_older } => composer.recall(is_older),
            ComposeAction::Unrecall => composer.unrecall(),
            ComposeAction::Attach {
                id,
                name,
                media_type,
                bytes,
            } => {
                let agent = self.items.agent(&self.journal);
                let workplace = self.workplaces.get(agent);
                if workplace.is_some_and(|it| !it.model.has_vision) {
                    return refuse_pictures(turn.out);
                }
                let picture = Picture {
                    name,
                    media_type,
                    data: String::new(),
                };
                composer.attach(turn.out, id, picture, bytes);
            }
            ComposeAction::Attached { id, data } => composer.attached(turn.out, id, data),
            ComposeAction::Unreadable { id, reason } => composer.unreadable(turn.out, id, &reason),
            ComposeAction::Detach { id } => composer.detach(id),
            ComposeAction::Send => {
                let message = composer.send(turn.out, self.barred().as_deref());
                if let Some(message) = message {
                    let begins_anew = Commands::may_begin_anew(&message.text);
                    self.leaving = begins_anew.then(|| composer.text().to_owned());
                    let agent = self.agent().unwrap_or_default();
                    self.goes_out(turn, composer, agent, message);
                }
            }
            ComposeAction::Unhold => composer.unhold(),
        }
    }

    /// Looks for candidates for what was typed.
    fn look_for(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        let agent = self.items.agent(&self.journal);
        let workplace = self.workplaces.get(agent);
        let cwd = match workplace {
            Some(workplace) => &workplace.cwd,
            None => turn.around.cwd,
        };
        let models = self.setups.models(agent).map(|model| ModelOf {
            provider: &model.provider,
            id: &model.id,
        });
        let place = commands::Place {
            session: &self.id,
            agent: Some(agent).filter(|agent| !agent.is_empty()),
            cwd,
            mode: workplace.map_or("", |workplace| &workplace.mode.id),
            models: models.collect(),
        };
        let is_linked = matches!(self.step, Step::Ready);
        let wishes = self.commands.look(composer.writing(), &place, is_linked);
        if !composer.writing().before().contains(BLANK) {
            self.leave_completion(turn);
        }
        for wish in wishes {
            self.wish(turn, Some(wish));
        }
    }

    fn leave_completion(&mut self, turn: &mut Turn<'_>) {
        if let Some(call) = self.commands.leave(&self.id) {
            self.notify(turn, &call);
        }
    }

    fn wish(&mut self, turn: &mut Turn<'_>, wish: Option<Wish>) {
        match wish {
            Some((Some(search), call)) => {
                self.ask(turn, &call, About::Search(search));
            }
            Some((None, call)) => self.notify(turn, &call),
            None => {}
        }
    }

    /// Sends the messages that waited for their pictures.
    pub fn deliver(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        while let Some(agent) = composer.due() {
            if !self.is_ready() {
                return composer.stays(turn.out, NOT_CONNECTED);
            }
            let message = composer.take(&agent);
            if message != Message::default() {
                let main = self.journal.root().filter(|_| agent == MAIN);
                let agent = main.map_or(agent.clone(), str::to_owned);
                self.goes_out(turn, composer, agent, message);
            }
        }
    }

    /// Sends what the user wrote to this agent, from a holder that [has the fields](Self::without_fields).
    /// If it `is_plain`, nothing in it is a command.
    pub fn send(&mut self, turn: &mut Turn<'_>, agent: &str, message: Message, is_plain: bool) {
        let composer = &mut Composer::new(iter::empty());
        match self.barred() {
            Some(reason) => {
                self.comes_back(turn, composer, agent, vec![message], Why::Refused(reason));
            }
            None if is_plain => {
                let text = message.text.clone();
                self.goes_to_agent(turn, agent.to_owned(), message, &text);
            }
            None => self.goes_out(turn, composer, agent.to_owned(), message),
        }
    }

    /// Only over a link that is [ready](Step::Ready).
    fn goes_out(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        agent: String,
        message: Message,
    ) {
        self.leave_completion(turn);
        self.lives.sent(&agent);
        let text = message.text.clone();
        if let Some((command, is_visible)) = shell(&text) {
            self.run_shell(turn, composer, agent, message, (command, is_visible));
        } else if Commands::is_command(&text) {
            self.run_command(turn, agent, message);
        } else {
            self.goes_to_agent(turn, agent, message, unescaped(&text));
        }
        if !self.has_fields && composer.remember(&text) {
            let push = HistoryOf::Push {
                entry: &text,
                limit: MOST_RECALLED,
            };
            self.ask(turn, &Call::new(STATE_SET, &push), About::Alive);
            // Other clients add to it too.
            self.ask_history(turn);
        }
    }

    /// `text` is what it reads as, before plugins replace the references in it. What is sent before it
    /// goes first.
    fn goes_to_agent(&mut self, turn: &mut Turn<'_>, agent: String, message: Message, text: &str) {
        if !has_references(text) && !self.queue.has_unsent(&agent) {
            return self.prompt(turn, agent, message, text);
        }
        let about = About::Expand {
            agent: agent.clone(),
        };
        let text = text.to_owned();
        let expand = Call::new(
            REFERENCES_EXPAND,
            &ExpandParams {
                text,
                surface: InputSurface::Prompt,
            },
        );
        if let Some(request) = self.ask(turn, &expand, about) {
            self.queue.sends(request, agent, message, Way::Expanding);
        }
    }

    /// The worker runs it beside the agent, which reads the output with the next message if it is
    /// `is_visible`.
    fn run_shell(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        agent: String,
        message: Message,
        (command, is_visible): (&str, bool),
    ) {
        if agent.is_empty() {
            composer.take_back(MAIN, vec![message]);
            return turn.out.notice(NO_AGENT.to_owned(), true);
        }
        // They are for the next message.
        if !message.pictures.is_empty() {
            let spare = Message {
                text: String::new(),
                ..message
            };
            self.comes_back(turn, composer, &agent, vec![spare], Why::Spare);
        }
        if !self.has_fields && (command == "cd" || command.starts_with("cd ")) {
            turn.out.notice(ONLY_CD.to_owned(), false);
        }
        self.last_shell += 1;
        let id = format!("shell-{}", self.last_shell);
        let run = ShellOf {
            session_id: &self.id,
            agent: &agent,
            id: &id,
            command,
            visible: is_visible,
        };
        self.notify(turn, &Call::new(SHELL_RUN, &run));
        let said = format!("{} {command}", if is_visible { "!" } else { "!!" });
        let input = format!("{{\"command\":{}}}", json(&command));
        let input = from_str(&input).unwrap_or_default();
        if self.has_fields {
            turn.out.field_news(FieldNews::ShellRuns {
                id: id.clone(),
                agent: agent.clone(),
                command: command.to_owned(),
                is_visible,
            });
        }
        let message = is_visible.then(|| shell_message_start(command));
        self.journal
            .run_shell(&agent, id.clone(), said, input, message);
        self.calls.shell_started(&id, command);
        self.shells.insert(id, agent);
        self.lives
            .has_shells(self.shells.values().cloned().collect());
    }

    /// It ends without a word of the worker. What it printed stays, with `why` below that.
    fn cut_shell(&mut self, id: &str, why: &str) {
        let printed = self.calls.shell_said(&self.journal, id);
        let printed = printed
            .map(|(text, _)| text.trim_end())
            .filter(|it| !it.is_empty());
        let output = printed.map_or_else(|| why.to_owned(), |text| format!("{text}\n{why}"));
        self.end_shell(id, output, true);
    }

    fn end_shell(&mut self, id: &str, output: String, is_error: bool) {
        self.journal.shell_ended(id, output, is_error);
        self.calls.shell_ended(id);
        self.lives
            .has_shells(self.shells.values().cloned().collect());
    }

    fn run_command(&mut self, turn: &mut Turn<'_>, agent: String, message: Message) {
        let is_known = self.commands.knows(&message.text);
        let run = RunOf {
            session_id: &self.id,
            agent: Some(agent.as_str()).filter(|agent| !agent.is_empty()),
            input: content(&message.pictures, &message.text),
            shown: self.shown,
            text_only: !self.surfaces.shows_windows(),
        };
        let run = Call::new(COMMANDS_RUN, &run);
        let about = About::Run {
            agent: agent.clone(),
            number: message.number,
            is_known,
            may_leave: Commands::may_begin_anew(&message.text),
        };
        let Some(request) = self.ask(turn, &run, about) else {
            return;
        };
        // The answer comes when the command ends. The worker takes one after the other, so once it
        // answers this it has the command.
        let sync = Call::new(SESSION_SYNC, &self.session());
        self.ask(turn, &sync, About::Ran(request));
        let way = if is_known { Way::Sent } else { Way::Doubtful };
        self.queue.sends(request, agent, message, way);
    }

    /// `text` is that of the message, with what plugins made of its references. The user gets the
    /// message back as they wrote it.
    fn prompt(&mut self, turn: &mut Turn<'_>, agent: String, message: Message, text: &str) {
        if self.queue.is_dormant(&agent) {
            let (woken, text) = (agent.clone(), text.to_owned());
            let about = About::Woken { agent: woken, text };
            if let Some(request) = self.wake(turn, &agent, about) {
                self.queue.sends(request, agent, message, Way::Expanding);
            }
            return;
        }
        self.prompt_awake(turn, agent, message, text);
    }

    fn wake(&mut self, turn: &mut Turn<'_>, agent: &str, about: About) -> Option<i64> {
        let of = AgentOf {
            session_id: &self.id,
            agent,
        };
        self.ask(turn, &Call::new(SESSION_WAKE, &of), about)
    }

    fn prompt_awake(&mut self, turn: &mut Turn<'_>, agent: String, message: Message, text: &str) {
        let named = Some(agent.as_str()).filter(|agent| !agent.is_empty());
        let prompt = PromptOf {
            session_id: &self.id,
            prompt: content(&message.pictures, text),
            meta: PromptMeta {
                agent: named.filter(|agent| self.journal.root() != Some(agent)),
                when: JOIN,
                origin: USER,
                shown: self.shown,
                draws: self.shown.is_some(),
            },
        };
        let prompt = Call::new(SESSION_PROMPT, &prompt);
        let about = About::Prompt {
            agent: agent.clone(),
        };
        if let Some(request) = self.ask(turn, &prompt, about) {
            self.queue.sends(request, agent, message, Way::Sent);
            self.queue.expanded(request, text);
        }
    }

    fn unqueue(&mut self, turn: &mut Turn<'_>, id: &str, is_edited: bool) {
        if let Some(reason) = self.barred() {
            return turn.out.notice(reason, true);
        }
        let agent = self.agent().unwrap_or_default();
        self.take_out(turn, &agent, id, is_edited.then_some(0));
    }

    /// Takes this entry out of the queue of an agent. With a [number](Message::number) the user gets it
    /// back.
    pub fn take_out(&mut self, turn: &mut Turn<'_>, agent: &str, id: &str, edited_as: Option<u64>) {
        let Some((id, waits)) = self.queue.entry(agent, id) else {
            return turn.out.notice(RAN_ALREADY.to_owned(), false);
        };
        let about = match edited_as {
            Some(_) => About::Edit,
            None => About::Delete,
        };
        match (self.remove(turn, agent, &id, about), edited_as) {
            (Some(request), Some(number)) => {
                let waits = Waits { number, ..waits };
                self.queue.takes_back(agent, vec![(request, waits)]);
            }
            _ => self.queue.taken_out(agent, &waits),
        }
    }

    /// Whether the worker did not say yet what became of something that was taken out of a queue.
    #[must_use]
    pub fn is_taking_out(&self) -> bool {
        let is_it = |about: &About| matches!(about, About::Delete | About::Edit);
        let connection = self.connection.as_ref();
        connection.is_some_and(|connection| connection.waits_for(is_it))
    }

    /// Whether a command runs that may put another session on screen.
    fn is_leaving(&self) -> bool {
        let is_it = |about: &About| {
            matches!(
                about,
                About::Run {
                    may_leave: true,
                    ..
                }
            )
        };
        let connection = self.connection.as_ref();
        connection.is_some_and(|connection| connection.waits_for(is_it))
    }

    /// Whether a command that is not in the list of commands runs.
    #[must_use]
    pub fn has_commands(&self) -> bool {
        self.queue.has_commands()
    }

    /// Whether the user stopped this agent, and the worker did not say yet what came of it.
    #[must_use]
    pub fn is_stopping(&self, agent: &str) -> bool {
        self.stopping.contains_key(agent)
    }

    fn remove(&mut self, turn: &mut Turn<'_>, agent: &str, id: &Raw, about: About) -> Option<i64> {
        let of = UnqueueOf {
            session_id: &self.id,
            agent,
            id,
        };
        let call = Call::new(QUEUE_REMOVE, &of);
        self.ask(turn, &call, about)
    }

    /// Whatever waits would end with the turn, and nobody would have it. A holder that has the fields
    /// hears of it when the worker threw it away.
    pub fn stop(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, agent: &str) {
        if let Some(reason) = self.barred() {
            return turn.out.notice(reason, true);
        }
        let is_beside = |of: &String| *of == agent;
        let shells = self.shells.iter().filter(|(_, of)| is_beside(of));
        let shells: Vec<String> = shells.map(|(id, _)| id.clone()).collect();
        for id in shells {
            let session_id = &self.id;
            let cancel = Call::new(
                SHELL_CANCEL,
                &OfShell {
                    session_id,
                    id: &id,
                },
            );
            self.notify(turn, &cancel);
            self.shells.remove(&id);
            self.cut_shell(&id, SHELL_STOPPED);
        }
        let mut asked = Vec::new();
        let waiting = match self.has_fields {
            true => Vec::new(),
            false => self.queue.messages(agent),
        };
        for (id, waits) in waiting {
            let request = self.remove(turn, agent, &id, About::Stop);
            asked.extend(request.map(|request| (request, waits)));
        }
        composer.stops(self.draft_of(agent));
        if self.has_fields {
            let messages = self.queue.stops_unasked(agent);
            self.comes_back(turn, composer, agent, messages, Why::Dropped);
        } else {
            let messages = self.queue.stops(agent, asked);
            composer.take_back_stopped(self.draft_of(agent), messages);
        }
        let cancel = CancelOf {
            session_id: &self.id,
            meta: CancelMeta {
                agent: Some(agent),
                displayed: self.queue.presentation(agent),
            },
        };
        self.notify(turn, &Call::new(SESSION_CANCEL, &cancel));
        let has_turn = self.queue.has_turn(agent);
        self.stopping.insert(agent.to_owned(), has_turn);
    }

    // Time and the screen

    #[must_use]
    pub fn deadline(&self) -> Option<Time> {
        let of_link = self.alive_by.into_iter().chain(self.stopped_by);
        let of_screen = self.surfaces.deadline().into_iter();
        let of_screen = of_screen.chain(self.attention.deadline());
        let of_screen = of_screen.chain(self.queue.deadline());
        of_link.chain(of_screen).min()
    }

    /// The deadline is over. A worker that is [silent](Self::is_silent) is given up, and `silence` is
    /// what the user hears of that.
    pub fn late(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, silence: &str) {
        self.attention.late(turn.now);
        self.queue.late(turn.now);
        if self.is_silent(turn.now) {
            return self.give_up(turn, composer, silence.to_owned());
        }
        if self.stopped_by.is_some_and(|at| at <= turn.now) {
            return self.give_up(turn, composer, UNCONFIRMED.to_owned());
        }
        self.surfaces.late(turn.now);
        self.do_todos(turn, composer);
    }

    /// Nobody holds the session any more. Gives back what is nowhere else.
    pub fn ends(&mut self, out: &mut Out) {
        self.answer_none(out);
        self.surfaces.left(out);
    }

    /// Nobody hears any more what came of them.
    fn answer_none(&mut self, out: &mut Out) {
        for question in mem::take(&mut self.asked) {
            let answer = Err(NOT_CONNECTED.to_owned());
            out.push(Effect::Answer { question, answer });
        }
    }

    fn link(&self) -> SessionLink {
        match (&self.step, &self.lost) {
            (Step::Ready, _) => SessionLink::Ready,
            (Step::Read, _) => SessionLink::ReadOnly,
            (_, Some((since, reason))) => SessionLink::Lost {
                since: *since,
                reason: reason.clone(),
            },
            (_, None) => SessionLink::Opening,
        }
    }

    /// Adds what changed since the last call, as far as one step of the screen can take it. The rest
    /// waits for the next call.
    pub fn show(
        &mut self,
        around: Around<'_>,
        composer: &mut Composer,
        parts: &mut Vec<SessionPart>,
    ) {
        let link = self.link();
        if self.told.link.as_ref() != Some(&link) {
            self.told.link = Some(link.clone());
            parts.push(SessionPart::Link(link));
        }
        let title = self.journal.title().unwrap_or(around.title);
        self.looks.want(title);
        let title = self.looks.plain(title).into_owned();
        if self.told.title != title {
            self.told.title.clone_from(&title);
            parts.push(SessionPart::Title(title));
        }
        if !matches!(self.step, Step::Subscribing) {
            let shown = self.agent();
            let agents = (self.journal.agents(), shown.clone());
            if self.told.agents != agents {
                self.told.agents.clone_from(&agents);
                let (agents, shown) = agents;
                parts.push(SessionPart::Agents { agents, shown });
            }
            let agent = shown.unwrap_or_default();
            self.items
                .show(&self.journal, &mut self.calls, &mut self.looks, parts);
            let writers = self.items.live_writers(&self.journal);
            self.lives.written_by(writers);
            self.lives.show(&agent, parts);
            self.setups.show(&agent, parts);
            self.surfaces.show(&agent, parts);
            self.dialogs.show(parts);
            self.calls.show(&self.journal, parts);
            self.queue.show(&agent, &mut self.looks, parts);
            let known = Known {
                journal: &self.journal,
                calls: &self.calls,
                lives: &self.lives,
                setups: &self.setups,
            };
            self.tasks.show(known, parts);
        }
        self.asks.show(parts);
        self.attention.show(parts);
        composer.show(parts);
    }

    /// As [`Self::show`], for a holder [without fields](Self::without_fields) that draws all agents: the
    /// items, live text and status of each, with its id. Asks the worker for what they lack.
    pub fn show_all(&mut self, turn: &mut Turn<'_>) -> Vec<(String, Shown)> {
        let parts = self.conversations.show(
            &self.journal,
            &mut self.calls,
            &mut self.lives,
            &mut self.looks,
        );
        if self.is_ready() {
            let asked = self
                .conversations
                .ask(&self.id, &self.journal, &mut self.calls);
            for (named, call) in asked {
                let about = match named {
                    Named::Calls(ids) => About::Headers(ids),
                    Named::Writer(writer) => About::Name(writer),
                };
                self.ask(turn, &call, about);
            }
            for (call, asked) in self.calls.ask_refused(&self.journal) {
                self.ask(turn, &asked, About::LateBody(call));
            }
            if let Some(title) = self.journal.title() {
                self.looks.want(title);
            }
            self.queue.want_looks(&mut self.looks);
            self.ask_looks(turn);
        }
        parts
    }

    fn ask_looks(&mut self, turn: &mut Turn<'_>) {
        if let Some((asked, call)) = self.looks.ask() {
            self.ask(turn, &call, About::Looks(asked));
        }
    }

    /// {text} with the text that plugins draw in place of each intent token that is known.
    #[must_use]
    pub fn plain<'t>(&self, text: &'t str) -> Cow<'t, str> {
        self.looks.plain(text)
    }

    /// A picture of an [`Item`](crate::view::Item), by its place in the conversation: what kind it is, and
    /// the data in base64.
    #[must_use]
    pub fn picture(&self, agent: &str, item: u32, picture: u32) -> Option<(&str, &str)> {
        let (item, picture) = (item as usize, picture as usize);
        let picture = self.journal.picture(agent, item, picture)?;
        Some((&picture.media_type, &picture.data))
    }

    /// The calls of commands of the user that go on.
    pub fn running_shells(&self) -> impl Iterator<Item = &str> {
        self.shells.keys().map(String::as_str)
    }

    /// Agents that do nothing, and for whom nothing waits that the user sees as sent, each with the last
    /// presentation of its work. Every record of that was heard before.
    pub fn resting(&self) -> impl Iterator<Item = (&str, u64)> {
        self.queue.resting()
    }

    /// All that a command of the user said so far, and whether it is over. Its [`Item`](crate::view::Item)
    /// has a few lines of it.
    #[must_use]
    pub fn shell_said(&self, call: &str) -> Option<(&str, bool)> {
        self.calls.shell_said(&self.journal, call)
    }

    /// The main agent, once a record or an event names it.
    #[must_use]
    pub fn root(&self) -> Option<&str> {
        self.journal.root()
    }

    /// Whether an answer of the worker is on its way.
    #[must_use]
    pub fn is_asking(&self) -> bool {
        self.connection
            .as_ref()
            .is_some_and(|it| it.waits_for(|_| true))
    }
}

#[derive(Serialize)]
struct ShownPicture<'a> {
    #[serde(rename = "type")]
    media_type: &'a str,
    data: &'a str,
}

/// Exactly one answer, whatever became of the session.
fn answer_picture(turn: &mut Turn<'_>, question: QuestionId, picture: Option<ShownPicture<'_>>) {
    let picture = picture.and_then(|picture| from_str(&json(&picture)).ok());
    let answer = picture.ok_or_else(|| NO_PICTURE.to_owned());
    turn.out.push(Effect::Answer { question, answer });
}

#[derive(Serialize)]
struct ShellOf<'a> {
    session_id: &'a str,
    agent: &'a str,
    id: &'a str,
    command: &'a str,
    visible: bool,
}

#[derive(Serialize)]
struct AgentOf<'a> {
    session_id: &'a str,
    agent: &'a str,
}

#[derive(Serialize)]
struct OfShell<'a> {
    session_id: &'a str,
    id: &'a str,
}

/// `!command` runs in a shell, and the agent hears of it. It does not with `!!command`.
fn shell(text: &str) -> Option<(&str, bool)> {
    let (command, is_visible) = match text.strip_prefix("!!") {
        Some(hidden) => (hidden, false),
        None => (text.strip_prefix('!')?, true),
    };
    Some((command.trim(), is_visible)).filter(|(command, _)| !command.is_empty())
}

/// Whether a plugin may have something for a part of the message: `@prefix:value`.
fn has_references(text: &str) -> bool {
    let mut words = text.split(char::is_whitespace);
    words.any(|word| word.split_once('@').is_some_and(|(_, it)| it.contains(':')))
}

fn content<'a>(pictures: &'a [Picture], text: &'a str) -> Vec<Content<'a>> {
    let pictures = pictures.iter().map(|picture| Content::Image {
        data: &picture.data,
        mime_type: &picture.media_type,
    });
    let written = (!text.is_empty()).then_some(Content::Text { text });
    pictures.chain(written).collect()
}

/// One that ended with a stop.
fn message_of(dropped: Unqueued) -> Option<Message> {
    match from_str(dropped.removed?.text()) {
        Ok(Queueing::Message { text, .. }) => Some(Message {
            number: 0,
            text,
            pictures: pictures(dropped.images),
        }),
        Ok(Queueing::Compaction { .. } | Queueing::Unknown) | Err(_) => None,
    }
}

/// Those of a message that came out of the queue, which has no names for them.
fn pictures(images: Vec<Attachment>) -> Vec<Picture> {
    let images = images.into_iter().filter_map(|image| match image {
        Attachment::Image { data, media_type } => Some((data, media_type)),
        Attachment::Unknown => None,
    });
    let pictures = (1..)
        .zip(images)
        .map(|(number, (data, media_type))| Picture {
            name: format!("image {number}"),
            media_type,
            data,
        });
    pictures.collect()
}

#[cfg(test)]
mod tests {
    use std::iter;

    use makima_protocol::method::{SESSION_CONFIGURE, TOOL_BODY};
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::out::Effect;

    #[test_case("!ls", Some(("ls", true)) ; "for_the_agent")]
    #[test_case("!! cargo build", Some(("cargo build", false)) ; "for_the_user")]
    #[test_case("!! ", None ; "nothing")]
    #[test_case("hello! world", None ; "a_message")]
    fn what_begins_with_a_mark_runs_in_a_shell(text: &str, expected: Option<(&str, bool)>) {
        assert_eq!(shell(text), expected);
    }

    #[test_case("use @skill:review now", true ; "of_a_plugin")]
    #[test_case("use @skill:\"release review\"", true ; "in_quotes")]
    #[test_case("read @src/main.rs : is it right", false ; "a_file")]
    #[test_case("a@b", false ; "without_a_colon")]
    fn only_references_are_replaced(text: &str, expected: bool) {
        assert_eq!(has_references(text), expected);
    }

    const REFUSED: &str = "refused";
    const ID: &str = "session";
    const TITLE: &str = "another title";

    struct Holder {
        session: Session,
        out: Out,
    }

    impl Holder {
        fn new(word: Word) -> Self {
            let screen = Screen {
                word,
                is_rich: true,
                has_milestones: true,
                appearance: Raw::default(),
                themes: Vec::new(),
                own_menus: Vec::new(),
            };
            Self {
                session: Session::new(ID.to_owned(), &screen),
                out: Out::default(),
            }
        }

        fn does(&mut self, act: impl FnOnce(&mut Session, &mut Turn<'_>)) {
            let mut turn = Turn {
                now: Time::default(),
                around: Around::default(),
                out: &mut self.out,
            };
            act(&mut self.session, &mut turn);
        }

        fn connect(&mut self) {
            self.does(|session, turn| session.connected(turn, 0));
        }

        fn is_ready(&mut self) {
            let answer = json!({ "jsonrpc": "2.0", "id": 1, "result": {} }).to_string();
            let mut composer = Composer::new(iter::empty());
            self.does(|session, turn| session.hear(turn, &mut composer, answer.as_bytes()));
            assert!(self.session.is_ready());
        }

        fn hears(&mut self, method: &str, params: &Value) {
            let line = json!({ "jsonrpc": "2.0", "method": method, "params": params }).to_string();
            let mut composer = Composer::new(iter::empty());
            self.does(|session, turn| session.hear(turn, &mut composer, line.as_bytes()));
        }

        fn lines(&mut self) -> Vec<Value> {
            let lines = self
                .out
                .take()
                .into_iter()
                .filter_map(|effect| match effect {
                    Effect::Write(line) => Some(serde_json::from_str::<Value>(&line).unwrap()),
                    _ => None,
                });
            lines.collect()
        }

        /// The params of what went out as `method`.
        fn told(&mut self, method: &str) -> Vec<Value> {
            let mut lines = self.lines();
            lines.retain(|line| line["method"] == method);
            lines.iter_mut().map(|line| line["params"].take()).collect()
        }
    }

    fn titled(title: &str) -> Value {
        json!({ "live": true, "record": { "t": "title", "title": title } })
    }

    /// The title has the text that a plugin draws for a token, once the worker said what that is.
    #[test]
    fn a_title_shows_tokens_as_their_plugins_draw_them() {
        const SAID: &str = "<skill:rev> do it";
        const PLAIN: &str = "@skill:rev";
        let mut holder = Holder::new(Word::Session);
        holder.connect();
        holder.is_ready();
        let user = json!({ "t": "msg", "id": "u", "agent": "root",
            "d": { "role": "user", "content": [{ "type": "text", "text": SAID }] } });
        holder.hears(JOURNAL, &json!({ "live": true, "record": user }));
        holder.hears(JOURNAL, &titled(SAID));
        let titles = |holder: &mut Holder| {
            let mut composer = Composer::new(iter::empty());
            let mut parts = Vec::new();
            holder.does(|session, turn| {
                session.show(Around::default(), &mut composer, &mut parts);
                session.look_up(turn, &mut composer);
            });
            let titles = parts.into_iter().filter_map(|part| match part {
                SessionPart::Title(title) => Some(title),
                _ => None,
            });
            titles.collect::<Vec<_>>()
        };
        assert_eq!(titles(&mut holder), [SAID]);
        let mut asked = holder.lines();
        asked.retain(|line| line["method"] == REFERENCES_RENDER);
        let [asked] = asked.as_slice() else {
            panic!("{asked:?}");
        };
        assert_eq!(
            asked["params"]["tokens"],
            json!([{ "prefix": "skill", "value": "rev" }])
        );
        let answer = json!({ "jsonrpc": "2.0", "id": asked["id"],
            "result": { "renderings": [{ "text": PLAIN, "spans": [] }] } });
        let mut composer = Composer::new(iter::empty());
        let answer = answer.to_string();
        holder.does(|session, turn| session.hear(turn, &mut composer, answer.as_bytes()));
        assert_eq!(titles(&mut holder), ["@skill:rev do it"]);
    }

    /// What is known goes on until the next worker told all that it knows.
    #[test]
    fn a_state_that_is_not_told_again_is_over_once_the_link_is_back() {
        const STAYS: &str = "stays";
        const GOES: &str = "goes";
        let mut holder = Holder::new(Word::Session);
        holder.session = holder.session.keeping_all();
        holder.connect();
        let tells = |holder: &mut Holder, agent: &str| {
            let input =
                json!({ "agent": agent, "lifecycle": "live", "status": "idle", "presentation": 0 });
            holder.hears(SESSION_INPUT, &input);
            holder.hears(SESSION_CONFIG, &json!({ "agent": agent, "config": {} }));
        };
        let version = |holder: &Holder, agent: &str| {
            let input = holder.session.input(agent).map(|it| it.version);
            input.zip(holder.session.config(agent).map(|it| it.version))
        };
        tells(&mut holder, STAYS);
        tells(&mut holder, GOES);
        let before = version(&holder, STAYS);
        let mut composer = Composer::new(iter::empty());
        holder.does(|session, turn| session.let_go(turn, &mut composer));
        assert_eq!(version(&holder, STAYS), before);
        holder.connect();
        tells(&mut holder, STAYS);
        assert!(version(&holder, GOES).is_some());
        holder.session.is_told_again();
        assert!(version(&holder, STAYS) > before);
        assert_eq!(version(&holder, GOES), None);
    }

    /// Whoever draws from it or gives it to plugins would find an empty session.
    #[test]
    fn what_is_saved_stays_until_a_replay_is_complete() {
        let mut holder = Holder::new(Word::Session);
        holder.session = holder.session.keeping_all();
        holder.connect();
        let title = |holder: &Holder| holder.session.saved().unwrap().title().map(str::to_owned);
        holder.hears(JOURNAL, &titled(TITLE));
        holder.hears(JOURNAL_START, &json!({}));
        assert_eq!(title(&holder).as_deref(), Some(TITLE));
        let version = holder.session.saved().unwrap().version();
        holder.session.catches_up();
        assert_eq!(title(&holder), None);
        assert_ne!(holder.session.saved().unwrap().version(), version);
    }

    #[test_case(&json!({ "live": true }) ; "without_a_record")]
    #[test_case(&json!({ "live": true, "record": { "t": "from_the_future" } }) ; "of_an_unknown_kind")]
    fn a_record_that_is_lost_is_known_until_all_came_again(entry: &Value) {
        let mut holder = Holder::new(Word::Session);
        holder.session = holder.session.keeping_all();
        holder.connect();
        let is_unread = |holder: &Holder| holder.session.saved().unwrap().is_unread();
        holder.hears(JOURNAL, entry);
        assert!(is_unread(&holder));
        holder.hears(JOURNAL_START, &json!({ "after_ord": 1 }));
        holder.session.catches_up();
        assert!(is_unread(&holder), "only what is new came");
        holder.hears(JOURNAL_START, &json!({}));
        holder.session.catches_up();
        assert!(!is_unread(&holder));
    }

    /// No event tells of a rewind, and another client may have made it.
    #[test]
    fn a_holder_with_fields_hears_who_went_back() {
        const AGENT: &str = "agent";
        let mut holder = Holder::new(Word::Session);
        holder.session = holder.session.without_fields();
        holder.connect();
        let fork = json!({ "t": "fork", "agent": AGENT, "target": null, "note_id": "n" });
        holder.hears(JOURNAL, &json!({ "live": true, "record": fork }));
        let agent = AGENT.to_owned();
        assert_eq!(
            holder.out.take_field_news(),
            [FieldNews::WentBack { agent }]
        );
    }

    /// Else an agent goes on by itself before the holder can say it.
    #[test]
    fn a_session_is_held_from_the_first_moment_of_each_link() {
        let mut holder = Holder::new(Word::Session);
        holder.does(|session, turn| session.hold(turn, true));
        assert!(holder.out.take().is_empty());
        for _ in 0..2 {
            holder.connect();
            assert_eq!(holder.told(SUBSCRIBE)[0]["held"], true);
        }
        for _ in 0..2 {
            holder.does(|session, turn| session.hold(turn, false));
        }
        let expected = json!({ "session_id": ID, "held": false });
        assert_eq!(holder.told(SESSION_HOLD), [expected]);
    }

    #[test_case(Some(json!({ "result": { "changed": true } })), Ok(json!({ "changed": true })) ; "it_is_done")]
    #[test_case(Some(json!({ "error": { "code": 1, "message": REFUSED } })), Err(REFUSED) ; "it_is_refused")]
    #[test_case(None, Err(NOT_CONNECTED) ; "the_link_breaks")]
    fn whoever_changes_a_setup_hears_once_what_came_of_it(
        said: Option<Value>,
        expected: Result<Value, &str>,
    ) {
        const QUESTION: QuestionId = QuestionId(7);
        let mut holder = Holder::new(Word::Session);
        holder.connect();
        holder.is_ready();
        let change = from_str(r#"{ "yolo": true }"#).unwrap();
        holder.does(|session, turn| {
            session.configure(turn, "agent".to_owned(), change, Some(QUESTION));
        });
        let lines = holder.lines();
        let asked = lines
            .iter()
            .find(|line| line["method"] == SESSION_CONFIGURE);
        let mut composer = Composer::new(iter::empty());
        if let Some(mut said) = said {
            said["jsonrpc"] = json!("2.0");
            said["id"] = asked.unwrap()["id"].clone();
            let said = said.to_string();
            holder.does(|session, turn| session.hear(turn, &mut composer, said.as_bytes()));
        }
        holder.does(|session, turn| session.lost(turn, &mut composer, String::new()));
        let answers = holder
            .out
            .take()
            .into_iter()
            .filter_map(|effect| match effect {
                Effect::Answer { question, answer } => Some((question, answer)),
                _ => None,
            });
        let answers: Vec<_> = answers
            .map(|(question, answer)| {
                let answer = answer.map(|it| serde_json::from_str::<Value>(it.text()).unwrap());
                (question, answer)
            })
            .collect();
        assert_eq!(answers, [(QUESTION, expected.map_err(str::to_owned))]);
    }

    /// The worker has no body as long as the call runs.
    #[test]
    fn a_body_is_asked_for_again_once_its_call_is_over() {
        const CALL: &str = "call";
        let mut holder = Holder::new(Word::Session);
        let record = |record: Value| {
            let params = json!({ "session_id": ID, "live": true, "record": record });
            json!({ "jsonrpc": "2.0", "method": JOURNAL, "params": params }).to_string()
        };
        let said = |id: &str, role: &str, block: Value| {
            let message = json!({ "role": role, "content": [block] });
            record(json!({ "t": "msg", "id": id, "agent": "root", "d": message }))
        };
        let hears = |holder: &mut Holder, line: String| {
            let mut composer = Composer::new(iter::empty());
            holder.does(|session, turn| session.hear(turn, &mut composer, line.as_bytes()));
        };
        holder.does(|session, turn| session.joins(turn, 0));
        let call = json!({ "type": "tool_use", "id": CALL, "name": "bash", "input": {} });
        hears(&mut holder, said("first", "assistant", call));
        holder.does(|session, turn| session.look(turn, "root", CALL.to_owned(), true));
        let lines = holder.lines();
        let asked = lines.iter().find(|line| line["method"] == TOOL_BODY);
        let id = &asked.unwrap()["id"];
        let error = json!({ "code": 1, "message": REFUSED });
        let refusal = json!({ "jsonrpc": "2.0", "id": id, "error": error });
        hears(&mut holder, refusal.to_string());
        holder.does(|session, turn| drop(session.show_all(turn)));
        assert_eq!(holder.told(TOOL_BODY), [] as [Value; 0]);
        let outcome = json!({ "type": "tool_result", "tool_use_id": CALL, "content": "done" });
        hears(&mut holder, said("second", "user", outcome));
        holder.does(|session, turn| drop(session.show_all(turn)));
        let expected = json!({ "id": CALL, "agent": "root" });
        assert_eq!(holder.told(TOOL_BODY), [expected]);
    }

    #[test_case(Word::Session, "The session is still being opened" ; "a_session")]
    #[test_case(Word::Thread, "The thread is still being opened" ; "a_thread")]
    fn a_new_title_needs_a_worker(word: Word, refusal: &str) {
        let mut holder = Holder::new(word);
        let rename =
            |session: &mut Session, turn: &mut Turn<'_>| session.rename(turn, TITLE.to_owned());
        holder.connect();
        holder.does(rename);
        assert_eq!(holder.told(SESSION_TITLE), [] as [Value; 0]);
        assert_eq!(holder.out.take_notices()[0].text, refusal);
        holder.is_ready();
        holder.does(rename);
        holder.does(Session::save);
        let expected = json!({ "session_id": ID, "title": TITLE });
        assert_eq!(holder.told(SESSION_TITLE), [expected]);
        assert!(holder.out.take_notices().is_empty());
    }
}
