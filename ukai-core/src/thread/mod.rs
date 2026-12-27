//! A thread that is open. This file has the link to its worker, and the files beside it have one
//! state machine each, with no stream of their own.
//!
//! ```text
//! Unreachable --> Opening --> Subscribing --> Ready -- Closed, LinkLost, UNSUBSCRIBED --> Resting
//!      |                         ^                                                          |
//!      |                         +------------------- its pause is over --------------------+
//!      +-- the folder is gone --> Reading --> ReadOnly
//!      +-- the list does not have it --> Unlisted, and after 2 s it is not there
//! ```
//!
//! - Every line goes to the files in the order it came: what a worker sends before an answer counts
//!   before it.
//! - During a replay nothing is shown. What was there before stays on screen until `Ready`.
//! - With the stream, everything that was asked is void. A message without a confirmation goes back
//!   into the field, and a notice says that it may have arrived. [Asks](asks) stay.
//! - `Leave` ends it once no message waits for its confirmation. The draft stays in the core. If the
//!   thread is opened again before that, it gets a stream of its own.
//! - A screen that opens a thread begins with [`ThreadLink::Opening`](crate::view::ThreadLink) and
//!   nothing else.

mod asks;
mod attention;
mod buffer;
mod calls;
mod commands;
mod composer;
mod dialogs;
mod errands;
mod items;
mod journal;
mod live;
mod queue;
mod setup;
mod surfaces;
mod transcript;
mod writers;

#[cfg(test)]
#[path = "../../tests/thread/journals.rs"]
mod journals;

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    time::Duration,
};

use makima_protocol::{
    acp::{SESSION_CANCEL, SESSION_PROMPT},
    hello::PROTOCOL_VERSION,
    method::{
        ANSWERED, APPEARANCE, ASK_WITHDRAWN, COMMANDS_COMPLETE_UPDATE, COMMANDS_LIST,
        COMMANDS_NEWS, COMMANDS_RUN, FILES_COMPLETE, FILES_LIST, JOURNAL, JOURNAL_SAVED,
        JOURNAL_START, LOGIN_NEWS, MCP_LIST, MESSAGE_LABEL, MODELS_LIST, MODES_LIST, QUEUE_REMOVE,
        REFERENCES_EXPAND, REFERENCES_LIST, SCREEN, SESSION_ADMITTED, SESSION_BACKGROUND,
        SESSION_CANCELLED, SESSION_CONFIG, SESSION_EVENT, SESSION_INPUT, SESSION_STATE,
        SESSION_SYNC, SESSION_WAKE, SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, STATE_GET, STATE_SET,
        SUBSCRIBE, TOOL_BUF, TOOL_HEADERS, TOOL_REDRAWN, UNSUBSCRIBED,
    },
    queue::{FIELD_IN_USE, RAN_ALREADY},
    reference::ExpandParams,
    rpc::NO_CLIENT_ATTACHED_CODE,
    subscribe::{SessionParams, SubscribeParams},
};
use serde::Serialize;
use ukai_json::from_str;
use ukai_protocol::REFUSED_CODE;

use self::{
    asks::Asks,
    attention::{Attention, Raised},
    calls::Calls,
    commands::{BLANK, Commands, ModelOf, Search, Wish},
    composer::{Composer, MOST_RECALLED, Message, Picture, refuse_pictures},
    dialogs::{Asked, Dialogs, Do, Scene},
    errands::{Errand, Reading, Reply, Step as ErrandStep},
    items::Items,
    journal::{Cursor, Journal},
    live::Lives,
    queue::{Queue, Way},
    setup::Setups,
    surfaces::{Surfaces, Todo, Wanted},
    writers::Writer,
};
use crate::{
    action::{ComposeAction, ThreadAction},
    connection::{Call, Connection, Heard, NOT_HERE, Pushes, Question},
    input::{Screen, Start},
    known::{Known, NOT_CONNECTED},
    part::{Part, Turn, json, read},
    questions::{Asker, BROKEN},
    stored::BETWEEN,
    time::{Pauses, Time},
    values::{AskId, QuestionId, Raw, StreamId},
    view::{Agent, Notice, Place, Thread as Listed, ThreadLink, ThreadPart, View},
    wire::{
        Admission, AskOver, Attachment, Body, BufferNews, CancelMeta, CancelOf, CommandList,
        CommandNews, CommandOutcome, CommandReport, Completion, ConfigNews, Content, Entry,
        Expansion, Failure, Happened, Headers, History, HistoryOf, OPEN_THREAD, OpenOf, Page,
        PathCompletion, PromptMeta, PromptOf, Prompted, READ_THREAD, ReadOf, Redrawn, References,
        ReplayStart, RunOf, START, SavedUpTo, SessionNews, ShellNews, ShellReport, Standing,
        Started, Stopped, Subscribed, ThreadsAsk, UnqueueOf, Unqueued, Walked, Workplace,
        WriterName,
    },
};

/// How long a thread that was just started may be missing in the list.
const LISTED_LIMIT: Duration = Duration::from_secs(2);
/// As for the connection of the daemon part.
const ALIVE_LIMIT: Duration = Duration::from_secs(4);
/// How long a thread that the user left waits for a worker that does not confirm a stop.
const STOP_LIMIT: Duration = Duration::from_secs(30);
const UNCONFIRMED: &str = "The machine did not confirm the stop";
const IDLE: &str = "idle";
/// How long a notice may be, in characters, that goes by itself.
const READ_AT_ONCE: usize = 100;
/// A message joins the turn that runs.
const JOIN: &str = "join";
const USER: &str = "user";
const NOT_THERE: &str = "This thread is not there.";
const CLOSED_THERE: &str = "Another client closed this thread";
const OPENING: &str = "The thread is still being opened";
const READ_ONLY: &str = "The folder of this thread is gone, so nothing can run there";
const DROPPED: &str = "The agent was stopped or went back, and did not get your message";
const NO_SUCH_AGENT: &str = "This agent has said nothing yet";
const UNKNOWN_PROMPT: &str = "This prompt is not in the history, or the field is not free";
const NOTHING: &str = "null";
const MAY_GO_ON: &str = "The machine did not confirm the stop, so the agent may not have stopped. Look at the thread again.";
const MAY_HAVE_ARRIVED: &str =
    "The link broke, and this may have arrived. Look before you send it again.";
const LACKS_PICTURES: &str =
    "The link broke while a message was taken back, and its pictures did not come back with it";
const NO_PICTURE: &str = "this picture is not there";
const NO_AGENT: &str = "The agent is not there yet";
const LOGIN_LOST: &str =
    "The connection broke, and the login ended with it. Begin it again with /login.";
const SHELL_LOST: &str = "The link broke while this ran";
const SHELL_LOST_BEHIND: &str =
    "The link broke, and the command that you left running in this thread ended with it";
const SHELL_STOPPED: &str = "Stopped";
/// What counts for somebody who left a thread. The link waits for some of it.
const OF_WHOEVER_LEFT: [&str; 4] = [
    SESSION_ADMITTED,
    SESSION_CANCELLED,
    SHELL_NEWS,
    COMMANDS_NEWS,
];
const LEFT: &str = "The user left the thread";
const ONLY_CD: &str = "Only /cd can change the working directory";

/// What an answer of the worker is about.
enum About {
    Open,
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
    },
    Prompt {
        agent: String,
    },
    Run {
        is_known: bool,
    },
    /// The worker is past the command of this request.
    Ran(i64),
    /// Something that waits is to leave the queue.
    Delete,
    Edit,
    Stop,
    Headers,
    Body(String),
    Search(Search),
    History,
    /// What plugins call somebody who writes.
    Name(Writer),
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
    /// There is no way to its machine yet, or it is not known.
    Unreachable,
    /// It is not in the list. After the time, or without one, it is not there.
    Unlisted {
        until: Option<Time>,
    },
    Opening,
    Subscribing,
    Ready,
    /// The daemon reads the journal out, page by page.
    Reading {
        ask: AskId,
        journal: Box<Journal>,
    },
    ReadOnly,
    /// Without a time, only the user or another way changes something.
    Resting {
        until: Option<Time>,
    },
}

/// What the screen has.
#[derive(Default)]
struct Told {
    link: Option<ThreadLink>,
    title: String,
    agents: (Vec<Agent>, Option<String>),
}

/// As `makima_protocol::window::Size`.
#[derive(Clone, Copy, Eq, PartialEq, Serialize)]
pub(crate) struct Cells {
    pub(crate) width: u16,
    pub(crate) height: u16,
}

struct Thread {
    id: String,
    appearance: Raw,
    cells: Option<Cells>,
    /// Nobody looks at it any more.
    is_left: bool,
    step: Step,
    connection: Option<Connection<About>>,
    lost: Option<(Time, String)>,
    /// The user opens a thread once. After that the link comes back by itself.
    was_asked: bool,
    pauses: Pauses,
    alive_by: Option<Time>,
    /// The link of a thread that was left ends then, if a stop is not confirmed.
    stopped_by: Option<Time>,
    journal: Journal,
    /// From a replay that started over. It takes the place of the other one once it is complete.
    coming: Option<Journal>,
    cursor: Cursor,
    lives: Lives,
    calls: Calls,
    items: Items,
    asks: Asks,
    attention: Attention,
    queue: Queue,
    commands: Commands,
    workplaces: BTreeMap<String, Workplace>,
    /// Requests of the worker that wait for the daemon.
    errands: BTreeMap<AskId, (Raw, Errand)>,
    /// The same, for what a thread has.
    readings: BTreeMap<AskId, (Raw, Box<Reading>)>,
    setups: Setups,
    surfaces: Surfaces,
    dialogs: Dialogs,
    /// Commands of the user that run, each with the agent that they are beside.
    shells: BTreeMap<String, String>,
    /// Agents that the user stopped, and that the worker said nothing about yet.
    stopping: BTreeSet<String>,
    last_shell: u32,
    /// To be on screen next.
    wanted: Option<Place>,
    told: Told,
}

impl Thread {
    fn new(id: String, screen: &Screen) -> Self {
        let surfaces = Surfaces::new(&id, screen);
        let dialogs = Dialogs::new(&id, screen.is_rich);
        Self {
            id,
            appearance: screen.appearance.clone(),
            cells: None,
            is_left: false,
            step: Step::Unreachable,
            connection: None,
            lost: None,
            was_asked: false,
            pauses: Pauses::default(),
            alive_by: None,
            stopped_by: None,
            journal: Journal::default(),
            coming: None,
            cursor: Cursor::default(),
            lives: Lives::default(),
            calls: Calls::new(screen.is_rich),
            items: Items::default(),
            asks: Asks::default(),
            attention: Attention::default(),
            queue: Queue::default(),
            commands: Commands::new(screen.themes.clone()),
            workplaces: BTreeMap::new(),
            errands: BTreeMap::new(),
            readings: BTreeMap::new(),
            setups: Setups::new(screen.is_rich),
            surfaces,
            dialogs,
            shells: BTreeMap::new(),
            stopping: BTreeSet::new(),
            last_shell: 0,
            wanted: None,
            told: Told::default(),
        }
    }

    /// On a new screen, after it was left and its link stayed.
    fn opens(&mut self) {
        self.is_left = false;
        self.stopped_by = None;
        self.wanted = None;
        self.told = Told::default();
        self.attention = Attention::default();
        self.items.opens();
        self.lives.opens();
        self.calls.opens();
        self.setups.opens();
        self.surfaces.opens();
        self.dialogs.opens();
        self.asks.opens();
        self.queue.opens();
    }

    fn is_ready(&self) -> bool {
        matches!(self.step, Step::Ready)
    }

    /// Whether the user would miss something if the link ended now.
    fn is_busy(&self, composer: Option<&Composer>) -> bool {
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

    /// The agent on screen, once one is known.
    fn agent(&self) -> Option<String> {
        let agent = self.items.agent(&self.journal);
        (!agent.is_empty()).then(|| agent.to_owned())
    }

    /// Why nothing can be sent.
    fn barred(&self) -> Option<&str> {
        match self.step {
            Step::Ready => None,
            Step::Reading { .. } | Step::ReadOnly => Some(READ_ONLY),
            _ if self.lost.is_some() => Some(NOT_CONNECTED),
            _ => Some(OPENING),
        }
    }

    fn tell(&self, turn: &mut Turn<'_>, text: String, is_error: bool) {
        let thread = self.is_left.then(|| self.id.clone());
        turn.out.tell(Notice {
            text,
            is_error,
            thread,
            is_kept: false,
        });
    }

    fn ask(&mut self, turn: &mut Turn<'_>, call: &Call, about: About) -> Option<i64> {
        let connection = self.connection.as_mut()?;
        Some(connection.ask(turn, call, about))
    }

    fn notify(&self, turn: &mut Turn<'_>, call: &Call) {
        if let Some(connection) = &self.connection {
            connection.tell(turn, call);
        }
    }

    fn session(&self) -> SessionParams {
        SessionParams {
            session_id: self.id.clone(),
        }
    }

    // The link

    /// Follows what is known of the thread, for as long as nothing is on its way.
    fn look_around(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        match self.step {
            Step::Unreachable | Step::Unlisted { .. } => self.reach(turn),
            Step::ReadOnly if turn.known.has_threads => {
                let info = turn.known.thread(&self.id);
                if info.is_none_or(|info| !info.is_read_only) {
                    self.step = Step::Unreachable;
                    self.reach(turn);
                }
            }
            Step::Ready => {
                let Self {
                    id,
                    journal,
                    calls,
                    items,
                    ..
                } = self;
                if let Some(call) = items.ask_headers(id, journal, calls) {
                    self.ask(turn, &call, About::Headers);
                }
                for (writer, call) in self.items.ask_writers(&self.journal) {
                    self.ask(turn, &call, About::Name(writer));
                }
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
                self.follow_plan(turn, composer);
            }
            _ => {}
        }
    }

    fn reach(&mut self, turn: &mut Turn<'_>) {
        let Some(info) = turn.known.thread(&self.id) else {
            if !turn.known.has_threads {
                self.step = Step::Unreachable;
            } else if !matches!(self.step, Step::Unlisted { .. }) {
                let until = Some(turn.now.after(LISTED_LIMIT));
                self.step = Step::Unlisted { until };
            }
            return;
        };
        let machine = info.machine.clone();
        let (is_online, is_read_only) = (info.is_online, info.is_read_only);
        self.step = Step::Unreachable;
        let via = match &turn.known.way {
            Ok(via) => *via,
            Err(reason) => return self.away(turn.now, reason.clone()),
        };
        if !is_online {
            let mut nodes = turn.known.nodes.iter();
            let problem = nodes.find(|node| node.id == machine);
            let reason = problem.and_then(|node| node.problem.clone());
            let name = turn.known.machine_name(&machine).unwrap_or(&machine);
            self.away(
                turn.now,
                reason.unwrap_or_else(|| format!("{name} is offline")),
            );
        } else if is_read_only {
            let ask = self.read_on(turn, &machine, None);
            let journal = Box::default();
            self.step = Step::Reading { ask, journal };
        } else {
            self.connection = Some(Connection::open(turn, via, Pushes::Ignored));
            self.step = Step::Opening;
        }
    }

    /// The time does not start anew with each try.
    fn away(&mut self, now: Time, reason: String) {
        let since = self.lost.as_ref().map_or(now, |(since, _)| *since);
        self.lost = Some((since, reason));
    }

    /// Everything that was asked is void.
    fn void(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        self.alive_by = None;
        self.stopped_by = None;
        self.coming = None;
        self.errands.clear();
        self.readings.clear();
        self.setups.lost();
        self.surfaces.lost();
        if self.dialogs.is_logging_in() && !self.is_left {
            self.tell(turn, LOGIN_LOST.to_owned(), true);
        }
        self.dialogs.lost();
        if self.is_left && !self.shells.is_empty() {
            self.tell(turn, SHELL_LOST_BEHIND.to_owned(), true);
        }
        for (id, _) in mem::take(&mut self.shells) {
            self.end_shell(&id, SHELL_LOST.to_owned(), true);
        }
        self.lives.lost();
        self.calls.lost();
        self.items.lost();
        self.asks.lost();
        self.commands.lost();
        if !mem::take(&mut self.stopping).is_empty() {
            self.tell(turn, MAY_GO_ON.to_owned(), true);
        }
        let returned = self.queue.lost();
        composer.take_back(turn.known, returned.messages);
        if returned.may_have_arrived {
            self.tell(turn, MAY_HAVE_ARRIVED.to_owned(), true);
        }
        if returned.lacks_pictures {
            self.tell(turn, LACKS_PICTURES.to_owned(), true);
        }
    }

    fn lost(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, reason: String) {
        self.hang_up(turn, composer);
        self.away(turn.now, reason);
        let until = Some(turn.now.after(self.pauses.next()));
        self.step = Step::Resting { until };
    }

    fn hang_up(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        if let Some(connection) = self.connection.take() {
            turn.out.close(connection.stream);
        }
        self.void(turn, composer);
    }

    /// What a daemon reads out needs no link of its own to stay on screen.
    fn rests(&mut self) {
        if !matches!(self.step, Step::ReadOnly) {
            self.step = Step::Unreachable;
        }
    }

    /// The daemon let go of the stream, and has the worker at its other end from here on.
    fn opened(&mut self, turn: &mut Turn<'_>) {
        self.notify(turn, &Call::new(APPEARANCE, &self.appearance));
        if let Some(cells) = &self.cells {
            self.notify(turn, &Call::new(SCREEN, cells));
        }
        let after_ord = self.cursor.after();
        let params = SubscribeParams {
            session_id: self.id.clone(),
            after_ord,
            log_version: after_ord.and(self.cursor.log_version),
            held: false,
        };
        self.ask(turn, &Call::new(SUBSCRIBE, &params), About::Subscribe);
        self.step = Step::Subscribing;
    }

    /// Everything up to now is here.
    fn subscribed(&mut self, turn: &mut Turn<'_>, how: &Subscribed) {
        self.cursor.caught_up(how.log_version, how.next_ord);
        if let Some(journal) = self.coming.take() {
            self.journal = journal;
            self.lives.replaced(&self.journal);
            self.items.replaced();
        }
        self.lives.ready();
        self.step = Step::Ready;
        self.lost = None;
        self.pauses.worked();
        let sync = Call::new(SESSION_SYNC, &self.session());
        self.ask(turn, &sync, About::Asked);
        self.ask_history(turn);
        for (call, asked) in self.calls.ask_again(&self.journal) {
            self.ask(turn, &asked, About::Body(call));
        }
        self.surfaces.ready();
    }

    fn ask_history(&mut self, turn: &mut Turn<'_>) {
        let limit = MOST_RECALLED;
        let call = Call::new(STATE_GET, &HistoryOf::InputHistory { limit });
        self.ask(turn, &call, About::History);
    }

    // Without a worker

    fn read_on(&self, turn: &mut Turn<'_>, machine: &str, after_ord: Option<u64>) -> AskId {
        let of = ReadOf {
            machine,
            thread: &self.id,
            after_ord,
        };
        let asker = Asker::Thread(self.id.clone());
        turn.out.ask(asker, Call::new(READ_THREAD, &of))
    }

    /// For a plugin, maybe of another thread.
    fn read_for(
        &mut self,
        turn: &mut Turn<'_>,
        question: Raw,
        reading: Box<Reading>,
        after_ord: Option<u64>,
    ) {
        let of = ReadOf {
            machine: &reading.machine,
            thread: &reading.thread,
            after_ord,
        };
        let asker = Asker::Thread(self.id.clone());
        let ask = turn.out.ask(asker, Call::new(READ_THREAD, &of));
        self.readings.insert(ask, (question, reading));
    }

    fn read_page(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        mut journal: Box<Journal>,
        answer: &Result<Raw, Failure>,
    ) {
        let page: Page = match answer {
            Ok(answer) => match read(turn.out, READ_THREAD, answer) {
                Some(page) => page,
                None => return self.lost(turn, composer, NOT_HERE.to_owned()),
            },
            Err(failure) => return self.lost(turn, composer, failure.message.clone()),
        };
        for (_, record) in &page.records {
            journal.read(turn.out, record);
        }
        let last = page.records.last().map(|(ord, _)| *ord);
        let info = turn.known.thread(&self.id);
        if let Some(info) = info.filter(|_| page.has_more && last.is_some()) {
            let machine = info.machine.clone();
            let ask = self.read_on(turn, &machine, last);
            self.step = Step::Reading { ask, journal };
            return;
        }
        self.journal = *journal;
        self.cursor = Cursor::default();
        self.lives.rests(&self.journal);
        self.items.replaced();
        self.asks.rest();
        self.queue.rests();
        self.surfaces.rest();
        self.dialogs.rest();
        self.step = Step::ReadOnly;
        self.lost = None;
        self.pauses.worked();
    }

    /// What the daemon said to something that this thread asked.
    fn answered(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        ask: AskId,
        answer: &Result<Raw, Failure>,
    ) {
        if matches!(&self.step, Step::Reading { ask: it, .. } if *it == ask) {
            if let Step::Reading { journal, .. } = mem::replace(&mut self.step, Step::Unreachable) {
                self.read_page(turn, composer, journal, answer);
            }
        } else if let Some((question, errand)) = self.errands.remove(&ask) {
            let said = match (errand, answer) {
                (Errand::Start { .. }, Ok(answer)) => Ok(read::<Started>(turn.out, START, answer)),
                (Errand::Change, Ok(_)) => Ok(None),
                (_, Err(failure)) => Err(failure),
            };
            let (reply, place) = errands::end(errand, said);
            self.reply(turn, &question, reply);
            self.wanted = place.or(self.wanted.take());
        } else if let Some((question, mut reading)) = self.readings.remove(&ask) {
            let page = match answer {
                Ok(answer) => read::<Page>(turn.out, READ_THREAD, answer),
                Err(failure) => {
                    return self.reply(turn, &question, errands::refusal(&failure.message));
                }
            };
            let Some(page) = page else {
                return self.reply(turn, &question, errands::refusal(NOT_HERE));
            };
            match reading.read(turn.out, &page) {
                Some(last) => self.read_for(turn, question, reading, Some(last)),
                None => self.reply(turn, &question, reading.end(turn.known)),
            }
        }
    }

    // What the worker says

    fn hear(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, heard: Heard<About>) {
        match heard {
            Heard::Welcome(_) => {
                let machine = turn.known.thread(&self.id).map(|it| it.machine.clone());
                let of = OpenOf {
                    machine: &machine.unwrap_or_default(),
                    thread: &self.id,
                    worker_protocol: PROTOCOL_VERSION,
                    by_user: !mem::replace(&mut self.was_asked, true),
                };
                self.ask(turn, &Call::new(OPEN_THREAD, &of), About::Open);
            }
            Heard::TurnedAway(failure) => {
                self.lost(turn, composer, failure.message);
                // The daemon part tells the user what to do about it.
                if failure.code == REFUSED_CODE {
                    self.step = Step::Resting { until: None };
                }
            }
            Heard::Notice { method, params } => {
                if !self.is_left || OF_WHOEVER_LEFT.contains(&method.as_str()) {
                    return self.hear_notice(turn, composer, &method, &params);
                }
                // The user may come back while the link is there, but is told nothing until then.
                let told = turn.out.take_notices();
                self.hear_notice(turn, composer, &method, &params);
                self.wanted = None;
                turn.out.take_notices();
                told.into_iter().for_each(|notice| turn.out.tell(notice));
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
                    self.coming = after_ord.is_none().then(Journal::default);
                }
            }
            JOURNAL => {
                let Some(Entry {
                    ord,
                    is_live,
                    record,
                }) = read(out, method, params)
                else {
                    return;
                };
                self.cursor.received(ord, is_live);
                if let Some(coming) = &mut self.coming {
                    coming.apply(out, record);
                    return;
                }
                let change = self.journal.apply(out, record);
                self.lives.recorded(&change);
                self.calls.recorded(&change);
                self.items.recorded(&self.journal, &change);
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
                    self.lives.stands(&standing.agent, standing.status == IDLE);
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
                    self.setups.configured(news);
                }
            }
            SESSION_STATE => {
                if let Some(news) = read::<SessionNews>(out, method, params) {
                    self.lives.saves(news.save_error.as_deref());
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
                    self.setups.have_models(models);
                }
            }
            SESSION_ADMITTED => {
                // A refused one is answered with an error, and that gives it back.
                if let Some(Admission { request, outcome }) = read(out, method, params)
                    && outcome.admitted.is_some()
                    && let Ok(request) = request.text().parse()
                {
                    self.queue.confirmed(request);
                }
            }
            SESSION_CANCELLED => {
                if let Some(Stopped { agent, outcome }) = read(out, method, params) {
                    self.stopping.remove(&agent);
                    self.stopped_by.take_if(|_| self.stopping.is_empty());
                    if let Some(fence) = outcome.fence {
                        self.lives.stopped(&agent, fence);
                    }
                    if let Some(reason) = outcome.refused {
                        out.notice(reason, true);
                    }
                }
            }
            ANSWERED => {
                if let Some(over) = read::<AskOver>(out, method, params) {
                    self.asks.answered(out, &over);
                }
            }
            ASK_WITHDRAWN => {
                if let Some(over) = read(out, method, params) {
                    self.asks.withdrawn(&over);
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
                if let Some(Redrawn { id, body }) = read(out, method, params) {
                    self.calls.drawn(&id, Body { body });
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
            UNSUBSCRIBED => self.lost(turn, composer, CLOSED_THERE.to_owned()),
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
                Todo::Tell(call) => self.notify(turn, &call),
                Todo::Save(call) => {
                    self.ask(turn, &call, About::Saved);
                }
                Todo::SaveLate { call, id, text } => {
                    self.ask(turn, &call, About::SavedLate(id, text));
                }
                Todo::Reply(reply) => self.answer(turn, &reply),
                Todo::Refuse {
                    request,
                    code,
                    message,
                } => self.reply(turn, &request, Reply::Refusal(code, message)),
                Todo::Session { request, asked } => self.run(turn, request, asked),
                Todo::NewThread => self.wanted = Some(Place::NewThread),
                Todo::Turn { is_next } => self.turn_on(is_next),
                Todo::Focus { agent } => {
                    if self.journal.agents().iter().any(|known| known.id == agent) {
                        self.turn_to(Some(agent));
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
                        false => errands::refusal(UNKNOWN_PROMPT),
                    };
                    self.reply(turn, &request, reply);
                }
                Todo::HistoryChanged => self.ask_history(turn),
                Todo::Mention => {
                    composer.mention(turn.known);
                    self.look_for(turn, composer);
                }
                Todo::NamesChanged { is_thinking } => self.items.names_changed(is_thinking),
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
                Do::Draft(text) => {
                    let pictures = Vec::new();
                    composer.take_back(turn.known, vec![Message { text, pictures }]);
                }
                Do::Go(place) => self.wanted = Some(place),
            }
        }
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
    fn turn_to(&mut self, agent: Option<String>) {
        let agent = agent.filter(|agent| self.journal.root() != Some(agent));
        self.items.turn_to(agent);
    }

    /// Shows the agent after or before the one on screen.
    fn turn_on(&mut self, is_next: bool) {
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
            self.turn_to(Some(agent.id));
        }
    }

    /// Does what a plugin asks about threads.
    fn run(&mut self, turn: &mut Turn<'_>, question: Raw, asked: ThreadsAsk) {
        let Some(here) = turn.known.thread(&self.id) else {
            return self.refuse(turn, &question);
        };
        match errands::begin(turn.known, here, asked) {
            ErrandStep::Reply(reply) => self.reply(turn, &question, reply),
            ErrandStep::Go(place, reply) => {
                self.wanted = Some(place);
                self.reply(turn, &question, reply);
            }
            ErrandStep::Ask(call, errand) => {
                let ask = turn.out.ask(Asker::Thread(self.id.clone()), call);
                self.errands.insert(ask, (question, errand));
            }
            ErrandStep::Read(reading) => self.read_for(turn, question, reading, None),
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
        }
        self.lives.happened(turn.out, &agent, &happened);
        self.setups.happened(&agent, &happened.event);
        self.calls.happened(journal, happened.event);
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
        let thread = self.is_left.then(|| self.id.clone());
        turn.out.tell(Notice {
            text,
            is_error: false,
            thread,
            is_kept,
        });
    }

    fn hear_question(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, question: &Question) {
        let Question { id, method, params } = question;
        let (out, now) = (&mut *turn.out, turn.now);
        if self.is_left && !asks::is_ask(method) {
            let reply = Reply::Refusal(NO_CLIENT_ATTACHED_CODE, LEFT.to_owned());
            return self.reply(turn, id, reply);
        }
        if self.surfaces.asked(out, now, id.clone(), method, params) {
            return self.do_todos(turn, composer);
        }
        let info = turn.known.thread(&self.id);
        let machine = info.map_or("", |info| &info.machine);
        let machine = turn.known.machine_name(machine).unwrap_or(machine);
        let Some(ask) = asks::ask(turn.out, method, params, machine) else {
            return self.refuse(turn, id);
        };
        if let Some(reply) = self.asks.asked(id.clone(), ask) {
            self.answer(turn, &reply);
        }
    }

    fn refuse(&self, turn: &mut Turn<'_>, question: &Raw) {
        if let Some(connection) = &self.connection {
            connection.refuse_unknown(turn, question);
        }
    }

    fn reply(&self, turn: &mut Turn<'_>, question: &Raw, reply: Reply) {
        let Some(connection) = &self.connection else {
            return;
        };
        match reply {
            Reply::Answer(result) => connection.answer(turn, question, &result),
            Reply::Refusal(code, reason) => connection.refuse(turn, question, code, &reason),
        }
    }

    fn answer(&self, turn: &mut Turn<'_>, asks::Reply { request, result }: &asks::Reply) {
        if let Some(connection) = &self.connection {
            connection.answer(turn, request, result);
        }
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
            (About::Open, Ok(_)) => self.opened(turn),
            (About::Subscribe, Ok(answer)) => {
                match read::<Subscribed>(turn.out, SUBSCRIBE, &answer) {
                    Some(how) => {
                        self.subscribed(turn, &how);
                        self.do_todos(turn, composer);
                    }
                    None => self.lost(turn, composer, NOT_HERE.to_owned()),
                }
            }
            (About::Open | About::Subscribe, Err(failure)) => {
                self.lost(turn, composer, failure.message);
            }
            (About::Asked, Ok(_)) => self.asks.synced(),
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
                    Err(failure) => self.give_back(turn, composer, message, failure),
                }
            }
            (About::Woken { agent, text }, answer) => {
                let Some(message) = self.queue.answered(request) else {
                    return;
                };
                match answer {
                    Ok(_) => self.prompt_awake(turn, agent, message, &text),
                    Err(failure) => self.give_back(turn, composer, message, failure),
                }
            }
            (About::WokenFor { agent, change }, Ok(_)) => {
                let call = Setups::configure(&self.id, &agent, &change);
                self.ask(turn, &call, About::Told);
            }
            (About::WokenFor { .. }, Err(failure)) => self.tell(turn, failure.message, true),
            (About::Prompt { .. }, Ok(result)) => {
                let result = read::<Prompted>(turn.out, SESSION_PROMPT, &result);
                if !result.is_some_and(|result| result.meta.is_dropped) {
                    self.queue.answered(request);
                } else if let Some(message) = self.queue.dropped(request) {
                    composer.take_back(turn.known, vec![message]);
                    self.tell(turn, DROPPED.to_owned(), false);
                }
            }
            (About::Prompt { agent }, Err(failure)) => match self.queue.answered(request) {
                Some(message) => self.give_back(turn, composer, message, failure),
                // The agent had it, and its turn failed.
                None => self.lives.failed(&agent, &failure.message),
            },
            (About::Run { .. }, Ok(outcome)) => {
                self.queue.answered(request);
                if let Some(outcome) = read(turn.out, COMMANDS_RUN, &outcome) {
                    self.ran(turn, outcome);
                }
            }
            (About::Run { is_known }, Err(failure)) => {
                if let Some(mut message) = self.queue.dropped(request) {
                    if is_known {
                        // The history has it, and only the pictures are nowhere else.
                        message.text.clear();
                    }
                    if !(message.text.is_empty() && message.pictures.is_empty()) {
                        composer.take_back(turn.known, vec![message]);
                    }
                }
                self.tell(turn, failure.message, true);
            }
            (About::Ran(command), _) => self.queue.confirmed(command),
            (about @ (About::Delete | About::Edit | About::Stop), answer) => {
                let is_stop = matches!(about, About::Stop);
                self.unqueued(turn, composer, request, is_stop, answer);
            }
            (About::Headers, Ok(headers)) => {
                if let Some(headers) = read::<Headers>(turn.out, TOOL_HEADERS, &headers) {
                    self.calls.headed(headers);
                }
            }
            (About::Body(call), Ok(body)) => {
                if let Some(body) = read::<Body>(turn.out, &call, &body) {
                    self.calls.drawn(&call, body);
                }
            }
            (About::Search(search), answer) => self.found(turn, composer, search, answer.ok()),
            (About::History, Ok(history)) => {
                if let Some(History { entries }) = read(turn.out, STATE_GET, &history) {
                    composer.remembers(entries.into_iter().map(|entry| entry.text).collect());
                }
            }
            (About::Name(writer), Ok(name)) => {
                let name = read::<WriterName>(turn.out, MESSAGE_LABEL, &name);
                self.items.named(writer, name.and_then(|name| name.label));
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
                About::Asked | About::Headers | About::Body(_) | About::History | About::Name(_),
                Err(Failure { message, .. }),
            ) => turn.out.log(format!("a worker did not answer: {message}")),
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
        let messages = self.queue.removed(request, found);
        composer.take_back(turn.known, messages);
    }

    fn give_back(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        message: Message,
        failure: Failure,
    ) {
        composer.take_back(turn.known, vec![message]);
        self.tell(turn, failure.message, true);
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

    fn act(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, act: ThreadAction) {
        match act {
            ThreadAction::Earlier => self.items.earlier(),
            ThreadAction::Agent { agent } => self.turn_to(agent),
            ThreadAction::Look { call, is_seen } => {
                let agent = self.agent().unwrap_or_default();
                let asked = self.calls.look(&self.journal, &agent, &call, is_seen);
                if let Some(asked) = asked.filter(|_| self.is_ready()) {
                    self.ask(turn, &asked, About::Body(call));
                }
            }
            ThreadAction::Click { call, line } => {
                if self.is_ready()
                    && let Some(clicked) = self.calls.click(&self.journal, &call, line)
                {
                    self.notify(turn, &clicked);
                }
            }
            ThreadAction::Picture {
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
            ThreadAction::Attachment { question, id } => {
                let picture = composer.picture(id).map(|it| ShownPicture {
                    media_type: &it.media_type,
                    data: &it.data,
                });
                answer_picture(turn, question, picture);
            }
            ThreadAction::Compose(act) => self.compose(turn, composer, act),
            ThreadAction::Escape if !self.attention.takes_escape(turn.now) => {}
            ThreadAction::Stop | ThreadAction::Escape => {
                if let Some(agent) = self.agent() {
                    self.stop(turn, composer, &agent);
                }
            }
            ThreadAction::Permit { .. }
            | ThreadAction::Answer { .. }
            | ThreadAction::Done { .. }
            | ThreadAction::StopAsker { .. }
                if !self.attention.takes_answers(turn.now) => {}
            ThreadAction::Dialog { .. }
                if self.dialogs.has_raised_plan() && !self.attention.takes_answers(turn.now) => {}
            ThreadAction::StopAsker { ask } => {
                if let Some(agent) = self.asks.asker(&ask).map(str::to_owned) {
                    self.stop(turn, composer, &agent);
                }
            }
            ThreadAction::Background => {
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
            ThreadAction::DeleteQueued { id } => self.unqueue(turn, &id, false),
            ThreadAction::EditQueued { id } => {
                if composer.is_empty() {
                    self.unqueue(turn, &id, true);
                } else {
                    turn.out.notice(FIELD_IN_USE.to_owned(), false);
                }
            }
            ThreadAction::Permit { ask, choice } => {
                let reply = self.asks.permit(&ask, choice);
                self.answer_all(turn, reply);
            }
            ThreadAction::Answer { ask, answers } => {
                let reply = self.asks.answer(&ask, answers);
                self.answer_all(turn, reply);
            }
            ThreadAction::Done { ask } => {
                let reply = self.asks.done(&ask);
                self.answer_all(turn, reply);
            }
            ThreadAction::Configure(change) => {
                if let Some(reason) = self.barred() {
                    return turn.out.notice(reason.to_owned(), true);
                }
                let agent = self.agent().unwrap_or_default();
                if self.queue.is_dormant(&agent) {
                    let about = About::WokenFor {
                        agent: agent.clone(),
                        change,
                    };
                    self.wake(turn, &agent, about);
                } else {
                    let call = Setups::configure(&self.id, &agent, &change);
                    self.ask(turn, &call, About::Told);
                }
            }
            ThreadAction::Rewind | ThreadAction::Plan | ThreadAction::EditPlan => {
                if let Some(reason) = self.barred() {
                    return turn.out.notice(reason.to_owned(), true);
                }
                match act {
                    ThreadAction::Rewind => self.dialogs.rewind(),
                    ThreadAction::Plan => self.dialogs.toggle_plan(turn.out),
                    _ => self.dialogs.edit_plan(turn.out),
                }
                self.do_dialogs(turn, composer);
            }
            ThreadAction::Dialog { id, act } => {
                if let Some(reason) = self.barred()
                    && self.dialogs.needs_the_worker(id, &act)
                {
                    return turn.out.notice(reason.to_owned(), true);
                }
                self.dialogs.act(turn.out, id, act);
                self.do_dialogs(turn, composer);
            }
            ThreadAction::Tier {
                model,
                tier,
                is_assigned,
            } => {
                let call = Setups::assign(&self.id, &model, &tier, is_assigned);
                if let Some(call) = call.filter(|_| self.is_ready()) {
                    self.notify(turn, &call);
                }
            }
            ThreadAction::Surface { name, id, event } => {
                let agent = self.items.agent(&self.journal);
                let (out, now) = (&mut *turn.out, turn.now);
                self.surfaces.event(out, now, agent, (&name, id), &event);
                self.do_todos(turn, composer);
            }
        }
    }

    fn answer_all(&self, turn: &mut Turn<'_>, reply: Option<asks::Reply>) {
        if let Some(reply) = reply {
            self.answer(turn, &reply);
        }
    }

    fn compose(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, act: ComposeAction) {
        match act {
            ComposeAction::Write(_)
            | ComposeAction::Take { .. }
            | ComposeAction::Highlight { .. }
            | ComposeAction::Recall { .. } => self.attention.wrote(turn.now),
            ComposeAction::Send => self.attention.sent(turn.now),
            _ => {}
        }
        let known = &mut *turn.known;
        match act {
            ComposeAction::Write(written) => {
                if composer.write(known, written) {
                    self.look_for(turn, composer);
                }
            }
            ComposeAction::Highlight { choice } => {
                if let Some(call) = self.commands.highlight(&self.id, choice, false) {
                    self.notify(turn, &call);
                }
            }
            ComposeAction::Take { choice } => {
                if composer.choose(known, choice) {
                    if let Some(call) = self.commands.highlight(&self.id, choice, true) {
                        self.notify(turn, &call);
                    }
                    self.look_for(turn, composer);
                }
            }
            ComposeAction::Recall { is_older } => composer.recall(is_older),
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
                let agent = self.agent().unwrap_or_default();
                let message = composer.send(known, turn.out, &agent, self.barred());
                if let Some(message) = message {
                    self.send(turn, composer, agent, message);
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
            None => turn.known.thread(&self.id).map_or("", |info| &info.cwd),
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

    /// Only over a link that is [ready](Step::Ready).
    fn send(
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
        } else if has_references(&text) {
            let about = About::Expand {
                agent: agent.clone(),
            };
            let expand = ExpandParams { text: text.clone() };
            let request = self.ask(turn, &Call::new(REFERENCES_EXPAND, &expand), about);
            if let Some(request) = request {
                self.queue.sends(request, agent, message, Way::Expanding);
            }
        } else {
            self.prompt(turn, agent, message, &text);
        }
        if composer.remember(&text) {
            let push = HistoryOf::PushInputHistory {
                entry: &text,
                limit: MOST_RECALLED,
            };
            self.ask(turn, &Call::new(STATE_SET, &push), About::Alive);
            // Other clients add to it too.
            self.ask_history(turn);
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
            composer.take_back(turn.known, vec![message]);
            return turn.out.notice(NO_AGENT.to_owned(), true);
        }
        // They are for the next message.
        if !message.pictures.is_empty() {
            let text = String::new();
            let pictures = message.pictures;
            composer.take_back(turn.known, vec![Message { text, pictures }]);
        }
        if command == "cd" || command.starts_with("cd ") {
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
        self.journal.run_shell(&agent, id.clone(), said, input);
        self.calls.shell_started(&id, command);
        self.shells.insert(id, agent);
        self.lives
            .has_shells(self.shells.values().cloned().collect());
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
            text_only: !self.surfaces.shows_windows(),
        };
        let run = Call::new(COMMANDS_RUN, &run);
        let Some(request) = self.ask(turn, &run, About::Run { is_known }) else {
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
                draws: false,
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
            return turn.out.notice(reason.to_owned(), true);
        }
        let agent = self.agent().unwrap_or_default();
        let Some((id, waits)) = self.queue.entry(&agent, id) else {
            return turn.out.notice(RAN_ALREADY.to_owned(), false);
        };
        let about = if is_edited {
            About::Edit
        } else {
            About::Delete
        };
        match self.remove(turn, &agent, &id, about) {
            Some(request) if is_edited => self.queue.takes_back(&agent, vec![(request, waits)]),
            _ => self.queue.taken_out(&agent, &waits),
        }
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

    /// Whatever waits would end with the turn, and nobody would have it.
    fn stop(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, agent: &str) {
        if let Some(reason) = self.barred() {
            return turn.out.notice(reason.to_owned(), true);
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
            self.end_shell(&id, SHELL_STOPPED.to_owned(), true);
        }
        let mut asked = Vec::new();
        for (id, waits) in self.queue.messages(agent) {
            let request = self.remove(turn, agent, &id, About::Stop);
            asked.extend(request.map(|request| (request, waits)));
        }
        composer.stops(agent);
        let messages = self.queue.stops(agent, asked);
        composer.take_back(turn.known, messages);
        let cancel = CancelOf {
            session_id: &self.id,
            meta: CancelMeta {
                agent: Some(agent),
                displayed: self.queue.presentation(agent),
            },
        };
        self.notify(turn, &Call::new(SESSION_CANCEL, &cancel));
        self.stopping.insert(agent.to_owned());
    }

    // Time and the screen

    fn deadline(&self) -> Option<Time> {
        let of_step = match self.step {
            Step::Unlisted { until } | Step::Resting { until } => until,
            _ => None,
        };
        let of_link = of_step.into_iter().chain(self.alive_by);
        let of_link = of_link.chain(self.stopped_by);
        let of_screen = self.surfaces.deadline().into_iter();
        let of_screen = of_screen.chain(self.attention.deadline());
        let of_screen = of_screen.chain(self.queue.deadline());
        of_link.chain(of_screen).min()
    }

    fn late(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        self.attention.late(turn.now);
        self.queue.late(turn.now);
        let is_over = |at: Time| at <= turn.now;
        if self.alive_by.is_some_and(is_over) {
            let info = turn.known.thread(&self.id);
            let machine = info.map(|info| info.machine.as_str());
            let reason = turn.known.silence_of(machine);
            return self.lost(turn, composer, reason);
        }
        if self.stopped_by.is_some_and(is_over) {
            return self.lost(turn, composer, UNCONFIRMED.to_owned());
        }
        match self.step {
            Step::Unlisted { until } if until.is_some_and(is_over) => {
                self.step = Step::Unlisted { until: None };
                self.away(turn.now, NOT_THERE.to_owned());
            }
            Step::Resting { until } if until.is_some_and(is_over) => self.step = Step::Unreachable,
            _ => {}
        }
        self.surfaces.late(turn.now);
        self.do_todos(turn, composer);
    }

    /// After everything that may have put something on screen.
    fn look_up(&mut self, now: Time) {
        let raised = Raised {
            ask: self.asks.first().map(str::to_owned),
            has_plan: self.dialogs.has_raised_plan(),
            is_covered: self.surfaces.has_the_keys() || self.dialogs.has_other_than_plan(),
        };
        self.attention.raise(now, raised);
        let agent = self.items.agent(&self.journal);
        self.queue.look_up(now, agent);
    }

    fn link(&self) -> ThreadLink {
        match (&self.step, &self.lost) {
            (Step::Ready, _) => ThreadLink::Ready,
            (Step::ReadOnly, _) => ThreadLink::ReadOnly,
            (_, Some((since, reason))) => ThreadLink::Lost {
                since: *since,
                reason: reason.clone(),
            },
            (_, None) => ThreadLink::Opening,
        }
    }

    fn show(&mut self, known: &Known, composer: &mut Composer, parts: &mut Vec<ThreadPart>) {
        let link = self.link();
        if self.told.link.as_ref() != Some(&link) {
            self.told.link = Some(link.clone());
            parts.push(ThreadPart::Link(link));
        }
        let info: Option<&Listed> = known.thread(&self.id);
        let title = self
            .journal
            .title()
            .or(info.map(|info| info.title.as_str()));
        if let Some(title) = title.filter(|title| self.told.title != *title) {
            title.clone_into(&mut self.told.title);
            parts.push(ThreadPart::Title(title.to_owned()));
        }
        if !matches!(self.step, Step::Subscribing) {
            let shown = self.agent();
            let agents = (self.journal.agents(), shown.clone());
            if self.told.agents != agents {
                self.told.agents.clone_from(&agents);
                let (agents, shown) = agents;
                parts.push(ThreadPart::Agents { agents, shown });
            }
            let agent = shown.unwrap_or_default();
            self.items.show(&self.journal, &mut self.calls, parts);
            let writer = self.items.live_writer(&self.journal);
            self.lives.written_by(writer);
            self.lives.show(&agent, parts);
            self.setups.show(&agent, parts);
            self.surfaces.show(&agent, parts);
            self.dialogs.show(parts);
            self.calls.show(&self.journal, parts);
            self.queue.show(&agent, parts);
        }
        self.asks.show(parts);
        self.attention.show(parts);
        composer.show(parts);
    }
}

#[derive(Serialize)]
struct ShownPicture<'a> {
    #[serde(rename = "type")]
    media_type: &'a str,
    data: &'a str,
}

/// Exactly one answer, whatever became of the thread.
fn answer_picture(turn: &mut Turn<'_>, question: QuestionId, picture: Option<ShownPicture<'_>>) {
    let picture = picture.and_then(|picture| from_str(&json(&picture)).ok());
    let answer = picture.ok_or_else(|| NO_PICTURE.to_owned());
    turn.out.answer(question, answer);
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

/// Every thread that somebody looks at, or that still has something to send.
pub(crate) struct Threads {
    screen: Screen,
    cells: Option<Cells>,
    is_awake: bool,
    open: BTreeMap<String, Thread>,
    /// Nobody looks at them any more. They go once the worker has what was sent.
    leaving: Vec<Thread>,
    /// By thread, also of those that were left with more in the field than a text.
    composers: BTreeMap<String, Composer>,
    /// The texts that no worker confirmed yet, by thread, as the drafts have them.
    sent: BTreeMap<String, String>,
}

impl Threads {
    pub(crate) fn new(start: &Start) -> Self {
        Self {
            screen: start.screen.clone(),
            cells: None,
            is_awake: false,
            open: BTreeMap::new(),
            leaving: Vec::new(),
            composers: BTreeMap::new(),
            sent: BTreeMap::new(),
        }
    }

    pub(crate) fn open(&mut self, turn: &mut Turn<'_>, id: String) {
        if self.open.contains_key(&id) {
            return;
        }
        let composer = self.composers.entry(id.clone());
        let composer = composer.or_insert_with(|| Composer::new(id.clone(), turn.known));
        composer.opens();
        if turn.known.drafts.has_returned(&id) {
            turn.out.notice(MAY_HAVE_ARRIVED.to_owned(), true);
        }
        turn.known.open_threads.insert(id.clone());
        // One with a command that runs goes on over its link, as only that can stop the command.
        let mut leaving = self.leaving.iter();
        let kept = leaving.position(|it| it.id == id && it.is_ready() && !it.shells.is_empty());
        let thread = match kept {
            Some(kept) => {
                let mut thread = self.leaving.remove(kept);
                thread.opens();
                thread
            }
            None => Thread {
                cells: self.cells,
                ..Thread::new(id.clone(), &self.screen)
            },
        };
        self.open.insert(id, thread);
    }

    /// Tool output is drawn in another way, also what is on screen already.
    pub(crate) fn appear(&mut self, turn: &mut Turn<'_>, appearance: Raw) {
        for thread in self.open.values_mut().chain(&mut self.leaving) {
            thread.appearance.clone_from(&appearance);
            if thread.is_ready() {
                thread.notify(turn, &Call::new(APPEARANCE, &appearance));
                for (call, asked) in thread.calls.ask_again(&thread.journal) {
                    thread.ask(turn, &asked, About::Body(call));
                }
            }
        }
        self.screen.appearance = appearance;
    }

    pub(crate) fn resize(&mut self, turn: &mut Turn<'_>, cells: Cells) {
        if self.cells.replace(cells) == Some(cells) {
            return;
        }
        for thread in self.open.values_mut().chain(&mut self.leaving) {
            thread.cells = Some(cells);
            if thread.is_ready() || matches!(thread.step, Step::Subscribing) {
                thread.notify(turn, &Call::new(SCREEN, &cells));
            }
        }
    }

    pub(crate) fn leave(&mut self, turn: &mut Turn<'_>, id: &str) {
        turn.known.open_threads.remove(id);
        if let Some(mut thread) = self.open.remove(id) {
            thread.is_left = true;
            if !thread.stopping.is_empty() {
                thread.stopped_by = Some(turn.now.after(STOP_LIMIT));
            }
            self.leaving.push(thread);
            self.sweep(turn);
        }
    }

    pub(crate) fn act(&mut self, turn: &mut Turn<'_>, id: &str, act: ThreadAction) {
        // A picture may be read when its thread was left already.
        let mut threads = self.open.get_mut(id).into_iter().chain(&mut self.leaving);
        let thread = threads.find(|thread| thread.id == id);
        match (thread, self.composers.get_mut(id), act) {
            (Some(thread), Some(composer), act) => {
                thread.act(turn, composer, act);
                self.deliver(turn, id);
                self.sweep(turn);
            }
            (
                _,
                _,
                ThreadAction::Picture { question, .. } | ThreadAction::Attachment { question, .. },
            ) => answer_picture(turn, question, None),
            (_, Some(composer), ThreadAction::Compose(act)) => match act {
                ComposeAction::Attached { id, data } => composer.attached(turn.out, id, data),
                ComposeAction::Unreadable { id, reason } => {
                    composer.unreadable(turn.out, id, &reason);
                }
                _ => {}
            },
            _ => {}
        }
    }

    /// Another core of this device wrote some of them.
    pub(crate) fn drafts_changed(&mut self, known: &mut Known) {
        for (thread, text) in &self.sent {
            known.drafts.claim(thread, text);
        }
        for composer in self.composers.values_mut() {
            composer.follow(known);
        }
    }

    /// What was sent and may not arrive outlives this client too.
    pub(crate) fn keep_sent(&mut self, known: &mut Known) {
        let mut sent: BTreeMap<String, String> = BTreeMap::new();
        for thread in self.leaving.iter().chain(self.open.values()) {
            for text in thread.queue.unsettled().filter(|text| !text.is_empty()) {
                let all = sent.entry(thread.id.clone()).or_default();
                if !all.is_empty() {
                    all.push_str(BETWEEN);
                }
                all.push_str(text);
            }
        }
        if sent == self.sent {
            return;
        }
        for thread in self.sent.keys().filter(|id| !sent.contains_key(*id)) {
            known.drafts.sends(thread, "");
        }
        for (thread, text) in &sent {
            known.drafts.sends(thread, text);
        }
        self.sent = sent;
    }

    /// Sends a message that waited for its pictures.
    fn deliver(&mut self, turn: &mut Turn<'_>, id: &str) {
        let Some(composer) = self.composers.get_mut(id) else {
            return;
        };
        let Some(agent) = composer.due() else {
            return;
        };
        let mut threads = self.open.get_mut(id).into_iter().chain(&mut self.leaving);
        let Some(thread) = threads.find(|it| it.id == id && it.is_ready()) else {
            return composer.stays(turn.out, NOT_CONNECTED);
        };
        let message = composer.take(turn.known);
        if message != Message::default() {
            thread.send(turn, composer, agent, message);
        }
    }

    /// Lets go of what was left and has nothing to wait for any more.
    fn sweep(&mut self, turn: &mut Turn<'_>) {
        let Self {
            open,
            leaving,
            composers,
            ..
        } = self;
        leaving.retain_mut(|thread| {
            let is_kept = thread.is_busy(composers.get(&thread.id));
            if !is_kept {
                thread.surfaces.left(turn.out);
            }
            if !is_kept && let Some(connection) = thread.connection.take() {
                turn.out.close(connection.stream);
            }
            is_kept
        });
        composers.retain(|id, composer| {
            let is_followed = open.contains_key(id) || leaving.iter().any(|it| it.id == *id);
            if !is_followed && composer.is_held() {
                composer.stays(turn.out, NOT_CONNECTED);
            }
            is_followed || composer.has_pictures()
        });
    }

    /// Follows the lists, for the threads that wait for something there.
    pub(crate) fn look_around(&mut self, turn: &mut Turn<'_>) {
        if self.is_awake {
            for (id, thread) in &mut self.open {
                if let Some(composer) = self.composers.get_mut(id) {
                    thread.look_around(turn, composer);
                    thread.look_up(turn.now);
                }
            }
        }
    }

    pub(crate) fn awake(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = true;
        for thread in self.open.values_mut() {
            match thread.step {
                Step::Resting { .. } => thread.step = Step::Unreachable,
                Step::Ready if thread.alive_by.is_none() => {
                    thread.alive_by = Some(turn.now.after(ALIVE_LIMIT));
                    let sync = Call::new(SESSION_SYNC, &thread.session());
                    thread.ask(turn, &sync, About::Alive);
                }
                _ => {}
            }
        }
    }

    pub(crate) fn is_sending(&self) -> bool {
        let mut threads = self.open.values().chain(&self.leaving);
        threads.any(|thread| thread.is_busy(self.composers.get(&thread.id)))
    }

    /// Whether somebody is in a browser because of a login here.
    pub(crate) fn is_logging_in(&self) -> bool {
        let mut threads = self.open.values();
        threads.any(|thread| thread.dialogs.is_logging_in())
    }

    pub(crate) fn asleep(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = false;
        self.each(turn, &mut |turn, thread, composer| {
            thread.hang_up(turn, composer);
            thread.rests();
        });
        self.sweep(turn);
    }

    fn each(
        &mut self,
        turn: &mut Turn<'_>,
        act: &mut dyn FnMut(&mut Turn<'_>, &mut Thread, &mut Composer),
    ) {
        for thread in self.open.values_mut().chain(&mut self.leaving) {
            if let Some(composer) = self.composers.get_mut(&thread.id) {
                act(turn, thread, composer);
            }
        }
    }

    /// The thread that has this stream.
    fn of(&mut self, stream: StreamId) -> Option<(&mut Thread, &mut Composer)> {
        let is_it = |thread: &&mut Thread| {
            let connection = thread.connection.as_ref();
            connection.is_some_and(|connection| connection.stream == stream)
        };
        let mut threads = self.open.values_mut().chain(&mut self.leaving);
        let thread = threads.find(is_it)?;
        let composer = self.composers.get_mut(&thread.id)?;
        Some((thread, composer))
    }
}

impl Part for Threads {
    fn moved(&mut self, turn: &mut Turn<'_>) {
        self.each(turn, &mut |turn, thread, composer| {
            thread.connection = None;
            thread.void(turn, composer);
            thread.rests();
        });
        self.sweep(turn);
    }

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        let Some((thread, composer)) = self.of(stream) else {
            return false;
        };
        thread.alive_by = None;
        let connection = thread.connection.as_mut();
        let heard = connection.map(|connection| connection.received(turn, bytes));
        for heard in heard.unwrap_or_default() {
            thread.hear(turn, composer, heard);
            if thread.connection.is_none() {
                break;
            }
        }
        self.sweep(turn);
        true
    }

    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool {
        let Some((thread, composer)) = self.of(stream) else {
            return false;
        };
        thread.connection = None;
        thread.lost(turn, composer, reason.unwrap_or(BROKEN).to_owned());
        self.sweep(turn);
        true
    }

    fn answered(
        &mut self,
        turn: &mut Turn<'_>,
        asker: &Asker,
        ask: AskId,
        answer: &Result<Raw, Failure>,
    ) -> bool {
        let Asker::Thread(id) = asker else {
            return false;
        };
        if let Some(thread) = self.open.get_mut(id)
            && let Some(composer) = self.composers.get_mut(id)
        {
            thread.answered(turn, composer, ask, answer);
        }
        true
    }

    /// The threads are closed, and nobody has to leave them.
    fn forgot(&mut self, turn: &mut Turn<'_>) {
        for thread in self.open.values().chain(&self.leaving) {
            if let Some(connection) = &thread.connection {
                turn.out.close(connection.stream);
            }
        }
        self.open.clear();
        self.leaving.clear();
        self.composers.clear();
        self.sent.clear();
        turn.known.open_threads.clear();
    }

    fn deadline(&self) -> Option<Time> {
        let threads = self.open.values().chain(&self.leaving);
        threads.filter_map(Thread::deadline).min()
    }

    fn late(&mut self, turn: &mut Turn<'_>) {
        self.each(turn, &mut |turn, thread, composer| {
            thread.late(turn, composer)
        });
        self.sweep(turn);
    }

    fn show(&mut self, known: &Known, views: &mut Vec<View>) {
        for (id, thread) in &mut self.open {
            let mut parts = Vec::new();
            if let Some(composer) = self.composers.get_mut(id) {
                thread.show(known, composer, &mut parts);
            }
            views.extend(parts.into_iter().map(|part| View::Thread {
                thread: id.clone(),
                part,
            }));
            views.extend(thread.wanted.take().map(View::Go));
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::method::{
        AUTH_REQUIRED, AUTOCMD, EDITOR_SAVE, REWIND_COMMIT, SESSION_CONFIG, SESSION_CONFIGURE,
        SESSION_INPUT, UI_ACTION, VIEWS, WIN_EVENT, WIN_OPEN,
    };
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::{
        action::{Action, DialogAction, Written},
        effect::Effect,
        input::{Input, SEED_BYTES},
        replay::Replay,
        stored::DRAFTS_SLOT,
        view::{Answers, Item, MOMENT, ToolState},
    };

    const MAIN: StreamId = StreamId(1);
    const WORKER: StreamId = StreamId(2);
    const THREAD: &str = "a thread";
    const OTHER: &str = "another thread";
    const ROOT: &str = "root";
    const CHILD: &str = "child";
    const DESK: &str = "desk";
    const TEXT: &str = "hello";
    const REFERENCE: &str = "use @skill:review";
    const IMAGE: u32 = 1;
    const PNG: &str = "image/png";
    const DATA: &str = "aW1n";
    const REASON: &str = "the disk is full";
    const QUESTION: QuestionId = QuestionId(3);
    const TITLE: &str = "a title";
    /// Of a field into which the core did not write since its thread was opened.
    const FIELD_REVISION: u32 = 2;

    fn listed(id: &str) -> Value {
        json!({ "id": id, "machine": DESK, "project": null, "cwd": "/home", "title": TITLE,
            "updated_at": 5, "state": { "state": "waiting", "on": "question" }, "online": true })
    }

    fn answer(id: u64, result: &Value) -> Value {
        json!({ "id": id, "result": result })
    }

    fn act(act: ThreadAction) -> Input {
        let thread = THREAD.to_owned();
        Input::Act(Action::Thread { thread, act })
    }

    fn compose(replay: &mut Replay, act_: ComposeAction) -> Vec<Effect> {
        replay.give(act(ThreadAction::Compose(act_)))
    }

    fn write(replay: &mut Replay, text: &str) {
        let written = Written {
            revision: FIELD_REVISION,
            text: text.to_owned(),
            caret: u32::MAX,
        };
        compose(replay, ComposeAction::Write(written));
    }

    fn attach(replay: &mut Replay) {
        let name = "one.png".to_owned();
        let attach = ComposeAction::Attach {
            id: IMAGE,
            name,
            media_type: PNG.to_owned(),
            bytes: 1,
        };
        compose(replay, attach);
    }

    fn read() -> ComposeAction {
        ComposeAction::Attached {
            id: IMAGE,
            data: DATA.to_owned(),
        }
    }

    fn unreadable() -> ComposeAction {
        ComposeAction::Unreadable {
            id: IMAGE,
            reason: REASON.to_owned(),
        }
    }

    fn from_raw(raw: &Raw) -> Value {
        serde_json::from_str(raw.text()).unwrap()
    }

    /// A thread that is ready, on a page.
    fn ready() -> Replay {
        ready_from(Replay::start(""))
    }

    fn ready_from(mut start: Start) -> Replay {
        start.is_served = true;
        let mut replay = Replay::new(start);
        replay.give(Input::Awake);
        replay.says(MAIN, &answer(1, &json!({ "node": DESK })));
        let node = json!({ "id": DESK, "name": DESK, "online": true, "this": true });
        replay.says(MAIN, &answer(2, &json!([node])));
        replay.says(MAIN, &answer(3, &json!([])));
        replay.says(MAIN, &answer(4, &json!([listed(THREAD), listed(OTHER)])));
        let thread = THREAD.to_owned();
        let effects = replay.give(Input::Act(Action::Open { thread }));
        assert_eq!(Replay::opened(&effects), [WORKER]);
        replay.says(WORKER, &answer(1, &json!({ "node": DESK })));
        replay.says(WORKER, &answer(2, &Value::Null));
        let record = json!({ "t": "agent", "d": { "id": ROOT } });
        for (method, params) in [
            (JOURNAL_START, json!({})),
            (JOURNAL, json!({ "ord": 0, "record": record })),
        ] {
            replay.says(WORKER, &json!({ "method": method, "params": params }));
        }
        replay.says(
            WORKER,
            &answer(3, &json!({ "log_version": 1, "next_ord": 1 })),
        );
        replay.give(Input::Drawn);
        replay
    }

    fn asks(replay: &mut Replay, request: &Value) -> Vec<Effect> {
        let params = json!({ "type": "session", "request": request });
        replay.says(
            WORKER,
            &json!({ "id": "x", "method": UI_ACTION, "params": params }),
        )
    }

    fn methods(effects: &[Effect], stream: StreamId) -> Vec<String> {
        let written = Replay::written(effects, stream).into_iter();
        let methods = written.map(|it| it["method"].as_str().unwrap_or_default().to_owned());
        methods.collect()
    }

    fn closes(effects: &[Effect]) -> bool {
        effects.contains(&Effect::Close { stream: WORKER })
    }

    #[test_case(ROOT ; "on_screen")]
    #[test_case(CHILD ; "that_is_not_on_screen")]
    fn a_stop_at_an_ask_is_for_the_agent_that_asks(agent: &str) {
        let mut replay = ready();
        let params = json!({ "ask": { "agent_id": agent, "ask_id": "a" } });
        replay.says(
            WORKER,
            &json!({ "id": "x", "method": AUTH_REQUIRED, "params": params }),
        );
        replay.wait(MOMENT.as_millis() as u64);
        let stop = |ask: String| act(ThreadAction::StopAsker { ask });
        assert!(methods(&replay.give(stop(format!("{agent} b"))), WORKER).is_empty());
        let effects = replay.give(stop(format!("{agent} a")));
        let written = Replay::written(&effects, WORKER);
        let cancelled: Vec<_> = written
            .iter()
            .map(|it| (&it["method"], &it["params"]["_meta"]["agent"]))
            .collect();
        assert_eq!(cancelled, [(&json!(SESSION_CANCEL), &json!(agent))]);
    }

    /// The parts of each step in which an agent finishes its plan.
    fn with_a_plan(replay: &mut Replay) -> Vec<Vec<ThreadPart>> {
        let id = json!({ "provider": "mock", "id": "slow" });
        let config = json!({ "cwd": "/", "mode": { "id": "plan", "plan_path": "/plan.md" },
            "model": { "id": id, "vision": false } });
        let config = json!({ "agent": ROOT, "config": config });
        let plans = json!({ ROOT: { "written": true } });
        let change = json!({ "kind": "plugin", "key": "plan/state", "value": plans });
        let written = json!({ "t": "state", "d": { "agent": ROOT, "change": change } });
        let news = [
            (SESSION_CONFIG, config),
            (JOURNAL, json!({ "record": written })),
        ];
        let steps = news.into_iter().map(|(method, params)| {
            let effects = replay.says(WORKER, &json!({ "method": method, "params": params }));
            parts(&drawn(replay, effects))
        });
        steps.collect()
    }

    fn parts(effects: &[Effect]) -> Vec<ThreadPart> {
        let views = Replay::views(effects).into_iter();
        let parts = views.filter_map(|view| match view {
            View::Thread { part, .. } => Some(part),
            _ => None,
        });
        parts.collect()
    }

    fn dialog(parts: &[ThreadPart]) -> Option<&crate::view::Dialog> {
        parts.iter().rev().find_map(|part| match part {
            ThreadPart::Dialog(dialog) => dialog.as_ref(),
            _ => None,
        })
    }

    /// Else a key that comes before the next news chooses what to do with it.
    #[test]
    fn a_plan_comes_up_together_with_the_news_that_it_is_early() {
        let steps = with_a_plan(&mut ready());
        let with_plan = steps.iter().find(|parts| dialog(parts).is_some());
        let with_plan = with_plan.expect("no plan comes up");
        assert!(with_plan.contains(&ThreadPart::Answers(Answers::Early)));
    }

    #[test]
    fn the_call_of_the_agent_on_screen_goes_to_the_background() {
        let mut replay = ready();
        let effects = replay.give(act(ThreadAction::Background));
        let calls = Replay::written(&effects, WORKER);
        let call = calls.iter().find(|it| it["method"] == SESSION_BACKGROUND);
        assert_eq!(call.unwrap()["params"]["agent"], ROOT);
    }

    /// Nobody would ever answer it, and the plan would wait for that.
    #[test]
    fn a_plan_is_not_approved_without_a_link() {
        let mut replay = ready();
        let steps = with_a_plan(&mut replay);
        let shown = steps.iter().rev().find_map(|parts| dialog(parts)).unwrap();
        let implement = |it: &crate::view::DialogOption| it.label.starts_with("Implement");
        let option = shown.options.iter().position(implement).unwrap() as u32;
        replay.wait(MOMENT.as_millis() as u64);
        let lost = replay.give(Input::Closed {
            stream: WORKER,
            reason: Some(REASON.to_owned()),
        });
        let lost = drawn(&mut replay, lost);
        let id = dialog(&parts(&lost)).map_or(shown.id, |dialog| dialog.id);
        let choose = DialogAction::Choose { option };
        let effects = replay.give(act(ThreadAction::Dialog { id, act: choose }));
        let effects = drawn(&mut replay, effects);
        let is_told = |view: &View| matches!(view, View::Notice(notice) if notice.is_error);
        assert!(Replay::views(&effects).iter().any(is_told));
        assert!(!dialog(&parts(&effects)).is_some_and(|dialog| dialog.is_waiting));
    }

    #[test]
    fn the_worker_hears_how_large_the_screen_is() {
        let size = |width: u16| Input::Act(Action::Resize { width, height: 45 });
        let told = |effects: &[Effect]| -> Vec<Value> {
            let calls = Replay::written(effects, WORKER).into_iter();
            let calls = calls.filter(|call| call["method"] == SCREEN);
            calls.map(|call| call["params"]["width"].clone()).collect()
        };
        let mut replay = ready();
        assert_eq!(told(&replay.give(size(170))), [170]);
        assert_eq!(told(&replay.give(size(170))), Vec::<Value>::new());
        assert_eq!(told(&replay.give(size(90))), [90]);
        replay.assert_same_again();
    }

    #[test]
    fn a_worker_that_only_looks_alive_is_given_up() {
        let mut replay = ready();
        let effects = replay.give(Input::Awake);
        assert_eq!(methods(&effects, WORKER), [SESSION_SYNC]);
        replay.says(MAIN, &json!({ "id": 5, "result": [] }));
        replay.wait(4_000);
        assert!(closes(&replay.give(Input::Tick)));
        replay.assert_same_again();
    }

    #[test]
    fn asleep_it_lets_go_and_awake_it_goes_on() {
        let mut replay = ready();
        assert!(closes(&replay.give(Input::Asleep)));
        replay.wait(60_000);
        assert!(Replay::opened(&replay.give(Input::Tick)).is_empty());
        // One for the lists, and one for the thread that is still known.
        assert_eq!(Replay::opened(&replay.give(Input::Awake)).len(), 2);
    }

    fn is_back(effects: &[Effect]) -> bool {
        Replay::views(effects).iter().any(|view| match view {
            View::Thread {
                part: ThreadPart::Draft(draft),
                ..
            } => draft.field.text == TEXT,
            _ => false,
        })
    }

    /// Sends a message, and gives what the worker says once it has it.
    fn sends(replay: &mut Replay) -> Value {
        write(replay, TEXT);
        let sent = compose(replay, ComposeAction::Send);
        let request = &Replay::written(&sent, WORKER)[0]["id"];
        let params = json!({ "request": request, "outcome": { "admitted": {} } });
        json!({ "method": SESSION_ADMITTED, "params": params })
    }

    #[test]
    fn asleep_it_lets_go_once_the_worker_has_the_message() {
        let mut replay = ready();
        let admitted = sends(&mut replay);
        assert!(!closes(&replay.give(Input::Asleep)));
        let effects = replay.says(WORKER, &admitted);
        assert!(closes(&effects));
        assert!(!is_back(&drawn(&mut replay, effects)));
        replay.assert_same_again();
    }

    #[test]
    fn asleep_it_waits_only_so_long_for_a_message() {
        let mut replay = ready();
        sends(&mut replay);
        replay.give(Input::Asleep);
        replay.wait(29_999);
        assert!(!closes(&replay.give(Input::Tick)));
        replay.wait(1);
        let effects = replay.give(Input::Tick);
        assert!(closes(&effects));
        assert!(is_back(&drawn(&mut replay, effects)));
    }

    #[test]
    fn awake_before_the_message_is_out_it_stays() {
        let mut replay = ready();
        let admitted = sends(&mut replay);
        replay.give(Input::Asleep);
        replay.give(Input::Awake);
        assert!(!closes(&replay.says(WORKER, &admitted)));
    }

    /// What is in the slot of the drafts after it was written last.
    fn drafts(effects: &[Effect]) -> Option<String> {
        let saves = Replay::saves(effects).into_iter();
        let mut saves = saves.filter(|(_, slot, _)| slot == DRAFTS_SLOT);
        saves.next_back()?.2
    }

    #[test_case(true, "" ; "that_arrives")]
    #[test_case(false, TEXT ; "that_is_lost")]
    fn a_message_that_a_new_tab_took_for_lost_is_there_once(arrives: bool, expected: &str) {
        let later = |replay: &mut Replay| {
            replay.wait(1_000);
            drafts(&replay.give(Input::Tick)).unwrap()
        };
        let mut one = ready();
        let admitted = sends(&mut one);
        let mut start = Replay::start("");
        start.seed = [1; SEED_BYTES];
        start.stored.insert(DRAFTS_SLOT.to_owned(), later(&mut one));
        let taken = drafts(&Replay::new(start).give(Input::Awake));
        assert!(taken.is_some());
        let slot = DRAFTS_SLOT.to_owned();
        one.give(Input::Stored { slot, text: taken });
        if arrives {
            one.says(WORKER, &admitted);
        } else {
            one.give(Input::Closed {
                stream: WORKER,
                reason: None,
            });
        }
        let stored: Value = serde_json::from_str(&later(&mut one)).unwrap();
        assert_eq!(stored["drafts"][THREAD]["text"], expected);
        one.assert_same_again();
    }

    #[test]
    fn a_plugin_hears_of_all_threads() {
        let effects = asks(&mut ready(), &json!({ "type": "list" }));
        let reply = &Replay::written(&effects, WORKER)[0];
        assert_eq!(reply["id"], "x");
        let row = |id: &str| {
            json!({ "id": id, "title": TITLE, "status": "needs_input", "updated_at": 5,
                "cwd": "/home", "machine": DESK, "machine_name": "desk", "focused": id == THREAD,
                "open_elsewhere": false })
        };
        assert_eq!(reply["result"], json!([row(THREAD), row(OTHER)]));
    }

    #[test_case(None ; "that_starts")]
    #[test_case(Some(REASON) ; "that_does_not")]
    fn a_plugin_starts_a_thread(problem: Option<&str>) {
        const ERRAND: StreamId = StreamId(3);
        let mut replay = ready();
        let new = json!({ "type": "new", "prompt": TEXT, "focus": true });
        assert_eq!(Replay::opened(&asks(&mut replay, &new)), [ERRAND]);
        let effects = replay.says(ERRAND, &answer(1, &json!({ "node": DESK })));
        let asked = &Replay::written(&effects, ERRAND)[0]["params"]["thread"];
        assert_eq!(
            (&asked["prompt"], &asked["cwd"]),
            (&json!(TEXT), &json!("/home"))
        );
        let said = match problem {
            Some(message) => json!({ "id": 2, "error": { "code": 1, "message": message } }),
            None => answer(2, &json!({ "machine": DESK, "thread": OTHER })),
        };
        let mut effects = replay.says(ERRAND, &said);
        let reply = Replay::written(&effects, WORKER).remove(0);
        effects.extend(replay.give(Input::Drawn));
        let thread = OTHER.to_owned();
        let goes = Replay::views(&effects).contains(&View::Go(Place::Thread { thread }));
        assert_eq!(goes, problem.is_none());
        match problem {
            Some(message) => assert_eq!(reply["error"]["message"], message),
            None => assert_eq!(reply["result"], OTHER),
        }
    }

    /// All that is shown once the screen has drawn what was there before.
    fn drawn(replay: &mut Replay, mut effects: Vec<Effect>) -> Vec<Effect> {
        effects.extend(replay.give(Input::Drawn));
        effects
    }

    /// The state of a surface that came last.
    fn surface(effects: &[Effect], wanted: &str) -> Option<Value> {
        let views = Replay::views(effects).into_iter();
        let mut states = views.filter_map(|view| match view {
            View::Thread {
                part: ThreadPart::Surface(surface),
                ..
            } if surface.name == wanted => surface.state,
            _ => None,
        });
        let state = states.next_back()?;
        serde_json::from_str(state.text()).ok()
    }

    fn touch(replay: &mut Replay, name: &str, id: u64, event: &Value) -> Vec<Effect> {
        let event = from_str(&event.to_string()).unwrap();
        let name = name.to_owned();
        replay.give(act(ThreadAction::Surface { name, id, event }))
    }

    #[test]
    fn a_window_of_a_plugin_goes_both_ways() {
        let mut replay = ready();
        let window = json!({ "win": 3, "config": { "title": TITLE }, "focus": true, "sized_by": 1,
            "buffer": { "version": 0, "lines": [] } });
        let effects = replay.says(WORKER, &json!({ "method": WIN_OPEN, "params": window }));
        let effects = drawn(&mut replay, effects);
        assert_eq!(
            surface(&effects, "window").unwrap()["config"]["title"],
            TITLE
        );
        let event = json!({ "type": "close" });
        let sent = &Replay::written(&touch(&mut replay, "window", 3, &event), WORKER)[0];
        assert_eq!(sent["method"], WIN_EVENT);
        assert_eq!(sent["params"], json!({ "win": 3, "event": event }));
        replay.assert_same_again();
    }

    #[test]
    fn a_thread_that_was_left_waits_until_a_file_is_saved() {
        let mut replay = ready();
        let file = json!({ "type": "open_editor", "edit": "e", "file_name": "a", "content": "" });
        let asked = json!({ "id": "x", "method": UI_ACTION, "params": file });
        let effects = replay.says(WORKER, &asked);
        let shown = surface(&drawn(&mut replay, effects), "editor").unwrap();
        let revision = &shown["field"]["revision"];
        let write = json!({ "type": "write", "revision": revision, "text": TEXT, "caret": 0 });
        touch(&mut replay, "editor", 1, &write);
        let effects = touch(&mut replay, "editor", 1, &json!({ "type": "save" }));
        let saved = &Replay::written(&effects, WORKER)[0];
        assert_eq!(
            (&saved["method"], &saved["params"]["content"]),
            (&json!(EDITOR_SAVE), &json!(TEXT))
        );
        let thread = THREAD.to_owned();
        assert!(!closes(&replay.give(Input::Act(Action::Leave { thread }))));
        let id = saved["id"].as_u64().unwrap();
        assert!(closes(&replay.says(WORKER, &answer(id, &Value::Null))));
    }

    #[test]
    fn plugins_see_the_setup_and_the_user_changes_it() {
        let mut replay = ready();
        let model = json!({ "id": { "provider": "mock", "id": "slow" }, "context_window": 1, "vision": true });
        let config = json!({ "generation": 0, "model": model, "settings": { "thinking": "off", "fast": false },
            "workflow": false, "mode": { "id": "build" }, "cwd": "/home" });
        let params = json!({ "agent": ROOT, "config": config });
        let effects = replay.says(
            WORKER,
            &json!({ "method": SESSION_CONFIG, "params": params }),
        );
        assert_eq!(methods(&effects, WORKER), [VIEWS, AUTOCMD]);
        let front = &Replay::written(&effects, WORKER)[1]["params"];
        let focused = json!({ "event": "SessionFocusChanged", "data": { "session_id": THREAD } });
        assert_eq!(front, &focused);
        let params = json!({ "agent": ROOT, "status": "running", "presentation": 1 });
        let running = json!({ "method": SESSION_INPUT, "params": params });
        let effects = replay.says(WORKER, &running);
        let views = &Replay::written(&effects, WORKER)[0]["params"];
        assert_eq!(views["agents"][0]["status"], "streaming");
        assert!(methods(&replay.says(WORKER, &running), WORKER).is_empty());
        let change = json!({ "type": "toggle_fast" });
        let raw = from_str(&change.to_string()).unwrap();
        let effects = replay.give(act(ThreadAction::Configure(raw)));
        let sent = &Replay::written(&effects, WORKER)[0];
        assert_eq!(
            (&sent["method"], &sent["params"]["change"]),
            (&json!(SESSION_CONFIGURE), &change)
        );
    }

    #[test_case("messages" ; "its_messages")]
    #[test_case("read" ; "all_of_it")]
    fn a_plugin_reads_another_thread(wanted: &str) {
        const PAGES: [StreamId; 2] = [StreamId(3), StreamId(4)];
        let mut replay = ready();
        let message =
            |id: &str| json!({ "role": "user", "content": [{ "type": "text", "text": id }] });
        let record =
            |id: &str| json!({ "t": "msg", "id": id, "agent": ROOT, "d": message(id) }).to_string();
        let asked = json!({ "type": wanted, "id": OTHER, "last": 1 });
        let mut effects = asks(&mut replay, &asked);
        for (number, page) in PAGES.into_iter().enumerate() {
            assert_eq!(Replay::opened(&effects), [page]);
            let asked = replay.says(page, &answer(1, &json!({ "node": DESK })));
            let params = &Replay::written(&asked, page)[0]["params"];
            assert_eq!(params["thread"], OTHER);
            assert_eq!(
                params["after_ord"],
                if number == 0 { Value::Null } else { json!(0) }
            );
            let records = json!([[number, record(&number.to_string())]]);
            let said = json!({ "records": records, "more": number == 0 });
            effects = replay.says(page, &answer(2, &said));
        }
        let result = &Replay::written(&effects, WORKER)[0]["result"];
        if wanted == "read" {
            assert_eq!(
                (&result["title"], &result["updated_at"]),
                (&json!(TITLE), &json!(5))
            );
            assert_eq!(result["usage"]["total"]["input"], 0);
        } else {
            assert_eq!(*result, json!([message("1")]));
        }
    }

    #[test_case(1, true ; "with_pictures")]
    #[test_case(0, false ; "without")]
    fn a_link_that_breaks_while_a_message_comes_back(images: u32, is_told: bool) {
        let mut replay = ready();
        let id = json!({ "submission": 1 });
        let queue = json!([{ "id": id, "type": "message", "text": TEXT, "images": images }]);
        let params =
            json!({ "agent": ROOT, "status": "running", "presentation": 1, "queue": queue });
        replay.says(
            WORKER,
            &json!({ "method": SESSION_INPUT, "params": params }),
        );
        replay.give(Input::Drawn);
        replay.give(act(ThreadAction::EditQueued { id: id.to_string() }));
        let reason = None;
        let effects = replay.give(Input::Closed {
            stream: WORKER,
            reason,
        });
        let effects = drawn(&mut replay, effects);
        let views = Replay::views(&effects);
        let is_it = |view: &View| matches!(view, View::Notice(it) if it.text == LACKS_PICTURES);
        assert_eq!(views.iter().any(is_it), is_told);
    }

    #[test_case(&json!({ "type": "delete", "id": "gone" }) ; "about_a_thread_that_is_gone")]
    #[test_case(&json!({ "type": "from_the_future" }) ; "that_is_unknown")]
    fn a_request_is_refused(request: &Value) {
        let effects = asks(&mut ready(), request);
        assert!(Replay::written(&effects, WORKER)[0]["error"].is_object());
    }

    #[test]
    fn a_picture_is_answered_for_also_without_its_thread() {
        let mut replay = ready();
        let thread = THREAD.to_owned();
        replay.give(Input::Act(Action::Leave { thread }));
        let effects = replay.give(act(ThreadAction::Picture {
            question: QUESTION,
            item: 0,
            picture: 0,
        }));
        let answer = Err(NO_PICTURE.to_owned());
        assert_eq!(
            effects,
            [Effect::Answer {
                question: QUESTION,
                answer
            }]
        );
    }

    #[test]
    fn a_picture_that_came_back_can_be_shown() {
        let mut replay = ready();
        attach(&mut replay);
        compose(&mut replay, read());
        let sent = compose(&mut replay, ComposeAction::Send);
        let prompt = &Replay::written(&sent, WORKER)[0];
        assert_eq!(prompt["method"], SESSION_PROMPT);
        replay.give(Input::Drawn);
        let error = json!({ "code": 1, "message": REASON });
        let refused = json!({ "id": prompt["id"], "error": error });
        let effects = replay.says(WORKER, &refused);
        let effects = drawn(&mut replay, effects);
        let views = Replay::views(&effects);
        let id = views.iter().find_map(|view| match view {
            View::Thread {
                part: ThreadPart::Draft(draft),
                ..
            } => draft.pictures.first().map(|picture| picture.id),
            _ => None,
        });
        let (question, id) = (QUESTION, id.unwrap());
        assert_ne!(id, IMAGE);
        let effects = replay.give(act(ThreadAction::Attachment { question, id }));
        let picture = json!({ "type": PNG, "data": DATA }).to_string();
        let shown = effects.iter().find_map(|effect| match effect {
            Effect::Answer { answer, .. } => answer.as_ref().ok(),
            _ => None,
        });
        let shown: Value = from_raw(shown.unwrap());
        assert_eq!(shown.to_string(), picture);
        // It is not there any more, and is answered for.
        compose(&mut replay, ComposeAction::Detach { id });
        let effects = replay.give(act(ThreadAction::Attachment { question, id }));
        let answer = Err(NO_PICTURE.to_owned());
        assert!(effects.contains(&Effect::Answer { question, answer }));
    }

    #[test_case(read(), &[SESSION_PROMPT, STATE_SET, STATE_GET] ; "goes_out_once_it_is_read")]
    #[test_case(unreadable(), &[] ; "stays_if_it_cannot_be_read")]
    fn a_message_that_waits_for_a_picture_outlives_its_screen(
        picture: ComposeAction,
        expected: &[&str],
    ) {
        let mut replay = ready();
        attach(&mut replay);
        write(&mut replay, TEXT);
        compose(&mut replay, ComposeAction::Send);
        let thread = THREAD.to_owned();
        assert!(!closes(&replay.give(Input::Act(Action::Leave { thread }))));
        let effects = compose(&mut replay, picture);
        assert_eq!(methods(&effects, WORKER), expected);
        assert_eq!(closes(&effects), expected.is_empty());
    }

    /// Also after the user left the thread.
    #[test]
    fn plugins_replace_the_references_of_a_message_before_it_goes_out() {
        const EXPANDED: &str = "what the skill says";
        let mut replay = ready();
        write(&mut replay, REFERENCE);
        let sent = compose(&mut replay, ComposeAction::Send);
        let expand = &Replay::written(&sent, WORKER)[0];
        assert_eq!(
            (&expand["method"], &expand["params"]["text"]),
            (&json!(REFERENCES_EXPAND), &json!(REFERENCE))
        );
        let thread = THREAD.to_owned();
        assert!(!closes(&replay.give(Input::Act(Action::Leave { thread }))));
        let id = expand["id"].as_u64().unwrap();
        let effects = replay.says(WORKER, &answer(id, &json!({ "text": EXPANDED })));
        assert!(!closes(&effects));
        let prompt = &Replay::written(&effects, WORKER)[0];
        assert_eq!(
            (&prompt["method"], &prompt["params"]["prompt"][0]["text"]),
            (&json!(SESSION_PROMPT), &json!(EXPANDED))
        );
    }

    #[test_case("!ls", Some(("ls", true)) ; "for_the_agent")]
    #[test_case("!! cargo build", Some(("cargo build", false)) ; "for_the_user")]
    #[test_case("!! ", None ; "nothing")]
    #[test_case("hello! world", None ; "a_message")]
    fn what_begins_with_a_mark_runs_in_a_shell(text: &str, expected: Option<(&str, bool)>) {
        assert_eq!(shell(text), expected);
    }

    fn tool(effects: &[Effect]) -> Option<(ToolState, Vec<String>)> {
        let views = Replay::views(effects).into_iter();
        let items = views.filter_map(|view| match view {
            View::Thread {
                part: ThreadPart::Items { items, .. },
                ..
            } => Some(items.clone()),
            _ => None,
        });
        let mut tools = items.flatten().filter_map(|item| match item {
            Item::Tool { state, lines, .. } => Some((state, lines)),
            _ => None,
        });
        tools.next()
    }

    #[test]
    fn a_command_of_the_user_stays_where_it_is() {
        let mut replay = ready();
        let message = |id: &str, role: &str| {
            let content = json!([{ "type": "text", "text": id }]);
            let message = json!({ "role": role, "content": content });
            json!({ "t": "msg", "id": id, "agent": ROOT, "d": message })
        };
        let records = [message("one", "user"), message("two", "assistant")];
        let say = |replay: &mut Replay, method: &str, params: Value| {
            let effects = replay.says(WORKER, &json!({ "method": method, "params": params }));
            let effects = drawn(replay, effects);
            let views = Replay::views(&effects).into_iter();
            let parts = views.filter_map(|view| match view {
                View::Thread {
                    part: ThreadPart::Items { total, at, items },
                    ..
                } => Some((total, at, items.len())),
                _ => None,
            });
            parts.collect::<Vec<_>>()
        };
        for (ord, record) in (1..).zip(records) {
            say(
                &mut replay,
                JOURNAL,
                json!({ "ord": ord, "record": record }),
            );
        }
        write(&mut replay, "!make");
        let effects = compose(&mut replay, ComposeAction::Send);
        let run = Replay::written(&effects, WORKER).remove(0);
        drawn(&mut replay, effects);
        let id = &run["params"]["id"];
        let news = |news: Value| json!({ "session_id": THREAD, "id": id, "news": news });
        let output = news(json!({ "type": "output", "content": "one" }));
        assert_eq!(say(&mut replay, SHELL_NEWS, output), [(4, 3, 1)]);
        let done = news(json!({ "type": "done", "output": "one", "is_error": false }));
        assert_eq!(say(&mut replay, SHELL_NEWS, done), [(4, 3, 1)]);
    }

    #[test_case(false ; "until_it_ends")]
    #[test_case(true ; "until_it_is_stopped")]
    fn a_command_of_the_user_runs_beside_the_agent(is_stopped: bool) {
        let mut replay = ready();
        write(&mut replay, "! make");
        let effects = compose(&mut replay, ComposeAction::Send);
        let run = Replay::written(&effects, WORKER).remove(0);
        assert_eq!(run["method"], SHELL_RUN);
        assert_eq!(
            (&run["params"]["command"], &run["params"]["visible"]),
            (&json!("make"), &json!(true))
        );
        let effects = drawn(&mut replay, effects);
        assert_eq!(tool(&effects), Some((ToolState::Running, Vec::new())));
        let mut says = |news: Value| {
            let params = json!({ "session_id": THREAD, "id": run["params"]["id"], "news": news });
            let effects = replay.says(WORKER, &json!({ "method": SHELL_NEWS, "params": params }));
            tool(&drawn(&mut replay, effects))
        };
        let printed = says(json!({ "type": "output", "content": "one" }));
        assert_eq!(printed, Some((ToolState::Running, vec!["one".to_owned()])));
        if is_stopped {
            let effects = replay.give(act(ThreadAction::Stop));
            assert_eq!(methods(&effects, WORKER)[0], SHELL_CANCEL);
            let shown = tool(&drawn(&mut replay, effects)).unwrap();
            assert_eq!(shown.0, ToolState::Failed);
        } else {
            let ended = says(json!({ "type": "done", "output": "two", "is_error": false }));
            assert_eq!(ended, Some((ToolState::Done, vec!["two".to_owned()])));
        }
    }

    #[test]
    fn whoever_goes_back_has_the_prompt_in_the_field_again() {
        let mut replay = ready();
        let effects = replay.give(act(ThreadAction::Rewind));
        let mut last = effects;
        let offer = json!({ "rewind": 1, "targets": [{ "type": "prompt", "text": TEXT }] });
        for answered in [Value::Null, offer] {
            let asked = Replay::written(&last, WORKER).remove(0);
            last = replay.says(WORKER, &answer(asked["id"].as_u64().unwrap(), &answered));
        }
        let effects = drawn(&mut replay, last);
        let id = Replay::views(&effects).iter().find_map(|view| match view {
            View::Thread {
                part: ThreadPart::Dialog(Some(dialog)),
                ..
            } => Some(dialog.id),
            _ => None,
        });
        let choose = ThreadAction::Dialog {
            id: id.unwrap(),
            act: DialogAction::Choose { option: 0 },
        };
        let effects = replay.give(act(choose));
        let commit = Replay::written(&effects, WORKER).remove(0);
        assert_eq!(commit["method"], REWIND_COMMIT);
        let forked = json!({ "type": "forked", "draft": TEXT });
        let effects = replay.says(WORKER, &answer(commit["id"].as_u64().unwrap(), &forked));
        let effects = drawn(&mut replay, effects);
        let is_back = |view: &View| {
            matches!(view, View::Thread { part: ThreadPart::Draft(draft), .. }
                if draft.field.text == TEXT)
        };
        assert!(Replay::views(&effects).iter().any(is_back));
    }

    #[test]
    fn a_message_with_a_reference_that_is_refused_comes_back() {
        let mut replay = ready();
        write(&mut replay, REFERENCE);
        let sent = compose(&mut replay, ComposeAction::Send);
        replay.give(Input::Drawn);
        let expand = &Replay::written(&sent, WORKER)[0];
        let error = json!({ "code": 1, "message": REASON });
        let effects = replay.says(WORKER, &json!({ "id": expand["id"], "error": error }));
        assert!(methods(&effects, WORKER).is_empty());
        let effects = drawn(&mut replay, effects);
        let has_it = |view: &View| {
            matches!(view, View::Thread { part: ThreadPart::Draft(draft), .. }
                if draft.field.text == REFERENCE)
        };
        assert!(Replay::views(&effects).iter().any(has_it));
    }

    #[test_case("use @skill:review now", true ; "of_a_plugin")]
    #[test_case("use @skill:\"release review\"", true ; "in_quotes")]
    #[test_case("read @src/main.rs : is it right", false ; "a_file")]
    #[test_case("a@b", false ; "without_a_colon")]
    fn only_references_are_replaced(text: &str, expected: bool) {
        assert_eq!(has_references(text), expected);
    }

    #[test]
    fn a_thread_is_only_missing_in_a_list_that_is_there() {
        let mut replay = ready();
        let thread = "a new one".to_owned();
        replay.give(Input::Act(Action::Open { thread }));
        replay.give(Input::Closed {
            stream: MAIN,
            reason: None,
        });
        replay.wait(2_000);
        let mut effects = replay.give(Input::Tick);
        effects.extend(replay.give(Input::Drawn));
        let is_missing = |view: &View| {
            let lost = ThreadLink::Lost {
                since: replay.now(),
                reason: NOT_THERE.to_owned(),
            };
            matches!(view, View::Thread { part: ThreadPart::Link(link), .. } if *link == lost)
        };
        assert!(!Replay::views(&effects).iter().any(is_missing));
    }

    #[test]
    fn what_was_forgotten_is_not_followed() {
        let mut replay = ready();
        write(&mut replay, TEXT);
        assert!(closes(&replay.give(Input::Act(Action::Forget))));
        assert!(compose(&mut replay, ComposeAction::Send).is_empty());
    }
}
