//! Threads that are open. A thread is a session whose worker is behind the daemon: this file finds the
//! way there and brings the lines, and [`Session`] does the rest.
//!
//! ```text
//! Unreachable --> Opening --> Open -- closed, lost, let go by the session --> Resting
//!      |                       ^                                                 |
//!      |                       +------------- its pause is over -----------------+
//!      +-- the folder is gone --> Reading --> Read
//!      +-- the list does not have it --> Unlisted, and after 2 s it is not there
//! ```
//!
//! `Leave` ends it once no message waits for its confirmation. The draft stays in the core.

mod errands;

use std::{collections::BTreeMap, time::Duration};

use makima_client::{
    self as client, Around, BETWEEN, Call, Cells, ComposeAction, Composer, Effect, Failure, Go,
    Lines, MAY_HAVE_ARRIVED, NOT_CONNECTED, NOT_HERE, Raw, Reply, Session, SessionAction,
    SessionsAsk, Time, Unsettled,
};
use makima_protocol::hello::PROTOCOL_VERSION;
use ukai_protocol::REFUSED_CODE;

use self::errands::{Errand, Reading, Step as ErrandStep};
use crate::{
    connection::{Connection, Heard, Pushes},
    effect::Failed,
    input::{Screen, Start},
    known::Known,
    part::{Part, Turn, read},
    questions::{Asker, BROKEN},
    stored::{Drafts, Sent},
    time::Pauses,
    values::{AskId, StreamId},
    view::{Notice, Place, View},
    wire::{OPEN_THREAD, OpenOf, Page, READ_THREAD, ReadOf, START, Started},
};

/// How long a thread that was just started may be missing in the list.
const LISTED_LIMIT: Duration = Duration::from_secs(2);
const NOT_THERE: &str = "This thread is not there.";
const NO_PICTURE: &str = "this picture is not there";
const PICTURES_GONE: &str = "Its pictures are gone.";

enum Step {
    /// There is no way to its machine yet, or it is not known.
    Unreachable,
    /// It is not in the list. After the time, or without one, it is not there.
    Unlisted {
        until: Option<Time>,
    },
    /// There is a [`Link`].
    Linked,
    /// The daemon reads the journal out, page by page.
    Reading {
        ask: AskId,
    },
    Read,
    /// Without a time, only the user or another way changes something.
    Resting {
        until: Option<Time>,
    },
}

struct Link {
    stream: StreamId,
    lines: Lines,
    /// Until the daemon let go of the stream, and has the worker at its other end.
    daemon: Option<Connection<()>>,
}

struct Thread {
    session: Session,
    step: Step,
    link: Option<Link>,
    pauses: Pauses,
    /// Requests of the worker that wait for the daemon.
    errands: BTreeMap<AskId, (Raw, Errand)>,
    /// The same, for what a thread has.
    readings: BTreeMap<AskId, (Raw, Box<Reading>)>,
    /// To be on screen next.
    wanted: Option<Place>,
}

fn around<'a>(known: &'a Known, thread: &str) -> Around<'a> {
    let Some(info) = known.thread(thread) else {
        return Around::default();
    };
    let machine = known.machine_name(&info.machine);
    Around {
        title: &info.title,
        cwd: &info.cwd,
        machine: machine.unwrap_or(&info.machine),
    }
}

fn tell(turn: &mut Turn<'_>, thread: &str, out: &mut client::Out) {
    for notice in out.take_notices() {
        turn.out.tell(Notice {
            text: notice.text,
            is_error: notice.is_error,
            thread: notice.is_from_behind.then(|| thread.to_owned()),
            is_kept: notice.is_kept,
        });
    }
}

type Does<'a> = &'a mut dyn FnMut(&mut Session, &mut client::Turn<'_>, &mut Composer);

impl Thread {
    fn new(id: String, screen: &Screen) -> Self {
        Self {
            session: Session::new(id, &screen.of_session()),
            step: Step::Unreachable,
            link: None,
            pauses: Pauses::default(),
            errands: BTreeMap::new(),
            readings: BTreeMap::new(),
            wanted: None,
        }
    }

    fn id(&self) -> &str {
        self.session.id()
    }

    /// Has the session do something, and does what it wants.
    fn with(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, does: Does<'_>) {
        let mut out = client::Out::default();
        let mut its_turn = client::Turn {
            now: turn.now,
            around: around(turn.known, self.session.id()),
            out: &mut out,
        };
        does(&mut self.session, &mut its_turn, composer);
        for (agent, text) in composer.take_drafts() {
            let draft = Drafts::of_agent(self.session.id(), agent);
            turn.known.drafts.set(&draft, text);
        }
        for effect in out.take() {
            match effect {
                Effect::Write(line) => {
                    if let Some(link) = &self.link {
                        turn.out.write(link.stream, &line);
                    }
                }
                Effect::HangUp => {
                    if let Some(link) = self.link.take() {
                        turn.out.close(link.stream);
                        self.rests_a_while(turn.now);
                    }
                }
                Effect::Answer { question, answer } => {
                    turn.out.answer(question, answer.map_err(Failed::undone));
                }
                Effect::Sessions { request, asked } => self.run(turn, composer, request, asked),
                Effect::Log(text) => turn.out.log(text),
            }
        }
        tell(turn, self.session.id(), &mut out);
        if let Some(go) = out.take_go() {
            self.wanted = Some(match go {
                Go::New { typed } => {
                    if !typed.is_empty() {
                        turn.known.drafts.add_to_new_thread(&typed);
                    }
                    Place::NewThread
                }
                Go::Session(thread) => Place::Thread { thread },
            });
        }
        if self.session.is_ready() {
            self.pauses.worked();
        }
    }

    // The link

    /// Follows what is known of the thread, for as long as nothing is on its way.
    fn look_around(&mut self, turn: &mut Turn<'_>) {
        match self.step {
            Step::Unreachable | Step::Unlisted { .. } => self.reach(turn),
            Step::Read if turn.known.has_threads => {
                let info = turn.known.thread(self.id());
                if info.is_none_or(|info| !info.is_read_only) {
                    self.session.is_back();
                    self.reach(turn);
                }
            }
            _ => {}
        }
    }

    fn reach(&mut self, turn: &mut Turn<'_>) {
        let Some(info) = turn.known.thread(self.id()) else {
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
            Err(reason) => return self.session.away(turn.now, reason.clone()),
        };
        if !is_online {
            let mut nodes = turn.known.nodes.iter();
            let problem = nodes.find(|node| node.id == machine);
            let reason = problem.and_then(|node| node.problem.clone());
            let name = turn.known.machine_name(&machine).unwrap_or(&machine);
            let reason = reason.unwrap_or_else(|| format!("{name} is offline"));
            self.session.away(turn.now, reason);
        } else if is_read_only {
            let ask = self.read_on(turn, &machine, None);
            self.session.reads();
            self.step = Step::Reading { ask };
        } else {
            let daemon = Connection::open(turn, via, Pushes::Ignored);
            self.link = Some(Link {
                stream: daemon.stream,
                lines: Lines::default(),
                daemon: Some(daemon),
            });
            self.step = Step::Linked;
        }
    }

    fn rests_a_while(&mut self, now: Time) {
        self.forget_errands();
        let until = Some(now.after(self.pauses.next()));
        self.step = Step::Resting { until };
    }

    /// Nobody waits for them any more.
    fn forget_errands(&mut self) {
        self.errands.clear();
        self.readings.clear();
    }

    fn lost(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, reason: &str) {
        if let Some(link) = self.link.take() {
            turn.out.close(link.stream);
        }
        self.rests_a_while(turn.now);
        self.with(turn, composer, &mut |session, turn, composer| {
            session.lost(turn, composer, reason.to_owned());
        });
    }

    /// Lets go of the link until there is a way again. What a daemon read out stays on screen.
    fn rests(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        self.link = None;
        self.forget_errands();
        if !matches!(self.step, Step::Read) {
            self.step = Step::Unreachable;
        }
        self.with(turn, composer, &mut |session, turn, composer| {
            session.let_go(turn, composer);
        });
    }

    fn received(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, bytes: &[u8]) {
        self.session.shows_life();
        let lines = self.link.as_mut().map(|link| link.lines.push(bytes));
        for line in lines.unwrap_or_default() {
            match &mut self.link {
                Some(Link {
                    daemon: Some(daemon),
                    ..
                }) => {
                    if let Some(heard) = daemon.hear(turn, &line) {
                        self.hear_daemon(turn, composer, heard);
                    }
                }
                Some(_) => self.with(turn, composer, &mut |session, turn, composer| {
                    session.hear(turn, composer, &line);
                }),
                None => return,
            }
        }
    }

    fn hear_daemon(&mut self, turn: &mut Turn<'_>, composer: &mut Composer, heard: Heard<()>) {
        let Some(link) = &mut self.link else {
            return;
        };
        let Some(daemon) = &mut link.daemon else {
            return;
        };
        match heard {
            Heard::Welcome(_) => {
                let id = self.session.id();
                let machine = turn.known.thread(id).map(|it| it.machine.clone());
                let of = OpenOf {
                    machine: &machine.unwrap_or_default(),
                    thread: id,
                    worker_protocol: PROTOCOL_VERSION,
                };
                daemon.ask(turn, &Call::new(OPEN_THREAD, &of), ());
            }
            Heard::TurnedAway(failure) => {
                self.lost(turn, composer, &failure.message);
                // The daemon part tells the user what to do about it.
                if failure.code == REFUSED_CODE {
                    self.step = Step::Resting { until: None };
                }
            }
            Heard::Answer { answer: Ok(_), .. } => {
                let last_id = daemon.last_id();
                link.daemon = None;
                self.with(turn, composer, &mut |session, turn, _| {
                    session.connected(turn, last_id);
                });
            }
            Heard::Answer {
                answer: Err(failure),
                ..
            } => self.lost(turn, composer, &failure.message),
            Heard::Question(question) => daemon.refuse_unknown(turn, &question.id),
            Heard::Notice { .. } => {}
        }
    }

    // Without a worker

    fn read_on(&self, turn: &mut Turn<'_>, machine: &str, after_ord: Option<u64>) -> AskId {
        let of = ReadOf {
            machine,
            thread: self.id(),
            after_ord,
        };
        let asker = Asker::Thread(self.id().to_owned());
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
        let asker = Asker::Thread(self.id().to_owned());
        let ask = turn.out.ask(asker, Call::new(READ_THREAD, &of));
        self.readings.insert(ask, (question, reading));
    }

    fn read_page(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        answer: &Result<Raw, Failure>,
    ) {
        let page: Page = match answer {
            Ok(answer) => match read(turn.out, READ_THREAD, answer) {
                Some(page) => page,
                None => return self.lost(turn, composer, NOT_HERE),
            },
            Err(failure) => return self.lost(turn, composer, &failure.message),
        };
        let last = page.records.last().map(|(ord, _)| *ord);
        self.with(turn, composer, &mut |session, turn, _| {
            let records = page.records.iter().map(|(_, record)| record.as_str());
            session.read_page(turn.out, records);
        });
        let info = turn.known.thread(self.id());
        if let Some(info) = info.filter(|_| page.has_more && last.is_some()) {
            let machine = info.machine.clone();
            let ask = self.read_on(turn, &machine, last);
            self.step = Step::Reading { ask };
            return;
        }
        self.session.read_out();
        self.step = Step::Read;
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
        if matches!(self.step, Step::Reading { ask: it } if it == ask) {
            self.read_page(turn, composer, answer);
        } else if let Some((question, errand)) = self.errands.remove(&ask) {
            let said = match (errand, answer) {
                (Errand::Start { .. }, Ok(answer)) => Ok(read::<Started>(turn.out, START, answer)),
                (Errand::Change, Ok(_)) => Ok(None),
                (_, Err(failure)) => Err(failure),
            };
            let (reply, place) = errands::end(errand, said);
            self.reply(turn, composer, &question, &reply);
            self.wanted = place.or(self.wanted.take());
        } else if let Some((question, mut reading)) = self.readings.remove(&ask) {
            let page = match answer {
                Ok(answer) => read::<Page>(turn.out, READ_THREAD, answer),
                Err(failure) => {
                    let refusal = errands::refusal(&failure.message);
                    return self.reply(turn, composer, &question, &refusal);
                }
            };
            let Some(page) = page else {
                return self.reply(turn, composer, &question, &errands::refusal(NOT_HERE));
            };
            match reading.read(turn.out, &page) {
                Some(last) => self.read_for(turn, question, reading, Some(last)),
                None => {
                    let reply = reading.end(turn.known);
                    self.reply(turn, composer, &question, &reply);
                }
            }
        }
    }

    /// Does what a plugin asks about threads.
    fn run(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        question: Raw,
        asked: SessionsAsk,
    ) {
        let step = match turn.known.thread(self.id()) {
            Some(here) => errands::begin(turn.known, here, asked),
            None => ErrandStep::Reply(errands::refusal(NOT_HERE)),
        };
        match step {
            ErrandStep::Reply(reply) => self.reply(turn, composer, &question, &reply),
            ErrandStep::Go(place, reply) => {
                self.wanted = Some(place);
                self.reply(turn, composer, &question, &reply);
            }
            ErrandStep::Ask(call, errand) => {
                let ask = turn.out.ask(Asker::Thread(self.id().to_owned()), call);
                self.errands.insert(ask, (question, errand));
            }
            ErrandStep::Read(reading) => self.read_for(turn, question, reading, None),
        }
    }

    fn reply(
        &mut self,
        turn: &mut Turn<'_>,
        composer: &mut Composer,
        question: &Raw,
        reply: &Reply,
    ) {
        self.with(turn, composer, &mut |session, turn, _| {
            session.reply(turn, question, reply);
        });
    }

    // Time

    fn deadline(&self) -> Option<Time> {
        let of_step = match self.step {
            Step::Unlisted { until } | Step::Resting { until } => until,
            _ => None,
        };
        of_step.into_iter().chain(self.session.deadline()).min()
    }

    fn late(&mut self, turn: &mut Turn<'_>, composer: &mut Composer) {
        let now = turn.now;
        let is_over = |at: Time| at <= now;
        match self.step {
            Step::Unlisted { until } if until.is_some_and(is_over) => {
                self.step = Step::Unlisted { until: None };
                self.session.away(now, NOT_THERE.to_owned());
            }
            Step::Resting { until } if until.is_some_and(is_over) => self.step = Step::Unreachable,
            _ => {}
        }
        let mut silence = String::new();
        if self.session.is_silent(now) {
            let info = turn.known.thread(self.id());
            silence = turn
                .known
                .silence_of(info.map(|info| info.machine.as_str()));
        }
        self.with(turn, composer, &mut |session, turn, composer| {
            session.late(turn, composer, &silence);
        });
    }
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
    /// What no worker confirmed yet, by [draft](Drafts::of_agent), as the drafts have it.
    sent: BTreeMap<String, Sent>,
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
        let composer = composer.or_insert_with(|| Composer::new(turn.known.drafts.of(&id)));
        composer.opens();
        if let Some(lacks_pictures) = turn.known.drafts.has_returned(&id) {
            let notice = match lacks_pictures {
                true => format!("{MAY_HAVE_ARRIVED} {PICTURES_GONE}"),
                false => MAY_HAVE_ARRIVED.to_owned(),
            };
            turn.out.notice(notice, true);
        }
        turn.known.open_threads.insert(id.clone());
        // One with a command that runs goes on over its link, as only that can stop the command.
        let mut leaving = self.leaving.iter();
        let kept = leaving
            .position(|it| it.id() == id && it.session.is_ready() && it.session.has_shells());
        let thread = match kept {
            Some(kept) => {
                let mut thread = self.leaving.remove(kept);
                thread.wanted = None;
                thread.session.opens();
                thread
            }
            None => Thread::new(id.clone(), &self.screen),
        };
        self.open.insert(id.clone(), thread);
        if let Some(cells) = self.cells {
            self.of_id(turn, &id, &mut |session, turn, _| {
                session.resize(turn, cells)
            });
        }
    }

    /// Tool output is drawn in another way, also what is on screen already.
    pub(crate) fn appear(&mut self, turn: &mut Turn<'_>, appearance: Raw) {
        self.each(turn, &mut |turn, thread, composer| {
            thread.with(turn, composer, &mut |session, turn, _| {
                session.appear(turn, &appearance);
            });
        });
        self.screen.appearance = appearance;
    }

    pub(crate) fn resize(&mut self, turn: &mut Turn<'_>, cells: Cells) {
        if self.cells.replace(cells) == Some(cells) {
            return;
        }
        self.each(turn, &mut |turn, thread, composer| {
            thread.with(turn, composer, &mut |session, turn, _| {
                session.resize(turn, cells);
            });
        });
    }

    pub(crate) fn leave(&mut self, turn: &mut Turn<'_>, id: &str) {
        turn.known.open_threads.remove(id);
        if let Some(mut thread) = self.open.remove(id) {
            thread.session.leaves(turn.now);
            self.leaving.push(thread);
            self.sweep(turn);
        }
    }

    pub(crate) fn act(&mut self, turn: &mut Turn<'_>, id: &str, act: SessionAction) {
        let mut act = Some(act);
        self.of_id(turn, id, &mut |session, turn, composer| {
            if let Some(act) = act.take() {
                session.act(turn, composer, act);
            }
        });
        let Some(act) = act else {
            self.deliver(turn, id);
            return self.sweep(turn);
        };
        match (self.composers.get_mut(id), act) {
            (
                _,
                SessionAction::Picture { question, .. }
                | SessionAction::Attachment { question, .. },
            ) => turn.out.answer(question, Err(Failed::undone(NO_PICTURE))),
            (_, SessionAction::SaveLate { question, .. }) => {
                turn.out
                    .answer(question, Err(Failed::undone(NOT_CONNECTED)));
            }
            (Some(composer), SessionAction::Compose(act)) => {
                let mut out = client::Out::default();
                match act {
                    ComposeAction::Attached { id, data } => composer.attached(&mut out, id, data),
                    ComposeAction::Unreadable { id, reason } => {
                        composer.unreadable(&mut out, id, &reason);
                    }
                    _ => {}
                }
                tell(turn, id, &mut out);
            }
            _ => {}
        }
    }

    /// Has the session of a thread do something, also of one that was left, as a picture may be read
    /// then.
    fn of_id(&mut self, turn: &mut Turn<'_>, id: &str, does: Does<'_>) {
        let mut threads = self.open.get_mut(id).into_iter().chain(&mut self.leaving);
        let thread = threads.find(|thread| thread.id() == id);
        if let (Some(thread), Some(composer)) = (thread, self.composers.get_mut(id)) {
            thread.with(turn, composer, does);
        }
    }

    /// Another core of this device wrote some of them.
    pub(crate) fn drafts_changed(&mut self, known: &mut Known) {
        for (draft, sent) in &self.sent {
            known.drafts.claim(draft, sent);
        }
        for (thread, composer) in &mut self.composers {
            composer.follow(known.drafts.of(thread));
        }
    }

    /// What was sent and may not arrive outlives this client too.
    pub(crate) fn keep_sent(&mut self, known: &mut Known) {
        let mut sent: BTreeMap<String, Sent> = BTreeMap::new();
        for thread in self.leaving.iter().chain(self.open.values()) {
            let unsettled = thread.session.unsettled();
            for unsettled in unsettled {
                let Unsettled {
                    agent,
                    text,
                    has_pictures,
                    ..
                } = unsettled;
                if text.is_empty() && !has_pictures {
                    continue;
                }
                let draft = Drafts::of_agent(thread.id(), agent);
                let all = sent.entry(draft).or_default();
                all.has_pictures |= has_pictures;
                if !all.text.is_empty() && !text.is_empty() {
                    all.text.push_str(BETWEEN);
                }
                all.text.push_str(text);
            }
        }
        if sent == self.sent {
            return;
        }
        for draft in self.sent.keys().filter(|draft| !sent.contains_key(*draft)) {
            known.drafts.sends(draft, &Sent::default());
        }
        for (draft, sent) in &sent {
            known.drafts.sends(draft, sent);
        }
        self.sent = sent;
    }

    /// Sends a message that waited for its pictures.
    fn deliver(&mut self, turn: &mut Turn<'_>, id: &str) {
        self.of_id(turn, id, &mut |session, turn, composer| {
            session.deliver(turn, composer);
        });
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
            let is_kept = thread.session.is_busy(composers.get(thread.id()));
            if !is_kept {
                let mut out = client::Out::default();
                thread.session.ends(&mut out);
                for effect in out.take() {
                    if let Effect::Answer { question, answer } = effect {
                        turn.out.answer(question, answer.map_err(Failed::undone));
                    }
                }
                tell(turn, thread.id(), &mut out);
                if let Some(link) = thread.link.take() {
                    turn.out.close(link.stream);
                }
            }
            is_kept
        });
        composers.retain(|id, composer| {
            let is_followed = open.contains_key(id) || leaving.iter().any(|it| it.id() == id);
            if !is_followed && composer.is_held() {
                let mut out = client::Out::default();
                composer.stays(&mut out, NOT_CONNECTED);
                tell(turn, id, &mut out);
            }
            is_followed || composer.has_pictures()
        });
    }

    /// Follows the lists, for the threads that wait for something there.
    pub(crate) fn look_around(&mut self, turn: &mut Turn<'_>) {
        if self.is_awake {
            for (id, thread) in &mut self.open {
                if let Some(composer) = self.composers.get_mut(id) {
                    thread.look_around(turn);
                    thread.with(turn, composer, &mut |session, turn, composer| {
                        session.look_up(turn, composer);
                    });
                }
            }
        }
    }

    pub(crate) fn awake(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = true;
        for (id, thread) in &mut self.open {
            if matches!(thread.step, Step::Resting { .. }) {
                thread.step = Step::Unreachable;
            } else if let Some(composer) = self.composers.get_mut(id) {
                thread.with(turn, composer, &mut |session, turn, _| session.awake(turn));
            }
        }
    }

    pub(crate) fn is_sending(&self) -> bool {
        let mut threads = self.open.values().chain(&self.leaving);
        threads.any(|thread| thread.session.is_busy(self.composers.get(thread.id())))
    }

    /// Whether somebody is in a browser because of a login here.
    pub(crate) fn is_logging_in(&self) -> bool {
        let mut threads = self.open.values();
        threads.any(|thread| thread.session.is_logging_in())
    }

    pub(crate) fn asleep(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = false;
        self.each(turn, &mut |turn, thread, composer| {
            if let Some(link) = thread.link.take() {
                turn.out.close(link.stream);
            }
            thread.rests(turn, composer);
        });
        self.sweep(turn);
    }

    fn each(
        &mut self,
        turn: &mut Turn<'_>,
        act: &mut dyn FnMut(&mut Turn<'_>, &mut Thread, &mut Composer),
    ) {
        for thread in self.open.values_mut().chain(&mut self.leaving) {
            if let Some(composer) = self.composers.get_mut(thread.id()) {
                act(turn, thread, composer);
            }
        }
    }

    /// The thread that has this stream.
    fn of(&mut self, stream: StreamId) -> Option<(&mut Thread, &mut Composer)> {
        let is_it = |thread: &&mut Thread| {
            let link = thread.link.as_ref();
            link.is_some_and(|link| link.stream == stream)
        };
        let mut threads = self.open.values_mut().chain(&mut self.leaving);
        let thread = threads.find(is_it)?;
        let composer = self.composers.get_mut(thread.id())?;
        Some((thread, composer))
    }
}

impl Part for Threads {
    fn moved(&mut self, turn: &mut Turn<'_>) {
        self.each(turn, &mut |turn, thread, composer| {
            thread.rests(turn, composer);
        });
        self.sweep(turn);
    }

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        let Some((thread, composer)) = self.of(stream) else {
            return false;
        };
        thread.received(turn, composer, bytes);
        self.sweep(turn);
        true
    }

    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool {
        let Some((thread, composer)) = self.of(stream) else {
            return false;
        };
        thread.link = None;
        thread.lost(turn, composer, reason.unwrap_or(BROKEN));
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
            if let Some(link) = &thread.link {
                turn.out.close(link.stream);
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
                thread.session.show(around(known, id), composer, &mut parts);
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
    use makima_client::{
        QuestionId,
        view::{SessionLink, SessionPart},
    };
    use makima_json::from_str;
    use makima_protocol::{
        acp::{SESSION_CANCEL, SESSION_PROMPT},
        method::{
            AUTH_REQUIRED, AUTOCMD, COMMANDS_FRONTEND, COMMANDS_RUN, EDITOR_SAVE, JOURNAL,
            JOURNAL_START, REFERENCES_EXPAND, REWIND_COMMIT, SCREEN, SESSION_ADMITTED,
            SESSION_BACKGROUND, SESSION_CONFIG, SESSION_CONFIGURE, SESSION_INPUT, SESSION_SYNC,
            SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, STATE_GET, STATE_SET, UI_ACTION, VIEWS, WIN_EVENT,
            WIN_OPEN,
        },
    };
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::{
        action::{Action, DialogAction, NewThreadAction, Written},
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
    const LATER: &str = "later";
    const REFERENCE: &str = "use @skill:review";
    const IMAGE: u32 = 1;
    const PNG: &str = "image/png";
    const DATA: &str = "aW1n";
    const REASON: &str = "the disk is full";
    const QUESTION: QuestionId = QuestionId(3);
    const TITLE: &str = "a title";
    /// Of a field into which the core did not write since its thread was opened.
    const FIELD_REVISION: u32 = 2;
    const LACKS_PICTURES: &str =
        "The link broke while a message was taken back, and its pictures did not come back with it";

    fn listed(id: &str) -> Value {
        json!({ "id": id, "machine": DESK, "project": null, "cwd": "/home", "title": TITLE,
            "updated_at": 5, "state": { "state": "waiting", "on": "question" }, "online": true })
    }

    fn answer(id: u64, result: &Value) -> Value {
        json!({ "id": id, "result": result })
    }

    fn act(act: SessionAction) -> Input {
        let thread = THREAD.to_owned();
        Input::Act(Action::Thread { thread, act })
    }

    fn compose(replay: &mut Replay, act_: ComposeAction) -> Vec<Effect> {
        replay.give(act(SessionAction::Compose(act_)))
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
        let stop = |ask: String| act(SessionAction::StopAsker { ask });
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
    fn with_a_plan(replay: &mut Replay) -> Vec<Vec<SessionPart>> {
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

    fn parts(effects: &[Effect]) -> Vec<SessionPart> {
        let views = Replay::views(effects).into_iter();
        let parts = views.filter_map(|view| match view {
            View::Thread { part, .. } => Some(part),
            _ => None,
        });
        parts.collect()
    }

    fn dialog(parts: &[SessionPart]) -> Option<&crate::view::Dialog> {
        parts.iter().rev().find_map(|part| match part {
            SessionPart::Dialog(dialog) => dialog.as_ref(),
            _ => None,
        })
    }

    /// Else a key that comes before the next news chooses what to do with it.
    #[test]
    fn a_plan_comes_up_together_with_the_news_that_it_is_early() {
        let steps = with_a_plan(&mut ready());
        let with_plan = steps.iter().find(|parts| dialog(parts).is_some());
        let with_plan = with_plan.expect("no plan comes up");
        assert!(with_plan.contains(&SessionPart::Answers(Answers::Early)));
    }

    #[test]
    fn the_call_of_the_agent_on_screen_goes_to_the_background() {
        let mut replay = ready();
        let effects = replay.give(act(SessionAction::Background));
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
        let effects = replay.give(act(SessionAction::Dialog { id, act: choose }));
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
                part: SessionPart::Draft(draft),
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
                "cwd": "/home", "place": "desk", "focused": id == THREAD,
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
                part: SessionPart::Surface(surface),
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
        replay.give(act(SessionAction::Surface { name, id, event }))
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

    /// An editor goes on writing after the user was done with the file, and the thread is left meanwhile.
    #[test_case(true ; "is_answered")]
    #[test_case(false ; "is_refused_once_the_link_is_lost")]
    fn what_was_saved_late(is_saved: bool) {
        let mut replay = ready();
        let file = json!({ "type": "open_editor", "edit": "e", "file_name": "a", "content": "" });
        replay.says(
            WORKER,
            &json!({ "id": "x", "method": UI_ACTION, "params": file }),
        );
        touch(&mut replay, "editor", 1, &json!({ "type": "close" }));
        let effects = replay.give(act(SessionAction::SaveLate {
            question: QUESTION,
            editor: 1,
            text: TEXT.to_owned(),
        }));
        let saved = &Replay::written(&effects, WORKER)[0];
        assert_eq!(saved["params"]["content"], TEXT);
        let thread = THREAD.to_owned();
        assert!(!closes(&replay.give(Input::Act(Action::Leave { thread }))));
        let effects = match is_saved {
            true => replay.says(WORKER, &answer(saved["id"].as_u64().unwrap(), &Value::Null)),
            false => replay.give(Input::Closed {
                stream: WORKER,
                reason: None,
            }),
        };
        let expected = match is_saved {
            true => Ok(Raw::default()),
            false => Err(Failed::undone(NOT_CONNECTED)),
        };
        assert!(effects.contains(&Effect::Answer {
            question: QUESTION,
            answer: expected
        }));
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
        let effects = replay.give(act(SessionAction::Configure(raw)));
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
        replay.give(act(SessionAction::EditQueued { id: id.to_string() }));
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
        let effects = replay.give(act(SessionAction::Picture {
            question: QUESTION,
            item: 0,
            picture: 0,
        }));
        let answer = Err(Failed::undone(NO_PICTURE));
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
                part: SessionPart::Draft(draft),
                ..
            } => draft.pictures.first().map(|picture| picture.id),
            _ => None,
        });
        let (question, id) = (QUESTION, id.unwrap());
        assert_ne!(id, IMAGE);
        let effects = replay.give(act(SessionAction::Attachment { question, id }));
        let picture = json!({ "type": PNG, "data": DATA }).to_string();
        let shown = effects.iter().find_map(|effect| match effect {
            Effect::Answer { answer, .. } => answer.as_ref().ok(),
            _ => None,
        });
        let shown: Value = from_raw(shown.unwrap());
        assert_eq!(shown.to_string(), picture);
        // It is not there any more, and is answered for.
        compose(&mut replay, ComposeAction::Detach { id });
        let effects = replay.give(act(SessionAction::Attachment { question, id }));
        let answer = Err(Failed::undone(NO_PICTURE));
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

    fn tool(effects: &[Effect]) -> Option<(ToolState, Vec<String>)> {
        let views = Replay::views(effects).into_iter();
        let items = views.filter_map(|view| match view {
            View::Thread {
                part: SessionPart::Items { items, .. },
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

    fn write_later(replay: &mut Replay, text: &str) {
        let written = Written {
            revision: FIELD_REVISION + 1,
            text: text.to_owned(),
            caret: u32::MAX,
        };
        compose(replay, ComposeAction::Write(written));
    }

    /// The user goes on typing while the worker still has the command. It went to the old thread.
    #[test_case("/new", None, LATER ; "after_new")]
    #[test_case("/clear", None, LATER ; "after_clear")]
    #[test_case("/new", Some("half"), "half\n\nlater" ; "behind_what_is_in_the_form")]
    fn what_is_sent_behind_new_is_for_the_new_thread(
        command: &str,
        draft: Option<&str>,
        expected: &str,
    ) {
        let form = |replay: &mut Replay, act| replay.give(Input::Act(Action::NewThread(act)));
        let mut replay = ready();
        if let Some(draft) = draft {
            form(&mut replay, NewThreadAction::Open { project: None });
            let written = Written {
                revision: 1,
                text: draft.to_owned(),
                caret: u32::MAX,
            };
            form(&mut replay, NewThreadAction::Write(written));
            form(&mut replay, NewThreadAction::Close);
        }
        write(&mut replay, command);
        let sent = compose(&mut replay, ComposeAction::Send);
        assert_eq!(methods(&sent, WORKER)[0], COMMANDS_RUN);
        write_later(&mut replay, LATER);
        let sent = compose(&mut replay, ComposeAction::Send);
        assert_eq!(methods(&sent, WORKER), Vec::<String>::new());

        let wish = json!({ "session_id": THREAD, "request": { "type": "reset_session" } });
        let asks = json!({ "id": 1, "method": COMMANDS_FRONTEND, "params": wish });
        let effects = replay.says(WORKER, &asks);
        let effects = drawn(&mut replay, effects);
        assert!(Replay::views(&effects).contains(&View::Go(Place::NewThread)));
        let mut effects = form(&mut replay, NewThreadAction::Open { project: None });
        effects = drawn(&mut replay, effects);
        let shown = Replay::views(&effects)
            .into_iter()
            .find_map(|view| match view {
                View::NewThread(form) => form.map(|form| form.field.text),
                _ => None,
            });
        assert_eq!(shown.as_deref(), Some(expected));
        replay.assert_same_again();
    }

    /// A plugin's `/new` may never end. The screen names it, and the user can stay with what they typed.
    #[test]
    fn the_user_can_stay_behind_a_new_that_never_ends() {
        let mut replay = ready();
        write(&mut replay, "/new");
        compose(&mut replay, ComposeAction::Send);
        write_later(&mut replay, LATER);
        let effects = compose(&mut replay, ComposeAction::Send);
        let effects = drawn(&mut replay, effects);
        let views = Replay::views(&effects);
        let notice = views.iter().find_map(|view| match view {
            View::Notice(notice) => Some(notice.text.clone()),
            _ => None,
        });
        assert!(notice.is_some_and(|text| text.starts_with("/new ")));
        let leaving = views.iter().find_map(|view| match view {
            View::Thread {
                part: SessionPart::Waiting(waiting),
                ..
            } => Some(waiting.leaving.clone()),
            _ => None,
        });
        assert_eq!(leaving, Some(Some("/new".to_owned())));

        let effects = replay.give(act(SessionAction::Stay));
        let effects = drawn(&mut replay, effects);
        let left = Replay::views(&effects)
            .into_iter()
            .find_map(|view| match view {
                View::Thread {
                    part: SessionPart::Waiting(waiting),
                    ..
                } => Some(waiting.leaving),
                _ => None,
            });
        assert_eq!(left, Some(None));
        let sent = compose(&mut replay, ComposeAction::Send);
        assert_eq!(methods(&sent, WORKER)[0], SESSION_PROMPT);
        replay.assert_same_again();
    }

    /// The form for a new thread takes no picture.
    #[test]
    fn a_picture_behind_new_is_told_to_stay() {
        let mut replay = ready();
        write(&mut replay, "/new");
        compose(&mut replay, ComposeAction::Send);
        attach(&mut replay);
        let effects = replay.give(Input::Drawn);
        let told = Replay::views(&effects).into_iter().any(|view| {
            matches!(view, View::Notice(notice) if notice.text.contains("The picture stays in this one"))
        });
        assert!(told);
    }

    /// A plugin may have a command of this name that stays here.
    #[test]
    fn what_is_written_behind_a_new_that_leaves_nothing_can_be_sent() {
        let mut replay = ready();
        write(&mut replay, "/new");
        let sent = compose(&mut replay, ComposeAction::Send);
        let run = Replay::written(&sent, WORKER).remove(0);
        write_later(&mut replay, LATER);
        compose(&mut replay, ComposeAction::Send);
        let done = json!({ "type": "completed" });
        replay.says(WORKER, &answer(run["id"].as_u64().unwrap(), &done));
        let sent = compose(&mut replay, ComposeAction::Send);
        assert_eq!(methods(&sent, WORKER)[0], SESSION_PROMPT);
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
                    part: SessionPart::Items { total, at, items },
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
            let effects = replay.give(act(SessionAction::Stop));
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
        let effects = replay.give(act(SessionAction::Rewind));
        let mut last = effects;
        let offer = json!({ "rewind": 1, "targets": [{ "type": "prompt", "text": TEXT }] });
        for answered in [Value::Null, offer] {
            let asked = Replay::written(&last, WORKER).remove(0);
            last = replay.says(WORKER, &answer(asked["id"].as_u64().unwrap(), &answered));
        }
        let effects = drawn(&mut replay, last);
        let id = Replay::views(&effects).iter().find_map(|view| match view {
            View::Thread {
                part: SessionPart::Dialog(Some(dialog)),
                ..
            } => Some(dialog.id),
            _ => None,
        });
        let choose = SessionAction::Dialog {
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
            matches!(view, View::Thread { part: SessionPart::Draft(draft), .. }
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
            matches!(view, View::Thread { part: SessionPart::Draft(draft), .. }
                if draft.field.text == REFERENCE)
        };
        assert!(Replay::views(&effects).iter().any(has_it));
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
            let lost = SessionLink::Lost {
                since: replay.now(),
                reason: NOT_THERE.to_owned(),
            };
            matches!(view, View::Thread { part: SessionPart::Link(link), .. } if *link == lost)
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
