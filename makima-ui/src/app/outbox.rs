//! What leaves the input boxes, and what became of it. [`Session`] sends, wakes, queues and stops by
//! the rules that all clients of a session share, and its queue is the one answer to whether
//! something was sent. This file brings it the lines of the worker, and does what it says to the
//! fields. The way back into a field is in [`super::late`].
//!
//! What comes of a line stands in one queue ([`Heard`]), in the order of the wire: first what the session
//! says to it, then its event. The app goes on with it up to the next that is [for the event
//! loop](ForLoop), so nothing overtakes anything, whether it was heard in the loop or while a key was handled.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::iter;
use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use makima_agent::calls::RunningCalls;
use makima_agent::{AgentEvent, Envelope};
use makima_client::{
    Around, Call, Composer, Departed, Effect, FieldNews, Message, ModelCall, Notice as Told, Out,
    Picture, QuestionId, Raw, Screen, Session, Shown, Time, Turn, Unsettled, Whereabouts, Why,
    Word, ask_named, notification,
};
use makima_domain::id::AgentId;
use makima_lua::orchestration::ModelListing;
use makima_lua::{
    AnswerKey, AskAnswer, AskNews, Asking, CommandEvent, EventReader, InputState, Passed, Replayed,
    Replaying, SessionCalls, SessionClient, SessionState, ShownConfig, Telling, WORKER_GONE, asked,
};
use makima_providers::{ImageMediaType, ImageSource};
use serde_json::Value;

use self::desk::{Desk, Errand, Talks};
#[cfg(debug_assertions)]
use self::drawn::Drawn;
use self::typed::Typed;
use super::late::{Sent, WORKER_BUSY, WORKER_BUSY_KEY};
use super::saved::SavedSession;
use super::{App, Msg, Notice, Reset};
use crate::components::Status;
use crate::components::input::Submission;

pub(crate) mod desk;
#[cfg(debug_assertions)]
mod drawn;
#[cfg(test)]
pub(crate) mod stand_in;
#[cfg(test)]
pub(crate) mod test_support;
mod typed;

/// What the user is told of something that nobody hears of any more.
pub(crate) const LOST_MEANWHILE: &str =
    "the connection to the session worker was lost, so this may have happened or not";
/// So many lines are heard in one turn of the event loop at most. A flood starves neither the keys nor the screen.
pub(crate) const MOST_AT_ONCE: usize = 256;
/// How long one turn goes on with what came before it draws and looks at the keys again.
const TURN: Duration = Duration::from_millis(30);
/// Whoever waits for an answer hears so many lines however long they take: on a busy machine, a single one can
/// take longer than a turn.
const HEARD_ANYWAY: usize = 16;
const NOT_LOADED: &str = "This session could not be read again. You can go on, but its title, its cost and what plugins see may be out of date. Open it again to update them.";
const TAKEN_BACK: &str = "You wrote something else meanwhile";

/// The way of whole lines to the worker and back.
pub(super) trait Lines: Send {
    /// The ids of requests are above this one.
    fn last_id(&self) -> i64;
    fn write(&self, line: String, link: u64);
    fn try_next(&self) -> Result<Passed, flume::TryRecvError>;
    /// For a caller that draws and waited since then.
    fn next_soon(&self, since: Instant) -> Option<Passed>;
}

impl Lines for SessionClient {
    fn last_id(&self) -> i64 {
        Self::last_id(self)
    }

    fn write(&self, line: String, link: u64) {
        self.write_line(line, link);
    }

    fn try_next(&self) -> Result<Passed, flume::TryRecvError> {
        self.try_line()
    }

    fn next_soon(&self, since: Instant) -> Option<Passed> {
        self.line_soon(since)
    }
}

/// What one turn of the event loop has room for. Each comes further, however long what was before it took.
pub(crate) struct Room {
    since: Instant,
    left: usize,
}

impl Room {
    pub(crate) fn since(since: Instant) -> Self {
        Self {
            since,
            left: MOST_AT_ONCE,
        }
    }

    pub(crate) fn takes_more(&mut self, now: Instant) -> bool {
        let is_first = self.left == MOST_AT_ONCE;
        let has_room = is_first || (self.left > 0 && now.duration_since(self.since) <= TURN);
        self.left = self.left.saturating_sub(1);
        has_room
    }
}

/// What came of waiting for the worker.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Waited {
    Known,
    /// The worker said more than there was time to hear.
    Behind,
    /// The worker is busy.
    InVain,
}

type Answer = Result<Value, String>;
/// A part of the conversation of an agent, or of the main one, and whether it comes from what was saved.
type Part = (Option<AgentId>, Shown, bool);

/// What the app goes on with, in the order in which the worker said it.
enum Heard {
    News(FieldNews),
    Answer(QuestionId, Answer),
    Conversations {
        parts: Vec<Part>,
        /// Agents that rested then, each since which presentation.
        resting: Vec<(AgentId, u64)>,
    },
    /// A plugin drew the body or the header of a call that is over.
    Drawn(Box<AgentEvent>),
    /// The connection is gone, and with it what is known of calls that run.
    Lost,
    ForLoop(ForLoop),
}

/// What the event loop has a part in.
pub(crate) enum ForLoop {
    Event(Box<Envelope>),
    Command(CommandEvent),
    /// Everything is here again that the worker knows. What happened in between was missed.
    Resumed,
}

/// What the app does with the answer to something that it asked.
type GoesOn = Box<dyn FnOnce(&mut App, Answer) + Send>;

pub(crate) struct Outbox {
    lines: Box<dyn Lines>,
    session: Session,
    typed: RefCell<Typed>,
    out: Out,
    /// The number of the connection.
    link: u64,
    is_over: bool,
    began: Instant,
    last_number: u64,
    /// As in [`Session::shows`].
    shown: Option<u64>,
    /// The images of messages that are on their way, by the numbers of those.
    images: HashMap<u64, Vec<ImageSource>>,
    /// What the agents ask, and what became of that. It is shown when no key is being handled.
    asks: Vec<AskNews>,
    desk: Desk,
    errands: flume::Receiver<Errand>,
    talks: Talks,
    last_question: u32,
    /// What goes on with an answer, by the question.
    waiting: BTreeMap<QuestionId, GoesOn>,
    /// What the app did not go on with yet.
    heard: VecDeque<Heard>,
    /// Makes the events out of what the worker tells of them.
    events: EventReader,
    /// The main agent, once the app knows it.
    root: Option<AgentId>,
    /// The connection is gone, so nothing is answered.
    is_away: bool,
    is_not_loaded_told: bool,
    /// What is new in the conversation of each agent, or of the main one, and whether it comes from what was saved.
    items: HashMap<Option<AgentId>, Vec<(Shown, bool)>>,
    was_replayed: bool,
    /// As it was told last.
    resting: Vec<(AgentId, u64)>,
    #[cfg(debug_assertions)]
    drawn: Drawn,
}

impl Outbox {
    /// With everything that came of the session until now.
    pub(crate) fn of(client: &SessionClient) -> Self {
        let id = client.session_id().to_owned();
        Self::new(id, Box::new(client.clone()))
    }

    /// With all of the journal, which it hears while the worker reads it out. Fails if the worker refused it.
    pub(crate) fn replayed(client: &SessionClient, replayed: &Replayed) -> Result<Self, String> {
        let mut outbox = Self::of(client);
        let answer = loop {
            match client.replaying(replayed) {
                Replaying::Line(passed) => outbox.hear(passed),
                Replaying::Answered(answer) => break answer,
            }
        };
        // What came with the answer.
        outbox.hear_all();
        answer.map(|()| outbox)
    }

    fn new(session_id: String, lines: Box<dyn Lines>) -> Self {
        let screen = Screen {
            word: Word::Session,
            is_rich: true,
            has_milestones: true,
            appearance: Raw::default(),
            themes: Vec::new(),
            own_menus: Vec::new(),
        };
        let (desk, errands) = Desk::new(session_id.clone());
        let session = Session::new(session_id, &screen)
            .without_fields()
            .keeping_all();
        let mut outbox = Self {
            lines,
            session,
            typed: RefCell::default(),
            out: Out::default(),
            link: 0,
            is_over: false,
            began: Instant::now(),
            last_number: 0,
            shown: None,
            images: HashMap::new(),
            asks: Vec::new(),
            desk,
            errands,
            talks: Talks::default(),
            last_question: 0,
            waiting: BTreeMap::new(),
            heard: VecDeque::new(),
            events: EventReader::default(),
            root: None,
            is_away: false,
            is_not_loaded_told: false,
            items: HashMap::new(),
            was_replayed: false,
            resting: Vec::new(),
            #[cfg(debug_assertions)]
            drawn: Drawn::default(),
        };
        outbox.joins();
        outbox.flush();
        // The number of the connection, if it came already. Else what `joins` wrote is lost, and
        // `Passed::Back` joins again.
        outbox.hear_all();
        outbox
    }

    fn joins(&mut self) {
        let last_id = self.lines.last_id();
        self.act(|session, turn, _| session.joins(turn, last_id));
    }

    fn act<T>(&mut self, act: impl FnOnce(&mut Session, &mut Turn<'_>, &mut Composer) -> T) -> T {
        let millis = u64::try_from(self.began.elapsed().as_millis()).unwrap_or(u64::MAX);
        let mut turn = Turn {
            now: Time(millis),
            around: Around::default(),
            out: &mut self.out,
        };
        self.session.shows(self.shown);
        act(
            &mut self.session,
            &mut turn,
            &mut Composer::new(iter::empty()),
        )
    }

    /// Whatever has to be in the draft before the worker acts is written before this.
    fn flush(&mut self) {
        for effect in self.out.take() {
            match effect {
                Effect::Write(line) => self.lines.write(line, self.link),
                Effect::Log(text) => tracing::warn!(text, "a line of the worker"),
                Effect::Answer { question, answer } => {
                    let answer = match answer {
                        _ if self.is_away => Err(WORKER_GONE.to_owned()),
                        Ok(answer) => {
                            serde_json::from_str(answer.text()).map_err(|it| it.to_string())
                        }
                        Err(error) => Err(error),
                    };
                    self.heard.push_back(Heard::Answer(question, answer));
                }
                Effect::HangUp | Effect::Sessions { .. } => {}
            }
        }
        let news = self.out.take_field_news();
        self.heard.extend(news.into_iter().map(Heard::News));
    }

    /// Whether the user has to hear that a record could not be read. Once for each time.
    fn take_not_loaded(&mut self) -> bool {
        let is_loaded = !self.saved().is_unread();
        let was_told = mem::replace(&mut self.is_not_loaded_told, !is_loaded);
        !is_loaded && !was_told
    }

    fn hear(&mut self, passed: Passed) {
        match passed {
            Passed::Line(line) => self.act(|session, turn, composer| {
                session.hear(turn, composer, line.as_bytes());
            }),
            Passed::Login(news) => self.talks.login(*news),
            Passed::Completed(update) => self.talks.completed(*update),
            Passed::CaughtUp => {
                self.session.catches_up();
                self.was_replayed = true;
            }
            Passed::Event(params) => match self.events.read(*params) {
                Ok(Some(envelope)) => self.leave(ForLoop::Event(Box::new(envelope))),
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "an event is not read"),
            },
            Passed::Buffer(update) => {
                if let Some(resync) = self.events.draw(*update) {
                    self.tell(&resync);
                }
            }
            Passed::Command(event) => self.leave(ForLoop::Command(*event)),
            Passed::Drawn(event) => {
                // Its row comes first.
                self.collect();
                self.heard.push_back(Heard::Drawn(event));
            }
            Passed::Resumed => {
                self.session.is_told_again();
                self.leave(ForLoop::Resumed);
            }
            Passed::Lost => self.let_go(),
            Passed::Back(link) => {
                self.link = link;
                self.is_away = false;
                self.joins();
            }
        }
        self.flush();
    }

    /// It stands behind everything that was heard before it.
    fn leave(&mut self, news: ForLoop) {
        self.flush();
        self.collect();
        self.heard.push_back(Heard::ForLoop(news));
    }

    /// The next that the app goes on with by itself, if the loop has no part in it.
    fn next_heard(&mut self) -> Option<Heard> {
        if self.heard.is_empty() {
            self.collect();
        }
        let is_for_app = |heard: &mut Heard| !matches!(heard, Heard::ForLoop(_));
        self.heard.pop_front_if(is_for_app)
    }

    fn take_for_loop(&mut self) -> Option<ForLoop> {
        let is_for_loop = |heard: &mut Heard| matches!(heard, Heard::ForLoop(_));
        match self.heard.pop_front_if(is_for_loop)? {
            Heard::ForLoop(news) => Some(news),
            _ => None,
        }
    }

    /// Nobody answers what was asked any more.
    fn let_go(&mut self) {
        self.is_away = true;
        self.talks = Talks::default();
        self.act(|session, turn, composer| session.lost(turn, composer, WORKER_GONE.to_owned()));
        self.flush();
        self.heard.push_back(Heard::Lost);
    }

    pub(crate) fn saved(&self) -> SavedSession<'_> {
        SavedSession::of(&self.session)
    }

    /// {text} with the text that plugins draw for each intent token in it, as far as it is known.
    pub(crate) fn plain<'t>(&self, text: &'t str) -> Cow<'t, str> {
        self.session.plain(text)
    }

    /// Those that the model of {agent} made, or of the main one, the newest first.
    pub(super) fn calls_of(&self, agent: Option<AgentId>) -> impl Iterator<Item = ModelCall<'_>> {
        let agent = agent.map(|agent| agent.to_string());
        let agent = agent.or_else(|| self.session.root().map(str::to_owned));
        let agent = agent.unwrap_or_default();
        self.session.calls_of(&agent)
    }

    /// What an agent runs with, if it does.
    pub(crate) fn config(&self, agent: AgentId) -> Option<Arc<ShownConfig>> {
        self.typed.borrow_mut().config(&self.session, agent)
    }

    /// How an agent stands towards new input.
    pub(super) fn input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        self.typed.borrow_mut().input(&self.session, agent)
    }

    pub(super) fn shared(&self) -> Arc<SessionState> {
        let shared = self.typed.borrow_mut().shared(&self.session);
        shared.unwrap_or_default()
    }

    /// `None` until the worker said so.
    pub(super) fn models(&self) -> Option<Arc<ModelListing>> {
        self.typed.borrow_mut().models(&self.session)
    }

    /// What is new in the conversations.
    fn collect(&mut self) {
        let root = self.root;
        let mut parts = Vec::new();
        let was_replayed = mem::take(&mut self.was_replayed);
        for (agent, part) in self.act(|session, turn, _| session.show_all(turn)) {
            let id = agent_of(&agent);
            let is_main = match root {
                Some(_) => id == root,
                None => self.session.root() == Some(agent.as_str()),
            };
            let agent = id.filter(|_| !is_main);
            if is_main || agent.is_some() {
                parts.push((agent, part, was_replayed));
            }
        }
        self.flush();
        let resting = self.session.resting();
        let resting = resting.filter_map(|(agent, since)| Some((agent_of(agent)?, since)));
        let resting: Vec<_> = resting.collect();
        if !parts.is_empty() || resting != self.resting {
            self.resting.clone_from(&resting);
            self.heard
                .push_back(Heard::Conversations { parts, resting });
        }
    }

    /// Those that nobody took yet.
    pub(super) fn items_for(&mut self, agent: Option<AgentId>) -> Vec<(Shown, bool)> {
        self.items.remove(&agent).unwrap_or_default()
    }

    pub(super) fn picture(
        &self,
        agent: Option<AgentId>,
        (item, picture): (u32, u32),
    ) -> Option<ImageSource> {
        let agent = match agent {
            Some(agent) => agent.to_string(),
            None => self.session.root()?.to_owned(),
        };
        let (media_type, data) = self.session.picture(&agent, item, picture)?;
        let media_type = ImageMediaType::from_mime(media_type)?;
        Some(ImageSource::new(media_type, data.into()))
    }

    pub(super) fn running_shells(&self) -> HashSet<String> {
        self.session.running_shells().map(str::to_owned).collect()
    }

    pub(super) fn shell_said(&self, call: &str) -> Option<(&str, bool)> {
        self.session.shell_said(call)
    }

    /// Sends a request of the app itself. The answer comes with a [`flush`](Self::flush).
    fn ask(&mut self, method: &str, params: &Value) -> QuestionId {
        self.last_question += 1;
        let question = QuestionId(self.last_question);
        let call = Call::new(method, params);
        self.act(|session, turn, _| session.request(turn, &call, question));
        self.flush();
        question
    }

    /// Goes out before what the session has to say, as a draft must be there before the worker lets go
    /// of what it is made of.
    fn tell(&self, Telling { method, params }: &Telling) {
        self.lines
            .write(notification(&Call::new(method, params)), self.link);
    }

    fn run_errands(&mut self) {
        while let Ok(errand) = self.errands.try_recv() {
            match errand {
                Errand::Tell(telling) => self.tell(&telling),
                Errand::Ask {
                    method,
                    params,
                    then,
                } => {
                    let question = self.ask(method, &params);
                    self.waiting
                        .insert(question, Box::new(|_, answer| then(answer)));
                }
                // Nobody answers these, so they close at once without a connection.
                Errand::Login { .. } | Errand::Complete { .. } if self.is_away => {}
                Errand::Login { login, news, start } => {
                    self.talks.begin_login(login, news);
                    self.tell(&start);
                }
                Errand::Complete {
                    completion,
                    question,
                    updates,
                    start,
                } => {
                    self.talks.begin_completion(completion, question, updates);
                    self.tell(&start);
                }
            }
        }
    }

    fn waits<T: 'static>(
        &mut self,
        question: QuestionId,
        asking: Asking<T>,
        then: impl FnOnce(&mut App, Result<T, String>) + Send + 'static,
    ) {
        let goes_on = move |app: &mut App, answer: Answer| {
            then(app, answer.and_then(|answer| asking.read(answer)));
        };
        self.waiting.insert(question, Box::new(goes_on));
    }

    fn take_answer(&mut self, question: QuestionId) -> Option<Answer> {
        let place = self
            .heard
            .iter()
            .position(|heard| is_answer(heard, question))?;
        match self.heard.remove(place)? {
            Heard::Answer(_, answer) => Some(answer),
            _ => None,
        }
    }

    /// Whether there was anything but what calls print. That is painted at the pace of whatever runs.
    pub(super) fn hear_all(&mut self) -> bool {
        self.hear_while(|| true)
    }

    fn hear_while(&mut self, mut takes_more: impl FnMut() -> bool) -> bool {
        let mut is_news = false;
        while !self.is_over && takes_more() {
            match self.lines.try_next() {
                Ok(passed) => {
                    is_news |= !matches!(passed, Passed::Buffer(_));
                    self.hear(passed);
                }
                Err(flume::TryRecvError::Empty) => break,
                Err(flume::TryRecvError::Disconnected) => {
                    self.is_over = true;
                    self.let_go();
                    self.flush();
                    is_news = true;
                }
            }
        }
        self.run_errands();
        is_news
    }

    /// As [`Self::hear_all`], as far as one turn has room.
    fn hear_some(&mut self) -> bool {
        let mut room = Room::since(Instant::now());
        self.hear_while(|| room.takes_more(Instant::now()))
    }

    /// Waits a moment at most, until {is_known}. The answer may be behind more than one turn has room for. Then
    /// this gives up, and the answer is heard in its turn, as one that is late.
    fn wait_until(&mut self, is_known: impl Fn(&Self) -> bool) -> Waited {
        let since = Instant::now();
        let mut hearing = Duration::ZERO;
        let mut left = MOST_AT_ONCE;
        self.flush();
        while !is_known(self) {
            let is_long = hearing > TURN && left <= MOST_AT_ONCE - HEARD_ANYWAY;
            if is_long || left == 0 {
                return Waited::Behind;
            }
            left -= 1;
            match self.lines.next_soon(since) {
                Some(passed) => {
                    let began = Instant::now();
                    self.hear(passed);
                    hearing += began.elapsed();
                }
                None => {
                    // It may be over.
                    self.hear_some();
                    return Waited::InVain;
                }
            }
        }
        Waited::Known
    }

    fn whereabouts(&self, number: u64) -> Option<Whereabouts> {
        let mut unsettled = self.session.unsettled();
        let found = unsettled.find(|it| it.number == number);
        found.map(|it| it.whereabouts)
    }

    /// A number for a message that has these.
    fn depart(&mut self, images: Vec<ImageSource>) -> u64 {
        self.last_number += 1;
        self.images.insert(self.last_number, images);
        self.last_number
    }

    /// Everything that is on its way, as it was typed.
    fn departed(&mut self, chat_of: impl Fn(&str) -> Option<AgentId>) -> Vec<Sent> {
        let Self {
            session, images, ..
        } = self;
        let unsettled: Vec<Unsettled<'_>> = session.unsettled().collect();
        images.retain(|number, _| unsettled.iter().any(|it| it.number == *number));
        let unsettled = unsettled.into_iter().map(|it| Departed {
            chat: chat_of(it.agent),
            text: it.text.to_owned(),
            pictures: images.get(&it.number).cloned().unwrap_or_default(),
            whereabouts: it.whereabouts,
        });
        unsettled.collect()
    }
}

fn is_start(heard: &Heard) -> bool {
    let Heard::News(news) = heard else {
        return false;
    };
    matches!(
        news,
        FieldNews::Admitted {
            is_starting: true,
            ..
        }
    )
}

fn is_answer(heard: &Heard, question: QuestionId) -> bool {
    matches!(heard, Heard::Answer(it, _) if *it == question)
}

fn picture_of(image: &ImageSource) -> Picture {
    Picture {
        name: String::new(),
        media_type: image.media_type.mime().to_owned(),
        data: image.data.as_ref().to_owned(),
    }
}

fn image_of(picture: Picture) -> Option<ImageSource> {
    let media_type = ImageMediaType::from_mime(&picture.media_type)?;
    Some(ImageSource::new(media_type, picture.data.into()))
}

fn typed_of(message: Message) -> Submission {
    Submission {
        text: message.text,
        images: message.pictures.into_iter().filter_map(image_of).collect(),
    }
}

fn json(raw: &Raw) -> Value {
    serde_json::from_str(raw.text()).unwrap_or_default()
}

/// The two ids that [`ask_named`] puts together.
fn key_of(ask: &str) -> Option<AnswerKey> {
    let (agent, ask) = ask.split_once(' ')?;
    Some(AnswerKey {
        agent_id: agent.parse().ok()?,
        ask_id: ask.parse().ok()?,
    })
}

/// The name of an agent in lines.
fn agent_of(agent: &str) -> Option<AgentId> {
    agent.parse().ok()
}

impl App {
    /// Sends what the user wrote to {agent}, and waits for the worker for a moment. Tells whether it began
    /// a run. Fails if it did not go out, and then it is nowhere. If it `is_plain`, nothing in it is a command. Whoever has
    /// it in a field clears that after this, [goes on](Self::follow_outbox) with what came back meanwhile,
    /// and [keeps the draft](Self::keep_draft_of).
    pub(super) fn send(
        &mut self,
        agent: AgentId,
        Submission { text, images }: Submission,
        is_plain: bool,
    ) -> Result<bool, String> {
        self.follow_some_lines();
        let Some(outbox) = self.outbox() else {
            return Err(super::CLOSED_AGENT_ERR.to_owned());
        };
        let pictures = images.iter().map(picture_of).collect();
        let number = outbox.depart(images);
        let message = Message {
            number,
            text,
            pictures,
        };
        let agent = agent.to_string();
        outbox.act(|session, turn, _| session.send(turn, &agent, message, is_plain));
        let waited = outbox.wait_until(|outbox| outbox.whereabouts(number).is_none());
        let whereabouts = outbox.whereabouts(number);
        let mut refused = None;
        outbox.flush();
        // A link that is gone gives back whatever was on its way at once.
        for heard in &mut outbox.heard {
            if let Heard::News(FieldNews::Back {
                messages,
                why: why @ (Why::Refused(_) | Why::Lost(_)),
                ..
            }) = heard
                && let Some(place) = messages.iter().position(|it| it.number == number)
            {
                messages.remove(place);
                refused = Some(match why {
                    Why::Refused(reason) => reason.clone(),
                    _ => WORKER_GONE.to_owned(),
                });
            }
        }
        self.follow_notices();
        if let Some(reason) = refused {
            self.follow_outbox();
            return Err(reason);
        }
        let outbox = self.queue.outbox.as_ref();
        let begins = outbox.is_some_and(|outbox| outbox.heard.iter().any(is_start));
        if whereabouts == Some(Whereabouts::Here) {
            // The user sent it, so the session is no blank one to forget.
            self.tell(SessionCalls::save);
        }
        if whereabouts.is_some() && waited == Waited::InVain {
            self.notify(Notice::info(WORKER_BUSY).key(WORKER_BUSY_KEY));
        }
        self.tell_departed();
        Ok(begins)
    }

    /// Sends {text}, which no field has.
    pub(crate) fn submit_text(&mut self, agent: AgentId, text: String) -> Result<(), String> {
        let images = Vec::new();
        self.send(agent, Submission { text, images }, true)?;
        self.follow_outbox();
        self.keep_draft_of(self.chat_key(agent));
        Ok(())
    }

    /// Takes the entry {id} out of the queue of {agent}. One that is to be edited is kept as the draft
    /// before that, as it is nowhere else once the worker let go of it.
    pub(super) fn take_out(&mut self, agent: AgentId, id: &str, is_edited: bool) {
        self.follow_some_lines();
        let Some(outbox) = self.outbox() else {
            return;
        };
        if outbox.is_away {
            return self.notify(Notice::error(WORKER_GONE));
        }
        let number = is_edited.then(|| outbox.depart(Vec::new()));
        let agent = agent.to_string();
        outbox.act(|session, turn, _| session.take_out(turn, &agent, id, number));
        self.keep_departed();
        if let Some(outbox) = self.outbox() {
            outbox.wait_until(|outbox| match number {
                Some(number) => outbox.whereabouts(number).is_none(),
                None => !outbox.session.is_taking_out(),
            });
        }
        self.follow_outbox();
    }

    /// Stops {agent}, and tells whether the worker did or still may.
    pub(super) fn stop_agent(&mut self, agent: AgentId) -> bool {
        self.follow_some_lines();
        let Some(outbox) = self.outbox() else {
            return false;
        };
        let name = agent.to_string();
        outbox.act(|session, turn, composer| session.stop(turn, composer, &name));
        let waited = outbox.wait_until(|outbox| !outbox.session.is_stopping(&name));
        let is_late = outbox.session.is_stopping(&name);
        outbox.flush();
        let is_stop = |heard: &Heard| matches!(heard, Heard::News(FieldNews::Stopped { agent, .. }) if *agent == name);
        let is_stopped = outbox.heard.iter().any(is_stop);
        self.follow_outbox();
        if is_late && waited == Waited::InVain {
            self.notify(Notice::info(WORKER_BUSY).key(WORKER_BUSY_KEY));
        }
        is_late || is_stopped
    }

    fn outbox(&mut self) -> Option<&mut Outbox> {
        let shown = (self.status != Status::Streaming).then_some(self.run_id);
        let root = self.queue.root();
        let outbox = self.queue.outbox.as_mut()?;
        outbox.shown = shown;
        outbox.root = root;
        // What a part of the screen asked before must not come behind what is done now.
        outbox.run_errands();
        Some(outbox)
    }

    pub(crate) fn hear_line(&mut self, passed: Passed) {
        if let Some(outbox) = self.outbox() {
            outbox.hear(passed);
        }
    }

    /// Goes on with what the worker said up to the next that is [for the loop](Self::take_for_loop), and
    /// tells whether there was anything.
    #[cfg(test)]
    pub(crate) fn hear_lines(&mut self) -> bool {
        let is_news = self.follow_lines();
        self.show_asks() || is_news
    }

    /// Goes on with what the worker said, as far as one turn since then has room, up to the next that is
    /// [for the loop](Self::take_for_loop). Tells whether there was anything.
    pub(crate) fn hear_some_lines(&mut self, since: Instant) -> bool {
        let mut room = Room::since(since);
        let takes_more = || room.takes_more(Instant::now());
        let outbox = self.outbox();
        let is_news = outbox.is_some_and(|outbox| outbox.hear_while(takes_more));
        let goes_on = self.go_on_with_heard();
        is_news || goes_on
    }

    /// Goes on with what was heard, up to the next that is for the loop.
    pub(crate) fn go_on_with_heard(&mut self) -> bool {
        let is_news = self.follow_outbox();
        self.show_asks() || is_news
    }

    /// The next that the event loop has a part in, if the app went on with everything before it.
    pub(crate) fn take_for_loop(&mut self) -> Option<ForLoop> {
        self.queue.outbox.as_mut()?.take_for_loop()
    }

    /// Whether something was heard that nobody went on with yet.
    pub(crate) fn has_heard(&self) -> bool {
        let outbox = self.queue.outbox.as_ref();
        outbox.is_some_and(|it| !it.heard.is_empty())
    }

    fn show_asks(&mut self) -> bool {
        let outbox = self.queue.outbox.as_mut();
        let asks = outbox.map_or_else(Vec::new, |outbox| mem::take(&mut outbox.asks));
        let has_asks = !asks.is_empty();
        for news in asks {
            let actions = self.update(Msg::Ask(news));
            debug_assert!(actions.is_empty(), "an ask leaves the loop nothing to do");
        }
        has_asks
    }

    /// Answers without waiting for anything. Nothing happens when it is over.
    pub(super) fn answer(&mut self, ask: AnswerKey, answer: AskAnswer) {
        let ask = ask_named(&ask.agent_id.to_string(), &ask.ask_id.to_string());
        self.answer_named(&ask, answer);
    }

    fn answer_named(&mut self, ask: &str, answer: AskAnswer) {
        if let Some(outbox) = self.outbox() {
            outbox.act(|session, turn, _| session.answer(turn, ask, answer.into_result()));
            outbox.flush();
        }
    }

    /// Goes on with what the worker said, as far as one turn has room. For whatever a key does: what it asks of
    /// the worker goes out behind what the tab heard until then, and the rest is heard in its turn.
    fn follow_some_lines(&mut self) {
        if let Some(outbox) = self.outbox() {
            outbox.hear_some();
        }
        self.follow_outbox();
    }

    pub(super) fn follow_lines(&mut self) -> bool {
        let is_news = self.outbox().is_some_and(Outbox::hear_all);
        self.follow_outbox() || is_news
    }

    /// Goes on with what was heard, up to the next that is for the event loop. Tells whether there was
    /// anything.
    pub(super) fn follow_outbox(&mut self) -> bool {
        let Some(outbox) = self.outbox() else {
            return false;
        };
        outbox.flush();
        let mut is_news = false;
        while let Some(heard) = self.queue.outbox.as_mut().and_then(Outbox::next_heard) {
            self.follow(heard);
            is_news = true;
        }
        self.follow_notices();
        self.keep_departed();
        is_news
    }

    /// Goes on with everything, also behind what is for the event loop. That stays for it. For a tab that
    /// goes: the loop may not come to it any more, and what came back may stand behind.
    pub(super) fn follow_past_loop(&mut self) {
        let Some(outbox) = &mut self.queue.outbox else {
            return;
        };
        let mut heard = mem::take(&mut outbox.heard);
        let mut for_loop = VecDeque::new();
        loop {
            let is_for_loop = |heard: &Heard| matches!(heard, Heard::ForLoop(_));
            let (later, now): (VecDeque<_>, _) = heard.into_iter().partition(is_for_loop);
            for_loop.extend(later);
            if let Some(outbox) = &mut self.queue.outbox {
                outbox.heard = now;
            }
            self.follow_outbox();
            // More may have been heard while something waited for the worker.
            let outbox = self.queue.outbox.as_mut();
            heard = outbox.map_or_else(VecDeque::new, |it| mem::take(&mut it.heard));
            if heard.is_empty() {
                break;
            }
        }
        if let Some(outbox) = &mut self.queue.outbox {
            outbox.heard = for_loop;
        }
    }

    fn follow(&mut self, heard: Heard) {
        match heard {
            Heard::News(news) => self.follow_news(news),
            Heard::Answer(question, answer) => {
                let outbox = self.queue.outbox.as_mut();
                if let Some(goes_on) = outbox.and_then(|it| it.waiting.remove(&question)) {
                    goes_on(self, answer);
                }
            }
            Heard::Conversations { parts, resting } => {
                if let Some(outbox) = &mut self.queue.outbox {
                    for (agent, part, was_replayed) in parts {
                        let parts = outbox.items.entry(agent).or_default();
                        parts.push((part, was_replayed));
                    }
                }
                let dirty = self.follow_conversations(&resting);
                self.pending_dirty |= dirty;
            }
            Heard::Drawn(event) => self.show_drawn(*event),
            Heard::Lost => self.running = RunningCalls::default(),
            Heard::ForLoop(_) => debug_assert!(false, "the loop takes these"),
        }
    }

    /// Everything that is asked of the worker goes this way from now on.
    pub(crate) fn connect_session(&mut self, client: SessionClient, outbox: Outbox, root: AgentId) {
        self.saved_version = outbox.saved().version();
        self.queue.set_session(client, outbox, root);
        self.follow_lines();
        if let Some(desk) = self.desk().cloned() {
            self.command_palette.connect(desk.clone());
            self.models.connect(desk.clone());
            self.login_picker.connect(desk);
        }
    }

    /// Where parts of the screen leave what they ask.
    pub(crate) fn desk(&self) -> Option<&Desk> {
        self.queue.outbox.as_ref().map(|outbox| &outbox.desk)
    }

    /// Takes what those parts left since, which may be while they were drawn.
    pub(crate) fn run_errands(&mut self) {
        if let Some(outbox) = self.outbox() {
            outbox.run_errands();
        }
    }

    pub(crate) fn tell(&mut self, telling: impl FnOnce(&SessionCalls) -> Telling) {
        if let Some(outbox) = self.outbox() {
            let telling = telling(outbox.desk.calls());
            outbox.tell(&telling);
        }
    }

    /// Asks the worker, and has {then} go on with the answer, now or when it comes. It is dropped when
    /// the tab goes, so this is for no text of the user.
    pub(crate) fn ask<T: 'static>(
        &mut self,
        asking: impl FnOnce(&SessionCalls) -> Asking<T>,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        if let Some((answer, then)) = self.ask_soon(asking, then) {
            then(self, answer);
        }
    }

    /// As [`Self::ask`], but does not wait at all.
    pub(crate) fn ask_later<T: 'static>(
        &mut self,
        asking: impl FnOnce(&SessionCalls) -> Asking<T>,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        let Some(outbox) = self.outbox() else {
            return then(self, Err(WORKER_GONE.to_owned()));
        };
        let asking = asking(outbox.desk.calls());
        let question = outbox.ask(asking.method, &asking.params);
        outbox.waits(question, asking, then);
    }

    /// Waits a moment for the answer, and gives {then} back with it. Otherwise that goes on later, and
    /// the user hears that the worker is busy. Whatever else is heard meanwhile waits for the next turn
    /// of the event loop, so nothing in the app changes here.
    pub(super) fn ask_soon<T: 'static, F>(
        &mut self,
        asking: impl FnOnce(&SessionCalls) -> Asking<T>,
        then: F,
    ) -> Option<(Result<T, String>, F)>
    where
        F: FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    {
        let Some(outbox) = self.outbox() else {
            return Some((Err(WORKER_GONE.to_owned()), then));
        };
        let asking = asking(outbox.desk.calls());
        let question = outbox.ask(asking.method, &asking.params);
        let waited =
            outbox.wait_until(|outbox| outbox.heard.iter().any(|it| is_answer(it, question)));
        if let Some(answer) = outbox.take_answer(question) {
            return Some((answer.and_then(|answer| asking.read(answer)), then));
        }
        outbox.waits(question, asking, then);
        if waited == Waited::InVain {
            self.notify(Notice::info(WORKER_BUSY).key(WORKER_BUSY_KEY));
        }
        None
    }

    fn follow_notices(&mut self) {
        let outbox = self.outbox();
        let notices = outbox.map(|outbox| outbox.out.take_notices());
        for Told { text, is_error, .. } in notices.unwrap_or_default() {
            self.notify(match is_error {
                true => Notice::error(text),
                false => Notice::info(text),
            });
        }
        if self.outbox().is_some_and(Outbox::take_not_loaded) {
            self.notify(Notice::error(NOT_LOADED));
        }
    }

    fn follow_news(&mut self, news: FieldNews) {
        match news {
            FieldNews::Back {
                agent,
                messages,
                why,
            } => self.takes_back(&agent, messages, &why),
            FieldNews::Admitted {
                number,
                text,
                presentation,
                is_starting: true,
                ..
            } => {
                let outbox = self.queue.outbox.as_ref();
                let images = outbox.and_then(|outbox| outbox.images.get(&number).cloned());
                self.record_run_start(presentation);
                self.main_chat().show_sent(
                    text.clone(),
                    images.clone().unwrap_or_default(),
                    presentation,
                );
                #[cfg(test)]
                self.stand_in_starts(&text, &images.unwrap_or_default());
            }
            FieldNews::Admitted { .. } => {}
            FieldNews::Asked { id, method, params } => {
                match asked(&method, json(&params)) {
                    Ok(asked) => self.ask_news(AskNews::Asked(Box::new(asked))),
                    // Another client may know what to do with it.
                    Err(error) => {
                        tracing::warn!(%error, id, "an ask is not shown");
                        self.answer_named(&id, AskAnswer::Unshowable(error.to_string()));
                    }
                }
            }
            FieldNews::Answered { params } => match serde_json::from_str(params.text()) {
                Ok(answered) => self.ask_news(AskNews::Answered(answered)),
                Err(error) => tracing::warn!(%error, "it is unknown who answered"),
            },
            FieldNews::Withdrawn { id } => {
                if let Some(key) = key_of(&id) {
                    self.ask_news(AskNews::Withdrawn(key));
                }
            }
            FieldNews::Ran { number, outcome } => {
                self.command_is_over(number);
                match serde_json::from_str(outcome.text()) {
                    Ok(outcome) => self.show_command_outcome(Ok(outcome)),
                    Err(error) => tracing::warn!(%error, "the end of a command is unknown"),
                }
            }
            FieldNews::Stopped {
                agent,
                fence,
                has_turn,
            } => {
                let agent = agent_of(&agent);
                if agent.is_some() && self.selected_agent_id() == agent {
                    self.stopped(fence, has_turn);
                }
            }
            FieldNews::ShellRuns {
                id: _,
                agent,
                command: _,
                is_visible: _,
            } => {
                if let Some(chat) = agent_of(&agent).and_then(|agent| self.chat_of(agent)) {
                    self.chats[chat].settle_sent();
                }
            }
            FieldNews::ShellLost { .. } => {}
            FieldNews::WentBack { agent } => {
                if let Some(agent) = agent_of(&agent) {
                    self.went_back(agent);
                }
            }
        }
    }

    fn ask_news(&mut self, news: AskNews) {
        if let Some(outbox) = &mut self.queue.outbox {
            outbox.asks.push(news);
        }
    }

    /// The outcome of another one says nothing of whether the session ends.
    fn command_is_over(&mut self, number: u64) {
        if self.reset == Reset::Runs(number) {
            self.reset = Reset::None;
        }
    }

    fn takes_back(&mut self, agent: &str, messages: Vec<Message>, why: &Why) {
        // Of a command that gives its pictures back it says nothing.
        if *why != Why::Spare {
            messages
                .iter()
                .for_each(|it| self.command_is_over(it.number));
        }
        let agent = agent_of(agent);
        let chat = agent.and_then(|agent| self.chat_key(agent));
        // Each goes before what is there, but for those that were dropped.
        let is_below = *why == Why::Dropped;
        let messages: Vec<Message> = match is_below {
            true => messages,
            false => messages.into_iter().rev().collect(),
        };
        for Submission { text, images } in messages.into_iter().map(typed_of) {
            match why {
                Why::Refused(reason) => self.give_back_to(chat, text, images, reason),
                Why::Lost(_) => self.give_back_to(chat, text, images, WORKER_GONE),
                Why::Dropped => self.take_back_dropped(chat, Submission { text, images }),
                Why::Taken if chat == self.loaded_chat && self.input_box.is_empty() => {
                    self.show_typed(Submission { text, images });
                }
                Why::Taken => self.give_back_to(chat, text, images, TAKEN_BACK),
                Why::Spare => self.put_before(chat, String::new(), images),
                // The history has it.
                Why::Failed(reason) => {
                    self.put_before(chat, String::new(), images);
                    self.show_command_outcome(Err(reason.clone()));
                }
            }
        }
    }

    /// The drafts know what is on its way. Gives the chats whose drafts are others by that.
    fn tell_departed(&mut self) -> Vec<Option<AgentId>> {
        let main = self.chats[0].agent_id;
        let Some(outbox) = self.outbox() else {
            return Vec::new();
        };
        let departed = outbox.departed(|agent| agent_of(agent).filter(|_| agent_of(agent) != main));
        self.drafts.depart(departed).into_iter().collect()
    }

    /// Keeps every draft that is another one by what is on its way now.
    pub(super) fn keep_departed(&mut self) {
        for chat in self.tell_departed() {
            self.keep_draft_of(chat);
        }
        if let Some(outbox) = self.outbox() {
            outbox.flush();
        }
    }

    /// Whether a message is on its way that nobody has answered for.
    pub(crate) fn is_sending(&self) -> bool {
        !self.drafts.departed().is_empty()
    }

    /// Nobody waits for an answer any more. Puts what never reached the worker back in front of what is
    /// typed, and hands out what may have.
    pub(super) fn take_back_sent(&mut self) -> Vec<Sent> {
        self.follow_lines();
        self.follow_past_loop();
        let sent = self.drafts.departed().to_vec();
        if let Some(outbox) = self.outbox() {
            outbox.session.forgets_messages();
        }
        self.drafts.depart(Vec::new());
        let (unsent, delivered): (Vec<Sent>, Vec<Sent>) = sent
            .into_iter()
            .partition(|sent| sent.whereabouts == Whereabouts::Here);
        for sent in unsent.into_iter().rev() {
            self.put_before(sent.chat, sent.text, sent.pictures);
        }
        delivered
    }

    /// Runs a command of the user on {agent}, or on none. What comes of it is told later.
    pub(crate) fn run_command(
        &mut self,
        agent: Option<AgentId>,
        text: String,
        images: Vec<ImageSource>,
    ) {
        let Some(outbox) = self.outbox() else {
            self.reset = Reset::None;
            return;
        };
        let pictures = images.iter().map(picture_of).collect();
        let number = outbox.depart(images);
        let message = Message {
            number,
            text,
            pictures,
        };
        let agent = agent.map(|agent| agent.to_string()).unwrap_or_default();
        outbox.act(|session, turn, _| session.send(turn, &agent, message, false));
        outbox.flush();
        if self.reset == Reset::Sent {
            self.reset = Reset::Runs(number);
        }
        self.follow_outbox();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_ends_after_its_time_or_its_lines_and_always_comes_further() {
        let since = Instant::now();
        let late = since + TURN * 2;
        let mut room = Room::since(since);
        assert!(room.takes_more(late), "each turn does something");
        assert!(!room.takes_more(late));
        let mut room = Room::since(since);
        let taken = (0..=MOST_AT_ONCE).filter(|_| room.takes_more(since));
        assert_eq!(taken.count(), MOST_AT_ONCE);
    }
}
