//! A client that reads all that a session tells into types, for the tests of the worker. It has the same lines
//! as the outbox of makima's tabs, and nothing else.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard};

use futures_lite::future::{or, pending};
use makima_agent::AgentId;
use makima_agent::HistorySnapshot;
use makima_agent::calls::RunningCalls;
use makima_agent::journal::{JournalMessage, JournalReplica, ReplicaError, SessionJournalSnapshot};
use makima_agent::{Envelope, ImageSource};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::ask::AnswerKey;
use makima_protocol::input::{
    Admission, InputState, ShellCancel, ShellNews, ShellNewsParams, ShellParams,
};
use makima_protocol::method::{
    ANSWERED, ASK_WITHDRAWN, QUEUE_REMOVE, SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, read,
};
use makima_protocol::queue::{QueueEntryId, QueueRemoveParams, QueueRemoveResult};
use makima_protocol::rpc::{CodecError, INVALID_PARAMS, Message, Request, RequestId, RpcError};
use makima_protocol::session::SessionState;
use makima_storage::sessions::next_epoch;
use serde_json::{Value, from_value, json};

use super::asking::{Asking, Telling};
use super::asks::{AskAnswer, AskNews, asked};
use super::config::ShownConfig;
use super::convert::input::agent_input;
use super::event_reader::EventReader;
use super::passed::Passed;
use super::patience::{PATIENCE, Unanswered, wait};
use super::session::{CONNECTION_LOST, DRAFT_RECORD, SessionClient, WORKER_GONE};
use super::session_call::{CommandEvent, Prompt, Reply, SessionCall};
use super::state_reader::StateReader;
use super::{encode_error, encode_result};
use crate::orchestration::ModelListing;

/// What waited in a queue, and is the user's again.
#[derive(Debug, PartialEq)]
pub(super) struct Removed {
    pub(super) text: String,
    pub(super) images: Vec<ImageSource>,
}

impl Removed {
    pub(super) fn from_wire(removed: QueueRemoveResult) -> Option<Self> {
        let QueueRemoveResult { removed, images } = removed;
        let text = removed?.label().into_owned();
        let images = agent_input(images, None).map(|input| input.images);
        Some(Self {
            text,
            images: images.unwrap_or_default(),
        })
    }
}

/// What happens in a session, in order.
pub(super) enum SessionNews {
    Agent(Box<Envelope>),
    Ask(AskNews),
    Command(CommandEvent),
    /// The connection was lost and is back, and events in between were missed.
    Resumed(Box<RunningCalls>),
}

#[derive(Clone)]
pub(super) struct TypedClient {
    client: SessionClient,
    typed: Arc<Mutex<Typed>>,
}

#[derive(Default)]
struct Typed {
    state: StateReader,
    replica: JournalReplica,
    /// Why the last replay gave nothing.
    not_loaded: Option<String>,
    reader: EventReader,
    running: RunningCalls,
    news: VecDeque<SessionNews>,
    shell: VecDeque<ShellNewsParams>,
    /// The commands of the user that run.
    shells: HashSet<String>,
    has_changed: bool,
    /// The requests that this client did not answer yet.
    asks: HashMap<AnswerKey, RequestId>,
    /// The answers since the session last went on. One that was on its way when the connection was lost is
    /// given again.
    given: HashMap<AnswerKey, AskAnswer>,
    /// From a lost connection until the session goes on.
    parted: Option<Parted>,
}

#[derive(Default)]
struct Parted {
    asks: HashSet<AnswerKey>,
    /// Given already, for when the worker asks again.
    answers: HashMap<AnswerKey, AskAnswer>,
}

/// The history of `agent`, or of the root without one, up to `last`.
fn rewound(
    replica: &mut JournalReplica,
    agent: Option<AgentId>,
    last: Option<MakimaId>,
) -> HistorySnapshot {
    let projection = replica.projection().unwrap();
    let agent = agent.or_else(|| projection.root_agent_id());
    let history = agent.and_then(|agent| projection.histories.get(&agent));
    let mut history = history.cloned().unwrap_or_default();
    let kept = last.map_or(0, |last| {
        let end = history.ids.iter().rposition(|id| *id == last);
        end.map_or(history.ids.len(), |end| end + 1)
    });
    if kept < history.ids.len() {
        history.epoch = next_epoch();
        Arc::make_mut(&mut history.messages).truncate(kept);
        Arc::make_mut(&mut history.ids).truncate(kept);
    }
    history
}

fn encode_answer(id: RequestId, answer: AskAnswer) -> String {
    let line = match answer.into_result() {
        Ok(result) => encode_result(id, &result.parse::<Value>().unwrap()),
        Err((code, error)) => encode_error(id, RpcError::new(code, error)),
    };
    line.unwrap()
}

impl Typed {
    fn hear(&mut self, passed: Passed, client: &SessionClient) {
        match passed {
            Passed::Line(line) => self.line(&line, client),
            Passed::Event(params) => {
                let replica = &mut self.replica;
                let rewound = |agent, last| rewound(replica, agent, last);
                if let Some(envelope) = self.reader.read_with(*params, rewound).unwrap() {
                    let agent = envelope.subagent.as_ref().map(|it| it.agent_id);
                    self.running.observe(agent, &envelope.event);
                    self.news.push_back(SessionNews::Agent(Box::new(envelope)));
                }
            }
            Passed::Buffer(update) => {
                if let Some(resync) = self.reader.draw(*update) {
                    client.tell(resync);
                }
            }
            Passed::Command(event) => self.news.push_back(SessionNews::Command(*event)),
            Passed::Journal(message) => {
                self.has_changed |= matches!(&*message, JournalMessage::Live(record) if record["t"] != DRAFT_RECORD);
                let is_whole = matches!(*message, JournalMessage::CaughtUp(_));
                let error = self.replica.receive(*message).err();
                if is_whole {
                    self.has_changed = true;
                    self.not_loaded = error.map(|error| error.to_string());
                } else if error.is_some() {
                    client.mend();
                }
            }
            Passed::Lost => self.lost(),
            Passed::Resumed => self.resumed(),
            Passed::Drawn(_)
            | Passed::Login(_)
            | Passed::Completed(_)
            | Passed::CaughtUp
            | Passed::Back(_) => {}
        }
    }

    fn line(&mut self, line: &str, client: &SessionClient) {
        match Message::decode(line).unwrap() {
            Message::Request(request) => {
                let id = request.id.clone();
                if let Err(error) = self.asked(request, client) {
                    let error = RpcError::new(INVALID_PARAMS, error);
                    client.respond(encode_error(id, error).unwrap());
                }
            }
            Message::Notification(told) if told.method == SHELL_NEWS => {
                let news = read::<SHELL_NEWS>(told.params).unwrap();
                match news.news {
                    ShellNews::Done { .. } => self.shells.remove(&news.id),
                    _ => self.shells.insert(news.id.clone()),
                };
                self.shell.push_back(news);
            }
            Message::Notification(told) if told.method == ANSWERED => {
                // Told to those whose answer did not count, also when they gave one.
                let answered = read::<ANSWERED>(told.params).unwrap();
                let was_late = self.given.remove(&answered.ask).is_some();
                if self.asks.remove(&answered.ask).is_some() || was_late {
                    self.ask_news(AskNews::Answered(answered));
                }
            }
            Message::Notification(told) if told.method == ASK_WITHDRAWN => {
                let ask = read::<ASK_WITHDRAWN>(told.params).unwrap().ask;
                if self.asks.remove(&ask).is_some() {
                    self.ask_news(AskNews::Withdrawn(ask));
                }
            }
            Message::Notification(told) => {
                self.has_changed |= self.state.hears(&told.method, told.params);
            }
            _ => {}
        }
    }

    fn asked(&mut self, request: Request, client: &SessionClient) -> Result<(), String> {
        let ask = asked(&request.method, request.params).map_err(|error| error.to_string())?;
        let mut is_known = false;
        if let Some(parted) = &mut self.parted {
            is_known = parted.asks.remove(&ask.key);
            if let Some(answer) = parted.answers.remove(&ask.key) {
                client.respond(encode_answer(request.id, answer.clone()));
                self.given.insert(ask.key, answer);
                return Ok(());
            }
        }
        self.asks.insert(ask.key, request.id);
        if !is_known {
            self.ask_news(AskNews::Asked(Box::new(ask)));
        }
        Ok(())
    }

    fn ask_news(&mut self, news: AskNews) {
        self.news.push_back(SessionNews::Ask(news));
    }

    fn lost(&mut self) {
        self.state.lost();
        for id in self.shells.drain() {
            let news = ShellNews::Done {
                output: CONNECTION_LOST.into(),
                is_error: true,
            };
            let session_id = String::new();
            self.shell.push_back(ShellNewsParams {
                session_id,
                id,
                news,
            });
        }
        self.running = RunningCalls::default();
        let parted = self.parted.get_or_insert_default();
        parted.asks.extend(self.asks.drain().map(|(ask, _)| ask));
        parted.asks.extend(self.given.keys());
        parted.answers.extend(self.given.drain());
    }

    fn resumed(&mut self) {
        self.state.resumed();
        let Parted { asks, answers } = self.parted.take().unwrap_or_default();
        for ask in asks.into_iter().filter(|ask| !answers.contains_key(ask)) {
            self.ask_news(AskNews::Withdrawn(ask));
        }
        let running = Box::new(self.running.clone());
        self.news.push_back(SessionNews::Resumed(running));
        self.has_changed = true;
    }
}

impl From<SessionClient> for TypedClient {
    fn from(client: SessionClient) -> Self {
        Self {
            client,
            typed: Arc::default(),
        }
    }
}

impl Deref for TypedClient {
    type Target = SessionClient;

    fn deref(&self) -> &SessionClient {
        &self.client
    }
}

impl TypedClient {
    /// With all that came.
    fn typed(&self) -> MutexGuard<'_, Typed> {
        let mut typed = self.typed.lock_unpoisoned();
        while let Ok(passed) = self.client.try_line() {
            typed.hear(passed, &self.client);
        }
        typed
    }

    /// Waits for what `take` takes out of what comes. `None` once the worker let go of the session.
    async fn until<T>(&self, mut take: impl FnMut(&mut Typed) -> Option<T>) -> Option<T> {
        loop {
            if let Some(taken) = take(&mut self.typed()) {
                return Some(taken);
            }
            let passed = self.client.next_line().await;
            let mut typed = self.typed.lock_unpoisoned();
            match passed {
                Some(passed) => typed.hear(passed, &self.client),
                None => return take(&mut typed),
            }
        }
    }

    /// Goes on hearing until `done`, as a frontend does.
    pub(super) async fn hears_until<T>(&self, done: impl Future<Output = T>) -> T {
        let hears = async {
            let _ = self.until(|_| None::<()>).await;
            pending().await
        };
        or(done, hears).await
    }

    pub(super) async fn next(&self) -> Option<SessionNews> {
        self.until(|typed| typed.news.pop_front()).await
    }

    pub(super) fn try_next(&self) -> Option<SessionNews> {
        self.typed().news.pop_front()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.typed().news.is_empty()
    }

    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only tests of unix shells use it")
    )]
    pub(super) async fn next_shell(&self) -> Option<ShellNewsParams> {
        self.until(|typed| typed.shell.pop_front()).await
    }

    /// Whether something changed that no event tells of, since the last call.
    pub(super) fn take_changed(&self) -> bool {
        std::mem::take(&mut self.typed().has_changed)
    }

    pub(super) async fn changed(&self) {
        let changed = |typed: &mut Typed| std::mem::take(&mut typed.has_changed).then_some(());
        if self.until(changed).await.is_none() {
            pending::<()>().await;
        }
    }

    pub(super) fn projection(&self) -> Result<Arc<SessionJournalSnapshot>, ReplicaError> {
        let mut typed = self.typed();
        if let Some(error) = &typed.not_loaded {
            return Err(ReplicaError::NotLoaded(error.clone()));
        }
        typed.replica.projection()
    }

    pub(super) fn refresh(&self, shown: &mut Arc<SessionJournalSnapshot>) -> bool {
        self.typed().replica.refresh(shown).unwrap_or_else(|_| {
            self.client.mend();
            true
        })
    }

    pub(super) fn input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        self.typed().state.input(agent)
    }

    pub(super) fn config(&self, agent: AgentId) -> Option<Arc<ShownConfig>> {
        self.typed().state.config(agent)
    }

    pub(super) fn state(&self) -> Arc<SessionState> {
        self.typed().state.session()
    }

    pub(super) fn models(&self) -> Option<Arc<ModelListing>> {
        self.typed().state.models().cloned()
    }

    /// Nothing happens when the ask is over.
    pub(super) fn answer(&self, ask: AnswerKey, answer: AskAnswer) {
        let mut typed = self.typed();
        if let Some(id) = typed.asks.remove(&ask) {
            typed.given.insert(ask, answer.clone());
            self.client.respond(encode_answer(id, answer));
        } else if let Some(parted) = &mut typed.parted
            && parted.asks.contains(&ask)
        {
            parted.answers.insert(ask, answer);
        }
    }

    /// The request that asked {ask}, while this client has not answered it.
    pub(super) fn request_of(&self, ask: AnswerKey) -> Option<RequestId> {
        self.typed().asks.get(&ask).cloned()
    }

    /// Answers {request} whether or not the ask is over.
    pub(super) fn answer_request(&self, request: RequestId, answer: AskAnswer) {
        self.client.respond(encode_answer(request, answer));
    }

    pub(super) fn ask<T: 'static>(&self, asking: Asking<T>) -> Result<T, String> {
        smol::block_on(self.carry(asking))
    }

    /// Waits until the worker heard it.
    pub(super) fn told(&self, telling: Telling) -> Result<(), String> {
        self.tell(telling);
        self.ask(self.calls().sync())
    }

    /// Puts a record in its way that it decodes and cannot apply.
    pub(super) fn spoil_for_test(&self) {
        let nested = json!({ "t": "group", "records": [] });
        let record = json!({ "t": "group", "records": [nested] });
        let news = JournalMessage::Live(record);
        self.typed().replica.receive(news).unwrap();
    }

    // What a client of its own asks.

    /// Hands {prompt} to the worker, which takes it or says why not.
    pub(super) fn prompt(&self, prompt: Prompt) -> Result<Admission, Unanswered<Admission>> {
        let session_id = self.session_id().to_owned();
        self.outcome(|reply| SessionCall::prompt(session_id, prompt, reply), Ok)
    }

    /// Cuts {agent}'s own work, and answers the fence: every presentation up to
    /// it is cancelled. {displayed} is the last one shown.
    pub(super) fn cancel(&self, agent: AgentId, displayed: u64) -> Result<u64, Unanswered<u64>> {
        let (reply, answer) = flume::bounded(1);
        self.call(SessionCall::cancel(
            self.session_id().to_owned(),
            agent,
            displayed,
            reply,
        ));
        // A notification has no response that could fail, so wait for one
        // that comes after the outcome.
        let fence = move || {
            answer
                .try_recv()
                .unwrap_or_else(|_| Err(WORKER_GONE.into()))
        };
        let after = fence.clone();
        wait(self.sync(), PATIENCE, move |()| fence(), after)
    }

    /// Takes {entry} out of {agent}'s queue. `None` when it ran before.
    pub(super) fn remove_queued(
        &self,
        agent: AgentId,
        entry: QueueEntryId,
    ) -> Result<Option<Removed>, Unanswered<Option<Removed>>> {
        let params = QueueRemoveParams {
            session_id: self.session_id().to_owned(),
            agent,
            id: entry,
        };
        self.outcome(
            |reply| Ok(SessionCall::request(QUEUE_REMOVE, json!(params), reply)),
            |answer: Value| {
                let result = from_value(answer).map_err(|error| error.to_string())?;
                Ok(Removed::from_wire(result))
            },
        )
    }

    /// Runs {command} for the user where {agent} works. What it prints comes
    /// as news under {id}.
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only tests of unix shells use it")
    )]
    pub(super) fn run_shell(&self, agent: AgentId, id: String, command: String, visible: bool) {
        self.typed().shells.insert(id.clone());
        self.notify::<SHELL_RUN>(&ShellParams {
            session_id: self.session_id().to_owned(),
            agent,
            id,
            command,
            visible,
        });
    }

    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only tests of unix shells use it")
    )]
    pub(super) fn cancel_shell(&self, id: String) {
        let session_id = self.session_id().to_owned();
        self.notify::<SHELL_CANCEL>(&ShellCancel { session_id, id });
    }

    fn outcome<R: Send + 'static, T>(
        &self,
        call: impl FnOnce(Reply<R>) -> Result<SessionCall, CodecError>,
        read: impl Fn(R) -> Result<T, String> + Send + 'static,
    ) -> Result<T, Unanswered<T>> {
        let (reply, answer) = flume::bounded(1);
        self.call(call(reply));
        let gone = || Err(WORKER_GONE.into());
        wait(answer, PATIENCE, move |answer| read(answer?), gone)
    }
}
