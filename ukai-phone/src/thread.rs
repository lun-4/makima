//! A thread that is open: its journal, what happens right now, and everything that waits for an
//! answer. The link may go and come back. Until then the app keeps what it has.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    mem,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use flume::{Receiver, Sender};
use futures_lite::FutureExt;
use makima_domain::id::AgentId;
use makima_protocol::{
    acp::{
        CancelMeta, CancelParams, ContentBlock, PromptMeta, PromptParams, SESSION_CANCEL,
        SESSION_PROMPT, SESSION_REQUEST_PERMISSION,
    },
    command::{CommandNews, CommandOutcome, CommandRunParams},
    event::{SessionEvent, SessionEventParams},
    input::{AdmissionOutcome, InputState, TurnStatus},
    method::{
        ANSWERED, APPEARANCE, ASK_WITHDRAWN, AUTH_REQUIRED, COMMANDS_LIST, COMMANDS_NEWS,
        COMMANDS_RUN, JOURNAL, JOURNAL_SAVED, JOURNAL_START, Method, QUESTION, QUEUE_REMOVE,
        SESSION_ADMITTED, SESSION_EVENT, SESSION_INPUT, SESSION_SYNC, SUBSCRIBE, TOOL_BODY,
        TOOL_BUF, TOOL_BUF_RESYNC, TOOL_HEADERS, UI_ACTION, UNSUBSCRIBED, read,
    },
    queue::{
        FIELD_IN_USE, QueueEntry, QueueEntryId, QueueEntryKind, QueueRemoveParams,
        QueueRemoveResult, RAN_ALREADY,
    },
    rpc::{METHOD_NOT_FOUND, Message, Notification, Request, RequestId, Response, RpcError},
    subscribe::{SessionParams, SubscribeParams, SubscribeResult},
    tool::{
        Appearance, ToolBody, ToolBodyParams, ToolBufResync, ToolBufUpdate, ToolHeaders,
        ToolHeadersParams, ToolPart,
    },
    ui::{NoticeLevel, UiAction},
};
use serde_json::{Value, json};
use smol::Timer;
use ukai_protocol::{ThreadInfo, ask};

use crate::{
    api::{
        Ask, Contact, CoreError, Live, PermissionChoice, Queued, Sent, ThreadLink, ThreadListener,
        ThreadStatus,
    },
    asks::{answered, id_of, login, permission, permitted, question},
    calls::{Calls, plain},
    failure::Failure,
    hub::Hub,
    journal::{Change, Cursor, Journal, Outcome},
    phone::Phone,
    time::{Pauses, now_ms},
    wire::{self, Wire},
};

/// About as often as a screen is drawn.
const FRAME: Duration = Duration::from_millis(16);
/// A thread that was just started may not be in the list yet.
const LISTED_LIMIT: Duration = Duration::from_secs(2);
const GONE: &str = "the thread is not there any more";
const NOT_CONNECTED: &str = "not connected";
const OPENING: &str = "the thread is still being opened";
const READ_ONLY: &str = "the folder of the thread is gone, so nothing can run there";
const MAYBE_LOST: &str = "the link broke, and it may have arrived. Look before you send it again";
const NOT_HERE: &str = "a phone cannot do that";
const CLOSED_THERE: &str = "the thread was closed there";
const FAILED: &str = "failed";
/// What a worker folds of a call's output, by kind of tool. A phone opens a call to see all of it.
const TOOL_KINDS: [&str; 9] = [
    "bash",
    "code_execution",
    "task_spawn",
    "index",
    "grep",
    "read",
    "write",
    "web",
    "other",
];
/// Stands for what the agent wrote while the link was gone. A worker does not say it again.
const GAP: &str = "\n…\n";
const ALL_LINES: usize = 100_000;

pub(crate) enum Command {
    Send {
        id: u64,
        text: String,
    },
    Cancel,
    Unqueue {
        id: String,
        why: Removal,
    },
    Close,
    Permission {
        ask: String,
        choice: PermissionChoice,
    },
    Question {
        ask: String,
        answers: Option<Vec<Vec<String>>>,
    },
    Other {
        ask: String,
    },
    Body {
        call: String,
        reply: Sender<String>,
    },
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Removal {
    /// Its turn is stopped.
    Stopped,
    Deleted,
    Edited {
        is_written: bool,
    },
}

/// A thread that is open.
#[derive(uniffi::Object)]
pub struct ThreadHandle {
    commands: Sender<Command>,
    last_sent: AtomicU64,
}

impl ThreadHandle {
    pub(crate) fn new() -> (Self, Receiver<Command>) {
        let (commands, received) = flume::unbounded();
        let handle = Self {
            commands,
            last_sent: AtomicU64::new(0),
        };
        (handle, received)
    }

    fn command(&self, command: Command) {
        let _ = self.commands.send(command);
    }
}

#[uniffi::export]
impl ThreadHandle {
    /// Sends a message. [`ThreadListener::sent`] tells with this id what came of it.
    pub fn send(&self, text: String) -> u64 {
        let id = self.last_sent.fetch_add(1, Ordering::Relaxed) + 1;
        self.command(Command::Send { id, text });
        id
    }

    /// Stops the turn.
    pub fn cancel(&self) {
        self.command(Command::Cancel);
    }

    /// Deletes what waits. A notice tells when it went in before that.
    pub fn delete_queued(&self, id: String) {
        let why = Removal::Deleted;
        self.command(Command::Unqueue { id, why });
    }

    /// Takes a message that waits back into the field, by way of [`ThreadListener::unqueued`]. While
    /// something else `is_written` there, it stays where it is and a notice says so.
    pub fn edit_queued(&self, id: String, is_written: bool) {
        let why = Removal::Edited { is_written };
        self.command(Command::Unqueue { id, why });
    }

    /// Nobody looks at it any more. What was sent still goes out, and only that is told of.
    pub fn close(&self) {
        self.command(Command::Close);
    }

    pub fn answer_permission(&self, ask: String, choice: PermissionChoice) {
        self.command(Command::Permission { ask, choice });
    }

    /// With what was chosen or written for each question. Without answers it is dismissed.
    pub fn answer_question(&self, ask: String, answers: Option<Vec<Vec<String>>>) {
        self.command(Command::Question { ask, answers });
    }

    /// The user did what an [`Ask::Other`] says.
    pub fn answer_other(&self, ask: String) {
        self.command(Command::Other { ask });
    }

    /// All that a call shows, as plain text.
    pub async fn tool_body(&self, call: String) -> Result<String, CoreError> {
        let (reply, body) = flume::bounded(1);
        self.command(Command::Body { call, reply });
        let body = body.into_recv_async().await;
        body.map_err(|_| CoreError::NotConnected)
    }
}

/// What an answer of the worker is about.
enum Pending {
    Subscribe,
    Prompt,
    Run,
    /// The worker is past this request.
    Sync(i64),
    Headers,
    Body {
        call: String,
        reply: Sender<String>,
    },
    /// The text of what is to leave the queue.
    Unqueue {
        text: String,
        why: Removal,
    },
}

struct Waiting {
    request: RequestId,
    ask: Ask,
}

/// What the app was not told yet.
#[derive(Default)]
struct News {
    items: Option<usize>,
    live: bool,
    asks: bool,
    status: bool,
}

impl News {
    fn is_empty(&self) -> bool {
        self.items.is_none() && !self.live && !self.asks && !self.status
    }
}

pub(crate) struct Follower {
    hub: Arc<Hub>,
    id: String,
    listener: Arc<dyn ThreadListener>,
    commands: Receiver<Command>,
    is_closed: bool,
    journal: Journal,
    cursor: Cursor,
    calls: Calls,
    live: Live,
    /// The link was gone, and the agent may be in the middle of something.
    has_missed: bool,
    input: Option<InputState>,
    failure: Option<String>,
    waiting: Vec<Waiting>,
    /// Slash commands that the worker knows.
    slash: HashSet<String>,
    pending: HashMap<i64, Pending>,
    /// Messages that the worker did not confirm yet, by request.
    unconfirmed: BTreeMap<i64, (u64, String)>,
    /// Whether the worker takes messages: it refuses them before the subscription.
    is_open: bool,
    news: News,
    told_at: Option<Instant>,
    link: Option<ThreadLink>,
    lost_since: Option<u64>,
}

enum Happening {
    Command(Option<Command>),
    Heard(Message),
    Frame,
}

impl Follower {
    pub(crate) fn new(
        hub: Arc<Hub>,
        id: String,
        listener: Arc<dyn ThreadListener>,
        commands: Receiver<Command>,
    ) -> Self {
        Self {
            hub,
            id,
            listener,
            commands,
            is_closed: false,
            journal: Journal::default(),
            cursor: Cursor::default(),
            calls: Calls::default(),
            live: Live::default(),
            has_missed: false,
            input: None,
            failure: None,
            waiting: Vec::new(),
            slash: HashSet::new(),
            pending: HashMap::new(),
            unconfirmed: BTreeMap::new(),
            is_open: false,
            news: News::default(),
            told_at: None,
            link: None,
            lost_since: None,
        }
    }

    pub(crate) async fn run(mut self) {
        self.tell_link(ThreadLink::Opening);
        let mut pauses = Pauses::default();
        while !self.is_closed {
            let ended = self.follow().await;
            self.hang_up();
            if self.is_closed {
                return;
            }
            if self.lost_since.is_none() {
                pauses.worked();
            }
            if let Err(failure) = ended {
                self.tell_lost(self.hub.sentence(&failure));
                self.rest(pauses.next()).await;
            }
        }
    }

    /// Whatever was asked is void, and comes again. A message on its way may have arrived or not.
    fn hang_up(&mut self) {
        let was_open = mem::take(&mut self.is_open);
        for (_, (id, text)) in mem::take(&mut self.unconfirmed) {
            self.give_back(id, text, MAYBE_LOST.to_owned());
        }
        for (_, pending) in mem::take(&mut self.pending) {
            match pending {
                Pending::Body { call, reply } => {
                    let _ = reply.send(self.calls.text(&call, &self.journal));
                }
                // Twice is better than not at all. One that was to be deleted shows again if it is
                // still there.
                Pending::Unqueue { text, why } if why != Removal::Deleted => {
                    self.listener.unqueued(text);
                }
                _ => {}
            }
        }
        let had_asks = !mem::take(&mut self.waiting).is_empty();
        if was_open {
            self.news.asks |= had_asks;
            self.tell_news();
        } else if had_asks && !self.is_closed {
            // Of a replay that broke off, the app hears nothing: it keeps what it has.
            self.listener.asks(Vec::new());
        }
    }

    async fn rest(&mut self, pause: Duration) {
        let until = Instant::now() + pause;
        let mut timer = Timer::at(until);
        while !self.is_closed {
            let over = async {
                (&mut timer).await;
                None
            };
            match over.or(next_command(&self.commands)).await {
                Some(command) => self.command_offline(command, NOT_CONNECTED),
                None => return,
            }
        }
    }

    /// Does what can be done without a worker.
    fn command_offline(&mut self, command: Command, why: &str) {
        match command {
            Command::Send { id, text } => self.give_back(id, text, why.to_owned()),
            Command::Close => self.is_closed = true,
            Command::Body { call, reply } => {
                let _ = reply.send(self.calls.text(&call, &self.journal));
            }
            Command::Unqueue { .. } => self.notice(why.to_owned(), true),
            // The app hears by itself that nothing waits any more.
            Command::Cancel
            | Command::Permission { .. }
            | Command::Question { .. }
            | Command::Other { .. } => {}
        }
    }

    /// Until the link breaks, the folder is back or the app closed the thread.
    async fn follow(&mut self) -> Result<(), Failure> {
        let Some(info) = self.wait_until_reachable().await else {
            return Ok(());
        };
        let phone = self.hub.phone()?;
        if info.folder_missing {
            return self.read_only(&phone, &info).await;
        }
        let Some(mut wire) = self.open(&phone, &info).await? else {
            return Ok(());
        };
        let ended = self.converse(&mut wire).await;
        if ended.is_ok() {
            wire.close().await;
        }
        ended
    }

    /// `None` once the app closed the thread.
    async fn wait_until_reachable(&mut self) -> Option<ThreadInfo> {
        let mut unlisted_since = None;
        while !self.is_closed {
            let changes = self.hub.changes();
            let mut look_again = None;
            match self.hub.contact() {
                Some(Contact::Connected { .. }) => match self.hub.thread(&self.id) {
                    Some(info) if info.online => return Some(info),
                    Some(info) => {
                        let machine = self.hub.machine_name(&info.machine);
                        self.tell_lost(format!("{machine} is offline"));
                    }
                    None => {
                        let since = *unlisted_since.get_or_insert_with(Instant::now);
                        let limit = since + LISTED_LIMIT;
                        if Instant::now() < limit {
                            look_again = Some(limit);
                        } else {
                            self.tell_lost(GONE.to_owned());
                        }
                    }
                },
                Some(Contact::Lost { reason, .. } | Contact::Refused { reason }) => {
                    self.tell_lost(reason);
                }
                Some(Contact::Connecting) | None => {}
            }
            let again = async {
                match look_again {
                    Some(at) => Timer::at(at).await,
                    None => Timer::never().await,
                };
                None
            };
            let changed = async {
                changes.await;
                None
            };
            let command = changed.or(again).or(next_command(&self.commands)).await;
            if let Some(command) = command {
                self.command_offline(command, NOT_CONNECTED);
            }
        }
        None
    }

    /// Reads a thread without a worker of it, and waits until it can have one again.
    async fn read_only(&mut self, phone: &Arc<Phone>, info: &ThreadInfo) -> Result<(), Failure> {
        let reading = read_journal(Arc::clone(phone), info.machine.clone(), self.id.clone());
        let Some(journal) = self.unless_closed(reading).await? else {
            return Ok(());
        };
        self.journal = journal;
        self.cursor = Cursor::default();
        self.live = Live::default();
        self.input = None;
        self.news = News {
            items: Some(0),
            live: true,
            asks: false,
            status: true,
        };
        self.tell_news();
        self.lost_since = None;
        self.tell_link(ThreadLink::ReadOnly);
        while !self.is_closed {
            let changes = self.hub.changes();
            let is_back = |info: ThreadInfo| !info.folder_missing;
            if self.hub.thread(&self.id).is_none_or(is_back) {
                return Ok(());
            }
            let changed = async {
                changes.await;
                None
            };
            if let Some(command) = changed.or(next_command(&self.commands)).await {
                self.command_offline(command, READ_ONLY);
            }
        }
        Ok(())
    }

    /// `None` once the app closed the thread.
    async fn open(
        &mut self,
        phone: &Arc<Phone>,
        info: &ThreadInfo,
    ) -> Result<Option<Wire>, Failure> {
        let asked = ask::OpenThread {
            machine: info.machine.clone(),
            thread: self.id.clone(),
        };
        let phone = Arc::clone(phone);
        self.unless_closed(async move {
            let mut wire = Wire::open(&phone).await?;
            let id = wire.ask_daemon(asked).await?;
            // From here on the connection is one to the thread's worker.
            wire.answer::<()>(id).await?;
            wire.tell::<APPEARANCE>(&appearance()).await?;
            Ok(wire)
        })
        .await
    }

    /// Goes on listening to the app meanwhile. `None` once that closed the thread.
    async fn unless_closed<T>(
        &mut self,
        work: impl Future<Output = Result<T, Failure>>,
    ) -> Result<Option<T>, Failure> {
        let mut work = Box::pin(work);
        while !self.is_closed {
            let done = async { Ok((&mut work).await) };
            let command = async { Err(next_command(&self.commands).await) };
            match done.or(command).await {
                Ok(done) => return done.map(Some),
                Err(Some(command)) => self.command_offline(command, OPENING),
                Err(None) => {}
            }
        }
        Ok(None)
    }

    async fn converse(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        let after_ord = self.cursor.after();
        let subscribe = SubscribeParams {
            session_id: self.id.clone(),
            after_ord,
            log_version: after_ord.and(self.cursor.log_version),
            held: false,
        };
        let id = wire.ask::<SUBSCRIBE>(&subscribe).await?;
        self.pending.insert(id, Pending::Subscribe);
        while !self.is_closed || !self.unconfirmed.is_empty() {
            let frame = self.frame();
            let frame = async {
                match frame {
                    Some(at) => Timer::at(at).await,
                    None => Timer::never().await,
                };
                Ok(Happening::Frame)
            };
            let command = async { Ok(Happening::Command(next_command(&self.commands).await)) };
            let heard = async { wire.next().await.map(Happening::Heard) };
            match command.or(frame).or(heard).await? {
                Happening::Command(command) => {
                    if let Some(command) = command {
                        self.command(wire, command).await?;
                    }
                }
                Happening::Frame => self.tell_news(),
                Happening::Heard(message) => {
                    self.hear(wire, message).await?;
                    while let Some(message) = wire.next_heard() {
                        self.hear(wire, message).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// When the app is to hear what is new.
    fn frame(&self) -> Option<Instant> {
        if self.news.is_empty() || !self.is_open || self.is_closed {
            return None;
        }
        let now = Instant::now();
        Some(self.told_at.map_or(now, |told| told + FRAME))
    }

    fn tell_news(&mut self) {
        if self.is_closed {
            return;
        }
        let news = mem::take(&mut self.news);
        if let Some(from) = news.items {
            let items = self.calls.items(&self.journal, from);
            self.listener.items(from as u32, items);
        }
        if news.live {
            self.listener.live(self.live.clone());
        }
        if news.asks {
            let asks = self.waiting.iter().map(|waiting| waiting.ask.clone());
            self.listener.asks(asks.collect());
        }
        if news.status {
            self.listener.status(self.status());
        }
        self.told_at = Some(Instant::now());
    }

    fn status(&self) -> ThreadStatus {
        let input = self.input.as_ref();
        let queue = input.into_iter().flat_map(|input| {
            let listed = input.queue.iter().filter(|entry| entry.is_listed());
            listed.map(|entry| queued(entry, input.held))
        });
        ThreadStatus {
            working: input.is_some_and(|input| input.status != TurnStatus::Idle),
            queued: queue.collect(),
            failure: self.failure.clone(),
        }
    }

    fn tell_link(&mut self, link: ThreadLink) {
        if self.link.as_ref() != Some(&link) && !self.is_closed {
            self.link = Some(link.clone());
            self.listener.link(link);
        }
    }

    fn tell_lost(&mut self, reason: String) {
        let since_ms = *self.lost_since.get_or_insert_with(now_ms);
        self.tell_link(ThreadLink::Lost { since_ms, reason });
    }

    fn notice(&self, text: String, is_error: bool) {
        self.hub.notice(text, is_error, Some(self.id.clone()));
    }

    fn give_back(&self, id: u64, text: String, reason: String) {
        self.listener.sent(id, Sent::Returned { text, reason });
    }

    /// The worker has the message of this request.
    fn confirm(&mut self, request: i64) {
        if let Some((id, _)) = self.unconfirmed.remove(&request) {
            self.listener.sent(id, Sent::Taken);
        }
    }

    // What the app wants

    async fn command(&mut self, wire: &mut Wire, command: Command) -> Result<(), Failure> {
        if !self.is_open {
            self.command_offline(command, OPENING);
            return Ok(());
        }
        match command {
            Command::Send { id, text } => self.send(wire, id, text).await,
            Command::Close => {
                self.is_closed = true;
                Ok(())
            }
            Command::Cancel => {
                self.unqueue_all(wire).await?;
                let input = self.input.as_ref();
                let cancel = CancelParams {
                    session_id: self.id.clone(),
                    meta: CancelMeta {
                        agent: input.map(|input| input.agent),
                        displayed: input.map_or(0, |input| input.presentation),
                    },
                };
                wire.tell::<SESSION_CANCEL>(&cancel).await
            }
            Command::Unqueue {
                why: Removal::Edited { is_written: true },
                ..
            } => {
                self.notice(FIELD_IN_USE.to_owned(), false);
                Ok(())
            }
            Command::Unqueue { id, why } => {
                let mut queue = self.input.iter().flat_map(|input| &input.queue);
                let Some(entry) = queue.find(|entry| key(entry.id) == id).cloned() else {
                    self.notice(RAN_ALREADY.to_owned(), false);
                    return Ok(());
                };
                self.unqueue(wire, &entry, why).await
            }
            Command::Permission { ask, choice } => {
                let is_it = |ask: &Ask| matches!(ask, Ask::Permission { .. });
                match self.take_ask(&ask, is_it) {
                    Some(id) => {
                        let result = permitted(choice);
                        wire.reply::<SESSION_REQUEST_PERMISSION>(id, &result).await
                    }
                    None => Ok(()),
                }
            }
            Command::Question { ask, answers } => {
                let is_it = |ask: &Ask| matches!(ask, Ask::Question { .. });
                match self.take_ask(&ask, is_it) {
                    Some(id) => wire.reply::<QUESTION>(id, &answered(answers)).await,
                    None => Ok(()),
                }
            }
            Command::Other { ask } => {
                let is_it = |ask: &Ask| matches!(ask, Ask::Other { .. });
                match self.take_ask(&ask, is_it) {
                    Some(id) => wire.reply::<AUTH_REQUIRED>(id, &()).await,
                    None => Ok(()),
                }
            }
            Command::Body { call, reply } => {
                let params = ToolBodyParams {
                    id: call.clone(),
                    agent: self.agent(),
                    clicks: Vec::new(),
                };
                let id = wire.ask::<TOOL_BODY>(&params).await?;
                self.pending.insert(id, Pending::Body { call, reply });
                Ok(())
            }
        }
    }

    /// Whatever waits would end with the turn, and nobody would have it.
    async fn unqueue_all(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        let queue = self.input.as_ref().map(|input| input.queue.clone());
        // The newest first, as each text that comes back goes before the others.
        for entry in queue.unwrap_or_default().iter().rev() {
            if matches!(entry.kind, QueueEntryKind::Message { .. }) {
                self.unqueue(wire, entry, Removal::Stopped).await?;
            }
        }
        Ok(())
    }

    async fn unqueue(
        &mut self,
        wire: &mut Wire,
        entry: &QueueEntry,
        why: Removal,
    ) -> Result<(), Failure> {
        let Some(input) = &self.input else {
            return Ok(());
        };
        let remove = QueueRemoveParams {
            session_id: self.id.clone(),
            agent: input.agent,
            id: entry.id,
        };
        let id = wire.ask::<QUEUE_REMOVE>(&remove).await?;
        let text = entry.label().into_owned();
        self.pending.insert(id, Pending::Unqueue { text, why });
        Ok(())
    }

    fn agent(&self) -> Option<AgentId> {
        self.journal.root()?.parse().ok()
    }

    async fn send(&mut self, wire: &mut Wire, id: u64, text: String) -> Result<(), Failure> {
        self.failure = None;
        self.news.status = true;
        let input = vec![ContentBlock::Text { text: text.clone() }];
        let name = text
            .strip_prefix('/')
            .and_then(|text| text.split_whitespace().next());
        let is_slash = name.is_some_and(|name| self.slash.contains(name));
        let request = if is_slash {
            let run = CommandRunParams {
                session_id: self.id.clone(),
                agent: self.agent(),
                incarnation: None,
                input,
                shown: None,
            };
            wire.ask::<COMMANDS_RUN>(&run).await
        } else {
            let prompt = PromptParams {
                session_id: self.id.clone(),
                prompt: input,
                meta: PromptMeta::default(),
            };
            wire.ask::<SESSION_PROMPT>(&prompt).await
        };
        let request = match request {
            Ok(request) => request,
            Err(failure) => {
                self.give_back(id, text, MAYBE_LOST.to_owned());
                return Err(failure);
            }
        };
        self.unconfirmed.insert(request, (id, text));
        if !is_slash {
            self.pending.insert(request, Pending::Prompt);
            return Ok(());
        }
        self.pending.insert(request, Pending::Run);
        // The answer comes when the command ends. The worker takes one after the other, so once it
        // answers this it has the command, and needs nobody here to go on.
        let session = SessionParams {
            session_id: self.id.clone(),
        };
        let sync = wire.ask::<SESSION_SYNC>(&session).await?;
        self.pending.insert(sync, Pending::Sync(request));
        Ok(())
    }

    /// The request to answer, if that ask still waits. The first answer counts.
    fn take_ask(&mut self, id: &str, is_it: impl Fn(&Ask) -> bool) -> Option<RequestId> {
        let is_it = |waiting: &Waiting| waiting.ask.id() == id && is_it(&waiting.ask);
        let place = self.waiting.iter().position(is_it)?;
        self.news.asks = true;
        Some(self.waiting.remove(place).request)
    }

    // What the worker says

    async fn hear(&mut self, wire: &mut Wire, message: Message) -> Result<(), Failure> {
        match message {
            Message::Notification(notice) => self.hear_notice(wire, notice).await,
            Message::Request(request) => self.hear_question(wire, request).await,
            Message::Response(response) => self.hear_answer(wire, response).await,
        }
    }

    async fn hear_notice(&mut self, wire: &mut Wire, notice: Notification) -> Result<(), Failure> {
        let Notification { method, params, .. } = notice;
        match method.as_str() {
            JOURNAL_START => {
                let Some(start) = known::<JOURNAL_START>(params) else {
                    return Ok(());
                };
                self.cursor.started(start.after_ord);
                self.has_missed = start.after_ord.is_some() || self.live != Live::default();
                // The beginning of an answer is still good, unless its record comes now.
                if start.after_ord.is_none() {
                    self.journal = Journal::default();
                    self.news.items = Some(0);
                    self.clear_live();
                }
            }
            JOURNAL => {
                if let Some(event) = known::<JOURNAL>(params) {
                    self.cursor.received(event.ord, event.live);
                    let change = self.journal.apply(event.record);
                    // Whatever the agent says after a record that comes live begins here.
                    self.has_missed &= !self.is_open || change.from.is_none();
                    self.changed(change);
                }
            }
            JOURNAL_SAVED => {
                if let Some(saved) = known::<JOURNAL_SAVED>(params) {
                    self.cursor.saved(saved.ord);
                }
            }
            SESSION_EVENT => {
                if let Some(event) = known::<SESSION_EVENT>(params) {
                    self.happened(event);
                }
            }
            SESSION_INPUT => {
                if let Some(input) = known::<SESSION_INPUT>(params)
                    && self.is_root(&input.agent)
                {
                    if input.status == TurnStatus::Idle {
                        self.clear_live();
                    }
                    self.input = Some(input);
                    self.news.status = true;
                }
            }
            SESSION_ADMITTED => {
                // A refused one is answered with an error, and that gives the text back.
                if let Some(admitted) = known::<SESSION_ADMITTED>(params)
                    && let RequestId::Number(request) = admitted.request
                    && matches!(admitted.outcome, AdmissionOutcome::Admitted(_))
                {
                    self.confirm(request);
                }
            }
            ANSWERED => {
                if let Some(answered) = known::<ANSWERED>(params)
                    && self.take_ask(&id_of(&answered.ask), |_| true).is_some()
                {
                    self.notice(answered.to_string(), false);
                }
            }
            ASK_WITHDRAWN => {
                if let Some(withdrawn) = known::<ASK_WITHDRAWN>(params) {
                    self.take_ask(&id_of(&withdrawn.ask), |_| true);
                }
            }
            TOOL_BUF => {
                if let Some(update) = known::<TOOL_BUF>(params) {
                    self.hear_buffer(wire, update).await?;
                }
            }
            COMMANDS_LIST => {
                if let Some(list) = known::<COMMANDS_LIST>(params) {
                    let names = list.commands.into_iter();
                    let names = names.map(|info| info.name.trim_start_matches('/').to_owned());
                    self.slash = names.collect();
                }
            }
            COMMANDS_NEWS => match known::<COMMANDS_NEWS>(params).map(|news| news.news) {
                Some(CommandNews::Ran { outcome }) => self.ran(outcome),
                Some(CommandNews::Failed { message }) => self.notice(message, true),
                _ => {}
            },
            UI_ACTION => {
                if let Some(UiAction::Notice { text, level }) = known::<UI_ACTION>(params) {
                    self.notice(text, level == NoticeLevel::Error);
                }
            }
            UNSUBSCRIBED => return Err(Failure::Other(CLOSED_THERE.to_owned())),
            _ => {}
        }
        Ok(())
    }

    fn is_root(&self, agent: &AgentId) -> bool {
        let root = self.journal.root();
        root.is_none_or(|root| root == agent.to_string())
    }

    fn clear_live(&mut self) {
        if self.live != Live::default() {
            self.live = Live::default();
            self.news.live = true;
        }
    }

    fn changed(&mut self, change: Change) {
        self.news.items = self.news.items.into_iter().chain(change.from).min();
        // What was streamed is in the record now.
        if change.answered {
            self.clear_live();
        }
    }

    fn call_changed(&mut self, call: &str) {
        let from = self.journal.place(call);
        self.news.items = self.news.items.into_iter().chain(from).min();
    }

    async fn hear_buffer(&mut self, wire: &Wire, update: ToolBufUpdate) -> Result<(), Failure> {
        let is_ours = update.agent.is_none_or(|agent| self.is_root(&agent));
        if !is_ours || update.part != ToolPart::Body {
            return Ok(());
        }
        if let Err(error) = self.calls.update(update.id.clone(), &update.update) {
            tracing::debug!(%error, "a change of a call's output did not fit");
            let resync = ToolBufResync {
                session_id: self.id.clone(),
                id: update.id,
                agent: update.agent,
            };
            return wire.tell::<TOOL_BUF_RESYNC>(&resync).await;
        }
        self.call_changed(&update.id);
        Ok(())
    }

    fn happened(&mut self, params: SessionEventParams) {
        let is_ours = params.work.is_none_or(|work| self.is_root(&work.agent));
        if params.subagent.is_some() || !is_ours {
            return;
        }
        match params.event {
            SessionEvent::TextDelta { text } => {
                let gap = mem::take(&mut self.has_missed);
                self.live.text.push_str(if gap { GAP } else { "" });
                self.live.text.push_str(&text);
                self.live.retry = None;
                self.goes_on();
            }
            SessionEvent::ThinkingDelta { text } => {
                let gap = mem::take(&mut self.has_missed);
                self.live.thinking.push_str(if gap { GAP } else { "" });
                self.live.thinking.push_str(&text);
                self.live.retry = None;
                self.goes_on();
            }
            SessionEvent::Retry {
                attempt, message, ..
            } => {
                self.live.retry = Some(format!("{message}. Trying again ({attempt})."));
                self.goes_on();
            }
            SessionEvent::ToolPending { .. } | SessionEvent::CompactionStarted { .. } => {
                self.goes_on();
            }
            SessionEvent::ToolStart(started) => {
                let call = started.id.clone();
                self.calls
                    .started(started.id, started.summary, started.annotation);
                self.call_changed(&call);
            }
            SessionEvent::ToolOutput { id, content } => {
                self.calls.printed(id.clone(), content);
                self.call_changed(&id);
            }
            SessionEvent::LiveToolBuf { id, buffer } => {
                self.calls.shows(id.clone(), buffer);
                self.call_changed(&id);
            }
            SessionEvent::ToolDone(finished) | SessionEvent::BackgroundDone(finished) => {
                let call = finished.id.clone();
                self.calls.finished(finished);
                self.call_changed(&call);
            }
            SessionEvent::BackgroundLost { id, reason, .. } => {
                let outcome = Outcome {
                    content: format!("Background task lost: {reason}"),
                    is_error: true,
                };
                let change = self.journal.settle(id, outcome);
                self.changed(change);
            }
            SessionEvent::TurnComplete { .. } => self.clear_live(),
            SessionEvent::TurnOutcome { outcome } => {
                let is_failure = outcome["status"] == FAILED;
                let reason = outcome["failure"]["user_message"].as_str();
                self.failure = is_failure.then(|| reason.unwrap_or(FAILED).to_owned());
                self.news.status = true;
            }
            SessionEvent::CompactionDone {
                error: Some(error), ..
            } => {
                self.failure = Some(format!("The compaction failed: {error}"));
                self.news.status = true;
            }
            SessionEvent::ControlError { message } => self.notice(message, true),
            _ => {}
        }
    }

    /// The agent does something, so what failed before is past.
    fn goes_on(&mut self) {
        self.news.live = true;
        self.news.status |= self.failure.take().is_some();
    }

    async fn hear_question(&mut self, wire: &mut Wire, request: Request) -> Result<(), Failure> {
        let Request {
            id, method, params, ..
        } = request;
        let ask = match method.as_str() {
            SESSION_REQUEST_PERMISSION => {
                known::<SESSION_REQUEST_PERMISSION>(params).map(permission)
            }
            QUESTION => known::<QUESTION>(params).map(question),
            AUTH_REQUIRED => known::<AUTH_REQUIRED>(params).map(|params| {
                let info = self.hub.thread(&self.id);
                let machine = info.map(|info| info.machine).unwrap_or_default();
                login(params, &self.hub.machine_name(&machine))
            }),
            _ => None,
        };
        let Some(ask) = ask else {
            let error = RpcError::new(METHOD_NOT_FOUND, NOT_HERE);
            return wire.refuse(id, error).await;
        };
        self.waiting.retain(|other| other.ask.id() != ask.id());
        self.waiting.push(Waiting { request: id, ask });
        self.news.asks = true;
        Ok(())
    }

    fn ran(&self, outcome: CommandOutcome) {
        match outcome {
            CommandOutcome::Text { text } => self.notice(text, false),
            CommandOutcome::Aside { .. } => self.notice(NOT_HERE.to_owned(), true),
            CommandOutcome::Completed | CommandOutcome::Prompted { .. } => {}
        }
    }

    async fn hear_answer(&mut self, wire: &mut Wire, response: Response) -> Result<(), Failure> {
        let Some(RequestId::Number(id)) = response.id else {
            return Ok(());
        };
        let Some(pending) = self.pending.remove(&id) else {
            return Ok(());
        };
        match pending {
            Pending::Subscribe => {
                let subscribed: SubscribeResult = response.into_result()?;
                self.opened(wire, subscribed).await?;
            }
            // It is answered when the turn ends.
            Pending::Prompt => match response.into_result::<Value>() {
                Ok(_) => self.confirm(id),
                Err(error) => {
                    if let Some((sent, text)) = self.unconfirmed.remove(&id) {
                        self.give_back(sent, text, error.message);
                    } else if self.failure.is_none() {
                        self.failure = Some(error.message);
                        self.news.status = true;
                    }
                }
            },
            Pending::Run => match response.into_result::<CommandOutcome>() {
                Ok(outcome) => {
                    self.confirm(id);
                    self.ran(outcome);
                }
                Err(error) => match self.unconfirmed.remove(&id) {
                    Some((sent, text)) => self.give_back(sent, text, error.message),
                    None => self.notice(error.message, true),
                },
            },
            Pending::Sync(request) => self.confirm(request),
            Pending::Unqueue { text, why } => {
                let answer = response.into_result::<QueueRemoveResult>();
                match (answer.map(|answer| answer.removed.is_some()), why) {
                    (Ok(true), Removal::Deleted) => {}
                    (Ok(true), Removal::Edited { .. } | Removal::Stopped) => {
                        self.listener.unqueued(text)
                    }
                    // What the agent has already is stopped with its turn.
                    (Ok(false), Removal::Stopped) => {}
                    (Ok(false), Removal::Deleted | Removal::Edited { .. }) => {
                        self.notice(RAN_ALREADY.to_owned(), false);
                    }
                    (Err(error), Removal::Stopped) => {
                        tracing::debug!(%error, "a message stays in the queue");
                    }
                    (Err(error), Removal::Deleted | Removal::Edited { .. }) => {
                        self.notice(error.message, true);
                    }
                }
            }
            Pending::Headers => {
                let headers: Result<ToolHeaders, _> = response.into_result();
                for header in headers.unwrap_or_default().headers {
                    let call = header.id.clone();
                    self.calls.headed(header);
                    self.call_changed(&call);
                }
            }
            Pending::Body { call, reply } => {
                let body: Result<ToolBody, _> = response.into_result();
                let drawn = body
                    .ok()
                    .and_then(|body| body.body)
                    .map(|body| plain(&body));
                let drawn = drawn.filter(|text| !text.trim().is_empty());
                let text = drawn.unwrap_or_else(|| self.calls.text(&call, &self.journal));
                let _ = reply.send(text);
            }
        }
        Ok(())
    }

    /// Everything that was there is here, so the app hears of it at once.
    async fn opened(&mut self, wire: &mut Wire, how: SubscribeResult) -> Result<(), Failure> {
        self.cursor.caught_up(how.log_version, how.next_ord);
        self.is_open = true;
        self.lost_since = None;
        self.tell_news();
        self.tell_link(ThreadLink::Ready);
        let ids = self.calls.without_header(&self.journal);
        if !ids.is_empty() {
            let params = ToolHeadersParams {
                session_id: self.id.clone(),
                ids: Some(ids),
            };
            let id = wire.ask::<TOOL_HEADERS>(&params).await?;
            self.pending.insert(id, Pending::Headers);
        }
        Ok(())
    }
}

fn key(id: QueueEntryId) -> String {
    match id {
        QueueEntryId::Submission(id) => format!("message {id}"),
        QueueEntryId::Operation(id) => format!("operation {id}"),
    }
}

fn queued(entry: &QueueEntry, held: bool) -> Queued {
    Queued {
        id: key(entry.id),
        text: entry.label().into_owned(),
        images: match entry.kind {
            QueueEntryKind::Message { images, .. } => images as u32,
            QueueEntryKind::Compact { .. } => 0,
        },
        waits: entry.waits(held).map(str::to_owned),
    }
}

/// An app that dropped the handle closed the thread too.
async fn next_command(commands: &Receiver<Command>) -> Option<Command> {
    Some(commands.recv_async().await.unwrap_or(Command::Close))
}

/// `None` for what this app does not understand.
fn known<M: Method>(params: Value) -> Option<M::Params> {
    match read::<M>(params) {
        Ok(params) => Some(params),
        Err(error) => {
            tracing::debug!(%error, method = M::NAME, "a message of the worker is unknown");
            None
        }
    }
}

/// Bodies come as plain text, so no colour matters.
fn appearance() -> Appearance {
    Appearance {
        syntax: json!({ "name": null, "author": null, "settings": {}, "scopes": [] }),
        colors: BTreeMap::new(),
        output_lines: TOOL_KINDS.map(|kind| (kind.to_owned(), ALL_LINES)).into(),
    }
}

async fn read_journal(
    phone: Arc<Phone>,
    machine: String,
    thread: String,
) -> Result<Journal, Failure> {
    let mut journal = Journal::default();
    let mut after_ord = None;
    loop {
        let asked = ask::ReadThread {
            machine: machine.clone(),
            thread: thread.clone(),
            after_ord,
        };
        let page = wire::ask(&phone, asked).await?;
        let Some((last, _)) = page.records.last() else {
            return Ok(journal);
        };
        after_ord = Some(*last);
        for (_, record) in &page.records {
            match serde_json::from_str(record) {
                Ok(record) => {
                    journal.apply(record);
                }
                Err(error) => tracing::debug!(%error, "a stored record does not decode"),
            }
        }
        if !page.more {
            return Ok(journal);
        }
    }
}
