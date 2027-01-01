//! The client's side: rebuilds each [`UiAction`] with buffers and channels of
//! its own, and sends back what the UI does with them.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::convert::Infallible;
use std::mem;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use makima_agent::journal::Cursor;
use makima_domain::id::MakimaId;
use makima_protocol::method::{
    self, BAR, COMMANDS_LIST, EDITOR_SAVE, HINTS, JOURNAL, JOURNAL_START, KEYMAPS, MCP_LIST,
    MODES_LIST, Mark, Route, SESSION_ACTIVATE, SESSION_SYNC, SPLASH_UPDATE, STORAGE, SUBSCRIBE,
    SYNC, TOAST, TOOL_CLICK, TOOL_REDRAWN, UI_ACTION, UNSUBSCRIBE, UNSUBSCRIBED, WIN_COMMAND,
    WIN_EVENT, WIN_OPEN, WIN_RESYNC, WIN_UPDATE, WORKER_NOTICE, notice, read,
};
use makima_protocol::mode::ModeList;
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, INVALID_REQUEST, Message, Notification, Outline,
    Request, RequestId, Response, RpcError, method_of,
};
use makima_protocol::session::{SESSION_REFUSED_CODE, SessionReply};
use makima_protocol::subscribe::{JournalEvent, SessionParams, SubscribeParams};
use makima_protocol::ui;
use makima_protocol::window::{
    WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowOpen, WindowResync,
    WindowUpdate,
};
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use smol::Timer;
use smol::future::{or, pending};

use super::asks::is_ask;
use super::call::{Answer, ClickedChats, HostRequest};
use super::convert::command::menu;
use super::convert::{list_picker, stored_prompts, win_command, wire_event};
use super::editor_copy::{self, EditorCopy};
use super::link::{Outbound, Peer};
use super::passed::{asked_by, is_passed};
use super::port::{CallInbox, LuaPort, PortMessage};
use super::session::{SessionReceiver, Subscribing, named_session};
use super::session_call::{Outgoing, Reply, SessionCall};
use super::shown::ShownBuffer;
use super::socket::{DialError, Dialer};
use super::splash::SplashReceiver;
use super::surface::Surfaces;
use super::{Tasks, encode_error, encode_result, next_done, unknown_method};
use crate::command_menu::MenuSource;
use crate::published::Published;
use crate::{UiAction, WinCommand, WinEvent};

/// What an editor exits with that could not be started.
pub(super) const EDITOR_FAILED: i32 = -1;
/// An editor that returns faster than anybody reads may not have waited.
const AT_ONCE: Duration = Duration::from_secs(2);
/// Looking at a copy costs one `stat`.
const LOOKS_EVERY: Duration = Duration::from_secs(2);
/// As many as the worker knows.
const MOST_LATE: usize = 32;
pub(super) const TOO_LARGE: &str = "too large to send";
const NO_COPY: &str = "no local copy to edit";
/// Before each attempt to get back to a worker. The frontend waits meanwhile,
/// so it gives up after a few seconds.
const REDIAL_DELAYS: [Duration; 7] = [
    Duration::ZERO,
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1600),
    Duration::from_millis(3200),
];

/// Bytes per second. Over a slower link a large message may count as lost.
const SLOWEST_LINK: f64 = 65_536.0;

const NO_SIGN_OF_LIFE: &str = "it does not answer";
const HUNG_UP: &str = "the connection was lost";

pub(super) struct Client {
    worker: Peer,
    /// Gets back to a worker behind a socket.
    dialer: Option<Arc<Dialer>>,
    /// Since when an answer is due from a worker behind a passage without a
    /// word from it.
    silent: Option<Silent>,
    /// When the slowest link has brought the worker all that was sent. What is
    /// written to the socket may still wait in buffers on the way.
    delivered: Cell<Instant>,
    /// See [`WireLimits::silence`](super::socket::WireLimits::silence).
    patience: Duration,
    /// The longest line that the worker reads. A longer one would end the
    /// connection.
    frame_bytes: usize,
    /// Since the worker last had everything again.
    redials: usize,
    ui: flume::Sender<UiAction>,
    /// Closes when the frontend is gone.
    detached: flume::Receiver<Infallible>,
    windows: HashMap<WindowId, ShownWindow>,
    last_window: u64,
    splash: SplashReceiver,
    tasks: Tasks<TaskDone>,
    /// What the UI reads, which this client alone writes.
    surfaces: Surfaces,
    modes: Arc<Published<ModeList>>,
    calls: CallInbox,
    clicked: ClickedChats,
    last_request: i64,
    pending: HashMap<RequestId, Answer>,
    subscribing: HashMap<RequestId, (u64, Reply<()>)>,
    /// By session id, with the number of the subscription that feeds it.
    sessions: HashMap<String, (u64, SessionReceiver)>,
    /// The open requests in lines that the clients of sessions wrote themselves.
    passed: HashSet<RequestId>,
    /// The session that each of its open requests is about.
    session_requests: HashMap<RequestId, String>,
    /// What a worker that comes back has to hear again, by method.
    kept: BTreeMap<&'static str, String>,
    resuming: HashMap<RequestId, Resuming>,
    /// Edits that the worker is to save, by request.
    saving: HashMap<RequestId, Edit>,
    /// Edits that go out again once the worker is back.
    unsaved: Vec<Edit>,
    /// Copies that their editors may still write into.
    late: Vec<(MakimaId, Arc<EditorCopy>)>,
    /// When such copies are looked at next.
    looks_at: Instant,
    /// Counts the connections, as a request is only answered over its own.
    link: u64,
    /// The sessions whose agents this client let run.
    activated: HashSet<String>,
}

/// A line of a journal, with the record as it came.
#[derive(Deserialize)]
struct JournalLine<'a> {
    #[serde(borrow)]
    params: JournalEvent<&'a RawValue>,
}

#[derive(Clone, Copy)]
struct Silent {
    since: Instant,
    /// It was asked for a sign of life.
    asked: bool,
    /// See [`Peer::received`].
    received: u64,
}

/// What came of an attempt to get back to a worker.
enum Dialed {
    Done(Result<Peer, DialError>),
    /// Made while the worker is away.
    Call(PortMessage),
    /// Trying again is no use.
    Over,
}

/// What a request after a lost connection was for.
enum Resuming {
    Subscribed(String),
    /// The session's stream sent all it had by then.
    Settled(String),
    /// So did the worker.
    Everything,
}

struct ShownWindow {
    /// Tells it apart from an earlier one with the same id.
    opened: u64,
    shown: ShownBuffer,
    commands: flume::Sender<WinCommand>,
}

enum TaskDone {
    Edited(Edit),
    /// The answer to a request that came over this connection.
    Answered {
        link: u64,
        line: Result<String, CodecError>,
    },
    WindowClosed(WindowId, u64),
}

enum Wake {
    Line(String),
    Task(TaskDone),
    Port(PortMessage),
    Detached,
    Disconnected,
    Silent,
    /// It is time to look at the copies that may still change.
    Look,
    PortClosed,
}

/// What the user made of a file of the worker.
struct Edit {
    id: MakimaId,
    copy: Arc<EditorCopy>,
    /// `None` when the user changed nothing.
    changed: Option<String>,
    /// `None` for what was written after the editor returned.
    asked: Option<AskedEdit>,
}

struct AskedEdit {
    exit_code: i32,
    opened: Instant,
    /// Asked for the editor, over that connection.
    request: RequestId,
    link: u64,
}

impl Client {
    pub(super) fn new(
        worker: Peer,
        dialer: Option<Dialer>,
        ui: flume::Sender<UiAction>,
        detached: flume::Receiver<Infallible>,
    ) -> Self {
        Self {
            worker,
            patience: dialer
                .as_ref()
                .map_or(Duration::MAX, |dialer| dialer.limits.silence),
            frame_bytes: dialer
                .as_ref()
                .map_or(usize::MAX, |dialer| dialer.limits.frame_bytes),
            dialer: dialer.map(Arc::new),
            silent: None,
            delivered: Cell::new(Instant::now()),
            redials: 0,
            ui,
            detached,
            windows: HashMap::new(),
            last_window: 0,
            splash: SplashReceiver::default(),
            tasks: Tasks::new(),
            surfaces: Surfaces::empty(),
            modes: Arc::default(),
            calls: CallInbox::new(),
            clicked: ClickedChats::default(),
            last_request: 0,
            pending: HashMap::new(),
            subscribing: HashMap::new(),
            sessions: HashMap::new(),
            passed: HashSet::new(),
            session_requests: HashMap::new(),
            kept: BTreeMap::new(),
            resuming: HashMap::new(),
            saving: HashMap::new(),
            unsaved: Vec::new(),
            late: Vec::new(),
            looks_at: Instant::now(),
            link: 0,
            activated: HashSet::new(),
        }
    }

    pub(super) fn surfaces(&self) -> Surfaces {
        self.surfaces.clone()
    }

    pub(super) fn port(&self) -> LuaPort {
        self.calls.port(Arc::clone(&self.modes))
    }

    /// Returns once the client has everything that the worker shows a new one.
    pub(super) async fn catch_up(&mut self) -> Result<(), CodecError> {
        let (reply, caught_up) = flume::bounded(1);
        self.request(HostRequest::sync::<SYNC>(&(), reply)?)?;
        while let Err(flume::TryRecvError::Empty) = caught_up.try_recv() {
            let Some(line) = self.worker.lines.next().await else {
                return Ok(());
            };
            self.on_line(&line).await?;
        }
        Ok(())
    }

    pub(super) async fn serve(mut self) {
        loop {
            let wake = self.next_wake().await;
            let heard = matches!(wake, Wake::Line(_));
            let handled = match wake {
                Wake::Line(line) => self.on_line(&line).await,
                Wake::Port(message) => self.on_port_message(message),
                Wake::Detached => return self.leave().await,
                Wake::Task(TaskDone::Answered { link, line }) => line.map(|line| {
                    // Another worker may be there now, with a request of the same number.
                    if link == self.link {
                        self.send(line);
                    } else {
                        tracing::debug!(link, "an answer for a connection that is gone");
                    }
                }),
                Wake::Task(TaskDone::Edited(edit)) => self.save_edit(edit),
                Wake::Task(TaskDone::WindowClosed(win, opened)) => {
                    self.windows
                        .retain(|id, window| *id != win || window.opened != opened);
                    Ok(())
                }
                Wake::Disconnected => {
                    if !self.reconnect(HUNG_UP).await {
                        return;
                    }
                    self.resume()
                }
                Wake::Silent if self.is_receiving() => {
                    self.listen(false);
                    Ok(())
                }
                Wake::Silent if self.silent.is_some_and(|silent| silent.asked) => {
                    if !self.reconnect(NO_SIGN_OF_LIFE).await {
                        return;
                    }
                    self.resume()
                }
                Wake::Silent => self.ask_for_a_sign(),
                Wake::Look => self.look(),
                Wake::PortClosed => return,
            };
            if let Err(error) = handled {
                tracing::error!(%error, "worker protocol failed, leaving the worker");
                return;
            }
            self.mind_silence(heard);
        }
    }

    /// Sends the last calls, and waits until they are out.
    async fn leave(mut self) {
        if let Err(error) = self.flush_calls() {
            tracing::error!(%error, "last calls did not encode");
        }
        self.worker.out.close();
        if let Some(sent) = &self.worker.sent {
            let _ = sent.recv_async().await;
        }
    }

    fn listen(&mut self, asked: bool) {
        self.silent = Some(Silent {
            since: Instant::now(),
            asked,
            received: self.worker.received.load(Ordering::Relaxed),
        });
    }

    /// A part of a long line came since the client began to listen.
    fn is_receiving(&self) -> bool {
        let received = self.worker.received.load(Ordering::Relaxed);
        self.silent
            .is_some_and(|silent| silent.received != received)
    }

    fn ask_for_a_sign(&mut self) -> Result<(), CodecError> {
        self.listen(true);
        let (reply, _) = flume::bounded(1);
        self.request(HostRequest::sync::<SYNC>(&(), reply)?)
    }

    /// Starts or stops waiting for a word from a worker behind a passage.
    /// {heard} of it just now.
    fn mind_silence(&mut self, heard: bool) {
        let is_due = !(self.pending.is_empty()
            && self.subscribing.is_empty()
            && self.session_requests.is_empty()
            && self.passed.is_empty()
            && self.saving.is_empty()
            && self.resuming.is_empty());
        let minds = self
            .dialer
            .as_ref()
            .is_some_and(|dialer| dialer.is_passage());
        if !(minds && is_due) {
            self.silent = None;
        } else if heard || self.silent.is_none() {
            self.listen(false);
        }
    }

    /// Fails what the lost worker was to answer.
    fn fail_requests(&mut self) {
        self.pending.clear();
        // Whoever subscribes learns that it failed.
        for (_, (failed, _)) in self.subscribing.drain() {
            self.sessions
                .retain(|_, (subscription, _)| *subscription != failed);
        }
        self.session_requests.clear();
        self.passed.clear();
        self.resuming.clear();
        self.unsaved
            .extend(self.saving.drain().map(|(_, edit)| edit));
        for (_, receiver) in self.sessions.values_mut() {
            receiver.disconnected();
        }
    }

    /// Does what a call can do without the worker, and fails the rest of it.
    fn on_call_while_away(&mut self, message: PortMessage) {
        // What it sends goes nowhere.
        if let Err(error) = self.on_port_message(message) {
            tracing::error!(%error, "a call did not encode");
        }
        self.fail_requests();
    }

    /// Fails what the lost worker was to answer, and gets back to it. False
    /// when that is no use, or the frontend is gone meanwhile.
    async fn reconnect(&mut self, reason: &str) -> bool {
        let Some(dialer) = self.dialer.clone() else {
            return false;
        };
        tracing::warn!(reason, "the connection to the worker is lost");
        self.silent = None;
        self.link += 1;
        self.worker.out.close();
        self.fail_requests();
        for (_, window) in self.windows.drain() {
            let _ = window.commands.send(WinCommand::Close);
        }
        let last = REDIAL_DELAYS.last().filter(|_| dialer.is_passage());
        while let Some(delay) = REDIAL_DELAYS.get(self.redials).or(last) {
            self.redials += 1;
            let mut dialing = pin!(async {
                Timer::after(*delay).await;
                dialer.dial().await
            });
            let dialed = loop {
                let over = or(
                    async {
                        let _ = self.detached.recv_async().await;
                        Dialed::Over
                    },
                    async {
                        dialer.gone().await;
                        tracing::error!("the worker's process ended");
                        Dialed::Over
                    },
                );
                let call = async {
                    if !dialer.is_passage() {
                        return pending().await;
                    }
                    let call = self.calls.next().await;
                    call.map_or(Dialed::Over, Dialed::Call)
                };
                let dialed = async { Dialed::Done(dialing.as_mut().await) };
                let next = or(over, or(dialed, call)).await;
                match next {
                    Dialed::Call(message) => self.on_call_while_away(message),
                    Dialed::Done(dialed) => break Some(dialed),
                    Dialed::Over => break None,
                }
            };
            match dialed {
                Some(Ok(worker)) => {
                    tracing::info!(attempt = self.redials, "connected to the worker again");
                    self.worker = worker;
                    self.delivered.set(Instant::now());
                    return true;
                }
                Some(Err(error @ DialError::Refused(_))) => {
                    tracing::error!(%error, "leaving the worker");
                    return false;
                }
                Some(Err(error)) => {
                    tracing::warn!(%error, attempt = self.redials, "the worker is not back yet");
                }
                None => return false,
            }
        }
        tracing::error!("the worker did not come back, leaving it");
        false
    }

    /// Tells a worker that is back what it forgot, and goes on with every
    /// session where its records ended.
    fn resume(&mut self) -> Result<(), CodecError> {
        for line in self.kept.values() {
            self.send(line.clone());
        }
        if let Some(line) = self.splash.show_again()? {
            self.send(line);
        }
        let sessions: Vec<_> = self
            .sessions
            .iter()
            .map(|(session, (_, receiver))| {
                receiver.reconnected(self.link);
                (session.clone(), receiver.cursor(), receiver.is_held())
            })
            .collect();
        for (session_id, cursor, held) in sessions {
            let id = self.next_request();
            let line = encode_subscribe(id.clone(), session_id.clone(), cursor, held)?;
            self.resuming
                .insert(id, Resuming::Subscribed(session_id.clone()));
            self.send(line);
            // The first one may be lost, and a second one does nothing.
            if self.activated.contains(&session_id) {
                let session_id = session_id.clone();
                self.send(notice::<SESSION_ACTIVATE>(&SessionParams { session_id })?);
            }
            let id = self.next_request();
            let line = encode_sync(id.clone(), session_id.clone())?;
            self.resuming.insert(id, Resuming::Settled(session_id));
            self.send(line);
        }
        for edit in mem::take(&mut self.unsaved) {
            self.save_edit(edit)?;
        }
        let id = self.next_request();
        let line = Message::Request(Request::new(id.clone(), SYNC, &())?).encode()?;
        self.resuming.insert(id, Resuming::Everything);
        self.send(line);
        Ok(())
    }

    fn on_resumed(&mut self, resuming: Resuming, response: Response) {
        match resuming {
            Resuming::Subscribed(session) => {
                let Some((_, receiver)) = self.sessions.get_mut(&session) else {
                    return;
                };
                match response.into_result() {
                    Ok(head) => receiver.caught_up(head),
                    Err(error) => {
                        tracing::warn!(%error, session, "a session does not go on");
                        self.end_session(&session);
                    }
                }
            }
            Resuming::Settled(session) => {
                if let Some((_, receiver)) = self.sessions.get_mut(&session) {
                    receiver.resumed();
                }
            }
            Resuming::Everything => {}
        }
        if self.resuming.is_empty() {
            self.redials = 0;
        }
    }

    /// The frontend learns of it from the end of the session's events.
    fn end_session(&mut self, session_id: &str) {
        self.sessions.remove(session_id);
        self.activated.remove(session_id);
        self.session_requests
            .retain(|_, session| session != session_id);
    }

    async fn next_wake(&mut self) -> Wake {
        let (silent, patience) = (self.silent, self.patience);
        let may_change = !self.late.is_empty() || editor_copy::has_abandoned();
        let looks_at = self.looks_at.max(Instant::now());
        let looks_at = may_change.then_some(looks_at);
        let delivered = self.delivered.get();
        let Self {
            worker,
            detached,
            tasks,
            calls,
            ..
        } = self;
        or(
            async {
                match detached.recv_async().await {
                    Ok(never) => match never {},
                    Err(_) => Wake::Detached,
                }
            },
            or(
                async {
                    worker
                        .lines
                        .next()
                        .await
                        .map_or(Wake::Disconnected, Wake::Line)
                },
                or(
                    async { Wake::Task(next_done(tasks).await) },
                    or(
                        async { calls.next().await.map_or(Wake::PortClosed, Wake::Port) },
                        or(
                            async {
                                let Some(silent) = silent else {
                                    return pending().await;
                                };
                                Timer::at(silent.since.max(delivered) + patience).await;
                                Wake::Silent
                            },
                            async {
                                let Some(looks_at) = looks_at else {
                                    return pending().await;
                                };
                                Timer::at(looks_at).await;
                                Wake::Look
                            },
                        ),
                    ),
                ),
            ),
        )
        .await
    }

    /// Sends the request {id}, whose answer somebody waits for by now.
    fn send_request(&mut self, id: RequestId, line: String) {
        let bytes = line.len();
        if bytes <= self.frame_bytes {
            return self.send(line);
        }
        let error = self.too_large(bytes);
        self.on_response(Response::error(Some(id), error));
    }

    /// A worker that is gone shows up as the end of its lines.
    fn send(&self, line: String) {
        if line.len() > self.frame_bytes {
            tracing::error!(bytes = line.len(), limit = self.frame_bytes, "{TOO_LARGE}");
            return;
        }
        let takes = Duration::from_secs_f64(line.len() as f64 / SLOWEST_LINK);
        self.delivered
            .set(self.delivered.get().max(Instant::now()) + takes);
        self.worker.out.send(line);
    }

    /// An action the UI is not there to take is dropped with its channels,
    /// which answers its request.
    fn show(&self, action: UiAction) {
        let _ = self.ui.send(action);
    }

    fn on_port_message(&mut self, message: PortMessage) -> Result<(), CodecError> {
        match message {
            PortMessage::Tell(told) => {
                if told.method == SESSION_ACTIVATE
                    && let Some(session) = named_session(&told.params)
                {
                    self.activated.insert(session.to_owned());
                }
                let method = method::find(&told.method).filter(|method| method.is(Mark::Kept));
                let line = Message::Notification(told).encode()?;
                if let Some(method) = method.filter(|_| self.dialer.is_some()) {
                    self.kept.insert(method.name, line.clone());
                }
                self.send(line);
            }
            PortMessage::Click { click, sink } => {
                self.clicked.clicked(click.agent, sink);
                self.send(notice::<TOOL_CLICK>(&click)?);
            }
            PortMessage::Request(request) => self.request(request)?,
            PortMessage::Splash(call) => {
                if let Some(line) = self.splash.call(call)? {
                    self.send(line);
                }
            }
            PortMessage::Subscribe(subscribing) => self.subscribe(*subscribing)?,
            PortMessage::Session {
                session_id,
                subscription,
                call,
            } => {
                let current = self.sessions.get(&session_id);
                if current.is_some_and(|(current, _)| *current == subscription) {
                    self.call_session(&session_id, call)?;
                }
            }
            PortMessage::Write {
                session_id,
                subscription,
                link,
                line,
            } => {
                let current = self.sessions.get(&session_id);
                let is_current = current.is_some_and(|(current, _)| *current == subscription);
                if is_current && link == self.link {
                    self.pass_on(line)?;
                } else {
                    tracing::debug!(session_id, link, "a line for a connection that is gone");
                }
            }
            PortMessage::Respond(line) => self.send(line),
            PortMessage::Unsubscribe {
                session_id,
                subscription,
            } => {
                if self
                    .sessions
                    .get(&session_id)
                    .is_some_and(|(current, _)| *current == subscription)
                {
                    self.end_session(&session_id);
                    self.send(notice::<UNSUBSCRIBE>(&SessionParams { session_id })?);
                }
            }
        }
        Ok(())
    }

    /// Sends {line}, which the client of a session wrote.
    fn pass_on(&mut self, line: String) -> Result<(), CodecError> {
        #[derive(Deserialize)]
        struct Asking {
            id: Option<RequestId>,
            method: Option<IgnoredAny>,
        }
        let asking: Asking = serde_json::from_str(&line)?;
        let Some(id) = asking.id.filter(|_| asking.method.is_some()) else {
            self.send(line);
            return Ok(());
        };
        if line.len() <= self.frame_bytes {
            self.passed.insert(id);
            self.send(line);
            return Ok(());
        }
        let error = self.too_large(line.len());
        self.pass_answer(&id, &encode_error(id.clone(), error)?);
        Ok(())
    }

    /// Hands the answer {line} to the client that asked for it.
    fn pass_answer(&mut self, id: &RequestId, line: &str) {
        self.passed.remove(id);
        let asker = asked_by(id);
        let mut sessions = self.sessions.values_mut();
        if let Some((_, receiver)) = sessions.find(|(subscription, _)| Some(*subscription) == asker)
        {
            receiver.pass(line);
        }
    }

    fn too_large(&self, bytes: usize) -> RpcError {
        let limit = self.frame_bytes;
        let error = format!("{TOO_LARGE}: {bytes} bytes, and the limit is {limit}");
        RpcError::new(INVALID_REQUEST, error)
    }

    fn request(&mut self, request: HostRequest) -> Result<(), CodecError> {
        let HostRequest {
            method,
            params,
            answer,
        } = request;
        let id = self.next_request();
        let line = Message::Request(Request::new(id.clone(), method, &params)?).encode()?;
        self.pending.insert(id.clone(), answer);
        self.send_request(id, line);
        Ok(())
    }

    fn next_request(&mut self) -> RequestId {
        self.last_request += 1;
        RequestId::Number(self.last_request)
    }

    fn subscribe(&mut self, subscribing: Subscribing) -> Result<(), CodecError> {
        let Subscribing {
            session_id,
            subscription,
            receiver,
            reply,
        } = subscribing;
        let id = self.next_request();
        let line = encode_subscribe(id.clone(), session_id.clone(), None, false)?;
        self.subscribing.insert(id, (subscription, reply));
        if self.link != 0 {
            // Whoever writes lines has to name it, and only hears of those that come from now on.
            receiver.reconnected(self.link);
        }
        self.sessions.insert(session_id, (subscription, receiver));
        self.send(line);
        Ok(())
    }

    /// {bytes} long.
    fn on_session_notification(
        &mut self,
        method: &str,
        params: Value,
        bytes: usize,
    ) -> Result<(), CodecError> {
        let session = params["session_id"].as_str();
        let Some((_, receiver)) = session.and_then(|session| self.sessions.get_mut(session)) else {
            return Ok(());
        };
        receiver.on_notification(method, params, bytes)
    }

    fn call_session(&mut self, session: &str, call: SessionCall) -> Result<(), CodecError> {
        let id = self.next_request();
        let Some((_, receiver)) = self.sessions.get_mut(session) else {
            return Ok(());
        };
        let Outgoing { line, answered } = receiver.open_call(id.clone(), call)?;
        if answered {
            self.session_requests.insert(id.clone(), session.to_owned());
            self.send_request(id, line);
        } else {
            self.send(line);
        }
        Ok(())
    }

    /// An ask that this client cannot show waits for another one.
    fn on_ask(&mut self, request: Request) -> Result<(), CodecError> {
        let id = request.id.clone();
        let session = named_session(&request.params).map(str::to_owned);
        let asked = match session.and_then(|session| self.sessions.get(&session)) {
            Some((_, receiver)) => receiver.asked(request),
            None => Err(RpcError::no_client_attached()),
        };
        if let Err(error) = asked {
            tracing::warn!(%error, "an ask is not shown");
            self.send(encode_error(id, error)?);
        }
        Ok(())
    }

    fn on_response(&mut self, response: Response) {
        let Some(id) = &response.id else {
            return tracing::warn!("response to no request");
        };
        if let Some(resuming) = self.resuming.remove(id) {
            self.on_resumed(resuming, response);
        } else if let Some(session) = self.session_requests.remove(id) {
            if let Some((_, receiver)) = self.sessions.get_mut(&session) {
                receiver.on_response(response);
            }
        } else if let Some(edit) = self.saving.remove(id) {
            self.on_saved(edit, response);
        } else if let Some((subscription, reply)) = self.subscribing.remove(id) {
            let head = response.into_result().map_err(|error| error.message);
            // Somebody may have subscribed to the same session after that.
            let is_ours = |(current, _): &(u64, SessionReceiver)| *current == subscription;
            // Its lines end, so whoever hears them stops.
            if head.is_err() {
                self.sessions.retain(|_, session| !is_ours(session));
            }
            let receiver = self.sessions.values_mut().find(|session| is_ours(session));
            let _ = reply.send(head.map(|head| {
                if let Some((_, receiver)) = receiver {
                    receiver.caught_up(head);
                }
            }));
        } else if let Some(answer) = self.pending.remove(id) {
            answer(response.into_result());
        } else {
            tracing::warn!(?id, "response to no open request");
        }
    }

    /// The frontend may report how it ended right before it goes, and plugins
    /// still hear of it.
    fn flush_calls(&mut self) -> Result<(), CodecError> {
        let last: Vec<PortMessage> = self.calls.close().collect();
        last.into_iter()
            .try_for_each(|message| self.on_port_message(message))
    }

    /// The other sessions go on. The client of the session reads deeper than this one, so it gets the line,
    /// and whoever waits for an answer gets one.
    fn on_unreadable(&mut self, line: &str, error: &CodecError) -> Result<(), CodecError> {
        let outline = Outline::of(line).unwrap_or_default();
        let method = outline.method.as_deref();
        tracing::error!(%error, method, bytes = line.len(), "a line of the worker is not read");
        let session = outline
            .session_id()
            .filter(|_| method.is_some_and(is_passed));
        let receiver = session.and_then(|session| self.sessions.get_mut(session));
        match (receiver, outline.id, method) {
            (Some((_, receiver)), _, Some(_)) => receiver.pass(line),
            (None, Some(id), Some(_)) => {
                let error = RpcError::new(INVALID_PARAMS, error.to_string());
                self.send(encode_error(id, error)?);
            }
            (_, Some(id), None) if asked_by(&id).is_some() => self.pass_answer(&id, line),
            (_, Some(id), None) => {
                let error = RpcError::new(INTERNAL_ERROR, error.to_string());
                self.on_response(Response::error(Some(id), error));
            }
            (_, None, _) => {}
        }
        Ok(())
    }

    async fn on_line(&mut self, line: &str) -> Result<(), CodecError> {
        // The session reads the record, so nothing here builds it.
        if method_of(line) == Some(JOURNAL)
            && let Ok(JournalLine { params }) = serde_json::from_str(line)
        {
            self.on_journal_line(params, line);
            return Ok(());
        }
        let message = match Message::decode(line) {
            Ok(message) => message,
            Err(error) => return self.on_unreadable(line, &error),
        };
        match message {
            Message::Notification(notification) => {
                let method = notification.method.clone();
                let session = named_session(&notification.params);
                let session = session.filter(|_| is_passed(&method)).map(str::to_owned);
                #[cfg(debug_assertions)]
                if let Some((_, receiver)) = session.as_ref().and_then(|it| self.sessions.get(it)) {
                    receiver.holds(true);
                }
                let handled = self.on_notification(notification, line.len());
                let session = session.and_then(|session| self.sessions.get_mut(&session));
                if let Some((_, receiver)) = session {
                    receiver.pass(line);
                    #[cfg(debug_assertions)]
                    receiver.holds(false);
                }
                match handled {
                    // Without its beginning nothing of a session can be read.
                    Err(error) if method != JOURNAL_START => {
                        tracing::warn!(%error, method, "skipped what the worker told");
                        Ok(())
                    }
                    handled => handled,
                }
            }
            Message::Request(request) => {
                let id = request.id.clone();
                let session = named_session(&request.params);
                let session = session.filter(|_| is_passed(&request.method));
                if let Some((_, receiver)) =
                    session.and_then(|session| self.sessions.get_mut(session))
                {
                    receiver.pass(line);
                }
                match self.on_request(request).await {
                    Err(error) => {
                        tracing::warn!(%error, "refused what the worker asked");
                        let error = RpcError::new(INVALID_PARAMS, error.to_string());
                        self.send(encode_error(id, error)?);
                        Ok(())
                    }
                    Ok(()) => Ok(()),
                }
            }
            Message::Response(response) => {
                match response.id.clone().filter(|id| asked_by(id).is_some()) {
                    Some(id) => self.pass_answer(&id, line),
                    None => self.on_response(response),
                }
                Ok(())
            }
        }
    }

    fn on_journal_line(&mut self, event: JournalEvent<&RawValue>, line: &str) {
        let Some((_, receiver)) = self.sessions.get_mut(&event.session_id) else {
            return;
        };
        #[cfg(debug_assertions)]
        receiver.holds(true);
        receiver.recorded(event, line.len());
        receiver.pass(line);
        #[cfg(debug_assertions)]
        receiver.holds(false);
    }

    fn on_notification(
        &mut self,
        notification: Notification,
        bytes: usize,
    ) -> Result<(), CodecError> {
        let Notification { method, params, .. } = notification;
        match method.as_str() {
            BAR => {
                let bars = read::<BAR>(params)?;
                self.surfaces.bars.0.store(bars.into());
            }
            TOAST => {
                let toasts = read::<TOAST>(params)?;
                self.surfaces.toasts.snapshot.store(toasts.into());
            }
            KEYMAPS => {
                let keymaps = read::<KEYMAPS>(params)?;
                self.surfaces.keymaps.0.store(keymaps.into());
            }
            HINTS => {
                let hints = read::<HINTS>(params)?;
                self.surfaces.hints.0.store(hints.into());
            }
            MODES_LIST => self.modes.store(read::<MODES_LIST>(params)?),
            MCP_LIST => self.surfaces.mcp.0.store(read::<MCP_LIST>(params)?),
            STORAGE => self.show(UiAction::Storage(read::<STORAGE>(params)?)),
            WORKER_NOTICE => self.show(UiAction::WorkerNotice(read::<WORKER_NOTICE>(params)?)),
            COMMANDS_LIST => {
                if let MenuSource::Sent(commands) = &self.surfaces.commands.0 {
                    commands.store(menu(read::<COMMANDS_LIST>(params)?));
                }
            }
            TOOL_REDRAWN => self.clicked.redrawn(read::<TOOL_REDRAWN>(params)?),
            SPLASH_UPDATE => {
                if let Some(line) = self.splash.receive(read::<SPLASH_UPDATE>(params)?)? {
                    self.send(line);
                }
            }
            WIN_OPEN => self.open_window(read::<WIN_OPEN>(params)?),
            WIN_UPDATE => self.update_window(read::<WIN_UPDATE>(params)?)?,
            WIN_COMMAND => {
                let WindowCommandParams { win, command } = read::<WIN_COMMAND>(params)?;
                if let Some(window) = self.windows.get(&win)
                    && let Some(command) = win_command(command)
                {
                    let _ = window.commands.send(command);
                }
            }
            UNSUBSCRIBED => {
                let SessionParams { session_id } = read::<UNSUBSCRIBED>(params)?;
                self.end_session(&session_id);
            }
            UI_ACTION => match read::<UI_ACTION>(params)? {
                ui::UiAction::Notice { text, level } => self.show(UiAction::Notice {
                    text,
                    level: level.into(),
                }),
                ui::UiAction::SetWindowTitle { title } => {
                    self.show(UiAction::SetWindowTitle(title));
                }
                ui::UiAction::FocusAgent { agent } => self.show(UiAction::FocusAgent(agent)),
                ui::UiAction::PromptRemoved { id } => self.show(UiAction::PromptRemoved(id)),
                ui::UiAction::MessageLabelChanged { label } => {
                    self.show(UiAction::MessageLabelChanged(label.into()));
                }
                ui::UiAction::Builtin {
                    asker,
                    action,
                    anchor,
                } => self.show(UiAction::Builtin {
                    asker,
                    action: action.into(),
                    anchor,
                }),
                action @ (ui::UiAction::WinRestView { .. }
                | ui::UiAction::WinSaveView
                | ui::UiAction::OpenListPicker(_)
                | ui::UiAction::OpenEditor(_)
                | ui::UiAction::EditInPlace { .. }
                | ui::UiAction::RecallPrompt { .. }
                | ui::UiAction::Session { .. }) => {
                    tracing::warn!(?action, "action needs a request to answer");
                }
            },
            name => match method::find(name).map(|method| method.route) {
                Some(Route::FromSession) => {
                    return self.on_session_notification(name, params, bytes);
                }
                _ => tracing::warn!(%method, "unknown worker notification"),
            },
        }
        Ok(())
    }

    async fn on_request(&mut self, request: Request) -> Result<(), CodecError> {
        if is_ask(&request.method) {
            return self.on_ask(request);
        }
        let Request {
            id, method, params, ..
        } = request;
        if method != UI_ACTION {
            self.send(encode_error(id, unknown_method(&method))?);
            return Ok(());
        }
        match read::<UI_ACTION>(params)? {
            ui::UiAction::WinRestView { scroll_top } => {
                self.show(UiAction::WinRestView { scroll_top });
                self.send(encode_result(id, &())?);
            }
            ui::UiAction::RecallPrompt {
                session_id,
                agent,
                id: prompt,
                listed,
            } => {
                let (reply_tx, reply) = flume::bounded(1);
                self.show(UiAction::RecallPrompt {
                    session_id,
                    agent,
                    id: prompt,
                    listed: stored_prompts(listed),
                    reply_tx,
                });
                self.answer(id, reply, |recalled| {
                    recalled.map_err(|error| RpcError::new(INTERNAL_ERROR, error))
                });
            }
            ui::UiAction::WinSaveView => {
                let (reply_tx, reply) = flume::bounded(1);
                self.show(UiAction::WinSaveView { reply_tx });
                self.answer(id, reply, |view| Ok(ui::WinView::from(view)));
            }
            ui::UiAction::OpenListPicker(picker) => {
                let (reply_tx, reply) = flume::bounded(1);
                let asker = picker.asker;
                let (id_in_lua, items, config) = list_picker(picker);
                self.show(UiAction::OpenListPicker {
                    asker,
                    id: id_in_lua,
                    items,
                    config,
                    reply_tx,
                });
                self.answer(id, reply, |result| Ok(ui::PickerResult::from(result)));
            }
            ui::UiAction::Session { request } => {
                let (reply_tx, reply) = flume::bounded(1);
                self.show(UiAction::Session {
                    req: request.into(),
                    reply_tx,
                });
                self.answer(id, reply, |reply| {
                    reply
                        .map(SessionReply)
                        .map_err(|error| RpcError::new(SESSION_REFUSED_CODE, error))
                });
            }
            ui::UiAction::OpenEditor(editor) => self.open_editor(id, editor).await?,
            ui::UiAction::EditInPlace { session_id, path } => {
                let (reply_tx, reply) = flume::bounded(1);
                self.show(UiAction::EditCopy {
                    session_id,
                    path: path.into(),
                    copy: None,
                    reply_tx,
                });
                self.answer(id, reply, |exit_code| Ok(ui::EditorResult { exit_code }));
            }
            action @ (ui::UiAction::Notice { .. }
            | ui::UiAction::SetWindowTitle { .. }
            | ui::UiAction::PromptRemoved { .. }
            | ui::UiAction::FocusAgent { .. }
            | ui::UiAction::MessageLabelChanged { .. }
            | ui::UiAction::Builtin { .. }) => {
                tracing::warn!(?action, "action has no answer");
                self.send(encode_error(id, unknown_method(&method))?);
            }
        }
        Ok(())
    }

    /// Answers request {id} once the UI replies, or with "no client" once the
    /// UI dropped the reply channel.
    fn answer<T: 'static, R: Serialize>(
        &self,
        id: RequestId,
        reply: flume::Receiver<T>,
        convert: impl FnOnce(T) -> Result<R, RpcError> + 'static,
    ) {
        let link = self.link;
        self.tasks.push(Box::pin(async move {
            let result = match reply.recv_async().await {
                Ok(reply) => convert(reply),
                Err(_) => Err(RpcError::no_client_attached()),
            };
            answered(id, link, result)
        }));
    }

    /// The UI edits a copy, because the file is the worker's.
    async fn open_editor(
        &mut self,
        id: RequestId,
        editor: ui::OpenEditor,
    ) -> Result<(), CodecError> {
        let (session_id, edit) = (editor.session_id, editor.edit);
        let ui = self.ui.clone();
        let copy = match smol::unblock(move || EditorCopy::create(editor, ui)).await {
            Ok(copy) => copy,
            Err(error) => {
                let error = RpcError::new(INTERNAL_ERROR, format!("{NO_COPY}: {error}"));
                self.send(encode_error(id, error)?);
                return Ok(());
            }
        };
        let copy = Arc::new(copy);
        let (reply_tx, reply) = flume::bounded(1);
        self.show(UiAction::EditCopy {
            session_id,
            path: copy.path().to_owned(),
            copy: Some(Arc::clone(&copy)),
            reply_tx,
        });
        let link = self.link;
        let opened = Instant::now();
        self.tasks.push(Box::pin(async move {
            let Ok(exit_code) = reply.recv_async().await else {
                return answered(id, link, Err::<(), _>(RpcError::no_client_attached()));
            };
            let read = Arc::clone(&copy);
            let changed = smol::unblock(move || read.changed()).await;
            TaskDone::Edited(Edit {
                id: edit,
                copy,
                changed,
                asked: Some(AskedEdit {
                    exit_code,
                    opened,
                    request: id,
                    link,
                }),
            })
        }));
        Ok(())
    }

    /// Has the worker save what the user made of its file. The copy stays until
    /// it did.
    fn save_edit(&mut self, edit: Edit) -> Result<(), CodecError> {
        let Some(content) = &edit.changed else {
            if let Some(asked) = &edit.asked {
                let at_once = asked.opened.elapsed() < AT_ONCE;
                if asked.exit_code == 0 && edit.copy.stays(at_once) {
                    self.watch(edit.id, Arc::clone(&edit.copy));
                }
                self.end_edit(asked, asked.exit_code)?;
            }
            return Ok(());
        };
        let save = ui::EditorSave {
            edit: edit.id,
            content: content.clone(),
        };
        let id = self.next_request();
        let line = Message::Request(Request::new(id.clone(), EDITOR_SAVE, &save)?).encode()?;
        self.saving.insert(id.clone(), edit);
        self.send_request(id, line);
        Ok(())
    }

    /// An editor that returned may go on in a window of its own.
    fn watch(&mut self, edit: MakimaId, copy: Arc<EditorCopy>) {
        if self.late.is_empty() {
            self.looks_at = Instant::now() + LOOKS_EVERY;
        }
        if self.late.len() == MOST_LATE {
            self.late.remove(0);
        }
        self.late.push((edit, copy));
    }

    /// Has the worker save what was written after editors returned.
    fn look(&mut self) -> Result<(), CodecError> {
        self.looks_at = Instant::now() + LOOKS_EVERY;
        editor_copy::tell_abandoned(&self.ui);
        let written: Vec<_> = self
            .late
            .extract_if(.., |(_, copy)| copy.has_news())
            .collect();
        for (id, copy) in written {
            let changed = copy.changed();
            if changed.is_none() {
                self.late.push((id, copy));
                continue;
            }
            self.save_edit(Edit {
                id,
                copy,
                changed,
                asked: None,
            })?;
        }
        Ok(())
    }

    fn on_saved(&mut self, edit: Edit, response: Response) {
        let Edit {
            id,
            copy,
            changed,
            asked,
        } = edit;
        let saved = response.into_result::<()>();
        let is_saved = saved.is_ok();
        if let Err(error) = saved {
            copy.refused(error.message);
        }
        let Some(asked) = asked else {
            if let Some(text) = changed.filter(|_| is_saved) {
                copy.saved_late(text);
                self.watch(id, copy);
            }
            return;
        };
        if is_saved {
            copy.saved();
        }
        let exit_code = if is_saved {
            asked.exit_code
        } else {
            EDITOR_FAILED
        };
        if let Err(error) = self.end_edit(&asked, exit_code) {
            tracing::error!(%error, "the end of an edit did not encode");
        }
    }

    /// Answers the request for an editor, unless another connection brought it:
    /// nobody waits for it any more.
    fn end_edit(&self, asked: &AskedEdit, exit_code: i32) -> Result<(), CodecError> {
        if asked.link == self.link {
            let result = ui::EditorResult { exit_code };
            self.send(encode_result(asked.request.clone(), &result)?);
        }
        Ok(())
    }

    fn open_window(&mut self, open: WindowOpen) {
        let WindowOpen {
            asker,
            win,
            config,
            focus,
            buffer,
            sized_by: _,
            size: _,
        } = open;
        let shown = ShownBuffer::new(&buffer);
        let buf = shown.lines();
        let (event_tx, events) = flume::unbounded();
        let (commands, cmd_rx) = flume::unbounded();
        self.last_window += 1;
        let opened = self.last_window;
        self.windows.insert(
            win,
            ShownWindow {
                opened,
                shown,
                commands,
            },
        );
        self.show(UiAction::OpenWin {
            asker,
            buf,
            config: config.into(),
            focus,
            event_tx,
            cmd_rx,
        });
        self.tasks.push(Box::pin(forward_events(
            win,
            opened,
            events,
            self.worker.out.clone(),
        )));
    }

    fn update_window(&mut self, params: WindowUpdate) -> Result<(), CodecError> {
        let WindowUpdate { win, update } = params;
        let Some(window) = self.windows.get_mut(&win) else {
            return Ok(());
        };
        if let Err(error) = window.shown.update(update) {
            tracing::warn!(%error, ?win, "asking for a fresh snapshot");
            let resync = notice::<WIN_RESYNC>(&WindowResync { win })?;
            self.send(resync);
        }
        Ok(())
    }
}

fn encode_subscribe(
    id: RequestId,
    session_id: String,
    cursor: Option<Cursor>,
    held: bool,
) -> Result<String, CodecError> {
    let params = SubscribeParams {
        session_id,
        after_ord: cursor.map(|cursor| cursor.after_ord),
        log_version: cursor.and_then(|cursor| cursor.log_version),
        held,
    };
    Message::Request(Request::new(id, SUBSCRIBE, &params)?).encode()
}

fn encode_sync(id: RequestId, session_id: String) -> Result<String, CodecError> {
    Message::Request(Request::new(
        id,
        SESSION_SYNC,
        &SessionParams { session_id },
    )?)
    .encode()
}

fn answered(id: RequestId, link: u64, result: Result<impl Serialize, RpcError>) -> TaskDone {
    let line = match result {
        Ok(result) => encode_result(id, &result),
        Err(error) => encode_error(id, error),
    };
    TaskDone::Answered { link, line }
}

/// Ends with a close event in any case, so the worker lets go of the window
/// even when the UI dropped it without a word.
async fn forward_events(
    win: WindowId,
    opened: u64,
    events: flume::Receiver<WinEvent>,
    out: Outbound,
) -> TaskDone {
    loop {
        let event = events.recv_async().await.unwrap_or(WinEvent::Close);
        let Some(event) = wire_event(event) else {
            continue;
        };
        let closed = event == WindowEvent::Close;
        match notice::<WIN_EVENT>(&WindowEventParams { win, event }) {
            Ok(line) => out.send(line),
            Err(error) => tracing::error!(%error, ?win, "window event did not encode"),
        }
        if closed {
            return TaskDone::WindowClosed(win, opened);
        }
    }
}
