//! The UI bridge over the worker protocol. The [`Worker`] turns each
//! [`UiAction`] and each changed surface into protocol messages, and the
//! [`Client`] rebuilds equivalent actions and readers from them, so a
//! frontend cannot tell the two apart.
//! Over a socket, a [`ServedWorker`] takes any number of [`Frontend`]s.
//! [`Frontend::inside`] has both in one process and passes the lines through
//! memory. For tests, [`Loopback`] does so with a port that knows the host.

pub mod as_json;
#[cfg(test)]
mod ask_tests;
mod asking;
mod asks;
#[cfg(test)]
mod body_tests;
mod branches;
mod call;
mod client;
#[cfg(test)]
mod command_tests;
mod config;
mod convert;
mod editor_copy;
mod event_reader;
pub(crate) mod files;
mod host;
#[cfg(test)]
mod host_tests;
mod input;
#[cfg(test)]
mod input_tests;
mod link;
mod passed;
mod patience;
mod port;
#[cfg(test)]
mod port_tests;
mod session;
mod session_call;
#[cfg(test)]
mod session_tests;
mod shown;
mod socket;
#[cfg(test)]
mod socket_tests;
mod splash;
#[cfg(test)]
mod splash_tests;
#[cfg(test)]
mod state_reader;
mod surface;
#[cfg(test)]
mod surface_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod typed_client;
#[cfg(test)]
mod usage_tests;
mod views;
mod worker;

use std::convert::Infallible;
#[cfg(debug_assertions)]
use std::env;
use std::future::pending;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use std::{io, thread};

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use makima_protocol::hello::ClientId;
use makima_protocol::rpc::{
    CodecError, METHOD_NOT_FOUND, Message, RequestId, Response, RpcError, encode_notification,
};
use serde::Serialize;

#[cfg(debug_assertions)]
pub use self::session::event_line;
use crate::session_host::{SHUTDOWN_LIMIT, SessionHost};
use crate::{CommandMenuReader, EventHandle, PluginHost, ToastReader, UiAction};
pub use asking::{Asking, RewindOffer, SessionCalls, Telling};
pub use asks::{AskAnswer, AskNews, Asked, AskedFor, asked};
pub use call::{BodySink, RestoreBatch, ToolClickRequest};
use client::Client;
pub use config::{ShownConfig, ShownModel, read_config};
pub(crate) use convert::command::wire_candidate;
pub use convert::input::activation;
pub(crate) use convert::input::wire_incarnation;
pub use convert::model::read_models;
pub(crate) use convert::wire_prompts;
pub use editor_copy::{EditorCopy, remove_unchanged_copies, unsaved_edits};
pub use event_reader::EventReader;
use link::{Connection, Peer, in_process};
pub use passed::Passed;
pub use patience::{Late, Unanswered};
pub use port::LuaPort;
pub use session::{Following, Replayed, Replaying, SessionClient, WORKER_GONE};
pub use session_call::CommandEvent;
#[cfg(test)]
use session_call::Prompt;
#[cfg(debug_assertions)]
pub use socket::Dial;
use socket::{Dialer, WireLimits, WorkerServer};
pub use socket::{Passage, WorkerAddress};
pub use splash::SplashFeed;
pub use surface::{McpReader, Surfaces};
use surface::{ModePush, Pushed, pushed, pushed_by_host};
pub use views::FrontendSession;
use worker::Worker;

const CLIENT_THREAD: &str = "worker-client";
const WORKER_THREAD: &str = "worker";
/// Set, it has every [`Loopback`] of a test cross a real socket.
#[cfg(debug_assertions)]
const SOCKET_TESTS: &str = "MAKIMA_TEST_WIRE_SOCKET";
/// Why a subscription is refused.
const UNKNOWN_SESSION: &str = "the worker does not have this session open";
const LOOPBACK_CLIENT: ClientId = ClientId(0);
/// What other clients call the one in this process.
const LOOPBACK_NAME: &str = "tui";
/// Bounds the wait for a worker that is still writing an edited file, or that
/// ends its sessions because its client did not ask for it.
const DETACH_TIMEOUT: Duration = Duration::from_secs(2).saturating_add(SHUTDOWN_LIMIT);

/// Waits that live as long as the side that started them.
type Tasks<T> = FuturesUnordered<LocalBoxFuture<'static, T>>;

/// A host as the worker serves it.
pub struct HostEnd {
    actions: flume::Receiver<UiAction>,
    pushed: Vec<Box<dyn Pushed>>,
    toasts: ToastReader,
    events: EventHandle,
    sessions: SessionHost,
    /// Shared with the bars in `pushed`.
    provider_stale: Arc<AtomicBool>,
    /// Whether the client lives in another process, and with it its theme.
    own_theme: bool,
    /// The client gets the path of a file to edit, and not a copy.
    edits_in_place: bool,
}

impl HostEnd {
    fn new(actions: flume::Receiver<UiAction>, surfaces: &Surfaces, events: EventHandle) -> Self {
        let provider_stale = Arc::default();
        let mut pushed = pushed(surfaces, &provider_stale);
        pushed.push(Box::new(ModePush::new(events.clone())));
        Self {
            actions,
            pushed,
            toasts: surfaces.toasts.clone(),
            events,
            sessions: SessionHost::default(),
            provider_stale,
            own_theme: false,
            edits_in_place: false,
        }
    }
}

impl HostEnd {
    /// A host without surfaces, whose plugins are {events}.
    #[cfg(debug_assertions)]
    pub(crate) fn of_plugins(actions: flume::Receiver<UiAction>, events: EventHandle) -> Self {
        Self::new(actions, &Surfaces::empty(), events)
    }

    /// Has the worker open its sessions through {sessions}.
    pub fn with_sessions(mut self, sessions: SessionHost) -> Self {
        self.pushed.extend(pushed_by_host(&sessions));
        self.sessions = sessions;
        self
    }

    /// For clients in other processes, whose theme this one has to install.
    pub fn for_other_processes(mut self) -> Self {
        self.own_theme = true;
        self
    }
}

/// When a worker lets go of its sessions by itself.
pub struct Leaving {
    /// How long it goes on without a client. Once a client had it end its
    /// sessions, it goes with that client. One that was cut off because it did
    /// not read may be suspended, and is waited for until {now} closes.
    pub alone_for: Duration,
    /// Closes when it is to go at once.
    pub now: flume::Receiver<Infallible>,
}

impl From<&PluginHost> for HostEnd {
    fn from(host: &PluginHost) -> Self {
        let surfaces = Surfaces {
            keymaps: host.keymap_reader(),
            hints: host.hint_reader(),
            bars: host.bar_reader(),
            toasts: host.attach_toast_renderer(),
            commands: CommandMenuReader::of(host.command_registry()),
            mcp: McpReader::default(),
        };
        Self::new(host.ui_action_rx(), &surfaces, host.event_handle())
    }
}

/// A frontend's end of a worker, on a thread of its own. Dropping it
/// disconnects: the worker still gets every call made so far.
///
/// Each has readers of its own, so nothing of an earlier worker can show up
/// in them.
pub struct Frontend {
    actions: flume::Receiver<UiAction>,
    surfaces: Surfaces,
    port: LuaPort,
    attached: Option<flume::Sender<Infallible>>,
    /// Closes once the last calls are out.
    left: flume::Receiver<Infallible>,
    inside: Option<Inside>,
}

/// The worker of [`Frontend::inside`].
struct Inside {
    /// Closes once it is done with its client.
    finished: flume::Receiver<Infallible>,
    _keeps: Box<dyn Send>,
}

impl Drop for Frontend {
    fn drop(&mut self) {
        self.attached.take();
        if let Err(flume::RecvTimeoutError::Timeout) = self.left.recv_timeout(DETACH_TIMEOUT) {
            tracing::warn!("the worker did not take the last calls in time");
        }
        if let Some(inside) = &self.inside {
            wait_for_end(&inside.finished);
        }
    }
}

impl Frontend {
    /// Connects to a worker through {passage}, and gets back to it when the
    /// connection is lost. Returns once the client has every surface as it is
    /// now, so the first frame already shows them. While the passage is closed,
    /// every call that wants an answer fails at once. The worker is given up
    /// once {gone} closes meanwhile.
    pub fn through(
        passage: Arc<dyn Passage>,
        gone: flume::Receiver<Infallible>,
    ) -> io::Result<Self> {
        Self::through_within(passage, Some(gone), WireLimits::default())
    }

    pub(crate) fn through_within(
        passage: Arc<dyn Passage>,
        gone: Option<flume::Receiver<Infallible>>,
        limits: WireLimits,
    ) -> io::Result<Self> {
        let dialer = Dialer {
            passage,
            limits,
            gone,
        };
        let worker = smol::block_on(dialer.dial()).map_err(io::Error::other)?;
        let (entered, ready) = Entrance::new();
        thread::Builder::new()
            .name(CLIENT_THREAD.into())
            .spawn(move || smol::block_on(entered.serve(worker, Some(dialer))))?;
        ready.frontend()
    }

    /// Through a [`Dial`] as {name}.
    #[cfg(test)]
    pub(crate) fn dial(
        address: WorkerAddress,
        name: &str,
        gone: Option<flume::Receiver<Infallible>>,
    ) -> io::Result<Self> {
        let dial = Arc::new(Dial::new(address, name));
        Self::through_within(dial, gone, WireLimits::default())
    }

    /// Serves {host} in this process, to this frontend alone and through memory:
    /// no connection can break, and nobody else gets in. Each side has a thread
    /// of its own. Dropping the frontend ends the sessions of {host}, and then
    /// drops {keeps}, which is what {host} lives on.
    pub fn inside(host: impl Into<HostEnd>, keeps: impl Send + 'static) -> io::Result<Self> {
        let host = HostEnd {
            edits_in_place: true,
            ..host.into()
        };
        Self::beside(host, keeps)
    }

    fn beside(host: HostEnd, keeps: impl Send + 'static) -> io::Result<Self> {
        let (connection, peer) = in_process(LOOPBACK_CLIENT, LOOPBACK_NAME);
        let (connecting, connections) = flume::bounded(1);
        let _ = connecting.send(connection);
        // No other client can come.
        drop(connecting);
        let (serving, finished) = flume::bounded(0);
        let (entered, ready) = Entrance::new();
        thread::Builder::new()
            .name(WORKER_THREAD.into())
            .spawn(move || smol::block_on(serve(host, connections, None, serving)))?;
        thread::Builder::new()
            .name(CLIENT_THREAD.into())
            .spawn(move || smol::block_on(entered.serve(peer, None)))?;
        let mut frontend = ready.frontend()?;
        frontend.inside = Some(Inside {
            finished,
            _keeps: Box::new(keeps),
        });
        Ok(frontend)
    }

    pub fn actions(&self) -> flume::Receiver<UiAction> {
        self.actions.clone()
    }

    pub fn surfaces(&self) -> Surfaces {
        self.surfaces.clone()
    }

    pub fn port(&self) -> LuaPort {
        self.port.clone()
    }
}

/// The client that a [`Frontend`] waits for.
struct Entrance {
    to_ui: flume::Sender<UiAction>,
    detached: flume::Receiver<Infallible>,
    caught_up: flume::Sender<(Surfaces, LuaPort)>,
    leaving: flume::Sender<Infallible>,
}

struct Ready {
    actions: flume::Receiver<UiAction>,
    attached: flume::Sender<Infallible>,
    caught_up: flume::Receiver<(Surfaces, LuaPort)>,
    left: flume::Receiver<Infallible>,
}

impl Entrance {
    fn new() -> (Self, Ready) {
        let (to_ui, actions) = flume::unbounded();
        let (attached, detached) = flume::bounded(0);
        let (catching_up, caught_up) = flume::bounded(1);
        let (leaving, left) = flume::bounded(0);
        let entrance = Self {
            to_ui,
            detached,
            caught_up: catching_up,
            leaving,
        };
        let ready = Ready {
            actions,
            attached,
            caught_up,
            left,
        };
        (entrance, ready)
    }

    /// Runs the client until its frontend is gone or the worker is.
    async fn serve(self, worker: Peer, dialer: Option<Dialer>) {
        let Self {
            to_ui,
            detached,
            caught_up,
            leaving,
        } = self;
        let mut client = Client::new(worker, dialer, to_ui, detached);
        if let Err(error) = client.catch_up().await {
            tracing::error!(%error, "first snapshots did not cross");
        }
        let _ = caught_up.send((client.surfaces(), client.port()));
        drop(caught_up);
        client.serve().await;
        drop(leaving);
    }
}

impl Ready {
    fn frontend(self) -> io::Result<Frontend> {
        let Self {
            actions,
            attached,
            caught_up,
            left,
        } = self;
        let (surfaces, port) = caught_up.recv().map_err(io::Error::other)?;
        Ok(Frontend {
            actions,
            surfaces,
            port,
            attached: Some(attached),
            left,
            inside: None,
        })
    }
}

/// A host that clients reach over a socket, on a thread of its own. It goes on
/// without clients until this is dropped, and then for as long as one is left.
pub struct ServedWorker {
    server: Option<WorkerServer>,
    /// Closes once the worker is done with its clients.
    finished: flume::Receiver<Infallible>,
}

impl ServedWorker {
    pub fn start(host: impl Into<HostEnd>) -> io::Result<Self> {
        Self::start_within(host, WireLimits::default())
    }

    pub(crate) fn start_within(host: impl Into<HostEnd>, limits: WireLimits) -> io::Result<Self> {
        Self::start_leaving(host.into(), limits, None)
    }

    /// Like [`Self::start`], for a worker that ends as {leaving} says.
    pub fn start_until(host: impl Into<HostEnd>, leaving: Leaving) -> io::Result<Self> {
        Self::start_leaving(host.into(), WireLimits::default(), Some(leaving))
    }

    pub(crate) fn start_leaving(
        host: HostEnd,
        limits: WireLimits,
        leaving: Option<Leaving>,
    ) -> io::Result<Self> {
        let (serving, finished) = flume::bounded(0);
        let (server, connections) = WorkerServer::start(limits, finished.clone())?;
        thread::Builder::new()
            .name(WORKER_THREAD.into())
            .spawn(move || smol::block_on(serve(host, connections, leaving, serving)))?;
        Ok(Self {
            server: Some(server),
            finished,
        })
    }

    pub fn address(&self) -> &WorkerAddress {
        self.server
            .as_ref()
            .expect("the server lives until this is dropped")
            .address()
    }

    /// Blocks until the worker saved and released its sessions.
    pub fn wait(&self) {
        let _ = self.finished.recv();
    }
}

impl Drop for ServedWorker {
    fn drop(&mut self) {
        self.server.take();
        wait_for_end(&self.finished);
    }
}

async fn serve(
    host: HostEnd,
    connections: flume::Receiver<Connection>,
    leaving: Option<Leaving>,
    serving: flume::Sender<Infallible>,
) {
    let sessions = host.sessions.clone();
    let work = Worker::new(host, connections).leaving(leaving).converse();
    let Ok(alone) = AssertUnwindSafe(work).catch_unwind().await else {
        // The panic is logged. The process may go on, so its leases do not end by themselves.
        sessions.shutdown(async {}).await;
        return;
    };
    drop(serving);
    alone.serve().await;
}

fn wait_for_end(finished: &flume::Receiver<Infallible>) {
    if let Err(flume::RecvTimeoutError::Timeout) = finished.recv_timeout(DETACH_TIMEOUT) {
        tracing::warn!("the worker did not let go of the UI in time");
    }
}

/// A [`Frontend::inside`] whose port knows the host, and that edits a copy as over
/// a socket, for tests. Dropping it disconnects the client: the host still gets
/// every call made so far, then every open request fails with `NO_UI_ERR`, and
/// every later one at once.
#[cfg(debug_assertions)]
pub struct Loopback {
    /// Goes first, so that the worker loses its last client.
    frontend: Frontend,
    /// Behind a socket.
    _served: Option<ServedWorker>,
}

#[cfg(debug_assertions)]
impl Loopback {
    /// Returns once the client has every surface as it is now, so the first
    /// frame already shows them.
    pub fn spawn(host: impl Into<HostEnd>) -> io::Result<Self> {
        let host = host.into();
        let (shared, sessions) = (host.events.clone(), host.sessions.clone());
        let (mut frontend, served) = if env::var_os(SOCKET_TESTS).is_some() {
            let worker = ServedWorker::start(host)?;
            let dial = Dial::new(worker.address().clone(), LOOPBACK_NAME);
            let gone = Some(worker.finished.clone());
            let frontend = Frontend::through_within(Arc::new(dial), gone, WireLimits::default())?;
            (frontend, Some(worker))
        } else {
            (Frontend::beside(host, ())?, None)
        };
        frontend.port = frontend.port.clone().knowing(shared, sessions);
        Ok(Self {
            frontend,
            _served: served,
        })
    }

    pub fn actions(&self) -> flume::Receiver<UiAction> {
        self.frontend.actions()
    }

    pub fn surfaces(&self) -> Surfaces {
        self.frontend.surfaces()
    }

    pub fn port(&self) -> LuaPort {
        self.frontend.port()
    }
}

/// The next finished task, or never while there is none.
async fn next_done<T>(tasks: &mut Tasks<T>) -> T {
    match tasks.next().await {
        Some(done) => done,
        None => pending().await,
    }
}

fn encode_result(id: RequestId, result: &impl Serialize) -> Result<String, CodecError> {
    Message::Response(Response::result(id, result)?).encode()
}

fn encode_error(id: RequestId, error: RpcError) -> Result<String, CodecError> {
    Message::Response(Response::error(Some(id), error)).encode()
}

fn unknown_method(method: &str) -> RpcError {
    RpcError::new(METHOD_NOT_FOUND, format!("unknown method {method}"))
}
