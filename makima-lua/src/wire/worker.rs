//! The worker's side: owns the window buffers and the reply channels Lua
//! waits on.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::future::pending;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{fs, io};

use futures::future::{FutureExt, select_all};
use futures::stream::StreamExt;
use makima_agent::journal::{Cursor, Pace};
use makima_agent::{AgentId, AgentRef, SharedBuf, SnapshotLine};
use makima_domain::id::MakimaId;
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::files::FilesCancel;
use makima_protocol::frontend::WorkerNotice;
use makima_protocol::hello::{ClientId, ClientsParams};
use makima_protocol::method::{
    self, CLIENTS, EDITOR_SAVE, FILES_CANCEL, FILES_LIST, Mark, Method, PLAN_EDIT, Route, SCREEN,
    SESSION_CLOSE, SESSION_CLOSED, SESSION_DELETE, SESSION_SYNC, SHUTDOWN, SPLASH_HIDE,
    SPLASH_SHOW, SPLASH_TAKEN, STATE_SET, SUBSCRIBE, TOOL_CLICK, TOOL_REDRAWN, UI_ACTION,
    UNSUBSCRIBE, UNSUBSCRIBED, WIN_COMMAND, WIN_EVENT, WIN_OPEN, WIN_RESYNC, WIN_UPDATE,
    WORKER_NOTICE, notice, read,
};
use makima_protocol::plan::PlanEditParams;
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, JsonRpc, Message, NO_CLIENT_ATTACHED_CODE,
    Notification, Outcome, PARSE_ERROR, Request, RequestId, Response, RpcError,
};
use makima_protocol::session::SessionReply;
use makima_protocol::splash::SplashHide;
use makima_protocol::state::{StateGetParams, StateSetParams, StateStored, StateValue};
use makima_protocol::subscribe::{SessionParams, SubscribeParams};
use makima_protocol::ui::{self, Asker};
use makima_protocol::window::{
    Size, WindowCommand, WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowOpen,
    WindowResync, WindowUpdate,
};
use makima_storage::input_history;
use makima_storage::paths::canonical_key;
use makima_storage::store::HistoryEntry;
use serde_json::Value;
use smol::Timer;
use smol::future::or;
use thiserror::Error;

use super::asks::Asks;
use super::call::{HOST_STOPPED, HostBridge, answer_request};
use super::client::EDITOR_FAILED;
use super::convert::{stored_prompts, wire_lines, wire_picker, wire_prompts};
use super::files::FileWalks;
use super::host::{OTHER_STATE, answer_guest, answer_host, value};
use super::input::Shared;
#[cfg(test)]
use super::link::raw;
use super::link::{Connection, Lines, Outbound};
use super::session::{FollowedSources, SessionSources, SessionStream, named_session};
use super::shown::advance;
use super::splash::{SplashScreen, painted};
use super::surface::{AttachedRenderer, Pushed, any_changed};
use super::{
    HostEnd, Leaving, Tasks, UNKNOWN_SESSION, encode_error, encode_result, next_done,
    unknown_method,
};
#[cfg(test)]
use super::{LOOPBACK_CLIENT, LOOPBACK_NAME};
use crate::api::ui::Screens;
use crate::provider_usage::{UsageNews, UsageService};
use crate::session_host::{AGENT_SHUTDOWN_TIMEOUT, DAEMONS_ALREADY, Refusal};
use crate::tool_wake::admit_tool_wake;
use crate::{
    FloatConfig, HostNotice, NoticeLevel, PickerResult, SessionRequest, ToastReader, UiAction,
    UiReply, WinCommand, WinEvent, WinView,
};

/// Changes within one interval travel as one diff, so a plugin that appends
/// line by line does not send one message per line. Surfaces keep to the same
/// pace.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
/// A larger file is not read into a message.
const EDITOR_CONTENT_LIMIT: u64 = 8 * 1024 * 1024;
/// Followed by the path and the reason.
const NOT_EDITED: &str = "could not edit";
const UNKNOWN_EDIT: &str = "the session worker does not know of this edit any more";
/// Clients that never come back leave them behind.
const MOST_OPEN_EDITS: usize = 32;
const CHANGED_MEANWHILE: &str = "it changed while the editor was open";
const NO_PLAN: &str = "could not edit the plan: the agent works on none any more";
const NOT_FOLLOWED: &str = "the client does not follow this session";

pub(super) struct Worker {
    actions: flume::Receiver<UiAction>,
    /// `None` once no further client can come.
    connections: Option<flume::Receiver<Connection>>,
    /// The one served last is at the end.
    clients: Vec<Attached>,
    /// The client that the user did something in last, while there is one.
    active: Option<ClientId>,
    /// As the host knows them.
    screens: Screens,
    last_activity: u64,
    last_request: i64,
    last_window: u64,
    windows: HashMap<WindowId, OpenWindow>,
    title: Option<String>,
    feeds: Tasks<Fed>,
    window_feeds: Tasks<()>,
    /// As no client has them yet.
    surfaces: Vec<Box<dyn Pushed>>,
    bridge: HostBridge,
    usage: UsageService,
    disk: Tasks<DiskNews>,
    /// See [`HostEnd`].
    edits_in_place: bool,
    open_edits: VecDeque<OpenEdit>,
    /// The prompts that a plugin saw last. A recall needs no store then, and
    /// cannot lag behind what the user types next.
    listed_prompts: Arc<Vec<HistoryEntry>>,
    shared: Shared,
    asks: Asks,
    /// One per session that was subscribed to, until its agents are gone.
    ask_feeds: Tasks<()>,
    toasts: ToastReader,
    /// While there is a client.
    renderer: Option<AttachedRenderer>,
    /// `None` for a worker that whoever holds it ends.
    leaving: Option<Leaving>,
    /// Since when no client is there.
    /// `None` once the last client was cut off while it did not read.
    alone_since: Option<Instant>,
}

/// One client, and what the worker does for it alone. Dropping it ends that.
struct Attached {
    id: ClientId,
    name: String,
    /// See [`HelloParams::owner`](makima_protocol::hello::HelloParams).
    owner: bool,
    lines: Lines,
    out: Outbound,
    /// Counts up over all clients. 0 until the user did something here.
    activity: u64,
    surfaces: Vec<Box<dyn Pushed>>,
    next_push: Instant,
    pending: HashMap<RequestId, PendingReply>,
    /// The streams of the subscribed sessions. Dropping one ends it.
    sessions: HashMap<String, flume::Sender<Control>>,
    splash: Option<SplashScreen>,
    walks: FileWalks,
    /// How the client shows things, by method. The host knows this of the
    /// active client only.
    shows: HashMap<&'static str, Notification>,
    /// In columns and rows.
    screen: Option<(u16, u16)>,
}

enum ClientWake {
    Line(String),
    Gone,
    Painted,
    SurfaceChanged,
}

/// What came of work next to the loop.
enum Fed {
    Done,
    /// {by} closed the session, or deleted it.
    Closed {
        session_id: String,
        by: ClientId,
    },
}

/// Dropping one closes the channel its Lua caller waits on, which is how the
/// caller learns that no UI will answer.
enum PendingReply {
    /// Lua does not wait for this one.
    Acknowledged,
    View(flume::Sender<WinView>),
    Picker(flume::Sender<PickerResult>),
    Session(flume::Sender<UiReply>),
    Recalled(flume::Sender<Result<(), String>>),
    Editor {
        file: EditedFile,
        edit: MakimaId,
    },
    EditedInPlace(EditedFile),
}

/// What a client may still save, also after its connection broke.
struct OpenEdit {
    id: MakimaId,
    path: PathBuf,
    /// What the file has, as far as the client knows.
    known: String,
    /// The editor returned. The client may still save what comes later.
    is_over: bool,
}

/// A file on its way through a client's editor.
struct EditedFile {
    /// Who asked for the editor, if a client did.
    client: Option<ClientId>,
    session_id: Option<MakimaId>,
    agent: Option<AgentId>,
    path: PathBuf,
    reply: flume::Sender<i32>,
}

/// The disk is read and written next to the loop, which has clients to
/// answer.
enum DiskNews {
    Read(EditedFile, Result<String, NotEditable>),
    /// The client opens it by its path.
    InPlace(EditedFile),
    /// The prompts a plugin asked for.
    Listed(
        Result<Vec<HistoryEntry>, String>,
        flume::Sender<Result<Arc<Vec<HistoryEntry>>, String>>,
    ),
    Removed {
        id: u64,
        removed: Result<bool, String>,
        reply: flume::Sender<Result<bool, String>>,
    },
    /// With what the file has now.
    Saved {
        edit: MakimaId,
        by: ClientId,
        request: RequestId,
        saved: Result<String, String>,
    },
}

/// What the worker has the stream of a session do, in order.
enum Control {
    Perform(Message),
    /// Send all that happened so far. Dropped once that is out.
    Settle(flume::Sender<Infallible>),
}

/// Lives until the client that sizes it reports the window closed. Dropping
/// it ends the window's [`WindowFeed`].
struct OpenWindow {
    events: flume::Sender<WinEvent>,
    orders: flume::Sender<FeedOrder>,
    sized_by: ClientId,
    /// The clients that draw it, with the size each has for it.
    shown: HashMap<ClientId, Option<Size>>,
}

enum FeedOrder {
    Show(Viewer, ClientId, Option<Size>),
    Hide(ClientId),
    Resync(ClientId),
}

enum Wake {
    Action(UiAction),
    HostGone,
    /// Whoever started the worker is gone, or no client came back.
    Leave,
    Attached(Connection),
    NoMoreClients,
    Client(usize, ClientWake),
    Fed(Fed),
    Usage(UsageNews),
    FactsChanged,
    Disk(DiskNews),
    Notice(WorkerNotice),
}

impl Attached {
    fn new(connection: Connection, surfaces: &[Box<dyn Pushed>]) -> Self {
        let Connection {
            id,
            name,
            owner,
            lines,
            out,
        } = connection;
        Self {
            id,
            name,
            owner,
            lines,
            out,
            activity: 0,
            surfaces: surfaces
                .iter()
                .map(|surface| surface.for_client())
                .collect(),
            next_push: Instant::now(),
            pending: HashMap::new(),
            sessions: HashMap::new(),
            splash: None,
            walks: FileWalks::default(),
            shows: HashMap::new(),
            screen: None,
        }
    }

    /// Cancel-safe.
    async fn next(&mut self) -> ClientWake {
        let Self {
            lines,
            out,
            surfaces,
            next_push,
            splash,
            ..
        } = self;
        or(
            async {
                lines
                    .next()
                    .await
                    .map_or(ClientWake::Gone, ClientWake::Line)
            },
            or(
                async {
                    painted(splash).await;
                    ClientWake::Painted
                },
                async {
                    Timer::at(*next_push).await;
                    out.room().await;
                    any_changed(surfaces).await;
                    ClientWake::SurfaceChanged
                },
            ),
        )
        .await
    }

    /// Sends every surface the client does not have as it is now.
    fn push_surfaces(&mut self) -> Result<(), CodecError> {
        for surface in &mut self.surfaces {
            if let Some(line) = surface.next_message()? {
                self.out.send(line);
            }
        }
        Ok(())
    }

    fn request(
        &mut self,
        id: RequestId,
        action: &ui::UiAction,
        reply: PendingReply,
    ) -> Result<(), CodecError> {
        let request = Message::Request(Request::new(id.clone(), UI_ACTION, action)?).encode()?;
        self.pending.insert(id, reply);
        self.out.send(request);
        Ok(())
    }

    fn refuse(&self, id: RequestId, error: RpcError) -> Result<(), CodecError> {
        self.out.send(encode_error(id, error)?);
        Ok(())
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.out.close();
    }
}

impl Worker {
    pub(super) fn new(host: impl Into<HostEnd>, connections: flume::Receiver<Connection>) -> Self {
        let HostEnd {
            actions,
            pushed,
            toasts,
            events,
            sessions,
            provider_stale,
            own_theme,
            edits_in_place,
        } = host.into();
        Self {
            actions,
            connections: Some(connections),
            clients: Vec::new(),
            active: None,
            screens: Screens::default(),
            last_activity: 0,
            last_request: 0,
            last_window: 0,
            windows: HashMap::new(),
            title: None,
            feeds: Tasks::new(),
            window_feeds: Tasks::new(),
            surfaces: pushed,
            usage: UsageService::new(events.clone(), provider_stale),
            bridge: HostBridge::new(events, sessions, own_theme),
            disk: Tasks::new(),
            open_edits: VecDeque::new(),
            edits_in_place,
            listed_prompts: Arc::default(),
            shared: Shared::default(),
            asks: Asks::default(),
            ask_feeds: Tasks::new(),
            toasts,
            renderer: None,
            leaving: None,
            alone_since: Some(Instant::now()),
        }
    }

    pub(super) fn leaving(mut self, leaving: Option<Leaving>) -> Self {
        self.leaving = leaving;
        self
    }

    /// One client, whose lines a test reads and writes itself.
    #[cfg(test)]
    pub(super) fn with_lines(
        host: impl Into<HostEnd>,
        client: flume::Receiver<String>,
        out: flume::Sender<String>,
    ) -> Self {
        let (lines, out) = raw(client, out);
        let (connecting, connections) = flume::bounded(1);
        let connection = Connection {
            id: LOOPBACK_CLIENT,
            name: LOOPBACK_NAME.to_owned(),
            owner: false,
            lines,
            out,
        };
        assert!(connecting.send(connection).is_ok());
        Self::new(host, connections)
    }

    /// Serves clients until none is left or the host is gone, then nobody.
    #[cfg(test)]
    pub(super) async fn serve(self) {
        self.converse().await.serve().await;
    }

    /// Goes on without a client for as long as another one can come. Takes
    /// `self`, so all pending replies and windows are dropped on return.
    pub(super) async fn converse(mut self) -> Alone {
        let mut last = Vec::new();
        while !self.is_over() {
            match self.next_wake().await {
                Wake::Attached(connection) => self.attach(connection),
                Wake::NoMoreClients => self.connections = None,
                Wake::HostGone | Wake::Leave => break,
                Wake::Client(index, wake) => {
                    // The others get their turn first.
                    let client = self.clients.remove(index);
                    let (id, owner) = (client.id, client.owner);
                    self.clients.push(client);
                    if !self.on_client(id, wake) {
                        let streams = self.detach(id);
                        let leaves = owner;
                        // Otherwise they end here.
                        if leaves || self.is_over() {
                            last = streams;
                        }
                        if leaves {
                            tracing::info!("the owner is gone, leaving");
                            break;
                        }
                    }
                }
                Wake::Action(action) => {
                    logged(self.on_action(None, action), "an action did not encode");
                }
                Wake::Fed(Fed::Done) => {}
                Wake::Fed(Fed::Closed { session_id, by }) => self.end_followers(&session_id, by),
                Wake::Usage(news) => self.usage.handle(news),
                Wake::FactsChanged => self.bridge.show_facts(),
                Wake::Disk(news) => logged(self.on_disk(news), "an edit did not encode"),
                Wake::Notice(notice) => {
                    logged(
                        self.tell_all::<WORKER_NOTICE>(&notice),
                        "a notice did not encode",
                    );
                }
            }
        }
        let left: Vec<ClientId> = self.clients.iter().map(|client| client.id).collect();
        for id in left {
            last.extend(self.detach(id));
        }
        self.end_sessions(last).await;
        // What the user edited is saved even if the client is gone by now.
        while self.disk.next().await.is_some() {}
        Alone {
            actions: self.actions,
            usage: self.usage,
            asks: self.asks,
            ask_feeds: self.ask_feeds,
        }
    }

    /// No client is left, and none can come.
    fn is_over(&self) -> bool {
        self.connections.is_none() && self.clients.is_empty()
    }

    /// Saves and releases the sessions of clients that went without asking for
    /// it, once {streams} did what they were told before.
    async fn end_sessions(&mut self, streams: Vec<flume::Sender<Control>>) {
        let ended = self.bridge.sessions.shutdown(settle(streams));
        or(
            async {
                ended.await;
            },
            async {
                loop {
                    next_done(&mut self.feeds).await;
                }
            },
        )
        .await;
    }

    async fn next_wake(&mut self) -> Wake {
        let sessions = self.bridge.sessions.clone();
        let Self {
            actions,
            connections,
            clients,
            feeds,
            window_feeds,
            ask_feeds,
            usage,
            disk,
            bridge,
            leaving,
            alone_since,
            ..
        } = self;
        let is_alone = clients.is_empty();
        let leave = or(
            async {
                match (&*leaving, alone_since) {
                    (Some(_), _) if is_alone && sessions.has_shut_down() => {}
                    (Some(Leaving { alone_for, .. }), Some(since)) if is_alone => {
                        Timer::at(*since + *alone_for).await;
                    }
                    _ => pending().await,
                }
                Wake::Leave
            },
            async {
                match &*leaving {
                    Some(Leaving { now, .. }) => {
                        let _ = now.recv_async().await;
                        Wake::Leave
                    }
                    None => pending().await,
                }
            },
        );
        let work = or(
            or(
                async {
                    match connections {
                        Some(connections) => connections
                            .recv_async()
                            .await
                            .map_or(Wake::NoMoreClients, Wake::Attached),
                        None => pending().await,
                    }
                },
                async {
                    let (wake, index) = next_client(clients).await;
                    Wake::Client(index, wake)
                },
            ),
            or(
                async {
                    actions
                        .recv_async()
                        .await
                        .map_or(Wake::HostGone, Wake::Action)
                },
                or(
                    or(async { Wake::Fed(next_done(feeds).await) }, async {
                        or(next_done(window_feeds), next_done(ask_feeds)).await;
                        Wake::Fed(Fed::Done)
                    }),
                    or(
                        or(async { Wake::Usage(usage.next().await) }, async {
                            Wake::Disk(next_done(disk).await)
                        }),
                        or(
                            async {
                                bridge.facts_changed().await;
                                Wake::FactsChanged
                            },
                            async { Wake::Notice(sessions.notice().await) },
                        ),
                    ),
                ),
            ),
        );
        // A worker that never runs out of work still leaves.
        or(leave, work).await
    }

    /// Shows a new client everything that is not about one session.
    fn attach(&mut self, connection: Connection) {
        if connection.owner {
            self.clients.push(Attached::new(connection, &[]));
            return self.tell_owner();
        }
        let mut client = Attached::new(connection, &self.surfaces);
        logged(client.push_surfaces(), "a surface did not encode");
        if let Some(title) = self.title.clone() {
            let title = ui::UiAction::SetWindowTitle { title };
            logged(
                client.out.notify::<UI_ACTION>(&title),
                "a title did not encode",
            );
        }
        for window in self.windows.values_mut() {
            window.shown.insert(client.id, None);
            let size = window.shown.get(&window.sized_by).copied().flatten();
            let viewer = Viewer::of(&client);
            let _ = window
                .orders
                .send(FeedOrder::Show(viewer, window.sized_by, size));
        }
        if self.renderer.is_none() {
            self.renderer = Some(AttachedRenderer::attach(self.toasts.clone()));
        }
        self.active.get_or_insert(client.id);
        self.clients.push(client);
        self.tell_owner();
    }

    /// The owner lets a worker without clients go after a while.
    fn tell_owner(&self) {
        let clients = self.frontends().map(|client| client.id).collect();
        let clients = ClientsParams { clients };
        for owner in self.clients.iter().filter(|client| client.owner) {
            let told = owner.out.notify::<CLIENTS>(&clients);
            logged(told, "the clients did not encode");
        }
    }

    /// {id} is gone, or broke the protocol. Whatever only it could answer
    /// fails now. Hands out its streams, which end once they are dropped and
    /// did what they were told before.
    fn detach(&mut self, id: ClientId) -> Vec<flume::Sender<Control>> {
        let Some(index) = self.clients.iter().position(|client| client.id == id) else {
            return Vec::new();
        };
        let mut gone = self.clients.remove(index);
        self.tell_owner();
        self.asks.leave(id);
        if self.frontends().next().is_none() {
            self.renderer = None;
        }
        // One that is suspended comes back, and the end of its process is told
        // by the launcher.
        self.alone_since = (gone.owner || !gone.out.was_cut()).then(Instant::now);
        if self.active == Some(id) {
            let next = self.frontends().max_by_key(|client| client.activity);
            self.active = next.map(|client| client.id);
            self.show_as_active();
        } else if gone.screen.is_some() {
            self.tell_screens();
        }
        let windows: Vec<WindowId> = self.windows.keys().copied().collect();
        for win in windows {
            self.hide_window(win, id);
        }
        gone.sessions.drain().map(|(_, stream)| stream).collect()
    }

    fn client(&mut self, id: ClientId) -> Option<&mut Attached> {
        self.clients.iter_mut().find(|client| client.id == id)
    }

    /// The clients that somebody may sit at.
    fn frontends(&self) -> impl Iterator<Item = &Attached> {
        self.clients.iter().filter(|client| !client.owner)
    }

    /// Who gets what only one client can answer: the one that asked for it,
    /// or else the one that the user is at.
    fn one_client(&mut self, asked_by: Option<ClientId>) -> Option<&mut Attached> {
        let asked_by = asked_by.filter(|id| self.frontends().any(|client| client.id == *id));
        let id = asked_by.or(self.active)?;
        self.client(id)
    }

    /// The user did something in {id}.
    fn mark_active(&mut self, id: ClientId) {
        if !self.frontends().any(|client| client.id == id) {
            return;
        }
        self.last_activity += 1;
        let activity = self.last_activity;
        if let Some(client) = self.client(id) {
            client.activity = activity;
        }
        if self.active.replace(id) != Some(id) {
            self.show_as_active();
        }
    }

    /// Plugins see what the active client shows.
    fn show_as_active(&mut self) {
        self.tell_screens();
        let Some(active) = self.active else {
            return;
        };
        let Some(client) = self.client(active) else {
            return;
        };
        let shows: Vec<Notification> = client.shows.values().cloned().collect();
        for shown in shows {
            if let Err(error) = self.perform(active, shown) {
                tracing::error!(%error, "what a client shows did not decode twice");
            }
        }
    }

    fn tell_screens(&mut self) {
        let sizes = self.clients.iter();
        let sizes = sizes.filter_map(|client| Some((client.id, client.screen?)));
        let sizes: Vec<_> = sizes.collect();
        let active = self.active.filter(|_| !sizes.is_empty());
        let screens = Screens { active, sizes };
        if self.screens != screens {
            self.screens.clone_from(&screens);
            self.bridge.host.set_screens(screens);
        }
    }

    /// False when the client is to be dropped.
    fn on_client(&mut self, id: ClientId, wake: ClientWake) -> bool {
        match wake {
            ClientWake::Line(line) => self.on_line(id, &line),
            ClientWake::Gone => false,
            ClientWake::Painted => true,
            ClientWake::SurfaceChanged => {
                if let Some(client) = self.client(id) {
                    client.next_push = Instant::now() + UPDATE_INTERVAL;
                    logged(client.push_surfaces(), "a surface did not encode");
                }
                true
            }
        }
    }

    fn tell_all<M: Method>(&self, params: &M::Params) -> Result<(), CodecError> {
        let line = notice::<M>(params)?;
        for client in &self.clients {
            client.out.send(line.clone());
        }
        Ok(())
    }

    fn act_everywhere(&self, action: &ui::UiAction) -> Result<(), CodecError> {
        self.tell_all::<UI_ACTION>(action)
    }

    /// {asked_by} is the client that a plugin acts for.
    fn on_action(
        &mut self,
        asked_by: Option<ClientId>,
        action: UiAction,
    ) -> Result<(), CodecError> {
        if let UiAction::For { client, action } = action {
            return self.on_action(Some(client), *action);
        }
        let action = serve_action(action, &mut self.usage);
        // A window that closed before would take the first keys of a picker.
        while next_done(&mut self.window_feeds).now_or_never().is_some() {}
        // An action can name what was published before it: a menu its bar
        // item.
        for client in &mut self.clients {
            client.push_surfaces()?;
        }
        let Some(action) = action else {
            return Ok(());
        };
        match action {
            // Unwrapped above, or taken by `serve_action`.
            UiAction::For { .. }
            | UiAction::ToolWake { .. }
            | UiAction::UsageFetch { .. }
            | UiAction::ProviderUsageAck(_) => Ok(()),
            // Only a client makes these.
            UiAction::EditCopy { .. }
            | UiAction::RecallPrompt { .. }
            | UiAction::PromptRemoved(_)
            | UiAction::Storage(_)
            | UiAction::WorkerNotice(_) => Ok(()),
            UiAction::Session {
                req: SessionRequest::HandOver { .. },
                reply_tx,
            } if self.bridge.sessions.is_daemons() => {
                let _ = reply_tx.send(Err(DAEMONS_ALREADY.to_owned()));
                Ok(())
            }
            UiAction::ListInputHistory { reply_tx } => {
                self.list_prompts(reply_tx);
                Ok(())
            }
            UiAction::RemoveInputHistory { id, reply_tx } => {
                self.remove_prompt(id, reply_tx);
                Ok(())
            }
            UiAction::RecallInputHistory {
                target,
                id,
                reply_tx,
            } => {
                let journal = target.as_ref().map(|target| target.manager().journal());
                let recall = ui::UiAction::RecallPrompt {
                    session_id: journal.and_then(|journal| journal.session_id()),
                    agent: target.as_ref().map(AgentRef::id),
                    id,
                    listed: wire_prompts(self.listed_prompts.iter().cloned()),
                };
                self.request(asked_by, &recall, PendingReply::Recalled(reply_tx))
            }
            UiAction::OpenWin {
                asker,
                buf,
                config,
                focus,
                event_tx,
                cmd_rx,
            } => {
                let asked_by = AskedBy {
                    client: asked_by,
                    agent: asker,
                };
                self.open_window(asked_by, buf, config, focus, event_tx, cmd_rx)
            }
            UiAction::Notice { text, level } => self.act_everywhere(&ui::UiAction::Notice {
                text,
                level: level.into(),
            }),
            UiAction::SetWindowTitle(title) => {
                self.title = Some(title.clone());
                self.act_everywhere(&ui::UiAction::SetWindowTitle { title })
            }
            UiAction::MessageLabelChanged(label) => {
                self.act_everywhere(&ui::UiAction::MessageLabelChanged {
                    label: label.into(),
                })
            }
            UiAction::RenderersChanged => self.act_everywhere(&ui::UiAction::RenderersChanged),
            UiAction::Builtin {
                asker,
                action,
                anchor,
            } => {
                let action = ui::UiAction::Builtin {
                    asker,
                    action: action.into(),
                    anchor,
                };
                match self.one_client(asked_by) {
                    Some(client) => client.out.notify::<UI_ACTION>(&action),
                    None => Ok(()),
                }
            }
            UiAction::FocusAgent(agent) => match self.one_client(asked_by) {
                Some(client) => {
                    let focus = ui::UiAction::FocusAgent { agent };
                    client.out.notify::<UI_ACTION>(&focus)
                }
                None => Ok(()),
            },
            UiAction::WinRestView { scroll_top } => self.request(
                asked_by,
                &ui::UiAction::WinRestView { scroll_top },
                PendingReply::Acknowledged,
            ),
            UiAction::WinSaveView { reply_tx } => self.request(
                asked_by,
                &ui::UiAction::WinSaveView,
                PendingReply::View(reply_tx),
            ),
            UiAction::OpenListPicker {
                asker,
                id,
                items,
                config,
                reply_tx,
            } => self.request(
                asked_by,
                &ui::UiAction::OpenListPicker(wire_picker(asker, id, items, config)),
                PendingReply::Picker(reply_tx),
            ),
            UiAction::Session { req, reply_tx } => self.request(
                asked_by,
                &ui::UiAction::Session {
                    request: req.into(),
                },
                PendingReply::Session(reply_tx),
            ),
            UiAction::OpenEditor {
                target,
                path,
                reply_tx,
            } => {
                if self.frontends().next().is_some() {
                    self.open_editor(asked_by, target.as_ref(), &path, reply_tx);
                }
                Ok(())
            }
        }
    }

    fn next_request(&mut self) -> RequestId {
        self.last_request += 1;
        RequestId::Number(self.last_request)
    }

    /// Without a client {reply} is dropped, so its caller fails at once.
    fn request(
        &mut self,
        asked_by: Option<ClientId>,
        action: &ui::UiAction,
        reply: PendingReply,
    ) -> Result<(), CodecError> {
        let id = self.next_request();
        match self.one_client(asked_by) {
            Some(client) => client.request(id, action, reply),
            None => Ok(()),
        }
    }

    /// Reads the file for a client to edit, which saves it before {reply} gets
    /// the editor's exit code.
    fn open_editor(
        &self,
        client: Option<ClientId>,
        target: Option<&AgentRef>,
        path: &Path,
        reply: flume::Sender<i32>,
    ) {
        let absolute = worker_path(target, path);
        let found = absolute.is_some();
        let file = EditedFile {
            client,
            session_id: target.and_then(|target| target.manager().journal().session_id()),
            agent: target.map(AgentRef::id),
            path: absolute.unwrap_or_else(|| path.to_owned()),
            reply,
        };
        if !found {
            return self.finish_edit(file, Err(NotEditable::NoAgent.to_string()));
        }
        if self.edits_in_place {
            return self.disk.push(Box::pin(async { DiskNews::InPlace(file) }));
        }
        self.disk.push(Box::pin(async move {
            // Where a link leads now is where the text goes, whatever becomes
            // of the link meanwhile.
            smol::unblock(move || {
                let path = canonical_key(&file.path);
                let content = editor_content(&path);
                DiskNews::Read(EditedFile { path, ..file }, content)
            })
            .await
        }));
    }

    /// In line behind the prompts that clients had stored before, so the
    /// listing has them.
    fn list_prompts(&self, reply: flume::Sender<Result<Arc<Vec<HistoryEntry>>, String>>) {
        let limit = input_history::EVERY_ENTRY;
        let read = self
            .bridge
            .sessions
            .state_get(StateGetParams::InputHistory { limit });
        self.disk.push(Box::pin(async move {
            let listed = match read.await {
                Ok(StateValue::InputHistory { entries }) => Ok(stored_prompts(entries)),
                Err(refusal) => Err(refusal.message),
            };
            DiskNews::Listed(listed, reply)
        }));
    }

    fn remove_prompt(&self, id: u64, reply: flume::Sender<Result<bool, String>>) {
        let removed = self
            .bridge
            .sessions
            .state_set(StateSetParams::RemoveInputHistory { id });
        self.disk.push(Box::pin(async move {
            let removed = match removed.await {
                Ok(StateStored::Removed { found }) => Ok(found),
                Ok(StateStored::Done | StateStored::Prompt { .. }) => Err(OTHER_STATE.into()),
                Err(refusal) => Err(refusal.message),
            };
            DiskNews::Removed { id, removed, reply }
        }));
    }

    fn on_disk(&mut self, news: DiskNews) -> Result<(), CodecError> {
        match news {
            DiskNews::Read(file, Ok(content)) => {
                let edit = MakimaId::generate();
                let request = ui::OpenEditor {
                    edit,
                    session_id: file.session_id,
                    agent: file.agent,
                    path: file.path.to_str().map(str::to_owned),
                    file_name: file
                        .path
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                    content: content.clone(),
                };
                if self.open_edits.len() == MOST_OPEN_EDITS {
                    let over = self.open_edits.iter().position(|open| open.is_over);
                    self.open_edits.remove(over.unwrap_or(0));
                }
                self.open_edits.push_back(OpenEdit {
                    id: edit,
                    path: file.path.clone(),
                    known: content,
                    is_over: false,
                });
                let asked_by = file.client;
                let reply = PendingReply::Editor { file, edit };
                self.request(asked_by, &ui::UiAction::OpenEditor(request), reply)?;
            }
            DiskNews::InPlace(file) => {
                let Some(path) = file.path.to_str().map(str::to_owned) else {
                    self.finish_edit(file, Err(NotEditable::PathNotText.to_string()));
                    return Ok(());
                };
                let (asked_by, session_id) = (file.client, file.session_id);
                let edit = ui::UiAction::EditInPlace { session_id, path };
                self.request(asked_by, &edit, PendingReply::EditedInPlace(file))?;
            }
            DiskNews::Read(file, Err(error)) => self.finish_edit(file, Err(error.to_string())),
            DiskNews::Listed(listed, reply) => {
                let listed = listed.map(Arc::new);
                if let Ok(listed) = &listed {
                    self.listed_prompts = Arc::clone(listed);
                }
                let _ = reply.send(listed);
            }
            DiskNews::Removed { id, removed, reply } => {
                if removed.is_ok() {
                    Arc::make_mut(&mut self.listed_prompts).retain(|prompt| prompt.id != id);
                    self.act_everywhere(&ui::UiAction::PromptRemoved { id })?;
                }
                let _ = reply.send(removed);
            }
            DiskNews::Saved {
                edit,
                by,
                request,
                saved,
            } => {
                let answer = match saved {
                    Ok(content) => {
                        let mut open = self.open_edits.iter_mut();
                        if let Some(open) = open.find(|open| open.id == edit) {
                            open.known = content;
                        }
                        encode_result(request, &())
                    }
                    Err(error) => encode_error(request, RpcError::new(INTERNAL_ERROR, error)),
                };
                // Over the next connection the client asks again.
                if let Some(client) = self.client(by) {
                    client.out.send(answer?);
                }
            }
        }
        Ok(())
    }

    fn save_edit(&self, by: ClientId, request: RequestId, save: ui::EditorSave) {
        let ui::EditorSave { edit, content } = save;
        let open = self.open_edits.iter().find(|open| open.id == edit);
        let file = open.map(|open| (open.path.clone(), open.known.clone()));
        self.disk.push(Box::pin(async move {
            let saved = smol::unblock(move || -> Result<String, String> {
                let (path, known) = file.ok_or(UNKNOWN_EDIT)?;
                write_back(&path, &known, &content)?;
                Ok(content)
            });
            DiskNews::Saved {
                edit,
                by,
                request,
                saved: saved.await,
            }
        }));
    }

    fn finish_edit(&self, file: EditedFile, saved: Result<i32, String>) {
        let _ = file.reply.send(saved.unwrap_or_else(|error| {
            let text = format!("{NOT_EDITED} {}: {error}", file.path.display());
            self.notify_error(file.session_id.map(|id| id.to_string()), text);
            EDITOR_FAILED
        }));
    }

    /// The error is that of a client that is gone, which leaves the edit open.
    fn end_edit(&self, file: EditedFile, response: Response) -> Option<RpcError> {
        match response.into_result::<ui::EditorResult>() {
            Ok(ui::EditorResult { exit_code }) => self.finish_edit(file, Ok(exit_code)),
            Err(error) if error.code == NO_CLIENT_ATTACHED_CODE => return Some(error),
            Err(error) => self.finish_edit(file, Err(error.message)),
        }
        None
    }

    /// Has {client} edit the plan of an agent, like a plugin would. The
    /// response tells that it is over, and a notice what went wrong.
    fn edit_plan(&self, client: &Attached, id: RequestId, params: PlanEditParams) {
        let (reply, ended) = flume::bounded(1);
        let editing = self.shared.edits.begin(params.agent);
        match self.bridge.plan_of(&params) {
            Some((target, path)) => self.open_editor(Some(client.id), Some(&target), &path, reply),
            None => self.notify_error(Some(params.session_id), NO_PLAN.to_owned()),
        }
        let out = client.out.clone();
        self.feeds.push(Box::pin(async move {
            let _ = ended.recv_async().await;
            drop(editing);
            match encode_result(id, &()) {
                Ok(line) => out.send(line),
                Err(error) => tracing::error!(%error, "the end of an edit did not encode"),
            }
            Fed::Done
        }));
    }

    /// Tells the user in {session}, or in the focused one.
    fn notify_error(&self, session: Option<String>, text: String) {
        let session = session
            .or_else(|| self.bridge.focused_session().map(str::to_owned))
            .unwrap_or_default();
        self.bridge.host.notify(
            session,
            HostNotice {
                text,
                level: NoticeLevel::Error,
                key: None,
                agent_id: None,
                turn_id: None,
                timeout_ms: None,
            },
        );
    }

    /// Every client draws the window, and {asked_by} sizes it.
    fn open_window(
        &mut self,
        asked_by: AskedBy,
        buf: Arc<SharedBuf>,
        config: FloatConfig,
        focus: bool,
        events: flume::Sender<WinEvent>,
        commands: flume::Receiver<WinCommand>,
    ) -> Result<(), CodecError> {
        let Some(sized_by) = self.one_client(asked_by.client).map(|client| client.id) else {
            return Ok(());
        };
        self.last_window += 1;
        let win = WindowId(self.last_window);
        // Cleared first: a change from here on is sent again as a diff.
        buf.read_if_dirty();
        let shown = BufferSnapshot {
            version: 0,
            lines: wire_lines(&[], &buf.read()),
        };
        let (orders, ordered) = flume::unbounded();
        let mut feed = WindowFeed {
            win,
            asker: asked_by.agent,
            buf,
            config,
            cursor: None,
            shown,
            next_update: Instant::now(),
            commands,
            orders: ordered,
            viewers: Vec::new(),
        };
        for client in self.frontends() {
            let focus = focus && client.id == sized_by;
            feed.show(Viewer::of(client), focus, sized_by, None)?;
        }
        let shown = self.frontends().map(|client| (client.id, None)).collect();
        self.windows.insert(
            win,
            OpenWindow {
                events,
                orders,
                sized_by,
                shown,
            },
        );
        self.window_feeds.push(Box::pin(async move {
            logged(feed.run().await, "a window update did not encode");
        }));
        Ok(())
    }

    /// {id} draws the window no more. Another client sizes it from then on,
    /// and without one the window is closed.
    fn hide_window(&mut self, win: WindowId, id: ClientId) {
        let active = self.active;
        let Some(window) = self.windows.get_mut(&win) else {
            return;
        };
        if window.shown.remove(&id).is_none() {
            return;
        }
        let _ = window.orders.send(FeedOrder::Hide(id));
        if window.sized_by != id {
            return;
        }
        let next = active
            .filter(|active| window.shown.contains_key(active))
            .or_else(|| window.shown.keys().next().copied());
        let Some(next) = next else {
            self.windows.remove(&win);
            return;
        };
        window.sized_by = next;
        if let Some(size) = window.shown[&next] {
            let _ = window.events.send(WindowEvent::Resize(size).into());
            self.tell_size(win, next, size);
        }
    }

    fn tell_size(&self, win: WindowId, sized_by: ClientId, size: Size) {
        let command = WindowCommand::SetSize { sized_by, size };
        let params = WindowCommandParams { win, command };
        logged(
            self.tell_all::<WIN_COMMAND>(&params),
            "a size did not encode",
        );
    }

    fn on_window_event(&mut self, id: ClientId, win: WindowId, event: WindowEvent) {
        let Some(window) = self.windows.get_mut(&win) else {
            return;
        };
        let Some(shown) = window.shown.get_mut(&id) else {
            return;
        };
        let sizes = window.sized_by == id;
        match event {
            WindowEvent::Resize(size) => {
                *shown = Some(size);
                if sizes {
                    let _ = window.events.send(event.into());
                    // One client alone knows its own size.
                    if window.shown.len() > 1 {
                        self.tell_size(win, id, size);
                    }
                }
            }
            WindowEvent::Close if sizes => {
                let _ = window.events.send(event.into());
                window.shown.remove(&id);
                let viewers: Vec<ClientId> = window.shown.keys().copied().collect();
                self.windows.remove(&win);
                let command = WindowCommand::Close;
                let params = WindowCommandParams { win, command };
                for viewer in viewers {
                    if let Some(client) = self.client(viewer) {
                        let told = client.out.notify::<WIN_COMMAND>(&params);
                        logged(told, "the end of a window did not encode");
                    }
                }
            }
            WindowEvent::Close => self.hide_window(win, id),
            event => {
                let event = WinEvent::By {
                    client: id,
                    event: Box::new(event.into()),
                };
                let _ = window.events.send(event);
                self.mark_active(id);
            }
        }
    }

    /// False when {id} broke the protocol. A message that is one, but makes no
    /// sense, is refused.
    fn on_line(&mut self, id: ClientId, line: &str) -> bool {
        self.bridge.meet_sessions();
        let message = match Message::decode(line) {
            Ok(message) => message,
            Err(error) => {
                tracing::warn!(%error, client = id.0, "a client broke the protocol, dropping it");
                let error = RpcError::new(PARSE_ERROR, error.to_string());
                let refusal = Message::Response(Response::error(None, error));
                if let Some(client) = self.client(id) {
                    match refusal.encode() {
                        Ok(line) => client.out.send(line),
                        Err(error) => tracing::error!(%error, "a refusal did not encode"),
                    }
                }
                return false;
            }
        };
        let (method, request) = match &message {
            Message::Request(request) => (Some(&request.method), Some(request.id.clone())),
            Message::Notification(notification) => (Some(&notification.method), None),
            Message::Response(_) => (None, None),
        };
        let method = method.and_then(|method| method::find(method));
        if method.is_some_and(|method| method.is(Mark::ByUser)) {
            self.mark_active(id);
        }
        if let Err(error) = self.on_message(id, message) {
            tracing::warn!(%error, client = id.0, "a message was not understood");
            if let Some((client, request)) = self.client(id).zip(request) {
                let error = RpcError::new(INVALID_PARAMS, error.to_string());
                logged(client.refuse(request, error), "a refusal did not encode");
            }
        }
        true
    }

    fn on_message(&mut self, id: ClientId, message: Message) -> Result<(), CodecError> {
        match message {
            Message::Notification(notification) if is_for_session(&notification.method) => {
                self.forward(id, Message::Notification(notification))
            }
            Message::Notification(notification) => self.on_notification(id, notification),
            Message::Response(response) => {
                self.on_response(id, response);
                Ok(())
            }
            Message::Request(request) => match request.method.as_str() {
                SUBSCRIBE => self.subscribe(id, request.id, read::<SUBSCRIBE>(request.params)?),
                PLAN_EDIT => {
                    let params = read::<PLAN_EDIT>(request.params)?;
                    if let Some(client) = self.clients.iter().find(|client| client.id == id) {
                        self.edit_plan(client, request.id, params);
                    }
                    Ok(())
                }
                EDITOR_SAVE => {
                    self.save_edit(id, request.id, read::<EDITOR_SAVE>(request.params)?);
                    Ok(())
                }
                method if is_for_session(method) => self.forward(id, Message::Request(request)),
                _ => self.on_request(id, request),
            },
        }
    }

    /// The streams of {session}, or of all sessions, of every client.
    fn streams(&self, session: Option<&str>) -> Vec<flume::Sender<Control>> {
        self.clients
            .iter()
            .flat_map(|client| &client.sessions)
            .filter(|(id, _)| session.is_none_or(|session| *id == session))
            .map(|(_, stream)| stream.clone())
            .collect()
    }

    fn on_request(&mut self, by: ClientId, request: Request) -> Result<(), CodecError> {
        let (id, method) = (request.id.clone(), request.method.clone());
        let ends_all = method == SHUTDOWN;
        let named = named_session(&request.params).map(str::to_owned);
        let settled = settle(match (&named, ends_all) {
            (_, true) => self.streams(None),
            (Some(session), false) => self.streams(Some(session)),
            (None, false) => Vec::new(),
        });
        let host = self.bridge.sessions.clone();
        // It gets the last records of a session before it hears that all is
        // over.
        let last = if ends_all {
            self.streams(None)
        } else {
            Vec::new()
        };
        let is_daemons = host.is_daemons();
        let Some(client) = self.client(by) else {
            return Ok(());
        };
        let out = client.out.clone();
        let refused = (is_daemons && !client.owner)
            .then(|| answer_guest(&host, &method, &request.params))
            .flatten();
        if let Some(answer) = refused {
            self.feeds.push(Box::pin(async move {
                settle(last).await;
                send_answer(&out, id, &method, answer);
                Fed::Done
            }));
            return Ok(());
        }
        if method == FILES_LIST {
            let page = client.walks.page(read::<FILES_LIST>(request.params)?);
            self.feeds.push(Box::pin(async move {
                let answer = page.await.and_then(value::<FILES_LIST>);
                send_answer(&out, id, &method, answer);
                Fed::Done
            }));
            return Ok(());
        }
        // Through here, so that the other clients hear of it.
        if method == STATE_SET
            && let Ok(StateSetParams::RemoveInputHistory { id: prompt }) =
                read::<STATE_SET>(request.params.clone())
        {
            let (reply, removed) = flume::bounded(1);
            self.remove_prompt(prompt, reply);
            self.feeds.push(Box::pin(async move {
                let answer = match removed.recv_async().await {
                    Ok(Ok(found)) => value::<STATE_SET>(StateStored::Removed { found }),
                    Ok(Err(refusal)) => Err(Refusal::from(refusal).into()),
                    Err(_) => Err(RpcError::new(INTERNAL_ERROR, HOST_STOPPED)),
                };
                send_answer(&out, id, &method, answer);
                Fed::Done
            }));
            return Ok(());
        }
        if let Some(answer) = answer_host(&host, &method, request.params.clone(), settled)? {
            let closes = matches!(method.as_str(), SESSION_CLOSE | SESSION_DELETE);
            self.feeds.push(Box::pin(async move {
                let answer = answer.await;
                settle(last).await;
                let closed = named.filter(|_| closes && answer.is_ok());
                send_answer(&out, id, &method, answer);
                match closed {
                    Some(session_id) => Fed::Closed { session_id, by },
                    None => Fed::Done,
                }
            }));
            return Ok(());
        }
        let (reply, answer) = flume::bounded(1);
        let answer_to = Box::new(move |result| {
            let _ = reply.send(result);
        });
        if !answer_request(&self.bridge, &method, request.params, answer_to)? {
            out.send(encode_error(id, unknown_method(&method))?);
            return Ok(());
        }
        self.feeds.push(Box::pin(async move {
            let stopped = |_| Err(RpcError::new(INTERNAL_ERROR, HOST_STOPPED));
            let answer = answer.recv_async().await.unwrap_or_else(stopped);
            send_answer(&out, id, &method, answer);
            Fed::Done
        }));
        Ok(())
    }

    /// {by} closed the session, so nobody else follows it any more.
    fn end_followers(&mut self, session_id: &str, by: ClientId) {
        // Opened again meanwhile.
        if self.bridge.sessions.source(session_id).is_some() {
            return;
        }
        for client in self.clients.iter_mut().filter(|client| client.id != by) {
            if client.sessions.remove(session_id).is_none() {
                continue;
            }
            self.asks.detach(client.id, session_id);
            let params = SessionParams {
                session_id: session_id.to_owned(),
            };
            let told = client.out.notify::<UNSUBSCRIBED>(&params);
            logged(told, "the end of a subscription did not encode");
        }
    }

    /// A session subscribed to again starts a new stream in place of the last.
    fn subscribe(
        &mut self,
        client: ClientId,
        id: RequestId,
        params: SubscribeParams,
    ) -> Result<(), CodecError> {
        let SubscribeParams {
            session_id,
            after_ord,
            log_version,
            held,
        } = params;
        let source = self.bridge.sessions.source(&session_id);
        let (asks, shared) = (self.asks.clone(), self.shared.clone());
        let Some(client) = self.client(client) else {
            return Ok(());
        };
        let Some(source) = source else {
            return client.refuse(id, RpcError::new(INVALID_PARAMS, UNKNOWN_SESSION));
        };
        let cursor = after_ord.map(|after_ord| Cursor {
            after_ord,
            log_version,
        });
        let (sources, asks) = SessionSources::new(source).follow(
            &session_id,
            &asks,
            client.id,
            &client.name,
            shared,
            held,
        );
        let (control, controls) = flume::unbounded();
        client.sessions.insert(session_id.clone(), control);
        let out = client.out.clone();
        if let Some(asks) = asks {
            self.ask_feeds.push(Box::pin(asks.run()));
        }
        self.feeds.push(Box::pin(async move {
            let shown = session_id.clone();
            if let Err(error) = follow(session_id, id, sources, cursor, controls, out).await {
                tracing::error!(%error, session = %shown, "session stream did not encode");
            }
            Fed::Done
        }));
        Ok(())
    }

    /// Hands {message} to the stream of its session, so that the outcome keeps
    /// its place among the events.
    fn forward(&mut self, client: ClientId, message: Message) -> Result<(), CodecError> {
        let (params, request) = match &message {
            Message::Request(request) => (
                &request.params,
                Some((request.id.clone(), request.method == SESSION_SYNC)),
            ),
            Message::Notification(notification) => (&notification.params, None),
            Message::Response(_) => return Ok(()),
        };
        let session = named_session(params).map(str::to_owned);
        let Some(client) = self.client(client) else {
            return Ok(());
        };
        let stream = session.and_then(|session| client.sessions.get(&session));
        if stream.is_some_and(|stream| stream.send(Control::Perform(message)).is_ok()) {
            return Ok(());
        }
        match request {
            // A session nobody follows has nothing left to send.
            Some((id, true)) => client.out.send(encode_result(id, &())?),
            Some((id, false)) => {
                client.refuse(id, RpcError::new(INVALID_PARAMS, NOT_FOLLOWED))?;
            }
            None => {}
        }
        Ok(())
    }

    fn on_notification(
        &mut self,
        id: ClientId,
        notification: Notification,
    ) -> Result<(), CodecError> {
        let host = self.bridge.host.clone();
        let Some(client) = self.client(id) else {
            return Ok(());
        };
        match notification.method.as_str() {
            WIN_EVENT => {
                let WindowEventParams { win, event } = read::<WIN_EVENT>(notification.params)?;
                self.on_window_event(id, win, event);
            }
            WIN_RESYNC => {
                let WindowResync { win } = read::<WIN_RESYNC>(notification.params)?;
                if let Some(window) = self.windows.get(&win) {
                    let _ = window.orders.send(FeedOrder::Resync(id));
                }
            }
            SPLASH_SHOW => {
                let show = read::<SPLASH_SHOW>(notification.params)?;
                let out = client.out.clone();
                client.splash = Some(SplashScreen::open(show, host, move |line| out.send(line)));
            }
            SPLASH_TAKEN => {
                if let Some(splash) = &client.splash {
                    splash.taken(&read::<SPLASH_TAKEN>(notification.params)?);
                }
            }
            SPLASH_HIDE => {
                let SplashHide { show } = read::<SPLASH_HIDE>(notification.params)?;
                client.splash.take_if(|splash| splash.is(show));
            }
            SCREEN => {
                let Size { width, height } = read::<SCREEN>(notification.params)?;
                client.screen = Some((width, height));
                self.tell_screens();
            }
            FILES_CANCEL => {
                let FilesCancel { walk } = read::<FILES_CANCEL>(notification.params)?;
                client.walks.cancel(walk);
            }
            UNSUBSCRIBE => {
                let SessionParams { session_id } = read::<UNSUBSCRIBE>(notification.params)?;
                client.sessions.remove(&session_id);
                self.asks.detach(id, &session_id);
            }
            method => {
                if let Some(shown) = method::find(method).filter(|method| method.is(Mark::Shown)) {
                    client.shows.insert(shown.name, notification.clone());
                    if self.active != Some(id) {
                        return Ok(());
                    }
                }
                let is_watched = |session| self.is_followed_by_others(session, id);
                if method == SESSION_CLOSED
                    && named_session(&notification.params).is_some_and(is_watched)
                {
                    return Ok(());
                }
                self.perform(id, notification)?;
            }
        }
        Ok(())
    }

    /// Plugins keep what they show of a session while anybody looks at it.
    fn is_followed_by_others(&self, session_id: &str, id: ClientId) -> bool {
        self.frontends()
            .any(|client| client.id != id && client.sessions.contains_key(session_id))
    }

    /// A call may focus a session, or open the focused one again.
    fn perform(&mut self, client: ClientId, told: Notification) -> Result<(), CodecError> {
        if told.method == TOOL_CLICK
            && let Some(client) = self.client(client)
        {
            let out = client.out.clone();
            self.bridge.redraw_for(move |body| {
                let told = out.notify::<TOOL_REDRAWN>(&body);
                logged(told, "a redrawn body did not encode");
            });
        }
        // One client alone gets everything anyway.
        let asked_by = (self.clients.len() > 1).then_some(client);
        self.bridge.perform(asked_by, told)?;
        if let Some((session, root)) = self.bridge.focused() {
            self.usage.follow(session, root, self.bridge.providers());
        }
        Ok(())
    }

    fn on_response(&mut self, id: ClientId, response: Response) {
        let request = response.id.as_ref();
        let reply = self
            .client(id)
            .zip(request)
            .and_then(|(client, request)| client.pending.remove(request));
        let Some(reply) = reply else {
            return self.asks.respond(id, response);
        };
        let refused = match reply {
            PendingReply::Acknowledged => response.into_result::<()>().err(),
            PendingReply::View(reply) => response
                .into_result::<ui::WinView>()
                .map(|view| reply.send(view.into()))
                .err(),
            PendingReply::Picker(reply) => response
                .into_result::<ui::PickerResult>()
                .map(|result| reply.send(result.into()))
                .err(),
            PendingReply::Session(reply) => match response.into_result() {
                Ok(SessionReply(value)) => {
                    let _ = reply.send(Ok(value));
                    None
                }
                Err(error) if error.code == NO_CLIENT_ATTACHED_CODE => Some(error),
                Err(error) => {
                    let _ = reply.send(Err(error.message));
                    None
                }
            },
            PendingReply::Recalled(reply) => match response.into_result::<()>() {
                Ok(()) => {
                    let _ = reply.send(Ok(()));
                    None
                }
                Err(error) if error.code == NO_CLIENT_ATTACHED_CODE => Some(error),
                Err(error) => {
                    let _ = reply.send(Err(error.message));
                    None
                }
            },
            PendingReply::Editor { file, edit } => {
                // Its editor may go on in a window of its own.
                let mut open = self.open_edits.iter_mut();
                if let Some(open) = open.find(|open| open.id == edit) {
                    open.is_over = true;
                }
                self.end_edit(file, response)
            }
            PendingReply::EditedInPlace(file) => self.end_edit(file, response),
        };
        if let Some(error) = refused {
            tracing::debug!(%error, "client did not answer");
        }
    }
}

/// Whether the stream of a session performs {method} for its client.
fn is_for_session(method: &str) -> bool {
    method::find(method).is_some_and(|method| method.route == Route::ToSession)
}

/// The first client that has something, polled in order, with its index.
async fn next_client(clients: &mut [Attached]) -> (ClientWake, usize) {
    if clients.is_empty() {
        return pending().await;
    }
    let nexts = clients.iter_mut().map(|client| Box::pin(client.next()));
    let (wake, index, _) = select_all(nexts).await;
    (wake, index)
}

fn send_answer(out: &Outbound, id: RequestId, method: &str, answer: Result<Value, RpcError>) {
    let outcome = match answer {
        Ok(result) => Outcome::Result(result),
        Err(error) => Outcome::Error(error),
    };
    let response = Response {
        jsonrpc: JsonRpc,
        id: Some(id),
        outcome,
    };
    match Message::Response(response).encode() {
        Ok(line) => out.send(line),
        Err(error) => tracing::error!(%error, method, "answer did not encode"),
    }
}

fn logged(told: Result<(), CodecError>, failed: &str) {
    if let Err(error) = told {
        tracing::error!(%error, "{failed}");
    }
}

/// Resolves once {streams} sent all that happened so far, and performed what
/// they were told before.
async fn settle(streams: Vec<flume::Sender<Control>>) {
    let settling: Vec<_> = streams
        .iter()
        .map(|stream| {
            let (settled, done) = flume::bounded(0);
            let _ = stream.send(Control::Settle(settled));
            done
        })
        .collect();
    drop(streams);
    let all = async {
        for done in settling {
            let _ = done.recv_async().await;
        }
    };
    or(all, async {
        Timer::after(AGENT_SHUTDOWN_TIMEOUT).await;
        tracing::warn!("a session stream did not settle in time");
    })
    .await;
}

/// Sends one session until its {controls} are gone.
async fn follow(
    session_id: String,
    request: RequestId,
    sources: FollowedSources,
    cursor: Option<Cursor>,
    controls: flume::Receiver<Control>,
    out: Outbound,
) -> Result<(), CodecError> {
    let opened = SessionStream::open(session_id, sources, cursor, &out, |line| {
        // Another stream took its place.
        if !controls.is_disconnected() {
            out.send(line);
        }
    })
    .await;
    let mut stream = match opened {
        Ok((stream, result)) => {
            out.send(encode_result(request, &result)?);
            stream
        }
        Err(error) => {
            let error = RpcError::new(INTERNAL_ERROR, error.to_string());
            out.send(encode_error(request, error)?);
            return Ok(());
        }
    };
    loop {
        let woken = or(async { Err(controls.recv_async().await) }, async {
            out.room().await;
            Ok(stream.next().await)
        })
        .await;
        match woken {
            Ok(line) => out.send(line?),
            Err(Ok(Control::Perform(message))) => stream.on_message(message).await?,
            Err(Ok(Control::Settle(settled))) => {
                while let Some(line) = stream.try_next()? {
                    out.send(line);
                }
                drop(settled);
            }
            Err(Err(_)) => return Ok(()),
        }
    }
}

/// Carries out an action that needs no client, and hands any other back.
fn serve_action(action: UiAction, usage: &mut UsageService) -> Option<UiAction> {
    match action {
        UiAction::ToolWake {
            root,
            message,
            fence,
            after,
            plugin,
            generation,
        } => admit_tool_wake(&root, message, fence, after, &plugin, generation),
        UiAction::UsageFetch { force, reply_tx } => usage.fetch(force, reply_tx),
        UiAction::ProviderUsageAck(ack) => usage.acknowledge(ack),
        action => return Some(action),
    }
    None
}

/// A worker whose client is gone. An action that needs one is dropped as it
/// comes, so its caller fails at once. An ask waits for the next client.
pub(super) struct Alone {
    actions: flume::Receiver<UiAction>,
    usage: UsageService,
    asks: Asks,
    ask_feeds: Tasks<()>,
}

enum AloneWake {
    Action(UiAction),
    HostGone,
    Usage(UsageNews),
    AskFeedEnded,
}

impl Alone {
    /// Serves until the host is gone and no agent waits for an answer.
    pub(super) async fn serve(self) {
        let Self {
            actions,
            mut usage,
            asks,
            mut ask_feeds,
        } = self;
        loop {
            let action = async {
                actions
                    .recv_async()
                    .await
                    .map_or(AloneWake::HostGone, AloneWake::Action)
            };
            let wake = or(
                action,
                or(async { AloneWake::Usage(usage.next().await) }, async {
                    next_done(&mut ask_feeds).await;
                    AloneWake::AskFeedEnded
                }),
            )
            .await;
            match wake {
                AloneWake::Action(action) => drop(serve_action(action, &mut usage)),
                AloneWake::HostGone => break,
                AloneWake::Usage(news) => usage.handle(news),
                AloneWake::AskFeedEnded => {}
            }
        }
        usage.shutdown();
        or(asks.settled(), async {
            loop {
                next_done(&mut ask_feeds).await;
            }
        })
        .await;
    }
}

/// Where the live agent that asked finds {path}.
fn worker_path(target: Option<&AgentRef>, path: &Path) -> Option<PathBuf> {
    match target {
        Some(target) => {
            target.validate_live().ok()?;
            let config = target.effective_config().ok().flatten()?;
            Some(config.context.cwd().join(path))
        }
        None => path.is_absolute().then(|| path.to_owned()),
    }
}

/// Why a file does not go to an editor.
#[derive(Debug, Error)]
enum NotEditable {
    #[error("the agent that asked is not live")]
    NoAgent,
    #[error("it is not a regular file")]
    NotAFile,
    #[error("it is larger than {} MiB", EDITOR_CONTENT_LIMIT >> 20)]
    TooLarge,
    #[error("it is not UTF-8 text")]
    NotText,
    #[error("its path is not UTF-8 text")]
    PathNotText,
    #[error(transparent)]
    Unreadable(io::Error),
}

/// Only a regular file is read: opening a pipe could block for good.
fn editor_content(path: &Path) -> Result<String, NotEditable> {
    match fs::metadata(path) {
        Ok(file) if !file.is_file() => Err(NotEditable::NotAFile),
        Ok(file) if file.len() > EDITOR_CONTENT_LIMIT => Err(NotEditable::TooLarge),
        Ok(_) => fs::read_to_string(path).map_err(|error| match error.kind() {
            ErrorKind::InvalidData => NotEditable::NotText,
            _ => NotEditable::Unreadable(error),
        }),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(String::new()),
        Err(error) => Err(NotEditable::Unreadable(error)),
    }
}

/// Saves the edited {content}, unless the file no longer has what is {known} of
/// it. A client that heard no answer asks again, when it may be saved already.
fn write_back(path: &Path, known: &str, content: &str) -> Result<(), String> {
    match editor_content(path) {
        Ok(current) if current == content && path.exists() => Ok(()),
        Ok(current) if current == known => fs::write(path, content).map_err(|e| e.to_string()),
        Ok(_) => Err(CHANGED_MEANWHILE.to_owned()),
        Err(error) => Err(error.to_string()),
    }
}

/// A client on the receiving end of a [`WindowFeed`].
struct Viewer {
    id: ClientId,
    out: Outbound,
}

impl Viewer {
    fn of(client: &Attached) -> Self {
        Self {
            id: client.id,
            out: client.out.clone(),
        }
    }
}

/// Who a plugin opens a window for.
struct AskedBy {
    client: Option<ClientId>,
    agent: Option<Asker>,
}

/// Sends one window's buffer changes and commands to the clients that draw
/// it. Ends once the window is closed from either side.
struct WindowFeed {
    win: WindowId,
    asker: Option<Asker>,
    buf: Arc<SharedBuf>,
    /// As the commands so far left it, for a client that comes later.
    config: FloatConfig,
    cursor: Option<usize>,
    /// What every viewer has once it handled everything sent so far.
    shown: BufferSnapshot,
    next_update: Instant,
    commands: flume::Receiver<WinCommand>,
    orders: flume::Receiver<FeedOrder>,
    viewers: Vec<Viewer>,
}

enum FeedWake {
    ClientClosed,
    Order(FeedOrder),
    Command(WinCommand),
    Changed(Arc<Vec<SnapshotLine>>),
}

impl WindowFeed {
    /// Opens the window for {viewer} as it is now.
    fn show(
        &mut self,
        viewer: Viewer,
        focus: bool,
        sized_by: ClientId,
        size: Option<Size>,
    ) -> Result<(), CodecError> {
        let open = WindowOpen {
            asker: self.asker,
            win: self.win,
            config: self.config.clone().into(),
            focus,
            buffer: self.shown.clone(),
            sized_by,
            size,
        };
        viewer.out.notify::<WIN_OPEN>(&open)?;
        if let Some(line) = self.cursor {
            let command = WindowCommand::SetCursor { line };
            let params = WindowCommandParams {
                win: self.win,
                command,
            };
            viewer.out.notify::<WIN_COMMAND>(&params)?;
        }
        self.viewers.push(viewer);
        Ok(())
    }

    fn tell<M: Method>(&self, params: &M::Params) -> Result<(), CodecError> {
        let line = notice::<M>(params)?;
        for viewer in &self.viewers {
            viewer.out.send(line.clone());
        }
        Ok(())
    }

    async fn run(mut self) -> Result<(), CodecError> {
        loop {
            match self.next_wake().await {
                FeedWake::ClientClosed => return Ok(()),
                FeedWake::Order(FeedOrder::Show(viewer, sized_by, size)) => {
                    self.show(viewer, false, sized_by, size)?;
                }
                FeedWake::Order(FeedOrder::Hide(id)) => {
                    self.viewers.retain(|viewer| viewer.id != id);
                }
                FeedWake::Order(FeedOrder::Resync(id)) => {
                    let fresh = self.update(BufferUpdate::Snapshot(self.shown.clone()));
                    for viewer in self.viewers.iter().filter(|viewer| viewer.id == id) {
                        viewer.out.notify::<WIN_UPDATE>(&fresh)?;
                    }
                }
                FeedWake::Command(command) => {
                    // Lua writes lines and then moves the cursor to one of
                    // them, so the lines have to arrive first.
                    if let Some(lines) = self.buf.read_if_dirty() {
                        self.send_lines(&lines)?;
                    }
                    match &command {
                        WinCommand::SetConfig(patch) => self.config.apply_patch(patch.clone()),
                        WinCommand::SetVisible(visible) => self.config.visible = *visible,
                        WinCommand::SetCursor(line) => self.cursor = Some(*line),
                        WinCommand::ScrollHeard(client) => {
                            self.tell_scroll_heard(*client)?;
                            continue;
                        }
                        WinCommand::Close => {}
                    }
                    let command = WindowCommand::from(command);
                    let closed = command == WindowCommand::Close;
                    let win = self.win;
                    self.tell::<WIN_COMMAND>(&WindowCommandParams { win, command })?;
                    if closed {
                        return Ok(());
                    }
                }
                FeedWake::Changed(lines) => {
                    self.send_lines(&lines)?;
                    self.next_update = Instant::now() + UPDATE_INTERVAL;
                }
            }
        }
    }

    /// The others did not scroll.
    fn tell_scroll_heard(&self, client: Option<ClientId>) -> Result<(), CodecError> {
        let (win, command) = (self.win, WindowCommand::ScrollHeard);
        let params = WindowCommandParams { win, command };
        let mut viewers = self.viewers.iter();
        match viewers.find(|viewer| Some(viewer.id) == client) {
            Some(viewer) => viewer.out.notify::<WIN_COMMAND>(&params),
            None => Ok(()),
        }
    }

    async fn next_wake(&self) -> FeedWake {
        or(
            async {
                self.orders
                    .recv_async()
                    .await
                    .map_or(FeedWake::ClientClosed, FeedWake::Order)
            },
            or(
                async {
                    FeedWake::Command(
                        self.commands
                            .recv_async()
                            .await
                            .unwrap_or(WinCommand::Close),
                    )
                },
                async {
                    Timer::at(self.next_update).await;
                    loop {
                        let changed = self.buf.changed();
                        if let Some(lines) = self.buf.read_if_dirty() {
                            return FeedWake::Changed(lines);
                        }
                        changed.await;
                    }
                },
            ),
        )
        .await
    }

    fn send_lines(&mut self, lines: &[SnapshotLine]) -> Result<(), CodecError> {
        match advance(&mut self.shown, lines) {
            Some(change) => self.tell::<WIN_UPDATE>(&self.update(BufferUpdate::Diff(change))),
            None => Ok(()),
        }
    }

    fn update(&self, update: BufferUpdate) -> WindowUpdate {
        WindowUpdate {
            win: self.win,
            update,
        }
    }
}
