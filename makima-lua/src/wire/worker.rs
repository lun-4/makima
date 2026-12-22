//! The worker's side: owns the window buffers and the reply channels Lua
//! waits on.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use makima_agent::journal::Cursor;
use makima_agent::{AgentRef, SharedBuf, SnapshotLine};
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::method::{
    SESSION_SYNC, SUBSCRIBE, TOOL_REDRAWN, UI_ACTION, UNSUBSCRIBE, WIN_COMMAND, WIN_EVENT,
    WIN_OPEN, WIN_RESYNC, WIN_UPDATE,
};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, NO_CLIENT_ATTACHED_CODE, Notification,
    Request, RequestId, Response, RpcError,
};
use makima_protocol::session::SessionReply;
use makima_protocol::subscribe::{SessionParams, SubscribeParams};
use makima_protocol::ui;
use makima_protocol::window::{
    WindowCommand, WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowKind,
    WindowOpen, WindowResync, WindowUpdate,
};
use serde::Serialize;
use serde_json::from_value;
use smol::Timer;
use smol::future::or;

use super::asks::Asks;
use super::call::{HostBridge, HostCall, answer_request};
use super::convert::{wire_lines, wire_picker};
use super::session::{
    FollowedSources, SessionSources, SessionStream, is_session_call, named_session,
};
use super::shown::advance;
use super::surface::{AttachedRenderer, Pushed, any_changed};
use super::views::Attached;
use super::{
    ClientPacket, HostEnd, LOOPBACK_CLIENT, LOOPBACK_NAME, Packet, Tasks, encode_error,
    encode_notification, encode_result, next_done, unknown_method,
};
use crate::provider_usage::{Fetched, UsageService};
use crate::tool_wake::admit_tool_wake;
use crate::{FloatConfig, PickerResult, UiAction, UiReply, WinCommand, WinEvent, WinView};

/// Changes within one interval travel as one diff, so a plugin that appends
/// line by line does not send one message per line. Surfaces keep to the same
/// pace.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
/// A larger file is not read into a message.
const EDITOR_CONTENT_LIMIT: u64 = 8 * 1024 * 1024;
const EDITOR_FAILED: i32 = -1;
const NOT_FOLLOWED: &str = "the client does not follow this session";

pub(super) struct Worker {
    actions: flume::Receiver<UiAction>,
    client: flume::Receiver<ClientPacket>,
    out: Outbound,
    last_request: i64,
    last_window: u64,
    pending: HashMap<RequestId, PendingReply>,
    windows: HashMap<WindowId, OpenWindow>,
    feeds: Tasks<()>,
    surfaces: Vec<Box<dyn Pushed>>,
    next_push: Instant,
    bridge: HostBridge,
    usage: UsageService,
    /// The streams of the subscribed sessions. Dropping one ends it.
    sessions: HashMap<String, flume::Sender<Message>>,
    asks: Asks,
    /// One per session that was subscribed to, until its agents are gone.
    ask_feeds: Tasks<()>,
    _renderer: AttachedRenderer,
}

/// Dropping one closes the channel its Lua caller waits on, which is how the
/// caller learns that no UI will answer.
enum PendingReply {
    /// Lua does not wait for this one.
    Acknowledged,
    View(flume::Sender<WinView>),
    Picker(flume::Sender<PickerResult>),
    Session(flume::Sender<UiReply>),
    Editor {
        reply: flume::Sender<i32>,
        path: Option<PathBuf>,
    },
}

/// Lives until the client reports the window closed. Dropping it ends the
/// window's [`WindowFeed`].
struct OpenWindow {
    events: flume::Sender<WinEvent>,
    resync: flume::Sender<()>,
}

enum Wake {
    Action(UiAction),
    Client(ClientPacket),
    Disconnected,
    FeedEnded,
    UsageFetched(Fetched),
    SurfaceChanged,
}

impl Worker {
    pub(super) fn new(
        host: impl Into<HostEnd>,
        client: flume::Receiver<ClientPacket>,
        out: flume::Sender<Packet>,
    ) -> Self {
        let HostEnd {
            actions,
            pushed,
            toasts,
            events,
            provider_stale,
            own_theme,
        } = host.into();
        let out = Outbound(out);
        let redrawn = out.clone();
        Self {
            actions,
            client,
            out,
            last_request: 0,
            last_window: 0,
            pending: HashMap::new(),
            windows: HashMap::new(),
            feeds: Tasks::new(),
            surfaces: pushed,
            next_push: Instant::now(),
            usage: UsageService::new(events.clone(), provider_stale),
            bridge: HostBridge::new(events, own_theme, move |body| {
                if let Err(error) = redrawn.notify(TOOL_REDRAWN, &body) {
                    tracing::error!(%error, id = body.id, "a redrawn body did not encode");
                }
            }),
            sessions: HashMap::new(),
            asks: Asks::default(),
            ask_feeds: Tasks::new(),
            _renderer: AttachedRenderer::attach(toasts),
        }
    }

    /// Serves the client until it or the host is gone, then nobody.
    #[cfg(test)]
    pub(super) async fn serve(self) {
        self.converse().await.serve().await;
    }

    /// Takes `self`, so all pending replies and windows are dropped on return.
    pub(super) async fn converse(mut self) -> Alone {
        loop {
            let handled = match self.next_wake().await {
                Wake::Action(action) => self.on_action(action).await,
                Wake::Client(packet) => self.on_packet(packet).await,
                Wake::Disconnected => break,
                Wake::FeedEnded => Ok(()),
                Wake::UsageFetched(fetched) => {
                    self.usage.complete(fetched);
                    Ok(())
                }
                Wake::SurfaceChanged => {
                    self.next_push = Instant::now() + UPDATE_INTERVAL;
                    self.push_surfaces()
                }
            };
            if let Err(error) = handled {
                tracing::error!(%error, "worker protocol failed, dropping the client");
                break;
            }
        }
        self.asks.leave(LOOPBACK_CLIENT);
        Alone {
            actions: self.actions,
            usage: self.usage,
            asks: self.asks,
            ask_feeds: self.ask_feeds,
        }
    }

    async fn next_wake(&mut self) -> Wake {
        let Self {
            actions,
            client,
            feeds,
            ask_feeds,
            surfaces,
            next_push,
            usage,
            ..
        } = self;
        or(
            async {
                client
                    .recv_async()
                    .await
                    .map_or(Wake::Disconnected, Wake::Client)
            },
            or(
                async {
                    actions
                        .recv_async()
                        .await
                        .map_or(Wake::Disconnected, Wake::Action)
                },
                or(
                    or(
                        async {
                            or(next_done(feeds), next_done(ask_feeds)).await;
                            Wake::FeedEnded
                        },
                        async { Wake::UsageFetched(usage.next_fetched().await) },
                    ),
                    async {
                        Timer::at(*next_push).await;
                        any_changed(surfaces).await;
                        Wake::SurfaceChanged
                    },
                ),
            ),
        )
        .await
    }

    /// Sends every surface the client does not have as it is now.
    pub(super) fn push_surfaces(&mut self) -> Result<(), CodecError> {
        for surface in &mut self.surfaces {
            if let Some(line) = surface.next_message()? {
                self.out.send(Packet::Line(line));
            }
        }
        Ok(())
    }

    async fn on_action(&mut self, action: UiAction) -> Result<(), CodecError> {
        let action = match serve_action(action, &mut self.usage) {
            Some(action) => action,
            None => return self.push_surfaces(),
        };
        // An action can name what was published before it: a menu its bar
        // item.
        self.push_surfaces()?;
        match action {
            // `serve_action` took these.
            UiAction::ToolWake { .. }
            | UiAction::UsageFetch { .. }
            | UiAction::ProviderUsageAck(_) => Ok(()),
            UiAction::OpenWin {
                buf,
                config,
                focus,
                event_tx,
                cmd_rx,
            } => self.open_window(buf, config, focus, event_tx, cmd_rx),
            UiAction::Notice { text, level } => self.out.notify(
                UI_ACTION,
                &ui::UiAction::Notice {
                    text,
                    level: level.into(),
                },
            ),
            UiAction::SetWindowTitle(title) => self
                .out
                .notify(UI_ACTION, &ui::UiAction::SetWindowTitle { title }),
            UiAction::MessageLabelChanged(label) => self.out.notify(
                UI_ACTION,
                &ui::UiAction::MessageLabelChanged {
                    label: label.into(),
                },
            ),
            UiAction::Builtin { action, anchor } => self.out.notify(
                UI_ACTION,
                &ui::UiAction::Builtin {
                    action: action.into(),
                    anchor,
                },
            ),
            UiAction::WinRestView { scroll_top } => self.request(
                &ui::UiAction::WinRestView { scroll_top },
                PendingReply::Acknowledged,
            ),
            UiAction::WinSaveView { reply_tx } => {
                self.request(&ui::UiAction::WinSaveView, PendingReply::View(reply_tx))
            }
            UiAction::OpenListPicker {
                id,
                items,
                config,
                reply_tx,
            } => self.request(
                &ui::UiAction::OpenListPicker(wire_picker(id, items, config)),
                PendingReply::Picker(reply_tx),
            ),
            UiAction::Session { req, reply_tx } => self.request(
                &ui::UiAction::Session {
                    request: req.into(),
                },
                PendingReply::Session(reply_tx),
            ),
            UiAction::OpenEditor {
                target,
                path,
                reply_tx,
            } => self.open_editor(target, path, reply_tx).await,
        }
    }

    fn next_request(&mut self) -> RequestId {
        self.last_request += 1;
        RequestId::Number(self.last_request)
    }

    fn request(&mut self, action: &ui::UiAction, reply: PendingReply) -> Result<(), CodecError> {
        let id = self.next_request();
        self.request_as(id, action, reply)
    }

    fn request_as(
        &mut self,
        id: RequestId,
        action: &ui::UiAction,
        reply: PendingReply,
    ) -> Result<(), CodecError> {
        let request = Message::Request(Request::new(id.clone(), UI_ACTION, action)?).encode()?;
        self.pending.insert(id, reply);
        self.out.send(Packet::Line(request));
        Ok(())
    }

    async fn open_editor(
        &mut self,
        target: Option<AgentRef>,
        path: PathBuf,
        reply: flume::Sender<i32>,
    ) -> Result<(), CodecError> {
        let absolute = worker_path(target.as_ref(), &path);
        let content = match absolute.clone() {
            Some(path) => smol::unblock(move || editor_content(&path)).await,
            None => None,
        };
        let request = ui::OpenEditor {
            session_id: target
                .as_ref()
                .and_then(|target| target.manager().journal().session_id()),
            agent: target.as_ref().map(AgentRef::id),
            file_name: path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default(),
            content,
        };
        let id = self.next_request();
        self.out.send(Packet::EditorTarget {
            request: id.clone(),
            target,
            path,
        });
        self.request_as(
            id,
            &ui::UiAction::OpenEditor(request),
            PendingReply::Editor {
                reply,
                path: absolute,
            },
        )
    }

    fn open_window(
        &mut self,
        buf: Arc<SharedBuf>,
        config: FloatConfig,
        focus: bool,
        events: flume::Sender<WinEvent>,
        commands: flume::Receiver<WinCommand>,
    ) -> Result<(), CodecError> {
        self.last_window += 1;
        let win = WindowId(self.last_window);
        // Cleared first: a change from here on is sent again as a diff.
        buf.read_if_dirty();
        let shown = BufferSnapshot {
            version: 0,
            lines: wire_lines(&[], &buf.read()),
        };
        let open = WindowOpen {
            win,
            kind: WindowKind::Plugin,
            config: config.into(),
            focus,
            buffer: shown,
            sized_by: LOOPBACK_CLIENT,
            size: None,
        };
        self.out.notify(WIN_OPEN, &open)?;
        let (resync_tx, resync) = flume::unbounded();
        self.windows.insert(
            win,
            OpenWindow {
                events,
                resync: resync_tx,
            },
        );
        let feed = WindowFeed {
            win,
            buf,
            shown: open.buffer,
            next_update: Instant::now(),
            commands,
            resync,
            out: self.out.clone(),
        };
        self.feeds.push(Box::pin(async move {
            if let Err(error) = feed.run().await {
                tracing::error!(%error, ?win, "window update did not encode");
            }
        }));
        Ok(())
    }

    async fn on_packet(&mut self, packet: ClientPacket) -> Result<(), CodecError> {
        match packet {
            ClientPacket::Line { line, attached } => self.on_line(&line, attached).await,
            ClientPacket::InProcess(call) => {
                self.bridge.perform(HostCall::InProcess(call));
                Ok(())
            }
        }
    }

    async fn on_line(&mut self, line: &str, attached: Option<Attached>) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Notification(notification) if is_session_call(&notification.method) => {
                self.forward(Message::Notification(notification))?;
            }
            Message::Notification(notification) => {
                self.on_notification(notification, attached)?;
            }
            Message::Response(response) => self.on_response(response).await,
            Message::Request(request) => match (request.method.as_str(), attached) {
                (SUBSCRIBE, Some(Attached::Streams(sources))) => {
                    self.subscribe(request.id, from_value(request.params)?, *sources);
                }
                (method, _) if is_session_call(method) => {
                    self.forward(Message::Request(request))?;
                }
                _ => self.on_request(request)?,
            },
        }
        Ok(())
    }

    fn on_request(&mut self, request: Request) -> Result<(), CodecError> {
        let (id, method) = (request.id.clone(), request.method.clone());
        let Some(answer) = answer_request(&self.bridge, request)? else {
            let refusal = encode_error(id, unknown_method(&method))?;
            self.out.send(Packet::Line(refusal));
            return Ok(());
        };
        let out = self.out.clone();
        self.feeds.push(Box::pin(async move {
            match answer.await {
                Ok(line) => out.send(Packet::Line(line)),
                Err(error) => tracing::error!(%error, method, "answer did not encode"),
            }
        }));
        Ok(())
    }

    /// A session subscribed to again starts a new stream in place of the last.
    fn subscribe(&mut self, id: RequestId, params: SubscribeParams, sources: SessionSources) {
        let SubscribeParams {
            session_id,
            after_ord,
            log_version,
        } = params;
        let cursor = after_ord.map(|after_ord| Cursor {
            after_ord,
            log_version,
        });
        let (sources, asks) =
            sources.follow(&session_id, &self.asks, LOOPBACK_CLIENT, LOOPBACK_NAME);
        if let Some(asks) = asks {
            self.ask_feeds.push(Box::pin(asks.run()));
        }
        let (control, controls) = flume::unbounded();
        self.sessions.insert(session_id.clone(), control);
        let out = self.out.clone();
        self.feeds.push(Box::pin(async move {
            let shown = session_id.clone();
            if let Err(error) = follow(session_id, id, sources, cursor, controls, out).await {
                tracing::error!(%error, session = %shown, "session stream did not encode");
            }
        }));
    }

    /// Hands {message} to the stream of its session, so that the outcome keeps
    /// its place among the events.
    fn forward(&self, message: Message) -> Result<(), CodecError> {
        let (params, request) = match &message {
            Message::Request(request) => (
                &request.params,
                Some((request.id.clone(), request.method == SESSION_SYNC)),
            ),
            Message::Notification(notification) => (&notification.params, None),
            Message::Response(_) => return Ok(()),
        };
        let stream = named_session(params).and_then(|session| self.sessions.get(session));
        if stream.is_some_and(|stream| stream.send(message).is_ok()) {
            return Ok(());
        }
        let answer = match request {
            // A session nobody follows has nothing left to send.
            Some((id, true)) => encode_result(id, &())?,
            Some((id, false)) => encode_error(id, RpcError::new(INVALID_PARAMS, NOT_FOLLOWED))?,
            None => return Ok(()),
        };
        self.out.send(Packet::Line(answer));
        Ok(())
    }

    fn on_notification(
        &mut self,
        notification: Notification,
        attached: Option<Attached>,
    ) -> Result<(), CodecError> {
        match notification.method.as_str() {
            WIN_EVENT => {
                let WindowEventParams { win, event } = from_value(notification.params)?;
                let closed = event == WindowEvent::Close;
                if let Some(window) = self.windows.get(&win) {
                    let _ = window.events.send(event.into());
                }
                if closed {
                    self.windows.remove(&win);
                }
            }
            WIN_RESYNC => {
                let WindowResync { win } = from_value(notification.params)?;
                if let Some(window) = self.windows.get(&win) {
                    let _ = window.resync.send(());
                }
            }
            UNSUBSCRIBE => {
                let SessionParams { session_id } = from_value(notification.params)?;
                self.sessions.remove(&session_id);
                self.asks.detach(LOOPBACK_CLIENT, &session_id);
            }
            _ => {
                if let Some(call) = HostCall::decode(notification, attached)? {
                    self.perform(call);
                }
            }
        }
        Ok(())
    }

    fn perform(&mut self, call: HostCall) {
        let focused = match &call {
            HostCall::Views(sessions) => sessions
                .iter()
                .find(|session| session.view.focused)
                .map(|session| (session.view.session_id.clone(), session.provider.clone())),
            _ => None,
        };
        self.bridge.perform(call);
        if let Some((session, provider)) = focused {
            self.usage.follow(&session, provider);
        }
    }

    async fn on_response(&mut self, response: Response) {
        let Some(reply) = response.id.as_ref().and_then(|id| self.pending.remove(id)) else {
            return self.asks.respond(LOOPBACK_CLIENT, response);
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
            PendingReply::Editor { reply, path } => {
                match response.into_result::<ui::EditorResult>() {
                    Ok(ui::EditorResult { exit_code, content }) => {
                        let _ = reply.send(match content {
                            Some(content) => write_back(path, content, exit_code).await,
                            None => exit_code,
                        });
                        None
                    }
                    Err(error) => Some(error),
                }
            }
        };
        if let Some(error) = refused {
            tracing::debug!(%error, "client did not answer");
        }
    }
}

/// Sends one session until its {controls} are gone.
async fn follow(
    session_id: String,
    request: RequestId,
    sources: FollowedSources,
    cursor: Option<Cursor>,
    controls: flume::Receiver<Message>,
    out: Outbound,
) -> Result<(), CodecError> {
    let opened = SessionStream::open(session_id, sources, cursor, |line| {
        out.send(Packet::Line(line));
    })
    .await;
    let mut stream = match opened {
        Ok((stream, result)) => {
            out.send(Packet::Line(encode_result(request, &result)?));
            stream
        }
        Err(error) => {
            let error = RpcError::new(INTERNAL_ERROR, error.to_string());
            out.send(Packet::Line(encode_error(request, error)?));
            return Ok(());
        }
    };
    loop {
        let woken = or(async { Err(controls.recv_async().await) }, async {
            Ok(stream.next().await)
        })
        .await;
        match woken {
            Ok(line) => out.send(Packet::Line(line?)),
            Err(Ok(message)) => stream.on_message(message).await?,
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
    UsageFetched(Fetched),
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
                or(
                    async { AloneWake::UsageFetched(usage.next_fetched().await) },
                    async {
                        next_done(&mut ask_feeds).await;
                        AloneWake::AskFeedEnded
                    },
                ),
            )
            .await;
            match wake {
                AloneWake::Action(action) => drop(serve_action(action, &mut usage)),
                AloneWake::HostGone => break,
                AloneWake::UsageFetched(fetched) => usage.complete(fetched),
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

/// Where the agent that asked would find {path}, like the TUI resolves it.
fn worker_path(target: Option<&AgentRef>, path: &Path) -> Option<PathBuf> {
    match target {
        Some(target) => {
            let config = target.effective_config().ok().flatten()?;
            Some(config.context.cwd().join(path))
        }
        None => path.is_absolute().then(|| path.to_owned()),
    }
}

/// Only a regular file is read: opening a pipe could block for good.
fn editor_content(path: &Path) -> Option<String> {
    match std::fs::metadata(path) {
        Ok(file) if file.is_file() && file.len() <= EDITOR_CONTENT_LIMIT => {
            std::fs::read_to_string(path).ok()
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Some(String::new()),
        Ok(_) | Err(_) => None,
    }
}

async fn write_back(path: Option<PathBuf>, content: String, exit_code: i32) -> i32 {
    let Some(path) = path else {
        return EDITOR_FAILED;
    };
    let shown = path.display().to_string();
    match smol::unblock(move || std::fs::write(path, content)).await {
        Ok(()) => exit_code,
        Err(error) => {
            tracing::error!(%error, path = %shown, "edited file was not saved");
            EDITOR_FAILED
        }
    }
}

/// Sends one window's buffer changes and commands. Ends once the window is
/// closed from either side.
struct WindowFeed {
    win: WindowId,
    buf: Arc<SharedBuf>,
    /// What the client has once it handled everything sent so far.
    shown: BufferSnapshot,
    next_update: Instant,
    commands: flume::Receiver<WinCommand>,
    resync: flume::Receiver<()>,
    out: Outbound,
}

enum FeedWake {
    ClientClosed,
    Resync,
    Command(WindowCommand),
    Changed(Arc<Vec<SnapshotLine>>),
}

impl WindowFeed {
    async fn run(mut self) -> Result<(), CodecError> {
        loop {
            match self.next_wake().await {
                FeedWake::ClientClosed => return Ok(()),
                FeedWake::Resync => {
                    self.send_update(BufferUpdate::Snapshot(self.shown.clone()))?;
                }
                FeedWake::Command(command) => {
                    // Lua writes lines and then moves the cursor to one of
                    // them, so the lines have to arrive first.
                    if let Some(lines) = self.buf.read_if_dirty() {
                        self.send_lines(&lines)?;
                    }
                    let closed = command == WindowCommand::Close;
                    self.out.notify(
                        WIN_COMMAND,
                        &WindowCommandParams {
                            win: self.win,
                            command,
                        },
                    )?;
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

    async fn next_wake(&self) -> FeedWake {
        or(
            async {
                match self.resync.recv_async().await {
                    Ok(()) => FeedWake::Resync,
                    Err(_) => FeedWake::ClientClosed,
                }
            },
            or(
                async {
                    FeedWake::Command(
                        self.commands
                            .recv_async()
                            .await
                            .map_or(WindowCommand::Close, Into::into),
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
            Some(change) => self.send_update(BufferUpdate::Diff(change)),
            None => Ok(()),
        }
    }

    fn send_update(&self, update: BufferUpdate) -> Result<(), CodecError> {
        self.out.notify(
            WIN_UPDATE,
            &WindowUpdate {
                win: self.win,
                update,
            },
        )
    }
}

#[derive(Clone)]
struct Outbound(flume::Sender<Packet>);

impl Outbound {
    fn notify(&self, method: &str, params: &impl Serialize) -> Result<(), CodecError> {
        self.send(Packet::Line(encode_notification(method, params)?));
        Ok(())
    }

    /// A client that is gone shows up as a closed inbound channel, which is
    /// where the worker reacts to it.
    fn send(&self, packet: Packet) {
        let _ = self.0.send(packet);
    }
}
