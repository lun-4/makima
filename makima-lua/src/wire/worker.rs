//! The worker's side: owns the window buffers and the reply channels Lua
//! waits on.

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{fs, io};

use futures::stream::StreamExt;
use makima_agent::journal::Cursor;
use makima_agent::{AgentId, AgentRef, SharedBuf, SnapshotLine};
use makima_domain::id::MakimaId;
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::frontend::WorkerNotice;
use makima_protocol::method::{
    PLAN_EDIT, SESSION_SYNC, SHUTDOWN, SPLASH_HIDE, SPLASH_SHOW, SPLASH_TAKEN, SUBSCRIBE,
    TOOL_REDRAWN, UI_ACTION, UNSUBSCRIBE, WIN_COMMAND, WIN_EVENT, WIN_OPEN, WIN_RESYNC, WIN_UPDATE,
    WORKER_NOTICE,
};
use makima_protocol::plan::PlanEditParams;
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, NO_CLIENT_ATTACHED_CODE, Notification,
    Request, RequestId, Response, RpcError,
};
use makima_protocol::session::SessionReply;
use makima_protocol::splash::{SplashHide, SplashShow};
use makima_protocol::subscribe::{SessionParams, SubscribeParams};
use makima_protocol::ui;
use makima_protocol::window::{
    WindowCommand, WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowOpen,
    WindowResync, WindowUpdate,
};
use serde::Serialize;
use serde_json::from_value;
use smol::Timer;
use smol::future::or;
use tempfile::NamedTempFile;
use thiserror::Error;

use super::asks::Asks;
use super::call::{HostBridge, HostCall, answer_request};
use super::convert::{wire_lines, wire_picker};
use super::host::answer_host;
use super::session::{
    FollowedSources, SessionSources, SessionStream, is_session_call, named_session,
};
use super::shown::advance;
use super::splash::{SplashScreen, painted};
use super::surface::{AttachedRenderer, Pushed, any_changed};
use super::{
    HostEnd, LOOPBACK_CLIENT, LOOPBACK_NAME, Tasks, UNKNOWN_SESSION, encode_error,
    encode_notification, encode_result, next_done, unknown_method,
};
use crate::plan_approval::PlanEdits;
use crate::provider_usage::{UsageNews, UsageService};
use crate::session_host::AGENT_SHUTDOWN_TIMEOUT;
use crate::tool_wake::admit_tool_wake;
use crate::{
    FloatConfig, HostNotice, NoticeLevel, PickerResult, UiAction, UiReply, WinCommand, WinEvent,
    WinView,
};

/// Changes within one interval travel as one diff, so a plugin that appends
/// line by line does not send one message per line. Surfaces keep to the same
/// pace.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
/// A larger file is not read into a message.
const EDITOR_CONTENT_LIMIT: u64 = 8 * 1024 * 1024;
const EDITOR_FAILED: i32 = -1;
/// Followed by the path and the reason.
const NOT_EDITED: &str = "could not edit";
const CHANGED_MEANWHILE: &str = "it changed while the editor was open";
const NO_PLAN: &str = "could not edit the plan: the agent works on none any more";
const NOT_FOLLOWED: &str = "the client does not follow this session";

pub(super) struct Worker {
    actions: flume::Receiver<UiAction>,
    client: flume::Receiver<String>,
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
    sessions: HashMap<String, flume::Sender<Control>>,
    splash: Option<SplashScreen>,
    edits: Tasks<EditNews>,
    /// What an approval of an edited plan waits for.
    plan_edits: PlanEdits,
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
        file: EditedFile,
        /// What the client got.
        sent: String,
    },
}

/// A file on its way through a client's editor.
struct EditedFile {
    session_id: Option<MakimaId>,
    agent: Option<AgentId>,
    path: PathBuf,
    reply: flume::Sender<i32>,
}

/// The disk is read and written next to the loop, which has clients to
/// answer.
enum EditNews {
    Read(EditedFile, Result<String, NotEditable>),
    /// With the editor's exit code.
    Saved(EditedFile, Result<i32, String>),
}

/// What the worker has the stream of a session do, in order.
enum Control {
    Perform(Message),
    /// Send all that happened so far. Dropped once that is out.
    Settle(flume::Sender<Infallible>),
}

/// Lives until the client reports the window closed. Dropping it ends the
/// window's [`WindowFeed`].
struct OpenWindow {
    events: flume::Sender<WinEvent>,
    resync: flume::Sender<()>,
}

enum Wake {
    Action(UiAction),
    Client(String),
    Disconnected,
    FeedEnded,
    Usage(UsageNews),
    SurfaceChanged,
    BranchRead,
    Edit(EditNews),
    Notice(WorkerNotice),
}

impl Worker {
    pub(super) fn new(
        host: impl Into<HostEnd>,
        client: flume::Receiver<String>,
        out: flume::Sender<String>,
    ) -> Self {
        let HostEnd {
            actions,
            pushed,
            toasts,
            events,
            sessions,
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
            bridge: HostBridge::new(events, sessions, own_theme, move |body| {
                if let Err(error) = redrawn.notify(TOOL_REDRAWN, &body) {
                    tracing::error!(%error, id = body.id, "a redrawn body did not encode");
                }
            }),
            sessions: HashMap::new(),
            splash: None,
            edits: Tasks::new(),
            plan_edits: PlanEdits::default(),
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
                Wake::Client(line) => self.on_line(&line),
                Wake::Disconnected => break,
                Wake::FeedEnded => Ok(()),
                Wake::Usage(news) => {
                    self.usage.handle(news);
                    Ok(())
                }
                Wake::BranchRead => {
                    self.bridge.show_branches();
                    Ok(())
                }
                Wake::Edit(news) => self.on_edit(news),
                Wake::Notice(notice) => self.out.notify(WORKER_NOTICE, &notice),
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
        self.end_sessions().await;
        // What the user edited is saved even if the client is gone by now.
        while let Some(news) = self.edits.next().await {
            if let EditNews::Saved(file, saved) = news {
                self.finish_edit(file, saved);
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

    /// Saves and releases the sessions of a client that went without asking
    /// for it.
    async fn end_sessions(&mut self) {
        let streams = self.sessions.drain().map(|(_, stream)| stream).collect();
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
            client,
            feeds,
            ask_feeds,
            surfaces,
            next_push,
            usage,
            splash,
            edits,
            bridge,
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
                            or(next_done(feeds), or(next_done(ask_feeds), painted(splash))).await;
                            Wake::FeedEnded
                        },
                        or(
                            or(async { Wake::Usage(usage.next().await) }, async {
                                Wake::Edit(next_done(edits).await)
                            }),
                            async {
                                bridge.branch_read().await;
                                Wake::BranchRead
                            },
                        ),
                    ),
                    or(async { Wake::Notice(sessions.notice().await) }, async {
                        Timer::at(*next_push).await;
                        any_changed(surfaces).await;
                        Wake::SurfaceChanged
                    }),
                ),
            ),
        )
        .await
    }

    /// Sends every surface the client does not have as it is now.
    pub(super) fn push_surfaces(&mut self) -> Result<(), CodecError> {
        for surface in &mut self.surfaces {
            if let Some(line) = surface.next_message()? {
                self.out.send(line);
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
            // Only a client makes these.
            UiAction::EditCopy { .. } | UiAction::Storage(_) | UiAction::WorkerNotice(_) => Ok(()),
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
            } => {
                self.open_editor(target.as_ref(), &path, reply_tx);
                Ok(())
            }
        }
    }

    fn next_request(&mut self) -> RequestId {
        self.last_request += 1;
        RequestId::Number(self.last_request)
    }

    fn request(&mut self, action: &ui::UiAction, reply: PendingReply) -> Result<(), CodecError> {
        let id = self.next_request();
        let request = Message::Request(Request::new(id.clone(), UI_ACTION, action)?).encode()?;
        self.pending.insert(id, reply);
        self.out.send(request);
        Ok(())
    }

    /// Reads the file for a client to edit. {reply} gets the editor's exit
    /// code once the result is saved.
    fn open_editor(&self, target: Option<&AgentRef>, path: &Path, reply: flume::Sender<i32>) {
        let absolute = worker_path(target, path);
        let found = absolute.is_some();
        let file = EditedFile {
            session_id: target.and_then(|target| target.manager().journal().session_id()),
            agent: target.map(AgentRef::id),
            path: absolute.unwrap_or_else(|| path.to_owned()),
            reply,
        };
        if !found {
            return self.finish_edit(file, Err(NotEditable::NoAgent.to_string()));
        }
        self.edits.push(Box::pin(async move {
            let path = file.path.clone();
            let content = smol::unblock(move || editor_content(&path)).await;
            EditNews::Read(file, content)
        }));
    }

    fn on_edit(&mut self, news: EditNews) -> Result<(), CodecError> {
        match news {
            EditNews::Read(file, Ok(content)) => {
                let request = ui::OpenEditor {
                    session_id: file.session_id,
                    agent: file.agent,
                    file_name: file
                        .path
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                    content: content.clone(),
                };
                let reply = PendingReply::Editor {
                    file,
                    sent: content,
                };
                self.request(&ui::UiAction::OpenEditor(request), reply)?;
            }
            EditNews::Read(file, Err(error)) => self.finish_edit(file, Err(error.to_string())),
            EditNews::Saved(file, saved) => self.finish_edit(file, saved),
        }
        Ok(())
    }

    fn finish_edit(&self, file: EditedFile, saved: Result<i32, String>) {
        let _ = file.reply.send(saved.unwrap_or_else(|error| {
            let text = format!("{NOT_EDITED} {}: {error}", file.path.display());
            self.notify_error(file.session_id.map(|id| id.to_string()), text);
            EDITOR_FAILED
        }));
    }

    /// Has a client edit the plan of an agent, like a plugin would. The
    /// response tells that it is over, and a notice what went wrong.
    fn edit_plan(&self, id: RequestId, params: PlanEditParams) {
        let (reply, ended) = flume::bounded(1);
        let editing = self.plan_edits.begin(params.agent);
        match self.bridge.plan_of(&params) {
            Some((target, path)) => self.open_editor(Some(&target), &path, reply),
            None => self.notify_error(Some(params.session_id), NO_PLAN.to_owned()),
        }
        let out = self.out.clone();
        self.feeds.push(Box::pin(async move {
            let _ = ended.recv_async().await;
            drop(editing);
            match encode_result(id, &()) {
                Ok(line) => out.send(line),
                Err(error) => tracing::error!(%error, "the end of an edit did not encode"),
            }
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
                timeout_ms: None,
            },
        );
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

    fn on_line(&mut self, line: &str) -> Result<(), CodecError> {
        self.bridge.meet_sessions();
        match Message::decode(line)? {
            Message::Notification(notification) if is_session_call(&notification.method) => {
                self.forward(Message::Notification(notification))?;
            }
            Message::Notification(notification) => {
                self.on_notification(notification)?;
            }
            Message::Response(response) => self.on_response(response),
            Message::Request(request) => match request.method.as_str() {
                SUBSCRIBE => self.subscribe(request.id, from_value(request.params)?)?,
                PLAN_EDIT => self.edit_plan(request.id, from_value(request.params)?),
                method if is_session_call(method) => {
                    self.forward(Message::Request(request))?;
                }
                _ => self.on_request(request)?,
            },
        }
        Ok(())
    }

    fn on_request(&mut self, request: Request) -> Result<(), CodecError> {
        let (id, method) = (request.id.clone(), request.method.clone());
        let ends_all = method == SHUTDOWN;
        let settled = if ends_all {
            settle(self.sessions.values().cloned().collect())
        } else {
            let closing = named_session(&request.params);
            settle(
                closing
                    .and_then(|id| self.sessions.get(id))
                    .cloned()
                    .into_iter()
                    .collect(),
            )
        };
        let host = &self.bridge.sessions;
        if let Some(answer) = answer_host(host, &method, request.params.clone(), settled)? {
            // Its client gets the last records of a session before it hears
            // that all is over.
            let last = ends_all.then(|| self.sessions.values().cloned().collect());
            let out = self.out.clone();
            self.feeds.push(Box::pin(async move {
                let answer = answer.await;
                if let Some(last) = last {
                    settle(last).await;
                }
                let line = match answer {
                    Ok(result) => encode_result(id, &result),
                    Err(error) => encode_error(id, error),
                };
                match line {
                    Ok(line) => out.send(line),
                    Err(error) => tracing::error!(%error, method, "answer did not encode"),
                }
            }));
            return Ok(());
        }
        let Some(answer) = answer_request(&self.bridge, request)? else {
            let refusal = encode_error(id, unknown_method(&method))?;
            self.out.send(refusal);
            return Ok(());
        };
        let out = self.out.clone();
        self.feeds.push(Box::pin(async move {
            match answer.await {
                Ok(line) => out.send(line),
                Err(error) => tracing::error!(%error, method, "answer did not encode"),
            }
        }));
        Ok(())
    }

    /// A session subscribed to again starts a new stream in place of the last.
    fn subscribe(&mut self, id: RequestId, params: SubscribeParams) -> Result<(), CodecError> {
        let SubscribeParams {
            session_id,
            after_ord,
            log_version,
        } = params;
        let Some(source) = self.bridge.sessions.source(&session_id) else {
            let error = RpcError::new(INVALID_PARAMS, UNKNOWN_SESSION);
            self.out.send(encode_error(id, error)?);
            return Ok(());
        };
        let cursor = after_ord.map(|after_ord| Cursor {
            after_ord,
            log_version,
        });
        let (sources, asks) = SessionSources::new(source).follow(
            &session_id,
            &self.asks,
            LOOPBACK_CLIENT,
            LOOPBACK_NAME,
            self.plan_edits.clone(),
        );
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
        Ok(())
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
        if stream.is_some_and(|stream| stream.send(Control::Perform(message)).is_ok()) {
            return Ok(());
        }
        let answer = match request {
            // A session nobody follows has nothing left to send.
            Some((id, true)) => encode_result(id, &())?,
            Some((id, false)) => encode_error(id, RpcError::new(INVALID_PARAMS, NOT_FOLLOWED))?,
            None => return Ok(()),
        };
        self.out.send(answer);
        Ok(())
    }

    fn on_notification(&mut self, notification: Notification) -> Result<(), CodecError> {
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
            SPLASH_SHOW => {
                let show: SplashShow = from_value(notification.params)?;
                let out = self.out.clone();
                let host = self.bridge.host.clone();
                self.splash = Some(SplashScreen::open(show, host, move |line| out.send(line)));
            }
            SPLASH_TAKEN => {
                if let Some(splash) = &self.splash {
                    splash.taken(&from_value(notification.params)?);
                }
            }
            SPLASH_HIDE => {
                let SplashHide { show } = from_value(notification.params)?;
                self.splash.take_if(|splash| splash.is(show));
            }
            UNSUBSCRIBE => {
                let SessionParams { session_id } = from_value(notification.params)?;
                self.sessions.remove(&session_id);
                self.asks.detach(LOOPBACK_CLIENT, &session_id);
            }
            _ => {
                if let Some(call) = HostCall::decode(notification)? {
                    self.perform(call);
                }
            }
        }
        Ok(())
    }

    /// A call may focus a session, or open the focused one again.
    fn perform(&mut self, call: HostCall) {
        self.bridge.perform(call);
        if let Some((session, root)) = self.bridge.focused() {
            self.usage.follow(session, root, self.bridge.providers());
        }
    }

    fn on_response(&mut self, response: Response) {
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
            PendingReply::Editor { file, sent } => {
                match response.into_result::<ui::EditorResult>() {
                    Ok(ui::EditorResult { exit_code, content }) => match content {
                        Some(content) => self.edits.push(Box::pin(async move {
                            let path = file.path.clone();
                            let saved = smol::unblock(move || write_back(&path, &sent, &content));
                            EditNews::Saved(file, saved.await.map(|()| exit_code))
                        })),
                        None => self.finish_edit(file, Ok(exit_code)),
                    },
                    Err(error) if error.code == NO_CLIENT_ATTACHED_CODE => {
                        return tracing::debug!(%error, "client did not answer");
                    }
                    Err(error) => self.finish_edit(file, Err(error.message)),
                }
                None
            }
        };
        if let Some(error) = refused {
            tracing::debug!(%error, "client did not answer");
        }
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
    let opened = SessionStream::open(session_id, sources, cursor, |line| {
        out.send(line);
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

/// Saves the edited {content}, unless the file no longer has what was {sent}.
/// Text that is not saved goes to a file of its own, which the error names:
/// nobody else has it any more.
fn write_back(path: &Path, sent: &str, content: &str) -> Result<(), String> {
    let saved = match editor_content(path) {
        Ok(current) if current == sent => fs::write(path, content).map_err(|e| e.to_string()),
        Ok(_) => Err(CHANGED_MEANWHILE.to_owned()),
        Err(error) => Err(error.to_string()),
    };
    saved.map_err(|error| match rescue(content) {
        Ok(rescued) => format!("{error}, the edited text is in {}", rescued.display()),
        Err(lost) => format!("{error}, and the edited text is lost: {lost}"),
    })
}

fn rescue(content: &str) -> io::Result<PathBuf> {
    let mut file = NamedTempFile::new()?;
    file.write_all(content.as_bytes())?;
    let (_, path) = file.keep()?;
    Ok(path)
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
struct Outbound(flume::Sender<String>);

impl Outbound {
    fn notify(&self, method: &str, params: &impl Serialize) -> Result<(), CodecError> {
        self.send(encode_notification(method, params)?);
        Ok(())
    }

    /// A client that is gone shows up as a closed inbound channel, which is
    /// where the worker reacts to it.
    fn send(&self, line: String) {
        let _ = self.0.send(line);
    }
}
