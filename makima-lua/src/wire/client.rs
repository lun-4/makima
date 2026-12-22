//! The client's side: rebuilds each [`UiAction`] with buffers and channels of
//! its own, and sends back what the UI does with them.

use std::collections::HashMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};

use makima_protocol::method::{
    BAR, COMMANDS_LIST, HINTS, KEYMAPS, MCP_LIST, MODES_LIST, SESSION_SYNC, SPLASH_UPDATE, STORAGE,
    SUBSCRIBE, TOAST, TOOL_REDRAWN, UI_ACTION, UNSUBSCRIBE, WIN_COMMAND, WIN_EVENT, WIN_OPEN,
    WIN_RESYNC, WIN_UPDATE, WORKER_NOTICE,
};
use makima_protocol::mode::ModeList;
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, Message, Notification, Request, RequestId, Response, RpcError,
};
use makima_protocol::session::{SESSION_REFUSED_CODE, SessionReply};
use makima_protocol::subscribe::{SessionParams, SubscribeParams};
use makima_protocol::window::{
    WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowOpen, WindowResync,
    WindowUpdate,
};
use makima_protocol::{key, status, ui};
use serde::Serialize;
use serde_json::{Value, from_value};
use smol::future::or;
use tempfile::TempDir;

use super::asks::is_ask;
use super::call::{ClickedChats, HostCall, PendingAnswer};
use super::convert::command::menu;
use super::convert::{list_picker, win_command, wire_event};
use super::port::{CallInbox, LuaPort, PortMessage};
use super::session::{SessionReceiver, Subscribing, is_session_method, named_session};
use super::session_call::{Outgoing, SessionCall};
use super::shown::ShownBuffer;
use super::splash::SplashReceiver;
use super::surface::Surfaces;
use super::{Tasks, encode_error, encode_notification, encode_result, next_done, unknown_method};
use crate::command_menu::MenuSource;
use crate::published::Published;
use crate::{UiAction, WinCommand, WinEvent};

const NO_COPY: &str = "no local copy to edit";

pub(super) struct Client {
    worker: flume::Receiver<String>,
    out: flume::Sender<String>,
    ui: flume::Sender<UiAction>,
    /// Closes when the frontend is gone.
    detached: flume::Receiver<Infallible>,
    windows: HashMap<WindowId, ShownWindow>,
    splash: SplashReceiver,
    tasks: Tasks<TaskDone>,
    /// What the UI reads, which this client alone writes.
    surfaces: Surfaces,
    modes: Arc<Published<ModeList>>,
    calls: CallInbox,
    clicked: ClickedChats,
    last_request: i64,
    pending: HashMap<RequestId, PendingAnswer>,
    /// By session id, with the number of the subscription that feeds it.
    sessions: HashMap<String, (u64, SessionReceiver)>,
    /// The session that each of its open requests is about.
    session_requests: HashMap<RequestId, String>,
}

struct ShownWindow {
    shown: ShownBuffer,
    commands: flume::Sender<WinCommand>,
}

enum TaskDone {
    Answered(Result<String, CodecError>),
    WindowClosed(WindowId),
}

enum Wake {
    Line(String),
    Task(TaskDone),
    Port(PortMessage),
    Detached,
    Disconnected,
}

impl Client {
    pub(super) fn new(
        worker: flume::Receiver<String>,
        out: flume::Sender<String>,
        ui: flume::Sender<UiAction>,
        detached: flume::Receiver<Infallible>,
    ) -> Self {
        Self {
            worker,
            out,
            ui,
            detached,
            windows: HashMap::new(),
            splash: SplashReceiver::default(),
            tasks: Tasks::new(),
            surfaces: Surfaces::empty(),
            modes: Arc::default(),
            calls: CallInbox::new(),
            clicked: ClickedChats::default(),
            last_request: 0,
            pending: HashMap::new(),
            sessions: HashMap::new(),
            session_requests: HashMap::new(),
        }
    }

    pub(super) fn surfaces(&self) -> Surfaces {
        self.surfaces.clone()
    }

    pub(super) fn port(&self) -> LuaPort {
        self.calls.port(Arc::clone(&self.modes))
    }

    /// Handles what the worker has sent so far, without waiting for more.
    pub(super) async fn catch_up(&mut self) -> Result<(), CodecError> {
        while let Ok(line) = self.worker.try_recv() {
            self.on_line(&line).await?;
        }
        Ok(())
    }

    pub(super) async fn serve(mut self) {
        loop {
            let handled = match self.next_wake().await {
                Wake::Line(line) => self.on_line(&line).await,
                Wake::Port(message) => self.on_port_message(message),
                Wake::Detached => {
                    if let Err(error) = self.flush_calls() {
                        tracing::error!(%error, "last calls did not encode");
                    }
                    return;
                }
                Wake::Task(TaskDone::Answered(line)) => line.map(|line| self.send(line)),
                Wake::Task(TaskDone::WindowClosed(win)) => {
                    self.windows.remove(&win);
                    Ok(())
                }
                Wake::Disconnected => return,
            };
            if let Err(error) = handled {
                tracing::error!(%error, "worker protocol failed, leaving the worker");
                return;
            }
        }
    }

    async fn next_wake(&mut self) -> Wake {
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
                        .recv_async()
                        .await
                        .map_or(Wake::Disconnected, Wake::Line)
                },
                or(async { Wake::Task(next_done(tasks).await) }, async {
                    calls.next().await.map_or(Wake::Disconnected, Wake::Port)
                }),
            ),
        )
        .await
    }

    /// A worker that is gone shows up as a closed packet channel.
    fn send(&self, line: String) {
        let _ = self.out.send(line);
    }

    /// An action the UI is not there to take is dropped with its channels,
    /// which answers its request.
    fn show(&self, action: UiAction) {
        let _ = self.ui.send(action);
    }

    fn on_port_message(&mut self, message: PortMessage) -> Result<(), CodecError> {
        match message {
            PortMessage::Call(call) => {
                self.send(call.encode()?);
            }
            PortMessage::Click { click, sink } => {
                self.clicked.clicked(click.body.agent, sink);
                self.send(HostCall::ToolClick(click).encode()?);
            }
            PortMessage::Request(request) => {
                let id = self.next_request();
                let (line, answer) = request.encode(id.clone())?;
                self.pending.insert(id, answer);
                self.send(line);
            }
            PortMessage::Splash(call) => {
                if let Some(line) = self.splash.call(call)? {
                    self.send(line);
                }
            }
            PortMessage::Subscribe(subscribing) => self.subscribe(*subscribing)?,
            PortMessage::SyncSession { session_id, reply } => {
                let id = self.next_request();
                let request =
                    Request::new(id.clone(), SESSION_SYNC, &SessionParams { session_id })?;
                self.pending.insert(id, PendingAnswer::Sync(reply));
                self.send(Message::Request(request).encode()?);
            }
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
            PortMessage::Answer {
                session_id,
                subscription,
                ask,
                answer,
            } => {
                let current = self.sessions.get_mut(&session_id);
                if let Some((current, receiver)) = current
                    && *current == subscription
                    && let Some(line) = receiver.answer(ask, answer)
                {
                    self.send(line?);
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
                    self.sessions.remove(&session_id);
                    self.session_requests
                        .retain(|_, session| *session != session_id);
                    self.send(encode_notification(
                        UNSUBSCRIBE,
                        &SessionParams { session_id },
                    )?);
                }
            }
        }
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
        let params = SubscribeParams {
            session_id: session_id.clone(),
            after_ord: None,
            log_version: None,
        };
        let line = Message::Request(Request::new(id.clone(), SUBSCRIBE, &params)?).encode()?;
        self.pending
            .insert(id, PendingAnswer::Subscribed(receiver.mirror(), reply));
        self.sessions.insert(session_id, (subscription, receiver));
        self.send(line);
        Ok(())
    }

    fn on_session_notification(&mut self, method: &str, params: Value) -> Result<(), CodecError> {
        let Some((session, (_, receiver))) = params["session_id"]
            .as_str()
            .and_then(|session| Some((session.to_owned(), self.sessions.get_mut(session)?)))
        else {
            return Ok(());
        };
        match receiver.on_notification(method, params)? {
            Some(call) => self.call_session(&session, call),
            None => Ok(()),
        }
    }

    fn call_session(&mut self, session: &str, call: SessionCall) -> Result<(), CodecError> {
        let id = self.next_request();
        let Some((_, receiver)) = self.sessions.get_mut(session) else {
            return Ok(());
        };
        let Outgoing { line, answered } = receiver.open_call(id.clone(), call)?;
        if answered {
            self.session_requests.insert(id, session.to_owned());
        }
        self.send(line);
        Ok(())
    }

    /// An ask that this client cannot show waits for another one.
    fn on_ask(&mut self, request: Request) -> Result<(), CodecError> {
        let id = request.id.clone();
        let session = named_session(&request.params).map(str::to_owned);
        let asked = match session.and_then(|session| self.sessions.get_mut(&session)) {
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
        if let Some(session) = self.session_requests.remove(id) {
            if let Some((_, receiver)) = self.sessions.get_mut(&session) {
                receiver.on_response(response);
            }
        } else if let Some(answer) = self.pending.remove(id) {
            answer.resolve(response);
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

    async fn on_line(&mut self, line: &str) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Notification(notification) => self.on_notification(notification),
            Message::Request(request) => self.on_request(request).await,
            Message::Response(response) => {
                self.on_response(response);
                Ok(())
            }
        }
    }

    fn on_notification(&mut self, notification: Notification) -> Result<(), CodecError> {
        let Notification { method, params, .. } = notification;
        match method.as_str() {
            BAR => {
                let bars: status::BarSnapshot = from_value(params)?;
                self.surfaces.bars.0.store(bars.into());
            }
            TOAST => {
                let toasts: status::ToastSnapshot = from_value(params)?;
                self.surfaces.toasts.snapshot.store(toasts.into());
            }
            KEYMAPS => {
                let keymaps: key::KeymapSnapshot = from_value(params)?;
                self.surfaces.keymaps.0.store(keymaps.into());
            }
            HINTS => {
                let hints: status::HintSnapshot = from_value(params)?;
                self.surfaces.hints.0.store(hints.into());
            }
            MODES_LIST => self.modes.store(from_value(params)?),
            MCP_LIST => self.surfaces.mcp.0.store(from_value(params)?),
            STORAGE => self.show(UiAction::Storage(from_value(params)?)),
            WORKER_NOTICE => self.show(UiAction::WorkerNotice(from_value(params)?)),
            COMMANDS_LIST => {
                if let MenuSource::Sent(commands) = &self.surfaces.commands.0 {
                    commands.store(menu(from_value(params)?));
                }
            }
            TOOL_REDRAWN => self.clicked.redrawn(from_value(params)?),
            SPLASH_UPDATE => {
                if let Some(line) = self.splash.receive(from_value(params)?)? {
                    self.send(line);
                }
            }
            WIN_OPEN => self.open_window(from_value(params)?),
            WIN_UPDATE => self.update_window(from_value(params)?)?,
            WIN_COMMAND => {
                let WindowCommandParams { win, command } = from_value(params)?;
                if let Some(window) = self.windows.get(&win)
                    && let Some(command) = win_command(command)
                {
                    let _ = window.commands.send(command);
                }
            }
            UI_ACTION => match from_value(params)? {
                ui::UiAction::Notice { text, level } => self.show(UiAction::Notice {
                    text,
                    level: level.into(),
                }),
                ui::UiAction::SetWindowTitle { title } => {
                    self.show(UiAction::SetWindowTitle(title));
                }
                ui::UiAction::MessageLabelChanged { label } => {
                    self.show(UiAction::MessageLabelChanged(label.into()));
                }
                ui::UiAction::Builtin { action, anchor } => self.show(UiAction::Builtin {
                    action: action.into(),
                    anchor,
                }),
                action @ (ui::UiAction::WinRestView { .. }
                | ui::UiAction::WinSaveView
                | ui::UiAction::OpenListPicker(_)
                | ui::UiAction::OpenEditor(_)
                | ui::UiAction::Session { .. }) => {
                    tracing::warn!(?action, "action needs a request to answer");
                }
            },
            session if is_session_method(session) => {
                return self.on_session_notification(session, params);
            }
            _ => tracing::warn!(%method, "unknown worker notification"),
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
        match from_value(params)? {
            ui::UiAction::WinRestView { scroll_top } => {
                self.show(UiAction::WinRestView { scroll_top });
                self.send(encode_result(id, &())?);
            }
            ui::UiAction::WinSaveView => {
                let (reply_tx, reply) = flume::bounded(1);
                self.show(UiAction::WinSaveView { reply_tx });
                self.answer(id, reply, |view| Ok(ui::WinView::from(view)));
            }
            ui::UiAction::OpenListPicker(picker) => {
                let (reply_tx, reply) = flume::bounded(1);
                let (id_in_lua, items, config) = list_picker(picker);
                self.show(UiAction::OpenListPicker {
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
            action @ (ui::UiAction::Notice { .. }
            | ui::UiAction::SetWindowTitle { .. }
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
        self.tasks.push(Box::pin(async move {
            let result = match reply.recv_async().await {
                Ok(reply) => convert(reply),
                Err(_) => Err(RpcError::no_client_attached()),
            };
            answered(id, result)
        }));
    }

    /// The UI edits a copy, because the file is the worker's.
    async fn open_editor(
        &mut self,
        id: RequestId,
        editor: ui::OpenEditor,
    ) -> Result<(), CodecError> {
        let session_id = editor.session_id;
        let copy = match smol::unblock(move || EditorCopy::create(editor)).await {
            Ok(copy) => copy,
            Err(error) => {
                let error = RpcError::new(INTERNAL_ERROR, format!("{NO_COPY}: {error}"));
                self.send(encode_error(id, error)?);
                return Ok(());
            }
        };
        let (reply_tx, reply) = flume::bounded(1);
        self.show(UiAction::EditCopy {
            session_id,
            path: copy.path.clone(),
            reply_tx,
        });
        self.tasks.push(Box::pin(async move {
            let result = match reply.recv_async().await {
                Ok(exit_code) => smol::unblock(move || copy.changed_content())
                    .await
                    .map(|content| ui::EditorResult { exit_code, content })
                    .map_err(|error| RpcError::new(INTERNAL_ERROR, error)),
                Err(_) => Err(RpcError::no_client_attached()),
            };
            answered(id, result)
        }));
        Ok(())
    }

    fn open_window(&mut self, open: WindowOpen) {
        let WindowOpen {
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
        self.windows.insert(win, ShownWindow { shown, commands });
        self.show(UiAction::OpenWin {
            buf,
            config: config.into(),
            focus,
            event_tx,
            cmd_rx,
        });
        self.tasks
            .push(Box::pin(forward_events(win, events, self.out.clone())));
    }

    fn update_window(&mut self, params: WindowUpdate) -> Result<(), CodecError> {
        let WindowUpdate { win, update } = params;
        let Some(window) = self.windows.get_mut(&win) else {
            return Ok(());
        };
        if let Err(error) = window.shown.update(update) {
            tracing::warn!(%error, ?win, "asking for a fresh snapshot");
            let resync = encode_notification(WIN_RESYNC, &WindowResync { win })?;
            self.send(resync);
        }
        Ok(())
    }
}

fn answered(id: RequestId, result: Result<impl Serialize, RpcError>) -> TaskDone {
    TaskDone::Answered(match result {
        Ok(result) => encode_result(id, &result),
        Err(error) => encode_error(id, error),
    })
}

/// Ends with a close event in any case, so the worker lets go of the window
/// even when the UI dropped it without a word.
async fn forward_events(
    win: WindowId,
    events: flume::Receiver<WinEvent>,
    out: flume::Sender<String>,
) -> TaskDone {
    loop {
        let event = events.recv_async().await.unwrap_or(WinEvent::Close);
        let Some(event) = wire_event(event) else {
            continue;
        };
        let closed = event == WindowEvent::Close;
        match encode_notification(WIN_EVENT, &WindowEventParams { win, event }) {
            Ok(line) => {
                let _ = out.send(line);
            }
            Err(error) => tracing::error!(%error, ?win, "window event did not encode"),
        }
        if closed {
            return TaskDone::WindowClosed(win);
        }
    }
}

/// A private copy of the worker's file. Removed when dropped.
struct EditorCopy {
    path: PathBuf,
    original: String,
    dir: TempDir,
}

impl EditorCopy {
    fn create(editor: ui::OpenEditor) -> io::Result<Self> {
        let original = editor.content;
        // The name comes from the worker: it must not lead out of the copy's
        // directory.
        let name = Path::new(&editor.file_name)
            .file_name()
            .ok_or(io::ErrorKind::InvalidFilename)?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(name);
        fs::write(&path, &original)?;
        Ok(Self {
            path,
            original,
            dir,
        })
    }

    /// `None` when the user changed nothing. A copy that cannot be sent stays
    /// where it is, so the edits are not lost.
    fn changed_content(self) -> Result<Option<String>, String> {
        match fs::read_to_string(&self.path) {
            Ok(content) => Ok((content != self.original).then_some(content)),
            Err(error) => {
                let _ = self.dir.keep();
                Err(format!(
                    "{error}, the edited copy is {}",
                    self.path.display()
                ))
            }
        }
    }
}
