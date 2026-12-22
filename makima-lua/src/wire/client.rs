//! The client's side: rebuilds each [`UiAction`] with buffers and channels of
//! its own, and sends back what the UI does with them.

use std::collections::HashMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};

use makima_agent::{AgentRef, SharedBuf};
use makima_protocol::buffer::{ApplyError, BufferDiff, BufferSnapshot, BufferUpdate, splice};
use makima_protocol::method::{
    UI_ACTION, WIN_COMMAND, WIN_EVENT, WIN_OPEN, WIN_RESYNC, WIN_UPDATE,
};
use makima_protocol::rpc::{CodecError, Message, Notification, Request, RequestId, RpcError};
use makima_protocol::session::{SESSION_REFUSED_CODE, SessionReply};
use makima_protocol::ui;
use makima_protocol::window::{
    WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowOpen, WindowResync,
    WindowUpdate,
};
use serde::Serialize;
use serde_json::from_value;
use smol::future::or;
use tempfile::TempDir;

use super::convert::{list_picker, snapshot_line, win_command, wire_event};
use super::{
    InProcess, Packet, Tasks, encode_error, encode_notification, encode_result, next_done,
    unknown_method,
};
use crate::{UiAction, WinCommand, WinEvent};

pub(super) struct Client {
    worker: flume::Receiver<Packet>,
    out: flume::Sender<String>,
    ui: flume::Sender<UiAction>,
    /// Closes when the frontend is gone.
    detached: flume::Receiver<Infallible>,
    windows: HashMap<WindowId, ShownWindow>,
    editor_targets: HashMap<RequestId, (Option<AgentRef>, PathBuf)>,
    tasks: Tasks<TaskDone>,
}

struct ShownWindow {
    buf: Arc<SharedBuf>,
    /// The version `buf` shows, `None` while a fresh snapshot is on its way.
    version: Option<u64>,
    commands: flume::Sender<WinCommand>,
}

enum TaskDone {
    Answered(Result<String, CodecError>),
    WindowClosed(WindowId),
}

enum Wake {
    Packet(Packet),
    Task(TaskDone),
    Disconnected,
}

impl Client {
    pub(super) fn new(
        worker: flume::Receiver<Packet>,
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
            editor_targets: HashMap::new(),
            tasks: Tasks::new(),
        }
    }

    pub(super) async fn serve(mut self) {
        loop {
            let handled = match self.next_wake().await {
                Wake::Packet(Packet::Line(line)) => self.on_line(&line).await,
                Wake::Packet(Packet::InProcess(packet)) => {
                    self.on_in_process(packet);
                    Ok(())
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
            ..
        } = self;
        or(
            async {
                match detached.recv_async().await {
                    Ok(never) => match never {},
                    Err(_) => Wake::Disconnected,
                }
            },
            or(
                async {
                    worker
                        .recv_async()
                        .await
                        .map_or(Wake::Disconnected, Wake::Packet)
                },
                async { Wake::Task(next_done(tasks).await) },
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

    fn on_in_process(&mut self, packet: InProcess) {
        match packet {
            InProcess::WorkerInternal(action) => self.show(action),
            InProcess::EditorTarget {
                request,
                target,
                path,
            } => {
                self.editor_targets.insert(request, (target, path));
            }
        }
    }

    async fn on_line(&mut self, line: &str) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Notification(notification) => self.on_notification(notification),
            Message::Request(request) => self.on_request(request).await,
            Message::Response(response) => {
                tracing::warn!(id = ?response.id, "response to no open request");
                Ok(())
            }
        }
    }

    fn on_notification(&mut self, notification: Notification) -> Result<(), CodecError> {
        let Notification { method, params, .. } = notification;
        match method.as_str() {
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
            _ => tracing::warn!(%method, "unknown worker notification"),
        }
        Ok(())
    }

    async fn on_request(&mut self, request: Request) -> Result<(), CodecError> {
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
            TaskDone::Answered(match result {
                Ok(result) => encode_result(id, &result),
                Err(error) => encode_error(id, error),
            })
        }));
    }

    async fn open_editor(
        &mut self,
        id: RequestId,
        editor: ui::OpenEditor,
    ) -> Result<(), CodecError> {
        let (reply_tx, reply) = flume::bounded(1);
        if let Some((target, path)) = self.editor_targets.remove(&id) {
            self.show(UiAction::OpenEditor {
                target,
                path,
                reply_tx,
            });
            self.answer(id, reply, |exit_code| {
                Ok(ui::EditorResult {
                    exit_code,
                    content: None,
                })
            });
            return Ok(());
        }
        let copy = smol::unblock(move || EditorCopy::create(editor)).await;
        let copy = match copy {
            Ok(copy) => copy,
            Err(error) => {
                tracing::warn!(%error, "no local copy to edit");
                self.send(encode_error(id, RpcError::no_client_attached())?);
                return Ok(());
            }
        };
        self.show(UiAction::OpenEditor {
            target: None,
            path: copy.path.clone(),
            reply_tx,
        });
        self.answer(id, reply, move |exit_code| {
            Ok(ui::EditorResult {
                exit_code,
                content: copy.changed_content(),
            })
        });
        Ok(())
    }

    fn open_window(&mut self, open: WindowOpen) {
        let WindowOpen {
            win,
            kind: _,
            config,
            focus,
            buffer,
            sized_by: _,
            size: _,
        } = open;
        let buf = Arc::new(SharedBuf::new());
        let (event_tx, events) = flume::unbounded();
        let (commands, cmd_rx) = flume::unbounded();
        let mut window = ShownWindow {
            buf: Arc::clone(&buf),
            version: None,
            commands,
        };
        window.reset(&buffer);
        self.windows.insert(win, window);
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
        match update {
            BufferUpdate::Snapshot(snapshot) => window.reset(&snapshot),
            BufferUpdate::Diff(diff) => {
                if let Err(error) = window.apply(&diff) {
                    tracing::warn!(%error, ?win, "asking for a fresh snapshot");
                    window.version = None;
                    let resync = encode_notification(WIN_RESYNC, &WindowResync { win })?;
                    self.send(resync);
                }
            }
        }
        Ok(())
    }
}

impl ShownWindow {
    fn reset(&mut self, snapshot: &BufferSnapshot) {
        self.buf
            .set_lines(snapshot.lines.iter().map(snapshot_line).collect());
        self.version = Some(snapshot.version);
    }

    /// Ignores the diff while a snapshot is on its way: it was sent before
    /// the worker heard of the problem, and the snapshot includes it.
    fn apply(&mut self, diff: &BufferDiff) -> Result<(), ApplyError> {
        let Some(current) = self.version else {
            return Ok(());
        };
        if diff.base != current {
            return Err(ApplyError::WrongBase {
                base: diff.base,
                current,
            });
        }
        self.buf
            .set_lines(splice(&self.buf.read(), &diff.splices, snapshot_line)?);
        self.version = Some(diff.version);
        Ok(())
    }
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

/// A private copy of the worker's file, for a client that cannot reach the
/// file itself. Removed when dropped.
struct EditorCopy {
    path: PathBuf,
    original: String,
    _dir: TempDir,
}

impl EditorCopy {
    fn create(editor: ui::OpenEditor) -> io::Result<Self> {
        let original = editor.content.ok_or(io::ErrorKind::InvalidData)?;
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
            _dir: dir,
        })
    }

    fn changed_content(&self) -> Option<String> {
        fs::read_to_string(&self.path)
            .inspect_err(|error| tracing::error!(%error, "edited copy is unreadable"))
            .ok()
            .filter(|content| *content != self.original)
    }
}
