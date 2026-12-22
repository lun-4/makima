//! The client's side: rebuilds each [`UiAction`] with buffers and channels of
//! its own, and sends back what the UI does with them.

use std::collections::HashMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};

use makima_agent::{AgentRef, SharedBuf, SnapshotLine};
use makima_protocol::buffer::{
    ApplyError, BufferDiff, BufferSnapshot, BufferUpdate, Splice, splice,
};
use makima_protocol::method::{
    BAR, HINTS, KEYMAPS, TOAST, TOOL_REDRAWN, UI_ACTION, WIN_COMMAND, WIN_EVENT, WIN_OPEN,
    WIN_RESYNC, WIN_UPDATE,
};
use makima_protocol::rpc::{CodecError, Message, Notification, Request, RequestId, RpcError};
use makima_protocol::session::{SESSION_REFUSED_CODE, SessionReply};
use makima_protocol::window::{
    WindowCommandParams, WindowEvent, WindowEventParams, WindowId, WindowOpen, WindowResync,
    WindowUpdate,
};
use makima_protocol::{key, status, ui};
use serde::Serialize;
use serde_json::from_value;
use smol::future::or;
use tempfile::TempDir;

use super::call::{ClickedChats, HostCall, PendingAnswer};
use super::convert::{list_picker, snapshot_line, win_command, wire_event};
use super::port::{CallInbox, LuaPort, PortMessage};
use super::surface::Surfaces;
use super::{
    ClientPacket, Packet, Tasks, encode_error, encode_notification, encode_result, next_done,
    unknown_method,
};
use crate::{EventHandle, UiAction, WinCommand, WinEvent};

pub(super) struct Client {
    worker: flume::Receiver<Packet>,
    out: flume::Sender<ClientPacket>,
    ui: flume::Sender<UiAction>,
    /// Closes when the frontend is gone.
    detached: flume::Receiver<Infallible>,
    windows: HashMap<WindowId, ShownWindow>,
    editor_targets: HashMap<RequestId, (Option<AgentRef>, PathBuf)>,
    tasks: Tasks<TaskDone>,
    /// What the UI reads, which this client alone writes.
    surfaces: Surfaces,
    calls: CallInbox,
    clicked: ClickedChats,
    last_request: i64,
    pending: HashMap<RequestId, PendingAnswer>,
}

struct ShownWindow {
    buf: Arc<SharedBuf>,
    /// The version `buf` shows, `None` while a fresh snapshot is on its way.
    version: Option<u64>,
    commands: flume::Sender<WinCommand>,
    previous: Option<Previous>,
}

/// The lines shown before the current ones, and what turned them into those.
/// Once the UI has moved on to the current lines, the next diff edits these
/// instead of copying a whole buffer.
struct Previous {
    lines: Arc<Vec<SnapshotLine>>,
    splices: Vec<Splice>,
}

enum TaskDone {
    Answered(Result<String, CodecError>),
    WindowClosed(WindowId),
}

enum Wake {
    Packet(Packet),
    Task(TaskDone),
    Port(PortMessage),
    Detached,
    Disconnected,
}

impl Client {
    pub(super) fn new(
        worker: flume::Receiver<Packet>,
        out: flume::Sender<ClientPacket>,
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
            surfaces: Surfaces::empty(),
            calls: CallInbox::new(),
            clicked: ClickedChats::default(),
            last_request: 0,
            pending: HashMap::new(),
        }
    }

    pub(super) fn surfaces(&self) -> Surfaces {
        self.surfaces.clone()
    }

    pub(super) fn port(&self, shared: EventHandle) -> LuaPort {
        self.calls.port(shared)
    }

    /// Handles what the worker has sent so far, without waiting for more.
    pub(super) async fn catch_up(&mut self) -> Result<(), CodecError> {
        while let Ok(packet) = self.worker.try_recv() {
            self.on_packet(packet).await?;
        }
        Ok(())
    }

    pub(super) async fn serve(mut self) {
        loop {
            let handled = match self.next_wake().await {
                Wake::Packet(packet) => self.on_packet(packet).await,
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
                        .map_or(Wake::Disconnected, Wake::Packet)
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
        let _ = self.out.send(line.into());
    }

    /// An action the UI is not there to take is dropped with its channels,
    /// which answers its request.
    fn show(&self, action: UiAction) {
        let _ = self.ui.send(action);
    }

    async fn on_packet(&mut self, packet: Packet) -> Result<(), CodecError> {
        match packet {
            Packet::Line(line) => self.on_line(&line).await,
            Packet::EditorTarget {
                request,
                target,
                path,
            } => {
                self.editor_targets.insert(request, (target, path));
                Ok(())
            }
        }
    }

    fn on_port_message(&mut self, message: PortMessage) -> Result<(), CodecError> {
        match message {
            PortMessage::Call(call) => {
                let _ = self.out.send(call.into_packet()?);
            }
            PortMessage::Click { click, event_tx } => {
                self.clicked.clicked(click.body.agent, event_tx);
                let _ = self.out.send(HostCall::ToolClick(click).into_packet()?);
            }
            PortMessage::Request(request) => {
                self.last_request += 1;
                let id = RequestId::Number(self.last_request);
                let (line, answer) = request.encode(id.clone())?;
                self.pending.insert(id, answer);
                self.send(line);
            }
        }
        Ok(())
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
                match response.id.as_ref().and_then(|id| self.pending.remove(id)) {
                    Some(answer) => answer.resolve(response),
                    None => tracing::warn!(id = ?response.id, "response to no open request"),
                }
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
            TOOL_REDRAWN => self.clicked.redrawn(from_value(params)?),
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
            previous: None,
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
                if let Err(error) = window.apply(diff) {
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
        self.buf.set_lines(
            snapshot
                .lines
                .iter()
                .map(|line| snapshot_line(line))
                .collect(),
        );
        self.previous = None;
        self.version = Some(snapshot.version);
    }

    /// Ignores the diff while a snapshot is on its way: it was sent before
    /// the worker heard of the problem, and the snapshot includes it.
    fn apply(&mut self, diff: BufferDiff) -> Result<(), ApplyError> {
        let Some(current) = self.version else {
            return Ok(());
        };
        let BufferDiff {
            base,
            version,
            splices,
        } = diff;
        if base != current {
            return Err(ApplyError::WrongBase { base, current });
        }
        let shown = self.buf.read();
        let reused = self.previous.take().and_then(|previous| {
            let mut lines = Arc::try_unwrap(previous.lines).ok()?;
            splice(&mut lines, &previous.splices, |line| snapshot_line(line)).ok()?;
            Some(lines)
        });
        let mut lines = reused.unwrap_or_else(|| shown.as_ref().clone());
        splice(&mut lines, &splices, |line| snapshot_line(line))?;
        // Converting most lines a second time costs more than one copy.
        let inserted: usize = splices.iter().map(|splice| splice.insert.len()).sum();
        self.previous = (inserted < lines.len() / 2).then_some(Previous {
            lines: shown,
            splices,
        });
        self.buf.set_lines(lines);
        self.version = Some(version);
        Ok(())
    }
}

/// Ends with a close event in any case, so the worker lets go of the window
/// even when the UI dropped it without a word.
async fn forward_events(
    win: WindowId,
    events: flume::Receiver<WinEvent>,
    out: flume::Sender<ClientPacket>,
) -> TaskDone {
    loop {
        let event = events.recv_async().await.unwrap_or(WinEvent::Close);
        let Some(event) = wire_event(event) else {
            continue;
        };
        let closed = event == WindowEvent::Close;
        match encode_notification(WIN_EVENT, &WindowEventParams { win, event }) {
            Ok(line) => {
                let _ = out.send(line.into());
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

#[cfg(test)]
mod tests {
    use makima_protocol::buffer::{Line, diff};
    use proptest::collection::vec;
    use proptest::prelude::{any, prop_assert_eq, proptest};

    use super::*;
    use crate::wire::convert::wire_lines;

    fn lines(rows: &[u8]) -> Vec<SnapshotLine> {
        rows.iter()
            .map(|row| SnapshotLine::plain(row.to_string()))
            .collect()
    }

    /// A shown window and the worker's idea of it.
    struct Fixture {
        window: ShownWindow,
        sent: BufferSnapshot,
    }

    impl Fixture {
        fn new(rows: &[u8]) -> Self {
            let sent = BufferSnapshot {
                version: 0,
                lines: wire_lines(&[], &lines(rows)),
            };
            let mut window = ShownWindow {
                buf: Arc::new(SharedBuf::new()),
                version: None,
                commands: flume::unbounded().0,
                previous: None,
            };
            window.reset(&sent);
            Self { window, sent }
        }

        fn show(&mut self, rows: &[u8]) {
            let known: &[Arc<Line>] = &self.sent.lines;
            let next = BufferSnapshot {
                version: self.sent.version + 1,
                lines: wire_lines(known, &lines(rows)),
            };
            self.window.apply(diff(&self.sent, &next)).unwrap();
            self.sent = next;
        }
    }

    proptest! {
        /// The UI may take the new lines after any update or keep drawing
        /// older ones, which must not change under it.
        #[test]
        fn diffs_never_touch_the_lines_the_ui_draws(
            updates in vec((vec(0..4u8, 0..8), any::<bool>()), 0..12),
        ) {
            let mut fixture = Fixture::new(&[1, 2]);
            let mut drawn = fixture.window.buf.read();
            let mut drawn_rows = vec![1, 2];
            for (rows, ui_reads) in updates {
                fixture.show(&rows);
                prop_assert_eq!(fixture.window.buf.read(), Arc::new(lines(&rows)));
                prop_assert_eq!(drawn.as_ref(), &lines(&drawn_rows));
                if ui_reads {
                    drawn = fixture.window.buf.read();
                    drawn_rows = rows;
                }
            }
        }
    }

    #[test]
    fn a_ui_that_keeps_up_costs_no_copy() {
        let mut fixture = Fixture::new(&[1, 2, 3, 4]);
        fixture.show(&[1, 0, 3, 4]);
        let untouched = fixture.window.buf.read()[0].spans.as_ptr();
        fixture.show(&[1, 5, 3, 4]);
        fixture.show(&[1, 6, 3, 4]);
        assert_eq!(fixture.window.buf.read()[0].spans.as_ptr(), untouched);
    }
}
