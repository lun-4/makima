use std::fs;
use std::sync::Arc;

use makima_agent::types::InlineStyle;
use makima_agent::{SharedBuf, SnapshotLine, SnapshotSpan, SpanStyle};
use makima_protocol::buffer::{
    BufferDiff, BufferSnapshot, BufferUpdate, Line, Span, Splice, Style,
};
use makima_protocol::method::{WIN_COMMAND, WIN_OPEN, WIN_RESYNC, WIN_UPDATE};
use makima_protocol::window::{WindowCommandParams, WindowId, WindowOpen, WindowUpdate};
use proptest::collection::vec;
use proptest::prelude::{ProptestConfig, Strategy, prop_assert_eq, prop_oneof, proptest};
use serde::de::DeserializeOwned;
use serde_json::{Value, from_value, json};
use test_case::test_case;

use super::*;
use crate::test_support::{HANG_GUARD, block_on_bounded};
use crate::ui_sink::NO_UI_ERR;
use crate::{
    Anchor, Border, BuiltinAction, Dimension, FloatConfig, FloatConfigPatch, MessageLabel,
    NoticeLevel, PickerConfig, PickerItemSpec, PickerResult, ProviderUsageAck,
    ProviderUsageInvalidation, SessionRequest, Split, TitlePos, UiReply, WinCommand, WinEvent,
    WinView,
};

const TITLE: &str = "Title";
const NOTICE: &str = "saved";
const REFUSAL: &str = "no such session";
const FILE_NAME: &str = "plan.md";
const BEFORE: &str = "before";
const AFTER: &str = "after";
const EXIT_CODE: i32 = 3;
const PICKER: u64 = 5;
const EVENT_CLOSED: &str = "the window's event channel closed";
const NOT_A_WINDOW: &str = "expected an OpenWin action";
const NOT_A_LINE: &str = "expected an encoded message";

/// The host's end and the UI's end of a running loopback.
struct Bridge {
    host: flume::Sender<UiAction>,
    ui: flume::Receiver<UiAction>,
    loopback: Loopback,
}

impl Bridge {
    fn start() -> Self {
        let (host, actions) = flume::unbounded();
        let loopback = Loopback::spawn(actions).unwrap();
        Self {
            host,
            ui: loopback.actions(),
            loopback,
        }
    }

    fn cross(&self, action: UiAction) -> UiAction {
        self.host.send(action).unwrap();
        self.ui.recv_timeout(HANG_GUARD).unwrap()
    }

    /// The UI quits: both its receiver and the loopback go away.
    fn quit_ui(self) -> flume::Sender<UiAction> {
        let Self { host, ui, loopback } = self;
        drop((ui, loopback));
        host
    }
}

/// Lua's ends of a window.
struct LuaWindow {
    buf: Arc<SharedBuf>,
    events: flume::Receiver<WinEvent>,
    commands: flume::Sender<WinCommand>,
}

/// The UI's ends of a window.
struct UiWindow {
    buf: Arc<SharedBuf>,
    config: FloatConfig,
    focus: bool,
    events: flume::Sender<WinEvent>,
    commands: flume::Receiver<WinCommand>,
}

fn lua_window(rows: &[&str], config: FloatConfig) -> (LuaWindow, UiAction) {
    let buf = Arc::new(SharedBuf::new());
    buf.set_lines(lines(rows));
    let (event_tx, events) = flume::unbounded();
    let (commands, cmd_rx) = flume::unbounded();
    let open = UiAction::OpenWin {
        buf: Arc::clone(&buf),
        config,
        focus: true,
        event_tx,
        cmd_rx,
    };
    let window = LuaWindow {
        buf,
        events,
        commands,
    };
    (window, open)
}

fn ui_window(action: UiAction) -> UiWindow {
    let UiAction::OpenWin {
        buf,
        config,
        focus,
        event_tx,
        cmd_rx,
    } = action
    else {
        panic!("{NOT_A_WINDOW}");
    };
    UiWindow {
        buf,
        config,
        focus,
        events: event_tx,
        commands: cmd_rx,
    }
}

fn lines(rows: &[&str]) -> Vec<SnapshotLine> {
    rows.iter()
        .map(|row| SnapshotLine::plain((*row).into()))
        .collect()
}

fn wait_for_lines(buf: &SharedBuf, expected: &[SnapshotLine]) {
    block_on_bounded(async {
        loop {
            let changed = buf.changed();
            if *buf.read() == expected {
                return;
            }
            changed.await;
        }
    });
}

fn full_config() -> FloatConfig {
    FloatConfig {
        width: Dimension::Abs(40),
        height: Dimension::Percent(50),
        row: Some(-2),
        col: Some(3),
        anchor: Anchor::SE,
        border: Border::Double,
        title: TITLE.into(),
        title_pos: TitlePos::Center,
        footer: vec![("q".into(), "quit".into())],
        zindex: 9,
        cursor_line: true,
        reserved_bottom: 1,
        reserved_top: 2,
        split: Split::Below,
        order: 4,
        visible: false,
        needs_input: true,
        stack: true,
    }
}

fn full_patch() -> FloatConfigPatch {
    FloatConfigPatch {
        width: Some(Dimension::Percent(10)),
        height: Some(Dimension::Abs(5)),
        row: Some(None),
        col: Some(Some(-1)),
        anchor: Some(Anchor::NE),
        border: Some(Border::None),
        title: Some(TITLE.into()),
        title_pos: Some(TitlePos::Right),
        footer: Some(Vec::new()),
        zindex: Some(1),
        cursor_line: Some(false),
        reserved_bottom: Some(0),
        reserved_top: Some(7),
        split: Some(Split::Panel),
        order: Some(8),
        visible: Some(true),
        needs_input: Some(false),
    }
}

#[test]
fn window_opens_updates_and_closes_with_events_back() {
    let bridge = Bridge::start();
    let (lua, open) = lua_window(&["one", "two"], full_config());
    let ui = ui_window(bridge.cross(open));
    assert_eq!(*ui.buf.read(), lines(&["one", "two"]));
    assert_eq!(ui.config, full_config());
    assert!(ui.focus);
    assert!(!Arc::ptr_eq(&ui.buf, &lua.buf));

    let styled = SnapshotLine {
        spans: vec![
            SnapshotSpan {
                text: "named".into(),
                style: SpanStyle::Named("error".into()),
            },
            SnapshotSpan {
                text: "inline".into(),
                style: SpanStyle::Inline(InlineStyle {
                    fg: Some((1, 2, 3)),
                    bg: Some((4, 5, 6)),
                    bold: true,
                    reversed: true,
                    ..InlineStyle::default()
                }),
            },
        ],
    };
    lua.buf.append(styled.clone());
    wait_for_lines(&ui.buf, &[lines(&["one", "two"]), vec![styled]].concat());

    lua.commands
        .send(WinCommand::SetConfig(full_patch()))
        .unwrap();
    lua.commands.send(WinCommand::SetVisible(true)).unwrap();
    let WinCommand::SetConfig(patch) = ui.commands.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("commands arrive in order");
    };
    assert_eq!(patch, full_patch());
    assert!(matches!(
        ui.commands.recv_timeout(HANG_GUARD),
        Ok(WinCommand::SetVisible(true))
    ));

    for event in [
        WinEvent::Key {
            key: "ctrl+x".into(),
        },
        WinEvent::Resize {
            width: 80,
            height: 24,
        },
        WinEvent::Paste {
            text: "a\nb".into(),
        },
        WinEvent::Click { row: 2, col: 7 },
    ] {
        ui.events.send(event).unwrap();
    }
    let next = || lua.events.recv_timeout(HANG_GUARD);
    assert!(matches!(next(), Ok(WinEvent::Key { key }) if key == "ctrl+x"));
    assert!(matches!(
        next(),
        Ok(WinEvent::Resize {
            width: 80,
            height: 24
        })
    ));
    assert!(matches!(next(), Ok(WinEvent::Paste { text }) if text == "a\nb"));
    assert!(matches!(next(), Ok(WinEvent::Click { row: 2, col: 7 })));

    lua.commands.send(WinCommand::Close).unwrap();
    assert!(matches!(
        ui.commands.recv_timeout(HANG_GUARD),
        Ok(WinCommand::Close)
    ));
    ui.events.send(WinEvent::Close).unwrap();
    assert!(matches!(next(), Ok(WinEvent::Close)));
    assert_eq!(
        next().err(),
        Some(flume::RecvTimeoutError::Disconnected),
        "{EVENT_CLOSED}"
    );
}

/// Lua moves the cursor to a line it has just written, so the UI must have
/// the line by the time it reads the command.
#[test]
fn lines_arrive_before_the_command_that_follows_them() {
    let bridge = Bridge::start();
    let (lua, open) = lua_window(&[], FloatConfig::default());
    let ui = ui_window(bridge.cross(open));
    for row in 1..50 {
        lua.buf.append(SnapshotLine::plain(row.to_string()));
        lua.commands.send(WinCommand::SetCursor(row)).unwrap();
        let Ok(WinCommand::SetCursor(cursor)) = ui.commands.recv_timeout(HANG_GUARD) else {
            panic!("expected the cursor");
        };
        assert_eq!(ui.buf.len(), cursor);
    }
}

#[test]
fn a_dropped_window_handle_closes_the_window() {
    let bridge = Bridge::start();
    let (lua, open) = lua_window(&[], FloatConfig::default());
    let ui = ui_window(bridge.cross(open));
    drop(lua.commands);
    assert!(matches!(
        ui.commands.recv_timeout(HANG_GUARD),
        Ok(WinCommand::Close)
    ));
}

#[derive(Debug, Clone)]
enum Edit {
    Append(u8),
    SetLines(Vec<u8>),
}

fn edits() -> impl Strategy<Value = Vec<Edit>> {
    vec(
        prop_oneof![
            (0..4u8).prop_map(Edit::Append),
            vec(0..4u8, 0..8).prop_map(Edit::SetLines),
        ],
        0..20,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn the_client_buffer_follows_any_edits(edits in edits()) {
        let bridge = Bridge::start();
        let (lua, open) = lua_window(&["first"], FloatConfig::default());
        let ui = ui_window(bridge.cross(open));
        for edit in edits {
            match edit {
                Edit::Append(row) => lua.buf.append(SnapshotLine::plain(row.to_string())),
                Edit::SetLines(rows) => lua.buf.set_lines(
                    rows.iter()
                        .map(|row| SnapshotLine::plain(row.to_string()))
                        .collect(),
                ),
            }
        }
        // A command carries the pending lines along, so this one marks the end.
        lua.commands.send(WinCommand::SetCursor(0)).unwrap();
        ui.commands.recv_timeout(HANG_GUARD).unwrap();
        prop_assert_eq!(ui.buf.read(), lua.buf.read());
    }
}

#[test]
fn picker_reply_reaches_lua() {
    let bridge = Bridge::start();
    let items = vec![PickerItemSpec {
        label: "alpha".into(),
        ..PickerItemSpec::default()
    }];
    let (reply_tx, reply) = flume::bounded(1);
    let UiAction::OpenListPicker {
        id,
        items: shown,
        config,
        reply_tx,
    } = bridge.cross(UiAction::OpenListPicker {
        id: PICKER,
        items: items.clone(),
        config: PickerConfig::default(),
        reply_tx,
    })
    else {
        panic!("expected a picker");
    };
    assert_eq!(
        (id, shown, config),
        (PICKER, items, PickerConfig::default())
    );
    reply_tx.send(PickerResult::Delete(0)).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(PickerResult::Delete(0)));
}

#[test_case(Ok(json!({ "sessions": [1, null] })) ; "value")]
#[test_case(Ok(Value::Null) ; "null")]
#[test_case(Err(REFUSAL.into()) ; "refusal")]
fn session_reply_reaches_lua(expected: UiReply) {
    let bridge = Bridge::start();
    let (reply_tx, reply) = flume::bounded(1);
    let UiAction::Session { req, reply_tx } = bridge.cross(UiAction::Session {
        req: SessionRequest::New {
            prompt: Some(NOTICE.into()),
            focus: true,
        },
        reply_tx,
    }) else {
        panic!("expected a session request");
    };
    assert!(
        matches!(req, SessionRequest::New { prompt: Some(prompt), focus: true } if prompt == NOTICE)
    );
    reply_tx.send(expected.clone()).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD).unwrap(), expected);
}

#[test]
fn view_reply_reaches_lua() {
    let bridge = Bridge::start();
    let (reply_tx, reply) = flume::bounded(1);
    let UiAction::WinSaveView { reply_tx } = bridge.cross(UiAction::WinSaveView { reply_tx })
    else {
        panic!("expected a view request");
    };
    let view = WinView {
        scroll_top: 1,
        line_count: 2,
        height: 3,
        auto_scroll: true,
    };
    assert!(reply_tx.send(view).is_ok());
    let view = reply.recv_timeout(HANG_GUARD).unwrap();
    assert_eq!(
        (
            view.scroll_top,
            view.line_count,
            view.height,
            view.auto_scroll
        ),
        (1, 2, 3, true)
    );
}

/// Worker-internal actions skip the codec, but still wait their turn.
#[test]
fn actions_without_a_reply_arrive_in_order() {
    const ACK: ProviderUsageAck = ProviderUsageAck {
        invalidation: ProviderUsageInvalidation(1),
        bar_generation: 2,
    };
    let bridge = Bridge::start();
    for action in [
        UiAction::Notice {
            text: NOTICE.into(),
            level: NoticeLevel::Warn,
        },
        UiAction::ProviderUsageAck(ACK),
        UiAction::SetWindowTitle(TITLE.into()),
        UiAction::MessageLabelChanged(MessageLabel::Thinking),
        UiAction::Builtin {
            action: BuiltinAction::ModeMenu,
            anchor: Some(4),
        },
        UiAction::WinRestView { scroll_top: 12 },
    ] {
        bridge.host.send(action).unwrap();
    }
    let next = || bridge.ui.recv_timeout(HANG_GUARD).unwrap();
    assert!(
        matches!(next(), UiAction::Notice { text, level: NoticeLevel::Warn } if text == NOTICE)
    );
    assert!(matches!(next(), UiAction::ProviderUsageAck(ack) if ack == ACK));
    assert!(matches!(next(), UiAction::SetWindowTitle(title) if title == TITLE));
    assert!(matches!(
        next(),
        UiAction::MessageLabelChanged(MessageLabel::Thinking)
    ));
    assert!(matches!(
        next(),
        UiAction::Builtin {
            action: BuiltinAction::ModeMenu,
            anchor: Some(4)
        }
    ));
    assert!(matches!(next(), UiAction::WinRestView { scroll_top: 12 }));
}

#[test]
fn the_loopback_edits_the_same_file() {
    let bridge = Bridge::start();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(FILE_NAME);
    fs::write(&file, BEFORE).unwrap();
    let (reply_tx, reply) = flume::bounded(1);
    let UiAction::OpenEditor { path, reply_tx, .. } = bridge.cross(UiAction::OpenEditor {
        target: None,
        path: file.clone(),
        reply_tx,
    }) else {
        panic!("expected an editor");
    };
    assert_eq!(path, file);
    fs::write(&path, AFTER).unwrap();
    reply_tx.send(EXIT_CODE).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(EXIT_CODE));
    assert_eq!(fs::read_to_string(file).unwrap(), AFTER);
}

/// A client that shares no process with the worker, so it gets only what is
/// encoded.
fn spawn_remote(
    host: flume::Receiver<UiAction>,
) -> (flume::Receiver<UiAction>, flume::Sender<Infallible>) {
    let (to_client, from_worker) = flume::unbounded();
    let (to_remote, from_network) = flume::unbounded();
    let (to_worker, from_client) = flume::unbounded();
    let (to_ui, ui) = flume::unbounded();
    let (attached, detached) = flume::bounded(0);
    thread::spawn(move || {
        let network = async move {
            while let Ok(packet) = from_worker.recv_async().await {
                if matches!(packet, Packet::Line(_)) {
                    let _ = to_remote.send(packet);
                }
            }
        };
        smol::block_on(async {
            join!(
                Worker::new(host, from_client, to_client).serve(),
                network,
                Client::new(from_network, to_worker, to_ui, detached).serve(),
            )
        });
    });
    (ui, attached)
}

#[test_case(Some(BEFORE), Some(AFTER), Some(AFTER) ; "edited")]
#[test_case(Some(BEFORE), None, Some(BEFORE) ; "left_alone")]
#[test_case(None, Some(AFTER), Some(AFTER) ; "created")]
#[test_case(None, None, None ; "missing_and_left_alone")]
fn a_remote_client_edits_the_content(
    before: Option<&str>,
    edit: Option<&str>,
    expected: Option<&str>,
) {
    let (host, actions) = flume::unbounded();
    let (ui, _attached) = spawn_remote(actions);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(FILE_NAME);
    if let Some(before) = before {
        fs::write(&file, before).unwrap();
    }
    let (reply_tx, reply) = flume::bounded(1);
    host.send(UiAction::OpenEditor {
        target: None,
        path: file.clone(),
        reply_tx,
    })
    .unwrap();
    let Ok(UiAction::OpenEditor { path, reply_tx, .. }) = ui.recv_timeout(HANG_GUARD) else {
        panic!("expected an editor");
    };
    assert_ne!(path, file);
    assert_eq!(path.file_name(), file.file_name());
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        before.unwrap_or_default()
    );
    if let Some(edit) = edit {
        fs::write(&path, edit).unwrap();
    }
    reply_tx.send(EXIT_CODE).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(EXIT_CODE));
    assert_eq!(fs::read_to_string(&file).ok().as_deref(), expected);
}

#[test]
fn a_file_that_is_not_text_is_refused_by_a_remote_client() {
    let (host, actions) = flume::unbounded();
    let (_ui, _attached) = spawn_remote(actions);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(FILE_NAME);
    fs::write(&file, [0xff, 0xfe]).unwrap();
    let (reply_tx, reply) = flume::bounded(1);
    host.send(UiAction::OpenEditor {
        target: None,
        path: file,
        reply_tx,
    })
    .unwrap();
    assert_eq!(
        reply.recv_timeout(HANG_GUARD),
        Err(flume::RecvTimeoutError::Disconnected)
    );
}

/// The reply channels of one request of every kind.
struct Waiting {
    view: flume::Receiver<WinView>,
    picker: flume::Receiver<PickerResult>,
    session: flume::Receiver<UiReply>,
    editor: flume::Receiver<i32>,
}

impl Waiting {
    fn send(host: &flume::Sender<UiAction>) -> Self {
        let (view_tx, view) = flume::bounded(1);
        let (picker_tx, picker) = flume::bounded(1);
        let (session_tx, session) = flume::bounded(1);
        let (editor_tx, editor) = flume::bounded(1);
        for action in [
            UiAction::WinSaveView { reply_tx: view_tx },
            UiAction::OpenListPicker {
                id: PICKER,
                items: Vec::new(),
                config: PickerConfig::default(),
                reply_tx: picker_tx,
            },
            UiAction::Session {
                req: SessionRequest::List,
                reply_tx: session_tx,
            },
            UiAction::OpenEditor {
                target: None,
                path: PathBuf::from(FILE_NAME),
                reply_tx: editor_tx,
            },
        ] {
            host.send(action).unwrap();
        }
        Self {
            view,
            picker,
            session,
            editor,
        }
    }

    /// Every caller sees its channel close, which Lua reads as `NO_UI_ERR`.
    fn assert_all_fail(&self) {
        let closed = Some(flume::RecvTimeoutError::Disconnected);
        assert_eq!(self.view.recv_timeout(HANG_GUARD).err(), closed);
        assert_eq!(self.picker.recv_timeout(HANG_GUARD).err(), closed);
        assert_eq!(self.session.recv_timeout(HANG_GUARD).err(), closed);
        assert_eq!(self.editor.recv_timeout(HANG_GUARD).err(), closed);
    }
}

#[test]
fn an_action_the_ui_declines_fails_its_caller() {
    let bridge = Bridge::start();
    let waiting = Waiting::send(&bridge.host);
    for _ in 0..4 {
        drop(bridge.ui.recv_timeout(HANG_GUARD).unwrap());
    }
    waiting.assert_all_fail();
}

#[test_case(true ; "requests_the_ui_took")]
#[test_case(false ; "requests_still_queued")]
fn a_dropped_client_fails_open_and_later_requests(taken: bool) {
    let bridge = Bridge::start();
    let (lua, open) = lua_window(&[], FloatConfig::default());
    let ui = ui_window(bridge.cross(open));
    let waiting = Waiting::send(&bridge.host);
    let held: Vec<UiAction> = if taken {
        (0..4)
            .map(|_| bridge.ui.recv_timeout(HANG_GUARD).unwrap())
            .collect()
    } else {
        Vec::new()
    };

    let host = bridge.quit_ui();
    waiting.assert_all_fail();
    assert_eq!(
        lua.events.recv_timeout(HANG_GUARD).err(),
        Some(flume::RecvTimeoutError::Disconnected),
        "{EVENT_CLOSED}"
    );
    Waiting::send(&host).assert_all_fail();
    drop((held, ui));
}

#[test]
fn a_lua_caller_gets_the_no_ui_error() {
    let bridge = Bridge::start();
    let host = bridge.quit_ui();
    let reply = block_on_bounded(crate::api::util::command::ui_roundtrip(
        Some(&host),
        |reply_tx| UiAction::WinSaveView { reply_tx },
    ));
    assert_eq!(reply.err(), Some(NO_UI_ERR));
}

fn wire_rows(rows: &[&str]) -> Vec<Arc<Line>> {
    rows.iter()
        .map(|row| {
            Arc::new(Line {
                spans: vec![Span {
                    text: (*row).into(),
                    style: Style::Default,
                }],
            })
        })
        .collect()
}

fn append(base: u64, at: usize, row: &str) -> BufferUpdate {
    BufferUpdate::Diff(BufferDiff {
        base,
        version: base + 1,
        splices: vec![Splice {
            start: at,
            delete: 0,
            insert: wire_rows(&[row]),
        }],
    })
}

#[test_case(append(5, 1, "lost") ; "wrong_base")]
#[test_case(append(0, 9, "lost") ; "splice_outside_the_buffer")]
fn a_diff_that_does_not_fit_waits_for_a_fresh_snapshot(bad: BufferUpdate) {
    const WIN: WindowId = WindowId(1);
    let (to_client, from_worker) = flume::unbounded();
    let (to_worker, from_client) = flume::unbounded();
    let (to_ui, ui) = flume::unbounded();
    let (_attached, detached) = flume::bounded(0);
    thread::spawn(move || {
        smol::block_on(Client::new(from_worker, to_worker, to_ui, detached).serve());
    });
    let send = |method: &str, params: Value| {
        let line = encode_notification(method, &params).unwrap();
        to_client.send(Packet::Line(line)).unwrap();
    };
    let update = |update: BufferUpdate| {
        let params = WindowUpdate { win: WIN, update };
        send(WIN_UPDATE, serde_json::to_value(params).unwrap());
    };
    // A command after an update shows when the client is done with it.
    let settle = |window: &UiWindow| {
        send(
            WIN_COMMAND,
            json!({ "win": WIN, "command": { "type": "set_cursor", "line": 0 } }),
        );
        window.commands.recv_timeout(HANG_GUARD).unwrap();
    };

    let mut open: Value = {
        let (host, actions) = flume::unbounded();
        let mut feed = WorkerProbe::start(actions);
        let (_lua, action) = lua_window(&["shown"], FloatConfig::default());
        host.send(action).unwrap();
        serde_json::to_value(feed.expect::<WindowOpen>(WIN_OPEN)).unwrap()
    };
    open["win"] = json!(WIN);
    send(WIN_OPEN, open);
    let window = ui_window(ui.recv_timeout(HANG_GUARD).unwrap());

    update(bad);
    update(append(6, 1, "ignored"));
    settle(&window);
    assert_eq!(*window.buf.read(), lines(&["shown"]));

    update(BufferUpdate::Snapshot(BufferSnapshot {
        version: 7,
        lines: wire_rows(&["fresh"]),
    }));
    update(append(7, 1, "next"));
    settle(&window);
    assert_eq!(*window.buf.read(), lines(&["fresh", "next"]));

    let asked: Vec<String> = from_client.try_iter().map(line_of).collect();
    assert_eq!(
        asked,
        [encode_notification(WIN_RESYNC, &json!({ "win": WIN })).unwrap()],
        "one request per gap"
    );
}

fn line_of(packet: ClientPacket) -> String {
    match packet {
        ClientPacket::Line { line, .. } => line,
        ClientPacket::InProcess(_) => panic!("{NOT_A_LINE}"),
    }
}

/// A worker whose messages the test reads itself.
struct WorkerProbe {
    from_worker: flume::Receiver<Packet>,
    to_worker: flume::Sender<ClientPacket>,
}

impl WorkerProbe {
    fn start(actions: flume::Receiver<UiAction>) -> Self {
        let (to_client, from_worker) = flume::unbounded();
        let (to_worker, from_client) = flume::unbounded();
        thread::spawn(move || {
            smol::block_on(Worker::new(actions, from_client, to_client).serve());
        });
        Self {
            from_worker,
            to_worker,
        }
    }

    fn expect<T: DeserializeOwned>(&mut self, method: &str) -> T {
        let Ok(Packet::Line(line)) = self.from_worker.recv_timeout(HANG_GUARD) else {
            panic!("{NOT_A_LINE}");
        };
        let Ok(Message::Notification(notification)) = Message::decode(&line) else {
            panic!("expected a notification: {line}");
        };
        assert_eq!(notification.method, method);
        from_value(notification.params).unwrap()
    }
}

#[test]
fn the_worker_answers_a_resync_with_its_current_lines() {
    let (host, actions) = flume::unbounded();
    let mut probe = WorkerProbe::start(actions);
    let (lua, open) = lua_window(&["one"], FloatConfig::default());
    host.send(open).unwrap();
    let WindowOpen { win, .. } = probe.expect(WIN_OPEN);
    lua.buf.append(SnapshotLine::plain("two".into()));
    let WindowUpdate { update, .. } = probe.expect(WIN_UPDATE);
    assert_eq!(update, append(0, 1, "two"));

    probe
        .to_worker
        .send(
            encode_notification(WIN_RESYNC, &json!({ "win": win }))
                .unwrap()
                .into(),
        )
        .unwrap();
    let WindowUpdate { update, .. } = probe.expect(WIN_UPDATE);
    assert_eq!(
        update,
        BufferUpdate::Snapshot(BufferSnapshot {
            version: 1,
            lines: wire_rows(&["one", "two"]),
        })
    );
}

/// A plugin that redraws the same lines on every tick costs no traffic, and
/// one that changes a row sends that row alone.
#[test]
fn only_changed_lines_are_sent() {
    let (host, actions) = flume::unbounded();
    let mut probe = WorkerProbe::start(actions);
    let (lua, open) = lua_window(&["a", "b", "c"], FloatConfig::default());
    host.send(open).unwrap();
    probe.expect::<WindowOpen>(WIN_OPEN);

    lua.buf.set_lines(lines(&["a", "b", "c"]));
    lua.commands.send(WinCommand::SetCursor(1)).unwrap();
    probe.expect::<WindowCommandParams>(WIN_COMMAND);

    lua.buf.set_lines(lines(&["a", "x", "c"]));
    let WindowUpdate { update, .. } = probe.expect(WIN_UPDATE);
    assert_eq!(
        update,
        BufferUpdate::Diff(BufferDiff {
            base: 0,
            version: 1,
            splices: vec![Splice {
                start: 1,
                delete: 1,
                insert: wire_rows(&["x"]),
            }],
        })
    );
}
