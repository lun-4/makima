use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{env, fs};

use makima_agent::types::InlineStyle;
use makima_agent::{SharedBuf, SnapshotLine, SnapshotSpan, SpanStyle};
use makima_domain::id::{MakimaId, RANDOM_BYTES};
use makima_protocol::buffer::{
    BufferDiff, BufferSnapshot, BufferUpdate, Line, Span, Splice, Style,
};
use makima_protocol::method::{
    JOURNAL_START, SESSION_EVENT, WIN_COMMAND, WIN_OPEN, WIN_RESYNC, WIN_UPDATE,
};
use makima_protocol::ui::Asker;
use makima_protocol::window::{WindowCommandParams, WindowId, WindowOpen, WindowUpdate};
use makima_storage::{StateDir, input_history};
use proptest::collection::vec;
use proptest::prelude::{ProptestConfig, Strategy, prop_assert_eq, prop_oneof, proptest};
use serde::de::DeserializeOwned;
use serde_json::{Value, from_value, json};
use test_case::test_case;

use super::link::raw;
use super::typed_client::TypedClient;
use super::*;
use crate::runtime::Request;
use crate::test_support::{HANG_GUARD, block_on_bounded, hostless_handle};
use crate::ui_sink::NO_UI_ERR;
use crate::{
    Anchor, Border, BuiltinAction, Dimension, FloatConfig, FloatConfigPatch, HostNotice,
    MessageLabel, NoticeLevel, PickerConfig, PickerItemSpec, PickerResult, ProviderUsageAck,
    ProviderUsageInvalidation, SessionRequest, Split, TitlePos, UiReply, WinCommand, WinEvent,
    WinView, WindowKind,
};

const TITLE: &str = "Title";
const NOTICE: &str = "saved";
const REFUSAL: &str = "no such session";
const FILE_NAME: &str = "plan.md";
const MISSING: &str = "no-such-directory/plan.md";
const BEFORE: &str = "before";
const AFTER: &str = "after";
const MEANWHILE: &str = "written by an agent";
const EXIT_CODE: i32 = 3;
const TOO_LARGE: usize = 8 * 1024 * 1024 + 1;
const PICKER: u64 = 5;
const EVENT_CLOSED: &str = "the window's event channel closed";
const NOT_A_WINDOW: &str = "expected an OpenWin action";

/// The host's end and the UI's end of a running loopback.
struct Bridge {
    host: flume::Sender<UiAction>,
    ui: flume::Receiver<UiAction>,
    loopback: Loopback,
}

impl Bridge {
    fn start() -> Self {
        Self::over(HostEnd::from)
    }

    /// Its worker keeps what clients store in {state}.
    fn start_with_state(state: StateDir) -> Self {
        Self::over(|actions| {
            let end = HostEnd::from(actions);
            end.sessions.keep_state_for_test(state);
            end
        })
    }

    fn over(end: impl FnOnce(flume::Receiver<UiAction>) -> HostEnd) -> Self {
        let (host, actions) = flume::unbounded();
        let loopback = Loopback::spawn(end(actions)).unwrap();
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

fn an_asker() -> Option<Asker> {
    let id = MakimaId::from_parts(1, &[7; RANDOM_BYTES]);
    Some(Asker {
        session_id: Some(id),
        agent: id.to_string().parse().unwrap(),
    })
}

/// Lua's ends of a window.
struct LuaWindow {
    buf: Arc<SharedBuf>,
    events: flume::Receiver<WinEvent>,
    commands: flume::Sender<WinCommand>,
}

/// The UI's ends of a window.
struct UiWindow {
    asker: Option<Asker>,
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
        asker: an_asker(),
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
        asker,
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
        asker,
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
        kind: Some(WindowKind::List),
        content_rows: 12,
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
        close_on_click_outside: true,
    }
}

fn full_patch() -> FloatConfigPatch {
    FloatConfigPatch {
        content_rows: Some(3),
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
    assert_eq!(ui.asker, an_asker());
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
    let next = || match lua.events.recv_timeout(HANG_GUARD) {
        Ok(WinEvent::By { event, .. }) => Ok(*event),
        next => next,
    };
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
        asker,
        id,
        items: shown,
        config,
        reply_tx,
    } = bridge.cross(UiAction::OpenListPicker {
        asker: an_asker(),
        id: PICKER,
        items: items.clone(),
        config: PickerConfig::default(),
        reply_tx,
    })
    else {
        panic!("expected a picker");
    };
    assert_eq!(
        (asker, id, shown, config),
        (an_asker(), PICKER, items, PickerConfig::default())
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

#[test_case(Ok(()) ; "done")]
#[test_case(Err(REFUSAL.into()) ; "refused")]
fn a_plugin_lists_recalls_and_removes_prompts(recalled: Result<(), String>) {
    const LIMIT: usize = 10;
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().to_path_buf());
    let [first, second] =
        ["first", "second"].map(|text| input_history::store(&state, text, LIMIT).unwrap());
    let bridge = Bridge::start_with_state(state);

    let (reply_tx, listed) = flume::bounded(1);
    bridge
        .host
        .send(UiAction::ListInputHistory { reply_tx })
        .unwrap();
    let listed = listed.recv_timeout(HANG_GUARD).unwrap().unwrap();
    let ids: Vec<_> = listed.iter().map(|prompt| prompt.id).collect();
    assert_eq!(ids, [first, second]);

    let (reply_tx, answer) = flume::bounded(1);
    let recall = UiAction::RecallInputHistory {
        target: None,
        id: first,
        reply_tx,
    };
    let UiAction::RecallPrompt {
        id,
        listed: sent,
        reply_tx,
        ..
    } = bridge.cross(recall)
    else {
        panic!("expected a prompt to recall");
    };
    assert_eq!((id, &sent), (first, &*listed));
    reply_tx.send(recalled.clone()).unwrap();
    assert_eq!(answer.recv_timeout(HANG_GUARD).unwrap(), recalled);

    let (reply_tx, removed) = flume::bounded(1);
    let remove = UiAction::RemoveInputHistory {
        id: first,
        reply_tx,
    };
    assert!(matches!(bridge.cross(remove), UiAction::PromptRemoved(id) if id == first));
    assert_eq!(removed.recv_timeout(HANG_GUARD).unwrap(), Ok(true));

    let removed = bridge.loopback.port().remove_prompt(second);
    let told = bridge.ui.recv_timeout(HANG_GUARD).unwrap();
    assert!(matches!(told, UiAction::PromptRemoved(id) if id == second));
    assert_eq!(smol::block_on(removed), Ok(true));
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

/// The worker keeps its own actions: the client sees the ones around them.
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
            asker: an_asker(),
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
    assert!(matches!(next(), UiAction::SetWindowTitle(title) if title == TITLE));
    assert!(matches!(
        next(),
        UiAction::MessageLabelChanged(MessageLabel::Thinking)
    ));
    assert!(matches!(
        next(),
        UiAction::Builtin {
            asker,
            action: BuiltinAction::ModeMenu,
            anchor: Some(4)
        } if asker == an_asker()
    ));
    assert!(matches!(next(), UiAction::WinRestView { scroll_top: 12 }));
}

#[test_case(Some(BEFORE), Some(AFTER), Some(AFTER) ; "edited")]
#[test_case(Some(BEFORE), None, Some(BEFORE) ; "left_alone")]
#[test_case(None, Some(AFTER), Some(AFTER) ; "created")]
#[test_case(None, None, None ; "missing_and_left_alone")]
fn the_client_edits_a_copy(before: Option<&str>, edit: Option<&str>, expected: Option<&str>) {
    let bridge = Bridge::start();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(FILE_NAME);
    if let Some(before) = before {
        fs::write(&file, before).unwrap();
    }
    let (reply_tx, reply) = flume::bounded(1);
    let (path, reply_tx) = editor(bridge.cross(UiAction::OpenEditor {
        target: None,
        path: file.clone(),
        reply_tx,
    }));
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

fn editor(action: UiAction) -> (PathBuf, flume::Sender<i32>) {
    let UiAction::EditCopy {
        session_id: None,
        path,
        copy: _,
        reply_tx,
    } = action
    else {
        panic!("expected an editor for no session");
    };
    (path, reply_tx)
}

/// A bridge whose host's notices the test reads.
fn noticing_bridge() -> (Bridge, flume::Receiver<Request>) {
    let (tx, requests) = flume::unbounded();
    let (host, actions) = flume::unbounded();
    let loopback = Loopback::spawn(HostEnd {
        events: hostless_handle(tx.clone(), tx),
        ..HostEnd::from(actions)
    })
    .unwrap();
    let bridge = Bridge {
        host,
        ui: loopback.actions(),
        loopback,
    };
    (bridge, requests)
}

fn next_notice(requests: &flume::Receiver<Request>) -> HostNotice {
    let Ok(Request::Notify { notice, .. }) = requests.recv_timeout(HANG_GUARD) else {
        panic!("expected a notice");
    };
    assert_eq!(notice.level, NoticeLevel::Error);
    notice
}

#[test_case(|file| fs::write(file, [0xff, 0xfe]).unwrap(), "UTF-8" ; "not_text")]
#[test_case(|file| fs::write(file, vec![b' '; TOO_LARGE]).unwrap(), "MiB" ; "too_large")]
#[test_case(|file| fs::create_dir(file).unwrap(), "regular file" ; "directory")]
fn a_file_that_cannot_travel_is_refused_with_the_reason(make: fn(&Path), reason: &str) {
    let (bridge, requests) = noticing_bridge();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(FILE_NAME);
    make(&file);
    let (reply_tx, reply) = flume::bounded(1);
    bridge
        .host
        .send(UiAction::OpenEditor {
            target: None,
            path: file.clone(),
            reply_tx,
        })
        .unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(-1));
    let notice = next_notice(&requests);
    assert!(notice.text.contains(reason), "{}", notice.text);
    assert!(notice.text.contains(file.to_str().unwrap()));
    assert!(bridge.ui.is_empty(), "no editor opened");
}

/// What an edit that was not saved says, and where the text is.
fn kept(ui: &flume::Receiver<UiAction>) -> (String, PathBuf) {
    let Ok(UiAction::Notice {
        text,
        level: NoticeLevel::Error,
    }) = ui.recv_timeout(HANG_GUARD)
    else {
        panic!("expected to hear of the edit");
    };
    let path = text.rsplit(' ').next().unwrap().into();
    (text, path)
}

#[test]
fn an_edit_that_cannot_be_saved_is_kept() {
    let bridge = Bridge::start();
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("folder");
    fs::create_dir(&folder).unwrap();
    let (reply_tx, reply) = flume::bounded(1);
    let (path, reply_tx) = editor(bridge.cross(UiAction::OpenEditor {
        target: None,
        path: folder.join(FILE_NAME),
        reply_tx,
    }));
    fs::write(&path, AFTER).unwrap();
    fs::remove_dir(&folder).unwrap();
    reply_tx.send(EXIT_CODE).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(-1));
    let (_, kept) = kept(&bridge.ui);
    assert_eq!(kept, path);
    assert_eq!(fs::read_to_string(&kept).unwrap(), AFTER);
    fs::remove_dir_all(kept.parent().unwrap()).unwrap();
}

/// An agent may write the file while the user edits it, and its work must not
/// be lost either.
#[test_case(|file| fs::write(file, MEANWHILE).unwrap(), Some(MEANWHILE) ; "written")]
#[test_case(|file| fs::remove_file(file).unwrap(), None ; "removed")]
fn an_edit_does_not_overwrite_a_change_made_meanwhile(change: fn(&Path), expected: Option<&str>) {
    let bridge = Bridge::start();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(FILE_NAME);
    fs::write(&file, BEFORE).unwrap();
    let (reply_tx, reply) = flume::bounded(1);
    let (path, reply_tx) = editor(bridge.cross(UiAction::OpenEditor {
        target: None,
        path: file.clone(),
        reply_tx,
    }));
    change(&file);
    fs::write(&path, AFTER).unwrap();
    reply_tx.send(EXIT_CODE).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(-1));
    assert_eq!(fs::read_to_string(&file).ok().as_deref(), expected);
    let (text, kept) = kept(&bridge.ui);
    assert!(text.contains("changed"), "{text}");
    assert_eq!(fs::read_to_string(&kept).unwrap(), AFTER);
    fs::remove_dir_all(kept.parent().unwrap()).unwrap();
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
                asker: None,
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
                path: env::temp_dir().join(MISSING),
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
    let (worker, out) = raw(from_worker, to_worker);
    let peer = Peer {
        lines: worker,
        out,
        sent: None,
        received: Arc::default(),
    };
    thread::spawn(move || {
        smol::block_on(Client::new(peer, None, to_ui, detached).serve());
    });
    let send = |method: &str, params: Value| {
        let line = encode_notification(method, &params).unwrap();
        to_client.send(line).unwrap();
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

    let asked: Vec<String> = from_client.try_iter().collect();
    assert_eq!(
        asked,
        [encode_notification(WIN_RESYNC, &json!({ "win": WIN })).unwrap()],
        "one request per gap"
    );
}

/// A worker whose messages the test reads itself.
struct WorkerProbe {
    from_worker: flume::Receiver<String>,
    to_worker: flume::Sender<String>,
}

impl WorkerProbe {
    fn start(actions: flume::Receiver<UiAction>) -> Self {
        let (to_client, from_worker) = flume::unbounded();
        let (to_worker, from_client) = flume::unbounded();
        thread::spawn(move || {
            smol::block_on(Worker::with_lines(actions, from_client, to_client).serve());
        });
        Self {
            from_worker,
            to_worker,
        }
    }

    fn expect<T: DeserializeOwned>(&mut self, method: &str) -> T {
        let line = self.from_worker.recv_timeout(HANG_GUARD).unwrap();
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
        .send(encode_notification(WIN_RESYNC, &json!({ "win": win })).unwrap())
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

/// Lines of the subscription before may still be on their way when a session
/// is subscribed to again.
#[test]
fn a_new_subscription_hears_nothing_of_the_one_before() {
    const SESSION: &str = "session";
    let (to_client, from_worker) = flume::unbounded();
    let (to_worker, from_client) = flume::unbounded();
    let (to_ui, _ui) = flume::unbounded();
    let (_attached, detached) = flume::bounded(0);
    let (worker, out) = raw(from_worker, to_worker);
    let peer = Peer {
        lines: worker,
        out,
        sent: None,
        received: Arc::default(),
    };
    let (opened, port) = flume::bounded(1);
    thread::spawn(move || {
        let client = Client::new(peer, None, to_ui, detached);
        assert!(opened.send(client.port()).is_ok());
        smol::block_on(client.serve());
    });
    let port = port.recv_timeout(HANG_GUARD).unwrap();
    let subscribing = {
        let port = port.clone();
        thread::spawn(move || block_on_bounded(port.subscribe(SESSION.into())))
    };
    let line: String = from_client.recv_timeout(HANG_GUARD).unwrap();
    let Ok(Message::Request(request)) = Message::decode(&line) else {
        panic!("expected a request: {line}");
    };
    let event = json!({ "session_id": SESSION, "event": { "type": "queue_settled" } });
    let start = json!({ "session_id": SESSION, "after_ord": 0 });

    for line in [
        encode_notification(SESSION_EVENT, &event).unwrap(),
        encode_notification(JOURNAL_START, &start).unwrap(),
        encode_result(request.id, &json!({ "next_ord": 1 })).unwrap(),
        encode_notification(SESSION_EVENT, &event).unwrap(),
    ] {
        to_client.send(line).unwrap();
    }

    let session = TypedClient::from(subscribing.join().unwrap().unwrap());
    assert!(block_on_bounded(session.next()).is_some());
    let synced = port.sync().unwrap();
    let line: String = from_client.recv_timeout(HANG_GUARD).unwrap();
    let Ok(Message::Request(request)) = Message::decode(&line) else {
        panic!("expected a request: {line}");
    };
    to_client
        .send(encode_result(request.id, &()).unwrap())
        .unwrap();
    synced.recv_timeout(HANG_GUARD).unwrap();
    assert!(session.is_empty(), "only one of them was its own");
}
