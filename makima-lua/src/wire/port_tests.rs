use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(unix)]
use std::{fs::File, io::Write, path::PathBuf, process::Command};

use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{
    ActorBackend, AgentId, AgentLimits, AgentManagerHandle, AgentRef, Envelope, EventSender,
};
use makima_config::ClockFormat;
use makima_domain::id::TurnId;
use makima_domain::{ModelId, ModelSelection, ModelSettings};
use makima_protocol::method::{
    FILES_CANCEL, METHODS, Route, SPLASH_HIDE, SPLASH_SHOW, SPLASH_TAKEN, UNSUBSCRIBE, WIN_EVENT,
    WIN_RESYNC,
};
use makima_protocol::rpc::Notification;
use makima_providers::ModelReport;
use serde_json::{Value, json};
use test_case::test_case;

use super::call::HostBridge;
use super::*;
use crate::bundle::BUNDLE;
use crate::runtime::Request;
use crate::session_host::{Custody, DaemonDoor, DaemonLink, Successor};
use crate::test_support::{HANG_GUARD, hostless_handle, poll_until};
use crate::{
    AGENT_VIEW_CHANGED, AgentView, CompletionCtx, HostNotice, ItemSpec, KeymapTarget, MessageLabel,
    MessageLabelAgent, MessageLabelContext, NoticeLevel, PickerEvent, RetryView,
    SESSION_VIEW_CHANGED, SessionSource, SessionView, ToolBodyRequest,
};

const SESSION: &str = "session";
const EVENT: &str = "Custom";
const ELSEWHERE: &str = "elsewhere";
const LAST_EVENT: &str = "Last";
const TITLE: &str = "title";
const BRANCH: &str = "main";
const NEXT_BRANCH: &str = "next";
#[cfg(unix)]
const LATE_BRANCH: &str = "late";
const TEXT: &str = "see @skill:x";
const EXPANDED: &str = "see the skill";
const REFUSAL: &str = "no such skill";
const LABEL: &str = "bot";
const MODE: &str = "plan";
const TOOL: &str = "tool-1";
const PICKER: u64 = 4;
const KEYMAP: u64 = 5;
const COST: f64 = 0.1;
const NOT_AN_AUTOCMD: &str = "expected an autocmd";
const HINT_PLUGIN: &str = "after_views";
/// Shows the focused session's title as a hint when the frontend's own event
/// arrives.
const HINT_SOURCE: &str = r#"
makima.api.create_autocmd("Custom", {
  callback = function()
    local view = makima.ui.session_view()
    makima.ui.set_status_hint({ { "title", view and view.title or "none" } })
  end,
})
"#;

/// A loopback in front of a host that is only its request queue.
struct Fixture {
    port: LuaPort,
    requests: flume::Receiver<Request>,
    /// The Lua thread's sender: dropping it is how the host goes away.
    host: flume::Sender<UiAction>,
    loopback: Loopback,
}

impl Fixture {
    fn new() -> Self {
        Self::with(SessionHost::default())
    }

    fn with(sessions: SessionHost) -> Self {
        let (tx, requests) = flume::unbounded();
        let (host, actions) = flume::unbounded();
        let end = HostEnd {
            events: hostless_handle(tx.clone(), tx),
            ..HostEnd::from(actions)
        }
        .with_sessions(sessions);
        let loopback = Loopback::spawn(end).unwrap();
        Self {
            port: loopback.port(),
            requests,
            host,
            loopback,
        }
    }

    fn next(&self) -> Request {
        self.requests.recv_timeout(HANG_GUARD).unwrap()
    }

    /// Opens {root}'s session, as the host hears of it.
    fn open(&self, root: &AgentRef) {
        open(&self.port, root);
        assert!(matches!(self.next(), Request::ObserveAgents { .. }));
    }

    fn next_session_view(&self) -> Value {
        let (event, data, _) = self.next_autocmd();
        assert_eq!(event, SESSION_VIEW_CHANGED);
        data
    }

    fn next_autocmd(&self) -> (String, Value, Option<AgentId>) {
        let Request::FireAutocmd { event, data, agent } = self.next() else {
            panic!("{NOT_AN_AUTOCMD}");
        };
        (event, data, agent.map(|agent| agent.id()))
    }
}

fn notice() -> HostNotice {
    HostNotice {
        text: TEXT.into(),
        level: NoticeLevel::Error,
        key: Some(EVENT.into()),
        agent_id: Some(AgentId::generate().to_string()),
        turn_id: Some(TurnId::generate().to_string()),
        timeout_ms: Some(0),
    }
}

fn root() -> (AgentManagerHandle, AgentRef) {
    root_with_id(AgentId::generate())
}

fn root_with_id(id: AgentId) -> (AgentManagerHandle, AgentRef) {
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root =
        smol::block_on(
            manager.create_root_with_id_and_config(id, None, Vec::new(), None, |_| {
                Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT))
            }),
        )
        .unwrap();
    (manager, root)
}

fn checkout(dir: &Path, branch: &str) {
    let git = dir.join(".git");
    fs::create_dir_all(&git).unwrap();
    fs::write(git.join("HEAD"), format!("ref: refs/heads/{branch}\n")).unwrap();
}

fn body(clicks: Vec<usize>) -> ToolBodyRequest {
    ToolBodyRequest {
        id: TOOL.into(),
        agent: None,
        clicks,
        theme: 0,
    }
}

fn click(row: usize, clicks: Vec<usize>) -> ToolClickRequest {
    ToolClickRequest {
        row,
        body: body(clicks),
        detached: false,
    }
}

/// Opens a session whose stream the returned sender feeds.
fn open(port: &LuaPort, root: &AgentRef) -> flume::Sender<Envelope> {
    let (stream, raw) = flume::unbounded();
    let events = SessionEventPump::new(raw);
    port.serve_for_test(SESSION.into(), SessionSource::new(root.clone(), &events));
    stream
}

/// What a worker keeps for each client by itself, and tells no plugin.
const OWN_TO_THE_WORKER: [&str; 7] = [
    UNSUBSCRIBE,
    WIN_EVENT,
    WIN_RESYNC,
    SPLASH_SHOW,
    SPLASH_TAKEN,
    SPLASH_HIDE,
    FILES_CANCEL,
];

/// One without its params is refused by a host that knows it, and passed over
/// by one that does not.
#[test]
fn every_notification_to_a_worker_is_known_to_it() {
    let (requests, _requests) = flume::unbounded();
    let host = hostless_handle(requests.clone(), requests);
    let mut bridge = HostBridge::new(host, SessionHost::default(), false);
    let told = METHODS.iter().filter(|method| {
        !method.is_request
            && method.route == Route::ToWorker
            && !OWN_TO_THE_WORKER.contains(&method.name)
    });
    for method in told {
        let empty = Notification::new(method.name, &()).unwrap();
        assert!(bridge.perform(None, empty).is_err(), "{}", method.name);
    }
}

#[test]
fn posts_reach_the_host_in_order() {
    let fixture = Fixture::new();
    let port = &fixture.port;
    let (sent, agent) = (notice(), AgentId::generate());
    let (manager, root) = root();
    port.notify(SESSION.into(), sent.clone());
    port.session_closed(SESSION.into(), vec![agent]);
    port.chat_closed(agent);
    let (stream, _received) = flume::unbounded();
    for row in [0, 3] {
        port.click_tool(
            click(row, Vec::new()),
            EventSender::new(stream.clone()).into(),
        );
    }
    open(port, &root);
    port.fire_autocmd(EVENT, json!({ "n": 1, "nested": [null, COST] }));
    port.set_version("1.0", Some("1.1"));
    port.set_clock_format(ClockFormat::Hour12);
    port.picker_event(PICKER, PickerEvent::Change { index: 2 });
    port.picker_event(PICKER, PickerEvent::Timeout);
    port.picker_event(PICKER, PickerEvent::Done);
    assert!(port.run_keybind_callback(KEYMAP, None));

    let next = || fixture.next();
    assert!(
        matches!(next(), Request::Notify { session_id, notice } if session_id == SESSION && notice == sent)
    );
    assert!(
        matches!(next(), Request::SessionClosed { session_id, agents } if session_id == SESSION && agents == [agent])
    );
    assert!(matches!(next(), Request::ChatClosed { agent: closed } if closed == agent));
    for clicked in [0, 3] {
        assert!(
            matches!(next(), Request::ClickTool { tool_use_id, row, fallback: None } if tool_use_id == TOOL && row == clicked)
        );
    }
    assert!(
        matches!(next(), Request::ObserveAgents { manager: seen, .. } if seen.same_manager(&manager))
    );
    assert_eq!(
        fixture.next_autocmd(),
        (
            EVENT.to_owned(),
            json!({ "n": 1, "nested": [null, COST] }),
            None
        )
    );
    assert!(
        matches!(next(), Request::SetVersion { current, latest: Some(latest) } if current == "1.0" && latest == "1.1")
    );
    assert!(matches!(
        next(),
        Request::SetClockFormat(ClockFormat::Hour12)
    ));
    for expected in [
        PickerEvent::Change { index: 2 },
        PickerEvent::Timeout,
        PickerEvent::Done,
    ] {
        assert!(matches!(next(), Request::PickerEvent { id: PICKER, ev } if ev == expected));
    }
    assert!(matches!(
        next(),
        Request::RunKeybindCallback {
            id: KEYMAP,
            target: None,
            client: None,
        }
    ));
}

/// The worker finds the agent by itself, and one it does not know leaves the
/// callback without a target.
#[test]
fn a_press_for_an_unknown_chat_has_no_target() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    for (session_id, agent) in [(EVENT, root.id()), (SESSION, AgentId::generate())] {
        let target = KeymapTarget {
            session_id: session_id.into(),
            agent,
        };
        assert!(fixture.port.run_keybind_callback(KEYMAP, Some(target)));
        assert!(matches!(
            fixture.next(),
            Request::RunKeybindCallback {
                id: KEYMAP,
                target: None,
                client: None,
            }
        ));
    }
}

/// The TUI reports how its sessions ended right before it drops the loopback.
#[test]
fn calls_made_before_the_client_goes_still_reach_the_host() {
    const CALLS: usize = 200;
    let Fixture {
        port,
        requests,
        host: _host,
        loopback,
    } = Fixture::new();
    for _ in 0..CALLS {
        port.fire_autocmd(EVENT, Value::Null);
    }
    drop(loopback);
    assert_eq!(requests.try_iter().count(), CALLS);
    assert!(port.is_disconnected());
}

#[test]
fn completions_and_expansions_answer_the_caller() {
    let fixture = Fixture::new();
    let requests = fixture.requests.clone();
    let host = thread::spawn(move || {
        let Ok(Request::CollectCompletionItems { ctx, reply }) = requests.recv_timeout(HANG_GUARD)
        else {
            panic!("expected a completion request");
        };
        let item = ItemSpec {
            label: ctx.models[0].to_string(),
            kind: ctx.mode,
            insertion: TEXT.into(),
            description: Some(TITLE.into()),
        };
        reply(vec![item]);
        for answer in [Ok(EXPANDED.to_owned()), Err(REFUSAL.to_owned())] {
            let Ok(Request::ExpandReferences { text, reply }) = requests.recv_timeout(HANG_GUARD)
            else {
                panic!("expected an expansion request");
            };
            assert_eq!(text, TEXT);
            reply(answer);
        }
    });
    let model = ModelId::parse("provider/model").unwrap();
    let items = fixture.port.collect_completion_items(&CompletionCtx {
        mode: MODE.into(),
        models: vec![model.clone()],
    });
    let items = items.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].label, model.to_string());
    assert_eq!(items[0].kind, MODE);
    assert_eq!(items[0].insertion, TEXT);
    assert_eq!(items[0].description.as_deref(), Some(TITLE));
    assert_eq!(
        fixture.port.expand_references(TEXT).as_deref(),
        Ok(EXPANDED)
    );
    assert_eq!(
        fixture.port.expand_references(TEXT),
        Err(REFUSAL.to_owned().into())
    );
    host.join().unwrap();
}

fn label_context() -> MessageLabelContext {
    MessageLabelContext {
        agent: MessageLabelAgent {
            id: AgentId::generate(),
            name: Some(TITLE.into()),
            parent: Some(AgentId::generate()),
        },
        model: ModelReport::Unresolved(ModelSelection::new(
            ModelId::parse("provider/model").unwrap(),
            ModelSettings::default(),
        )),
        mode: MODE.into(),
        generation: 8,
    }
}

/// The caller goes on drawing: it gets a receiver and never waits.
#[test_case(Some(LABEL.into()) ; "label")]
#[test_case(None ; "default")]
fn labels_answer_through_a_receiver(expected: Option<String>) {
    let fixture = Fixture::new();
    let sent = label_context();
    let answer = fixture
        .port
        .request_message_label(MessageLabel::Thinking, sent.clone())
        .unwrap();
    let Request::MessageLabel { label, ctx, reply } = fixture.next() else {
        panic!("expected a label request");
    };
    assert_eq!(label, MessageLabel::Thinking);
    assert_eq!(
        serde_json::to_value(&ctx).unwrap(),
        serde_json::to_value(&sent).unwrap()
    );
    assert!(answer.is_empty());
    reply(expected.clone());
    assert_eq!(answer.recv_timeout(HANG_GUARD), Ok(expected));
}

enum Gone {
    /// The Lua thread ended.
    Host,
    Client,
    /// The host took the request and dropped it.
    Reply,
}

#[test_case(Gone::Host ; "host")]
#[test_case(Gone::Client ; "client")]
#[test_case(Gone::Reply ; "reply")]
fn an_open_request_fails_when_either_side_goes(gone: Gone) {
    let Fixture {
        port,
        requests,
        host,
        loopback,
    } = Fixture::new();
    let label = port
        .request_message_label(MessageLabel::Assistant, label_context())
        .unwrap();
    let blocked = thread::spawn({
        let port = port.clone();
        move || port.expand_references(TEXT)
    });
    let taken = [
        requests.recv_timeout(HANG_GUARD).unwrap(),
        requests.recv_timeout(HANG_GUARD).unwrap(),
    ];
    match gone {
        Gone::Host => drop(host),
        Gone::Client => drop(loopback),
        Gone::Reply => drop(taken),
    }
    assert_eq!(
        label.recv_timeout(HANG_GUARD),
        Err(flume::RecvTimeoutError::Disconnected)
    );
    assert_eq!(blocked.join().unwrap().as_deref(), Ok(TEXT));
}

#[test]
fn calls_fail_at_once_after_the_host_went() {
    let Fixture {
        port,
        requests: _requests,
        host,
        loopback: _loopback,
    } = Fixture::new();
    drop(host);
    poll_until("the port noticed", || port.is_disconnected().then_some(()));
    assert!(!port.run_keybind_callback(KEYMAP, None));
    assert_eq!(port.expand_references(TEXT).as_deref(), Ok(TEXT));
    assert!(
        port.collect_completion_items(&CompletionCtx::default())
            .unwrap()
            .is_empty()
    );
    assert!(
        port.request_message_label(MessageLabel::Assistant, label_context())
            .is_none()
    );
    assert!(port.show_splash(1, 1, 0.0, true).is_none());
    let restoring = Arc::new(AtomicBool::new(true));
    port.request_tool_body(
        body(Vec::new()),
        EventSender::new(flume::unbounded().0).into(),
        Some(RestoreBatch::new(Arc::clone(&restoring))),
    );
    assert!(
        !restoring.load(Ordering::Relaxed),
        "a request that nobody takes is over"
    );
}

fn session(title: &str, agents: &[AgentId]) -> FrontendSession {
    FrontendSession {
        view: Arc::new(SessionView {
            session_id: SESSION.into(),
            focused: true,
            title: title.into(),
            displayed_agent: agents.first().map(ToString::to_string),
            tasks_key: "Ctrl+X".into(),
            ..SessionView::default()
        }),
        agents: agents
            .iter()
            .map(|agent| {
                Arc::new(AgentView {
                    session_id: SESSION.into(),
                    agent: agent.to_string(),
                    cost: Some(COST),
                    retry: Some(RetryView {
                        message: TEXT.into(),
                        attempt: 2,
                        deadline_ms: 3,
                    }),
                    ..AgentView::default()
                })
            })
            .collect(),
    }
}

fn working_in(dir: &Path, session: FrontendSession) -> FrontendSession {
    FrontendSession {
        view: Arc::new(SessionView {
            cwd: dir.to_str().unwrap().into(),
            ..Arc::unwrap_or_clone(session.view)
        }),
        ..session
    }
}

fn on_branch(view: &SessionView, branch: &str) -> Value {
    serde_json::to_value(SessionView {
        branch: Some(branch.into()),
        ..view.clone()
    })
    .unwrap()
}

#[test]
fn views_resolve_agents_and_fire_what_changed() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let dir = tempfile::tempdir().unwrap();
    checkout(dir.path(), BRANCH);
    let shown = working_in(dir.path(), session(TITLE, &[root.id()]));
    fixture.port.publish_views(vec![shown.clone()]);
    let (event, data, agent) = fixture.next_autocmd();
    assert_eq!((event.as_str(), agent), (SESSION_VIEW_CHANGED, None));
    assert_eq!(data, serde_json::to_value(&*shown.view).unwrap());
    let (event, data, agent) = fixture.next_autocmd();
    assert_eq!(
        (event.as_str(), agent),
        (AGENT_VIEW_CHANGED, Some(root.id()))
    );
    assert_eq!(data, serde_json::to_value(&*shown.agents[0]).unwrap());
    assert_eq!(fixture.next_session_view(), on_branch(&shown.view, BRANCH));

    fixture.port.publish_views(vec![shown]);
    fixture.port.publish_views(vec![working_in(
        dir.path(),
        session(EXPANDED, &[root.id()]),
    )]);
    fixture.port.publish_views(Vec::new());
    fixture.port.fire_autocmd(LAST_EVENT, Value::Null);
    let fired: Vec<(String, Value)> = (0..4)
        .map(|_| {
            let (event, data, _) = fixture.next_autocmd();
            (event, data["closed"].clone())
        })
        .collect();
    assert_eq!(
        fired,
        [
            (SESSION_VIEW_CHANGED.to_owned(), json!(false)),
            (AGENT_VIEW_CHANGED.to_owned(), json!(true)),
            (SESSION_VIEW_CHANGED.to_owned(), json!(true)),
            (LAST_EVENT.to_owned(), Value::Null),
        ]
    );
}

#[test]
fn an_agent_id_that_does_not_resolve_is_dropped() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let unknown = AgentId::generate();
    fixture
        .port
        .publish_views(vec![session(TITLE, &[unknown, root.id()])]);
    fixture.port.fire_autocmd(LAST_EVENT, Value::Null);
    let fired: Vec<(String, Option<AgentId>)> = (0..3)
        .map(|_| {
            let (event, _, agent) = fixture.next_autocmd();
            (event, agent)
        })
        .collect();
    assert_eq!(
        fired,
        [
            (SESSION_VIEW_CHANGED.to_owned(), None),
            (AGENT_VIEW_CHANGED.to_owned(), Some(root.id())),
            (LAST_EVENT.to_owned(), None),
        ]
    );
}

/// The branch is the worker's to know: a checkout elsewhere and a `/cd` both
/// show up as a changed session view, and nothing else fires.
#[test]
fn a_session_view_follows_its_branch() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    checkout(first.path(), BRANCH);
    checkout(second.path(), BRANCH);
    let shown = working_in(first.path(), session(TITLE, &[root.id()]));
    fixture.port.publish_views(vec![shown.clone()]);
    fixture.next_autocmd();
    fixture.next_autocmd();
    assert_eq!(fixture.next_session_view(), on_branch(&shown.view, BRANCH));

    checkout(first.path(), NEXT_BRANCH);
    // The file may be seen while it is still empty.
    let data = loop {
        let data = fixture.next_session_view();
        if data["branch"] == json!(NEXT_BRANCH) {
            break data;
        }
    };
    assert_eq!(data, on_branch(&shown.view, NEXT_BRANCH));

    let moved = working_in(second.path(), shown);
    fixture.port.publish_views(vec![moved.clone()]);
    assert_eq!(
        fixture.next_session_view(),
        serde_json::to_value(&*moved.view).unwrap(),
        "the branch of the directory before is not this one's"
    );
    assert_eq!(fixture.next_session_view(), on_branch(&moved.view, BRANCH));
}

struct NoDaemon;

impl DaemonDoor for NoDaemon {
    fn knock(&self, _: &str) -> Result<Box<dyn Successor>, String> {
        Err(REFUSAL.into())
    }
}

/// Only a makima whose own tab this is knows of the daemon, and another client
/// may be the last one that did something.
#[test]
fn the_daemon_shows_whichever_client_the_views_are_from() {
    let custody = Arc::<Custody>::default();
    let sessions = SessionHost::default();
    sessions.link_daemon(DaemonLink {
        custody: Arc::clone(&custody),
        door: Arc::new(NoDaemon),
        leave: Box::new(|_| {}),
        leave_with: Box::new(|_| {}),
    });
    let fixture = Fixture::with(sessions);
    let (_manager, root) = root();
    fixture.open(&root);
    let another = FrontendSession {
        view: Arc::new(SessionView {
            session_id: ELSEWHERE.into(),
            focused: false,
            ..SessionView::default()
        }),
        agents: Vec::new(),
    };
    fixture
        .port
        .publish_views(vec![session(TITLE, &[]), another.clone()]);
    for _ in 0..2 {
        assert_eq!(fixture.next_session_view()["daemon"], Value::Null);
    }

    custody.owner_came();
    let shown = fixture.next_session_view();
    assert_eq!(shown["session_id"], json!(SESSION));
    assert_eq!(shown["daemon"]["status"], json!("attached"));

    fixture
        .port
        .publish_views(vec![session(EXPANDED, &[]), another]);
    let shown = fixture.next_session_view();
    assert_eq!(shown["title"], json!(EXPANDED));
    assert_eq!(shown["daemon"]["status"], json!("attached"));
    fixture.port.fire_autocmd(LAST_EVENT, Value::Null);
    assert_eq!(
        fixture.next_autocmd().0,
        LAST_EVENT,
        "the other one is of another worker"
    );
}

/// A repository whose `HEAD` is a pipe, so that reading it hangs.
#[cfg(unix)]
fn stuck_checkout(dir: &Path) -> PathBuf {
    let git = dir.join(".git");
    fs::create_dir(&git).unwrap();
    let head = git.join("HEAD");
    let made = Command::new("mkfifo").arg(&head).status().unwrap();
    assert!(made.success());
    head
}

/// Returns once a read of {head} hangs, which goes on when the pipe closes.
#[cfg(unix)]
fn catch_read(head: &Path) -> File {
    File::options().write(true).open(head).unwrap()
}

#[cfg(unix)]
fn release_read(mut pipe: File, branch: &str) {
    writeln!(pipe, "ref: refs/heads/{branch}").unwrap();
}

/// The UI thread waits for some answers of the loop, so a filesystem that
/// hangs must not keep them.
#[cfg(unix)]
#[test]
fn a_stuck_branch_read_holds_up_nothing_else() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let dir = tempfile::tempdir().unwrap();
    let head = stuck_checkout(dir.path());
    let shown = working_in(dir.path(), session(TITLE, &[root.id()]));
    fixture.port.publish_views(vec![shown.clone()]);
    let read = catch_read(&head);
    fixture
        .port
        .sync()
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(
        fixture.next_session_view(),
        serde_json::to_value(&*shown.view).unwrap()
    );
    fixture.next_autocmd();

    release_read(read, BRANCH);
    assert_eq!(fixture.next_session_view(), on_branch(&shown.view, BRANCH));
}

#[cfg(unix)]
#[test]
fn a_late_branch_of_a_directory_left_behind_is_dropped() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let (stuck, next) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let head = stuck_checkout(stuck.path());
    checkout(next.path(), BRANCH);
    let shown = working_in(stuck.path(), session(TITLE, &[root.id()]));
    fixture.port.publish_views(vec![shown.clone()]);
    fixture.next_autocmd();
    fixture.next_autocmd();
    let read = catch_read(&head);
    let moved = working_in(next.path(), shown);
    fixture.port.publish_views(vec![moved.clone()]);
    fixture.next_session_view();
    assert_eq!(fixture.next_session_view(), on_branch(&moved.view, BRANCH));

    release_read(read, LATE_BRANCH);
    checkout(next.path(), NEXT_BRANCH);
    loop {
        let data = fixture.next_session_view();
        assert_ne!(data["branch"], json!(LATE_BRANCH));
        assert_eq!(data["cwd"], json!(moved.view.cwd));
        if data["branch"] == json!(NEXT_BRANCH) {
            break;
        }
    }
}

/// The user hears of it, and whoever waits for the edit goes on.
#[test]
fn an_edit_of_no_plan_is_over_at_once() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let ended = fixture.port.edit_plan(SESSION.into(), root.id()).unwrap();
    assert!(matches!(
        fixture.next(),
        Request::Notify { session_id, notice }
            if session_id == SESSION && notice.level == NoticeLevel::Error
    ));
    assert_eq!(
        ended.recv_timeout(HANG_GUARD),
        Err(flume::RecvTimeoutError::Disconnected)
    );
    assert!(fixture.loopback.actions().is_empty());
}

/// Other agents run under the session now, so plugins get references to them
/// even though no view changed.
#[test]
fn a_taken_over_session_resolves_its_agents_again() {
    let fixture = Fixture::new();
    let (_manager, root) = root();
    fixture.open(&root);
    let shown = session(TITLE, &[root.id()]);
    fixture.port.publish_views(vec![shown.clone()]);
    let (_next_manager, next_root) = root_with_id(root.id());
    let first = [fixture.next(), fixture.next()];
    fixture.open(&next_root);
    fixture.port.publish_views(vec![shown]);
    let Request::FireAutocmd {
        event,
        agent: Some(agent),
        ..
    } = fixture.next()
    else {
        panic!("{NOT_AN_AUTOCMD}");
    };
    assert_eq!(event, AGENT_VIEW_CHANGED);
    assert!(agent.same_manager(&next_root));
    fixture.port.fire_autocmd(LAST_EVENT, Value::Null);
    assert_eq!(iter_events(&fixture).count(), 0);
    let agents: Vec<_> = first
        .into_iter()
        .filter_map(|request| match request {
            Request::FireAutocmd { agent, .. } => agent,
            _ => panic!("{NOT_AN_AUTOCMD}"),
        })
        .collect();
    assert_eq!(agents.len(), 1);
    assert!(agents[0].same_manager(&root));
}

/// Events up to the marker.
fn iter_events(fixture: &Fixture) -> impl Iterator<Item = (String, Option<AgentId>)> {
    std::iter::from_fn(|| {
        let (event, _, agent) = fixture.next_autocmd();
        (event != LAST_EVENT).then_some((event, agent))
    })
}

/// Lua must read the views published before the event it handles.
#[test]
fn lua_reads_the_views_sent_before_an_event() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(HINT_PLUGIN, HINT_SOURCE).unwrap();
    let loopback = Loopback::spawn(&host).unwrap();
    let port = loopback.port();
    let hints = host.hint_reader();
    let (_manager, root) = root();
    open(&port, &root);
    for round in 0..50 {
        let title = round.to_string();
        port.publish_views(vec![session(&title, &[root.id()])]);
        port.fire_autocmd(EVENT, Value::Null);
        poll_until("the handler ran", || {
            let shown = hints.load_full();
            let label = shown.entries.first()?.1[0].1.clone();
            assert!(
                label == title || label.parse::<u32>().is_ok_and(|seen| seen + 1 == round),
                "handler read {label} in round {round}"
            );
            (label == title).then_some(())
        });
    }
}
