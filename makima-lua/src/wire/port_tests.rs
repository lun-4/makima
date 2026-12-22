use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentId, AgentLimits, AgentManagerHandle, AgentRef, Envelope, EventSender};
use makima_config::ClockFormat;
use makima_domain::{ModelId, ModelSelection, ModelSettings};
use makima_providers::ModelReport;
use makima_providers::provider::unconfigured;
use serde_json::{Value, json};
use test_case::test_case;

use super::*;
use crate::bundle::BUNDLE;
use crate::provider_usage::{
    ProviderAuthGeneration, ProviderIdentity, ProviderInstanceGeneration, UsageSource,
};
use crate::runtime::Request;
use crate::test_support::{HANG_GUARD, hostless_handle, poll_until};
use crate::{
    AGENT_VIEW_CHANGED, AgentView, CompletionCtx, HostNotice, ItemSpec, MessageLabel,
    MessageLabelAgent, MessageLabelContext, NoticeLevel, PickerEvent, RetryView,
    SESSION_VIEW_CHANGED, SessionSource, SessionView, ToolBodyRequest,
};

const SESSION: &str = "session";
const EVENT: &str = "Custom";
const LAST_EVENT: &str = "Last";
const TITLE: &str = "title";
const BRANCH: &str = "main";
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
        let (tx, requests) = flume::unbounded();
        let (host, actions) = flume::unbounded();
        let end = HostEnd {
            events: hostless_handle(tx.clone(), tx),
            ..HostEnd::from(actions)
        };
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
        timeout_ms: Some(0),
    }
}

fn root() -> (AgentManagerHandle, AgentRef) {
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
        .unwrap();
    (manager, root)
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
    port.session_opened(SESSION.into(), SessionSource::new(root.clone(), &events));
    stream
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
        port.click_tool(click(row, Vec::new()), EventSender::new(stream.clone()));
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
            target: None
        }
    ));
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
        reply.send(vec![item]).unwrap();
        for answer in [Ok(EXPANDED.to_owned()), Err(REFUSAL.to_owned())] {
            let Ok(Request::ExpandReferences { text, reply }) = requests.recv_timeout(HANG_GUARD)
            else {
                panic!("expected an expansion request");
            };
            assert_eq!(text, TEXT);
            reply.send(answer).unwrap();
        }
    });
    let model = ModelId::parse("provider/model").unwrap();
    let items = fixture.port.collect_completion_items(&CompletionCtx {
        mode: MODE.into(),
        models: vec![model.clone()],
    });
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
        Err(REFUSAL.to_owned())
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
    reply.send(expected.clone()).unwrap();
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
            .is_empty()
    );
    assert!(
        port.request_message_label(MessageLabel::Assistant, label_context())
            .is_none()
    );
    assert!(port.request_splash_frame(1, 1, 0.0, 0.0).is_none());
    let restoring = Arc::new(AtomicBool::new(true));
    port.request_tool_body(
        body(Vec::new()),
        EventSender::new(flume::unbounded().0),
        Some(RestoreBatch::new(Arc::clone(&restoring))),
    );
    assert!(
        !restoring.load(Ordering::Relaxed),
        "a request that nobody takes is over"
    );
}

fn session(title: &str, manager: &AgentManagerHandle, agents: &[AgentId]) -> FrontendSession {
    FrontendSession {
        view: Arc::new(SessionView {
            session_id: SESSION.into(),
            focused: true,
            title: title.into(),
            displayed_agent: agents.first().map(ToString::to_string),
            branch: Some(BRANCH.into()),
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
        manager: manager.clone(),
        provider: UsageSource {
            provider: unconfigured(),
            identity: ProviderIdentity::new(
                ProviderInstanceGeneration(0),
                ProviderAuthGeneration(0),
            ),
            model: ModelId::new(LABEL, LABEL),
            display_name: LABEL.into(),
        },
        runtime: 0,
    }
}

#[test]
fn views_resolve_agents_and_fire_what_changed() {
    let fixture = Fixture::new();
    let (manager, root) = root();
    let shown = session(TITLE, &manager, &[root.id()]);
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

    fixture.port.publish_views(vec![shown]);
    fixture
        .port
        .publish_views(vec![session(EXPANDED, &manager, &[root.id()])]);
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
    let (manager, root) = root();
    let unknown = AgentId::generate();
    fixture
        .port
        .publish_views(vec![session(TITLE, &manager, &[unknown, root.id()])]);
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

/// Another runtime owns the session now, so plugins get references into its
/// graph even though no view changed.
#[test]
fn a_taken_over_session_resolves_its_agents_again() {
    let fixture = Fixture::new();
    let (manager, root) = root();
    let shown = session(TITLE, &manager, &[root.id()]);
    fixture.port.publish_views(vec![shown.clone()]);
    fixture.port.publish_views(vec![FrontendSession {
        runtime: shown.runtime + 1,
        ..shown
    }]);
    fixture.port.fire_autocmd(LAST_EVENT, Value::Null);
    let fired: Vec<(String, Option<AgentId>)> = iter_events(&fixture).collect();
    let agent_event = (AGENT_VIEW_CHANGED.to_owned(), Some(root.id()));
    assert_eq!(
        fired,
        [
            (SESSION_VIEW_CHANGED.to_owned(), None),
            agent_event.clone(),
            agent_event,
        ]
    );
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
    let (manager, root) = root();
    for round in 0..50 {
        let title = round.to_string();
        port.publish_views(vec![session(&title, &manager, &[root.id()])]);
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
