//! Asks from the agent's event to the answer it waits for, over the loopback,
//! and between several clients.

use std::sync::Arc;

use futures_lite::future::{or, poll_once};
use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::{AnswerRouter, PendingAnswer, SessionEventPump};
use makima_agent::test_util::MockBackend;
use makima_agent::{
    AgentEvent, AgentId, AgentLimits, AgentManagerHandle, AgentRef, Envelope, SubagentInfo,
};
use makima_config::ToolKey;
use makima_protocol::acp::SESSION_REQUEST_PERMISSION;
use makima_protocol::method::{QUESTION, SESSION_SYNC, SUBSCRIBE};
use serde_json::{Value, from_str, json};
use test_case::test_case;

use super::asks::{AskSource, Asks};
use super::input_tests::{Lines, in_time, request};
use super::typed_client::{SessionNews, TypedClient};
use super::*;
use crate::test_support::hostless_handle;
use crate::{AnswerKey, SessionServices, SessionSource};

const SESSION: &str = "session";
const CALL: &str = "call";
const TOOL: &str = "bash";
const SCOPES: [&str; 2] = ["ls", "rm"];
const CHILD: &str = "research";
const LAPTOP: ClientId = ClientId(1);
const PHONE: ClientId = ClientId(2);
const LAPTOP_NAME: &str = "laptop";
const PHONE_NAME: &str = "phone";
const GUIDANCE: &str = "use rg instead";
const NOT_ASKED: &str = "expected an ask";
const STILL_WAITS: &str = "the agent still waits";
const GIVEN_UP: &str = "the agent gave it up";

/// The agents of one session, which clients come to and leave.
struct Session {
    root: AgentRef,
    pump: Arc<SessionEventPump>,
    stream: flume::Sender<Envelope>,
    router: AnswerRouter,
    _manager: AgentManagerHandle,
}

impl Session {
    fn new() -> Self {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root =
            smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
                .unwrap();
        let (stream, raw) = flume::unbounded();
        Self {
            root,
            pump: SessionEventPump::new(raw),
            stream,
            router: AnswerRouter::default(),
            _manager: manager,
        }
    }

    fn source(&self) -> SessionSource {
        SessionSource::new(self.root.clone(), &self.pump).with_services(SessionServices {
            answers: self.router.clone(),
            ..Default::default()
        })
    }

    fn open(&self, port: &LuaPort) -> TypedClient {
        in_time(port.open_for_test(SESSION.into(), self.source()))
            .unwrap()
            .into()
    }

    fn send(&self, event: AgentEvent, subagent: Option<SubagentInfo>) {
        self.stream
            .send(Envelope {
                event,
                subagent,
                identity: None,
            })
            .unwrap();
    }

    fn ask(&self, kind: Kind) -> PendingAnswer {
        let pending = self.router.register(self.root.id());
        self.send(kind.event(&pending), None);
        pending
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Permission,
    Question,
    Login,
}

impl Kind {
    fn event(self, pending: &PendingAnswer) -> AgentEvent {
        let ask = pending.key();
        match self {
            Self::Permission => AgentEvent::PermissionRequest {
                call: CALL.into(),
                ask,
                tool: ToolKey::native(TOOL),
                scopes: SCOPES.map(String::from).to_vec(),
                called: TOOL.into(),
                input: Arc::default(),
            },
            Self::Question => AgentEvent::Question {
                call: CALL.into(),
                ask,
                questions: questions(),
            },
            Self::Login => AgentEvent::AuthRequired { ask },
        }
    }

    fn answer(self) -> AskAnswer {
        match self {
            Self::Permission => AskAnswer::Permission(PermissionAnswer::AllowOnce),
            Self::Question => AskAnswer::Answers(answers()),
            Self::Login => AskAnswer::LoggedIn,
        }
    }

    fn payload(self) -> String {
        match self {
            Self::Permission => PermissionAnswer::AllowOnce.encode(),
            Self::Question => answers().to_string(),
            Self::Login => String::new(),
        }
    }
}

fn questions() -> Value {
    json!([{ "question": "Which?", "options": [{ "label": "a" }] }])
}

fn answers() -> Value {
    json!({ "answers": [["a"]] })
}

struct Host {
    port: LuaPort,
    _loopback: (Loopback, flume::Sender<UiAction>),
}

impl Host {
    fn new() -> Self {
        let (tx, _) = flume::unbounded();
        let events = hostless_handle(tx.clone(), tx);
        let (host, actions) = flume::unbounded();
        let loopback = Loopback::spawn(HostEnd {
            events,
            ..HostEnd::from(actions)
        })
        .unwrap();
        Self {
            port: loopback.port(),
            _loopback: (loopback, host),
        }
    }
}

fn next_ask(client: &TypedClient) -> AskNews {
    match in_time(client.next()).unwrap() {
        SessionNews::Ask(news) => news,
        SessionNews::Agent(envelope) => panic!("{NOT_ASKED}, got {:?}", envelope.event),
        SessionNews::Command(event) => panic!("{NOT_ASKED}, got {event:?}"),
        SessionNews::Resumed(_) => panic!("{NOT_ASKED}"),
    }
}

fn next_asked(client: &TypedClient) -> Asked {
    match next_ask(client) {
        AskNews::Asked(asked) => *asked,
        AskNews::Answered(answered) => panic!("{NOT_ASKED}, got {answered:?}"),
        AskNews::Withdrawn(key) => panic!("{NOT_ASKED}, {key:?} was withdrawn"),
    }
}

fn assert_key(shown: AnswerKey, pending: &PendingAnswer) {
    let key = pending.key();
    assert_eq!(
        (shown.agent_id, shown.ask_id),
        (key.agent_id(), key.ask_id())
    );
}

fn payload(pending: &PendingAnswer) -> String {
    in_time(pending.recv()).unwrap()
}

#[test_case(Kind::Permission; "permission")]
#[test_case(Kind::Question; "question")]
#[test_case(Kind::Login; "login")]
fn an_ask_reaches_the_client_and_its_answer_the_agent(kind: Kind) {
    let (host, session) = (Host::new(), Session::new());
    let client = session.open(&host.port);
    session.send(AgentEvent::Nudge, None);
    let pending = session.ask(kind);
    session.send(AgentEvent::QueueSettled, None);

    let first = in_time(client.next()).unwrap();
    assert!(
        matches!(first, SessionNews::Agent(envelope) if matches!(envelope.event, AgentEvent::Nudge)),
        "what came before the ask goes first"
    );
    let asked = loop {
        match in_time(client.next()).unwrap() {
            SessionNews::Ask(AskNews::Asked(asked)) => break asked,
            SessionNews::Agent(envelope) => {
                assert!(matches!(envelope.event, AgentEvent::QueueSettled));
            }
            SessionNews::Ask(_) | SessionNews::Command(_) | SessionNews::Resumed(_) => {
                panic!("{NOT_ASKED}")
            }
        }
    };
    assert_key(asked.key, &pending);
    assert!(asked.subagent.is_none());
    match (kind, asked.question) {
        (Kind::Permission, AskedFor::Permission { tool, scopes }) => {
            assert_eq!(tool, ToolKey::native(TOOL));
            assert_eq!(scopes, SCOPES);
        }
        (Kind::Question, AskedFor::Answers(asked)) => assert_eq!(asked, questions()),
        (Kind::Login, AskedFor::Login) => {}
        _ => panic!("{NOT_ASKED} of the same kind"),
    }
    client.answer(asked.key, kind.answer());
    assert_eq!(payload(&pending), kind.payload());
}

#[test]
fn every_permission_answer_crosses() {
    let (host, session) = (Host::new(), Session::new());
    let client = session.open(&host.port);
    for answer in [
        PermissionAnswer::AllowOnce,
        PermissionAnswer::AllowSession,
        PermissionAnswer::AllowAlwaysProject,
        PermissionAnswer::AllowAlwaysLocal,
        PermissionAnswer::AllowAlwaysGlobal,
        PermissionAnswer::Deny,
        PermissionAnswer::DenyWithGuidance(GUIDANCE.into()),
        PermissionAnswer::DenyAlwaysProject,
        PermissionAnswer::DenyAlwaysLocal,
        PermissionAnswer::DenyAlwaysGlobal,
    ] {
        let expected = answer.encode();
        let pending = session.ask(Kind::Permission);
        client.answer(next_asked(&client).key, AskAnswer::Permission(answer));
        assert_eq!(payload(&pending), expected);
    }
}

#[test_case(json!({ "answers": [["a"]] }); "single")]
#[test_case(json!({ "answers": [["a", "b"], []] }); "multi_and_skipped")]
#[test_case(json!({ "answers": [["typed\nby hand"]] }); "own_answer")]
#[test_case(json!({ "answers": [["a"]], "feedback": "not yet\nplan first" }); "feedback")]
#[test_case(json!({ "dismissed": true }); "dismissed")]
fn a_question_gets_the_answer_as_it_was_given(answer: Value) {
    let (host, session) = (Host::new(), Session::new());
    let client = session.open(&host.port);
    let pending = session.ask(Kind::Question);
    client.answer(next_asked(&client).key, AskAnswer::Answers(answer.clone()));
    assert_eq!(from_str::<Value>(&payload(&pending)).unwrap(), answer);
}

#[test]
fn an_ask_names_the_subagent_that_waits() {
    let (host, session) = (Host::new(), Session::new());
    let client = session.open(&host.port);
    let agent_id = AgentId::generate();
    let pending = session.router.register(agent_id);
    let info = SubagentInfo {
        agent_id,
        parent_agent_id: Some(session.root.id()),
        parent_tool_use_id: CALL.into(),
        name: CHILD.into(),
        prompt: None,
        model: None,
        opts: None,
    };
    session.send(Kind::Permission.event(&pending), Some(info));
    let subagent = next_asked(&client).subagent.unwrap();
    assert_eq!((subagent.agent_id, &*subagent.name), (agent_id, CHILD));
}

#[test]
fn an_ask_nobody_waits_for_is_withdrawn() {
    let (host, session) = (Host::new(), Session::new());
    let client = session.open(&host.port);
    let pending = session.ask(Kind::Permission);
    let shown = next_asked(&client).key;
    drop(pending);
    assert!(matches!(next_ask(&client), AskNews::Withdrawn(key) if key == shown));
    client.answer(shown, AskAnswer::Permission(PermissionAnswer::AllowOnce));

    let given_up = session.router.register(session.root.id());
    let event = Kind::Question.event(&given_up);
    drop(given_up);
    session.send(event, None);
    let pending = session.ask(Kind::Login);
    assert_key(next_asked(&client).key, &pending);
}

/// A client that comes is not asked what the agent gave up, also before the worker heard of that.
#[test]
fn an_ask_given_up_is_not_given_to_a_client_that_comes() {
    let (session, hub) = (Session::new(), Asks::default());
    let source = session.source();
    let watched = hub.follow(SESSION, AskSource::new(&source)).unwrap();
    let pending = session.ask(Kind::Permission);
    assert!(in_time(watched.next()));
    drop(pending);

    let outlet = hub.attach(LAPTOP, LAPTOP_NAME, SESSION, session.router.clone());
    assert!(outlet.try_next().is_none(), "{GIVEN_UP}");
}

/// The worker keeps what is open while nobody looks, as for a TUI that loads
/// its plugins again.
#[test_case(true, true; "asked_before_the_client_left")]
#[test_case(true, false; "asked_while_nobody_was_there")]
#[test_case(false, true; "taken_over_by_another_client")]
fn an_open_ask_waits_for_the_next_client(leaves: bool, asked_first: bool) {
    let (host, session) = (Host::new(), Session::new());
    let mut first = Some(session.open(&host.port));
    let pending = if asked_first {
        let pending = session.ask(Kind::Question);
        assert_key(next_asked(first.as_ref().unwrap()).key, &pending);
        pending
    } else {
        first = None;
        session.ask(Kind::Question)
    };
    if leaves {
        first = None;
    }
    let second = session.open(&host.port);
    let shown = next_asked(&second).key;
    assert_key(shown, &pending);
    if let Some(first) = first {
        first.answer(shown, AskAnswer::Answers(json!({ "dismissed": true })));
        host.port.sync().unwrap().recv().unwrap();
        assert!(pending.is_empty(), "the first client lost the session");
    }
    second.answer(shown, AskAnswer::Answers(answers()));
    assert_eq!(payload(&pending), answers().to_string());
}

#[test]
fn an_ask_that_a_client_cannot_show_stays_open() {
    let (host, session) = (Host::new(), Session::new());
    let first = session.open(&host.port);
    let pending = session.ask(Kind::Question);
    let shown = next_asked(&first).key;
    first.answer(shown, AskAnswer::Unshowable(NOT_ASKED.into()));
    first.answer(shown, AskAnswer::Answers(answers()));
    drop(first);
    let second = session.open(&host.port);
    assert!(pending.is_empty(), "{STILL_WAITS}");
    let shown = next_asked(&second).key;
    second.answer(shown, AskAnswer::Answers(answers()));
    assert_eq!(payload(&pending), answers().to_string());
}

/// Two clients of one worker.
struct Pair {
    session: Session,
    laptop: TypedClient,
    phone: TypedClient,
    _frontends: [Frontend; 2],
    _worker: (ServedWorker, flume::Sender<UiAction>),
}

impl Pair {
    fn new() -> Self {
        let session = Session::new();
        let (tx, _) = flume::unbounded();
        let (sessions, (host, actions)) = (SessionHost::default(), flume::unbounded());
        let end = HostEnd {
            events: hostless_handle(tx.clone(), tx),
            ..HostEnd::from(actions)
        };
        let worker = ServedWorker::start(end.with_sessions(sessions.clone())).unwrap();
        sessions.serve(SESSION.into(), session.source());
        let frontends = [LAPTOP_NAME, PHONE_NAME]
            .map(|name| Frontend::dial(worker.address().clone(), name, None).unwrap());
        let [laptop, phone] = frontends.each_ref().map(|frontend| {
            let port = frontend.port();
            TypedClient::from(smol::block_on(port.subscribe(SESSION.into())).unwrap())
        });
        Self {
            session,
            laptop,
            phone,
            _frontends: frontends,
            _worker: (worker, host),
        }
    }
}

#[test_case(Kind::Permission; "permission")]
#[test_case(Kind::Question; "question")]
#[test_case(Kind::Login; "login")]
fn the_first_client_to_answer_wins_and_the_other_hears_who_it_was(kind: Kind) {
    // Locals drop in reverse, so the worker goes last.
    let Pair {
        _worker,
        _frontends,
        phone,
        laptop,
        session,
    } = Pair::new();
    let pending = session.ask(kind);
    let shown = next_asked(&laptop).key;
    assert_eq!(next_asked(&phone).key, shown);
    phone.answer(shown, kind.answer());
    let AskNews::Answered(answered) = next_ask(&laptop) else {
        panic!("the laptop still shows it");
    };
    assert_eq!((answered.ask, &*answered.client), (shown, PHONE_NAME));
    laptop.answer(shown, kind.answer());
    assert_eq!(payload(&pending), kind.payload());
    phone.ask(phone.calls().sync()).unwrap();
    assert!(phone.is_empty(), "it knows that it answered");
}

/// The phone answers once the laptop's answer counted, before or after it heard of it.
#[test]
fn a_late_answer_changes_nothing_and_is_told() {
    // Locals drop in reverse, so the worker goes last.
    let Pair {
        _worker,
        _frontends,
        phone,
        laptop,
        session,
    } = Pair::new();
    let pending = session.ask(Kind::Permission);
    let shown = next_asked(&laptop).key;
    next_asked(&phone);
    let request = phone.request_of(shown).expect("the phone was asked");
    laptop.answer(shown, AskAnswer::Permission(PermissionAnswer::Deny));
    assert_eq!(payload(&pending), PermissionAnswer::Deny.encode());
    phone.answer_request(request, AskAnswer::Permission(PermissionAnswer::AllowOnce));
    phone.ask(phone.calls().sync()).unwrap();
    let AskNews::Answered(answered) = next_ask(&phone) else {
        panic!("the phone may think that the call runs");
    };
    assert_eq!((answered.ask, &*answered.client), (shown, LAPTOP_NAME));
    assert!(phone.is_empty(), "the late answer is told once");
    let next = session.ask(Kind::Permission);
    assert_key(next_asked(&phone).key, &next);
}

#[test]
fn a_withdrawn_ask_closes_on_every_client() {
    // Locals drop in reverse, so the worker goes last.
    let Pair {
        _worker,
        _frontends,
        phone,
        laptop,
        session,
    } = Pair::new();
    let pending = session.ask(Kind::Question);
    let shown = next_asked(&laptop).key;
    next_asked(&phone);
    drop(pending);
    for client in [&laptop, &phone] {
        assert!(matches!(next_ask(client), AskNews::Withdrawn(key) if key == shown));
    }
}

fn response(id: &Value, result: Value) -> String {
    json!({ "jsonrpc": "2.0", "id": id, "result": result }).to_string()
}

/// The next {method} request, with its id.
fn next_request(lines: &Lines, method: &str) -> (Value, Value) {
    loop {
        if let Message::Request(request) = lines.next() {
            assert_eq!(request.method, method);
            return (serde_json::to_value(&request.id).unwrap(), request.params);
        }
    }
}

fn selected(option: &str) -> Value {
    json!({ "outcome": { "outcome": "selected", "optionId": option } })
}

#[test_case(selected("allow_once"), PermissionAnswer::AllowOnce; "allow_once")]
#[test_case(selected("allow_always"), PermissionAnswer::AllowSession; "allow_always")]
#[test_case(selected("reject_once"), PermissionAnswer::Deny; "reject_once")]
#[test_case(selected("reject_always"), PermissionAnswer::DenyAlwaysProject; "reject_always")]
#[test_case(json!({ "outcome": { "outcome": "cancelled" } }), PermissionAnswer::Deny; "cancelled")]
#[test_case(
    json!({ "outcome": { "outcome": "selected", "optionId": "allow_once" }, "_meta": { "vendor": 1 } }),
    PermissionAnswer::AllowOnce;
    "foreign_meta"
)]
fn a_client_that_knows_only_acp_can_answer(result: Value, expected: PermissionAnswer) {
    let session = Session::new();
    let lines = Lines::follow(session.source());
    let pending = session.ask(Kind::Permission);
    let (id, params) = next_request(&lines, SESSION_REQUEST_PERMISSION);
    assert_eq!(params["sessionId"], SESSION);
    assert_eq!(params["toolCall"]["toolCallId"], CALL);
    let options: Vec<_> = params["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|option| option["optionId"].as_str().unwrap())
        .collect();
    assert_eq!(
        options,
        ["allow_once", "allow_always", "reject_once", "reject_always"]
    );
    lines.client.send(response(&id, result)).unwrap();
    assert_eq!(payload(&pending), expected.encode());
}

#[test_case(Kind::Permission, SESSION_REQUEST_PERMISSION, selected("maybe"); "unknown_option")]
#[test_case(Kind::Permission, SESSION_REQUEST_PERMISSION, Value::Null; "permission_without_outcome")]
#[test_case(Kind::Question, QUESTION, json!({}); "question_without_answer")]
#[test_case(Kind::Question, QUESTION, json!({ "answer": "a" }); "answer_that_is_no_object")]
fn an_answer_that_makes_no_sense_is_none(kind: Kind, method: &str, nonsense: Value) {
    let session = Session::new();
    let lines = Lines::follow(session.source());
    let pending = session.ask(kind);
    let (id, _) = next_request(&lines, method);
    lines.client.send(response(&id, nonsense)).unwrap();
    let sync = request(9, SESSION_SYNC, json!({ "session_id": SESSION }));
    lines.client.send(sync).unwrap();
    lines.answer();
    assert!(pending.is_empty(), "{STILL_WAITS}");
    assert!(session.router.is_pending(&pending.key()));
}

#[test]
fn an_open_ask_keeps_a_worker_alive_that_lost_its_client_and_its_host() {
    let session = Session::new();
    let (host, actions) = flume::unbounded::<UiAction>();
    let (client, from_client) = flume::unbounded();
    let (to_client, lines) = flume::unbounded();
    let pending = session.ask(Kind::Question);
    let sessions = SessionHost::default();
    sessions.serve(SESSION.into(), session.source());
    client
        .send(request(1, SUBSCRIBE, json!({ "session_id": SESSION })))
        .unwrap();
    let end = HostEnd::from(actions).with_sessions(sessions);
    let mut worker = Box::pin(Worker::with_lines(end, from_client, to_client).serve());
    in_time(or(
        async {
            (&mut worker).await;
            panic!("the worker stopped");
        },
        async {
            while let Ok(line) = lines.recv_async().await {
                if matches!(Message::decode(&line).unwrap(), Message::Request(_)) {
                    return;
                }
            }
            panic!("{NOT_ASKED}");
        },
    ));
    drop((client, host));
    assert!(
        smol::block_on(poll_once(&mut worker)).is_none(),
        "{STILL_WAITS}"
    );
    drop(pending);
    in_time(worker);
}

/// What a command asks is for the client that ran it.
#[test]
fn a_command_is_answered_by_the_client_it_asked_alone() {
    let hub = Asks::default();
    let router = AnswerRouter::default();
    let [asked, _other] = [(LAPTOP, LAPTOP_NAME), (PHONE, PHONE_NAME)]
        .map(|(client, name)| hub.attach(client, name, SESSION, router.clone()));
    let (reply, answered) = flume::bounded(1);
    let request = asked.expect(reply);
    let refusal = |text: &str| {
        let error = RpcError::new(METHOD_NOT_FOUND, text);
        Response::error(Some(request.clone()), error)
    };

    hub.respond(PHONE, refusal(PHONE_NAME));
    assert!(answered.is_empty());
    hub.respond(LAPTOP, refusal(LAPTOP_NAME));

    let error = answered.try_recv().unwrap().unwrap_err();
    assert!(error.to_string().contains(LAPTOP_NAME), "{error}");
}
