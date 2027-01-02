//! The protocol over its real socket: who gets in, what a broken, slow or
//! vanishing client costs the others, and what a client has again once it is
//! back.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{fs, thread};

use flume::{RecvTimeoutError, SendTimeoutError};
use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::{AnswerRouter, PendingAnswer, SessionEventPump};
use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{
    AgentEvent, AgentId, AgentLimits, AgentManagerHandle, AgentRef, Envelope, Post, SharedBuf,
    SnapshotLine, ToolDoneEvent,
};
use makima_config::ToolKey;
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelId};
use makima_protocol::acp::{PromptWhen, SESSION_REQUEST_PERMISSION};
use makima_protocol::hello::{
    HELLO_REQUIRED_CODE, MAX_HELLO_BYTES, PROTOCOL_VERSION, UNSUPPORTED_PROTOCOL_VERSION_CODE,
    WRONG_TOKEN_CODE, WorkerToken,
};
use makima_protocol::method::{
    HELLO, JOURNAL_START, SESSION_OPEN, SUBSCRIBE, SYNC, UI_ACTION, WIN_COMMAND, WIN_OPEN,
};
use makima_protocol::rpc::{INVALID_PARAMS, INVALID_REQUEST, Notification, PARSE_ERROR};
use makima_protocol::session::{CloseReason, OpenParams, OpenReason, OpenSession};
use makima_providers::ModelTier;
use makima_storage::session_lock;
use serde_json::{Value, json, to_value};
use tempfile::TempDir;
use test_case::test_case;

use super::client::TOO_LARGE;
use super::typed_client::{SessionNews, TypedClient};
use super::*;
use crate::api::util::picker::{PickerConfig, PickerResult};
use crate::bundle::BUNDLE;
use crate::session_host::tests::{Fixture, hold_next_claim};
use crate::test_support::{HANG_GUARD, block_on_bounded, hostless_handle, poll_until};
use crate::{
    BuiltinAction, FloatConfig, NoticeLevel, SessionServices, SessionSource, TurnStatus,
    WinCommand, WinEvent, WinView,
};

const LAPTOP: &str = "laptop";
const BEFORE: &str = "as it was";
const AFTER: &str = "as the user wants it";
const PHONE: &str = "phone";
const SESSION: &str = "session";
const CALL: &str = "call";
const TOOL: &str = "bash";
const PROMPT: &str = "go on";
const SMALL_FRAME: usize = 1 << 10;
const SMALL_QUEUE: usize = 4 << 20;
const BIG_NOTICE: usize = 1 << 20;
const SHORT: Duration = Duration::from_millis(200);
/// Bytes per second.
const SLOW_LINK: usize = 128 << 10;
/// Takes a slow link about four times [`SLOW_SILENCE`].
const LONG_TEXT: usize = 200 << 10;
const SLOW_SILENCE: Duration = Duration::from_millis(400);
const CLOSED: &str = "nobody is at the other end";
const POSTED: &str = "in the journal";
const STILL_OPEN: &str = "the worker keeps the connection";

/// A host that does nothing by itself, behind a socket.
struct Served {
    host: flume::Sender<UiAction>,
    worker: ServedWorker,
}

impl Served {
    fn new() -> Self {
        Self::within(WireLimits::default())
    }

    fn within(limits: WireLimits) -> Self {
        let (tx, _) = flume::unbounded();
        let (host, actions) = flume::unbounded();
        let end = HostEnd {
            events: hostless_handle(tx.clone(), tx),
            ..HostEnd::from(actions)
        };
        Self::serving(host, end, limits)
    }

    fn serving(host: flume::Sender<UiAction>, end: HostEnd, limits: WireLimits) -> Self {
        let worker = ServedWorker::start_within(end, limits).unwrap();
        Self { host, worker }
    }

    fn address(&self) -> WorkerAddress {
        self.worker.address().clone()
    }

    fn connect(&self, name: &str) -> Frontend {
        Frontend::connect(self.address(), name, None).unwrap()
    }

    fn notice(&self, text: String) {
        let level = NoticeLevel::Info;
        self.host.send(UiAction::Notice { text, level }).unwrap();
    }
}

/// A client whose bytes the test sends and reads itself.
struct Raw {
    stream: TcpStream,
    lines: BufReader<TcpStream>,
}

impl Raw {
    fn dial(port: u16) -> Self {
        let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
        stream.set_read_timeout(Some(HANG_GUARD)).unwrap();
        let lines = BufReader::new(stream.try_clone().unwrap());
        Self { stream, lines }
    }

    fn welcomed(address: &WorkerAddress) -> Self {
        let mut raw = Self::dial(address.port);
        raw.send(hello(&address.token.0, PROTOCOL_VERSION).as_bytes());
        assert_eq!(
            raw.answer(0)["result"]["protocol_version"],
            PROTOCOL_VERSION
        );
        raw
    }

    /// The daemon that the worker belongs to.
    fn owner(address: &WorkerAddress) -> Self {
        let mut raw = Self::dial(address.port);
        let hello = json!({
            "protocol_version": PROTOCOL_VERSION,
            "token": address.token,
            "client": "daemon",
            "owner": true,
        });
        raw.request(0, HELLO, hello);
        raw.answer(0);
        raw
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
        self.stream.write_all(b"\n").unwrap();
    }

    fn request(&mut self, id: i64, method: &str, params: Value) {
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.send(request.to_string().as_bytes());
    }

    /// `None` once the worker hung up.
    fn next(&mut self) -> Option<Value> {
        let mut line = String::new();
        match self.lines.read_line(&mut line) {
            Ok(0) => None,
            Ok(_) => Some(serde_json::from_str(&line).unwrap()),
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => None,
            Err(error) => panic!("{STILL_OPEN}: {error}"),
        }
    }

    fn answer(&mut self, id: i64) -> Value {
        loop {
            let message = self.next().expect("an answer");
            if message["id"] == id {
                return message;
            }
        }
    }

    /// The codes of the errors that belong to no request until the worker hung
    /// up.
    fn refusals(mut self) -> Vec<i64> {
        let mut codes = Vec::new();
        while let Some(message) = self.next() {
            if message["id"].is_null()
                && let Some(code) = message["error"]["code"].as_i64()
            {
                codes.push(code);
            }
        }
        codes
    }
}

fn hello(token: &str, version: u32) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 0,
        "method": HELLO,
        "params": { "protocol_version": version, "token": token, "client": PHONE },
    })
    .to_string()
}

/// A line between a client and its worker that can be cut.
pub(super) struct Cable {
    port: u16,
    plugged: Arc<AtomicBool>,
    /// How often something from the client got lost, while that is set.
    losing: Arc<Mutex<Option<usize>>>,
    /// It brings [`SLOW_LINK`] each way.
    slow: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
}

impl Cable {
    pub(super) fn to(worker: u16) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let cable = Self {
            port: listener.local_addr().unwrap().port(),
            plugged: Arc::new(AtomicBool::new(true)),
            losing: Arc::default(),
            slow: Arc::default(),
            streams: Arc::default(),
        };
        let (plugged, streams) = (Arc::clone(&cable.plugged), Arc::clone(&cable.streams));
        let losing = Arc::clone(&cable.losing);
        let slow = Arc::clone(&cable.slow);
        thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.unwrap();
                let mut streams = streams.lock_unpoisoned();
                if !plugged.load(Ordering::Acquire) {
                    continue;
                }
                let worker = TcpStream::connect((Ipv4Addr::LOCALHOST, worker)).unwrap();
                let mut sent = client.try_clone().unwrap();
                let mut to_worker = worker.try_clone().unwrap();
                let losing = Arc::clone(&losing);
                let mut up = Pacer::new(&slow);
                thread::spawn(move || {
                    let mut bytes = [0; SMALL_FRAME];
                    while let Ok(read @ 1..) = up.read(&mut sent, &mut bytes) {
                        if let Some(lost) = &mut *losing.lock_unpoisoned() {
                            *lost += 1;
                        } else if to_worker.write_all(&bytes[..read]).is_err() {
                            break;
                        }
                    }
                    let _ = to_worker.shutdown(Shutdown::Write);
                });
                let mut told = worker.try_clone().unwrap();
                let mut to_client = client.try_clone().unwrap();
                let mut down = Pacer::new(&slow);
                thread::spawn(move || {
                    let mut bytes = [0; SMALL_FRAME];
                    while let Ok(read @ 1..) = down.read(&mut told, &mut bytes) {
                        if to_client.write_all(&bytes[..read]).is_err() {
                            break;
                        }
                    }
                    let _ = to_client.shutdown(Shutdown::Write);
                });
                streams.extend([client, worker]);
            }
        });
        cable
    }

    /// Loses whatever the client sends from now on, until the line is cut.
    fn lose(&self) {
        *self.losing.lock_unpoisoned() = Some(0);
    }

    fn wait_until_lost(&self) {
        poll_until("something to get lost", || {
            self.losing.lock_unpoisoned().filter(|lost| *lost > 0)
        });
    }

    pub(super) fn cut(&self) {
        let mut streams = self.streams.lock_unpoisoned();
        self.plugged.store(false, Ordering::Release);
        for stream in streams.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
        *self.losing.lock_unpoisoned() = None;
    }

    pub(super) fn plug_in(&self) {
        self.plugged.store(true, Ordering::Release);
    }

    pub(super) fn connect(&self, worker: &WorkerAddress, name: &str) -> Frontend {
        let address = WorkerAddress {
            port: self.port,
            token: worker.token.clone(),
        };
        Frontend::connect(address, name, None).unwrap()
    }
}

/// Between a client and its worker. Holds back the first answer after a journal began, until the
/// test passes or cuts it.
struct Valve {
    port: u16,
    passes: flume::Sender<bool>,
}

impl Valve {
    fn to(worker: u16) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (passes, passed) = flume::bounded(1);
        thread::spawn(move || {
            let (client, _) = listener.accept().unwrap();
            // A client that dials again finds nobody.
            thread::spawn(move || listener.incoming().for_each(drop));
            let worker = TcpStream::connect((Ipv4Addr::LOCALHOST, worker)).unwrap();
            let (mut sent, mut to_worker) =
                (client.try_clone().unwrap(), worker.try_clone().unwrap());
            thread::spawn(move || io::copy(&mut sent, &mut to_worker));
            let mut to_client = client.try_clone().unwrap();
            let mut told = BufReader::new(worker.try_clone().unwrap());
            let (mut has_begun, mut line) = (false, String::new());
            while told.read_line(&mut line).is_ok_and(|read| read > 0) {
                let message: Value = serde_json::from_str(&line).unwrap();
                if has_begun && message.get("method").is_none() {
                    has_begun = false;
                    if !passed.recv().unwrap_or(false) {
                        break;
                    }
                }
                has_begun |= message["method"] == JOURNAL_START;
                to_client.write_all(line.as_bytes()).unwrap();
                line.clear();
            }
            let _ = client.shutdown(Shutdown::Both);
            let _ = worker.shutdown(Shutdown::Both);
        });
        Self { port, passes }
    }

    fn connect(&self, worker: &WorkerAddress) -> Frontend {
        let address = WorkerAddress {
            port: self.port,
            token: worker.token.clone(),
        };
        Frontend::connect(address, PHONE, None).unwrap()
    }

    /// With what the worker says from then on, or without the connection.
    fn goes_on(&self, passes: bool) {
        self.passes.send(passes).unwrap();
    }
}

/// Brings one direction of a [`Cable`] as fast as its link is.
struct Pacer {
    slow: Arc<AtomicBool>,
    /// When the link has brought all that was read. A sleep that takes too long, as on
    /// a busy machine, is made up for and does not make the link slower.
    brought: Instant,
}

impl Pacer {
    fn new(slow: &Arc<AtomicBool>) -> Self {
        Self {
            slow: Arc::clone(slow),
            brought: Instant::now(),
        }
    }

    fn read(&mut self, from: &mut TcpStream, bytes: &mut [u8]) -> io::Result<usize> {
        let asked = Instant::now();
        let read = from.read(bytes)?;
        if self.slow.load(Ordering::Acquire) {
            let takes = Duration::from_secs(1) * read as u32 / SLOW_LINK as u32;
            self.brought += asked.elapsed() + takes;
            thread::sleep(self.brought.saturating_duration_since(Instant::now()));
        } else {
            self.brought = Instant::now();
        }
        Ok(read)
    }
}

/// Leads to a worker, as the daemon does, and counts how often its client tried.
struct Tunnel {
    address: Mutex<WorkerAddress>,
    dials: AtomicUsize,
}

impl Tunnel {
    fn to(address: WorkerAddress) -> Arc<Self> {
        Arc::new(Self {
            address: Mutex::new(address),
            dials: AtomicUsize::new(0),
        })
    }

    fn through(cable: &Cable, worker: &WorkerAddress) -> Arc<Self> {
        Self::to(WorkerAddress {
            port: cable.port,
            token: worker.token.clone(),
        })
    }

    /// From now on it leads to another worker, as after the first one was replaced.
    fn lead_to(&self, worker: WorkerAddress) {
        *self.address.lock_unpoisoned() = worker;
    }

    fn dials(&self) -> usize {
        self.dials.load(Ordering::Acquire)
    }

    /// A client only dials again once it gave up the connection before.
    fn wait_dialed(&self, before: usize) {
        poll_until("the client to dial again", || {
            (self.dials() > before).then_some(())
        });
    }
}

impl Passage for Tunnel {
    fn open(&self) -> Result<(BufReader<TcpStream>, TcpStream), String> {
        self.dials.fetch_add(1, Ordering::AcqRel);
        let address = self.address.lock_unpoisoned().clone();
        let told = |error: io::Error| error.to_string();
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, address.port)).map_err(told)?;
        // The hello may get lost too.
        stream.set_read_timeout(Some(SHORT)).map_err(told)?;
        let mut lines = BufReader::new(stream.try_clone().map_err(told)?);
        let hello = hello(&address.token.0, PROTOCOL_VERSION) + "\n";
        stream.write_all(hello.as_bytes()).map_err(told)?;
        let mut answer = String::new();
        if lines.read_line(&mut answer).map_err(told)? == 0 {
            return Err(CLOSED.into());
        }
        Ok((lines, stream))
    }
}

/// Whatever happened in the session meanwhile is there after this.
fn wait_back(client: &TypedClient) {
    poll_until("the session goes on", || {
        client.sync().recv_timeout(HANG_GUARD).ok()
    });
}

fn next_notice(frontend: &Frontend) -> String {
    match frontend.actions().recv_timeout(HANG_GUARD).unwrap() {
        UiAction::Notice { text, .. } => text,
        _ => panic!("expected a notice"),
    }
}

/// The worker is done with whatever {frontend} sent.
fn settle(frontend: &Frontend) {
    let synced = frontend.port().sync().unwrap();
    synced.recv_timeout(HANG_GUARD).unwrap();
}

#[test_case(|_| hello("", PROTOCOL_VERSION), WRONG_TOKEN_CODE ; "no_token")]
#[test_case(|token| hello(&token[1..], PROTOCOL_VERSION), WRONG_TOKEN_CODE ; "part_of_the_token")]
#[test_case(|_| hello("x", PROTOCOL_VERSION + 1), WRONG_TOKEN_CODE ; "a_stranger_learns_no_version")]
#[test_case(|token| hello(token, PROTOCOL_VERSION + 1), UNSUPPORTED_PROTOCOL_VERSION_CODE ; "another_version")]
#[test_case(|_| json!({ "jsonrpc": "2.0", "id": 0, "method": SYNC }).to_string(), HELLO_REQUIRED_CODE ; "another_request_first")]
#[test_case(|_| "GET / HTTP/1.1".into(), HELLO_REQUIRED_CODE ; "another_protocol")]
#[test_case(|_| "x".repeat(MAX_HELLO_BYTES + 1), HELLO_REQUIRED_CODE ; "endless")]
fn only_a_hello_with_the_token_lets_a_client_in(first: fn(&str) -> String, code: i64) {
    let served = Served::new();
    let address = served.address();
    let mut stranger = Raw::dial(address.port);

    stranger.send(first(&address.token.0).as_bytes());

    let refusal = stranger.next().unwrap();
    assert_eq!(refusal["error"]["code"], code);
    assert!(!refusal.to_string().contains(&address.token.0));
    assert_eq!(stranger.next(), None, "{STILL_OPEN}");
    // A stranger costs the others nothing.
    let friend = served.connect(LAPTOP);
    served.notice(PROMPT.into());
    assert_eq!(next_notice(&friend), PROMPT);
}

#[test]
fn a_refused_frontend_does_not_try_again() {
    let served = Served::new();
    let address = WorkerAddress {
        token: WorkerToken("guess".into()),
        ..served.address()
    };
    let error = Frontend::connect(address, PHONE, None).err().unwrap();
    assert!(error.to_string().contains("wrong worker token"), "{error}");
}

#[test]
fn an_address_shows_no_token() {
    let address = Served::new().address();
    assert!(!format!("{address:?}").contains(&address.token.0));
}

#[test]
fn a_peer_that_says_nothing_is_dropped_and_blocks_nobody_for_long() {
    let limits = WireLimits {
        hello_timeout: SHORT,
        unwelcomed: 1,
        ..WireLimits::default()
    };
    let served = Served::within(limits);
    let port = served.address().port;
    let mut silent = Raw::dial(port);
    let mut turned_away = Raw::dial(port);

    assert_eq!(turned_away.next(), None, "{STILL_OPEN}");
    assert_eq!(silent.next(), None, "{STILL_OPEN}");
    // Its place is free only a moment after it was hung up on.
    poll_until("a free place", || {
        Frontend::connect(served.address(), LAPTOP, None).ok()
    });
}

#[test_case(b"{ not json", PARSE_ERROR ; "not_json")]
#[test_case(b"[1, 2]", PARSE_ERROR ; "not_a_message")]
#[test_case(&[0xff, 0xfe], INVALID_REQUEST ; "not_text")]
#[test_case(&[b'x'; SMALL_FRAME + 1], INVALID_REQUEST ; "too_long")]
fn a_broken_frame_ends_only_its_own_connection(frame: &[u8], code: i64) {
    let limits = WireLimits {
        frame_bytes: SMALL_FRAME,
        ..WireLimits::default()
    };
    let served = Served::within(limits);
    let friend = served.connect(LAPTOP);
    let mut broken = Raw::welcomed(&served.address());

    broken.send(frame);

    assert_eq!(broken.refusals(), [code]);
    served.notice(PROMPT.into());
    assert_eq!(next_notice(&friend), PROMPT);
}

/// A client of another version may ask for more than this worker knows.
#[test]
fn a_message_that_makes_no_sense_is_refused_and_the_client_stays() {
    let served = Served::new();
    let mut client = Raw::welcomed(&served.address());
    client.request(1, "_makima/from/tomorrow", Value::Null);
    client.request(2, SUBSCRIBE, json!({ "session_id": 7 }));
    client.request(3, SYNC, Value::Null);
    assert_eq!(client.answer(1)["error"]["code"], METHOD_NOT_FOUND);
    assert_eq!(client.answer(2)["error"]["code"], INVALID_PARAMS);
    assert!(client.answer(3)["error"].is_null());
}

/// What waits for a client that reads nothing is bounded in size and in time.
#[test_case(WireLimits { queue_bytes: SMALL_QUEUE, stall_timeout: HANG_GUARD * 4, linger: SHORT, ..WireLimits::default() } ; "too_much_waits")]
#[test_case(WireLimits { stall_timeout: SHORT, linger: SHORT, ..WireLimits::default() } ; "for_too_long")]
fn a_client_that_does_not_read_is_dropped_and_slows_nobody(limits: WireLimits) {
    /// More than the sockets of a connection keep by themselves.
    const NOTICES: usize = 32;
    let served = Served::within(limits);
    let friend = served.connect(LAPTOP);
    let mut slow = Raw::welcomed(&served.address());
    let sent: Vec<String> = (0..NOTICES)
        .map(|index| format!("{index}{}", "x".repeat(BIG_NOTICE)))
        .collect();

    for notice in &sent {
        served.notice(notice.clone());
        assert!(next_notice(&friend) == *notice, "the friend gets them all");
    }

    let ping = json!({ "jsonrpc": "2.0", "method": "ping" }).to_string() + "\n";
    poll_until("the worker to hang up", || {
        slow.stream.write_all(ping.as_bytes()).err()
    });
    let mut got = Vec::new();
    let _ = slow.lines.read_to_end(&mut got);
    assert!(got.len() < NOTICES * BIG_NOTICE, "{STILL_OPEN}");
    settle(&friend);
}

/// The agents of one session that a fixture drives.
struct Agents {
    root: AgentRef,
    pump: Arc<SessionEventPump>,
    stream: flume::Sender<Envelope>,
    router: AnswerRouter,
    _manager: AgentManagerHandle,
}

impl Agents {
    fn served() -> (Self, Served) {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root =
            block_on_bounded(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
                .unwrap();
        let (stream, raw) = flume::unbounded();
        let agents = Self {
            root,
            pump: SessionEventPump::new(raw),
            stream,
            router: AnswerRouter::default(),
            _manager: manager,
        };
        let sessions = SessionHost::default();
        sessions.serve(SESSION.into(), agents.source());
        let (tx, _) = flume::unbounded();
        let (host, actions) = flume::unbounded();
        let end = HostEnd {
            events: hostless_handle(tx.clone(), tx),
            ..HostEnd::from(actions)
        };
        let end = end.with_sessions(sessions);
        (agents, Served::serving(host, end, WireLimits::default()))
    }

    fn source(&self) -> SessionSource {
        SessionSource::new(self.root.clone(), &self.pump).with_services(SessionServices {
            answers: self.router.clone(),
            ..Default::default()
        })
    }

    fn send(&self, event: AgentEvent) {
        self.stream
            .send(Envelope {
                event,
                subagent: None,
                identity: None,
            })
            .unwrap();
    }

    fn ask(&self) -> PendingAnswer {
        let pending = self.router.register(self.root.id());
        self.send(AgentEvent::PermissionRequest {
            call: CALL.into(),
            ask: pending.key(),
            tool: ToolKey::native(TOOL),
            scopes: Vec::new(),
            called: TOOL.into(),
            input: Arc::default(),
        });
        pending
    }
}

fn follow(frontend: &Frontend, session: &str) -> TypedClient {
    block_on_bounded(frontend.port().subscribe(session.to_owned()))
        .unwrap()
        .into()
}

fn next_ask(client: &TypedClient) -> AskNews {
    loop {
        match block_on_bounded(client.next()).expect("the session goes on") {
            SessionNews::Ask(news) => return news,
            SessionNews::Resumed(_) => {}
            _ => panic!("expected an ask"),
        }
    }
}

fn next_asked(client: &TypedClient) -> Asked {
    let AskNews::Asked(asked) = next_ask(client) else {
        panic!("expected a new ask");
    };
    *asked
}

fn allow() -> AskAnswer {
    AskAnswer::Permission(PermissionAnswer::AllowOnce)
}

fn assert_allowed(pending: &PendingAnswer) {
    let answer = block_on_bounded(pending.recv()).unwrap();
    assert_eq!(answer, PermissionAnswer::AllowOnce.encode());
}

#[test]
fn two_clients_of_a_session_hear_the_same_and_one_answer_counts() {
    let (agents, served) = Agents::served();
    let (laptop, phone) = (served.connect(LAPTOP), served.connect(PHONE));
    let clients = [&laptop, &phone].map(|frontend| follow(frontend, SESSION));

    agents.send(AgentEvent::Nudge);
    for client in &clients {
        let news = block_on_bounded(client.next()).unwrap();
        assert!(
            matches!(news, SessionNews::Agent(event) if matches!(event.event, AgentEvent::Nudge))
        );
    }
    let pending = agents.ask();
    let [on_laptop, on_phone] = clients.each_ref().map(next_asked);
    assert_eq!(on_laptop.key, on_phone.key);
    clients[1].answer(on_phone.key, allow());

    assert_allowed(&pending);
    let AskNews::Answered(answered) = next_ask(&clients[0]) else {
        panic!("the laptop hears who was faster");
    };
    assert_eq!((answered.ask, &*answered.client), (on_laptop.key, PHONE));
    clients[0].answer(on_laptop.key, AskAnswer::Permission(PermissionAnswer::Deny));
    settle(&laptop);
    settle(&phone);
    assert!(clients.iter().all(TypedClient::is_empty));
}

#[test_case(true ; "while_another_one_looks")]
#[test_case(false ; "alone")]
fn an_ask_outlives_the_client_that_was_killed_over_it(others: bool) {
    let (agents, served) = Agents::served();
    let before = others.then(|| served.connect(LAPTOP));
    let before = before.map(|laptop| (follow(&laptop, SESSION), laptop));
    let mut killed = Raw::welcomed(&served.address());
    killed.request(1, SUBSCRIBE, json!({ "session_id": SESSION }));
    let pending = agents.ask();
    while killed.next().unwrap()["method"] != SESSION_REQUEST_PERMISSION {}

    drop(killed);

    let (client, _frontend) = before.unwrap_or_else(|| {
        let laptop = served.connect(LAPTOP);
        (follow(&laptop, SESSION), laptop)
    });
    client.answer(next_asked(&client).key, allow());
    assert_allowed(&pending);
}

/// The user answers while the line is cut, or the answer is on its way then.
/// The agent gets it, and the user is not asked twice.
#[test_case(true ; "on_its_way")]
#[test_case(false ; "while_it_is_cut")]
fn an_answer_counts_although_the_connection_was_lost(on_its_way: bool) {
    let (agents, served) = Agents::served();
    let address = served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    let client = follow(&phone, SESSION);
    let laptop = served.connect(LAPTOP);
    let witness = follow(&laptop, SESSION);
    let pending = agents.ask();
    let asked = next_asked(&client);
    let withdrawn = agents.ask();
    let gone = next_asked(&client);

    if on_its_way {
        cable.lose();
        client.answer(asked.key, allow());
        cable.wait_until_lost();
    }
    cable.cut();
    drop(withdrawn);
    // The worker notices that in its own time. Before it does, it would ask the
    // phone again, which then hears of the withdrawal only after it resumed.
    while !matches!(next_ask(&witness), AskNews::Withdrawn(key) if key == gone.key) {}
    if !on_its_way {
        client.answer(asked.key, allow());
    }
    cable.plug_in();

    let answer = block_on_bounded(client.hears_until(pending.recv())).unwrap();
    assert_eq!(answer, PermissionAnswer::AllowOnce.encode());
    assert!(matches!(next_ask(&client), AskNews::Withdrawn(key) if key == gone.key));
    let resumed = block_on_bounded(client.next()).unwrap();
    assert!(matches!(resumed, SessionNews::Resumed(_)));
    settle(&phone);
    assert!(client.is_empty(), "nothing is asked again");
}

/// The start of a call is long over by then, and its buffer was given only once.
#[test_case(true ; "that_comes_back")]
#[test_case(false ; "that_comes_later")]
fn a_client_sees_what_a_running_call_prints(comes_back: bool) {
    const OVER: &str = "over";
    let (agents, served) = Agents::served();
    let address = served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    let client = follow(&phone, SESSION);
    let next_buffer = |client: &TypedClient| loop {
        match block_on_bounded(client.next()).expect("the session goes on") {
            SessionNews::Agent(envelope) => match envelope.event {
                AgentEvent::LiveToolBuf { call, body } => return (call.id, body),
                AgentEvent::ToolPending { .. } | AgentEvent::ToolDone(_) => {}
                _ => panic!("expected a buffer"),
            },
            _ => panic!("expected a buffer"),
        }
    };
    let [running, _] = [CALL, OVER].map(|id| {
        let body = Arc::new(SharedBuf::new());
        body.append(line("first"));
        let sent = Arc::clone(&body);
        agents.send(AgentEvent::ToolPending {
            call: id.into(),
            name: TOOL.into(),
        });
        agents.send(AgentEvent::LiveToolBuf {
            call: id.into(),
            body: sent,
        });
        assert_eq!(next_buffer(&client).0, id);
        body
    });
    agents.send(AgentEvent::ToolDone(Box::new(ToolDoneEvent::error(
        OVER, "",
    ))));
    let over = block_on_bounded(client.next()).unwrap();
    assert!(
        matches!(over, SessionNews::Agent(event) if matches!(event.event, AgentEvent::ToolDone(_)))
    );

    let laptop;
    let (client, shown) = if comes_back {
        cable.cut();
        running.append(line("second"));
        cable.plug_in();
        let again = next_buffer(&client);
        // What came before that is drawn over, with what runs.
        let Some(SessionNews::Resumed(calls)) = block_on_bounded(client.next()) else {
            panic!("the session goes on");
        };
        assert!(calls.get(OVER).is_none());
        let shown = calls.get(CALL).and_then(|call| call.view.body.clone());
        assert!(Arc::ptr_eq(shown.as_ref().unwrap(), &again.1));
        (client, again)
    } else {
        running.append(line("second"));
        laptop = served.connect(LAPTOP);
        let client = follow(&laptop, SESSION);
        let shown = next_buffer(&client);
        (client, shown)
    };
    let (id, shown) = shown;
    assert_eq!(id, CALL);
    wait_for_print(&client, &shown, "second");
    running.append(line("third"));
    wait_for_print(&client, &shown, "third");
    client.sync().recv_timeout(HANG_GUARD).unwrap();
    assert!(
        client.is_empty(),
        "a call that is over does not begin again"
    );
}

/// A worker with real sessions.
struct Sessions {
    served: Served,
    worker: Fixture,
}

impl Sessions {
    fn new() -> Self {
        let worker = Fixture::new();
        let end = HostEnd::from(&worker.plugins).with_sessions(worker.host.clone());
        let (host, _) = flume::unbounded();
        Self {
            served: Served::serving(host, end, WireLimits::default()),
            worker,
        }
    }

    fn open(&self, frontend: &Frontend) -> MakimaId {
        let opened = frontend.port().open_session(new_session());
        block_on_bounded(opened).unwrap().session_id
    }

    /// Saves something that shows when it is lost or doubled.
    fn post(&self, id: MakimaId, text: &str) {
        self.worker.live(id, |runtime| {
            let (manager, root) = runtime.manager_and_root();
            let post = Post {
                text: text.into(),
                level: Default::default(),
                agent: None,
            };
            manager.journal().record_post(root, post);
        });
    }

    fn is_free(&self, id: MakimaId) -> bool {
        session_lock::claim(&self.worker.storage, &id)
            .unwrap()
            .is_some()
    }
}

fn new_session() -> OpenParams {
    OpenParams {
        session: OpenSession::New {
            model: None,
            id: None,
        },
        reason: OpenReason::Tab,
        in_place_of: None,
        beside: None,
        previous: None,
    }
}

fn posts(client: &TypedClient) -> Vec<String> {
    let projection = client.projection().unwrap();
    projection
        .posts
        .iter()
        .map(|post| post.post.text.clone())
        .collect()
}

/// An editor for a file with [`BEFORE`] that a client has open.
struct OpenedEditor {
    _dir: TempDir,
    file: PathBuf,
    copy: PathBuf,
    held: Option<Arc<EditorCopy>>,
    done: flume::Sender<i32>,
    reply: flume::Receiver<i32>,
}

impl OpenedEditor {
    fn new(served: &Served, client: &Frontend) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("plan.md");
        fs::write(&file, BEFORE).unwrap();
        let (reply_tx, reply) = flume::bounded(1);
        let open = UiAction::OpenEditor {
            target: None,
            path: file.clone(),
            reply_tx,
        };
        served.host.send(open).unwrap();
        let UiAction::EditCopy {
            path,
            copy,
            reply_tx,
            ..
        } = client.actions().recv_timeout(HANG_GUARD).unwrap()
        else {
            panic!("expected an editor");
        };
        Self {
            _dir: dir,
            file,
            copy: path,
            held: copy,
            done: reply_tx,
            reply,
        }
    }

    /// The user saves and closes the editor.
    fn close(&mut self) {
        fs::write(&self.copy, AFTER).unwrap();
        self.done.send(0).unwrap();
        self.held = None;
    }
}

/// Like `code` without `--wait`.
#[test]
fn what_is_written_after_the_editor_returned_is_saved() {
    let served = Served::new();
    let client = served.connect(LAPTOP);
    let mut editor = OpenedEditor::new(&served, &client);
    editor.done.send(0).unwrap();
    editor.held = None;
    assert_eq!(editor.reply.recv_timeout(HANG_GUARD), Ok(0));
    for text in [AFTER, "and once more"] {
        fs::write(&editor.copy, text).unwrap();
        poll_until("the text to be in the file", || {
            (fs::read_to_string(&editor.file).unwrap() == text).then_some(())
        });
    }
    poll_until("the client to hear that it is saved", || {
        unsaved_edits().is_empty().then_some(())
    });
    let told: Vec<_> = client.actions().try_iter().collect();
    let is_about_it = |action: &UiAction| matches!(action, UiAction::Notice { text, level: NoticeLevel::Info } if text.contains("plan.md"));
    assert!(!told.is_empty() && told.iter().all(is_about_it));
    remove_unchanged_copies();
    assert!(!editor.copy.exists());
}

/// Nobody can save it, so it stays where it is.
#[test]
fn what_is_written_after_the_editor_and_the_worker_are_gone_is_named() {
    let served = Served::new();
    let client = served.connect(LAPTOP);
    let mut editor = OpenedEditor::new(&served, &client);
    editor.done.send(0).unwrap();
    editor.held = None;
    assert_eq!(editor.reply.recv_timeout(HANG_GUARD), Ok(0));
    drop(served);
    poll_until("the client to give up", || {
        client.port().is_disconnected().then_some(())
    });
    // Until then it still holds the copy, and another tab leaves it alone.
    drop(client);
    assert_eq!(unsaved_edits(), [""; 0]);
    fs::write(&editor.copy, AFTER).unwrap();
    remove_unchanged_copies();
    let [told] = &unsaved_edits()[..] else {
        panic!("one edit is not saved");
    };
    assert!(told.contains(editor.copy.to_str().unwrap()), "{told}");
    let other = Served::new();
    let tab = other.connect(LAPTOP);
    let UiAction::Notice { text, .. } = tab.actions().recv_timeout(HANG_GUARD).unwrap() else {
        panic!("another tab tells of it");
    };
    assert!(text.contains(editor.copy.to_str().unwrap()), "{text}");
    fs::remove_dir_all(editor.copy.parent().unwrap()).unwrap();
}

/// The line breaks while the user still writes, or with the text on its way.
#[test_case(false ; "while the editor is open")]
#[test_case(true ; "while it is saved")]
fn an_edit_is_saved_although_the_line_was_cut(closes_first: bool) {
    let served = Served::new();
    let address = served.address();
    let cable = Cable::to(address.port);
    let client = cable.connect(&address, LAPTOP);
    let mut editor = OpenedEditor::new(&served, &client);
    if closes_first {
        cable.lose();
        editor.close();
        cable.wait_until_lost();
    }
    cable.cut();
    let over = editor.reply.recv_timeout(HANG_GUARD);
    assert_eq!(over, Err(RecvTimeoutError::Disconnected), "no agent waits");
    assert!(editor.copy.exists());
    if !closes_first {
        editor.close();
    }
    cable.plug_in();
    poll_until("the edit to be saved", || {
        (fs::read_to_string(&editor.file).unwrap() == AFTER).then_some(())
    });
    poll_until("the copy to go", || (!editor.copy.exists()).then_some(()));
    assert!(client.actions().is_empty(), "nothing was wrong");
}

/// Two folders have a file of the same name with the same in it, or none yet.
#[cfg(unix)]
#[test_case(Some(BEFORE) ; "that is there")]
#[test_case(None ; "that does not exist yet")]
fn an_edit_that_was_not_saved_is_offered_for_that_file_alone(before: Option<&str>) {
    let worker = Fixture::new();
    let (host, actions) = flume::unbounded();
    let end = HostEnd {
        actions,
        ..HostEnd::from(&worker.plugins)
    };
    let end = end.with_sessions(worker.host.clone());
    let served = Served::serving(host, end, WireLimits::default());
    let client = served.connect(LAPTOP);
    let opened = client.port().open_session(new_session());
    let session = block_on_bounded(opened).unwrap().session_id;
    let target = worker.live(session, |runtime| {
        let (manager, root) = runtime.manager_and_root();
        manager.reference(root)
    });

    let dir = tempfile::tempdir().unwrap();
    let [mine, other] = ["mine", "other"].map(|folder| dir.path().join(folder));
    for folder in [&mine, &other] {
        fs::create_dir(folder).unwrap();
        if let Some(before) = before {
            fs::write(folder.join("notes.md"), before).unwrap();
        }
    }
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&mine, &link).unwrap();
    let file = mine.join("notes.md");
    let content = |file: &PathBuf| fs::read_to_string(file).ok();
    // Hands out what the editor shows, and what comes of what the user does there.
    let edit = |path: PathBuf, act: &dyn Fn(&PathBuf)| {
        let (reply_tx, reply) = flume::bounded(1);
        let target = Some(target.clone());
        let open = UiAction::OpenEditor {
            target,
            path,
            reply_tx,
        };
        served.host.send(open).unwrap();
        let (copy, done) = loop {
            let action = client.actions().recv_timeout(HANG_GUARD).unwrap();
            if let UiAction::EditCopy { path, reply_tx, .. } = action {
                break (path, reply_tx);
            }
        };
        let shown = fs::read_to_string(&copy).unwrap();
        act(&copy);
        done.send(0).unwrap();
        (shown, reply.recv_timeout(HANG_GUARD).unwrap())
    };
    let write = |copy: &PathBuf| fs::write(copy, AFTER).unwrap();
    let nothing = |_: &PathBuf| {};
    let empty = before.unwrap_or_default().to_owned();

    let lost = edit(file.clone(), &|copy| {
        write(copy);
        fs::write(&file, "somebody else was faster").unwrap();
    });
    assert_eq!(lost, (empty.clone(), -1));
    match before {
        Some(before) => fs::write(&file, before).unwrap(),
        None => fs::remove_file(&file).unwrap(),
    }

    let namesake = other.join("notes.md");
    assert_eq!(edit(namesake.clone(), &nothing), (empty, 0));
    // The same file, by another way. To look at the offer does not take it.
    let around = other.join("../mine/notes.md");
    assert_eq!(edit(around, &nothing), (AFTER.to_owned(), 0));
    assert_eq!(content(&file).as_deref(), before);
    assert_eq!(edit(link.join("notes.md"), &write), (AFTER.to_owned(), 0));
    assert_eq!(content(&file).as_deref(), Some(AFTER));
    assert_eq!(content(&namesake).as_deref(), before);
}

#[test]
fn an_edit_outlives_its_worker() {
    let served = Served::new();
    let client = served.connect(LAPTOP);
    let mut editor = OpenedEditor::new(&served, &client);
    drop(served);
    let actions = client.actions();
    poll_until("the client to give up", || {
        client.port().is_disconnected().then_some(())
    });
    assert!(editor.copy.exists(), "the editor has it open");
    fs::write(&editor.copy, AFTER).unwrap();
    editor.held = None;
    let UiAction::Notice { text, .. } = actions.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected to hear of the edit");
    };
    assert!(text.contains(editor.copy.to_str().unwrap()), "{text}");
    assert_eq!(fs::read_to_string(&editor.copy).unwrap(), AFTER);
    fs::remove_dir_all(editor.copy.parent().unwrap()).unwrap();
}

/// It writes lines only for the connection that it knows of.
#[test]
fn who_follows_a_session_after_a_cut_hears_of_the_connection() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    let [first, second] = [(); 2].map(|()| sessions.open(&phone).to_string());
    let client = follow(&phone, &first);
    cable.cut();
    cable.plug_in();
    poll_until("the session goes on", || {
        matches!(client.try_next(), Some(SessionNews::Resumed(_))).then_some(())
    });
    let later = follow(&phone, &second);
    let told = block_on_bounded(later.next_line());
    assert!(matches!(told, Some(Passed::Back(link)) if link > 0));
}

/// The turn goes on while the client is away, and its records neither get lost
/// nor come twice, however often the line is cut.
#[test]
fn a_client_that_comes_back_mid_turn_has_every_record_once() {
    const CUTS: usize = 3;
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());
    phone.port().activate_session(id.to_string());
    let root = client.projection().unwrap().root_agent_id().unwrap();
    let runs = || {
        client
            .input(root)
            .is_some_and(|input| input.status != TurnStatus::Idle)
    };
    client.prompt(prompt(root)).unwrap();
    poll_until("the turn runs", || runs().then_some(()));

    let mut expected = Vec::new();
    for cut in 0..CUTS {
        let mut post = |when: &str| {
            let text = format!("{when} cut {cut}");
            sessions.post(id, &text);
            expected.push(text);
        };
        post("long before");
        // One of them may be on its way when the line is cut.
        client.sync().recv_timeout(HANG_GUARD).unwrap();
        post("right before");
        cable.cut();
        post("after");
        cable.plug_in();
        post("around the end of");
        poll_until("the session goes on", || {
            matches!(client.try_next(), Some(SessionNews::Resumed(_))).then_some(())
        });
        client.sync().recv_timeout(HANG_GUARD).unwrap();
        assert_eq!(posts(&client), expected);
        assert!(runs(), "the turn went on");
    }

    let live = sessions
        .worker
        .live(id, |runtime| runtime.session.projection());
    let shown = client.projection().unwrap();
    // It began before the session was stored, so its records before that are
    // written another way.
    assert_eq!(
        shown.context_events().entries(root).unwrap(),
        live.context_events().entries(root).unwrap()
    );
    assert_eq!(shown.fold().unwrap(), live.fold().unwrap());
}

/// The connection goes on where the journal ended, and that is behind what is missing.
#[test]
fn a_journal_is_asked_for_again_when_the_first_time_got_lost() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());
    sessions.post(id, BEFORE);
    client.sync().recv_timeout(HANG_GUARD).unwrap();
    let mut shown = client.projection().unwrap();
    client.spoil_for_test();
    sessions.post(id, AFTER);
    client.sync().recv_timeout(HANG_GUARD).unwrap();

    cable.lose();
    client.refresh(&mut shown);
    cable.wait_until_lost();
    assert_eq!(
        posts(&client),
        [BEFORE],
        "it came with one that does not fit"
    );
    cable.cut();
    cable.plug_in();
    poll_until("the session goes on", || {
        matches!(client.try_next(), Some(SessionNews::Resumed(_))).then_some(())
    });
    assert_eq!(posts(&client), [BEFORE, AFTER]);
}

/// A daemon may be away for hours. Nobody waits for it meanwhile, and what was
/// missed comes once it is back.
#[test]
fn a_frontend_never_gives_up_on_a_passage_and_waits_for_nothing_meanwhile() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let tunnel = Tunnel::through(&cable, &address);
    let phone =
        Frontend::through_within(Arc::clone(&tunnel) as _, None, WireLimits::default()).unwrap();
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());
    let root = client.projection().unwrap().root_agent_id().unwrap();
    sessions.post(id, "before");
    client.sync().recv_timeout(HANG_GUARD).unwrap();

    let dials = tunnel.dials();
    cable.cut();
    tunnel.wait_dialed(dials);
    let asking = client.clone();
    let prompted = block_on_bounded(smol::unblock(move || asking.prompt(prompt(root))));
    assert!(prompted.is_err());
    assert!(client.sync().recv_timeout(HANG_GUARD).is_err());
    let refused = block_on_bounded(phone.port().list_sessions(true));
    assert!(refused.is_err());
    sessions.post(id, "meanwhile");
    tunnel.wait_dialed(tunnel.dials());
    assert!(!phone.port().is_disconnected());

    cable.plug_in();
    wait_back(&client);
    assert_eq!(posts(&client), ["before", "meanwhile"]);
}

/// What the user picked in the first worker's picker is no answer to the picker of its
/// replacement, although the request has the same number there.
#[test]
fn a_late_answer_does_not_reach_the_worker_that_took_over() {
    let first = Served::new();
    let tunnel = Tunnel::to(first.address());
    let client =
        Frontend::through_within(Arc::clone(&tunnel) as _, None, WireLimits::default()).unwrap();
    let pick = |served: &Served| {
        let (reply_tx, reply) = flume::bounded(1);
        let open = UiAction::OpenListPicker {
            asker: None,
            id: 0,
            items: Vec::new(),
            config: PickerConfig::default(),
            reply_tx,
        };
        served.host.send(open).unwrap();
        loop {
            let action = client.actions().recv_timeout(HANG_GUARD).unwrap();
            if let UiAction::OpenListPicker { reply_tx, .. } = action {
                break (reply_tx, reply);
            }
        }
    };
    let (late, _) = pick(&first);

    let second = Served::new();
    tunnel.lead_to(second.address());
    drop(first);
    settle_again(&client);
    let (answer, reply) = pick(&second);
    // The client lets go of the channel in the step that hands the answer it took on, before it can
    // take the answer that comes next.
    loop {
        match late.send_timeout(PickerResult::Choice(0), HANG_GUARD) {
            Ok(()) => {}
            Err(SendTimeoutError::Disconnected(_)) => break,
            Err(SendTimeoutError::Timeout(_)) => panic!("the client never took the late answer"),
        }
    }
    answer.send(PickerResult::Close).unwrap();
    assert_eq!(reply.recv_timeout(HANG_GUARD), Ok(PickerResult::Close));
}

#[test]
fn a_change_made_while_the_passage_is_lost_fails() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let tunnel = Tunnel::through(&cable, &address);
    let phone =
        Frontend::through_within(Arc::clone(&tunnel) as _, None, WireLimits::default()).unwrap();
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());
    client
        .told(client.calls().set_title(BEFORE.into()))
        .unwrap();

    let dials = tunnel.dials();
    cable.cut();
    tunnel.wait_dialed(dials);
    let gone = || Err(WORKER_GONE.into());
    assert_eq!(client.told(client.calls().set_title(AFTER.into())), gone());
    let model = ModelId::new("test", "model");
    assert_eq!(
        client.told(client.calls().assign_tier(model, ModelTier::Strong, true)),
        gone()
    );

    cable.plug_in();
    wait_back(&client);
    assert_eq!(client.projection().unwrap().title(), BEFORE);
}

/// The network may not tell for a while that the other end is gone.
#[test]
fn a_passage_that_falls_silent_counts_as_lost() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let tunnel = Tunnel::through(&cable, &address);
    let limits = WireLimits {
        silence: SHORT * 5,
        ..WireLimits::default()
    };
    let phone = Frontend::through_within(Arc::clone(&tunnel) as _, None, limits).unwrap();
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());

    let dials = tunnel.dials();
    cable.lose();
    assert!(client.sync().recv_timeout(HANG_GUARD).is_err());
    tunnel.wait_dialed(dials);
    // Whatever the client says on a new connection gets through again.
    *cable.losing.lock_unpoisoned() = None;
    wait_back(&client);
}

/// A line that takes longer than the client's patience is no silence, whichever
/// way it goes.
#[test_case(false ; "a_long_record_comes")]
#[test_case(true ; "a_long_prompt_goes")]
fn a_long_line_on_a_slow_passage_arrives(up: bool) {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let tunnel = Tunnel::through(&cable, &address);
    let limits = WireLimits {
        silence: SLOW_SILENCE,
        ..WireLimits::default()
    };
    let phone = Frontend::through_within(Arc::clone(&tunnel) as _, None, limits).unwrap();
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());
    let text = "x".repeat(LONG_TEXT);

    cable.slow.store(true, Ordering::Release);
    if up {
        let root = client.projection().unwrap().root_agent_id().unwrap();
        let long = Prompt {
            text,
            ..prompt(root)
        };
        client.prompt(long).unwrap();
        client.sync().recv_timeout(HANG_GUARD).unwrap();
    } else {
        sessions.post(id, &text);
        client.sync().recv_timeout(HANG_GUARD).unwrap();
        assert_eq!(posts(&client), [text]);
    }
    assert_eq!(tunnel.dials(), 1, "it was cut");
}

/// The worker would hang up over such a line, and the client would come back
/// with it again and again.
#[test]
fn what_is_too_large_to_send_fails_alone() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let tunnel = Tunnel::through(&cable, &address);
    let limits = WireLimits {
        frame_bytes: BIG_NOTICE,
        ..WireLimits::default()
    };
    let phone = Frontend::through_within(Arc::clone(&tunnel) as _, None, limits).unwrap();
    let id = sessions.open(&phone);
    let client = follow(&phone, &id.to_string());
    let root = client.projection().unwrap().root_agent_id().unwrap();
    let text = "x".repeat(BIG_NOTICE);

    client.tell(
        client
            .calls()
            .set_draft(MakimaId::generate(), None, Some(text.clone()), None),
    );
    let large = Prompt {
        text,
        ..prompt(root)
    };
    let Err(Unanswered::Refused(error)) = client.prompt(large) else {
        panic!("expected a refusal");
    };
    assert!(error.contains(TOO_LARGE), "{error}");
    client.told(client.calls().set_title(AFTER.into())).unwrap();
    assert_eq!(tunnel.dials(), 1, "the line went out");
}

/// The call that lets the agents run may be lost with the connection.
#[test]
fn agents_run_although_their_start_got_lost() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    let id = sessions.open(&phone);
    let _client = follow(&phone, &id.to_string());
    cable.lose();
    phone.port().activate_session(id.to_string());
    cable.wait_until_lost();
    let runs = || {
        sessions
            .worker
            .live(id, |runtime| !runtime.session.runner_start_is_pending())
    };
    assert!(!runs());

    cable.cut();
    cable.plug_in();
    poll_until("the agents run", || runs().then_some(()));
}

fn prompt(agent: AgentId) -> Prompt {
    Prompt {
        agent,
        incarnation: None,
        text: PROMPT.into(),
        images: Vec::new(),
        mcp_prompt: None,
        when: PromptWhen::Join,
        shown: None,
        draws: false,
    }
}

/// The session is there for whoever comes next, and goes with the worker.
#[test]
fn a_session_opens_although_its_client_was_killed_meanwhile() {
    let sessions = Sessions::new();
    let (entered, claim) = hold_next_claim(&sessions.worker.storage);
    let mut killed = Raw::welcomed(&sessions.served.address());
    killed.request(1, SESSION_OPEN, to_value(new_session()).unwrap());
    let id = entered.recv_timeout(HANG_GUARD).unwrap();

    drop(killed);
    claim.send(()).unwrap();

    let laptop = sessions.served.connect(LAPTOP);
    let client = poll_until("the session opens", || {
        block_on_bounded(laptop.port().subscribe(id.to_string()))
            .ok()
            .map(TypedClient::from)
    });
    assert_eq!(client.projection().unwrap().id, id);
    let stored = OpenParams {
        session: OpenSession::Stored { id },
        ..new_session()
    };
    let opened = block_on_bounded(laptop.port().open_session(stored)).unwrap();
    assert_eq!(opened.session_id, id);
    let Sessions { served, worker } = sessions;
    drop((client, laptop, served));
    let free = session_lock::claim(&worker.storage, &id).unwrap();
    assert!(free.is_some(), "the worker released it");
}

#[test]
fn a_client_that_leaves_ends_no_session_of_the_others() {
    let sessions = Sessions::new();
    let (laptop, phone) = (
        sessions.served.connect(LAPTOP),
        sessions.served.connect(PHONE),
    );
    let id = sessions.open(&phone);
    let client = follow(&laptop, &id.to_string());

    drop(phone);
    settle(&laptop);
    assert!(!sessions.is_free(id));
    sessions.post(id, PROMPT);
    client.sync().recv_timeout(HANG_GUARD).unwrap();
    assert_eq!(posts(&client), [PROMPT]);
}

#[test]
fn a_session_that_one_client_closes_ends_for_the_others() {
    let sessions = Sessions::new();
    let (laptop, phone) = (
        sessions.served.connect(LAPTOP),
        sessions.served.connect(PHONE),
    );
    let id = sessions.open(&phone);
    let client = follow(&laptop, &id.to_string());

    block_on_bounded(phone.port().close_session(id, CloseReason::Parked)).unwrap();

    // Its last events come first.
    while let Some(news) = block_on_bounded(client.next()) {
        assert!(matches!(news, SessionNews::Agent(_)));
    }
    assert!(sessions.is_free(id));
}

#[test]
fn a_frontend_leaves_a_worker_that_is_gone() {
    let served = Served::new();
    let address = served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    cable.cut();
    poll_until("the client gives up", || {
        phone.port().is_disconnected().then_some(())
    });
}

/// How a client shows things is not part of any session, and a worker that it
/// comes back to has to hear of it again.
#[test]
fn surfaces_and_views_are_exchanged_again_after_a_cut() {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let cable = Cable::to(address.port);
    let phone = cable.connect(&address, PHONE);
    settle(&phone);
    let modes = phone.port().modes();
    assert!(!modes.modes.is_empty());

    cable.cut();
    cable.plug_in();
    settle_again(&phone);

    assert_eq!(phone.port().modes(), modes);
}

/// Requests may fail until the client is back.
fn settle_again(frontend: &Frontend) {
    poll_until("the client is back", || {
        let synced = frontend.port().sync()?;
        synced.recv_timeout(HANG_GUARD).ok()
    });
}

fn keymap_source(action: &str) -> String {
    format!(r#"makima.keymap.set("n", "<C-y>", function() makima.ui.action("{action}") end)"#)
}

/// The phone was active last, but the laptop's key is what the plugin serves.
#[test]
fn what_a_key_opens_goes_to_the_client_it_was_pressed_in() {
    const PLUGIN: &str = "opens-help";
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(PLUGIN, &keymap_source("help")).unwrap();
    let worker = ServedWorker::start(&host).unwrap();
    let clients = [LAPTOP, PHONE]
        .map(|name| Frontend::connect(worker.address().clone(), name, None).unwrap());
    let key = poll_until("the keymap", || {
        let keymaps = clients[0].surfaces().keymaps.0.load_full();
        keymaps.entries.first().map(|entry| entry.id)
    });

    for (pressed, other) in [(0, 1), (1, 0), (0, 1)] {
        clients[pressed].port().run_keybind_callback(key, None);
        let opened = clients[pressed].actions().recv_timeout(HANG_GUARD).unwrap();
        assert!(matches!(
            opened,
            UiAction::Builtin {
                action: BuiltinAction::Help,
                ..
            }
        ));
        settle(&clients[other]);
        assert!(clients[other].actions().is_empty());
    }
}

/// The user goes on at the phone while the plugin still works for the laptop.
#[test]
fn what_an_event_opens_goes_to_the_client_whose_key_led_to_it() {
    const PLUGIN: &str = "opens-help";
    const NO_KEY: u64 = u64::MAX;
    const SOURCE: &str = r#"
makima.api.create_autocmd("Open", { callback = function() makima.ui.action("help") end })
makima.keymap.set("n", "<C-y>", function()
  makima.fn.winsaveview()
  makima.api.exec_autocmds("Open")
end)"#;
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(PLUGIN, SOURCE).unwrap();
    let worker = ServedWorker::start(&host).unwrap();
    let [laptop, phone] = [LAPTOP, PHONE]
        .map(|name| Frontend::connect(worker.address().clone(), name, None).unwrap());
    let key = poll_until("the keymap", || {
        let keymaps = laptop.surfaces().keymaps.0.load_full();
        keymaps.entries.first().map(|entry| entry.id)
    });

    laptop.port().run_keybind_callback(key, None);
    let asked = laptop.actions().recv_timeout(HANG_GUARD).unwrap();
    let UiAction::WinSaveView { reply_tx } = asked else {
        panic!("expected a question for the view");
    };
    phone.port().run_keybind_callback(NO_KEY, None);
    settle(&phone);
    let view = WinView {
        scroll_top: 0,
        line_count: 1,
        height: 1,
        auto_scroll: true,
    };
    assert!(reply_tx.send(view).is_ok());

    let opened = laptop.actions().recv_timeout(HANG_GUARD).unwrap();
    assert!(matches!(opened, UiAction::Builtin { .. }));
    assert!(phone.actions().is_empty());
}

/// A worker has no terminal of its own. Its plugins see that of the client that
/// they work for, or else of the one that the user is at.
#[test]
fn a_plugin_sees_the_screen_of_the_client_that_it_works_for() {
    const PLUGIN: &str = "measures";
    const SOURCE: &str = r#"
local function tell()
  local size = makima.ui.terminal_size()
  makima.ui.toast({ body = size.cols .. "x" .. size.rows, timeout_ms = 0 })
end
makima.keymap.set("n", "<C-y>", tell)
makima.api.create_autocmd("Measure", { callback = tell })"#;
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(PLUGIN, SOURCE).unwrap();
    let worker = ServedWorker::start(&host).unwrap();
    let connect = |name| Frontend::connect(worker.address().clone(), name, None).unwrap();
    let (laptop, phone) = (connect(LAPTOP), connect(PHONE));
    let key = poll_until("the keymap", || {
        let keymaps = laptop.surfaces().keymaps.0.load_full();
        keymaps.entries.first().map(|entry| entry.id)
    });
    let mut told = 0;
    let mut sees = |size: &str| {
        told += 1;
        let toast = poll_until(size, || {
            let toasts = laptop.surfaces().toasts.snapshot.load_full();
            toasts.entries.get(told - 1).cloned()
        });
        assert_eq!(toast.spec.body.spans[0].text, size);
    };
    let measure = |by: &Frontend| by.port().fire_autocmd("Measure", Value::Null);

    laptop.port().set_screen((170, 45));
    measure(&laptop);
    sees("170x45");
    phone.port().set_screen((60, 90));
    settle(&phone);
    measure(&phone);
    settle(&phone);
    sees("170x45");
    phone.port().run_keybind_callback(key, None);
    sees("60x90");
    phone.port().set_screen((90, 60));
    settle(&phone);
    laptop.port().run_keybind_callback(key, None);
    sees("170x45");
    phone.port().run_keybind_callback(key, None);
    sees("90x60");
}

/// {for_phone} says whom the plugin acts for. Without that the client that the
/// user is at gets it: here the laptop, which came first.
#[test_case(true ; "of_the_client_that_asked")]
#[test_case(false ; "of_the_active_client")]
fn a_question_for_one_client_reaches_it_alone(for_phone: bool) {
    let served = Served::new();
    let (laptop, phone) = (served.connect(LAPTOP), served.connect(PHONE));
    let (reply_tx, reply) = flume::bounded(1);
    let action = UiAction::WinSaveView { reply_tx };
    let action = match for_phone {
        true => UiAction::For {
            client: ClientId(1),
            action: Box::new(action),
        },
        false => action,
    };
    served.host.send(action).unwrap();
    let (asked, other) = match for_phone {
        true => (&phone, &laptop),
        false => (&laptop, &phone),
    };
    let question = asked.actions().recv_timeout(HANG_GUARD).unwrap();
    assert!(matches!(question, UiAction::WinSaveView { .. }));
    settle(other);
    assert!(other.actions().is_empty());
    assert!(reply.is_empty());

    // Nobody else can answer it.
    drop(question);
    assert!(reply.recv_timeout(HANG_GUARD).is_err());
}

#[test]
fn a_picker_opens_only_where_its_key_was_pressed() {
    const PLUGIN: &str = "opens-picker";
    const SOURCE: &str = r#"
makima.keymap.set("n", "<C-y>", function()
  makima.ui.open_list_picker({ "alpha" }, {})
end)"#;
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(PLUGIN, SOURCE).unwrap();
    let worker = ServedWorker::start(&host).unwrap();
    let [laptop, phone] = [LAPTOP, PHONE]
        .map(|name| Frontend::connect(worker.address().clone(), name, None).unwrap());
    let key = poll_until("the keymap", || {
        let keymaps = laptop.surfaces().keymaps.0.load_full();
        keymaps.entries.first().map(|entry| entry.id)
    });

    for (pressed, other) in [(&laptop, &phone), (&phone, &laptop)] {
        pressed.port().run_keybind_callback(key, None);
        let opened = pressed.actions().recv_timeout(HANG_GUARD).unwrap();
        assert!(matches!(opened, UiAction::OpenListPicker { .. }));
        settle(other);
        assert!(other.actions().is_empty());
    }
}

/// Every client draws a window, whoever opened it.
#[test]
fn a_key_in_a_window_counts_for_the_client_where_it_was_pressed() {
    const PLUGIN: &str = "asks-from-window";
    const SOURCE: &str = r#"
makima.keymap.set("n", "<C-y>", function()
  local buf = makima.ui.buf()
  local win = makima.ui.open_win(buf, { title = "a window" })
  while true do
    local event = win:recv()
    if not event then return end
    if event.type == "key" then
      makima.ui.open_list_picker({ "alpha" }, {})
    end
  end
end)"#;
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(PLUGIN, SOURCE).unwrap();
    let worker = ServedWorker::start(&host).unwrap();
    let [laptop, phone] = [LAPTOP, PHONE]
        .map(|name| Frontend::connect(worker.address().clone(), name, None).unwrap());
    let key = poll_until("the keymap", || {
        let keymaps = laptop.surfaces().keymaps.0.load_full();
        keymaps.entries.first().map(|entry| entry.id)
    });
    laptop.port().run_keybind_callback(key, None);
    let windows = [&laptop, &phone].map(|frontend| (frontend, next_window(frontend)));

    for (pressed, other) in [(1, 0), (0, 1)] {
        let (frontend, window) = &windows[pressed];
        let key = "enter".to_owned();
        window.events.send(WinEvent::Key { key }).unwrap();
        let opened = frontend.actions().recv_timeout(HANG_GUARD).unwrap();
        assert!(matches!(opened, UiAction::OpenListPicker { .. }));
        // The plugin waits for the answer.
        drop(opened);
        settle(windows[other].0);
        assert!(windows[other].0.actions().is_empty());
    }
}

struct Window {
    buf: Arc<SharedBuf>,
    focus: bool,
    events: flume::Sender<WinEvent>,
    commands: flume::Receiver<WinCommand>,
}

fn next_window(frontend: &Frontend) -> Window {
    let action = frontend.actions().recv_timeout(HANG_GUARD).unwrap();
    let UiAction::OpenWin {
        buf,
        focus,
        event_tx,
        cmd_rx,
        ..
    } = action
    else {
        panic!("expected a window");
    };
    Window {
        buf,
        focus,
        events: event_tx,
        commands: cmd_rx,
    }
}

fn line(text: &str) -> SnapshotLine {
    SnapshotLine::plain(text.into())
}

/// As [`wait_for_line`], for what comes through a session.
fn wait_for_print(client: &TypedClient, buf: &SharedBuf, text: &str) {
    poll_until("the print", || {
        client.is_empty();
        (buf.read().last() == Some(&line(text))).then_some(())
    });
}

fn wait_for_line(buf: &SharedBuf, text: &str) {
    poll_until("the line", || {
        (buf.read().last() == Some(&line(text))).then_some(())
    });
}

#[test]
fn every_client_draws_a_window_and_one_sizes_it() {
    const SMALL: (u16, u16) = (40, 10);
    const LARGE: (u16, u16) = (200, 50);
    let served = Served::new();
    let (laptop, phone) = (served.connect(LAPTOP), served.connect(PHONE));
    let buf = Arc::new(SharedBuf::new());
    buf.append(line("first"));
    let (event_tx, events) = flume::unbounded();
    let (commands, cmd_rx) = flume::unbounded();
    let open = UiAction::OpenWin {
        asker: None,
        buf: Arc::clone(&buf),
        config: FloatConfig::default(),
        focus: true,
        event_tx,
        cmd_rx,
    };
    served.host.send(open).unwrap();
    let (on_laptop, on_phone) = (next_window(&laptop), next_window(&phone));
    assert!(on_laptop.focus && !on_phone.focus);
    let resize = |window: &Window, (width, height)| {
        let resize = WinEvent::Resize { width, height };
        window.events.send(resize).unwrap();
    };
    let next_size = || match events.recv_timeout(HANG_GUARD) {
        Ok(WinEvent::Resize { width, height }) => (width, height),
        _ => panic!("expected a size"),
    };

    resize(&on_phone, SMALL);
    settle(&phone);
    resize(&on_laptop, LARGE);
    assert_eq!(next_size(), LARGE, "only one client sizes the window");

    buf.append(line("second"));
    commands.send(WinCommand::SetCursor(2)).unwrap();
    wait_for_line(&on_phone.buf, "second");
    let tablet = served.connect("tablet");
    let late = next_window(&tablet);
    wait_for_line(&late.buf, "second");
    assert!(matches!(
        late.commands.recv_timeout(HANG_GUARD),
        Ok(WinCommand::SetCursor(2))
    ));

    drop(tablet);
    drop(laptop);
    assert_eq!(next_size(), SMALL, "the next client takes over");
    drop(phone);
    assert!(events.recv_timeout(HANG_GUARD).is_err(), "nobody draws it");
}

/// A plugin closes its window and opens a picker. In the other order the window
/// that is still there would take the first keys for the picker.
#[test]
fn a_window_closes_before_what_comes_after_it() {
    const WINDOWS: usize = 50;
    let served = Served::new();
    let mut raw = Raw::welcomed(&served.address());
    // It is welcomed before the worker counts it among its clients.
    raw.request(1, SYNC, Value::Null);
    raw.answer(1);
    let (reply_tx, _reply) = flume::unbounded();
    for _ in 0..WINDOWS {
        let (event_tx, _events) = flume::unbounded();
        let (commands, cmd_rx) = flume::unbounded();
        let open = UiAction::OpenWin {
            asker: None,
            buf: Arc::new(SharedBuf::new()),
            config: FloatConfig::default(),
            focus: true,
            event_tx,
            cmd_rx,
        };
        served.host.send(open).unwrap();
        while raw.next().unwrap()["method"] != WIN_OPEN {}
        commands.send(WinCommand::Close).unwrap();
        let reply_tx = reply_tx.clone();
        served
            .host
            .send(UiAction::WinSaveView { reply_tx })
            .unwrap();
        let next = [(); 2].map(|()| raw.next().unwrap()["method"].clone());
        assert_eq!(next, [WIN_COMMAND, UI_ACTION]);
    }
}

#[test]
fn notices_reach_every_client_as_notifications() {
    let served = Served::new();
    let mut raw = Raw::welcomed(&served.address());
    let laptop = served.connect(LAPTOP);
    served.notice(PROMPT.into());
    assert_eq!(next_notice(&laptop), PROMPT);
    let told = std::iter::from_fn(|| raw.next()).find(|message| message["method"] == UI_ACTION);
    let told: Notification = Notification::new(UI_ACTION, &told.unwrap()["params"]).unwrap();
    assert_eq!(told.params["text"], PROMPT);
}

impl Sessions {
    /// A worker that leaves as {leaving} says.
    fn leaving(leaving: Leaving) -> Self {
        let worker = Fixture::new();
        let end = HostEnd::from(&worker.plugins).with_sessions(worker.host.clone());
        let (host, _) = flume::unbounded();
        let served = ServedWorker::start_leaving(end, WireLimits::default(), Some(leaving));
        Self {
            served: Served {
                host,
                worker: served.unwrap(),
            },
            worker,
        }
    }

    fn assert_ended(&self) {
        let ended = self.served.worker.finished.recv_timeout(HANG_GUARD);
        assert_eq!(ended.err(), Some(flume::RecvTimeoutError::Disconnected));
    }
}

/// Suspended with Ctrl+Z, a TUI reads nothing, and its process lives.
#[test]
fn a_worker_waits_for_a_client_that_only_stopped_reading() {
    /// More than the sockets of a connection keep by themselves.
    const NOTICES: usize = 32;
    let (alive, now) = flume::bounded(0);
    let (tx, _) = flume::unbounded();
    let (host, actions) = flume::unbounded();
    let end = HostEnd {
        events: hostless_handle(tx.clone(), tx),
        ..HostEnd::from(actions)
    };
    let limits = WireLimits {
        stall_timeout: SHORT,
        linger: SHORT,
        ..WireLimits::default()
    };
    let leaving = Leaving {
        // Also how long the first client may take to come, on a busy machine.
        alone_for: SHORT * 5,
        now,
    };
    let worker = ServedWorker::start_leaving(end, limits, Some(leaving)).unwrap();
    let served = Served { host, worker };
    let mut suspended = Raw::welcomed(&served.address());
    for _ in 0..NOTICES {
        served.notice("x".repeat(BIG_NOTICE));
    }
    let ping = json!({ "jsonrpc": "2.0", "method": "ping" }).to_string() + "\n";
    poll_until("the worker to hang up", || {
        suspended.stream.write_all(ping.as_bytes()).err()
    });

    let left = served.worker.finished.recv_timeout(SHORT * 10);
    assert_eq!(left.err(), Some(flume::RecvTimeoutError::Timeout));
    settle(&served.connect(LAPTOP));

    drop(alive);
    let left = served.worker.finished.recv_timeout(HANG_GUARD);
    assert_eq!(left.err(), Some(flume::RecvTimeoutError::Disconnected));
}

/// A line that tells the lines of a worker on, with {news} after the first.
fn with_news(worker: u16, news: Vec<Value>) -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut worker = TcpStream::connect((Ipv4Addr::LOCALHOST, worker)).unwrap();
        let mut told = BufReader::new(worker.try_clone().unwrap()).lines();
        let mut sent = client.try_clone().unwrap();
        thread::spawn(move || std::io::copy(&mut sent, &mut worker));
        let hello = told.next().unwrap().unwrap();
        let news = news.into_iter().map(|line| line.to_string());
        for line in [hello]
            .into_iter()
            .chain(news)
            .chain(told.map_while(Result::ok))
        {
            if client.write_all((line + "\n").as_bytes()).is_err() {
                return;
            }
        }
    });
    port
}

#[test]
fn a_client_goes_on_without_what_it_does_not_know() {
    let served = Served::new();
    let unknown = json!({ "type": "from_tomorrow" });
    let tomorrow = |id: Option<u64>| {
        let mut line = json!({ "jsonrpc": "2.0", "method": UI_ACTION, "params": unknown });
        if let Some(id) = id {
            line["id"] = id.into();
        }
        line
    };
    let WorkerAddress { port, token } = served.address();
    let port = with_news(port, vec![tomorrow(None), tomorrow(Some(7))]);
    let laptop = Frontend::connect(WorkerAddress { port, token }, LAPTOP, None).unwrap();
    settle(&laptop);
    served.notice(PROMPT.into());
    assert_eq!(next_notice(&laptop), PROMPT);
}

/// A client whose process lives, but that does not come back.
#[test]
fn a_worker_that_is_left_alone_releases_its_sessions() {
    let (_alive, now) = flume::bounded(0);
    let sessions = Sessions::leaving(Leaving {
        alone_for: SHORT,
        now,
    });
    let laptop = sessions.served.connect(LAPTOP);
    let id = sessions.open(&laptop);

    drop(laptop);

    sessions.assert_ended();
    assert!(sessions.is_free(id));
}

#[test]
fn a_worker_whose_launcher_is_gone_leaves_its_clients() {
    let (alive, now) = flume::bounded(0);
    let sessions = Sessions::leaving(Leaving {
        alone_for: HANG_GUARD,
        now,
    });
    let laptop = sessions.served.connect(LAPTOP);
    let id = sessions.open(&laptop);

    drop(alive);

    sessions.assert_ended();
    assert!(sessions.is_free(id));
}

#[test]
fn a_worker_whose_sessions_were_ended_waits_for_nobody() {
    let (_alive, now) = flume::bounded(0);
    let sessions = Sessions::leaving(Leaving {
        alone_for: HANG_GUARD * 2,
        now,
    });
    let laptop = sessions.served.connect(LAPTOP);
    block_on_bounded(laptop.port().shutdown()).unwrap();

    drop(laptop);

    sessions.assert_ended();
}

/// Another client does not keep it, and it does not wait for the owner to come
/// back.
#[test]
fn a_worker_goes_with_its_owner() {
    let (_alive, now) = flume::bounded(0);
    let sessions = Sessions::leaving(Leaving {
        alone_for: HANG_GUARD * 2,
        now,
    });
    let laptop = sessions.served.connect(LAPTOP);
    let id = sessions.open(&laptop);
    let mut owner = Raw::owner(&sessions.served.address());
    owner.request(1, SYNC, Value::Null);
    owner.answer(1);

    drop(owner);

    sessions.assert_ended();
    assert!(sessions.is_free(id));
}

/// It would wait for good, since nobody sits at the owner.
#[test]
fn a_plugin_that_needs_a_client_gets_no_answer_from_the_owner() {
    let served = Served::new();
    let mut owner = Raw::owner(&served.address());
    owner.request(1, SYNC, Value::Null);
    owner.answer(1);
    let ask = || {
        let (reply_tx, reply) = flume::bounded(1);
        served
            .host
            .send(UiAction::WinSaveView { reply_tx })
            .unwrap();
        reply
    };
    assert_eq!(
        ask().recv_timeout(HANG_GUARD).err(),
        Some(flume::RecvTimeoutError::Disconnected)
    );
    let laptop = served.connect(LAPTOP);
    let _reply = ask();
    let asked = laptop.actions().recv_timeout(HANG_GUARD).unwrap();
    assert!(matches!(asked, UiAction::WinSaveView { .. }));
}

/// The process is over, so the client does not spend seconds on calling it.
#[test]
fn a_client_gives_up_at_once_on_a_worker_whose_process_ended() {
    let served = Served::new();
    let address = served.address();
    let cable = Cable::to(address.port);
    let (running, gone) = flume::bounded(0);
    let through = WorkerAddress {
        port: cable.port,
        ..address
    };
    let laptop = Frontend::connect(through, LAPTOP, Some(gone)).unwrap();
    let port = laptop.port();

    drop(running);
    cable.cut();

    poll_until("the client gives up", || {
        port.is_disconnected().then_some(())
    });
}

/// Whatever the client hears until the answer, and the answer.
fn replay(client: &SessionClient, replayed: &Replayed) -> (Vec<Passed>, Result<(), String>) {
    let mut heard = Vec::new();
    loop {
        match client.replaying(replayed) {
            Replaying::Line(passed) => heard.push(passed),
            Replaying::Answered(answer) => return (heard, answer),
        }
    }
}

fn is_posted(passed: &Passed) -> bool {
    matches!(passed, Passed::Line(line) if line.contains(POSTED))
}

/// The worker reads the journal out for a while, and the tab draws it meanwhile.
#[test_case(true, Ok(()) ; "until_it_answers")]
#[test_case(false, Err(WORKER_GONE.into()) ; "until_the_connection_is_lost")]
fn a_journal_is_heard_before_its_answer(passes: bool, expected: Result<(), String>) {
    let sessions = Sessions::new();
    let address = sessions.served.address();
    let laptop = sessions.served.connect(LAPTOP);
    let id = sessions.open(&laptop);
    sessions.post(id, POSTED);
    let valve = Valve::to(address.port);
    let phone = valve.connect(&address);

    let Following { client, replayed } =
        block_on_bounded(phone.port().follow(id.to_string())).unwrap();
    let mut heard = Vec::new();
    while !heard.iter().any(is_posted) {
        let Replaying::Line(passed) = client.replaying(&replayed) else {
            panic!("the answer waits in the valve");
        };
        heard.push(passed);
    }
    valve.goes_on(passes);

    let (_, answer) = replay(&client, &replayed);
    assert_eq!(answer, expected);
}

#[test]
fn a_journal_that_the_worker_refuses_says_why() {
    let sessions = Sessions::new();
    let phone = sessions.served.connect(PHONE);
    let port = phone.port();
    let follows = port.follow(MakimaId::generate().to_string());
    let Following { client, replayed } = block_on_bounded(follows).unwrap();

    let (heard, answer) = replay(&client, &replayed);

    assert!(!heard.iter().any(|passed| matches!(passed, Passed::Line(_))));
    assert_eq!(answer, Err(UNKNOWN_SESSION.into()));
}
