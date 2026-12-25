use std::iter;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use async_tungstenite::tungstenite::Message;
use async_tungstenite::{WebSocketStream, accept_async, client_async_with_config};
use event_listener::Listener;
use futures_lite::{AsyncReadExt, FutureExt, StreamExt};
use makima_agent::ToolOutput;
use makima_agent::session::writer::{Record, SessionWriter, StoredSession};
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelId};
use makima_providers::test_util::noise_image;
use makima_providers::{ContentBlock, ImageSource, Message as ChatMessage, compress_image};
use makima_storage::StateDir;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use makima_storage::session_lock::STALE_AFTER;
use makima_storage::sessions::publish_new_session;
use makima_storage::store::contract::ManualClock;
use makima_storage::store::sqlite::DB_FILE;
use makima_storage::store::{
    AppendAck, CwdKey, LeaseToken, ListFilter, LockBeat, MAX_RECORD_BYTES, NewSession, RecordIn,
    RecordPage, SqliteStore, Store, StoreError, StoreStatus, StoredRecord, install, uninstall,
};
use rusqlite::TransactionBehavior;
use serde_json::{Value, json};
use smol::channel::{self, Sender};
use smol::net::{TcpListener, TcpStream};
use tempfile::TempDir;
use test_case::test_case;

use crate::client::{ConnectError, Endpoint, RemoteStore};
use crate::protocol::{
    HELLO_ID, INVALID_REQUEST, MAKIMA_VERSION, MAX_MESSAGE_BYTES, NOT_READY, NOT_READY_MSG,
    PROTOCOL_MISMATCH, PROTOCOL_VERSION, Request, RpcError, RpcRequest, RpcResponse, STORE_PATH,
    UNAUTHORIZED, UNAUTHORIZED_MSG, Welcome, generate_token, mismatch_message, ws_config,
};
use crate::server::{Limits, NOT_READING, Server};

const LOOPBACK: &str = "127.0.0.1:0";
const LATER: &str = "a small message after the large one";
const PID: u32 = 11;
const THIEF_PID: u32 = 12;
const SESSION: &str = "CNK1hV6GWoysH3KQMm5wu";
const CWD: &str = "/work/project";
const OTHER_VERSION: &str = "0.0.1-other";
/// The version of a build with #468, whose messages differ from ours.
const OTHER_CHANGE_PROTOCOL: u32 = 2;
const WRONG_TOKEN: &str = "not-the-token";
/// Bounds every wait on a notification; reaching it fails the test.
const TEST_WAIT: Duration = Duration::from_secs(30);
const LEGACY_LOG_VERSION: u32 = 3;
const CURRENT_LOG_VERSION: u32 = 4;
const PAST_STALE: Duration = Duration::from_secs(STALE_AFTER.as_secs() + 1);
const SHORT_HANDSHAKE: Duration = Duration::from_millis(50);
/// Outlasts `TEST_WAIT`, so only a refusal closes a stalled upgrade in time.
const LONG_HANDSHAKE: Duration = Duration::from_secs(60);
const SMALL_REPLY_BYTES: usize = 4096;
/// Below any one record, so every page the server builds holds just one.
const ONE_RECORD_PAGE_BYTES: usize = 1;
const BIG_RECORD_BYTES: usize = 4 << 20;
const UNREAD_REQUESTS: u64 = 32;
/// A page from the start ends after the header when the next record is big.
const HEADER_ORD: u64 = 0;
/// Records of `BIG_RECORD_BYTES` in one append: more than loopback socket
/// buffers hold, under `MAX_MESSAGE_BYTES`.
const STALLING_RECORDS: usize = 8;
const SHORT_CALL: Duration = Duration::from_millis(100);
/// Outlasts encoding `stalling_records` on a loaded machine, so only the
/// client's send deadline can end a stalled call.
const STALLED_CALL: Duration = Duration::from_secs(120);
const UNKNOWN_METHOD_ID: u64 = 7;
const UNKNOWN_METHOD: &str = r#"{"jsonrpc":"2.0","id":7,"method":"no_such_method"}"#;
const UNNAMED_ERROR: &str = "the server could not read a request";
const FLOOD_FRAME: [u8; 16] = [0; 16];
const STUCK_WRITE_ID: u64 = 1;
const HISTORY_ENTRY: &str = "entry";
const HISTORY_CAP: usize = 10;

struct Harness {
    server: Arc<Server>,
    store: Arc<SqliteStore>,
    listener: Arc<TcpListener>,
    addr: SocketAddr,
    url: String,
    token: String,
    clock: ManualClock,
    _dir: TempDir,
}

struct Running {
    stop: Sender<()>,
    thread: JoinHandle<()>,
}

impl Running {
    fn stop(self) {
        self.stop.close();
        self.thread.join().unwrap();
    }
}

impl Harness {
    fn new() -> Self {
        Self::with_limits(Limits::default())
    }

    fn with_limits(limits: Limits) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::default();
        let store = Arc::new(SqliteStore::open_with_clock(dir.path(), clock.clock()).unwrap());
        let token = generate_token();
        let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
        let addr = listener.local_addr().unwrap();
        Self {
            server: Arc::new(Server::with_limits(
                Arc::clone(&store),
                token.clone(),
                limits,
            )),
            store,
            listener: Arc::new(listener),
            addr,
            url: format!("ws://{addr}{STORE_PATH}"),
            token,
            clock,
            _dir: dir,
        }
    }

    fn start(&self) -> Running {
        self.start_server(Arc::clone(&self.server))
    }

    fn start_server(&self, server: Arc<Server>) -> Running {
        let (stop, stopped) = channel::bounded::<()>(1);
        let listener = Arc::clone(&self.listener);
        let thread = thread::spawn(move || {
            smol::block_on(server.serve(&listener, async move {
                stopped.recv().await.ok();
            }))
            .unwrap();
        });
        Running { stop, thread }
    }

    fn client(&self) -> RemoteStore {
        RemoteStore::connect(&self.url, &self.token).unwrap()
    }

    /// Sends `requests` on a bare socket and collects every reply until the
    /// server closes it.
    fn exchange(&self, requests: &[RpcRequest]) -> Vec<RpcResponse> {
        smol::block_on(async {
            let mut ws = raw_socket(self.addr, &self.url).await;
            for request in requests {
                let frame = serde_json::to_string(request).unwrap();
                ws.send(Message::text(frame)).await.unwrap();
            }
            let mut replies = Vec::new();
            while let Some(Ok(message)) = ws.next().await {
                if let Message::Text(text) = message {
                    replies.push(serde_json::from_str(&text).unwrap());
                }
            }
            replies
        })
    }
}

async fn raw_socket(addr: SocketAddr, url: &str) -> WebSocketStream<TcpStream> {
    let stream = TcpStream::connect(addr).await.unwrap();
    client_async_with_config(url, stream, Some(ws_config()))
        .await
        .unwrap()
        .0
}

fn wait_for(store: &RemoteStore, connected: bool) {
    loop {
        let changed = store.subscribe_status();
        if matches!(store.status(), StoreStatus::Connected) == connected {
            return;
        }
        assert!(
            changed.wait_timeout(TEST_WAIT).is_some(),
            "status never became connected={connected}"
        );
    }
}

fn list_request(id: u64) -> RpcRequest {
    RpcRequest::new(
        id,
        Request::List {
            filter: ListFilter::default(),
        },
    )
}

fn error_code(reply: &RpcResponse) -> (i64, &str) {
    let error = reply.error.as_ref().expect("an error reply");
    (error.code, error.message.as_str())
}

fn record(kind: &str, payload: String) -> RecordIn {
    RecordIn {
        kind: kind.to_owned(),
        payload,
    }
}

fn msg(seq: u64) -> RecordIn {
    record(
        "msg",
        format!(r#"{{"t":"msg","d":{{"n":{seq}}},"seq":{seq}}}"#),
    )
}

fn publish(store: &dyn Store) -> LeaseToken {
    let lease = store.claim(SESSION, PID, None).unwrap().unwrap();
    let head = NewSession {
        id: SESSION.to_owned(),
        cwd: CwdKey::new(CWD),
        parent_id: None,
        model: r#"{"provider":"p","id":"m"}"#.to_owned(),
        log_version: 4,
        created_at: 1,
    };
    let header = record(
        "header",
        format!(r#"{{"t":"header","v":4,"id":"{SESSION}","cwd":"{CWD}"}}"#),
    );
    store
        .publish_session(&lease, head, 0, vec![header])
        .unwrap();
    lease
}

#[test]
fn rejects_bad_token() {
    let harness = Harness::new();
    let running = harness.start();

    let refused = RemoteStore::connect(&harness.url, WRONG_TOKEN).err();
    let replies = harness.exchange(&[
        RpcRequest::new(HELLO_ID, Request::hello(WRONG_TOKEN)),
        list_request(1),
    ]);

    assert!(matches!(
        refused,
        Some(ConnectError::Refused {
            code: UNAUTHORIZED,
            ..
        })
    ));
    assert_eq!(replies.len(), 1, "nothing answered after the refusal");
    assert_eq!(error_code(&replies[0]), (UNAUTHORIZED, UNAUTHORIZED_MSG));
    running.stop();
}

#[test_case(PROTOCOL_VERSION + 1 ; "newer")]
#[test_case(OTHER_CHANGE_PROTOCOL ; "of_another_change")]
fn rejects_protocol_mismatch_with_both_versions(other_protocol: u32) {
    let harness = Harness::new();
    let running = harness.start();
    let hello = Request::Hello {
        token: harness.token.clone(),
        protocol_version: other_protocol,
        makima_version: OTHER_VERSION.to_owned(),
    };

    let replies = harness.exchange(&[RpcRequest::new(HELLO_ID, hello), list_request(1)]);

    let expected = mismatch_message(
        MAKIMA_VERSION,
        PROTOCOL_VERSION,
        OTHER_VERSION,
        other_protocol,
    );
    assert_eq!(replies.len(), 1, "nothing answered after the refusal");
    assert_eq!(
        error_code(&replies[0]),
        (PROTOCOL_MISMATCH, expected.as_str())
    );
    running.stop();
}

#[test]
fn no_methods_before_hello() {
    let harness = Harness::new();
    let running = harness.start();

    let replies = harness.exchange(&[
        list_request(1),
        RpcRequest::new(HELLO_ID, Request::hello(&harness.token)),
    ]);

    assert_eq!(replies.len(), 1, "the connection closes on the first call");
    assert_eq!(replies[0].id, Some(1));
    assert_eq!(error_code(&replies[0]), (NOT_READY, NOT_READY_MSG));
    running.stop();
}

#[test]
fn disconnect_releases_leases() {
    let harness = Harness::new();
    let running = harness.start();
    let holder = harness.client();
    let other = harness.client();
    holder.claim(SESSION, PID, None).unwrap().unwrap();
    assert_eq!(other.claim(SESSION, THIEF_PID, None).unwrap(), None);

    let closed = harness.server.closed.listen();
    drop(holder);
    assert!(closed.wait_timeout(TEST_WAIT).is_some());

    assert!(other.claim(SESSION, THIEF_PID, None).unwrap().is_some());
    drop(other);
    running.stop();
}

#[test]
fn reconnect_reclaims_and_replays_once() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = publish(&client);
    let first = vec![msg(0), msg(1)];
    let ack = client.append(&lease, SESSION, 1, first.clone()).unwrap();

    running.stop();
    wait_for(&client, false);
    assert_eq!(
        client.append(&lease, SESSION, ack.next_ord, vec![msg(2)]),
        Err(StoreError::Disconnected)
    );
    let running = harness.start();
    wait_for(&client, true);

    assert!(!harness.store.open_elsewhere(SESSION, Some(&lease)).unwrap());
    assert_eq!(client.append(&lease, SESSION, 1, first).unwrap(), ack);
    client
        .append(&lease, SESSION, ack.next_ord, vec![msg(2)])
        .unwrap();
    assert_eq!(harness.store.load_all(SESSION).unwrap().len(), 4);
    drop(client);
    running.stop();
}

#[test]
fn a_store_connected_once_stays_down_and_leaves_its_lease() {
    let harness = Harness::new();
    let running = harness.start();
    let client = RemoteStore::connect_once(&harness.url, &harness.token).unwrap();
    let lease = publish(&client);
    running.stop();
    wait_for(&client, false);

    let running = harness.start();
    let successor = harness.client();
    let taken = successor.claim(SESSION, PID, Some(&lease)).unwrap();
    assert_eq!(taken.as_ref(), Some(&lease));
    successor.append(&lease, SESSION, 1, vec![msg(0)]).unwrap();
    assert_eq!(
        client.append(&lease, SESSION, 2, vec![msg(1)]),
        Err(StoreError::Disconnected)
    );
    assert_eq!(client.heartbeat(&lease), Err(StoreError::Disconnected));
    drop((client, successor));
    running.stop();
}

#[test]
fn schema_version_crosses() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    assert_eq!(client.schema_version(), harness.store.schema_version());
    drop(client);
    running.stop();
}

#[test]
fn reconnect_after_takeover_is_lease_lost() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = publish(&client);

    running.stop();
    wait_for(&client, false);
    harness
        .store
        .claim(SESSION, THIEF_PID, None)
        .unwrap()
        .expect("the server released the lease on disconnect");
    let running = harness.start();
    wait_for(&client, true);

    assert!(matches!(
        client.append(&lease, SESSION, 1, vec![msg(0)]),
        Err(StoreError::LeaseLost { .. })
    ));
    assert_eq!(client.heartbeat(&lease).unwrap(), LockBeat::Lost);
    assert_eq!(harness.store.load_all(SESSION).unwrap().len(), 1);
    drop(client);
    running.stop();
}

#[test]
fn old_socket_beat_after_reclaim_keeps_lease() {
    let harness = Harness::new();
    let running = harness.start();
    let old = harness.client();
    let lease = publish(&old);
    let new = harness.client();
    assert_eq!(
        new.claim(SESSION, PID, Some(&lease)).unwrap(),
        Some(lease.clone())
    );
    assert_eq!(old.heartbeat(&lease).unwrap(), LockBeat::Held);

    let closed = harness.server.closed.listen();
    drop(old);
    assert!(closed.wait_timeout(TEST_WAIT).is_some());

    new.append(&lease, SESSION, 1, vec![msg(0)]).unwrap();
    assert_eq!(harness.store.claim(SESSION, THIEF_PID, None).unwrap(), None);
    drop(new);
    running.stop();
}

/// A lease that went stale on a newer connection and was taken by an older
/// one is tracked on the older one, so its disconnect releases it.
#[test]
fn older_connection_that_takes_a_stale_lease_releases_it_on_disconnect() {
    let harness = Harness::new();
    let running = harness.start();
    let older = harness.client();
    let newer = harness.client();
    newer.claim(SESSION, PID, None).unwrap().unwrap();
    harness.clock.advance(PAST_STALE);
    older.claim(SESSION, THIEF_PID, None).unwrap().unwrap();

    let closed = harness.server.closed.listen();
    drop(older);
    assert!(closed.wait_timeout(TEST_WAIT).is_some());

    assert!(!harness.store.open_elsewhere(SESSION, None).unwrap());
    drop(newer);
    running.stop();
}

/// A late beat of a lease the connection already replaced answers `Lost`
/// without untracking the lease that replaced it.
#[test]
fn lost_beat_of_a_replaced_lease_keeps_the_new_one_tracked() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let replaced = client.claim(SESSION, PID, None).unwrap().unwrap();
    client.release(&replaced).unwrap();
    client.claim(SESSION, PID, None).unwrap().unwrap();
    assert_eq!(client.heartbeat(&replaced).unwrap(), LockBeat::Lost);

    let closed = harness.server.closed.listen();
    drop(client);
    assert!(closed.wait_timeout(TEST_WAIT).is_some());

    assert!(!harness.store.open_elsewhere(SESSION, None).unwrap());
    running.stop();
}

#[test]
fn silent_connection_lease_goes_stale() {
    let harness = Harness::new();
    let running = harness.start();
    let silent = harness.client();
    let other = harness.client();
    let lease = silent.claim(SESSION, PID, None).unwrap().unwrap();
    assert_eq!(other.claim(SESSION, THIEF_PID, None).unwrap(), None);

    harness.clock.advance(PAST_STALE);

    assert!(other.claim(SESSION, THIEF_PID, None).unwrap().is_some());
    assert_eq!(silent.heartbeat(&lease).unwrap(), LockBeat::Lost);
    drop((silent, other));
    running.stop();
}

async fn welcome(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    let Some(Ok(Message::Text(hello))) = ws.next().await else {
        panic!("expected a hello");
    };
    let hello: RpcRequest = serde_json::from_str(&hello).unwrap();
    let welcome = serde_json::to_value(Welcome::default()).unwrap();
    let reply = RpcResponse::new(Some(hello.id), Ok(welcome));
    ws.send(Message::text(serde_json::to_string(&reply).unwrap()))
        .await
        .unwrap();
    ws
}

async fn next_request(ws: &mut WebSocketStream<TcpStream>) -> Option<RpcRequest> {
    loop {
        match ws.next().await? {
            Ok(Message::Text(text)) => return Some(serde_json::from_str(&text).unwrap()),
            Ok(_) => {}
            Err(_) => return None,
        }
    }
}

async fn answer(ws: &mut WebSocketStream<TcpStream>, id: u64, outcome: Result<Value, RpcError>) {
    let reply = RpcResponse::new(Some(id), outcome);
    ws.send(Message::text(serde_json::to_string(&reply).unwrap()))
        .await
        .unwrap();
}

/// Welcomes a client, grants its first claim `lease`, and once `claimed`
/// says the client holds it, drops the client so it reconnects; then
/// returns the next connection and the claim it re-sends.
async fn reconnected_with_claim(
    listener: &TcpListener,
    lease: &LeaseToken,
    claimed: &mpsc::Receiver<()>,
) -> (WebSocketStream<TcpStream>, RpcRequest) {
    let mut first = welcome(listener).await;
    let claim = next_request(&mut first).await.unwrap();
    answer(
        &mut first,
        claim.id,
        Ok(serde_json::to_value(Some(lease)).unwrap()),
    )
    .await;
    claimed.recv().unwrap();
    drop(first);
    let mut second = welcome(listener).await;
    let reclaim = next_request(&mut second).await.unwrap();
    (second, reclaim)
}

/// A reclaim the server refuses fails that reconnect: the client drops the
/// socket and reconnects instead of reporting connected without its lease.
#[test]
fn refused_reclaim_reconnects_again() {
    let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
    let lease = stranger_lease();
    let (dropped_tx, dropped_rx) = mpsc::channel();
    let (claimed_tx, claimed_rx) = mpsc::channel();
    let server = thread::spawn({
        let lease = lease.clone();
        move || {
            smol::block_on(async {
                let (mut refused, reclaim) =
                    reconnected_with_claim(&listener, &lease, &claimed_rx).await;
                answer(
                    &mut refused,
                    reclaim.id,
                    Err(RpcError::from(&StoreError::Busy)),
                )
                .await;
                dropped_tx
                    .send(next_request(&mut refused).await.is_none())
                    .unwrap();
                let mut third = welcome(&listener).await;
                let reclaim = next_request(&mut third).await.unwrap();
                answer(
                    &mut third,
                    reclaim.id,
                    Ok(serde_json::to_value(Some(&lease)).unwrap()),
                )
                .await;
                while next_request(&mut third).await.is_some() {}
            });
        }
    });
    let client = RemoteStore::connect(&url, &generate_token()).unwrap();
    client.claim(SESSION, PID, None).unwrap().unwrap();
    claimed_tx.send(()).unwrap();

    assert!(dropped_rx.recv_timeout(TEST_WAIT).unwrap());
    wait_for(&client, true);
    drop(client);
    server.join().unwrap();
}

/// A lease released while its reclaim was in flight is released again once
/// the claim lands, since nothing beats it any more.
#[test]
fn release_during_reclaim_releases_the_reclaimed_lease() {
    let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
    let lease = stranger_lease();
    let (in_flight_tx, in_flight_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (after_tx, after_rx) = mpsc::channel();
    let (claimed_tx, claimed_rx) = mpsc::channel();
    let server = thread::spawn({
        let lease = lease.clone();
        move || {
            smol::block_on(async {
                let (mut ws, reclaim) =
                    reconnected_with_claim(&listener, &lease, &claimed_rx).await;
                in_flight_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                answer(
                    &mut ws,
                    reclaim.id,
                    Ok(serde_json::to_value(Some(&lease)).unwrap()),
                )
                .await;
                let after = next_request(&mut ws).await;
                after_tx
                    .send(after.as_ref().map(|after| after.request.clone()))
                    .unwrap();
                if let Some(after) = after {
                    answer(&mut ws, after.id, Ok(Value::Null)).await;
                }
                while next_request(&mut ws).await.is_some() {}
            });
        }
    });
    let client = RemoteStore::connect(&url, &generate_token()).unwrap();
    client.claim(SESSION, PID, None).unwrap().unwrap();
    claimed_tx.send(()).unwrap();
    in_flight_rx.recv_timeout(TEST_WAIT).unwrap();

    assert_eq!(client.release(&lease), Err(StoreError::Disconnected));
    go_tx.send(()).unwrap();

    let after = after_rx.recv_timeout(TEST_WAIT).unwrap();
    assert!(
        matches!(&after, Some(Request::Release { lease: released }) if *released == lease),
        "{after:?}"
    );
    drop(client);
    server.join().unwrap();
}

/// A server that says hello and then never answers.
fn mute_server(listener: TcpListener) -> JoinHandle<()> {
    thread::spawn(move || {
        smol::block_on(async {
            let mut ws = welcome(&listener).await;
            while let Some(Ok(_)) = ws.next().await {}
        });
    })
}

/// A server that says hello and then stops reading, keeping the socket open
/// for as long as the test holds the stream it returns.
fn stalling_server(listener: &Arc<TcpListener>) -> JoinHandle<WebSocketStream<TcpStream>> {
    let listener = Arc::clone(listener);
    thread::spawn(move || smol::block_on(welcome(&listener)))
}

fn stranger_lease() -> LeaseToken {
    LeaseToken {
        session_id: SESSION.to_owned(),
        token: generate_token(),
        pid: PID,
    }
}

fn stalling_records() -> Vec<RecordIn> {
    vec![record("msg", "x".repeat(BIG_RECORD_BYTES)); STALLING_RECORDS]
}

#[test]
fn server_that_stops_reading_is_a_lost_connection() {
    let harness = Harness::new();
    let server = stalling_server(&harness.listener);
    let client = harness.client();
    let _unread = server.join().unwrap();
    let append = Request::Append {
        lease: stranger_lease(),
        session_id: SESSION.to_owned(),
        base_ord: 1,
        records: stalling_records(),
    };

    assert_eq!(
        client.call::<AppendAck>(append, STALLED_CALL),
        Err(StoreError::Disconnected)
    );
    wait_for(&client, false);
    let running = harness.start();
    wait_for(&client, true);
    drop(client);
    running.stop();
}

#[test]
fn dropping_the_store_during_a_stalled_write_returns() {
    let harness = Harness::new();
    let server = stalling_server(&harness.listener);
    let client = harness.client();
    let _unread = server.join().unwrap();
    let append = Request::Append {
        lease: stranger_lease(),
        session_id: SESSION.to_owned(),
        base_ord: 1,
        records: stalling_records(),
    };

    assert_eq!(
        client.call::<AppendAck>(append, SHORT_CALL),
        Err(StoreError::Timeout)
    );
    drop(client);
}

#[test]
fn heartbeat_timeout_is_missed_beat() {
    let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
    let server = mute_server(listener);
    let client = RemoteStore::connect(&url, &generate_token()).unwrap();

    assert_eq!(client.heartbeat(&stranger_lease()).unwrap(), LockBeat::Held);

    drop(client);
    server.join().unwrap();
}

/// Waits until the client reports a refusal, as its status listeners see it.
fn wait_for_refusal(store: &RemoteStore) -> String {
    loop {
        let changed = store.subscribe_status();
        if let Some(refusal) = store.refusal() {
            return refusal;
        }
        assert!(
            changed.wait_timeout(TEST_WAIT).is_some(),
            "the server never refused"
        );
    }
}

fn wait_for_no_refusal(store: &RemoteStore) {
    loop {
        let changed = store.subscribe_status();
        if store.refusal().is_none() {
            return;
        }
        assert!(
            changed.wait_timeout(TEST_WAIT).is_some(),
            "the refusal never cleared"
        );
    }
}

#[test]
fn reconnect_rereads_the_endpoint() {
    let harness = Harness::new();
    let running = harness.start();
    let found = Arc::new(Mutex::new(None));
    let rediscover = {
        let found = Arc::clone(&found);
        Box::new(move || found.lock_unpoisoned().clone())
    };
    let client = RemoteStore::connect_with(&harness.url, &harness.token, rediscover).unwrap();
    let lease = publish(&client);

    running.stop();
    wait_for(&client, false);
    let rotated = generate_token();
    let running = harness.start_server(Arc::new(Server::new(
        Arc::clone(&harness.store),
        rotated.clone(),
    )));
    assert!(wait_for_refusal(&client).contains(UNAUTHORIZED_MSG));
    assert!(matches!(client.status(), StoreStatus::Disconnected { .. }));
    *found.lock_unpoisoned() = Some(Endpoint {
        url: harness.url.clone(),
        token: rotated,
    });
    wait_for(&client, true);

    assert_eq!(client.refusal(), None);
    client.append(&lease, SESSION, 1, vec![msg(0)]).unwrap();
    drop(client);
    running.stop();
}

#[test]
fn release_while_disconnected_is_not_reclaimed() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = client.claim(SESSION, PID, None).unwrap().unwrap();

    running.stop();
    wait_for(&client, false);
    assert_eq!(client.release(&lease), Err(StoreError::Disconnected));
    let running = harness.start();
    wait_for(&client, true);

    assert!(!harness.store.open_elsewhere(SESSION, None).unwrap());
    drop(client);
    running.stop();
}

#[test]
fn retry_after_a_rewrite_failed_midway_sees_it_finished() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = client.claim(SESSION, PID, None).unwrap().unwrap();
    let head = NewSession {
        id: SESSION.to_owned(),
        cwd: CwdKey::new(CWD),
        parent_id: None,
        model: r#"{"provider":"p","id":"m"}"#.to_owned(),
        log_version: LEGACY_LOG_VERSION,
        created_at: 1,
    };
    client
        .publish_session(&lease, head, 0, vec![msg(0)])
        .unwrap();
    let upgraded = vec![msg(0), msg(1)];
    client
        .rewrite_legacy_stage(&lease, SESSION, 0, upgraded.clone())
        .unwrap();
    harness.store.fail_rewrite_steps(Some(StoreError::Busy));
    assert_eq!(
        client.rewrite_legacy_commit(&lease, SESSION, LEGACY_LOG_VERSION, 1, 2),
        Err(StoreError::Busy)
    );
    harness.store.fail_rewrite_steps(None);

    let head = client.journal_head(SESSION).unwrap().unwrap();

    assert_eq!((head.log_version, head.next_ord), (CURRENT_LOG_VERSION, 2));
    assert_eq!(
        harness.store.load_all(SESSION).unwrap().len(),
        upgraded.len()
    );
    drop(client);
    running.stop();
}

/// A new session larger than one message is staged in parts and appears
/// whole, never failing as too large.
#[test]
fn new_session_larger_than_a_message_is_published_whole() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = client.claim(SESSION, PID, None).unwrap().unwrap();
    let text = "x".repeat(BIG_RECORD_BYTES);
    let records: Vec<RecordIn> = (0..=MAX_MESSAGE_BYTES / BIG_RECORD_BYTES)
        .map(|seq| record("msg", format!(r#"{{"t":"msg","d":"{text}","seq":{seq}}}"#)))
        .collect();
    let head = NewSession {
        id: SESSION.to_owned(),
        cwd: CwdKey::new(CWD),
        parent_id: None,
        model: r#"{"provider":"p","id":"m"}"#.to_owned(),
        log_version: CURRENT_LOG_VERSION,
        created_at: 1,
    };

    let ack = publish_new_session(&client, &lease, head, records.clone()).unwrap();

    assert_eq!(ack.next_ord, records.len() as u64);
    let stored: Vec<String> = harness
        .store
        .load_all(SESSION)
        .unwrap()
        .into_iter()
        .map(|record| record.payload)
        .collect();
    let expected: Vec<String> = records.into_iter().map(|record| record.payload).collect();
    assert!(
        stored == expected,
        "stored journal differs from the published records"
    );
    drop(client);
    running.stop();
}

/// A record at the limit fits in one message both ways, with what JSON escaping
/// adds to it. Only the sizes are checked: a debug build on a loaded machine can
/// take longer to send this much than a call may.
#[test_case("x", 1 ; "plain_text")]
#[test_case("\"", 2 ; "quotes")]
fn record_at_the_write_limit_fits_in_a_message(unit: &str, escaped: usize) {
    let payload = unit.repeat(MAX_RECORD_BYTES / escaped);
    let append = Request::Append {
        lease: stranger_lease(),
        session_id: SESSION.to_owned(),
        base_ord: 1,
        records: vec![record("msg", payload.clone())],
    };
    let page = RecordPage {
        records: vec![StoredRecord { ord: 1, payload }],
        next_after: None,
        log_version: CURRENT_LOG_VERSION,
    };
    let reply = RpcResponse::new(Some(u64::MAX), Ok(serde_json::to_value(page).unwrap()));

    for frame in [
        serde_json::to_string(&RpcRequest::new(u64::MAX, append)),
        serde_json::to_string(&reply),
    ] {
        assert!(frame.unwrap().len() <= MAX_MESSAGE_BYTES);
    }
}

/// The host writes its database directly, and a VM reads the same session in
/// messages.
#[test]
fn image_saved_on_the_host_can_be_read_remotely() {
    const SIDE: u32 = 16;
    /// Zero bytes in base64. A decoder ignores what follows the end of a PNG.
    const TRAILING: char = 'A';
    let harness = Harness::new();
    let running = harness.start();
    let small = noise_image(SIDE, SIDE);
    let mut data = small.data.trim_end_matches('=').to_owned();
    data.extend(iter::repeat_n(TRAILING, MAX_MESSAGE_BYTES - data.len()));
    let mut session = StoredSession::new(ModelId::new("p", "m"), CWD);
    session.push_message(ChatMessage::user_with_images(
        String::new(),
        vec![ImageSource::new(small.media_type, data.into())],
    ));
    let store = Arc::clone(&harness.store) as Arc<dyn Store>;
    // A new session reaches the store with its first record.
    let writer = SessionWriter::with_store(store, &session);
    smol::block_on(writer.append(vec![Record::Draft {
        agent: None,
        text: None,
        images: Vec::new(),
        keeps_images: false,
    }]))
    .unwrap();

    let client = harness.client();
    let records = client.load_all(&session.id.to_string()).unwrap();

    let images: Vec<ImageSource> = records
        .iter()
        .filter_map(
            |record| match serde_json::from_str(&record.payload).unwrap() {
                Record::Msg { d, .. } => Some(d.content),
                _ => None,
            },
        )
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::Image { source } => Some(source),
            _ => None,
        })
        .collect();
    let [image] = images.as_slice() else {
        panic!("expected the saved image, got {images:?}");
    };
    assert!(compress_image(image, usize::MAX).is_some(), "unreadable");
    drop(client);
    running.stop();
}

fn text_message(session: &StoredSession, text: String) -> Record {
    Record::Msg {
        id: MakimaId::generate(),
        agent: session.id.to_string().parse().unwrap(),
        d: ChatMessage::user(text),
    }
}

/// One text the server cannot take must not cost the records after it. A text
/// is cut by what it takes in a message, not by its own length.
#[test_case("x", 65 << 20 ; "plain_text")]
#[test_case("\"", 17 << 20 ; "quotes")]
#[test_case("\u{1b}", 10 << 20 ; "control_characters")]
fn a_text_over_the_limit_does_not_end_the_saving(unit: &str, bytes: usize) {
    let harness = Harness::new();
    let running = harness.start();
    let client = Arc::new(harness.client());
    let session = StoredSession::new(ModelId::new("p", "m"), CWD);
    let writer = SessionWriter::with_store(Arc::clone(&client) as Arc<dyn Store>, &session);

    for text in [unit.repeat(bytes), LATER.to_owned()] {
        smol::block_on(writer.append(vec![text_message(&session, text)])).unwrap();
    }

    assert_eq!(writer.status().unsaved_records, 0);
    let saved: Vec<String> = client
        .load_all(&session.id.to_string())
        .unwrap()
        .iter()
        .filter_map(
            |record| match serde_json::from_str(&record.payload).unwrap() {
                Record::Msg { d, .. } => d.first_text_content().map(str::to_owned),
                _ => None,
            },
        )
        .collect();
    let [first, later] = saved.as_slice() else {
        panic!("expected two messages, got {}", saved.len());
    };
    assert_eq!(later, LATER);
    assert!(first.contains(&bytes.to_string()) && first.len() < LATER.len() * 10);
    drop(client);
    running.stop();
}

/// The output of an `edit` holds the whole file twice. The session opens in a
/// VM without it, and says so.
#[test]
fn an_edit_of_a_large_file_on_the_host_opens_through_the_server() {
    const FILE_BYTES: usize = 22 << 20;
    const ROW: &str = "  {\"id\": \"0123456789\", \"tags\": [\"a\", \"b\"]},\n";
    const EDIT: &str = "edit-1";
    const SUMMARY: &str = "edited data.json";
    let harness = Harness::new();
    let running = harness.start();
    let session = StoredSession::new(ModelId::new("p", "m"), CWD);
    let store = Arc::clone(&harness.store) as Arc<dyn Store>;
    let writer = SessionWriter::with_store(store, &session);
    let before = ROW.repeat(FILE_BYTES / ROW.len());
    let after = format!("{before}{ROW}");
    let files = before.len() + after.len();
    let edit = [
        CallOp::Opened(CallStart {
            tool: EDIT.to_owned(),
            ..CallStart::default()
        }),
        CallOp::Ended(CallEnd::of(ToolOutput::Diff {
            path: CWD.to_owned(),
            before,
            after,
            summary: SUMMARY.to_owned(),
        })),
    ];
    let mut records: Vec<_> = edit
        .into_iter()
        .map(|d| Record::Call {
            id: EDIT.to_owned(),
            d,
        })
        .collect();
    records.push(text_message(&session, LATER.to_owned()));
    smol::block_on(writer.append(records)).unwrap();

    let vm = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(vm.path().to_path_buf());
    install(&state, Arc::new(harness.client()));
    let opened = StoredSession::load(session.id, &state).unwrap();

    let shown = opened.calls().output(EDIT).unwrap().as_display_text();
    assert!(
        shown.starts_with(SUMMARY) && shown.contains(&files.to_string()),
        "{shown:?}"
    );
    let texts: Vec<_> = opened
        .messages()
        .iter()
        .map(ChatMessage::first_text_content)
        .collect();
    assert_eq!(texts, [Some(LATER)]);
    uninstall(&state);
    running.stop();
}

#[test]
fn oversized_request_is_too_large_without_a_round_trip() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = publish(&client);
    let huge = record("msg", "x".repeat(MAX_MESSAGE_BYTES));

    let result = client.append(&lease, SESSION, 1, vec![huge]);

    assert!(
        matches!(
            result,
            Err(StoreError::TooLarge {
                limit: MAX_MESSAGE_BYTES,
                ..
            })
        ),
        "{result:?}"
    );
    assert!(matches!(client.status(), StoreStatus::Connected));
    drop(client);
    running.stop();
}

/// Once the server accepts the hello, it no longer refuses this makima,
/// even when taking back a lease then fails.
#[test]
fn refusal_clears_when_the_hello_is_accepted_but_reclaim_fails() {
    let harness = Harness::new();
    let running = harness.start();
    let found = Arc::new(Mutex::new(None));
    let rediscover = {
        let found = Arc::clone(&found);
        Box::new(move || found.lock_unpoisoned().clone())
    };
    let client = RemoteStore::connect_with(&harness.url, &harness.token, rediscover).unwrap();
    let lease = client.claim(SESSION, PID, None).unwrap().unwrap();
    let head = NewSession {
        id: SESSION.to_owned(),
        cwd: CwdKey::new(CWD),
        parent_id: None,
        model: r#"{"provider":"p","id":"m"}"#.to_owned(),
        log_version: LEGACY_LOG_VERSION,
        created_at: 1,
    };
    client
        .publish_session(&lease, head, 0, vec![msg(0)])
        .unwrap();
    client
        .rewrite_legacy_stage(&lease, SESSION, 0, vec![msg(0), msg(1)])
        .unwrap();
    harness.store.fail_rewrite_steps(Some(StoreError::Busy));
    assert!(
        client
            .rewrite_legacy_commit(&lease, SESSION, LEGACY_LOG_VERSION, 1, 2)
            .is_err()
    );
    running.stop();
    wait_for(&client, false);
    let rotated = generate_token();
    let running = harness.start_server(Arc::new(Server::new(
        Arc::clone(&harness.store),
        rotated.clone(),
    )));
    wait_for_refusal(&client);

    *found.lock_unpoisoned() = Some(Endpoint {
        url: harness.url.clone(),
        token: rotated,
    });

    wait_for_no_refusal(&client);
    harness.store.fail_rewrite_steps(None);
    wait_for(&client, true);
    drop(client);
    running.stop();
}

#[test]
fn refusal_clears_once_the_server_is_simply_gone() {
    let harness = Harness::new();
    let running = harness.start();
    let found = Arc::new(Mutex::new(None));
    let rediscover = {
        let found = Arc::clone(&found);
        Box::new(move || found.lock_unpoisoned().clone())
    };
    let client = RemoteStore::connect_with(&harness.url, &harness.token, rediscover).unwrap();
    running.stop();
    wait_for(&client, false);
    let rotated = harness.start_server(Arc::new(Server::new(
        Arc::clone(&harness.store),
        generate_token(),
    )));
    wait_for_refusal(&client);
    let gone = StdTcpListener::bind(LOOPBACK).unwrap();
    let gone_url = format!("ws://{}{STORE_PATH}", gone.local_addr().unwrap());
    drop(gone);

    *found.lock_unpoisoned() = Some(Endpoint {
        url: gone_url,
        token: harness.token.clone(),
    });

    wait_for_no_refusal(&client);
    assert!(matches!(client.status(), StoreStatus::Disconnected { .. }));
    drop(client);
    rotated.stop();
}

/// Reads until the peer closes the socket; `false` if it stays open.
fn closed_by_peer(mut stream: TcpStream) -> bool {
    smol::block_on(
        async {
            let mut buffer = [0_u8; 1024];
            while stream.read(&mut buffer).await.is_ok_and(|read| read > 0) {}
            true
        }
        .or(async {
            smol::Timer::after(TEST_WAIT).await;
            false
        }),
    )
}

#[test]
fn stalled_upgrade_is_dropped() {
    let harness = Harness::with_limits(Limits {
        handshake_timeout: SHORT_HANDSHAKE,
        ..Limits::default()
    });
    let running = harness.start();

    let silent = smol::block_on(TcpStream::connect(harness.addr)).unwrap();

    assert!(closed_by_peer(silent));
    running.stop();
}

/// Peers that never say hello hold at most `max_unwelcomed` connections:
/// the next one is closed at once, and a welcomed client frees its slot.
#[test]
fn connections_awaiting_hello_are_capped() {
    let harness = Harness::with_limits(Limits {
        handshake_timeout: LONG_HANDSHAKE,
        max_unwelcomed: 1,
        ..Limits::default()
    });
    let running = harness.start();
    let client = harness.client();
    let silent = smol::block_on(TcpStream::connect(harness.addr)).unwrap();
    let refused = smol::block_on(TcpStream::connect(harness.addr)).unwrap();

    assert!(closed_by_peer(refused));
    assert!(client.list(&ListFilter::default()).unwrap().is_empty());
    drop(silent);
    drop(client);
    running.stop();
}

/// The hello deadline holds even while the peer keeps frames coming.
#[test]
fn hello_deadline_holds_while_frames_keep_coming() {
    let harness = Harness::with_limits(Limits {
        hello_timeout: SHORT_HANDSHAKE,
        ..Limits::default()
    });
    let running = harness.start();
    let closed = harness.server.closed.listen();
    let flood = thread::spawn({
        let (addr, url) = (harness.addr, harness.url.clone());
        move || {
            smol::block_on(async {
                let mut ws = raw_socket(addr, &url).await;
                while ws.send(Message::binary(FLOOD_FRAME.to_vec())).await.is_ok() {}
            });
        }
    });

    assert!(closed.wait_timeout(TEST_WAIT).is_some());
    flood.join().unwrap();
    running.stop();
}

/// With its one call stuck on a busy database, the connection reads no
/// further frame: a request the read loop would answer at once is answered
/// only after the stuck call.
#[test]
fn calls_in_flight_are_bounded_per_connection() {
    let harness = Harness::with_limits(Limits {
        max_calls: 1,
        ..Limits::default()
    });
    let running = harness.start();
    let mut blocker = rusqlite::Connection::open(harness._dir.path().join(DB_FILE)).unwrap();
    let busy = blocker
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();

    let first = smol::block_on(async {
        let mut ws = raw_socket(harness.addr, &harness.url).await;
        let write = RpcRequest::new(
            STUCK_WRITE_ID,
            Request::PushInputHistory {
                entry: HISTORY_ENTRY.to_owned(),
                cap: HISTORY_CAP,
            },
        );
        for request in [
            RpcRequest::new(HELLO_ID, Request::hello(&harness.token)),
            write,
        ] {
            ws.send(Message::text(serde_json::to_string(&request).unwrap()))
                .await
                .unwrap();
        }
        ws.send(Message::text(UNKNOWN_METHOD)).await.unwrap();
        loop {
            let text = match ws.next().await {
                Some(Ok(Message::Text(text))) => text,
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                other => panic!("the server closed before answering: {other:?}"),
            };
            let reply: RpcResponse = serde_json::from_str(&text).unwrap();
            if reply.id != Some(HELLO_ID) {
                return reply;
            }
        }
    });
    drop(busy);

    assert_eq!(first.id, Some(STUCK_WRITE_ID));
    running.stop();
}

#[test]
fn a_refused_write_crosses_the_socket_as_it_always_did() {
    const CALL: u64 = 5;
    let harness = Harness::new();
    let running = harness.start();
    let session_id = MakimaId::generate().to_string();
    let append = Request::Append {
        lease: LeaseToken {
            session_id: session_id.clone(),
            token: "nobody's".into(),
            pid: 1,
        },
        session_id: session_id.clone(),
        base_ord: 0,
        records: Vec::new(),
    };
    let answer = smol::block_on(async {
        let mut ws = raw_socket(harness.addr, &harness.url).await;
        let hello = Request::hello(&harness.token);
        for request in [
            RpcRequest::new(HELLO_ID, hello),
            RpcRequest::new(CALL, append),
        ] {
            let text = serde_json::to_string(&request).unwrap();
            ws.send(Message::text(text)).await.unwrap();
        }
        loop {
            let text = match ws.next().await {
                Some(Ok(Message::Text(text))) => text,
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                other => panic!("the server closed before answering: {other:?}"),
            };
            let answer: Value = serde_json::from_str(&text).unwrap();
            if answer["id"] == CALL {
                return answer;
            }
        }
    });
    assert_eq!(
        answer,
        json!({
            "jsonrpc": "2.0",
            "id": CALL,
            "error": {
                "code": -32000,
                "message": format!("session {session_id} not found"),
                "data": {"NotFound": session_id},
            },
        })
    );
    running.stop();
}

#[test]
fn unreadable_request_error_names_its_id() {
    let harness = Harness::new();
    let running = harness.start();

    let reply = smol::block_on(async {
        let mut ws = raw_socket(harness.addr, &harness.url).await;
        let hello = RpcRequest::new(HELLO_ID, Request::hello(&harness.token));
        ws.send(Message::text(serde_json::to_string(&hello).unwrap()))
            .await
            .unwrap();
        ws.send(Message::text(UNKNOWN_METHOD)).await.unwrap();
        loop {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("the server closed before answering");
            };
            let reply: RpcResponse = serde_json::from_str(&text).unwrap();
            if reply.id != Some(HELLO_ID) {
                return reply;
            }
        }
    });

    assert_eq!(reply.id, Some(UNKNOWN_METHOD_ID));
    assert_eq!(error_code(&reply).0, INVALID_REQUEST);
    running.stop();
}

#[test]
fn oversized_reply_is_an_error_reply() {
    let harness = Harness::with_limits(Limits {
        max_reply_bytes: SMALL_REPLY_BYTES,
        ..Limits::default()
    });
    let running = harness.start();
    let client = harness.client();
    let lease = publish(&client);
    let big = record("msg", "x".repeat(SMALL_REPLY_BYTES));
    client.append(&lease, SESSION, 1, vec![big]).unwrap();

    let page = client.records(SESSION, None, usize::MAX);

    assert!(matches!(
        page,
        Err(StoreError::TooLarge {
            limit: SMALL_REPLY_BYTES,
            ..
        })
    ));
    assert!(client.journal_head(SESSION).unwrap().is_some());
    drop(client);
    running.stop();
}

#[test]
fn records_page_is_capped_by_the_server() {
    let harness = Harness::with_limits(Limits {
        max_page_bytes: ONE_RECORD_PAGE_BYTES,
        ..Limits::default()
    });
    let running = harness.start();
    let client = harness.client();
    let lease = publish(&client);
    client
        .append(&lease, SESSION, 1, vec![msg(0), msg(1)])
        .unwrap();

    let page = client.records(SESSION, None, usize::MAX).unwrap();

    assert_eq!(page.records.len(), 1);
    assert_eq!(page.next_after, Some(0));
    drop(client);
    running.stop();
}

/// Each reply is a page with the big record alone, and calls run one at a time,
/// so only replies stuck in the socket can fill the queue. A client that misses
/// pings is dropped as well, so the reason counts.
#[test]
fn client_that_does_not_read_is_dropped() {
    let harness = Harness::with_limits(Limits {
        outbound_queue: 1,
        max_calls: 1,
        ..Limits::default()
    });
    let running = harness.start();
    let lease = publish(harness.store.as_ref());
    harness
        .store
        .append(
            &lease,
            SESSION,
            1,
            vec![record("msg", "x".repeat(BIG_RECORD_BYTES))],
        )
        .unwrap();
    let closed = harness.server.closed.listen();

    let _unread = smol::block_on(async {
        let mut ws = raw_socket(harness.addr, &harness.url).await;
        let hello = RpcRequest::new(HELLO_ID, Request::hello(&harness.token));
        ws.send(Message::text(serde_json::to_string(&hello).unwrap()))
            .await
            .unwrap();
        for id in 1..=UNREAD_REQUESTS {
            let page = RpcRequest::new(
                id,
                Request::Records {
                    session_id: SESSION.to_owned(),
                    after_ord: Some(HEADER_ORD),
                    limit_bytes: usize::MAX,
                },
            );
            ws.send(Message::text(serde_json::to_string(&page).unwrap()))
                .await
                .unwrap();
        }
        ws
    });

    assert_eq!(closed.wait_timeout(TEST_WAIT), Some(NOT_READING));
    running.stop();
}

/// A server that welcomes the client, then fails its first call without
/// naming it.
fn unnamed_error_server(listener: TcpListener) -> JoinHandle<()> {
    thread::spawn(move || {
        smol::block_on(async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            for reply in [
                RpcResponse::new(
                    Some(HELLO_ID),
                    Ok(serde_json::to_value(Welcome::default()).unwrap()),
                ),
                RpcResponse::new(None, Err(RpcError::new(INVALID_REQUEST, UNNAMED_ERROR))),
            ] {
                ws.next().await.unwrap().unwrap();
                ws.send(Message::text(serde_json::to_string(&reply).unwrap()))
                    .await
                    .unwrap();
            }
            while let Some(Ok(_)) = ws.next().await {}
        });
    })
}

#[test]
fn unnamed_error_fails_calls_in_flight_at_once() {
    let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
    let server = unnamed_error_server(listener);
    let client = RemoteStore::connect(&url, &generate_token()).unwrap();

    let listed = client.list(&ListFilter::default());

    assert_eq!(listed, Err(StoreError::Protocol(UNNAMED_ERROR.to_owned())));
    drop(client);
    server.join().unwrap();
}
