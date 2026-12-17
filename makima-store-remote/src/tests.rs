use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use async_tungstenite::tungstenite::Message;
use async_tungstenite::{WebSocketStream, accept_async, client_async_with_config};
use event_listener::Listener;
use futures_lite::StreamExt;
use makima_domain::LockExt;
use makima_storage::session_lock::STALE_AFTER;
use makima_storage::store::contract::ManualClock;
use makima_storage::store::{
    CwdKey, LeaseToken, ListFilter, LockBeat, NewSession, RecordIn, SqliteStore, Store, StoreError,
    StoreStatus,
};
use smol::channel::{self, Sender};
use smol::net::{TcpListener, TcpStream};
use tempfile::TempDir;

use crate::client::{ConnectError, Endpoint, RemoteStore};
use crate::protocol::{
    HELLO_ID, MAKIMA_VERSION, MAX_MESSAGE_BYTES, NOT_READY, NOT_READY_MSG, PROTOCOL_MISMATCH,
    PROTOCOL_VERSION, Request, RpcRequest, RpcResponse, STORE_PATH, UNAUTHORIZED, UNAUTHORIZED_MSG,
    Welcome, generate_token, mismatch_message, ws_config,
};
use crate::server::Server;

const LOOPBACK: &str = "127.0.0.1:0";
const PID: u32 = 11;
const THIEF_PID: u32 = 12;
const SESSION: &str = "session-1";
const CWD: &str = "/work/project";
const OTHER_VERSION: &str = "0.0.1-other";
const WRONG_TOKEN: &str = "not-the-token";
/// Bounds every wait on a notification; reaching it fails the test.
const TEST_WAIT: Duration = Duration::from_secs(30);
const LEGACY_LOG_VERSION: u32 = 3;
const CURRENT_LOG_VERSION: u32 = 4;
const PAST_STALE: Duration = Duration::from_secs(STALE_AFTER.as_secs() + 1);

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
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::default();
        let store = Arc::new(SqliteStore::open_with_clock(dir.path(), clock.clock()).unwrap());
        let token = generate_token();
        let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
        let addr = listener.local_addr().unwrap();
        Self {
            server: Arc::new(Server::new(Arc::clone(&store), token.clone())),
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
    store.publish_session(&lease, head, vec![header]).unwrap();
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

#[test]
fn rejects_protocol_mismatch_with_both_versions() {
    let harness = Harness::new();
    let running = harness.start();
    let other_protocol = PROTOCOL_VERSION + 1;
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

/// A server that says hello and then never answers.
fn mute_server(listener: TcpListener) -> JoinHandle<()> {
    thread::spawn(move || {
        smol::block_on(async {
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
            while let Some(Ok(_)) = ws.next().await {}
        });
    })
}

#[test]
fn heartbeat_timeout_is_missed_beat() {
    let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
    let server = mute_server(listener);
    let client = RemoteStore::connect(&url, &generate_token()).unwrap();
    let lease = LeaseToken {
        session_id: SESSION.to_owned(),
        token: generate_token(),
        pid: PID,
    };

    assert_eq!(client.heartbeat(&lease).unwrap(), LockBeat::Held);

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

/// Waits until the client no longer reports a refusal.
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
    client.publish_session(&lease, head, vec![msg(0)]).unwrap();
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

#[test]
fn oversized_request_is_too_large_without_a_round_trip() {
    let harness = Harness::new();
    let running = harness.start();
    let client = harness.client();
    let lease = publish(&client);
    let huge = record("msg", "x".repeat(MAX_MESSAGE_BYTES));

    let result = client.append(&lease, SESSION, 1, vec![huge]);

    assert!(matches!(
        result,
        Err(StoreError::TooLarge {
            limit: MAX_MESSAGE_BYTES,
            ..
        })
    ));
    assert!(matches!(client.status(), StoreStatus::Connected));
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
