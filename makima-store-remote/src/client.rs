//! [`RemoteStore`]: the [`Store`] a makima uses when its state dir belongs to
//! a `storage serve` on another machine. A background thread owns the socket;
//! trait calls hand it a request and block on the reply. While the socket is
//! down every call fails fast with `Disconnected` and the thread reconnects
//! forever, re-claiming the leases it held with their old tokens.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::ops::RangeFrom;
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime};

use async_tungstenite::tungstenite::{Error as WsError, Message};
use async_tungstenite::{WebSocketStream, client_async_with_config};
use event_listener::{Event, EventListener};
use futures_lite::{FutureExt, StreamExt};
use makima_domain::LockExt;
use makima_storage::session_lock::HEARTBEAT_INTERVAL;
use makima_storage::store::clock::epoch_ms;
use makima_storage::store::{
    AppendAck, CwdKey, HistoryEntry, JournalHead, LeaseToken, ListFilter, LockBeat, NewSession,
    RecordIn, RecordPage, SessionSummary, Setting, Store, StoreError, StoreStatus, TrustedFolder,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use smol::Timer;
use smol::channel::{self, Receiver, Sender};
use smol::net::TcpStream;
use tracing::{error, info, warn};

use crate::protocol::{
    HELLO_ID, MAX_MESSAGE_BYTES, MAX_MISSED_PONGS, PING_INTERVAL, Request, RpcError, RpcRequest,
    RpcResponse, ws_config,
};

pub const REMOTE_CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// A frame the server has not taken in this long counts as a lost
/// connection; the call it carried has timed out by then anyway.
#[cfg(not(test))]
const SEND_TIMEOUT: Duration = REMOTE_CALL_TIMEOUT;
#[cfg(test)]
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long dropping the store waits for its thread before leaving it to end
/// on its own.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const URL_SCHEME: &str = "ws://";
const WORKER_NAME: &str = "makima-store-remote";
const CONNECTION_CLOSED: &str = "connection closed before the reply";
const TIMED_OUT: &str = "timed out";
const UNNAMED_REPLY: &str = "a reply named no request";

type Ws = WebSocketStream<TcpStream>;
type Reply = SyncSender<Result<Value, StoreError>>;

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("invalid storage server url {0}: only ws://host:port/... urls are supported")]
    BadUrl(String),
    #[error("cannot reach storage server {url}: {reason}")]
    Unreachable { url: String, reason: String },
    #[error("storage server {url} refused this makima: {message}")]
    Refused {
        url: String,
        code: i64,
        message: String,
    },
    #[error("cannot start the storage client: {0}")]
    Thread(#[from] io::Error),
}

/// Where the storage server is and how to authenticate with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub url: String,
    pub token: String,
}

/// Looks up the endpoint again before each reconnect, so a rotated token or
/// a moved server is picked up; `None` keeps the last one.
pub type Rediscover = Box<dyn FnMut() -> Option<Endpoint> + Send>;

struct Call {
    request: Request,
    reply: Reply,
}

struct Shared {
    status: Mutex<StoreStatus>,
    changed: Event,
    /// Leases this makima holds, re-claimed after every reconnect.
    leases: Mutex<HashMap<String, LeaseToken>>,
    /// Why the server turns reconnects away, while it does.
    refusal: Mutex<Option<String>>,
}

impl Shared {
    fn set_status(&self, status: StoreStatus) {
        *self.status.lock_unpoisoned() = status;
        self.changed.notify(usize::MAX);
    }

    fn holds(&self, lease: &LeaseToken) -> bool {
        self.leases
            .lock_unpoisoned()
            .get(&lease.session_id)
            .is_some_and(|held| held.token == lease.token)
    }

    /// Only `lease` itself: a late answer about an older lease of the
    /// session leaves the newer one to be re-claimed.
    fn forget(&self, lease: &LeaseToken) {
        let mut leases = self.leases.lock_unpoisoned();
        if leases
            .get(&lease.session_id)
            .is_some_and(|held| held.token == lease.token)
        {
            leases.remove(&lease.session_id);
        }
    }

    /// `true` when the reason changed.
    fn set_refusal(&self, refusal: Option<String>) -> bool {
        let mut current = self.refusal.lock_unpoisoned();
        if *current == refusal {
            return false;
        }
        *current = refusal;
        drop(current);
        self.changed.notify(usize::MAX);
        true
    }
}

pub struct RemoteStore {
    shared: Arc<Shared>,
    calls: Sender<Call>,
    worker: Option<JoinHandle<()>>,
    /// Disconnects when the worker ends.
    exited: Receiver<()>,
}

impl RemoteStore {
    /// Connects and says hello before returning, so a wrong url, token or
    /// version fails here rather than on the first call.
    pub fn connect(url: &str, token: &str) -> Result<Self, ConnectError> {
        Self::connect_with(url, token, Box::new(|| None))
    }

    /// [`connect`](Self::connect), asking `rediscover` for the endpoint
    /// before every reconnect.
    pub fn connect_with(
        url: &str,
        token: &str,
        rediscover: Rediscover,
    ) -> Result<Self, ConnectError> {
        Self::start(url, token, Some(rediscover))
    }

    /// [`connect`](Self::connect) for a worker that must not outlive its
    /// daemon: once the connection drops, every call fails for good. A
    /// reconnect would take its leases back from the worker that replaced it.
    pub fn connect_once(url: &str, token: &str) -> Result<Self, ConnectError> {
        Self::start(url, token, None)
    }

    fn start(url: &str, token: &str, rediscover: Option<Rediscover>) -> Result<Self, ConnectError> {
        let ws = smol::block_on(open(url, token))?;
        let shared = Arc::new(Shared {
            status: Mutex::new(StoreStatus::Connected),
            changed: Event::new(),
            leases: Mutex::default(),
            refusal: Mutex::default(),
        });
        let (calls, inbox) = channel::unbounded();
        let (exiting, exited) = channel::bounded::<()>(1);
        let worker = thread::Builder::new().name(WORKER_NAME.to_owned()).spawn({
            let shared = Arc::clone(&shared);
            let endpoint = Endpoint {
                url: url.to_owned(),
                token: token.to_owned(),
            };
            move || {
                smol::block_on(run(endpoint, rediscover, ws, &shared, &inbox));
                drop(exiting);
            }
        })?;
        Ok(Self {
            shared,
            calls,
            worker: Some(worker),
            exited,
        })
    }

    pub(crate) fn call<T: DeserializeOwned>(
        &self,
        request: Request,
        timeout: Duration,
    ) -> Result<T, StoreError> {
        if matches!(self.status(), StoreStatus::Disconnected { .. }) {
            return Err(StoreError::Disconnected);
        }
        within_message_limit(request.payload_bytes())?;
        let (reply, outcome) = mpsc::sync_channel(1);
        self.calls
            .try_send(Call { request, reply })
            .map_err(|_| StoreError::Disconnected)?;
        let value = match outcome.recv_timeout(timeout) {
            Ok(result) => result?,
            Err(RecvTimeoutError::Timeout) => return Err(StoreError::Timeout),
            Err(RecvTimeoutError::Disconnected) => return Err(StoreError::Disconnected),
        };
        serde_json::from_value(value).map_err(|error| StoreError::Protocol(error.to_string()))
    }

    fn request<T: DeserializeOwned>(&self, request: Request) -> Result<T, StoreError> {
        self.call(request, REMOTE_CALL_TIMEOUT)
    }

    fn hold(&self, lease: &LeaseToken) {
        self.shared
            .leases
            .lock_unpoisoned()
            .insert(lease.session_id.clone(), lease.clone());
    }
}

impl Drop for RemoteStore {
    fn drop(&mut self) {
        self.calls.close();
        let Some(worker) = self.worker.take() else {
            return;
        };
        let exited = smol::block_on(
            async {
                self.exited.recv().await.ok();
                true
            }
            .or(async {
                Timer::after(SHUTDOWN_TIMEOUT).await;
                false
            }),
        );
        if exited {
            worker.join().ok();
        } else {
            warn!("storage client still busy at shutdown; left to end on its own");
        }
    }
}

fn authority(url: &str) -> Option<&str> {
    let rest = url.strip_prefix(URL_SCHEME)?;
    let authority = rest.split('/').next()?;
    (!authority.is_empty()).then_some(authority)
}

/// Opens the socket and completes the hello, within `REMOTE_CALL_TIMEOUT`.
async fn open(url: &str, token: &str) -> Result<Ws, ConnectError> {
    let address = authority(url).ok_or_else(|| ConnectError::BadUrl(url.to_owned()))?;
    let unreachable = |reason: String| ConnectError::Unreachable {
        url: url.to_owned(),
        reason,
    };
    let handshake = async {
        let stream = TcpStream::connect(address)
            .await
            .map_err(|error| unreachable(error.to_string()))?;
        stream.set_nodelay(true).ok();
        let (mut ws, _) = client_async_with_config(url, stream, Some(ws_config()))
            .await
            .map_err(|error| unreachable(error.to_string()))?;
        let outcome = roundtrip(&mut ws, HELLO_ID, Request::hello(token))
            .await
            .map_err(unreachable)?;
        match outcome {
            Ok(_) => Ok(ws),
            Err(error) => Err(ConnectError::Refused {
                url: url.to_owned(),
                code: error.code,
                message: error.message,
            }),
        }
    };
    handshake
        .or(async {
            Timer::after(REMOTE_CALL_TIMEOUT).await;
            Err(unreachable(TIMED_OUT.to_owned()))
        })
        .await
}

/// One request answered before anything else runs on the socket; the outer
/// error is a broken connection.
async fn roundtrip(
    ws: &mut Ws,
    id: u64,
    request: Request,
) -> Result<Result<Value, RpcError>, String> {
    let frame = serde_json::to_string(&RpcRequest::new(id, request)).map_err(|e| e.to_string())?;
    ws.send(Message::text(frame))
        .await
        .map_err(|error| error.to_string())?;
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let response: RpcResponse =
                    serde_json::from_str(&text).map_err(|error| error.to_string())?;
                if response.id == Some(id) {
                    return Ok(response.into_outcome());
                }
            }
            Some(Ok(Message::Close(_)) | Err(_)) | None => {
                return Err(CONNECTION_CLOSED.to_owned());
            }
            Some(Ok(_)) => {}
        }
    }
}

enum Ended {
    Lost,
    Shutdown,
}

async fn run(
    mut endpoint: Endpoint,
    mut rediscover: Option<Rediscover>,
    mut ws: Ws,
    shared: &Shared,
    inbox: &Receiver<Call>,
) {
    loop {
        if let Ended::Shutdown = session(&mut ws, inbox).await {
            ws.close(None)
                .or(async {
                    Timer::after(CLOSE_TIMEOUT).await;
                    Ok(())
                })
                .await
                .ok();
            return;
        }
        warn!(
            url = endpoint.url,
            reconnecting = rediscover.is_some(),
            "storage server connection lost"
        );
        shared.set_status(StoreStatus::Disconnected {
            since_ms: epoch_ms(SystemTime::now()),
        });
        let Some(rediscover) = &mut rediscover else {
            return refuse_until_closed(inbox).await;
        };
        let reconnected = async { Some(reconnect(&mut endpoint, rediscover, shared).await) }
            .or(async {
                refuse_until_closed(inbox).await;
                None
            })
            .await;
        let Some(next) = reconnected else {
            return;
        };
        ws = next;
        info!(url = endpoint.url, "storage server connection restored");
        shared.set_status(StoreStatus::Connected);
    }
}

/// Answers every call `Disconnected` until the store is dropped.
async fn refuse_until_closed(inbox: &Receiver<Call>) {
    while let Ok(call) = inbox.recv().await {
        call.reply.try_send(Err(StoreError::Disconnected)).ok();
    }
}

/// Retries forever: a refusal (a rotated token, a server of another
/// version) is kept as the reason the store is down, and the next attempt
/// may find it fixed.
async fn reconnect(endpoint: &mut Endpoint, rediscover: &mut Rediscover, shared: &Shared) -> Ws {
    let mut backoff = MIN_BACKOFF;
    loop {
        if let Some(found) = rediscover()
            && found != *endpoint
        {
            info!(url = found.url, "storage server endpoint changed");
            *endpoint = found;
        }
        match open(&endpoint.url, &endpoint.token).await {
            Ok(mut ws) => match within_call_timeout(reclaim(&mut ws, shared)).await {
                Ok(()) => {
                    shared.set_refusal(None);
                    return ws;
                }
                Err(reason) => {
                    shared.set_refusal(None);
                    warn!(url = endpoint.url, reason, "storage lease re-claim failed");
                }
            },
            Err(refused @ ConnectError::Refused { .. }) => {
                let reason = refused.to_string();
                if shared.set_refusal(Some(reason.clone())) {
                    error!(reason, "storage server refuses this makima; retrying");
                }
            }
            Err(error) => {
                shared.set_refusal(None);
                warn!(%error, "storage reconnect failed");
            }
        }
        Timer::after(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn within_call_timeout(work: impl Future<Output = Result<(), String>>) -> Result<(), String> {
    work.or(async {
        Timer::after(REMOTE_CALL_TIMEOUT).await;
        Err(TIMED_OUT.to_owned())
    })
    .await
}

/// Takes back every lease held before the drop, keeping its token so the
/// writer's queued appends stay valid. A lease someone else took meanwhile
/// is dropped here; the store answers its next write with `LeaseLost`. A
/// claim the server refused fails the reconnect, which is then retried, so
/// the store never reports connected with a lease it did not take back. A
/// lease released while its claim was in flight is released again, since
/// nothing would beat it.
async fn reclaim(ws: &mut Ws, shared: &Shared) -> Result<(), String> {
    let held: Vec<LeaseToken> = shared.leases.lock_unpoisoned().values().cloned().collect();
    let mut ids = HELLO_ID + 1..;
    for lease in held {
        let request = Request::Claim {
            session_id: lease.session_id.clone(),
            pid: lease.pid,
            previous: Some(lease.clone()),
        };
        let won = roundtrip(ws, next_id(&mut ids), request)
            .await?
            .map_err(|error| error.message)?;
        match serde_json::from_value::<Option<LeaseToken>>(won) {
            Ok(Some(_)) if shared.holds(&lease) => {}
            Ok(Some(_)) => {
                roundtrip(ws, next_id(&mut ids), Request::Release { lease })
                    .await?
                    .map_err(|error| error.message)?;
            }
            Ok(None) => {
                warn!(
                    session_id = lease.session_id,
                    "session lease was taken over while disconnected"
                );
                shared.forget(&lease);
            }
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(())
}

fn next_id(ids: &mut RangeFrom<u64>) -> u64 {
    ids.next().expect("request ids never run out")
}

/// Serves calls on a live socket until it breaks or the store is dropped.
async fn session(ws: &mut Ws, inbox: &Receiver<Call>) -> Ended {
    enum Step {
        Frame(Option<Result<Message, WsError>>),
        Call(Option<Call>),
        Ping,
    }
    let mut pending: HashMap<u64, Reply> = HashMap::new();
    let mut next_id = HELLO_ID + 1;
    let mut ping = Timer::interval(PING_INTERVAL);
    let mut missed_pongs = 0;
    loop {
        let step = async { Step::Frame(ws.next().await) }
            .or(async { Step::Call(inbox.recv().await.ok()) })
            .or(async {
                ping.next().await;
                Step::Ping
            })
            .await;
        match step {
            Step::Frame(Some(Ok(Message::Text(text)))) => {
                match serde_json::from_str::<RpcResponse>(&text) {
                    Ok(response) => match response.id {
                        Some(id) => {
                            if let Some(reply) = pending.remove(&id) {
                                let outcome =
                                    response.into_outcome().map_err(RpcError::into_store_error);
                                reply.try_send(outcome).ok();
                            }
                        }
                        // The server could not tell which request it failed, so
                        // every call in flight fails now rather than time out.
                        None => {
                            let error = response
                                .into_outcome()
                                .err()
                                .map_or_else(|| UNNAMED_REPLY.to_owned(), |error| error.message);
                            warn!(error, "storage server failed a request it could not read");
                            for (_, reply) in pending.drain() {
                                reply
                                    .try_send(Err(StoreError::Protocol(error.clone())))
                                    .ok();
                            }
                        }
                    },
                    Err(error) => warn!(%error, "unreadable storage server response"),
                }
            }
            Step::Frame(Some(Ok(Message::Pong(_)))) => missed_pongs = 0,
            Step::Frame(Some(Ok(Message::Close(_)) | Err(_)) | None) => return Ended::Lost,
            Step::Frame(Some(Ok(_))) => {}
            Step::Call(None) => return Ended::Shutdown,
            Step::Call(Some(Call { request, reply })) => {
                let id = next_id;
                next_id += 1;
                let frame = match encode(id, request) {
                    Ok(frame) => frame,
                    Err(error) => {
                        reply.try_send(Err(error)).ok();
                        continue;
                    }
                };
                if !send(ws, Message::text(frame)).await {
                    return Ended::Lost;
                }
                pending.insert(id, reply);
            }
            Step::Ping if missed_pongs >= MAX_MISSED_PONGS => return Ended::Lost,
            Step::Ping => {
                missed_pongs += 1;
                if !send(ws, Message::Ping(Default::default())).await {
                    return Ended::Lost;
                }
            }
        }
    }
}

/// `false` once the connection is lost, including a server that stopped
/// reading without closing it.
async fn send(ws: &mut Ws, message: Message) -> bool {
    async { ws.send(message).await.is_ok() }
        .or(async {
            Timer::after(SEND_TIMEOUT).await;
            false
        })
        .await
}

fn encode(id: u64, request: Request) -> Result<String, StoreError> {
    let frame = serde_json::to_string(&RpcRequest::new(id, request))
        .map_err(|error| StoreError::Protocol(error.to_string()))?;
    within_message_limit(frame.len())?;
    Ok(frame)
}

fn within_message_limit(bytes: usize) -> Result<(), StoreError> {
    if bytes > MAX_MESSAGE_BYTES {
        return Err(StoreError::TooLarge {
            bytes,
            limit: MAX_MESSAGE_BYTES,
        });
    }
    Ok(())
}

impl Store for RemoteStore {
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        staged: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.request(Request::PublishSession {
            lease: lease.clone(),
            head,
            staged,
            records,
        })
    }

    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.request(Request::Append {
            lease: lease.clone(),
            session_id: session_id.to_owned(),
            base_ord,
            records,
        })
    }

    fn publish_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.request(Request::PublishStage {
            lease: lease.clone(),
            session_id: session_id.to_owned(),
            base_ord,
            records,
        })
    }

    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.request(Request::RewriteLegacyStage {
            lease: lease.clone(),
            session_id: session_id.to_owned(),
            base_ord,
            records,
        })
    }

    fn rewrite_legacy_commit(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        expected_log_version: u32,
        expected_next_ord: u64,
        staged_count: u64,
    ) -> Result<AppendAck, StoreError> {
        self.request(Request::RewriteLegacyCommit {
            lease: lease.clone(),
            session_id: session_id.to_owned(),
            expected_log_version,
            expected_next_ord,
            staged_count,
        })
    }

    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError> {
        self.request(Request::JournalHead {
            session_id: session_id.to_owned(),
        })
    }

    fn records(
        &self,
        session_id: &str,
        after_ord: Option<u64>,
        limit_bytes: usize,
    ) -> Result<RecordPage, StoreError> {
        self.request(Request::Records {
            session_id: session_id.to_owned(),
            after_ord,
            limit_bytes,
        })
    }

    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError> {
        self.request(Request::List {
            filter: filter.clone(),
        })
    }

    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
        self.request(Request::Latest { cwd: cwd.clone() })
    }

    fn schema_version(&self) -> Result<u32, StoreError> {
        self.request(Request::SchemaVersion {})
    }

    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError> {
        self.request::<()>(Request::DeleteSession {
            session_id: session_id.to_owned(),
            own: own.cloned(),
        })?;
        self.shared.leases.lock_unpoisoned().remove(session_id);
        Ok(())
    }

    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError> {
        let won: Option<LeaseToken> = self.request(Request::Claim {
            session_id: session_id.to_owned(),
            pid,
            previous: previous.cloned(),
        })?;
        if let Some(lease) = &won {
            self.hold(lease);
        }
        Ok(won)
    }

    /// A beat that does not come back within one interval is a missed beat,
    /// not a lost lease: the append fence keeps writes correct meanwhile.
    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError> {
        let beat = match self.call(
            Request::Heartbeat {
                lease: lease.clone(),
            },
            HEARTBEAT_INTERVAL,
        ) {
            Err(StoreError::Timeout) => return Ok(LockBeat::Held),
            beat => beat?,
        };
        match beat {
            LockBeat::Lost => self.shared.forget(lease),
            LockBeat::Held | LockBeat::Claimed => self.hold(lease),
        }
        Ok(beat)
    }

    /// Forgotten first: a release that fails while disconnected must not
    /// have the reconnect claim the lease back for nobody.
    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError> {
        self.shared.forget(lease);
        self.request(Request::Release {
            lease: lease.clone(),
        })
    }

    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError> {
        self.request(Request::OpenElsewhere {
            session_id: session_id.to_owned(),
            own: own.cloned(),
        })
    }

    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
        self.request(Request::Settings {
            keys: keys.to_vec(),
        })
    }

    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError> {
        self.request(Request::PutSettings {
            expected: expected.to_vec(),
            writes: writes.to_vec(),
        })
    }

    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError> {
        self.request(Request::PushRecentModel {
            model: model.to_owned(),
            max,
        })
    }

    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        self.request(Request::RecentModels { limit })
    }

    fn push_input_history(&self, entry: &str, cap: usize) -> Result<u64, StoreError> {
        self.request(Request::PushInputHistory {
            entry: entry.to_owned(),
            cap,
        })
    }

    fn input_history(&self, limit: usize) -> Result<Vec<HistoryEntry>, StoreError> {
        self.request(Request::InputHistory { limit })
    }

    fn remove_input_history(&self, id: u64) -> Result<bool, StoreError> {
        self.request(Request::RemoveInputHistory { id })
    }

    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError> {
        self.request(Request::TrustedFolders {})
    }

    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError> {
        self.request(Request::TrustFolder {
            path: path.to_owned(),
            files: files.to_vec(),
        })
    }

    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError> {
        self.request(Request::CoverTrustedFile {
            path: path.to_owned(),
            file: file.to_owned(),
        })
    }

    fn reject_folder(&self, path: &str) -> Result<bool, StoreError> {
        self.request(Request::RejectFolder {
            path: path.to_owned(),
        })
    }

    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError> {
        self.request(Request::ForgetFolder {
            candidates: candidates.to_vec(),
        })
    }

    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError> {
        self.request(Request::PluginStateGet {
            lease: lease.clone(),
            plugin: plugin.to_owned(),
            key: key.to_owned(),
        })
    }

    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError> {
        self.request(Request::PluginStatePut {
            lease: lease.clone(),
            plugin: plugin.to_owned(),
            key: key.to_owned(),
            value: value.to_owned(),
        })
    }

    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError> {
        self.request(Request::PluginStateDelete {
            lease: lease.clone(),
            plugin: plugin.to_owned(),
            key: key.to_owned(),
        })
    }

    fn status(&self) -> StoreStatus {
        *self.shared.status.lock_unpoisoned()
    }

    fn subscribe_status(&self) -> EventListener {
        self.shared.changed.listen()
    }

    fn refusal(&self) -> Option<String> {
        self.shared.refusal.lock_unpoisoned().clone()
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case("ws://127.0.0.1:7744/v1/store", Some("127.0.0.1:7744"); "with_path")]
    #[test_case("ws://host:1", Some("host:1"); "without_path")]
    #[test_case("wss://host:1/v1/store", None; "tls_scheme")]
    #[test_case("ws:///v1/store", None; "no_host")]
    fn authority_of_url(url: &str, expected: Option<&str>) {
        assert_eq!(authority(url), expected);
    }
}
