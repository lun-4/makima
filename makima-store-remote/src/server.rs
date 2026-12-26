//! `storage serve`: one [`SqliteStore`] shared by many remote makimas. Each
//! call runs on the blocking pool and lease times come from the store's own
//! clock, so host and VM clocks never mix. A connection's leases are released
//! when it closes.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as HttpRequest, Response as HttpResponse,
};
use async_tungstenite::tungstenite::http::StatusCode;
use async_tungstenite::tungstenite::{Error as WsError, Message};
use async_tungstenite::{WebSocketReceiver, WebSocketSender, accept_hdr_async_with_config};
#[cfg(test)]
use event_listener::IntoNotification;
use futures_lite::future::zip;
use futures_lite::{FutureExt, StreamExt};
use makima_domain::LockExt;
use makima_storage::store::{
    LOAD_PAGE_BYTES, LeaseToken, LockBeat, SqliteStore, Store, StoreError,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smol::channel::{self, Receiver, Sender, TrySendError};
use smol::lock::{Semaphore, SemaphoreGuardArc};
use smol::net::{TcpListener, TcpStream};
use smol::{LocalExecutor, Task, Timer};
use tracing::{debug, info, warn};

use crate::protocol::{
    INVALID_REQUEST, MAKIMA_VERSION, MAX_MESSAGE_BYTES, MAX_MISSED_PONGS, NOT_READY, NOT_READY_MSG,
    PING_INTERVAL, PROTOCOL_MISMATCH, PROTOCOL_VERSION, Request, RpcError, RpcRequest, RpcResponse,
    STORE_PATH, UNAUTHORIZED, UNAUTHORIZED_MSG, Welcome, mismatch_message, token_matches,
    ws_config,
};

const ACCEPT_RETRY: Duration = Duration::from_millis(100);
/// A peer that has not finished the WebSocket upgrade by then is dropped.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A peer that has not said hello by then is dropped, however many frames
/// it sends meanwhile.
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// Calls one connection may run at once; past that its frames wait in the
/// socket, so one client cannot fill the blocking pool.
const MAX_CALLS: usize = 16;
/// Connections still in the upgrade or waiting for hello; past that a new
/// one is closed at once. Their frames may be as large as an accepted
/// client's (the frame limit cannot change mid-stream), so this bounds
/// what peers without the token can make the server buffer.
const MAX_UNWELCOMED: usize = 16;
/// Replies waiting for a peer to read them; one that lets more pile up is
/// not reading and is dropped.
const OUTBOUND_QUEUE: usize = 256;
/// How long the replies queued when a connection ends may take to drain.
const DRAIN_GRACE: Duration = Duration::from_secs(5);
const HOLDER_PREFIX: &str = "remote:";
/// Why a client that lets [`OUTBOUND_QUEUE`] replies pile up is dropped.
pub(crate) const NOT_READING: &str = "not reading its replies";
const REPEATED_HELLO_MSG: &str = "hello was already accepted";

/// Every lease a connection holds, by session, with the generation of the
/// connection that holds it. A client that reconnects before the server
/// notices its old socket died takes its leases over, same token, on the
/// newer connection, and nothing the old socket still runs moves them back.
/// A lease with a new token was claimed after the old one lapsed, so it
/// moves to whichever connection claimed it, older or not.
type Leases = Arc<Mutex<HashMap<String, (u64, LeaseToken)>>>;

/// What one connection may cost the server.
pub(crate) struct Limits {
    pub handshake_timeout: Duration,
    pub hello_timeout: Duration,
    pub outbound_queue: usize,
    pub max_reply_bytes: usize,
    pub max_calls: usize,
    pub max_unwelcomed: usize,
    /// The largest records page a client may ask for: the store builds a
    /// page whole before the reply cap can refuse it.
    pub max_page_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            handshake_timeout: HANDSHAKE_TIMEOUT,
            hello_timeout: HELLO_TIMEOUT,
            outbound_queue: OUTBOUND_QUEUE,
            max_reply_bytes: MAX_MESSAGE_BYTES,
            max_calls: MAX_CALLS,
            max_unwelcomed: MAX_UNWELCOMED,
            max_page_bytes: LOAD_PAGE_BYTES,
        }
    }
}

/// Where a connection's replies go. A full queue signals `overflow` instead
/// of growing.
#[derive(Clone)]
struct Outbox {
    messages: Sender<Message>,
    overflow: Sender<()>,
    max_reply_bytes: usize,
}

impl Outbox {
    fn send(&self, message: Message) {
        if let Err(TrySendError::Full(_)) = self.messages.try_send(message) {
            self.overflow.try_send(()).ok();
        }
    }

    /// A reply too large for one frame goes out as an error naming its size,
    /// so the call fails at once and the connection stays up.
    fn respond(&self, id: Option<u64>, outcome: Result<Value, RpcError>) {
        let mut text = encode_response(id, outcome);
        if text.len() > self.max_reply_bytes {
            let too_large = StoreError::TooLarge {
                bytes: text.len(),
                limit: self.max_reply_bytes,
            };
            text = encode_response(id, Err(RpcError::from(&too_large)));
        }
        self.send(Message::text(text));
    }
}

/// Just the id of a request that does not parse, so its error can name it.
#[derive(Deserialize)]
struct RequestId {
    id: u64,
}

pub struct Server {
    store: Arc<SqliteStore>,
    token: String,
    leases: Leases,
    generations: AtomicU64,
    limits: Limits,
    /// Notified with the reason once a connection is gone.
    #[cfg(test)]
    pub(crate) closed: event_listener::Event<&'static str>,
}

/// Serves until `shutdown` resolves, on the calling thread.
pub fn serve_blocking(
    store: Arc<SqliteStore>,
    listener: std::net::TcpListener,
    token: String,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let listener = TcpListener::try_from(listener)?;
    smol::block_on(Server::new(store, token).serve(&listener, shutdown))
}

impl Server {
    pub fn new(store: Arc<SqliteStore>, token: String) -> Self {
        Self::with_limits(store, token, Limits::default())
    }

    pub(crate) fn with_limits(store: Arc<SqliteStore>, token: String, limits: Limits) -> Self {
        Self {
            store,
            token,
            leases: Leases::default(),
            generations: AtomicU64::new(0),
            limits,
            #[cfg(test)]
            closed: event_listener::Event::with_tag(),
        }
    }

    /// Accepts until `shutdown` resolves, then closes every connection,
    /// releasing its leases, before returning.
    pub async fn serve(
        &self,
        listener: &TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        let executor = LocalExecutor::new();
        let (stop_tx, stop_rx) = channel::bounded::<()>(1);
        let mut connections: Vec<Task<()>> = Vec::new();
        let unwelcomed = Arc::new(Semaphore::new(self.limits.max_unwelcomed));
        let accept = async {
            loop {
                match listener.accept().await {
                    Ok((stream, peer)) => {
                        let Some(slot) = unwelcomed.try_acquire_arc() else {
                            debug!(%peer, "storage connection dropped: too many await hello");
                            continue;
                        };
                        connections.retain(|task| !task.is_finished());
                        connections.push(executor.spawn(self.connection(
                            stream,
                            peer,
                            stop_rx.clone(),
                            slot,
                        )));
                    }
                    Err(error) => {
                        warn!(%error, "storage server accept failed");
                        Timer::after(ACCEPT_RETRY).await;
                    }
                }
            }
        };
        executor.run(accept.or(shutdown)).await;
        drop(stop_tx);
        executor
            .run(async {
                for connection in connections {
                    connection.await;
                }
            })
            .await;
        Ok(())
    }

    /// `slot` counts the connection as unwelcomed until its hello is
    /// accepted.
    async fn connection(
        &self,
        stream: TcpStream,
        peer: SocketAddr,
        stop: Receiver<()>,
        slot: SemaphoreGuardArc,
    ) {
        let handshake = accept_hdr_async_with_config(stream, check_path, Some(ws_config()));
        let (reason, generation) = match handshake
            .or(async {
                stop.recv().await.ok();
                Err(io::Error::from(io::ErrorKind::Interrupted).into())
            })
            .or(async {
                Timer::after(self.limits.handshake_timeout).await;
                Err(io::Error::from(io::ErrorKind::TimedOut).into())
            })
            .await
        {
            Ok(ws) => {
                info!(%peer, "storage client connected");
                let (sender, receiver) = ws.split();
                let (messages, queued) = channel::bounded(self.limits.outbound_queue);
                let (overflow, overflowed) = channel::bounded(1);
                let outbox = Outbox {
                    messages,
                    overflow,
                    max_reply_bytes: self.limits.max_reply_bytes,
                };
                let (ended, reader_ended) = channel::bounded::<()>(1);
                let generation = self.generations.fetch_add(1, Ordering::Relaxed);
                let reader = async {
                    let reason = self
                        .read_loop(receiver, peer, generation, outbox, overflowed, stop, slot)
                        .await;
                    drop(ended);
                    reason
                };
                let writer = write_loop(sender, queued).or(async {
                    reader_ended.recv().await.ok();
                    Timer::after(DRAIN_GRACE).await;
                });
                let (reason, ()) = zip(reader, writer).await;
                (reason, generation)
            }
            Err(error) => {
                debug!(%peer, %error, "storage handshake failed");
                return;
            }
        };
        self.release_all(peer, generation).await;
        info!(%peer, reason, "storage client disconnected");
        #[cfg(test)]
        self.closed.notify(usize::MAX.tag(reason));
    }

    #[expect(clippy::too_many_arguments)]
    async fn read_loop(
        &self,
        mut receiver: WebSocketReceiver<TcpStream>,
        peer: SocketAddr,
        generation: u64,
        out: Outbox,
        overflowed: Receiver<()>,
        stop: Receiver<()>,
        slot: SemaphoreGuardArc,
    ) -> &'static str {
        enum Step {
            Frame(Option<Result<Message, WsError>>, SemaphoreGuardArc),
            Ping,
            NoHello,
            Stop,
            Overflow,
        }
        let holder: Arc<str> = holder(peer, generation).into();
        let mut ping = Timer::interval(PING_INTERVAL);
        let mut hello_deadline = Timer::after(self.limits.hello_timeout);
        let permits = Arc::new(Semaphore::new(self.limits.max_calls));
        let mut missed_pongs = 0;
        let mut unwelcomed = Some(slot);
        let mut calls: Vec<Task<()>> = Vec::new();
        let reason = loop {
            // Left first: a peer that keeps frames coming must not starve
            // a stop, an overflow, the hello deadline or a ping.
            let step = async {
                stop.recv().await.ok();
                Step::Stop
            }
            .or(async {
                overflowed.recv().await.ok();
                Step::Overflow
            })
            .or(async {
                (&mut hello_deadline).await;
                Step::NoHello
            })
            .or(async {
                ping.next().await;
                Step::Ping
            })
            .or(async {
                let permit = permits.acquire_arc().await;
                Step::Frame(receiver.next().await, permit)
            })
            .await;
            let (text, permit) = match step {
                Step::Frame(Some(Ok(Message::Text(text))), permit) => (text, permit),
                Step::Frame(Some(Ok(Message::Pong(_))), _) => {
                    missed_pongs = 0;
                    continue;
                }
                Step::Frame(Some(Ok(Message::Close(_)) | Err(_)) | None, _) => break "closed",
                Step::Frame(Some(Ok(_)), _) => continue,
                Step::NoHello => break "no hello",
                Step::Ping if missed_pongs >= MAX_MISSED_PONGS => break "missed pongs",
                Step::Ping => {
                    missed_pongs += 1;
                    out.send(Message::Ping(Default::default()));
                    continue;
                }
                Step::Stop => break "server shutdown",
                Step::Overflow => break NOT_READING,
            };
            let request = match serde_json::from_str::<RpcRequest>(&text) {
                Ok(request) => request,
                Err(error) => {
                    let id = serde_json::from_str::<RequestId>(&text)
                        .ok()
                        .map(|request| request.id);
                    out.respond(id, Err(RpcError::new(INVALID_REQUEST, error.to_string())));
                    continue;
                }
            };
            if unwelcomed.is_some() {
                let id = request.id;
                match self.hello(request.request) {
                    Ok(welcome) => {
                        unwelcomed = None;
                        out.respond(Some(id), Ok(welcome));
                        hello_deadline = Timer::never();
                        continue;
                    }
                    Err(error) => {
                        warn!(%peer, code = error.code, message = %error.message, "storage client refused");
                        out.respond(Some(id), Err(error));
                        break "refused";
                    }
                }
            }
            calls.retain(|call| !call.is_finished());
            let held = HeldLeases {
                leases: Arc::clone(&self.leases),
                generation,
            };
            calls.push(self.call(
                request,
                peer,
                Arc::clone(&holder),
                held,
                out.clone(),
                permit,
            ));
        };
        for call in calls {
            call.await;
        }
        reason
    }

    fn hello(&self, request: Request) -> Result<Value, RpcError> {
        let Request::Hello {
            token,
            protocol_version,
            makima_version,
        } = request
        else {
            return Err(RpcError::new(NOT_READY, NOT_READY_MSG));
        };
        if !token_matches(&self.token, &token) {
            return Err(RpcError::new(UNAUTHORIZED, UNAUTHORIZED_MSG));
        }
        if protocol_version != PROTOCOL_VERSION {
            let message = mismatch_message(
                MAKIMA_VERSION,
                PROTOCOL_VERSION,
                &makima_version,
                protocol_version,
            );
            return Err(RpcError::new(PROTOCOL_MISMATCH, message));
        }
        Ok(serde_json::to_value(Welcome::default()).expect("welcome serializes"))
    }

    fn call(
        &self,
        request: RpcRequest,
        peer: SocketAddr,
        holder: Arc<str>,
        held: HeldLeases,
        out: Outbox,
        permit: SemaphoreGuardArc,
    ) -> Task<()> {
        let store = Arc::clone(&self.store);
        let max_page_bytes = self.limits.max_page_bytes;
        smol::unblock(move || {
            let _permit = permit;
            let started = Instant::now();
            let RpcRequest {
                id, mut request, ..
            } = request;
            if let Request::Records { limit_bytes, .. } = &mut request {
                *limit_bytes = (*limit_bytes).min(max_page_bytes);
            }
            let method = request.method();
            let session_id = request.session_id().map(str::to_owned);
            let outcome = dispatch(&store, &holder, &held, request);
            debug!(
                %peer,
                method,
                session_id,
                elapsed_ms = started.elapsed().as_millis(),
                error = outcome.as_ref().err().map(tracing::field::display),
                "storage call"
            );
            out.respond(Some(id), outcome.map_err(|error| RpcError::from(&error)));
        })
    }

    /// Releases only leases this connection claimed last, so one another
    /// connection reclaimed meanwhile stays.
    async fn release_all(&self, peer: SocketAddr, generation: u64) {
        let mut held = Vec::new();
        self.leases.lock_unpoisoned().retain(|_, (holder, lease)| {
            let ours = *holder == generation;
            if ours {
                held.push(lease.clone());
            }
            !ours
        });
        if held.is_empty() {
            return;
        }
        let store = Arc::clone(&self.store);
        let holder = holder(peer, generation);
        smol::unblock(move || {
            for lease in held {
                if let Err(error) = store.release_as(&lease, &holder) {
                    warn!(%peer, %error, session_id = lease.session_id, "lease release on disconnect failed");
                }
            }
        })
        .await;
    }
}

/// Unique per connection: a client reconnecting from the same source port
/// must not match the holder its old connection claimed under.
pub(crate) fn holder(peer: SocketAddr, generation: u64) -> String {
    format!("{HOLDER_PREFIX}{peer}#{generation}")
}

fn check_path(
    request: &HttpRequest,
    response: HttpResponse,
) -> Result<HttpResponse, ErrorResponse> {
    if request.uri().path() == STORE_PATH {
        return Ok(response);
    }
    let mut error = ErrorResponse::new(Some(format!("this server only serves {STORE_PATH}")));
    *error.status_mut() = StatusCode::NOT_FOUND;
    Err(error)
}

async fn write_loop(mut sender: WebSocketSender<TcpStream>, out: Receiver<Message>) {
    while let Ok(message) = out.recv().await {
        if sender.send(message).await.is_err() {
            return;
        }
    }
    sender.close(None).await.ok();
}

fn encode_response(id: Option<u64>, outcome: Result<Value, RpcError>) -> String {
    serde_json::to_string(&RpcResponse::new(id, outcome)).expect("responses serialize")
}

fn reply(value: impl Serialize) -> Result<Value, StoreError> {
    serde_json::to_value(value).map_err(|error| StoreError::Protocol(error.to_string()))
}

/// The server's lease map as seen by one connection.
struct HeldLeases {
    leases: Leases,
    generation: u64,
}

impl HeldLeases {
    /// Whether a newer connection took this very lease over: a call the old
    /// socket still runs after a reconnect must not move it back.
    fn superseded(&self, lease: &LeaseToken) -> bool {
        self.leases
            .lock_unpoisoned()
            .get(&lease.session_id)
            .is_some_and(|(holder, held)| held.token == lease.token && *holder > self.generation)
    }

    fn hold(&self, lease: LeaseToken) {
        let mut leases = self.leases.lock_unpoisoned();
        if leases
            .get(&lease.session_id)
            .is_none_or(|(holder, held)| held.token != lease.token || *holder <= self.generation)
        {
            leases.insert(lease.session_id.clone(), (self.generation, lease));
        }
    }

    /// Only `lease` itself, held by this connection: a late answer about an
    /// older lease of the session leaves the newer one tracked.
    fn drop_ours(&self, lease: &LeaseToken) {
        let mut leases = self.leases.lock_unpoisoned();
        if leases
            .get(&lease.session_id)
            .is_some_and(|(holder, held)| *holder == self.generation && held.token == lease.token)
        {
            leases.remove(&lease.session_id);
        }
    }

    fn forget(&self, session_id: &str) {
        self.leases.lock_unpoisoned().remove(session_id);
    }
}

fn dispatch(
    store: &SqliteStore,
    holder: &str,
    leases: &HeldLeases,
    request: Request,
) -> Result<Value, StoreError> {
    match request {
        Request::Hello { .. } => Err(StoreError::Protocol(REPEATED_HELLO_MSG.to_owned())),
        Request::PublishSession {
            lease,
            head,
            staged,
            records,
        } => reply(store.publish_session(&lease, head, staged, records)?),
        Request::Append {
            lease,
            session_id,
            base_ord,
            records,
        } => reply(store.append(&lease, &session_id, base_ord, records)?),
        Request::PublishStage {
            lease,
            session_id,
            base_ord,
            records,
        } => reply(store.publish_stage(&lease, &session_id, base_ord, records)?),
        Request::RewriteLegacyStage {
            lease,
            session_id,
            base_ord,
            records,
        } => reply(store.rewrite_legacy_stage(&lease, &session_id, base_ord, records)?),
        Request::RewriteLegacyCommit {
            lease,
            session_id,
            expected_log_version,
            expected_next_ord,
            staged_count,
        } => reply(store.rewrite_legacy_commit(
            &lease,
            &session_id,
            expected_log_version,
            expected_next_ord,
            staged_count,
        )?),
        Request::JournalHead { session_id } => reply(store.journal_head(&session_id)?),
        Request::Records {
            session_id,
            after_ord,
            limit_bytes,
        } => reply(store.records(&session_id, after_ord, limit_bytes)?),
        Request::List { filter } => reply(store.list(&filter)?),
        Request::Latest { cwd } => reply(store.latest(&cwd)?),
        Request::SchemaVersion {} => reply(store.schema_version()?),
        Request::DeleteSession { session_id, own } => {
            store.delete_session(&session_id, own.as_ref())?;
            leases.forget(&session_id);
            reply(())
        }
        Request::Claim {
            session_id,
            pid,
            previous,
        } => {
            let won = store.claim_as(&session_id, pid, previous.as_ref(), holder)?;
            if let Some(lease) = &won {
                leases.hold(lease.clone());
            }
            reply(won)
        }
        Request::Heartbeat { lease } if leases.superseded(&lease) => reply(LockBeat::Held),
        Request::Heartbeat { lease } => {
            let beat = store.heartbeat_as(&lease, holder)?;
            match beat {
                LockBeat::Lost => leases.drop_ours(&lease),
                LockBeat::Held | LockBeat::Claimed => leases.hold(lease),
            }
            reply(beat)
        }
        Request::Release { lease } => {
            store.release_as(&lease, holder)?;
            leases.drop_ours(&lease);
            reply(())
        }
        Request::OpenElsewhere { session_id, own } => {
            reply(store.open_elsewhere(&session_id, own.as_ref())?)
        }
        Request::Settings { keys } => reply(store.settings(&keys)?),
        Request::PutSettings { expected, writes } => reply(store.put_settings(&expected, &writes)?),
        Request::PushRecentModel { model, max } => reply(store.push_recent_model(&model, max)?),
        Request::RecentModels { limit } => reply(store.recent_models(limit)?),
        Request::PushInputHistory { entry, cap } => reply(store.push_input_history(&entry, cap)?),
        Request::InputHistory { limit } => reply(store.input_history(limit)?),
        Request::RemoveInputHistory { id } => reply(store.remove_input_history(id)?),
        Request::TrustedFolders {} => reply(store.trusted_folders()?),
        Request::TrustFolder { path, files } => reply(store.trust_folder(&path, &files)?),
        Request::CoverTrustedFile { path, file } => reply(store.cover_trusted_file(&path, &file)?),
        Request::RejectFolder { path } => reply(store.reject_folder(&path)?),
        Request::ForgetFolder { candidates } => reply(store.forget_folder(&candidates)?),
        Request::PluginStateGet { lease, plugin, key } => {
            reply(store.plugin_state_get(&lease, &plugin, &key)?)
        }
        Request::PluginStatePut {
            lease,
            plugin,
            key,
            value,
        } => reply(store.plugin_state_put(&lease, &plugin, &key, &value)?),
        Request::PluginStateDelete { lease, plugin, key } => {
            reply(store.plugin_state_delete(&lease, &plugin, &key)?)
        }
    }
}
