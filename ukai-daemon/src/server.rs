//! The daemon's loopback listener.

use std::{
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    pin::pin,
    process,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use futures_lite::{
    AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, FutureExt,
    io::{AsyncBufRead, BufReader},
};
use makima_protocol::{
    hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION,
    rpc::{
        INVALID_REQUEST, Message, Notification, Request as RpcRequest, RequestId, Response,
        RpcError,
    },
};
use makima_storage::{
    StateDir, StorageError,
    lock::LockError,
    store::{Store, StoreError, UkaiStore, sqlite::supported_schema},
};
use makima_store_remote::{discovery::HostId, protocol::token_matches};
use serde::Serialize;
use serde_json::{Value, json};
use smol::{
    LocalExecutor, Timer,
    net::{TcpListener, TcpStream},
};
use thiserror::Error;
use ukai_client::DaemonFile;
use ukai_directory::{Directory, NodeId};
use ukai_net::{Address, Net, NetError, Relay};
use ukai_protocol::{
    EVENT, Event, FAILED_CODE, HELLO, Hello, NOT_ADOPTED_CODE, PROTOCOL_VERSION, Push,
    REFUSED_CODE, Refusal, Request, Welcome,
};

use crate::{
    channel::{self, Incoming, Outgoing, Pipe},
    copies::{Copies, CopyError},
    discovery::{Announcement, token},
    fleet::{Fleet, Parts},
    mesh::{Mesh, MeshError},
    plugins::{Backing, News, PluginOptions, Plugins},
    projects::{self, ProjectError},
    starting::Starter,
    state::{Now, State, StateError},
    threads::{AdoptionError, ThreadError, Threads, WorkerOptions},
};

const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// A client that has not shown the token may not make the daemon buffer much.
const MAX_HELLO_BYTES: u64 = 16 * 1024;
const MAX_MESSAGE_BYTES: u64 = 64 << 20;
/// Events a client may leave unread before it is dropped.
const MAX_QUEUED: usize = 1024;
const ACCEPT_RETRY: Duration = Duration::from_millis(100);
/// Pushes that wait for a client.
const KEPT_PUSHES: usize = 50;
/// Of what a client sends, read at once.
const READ_BYTES: usize = 64 << 10;
/// How long a stopping daemon waits for unfinished copies to be deleted.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Options {
    /// makima's state directory, where local processes look for the daemon.
    pub state: StateDir,
    /// ukai's own directory, which holds `ukai.db`.
    pub ukai: PathBuf,
    /// Where copies of projects land.
    pub projects: PathBuf,
    /// Where threads without a project work, each in a folder of its own.
    pub scratch: PathBuf,
    pub makima_version: String,
    /// `makima.db`, watched for migrations by newer makimas.
    pub store: Arc<dyn Store>,
    pub migration_poll: Duration,
    pub network: Network,
    pub workers: WorkerOptions,
    pub plugins: PluginOptions,
    pub now: Now,
}

#[derive(Clone, Debug)]
pub struct Network {
    pub relay: Relay,
    /// Publishes this node's address and looks others up by id.
    pub discovery: bool,
    /// Every interface when `None`.
    pub bind: Option<SocketAddr>,
    /// How often nodes that are away are dialed again.
    pub redial: Duration,
}

#[derive(Debug, Error)]
pub enum StartError {
    #[error("a ukai daemon already runs on this machine")]
    AlreadyRunning,
    #[error(transparent)]
    Lock(LockError),
    #[error(transparent)]
    State(#[from] StateError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Net(#[from] NetError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Debug, Error)]
enum RequestError {
    #[error(transparent)]
    Project(#[from] ProjectError),
    #[error(transparent)]
    Mesh(#[from] MeshError),
    #[error(transparent)]
    Copy(#[from] CopyError),
    #[error(transparent)]
    Thread(#[from] ThreadError),
    #[error(transparent)]
    Adoption(#[from] AdoptionError),
    #[error("{0}")]
    Plugins(String),
    #[error("{0}")]
    Threads(RpcError),
}

impl From<RequestError> for RpcError {
    fn from(error: RequestError) -> Self {
        match error {
            RequestError::Copy(error) => error.into(),
            RequestError::Threads(error) => error,
            RequestError::Adoption(AdoptionError::Refused(error)) => {
                Self::new(NOT_ADOPTED_CODE, error.to_string())
            }
            error => Self::new(FAILED_CODE, error.to_string()),
        }
    }
}

pub struct Daemon {
    shared: Shared,
    threads: Threads,
    plugins: Plugins,
    fleet: Arc<Fleet>,
    listener: std::net::TcpListener,
    store: Arc<dyn Store>,
    migration_poll: Duration,
    _announcement: Announcement,
}

#[derive(Clone)]
struct Shared {
    state: Arc<State>,
    mesh: Arc<Mesh>,
    copies: Arc<Copies>,
    clients: Arc<Clients>,
    threads: Threads,
    plugins: Plugins,
    fleet: Arc<Fleet>,
    token: Arc<str>,
    makima_version: Arc<str>,
}

#[derive(Default)]
pub(crate) struct Clients {
    outboxes: Mutex<Vec<flume::Sender<String>>>,
    /// Told to every client that attaches from now on.
    standing: Mutex<Option<Event>>,
    plugins: OnceLock<Plugins>,
    /// The newest per thread, while there is no client.
    kept: Mutex<Vec<Push>>,
    /// Connections of devices with a token. Dropping the sender ends one.
    devices: Mutex<Vec<(NodeId, flume::Sender<()>)>>,
}

impl Clients {
    fn attach(&self, outbox: &flume::Sender<String>) {
        let mut outboxes = lock(&self.outboxes);
        if let Some(event) = &*lock(&self.standing) {
            send_event(outbox, event);
        }
        for push in lock(&self.kept).drain(..) {
            send_event(outbox, &Event::Push(push));
        }
        outboxes.push(outbox.clone());
    }

    /// For a connection that carries something else from now on.
    fn detach(&self, outbox: &flume::Sender<String>) {
        lock(&self.outboxes).retain(|other| !other.same_channel(outbox));
    }

    /// Tells every client, or else the next one.
    pub(crate) fn push(&self, push: Push) {
        let mut outboxes = lock(&self.outboxes);
        let event = Event::Push(push.clone());
        outboxes.retain(|outbox| send_event(outbox, &event));
        if !outboxes.is_empty() {
            return;
        }
        let mut kept = lock(&self.kept);
        kept.retain(|other| push.thread.is_none() || other.thread != push.thread);
        kept.push(push);
        let extra = kept.len().saturating_sub(KEPT_PUSHES);
        kept.drain(..extra);
    }

    pub(crate) fn threads_changed(&self) {
        self.broadcast(&Event::ThreadsChanged);
    }

    /// The receiver closes once the device is revoked.
    fn device(&self, node: NodeId) -> flume::Receiver<()> {
        let (open, closed) = flume::bounded(0);
        let mut devices = lock(&self.devices);
        devices.retain(|(_, open)| !open.is_disconnected());
        devices.push((node, open));
        closed
    }

    /// Ends the connections of revoked devices.
    pub(crate) fn cut_revoked(&self, directory: &Directory) {
        lock(&self.devices).retain(|(node, _)| !directory.is_revoked(*node));
    }

    fn tell_plugins(&self, news: News) {
        if let Some(plugins) = self.plugins.get() {
            plugins.tell(news);
        }
    }

    pub(crate) fn broadcast(&self, event: &Event) {
        if *event == Event::DirectoryChanged {
            self.tell_plugins(News::Directory);
        }
        lock(&self.outboxes).retain(|outbox| send_event(outbox, event));
    }

    fn announce(&self, event: Event) {
        if let Event::RestartNeeded { message } = &event {
            self.tell_plugins(News::Warning(message.clone()));
        }
        let mut outboxes = lock(&self.outboxes);
        outboxes.retain(|outbox| send_event(outbox, &event));
        *lock(&self.standing) = Some(event);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// `false` once the client is gone or does not read.
fn send_event(outbox: &flume::Sender<String>, event: &Event) -> bool {
    encode(Notification::new(EVENT, event).map(Message::Notification))
        .is_some_and(|line| outbox.try_send(line).is_ok())
}

fn encode(message: Result<Message, serde_json::Error>) -> Option<String> {
    let line = message
        .map_err(Into::into)
        .and_then(|message| message.encode());
    line.inspect_err(|error| tracing::error!(%error, "message not encoded"))
        .ok()
}

impl Daemon {
    /// Opens `ukai.db`, listens on loopback and writes `daemon.json`. Blocks on the disk.
    pub fn start(options: Options) -> Result<Self, StartError> {
        let Options {
            state,
            ukai,
            projects,
            scratch,
            makima_version,
            store,
            migration_poll,
            network,
            workers,
            plugins,
            now,
        } = options;
        let mut announcement = Announcement::lock(&state).map_err(|error| match error {
            LockError::Held { .. } => StartError::AlreadyRunning,
            error => StartError::Lock(error),
        })?;
        if let Err(error) = ukai_transfer::clean(&projects) {
            tracing::warn!(%error, folder = %projects.display(), "unfinished copies not removed");
        }
        let host_id = HostId::current()?;
        let node = Arc::new(State::load(
            UkaiStore::open(&ukai)?,
            &host_id.hostname,
            now,
        )?);
        let (plugins, unstarted) = Plugins::new(plugins);
        let spawner = Arc::clone(&workers.spawner);
        let poll = workers.idle_poll;
        let (happened, happenings) = flume::unbounded();
        let threads = Threads::load(Arc::clone(&node), workers, plugins.clone(), happened)?;
        let net = Net::start(ukai_net::Options {
            secret: node.secret(),
            relay: network.relay,
            discovery: network.discovery,
            bind: network.bind,
        })?;
        let clients = Arc::new(Clients {
            plugins: plugins.clone().into(),
            ..Clients::default()
        });
        let mesh = Arc::new(Mesh::new(
            Arc::clone(&node),
            Arc::clone(&clients),
            net,
            network.redial,
        ));
        let copies = Arc::new(Copies::new(
            Arc::clone(&node),
            Arc::clone(&clients),
            Arc::clone(&mesh),
            plugins.clone(),
            projects,
        ));
        let listener = std::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
        let token = token(&state)?;
        announcement.publish(
            &state,
            &DaemonFile {
                port: listener.local_addr()?.port(),
                pid: process::id(),
                makima_version: makima_version.clone(),
                protocol_version: PROTOCOL_VERSION,
                worker_protocol_version: WORKER_PROTOCOL_VERSION,
                host_id,
                token: token.clone(),
            },
        )?;
        let starter = Arc::new(Starter::new(
            Arc::clone(&node),
            Arc::clone(&copies),
            threads.clone(),
            scratch,
        ));
        let fleet = Arc::new(Fleet::new(Parts {
            state: Arc::clone(&node),
            mesh: Arc::clone(&mesh),
            copies: Arc::clone(&copies),
            threads: threads.clone(),
            starter,
            clients: Arc::clone(&clients),
            plugins: plugins.clone(),
            store: Arc::clone(&store),
            poll,
            happened: happenings,
        }));
        unstarted.start(Backing {
            state: Arc::clone(&node),
            mesh: Arc::clone(&mesh),
            copies: Arc::clone(&copies),
            clients: Arc::clone(&clients),
            threads: threads.clone(),
            fleet: Arc::clone(&fleet),
            spawner,
        })?;
        Ok(Self {
            shared: Shared {
                state: node,
                mesh,
                copies,
                clients,
                threads: threads.clone(),
                plugins: plugins.clone(),
                fleet: Arc::clone(&fleet),
                token: token.into(),
                makima_version: makima_version.into(),
            },
            threads,
            plugins,
            fleet,
            listener,
            store,
            migration_poll,
            _announcement: announcement,
        })
    }

    /// Where other nodes reach this one.
    #[must_use]
    pub fn address(&self) -> Address {
        self.shared.mesh.address()
    }

    /// Remembers where a node is, for networks without discovery.
    pub fn learn(&self, address: Address) {
        self.shared.mesh.learn(address);
    }

    /// Cuts this machine off from the others, or lets it find them again. For tests.
    pub fn set_reachable(&self, reachable: bool) {
        self.shared.mesh.set_reachable(reachable);
    }

    /// The threads of this machine. They need [`Self::run`].
    #[must_use]
    pub fn threads(&self) -> Threads {
        self.threads.clone()
    }

    /// This machine's node id.
    #[must_use]
    pub fn node(&self) -> String {
        self.shared.state.node.to_string()
    }

    /// Serves until `shutdown` resolves, then stops every worker. The store that the workers use
    /// has to outlive this. The daemon's file goes away with it.
    pub fn run(&self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let listener = TcpListener::try_from(self.listener.try_clone()?)?;
        let executor = LocalExecutor::new();
        let accept = async {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let shared = self.shared.clone();
                        executor
                            .spawn(async move {
                                if let Err(error) = serve(stream, shared).await {
                                    tracing::debug!(%error, "ukai client connection ended");
                                }
                            })
                            .detach();
                    }
                    Err(error) => {
                        tracing::warn!(%error, "ukai accept failed");
                        Timer::after(ACCEPT_RETRY).await;
                    }
                }
            }
        };
        let answer_nodes = async {
            while let Ok(stream) = self.shared.mesh.asks().recv_async().await {
                let hearing = Arc::clone(&self.fleet).hear(stream);
                smol::spawn(hearing).detach();
            }
        };
        smol::block_on(
            executor.run(
                accept
                    .or(self.shared.mesh.run())
                    .or(answer_nodes)
                    .or(self.watch_migrations())
                    .or(self.threads.run())
                    .or(self.fleet.run())
                    .or(shutdown),
            ),
        );
        drop(executor);
        smol::block_on(async {
            self.threads.shut_down().await;
            self.plugins.stop().await;
        });
        self.shared.mesh.close();
        self.shared.copies.settle(SETTLE_TIMEOUT);
        Ok(())
    }

    /// Tells every client once `makima.db` is newer than this build.
    async fn watch_migrations(&self) {
        loop {
            Timer::after(self.migration_poll).await;
            let store = Arc::clone(&self.store);
            match smol::unblock(move || store.schema_version()).await {
                Ok(found) if found > supported_schema() => {
                    let message = format!(
                        "a newer makima migrated makima.db to schema {found}, and this daemon knows {}; restart the daemon with the newer makima",
                        supported_schema()
                    );
                    tracing::warn!(found, supported = supported_schema(), "{message}");
                    self.shared
                        .clients
                        .announce(Event::RestartNeeded { message });
                    return std::future::pending().await;
                }
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "schema version not read"),
            }
        }
    }
}

impl Drop for Daemon {
    /// The plugins hold on to the rest of the daemon.
    fn drop(&mut self) {
        self.plugins.stop_soon();
    }
}

/// The next line, or `None` at the end or after an oversized one.
async fn read_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    limit: u64,
) -> io::Result<Option<String>> {
    let mut line = String::new();
    reader.take(limit).read_line(&mut line).await?;
    Ok(line.ends_with('\n').then_some(line))
}

async fn serve(stream: TcpStream, shared: Shared) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut reader = BufReader::with_capacity(READ_BYTES, stream.clone());
    let mut writer = stream;
    let hello = async { read_line(&mut reader, MAX_HELLO_BYTES).await }
        .or(async {
            Timer::after(HELLO_TIMEOUT).await;
            Ok(None)
        })
        .await?;
    let Some(hello) = hello else {
        return Ok(());
    };
    let known = shared.clone();
    let (greeting, guest) = smol::unblock(move || greet(&hello, &known)).await;
    writer.write_all(greeting.as_bytes()).await?;
    let Some(Guest { name, device }) = guest else {
        return writer.close().await;
    };
    let revoked = async {
        match &device {
            Some(revoked) => {
                let _ = revoked.recv_async().await;
                Ok(())
            }
            None => std::future::pending().await,
        }
    };
    revoked.or(converse(reader, writer, &name, &shared)).await
}

/// Answers requests until the client leaves, or makes the connection a channel.
async fn converse(
    mut reader: BufReader<TcpStream>,
    mut writer: TcpStream,
    client: &str,
    shared: &Shared,
) -> io::Result<()> {
    let (outbox, queue) = flume::bounded::<String>(MAX_QUEUED);
    shared.clients.attach(&outbox);
    let opened = {
        let mut write = pin!(async {
            while let Ok(line) = queue.recv_async().await {
                writer.write_all(line.as_bytes()).await?;
            }
            Ok(())
        });
        let read = async {
            while let Some(line) = read_line(&mut reader, MAX_MESSAGE_BYTES).await? {
                let answer = match asks_for_channel(&line) {
                    Some((id, machine, thread)) => {
                        match shared.fleet.open(&machine, &thread, client).await {
                            Ok(pipe) => return Ok(Some((id, pipe))),
                            Err(error) => Some(respond(Some(id), Err(error))),
                        }
                    }
                    None => {
                        let shared = shared.clone();
                        smol::unblock(move || answer(&line, &shared)).await
                    }
                };
                if let Some(answer) = answer
                    && outbox.send_async(answer).await.is_err()
                {
                    break;
                }
            }
            Ok::<_, io::Error>(None)
        };
        let ended = async { write.as_mut().await.map(|()| None) };
        let opened = read.or(ended).await;
        shared.clients.detach(&outbox);
        drop(outbox);
        let Some(opened) = opened? else {
            return Ok(());
        };
        // What was said before the channel comes before it.
        write.await?;
        opened
    };
    let (id, pipe) = opened;
    writer
        .write_all(respond(Some(id), Ok(Value::Null)).as_bytes())
        .await?;
    let client = Pipe {
        incoming: Incoming::Socket(reader),
        outgoing: Outgoing::Socket(writer),
        attached: None,
    };
    channel::join(client, pipe).await;
    Ok(())
}

/// The id of the request, the machine and the thread.
fn asks_for_channel(line: &str) -> Option<(RequestId, String, String)> {
    let Ok(Message::Request(request)) = Message::decode(line) else {
        return None;
    };
    match parse(&request) {
        Ok(Request::OpenThread { machine, thread }) => Some((request.id, machine, thread)),
        _ => None,
    }
}

fn parse(request: &RpcRequest) -> Result<Request, serde_json::Error> {
    serde_json::from_value(json!({
        "method": request.method,
        "params": if request.params.is_null() { json!({}) } else { request.params.clone() },
    }))
}

/// Who said hello.
struct Guest {
    name: String,
    /// Of one that has a token of its own. Closes when that is revoked.
    device: Option<flume::Receiver<()>>,
}

fn greet(line: &str, shared: &Shared) -> (String, Option<Guest>) {
    let request = match Message::decode(line) {
        Ok(Message::Request(request)) if request.method == HELLO => request,
        _ => return (refuse(None, &Refusal::HelloRequired), None),
    };
    let id = Some(request.id);
    let Ok(hello) = serde_json::from_value::<Hello>(request.params) else {
        return (refuse(id, &Refusal::HelloRequired), None);
    };
    let device = if token_matches(&shared.token, &hello.token) {
        None
    } else {
        // Under the directory's lock, so that a revocation comes before or cuts it off.
        let directory = shared.state.directory();
        match shared.state.device_of(&hello.token) {
            Ok(Some(node)) if !directory.is_revoked(node) => Some(shared.clients.device(node)),
            Ok(_) => return (refuse(id, &Refusal::WrongToken), None),
            Err(error) => {
                tracing::error!(%error, "a device token was not looked up");
                return (refuse(id, &Refusal::WrongToken), None);
            }
        }
    };
    if hello.protocol_version != PROTOCOL_VERSION {
        let refusal = Refusal::ProtocolVersion {
            daemon: PROTOCOL_VERSION,
            client: hello.protocol_version,
        };
        return (refuse(id, &refusal), None);
    }
    let welcome = Welcome {
        protocol_version: PROTOCOL_VERSION,
        makima_version: shared.makima_version.to_string(),
        node: shared.state.node.to_string(),
    };
    let guest = Guest {
        name: hello.client,
        device,
    };
    (respond(id, Ok(json!(welcome))), Some(guest))
}

fn refuse(id: Option<RequestId>, refusal: &Refusal) -> String {
    respond(id, Err(RpcError::new(REFUSED_CODE, refusal.to_string())))
}

fn respond(id: Option<RequestId>, result: Result<Value, RpcError>) -> String {
    let response = match (id, result) {
        (Some(id), Ok(value)) => Response::result(id, &value),
        (id, Err(error)) => Ok(Response::error(id, error)),
        (None, Ok(_)) => Ok(Response::error(
            None,
            RpcError::new(INVALID_REQUEST, "a request needs an id"),
        )),
    };
    encode(response.map(Message::Response)).unwrap_or_default()
}

/// `None` for what needs no answer.
fn answer(line: &str, shared: &Shared) -> Option<String> {
    let request = match Message::decode(line) {
        Ok(Message::Request(request)) => request,
        Ok(Message::Notification(_) | Message::Response(_)) => return None,
        Err(error) => {
            let error = RpcError::new(INVALID_REQUEST, error.to_string());
            return Some(respond(None, Err(error)));
        }
    };
    let result = match parse(&request) {
        Ok(request) => perform(request, shared).map_err(RpcError::from),
        Err(error) => Err(RpcError::new(INVALID_REQUEST, error.to_string())),
    };
    Some(respond(Some(request.id), result))
}

fn perform(request: Request, shared: &Shared) -> Result<Value, RequestError> {
    let Shared {
        state,
        mesh,
        copies,
        threads,
        plugins,
        fleet,
        ..
    } = shared;
    let of_threads = RequestError::Threads;
    let of_plugins = RequestError::Plugins;
    let value = match request {
        Request::ListNodes {} => return Ok(json!(mesh.nodes())),
        Request::CreateTicket {} => return Ok(json!(mesh.create_ticket()?)),
        Request::RevocationImpactOf { node } => return Ok(json!(mesh.impact(&node)?)),
        Request::PlanCopy { project, to, from } => {
            return Ok(json!(copies.plan(&project, &to, from)?));
        }
        Request::StartCopy { project, to, from } => {
            return Ok(json!(copies.copy(&project, &to, from)?));
        }
        Request::OfferThread { session } => return Ok(json!(threads.offer(&session)?)),
        Request::AdoptThread { thread } => {
            smol::block_on(threads.adopt(*thread))?;
            return Ok(Value::Null);
        }
        Request::ListThreads {} => return Ok(json!(fleet.list())),
        Request::StartThread { thread } => {
            return Ok(json!(
                smol::block_on(fleet.start(*thread)).map_err(of_threads)?
            ));
        }
        Request::PromptThread {
            machine,
            thread,
            text,
        } => {
            smol::block_on(fleet.prompt(&machine, thread, text)).map_err(of_threads)?;
            return Ok(Value::Null);
        }
        Request::StopThread { machine, thread } => {
            smol::block_on(fleet.stop(&machine, thread)).map_err(of_threads)?;
            return Ok(Value::Null);
        }
        Request::DeleteThread { machine, thread } => {
            smol::block_on(fleet.delete(&machine, thread)).map_err(of_threads)?;
            return Ok(Value::Null);
        }
        Request::ReadThread {
            machine,
            thread,
            after_ord,
        } => {
            let records = smol::block_on(fleet.read(&machine, thread, after_ord));
            return Ok(json!(records.map_err(of_threads)?));
        }
        Request::RouteMessage { message } => {
            return Ok(json!(
                smol::block_on(fleet.route(*message)).map_err(of_threads)?
            ));
        }
        Request::ListModels { machine, refresh } => {
            let machine = machine.unwrap_or_else(|| state.node.to_string());
            let models = smol::block_on(fleet.models(&machine, refresh));
            return Ok(json!(models.map_err(of_threads)?));
        }
        // Handled where the connection is.
        Request::OpenThread { .. } => return Ok(Value::Null),
        Request::ListPlugins {} => {
            return Ok(json!(smol::block_on(plugins.list()).map_err(of_plugins)?));
        }
        Request::ReloadPlugins {} => {
            smol::block_on(plugins.reload()).map_err(of_plugins)?;
            return Ok(Value::Null);
        }
        Request::ForceRelease { entry } => {
            smol::block_on(plugins.force_release(entry)).map_err(of_plugins)?;
            return Ok(Value::Null);
        }
        Request::ListCommands {} => {
            return Ok(json!(
                smol::block_on(plugins.commands()).map_err(of_plugins)?
            ));
        }
        Request::RunCommand { name, arguments } => {
            let shown = smol::block_on(plugins.run(name, arguments));
            return Ok(json!(shown.map_err(of_plugins)?));
        }
        Request::RemoveCopy {
            project,
            machine,
            path,
        } => value(copies.remove(&project, &machine, path)?),
        Request::Enroll { ticket } => value(mesh.enroll(&ticket)?),
        Request::RevokeNode {
            node,
            keep_nodes,
            decline_revocations,
        } => value(mesh.revoke(&node, &keep_nodes, &decline_revocations)?),
        Request::ListProjects {} => {
            let mut missing = fleet.missing();
            let mut known = projects::list(state);
            for project in &mut known {
                project.missing = missing.remove(&project.id).unwrap_or_default();
            }
            return Ok(json!(known));
        }
        Request::AddProject { path, name } => value(projects::add(state, Path::new(&path), name)?),
        Request::RemoveProject { project } => value(projects::remove(state, &project)?),
        Request::MakePrimary { project, machine } => {
            value(projects::make_primary(state, &project, &machine)?)
        }
        Request::RelocatePrimary { project, path } => {
            value(fleet.relocate(project, path).map_err(of_threads)?)
        }
    };
    shared.clients.broadcast(&Event::DirectoryChanged);
    Ok(value)
}

fn value(result: impl Serialize) -> Value {
    json!(result)
}

#[cfg(test)]
mod tests {
    use ukai_protocol::StartedThread;

    use super::{Clients, KEPT_PUSHES, Push};

    fn push(title: &str, thread: &str) -> Push {
        Push {
            title: title.to_owned(),
            body: None,
            thread: Some(StartedThread {
                machine: "desk".to_owned(),
                thread: thread.to_owned(),
            }),
        }
    }

    #[test]
    fn the_newest_push_of_a_thread_waits_for_the_next_client() {
        let clients = Clients::default();
        clients.push(push("first", "a"));
        clients.push(push("second", "a"));
        clients.push(push("third", "b"));
        let attach = || {
            let (outbox, events) = flume::unbounded();
            clients.attach(&outbox);
            events.drain().collect::<Vec<String>>()
        };
        let events = attach();
        assert_eq!(events.len(), 2);
        assert!(events[0].contains("second") && events[1].contains("third"));
        assert!(attach().is_empty());
    }

    #[test]
    fn pushes_that_wait_are_bounded() {
        let clients = Clients::default();
        for thread in 0..=KEPT_PUSHES {
            clients.push(push("done", &format!("thread {thread}")));
        }
        let (outbox, events) = flume::unbounded();
        clients.attach(&outbox);
        let events: Vec<String> = events.drain().collect();
        assert_eq!(events.len(), KEPT_PUSHES);
        assert!(events[0].contains("thread 1\""));
    }
}
