//! The daemon's loopback listener.

use std::{
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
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
    rpc::{INVALID_REQUEST, Message, Notification, Response, RpcError},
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
use ukai_net::{Address, Net, NetError, Relay};
use ukai_protocol::{
    EVENT, Event, FAILED_CODE, HELLO, Hello, NOT_ADOPTED_CODE, PROTOCOL_VERSION, REFUSED_CODE,
    Refusal, Request, Welcome,
};

use crate::{
    copies::{Copies, CopyError},
    discovery::{Announcement, DaemonFile, token},
    mesh::{Mesh, MeshError},
    plugins::{Backing, News, PluginOptions, Plugins},
    projects::{self, ProjectError},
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
/// How long a stopping daemon waits for unfinished copies to be deleted.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Options {
    /// makima's state directory, where local processes look for the daemon.
    pub state: StateDir,
    /// ukai's own directory, which holds `ukai.db`.
    pub ukai: PathBuf,
    /// Where copies of projects land.
    pub projects: PathBuf,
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
}

impl From<RequestError> for RpcError {
    fn from(error: RequestError) -> Self {
        match error {
            RequestError::Copy(error) => error.into(),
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
    token: Arc<str>,
    makima_version: Arc<str>,
}

#[derive(Default)]
pub(crate) struct Clients {
    outboxes: Mutex<Vec<flume::Sender<String>>>,
    /// Told to every client that attaches from now on.
    standing: Mutex<Option<Event>>,
    plugins: OnceLock<Plugins>,
}

impl Clients {
    fn attach(&self, outbox: &flume::Sender<String>) {
        let mut outboxes = lock(&self.outboxes);
        if let Some(event) = &*lock(&self.standing) {
            send_event(outbox, event);
        }
        outboxes.push(outbox.clone());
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
        let threads = Threads::load(Arc::clone(&node), workers, plugins.clone())?;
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
        unstarted.start(Backing {
            state: Arc::clone(&node),
            mesh: Arc::clone(&mesh),
            copies: Arc::clone(&copies),
            clients: Arc::clone(&clients),
            threads: threads.clone(),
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
                token: token.into(),
                makima_version: makima_version.into(),
            },
            threads,
            plugins,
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
                let copies = Arc::clone(&self.shared.copies);
                smol::unblock(move || copies.answer(stream)).detach();
            }
        };
        smol::block_on(
            executor.run(
                accept
                    .or(self.shared.mesh.run())
                    .or(answer_nodes)
                    .or(self.watch_migrations())
                    .or(self.threads.run())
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
    let mut reader = BufReader::new(stream.clone());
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
    let (greeting, welcome) = greet(&hello, &shared);
    writer.write_all(greeting.as_bytes()).await?;
    if !welcome {
        return writer.close().await;
    }
    let (outbox, queue) = flume::bounded::<String>(MAX_QUEUED);
    shared.clients.attach(&outbox);
    let write = async {
        while let Ok(line) = queue.recv_async().await {
            writer.write_all(line.as_bytes()).await?;
        }
        Ok(())
    };
    let read = async {
        while let Some(line) = read_line(&mut reader, MAX_MESSAGE_BYTES).await? {
            let shared = shared.clone();
            let answer = smol::unblock(move || answer(&line, &shared)).await;
            if let Some(answer) = answer
                && outbox.send_async(answer).await.is_err()
            {
                break;
            }
        }
        Ok(())
    };
    read.or(write).await
}

fn greet(line: &str, shared: &Shared) -> (String, bool) {
    let request = match Message::decode(line) {
        Ok(Message::Request(request)) if request.method == HELLO => request,
        _ => return (refuse(None, &Refusal::HelloRequired), false),
    };
    let id = Some(request.id);
    let Ok(hello) = serde_json::from_value::<Hello>(request.params) else {
        return (refuse(id, &Refusal::HelloRequired), false);
    };
    if !token_matches(&shared.token, &hello.token) {
        return (refuse(id, &Refusal::WrongToken), false);
    }
    if hello.protocol_version != PROTOCOL_VERSION {
        let refusal = Refusal::ProtocolVersion {
            daemon: PROTOCOL_VERSION,
            client: hello.protocol_version,
        };
        return (refuse(id, &refusal), false);
    }
    let welcome = Welcome {
        protocol_version: PROTOCOL_VERSION,
        makima_version: shared.makima_version.to_string(),
        node: shared.state.node.to_string(),
    };
    (respond(id, Ok(json!(welcome))), true)
}

fn refuse(id: Option<makima_protocol::rpc::RequestId>, refusal: &Refusal) -> String {
    respond(id, Err(RpcError::new(REFUSED_CODE, refusal.to_string())))
}

fn respond(id: Option<makima_protocol::rpc::RequestId>, result: Result<Value, RpcError>) -> String {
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
    let parsed = serde_json::from_value::<Request>(json!({
        "method": request.method,
        "params": if request.params.is_null() { json!({}) } else { request.params },
    }));
    let result = match parsed {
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
        ..
    } = shared;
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
        Request::ListProjects {} => return Ok(json!(projects::list(state))),
        Request::AddProject { path, name } => value(projects::add(state, Path::new(&path), name)?),
        Request::RemoveProject { project } => value(projects::remove(state, &project)?),
        Request::MakePrimary { project, machine } => {
            value(projects::make_primary(state, &project, &machine)?)
        }
        Request::RelocatePrimary { project, path } => {
            value(projects::relocate(state, &project, Path::new(&path))?)
        }
    };
    shared.clients.broadcast(&Event::DirectoryChanged);
    Ok(value)
}

fn value(result: impl Serialize) -> Value {
    json!(result)
}
