//! The daemon's loopback listener.

use std::{
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    pin::pin,
    process,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_lite::{FutureExt, io::BufReader};
use makima_domain::LockExt;
use makima_protocol::{
    hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION,
    rpc::{
        INVALID_REQUEST, Message, Notification, Request as RpcRequest, RequestId, Response,
        RpcError,
    },
};
use makima_storage::{
    StorageError,
    lock::LockError,
    store::{
        Store, StoreError,
        sqlite::{create_private_dir, supported_schema},
    },
};
use makima_store_remote::{
    announce::{Announcement, kept_token},
    discovery::HostId,
    protocol::{generate_token, token_matches},
};
use serde::Serialize;
use serde_json::{Value, json};
use smol::{
    LocalExecutor, Timer,
    net::{TcpListener, TcpStream},
};
use thiserror::Error;
use ukai_client::{DAEMON_FILE, DaemonFile, Failure, LOCK_FILE};
use ukai_directory::{Directory, NodeId};
#[cfg(debug_assertions)]
use ukai_net::Address;
use ukai_net::{Net, NetError, Relay};
use ukai_protocol::{
    Asks, BrowserLogin, EVENT, Event, FAILED_CODE, HELLO, Hello, Mark, PROTOCOL_VERSION, Push,
    REFUSED_CODE, Refusal, Request, Welcome, ask, login_of,
};
use ukai_store::{Login, UkaiStore};

use crate::{
    asks::{Errand, Opening},
    channel::{self, Incoming, Outgoing, Pipe},
    copies::{Copies, CopyError},
    fleet::{Fleet, Parts},
    mesh::{Mesh, MeshError},
    plugins::{Backing, News, PluginOptions, Plugins},
    projects::{self, ProjectError},
    starting::Starter,
    state::{Now, State, StateError},
    threads::{NotTaken, ThreadError, Threads, WorkerOptions},
    web::{self, Logins},
};

/// What a client hears that asks for something of [`Mark::OwnerOnly`] without the daemon's token.
pub const OWNER_ONLY: &str = "only a makima on the daemon's own machine may ask for this";
/// What a phone or another machine hears that wants to shut a machine out. Whoever stole it could shut out
/// all of them, and to revoke the thief would bring none of them back.
pub const NOT_FROM_ELSEWHERE: &str = "this cannot be asked over the network; revoke the machine with makima on one of your computers";
pub const UNKNOWN_LOGIN: &str = "no browser of this machine has that login";
pub const NO_LOGIN: &str = "name the login to end; only a browser ends its own without one";
const TOKEN_FILE: &str = "daemon.token";
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// A client that has not shown the token may not make the daemon buffer much.
const MAX_HELLO_BYTES: usize = 16 * 1024;
const MAX_MESSAGE_BYTES: usize = 64 << 20;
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
    /// ukai's own state directory, which holds `ukai.db`, and where local processes look for the daemon.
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
    pub web: Web,
    pub now: Now,
}

#[derive(Clone, Debug)]
pub struct Network {
    pub relay: Relay,
    /// Publishes this node's address and looks others up by id.
    pub discovery: bool,
    /// Finds other nodes on the local network, and lets them find this one.
    pub local_discovery: bool,
    /// Every interface when `None`.
    pub bind: Option<SocketAddr>,
    /// How often nodes that are away are dialed again.
    pub redial: Duration,
}

/// The web client.
#[derive(Clone, Debug, Default)]
pub struct Web {
    /// Where browsers of this machine find it, on 127.0.0.1. Nobody serves it when `None`.
    pub listen: Option<SocketAddr>,
    /// Where phones find it, as the user put it on some web server.
    pub phone_page: Option<String>,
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
    NotTaken(#[from] NotTaken),
    #[error(transparent)]
    State(#[from] StateError),
    #[error("{0}")]
    Web(Arc<str>),
    #[error("{0}")]
    Plugins(String),
    #[error("{OWNER_ONLY}")]
    OwnerOnly,
    #[error("{NOT_FROM_ELSEWHERE}")]
    NotFromElsewhere,
    #[error("{UNKNOWN_LOGIN}")]
    UnknownLogin,
    #[error("{NO_LOGIN}")]
    NoLogin,
    #[error(transparent)]
    Fleet(#[from] RpcError),
}

impl From<RequestError> for RpcError {
    fn from(error: RequestError) -> Self {
        match error {
            RequestError::Copy(error) => error.into(),
            RequestError::Fleet(error) => error,
            RequestError::NotTaken(error) => Failure::NotTaken.into_error(error.to_string()),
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
    web: Option<std::net::TcpListener>,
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
    logins: Arc<Logins>,
    /// Where the web client is, or why it is nowhere.
    web: Result<SocketAddr, Arc<str>>,
}

#[derive(Default)]
pub(crate) struct Clients {
    listeners: Mutex<Vec<Listener>>,
    /// Told to every client that attaches from now on.
    standing: Mutex<Option<Event>>,
    plugins: OnceLock<Plugins>,
    /// The newest per thread, while no client shows them.
    kept: Mutex<Vec<Push>>,
    devices: Mutex<Vec<Connected>>,
    connections: AtomicU64,
}

/// A connection of a device with a token.
struct Connected {
    id: u64,
    node: NodeId,
    /// Of a browser.
    login: Option<String>,
    /// Dropping it ends the connection.
    open: flume::Sender<()>,
}

/// Of a device with a token.
struct Connection {
    id: u64,
    /// Closes once the device or its login is cut.
    revoked: flume::Receiver<()>,
}

/// A client that hears events.
struct Listener {
    outbox: flume::Sender<String>,
    ignores_pushes: bool,
}

impl Clients {
    fn attach(&self, outbox: &flume::Sender<String>, ignores_pushes: bool) {
        let mut listeners = self.listeners.lock_unpoisoned();
        if let Some(event) = &*self.standing.lock_unpoisoned() {
            send_event(outbox, event);
        }
        if !ignores_pushes {
            for push in self.kept.lock_unpoisoned().drain(..) {
                send_event(outbox, &Event::Push(push));
            }
        }
        listeners.push(Listener {
            outbox: outbox.clone(),
            ignores_pushes,
        });
    }

    /// For a connection that carries something else from now on.
    fn detach(&self, outbox: &flume::Sender<String>) {
        self.listeners
            .lock_unpoisoned()
            .retain(|listener| !listener.outbox.same_channel(outbox));
    }

    /// Tells every client that shows pushes, or else the next one.
    pub(crate) fn push(&self, push: Push) {
        let mut listeners = self.listeners.lock_unpoisoned();
        let event = Event::Push(push.clone());
        listeners
            .retain(|listener| listener.ignores_pushes || send_event(&listener.outbox, &event));
        if listeners.iter().any(|listener| !listener.ignores_pushes) {
            return;
        }
        let mut kept = self.kept.lock_unpoisoned();
        kept.retain(|other| push.thread.is_none() || other.thread != push.thread);
        kept.push(push);
        let extra = kept.len().saturating_sub(KEPT_PUSHES);
        kept.drain(..extra);
    }

    pub(crate) fn threads_changed(&self) {
        self.broadcast(&Event::ThreadsChanged);
    }

    fn device(&self, node: NodeId, login: Option<&str>) -> Connection {
        let (open, revoked) = flume::bounded(0);
        let id = self.connections.fetch_add(1, Ordering::Relaxed);
        let mut devices = self.devices.lock_unpoisoned();
        devices.retain(|device| !device.open.is_disconnected());
        let login = login.map(str::to_owned);
        devices.push(Connected {
            id,
            node,
            login,
            open,
        });
        Connection { id, revoked }
    }

    fn cut_device(&self, node: NodeId) {
        self.devices
            .lock_unpoisoned()
            .retain(|device| device.node != node);
    }

    /// All but the connection {keep}.
    fn cut_login(&self, login: &str, keep: Option<u64>) {
        self.devices
            .lock_unpoisoned()
            .retain(|device| device.login.as_deref() != Some(login) || Some(device.id) == keep);
    }

    fn is_online(&self, login: &str) -> bool {
        let devices = self.devices.lock_unpoisoned();
        devices
            .iter()
            .any(|device| device.login.as_deref() == Some(login) && !device.open.is_disconnected())
    }

    /// Ends the connections of devices that are no longer trusted.
    pub(crate) fn cut_distrusted(&self, directory: &Directory) {
        self.devices
            .lock_unpoisoned()
            .retain(|device| directory.trusts(device.node));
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
        self.listeners
            .lock_unpoisoned()
            .retain(|listener| send_event(&listener.outbox, event));
    }

    fn announce(&self, event: Event) {
        if let Event::RestartNeeded { message } = &event {
            self.tell_plugins(News::Warning(message.clone()));
        }
        let mut listeners = self.listeners.lock_unpoisoned();
        listeners.retain(|listener| send_event(&listener.outbox, &event));
        *self.standing.lock_unpoisoned() = Some(event);
    }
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

/// Deletes the unfinished copies and removals of a daemon that died.
fn clean_up(state: &State) -> Result<(), StateError> {
    for folder in state.temporary_folders()? {
        match ukai_transfer::clean(&folder) {
            Ok(()) => state.forget_temporary_folder(&folder)?,
            Err(error) => {
                tracing::warn!(%error, folder = %folder.display(), "left over, and not deleted");
            }
        }
    }
    Ok(())
}

impl Daemon {
    /// Opens `ukai.db`, listens on loopback and writes `daemon.json`. Blocks on the disk.
    pub fn start(options: Options) -> Result<Self, StartError> {
        let Options {
            ukai,
            projects,
            scratch,
            makima_version,
            store,
            migration_poll,
            network,
            workers,
            plugins,
            web,
            now,
        } = options;
        create_private_dir(&ukai)?;
        let mut announcement =
            Announcement::lock(&ukai.join(LOCK_FILE)).map_err(|error| match error {
                LockError::Held { .. } => StartError::AlreadyRunning,
                error => StartError::Lock(error),
            })?;
        let host_id = HostId::current()?;
        let node = Arc::new(State::load(
            UkaiStore::open(&ukai)?,
            &host_id.hostname,
            now,
        )?);
        clean_up(&node)?;
        let (plugins, unstarted) = Plugins::new(plugins);
        let spawner = Arc::clone(&workers.spawner);
        let poll = workers.idle_poll;
        let (happened, happenings) = flume::unbounded();
        let threads = Threads::load(Arc::clone(&node), workers, plugins.clone(), happened)?;
        let net = Net::start(ukai_net::Options {
            secret: node.secret(),
            relay: network.relay,
            discovery: network.discovery,
            local_discovery: network.local_discovery,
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
            web.phone_page,
        ));
        let copies = Arc::new(Copies::new(
            Arc::clone(&node),
            Arc::clone(&clients),
            Arc::clone(&mesh),
            plugins.clone(),
            projects,
        ));
        let listener = std::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
        let (web, web_address) = match serve_web(web.listen) {
            Ok((listener, address)) => (Some(listener), Ok(address)),
            Err(error) => {
                tracing::warn!(%error, "no web client");
                (None, Err(error.to_string().into()))
            }
        };
        let token = kept_token(&ukai.join(TOKEN_FILE))?;
        announcement.publish(
            ukai.join(DAEMON_FILE),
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
        )?);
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
                logins: Arc::default(),
                web: web_address,
            },
            threads,
            plugins,
            fleet,
            listener,
            web,
            store,
            migration_poll,
            _announcement: announcement,
        })
    }

    /// Where other nodes reach this one.
    #[cfg(debug_assertions)]
    #[must_use]
    pub fn address(&self) -> Address {
        self.shared.mesh.address()
    }

    /// Remembers where a node is, for networks without discovery.
    #[cfg(debug_assertions)]
    pub fn learn(&self, address: Address) {
        self.shared.mesh.learn(address);
    }

    /// Cuts this machine off from the others, or lets it find them again.
    #[cfg(debug_assertions)]
    pub fn set_reachable(&self, reachable: bool) {
        self.shared.mesh.set_reachable(reachable);
    }

    /// The threads of this machine. They need [`Self::run`].
    #[must_use]
    pub fn threads(&self) -> Threads {
        self.threads.clone()
    }

    /// Whether the directory began anew without the machines and phones that were in it.
    #[must_use]
    pub fn has_lost_others(&self) -> bool {
        self.shared.state.has_lost_others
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
        let web = self.web.as_ref().map(std::net::TcpListener::try_clone);
        let web = web.transpose()?.map(TcpListener::try_from).transpose()?;
        let executor = LocalExecutor::new();
        let accept = accept_all(&listener, |stream| {
            let shared = self.shared.clone();
            executor.spawn(ended(serve(stream, shared))).detach();
        });
        let accept_browsers = async {
            match (&web, &self.shared.web) {
                (Some(web), Ok(address)) => {
                    accept_all(web, |stream| {
                        let browsing = browse(stream, *address, self.shared.clone());
                        executor.spawn(ended(browsing)).detach();
                    })
                    .await;
                }
                _ => std::future::pending().await,
            }
        };
        let answer_nodes = async {
            while let Ok((node, stream)) = self.shared.mesh.asks().recv_async().await {
                let (fleet, shared) = (Arc::clone(&self.fleet), self.shared.clone());
                let hearing = async move {
                    if let Some((incoming, outgoing)) = fleet.hear(stream).await {
                        ended(attend(incoming, outgoing, Door::Node(node), shared)).await;
                    }
                };
                smol::spawn(hearing).detach();
            }
        };
        smol::block_on(
            executor.run(
                accept
                    .or(self.shared.mesh.run())
                    .or(accept_browsers)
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
                    // A makima that handed its session over hears nothing from the daemon itself.
                    self.threads.warn(&message);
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

fn serve_web(listen: Option<SocketAddr>) -> io::Result<(std::net::TcpListener, SocketAddr)> {
    let listen = listen.ok_or_else(|| io::Error::other("the web client is switched off"))?;
    let listener = std::net::TcpListener::bind(listen).map_err(|error| {
        io::Error::other(format!(
            "the web client cannot be served on {listen}: {error}"
        ))
    })?;
    let address = web::address_of(&listener)?;
    Ok((listener, address))
}

async fn accept_all(listener: &TcpListener, take: impl Fn(TcpStream)) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => take(stream),
            Err(error) => {
                tracing::warn!(%error, "ukai accept failed");
                Timer::after(ACCEPT_RETRY).await;
            }
        }
    }
}

async fn ended(connection: impl Future<Output = io::Result<()>>) {
    if let Err(error) = connection.await {
        tracing::debug!(%error, "ukai client connection ended");
    }
}

/// How a client got here, which says what lets it in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Door {
    /// The daemon's token, from a file that only the user reads, or that of another device.
    Local,
    /// A login code, or the token that one was exchanged for.
    Browser,
    /// It is a node, and its link ends with its welcome.
    Node(NodeId),
}

async fn serve(stream: TcpStream, shared: Shared) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let reader = BufReader::with_capacity(READ_BYTES, stream.clone());
    let (incoming, outgoing) = (Incoming::socket(reader), Outgoing::Socket(stream));
    attend(incoming, outgoing, Door::Local, shared).await
}

async fn browse(stream: TcpStream, address: SocketAddr, shared: Shared) -> io::Result<()> {
    match web::greet(stream, address).await? {
        Some((incoming, outgoing)) => attend(incoming, outgoing, Door::Browser, shared).await,
        None => Ok(()),
    }
}

/// Hears a client's hello, and then whatever it asks.
async fn attend(
    mut incoming: Incoming,
    mut outgoing: Outgoing,
    door: Door,
    shared: Shared,
) -> io::Result<()> {
    let hello = async { incoming.next_line(MAX_HELLO_BYTES).await }
        .or(async {
            Timer::after(HELLO_TIMEOUT).await;
            Ok(None)
        })
        .await?;
    let Some(hello) = hello else {
        return Ok(());
    };
    let known = shared.clone();
    let (greeting, guest) = smol::unblock(move || greet(&hello, door, &known)).await;
    outgoing.send(greeting.into_bytes()).await?;
    let Some(guest) = guest else {
        return outgoing.finish().await;
    };
    let revoked = async {
        match &guest.device {
            Some(revoked) => {
                let _ = revoked.recv_async().await;
                Ok(())
            }
            None => std::future::pending().await,
        }
    };
    revoked
        .or(converse(incoming, outgoing, &guest, &shared))
        .await
}

/// Answers requests until the client leaves, or makes the connection a channel.
async fn converse(
    mut incoming: Incoming,
    mut outgoing: Outgoing,
    guest: &Guest,
    shared: &Shared,
) -> io::Result<()> {
    let (outbox, queue) = flume::bounded::<String>(MAX_QUEUED);
    shared.clients.attach(&outbox, guest.ignores_pushes);
    // Only the list keeps it, so a client that is dropped from there for not reading is hung up on.
    let listed = outbox.downgrade();
    drop(outbox);
    let opened = {
        let mut write = pin!(async {
            while let Ok(line) = queue.recv_async().await {
                outgoing.send(line.into_bytes()).await?;
            }
            Ok(())
        });
        let read = async {
            while let Some(line) = incoming.next_line(MAX_MESSAGE_BYTES).await? {
                let answer = match asks_for_channel(&line) {
                    Some((id, asked)) => {
                        let ask::OpenThread {
                            machine,
                            thread,
                            worker_protocol,
                        } = asked;
                        let opening = Opening {
                            thread,
                            client: guest.name.clone(),
                            worker_protocol,
                        };
                        match shared.fleet.open(&machine, opening).await {
                            Ok(pipe) => return Ok(Some(Read::Channel(Box::new((id, pipe))))),
                            Err(error) => Some(Answer::only(respond(Some(id), Err(error)))),
                        }
                    }
                    None => {
                        let (shared, is_owner) = (shared.clone(), guest.is_owner);
                        let (node, own) = (guest.node, guest.login.clone());
                        smol::unblock(move || answer(&line, is_owner, node, own.as_ref(), &shared))
                            .await
                    }
                };
                let Some(answer) = answer else {
                    continue;
                };
                let Some(outbox) = listed.upgrade() else {
                    break;
                };
                if outbox.send_async(answer.line).await.is_err() {
                    break;
                }
                if answer.hangs_up {
                    return Ok(Some(Read::HangUp));
                }
            }
            Ok::<_, io::Error>(None)
        };
        let ended = async { write.as_mut().await.map(|()| None) };
        let read = read.or(ended).await;
        if let Some(outbox) = listed.upgrade() {
            shared.clients.detach(&outbox);
        }
        let opened = match read? {
            None => return Ok(()),
            Some(Read::HangUp) => return write.await,
            Some(Read::Channel(opened)) => *opened,
        };
        // What was said before the channel comes before it.
        write.await?;
        opened
    };
    let (id, pipe) = opened;
    let opened = respond(Some(id), Ok(Value::Null));
    outgoing.send(opened.into_bytes()).await?;
    let client = Pipe {
        incoming,
        outgoing,
        attached: None,
    };
    channel::join(client, pipe).await;
    Ok(())
}

fn asks_for_channel(line: &str) -> Option<(RequestId, ask::OpenThread)> {
    let Ok(Message::Request(request)) = Message::decode(line) else {
        return None;
    };
    match parse(&request) {
        Ok(Request::OpenThread {
            machine,
            thread,
            worker_protocol,
        }) => Some((
            request.id,
            ask::OpenThread {
                machine,
                thread,
                worker_protocol,
            },
        )),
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
    /// It showed the daemon's own token.
    is_owner: bool,
    /// The node that it is, unless it is this one.
    node: Option<NodeId>,
    ignores_pushes: bool,
    /// Of one that has a token of its own. Closes when that is revoked.
    device: Option<flume::Receiver<()>>,
    login: Option<OwnLogin>,
}

/// The login of a browser's connection.
#[derive(Clone)]
struct OwnLogin {
    id: String,
    /// [`Connection::id`].
    connection: u64,
}

/// Exchanges a login code for a token that lasts.
fn log_in(code: &str, shared: &Shared) -> Result<Option<String>, StateError> {
    let state = &shared.state;
    let let_in = || {
        let token = generate_token();
        let added = state.add_device_token(&token, state.node)?;
        Ok(added.then_some(token))
    };
    let answer = shared.logins.redeem(code, (state.now)(), let_in);
    answer.unwrap_or(Ok(None))
}

/// Lets a device in that shows its token, until that is taken away.
///
/// Whoever takes one away does that first and then cuts what is connected. So this connects first
/// and then looks whether the token is still good. No lock is held over the disk.
fn let_device_in(
    clients: &Clients,
    login: Option<&str>,
    trusted_device: impl Fn() -> Result<Option<NodeId>, StateError>,
) -> Result<Option<(NodeId, Connection)>, StateError> {
    let Some(node) = trusted_device()? else {
        return Ok(None);
    };
    let connection = clients.device(node, login);
    Ok(trusted_device()?.map(|_| (node, connection)))
}

fn greet(line: &str, door: Door, shared: &Shared) -> (String, Option<Guest>) {
    let request = match Message::decode(line) {
        Ok(Message::Request(request)) if request.method == HELLO => request,
        _ => return (refuse(None, &Refusal::HelloRequired), None),
    };
    let id = Some(request.id);
    let Ok(hello) = serde_json::from_value::<Hello>(request.params) else {
        return (refuse(id, &Refusal::HelloRequired), None);
    };
    // First, because a login code works once.
    if hello.protocol_version != PROTOCOL_VERSION {
        let refusal = Refusal::ProtocolVersion {
            daemon: PROTOCOL_VERSION,
            client: hello.protocol_version,
        };
        return (refuse(id, &refusal), None);
    }
    let device_token = match door {
        Door::Browser => log_in(&hello.token, shared).unwrap_or_else(|error| {
            tracing::error!(%error, "a browser was not logged in");
            None
        }),
        Door::Local | Door::Node(_) => None,
    };
    if let (Some(_), Some(replaced)) = (&device_token, &hello.replaces) {
        end_replaced(replaced, shared);
    }
    let token = device_token.as_ref().unwrap_or(&hello.token);
    let login = (door == Door::Browser).then(|| login_of(token));
    let is_owner = door == Door::Local && token_matches(&shared.token, token);
    let known = match door {
        Door::Node(node) => Some(node),
        Door::Local | Door::Browser => is_owner.then_some(shared.state.node),
    };
    let (node, device) = if let Some(node) = known {
        (node, None)
    } else {
        let trusted_device = || {
            let device = shared.state.device_of(token)?;
            // A browser of this machine has no other door than its own.
            let is_welcome = |node: &NodeId| {
                (door == Door::Browser || *node != shared.state.node)
                    && shared.state.directory().trusts(*node)
            };
            Ok(device.filter(is_welcome))
        };
        match let_device_in(&shared.clients, login.as_deref(), trusted_device) {
            Ok(Some((node, connection))) => (node, Some(connection)),
            Ok(None) => return (refuse(id, &Refusal::WrongToken), None),
            Err(error) => {
                tracing::error!(%error, "a device token was not looked up");
                return (refuse(id, &Refusal::WrongToken), None);
            }
        }
    };
    let welcome = Welcome {
        protocol_version: PROTOCOL_VERSION,
        makima_version: shared.makima_version.to_string(),
        node: shared.state.node.to_string(),
        device_token,
    };
    let login = login.zip(device.as_ref()).map(|(id, device)| OwnLogin {
        id,
        connection: device.id,
    });
    let guest = Guest {
        name: hello.client,
        is_owner,
        node: Some(node).filter(|node| *node != shared.state.node),
        ignores_pushes: hello.ignores_pushes,
        device: device.map(|device| device.revoked),
        login,
    };
    (respond(id, Ok(json!(welcome))), Some(guest))
}

/// Ends the login that a browser had before it used a login code, when it is one of this machine.
fn end_replaced(token: &str, shared: &Shared) {
    let login = login_of(token);
    if let Err(error) = end_login(&shared.state, &shared.clients, &login, None) {
        tracing::error!(%error, login, "a login that a browser replaced was not ended");
    }
}

/// Ends {login} and at once cuts its connections, all but {asking}, which hangs up once it answered.
///
/// `false` if there was no such login.
fn end_login(
    state: &State,
    clients: &Clients,
    login: &str,
    asking: Option<&OwnLogin>,
) -> Result<bool, StateError> {
    let ended = state.end_browser_login(login)?;
    if ended {
        clients.cut_login(login, asking.map(|asking| asking.connection));
    }
    Ok(ended)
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

/// Why a connection stops reading requests while its client is there.
enum Read {
    /// It becomes a channel. The id is of the request that asked for it.
    Channel(Box<(RequestId, Pipe)>),
    /// [`Answer::hangs_up`].
    HangUp,
}

/// What a connection writes for a request.
struct Answer {
    line: String,
    /// The login of the connection ended. It hangs up once the line is written.
    hangs_up: bool,
}

impl Answer {
    fn only(line: String) -> Self {
        Self {
            line,
            hangs_up: false,
        }
    }
}

/// `None` for what needs no answer.
fn answer(
    line: &str,
    is_owner: bool,
    client: Option<NodeId>,
    own: Option<&OwnLogin>,
    shared: &Shared,
) -> Option<Answer> {
    let request = match Message::decode(line) {
        Ok(Message::Request(request)) => request,
        Ok(Message::Notification(_) | Message::Response(_)) => return None,
        Err(error) => {
            let error = RpcError::new(INVALID_REQUEST, error.to_string());
            return Some(Answer::only(respond(None, Err(error))));
        }
    };
    let mut ends_own = false;
    let result = match parse(&request) {
        Ok(request) if request.is(Mark::OwnerOnly) && !is_owner => {
            Err(RequestError::OwnerOnly.into())
        }
        Ok(request) => {
            ends_own = is_own_end(&request, own.map(|own| own.id.as_str()));
            smol::block_on(perform(request, client, own, shared)).map_err(RpcError::from)
        }
        Err(error) => Err(RpcError::new(INVALID_REQUEST, error.to_string())),
    };
    Some(Answer {
        hangs_up: ends_own && result.is_ok(),
        line: respond(Some(request.id), result),
    })
}

/// Whether {request} ends the login of the connection that asks, {own}.
fn is_own_end(request: &Request, own: Option<&str>) -> bool {
    let Request::EndBrowserLogin { login } = request else {
        return false;
    };
    own.is_some() && (login.is_none() || login.as_deref() == own)
}

/// Does what a client asks, which may be another node. Blocks between its awaits too.
async fn perform(
    request: Request,
    client: Option<NodeId>,
    own: Option<&OwnLogin>,
    shared: &Shared,
) -> Result<Value, RequestError> {
    let Shared {
        state,
        mesh,
        copies,
        clients,
        threads,
        plugins,
        fleet,
        ..
    } = shared;
    let of_plugins = RequestError::Plugins;
    let changes_directory = request.is(Mark::ChangesDirectory);
    let answer = match request {
        Request::ListNodes {} => ask::ListNodes::written(mesh.nodes()),
        Request::Invite {} => ask::Invite::written(mesh.invite(client)),
        Request::Enroll { ticket } => ask::Enroll::written(mesh.enroll(&ticket, client)?),
        Request::RevocationImpactOf {
            node,
            keep_nodes,
            decline_revocations,
        } => {
            let choices = mesh.choices(&keep_nodes, &decline_revocations)?;
            ask::RevocationImpactOf::written(mesh.impact(&node, &choices)?)
        }
        Request::RevokeNode {
            node,
            keep_nodes,
            decline_revocations,
        } => {
            if client.is_some() {
                return Err(RequestError::NotFromElsewhere);
            }
            let choices = mesh.choices(&keep_nodes, &decline_revocations)?;
            ask::RevokeNode::written(mesh.revoke(&node, &choices)?)
        }
        Request::ListProjects {} => {
            let mut missing = fleet.missing().await;
            let mut known = projects::list(state);
            for project in &mut known {
                project.missing = missing.remove(&project.id).unwrap_or_default();
            }
            ask::ListProjects::written(known)
        }
        Request::AddProject { path, name } => {
            ask::AddProject::written(projects::add(state, Path::new(&path), name)?)
        }
        Request::RemoveProject { project } => {
            ask::RemoveProject::written(projects::remove(state, &project)?)
        }
        Request::MakePrimary { project, machine } => {
            ask::MakePrimary::written(projects::make_primary(state, &project, &machine)?)
        }
        Request::RelocatePrimary { project, path } => {
            ask::RelocatePrimary::written(fleet.relocate(project, path).await?)
        }
        Request::RemoveCopy {
            project,
            machine,
            path,
        } => {
            let remove = Errand::Remove { project, path };
            ask::RemoveCopy::written(fleet.ask(&machine, remove).await?)
        }
        Request::PlanCopy { project, to, from } => {
            let plan = Errand::Plan { project, from };
            ask::PlanCopy::written(fleet.ask(&to, plan).await?)
        }
        Request::StartCopy { project, to, from } => {
            ask::StartCopy::written(copies.copy(&project, &to, from)?)
        }
        Request::ListThreads {} => ask::ListThreads::written(fleet.list().await),
        Request::StartThread { thread } => ask::StartThread::written(fleet.start(*thread).await?),
        Request::PromptThread {
            machine,
            thread,
            text,
        } => {
            let prompt = Errand::Prompt { thread, text };
            ask::PromptThread::written(fleet.ask(&machine, prompt).await?)
        }
        Request::StopThread { machine, thread } => {
            ask::StopThread::written(fleet.ask(&machine, Errand::Stop { thread }).await?)
        }
        Request::DeleteThread { machine, thread } => {
            ask::DeleteThread::written(fleet.ask(&machine, Errand::Delete { thread }).await?)
        }
        Request::RenameThread {
            machine,
            thread,
            title,
        } => {
            let rename = Errand::Rename { thread, title };
            ask::RenameThread::written(fleet.ask(&machine, rename).await?)
        }
        Request::ReadThread {
            machine,
            thread,
            after_ord,
        } => {
            let read = Errand::Read { thread, after_ord };
            ask::ReadThread::written(fleet.ask(&machine, read).await?)
        }
        Request::RouteMessage { message } => {
            ask::RouteMessage::written(fleet.route(*message).await?)
        }
        // Handled where the connection is.
        Request::OpenThread { .. } => ask::OpenThread::written(()),
        Request::ListModels { machine, refresh } => {
            let machine = machine.unwrap_or_else(|| state.node.to_string());
            let models = Errand::Models { refresh };
            ask::ListModels::written(fleet.ask(&machine, models).await?)
        }
        Request::MayTakeThread { session } => {
            ask::MayTakeThread::written(threads.may_take(&session)?)
        }
        Request::TakeThread { thread } => ask::TakeThread::written(threads.take(*thread).await?),
        Request::LogInBrowser {} => {
            let address = shared.web.as_ref();
            let address = address.map_err(|error| RequestError::Web(Arc::clone(error)))?;
            ukai_web::check_page().map_err(|why| RequestError::Web(why.into()))?;
            let code = shared.logins.issue((state.now)());
            // A browser sends what is behind the `#` to nobody, and the page takes it away at once.
            ask::LogInBrowser::written(format!("http://{address}/#login={code}"))
        }
        Request::LogOutBrowsers {} => {
            shared.logins.log_out(|| state.forget_browsers())?;
            clients.cut_device(state.node);
            ask::LogOutBrowsers::written(())
        }
        Request::ListBrowserLogins {} => {
            let logins = state.browser_logins()?.into_iter();
            let logins = logins.map(|Login { id, since_ms }| BrowserLogin {
                online: clients.is_online(&id),
                id,
                since_ms,
            });
            ask::ListBrowserLogins::written(logins.collect())
        }
        Request::EndBrowserLogin { login } => {
            let login = login
                .as_deref()
                .or(own.map(|own| own.id.as_str()))
                .ok_or(RequestError::NoLogin)?;
            if !end_login(state, clients, login, own)? {
                return Err(RequestError::UnknownLogin);
            }
            ask::EndBrowserLogin::written(())
        }
        Request::ListPlugins {} => {
            ask::ListPlugins::written(plugins.list().await.map_err(of_plugins)?)
        }
        Request::ReloadPlugins {} => {
            ask::ReloadPlugins::written(plugins.reload().await.map_err(of_plugins)?)
        }
        Request::UseDefaultPlugins {} => {
            ask::UseDefaultPlugins::written(plugins.use_defaults().await.map_err(of_plugins)?)
        }
        Request::ForceRelease { entry } => {
            let released = plugins.force_release(entry).await;
            ask::ForceRelease::written(released.map_err(of_plugins)?)
        }
        Request::ListCommands {} => {
            ask::ListCommands::written(plugins.commands().await.map_err(of_plugins)?)
        }
        Request::RunCommand { name, arguments } => {
            let shown = plugins.run(name, arguments).await;
            ask::RunCommand::written(shown.map_err(of_plugins)?)
        }
    };
    if changes_directory {
        clients.broadcast(&Event::DirectoryChanged);
    }
    Ok(answer)
}

/// Writes the answer to a request, which can be nothing but what the protocol says.
trait Written<T: Serialize>: Asks<T> {
    fn written(answer: T) -> Value {
        json!(answer)
    }
}

impl<R: Asks<T>, T: Serialize> Written<T> for R {}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::Arc};

    use serde_json::{from_value, json};
    use ukai_directory::NodeId;
    use ukai_protocol::{Hello, StartedThread};

    use super::{
        Clients, KEPT_PUSHES, NotTaken, OwnLogin, Push, RequestError, RpcError, State, ThreadError,
        UkaiStore, end_login, generate_token, let_device_in, login_of,
    };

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

    /// The connections are cut between the look at the token and the welcome.
    #[test]
    fn a_device_that_is_revoked_during_its_hello_is_not_let_in() {
        let clients = Clients::default();
        let phone = NodeId::try_from("07".repeat(32)).unwrap();
        let is_trusted = Cell::new(true);
        let let_in = let_device_in(&clients, None, || {
            let seen = is_trusted.replace(false).then_some(phone);
            clients.cut_device(phone);
            Ok(seen)
        });
        assert!(let_in.unwrap().is_none());

        let connection = let_device_in(&clients, None, || Ok(Some(phone))).unwrap();
        assert!(!connection.unwrap().1.revoked.is_disconnected());
    }

    /// Whatever becomes of the answer to the one that asks, as another copy of the browser could
    /// go on without its login.
    #[test]
    fn ending_a_login_cuts_its_other_connections_at_once_and_no_other_login() {
        let root = tempfile::tempdir().unwrap();
        let state = State::load(
            UkaiStore::open(root.path()).unwrap(),
            "desk",
            Arc::new(|| 1),
        );
        let state = state.unwrap();
        let clients = Clients::default();
        let [gone, stays] = [generate_token(), generate_token()].map(|token| {
            assert!(state.add_device_token(&token, state.node).unwrap());
            login_of(&token)
        });
        let asking = clients.device(state.node, Some(&gone));
        let copy = clients.device(state.node, Some(&gone));
        let other = clients.device(state.node, Some(&stays));
        let own = OwnLogin {
            id: gone.clone(),
            connection: asking.id,
        };
        assert!(end_login(&state, &clients, &gone, Some(&own)).unwrap());
        assert!(copy.revoked.is_disconnected());
        assert!(!asking.revoked.is_disconnected());
        assert!(!other.revoked.is_disconnected());
        drop(asking);
        assert!(!clients.is_online(&gone));
        assert!(clients.is_online(&stays));
        assert!(!end_login(&state, &clients, &gone, None).unwrap());
    }

    fn attach(clients: &Clients, ignores_pushes: bool) -> flume::Receiver<String> {
        let (outbox, events) = flume::unbounded();
        clients.attach(&outbox, ignores_pushes);
        events
    }

    #[test]
    fn the_newest_push_of_a_thread_waits_for_the_next_client_that_shows_it() {
        let clients = Clients::default();
        clients.push(push("first", "a"));
        let command = attach(&clients, true);
        clients.push(push("second", "a"));
        clients.push(push("third", "b"));
        let screen = attach(&clients, false);
        clients.push(push("fourth", "b"));
        let shown: Vec<String> = screen.drain().collect();
        assert_eq!(shown.len(), 3);
        for (event, title) in shown.iter().zip(["second", "third", "fourth"]) {
            assert!(event.contains(title), "{event}");
        }
        assert!(command.is_empty());
        assert!(attach(&clients, false).is_empty());
    }

    /// Clients from before `ignores_pushes` do not say it.
    #[test]
    fn a_client_that_says_nothing_about_pushes_gets_them() {
        let hello = json!({ "protocol_version": 1, "token": "", "client": "phone" });
        assert!(!from_value::<Hello>(hello).unwrap().ignores_pushes);
    }

    #[test]
    fn pushes_that_wait_are_bounded() {
        let clients = Clients::default();
        for thread in 0..=KEPT_PUSHES {
            clients.push(push("done", &format!("thread {thread}")));
        }
        let events: Vec<String> = attach(&clients, false).drain().collect();
        assert_eq!(events.len(), KEPT_PUSHES);
        assert!(events[0].contains("thread 1\""));
    }

    /// Only this code says for sure that the daemon does not have the session.
    #[test]
    fn a_session_that_was_not_taken_is_told_by_its_code() {
        let refused = NotTaken::from(ThreadError::Unknown("s".to_owned()));
        let error = RpcError::from(RequestError::NotTaken(refused));
        assert_eq!(
            serde_json::to_string(&error).unwrap(),
            r#"{"code":-32003,"message":"no thread s"}"#
        );
    }
}
