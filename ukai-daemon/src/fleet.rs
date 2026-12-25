//! The threads of every machine. Each daemon tells the others of its own on a stream per link, and
//! what it is asked about another machine's thread it passes on.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io,
    mem::discriminant,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use event_listener::Event;
use futures_lite::FutureExt;
use makima_domain::LockExt;
use makima_protocol::{hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION, rpc::RpcError};
use makima_storage::store::{LeaseToken, ListFilter, Store, StoreError};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, from_value, to_value};
use smol::{LocalExecutor, Timer};
use ukai_directory::NodeId;
use ukai_net::{ByteStream, ByteWriter};
use ukai_plugins::contracts::Happening;
use ukai_protocol::{
    FAILED_CODE, MachineChoice, Message, ModelInfo, NewThread, Placement, ProjectInfo, Records,
    Route, StartedThread, ThreadInfo, ThreadState, mentions,
};

use crate::{
    asks::{Ask, Errand, LineReader, Peers, Told, send_line},
    channel::{self, Incoming, Outgoing, Pipe},
    copies::Copies,
    mesh::Mesh,
    plugins::{News, Plugins, thread_of},
    projects,
    server::Clients,
    starting::Starter,
    state::{State, StateError},
    threads::{self, ThreadError, Threads},
};

/// Before a node that is there and does not tell of its threads is asked again.
const UNKNOWN_ASK: &str = "the ukai on that machine does not know this yet; update makima there";
const RETRY: Duration = Duration::from_secs(1);
/// How long the answer to a start waits for news of the thread.
const KNOWN_LIMIT: Duration = Duration::from_secs(5);
/// What happened that a slow node has not heard yet.
const QUEUED_HAPPENINGS: usize = 256;
/// Of a journal, per answer.
const PAGE_BYTES: usize = 1 << 20;

type Answer<T> = Result<T, RpcError>;

pub(crate) struct Fleet {
    state: Arc<State>,
    mesh: Arc<Mesh>,
    peers: Peers,
    copies: Arc<Copies>,
    threads: Threads,
    starter: Arc<Starter>,
    clients: Arc<Clients>,
    plugins: Plugins,
    store: Arc<dyn Store>,
    /// How often folders are looked for.
    poll: Duration,
    /// This machine's, as the others were told.
    local: Mutex<Arc<Snapshot>>,
    told: Event,
    watchers: Mutex<Vec<flume::Sender<Told>>>,
    remote: Mutex<BTreeMap<NodeId, Snapshot>>,
    /// Notified when `remote` changes.
    heard: Event,
    followed: Mutex<BTreeSet<NodeId>>,
    happened: flume::Receiver<(String, Happening)>,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Snapshot {
    threads: Vec<ThreadInfo>,
    missing: Vec<String>,
}

/// Which folders are there. Each is looked at once, so that a project and its threads do not
/// disagree about one that goes meanwhile.
#[derive(Default)]
struct Folders(RefCell<BTreeMap<PathBuf, bool>>);

impl Folders {
    fn has(&self, folder: &Path) -> bool {
        let mut seen = self.0.borrow_mut();
        *seen
            .entry(folder.to_owned())
            .or_insert_with(|| folder.is_dir())
    }
}

pub(crate) struct Parts {
    pub(crate) state: Arc<State>,
    pub(crate) mesh: Arc<Mesh>,
    pub(crate) copies: Arc<Copies>,
    pub(crate) threads: Threads,
    pub(crate) starter: Arc<Starter>,
    pub(crate) clients: Arc<Clients>,
    pub(crate) plugins: Plugins,
    pub(crate) store: Arc<dyn Store>,
    pub(crate) poll: Duration,
    pub(crate) happened: flume::Receiver<(String, Happening)>,
}

fn failed(error: impl ToString) -> RpcError {
    RpcError::new(FAILED_CODE, error.to_string())
}

/// What the other machines told before this daemon started.
fn heard(state: &State) -> Result<BTreeMap<NodeId, Snapshot>, StateError> {
    let told = state.heard_threads()?.into_iter();
    Ok(told
        .filter_map(|(node, threads)| {
            let threads = serde_json::from_str(&threads).ok()?;
            let missing = Vec::new();
            Some((NodeId::try_from(node).ok()?, Snapshot { threads, missing }))
        })
        .collect())
}

/// As far as it is worth to be kept: whatever a thread does now is over by the time that somebody
/// reads this.
fn lasting(threads: &[ThreadInfo]) -> Vec<ThreadInfo> {
    let resting = |thread: &ThreadInfo| ThreadInfo {
        state: ThreadState::Resting,
        attached: 0,
        jobs: 0,
        ..thread.clone()
    };
    threads.iter().map(resting).collect()
}

impl Fleet {
    /// Blocks on the disk.
    pub(crate) fn new(parts: Parts) -> Self {
        let Parts {
            state,
            mesh,
            copies,
            threads,
            starter,
            clients,
            plugins,
            store,
            poll,
            happened,
        } = parts;
        let remote = heard(&state).unwrap_or_else(|error| {
            tracing::warn!(%error, "threads of machines that are away are not known");
            BTreeMap::new()
        });
        Self {
            peers: Peers(Arc::clone(&mesh)),
            state,
            mesh,
            copies,
            threads,
            starter,
            clients,
            plugins,
            store,
            poll,
            local: Mutex::default(),
            told: Event::new(),
            watchers: Mutex::default(),
            remote: Mutex::new(remote),
            heard: Event::new(),
            followed: Mutex::default(),
            happened,
        }
    }

    pub(crate) async fn run(&self) {
        let executor = LocalExecutor::new();
        let publish = async {
            loop {
                let changed = self.threads.changed();
                self.publish().await;
                changed
                    .or(async {
                        Timer::after(self.poll).await;
                    })
                    .await;
            }
        };
        let follow = async {
            self.starter.resume().await;
            while let Ok(node) = self.mesh.joined().recv_async().await {
                executor.spawn(self.starter.resume()).detach();
                if self.followed.lock_unpoisoned().insert(node) {
                    executor.spawn(self.follow(node)).detach();
                }
            }
        };
        let happenings = async {
            while let Ok((session, kind)) = self.happened.recv_async().await {
                self.publish().await;
                let local = Arc::clone(&self.local.lock_unpoisoned());
                let thread = local.threads.iter().find(|thread| thread.id == session);
                if let Some(thread) = thread {
                    self.tell_plugins(thread, kind);
                    let told = Told::Happened {
                        thread: Box::new(thread.clone()),
                        kind,
                    };
                    // One that is so far behind has more to worry about.
                    self.watchers.lock_unpoisoned().retain(|watcher| {
                        !matches!(
                            watcher.try_send(told.clone()),
                            Err(flume::TrySendError::Disconnected(_))
                        )
                    });
                }
            }
        };
        executor.run(publish.or(follow).or(happenings)).await;
    }

    fn tell_plugins(&self, thread: &ThreadInfo, kind: Happening) {
        self.plugins.tell(News::Thread {
            thread: Box::new(thread_of(thread.clone())),
            kind,
        });
    }

    /// Tells everybody about this machine's threads if something is new.
    async fn publish(&self) {
        let (state, threads) = (Arc::clone(&self.state), self.threads.clone());
        let (starter, store) = (Arc::clone(&self.starter), Arc::clone(&self.store));
        let now = smol::unblock(move || snapshot(&state, &threads, &starter, &*store)).await;
        let (before, now) = {
            let mut local = self.local.lock_unpoisoned();
            if **local == now {
                return;
            }
            let now = Arc::new(now);
            (std::mem::replace(&mut *local, Arc::clone(&now)), now)
        };
        for thread in changed(&before, &now) {
            self.tell_plugins(thread, Happening::State);
        }
        self.told.notify(usize::MAX);
        self.clients.threads_changed();
    }

    /// Hears of a node's threads as long as it is online.
    async fn follow(&self, node: NodeId) {
        loop {
            if let Err(error) = self.watch(node).await {
                tracing::debug!(%error, %node, "a node stopped telling of its threads");
            }
            self.clients.threads_changed();
            {
                let mut followed = self.followed.lock_unpoisoned();
                // A link that comes from now on is followed anew.
                if !self.mesh.is_online(node) {
                    followed.remove(&node);
                    return;
                }
            }
            Timer::after(RETRY).await;
        }
    }

    async fn watch(&self, node: NodeId) -> Result<(), RpcError> {
        let peers = self.peers.clone();
        let stream = smol::unblock(move || peers.open(node, &Ask::Watch)).await?;
        // The writer stays, or the other end takes this for a hang-up.
        let ByteStream {
            reader,
            writer: _writer,
        } = stream;
        let mut lines = LineReader::new(reader);
        let mut just_back = true;
        while let Some(told) = lines.next().await.map_err(failed)? {
            match told {
                Told::Threads { threads, missing } => {
                    let threads: Vec<ThreadInfo> = threads
                        .into_iter()
                        .map(|thread| ThreadInfo {
                            // Whatever it says, these are its own.
                            machine: node.to_string(),
                            ..thread
                        })
                        .collect();
                    let now = Snapshot { threads, missing };
                    let before = self.remote.lock_unpoisoned().insert(node, now.clone());
                    self.heard.notify(usize::MAX);
                    let before = before.unwrap_or_default();
                    self.keep(node, &before, &now).await;
                    for thread in changed(&before, &now) {
                        self.tell_plugins(thread, Happening::State);
                    }
                    // Nobody told of what happened while the link was down.
                    if std::mem::take(&mut just_back) {
                        for (thread, kind) in missed(&before, &now) {
                            self.tell_plugins(thread, kind);
                        }
                    }
                    self.clients.threads_changed();
                }
                Told::Happened { thread, kind } => {
                    let thread = ThreadInfo {
                        machine: node.to_string(),
                        ..*thread
                    };
                    self.tell_plugins(&thread, kind);
                }
            }
        }
        Ok(())
    }

    /// Remembers the threads of a node for a daemon that starts while the node is away.
    async fn keep(&self, node: NodeId, before: &Snapshot, now: &Snapshot) {
        let threads = lasting(&now.threads);
        if threads == lasting(&before.threads) {
            return;
        }
        let state = Arc::clone(&self.state);
        let kept = smol::unblock(move || {
            let told = serde_json::to_string(&threads)?;
            state.set_heard_threads(node, &told)
        });
        if let Err(error) = kept.await {
            tracing::warn!(%error, %node, "the threads of a node are not remembered");
        }
    }

    /// Tells another node of this machine's threads until it hangs up.
    async fn tell(&self, stream: ByteStream) -> io::Result<()> {
        let ByteStream { mut reader, writer } = stream;
        let (watcher, happened) = flume::bounded(QUEUED_HAPPENINGS);
        self.watchers.lock_unpoisoned().push(watcher);
        let tell = async {
            let mut last: Option<Arc<Snapshot>> = None;
            // The first snapshot has these already.
            happened.drain();
            loop {
                let changed = self.told.listen();
                let now = Arc::clone(&self.local.lock_unpoisoned());
                if last.as_ref().is_none_or(|last| !Arc::ptr_eq(last, &now)) {
                    let Snapshot { threads, missing } = (*now).clone();
                    send_line(&writer, &Told::Threads { threads, missing }).await?;
                    last = Some(now);
                    continue;
                }
                let news = async { happened.recv_async().await.ok() };
                let news = news.or(async {
                    changed.await;
                    None
                });
                if let Some(news) = news.await {
                    send_line(&writer, &news).await?;
                }
            }
        };
        let gone = async {
            while reader.next_chunk().await?.is_some() {}
            Ok(())
        };
        gone.or(tell).await
    }

    /// Every thread that is known, the newest first.
    pub(crate) fn list(&self) -> Vec<ThreadInfo> {
        let here = snapshot(&self.state, &self.threads, &self.starter, &*self.store);
        self.with_others(here.threads)
    }

    /// As [`Self::list`], from memory only: titles are those from the last change.
    pub(crate) fn known(&self) -> Vec<ThreadInfo> {
        let told = Arc::clone(&self.local.lock_unpoisoned());
        let told = told.threads.iter();
        let titles = told
            .map(|thread| {
                let stored = (thread.title.clone(), thread.updated_at);
                (thread.id.clone(), stored)
            })
            .collect();
        self.with_others(threads_here(
            &self.state,
            &self.threads,
            &self.starter,
            &Folders::default(),
            titles,
        ))
    }

    fn with_others(&self, mut all: Vec<ThreadInfo>) -> Vec<ThreadInfo> {
        let nodes: BTreeSet<NodeId> = self.others().collect();
        for (node, snapshot) in &*self.remote.lock_unpoisoned() {
            if nodes.contains(node) {
                let online = self.mesh.is_online(*node);
                all.extend(
                    snapshot
                        .threads
                        .iter()
                        .cloned()
                        .map(|thread| ThreadInfo { online, ..thread }),
                );
            }
        }
        all.sort_by(|one, other| {
            let newest = other.updated_at.cmp(&one.updated_at);
            newest.then_with(|| one.id.cmp(&other.id))
        });
        all
    }

    fn others(&self) -> impl Iterator<Item = NodeId> {
        self.mesh
            .nodes()
            .into_iter()
            .filter(|node| !node.this)
            .filter_map(|node| NodeId::try_from(node.id).ok())
    }

    /// The machines on which the folder of a project is gone.
    pub(crate) fn missing(&self) -> BTreeMap<String, Vec<String>> {
        let mut missing = BTreeMap::<String, Vec<String>>::new();
        let mut add = |machine: NodeId, projects: &[String]| {
            for project in projects {
                let machines = missing.entry(project.clone()).or_default();
                machines.push(machine.to_string());
            }
        };
        add(
            self.state.node,
            &missing_here(&self.state, &Folders::default()),
        );
        for (node, snapshot) in &*self.remote.lock_unpoisoned() {
            if self.mesh.is_online(*node) {
                add(*node, &snapshot.missing);
            }
        }
        missing
    }

    /// Has a machine do something, this one or another.
    pub(crate) async fn ask<T: DeserializeOwned + Send + 'static>(
        &self,
        machine: &str,
        errand: Errand,
    ) -> Answer<T> {
        let node = self.mesh.node(machine).map_err(failed)?;
        self.ask_node(node, errand).await
    }

    async fn ask_node<T: DeserializeOwned + Send + 'static>(
        &self,
        node: NodeId,
        errand: Errand,
    ) -> Answer<T> {
        if node == self.state.node {
            return from_value(self.perform(errand).await?).map_err(failed);
        }
        let peers = self.peers.clone();
        Ok(smol::unblock(move || peers.ask(node, errand)).await?)
    }

    /// Does here what a client of this machine or another node asked for.
    async fn perform(&self, errand: Errand) -> Answer<Value> {
        let copies = Arc::clone(&self.copies);
        match errand {
            Errand::Plan { project, from } => {
                written(smol::unblock(move || copies.plan(&project, from)).await?)
            }
            Errand::Remove { project, path } => {
                let copy = projects::copy_on(&self.state, &project, self.state.node);
                if copy.is_some_and(|copy| copy.created_by_ukai) {
                    self.check_unused(&path)?;
                }
                written(smol::unblock(move || copies.remove(&project, &path)).await?)
            }
            Errand::Measure { project } => {
                written(smol::unblock(move || copies.measure(&project)).await?)
            }
            Errand::Relocate { project, path } => {
                let state = Arc::clone(&self.state);
                let moved = move || projects::relocate(&state, &project, Path::new(&path));
                written(smol::unblock(moved).await.map_err(failed)?)
            }
            Errand::Start { thread } => written(self.starter.start(*thread).await?),
            Errand::Prompt { thread, text } => written(self.starter.prompt(&thread, text).await?),
            Errand::Stop { thread } => {
                written(self.threads.end_worker(&thread).await.map_err(failed)?)
            }
            Errand::Delete { thread } => written(self.delete(thread).await?),
            Errand::Rename { thread, title } => {
                written(self.threads.rename(&thread, title).await.map_err(failed)?)
            }
            Errand::Read { thread, after_ord } => written(self.read(thread, after_ord).await?),
            Errand::Models { refresh } => written(self.models(refresh).await?),
        }
    }

    pub(crate) async fn start(&self, new: NewThread) -> Answer<StartedThread> {
        let machine = match &new.machine {
            Some(machine) => machine.clone(),
            None => {
                let defaults = self.plugins.defaults(new.project.clone()).await;
                defaults.map_err(failed)?.machine
            }
        };
        let thread = Box::new(new);
        let thread: String = self.ask(&machine, Errand::Start { thread }).await?;
        self.wait_known(&thread).await;
        Ok(StartedThread { machine, thread })
    }

    /// Another machine tells of its threads on a stream of their own, so news of one can come after
    /// the answer that has its id. Whoever has the id may use it at once.
    async fn wait_known(&self, thread: &str) {
        let is_known = async {
            loop {
                let heard = self.heard.listen();
                if self.known().iter().any(|known| known.id == thread) {
                    return;
                }
                heard.await;
            }
        };
        is_known
            .or(async {
                Timer::after(KNOWN_LIMIT).await;
                tracing::warn!(
                    thread,
                    "a thread started, and its machine does not tell of it"
                );
            })
            .await;
    }

    async fn delete(&self, thread: String) -> Answer<()> {
        let (store, session) = (Arc::clone(&self.store), thread.clone());
        let delete = move |lease: Option<&LeaseToken>| match store.delete_session(&session, lease) {
            // Nothing was said in it yet, or an earlier try came this far.
            Err(StoreError::NotFound(_)) => Ok(()),
            deleted => deleted,
        };
        let deleted = self.starter.delete(&thread, delete).await;
        deleted.map_err(failed)
    }

    /// What an agent did in a copy may be nowhere else yet.
    fn check_unused(&self, folder: &str) -> Answer<()> {
        let here = self.state.node.to_string();
        let is_at_work = |thread: &ThreadInfo| {
            let works = matches!(
                thread.state,
                ThreadState::Working | ThreadState::Waiting { .. }
            );
            (works || thread.jobs > 0)
                && thread.machine == here
                && Path::new(&thread.cwd).starts_with(folder)
        };
        match self.known().iter().find(|thread| is_at_work(thread)) {
            Some(thread) => Err(failed(format!(
                "thread '{}' is at work in {folder}; stop it first",
                thread.title.trim()
            ))),
            None => Ok(()),
        }
    }

    async fn read(&self, thread: String, after_ord: Option<u64>) -> Answer<Records> {
        if let Err(error) = self.threads.check_known(&thread) {
            return match self.starter.is_waiting(&thread) {
                true => Ok(Records::default()),
                false => Err(failed(error)),
            };
        }
        let store = Arc::clone(&self.store);
        let page = smol::unblock(move || store.records(&thread, after_ord, PAGE_BYTES)).await;
        let page = page.map_err(|error: StoreError| failed(error))?;
        Ok(Records {
            more: page.next_after.is_some(),
            records: page
                .records
                .into_iter()
                .map(|record| (record.ord, record.payload))
                .collect(),
        })
    }

    async fn models(&self, refresh: bool) -> Answer<Vec<ModelInfo>> {
        let models = self.threads.models(refresh).await.map_err(failed)?;
        Ok(models
            .into_iter()
            .map(|entry| ModelInfo {
                id: entry.model.to_string(),
                provider: entry.provider_name,
            })
            .collect())
    }

    /// Asks the machine that has the primary.
    pub(crate) async fn relocate(&self, project: String, path: String) -> Answer<ProjectInfo> {
        let entry = projects::find(&self.state, &project).map_err(failed)?;
        let relocate = Errand::Relocate { project, path };
        self.ask_node(entry.primary.machine, relocate).await
    }

    /// Opens a channel to a thread, wherever it is.
    pub(crate) async fn open(
        &self,
        machine: &str,
        thread: &str,
        client: &str,
        worker_protocol: u32,
    ) -> Answer<Pipe> {
        let node = self.mesh.node(machine).map_err(failed)?;
        if node == self.state.node {
            return self.open_here(thread, client, worker_protocol).await;
        }
        let ask = Ask::Open {
            thread: thread.to_owned(),
            client: client.to_owned(),
            worker_protocol,
        };
        let peers = self.peers.clone();
        let ByteStream { reader, writer } = smol::unblock(move || peers.open(node, &ask)).await?;
        let mut lines = LineReader::new(reader);
        let answer: Option<Answer<()>> = lines.next().await.map_err(failed)?;
        answer.ok_or_else(|| failed("the other machine hung up"))??;
        let (reader, read) = lines.into_parts();
        Ok(Pipe {
            incoming: Incoming::node(reader, read),
            outgoing: Outgoing::Node(writer),
            attached: None,
        })
    }

    /// The channel carries what the client and the worker say as it is, so they have to speak the
    /// same version.
    async fn open_here(&self, thread: &str, client: &str, worker_protocol: u32) -> Answer<Pipe> {
        if worker_protocol != WORKER_PROTOCOL_VERSION {
            return Err(failed(ThreadError::OtherProtocol {
                machine: self.state.name.clone(),
                ours: WORKER_PROTOCOL_VERSION,
                client: worker_protocol,
            }));
        }
        self.starter.started(thread).await?;
        self.threads.open(thread, client).await.map_err(failed)
    }

    /// What a message says about where it goes, on top of what the user chose.
    pub(crate) async fn route(&self, message: Message) -> Answer<Route> {
        let Message {
            text,
            project,
            machine,
            machine_chosen,
        } = message;
        let taken = mentions::take(&text);
        let known = projects::list(&self.state);
        let nodes = self.mesh.nodes();
        let mentioned = taken.project.map(|name| {
            let all = known.iter().map(|project| (&project.id, &project.name));
            named("project", &name, all)
        });
        let project = mentioned.transpose()?.or(project);
        let mentioned = taken.node.map(|name| {
            let all = nodes.iter().map(|node| (&node.id, &node.name));
            named("machine", &name, all)
        });
        let mentioned = mentioned.transpose()?;
        let machine_chosen = machine_chosen || mentioned.is_some();
        let (machine, warning) = match mentioned.or(machine).filter(|_| machine_chosen) {
            Some(chosen) => (chosen, None),
            None => {
                let defaults = self.plugins.defaults(project.clone()).await;
                let defaults = defaults.map_err(failed)?;
                (defaults.machine, defaults.warning)
            }
        };
        let wanted = project
            .as_ref()
            .and_then(|id| known.iter().find(|project| project.id == *id));
        let place = |node: &ukai_protocol::NodeInfo| match wanted {
            _ if !node.online => Placement::Offline,
            None => Placement::Scratch,
            Some(project) if project.primary.machine == node.id => Placement::Primary,
            Some(project) => {
                let mut copies = project.copies.iter();
                if copies.any(|copy| copy.place.machine == node.id) {
                    Placement::HasCopy
                } else {
                    Placement::WillCopy
                }
            }
        };
        Ok(Route {
            text: taken.text,
            machine,
            machine_chosen,
            warning,
            machines: nodes
                .iter()
                .filter(|node| !node.client_only)
                .map(|node| MachineChoice {
                    machine: node.id.clone(),
                    name: node.name.clone(),
                    place: place(node),
                })
                .collect(),
            project,
        })
    }

    /// Hears an [`Ask`] on a stream and answers it, or hands the stream back for a client.
    pub(crate) async fn hear(self: Arc<Self>, stream: ByteStream) -> Option<(Incoming, Outgoing)> {
        let ByteStream { reader, writer } = stream;
        let mut lines = LineReader::new(reader);
        let ask = match lines.next().await {
            Ok(ask) => ask?,
            Err(error) => {
                tracing::info!(%error, "another node asked for something unknown");
                let _ = reply(writer, Err(failed(UNKNOWN_ASK))).await;
                return None;
            }
        };
        let (reader, read) = lines.into_parts();
        let copies = Arc::clone(&self.copies);
        let answered = match ask {
            Ask::Client => return Some((Incoming::node(reader, read), Outgoing::Node(writer))),
            Ask::Watch => self.tell(ByteStream { reader, writer }).await,
            Ask::Open {
                thread,
                client,
                worker_protocol,
            } => match self.open_here(&thread, &client, worker_protocol).await {
                Ok(worker) => {
                    if send_line(&writer, &Ok::<_, RpcError>(())).await.is_ok() {
                        let node = Pipe {
                            incoming: Incoming::node(reader, read),
                            outgoing: Outgoing::Node(writer),
                            attached: None,
                        };
                        channel::join(node, worker).await;
                    }
                    Ok(())
                }
                Err(error) => reply(writer, Err(error)).await,
            },
            Ask::Copy { project, from } => {
                smol::unblock(move || copies.copy_for(&project, from, writer)).await
            }
            Ask::Send { project } => smol::unblock(move || copies.send(&project, writer)).await,
            Ask::Once(errand) => {
                let relocates = matches!(errand, Errand::Relocate { .. });
                let answer = self.perform(errand).await;
                // After a request of a client here, `Mark::ChangesDirectory` does this.
                if relocates && answer.is_ok() {
                    self.clients
                        .broadcast(&ukai_protocol::Event::DirectoryChanged);
                }
                reply(writer, answer).await
            }
        };
        if let Err(error) = answered {
            tracing::debug!(%error, "another node was not answered");
        }
        None
    }
}

/// Threads that are new or do something else than before. How far a copy is does not count.
fn changed<'a>(
    before: &'a Snapshot,
    now: &'a Snapshot,
) -> impl Iterator<Item = &'a ThreadInfo> + 'a {
    now.threads.iter().filter(|thread| {
        let mut before = before.threads.iter();
        let before = before.find(|other| other.id == thread.id);
        before.is_none_or(|before| discriminant(&before.state) != discriminant(&thread.state))
    })
}

/// What happened in threads between two snapshots, as far as those tell.
fn missed<'a>(before: &Snapshot, now: &'a Snapshot) -> Vec<(&'a ThreadInfo, Happening)> {
    let happened = |thread: &ThreadInfo| {
        let mut before = before.threads.iter();
        let before = before.find(|other| other.id == thread.id);
        let before = before.map(|other| &other.state);
        let was_busy = matches!(
            before,
            Some(ThreadState::Working | ThreadState::Waiting { .. })
        );
        match thread.state {
            _ if before == Some(&thread.state) => None,
            ThreadState::Waiting { on } => Some(match on {
                ukai_protocol::Ask::Permission => Happening::Permission,
                ukai_protocol::Ask::Question => Happening::Question,
            }),
            // Its worker may have gone to rest since.
            ThreadState::Idle | ThreadState::Resting => was_busy.then_some(Happening::Finished),
            ThreadState::Failed { .. } => was_busy.then_some(Happening::Failed),
            _ => None,
        }
    };
    let threads = now.threads.iter();
    threads
        .filter_map(|thread| Some((thread, happened(thread)?)))
        .collect()
}

fn written(answer: impl Serialize) -> Answer<Value> {
    to_value(answer).map_err(failed)
}

async fn reply(writer: ByteWriter, answer: Answer<Value>) -> io::Result<()> {
    send_line(&writer, &answer).await?;
    writer.finish()
}

/// The id of what the user called `name`.
fn named<'a>(
    what: &str,
    name: &str,
    all: impl Iterator<Item = (&'a String, &'a String)>,
) -> Answer<String> {
    let mut found: Vec<&String> = Vec::new();
    for (id, known) in all {
        if id == name {
            return Ok(id.clone());
        }
        if known == name {
            found.push(id);
        }
    }
    match found.as_slice() {
        [id] => Ok((*id).clone()),
        [] => Err(failed(format!("there is no {what} '{name}'"))),
        ids => {
            let ids: Vec<&str> = ids.iter().map(|id| id.as_str()).collect();
            let ids = ids.join(", ");
            Err(failed(format!(
                "'{name}' is the name of more than one {what}; use an id: {ids}"
            )))
        }
    }
}

fn snapshot(state: &State, threads: &Threads, starter: &Starter, store: &dyn Store) -> Snapshot {
    let stored = store.list(&ListFilter::default()).unwrap_or_else(|error| {
        tracing::warn!(%error, "titles of threads not read");
        Vec::new()
    });
    let stored = stored
        .into_iter()
        .map(|summary| (summary.id.to_string(), (summary.title, summary.updated_at)))
        .collect();
    let folders = Folders::default();
    // First, as a thread may work further down in a folder that goes meanwhile.
    let missing = missing_here(state, &folders);
    Snapshot {
        threads: threads_here(state, threads, starter, &folders, stored),
        missing,
    }
}

/// `stored` has the titles and when they changed, by thread.
fn threads_here(
    state: &State,
    threads: &Threads,
    starter: &Starter,
    folders: &Folders,
    mut stored: BTreeMap<String, (String, u64)>,
) -> Vec<ThreadInfo> {
    let here = state.node.to_string();
    let running = threads.list().into_iter().map(|info| {
        let (project, cwd) = (info.project.as_deref(), Path::new(&info.cwd));
        let folder = projects::folder_of_thread(state, project, cwd, |folder| folders.has(folder));
        let threads::ThreadInfo {
            session_id,
            project,
            cwd,
            state,
            attached,
            waiting,
        } = info;
        let jobs = match state {
            threads::ThreadState::Running { jobs, .. } => jobs,
            _ => 0,
        };
        let state = match state {
            threads::ThreadState::Resting => ThreadState::Resting,
            threads::ThreadState::Failed { reason } => ThreadState::Failed { reason },
            threads::ThreadState::Running { working, .. } => match waiting {
                Some(on) => ThreadState::Waiting { on },
                None if working => ThreadState::Working,
                None => ThreadState::Idle,
            },
        };
        let (title, updated_at) = stored.remove(&session_id).unwrap_or_default();
        ThreadInfo {
            id: session_id,
            machine: here.clone(),
            project,
            cwd,
            title,
            updated_at,
            state,
            attached: attached as u64,
            jobs: jobs as u64,
            online: true,
            folder_missing: folder.is_none(),
        }
    });
    let mut all: Vec<ThreadInfo> = running.collect();
    for (id, project, since, state_of) in starter.pending() {
        if let Some(thread) = all.iter_mut().find(|thread| thread.id == id) {
            // It has begun, and did not take every message that waited for it.
            if let ThreadState::Failed { .. } = state_of {
                thread.state = state_of;
            }
        } else {
            all.push(ThreadInfo {
                id,
                machine: here.clone(),
                project,
                cwd: String::new(),
                title: String::new(),
                updated_at: since,
                state: state_of,
                attached: 0,
                jobs: 0,
                online: true,
                folder_missing: false,
            });
        }
    }
    all
}

/// Projects that should have a folder on this machine and do not.
fn missing_here(state: &State, folders: &Folders) -> Vec<String> {
    let here = state.node.to_string();
    let gone = |place: &ukai_protocol::Place| {
        place.machine == here && !folders.has(Path::new(&place.path))
    };
    projects::list(state)
        .into_iter()
        .filter(|project| {
            let copies = project.copies.iter().map(|copy| &copy.place);
            copies.chain([&project.primary]).any(gone)
        })
        .map(|project| project.id)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::{fs, slice};

    use makima_storage::store::UkaiStore;
    use test_case::test_case;
    use ukai_protocol::Ask::{Permission, Question};

    use super::{
        Folders, Happening, Snapshot, State, ThreadInfo, ThreadState, missed, missing_here,
        projects,
    };

    const PERMISSION: ThreadState = ThreadState::Waiting { on: Permission };
    const QUESTION: ThreadState = ThreadState::Waiting { on: Question };

    fn snapshot(state: Option<ThreadState>) -> Snapshot {
        let threads = state.into_iter().map(|state| ThreadInfo {
            id: "thread".to_owned(),
            machine: "desk".to_owned(),
            project: None,
            cwd: String::new(),
            title: String::new(),
            updated_at: 0,
            folder_missing: false,
            state,
            attached: 0,
            jobs: 0,
            online: true,
        });
        Snapshot {
            threads: threads.collect(),
            missing: Vec::new(),
        }
    }

    #[test]
    fn a_folder_that_goes_meanwhile_is_there_for_the_whole_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let folder = root.path().join("app");
        fs::create_dir(&folder).unwrap();
        let project = projects::add(&state, &folder, None).unwrap();
        let folder = PathBuf::from(&project.primary.path);

        let folders = Folders::default();
        assert!(missing_here(&state, &folders).is_empty());
        fs::remove_dir(&folder).unwrap();
        let of_thread = |folders: &Folders| {
            let id = Some(project.id.as_str());
            projects::folder_of_thread(&state, id, &folder, |folder| folders.has(folder))
        };
        assert_eq!(of_thread(&folders), Some(folder.clone()));

        let next = Folders::default();
        assert_eq!(missing_here(&state, &next), slice::from_ref(&project.id));
        assert_eq!(of_thread(&next), None);
    }

    #[test_case(Some(ThreadState::Working), ThreadState::Idle => Some(Happening::Finished))]
    #[test_case(Some(PERMISSION), ThreadState::Resting => Some(Happening::Finished))]
    #[test_case(Some(ThreadState::Working), ThreadState::Failed { reason: String::new() } => Some(Happening::Failed))]
    #[test_case(Some(ThreadState::Idle), ThreadState::Resting => None)]
    #[test_case(None, ThreadState::Idle => None ; "nobody knew that it worked")]
    #[test_case(Some(ThreadState::Idle), ThreadState::Working => None)]
    #[test_case(Some(PERMISSION), PERMISSION => None ; "told already")]
    #[test_case(Some(PERMISSION), QUESTION => Some(Happening::Question))]
    #[test_case(None, PERMISSION => Some(Happening::Permission))]
    fn a_link_that_comes_back_tells_what_was_missed(
        before: Option<ThreadState>,
        now: ThreadState,
    ) -> Option<Happening> {
        let (before, now) = (snapshot(before), snapshot(Some(now)));
        let missed = missed(&before, &now);
        missed.first().map(|(_, kind)| *kind)
    }
}
