//! Copies of projects: streaming them between machines, and removing them.
//!
//! The machine that gets a copy is in charge of it. It picks the source, asks it for the stream,
//! and lets everyone who wants the same copy meanwhile share it.

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    fs,
    io::{self, BufRead, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    thread,
    time::Duration,
};

use makima_protocol::rpc::RpcError;
use makima_storage::paths::canonicalize_clean;
use makima_store_remote::protocol::generate_token;
use thiserror::Error;
use ukai_directory::{Body, Copy, NodeId, Project};
use ukai_net::{ByteStream, ByteWriter};
use ukai_plugins::contracts::{Decision, Receiving, Sending};
use ukai_protocol::{CopyPlan, Event, FAILED_CODE, PRIMARY_OFFLINE_CODE, TransferState};
use ukai_transfer::{Incoming, Plan, ReceiveError, SendError, Source, is_worktree};

use crate::{
    asks::{Ask, PeerError, Peers, read_answer, read_line, write_answer, write_line},
    mesh::{Mesh, MeshError},
    plugins::Plugins,
    projects::{self, ProjectError},
    server::Clients,
    state::{State, StateError},
};

const GIT: &str = "git";

const TRANSFER_ID_CHARS: usize = 16;
const BUFFER_BYTES: usize = 64 << 10;
/// Progress is told this often over a whole copy, and never for less than `MIN_STEP_BYTES`.
const PROGRESS_STEPS: u64 = 100;
const MIN_STEP_BYTES: u64 = 1 << 20;

pub const LOST_CONTACT: &str = "lost contact with the machine; it may still finish the copy";

#[derive(Debug, Error)]
pub enum CopyError {
    #[error("primary {0} is offline. Copy from another copy? It may be older or differ.")]
    PrimaryOffline(String),
    #[error("{machine} already has the project at {path}")]
    AlreadyThere { machine: String, path: String },
    #[error("a machine cannot copy from itself")]
    FromItself,
    #[error("{0} is being removed or copied right now; try again later")]
    Busy(String),
    #[error("the copy is at {0} by now; look again before you remove it")]
    Moved(String),
    #[error("project '{0}' lives in that folder; remove or relocate it first")]
    InUse(String),
    #[error("cannot delete {path}: {error}")]
    Delete { path: String, error: io::Error },
    /// What a transfer policy says.
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    Peer(RpcError),
    #[error("the other machine went away: {0}")]
    Stream(#[from] io::Error),
    #[error(transparent)]
    Project(#[from] ProjectError),
    #[error(transparent)]
    Mesh(#[from] MeshError),
    #[error(transparent)]
    State(#[from] StateError),
    #[error(transparent)]
    Send(#[from] SendError),
    #[error(transparent)]
    Receive(#[from] ReceiveError),
}

impl From<PeerError> for CopyError {
    fn from(error: PeerError) -> Self {
        match error {
            PeerError::Mesh(error) => error.into(),
            PeerError::Stream(error) => error.into(),
            PeerError::Refused(error) => Self::Peer(error),
        }
    }
}

impl From<CopyError> for RpcError {
    fn from(error: CopyError) -> Self {
        match error {
            CopyError::Peer(error) => error,
            CopyError::PrimaryOffline(_) => Self::new(PRIMARY_OFFLINE_CODE, error.to_string()),
            error => Self::new(FAILED_CODE, error.to_string()),
        }
    }
}

enum Activity {
    Copying {
        id: String,
        /// Streams of other nodes that wait for news.
        watchers: Vec<flume::Sender<TransferState>>,
    },
    Removing,
}

pub(crate) struct Copies {
    state: Arc<State>,
    clients: Arc<Clients>,
    mesh: Arc<Mesh>,
    peers: Peers,
    plugins: Plugins,
    root: PathBuf,
    /// What happens to this machine's copies right now, by project.
    active: Mutex<BTreeMap<String, Activity>>,
    settled: Condvar,
    /// Copies on other machines whose news are passed on to clients here.
    relayed: Mutex<BTreeSet<String>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Copies {
    pub(crate) fn new(
        state: Arc<State>,
        clients: Arc<Clients>,
        mesh: Arc<Mesh>,
        plugins: Plugins,
        root: PathBuf,
    ) -> Self {
        Self {
            state,
            clients,
            peers: Peers(Arc::clone(&mesh)),
            mesh,
            plugins,
            root,
            active: Mutex::default(),
            settled: Condvar::new(),
            relayed: Mutex::default(),
        }
    }

    /// Whether a copy of the project is on its way to this machine.
    pub(crate) fn is_copying(&self, project: &str) -> bool {
        let active = lock(&self.active);
        matches!(active.get(project), Some(Activity::Copying { .. }))
    }

    /// Waits until nothing is copied or removed any more.
    pub(crate) fn settle(&self, limit: Duration) {
        let _ = self
            .settled
            .wait_timeout_while(lock(&self.active), limit, |active| !active.is_empty());
    }

    pub(crate) fn plan(
        &self,
        project: &str,
        to: &str,
        from: Option<String>,
    ) -> Result<CopyPlan, CopyError> {
        let target = self.mesh.node(to)?;
        if target == self.state.node {
            return self.plan_here(project, from);
        }
        let project = project.to_owned();
        Ok(self.peers.ask(target, &Ask::Plan { project, from })?)
    }

    /// Starts a copy, or joins the one that runs, and returns its id. The rest is told in events.
    pub(crate) fn copy(
        self: &Arc<Self>,
        project: &str,
        to: &str,
        from: Option<String>,
    ) -> Result<String, CopyError> {
        let target = self.mesh.node(to)?;
        if target == self.state.node {
            return self.start(project, from, None);
        }
        let ask = Ask::Copy {
            project: project.to_owned(),
            from,
        };
        let mut news = self.peers.listen(target, &ask)?;
        let id: String = read_answer(&mut news)?;
        if lock(&self.relayed).insert(id.clone()) {
            let copies = Arc::clone(self);
            let (id, project) = (id.clone(), project.to_owned());
            thread::spawn(move || copies.relay(&id, &project, target, news));
        }
        Ok(id)
    }

    pub(crate) fn remove(
        &self,
        project: &str,
        machine: &str,
        path: String,
    ) -> Result<(), CopyError> {
        let machine = self.mesh.node(machine)?;
        if machine == self.state.node {
            return self.remove_here(project, &path);
        }
        let project = project.to_owned();
        Ok(self.peers.ask(machine, &Ask::Remove { project, path })?)
    }

    /// Answers another node about copies. Blocks until everything was said.
    pub(crate) fn answer(self: &Arc<Self>, ask: Ask, stream: ByteStream) {
        let mut writer = BufWriter::with_capacity(BUFFER_BYTES, stream.writer);
        let answered = self
            .answer_with(ask, &mut writer)
            .and_then(|()| writer.into_inner().map_err(io::IntoInnerError::into_error))
            .and_then(ByteWriter::finish);
        if let Err(error) = answered {
            tracing::info!(%error, "another node was not answered");
        }
    }

    fn answer_with(self: &Arc<Self>, ask: Ask, out: &mut impl Write) -> io::Result<()> {
        match ask {
            Ask::Plan { project, from } => write_answer(out, self.plan_here(&project, from)),
            Ask::Remove { project, path } => write_answer(out, self.remove_here(&project, &path)),
            Ask::Measure { project } => write_answer(out, self.measure(&project)),
            Ask::Copy { project, from } => {
                let (watcher, news) = flume::unbounded();
                write_answer(out, self.start(&project, from, Some(watcher)))?;
                news.iter().try_for_each(|state| write_line(out, &state))
            }
            Ask::Relocate { project, path } => {
                let moved = projects::relocate(&self.state, &project, Path::new(&path));
                if moved.is_ok() {
                    self.clients.broadcast(&Event::DirectoryChanged);
                }
                write_answer(out, moved.map_err(CopyError::from))
            }
            // Whoever reads the stream answers the rest itself.
            Ask::Watch
            | Ask::Start { .. }
            | Ask::Prompt { .. }
            | Ask::Stop { .. }
            | Ask::Delete { .. }
            | Ask::Rename { .. }
            | Ask::Read { .. }
            | Ask::Models { .. }
            | Ask::Open { .. }
            | Ask::Client => Ok(()),
            Ask::Send { project } => {
                match self.source(&project) {
                    Ok(source) => source.send(out),
                    Err(error) => ukai_transfer::refuse(out, &error),
                }
                .unwrap_or_else(|error| tracing::warn!(%error, project, "project not sent"));
                Ok(())
            }
        }
    }

    /// Tells clients here about a copy on another machine.
    fn relay(&self, id: &str, project: &str, machine: NodeId, mut news: impl BufRead) {
        loop {
            let state = read_line(&mut news).unwrap_or_else(|_| TransferState::Failed {
                message: LOST_CONTACT.to_owned(),
            });
            let last = !matches!(state, TransferState::Copying { .. });
            self.broadcast(id, project, machine, state);
            if last {
                break;
            }
        }
        lock(&self.relayed).remove(id);
    }

    fn broadcast(&self, id: &str, project: &str, machine: NodeId, state: TransferState) {
        self.clients.broadcast(&Event::Transfer {
            id: id.to_owned(),
            project: project.to_owned(),
            machine: machine.to_string(),
            state,
        });
    }

    /// This machine's folder of a project, ready to be sent.
    fn source(&self, project: &str) -> Result<Source, CopyError> {
        let entry = projects::find(&self.state, project)?;
        let here = self.state.node;
        let path = if entry.primary.machine == here {
            entry.primary.path
        } else {
            projects::copy_on(&self.state, project, here)
                .ok_or_else(|| self.no_copy(&entry.name, here))?
                .path
        };
        let folder = Path::new(&path);
        let worktree = is_worktree(folder);
        let sending = Sending {
            project: project.to_owned(),
            path: path.clone(),
            worktree,
        };
        self.plugins
            .may_send(&sending)
            .map_err(CopyError::Refused)?;
        let open = match worktree {
            true => Source::open_worktree,
            false => Source::open,
        };
        Ok(open(folder, OsStr::new(GIT))?)
    }

    fn no_copy(&self, project: &str, machine: NodeId) -> ProjectError {
        ProjectError::NoCopy {
            project: project.to_owned(),
            machine: self.mesh.name(machine),
        }
    }

    fn already_there(&self, path: String) -> CopyError {
        CopyError::AlreadyThere {
            machine: self.state.name.clone(),
            path,
        }
    }

    fn measure(&self, project: &str) -> Result<Plan, CopyError> {
        Ok(self.source(project)?.plan()?)
    }

    pub(crate) fn plan_here(
        &self,
        project: &str,
        from: Option<String>,
    ) -> Result<CopyPlan, CopyError> {
        let route = self.route(project, from)?;
        let ask = Ask::Measure {
            project: project.to_owned(),
        };
        let plan: Plan = self.peers.ask(route.source, &ask)?;
        let (name, decision) = self.decide(project, &route, Some(&plan))?;
        Ok(CopyPlan {
            from: route.source.to_string(),
            path: self.root.join(name).to_string_lossy().into_owned(),
            files: plan.files,
            bytes: plan.bytes,
            warnings: plan.warnings,
            confirm: decision.confirm,
        })
    }

    /// Asks the policies about a copy for this machine. Returns the name of its folder too.
    fn decide(
        &self,
        project: &str,
        route: &Route,
        plan: Option<&Plan>,
    ) -> Result<(String, Decision), CopyError> {
        let receiving = Receiving {
            project: project.to_owned(),
            name: route.project.name.clone(),
            from: route.source.to_string(),
            files: plan.map(|plan| plan.files),
            bytes: plan.map(|plan| plan.bytes),
        };
        let mut decision = self
            .plugins
            .may_receive(&receiving)
            .map_err(CopyError::Refused)?;
        let mut named = route.project.clone();
        if let Some(folder) = decision.folder.take() {
            named.name = folder;
        }
        Ok((projects::folder_name(&named, project), decision))
    }

    /// Where a copy for this machine comes from, or why there is none.
    fn route(&self, project: &str, from: Option<String>) -> Result<Route, CopyError> {
        let here = self.state.node;
        let entry = projects::find(&self.state, project)?;
        let primary = entry.primary.machine;
        if primary == here {
            return Err(self.already_there(entry.primary.path));
        }
        // A copy whose folder is gone may be made again.
        if let Some(copy) = projects::copy_on(&self.state, project, here)
            && fs::symlink_metadata(&copy.path).is_ok()
        {
            return Err(self.already_there(copy.path));
        }
        let source = match from {
            Some(from) => self.mesh.node(&from)?,
            None => primary,
        };
        if source == here {
            return Err(CopyError::FromItself);
        }
        if source != primary && projects::copy_on(&self.state, project, source).is_none() {
            return Err(self.no_copy(&entry.name, source).into());
        }
        if !self.mesh.is_online(source) {
            let name = self.mesh.name(source);
            return Err(if source == primary {
                CopyError::PrimaryOffline(name)
            } else {
                MeshError::Offline(name).into()
            });
        }
        Ok(Route {
            source,
            project: entry,
        })
    }

    pub(crate) fn start(
        self: &Arc<Self>,
        project: &str,
        from: Option<String>,
        watcher: Option<flume::Sender<TransferState>>,
    ) -> Result<String, CopyError> {
        let mut active = lock(&self.active);
        match active.get_mut(project) {
            Some(Activity::Copying { id, watchers }) => {
                watchers.extend(watcher);
                return Ok(id.clone());
            }
            Some(Activity::Removing) => return Err(CopyError::Busy(project.to_owned())),
            None => {}
        }
        let route = self.route(project, from)?;
        let id = generate_token()[..TRANSFER_ID_CHARS].to_owned();
        active.insert(
            project.to_owned(),
            Activity::Copying {
                id: id.clone(),
                watchers: watcher.into_iter().collect(),
            },
        );
        let copies = Arc::clone(self);
        let (project, started) = (project.to_owned(), id.clone());
        thread::spawn(move || {
            let end = match copies.receive(&project, &started, &route) {
                Ok(path) => {
                    copies.clients.broadcast(&Event::DirectoryChanged);
                    TransferState::Copied { path }
                }
                Err(error) => {
                    tracing::warn!(%error, project, "copy failed");
                    TransferState::Failed {
                        message: error.to_string(),
                    }
                }
            };
            copies.tell(&project, end);
        });
        Ok(id)
    }

    /// Tells everyone who waits for a copy how it stands, and forgets it when it is over.
    fn tell(&self, project: &str, state: TransferState) {
        let mut active = lock(&self.active);
        if let Some(Activity::Copying { id, watchers }) = active.get_mut(project) {
            watchers.retain(|watcher| watcher.send(state.clone()).is_ok());
            self.broadcast(id, project, self.state.node, state.clone());
        }
        if !matches!(state, TransferState::Copying { .. }) {
            active.remove(project);
            self.settled.notify_all();
        }
    }

    fn receive(&self, project: &str, id: &str, route: &Route) -> Result<String, CopyError> {
        let folder = ukai_transfer::incoming_folder(&self.root, id);
        self.temporarily(&folder, || self.receive_into(project, id, route))?
    }

    /// Does `work`, which makes `folder` and deletes it again or moves it away. If this daemon dies
    /// meanwhile, the next one knows the folder for ukai's own.
    fn temporarily<T>(&self, folder: &Path, work: impl FnOnce() -> T) -> Result<T, CopyError> {
        let is_there = || fs::symlink_metadata(folder).is_ok();
        if is_there() {
            return Err(ReceiveError::Exists(folder.to_owned()).into());
        }
        self.state.add_temporary_folder(folder)?;
        let done = work();
        if !is_there()
            && let Err(error) = self.state.forget_temporary_folder(folder)
        {
            tracing::warn!(%error, folder = %folder.display(), "a folder that is gone is still on record");
        }
        Ok(done)
    }

    fn receive_into(&self, project: &str, id: &str, route: &Route) -> Result<String, CopyError> {
        let (name, _) = self.decide(project, route, None)?;
        let ask = Ask::Send {
            project: project.to_owned(),
        };
        let mut stream = self.peers.listen(route.source, &ask)?;
        let mut told = None;
        let incoming = Incoming::receive(&mut stream, &self.root, id, |bytes, total| {
            let step = (total / PROGRESS_STEPS).max(MIN_STEP_BYTES);
            if told.is_none_or(|told| bytes < told || bytes - told >= step) {
                told = Some(bytes);
                self.tell(project, TransferState::Copying { bytes, total });
            }
        })?;
        // The project may have been removed or moved here meanwhile.
        let primary = projects::find(&self.state, project)?.primary;
        if primary.machine == self.state.node {
            return Err(self.already_there(primary.path));
        }
        let folder = incoming.place(&name)?;
        let path = canonicalize_clean(&folder).to_string_lossy().into_owned();
        let copy = Copy {
            path: path.clone(),
            copied_at_ms: (self.state.now)(),
            from: route.source,
            created_by_ukai: true,
        };
        let key = projects::copy_key(project, self.state.node);
        if let Err(error) = self.state.write(vec![(key, Body::Copy(copy))]) {
            if let Err(error) = self.delete_folder(&folder, id) {
                tracing::error!(%error, path, "copy without a record not deleted");
            }
            return Err(error.into());
        }
        Ok(path)
    }

    fn remove_here(&self, project: &str, path: &str) -> Result<(), CopyError> {
        {
            let mut active = lock(&self.active);
            if active.contains_key(project) {
                return Err(CopyError::Busy(project.to_owned()));
            }
            active.insert(project.to_owned(), Activity::Removing);
        }
        let removed = self.delete(project, path);
        lock(&self.active).remove(project);
        self.settled.notify_all();
        self.clients.broadcast(&Event::DirectoryChanged);
        removed
    }

    fn delete_folder(&self, folder: &Path, id: &str) -> Result<(), CopyError> {
        let leaving = ukai_transfer::leaving_folder(folder, id);
        let deleted = self.temporarily(&leaving, || ukai_transfer::remove(folder, id))?;
        deleted.map_err(|error| CopyError::Delete {
            path: folder.display().to_string(),
            error,
        })
    }

    /// Deletes a copy's folder, but only one that ukai made itself, then its record.
    fn delete(&self, project: &str, expected: &str) -> Result<(), CopyError> {
        let here = self.state.node;
        let entry = projects::find(&self.state, project)?;
        let copy = projects::copy_on(&self.state, project, here)
            .ok_or_else(|| self.no_copy(&entry.name, here))?;
        if copy.path != expected {
            return Err(CopyError::Moved(copy.path));
        }
        let folder = Path::new(&copy.path);
        if copy.created_by_ukai && fs::symlink_metadata(folder).is_ok() {
            if let Some(other) = projects::inside(&self.state, project, folder) {
                return Err(CopyError::InUse(other.name));
            }
            let id = &generate_token()[..TRANSFER_ID_CHARS];
            self.delete_folder(folder, id)?;
        }
        let key = projects::copy_key(project, here);
        Ok(self.state.write(vec![(key, Body::Tombstone)])?)
    }
}

struct Route {
    source: NodeId,
    project: Project,
}
