//! Starting threads on this machine: where they work, and the copy that has to be there first.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs, io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};

use event_listener::Event;
use futures_lite::FutureExt;
use makima_domain::{
    LockExt, ModelId,
    id::{MakimaId, MakimaIdParseError},
};
use makima_protocol::rpc::RpcError;
use makima_storage::store::{LeaseToken, StoreError};
use serde::{Deserialize, Serialize};
use smol::{Timer, lock::Mutex as AsyncMutex};
use thiserror::Error;
use ukai_client::Failure;
use ukai_plugins::contracts::Happening;
use ukai_protocol::{CopyInfo, CopyPlan, FAILED_CODE, NewThread, ThreadState, TransferState};

use crate::{
    copies::{Copies, CopyError, CopyNews},
    projects,
    state::{State, StateError},
    threads::{self, ThreadError, Threads},
};

/// How long a thread that is there is kept from whoever opens it while its messages go out.
const DELIVERY_LIMIT: Duration = Duration::from_secs(10);
/// Messages that wait for a copy.
const MAX_PROMPTS: usize = 64;
pub const TOO_MANY_PROMPTS: &str = "too many messages wait for the copy of the project already";
pub const STILL_COPYING: &str = "the project of this thread is still being copied";
pub const NOT_STARTED: &str =
    "this thread has not started yet, as its project is not here yet; it can be deleted instead";
pub const INTERRUPTED: &str =
    "the daemon stopped before the copy was done; it goes on once the other machine is there";
pub const BROKEN_OFF: &str =
    "the other machine went away before the copy was done; it goes on once that is there";
/// Before a copy that broke off is tried again although its source looks online. Doubled each time.
const RETRY_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_RETRY: Duration = Duration::from_secs(10 * 60);
const MOST_DOUBLINGS: u32 = 10;

#[derive(Debug, Error)]
pub(crate) enum StartError {
    #[error("the folder of '{name}' is gone: {path}. Relocate the project")]
    PrimaryMissing { name: String, path: String },
    #[error("no folder for a thread without a project: {0}")]
    Scratch(io::Error),
    #[error("{cwd} is not known to belong to the project {project} on this machine")]
    OtherFolder { cwd: String, project: String },
    #[error("`id`: {0}")]
    Id(MakimaIdParseError),
    #[error("`model`: {0}")]
    Model(String),
    #[error("the project has to be copied first: {}", .0.confirm.as_deref().unwrap_or_default())]
    Confirm(Box<CopyPlan>),
    #[error("{error}")]
    Offline {
        error: Box<CopyError>,
        /// Which may be used instead.
        copies: Vec<CopyInfo>,
    },
    #[error("{TOO_MANY_PROMPTS}")]
    TooManyPrompts,
    #[error("{STILL_COPYING}")]
    StillCopying,
    #[error("{0}. Send a message to try again")]
    NotCopied(String),
    #[error(transparent)]
    Copy(#[from] CopyError),
    #[error(transparent)]
    Thread(#[from] ThreadError),
    #[error(transparent)]
    State(#[from] StateError),
}

impl From<StartError> for RpcError {
    fn from(error: StartError) -> Self {
        let message = error.to_string();
        match error {
            StartError::Confirm(plan) => Failure::Confirm(plan).into_error(message),
            StartError::Offline { copies, .. } => {
                Failure::PrimaryOffline(Some(copies)).into_error(message)
            }
            StartError::Copy(error) => error.into(),
            StartError::TooManyPrompts | StartError::Thread(ThreadError::NotSent(_)) => {
                Failure::NotSent.into_error(message)
            }
            _ => Self::new(FAILED_CODE, message),
        }
    }
}

/// A thread that starts, whose copy is on the way or failed, or whose messages were not taken.
struct Pending {
    project: Option<String>,
    /// Where it works, if nothing has to be copied for that.
    cwd: Option<PathBuf>,
    model: Option<ModelId>,
    from: Option<String>,
    /// In seconds since 1970.
    since: u64,
    state: Mutex<ThreadState>,
    /// The messages so far. `None` once the thread itself takes them, or is deleted.
    prompts: Mutex<Option<VecDeque<Arc<str>>>>,
    /// Without a message, the copy is tried again once its source is there: this daemon or that of the
    /// source stopped meanwhile.
    resumes: AtomicBool,
    /// Held during a try that nobody asked for.
    resuming: AsyncMutex<()>,
    /// How often it broke off.
    breaks: AtomicU32,
}

/// A [`Pending`] as `ukai.db` has it.
#[derive(Deserialize, Serialize)]
struct Stored {
    project: Option<String>,
    #[serde(default)]
    cwd: Option<PathBuf>,
    model: Option<ModelId>,
    from: Option<String>,
    since: u64,
    prompts: VecDeque<String>,
}

impl Pending {
    /// Keeps a message for later. `None` when the thread takes them itself by now.
    fn queue(&self, text: &str) -> Result<Option<Arc<str>>, StartError> {
        let mut prompts = self.prompts.lock_unpoisoned();
        let Some(prompts) = &mut *prompts else {
            return Ok(None);
        };
        if prompts.len() >= MAX_PROMPTS {
            return Err(StartError::TooManyPrompts);
        }
        let message: Arc<str> = Arc::from(text);
        prompts.push_back(Arc::clone(&message));
        Ok(Some(message))
    }

    /// Drops a message that [`Self::queue`] kept, and no other with the same text: the thread has it
    /// now, or its sender hears that it was refused.
    fn remove(&self, message: &Arc<str>) {
        if let Some(prompts) = &mut *self.prompts.lock_unpoisoned() {
            prompts.retain(|waiting| !Arc::ptr_eq(waiting, message));
        }
    }

    /// Whether the last try failed. Another one is on its way after this, as `state` says.
    fn tries_again(&self, state: ThreadState) -> bool {
        let mut now = self.state.lock_unpoisoned();
        let failed = matches!(*now, ThreadState::Failed { .. });
        if failed {
            *now = state;
        }
        failed
    }
}

fn restored(state: &State) -> Result<BTreeMap<String, Arc<Pending>>, StateError> {
    let mut all = BTreeMap::new();
    for (id, stored) in state.waiting_threads()? {
        let Stored {
            project,
            cwd,
            model,
            from,
            since,
            prompts,
        } = match serde_json::from_str(&stored) {
            Ok(stored) => stored,
            Err(error) => {
                tracing::error!(%error, thread = id, "a thread that waited for its copy is lost");
                continue;
            }
        };
        let pending = Pending {
            project,
            cwd,
            model,
            from,
            since,
            state: Mutex::new(ThreadState::Failed {
                reason: INTERRUPTED.to_owned(),
            }),
            prompts: Mutex::new(Some(prompts.into_iter().map(Arc::from).collect())),
            resumes: AtomicBool::new(true),
            resuming: AsyncMutex::default(),
            breaks: AtomicU32::new(0),
        };
        all.insert(id, Arc::new(pending));
    }
    Ok(all)
}

/// Whoever hears that a thread waits, or that it has a message, finds it again after the daemon
/// stopped, since both are in `ukai.db` before that is said.
pub(crate) struct Starter {
    state: Arc<State>,
    copies: Arc<Copies>,
    threads: Threads,
    /// Where threads without a project work.
    scratch: PathBuf,
    pending: Mutex<BTreeMap<String, Arc<Pending>>>,
    /// The threads that somebody starts right now.
    starting: Mutex<BTreeSet<MakimaId>>,
    changed: Arc<Event>,
}

/// Nobody else starts the thread with this id meanwhile.
struct Starting<'a> {
    starter: &'a Starter,
    id: MakimaId,
}

impl Drop for Starting<'_> {
    fn drop(&mut self) {
        self.starter.starting.lock_unpoisoned().remove(&self.id);
        self.starter.changed.notify(usize::MAX);
    }
}

impl Starter {
    /// Blocks on the disk.
    pub(crate) fn new(
        state: Arc<State>,
        copies: Arc<Copies>,
        threads: Threads,
        scratch: PathBuf,
    ) -> Result<Self, StateError> {
        Ok(Self {
            changed: threads.changes(),
            pending: Mutex::new(restored(&state)?),
            starting: Mutex::default(),
            state,
            copies,
            threads,
            scratch,
        })
    }

    /// Goes on with what an earlier daemon left, as far as the other machines are there. Each
    /// thread by itself, since its messages may take as long as the disk is full.
    pub(crate) fn resume(self: &Arc<Self>) {
        let all = self.pending.lock_unpoisoned().clone();
        for (id, pending) in all {
            let starter = Arc::clone(self);
            smol::spawn(async move { starter.resume_one(&id, &pending).await }).detach();
        }
    }

    async fn resume_one(self: &Arc<Self>, id: &str, pending: &Arc<Pending>) {
        // A machine that comes during a try may be what that one misses.
        let _resuming = pending.resuming.lock().await;
        let reason = match &*pending.state.lock_unpoisoned() {
            ThreadState::Failed { reason } => reason.clone(),
            _ => return,
        };
        if !pending.resumes.load(Ordering::Acquire) || !self.tries_again(id, pending) {
            return;
        }
        match self.go_on(id, pending).await {
            // Whoever waits for the copy sees to the rest.
            Ok(()) => {}
            Err(StartError::Offline { .. }) => self.wait(pending, reason),
            Err(StartError::Copy(error)) if error.is_broken_off() => self.wait(pending, reason),
            Err(_) => self.give_up(id, pending),
        }
    }

    fn wait(&self, pending: &Pending, reason: String) {
        *pending.state.lock_unpoisoned() = ThreadState::Failed { reason };
        self.changed.notify(usize::MAX);
    }

    /// It goes on with the next message, so the user has to hear of it.
    fn give_up(&self, id: &str, pending: &Pending) {
        pending.resumes.store(false, Ordering::Release);
        self.threads.tell(id, Happening::Failed);
    }

    /// Its source may be back already, and then no news of that comes any more.
    fn broke_off(self: &Arc<Self>, id: String, pending: Arc<Pending>) {
        pending.resumes.store(true, Ordering::Release);
        self.fail(&id, &pending, BROKEN_OFF.to_owned());
        let breaks = pending.breaks.fetch_add(1, Ordering::Relaxed);
        let pause = RETRY_PAUSE.saturating_mul(1 << breaks.min(MOST_DOUBLINGS));
        let starter = Arc::clone(self);
        smol::spawn(async move {
            Timer::after(pause.min(LONGEST_RETRY)).await;
            let current = starter.pending.lock_unpoisoned().get(&id).cloned();
            if current.is_some_and(|current| Arc::ptr_eq(&current, &pending)) {
                starter.resume_one(&id, &pending).await;
            }
        })
        .detach();
    }

    /// Writes down what a thread waits with, or that it waits no more.
    async fn keep(&self, id: &str, pending: &Arc<Pending>) -> Result<(), StateError> {
        let (state, id) = (Arc::clone(&self.state), id.to_owned());
        let pending = Arc::clone(pending);
        smol::unblock(move || {
            // Held until it is written, so that the last one to write has the last word.
            let prompts = pending.prompts.lock_unpoisoned();
            let stored = prompts.as_ref().map(|prompts| {
                serde_json::to_string(&Stored {
                    project: pending.project.clone(),
                    cwd: pending.cwd.clone(),
                    model: pending.model.clone(),
                    from: pending.from.clone(),
                    since: pending.since,
                    prompts: prompts.iter().map(|text| text.to_string()).collect(),
                })
            });
            state.set_waiting_thread(&id, stored.transpose()?.as_deref())
        })
        .await
    }

    /// Threads that wait for their copy, as id, project, since when, and state.
    pub(crate) fn pending(&self) -> Vec<(String, Option<String>, u64, ThreadState)> {
        self.pending
            .lock_unpoisoned()
            .iter()
            .map(|(id, pending)| {
                let state = pending.state.lock_unpoisoned().clone();
                (id.clone(), pending.project.clone(), pending.since, state)
            })
            .collect()
    }

    /// Waits for whoever starts the same thread.
    async fn claim(&self, id: MakimaId) -> Starting<'_> {
        loop {
            let changed = self.changed.listen();
            if self.starting.lock_unpoisoned().insert(id) {
                return Starting { starter: self, id };
            }
            changed.await;
        }
    }

    /// Starts a thread, or the copy that it needs, and returns its id. One that is there already
    /// has its message, or keeps it for later, since `ukai.db` had both before the thread began.
    pub(crate) async fn start(self: &Arc<Self>, new: NewThread) -> Result<String, StartError> {
        let NewThread {
            id,
            machine: _,
            project,
            cwd,
            model,
            prompt,
            from,
            confirmed,
        } = new;
        let model: Option<ModelId> = model
            .map(|model| model.parse())
            .transpose()
            .map_err(|error| StartError::Model(format!("{error}")))?;
        let id = id
            .map(|id| id.parse())
            .transpose()
            .map_err(StartError::Id)?;
        let id = id.unwrap_or_else(MakimaId::generate);
        let _starting = self.claim(id).await;
        let name = id.to_string();
        if self.has_begun(&name) || self.pending.lock_unpoisoned().contains_key(&name) {
            return Ok(name);
        }
        // Its project may have a sandbox of its own, also for whoever names only the folder. Who names
        // both cannot have the thread work for one project in the folder of another.
        if let (Some(project), Some(cwd)) = (&project, &cwd)
            && !projects::has(
                &self.state,
                self.threads.folders().links(),
                project,
                Path::new(cwd),
            )
            .await
        {
            return Err(StartError::OtherFolder {
                cwd: cwd.clone(),
                project: project.clone(),
            });
        }
        let project = match (project, &cwd) {
            (None, Some(cwd)) => {
                let links = self.threads.folders().links();
                let around = projects::around(&self.state, links, Path::new(cwd));
                around.await.map_err(ThreadError::from)?
            }
            (project, _) => project,
        };
        let folder = match (cwd, &project) {
            (Some(cwd), _) => Some(PathBuf::from(cwd)),
            (None, None) => Some(self.scratch_folder(&id).await?),
            (None, Some(project)) => self.folder(project).await?,
        };
        let pending = Arc::new(Pending {
            project,
            cwd: folder.clone(),
            model,
            from,
            since: (self.state.now)() / 1000,
            state: Mutex::new(match folder {
                Some(_) => ThreadState::Working,
                None => ThreadState::Copying { bytes: 0, total: 0 },
            }),
            prompts: Mutex::new(Some(prompt.into_iter().map(Arc::from).collect())),
            resumes: AtomicBool::new(false),
            resuming: AsyncMutex::default(),
            breaks: AtomicU32::new(0),
        });
        match folder {
            Some(cwd) => self.start_in(&name, pending, cwd).await?,
            None => self.copy_first(&name, pending, confirmed).await?,
        }
        Ok(name)
    }

    /// Fails only if there is no thread then.
    async fn start_in(
        &self,
        id: &str,
        pending: Arc<Pending>,
        cwd: PathBuf,
    ) -> Result<(), StartError> {
        self.keep(id, &pending).await?;
        let Err(error) = self.begin(id, &pending, cwd).await else {
            return Ok(());
        };
        if self.has_begun(id) {
            let mut all = self.pending.lock_unpoisoned();
            all.insert(id.to_owned(), Arc::clone(&pending));
            drop(all);
            self.fail(id, &pending, error.to_string());
            return Ok(());
        }
        *pending.prompts.lock_unpoisoned() = None;
        if let Err(error) = self.keep(id, &pending).await {
            tracing::error!(%error, thread = id, "a thread that did not start is still on record");
        }
        Err(error.into())
    }

    /// Whether nothing was said in this thread yet, and only its first messages are known. One that
    /// has begun may still have messages that wait for it.
    pub(crate) fn waits_to_begin(&self, id: &str) -> bool {
        self.pending.lock_unpoisoned().contains_key(id) && !self.has_begun(id)
    }

    async fn scratch_folder(&self, id: &MakimaId) -> Result<PathBuf, StartError> {
        let folder = self.scratch.join(id.to_string());
        let made = smol::unblock(move || fs::create_dir_all(&folder).map(|()| folder));
        made.await.map_err(StartError::Scratch)
    }

    /// The project's folder here. `None` when it has to be copied, for the first time or again.
    async fn folder(&self, project: &str) -> Result<Option<PathBuf>, StartError> {
        let entry = projects::find(&self.state, project).map_err(CopyError::from)?;
        let here = self.state.node;
        let is_there = async |path: &str| {
            let there = self.threads.folders().has(Path::new(path)).await;
            there.map_err(ThreadError::from)
        };
        if entry.primary.machine == here {
            let path = entry.primary.path;
            if !is_there(&path).await? {
                return Err(StartError::PrimaryMissing {
                    name: entry.name,
                    path,
                });
            }
            return Ok(Some(path.into()));
        }
        match projects::copy_on(&self.state, project, here) {
            Some(copy) if is_there(&copy.path).await? => Ok(Some(copy.path.into())),
            _ => Ok(None),
        }
    }

    async fn copy_first(
        self: &Arc<Self>,
        id: &str,
        pending: Arc<Pending>,
        confirmed: bool,
    ) -> Result<(), StartError> {
        // Nobody wants to wait for a big copy only to hear this.
        if let Err(error @ ThreadError::NoProvider(_)) = self.threads.models(false).await {
            return Err(error.into());
        }
        let news = self.copy_for(&pending, confirmed).await?;
        self.keep(id, &pending).await?;
        self.pending
            .lock_unpoisoned()
            .insert(id.to_owned(), Arc::clone(&pending));
        self.changed.notify(usize::MAX);
        self.wait_for_copy(id.to_owned(), pending, news);
        Ok(())
    }

    async fn copy_for(
        self: &Arc<Self>,
        pending: &Pending,
        confirmed: bool,
    ) -> Result<flume::Receiver<CopyNews>, StartError> {
        let starter = Arc::clone(self);
        let project = pending.project.clone().unwrap_or_default();
        let from = pending.from.clone();
        smol::unblock(move || starter.copy(&project, from, confirmed)).await
    }

    /// Plans and starts a copy, or joins the one under way. Blocks.
    fn copy(
        &self,
        project: &str,
        from: Option<String>,
        confirmed: bool,
    ) -> Result<flume::Receiver<CopyNews>, StartError> {
        let failed = |error| match error {
            CopyError::PrimaryOffline(_) => StartError::Offline {
                error: Box::new(error),
                copies: projects::list(&self.state)
                    .into_iter()
                    .filter(|known| known.id == project)
                    .flat_map(|known| known.copies)
                    .collect(),
            },
            error => error.into(),
        };
        let (watcher, news) = flume::unbounded();
        let started = || {
            if !confirmed && !self.copies.is_copying(project) {
                let plan = self.copies.plan(project, from.clone());
                let plan = plan.map_err(failed)?;
                if plan.confirm.is_some() {
                    return Err(StartError::Confirm(Box::new(plan)));
                }
            }
            let copy = self
                .copies
                .start(project, from.clone(), Some(watcher.clone()));
            copy.map(drop).map_err(failed)
        };
        match started() {
            // Another one was just finished.
            Err(StartError::Copy(CopyError::AlreadyThere { path, .. })) => {
                let _ = watcher.send(TransferState::Copied { path }.into());
            }
            started => started?,
        }
        Ok(news)
    }

    /// Whether the thread itself is there, and only messages wait for it.
    fn has_begun(&self, id: &str) -> bool {
        self.threads.check_known(id).is_ok()
    }

    fn tries_again(&self, id: &str, pending: &Pending) -> bool {
        pending.tries_again(match self.has_begun(id) || pending.cwd.is_some() {
            true => ThreadState::Working,
            false => ThreadState::Copying { bytes: 0, total: 0 },
        })
    }

    /// Tries again what failed: the copy, the start, or only the messages if the thread is there.
    /// Goes on to its end also when the caller stops waiting for it, as a client that leaves does:
    /// until then the thread takes messages that nobody else would deliver.
    async fn go_on(self: &Arc<Self>, id: &str, pending: &Arc<Pending>) -> Result<(), StartError> {
        let (done, gone_on) = flume::bounded(1);
        let (starter, id, pending) = (Arc::clone(self), id.to_owned(), Arc::clone(pending));
        smol::spawn(async move {
            let _ = done.send(starter.try_to_go_on(&id, &pending).await);
        })
        .detach();
        let gone_on = gone_on.recv_async().await;
        gone_on.unwrap_or_else(|_| Err(ThreadError::ShuttingDown.into()))
    }

    async fn try_to_go_on(
        self: &Arc<Self>,
        id: &str,
        pending: &Arc<Pending>,
    ) -> Result<(), StartError> {
        self.changed.notify(usize::MAX);
        let gone_on = match &pending.cwd {
            _ if self.has_begun(id) => self.deliver(id, pending).await,
            Some(cwd) => self.begin(id, pending, cwd.clone()).await,
            None => return self.copy_again(id, pending).await,
        };
        if let Err(error) = &gone_on {
            self.fail(id, pending, error.to_string());
        }
        Ok(gone_on?)
    }

    fn fail(&self, id: &str, pending: &Pending, reason: String) {
        tracing::warn!(thread = id, reason, "a thread does not go on");
        *pending.state.lock_unpoisoned() = ThreadState::Failed { reason };
        self.changed.notify(usize::MAX);
    }

    fn wait_for_copy(
        self: &Arc<Self>,
        id: String,
        pending: Arc<Pending>,
        news: flume::Receiver<CopyNews>,
    ) {
        let starter = Arc::clone(self);
        smol::spawn(async move {
            let mut failure = "the copy ended without a result".to_owned();
            while let Ok(news) = news.recv_async().await {
                if news.is_broken_off {
                    return starter.broke_off(id, pending);
                }
                match news.state {
                    TransferState::Copying { bytes, total } => {
                        *pending.state.lock_unpoisoned() = ThreadState::Copying { bytes, total };
                        starter.changed.notify(usize::MAX);
                    }
                    TransferState::Copied { path } => {
                        match starter.begin(&id, &pending, path.into()).await {
                            Ok(()) => return,
                            Err(error) => failure = error.to_string(),
                        }
                        break;
                    }
                    TransferState::Failed { message } => {
                        failure = message;
                        break;
                    }
                }
            }
            starter.fail(&id, &pending, failure);
            starter.give_up(&id, &pending);
        })
        .detach();
    }

    /// Starts the thread in its folder, and gives it the messages that came meanwhile.
    async fn begin(
        &self,
        id: &str,
        pending: &Arc<Pending>,
        cwd: PathBuf,
    ) -> Result<(), ThreadError> {
        {
            // Held meanwhile, as `disown` does.
            let prompts = pending.prompts.lock_unpoisoned();
            if prompts.is_none() {
                return Ok(());
            }
            *pending.state.lock_unpoisoned() = ThreadState::Working;
        }
        // An earlier daemon may have come this far and stopped before every message was out.
        if self.threads.check_known(id).is_err() {
            let known = id.parse();
            let new = threads::NewThread {
                project: pending.project.clone(),
                cwd,
                model: pending.model.clone(),
            };
            let id = known.map_err(|_| ThreadError::Unknown(id.to_owned()))?;
            self.threads.start_as(id, new).await?;
        }
        self.deliver(id, pending).await
    }

    /// Gives a thread the messages that waited for it, in order. One that it does not take, or whose
    /// worker ends before it is saved, stays first, for the next try.
    async fn deliver(&self, id: &str, pending: &Arc<Pending>) -> Result<(), ThreadError> {
        loop {
            let prompt = {
                let mut waiting = pending.prompts.lock_unpoisoned();
                let prompt = waiting.as_ref().and_then(VecDeque::front).cloned();
                if prompt.is_none() {
                    // From here on they go to the thread itself.
                    *waiting = None;
                }
                prompt
            };
            let is_last = prompt.is_none();
            if let Some(prompt) = prompt {
                self.threads.prompt(id, prompt.to_string()).await?;
                pending.remove(&prompt);
            }
            // A daemon that dies right before this sends the message twice, and never not at all.
            if let Err(error) = self.keep(id, pending).await {
                tracing::error!(%error, thread = id, "a thread that waited is still on record");
            }
            if is_last {
                break;
            }
        }
        self.pending.lock_unpoisoned().remove(id);
        self.changed.notify(usize::MAX);
        Ok(())
    }

    /// Takes a message for a thread. After a failed copy it is tried again.
    pub(crate) async fn prompt(self: &Arc<Self>, id: &str, text: String) -> Result<(), StartError> {
        let pending = self.pending.lock_unpoisoned().get(id).cloned();
        let Some(pending) = pending else {
            return Ok(self.threads.prompt(id, text).await?);
        };
        let Some(message) = pending.queue(&text)? else {
            return Ok(self.threads.prompt(id, text).await?);
        };
        let mut taken = self.keep(id, &pending).await.map_err(StartError::from);
        if taken.is_ok() && self.tries_again(id, &pending) {
            taken = self.go_on(id, &pending).await;
            // The message waits with the others, and the thread says why.
            if self.has_begun(id) {
                return Ok(());
            }
        }
        if taken.is_err() {
            pending.remove(&message);
            self.keep(id, &pending).await?;
        }
        taken
    }

    /// The user agreed to the copy the first time.
    async fn copy_again(
        self: &Arc<Self>,
        id: &str,
        pending: &Arc<Pending>,
    ) -> Result<(), StartError> {
        match self.copy_for(pending, true).await {
            Ok(news) => {
                self.wait_for_copy(id.to_owned(), Arc::clone(pending), news);
                Ok(())
            }
            Err(error) => {
                *pending.state.lock_unpoisoned() = ThreadState::Failed {
                    reason: error.to_string(),
                };
                self.changed.notify(usize::MAX);
                Err(error)
            }
        }
    }

    /// Waits for a thread whose copy is there and whose worker starts. Refuses one that nobody can
    /// follow yet. To look at a thread is also a reason to try its messages again.
    pub(crate) async fn started(self: &Arc<Self>, id: &str) -> Result<(), StartError> {
        // The messages may take as long as the disk is full, and nobody has to wait for that to look.
        let is_late = async {
            loop {
                Timer::after(DELIVERY_LIMIT).await;
                if self.has_begun(id) {
                    return Ok(());
                }
            }
        };
        self.settled(id).or(is_late).await
    }

    async fn settled(self: &Arc<Self>, id: &str) -> Result<(), StartError> {
        let pending = self.pending.lock_unpoisoned().get(id).cloned();
        if let Some(pending) = pending
            && self.has_begun(id)
            && self.tries_again(id, &pending)
            && let Err(error) = self.go_on(id, &pending).await
        {
            tracing::debug!(%error, thread = id, "opened while its messages wait");
        }
        loop {
            let changed = self.changed.listen();
            let state = self
                .pending
                .lock_unpoisoned()
                .get(id)
                .map(|pending| pending.state.lock_unpoisoned().clone());
            match state {
                None => return Ok(()),
                Some(ThreadState::Working) => changed.await,
                Some(_) if self.has_begun(id) => return Ok(()),
                Some(ThreadState::Failed { reason }) => return Err(StartError::NotCopied(reason)),
                Some(_) => return Err(StartError::StillCopying),
            }
        }
    }

    /// Deletes a thread, whether it has begun or not. `delete_journal` comes first, then every record
    /// of the thread in one step, then what is in memory. Wherever that breaks off, also with the
    /// daemon, the thread is still there with what waits for it, and can be deleted again. The copy
    /// goes on, for the project's sake.
    pub(crate) async fn delete(
        self: &Arc<Self>,
        id: &str,
        delete_journal: impl FnOnce(Option<&LeaseToken>) -> Result<(), StoreError> + Send + 'static,
    ) -> Result<(), ThreadError> {
        let (starter, thread) = (Arc::clone(self), id.to_owned());
        if !self.has_begun(id) {
            return smol::unblock(move || starter.disown(&thread, false)).await;
        }
        let delete = move |lease: Option<&LeaseToken>| {
            delete_journal(lease).map_err(StateError::from)?;
            starter.disown(&thread, true)
        };
        self.threads.forget(id, delete).await
    }

    /// Forgets a thread and its messages on the disk and then here. Refuses one that began, or is
    /// about to, when the caller thinks it has not `begun`: that one has a journal. Blocks.
    fn disown(&self, id: &str, begun: bool) -> Result<(), ThreadError> {
        let pending = self.pending.lock_unpoisoned().get(id).cloned();
        // Held until all is done, so that nobody writes them down again or begins the thread.
        let mut prompts = pending
            .as_ref()
            .map(|pending| pending.prompts.lock_unpoisoned());
        let begins = || {
            pending.as_ref().is_none_or(|pending| {
                *pending.state.lock_unpoisoned() == ThreadState::Working || self.has_begun(id)
            })
        };
        if !begun && begins() {
            return Err(ThreadError::Unknown(id.to_owned()));
        }
        self.state.disown_session(id)?;
        if let Some(prompts) = prompts.as_deref_mut() {
            *prompts = None;
        }
        self.pending.lock_unpoisoned().remove(id);
        if let Ok(id) = id.parse::<MakimaId>() {
            // One with files in it stays, as they may be what the thread was for.
            let _ = fs::remove_dir(self.scratch.join(id.to_string()));
        }
        self.changed.notify(usize::MAX);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;
    use ukai_protocol::Place;

    use super::{
        Arc, AsyncMutex, AtomicBool, CopyError, CopyInfo, CopyPlan, Mutex, Pending, RpcError,
        StartError, ThreadState, VecDeque,
    };

    fn plan() -> Box<CopyPlan> {
        Box::new(CopyPlan {
            from: "n".to_owned(),
            path: "/p".to_owned(),
            files: 1,
            bytes: 2,
            warnings: Vec::new(),
            confirm: Some("Big.".to_owned()),
        })
    }

    fn offline(copies: Vec<CopyInfo>) -> StartError {
        StartError::Offline {
            error: Box::new(primary_offline()),
            copies,
        }
    }

    fn primary_offline() -> CopyError {
        CopyError::PrimaryOffline("desk".to_owned())
    }

    fn copy() -> CopyInfo {
        CopyInfo {
            place: Place {
                machine: "m".to_owned(),
                path: "/p".to_owned(),
            },
            copied_at_ms: 3,
            from: "n".to_owned(),
            created_by_ukai: true,
        }
    }

    fn pending_with(texts: &[&str]) -> (Pending, Vec<Arc<str>>) {
        let pending = Pending {
            project: None,
            cwd: None,
            model: None,
            from: None,
            since: 0,
            state: Mutex::new(ThreadState::Working),
            prompts: Mutex::new(Some(VecDeque::new())),
            resumes: AtomicBool::new(false),
            resuming: AsyncMutex::default(),
            breaks: Default::default(),
        };
        let queued = texts
            .iter()
            .map(|text| pending.queue(text).unwrap().unwrap());
        let messages = queued.collect();
        (pending, messages)
    }

    fn texts(pending: Pending) -> Vec<String> {
        let prompts = pending.prompts.into_inner().unwrap().unwrap();
        prompts.iter().map(|text| text.to_string()).collect()
    }

    /// Two clients write at the same time, and the try of the first one fails.
    #[test_case(&["refused", "accepted"], &["accepted"] ; "another text")]
    #[test_case(&["same", "other", "same"], &["other", "same"] ; "the same text again")]
    fn a_refused_message_leaves_those_that_came_after_it(queued: &[&str], left: &[&str]) {
        let (pending, messages) = pending_with(queued);
        pending.remove(&messages[0]);
        assert_eq!(texts(pending), left);
    }

    #[test_case("accepted" ; "another text")]
    #[test_case("refused" ; "the same text again")]
    fn a_message_refused_while_it_goes_out_takes_no_other_with_it(next: &str) {
        let (pending, messages) = pending_with(&["refused", next]);
        // Once for its sender, and once when the thread has it.
        pending.remove(&messages[0]);
        pending.remove(&messages[0]);
        assert_eq!(texts(pending), [next]);
    }

    /// Clients of other versions act on the code and the data. The order of keys is left out: it
    /// depends on the features that a build has of serde_json.
    #[test_case(StartError::Confirm(plan()), r#"{"code":-32004,"message":"the project has to be copied first: Big.","data":{"bytes":2,"confirm":"Big.","files":1,"from":"n","path":"/p","warnings":[]}}"# ; "a copy to confirm")]
    #[test_case(offline(vec![copy()]), r#"{"code":-32002,"message":"primary desk is offline. Copy from another copy? It may be older or differ.","data":[{"copied_at_ms":3,"created_by_ukai":true,"from":"n","place":{"machine":"m","path":"/p"}}]}"# ; "another source")]
    #[test_case(offline(Vec::new()), r#"{"code":-32002,"message":"primary desk is offline. Copy from another copy? It may be older or differ.","data":[]}"# ; "no other source")]
    #[test_case(StartError::Copy(primary_offline()), r#"{"code":-32002,"message":"primary desk is offline. Copy from another copy? It may be older or differ."}"# ; "a copy alone")]
    #[test_case(StartError::StillCopying, r#"{"code":-32000,"message":"the project of this thread is still being copied"}"# ; "any other")]
    fn a_failure_is_written_as_it_always_was(error: StartError, written: &str) {
        let written: Value = serde_json::from_str(written).unwrap();
        assert_eq!(json!(RpcError::from(error)), written);
    }
}
