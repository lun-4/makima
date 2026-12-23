//! Starting threads on this machine: where they work, and the copy that has to be there first.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use event_listener::Event;
use makima_domain::{ModelId, id::MakimaId};
use makima_protocol::rpc::RpcError;
use serde_json::json;
use thiserror::Error;
use ukai_protocol::{CONFIRM_CODE, CopyInfo, CopyPlan, NewThread, ThreadState, TransferState};

use crate::{
    copies::{Copies, CopyError},
    projects,
    state::State,
    threads::{self, ThreadError, Threads},
};

/// Messages that wait for a copy.
const MAX_PROMPTS: usize = 64;
pub const TOO_MANY_PROMPTS: &str = "too many messages wait for the copy of the project already";
pub const STILL_COPYING: &str = "the project of this thread is still being copied";

#[derive(Debug, Error)]
pub(crate) enum StartError {
    #[error("the folder of '{name}' is gone: {path}. Relocate the project")]
    PrimaryMissing { name: String, path: String },
    #[error("no folder for a thread without a project: {0}")]
    Scratch(io::Error),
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
    #[error(transparent)]
    Copy(#[from] CopyError),
    #[error(transparent)]
    Thread(#[from] ThreadError),
}

impl From<StartError> for RpcError {
    fn from(error: StartError) -> Self {
        let message = error.to_string();
        let (code, data) = match error {
            StartError::Confirm(plan) => (CONFIRM_CODE, Some(json!(plan))),
            StartError::Offline { error, copies } => {
                return Self {
                    data: Some(json!(copies)),
                    ..Self::from(*error)
                };
            }
            StartError::Copy(error) => return error.into(),
            _ => (ukai_protocol::FAILED_CODE, None),
        };
        Self {
            data,
            ..Self::new(code, message)
        }
    }
}

/// A thread whose copy is on the way, or failed.
struct Pending {
    project: String,
    model: Option<ModelId>,
    from: Option<String>,
    /// In seconds since 1970.
    since: u64,
    state: Mutex<ThreadState>,
    /// The messages so far. `None` once the thread itself takes them.
    prompts: Mutex<Option<Vec<String>>>,
}

impl Pending {
    /// Keeps a message for later. `false` when the thread takes them itself by now.
    fn queue(&self, text: &str) -> Result<bool, StartError> {
        let mut prompts = lock(&self.prompts);
        let Some(prompts) = &mut *prompts else {
            return Ok(false);
        };
        if prompts.len() >= MAX_PROMPTS {
            return Err(StartError::TooManyPrompts);
        }
        prompts.push(text.to_owned());
        Ok(true)
    }
}

/// Kept in memory only: a daemon that stops in the middle of a copy forgets the thread, which has
/// said nothing yet.
pub(crate) struct Starter {
    state: Arc<State>,
    copies: Arc<Copies>,
    threads: Threads,
    /// Where threads without a project work.
    scratch: PathBuf,
    pending: Mutex<BTreeMap<String, Arc<Pending>>>,
    changed: Arc<Event>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Starter {
    pub(crate) fn new(
        state: Arc<State>,
        copies: Arc<Copies>,
        threads: Threads,
        scratch: PathBuf,
    ) -> Self {
        Self {
            changed: threads.changes(),
            state,
            copies,
            threads,
            scratch,
            pending: Mutex::default(),
        }
    }

    /// Threads that wait for their copy, as id, project, since when, and state.
    pub(crate) fn pending(&self) -> Vec<(String, String, u64, ThreadState)> {
        lock(&self.pending)
            .iter()
            .map(|(id, pending)| {
                let state = lock(&pending.state).clone();
                (id.clone(), pending.project.clone(), pending.since, state)
            })
            .collect()
    }

    /// Starts a thread, or the copy that it needs, and returns its id.
    pub(crate) async fn start(self: &Arc<Self>, new: NewThread) -> Result<String, StartError> {
        let NewThread {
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
        let id = MakimaId::generate();
        let folder = match (cwd, &project) {
            (Some(cwd), _) => Some(PathBuf::from(cwd)),
            (None, None) => Some(self.scratch_folder(&id)?),
            (None, Some(project)) => self.folder(project)?,
        };
        let Some(cwd) = folder else {
            let project = project.unwrap_or_default();
            return self
                .copy_first(id.to_string(), project, model, from, prompt, confirmed)
                .await;
        };
        let new = threads::NewThread {
            project,
            cwd,
            model,
        };
        let id = self.threads.start_as(id, new).await?;
        if let Some(prompt) = prompt {
            self.threads.prompt(&id, prompt).await?;
        }
        Ok(id)
    }

    fn scratch_folder(&self, id: &MakimaId) -> Result<PathBuf, StartError> {
        let folder = self.scratch.join(id.to_string());
        fs::create_dir_all(&folder).map_err(StartError::Scratch)?;
        Ok(folder)
    }

    /// The project's folder here. `None` when it has to be copied, for the first time or again.
    fn folder(&self, project: &str) -> Result<Option<PathBuf>, StartError> {
        let entry = projects::find(&self.state, project).map_err(CopyError::from)?;
        let here = self.state.node;
        if entry.primary.machine == here {
            let path = entry.primary.path;
            if !Path::new(&path).is_dir() {
                return Err(StartError::PrimaryMissing {
                    name: entry.name,
                    path,
                });
            }
            return Ok(Some(path.into()));
        }
        let copy = projects::copy_on(&self.state, project, here);
        Ok(copy
            .map(|copy| PathBuf::from(copy.path))
            .filter(|path| path.is_dir()))
    }

    async fn copy_first(
        self: &Arc<Self>,
        id: String,
        project: String,
        model: Option<ModelId>,
        from: Option<String>,
        prompt: Option<String>,
        confirmed: bool,
    ) -> Result<String, StartError> {
        // Nobody wants to wait for a big copy only to hear this.
        if let Err(error @ ThreadError::NoProvider(_)) = self.threads.models(false).await {
            return Err(error.into());
        }
        let starter = Arc::clone(self);
        let (wanted, source) = (project.clone(), from.clone());
        let news = smol::unblock(move || starter.copy(&wanted, source, confirmed)).await?;
        let pending = Arc::new(Pending {
            project,
            model,
            from,
            since: (self.state.now)() / 1000,
            state: Mutex::new(ThreadState::Copying { bytes: 0, total: 0 }),
            prompts: Mutex::new(Some(prompt.into_iter().collect())),
        });
        lock(&self.pending).insert(id.clone(), Arc::clone(&pending));
        self.changed.notify(usize::MAX);
        self.wait_for_copy(id.clone(), pending, news);
        Ok(id)
    }

    /// Plans and starts a copy, or joins the one under way. Blocks.
    fn copy(
        &self,
        project: &str,
        from: Option<String>,
        confirmed: bool,
    ) -> Result<flume::Receiver<TransferState>, StartError> {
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
                let plan = self.copies.plan_here(project, from.clone());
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
                let _ = watcher.send(TransferState::Copied { path });
            }
            started => started?,
        }
        Ok(news)
    }

    fn wait_for_copy(
        self: &Arc<Self>,
        id: String,
        pending: Arc<Pending>,
        news: flume::Receiver<TransferState>,
    ) {
        let starter = Arc::clone(self);
        smol::spawn(async move {
            let mut failure = "the copy ended without a result".to_owned();
            while let Ok(state) = news.recv_async().await {
                match state {
                    TransferState::Copying { bytes, total } => {
                        *lock(&pending.state) = ThreadState::Copying { bytes, total };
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
            tracing::warn!(thread = id, failure, "a thread was not started");
            *lock(&pending.state) = ThreadState::Failed { reason: failure };
            starter.changed.notify(usize::MAX);
        })
        .detach();
    }

    /// Starts the thread in its copy, and gives it the messages that came meanwhile.
    async fn begin(&self, id: &str, pending: &Pending, cwd: PathBuf) -> Result<(), ThreadError> {
        {
            let all = lock(&self.pending);
            if !all.contains_key(id) {
                return Ok(());
            }
            *lock(&pending.state) = ThreadState::Working;
        }
        let known = id.parse();
        let id = known.map_err(|_| ThreadError::Unknown(id.to_owned()))?;
        let new = threads::NewThread {
            project: Some(pending.project.clone()),
            cwd,
            model: pending.model.clone(),
        };
        let id = self.threads.start_as(id, new).await?;
        loop {
            let prompts = {
                let mut waiting = lock(&pending.prompts);
                let prompts = waiting.as_mut().map(std::mem::take).unwrap_or_default();
                if prompts.is_empty() {
                    // From here on they go to the thread itself.
                    *waiting = None;
                    break;
                }
                prompts
            };
            for prompt in prompts {
                if let Err(error) = self.threads.prompt(&id, prompt).await {
                    tracing::error!(%error, thread = id, "a message that waited is lost");
                }
            }
        }
        lock(&self.pending).remove(&id);
        self.changed.notify(usize::MAX);
        Ok(())
    }

    /// Takes a message for a thread. After a failed copy it is tried again.
    pub(crate) async fn prompt(self: &Arc<Self>, id: &str, text: String) -> Result<(), StartError> {
        let pending = lock(&self.pending).get(id).cloned();
        let Some(pending) = pending else {
            return Ok(self.threads.prompt(id, text).await?);
        };
        if !pending.queue(&text)? {
            return Ok(self.threads.prompt(id, text).await?);
        }
        let again = {
            let mut state = lock(&pending.state);
            let failed = matches!(*state, ThreadState::Failed { .. });
            if failed {
                *state = ThreadState::Copying { bytes: 0, total: 0 };
            }
            failed
        };
        if !again {
            return Ok(());
        }
        self.changed.notify(usize::MAX);
        let starter = Arc::clone(self);
        let (project, from) = (pending.project.clone(), pending.from.clone());
        // The user agreed the first time.
        let started = smol::unblock(move || starter.copy(&project, from, true)).await;
        match started {
            Ok(news) => {
                self.wait_for_copy(id.to_owned(), pending, news);
                Ok(())
            }
            Err(error) => {
                *lock(&pending.state) = ThreadState::Failed {
                    reason: error.to_string(),
                };
                lock(&pending.prompts).as_mut().map(Vec::pop);
                self.changed.notify(usize::MAX);
                Err(error)
            }
        }
    }

    /// Waits for a thread whose copy is there and whose worker starts. Refuses one that nobody can
    /// follow yet.
    pub(crate) async fn started(&self, id: &str) -> Result<(), StartError> {
        loop {
            let changed = self.changed.listen();
            let state = lock(&self.pending)
                .get(id)
                .map(|pending| lock(&pending.state).clone());
            match state {
                None => return Ok(()),
                Some(ThreadState::Working) => changed.await,
                Some(_) => return Err(StartError::StillCopying),
            }
        }
    }

    /// Forgets a thread that never started. Its copy goes on, for the project's sake.
    pub(crate) fn forget(&self, id: &str) -> bool {
        let known = {
            let mut all = lock(&self.pending);
            let starts = |pending: &Arc<Pending>| *lock(&pending.state) == ThreadState::Working;
            !all.get(id).is_some_and(starts) && all.remove(id).is_some()
        };
        if known {
            self.changed.notify(usize::MAX);
        }
        known
    }
}
