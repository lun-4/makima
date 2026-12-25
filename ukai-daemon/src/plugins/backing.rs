//! The contracts of ukai, carried out by the daemon.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
};

use serde_json::Value as Json;
use ukai_lua::{Caller, NativeEntry};
use ukai_plugins::{
    List,
    contracts::{
        self, CommandsHost, Copy, DirectoryHost, MACHINES, Missing, Model, ModelsHost, ModelsQuery,
        NewCopy, NewThread, Node, NodesHost, NotifyHost, PROJECTS, Place, Project, Push, StateHost,
        Thread, ThreadList, ThreadState as Shown, ThreadsHost, TransferHost, Worker, WorkersHost,
    },
    outline,
};
use ukai_protocol::{ModelInfo, NodeInfo, ProjectInfo, StartedThread, ThreadInfo};

use crate::{
    asks::Errand,
    copies::Copies,
    fleet::Fleet,
    launch::{LaunchRequest, Spawner},
    mesh::Mesh,
    projects,
    server::Clients,
    state::State,
    threads::{ThreadError, ThreadState, Threads},
};

const OFFLINE: &str = "it is offline";
/// Of a key and its value in `ukai/state`.
const MAX_KEPT_BYTES: usize = 256 * 1024;

/// What the contracts reach.
#[derive(Clone)]
pub(crate) struct Backing {
    pub(crate) state: Arc<State>,
    pub(crate) mesh: Arc<Mesh>,
    pub(crate) copies: Arc<Copies>,
    pub(crate) clients: Arc<Clients>,
    pub(crate) threads: Threads,
    pub(crate) fleet: Arc<Fleet>,
    /// What the entry `spawner` does unless the user replaced it.
    pub(crate) spawner: Arc<dyn Spawner>,
}

impl Backing {
    /// The daemon's entries by name.
    pub(super) fn natives(&self) -> BTreeMap<String, NativeEntry> {
        let spawner = Arc::clone(&self.spawner);
        let mut methods = contracts::methods(self, move |request| {
            Ok(spawner.spec(&LaunchRequest::from(request))?.into())
        });
        let mut natives = outline();
        for (name, native) in &mut natives {
            native.methods = methods.remove(name.as_str()).unwrap_or_default();
        }
        natives
    }

    fn here(&self) -> String {
        self.state.node.to_string()
    }

    fn thread(&self, id: &str) -> Result<ThreadInfo, String> {
        let known = self.info(id);
        known.ok_or_else(|| ThreadError::Unknown(id.to_owned()).to_string())
    }

    fn new_thread(
        &self,
        caller: &Caller,
        new: NewThread,
    ) -> Result<ukai_protocol::NewThread, String> {
        let NewThread {
            machine,
            project,
            cwd,
            model,
        } = new;
        let machine = machine.unwrap_or_else(|| self.here());
        check(caller, MACHINES, &machine)?;
        check_project(caller, project.as_deref())?;
        Ok(ukai_protocol::NewThread {
            machine: Some(machine),
            project,
            cwd,
            model,
            ..ukai_protocol::NewThread::default()
        })
    }

    fn list_threads(&self, caller: &Caller) -> ThreadList {
        let away = self.mesh.nodes().into_iter().filter(|node| !node.online);
        let seen = |thread: &ThreadInfo| {
            thread.online
                && permits(caller, MACHINES, &thread.machine)
                && permits_project(caller, thread.project.as_deref())
        };
        ThreadList {
            threads: self
                .fleet
                .known()
                .into_iter()
                .filter(seen)
                .map(thread_of)
                .collect(),
            missing: away
                .filter(|node| permits(caller, MACHINES, &node.id))
                .map(|node| Missing {
                    machine: node.id,
                    reason: OFFLINE.to_owned(),
                })
                .collect(),
        }
    }

    fn info(&self, thread: &str) -> Option<ThreadInfo> {
        let mut threads = self.fleet.known().into_iter();
        threads.find(|info| info.id == thread)
    }

    pub(super) fn online(&self) -> BTreeSet<String> {
        let nodes = self.mesh.nodes().into_iter();
        nodes
            .filter(|node| node.online)
            .map(|node| node.id)
            .collect()
    }

    pub(super) fn node(&self, id: &str) -> Option<Node> {
        let mut nodes = self.mesh.nodes().into_iter();
        nodes.find(|node| node.id == id).map(node)
    }
}

impl WorkersHost for Backing {
    fn list(&self, caller: &Caller) -> Result<List<Worker>, String> {
        let workers = self.threads.list().into_iter();
        let workers = workers.filter(|info| permits_project(caller, info.project.as_deref()));
        Ok(workers
            .filter_map(|info| match info.state {
                ThreadState::Running { pid, working, .. } => Some(Worker {
                    thread: info.session_id,
                    pid: pid.into(),
                    working,
                }),
                _ => None,
            })
            .collect())
    }

    async fn stop(&self, caller: Caller, thread: String) -> Result<(), String> {
        check_project(&caller, self.thread(&thread)?.project.as_deref())?;
        let threads = self.threads.clone();
        finished(async move { threads.end_worker(&thread).await }).await
    }
}

impl ThreadsHost for Backing {
    fn list(&self, caller: &Caller) -> Result<ThreadList, String> {
        Ok(self.list_threads(caller))
    }

    async fn start(&self, caller: Caller, thread: NewThread) -> Result<String, String> {
        let new = self.new_thread(&caller, thread)?;
        let fleet = Arc::clone(&self.fleet);
        finished(async move {
            let started = fleet.start(new).await.map_err(|error| error.message);
            started.map(|started| started.thread)
        })
        .await
    }

    async fn prompt(&self, caller: Caller, thread: String, text: String) -> Result<(), String> {
        let ThreadInfo {
            machine, project, ..
        } = self.thread(&thread)?;
        check(&caller, MACHINES, &machine)?;
        check_project(&caller, project.as_deref())?;
        let fleet = Arc::clone(&self.fleet);
        finished(async move {
            let prompted = fleet
                .ask::<()>(&machine, Errand::Prompt { thread, text })
                .await;
            prompted.map_err(|error| error.message)
        })
        .await
    }
}

impl DirectoryHost for Backing {
    fn nodes(&self, _: &Caller) -> Result<List<Node>, String> {
        Ok(self.mesh.nodes().into_iter().map(node).collect())
    }

    fn projects(&self, caller: &Caller) -> Result<List<Project>, String> {
        let known = projects::list(&self.state).into_iter();
        let known = known.filter(|project| permits(caller, PROJECTS, &project.id));
        Ok(known.map(project).collect())
    }
}

impl NodesHost for Backing {
    fn list(&self, caller: &Caller) -> Result<List<Node>, String> {
        let nodes = self.mesh.nodes().into_iter();
        let online = nodes
            .filter(|node| node.online && !node.client_only && permits(caller, MACHINES, &node.id));
        Ok(online.map(node).collect())
    }
}

impl TransferHost for Backing {
    async fn start(&self, caller: Caller, copy: NewCopy) -> Result<String, String> {
        let NewCopy { project, to, from } = copy;
        check(&caller, PROJECTS, &project)?;
        let copies = Arc::clone(&self.copies);
        finished(smol::unblock(move || copies.copy(&project, &to, from))).await
    }
}

impl CommandsHost for Backing {}

impl NotifyHost for Backing {
    fn push(&self, _: &Caller, push: Push) -> Result<(), String> {
        let Push {
            title,
            body,
            thread,
        } = push;
        let known = thread.and_then(|thread| self.info(&thread));
        self.clients.push(ukai_protocol::Push {
            title,
            body,
            thread: known.map(|thread| StartedThread {
                machine: thread.machine,
                thread: thread.id,
            }),
        });
        Ok(())
    }
}

impl StateHost for Backing {
    async fn get(&self, caller: Caller, key: String) -> Result<Json, String> {
        let state = Arc::clone(&self.state);
        finished(smol::unblock(move || {
            state.plugin_state(&caller.entry, &key)
        }))
        .await
    }

    async fn set(&self, caller: Caller, key: String, value: Json) -> Result<(), String> {
        let bytes = key.len() + value.to_string().len();
        if bytes > MAX_KEPT_BYTES {
            return Err(format!("'{key}' is too big to keep: {bytes} bytes"));
        }
        let state = Arc::clone(&self.state);
        finished(smol::unblock(move || {
            state.set_plugin_state(&caller.entry, &key, &value)
        }))
        .await
    }
}

impl ModelsHost for Backing {
    async fn list(&self, caller: Caller, query: ModelsQuery) -> Result<List<Model>, String> {
        let machine = query.machine.unwrap_or_else(|| self.here());
        check(&caller, MACHINES, &machine)?;
        let fleet = Arc::clone(&self.fleet);
        let refresh = query.refresh.unwrap_or_default();
        finished(async move {
            let models = fleet.ask(&machine, Errand::Models { refresh }).await;
            let models: Vec<ModelInfo> = models.map_err(|error| error.message)?;
            let models = models.into_iter().map(|model| Model {
                id: model.id,
                name: model.provider,
            });
            Ok::<_, String>(models.collect())
        })
        .await
    }
}

/// Carries something out to its end, also when the plugin that asked for it is stopped halfway.
async fn finished<T, E>(
    work: impl Future<Output = Result<T, E>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
    E: ToString + Send + 'static,
{
    let (done, result) = flume::bounded(1);
    smol::spawn(async move {
        let _ = done.send(work.await);
    })
    .detach();
    match result.recv_async().await {
        Ok(result) => result.map_err(|error| error.to_string()),
        Err(_) => Err("it ended without a result".to_owned()),
    }
}

fn permits(caller: &Caller, dimension: &str, value: &str) -> bool {
    caller
        .narrowing
        .permits(dimension, |allowed| allowed == value)
}

/// Refuses what the composition narrowed away.
fn check(caller: &Caller, dimension: &str, value: &str) -> Result<(), String> {
    if permits(caller, dimension, value) {
        return Ok(());
    }
    let entry = &caller.entry;
    Err(format!(
        "'{entry}' is narrowed, and '{value}' is not in its {dimension}"
    ))
}

/// A scratch thread has no project, which no narrowing names.
fn permits_project(caller: &Caller, project: Option<&str>) -> bool {
    permits(caller, PROJECTS, project.unwrap_or_default())
}

fn check_project(caller: &Caller, project: Option<&str>) -> Result<(), String> {
    check(caller, PROJECTS, project.unwrap_or_default())
}

/// A thread as plugins see it.
pub(crate) fn thread_of(info: ThreadInfo) -> Thread {
    use ukai_protocol::ThreadState as State;
    let (state, reason) = match info.state {
        State::Copying { .. } => (Shown::Copying, None),
        State::Resting => (Shown::Resting, None),
        State::Idle => (Shown::Idle, None),
        State::Working | State::Waiting { .. } => (Shown::Working, None),
        State::Failed { reason } => (Shown::Failed, Some(reason)),
    };
    Thread {
        id: info.id,
        machine: info.machine,
        project: info.project,
        cwd: info.cwd,
        state,
        reason,
        attached: info.attached,
    }
}

fn node(info: NodeInfo) -> Node {
    let NodeInfo {
        id,
        name,
        online,
        this,
        client_only: _,
        problem: _,
    } = info;
    Node {
        id,
        name,
        online,
        this,
    }
}

fn project(info: ProjectInfo) -> Project {
    let place = |place: ukai_protocol::Place| Place {
        machine: place.machine,
        path: place.path,
    };
    Project {
        id: info.id,
        name: info.name,
        primary: place(info.primary),
        copies: info
            .copies
            .into_iter()
            .map(|copy| Copy {
                place: place(copy.place),
                copied_at_ms: copy.copied_at_ms,
                from: copy.from,
            })
            .collect(),
    }
}
