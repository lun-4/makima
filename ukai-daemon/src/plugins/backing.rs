//! The contracts of ukai, carried out by the daemon.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::PathBuf,
    sync::Arc,
};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value as Json;
use ukai_lua::{Caller, NativeEntry, NativeMethod};
use ukai_plugins::{
    contracts::{
        Copy, MACHINES, Missing, Model, ModelsQuery, NewCopy, NewThread, Node, PROJECTS, Place,
        Project, Push, Request, Spec, Thread, ThreadList, ThreadState as Shown, Worker, named,
    },
    outline,
};
use ukai_protocol::{NodeInfo, ProjectInfo};

use super::{json, parsed};
use crate::{
    copies::Copies,
    launch::{LaunchRequest, Spawner},
    mesh::Mesh,
    projects,
    server::Clients,
    state::State,
    threads::{self, ThreadInfo, ThreadState, Threads},
};

pub(super) const THREADS: &str = "threads";
pub(super) const DIRECTORY: &str = "directory";
pub(super) const NODES: &str = "nodes";
pub(super) const WARNINGS: &str = "warnings";
pub(super) const POLICIES: &str = "policies";
pub(super) const COMMANDS: &str = "commands";

pub const NOT_REMOTE: &str = "ukai cannot use the threads and models of other machines yet";
pub const NO_PUSH: &str = "ukai cannot push notifications to clients yet";

/// What the contracts reach.
#[derive(Clone)]
pub(crate) struct Backing {
    pub(crate) state: Arc<State>,
    pub(crate) mesh: Arc<Mesh>,
    pub(crate) copies: Arc<Copies>,
    pub(crate) clients: Arc<Clients>,
    pub(crate) threads: Threads,
    /// What the entry `spawner` does unless the user replaced it.
    pub(crate) spawner: Arc<dyn Spawner>,
}

type Methods = Vec<(&'static str, NativeMethod)>;

impl Backing {
    /// The daemon's entries by name.
    pub(super) fn natives(&self) -> BTreeMap<String, NativeEntry> {
        let mut natives = outline();
        for (name, native) in &mut natives {
            let methods = self.methods(name).into_iter();
            native.methods = methods
                .map(|(name, method)| (name.to_owned(), method))
                .collect();
            debug_assert_eq!(
                Some(
                    native
                        .methods
                        .keys()
                        .map(String::as_str)
                        .collect::<BTreeSet<_>>()
                ),
                named(name).map(|contract| {
                    contract.methods.iter().map(|method| method.name).collect()
                }),
                "{name} is not what its contract declares"
            );
        }
        natives
    }

    fn methods(&self, contract: &str) -> Methods {
        match contract {
            "spawner" => self.spawner(),
            "workers" => self.workers(),
            "threads" => self.threads(),
            "directory" => self.directory(),
            "nodes" => self.nodes(),
            "transfer" => self.transfer(),
            "commands" => vec![(
                "register",
                NativeMethod::Register {
                    registry: COMMANDS,
                    fields: &["name", "description"],
                },
            )],
            "notify" => vec![
                (
                    "push",
                    NativeMethod::sync(|_, arguments| {
                        argument::<Push>(arguments, 0)?;
                        Err(NO_PUSH.to_owned())
                    }),
                ),
                ("subscribe", listen(WARNINGS)),
            ],
            "models" => self.models(),
            _ => Vec::new(),
        }
    }

    fn spawner(&self) -> Methods {
        let spawner = Arc::clone(&self.spawner);
        let spec = NativeMethod::sync(move |_, arguments| {
            let request = LaunchRequest::from(argument::<Request>(arguments, 0)?);
            json(&Spec::from(spawner.spec(&request)?))
        });
        vec![("spec", spec)]
    }

    fn workers(&self) -> Methods {
        let (listed, stopped) = (self.clone(), self.clone());
        let list = NativeMethod::sync(move |caller, _| {
            let threads = listed.threads.list().into_iter();
            let workers = threads.filter_map(|info| match info.state {
                ThreadState::Running { pid, working } if may_see(caller, &info) => Some(Worker {
                    thread: info.session_id,
                    pid: pid.into(),
                    working,
                }),
                _ => None,
            });
            json(&workers.collect::<Vec<_>>())
        });
        let stop = asynchronous(move |caller, arguments| {
            let backing = stopped.clone();
            async move {
                let thread: String = argument(arguments, 0)?;
                backing.check_thread(&caller, &thread)?;
                let threads = backing.threads.clone();
                finished(async move { threads.end_worker(&thread).await }).await
            }
        });
        vec![("list", list), ("stop", stop)]
    }

    fn threads(&self) -> Methods {
        let (listed, started, prompted) = (self.clone(), self.clone(), self.clone());
        let list = NativeMethod::sync(move |caller, _| json(&listed.list_threads(caller)));
        let start = asynchronous(move |caller, arguments| {
            let backing = started.clone();
            async move {
                let new = backing.new_thread(&caller, argument(arguments, 0)?)?;
                let threads = backing.threads.clone();
                finished(async move { threads.start(new).await }).await
            }
        });
        let prompt = asynchronous(move |caller, arguments| {
            let backing = prompted.clone();
            async move {
                let thread: String = argument(arguments.clone(), 0)?;
                let text: String = argument(arguments, 1)?;
                backing.check_thread(&caller, &thread)?;
                let threads = backing.threads.clone();
                finished(async move { threads.prompt(&thread, text).await }).await
            }
        });
        vec![
            ("list", list),
            ("start", start),
            ("prompt", prompt),
            ("subscribe", listen(THREADS)),
        ]
    }

    fn directory(&self) -> Methods {
        let (nodes, projects) = (self.clone(), self.clone());
        vec![
            (
                "nodes",
                NativeMethod::sync(move |_, _| {
                    let nodes = nodes.mesh.nodes().into_iter();
                    json(&nodes.map(node).collect::<Vec<_>>())
                }),
            ),
            (
                "projects",
                NativeMethod::sync(move |caller, _| {
                    let known = projects::list(&projects.state).into_iter();
                    let known = known.filter(|project| permits(caller, PROJECTS, &project.id));
                    json(&known.map(project).collect::<Vec<_>>())
                }),
            ),
            ("subscribe", listen(DIRECTORY)),
        ]
    }

    fn nodes(&self) -> Methods {
        let listed = self.clone();
        let list = NativeMethod::sync(move |caller, _| {
            let nodes = listed.mesh.nodes().into_iter();
            let online = nodes.filter(|node| node.online && permits(caller, MACHINES, &node.id));
            json(&online.map(node).collect::<Vec<_>>())
        });
        vec![("list", list), ("subscribe", listen(NODES))]
    }

    fn transfer(&self) -> Methods {
        let copies = Arc::clone(&self.copies);
        let start = asynchronous(move |caller, arguments| {
            let copies = Arc::clone(&copies);
            async move {
                let NewCopy { project, to, from } = argument(arguments, 0)?;
                check(&caller, PROJECTS, &project)?;
                finished(smol::unblock(move || copies.copy(&project, &to, from))).await
            }
        });
        let govern = NativeMethod::Register {
            registry: POLICIES,
            fields: &[],
        };
        vec![("start", start), ("govern", govern)]
    }

    fn models(&self) -> Methods {
        let backing = self.clone();
        let list = asynchronous(move |caller, arguments| {
            let backing = backing.clone();
            async move {
                let query: ModelsQuery = argument(arguments, 0)?;
                backing.check_machine(&caller, query.machine.as_deref(), "models")?;
                let threads = backing.threads.clone();
                let refresh = query.refresh.unwrap_or_default();
                let models = finished(async move {
                    let models = threads.models(refresh).await?.into_iter();
                    let models = models.map(|entry| Model {
                        id: entry.model.to_string(),
                        name: entry.provider_name,
                    });
                    Ok::<_, threads::ThreadError>(models.collect::<Vec<_>>())
                });
                models.await
            }
        });
        vec![("list", list)]
    }

    fn here(&self) -> String {
        self.state.node.to_string()
    }

    /// Whether `caller` may use this machine's part of a contract, which is all there is so far.
    fn check_machine(
        &self,
        caller: &Caller,
        machine: Option<&str>,
        contract: &str,
    ) -> Result<(), String> {
        let here = self.here();
        let machine = machine.unwrap_or(&here);
        check(caller, MACHINES, machine)?;
        if machine == here {
            return Ok(());
        }
        let node = self.mesh.node(machine).map_err(|error| error.to_string())?;
        self.mesh
            .check_contract(node, contract)
            .map_err(|error| error.to_string())?;
        Err(NOT_REMOTE.to_owned())
    }

    fn check_thread(&self, caller: &Caller, thread: &str) -> Result<(), String> {
        check(caller, MACHINES, &self.here())?;
        let known = self
            .info(thread)
            .ok_or_else(|| threads::ThreadError::Unknown(thread.to_owned()).to_string())?;
        check(
            caller,
            PROJECTS,
            known.project.as_deref().unwrap_or_default(),
        )
    }

    fn new_thread(&self, caller: &Caller, new: NewThread) -> Result<threads::NewThread, String> {
        let NewThread {
            machine,
            project,
            cwd,
            model,
        } = new;
        self.check_machine(caller, machine.as_deref(), THREADS)?;
        check(caller, PROJECTS, project.as_deref().unwrap_or_default())?;
        let cwd = match (cwd, &project) {
            (Some(cwd), _) => PathBuf::from(cwd),
            (None, Some(project)) => {
                let folder = projects::folder_here(&self.state, project);
                folder.map_err(|error| error.to_string())?.into()
            }
            (None, None) => return Err("a thread needs a `project` or a `cwd`".to_owned()),
        };
        let model = model.map(|model| model.parse()).transpose();
        Ok(threads::NewThread {
            project,
            cwd,
            model: model.map_err(|error| format!("`model`: {error}"))?,
        })
    }

    fn list_threads(&self, caller: &Caller) -> ThreadList {
        let here = self.here();
        let others = self.mesh.nodes().into_iter().filter(|node| !node.this);
        let threads = self.threads.list().into_iter();
        ThreadList {
            threads: threads
                .filter(|info| permits(caller, MACHINES, &here) && may_see(caller, info))
                .map(|info| thread(info, &here))
                .collect(),
            missing: others
                .filter(|node| permits(caller, MACHINES, &node.id))
                .map(|node| Missing {
                    machine: node.id,
                    reason: NOT_REMOTE.to_owned(),
                })
                .collect(),
        }
    }

    fn info(&self, session: &str) -> Option<ThreadInfo> {
        let threads = self.threads.list().into_iter();
        threads.into_iter().find(|info| info.session_id == session)
    }

    pub(super) fn thread(&self, session: &str) -> Option<Thread> {
        self.info(session).map(|info| thread(info, &self.here()))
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

fn listen(registry: &'static str) -> NativeMethod {
    NativeMethod::Register {
        registry,
        fields: &[],
    }
}

fn asynchronous<F>(method: impl Fn(Caller, Vec<Json>) -> F + Send + Sync + 'static) -> NativeMethod
where
    F: Future<Output = Result<Json, String>> + Send + 'static,
{
    NativeMethod::Async(Arc::new(move |caller, arguments| {
        Box::pin(method(caller, arguments))
    }))
}

/// Carries something out to its end, also when the plugin that asked for it is stopped halfway.
async fn finished<T, E>(
    work: impl Future<Output = Result<T, E>> + Send + 'static,
) -> Result<Json, String>
where
    T: Serialize + Send + 'static,
    E: ToString + Send + 'static,
{
    let (done, result) = flume::bounded(1);
    smol::spawn(async move {
        let _ = done.send(work.await);
    })
    .detach();
    match result.recv_async().await {
        Ok(Ok(value)) => json(&value),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err("it ended without a result".to_owned()),
    }
}

fn argument<T: DeserializeOwned>(arguments: Vec<Json>, index: usize) -> Result<T, String> {
    let given = arguments.into_iter().nth(index).unwrap_or_default();
    parsed(given, &format!("argument {}", index + 1))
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

fn may_see(caller: &Caller, info: &ThreadInfo) -> bool {
    permits(
        caller,
        PROJECTS,
        info.project.as_deref().unwrap_or_default(),
    )
}

fn thread(info: ThreadInfo, machine: &str) -> Thread {
    let (state, reason) = match info.state {
        ThreadState::Resting => (Shown::Resting, None),
        ThreadState::Running { working: true, .. } => (Shown::Working, None),
        ThreadState::Running { .. } => (Shown::Idle, None),
        ThreadState::Failed { reason } => (Shown::Failed, Some(reason)),
    };
    Thread {
        id: info.session_id,
        machine: machine.to_owned(),
        project: info.project,
        cwd: info.cwd,
        state,
        reason,
        attached: info.attached as u64,
    }
}

fn node(info: NodeInfo) -> Node {
    let NodeInfo {
        id,
        name,
        online,
        this,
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
