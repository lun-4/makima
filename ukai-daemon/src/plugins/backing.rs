//! The contracts of ukai, carried out by the daemon.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
};

use futures_lite::future::or;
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
use ukai_protocol::{ModelInfo, NodeInfo, ProjectInfo, StartedThread, ThreadInfo};

use super::{json, parsed};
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

pub(super) const THREADS: &str = "threads";
const WORKERS: &str = "workers";
pub(super) const DIRECTORY: &str = "directory";
pub(super) const NODES: &str = "nodes";
pub(super) const WARNINGS: &str = "warnings";
pub(super) const POLICIES: &str = "policies";
pub(super) const COMMANDS: &str = "commands";

const OFFLINE: &str = "it is offline";
const STOPPED: &str = "the plugin was stopped meanwhile";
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
                ("push", {
                    let backing = self.clone();
                    NativeMethod::sync(move |_, arguments| backing.push(argument(arguments, 0)?))
                }),
                ("subscribe", listen(WARNINGS)),
            ],
            "state" => self.plugin_state(),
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
            let mine = |project: &Option<String>| {
                permits(caller, PROJECTS, project.as_deref().unwrap_or_default())
            };
            let workers = threads.filter_map(|info| match info.state {
                ThreadState::Running { pid, working, .. } if mine(&info.project) => Some(Worker {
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
                let threads = backing.threads.clone();
                backing.check_thread(&caller, &thread, WORKERS)?;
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
                let fleet = Arc::clone(&backing.fleet);
                finished(async move {
                    let started = fleet.start(new).await.map_err(|error| error.message);
                    started.map(|started| started.thread)
                })
                .await
            }
        });
        let prompt = asynchronous(move |caller, arguments| {
            let backing = prompted.clone();
            async move {
                let thread: String = argument(arguments.clone(), 0)?;
                let text: String = argument(arguments, 1)?;
                let machine = backing.check_thread(&caller, &thread, THREADS)?;
                let fleet = Arc::clone(&backing.fleet);
                finished(async move {
                    let prompted = fleet
                        .ask::<()>(&machine, Errand::Prompt { thread, text })
                        .await;
                    prompted.map_err(|error| error.message)
                })
                .await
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
            let online = nodes.filter(|node| {
                node.online && !node.client_only && permits(caller, MACHINES, &node.id)
            });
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

    fn plugin_state(&self) -> Methods {
        let (read, written) = (Arc::clone(&self.state), Arc::clone(&self.state));
        let get = asynchronous(move |caller, arguments| {
            let state = Arc::clone(&read);
            async move {
                let key: String = argument(arguments, 0)?;
                finished(smol::unblock(move || {
                    let kept = state.plugin_state(&caller.entry, &key);
                    kept.map_err(|error| error.to_string())
                }))
                .await
            }
        });
        let set = asynchronous(move |caller, arguments| {
            let state = Arc::clone(&written);
            async move {
                let key: String = argument(arguments.clone(), 0)?;
                let value: Json = argument(arguments, 1)?;
                let bytes = key.len() + value.to_string().len();
                if bytes > MAX_KEPT_BYTES {
                    return Err(format!("'{key}' is too big to keep: {bytes} bytes"));
                }
                finished(smol::unblock(move || {
                    let kept = state.set_plugin_state(&caller.entry, &key, &value);
                    kept.map_err(|error| error.to_string())
                }))
                .await
            }
        });
        vec![("get", get), ("set", set)]
    }

    fn models(&self) -> Methods {
        let backing = self.clone();
        let list = asynchronous(move |caller, arguments| {
            let backing = backing.clone();
            async move {
                let query: ModelsQuery = argument(arguments, 0)?;
                let machine = query.machine.unwrap_or_else(|| backing.here());
                check(&caller, MACHINES, &machine)?;
                let fleet = Arc::clone(&backing.fleet);
                let refresh = query.refresh.unwrap_or_default();
                finished(async move {
                    let models = fleet.ask(&machine, Errand::Models { refresh }).await;
                    let models: Vec<ModelInfo> = models.map_err(|error| error.message)?;
                    let models = models.into_iter().map(|model| Model {
                        id: model.id,
                        name: model.provider,
                    });
                    Ok::<_, String>(models.collect::<Vec<_>>())
                })
                .await
            }
        });
        vec![("list", list)]
    }

    fn here(&self) -> String {
        self.state.node.to_string()
    }

    /// The machine of a thread, if the composition lets `caller` use it.
    fn check_thread(
        &self,
        caller: &Caller,
        thread: &str,
        contract: &str,
    ) -> Result<String, String> {
        let known = self.info(thread);
        let known = known.ok_or_else(|| ThreadError::Unknown(thread.to_owned()).to_string())?;
        if contract == THREADS {
            check(caller, MACHINES, &known.machine)?;
        }
        check(
            caller,
            PROJECTS,
            known.project.as_deref().unwrap_or_default(),
        )?;
        Ok(known.machine)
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
        check(caller, PROJECTS, project.as_deref().unwrap_or_default())?;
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
            let project = thread.project.as_deref().unwrap_or_default();
            thread.online
                && permits(caller, MACHINES, &thread.machine)
                && permits(caller, PROJECTS, project)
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

    fn push(&self, push: Push) -> Result<Json, String> {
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
        Ok(Json::Null)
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
        let cancellation = caller.cancellation.clone();
        let work = method(caller, arguments);
        Box::pin(or(work, async move {
            cancellation.cancelled().await;
            Err(STOPPED.to_owned())
        }))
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
