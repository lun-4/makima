//! ukai's plugins: one Luau VM on a thread of its own, and the handle that the daemon asks it with.
//!
//! Nothing else runs on that thread, and nothing waits for it without a limit. A plugin that hangs
//! holds up new threads and copies, which need its answer, and nothing that runs already.

mod backing;
mod driver;
mod guards;

use std::{
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
    thread,
    time::{Duration, Instant},
};

use cordis_runtime::ContractKey;
use futures_lite::FutureExt;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value as Json;
use smol::Timer;
use ukai_plugins::contracts::{
    self, Decision, Defaults, Happening, Hook, Policy, Question, Receiving, Request, Sending,
    Thread, Where,
};
use ukai_protocol::{CommandInfo, PluginsInfo};

use crate::launch::{LaunchRequest, LaunchSpec};

pub(crate) use self::backing::{Backing, thread_of};

const THREAD_NAME: &str = "ukai-plugins";
pub const PLUGINS_GONE: &str = "the plugin host does not run any more";
pub const PLUGINS_STUCK: &str = "the plugins did not answer in time";

/// Tells the time that deadlines of plugins are measured with.
pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

#[derive(Clone)]
pub struct PluginOptions {
    /// Where `ukai.luau` and the folder `plugins/` are.
    pub config: PathBuf,
    /// How often `ukai.luau` and what it includes are looked at.
    pub poll: Duration,
    pub limits: PluginLimits,
    pub clock: Clock,
}

impl PluginOptions {
    #[must_use]
    pub fn new(config: PathBuf) -> Self {
        Self {
            config,
            poll: Duration::from_secs(1),
            limits: PluginLimits::default(),
            clock: Arc::new(Instant::now),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PluginLimits {
    /// For an entry to publish what it provides.
    pub load: Duration,
    /// For an entry to finish its work before it stops.
    pub drain: Duration,
    /// For Lua to run without a pause.
    pub slice: Duration,
    /// For an answer that a new thread or a copy waits for.
    pub call: Duration,
    /// For a command or the handling of an event, which may wait for a worker to start or for
    /// providers to list their models.
    pub work: Duration,
}

impl Default for PluginLimits {
    fn default() -> Self {
        Self {
            load: Duration::from_secs(10),
            drain: Duration::from_secs(10),
            slice: Duration::from_secs(1),
            call: Duration::from_secs(10),
            work: Duration::from_secs(150),
        }
    }
}

type Reply<T> = flume::Sender<Result<T, String>>;

/// What happened in the daemon that plugins may want to hear of.
#[derive(Clone, Debug)]
pub(crate) enum News {
    Directory,
    Warning(String),
    Thread {
        thread: Box<Thread>,
        kind: Happening,
    },
}

/// An answer, and the entry that gave it.
pub(crate) struct Served<T> {
    pub(crate) entry: String,
    pub(crate) value: T,
}

enum Command {
    /// Of what serves the contract for the project's threads.
    Call {
        contract: ContractKey,
        method: &'static str,
        project: Option<String>,
        argument: Json,
        reply: Reply<Served<Json>>,
    },
    Govern {
        hook: &'static str,
        project: String,
        argument: Json,
        reply: Reply<Vec<Json>>,
    },
    Run {
        name: String,
        arguments: String,
        reply: Reply<Json>,
    },
    Commands(flume::Sender<Vec<CommandInfo>>),
    List(flume::Sender<PluginsInfo>),
    Reload {
        defaults: bool,
        reply: Reply<()>,
    },
    Release {
        entry: String,
        reply: Reply<()>,
    },
    News(News),
    Stop(flume::Sender<()>),
}

/// Clones ask the same VM.
#[derive(Clone)]
pub(crate) struct Plugins {
    commands: flume::Sender<Command>,
    allowed: Arc<Mutex<Vec<String>>>,
    limits: PluginLimits,
}

/// The other end of [`Plugins`], until its thread starts. Questions wait meanwhile.
pub(crate) struct Unstarted {
    commands: flume::Receiver<Command>,
    allowed: Arc<Mutex<Vec<String>>>,
    options: PluginOptions,
}

impl Unstarted {
    pub(crate) fn start(self, backing: Backing) -> std::io::Result<()> {
        thread::Builder::new()
            .name(THREAD_NAME.to_owned())
            .spawn(move || driver::run(self, backing))
            .map(drop)
    }
}

impl Plugins {
    pub(crate) fn new(options: PluginOptions) -> (Self, Unstarted) {
        let (commands, received) = flume::unbounded();
        let allowed = Arc::<Mutex<Vec<String>>>::default();
        let plugins = Self {
            commands,
            allowed: Arc::clone(&allowed),
            limits: options.limits,
        };
        let unstarted = Unstarted {
            commands: received,
            allowed,
            options,
        };
        (plugins, unstarted)
    }

    async fn ask<T>(&self, command: impl FnOnce(flume::Sender<T>) -> Command) -> Result<T, String> {
        self.ask_within(self.limits.call, command).await
    }

    /// `limit` is what the answer itself may take, once it is its turn.
    async fn ask_within<T>(
        &self,
        limit: Duration,
        command: impl FnOnce(flume::Sender<T>) -> Command,
    ) -> Result<T, String> {
        let (reply, answer) = flume::bounded(1);
        self.commands
            .send(command(reply))
            .map_err(|_| PLUGINS_GONE)?;
        let answered = async {
            let answer = answer.recv_async().await;
            answer.map_err(|_| PLUGINS_GONE.to_owned())
        };
        // Everything has a limit on the other side too. This one is for a VM that never gets there.
        let PluginLimits { load, drain, .. } = self.limits;
        let patience = (load + drain + limit) * 2;
        answered
            .or(async {
                Timer::after(patience).await;
                Err(PLUGINS_STUCK.to_owned())
            })
            .await
    }

    /// Asks the spawner that is in charge of the request's project.
    pub(crate) async fn launch_spec(
        &self,
        request: &LaunchRequest,
    ) -> Result<Served<LaunchSpec>, String> {
        let project = request.project.clone();
        let question = contracts::Spawner::spec();
        let Served { entry, value } = self
            .question(&question, project, &Request::from(request))
            .await?;
        let spec = question.read(value, "the spec");
        let spec = spec.map_err(|error| format!("'{entry}': {error}"))?;
        Ok(Served {
            entry,
            value: spec.into(),
        })
    }

    /// Where a client suggests to run a thread of `project`.
    pub(crate) async fn defaults(&self, project: Option<String>) -> Result<Defaults, String> {
        let place = Where {
            project: project.clone(),
        };
        let question = contracts::Routing::defaults();
        let defaults = self.question(&question, project, &place).await?;
        question.read(defaults.value, "the answer of `routing`")
    }

    /// Asks whoever serves the contract for `project`.
    async fn question<A: Serialize, R: DeserializeOwned>(
        &self,
        question: &Question<A, R>,
        project: Option<String>,
        argument: &A,
    ) -> Result<Served<Json>, String> {
        let argument = json(argument)?;
        self.ask(|reply| Command::Call {
            contract: question.key(),
            method: question.method,
            project,
            argument,
            reply,
        })
        .await?
    }

    /// Programs that may start workers, as the composition says now.
    pub(crate) fn allowed_launchers(&self) -> Vec<String> {
        let allowed = self.allowed.lock().unwrap_or_else(PoisonError::into_inner);
        allowed.clone()
    }

    async fn govern<A: Serialize, R: DeserializeOwned>(
        &self,
        hook: Hook<A, R>,
        project: &str,
        argument: &A,
    ) -> Result<Vec<R>, String> {
        let (project, argument) = (project.to_owned(), json(argument)?);
        let answers = self
            .ask(|reply| Command::Govern {
                hook: hook.name,
                project,
                argument,
                reply,
            })
            .await??;
        answers
            .into_iter()
            .map(|answer| parsed(answer, "the answer of a transfer policy"))
            .collect()
    }

    /// Whether a folder of this machine may be sent. The error is the reason why not. Blocks.
    pub(crate) fn may_send(&self, sending: &Sending) -> Result<(), String> {
        let verdicts = self.govern(Policy::SEND, &sending.project, sending);
        let mut verdicts = smol::block_on(verdicts)?.into_iter();
        verdicts
            .find_map(|verdict| verdict.reject)
            .map_or(Ok(()), Err)
    }

    /// What the policies say about a copy for this machine. The error is the reason for a refusal.
    /// Blocks.
    pub(crate) fn may_receive(&self, receiving: &Receiving) -> Result<Decision, String> {
        let decisions = self.govern(Policy::RECEIVE, &receiving.project, receiving);
        let mut all = Decision {
            reject: None,
            folder: None,
            confirm: None,
        };
        for decision in smol::block_on(decisions)? {
            if let Some(reason) = decision.reject {
                return Err(reason);
            }
            all.folder = all.folder.or(decision.folder);
            all.confirm = match (all.confirm, decision.confirm) {
                (Some(first), Some(second)) => Some(format!("{first}; {second}")),
                (first, second) => first.or(second),
            };
        }
        Ok(all)
    }

    pub(crate) async fn list(&self) -> Result<PluginsInfo, String> {
        self.ask(Command::List).await
    }

    pub(crate) async fn commands(&self) -> Result<Vec<CommandInfo>, String> {
        self.ask(Command::Commands).await
    }

    /// Runs a command that a plugin registered, and returns what to show.
    pub(crate) async fn run(
        &self,
        name: String,
        arguments: String,
    ) -> Result<Option<String>, String> {
        let shown = self
            .ask_within(self.limits.work, |reply| Command::Run {
                name,
                arguments,
                reply,
            })
            .await??;
        parsed(shown, "the answer of the command")
    }

    /// Reads every file again. Returns once what changed has started, or with an error when
    /// nothing changed because of it.
    pub(crate) async fn reload(&self) -> Result<(), String> {
        self.ask(|reply| Command::Reload {
            defaults: false,
            reply,
        })
        .await?
    }

    /// Goes on without a `ukai.luau` that is gone, as the user said in so many words.
    pub(crate) async fn use_defaults(&self) -> Result<(), String> {
        self.ask(|reply| Command::Reload {
            defaults: true,
            reply,
        })
        .await?
    }

    pub(crate) async fn force_release(&self, entry: String) -> Result<(), String> {
        self.ask(|reply| Command::Release { entry, reply }).await?
    }

    pub(crate) fn tell(&self, news: News) {
        let _ = self.commands.send(Command::News(news));
    }

    /// Lets every plugin clean up. Waits for that no longer than the plugins may take.
    pub(crate) async fn stop(&self) {
        if let Err(error) = self.ask(Command::Stop).await {
            tracing::warn!(error, "the plugins did not stop in good order");
        }
    }

    /// As [`Self::stop`], without waiting.
    pub(crate) fn stop_soon(&self) {
        let (reply, _) = flume::bounded(1);
        let _ = self.commands.send(Command::Stop(reply));
    }
}

fn json(value: &impl Serialize) -> Result<Json, String> {
    serde_json::to_value(value).map_err(|error| error.to_string())
}

fn parsed<T: DeserializeOwned>(value: Json, what: &str) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("{what} is not as declared: {error}"))
}
