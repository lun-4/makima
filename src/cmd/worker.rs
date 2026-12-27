//! `makima worker`: runs the sessions of one tab, or one thread of a daemon, for
//! whoever launched it. It ends with that TUI, or with the daemon that it
//! belongs to.

use std::convert::Infallible;
use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use async_signal::{Signal, Signals};
use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};
use futures_lite::StreamExt;
use makima_agent::command::StandardCommands;
use makima_agent::model_tiers;
use makima_agent::permissions::PermissionManager;
use makima_agent::tools::ToolRegistry;
use makima_config::env::ClientEnv;
use makima_config::project::{TrustAnswer, TrustQuestion};
use makima_domain::LockExt;
use makima_lua::session_host::{
    Adoption, Custody, DaemonDoor, DaemonLink, HostParams, NotAdopted, SHUTDOWN_LIMIT, SessionHost,
    Successor, SystemPromptOverride,
};
use makima_lua::{HostEnd, Leaving, ServedWorker, WorkerAddress};
use makima_protocol::launch::Listening;
use makima_providers::ModelId;
use makima_storage::StateDir;
use makima_storage::store::{Store, StoreStatus};
use tracing::{error, info, warn};
use ukai_daemon::{AdoptError, Offer, Offered};

use super::handshake::{FromWorker, Ready, TrustReply};
use super::stack::{Build, Startup, build_startup_stack, initial_workspace};
use crate::cli::Cli;
use crate::storage_setup::{open_owned_store, open_store};

/// Longer than a client tries to get back after it lost the connection.
const ALONE_FOR: Duration = Duration::from_secs(10);
/// A worker that is still there so long after its launcher is stuck.
const EXIT_LIMIT: Duration = SHUTDOWN_LIMIT.saturating_add(Duration::from_secs(3));
const LAUNCHER_THREAD: &str = "launcher-watch";
const SIGNAL_THREAD: &str = "signal-watch";
const STORE_THREAD: &str = "store-watch";
const LAUNCHER_GONE: &str = "whoever launched the worker is gone";
const STORE_GONE: &str = "the daemon's store is gone";
const NOT_LISTENING: &str = "the session worker is still starting";

/// How a worker was launched.
pub(super) struct Launch {
    pub(super) cwd: PathBuf,
    /// What a blank session starts on without a saved model.
    pub(super) beside: Option<ModelId>,
    /// Whoever launched it can answer the trust question.
    pub(super) asks_trust: bool,
    /// By a daemon, whose store it uses.
    pub(super) owned: bool,
}

/// Whoever launched this process, on the other end of stdin and stdout.
struct LauncherEnd {
    lines: flume::Receiver<String>,
    leaving: LeaveNow,
    custody: Arc<Custody>,
}

/// Has the worker save and release its sessions once it serves them. Before
/// that there is nothing to save.
#[derive(Clone)]
struct LeaveNow(Arc<Mutex<Phase>>);

enum Phase {
    Starting,
    Serving {
        _until_left: flume::Sender<Infallible>,
    },
    Leaving,
}

impl LeaveNow {
    fn leave(&self) {
        let mut phase = self.0.lock_unpoisoned();
        if matches!(*phase, Phase::Starting) {
            process::exit(1);
        }
        *phase = Phase::Leaving;
    }

    /// The same for a caller that the end waits for.
    fn leave_off_thread(&self, why: &'static str) {
        let leaving = self.clone();
        let started = thread::Builder::new()
            .name(STORE_THREAD.into())
            .spawn(move || leaving.leave_in_time(why));
        if let Err(error) = started {
            error!(%error, why, "cannot leave in order");
            process::exit(1);
        }
    }

    /// Leaves, or ends the process if that takes too long. {why} is logged.
    fn leave_in_time(&self, why: &str) {
        info!("{why}, leaving");
        self.leave();
        thread::sleep(EXIT_LIMIT);
        error!("the worker is stuck, giving up its sessions");
        process::exit(1);
    }

    /// The receiver closes when the worker is to leave.
    fn serving(&self) -> flume::Receiver<Infallible> {
        let (leaving, left) = flume::bounded(0);
        *self.0.lock_unpoisoned() = Phase::Serving {
            _until_left: leaving,
        };
        left
    }
}

impl LauncherEnd {
    fn watch() -> io::Result<Self> {
        let leaving = LeaveNow(Arc::new(Mutex::new(Phase::Starting)));
        let (told, lines) = flume::unbounded();
        let leave = leaving.clone();
        let custody = Arc::<Custody>::default();
        let kept = Arc::clone(&custody);
        thread::Builder::new()
            .name(LAUNCHER_THREAD.into())
            .spawn(move || {
                // The end of stdin is the end of the launcher, however it went.
                for line in io::stdin().lines().map_while(Result::ok) {
                    let _ = told.send(line);
                }
                drop(told);
                // Also waits for a daemon that is about to take the worker.
                if smol::block_on(kept.stays()) {
                    return info!("{LAUNCHER_GONE}, staying with the daemon");
                }
                leave.leave_in_time(LAUNCHER_GONE);
            })?;
        Ok(Self {
            lines,
            leaving,
            custody,
        })
    }

    fn tell(&self, message: &FromWorker) -> Result<()> {
        let mut line = serde_json::to_string(message)?;
        line.push('\n');
        let mut out = io::stdout().lock();
        out.write_all(line.as_bytes())?;
        out.flush()?;
        Ok(())
    }

    fn ask_trust(&self, question: &TrustQuestion) -> Result<TrustAnswer> {
        self.tell(&FromWorker::AskTrust {
            question: question.clone(),
        })?;
        let line = self.lines.recv().map_err(|_| eyre!(LAUNCHER_GONE))?;
        Ok(serde_json::from_str::<TrustReply>(&line)?.answer)
    }
}

/// The way to the daemon, for `/rc`.
struct Door {
    state: StateDir,
    /// Known once the worker listens, which is before any client is there.
    address: OnceLock<WorkerAddress>,
    flags: Vec<String>,
}

struct Taker(Offered);

impl DaemonDoor for Door {
    fn knock(&self, session: &str) -> Result<Box<dyn Successor>, String> {
        let address = self.address.get().ok_or(NOT_LISTENING)?;
        let offer = Offer {
            state: self.state.clone(),
            port: address.port,
            token: address.token.0.clone(),
            flags: self.flags.clone(),
        };
        let offered = offer.make(session).map_err(|error| error.to_string())?;
        Ok(Box::new(Taker(offered)))
    }
}

impl Successor for Taker {
    fn store(&self) -> Arc<dyn Store> {
        Arc::clone(self.0.store()) as Arc<dyn Store>
    }

    fn adopt(&self, adoption: &Adoption) -> Result<(), NotAdopted> {
        let adopted = self.0.adopt(&adoption.lease, &adoption.cwd);
        adopted.map_err(|error| match error {
            AdoptError::Refused(reason) => NotAdopted::Refused(reason),
            AdoptError::Unknown(reason) => NotAdopted::Unknown(reason),
        })
    }
}

pub(super) fn run(cli: &Cli, launch: Launch) -> Result<()> {
    let launcher = LauncherEnd::watch().context("watch the launcher")?;
    if let Err(error) = serve(cli, launch, &launcher) {
        // Said once: the launcher tells the user.
        launcher.tell(&FromWorker::Failed((&error).into()))?;
        process::exit(1);
    }
    Ok(())
}

fn serve(cli: &Cli, launch: Launch, launcher: &LauncherEnd) -> Result<()> {
    let Launch {
        cwd: launch_cwd,
        beside,
        asks_trust,
        owned,
    } = launch;
    let storage = StateDir::resolve().context("resolve data directory")?;
    let selection = cli.storage_selection()?;
    if owned {
        let store = open_owned_store(&selection, &storage)?;
        leave_with_store(store, launcher.leaving.clone()).context("watch the store")?;
    } else {
        // Whoever launched this opened the same store, and told its warnings.
        open_store(&selection, &storage, &mut io::sink())?;
    }
    let (cwd, resumed) = initial_workspace(cli, launch_cwd.clone(), &storage)?;
    if cwd != launch_cwd {
        env::set_current_dir(&cwd)
            .with_context(|| format!("enter saved session directory {}", cwd.display()))?;
    }
    let tiers = model_tiers::load(&storage);
    let mut unasked = None;
    let tools = Arc::new(ToolRegistry::new());
    let build = Build {
        cli,
        cwd: &cwd,
        storage: &storage,
        tiers: &tiers,
        tools: &tools,
        model: cli.model.as_ref(),
        beside: beside.as_ref(),
    };
    let startup = build_startup_stack(build, |question| {
        asks_trust.then(|| {
            launcher.ask_trust(question).unwrap_or_else(|error| {
                unasked = Some(error);
                TrustAnswer::NotNow
            })
        })
    })?;
    if let Some(error) = unasked {
        return Err(error);
    }
    let Startup {
        stack,
        trust,
        mut warnings,
        notice,
    } = startup;
    warnings.extend(super::unmatched_permission_rules(
        &stack.config.permissions,
        &tools,
    ));
    super::check_disallowed_tools(cli, &tools)?;
    super::check_disallowed_servers(&stack.config.agent, &tools, &cwd, &trust.project_config)?;

    let commands = stack.plugin_host.command_registry();
    let _standard_commands = StandardCommands::register(&commands, &stack.commands)
        .context("register standard commands")?;
    let timeouts = stack.timeouts();
    let config = stack.config;
    let sessions = SessionHost::start(HostParams {
        events: stack.plugin_host.event_handle(),
        cwd: cwd.clone(),
        model: stack.model,
        needs_login: stack.needs_login,
        explicit_model: cli.model.is_some(),
        storage: storage.clone(),
        config: config.agent.clone(),
        tool_output_lines: config.ui.tool_output_lines,
        permissions: Arc::new(PermissionManager::new(
            config.permissions,
            cwd.clone(),
            trust.project_config.clone(),
            stack.plugin_host.plugin_rules(),
        )),
        timeouts,
        commands,
        model_policy: Arc::new(config.provider.model_policy),
        providers: stack.providers,
        session_defaults: config.session_defaults,
        project_config: trust.project_config.clone(),
        system_prompt: SystemPromptOverride {
            override_text: cli.system_prompt.clone(),
            append_text: cli.append_system_prompt.clone(),
        },
    });
    let door = Arc::new(Door {
        state: storage,
        address: OnceLock::new(),
        flags: cli.lasting_args(),
    });
    let (leaving, leaving_with) = (launcher.leaving.clone(), launcher.leaving.clone());
    sessions.link_daemon(DaemonLink {
        custody: Arc::clone(&launcher.custody),
        door: Arc::clone(&door) as Arc<dyn DaemonDoor>,
        leave: Box::new(move |why| leaving.leave_off_thread(why)),
        leave_with: Box::new(move |store| {
            if let Err(error) = leave_with_store(store, leaving_with.clone()) {
                error!(%error, "the end of the daemon will not be noticed at once");
            }
        }),
    });
    let end = HostEnd::from(&stack.plugin_host)
        .with_sessions(sessions)
        .for_other_processes();
    let served = ServedWorker::start_until(
        end,
        Leaving {
            alone_for: ALONE_FOR,
            now: launcher.leaving.serving(),
            custody: Arc::clone(&launcher.custody),
        },
    )
    .context("listen for the client")?;
    leave_on_signal(launcher.leaving.clone());
    let address = served.address();
    let _ = door.address.set(address.clone());
    let told = launcher.tell(&FromWorker::Ready(Box::new(Ready {
        listening: Listening {
            port: address.port,
            token: address.token.clone(),
            needs_login: stack.needs_login,
        },
        cwd,
        resumed,
        agent: config.agent,
        ui: config.ui,
        storage: config.storage,
        env: ClientEnv::of_process(),
        allowed_models: config.provider.allowed_models,
        excluded_models: config.provider.excluded_models,
        trust_question: trust.state.question().cloned(),
        notice,
        warnings,
    })));
    if let Err(error) = told {
        // Its end of stdin is closed too, so the worker leaves.
        warn!(%error, "the launcher did not hear where the worker listens");
    }
    forget_launcher_output();
    served.wait();
    info!("every session is released, exiting");
    Ok(())
}

/// Nothing is saved any more once {store} is gone, and it never comes back:
/// whoever restarts the daemon continues the sessions in other workers. Notices
/// also when the thread that serves the clients is stuck.
fn leave_with_store(store: Arc<dyn Store>, leaving: LeaveNow) -> io::Result<()> {
    thread::Builder::new()
        .name(STORE_THREAD.into())
        .spawn(move || {
            smol::block_on(async {
                loop {
                    let changed = store.subscribe_status();
                    if matches!(store.status(), StoreStatus::Disconnected { .. }) {
                        return;
                    }
                    changed.await;
                }
            });
            leaving.leave_in_time(STORE_GONE);
        })?;
    Ok(())
}

/// Asked to stop, the worker saves like at the end of its launcher.
fn leave_on_signal(leaving: LeaveNow) {
    let watching = thread::Builder::new()
        .name(SIGNAL_THREAD.into())
        .spawn(move || {
            let mut signals = match Signals::new(STOP_SIGNALS) {
                Ok(signals) => signals,
                Err(error) => return warn!(%error, "signals are not handled"),
            };
            if smol::block_on(signals.next()).is_some() {
                leaving.leave();
            }
        });
    if let Err(error) = watching {
        warn!(%error, "signals are not handled");
    }
}

#[cfg(unix)]
const STOP_SIGNALS: [Signal; 2] = [Signal::Int, Signal::Term];
#[cfg(not(unix))]
const STOP_SIGNALS: [Signal; 1] = [Signal::Int];

/// Nobody reads what is printed from here on, and once the launcher is gone
/// printing would fail, which panics.
#[cfg(unix)]
fn forget_launcher_output() {
    use std::fs::OpenOptions;
    use std::os::fd::AsRawFd;

    let nowhere = OpenOptions::new().write(true).open("/dev/null");
    let forgotten = nowhere.and_then(|nowhere| {
        for output in [libc::STDOUT_FILENO, libc::STDERR_FILENO] {
            // SAFETY: both descriptors are open, and `dup2` keeps {output} open.
            if unsafe { libc::dup2(nowhere.as_raw_fd(), output) } == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    });
    if let Err(error) = forgotten {
        warn!(%error, "output still goes to the launcher");
    }
}

#[cfg(not(unix))]
fn forget_launcher_output() {}
