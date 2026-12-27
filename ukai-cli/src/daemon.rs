//! `ukai daemon`: runs the daemon of this machine until it is told to stop.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use async_signal::{Signal, Signals};
use color_eyre::Result;
use color_eyre::eyre::Context;
use futures_lite::StreamExt;
use makima_cli::{SHUTDOWN_SIGNALS, Serving, prepare_serve};
use makima_storage::paths::canonicalize_clean;
use makima_storage::auth::AUTH_DIR;
use makima_storage::paths::canonicalize_clean;
use makima_storage::plans::PLANS_DIR;
use makima_storage::paths::canonicalize_clean;
use makima_storage::{StateDir, now_millis, paths};
use smol::channel;
use tracing::error;
use ukai_client::dirs;
use ukai_daemon::{
    Access, Daemon, Mount, NativeSpawner, Network, Options, PATIENCE, PluginOptions, Relay, Web,
    WorkerOptions,
};

use crate::args::{DaemonArgs, WebAddress};

pub const DAEMON_READY_MSG: &str = "ukai daemon ready, node";
const STOPPING_MSG: &str =
    "stopping, and saving what the threads do; press Ctrl-C again to stop at once";
const EXIT_CUT_SHORT: i32 = 130;
const SIGNAL_THREAD: &str = "signal-watch";
const REPEAT_AFTER: Duration = Duration::from_secs(1);
pub const DAEMON_STOPPED_MSG: &str = "ukai daemon stopped";
pub(crate) const PROJECTS_DIR: &str = "projects";
/// Of the state directory. The notes of `memory` are there, by project.
const PROJECT_STATE_DIR: &str = "projects";
const SCRATCH_DIR: &str = "scratch";
pub(crate) const RELAY_OFF: &str = "off";
const ENROLL_AGAIN_MSG: &str = "\
This makima signs what machines tell each other in another way. Your projects and threads are still
here, but your other machines and phones have to enroll again:
  - a machine: update makima there and start its daemon. Run `makima ukai invite` here, and there the
    command that it prints.
  - a phone: run `makima ukai invite` here, and scan the code.";
const REDIAL: Duration = Duration::from_secs(10);
const MIGRATION_POLL: Duration = Duration::from_secs(30);
const IDLE_POLL: Duration = Duration::from_secs(30);
/// Where a program built by Nix has everything it runs on.
const NIX_STORE: &str = "/nix/store";

/// How others reach the daemon.
pub(crate) struct Reach {
    pub(crate) network: Network,
    pub(crate) web: Web,
}

pub(crate) fn network(
    relay: Option<String>,
    no_discovery: bool,
    no_local_discovery: bool,
) -> Network {
    Network {
        relay: match relay {
            None => Relay::Public,
            Some(relay) if relay == RELAY_OFF => Relay::Off,
            Some(url) => Relay::Custom(url),
        },
        discovery: !no_discovery,
        local_discovery: !no_local_discovery,
        bind: None,
        redial: REDIAL,
    }
}

/// Runs until SIGINT or SIGTERM (Ctrl-C on Windows), serving `makima.db` as `storage serve` does.
pub fn daemon(state: &StateDir, args: DaemonArgs) -> Result<()> {
    let DaemonArgs {
        listen,
        advertise,
        relay,
        no_discovery,
        no_local_discovery,
        web: WebAddress(web),
        phone_page,
        projects_dir,
        // Read before.
        no_plugins: _,
        no_jit: _,
    } = args;
    let reach = Reach {
        network: network(relay, no_discovery, no_local_discovery),
        web: Web {
            listen: web,
            phone_page,
        },
    };
    let projects = match projects_dir {
        Some(dir) => std::path::absolute(dir).context("resolve the projects directory")?,
        None => dirs::data_dir()
            .context("resolve data directory")?
            .join(PROJECTS_DIR),
    };
    let mut signals = Signals::new(shutdown_signals()).context("listen for shutdown signals")?;
    let (stop, stopped) = channel::bounded::<()>(1);
    let watching = async move {
        signals.next().await;
        let asked = Instant::now();
        say(STOPPING_MSG);
        stop.close();
        while let Some(signal) = signals.next().await {
            if signal.is_ok_and(|signal| insists(signal, asked.elapsed())) {
                process::exit(EXIT_CUT_SHORT);
            }
        }
    };
    // Of its own: a folder that does not answer may hold up every other one.
    thread::Builder::new()
        .name(SIGNAL_THREAD.to_owned())
        .spawn(move || smol::block_on(watching))
        .context("watch for shutdown signals")?;
    let config = dirs::config_dir().context("resolve the config directory")?;
    // A sandbox shows it to the worker, which it can only do with one that is there.
    fs::create_dir_all(&config).with_context(|| format!("create {}", config.display()))?;
    let folders = Folders { projects, config };
    run_daemon(state, listen, advertise, reach, folders, async move {
        let _ = stopped.recv().await;
    })?;
    say(DAEMON_STOPPED_MSG);
    Ok(())
}

/// Whether a signal is a second request, `since` the first one. A closing terminal sends SIGHUP
/// from the kernel and from the shell, and some supervisors signal a process and then its group.
fn insists(signal: Signal, since: Duration) -> bool {
    signal != Signal::Hup && since >= REPEAT_AFTER
}

/// The terminal may be gone already.
fn say(text: &str) {
    let _ = writeln!(io::stderr(), "{text}");
}

/// Closing its terminal ends it in order too, unless `nohup` had it ignore that.
#[cfg(unix)]
fn shutdown_signals() -> Vec<Signal> {
    // SAFETY: nothing else in this process has set how SIGHUP is taken
    let before = unsafe { libc::signal(libc::SIGHUP, libc::SIG_IGN) };
    if before == libc::SIG_IGN {
        return SHUTDOWN_SIGNALS.to_vec();
    }
    [&SHUTDOWN_SIGNALS[..], &[Signal::Hup]].concat()
}

#[cfg(not(unix))]
fn shutdown_signals() -> Vec<Signal> {
    SHUTDOWN_SIGNALS.to_vec()
}

pub(crate) struct Folders {
    pub(crate) projects: PathBuf,
    /// Where `ukai.luau` is.
    pub(crate) config: PathBuf,
}

/// Workers run this very program, also after an update replaced its file, and also behind a
/// launcher.
fn worker_options(state: &StateDir, serving: &Serving, config: &Path) -> Result<WorkerOptions> {
    // As `ukai` it may be a link, and a sandbox needs what that leads to.
    let binary = canonicalize_clean(&env::current_exe().context("find the makima program")?);
    let running = PathBuf::from(format!("/proc/{}/exe", std::process::id()));
    let runs_on = match binary.starts_with(NIX_STORE) {
        true => PathBuf::from(NIX_STORE),
        false => binary.clone(),
    };
    let mut mounts = vec![
        Mount::new(runs_on, Access::Read),
        // The tokens of the daemon and the store, and every session.
        Mount::new(state.path(), Access::None),
        Mount::new(dirs::state_dir(state), Access::None),
        // It says which sandbox there is.
        Mount::new(config, Access::Read),
    ];
    let of_the_user = [
        (paths::config_dir(), Access::Read),
        (paths::cache_dir(), Access::Write),
        (paths::logs_dir(), Access::Write),
    ];
    let of_the_user = of_the_user.into_iter();
    mounts.extend(of_the_user.filter_map(|(path, access)| Some(Mount::new(path.ok()?, access))));
    for name in [AUTH_DIR, PLANS_DIR, PROJECT_STATE_DIR] {
        mounts.push(Mount::new(state.ensure_subdir(name)?, Access::Write));
    }
    Ok(WorkerOptions {
        program: match running.exists() {
            true => running,
            false => binary.clone(),
        },
        program_file: binary,
        store: serving.endpoint(),
        state: state.path().to_owned(),
        mounts,
        env: BTreeMap::new(),
        spawner: Arc::new(NativeSpawner),
        idle_poll: IDLE_POLL,
        patience: PATIENCE,
    })
}

pub(crate) fn run_daemon(
    state: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    reach: Reach,
    folders: Folders,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let serving = prepare_serve(state, listen, advertise, &mut io::stderr())?;
    let without_page = reach.web.listen.and_then(|_| ukai_web::check_page().err());
    let daemon = Daemon::start(Options {
        ukai: dirs::state_dir(state),
        scratch: folders.projects.with_file_name(SCRATCH_DIR),
        projects: folders.projects,
        makima_version: env!("CARGO_PKG_VERSION").to_owned(),
        store: serving.store() as Arc<_>,
        migration_poll: MIGRATION_POLL,
        network: reach.network,
        web: reach.web,
        workers: worker_options(state, &serving, &folders.config)?,
        plugins: PluginOptions::new(folders.config),
        now: Arc::new(now_millis),
    })?;
    eprintln!("{DAEMON_READY_MSG} {}", daemon.node());
    if daemon.has_lost_others() {
        eprintln!("{ENROLL_AGAIN_MSG}");
    }
    if let Some(why) = without_page {
        eprintln!("{why}");
    }
    let (stop, stopped) = channel::bounded::<()>(1);
    thread::scope(|scope| {
        let store = scope.spawn(move || {
            serving.run(async move {
                let _ = stopped.recv().await;
            })
        });
        let served = daemon.run(shutdown);
        stop.close();
        match store.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => error!(%error, "store server failed"),
            Err(_) => error!("store server panicked"),
        }
        Ok(served?)
    })
}
