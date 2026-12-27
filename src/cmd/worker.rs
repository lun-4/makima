//! `makima worker`: runs one thread for the daemon that launched it, on the
//! daemon's store, and ends with the daemon.

use std::convert::Infallible;
use std::io::{self, Write};
use std::path::Path;
use std::process;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use async_signal::{Signal, Signals};
use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use futures_lite::StreamExt;
use makima_domain::LockExt;
use makima_lua::Leaving;
use makima_lua::session_host::SHUTDOWN_LIMIT;
use makima_protocol::launch::{Launched, Listening, Started, program_version};
use makima_storage::StateDir;
use makima_storage::store::{Store, StoreStatus};
use tracing::{error, info, warn};

use super::host::{self, HostSpec};
use crate::cli::Cli;
use crate::storage_setup::open_owned_store;

/// Longer than the daemon takes to connect to what it launched.
const ALONE_FOR: Duration = Duration::from_secs(10);
/// A worker that is still there so long after it was to leave is stuck.
const EXIT_LIMIT: Duration = SHUTDOWN_LIMIT.saturating_add(Duration::from_secs(3));
const OTHER_VERSION: &str = "makima was updated since the daemon started";
const UNKNOWN_VERSION: &str = "of an older version";
const LAUNCHER_THREAD: &str = "launcher-watch";
const SIGNAL_THREAD: &str = "signal-watch";
const STORE_THREAD: &str = "store-watch";
const LAUNCHER_GONE: &str = "the daemon is gone";
const STORE_GONE: &str = "the daemon's store is gone";
const SIGNALLED: &str = "asked to stop";

/// Has the worker save and release its session once it serves it. Before that
/// there is nothing to save.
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
    /// Leaves, or ends the process if that takes too long. {why} is logged.
    fn leave_in_time(&self, why: &str) {
        info!("{why}, leaving");
        {
            let mut phase = self.0.lock_unpoisoned();
            if matches!(*phase, Phase::Starting) {
                process::exit(1);
            }
            *phase = Phase::Leaving;
        }
        thread::sleep(EXIT_LIMIT);
        error!("the worker is stuck, giving up its session");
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

/// The end of stdin is the end of the daemon, however it went.
fn leave_with_launcher(leaving: LeaveNow) -> io::Result<()> {
    thread::Builder::new()
        .name(LAUNCHER_THREAD.into())
        .spawn(move || {
            let _ = io::copy(&mut io::stdin(), &mut io::sink());
            leaving.leave_in_time(LAUNCHER_GONE);
        })?;
    Ok(())
}

fn tell(message: &Launched) -> Result<()> {
    let mut line = serde_json::to_string(message)?;
    line.push('\n');
    let mut out = io::stdout().lock();
    out.write_all(line.as_bytes())?;
    out.flush()?;
    Ok(())
}

pub(super) fn run(cli: &Cli, started_by: Option<&str>, cwd: &Path) -> Result<()> {
    let leaving = LeaveNow(Arc::new(Mutex::new(Phase::Starting)));
    leave_with_launcher(leaving.clone()).context("watch the daemon")?;
    let served = check_version(started_by).and_then(|()| serve(cli, cwd, &leaving));
    if let Err(error) = served {
        // Said once: the daemon tells the user.
        let chain = error.chain().map(ToString::to_string).collect();
        tell(&Launched::Failed { chain })?;
        process::exit(1);
    }
    Ok(())
}

/// Before a store is opened, which a newer one would change.
fn check_version(started_by: Option<&str>) -> Result<()> {
    let own = program_version();
    if started_by != Some(&own) {
        let theirs = started_by.unwrap_or(UNKNOWN_VERSION);
        bail!("{OTHER_VERSION} (it is {theirs}, and the program is {own} now). Restart the daemon");
    }
    Ok(())
}

fn serve(cli: &Cli, cwd: &Path, leaving: &LeaveNow) -> Result<()> {
    let storage = StateDir::resolve().context("resolve data directory")?;
    let store = open_owned_store(&cli.storage_selection()?, &storage)?;
    leave_with_store(store, leaving.clone()).context("watch the store")?;
    let spec = HostSpec {
        cli,
        cwd,
        storage: &storage,
        model: cli.model.as_ref(),
        beside: None,
        is_daemons: true,
    };
    let hosted = host::start(spec, |_| None)?;
    let (needs_login, warnings) = (hosted.setup.needs_login, hosted.setup.warnings.clone());
    let (served, _alive) = hosted
        .serve(Leaving {
            alone_for: ALONE_FOR,
            now: leaving.serving(),
        })
        .context("listen for the daemon")?;
    leave_on_signal(leaving.clone());
    let address = served.address();
    let told = tell(&Launched::Ready(Started {
        listening: Listening {
            port: address.port,
            token: address.token.clone(),
            needs_login,
        },
        warnings,
    }));
    if let Err(error) = told {
        // Its end of stdin is closed too, so the worker leaves.
        warn!(%error, "the daemon did not hear where the worker listens");
    }
    forget_launcher_output();
    served.wait();
    info!("every session is released, exiting");
    Ok(())
}

/// Nothing is saved any more once {store} is gone, and it never comes back:
/// whoever restarts the daemon continues the session in another worker. Notices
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

/// Asked to stop, the worker saves like at the end of the daemon.
fn leave_on_signal(leaving: LeaveNow) {
    let watching = thread::Builder::new()
        .name(SIGNAL_THREAD.into())
        .spawn(move || {
            let mut signals = match Signals::new(stop_signals()) {
                Ok(signals) => signals,
                Err(error) => return warn!(%error, "signals are not handled"),
            };
            if smol::block_on(signals.next()).is_some() {
                leaving.leave_in_time(SIGNALLED);
            }
        });
    if let Err(error) = watching {
        warn!(%error, "signals are not handled");
    }
}

/// A hangup that `nohup` had ignored stays so, for what the agents start too.
#[cfg(unix)]
fn stop_signals() -> Vec<Signal> {
    let mut signals = vec![Signal::Int, Signal::Term];
    if !makima_ui::is_ignored(libc::SIGHUP) {
        signals.push(Signal::Hup);
    }
    signals
}
#[cfg(not(unix))]
fn stop_signals() -> Vec<Signal> {
    vec![Signal::Int]
}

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
