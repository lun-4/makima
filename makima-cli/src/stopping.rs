//! How a program ends, also when it is told to. Every mode of makima runs
//! under [`run_until_stopped`].

use std::{mem, process, thread};

use color_eyre::Result;
use color_eyre::eyre::Context;
use makima_agent::stop::{Deferral, StopRequest, Watching};
use makima_storage::defaults::flush_all;
use makima_ui::terminal::release_on_forced_exit;

/// Who the process is for, which decides what it watches and how it ends.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Front {
    /// A TUI, whose terminal a forced exit gives back.
    Terminal,
    /// A program on stdin and stdout, as in print mode, SDK mode and ACP.
    /// Once it reads no more, that counts as SIGHUP.
    Client,
    /// A server or a worker, for which a request is the normal end: it exits
    /// with 0 after an orderly stop. It saves from the start.
    Server,
}

/// Writes the defaults still pending, and says on stderr, after the terminal
/// is restored, what could not be saved.
pub fn flush_defaults() {
    for unsaved in flush_all() {
        eprintln!("Warning: {unsaved}");
    }
}

/// Runs {run}, which a signal, a closed terminal or a lost client ends as the
/// user does. While {run} leaves a share in the [`Deferral`], it gets the time
/// for that. Without one the process ends at once. After a request the
/// process exits with 128 plus the signal, unless {run} ended well: a
/// [`Front::Server`] that stopped in order, or a run whose client left after
/// it got all it asked for.
pub fn run_until_stopped(
    front: Front,
    run: impl FnOnce(&StopRequest, &mut Option<Deferral>) -> Result<()>,
) -> Result<()> {
    let watching = match front {
        Front::Terminal => Watching {
            terminal: true,
            before_forced_exit: release_on_forced_exit(),
            ..Watching::default()
        },
        Front::Client => Watching {
            client_on_stdout: true,
            ..Watching::default()
        },
        Front::Server => Watching::default(),
    };
    let stop = StopRequest::watch(watching).context("watch for signals")?;
    let mut deferral = (front == Front::Server).then(|| stop.defer());
    let result = run(&stop, &mut deferral);
    // The process ends by itself now, and a signal must not cut that short.
    mem::forget(deferral);
    let Some(code) = stop.exit_code() else {
        return result;
    };
    if result.is_ok() && (front == Front::Server || stop.is_client_gone()) {
        return result;
    }
    // A request is under way, so a failure is no news: the terminal may be gone.
    if let Err(error) = result {
        tracing::warn!(%error, "failed while asked to stop");
    }
    while !stop.is_deferred() {
        // The watching thread is about to end the process.
        thread::park();
    }
    flush_defaults();
    process::exit(code);
}
