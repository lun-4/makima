//! How a program ends, also when it is told to.

use std::{mem, process, thread};

use async_signal::Signal;
use color_eyre::Result;
use color_eyre::eyre::Context;
use makima_storage::defaults::flush_all;
use makima_ui::{Deferral, StopRequest};

#[cfg(unix)]
pub const SHUTDOWN_SIGNALS: [Signal; 2] = [Signal::Int, Signal::Term];
#[cfg(windows)]
pub const SHUTDOWN_SIGNALS: [Signal; 1] = [Signal::Int];

/// Writes the defaults still pending, and says on stderr, after the terminal
/// is restored, what could not be saved.
pub fn flush_defaults() {
    for unsaved in flush_all() {
        eprintln!("Warning: {unsaved}");
    }
}

/// Runs {ui}, which a signal or a closed terminal ends as the user does. While
/// {ui} leaves a share in the [`Deferral`], it gets the time for that. Without
/// one the process ends at once.
pub fn run_until_stopped(
    ui: impl FnOnce(&StopRequest, &mut Option<Deferral>) -> Result<()>,
) -> Result<()> {
    let stop = StopRequest::watch().context("watch for signals")?;
    let mut deferral = None;
    let result = ui(&stop, &mut deferral);
    // The process ends by itself now, and a signal must not cut that short.
    mem::forget(deferral);
    let Some(code) = stop.exit_code() else {
        return result;
    };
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
