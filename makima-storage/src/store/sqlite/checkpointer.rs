//! Moves committed WAL frames into `makima.db` off the commit path. Commits
//! skip the fsync; a checkpoint fsyncs the WAL before it backfills, so a power
//! loss loses at most the commits of the last [`CHECKPOINT_DELAY`].

use std::io;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use makima_domain::LockExt;
use rusqlite::{Connection, ErrorCode};
use tracing::warn;

const CHECKPOINT_DELAY: Duration = Duration::from_millis(200);
const THREAD_NAME: &str = "makima-db-checkpoint";

/// Frames in the WAL and frames backfilled into the database.
pub(super) type WalFrames = (i64, i64);

#[derive(Default)]
struct State {
    dirty: bool,
    paused: bool,
    stopping: bool,
    #[cfg(test)]
    checkpoints: Vec<Option<WalFrames>>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
}

pub(super) struct Checkpointer {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl Checkpointer {
    pub(super) fn spawn(conn: Connection) -> io::Result<Self> {
        let shared = Arc::<Shared>::default();
        let thread = thread::Builder::new().name(THREAD_NAME.to_owned()).spawn({
            let shared = Arc::clone(&shared);
            move || run(&shared, &conn)
        })?;
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    /// Wakes the thread only when the store turns dirty, so a burst of
    /// commits costs one wakeup.
    pub(super) fn committed(&self) {
        let mut state = self.shared.state.lock_unpoisoned();
        if !state.dirty {
            state.dirty = true;
            self.shared.wake.notify_all();
        }
    }

    /// Resuming always checkpoints once: whatever ran while paused (a bulk
    /// import and its final checkpoint) may have left frames behind.
    pub(super) fn set_paused(&self, paused: bool) {
        let mut state = self.shared.state.lock_unpoisoned();
        state.paused = paused;
        if !paused {
            state.dirty = true;
            self.shared.wake.notify_all();
        }
    }

    /// Returns once a checkpoint in progress finishes; the store runs the
    /// last one itself.
    pub(super) fn stop(&mut self) {
        let Some(thread) = self.thread.take() else {
            return;
        };
        self.shared.state.lock_unpoisoned().stopping = true;
        self.shared.wake.notify_all();
        if thread.join().is_err() {
            warn!("makima.db checkpointer panicked");
        }
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run(shared: &Shared, conn: &Connection) {
    let mut state = shared.state.lock_unpoisoned();
    loop {
        state = shared
            .wake
            .wait_while(state, |state| {
                !state.stopping && (state.paused || !state.dirty)
            })
            .unwrap_or_else(PoisonError::into_inner);
        if state.stopping {
            return;
        }
        state = shared
            .wake
            .wait_timeout_while(state, CHECKPOINT_DELAY, |state| !state.stopping)
            .unwrap_or_else(PoisonError::into_inner)
            .0;
        if state.stopping {
            return;
        }
        if state.paused {
            continue;
        }
        state.dirty = false;
        drop(state);
        let frames = checkpoint(conn);
        state = shared.state.lock_unpoisoned();
        if !is_complete(frames) {
            state.dirty = true;
        }
        #[cfg(test)]
        {
            state.checkpoints.push(frames);
            shared.wake.notify_all();
        }
    }
}

/// A checkpoint that could not backfill every frame (a reader in any process
/// still needs older pages, or another checkpoint held the lock) did not sync
/// the newest frames, so the thread tries again after the next delay.
fn is_complete(frames: Option<WalFrames>) -> bool {
    frames.is_some_and(|(log, backfilled)| backfilled >= log)
}

/// Backfills what no reader still needs. Busy is not an error, and like
/// one, a checkpoint that found another running backfilled nothing.
pub(super) fn checkpoint(conn: &Connection) -> Option<WalFrames> {
    match conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
        Ok((row.get::<_, i64>(0)? != 0, row.get(1)?, row.get(2)?))
    }) {
        Ok((false, log, backfilled)) => Some((log, backfilled)),
        Ok((true, ..)) => None,
        Err(error) => {
            if !matches!(
                error.sqlite_error_code(),
                Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
            ) {
                warn!(%error, "makima.db checkpoint failed");
            }
            None
        }
    }
}

#[cfg(test)]
impl Checkpointer {
    /// The checkpoints the thread ran, once there are at least `count`.
    pub(super) fn wait_for(&self, count: usize, timeout: Duration) -> Vec<Option<WalFrames>> {
        self.wait_until(timeout, |checkpoints| checkpoints.len() >= count)
    }

    /// The checkpoints the thread ran, once `done` accepts them.
    pub(super) fn wait_until(
        &self,
        timeout: Duration,
        done: impl Fn(&[Option<WalFrames>]) -> bool,
    ) -> Vec<Option<WalFrames>> {
        let state = self.shared.state.lock_unpoisoned();
        self.shared
            .wake
            .wait_timeout_while(state, timeout, |state| !done(&state.checkpoints))
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .checkpoints
            .clone()
    }

    pub(super) fn ran(&self) -> Vec<Option<WalFrames>> {
        self.shared.state.lock_unpoisoned().checkpoints.clone()
    }

    pub(super) fn is_paused(&self) -> bool {
        self.shared.state.lock_unpoisoned().paused
    }
}
