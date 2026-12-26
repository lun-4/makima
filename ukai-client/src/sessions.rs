//! What a makima without ukai's screens asks about the threads of its daemon.

use makima_storage::StateDir;
use ukai_protocol::{ThreadInfo, ThreadState, ask};

use crate::client::{Client, ClientError};

/// What the daemon hears of who only looks.
const ASKER: &str = "makima";

/// The threads that run on this very machine, through its daemon.
pub fn threads_here(dir: &StateDir, client: &str) -> Result<Vec<ThreadInfo>, ClientError> {
    let mut client = Client::connect(dir, client)?;
    let here = client.welcome.node.clone();
    let mut threads = client.request(ask::ListThreads {})?;
    threads.retain(|thread| thread.machine == here);
    Ok(threads)
}

/// Whether a worker of the daemon has the session of the thread.
#[must_use]
pub fn has_worker(thread: &ThreadInfo) -> bool {
    matches!(
        thread.state,
        ThreadState::Working | ThreadState::Waiting { .. } | ThreadState::Idle
    )
}

/// What to do about a session that cannot be opened because the daemon of this machine runs it.
/// `None` when somebody else has it.
#[must_use]
pub fn held_by_daemon(dir: &StateDir, session: &str) -> Option<String> {
    let threads = threads_here(dir, ASKER).ok()?;
    let held = |thread: &ThreadInfo| thread.id == session && has_worker(thread);
    threads.iter().any(held).then(|| {
        format!(
            "the ukai daemon runs session {session}; write to it with `makima ukai thread send {session} <MESSAGE>`"
        )
    })
}
