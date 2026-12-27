//! What a makima without ukai's screens asks about the threads of its daemon.

use std::time::Duration;

use makima_storage::StateDir;
use ukai_protocol::{GivenThread, ThreadInfo, ThreadState, ask};

use crate::{
    client::{Client, ClientError},
    failure::Failure,
};

/// What the daemon hears of who only looks.
const ASKER: &str = "makima";
/// The daemon starts a worker meanwhile, whose plugins may take their time, and the worker reads
/// the whole session. Each of those has a limit there.
const TAKING_LIMIT: Duration = Duration::from_secs(5 * 60);

/// What became of a session that the daemon was to have.
#[derive(Debug)]
pub enum Given {
    Taken,
    /// The daemon does not have it, for sure.
    Refused(String),
    /// It may have it.
    Unknown(String),
}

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

/// Whether the daemon of this machine would take a session. Nothing closes before it said so.
pub fn may_give(dir: &StateDir, client: &str, session: &str) -> Result<(), ClientError> {
    Client::connect(dir, client)?.request(ask::MayTakeThread {
        session: session.to_owned(),
    })
}

/// Has the daemon open a session that nobody has open any more. Blocks until it did.
#[must_use]
pub fn give(dir: &StateDir, client: &str, thread: GivenThread) -> Given {
    let connected = Client::connect(dir, client).and_then(|client| {
        client.wait_at_most(TAKING_LIMIT)?;
        Ok(client)
    });
    match connected {
        Ok(mut client) => outcome(client.request(ask::TakeThread {
            thread: Box::new(thread),
        })),
        Err(error) => Given::Refused(error.to_string()),
    }
}

/// Only one answer says for sure that the daemon does not have the session.
fn outcome(answer: Result<(), ClientError>) -> Given {
    match answer {
        Ok(()) => Given::Taken,
        Err(ClientError::Daemon(error)) if Failure::of(&error) == Some(Failure::NotTaken) => {
            Given::Refused(error.message)
        }
        Err(error) => Given::Unknown(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::rpc::RpcError;
    use test_case::test_case;
    use ukai_protocol::{FAILED_CODE, NOT_TAKEN_CODE};

    use super::*;

    #[test_case(ClientError::Daemon(RpcError::new(NOT_TAKEN_CODE, "")), true ; "it_said_no")]
    #[test_case(ClientError::Daemon(RpcError::new(FAILED_CODE, "")), false ; "it_failed")]
    #[test_case(ClientError::Closed, false ; "it_hung_up")]
    fn only_a_refusal_leaves_the_session_to_whoever_gave_it(answer: ClientError, refused: bool) {
        let given = outcome(Err(answer));
        assert_eq!(matches!(given, Given::Refused(_)), refused);
        assert_eq!(matches!(given, Given::Unknown(_)), !refused);
    }
}
