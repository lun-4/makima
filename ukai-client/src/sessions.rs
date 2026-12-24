//! What a plugin in a worker asks its client about sessions. A client of ukai has threads instead,
//! and the daemon answers.

use makima_protocol::session::SessionRequest;
use makima_storage::StateDir;
use serde_json::{Value, json};
use ukai_protocol::{NewThread, ThreadInfo, ThreadState, ask};

use crate::client::{Client, ClientError};

/// What the daemon hears of who only looks.
const ASKER: &str = "makima";
const NO_THREAD: &str = "there is no thread";
pub const NOT_FOR_CLIENTS: &str = "a ukai client cannot do that with another session";

/// Answers for the client that shows `thread`. What the client itself has to do, such as showing
/// another thread, is `None`. The error is for the plugin.
pub fn answer_session(
    client: &mut Client,
    thread: &ThreadInfo,
    request: &SessionRequest,
) -> Result<Option<Value>, String> {
    let told = |error: ClientError| error.to_string();
    let answer = match request {
        SessionRequest::List | SessionRequest::ListAll | SessionRequest::Live => {
            let threads = client.request(ask::ListThreads {}).map_err(told)?;
            let near = |other: &&ThreadInfo| {
                let same = other.machine == thread.machine && other.project == thread.project;
                same || !matches!(request, SessionRequest::List)
            };
            json!(threads.iter().filter(near).map(row).collect::<Vec<_>>())
        }
        SessionRequest::New { prompt, .. } => {
            let new = NewThread {
                machine: Some(thread.machine.clone()),
                project: thread.project.clone(),
                cwd: thread.project.is_none().then(|| thread.cwd.clone()),
                prompt: prompt.clone(),
                ..NewThread::default()
            };
            let start = ask::StartThread {
                thread: Box::new(new),
            };
            let started = client.request(start).map_err(told)?;
            json!(started.thread)
        }
        SessionRequest::Delete { id } => {
            let thread = find(client, id)?;
            let delete = ask::DeleteThread {
                machine: thread.machine,
                thread: thread.id,
            };
            client.request(delete).map_err(told)?;
            json!(true)
        }
        SessionRequest::SetTitle { id, title } => {
            let (thread, title) = (find(client, id)?, title.clone());
            let rename = ask::RenameThread {
                machine: thread.machine,
                thread: thread.id,
                title,
            };
            client.request(rename).map_err(told)?;
            json!(true)
        }
        SessionRequest::Focus { .. } => return Ok(None),
        // Whoever draws threads can also read them.
        SessionRequest::Read { .. }
        | SessionRequest::Messages { .. }
        | SessionRequest::Notify(_) => return Err(NOT_FOR_CLIENTS.to_owned()),
    };
    Ok(Some(answer))
}

/// The thread that a plugin means, on whichever machine it is.
pub fn find(client: &mut Client, id: &str) -> Result<ThreadInfo, String> {
    let threads = client
        .request(ask::ListThreads {})
        .map_err(|error| error.to_string())?;
    let mut threads = threads.into_iter();
    let found = threads.find(|thread| thread.id == id);
    found.ok_or_else(|| format!("{NO_THREAD} {id}"))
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

/// What plugins call the state of a session.
#[must_use]
pub fn status_of(thread: &ThreadInfo) -> &'static str {
    match thread.state {
        ThreadState::Working | ThreadState::Copying { .. } => "working",
        ThreadState::Waiting { .. } => "needs_input",
        ThreadState::Resting | ThreadState::Idle | ThreadState::Failed { .. } => "idle",
    }
}

fn row(thread: &ThreadInfo) -> Value {
    json!({
        "id": thread.id,
        "title": thread.title,
        "status": status_of(thread),
        "updated_at": thread.updated_at,
        "cwd": thread.cwd,
        "machine": thread.machine,
    })
}
