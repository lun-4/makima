//! What a plugin in a worker asks its client about sessions. A client of ukai has threads instead,
//! and the daemon answers.

use makima_protocol::session::SessionRequest;
use serde_json::{Value, json};
use ukai_protocol::{NewThread, Request, StartedThread, ThreadInfo, ThreadState};

use crate::client::{Client, ClientError};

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
            let threads: Vec<ThreadInfo> =
                client.request(&Request::ListThreads {}).map_err(told)?;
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
            let start = Request::StartThread {
                thread: Box::new(new),
            };
            let started: StartedThread = client.request(&start).map_err(told)?;
            json!(started.thread)
        }
        SessionRequest::Delete { id } => {
            let thread = find(client, id)?;
            let delete = Request::DeleteThread {
                machine: thread.machine,
                thread: thread.id,
            };
            client.request::<Value>(&delete).map_err(told)?;
            json!(true)
        }
        SessionRequest::SetTitle { id, title } => {
            let (thread, title) = (find(client, id)?, title.clone());
            let rename = Request::RenameThread {
                machine: thread.machine,
                thread: thread.id,
                title,
            };
            client.request::<Value>(&rename).map_err(told)?;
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
    let threads: Vec<ThreadInfo> = client
        .request(&Request::ListThreads {})
        .map_err(|error| error.to_string())?;
    let mut threads = threads.into_iter();
    let found = threads.find(|thread| thread.id == id);
    found.ok_or_else(|| format!("{NO_THREAD} {id}"))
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
