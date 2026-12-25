//! What the screens need of this machine's daemon and the core does not do: everything about a
//! thread that is on screen, which the makima TUI draws. All of it goes through `ukai-client`.

use std::io::BufReader;
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Instant;

use makima_config::env::ClientEnv;
use makima_config::{AgentConfig, StorageConfig, UiConfig};
use makima_domain::ModelPolicy;
use makima_domain::id::MakimaId;
use makima_lua::session_snapshot::{SessionSnapshot, messages_json, session_usage};
use makima_lua::{Frontend, Handover, Passage, SessionRequest};
use makima_storage::StateDir;
use serde_json::{Value, json};
use ukai_client::{Client, answer_session, find_thread, status_of};
use ukai_core_host::view::Thread;
use ukai_protocol::ThreadInfo;

use crate::event_loop::{Link, OpenedThread};
use crate::workers::{TabWorker, WorkerProcess, WorkerSetup};

use super::transcript::{Said, projection, transcript};

/// What plugins get of a session, from the records of a thread.
fn read_session(
    client: &mut Client,
    thread: &ThreadInfo,
    request: &SessionRequest,
) -> Result<Value, String> {
    let records = client.read_thread(&thread.machine, &thread.id);
    let records = records.map_err(|error| error.to_string())?;
    let said = projection(&records).map_err(|error| error.to_string())?;
    if let SessionRequest::Messages { last, .. } = request {
        let history = said.root_history();
        let messages = history.map_or(&[][..], |history| history.messages.as_slice());
        return Ok(messages_json(messages, *last));
    }
    let usage = said.usage();
    Ok(json!(SessionSnapshot {
        id: thread.id.clone(),
        title: Some(said.title().to_owned()),
        status: status_of(thread),
        updated_at: said.updated_at,
        usage: session_usage(&usage.tokens, usage.cost, &usage.by_model),
    }))
}

/// The way to the daemon for threads.
#[derive(Clone)]
pub(super) struct Daemon {
    pub(super) state: StateDir,
    /// What the others call this client, as in "answered on desk".
    pub(super) client: String,
}

impl Daemon {
    /// Answers what a plugin of {thread} asks about sessions. Blocks.
    pub(super) fn answer(&self, thread: &str, request: SessionRequest) -> Result<Value, String> {
        let connected = Client::connect(&self.state, &self.client);
        let mut client = connected.map_err(|error| error.to_string())?;
        if let SessionRequest::Read { id } | SessionRequest::Messages { id, .. } = &request {
            let thread = find_thread(&mut client, &id.to_string())?;
            return read_session(&mut client, &thread, &request);
        }
        let thread = find_thread(&mut client, thread)?;
        let answer = answer_session(&mut client, &thread, &request.into())?;
        // Whatever the client has to do itself is done before.
        Ok(answer.unwrap_or(Value::Bool(true)))
    }

    /// Gets what was said in a thread without a worker of it. Blocks.
    pub(super) fn read(&self, thread: &Thread) -> Result<Vec<Said>, String> {
        let read =
            || Client::connect(&self.state, &self.client)?.read_thread(&thread.machine, &thread.id);
        let records = read().map_err(|error| error.to_string())?;
        transcript(&records).map_err(|error| error.to_string())
    }

    /// Connects to a thread and gets all that was said in it. Blocks.
    pub(super) fn open(&self, thread: &Thread, link: Arc<Link>) -> Result<OpenedThread, String> {
        let id: MakimaId = thread
            .id
            .parse()
            .map_err(|_| format!("'{}' is no thread", thread.id))?;
        let door = Door {
            daemon: self.clone(),
            machine: thread.machine.clone(),
            thread: thread.id.clone(),
            link,
        };
        let frontend = Frontend::through(Arc::new(door)).map_err(|error| error.to_string())?;
        let worker = TabWorker {
            frontend,
            setup: setup(),
            process: Arc::new(Elsewhere),
        };
        OpenedThread::open(worker, id)
    }
}

/// How a thread is drawn. Its worker has read the configuration of its own
/// machine, and this client none, as that takes a Lua VM.
pub(super) fn setup() -> WorkerSetup {
    WorkerSetup {
        config: AgentConfig::default(),
        ui_config: UiConfig {
            // Every frame of it would cross the network.
            splash_animation: false,
            ..UiConfig::default()
        },
        input_history_size: StorageConfig::default().input_history_size,
        env: ClientEnv::of_global_file(),
        model_policy: ModelPolicy::default(),
        trust_question: None,
        needs_login: false,
        notice: None,
        warnings: Vec::new(),
        handover: Handover::Done,
    }
}

/// The way to a thread through this machine's daemon.
struct Door {
    daemon: Daemon,
    machine: String,
    thread: String,
    link: Arc<Link>,
}

impl Passage for Door {
    fn open(&self) -> Result<(BufReader<TcpStream>, TcpStream), String> {
        Client::connect(&self.daemon.state, &self.daemon.client)
            .and_then(|client| client.open(&self.machine, &self.thread))
            .map_err(|error| error.to_string())
    }

    fn lost(&self, reason: Option<&str>) {
        self.link.lost(reason);
    }
}

/// The daemon's worker, which is not this client's to end.
pub(super) struct Elsewhere;

impl WorkerProcess for Elsewhere {
    fn ended(&self) -> Option<String> {
        None
    }

    fn end(&self, _deadline: Instant) -> bool {
        true
    }

    fn release(&self) {}
}
