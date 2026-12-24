//! This machine's daemon as the screens see it: what it knows now, and errands
//! that never keep the screen waiting. Everything goes through `ukai-client`.

use std::collections::BTreeMap;
use std::io::{self, BufReader};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use makima_config::env::ClientEnv;
use makima_config::{AgentConfig, StorageConfig, UiConfig};
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelPolicy};
use makima_lua::session_snapshot::{SessionSnapshot, messages_json, session_usage};
use makima_lua::{Frontend, Handover, Passage, SessionRequest};
use makima_storage::StateDir;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use ukai_client::{Client, ClientError, answer_session, find_thread, status_of};
use ukai_protocol::{
    Asks, Event, NodeInfo, PluginsInfo, ProjectInfo, Push, ThreadInfo, TransferState, ask,
};

use crate::event_loop::{Link, OpenedThread};
use crate::workers::{TabWorker, WorkerProcess, WorkerSetup};

use super::transcript::{Said, projection, transcript};

/// Until the daemon told what this machine is called.
const NAMELESS: &str = "ukai";
const RETRY: Duration = Duration::from_millis(500);
const WATCHER: &str = "ukai-watch";
const ERRAND: &str = "ukai-errand";
const NOT_IN_LIST: &str = "the daemon does not know this thread any more";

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

#[derive(Clone, Debug, Default)]
pub(super) enum Contact {
    #[default]
    Looking,
    Up,
    /// There is none, or it speaks another protocol. The text says what to do.
    None(String),
    Lost {
        since: Instant,
        reason: String,
    },
}

/// What the daemon told last.
#[derive(Clone, Debug, Default)]
pub(super) struct World {
    pub(super) contact: Contact,
    pub(super) threads: Vec<ThreadInfo>,
    pub(super) nodes: Vec<NodeInfo>,
    pub(super) projects: Vec<ProjectInfo>,
    pub(super) plugins: PluginsInfo,
    /// The last news of each copy, by project and machine.
    pub(super) copies: BTreeMap<(String, String), TransferState>,
    /// Something the user has to do to the daemon.
    pub(super) warning: Option<String>,
}

impl World {
    pub(super) fn this(&self) -> Option<&NodeInfo> {
        self.nodes.iter().find(|node| node.this)
    }

    pub(super) fn machine<'a>(&'a self, id: &'a str) -> &'a str {
        let known = self.nodes.iter().find(|node| node.id == id);
        // Whoever has never seen its name sees the start of its id.
        known.map_or_else(|| id.get(..8).unwrap_or(id), |node| &node.name)
    }

    pub(super) fn is_online(&self, id: &str) -> bool {
        self.nodes.iter().any(|node| node.id == id && node.online)
    }

    pub(super) fn project(&self, id: &str) -> Option<&ProjectInfo> {
        self.projects.iter().find(|project| project.id == id)
    }

    pub(super) fn thread(&self, id: &str) -> Option<&ThreadInfo> {
        self.threads.iter().find(|thread| thread.id == id)
    }

    /// Where a thread runs, in words.
    pub(super) fn place_of(&self, thread: &ThreadInfo) -> String {
        let machine = self.machine(&thread.machine);
        let project = thread.project.as_deref();
        match project.and_then(|project| self.project(project)) {
            Some(project) => format!("{} on {machine}", project.name),
            None => machine.to_owned(),
        }
    }
}

/// Takes the news while a thread is on screen, except that thread's own.
struct Guest {
    thread: String,
    news: flume::Sender<String>,
}

struct Shared {
    world: Mutex<Arc<World>>,
    bell: flume::Sender<()>,
    pushes: flume::Sender<Push>,
    guest: Mutex<Option<Guest>>,
}

#[derive(Clone)]
pub(super) struct Daemon {
    state: StateDir,
    shared: Arc<Shared>,
}

pub(super) struct Heard {
    /// Rings when there is something new, wherever it is.
    pub(super) bell: flume::Receiver<()>,
    pub(super) pushes: flume::Receiver<Push>,
}

pub(super) fn text_of(push: &Push) -> String {
    match &push.body {
        Some(body) if !body.is_empty() => format!("{}: {body}", push.title),
        _ => push.title.clone(),
    }
}

impl Shared {
    fn update(&self, change: impl FnOnce(&mut World)) {
        change(Arc::make_mut(&mut self.world.lock_unpoisoned()));
        self.ring();
    }

    fn ring(&self) {
        // One that rings already is enough.
        let _ = self.bell.try_send(());
    }

    fn push(&self, push: Push) {
        if let Some(guest) = &*self.guest.lock_unpoisoned() {
            let is_its_own = push
                .thread
                .as_ref()
                .is_some_and(|thread| thread.thread == guest.thread);
            if !is_its_own {
                let _ = guest.news.send(text_of(&push));
            }
            return;
        }
        let _ = self.pushes.send(push);
        self.ring();
    }

    /// Hears the daemon until it is gone.
    fn hear(&self, client: &mut Client) -> Result<(), ClientError> {
        client.wait_forever()?;
        // The daemon tells both again if they still hold.
        self.update(|world| {
            world.copies.clear();
            world.warning = None;
        });
        self.threads(client)?;
        self.plugins(client)?;
        self.update(|world| world.contact = Contact::Up);
        loop {
            match client.next_event()? {
                Event::DirectoryChanged | Event::ThreadsChanged => self.threads(client)?,
                Event::PluginsChanged => self.plugins(client)?,
                Event::Push(push) => self.push(push),
                Event::RestartNeeded { message } => {
                    self.update(|world| world.warning = Some(message));
                }
                Event::Transfer {
                    project,
                    machine,
                    state,
                    ..
                } => self.update(|world| {
                    world.copies.insert((project, machine), state);
                }),
            }
        }
    }

    /// Threads, and where they are. What is online or gone from the disk
    /// comes with either of the two events.
    fn threads(&self, client: &mut Client) -> Result<(), ClientError> {
        let nodes = client.request(ask::ListNodes {})?;
        let projects = client.request(ask::ListProjects {})?;
        let threads = client.request(ask::ListThreads {})?;
        self.update(|world| {
            world.nodes = nodes;
            world.projects = projects;
            world.threads = threads;
        });
        Ok(())
    }

    fn plugins(&self, client: &mut Client) -> Result<(), ClientError> {
        let plugins = client.request(ask::ListPlugins {})?;
        self.update(|world| world.plugins = plugins);
        Ok(())
    }

    fn lose(&self, error: &ClientError) {
        let is_up = matches!(
            self.world.lock_unpoisoned().contact,
            Contact::Up | Contact::Lost { .. }
        );
        self.update(|world| {
            world.contact = match error {
                ClientError::OtherVersion(other) => Contact::None(other.to_string()),
                error if !is_up => Contact::None(error.to_string()),
                // Later ones only say that there still is none.
                error => match &world.contact {
                    lost @ Contact::Lost { .. } => lost.clone(),
                    _ => Contact::Lost {
                        since: Instant::now(),
                        reason: error.to_string(),
                    },
                },
            };
        });
    }
}

impl Daemon {
    /// Hears the daemon from now on, and looks for it again whenever it is gone.
    pub(super) fn watch(state: StateDir) -> io::Result<(Self, Heard)> {
        let (daemon, heard) = Self::unwatched(state);
        let (state, shared) = (daemon.state.clone(), Arc::downgrade(&daemon.shared));
        thread::Builder::new()
            .name(WATCHER.to_owned())
            .spawn(move || {
                loop {
                    let connected = Client::connect(&state, NAMELESS);
                    let Some(shared) = shared.upgrade() else {
                        return;
                    };
                    let ended = connected.and_then(|mut client| shared.hear(&mut client));
                    if let Err(error) = ended {
                        shared.lose(&error);
                    }
                    drop(shared);
                    thread::sleep(RETRY);
                }
            })?;
        Ok((daemon, heard))
    }

    pub(super) fn unwatched(state: StateDir) -> (Self, Heard) {
        let (bell, rings) = flume::bounded(1);
        let (pushes, pushed) = flume::unbounded();
        let shared = Shared {
            world: Mutex::default(),
            bell,
            pushes,
            guest: Mutex::default(),
        };
        let daemon = Self {
            state,
            shared: Arc::new(shared),
        };
        let heard = Heard {
            bell: rings,
            pushes: pushed,
        };
        (daemon, heard)
    }

    /// Wakes the screen.
    pub(super) fn ring(&self) {
        self.shared.ring();
    }

    pub(super) fn world(&self) -> Arc<World> {
        Arc::clone(&self.shared.world.lock_unpoisoned())
    }

    /// What the others call this client, as in "answered on desk".
    fn name(&self) -> String {
        let world = self.world();
        world
            .this()
            .map_or_else(|| NAMELESS.to_owned(), |node| node.name.clone())
    }

    /// Asks the daemon off the calling thread, on a connection of its own, and
    /// waits as long as it takes.
    pub(super) fn ask<T: DeserializeOwned>(
        &self,
        request: impl Asks<T>,
        then: impl FnOnce(Result<T, ClientError>) + Send + 'static,
    ) {
        let request = request.into_request();
        let (state, name) = (self.state.clone(), self.name());
        let errand = move || {
            let answer = Client::connect(&state, &name).and_then(|mut client| {
                client.wait_forever()?;
                client.request(request)
            });
            then(answer);
        };
        if let Err(error) = thread::Builder::new().name(ERRAND.to_owned()).spawn(errand) {
            tracing::error!(%error, "an errand was not run");
        }
    }

    /// Sends news of other threads to the one on screen from now on, until the
    /// receiver is dropped with [`Self::take_news_back`].
    pub(super) fn give_news_to(&self, thread: &str) -> flume::Receiver<String> {
        let (news, heard) = flume::unbounded();
        *self.shared.guest.lock_unpoisoned() = Some(Guest {
            thread: thread.to_owned(),
            news,
        });
        heard
    }

    pub(super) fn take_news_back(&self) {
        self.shared.guest.lock_unpoisoned().take();
    }

    /// Answers what a plugin of {thread} asks about sessions. Blocks.
    pub(super) fn answer(&self, thread: &str, request: SessionRequest) -> Result<Value, String> {
        let world = self.world();
        let thread = world.thread(thread).ok_or(NOT_IN_LIST)?;
        let mut client =
            Client::connect(&self.state, &self.name()).map_err(|error| error.to_string())?;
        if let SessionRequest::Read { id } | SessionRequest::Messages { id, .. } = &request {
            let thread = find_thread(&mut client, &id.to_string())?;
            return read_session(&mut client, &thread, &request);
        }
        let answer = answer_session(&mut client, thread, &request.into())?;
        // Whatever the client has to do itself is done before.
        Ok(answer.unwrap_or(Value::Bool(true)))
    }

    /// Gets what was said in a thread without a worker of it. Blocks.
    pub(super) fn read(&self, thread: &ThreadInfo) -> Result<Vec<Said>, String> {
        let read =
            || Client::connect(&self.state, &self.name())?.read_thread(&thread.machine, &thread.id);
        let records = read().map_err(|error| error.to_string())?;
        transcript(&records).map_err(|error| error.to_string())
    }

    /// Connects to a thread and gets all that was said in it. Blocks.
    pub(super) fn open(
        &self,
        thread: &ThreadInfo,
        link: Arc<Link>,
    ) -> Result<OpenedThread, String> {
        let id: MakimaId = thread
            .id
            .parse()
            .map_err(|_| format!("'{}' is no thread", thread.id))?;
        let door = Door {
            state: self.state.clone(),
            client: self.name(),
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
    state: StateDir,
    client: String,
    machine: String,
    thread: String,
    link: Arc<Link>,
}

impl Passage for Door {
    fn open(&self) -> Result<(BufReader<TcpStream>, TcpStream), String> {
        Client::connect(&self.state, &self.client)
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

/// Puts {world} in place of what a daemon would tell.
#[cfg(test)]
pub(super) fn telling(world: World) -> (Daemon, Heard) {
    let (daemon, heard) = Daemon::unwatched(StateDir::from_path("/nowhere".into()));
    *daemon.shared.world.lock_unpoisoned() = Arc::new(world);
    (daemon, heard)
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, Write};
    use std::net::{Ipv4Addr, TcpListener};

    use ukai_protocol::{EVENT, Hello, PROTOCOL_VERSION, Welcome};

    use super::*;

    /// A connection to a daemon that knows nothing, tells {events} and is gone.
    fn client_of(events: Vec<Event>) -> Client {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let welcome = Welcome {
                protocol_version: PROTOCOL_VERSION,
                makima_version: String::new(),
                node: String::new(),
                device_token: None,
            };
            let plugins = json!(PluginsInfo::default());
            let answers = [json!(welcome), json!([]), json!([]), json!([]), plugins];
            let (mut stream, _) = listener.accept().unwrap();
            let requests = BufReader::new(stream.try_clone().unwrap()).lines();
            for (answer, request) in answers.into_iter().zip(requests) {
                let request: Value = serde_json::from_str(&request.unwrap()).unwrap();
                let answer = json!({ "jsonrpc": "2.0", "id": request["id"], "result": answer });
                writeln!(stream, "{answer}").unwrap();
            }
            for event in events {
                let event = json!({ "jsonrpc": "2.0", "method": EVENT, "params": event });
                writeln!(stream, "{event}").unwrap();
            }
        });
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token: String::new(),
            client: String::new(),
        };
        Client::connect_with(port, &hello).unwrap()
    }

    /// The copy may have ended meanwhile, and the daemon may be the new one.
    #[test]
    fn a_new_connection_forgets_copies_and_the_warning() {
        let (daemon, _heard) = telling(World::default());
        let hear = |events| {
            let ended = daemon.shared.hear(&mut client_of(events));
            assert!(matches!(ended, Err(ClientError::Closed)), "{ended:?}");
            daemon.world()
        };
        let world = hear(vec![
            Event::Transfer {
                id: String::new(),
                project: "shop".to_owned(),
                machine: "desk".to_owned(),
                state: TransferState::Copying { bytes: 1, total: 2 },
            },
            Event::RestartNeeded {
                message: "restart it".to_owned(),
            },
        ]);
        assert!(world.copies.len() == 1 && world.warning.is_some());

        let world = hear(Vec::new());
        assert!(world.copies.is_empty() && world.warning.is_none());
    }
}
