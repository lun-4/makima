//! Real daemons with real databases, driven by real clients.

use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    thread::{self, JoinHandle},
    time::Duration,
};

use makima_storage::{
    StateDir,
    store::{SqliteStore, Store},
};
use makima_store_remote::discovery::HostId;
use serde_json::Value;
use tempfile::TempDir;
use test_case::test_case;
use ukai_daemon::{Client, ClientError, Daemon, DaemonFile, NO_DAEMON, Options, StartError, find};
use ukai_protocol::{Event, Hello, NodeInfo, PROTOCOL_VERSION, ProjectInfo, Refusal, Request};

const CLIENT: &str = "test";
const VERSION: &str = "1.2.3";
const NEVER: Duration = Duration::from_secs(3600);

struct Machine {
    root: TempDir,
}

struct Running {
    stop: flume::Sender<()>,
    thread: JoinHandle<()>,
}

impl Running {
    fn stop(self) {
        drop(self.stop);
        self.thread.join().unwrap();
    }
}

impl Machine {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
        }
    }

    fn state(&self) -> StateDir {
        StateDir::from_path(self.root.path().join("makima"))
    }

    fn start(&self) -> Result<Running, StartError> {
        let store = SqliteStore::open(self.state().path()).unwrap();
        self.start_with(Arc::new(store), NEVER)
    }

    fn start_with(
        &self,
        store: Arc<dyn Store>,
        migration_poll: Duration,
    ) -> Result<Running, StartError> {
        let daemon = Daemon::start(Options {
            state: self.state(),
            ukai: self.root.path().join("ukai"),
            makima_version: VERSION.to_owned(),
            store,
            migration_poll,
        })?;
        let (stop, stopped) = flume::bounded::<()>(0);
        let thread = thread::spawn(move || {
            daemon
                .run(async move {
                    let _ = stopped.recv_async().await;
                })
                .unwrap();
        });
        Ok(Running { stop, thread })
    }

    fn client(&self) -> Client {
        Client::connect(&self.state(), CLIENT).unwrap()
    }

    fn folder(&self, name: &str) -> String {
        let path = self.root.path().join(name);
        fs::create_dir_all(&path).unwrap();
        fs::canonicalize(path)
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }
}

fn projects(client: &mut Client) -> Vec<ProjectInfo> {
    client.request(&Request::ListProjects {}).unwrap()
}

fn add(client: &mut Client, path: &str) -> Result<ProjectInfo, ClientError> {
    client.request(&Request::AddProject {
        path: path.to_owned(),
        name: None,
    })
}

#[test]
fn a_client_finds_the_daemon_and_sees_its_node() {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    let mut client = machine.client();
    assert_eq!(client.welcome.makima_version, VERSION);
    let nodes: Vec<NodeInfo> = client.request(&Request::ListNodes {}).unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].id, client.welcome.node);
    assert!(nodes[0].this && nodes[0].online && !nodes[0].name.is_empty());
    drop(client);
    running.stop();
    assert_eq!(find(&machine.state()).unwrap(), None);
}

#[test_case(Some("guess"), PROTOCOL_VERSION, &Refusal::WrongToken ; "wrong_token")]
#[test_case(None, PROTOCOL_VERSION + 1, &Refusal::ProtocolVersion { daemon: PROTOCOL_VERSION, client: PROTOCOL_VERSION + 1 } ; "other_protocol")]
fn a_bad_hello_is_refused(token: Option<&str>, protocol_version: u32, refusal: &Refusal) {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    let file = find(&machine.state()).unwrap().unwrap();
    let hello = Hello {
        protocol_version,
        token: token.map_or(file.token, str::to_owned),
        client: CLIENT.to_owned(),
    };
    let refused = Client::connect_with(file.port, &hello).err().unwrap();
    assert_eq!(refused.to_string(), refusal.to_string());
    running.stop();
}

#[test]
fn a_file_left_by_a_dead_daemon_or_another_machine_is_no_daemon() {
    let machine = Machine::new();
    let refused = |machine: &Machine| {
        let error = Client::connect(&machine.state(), CLIENT).err().unwrap();
        assert_eq!(error.to_string(), NO_DAEMON);
    };
    refused(&machine);
    let running = machine.start().unwrap();
    let path = machine.state().path().join("daemon.json");
    let left_behind = fs::read(&path).unwrap();
    let mut foreign: DaemonFile = serde_json::from_slice(&left_behind).unwrap();
    foreign.host_id = HostId {
        hostname: "elsewhere".to_owned(),
        ..foreign.host_id
    };
    fs::write(&path, serde_json::to_vec(&foreign).unwrap()).unwrap();
    refused(&machine);
    running.stop();
    fs::write(&path, left_behind).unwrap();
    refused(&machine);
}

#[test]
fn a_second_daemon_is_refused_and_a_restarted_one_keeps_node_token_and_projects() {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    assert!(matches!(machine.start(), Err(StartError::AlreadyRunning)));
    let mut client = machine.client();
    let project = add(&mut client, &machine.folder("app")).unwrap();
    let node = client.welcome.node.clone();
    let token = find(&machine.state()).unwrap().unwrap().token;
    drop(client);
    running.stop();

    let running = machine.start().unwrap();
    let mut client = machine.client();
    assert_eq!(client.welcome.node, node);
    assert_eq!(find(&machine.state()).unwrap().unwrap().token, token);
    assert_eq!(projects(&mut client), [project]);
    drop(client);
    running.stop();
}

#[test]
fn projects_are_added_relocated_and_removed_without_touching_folders() {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    let (mut client, mut watcher) = (machine.client(), machine.client());
    let path = machine.folder("app");
    let project = add(&mut client, &path).unwrap();
    assert_eq!(watcher.next_event().unwrap(), Event::DirectoryChanged);
    assert_eq!(
        (project.name.as_str(), &project.primary.path),
        ("app", &path)
    );
    assert_eq!(project.primary.machine, client.welcome.node);

    assert!(add(&mut client, &path).is_err(), "added twice");
    assert!(add(&mut client, &format!("{path}/missing")).is_err());

    let moved = machine.folder("moved");
    let relocated: ProjectInfo = client
        .request(&Request::RelocatePrimary {
            project: project.id.clone(),
            path: moved.clone(),
        })
        .unwrap();
    assert_eq!(relocated.primary.path, moved);
    client
        .request::<Value>(&Request::RemoveProject {
            project: project.id.clone(),
        })
        .unwrap();
    assert!(projects(&mut watcher).is_empty());
    assert!(PathBuf::from(moved).is_dir() && PathBuf::from(path).is_dir());
    assert!(
        client
            .request::<Value>(&Request::RemoveProject {
                project: project.id
            })
            .is_err()
    );
    drop((client, watcher));
    running.stop();
}

#[test]
fn a_newer_schema_warns_clients_attached_now_and_later() {
    let machine = Machine::new();
    let store = SqliteStore::open(machine.state().path()).unwrap();
    store.pretend_newer_schema().unwrap();
    let running = machine
        .start_with(Arc::new(store), Duration::from_millis(1))
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            machine.client().next_event().unwrap(),
            Event::RestartNeeded { .. }
        ));
    }
    running.stop();
}

#[test]
fn a_malformed_or_unknown_request_leaves_the_connection_open() {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    let mut client = machine.client();
    let unknown = client.request::<Value>(&Request::MakePrimary {
        project: "prj_none".to_owned(),
        machine: "not a node".to_owned(),
    });
    assert!(unknown.is_err());
    assert!(projects(&mut client).is_empty());
    drop(client);
    running.stop();
}
