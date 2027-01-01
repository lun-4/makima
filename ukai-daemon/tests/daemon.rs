//! Real daemons with real databases, driven by real clients.

mod copies;
mod plugins;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufRead, BufReader, Read, Seek, Write},
    net::Ipv4Addr,
    path::PathBuf,
    slice,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use ed25519_dalek::SigningKey;
use makima_protocol::hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION;
use makima_storage::{
    StateDir,
    store::{SqliteStore, Store},
};
use makima_store_remote::{Endpoint, discovery::HostId};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;
use ukai_client::Failure;
use ukai_daemon::{
    Address, BAD_SECRET, BUSY, CUT_OFF, Client, ClientError, Daemon, DaemonFile, LaunchRequest,
    LaunchSpec, MACHINE_TICKET, NEW_KEY, NO_KIND, NO_MACHINE, NOT_ENROLLED, NOT_FROM_ELSEWHERE,
    NativeSpawner, Network, NoDaemon, OWNER_ONLY, Options, PATIENCE, PHONE_TICKET, PluginLimits,
    PluginOptions, REVOKED, Relay, Spawner, StartError, TICKET_LIFETIME, TOO_OLD, Web,
    WorkerOptions, find, is_there,
};
use ukai_directory::{Body, Directory, Key, Node, NodeId, SignedEntry};
use ukai_net::{Link, Net};
use ukai_protocol::{
    Event, FAILED_CODE, FirstRun, GivenThread, HELLO, Hello, Invitation, NOT_TAKEN_CODE, NodeInfo,
    PROTOCOL_VERSION, ProjectInfo, Refusal, Request, RevocationImpact, ThreadInfo, WORK_NOT_KNOWN,
};
use ukai_store::{OwnedSession, UkaiStore};

const ELSEWHERE: &str = "elsewhere";
const CLIENT: &str = "test";
/// How nodes talk to each other.
const PEER_VERSION: u32 = 4;
const VERSION: &str = "1.2.3";
const SESSION: &str = "CiH9VbhdECTNHWhseYhXf";
const ACTOR_SECRET: &str = "5ec2e75ec2e75ec2e75ec2e75ec2e75e";
const STORE_TOKEN: &str = "70c3e70c3e70c3e7";
const NEVER: Duration = Duration::from_secs(3600);
const OFTEN: Duration = Duration::from_millis(50);
/// A dial to a node that is gone hangs for 15 seconds, so more of them would pile up.
const REDIAL: Duration = Duration::from_millis(100);

struct Machine {
    root: TempDir,
    clock: Arc<AtomicU64>,
    /// How much later it is for plugins, in milliseconds.
    late: Arc<AtomicU64>,
    limits: PluginLimits,
    web: Web,
    spawner: Arc<dyn Spawner>,
}

struct Running {
    address: Address,
    learn: flume::Sender<Address>,
    stop: flume::Sender<()>,
    thread: JoinHandle<()>,
}

impl Running {
    fn stop(self) {
        drop((self.stop, self.learn));
        self.thread.join().unwrap();
    }
}

impl Machine {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
            clock: Arc::new(AtomicU64::new(1_000_000)),
            late: Arc::default(),
            limits: PluginLimits::default(),
            web: Web::default(),
            spawner: Arc::new(NativeSpawner),
        }
    }

    fn state(&self) -> StateDir {
        StateDir::from_path(self.root.path().join("makima"))
    }

    fn projects(&self) -> PathBuf {
        self.root.path().join("projects")
    }

    fn start(&self) -> Result<Running, StartError> {
        let store = SqliteStore::open(self.state().path()).unwrap();
        self.start_with(Arc::new(store), NEVER)
    }

    fn up(&self) -> (Running, Client) {
        (self.start().unwrap(), self.client())
    }

    fn start_with(
        &self,
        store: Arc<dyn Store>,
        migration_poll: Duration,
    ) -> Result<Running, StartError> {
        let daemon = Daemon::start(Options {
            ukai: self.ukai(),
            projects: self.projects(),
            scratch: self.root.path().join("scratch"),
            makima_version: VERSION.to_owned(),
            store,
            migration_poll,
            network: Network {
                relay: Relay::Off,
                discovery: false,
                local_discovery: false,
                bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
                redial: REDIAL,
            },
            workers: self.no_workers(),
            plugins: PluginOptions {
                poll: OFTEN,
                limits: self.limits,
                clock: {
                    let (start, late) = (Instant::now(), Arc::clone(&self.late));
                    Arc::new(move || start + Duration::from_millis(late.load(Ordering::Relaxed)))
                },
                ..PluginOptions::new(self.config())
            },
            web: self.web.clone(),
            now: {
                let clock = Arc::clone(&self.clock);
                Arc::new(move || clock.fetch_add(1, Ordering::Relaxed))
            },
        })?;
        let address = daemon.address();
        let (learn, learned) = flume::unbounded();
        let (stop, stopped) = flume::bounded::<()>(0);
        let thread = thread::spawn(move || {
            thread::scope(|scope| {
                scope.spawn(|| learned.iter().for_each(|address| daemon.learn(address)));
                daemon
                    .run(async move {
                        let _ = stopped.recv_async().await;
                    })
                    .unwrap();
            });
        });
        Ok(Running {
            address,
            learn,
            stop,
            thread,
        })
    }

    fn ukai(&self) -> PathBuf {
        self.root.path().join("ukai")
    }

    fn config(&self) -> PathBuf {
        self.root.path().join("config")
    }

    /// For tests that start no thread.
    fn no_workers(&self) -> WorkerOptions {
        WorkerOptions {
            program: "makima".into(),
            program_file: "makima".into(),
            store: Endpoint {
                url: String::new(),
                token: STORE_TOKEN.to_owned(),
            },
            state: self.state().path().to_owned(),
            mounts: Vec::new(),
            env: BTreeMap::new(),
            spawner: Arc::clone(&self.spawner),
            is_there: Arc::new(is_there),
            idle_poll: NEVER,
            patience: PATIENCE,
        }
    }

    fn client(&self) -> Client {
        Client::connect(&self.state(), CLIENT).unwrap()
    }

    /// A client that shows pushes.
    fn screen(&self) -> Client {
        let DaemonFile { port, token, .. } = find(&self.state()).unwrap();
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token,
            client: CLIENT.to_owned(),
            ignores_pushes: false,
        };
        Client::connect_with(port, &hello).unwrap()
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
    assert!(matches!(find(&machine.state()), Err(NoDaemon::None)));
}

#[test_case(Some("guess"), PROTOCOL_VERSION, &Refusal::WrongToken ; "wrong_token")]
#[test_case(None, PROTOCOL_VERSION + 1, &Refusal::ProtocolVersion { daemon: PROTOCOL_VERSION, client: PROTOCOL_VERSION + 1 } ; "other_protocol")]
fn a_bad_hello_is_refused(token: Option<&str>, protocol_version: u32, refusal: &Refusal) {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    let file = find(&machine.state()).unwrap();
    let hello = Hello {
        protocol_version,
        token: token.map_or(file.token, str::to_owned),
        client: CLIENT.to_owned(),
        ignores_pushes: true,
    };
    let refused = Client::connect_with(file.port, &hello).err().unwrap();
    assert_eq!(refused.to_string(), refusal.to_string());
    running.stop();
}

/// The rest of the daemon is worth having without it.
#[test]
fn a_web_client_that_cannot_be_served_says_why() {
    let taken = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let mut machine = Machine::new();
    machine.web.listen = Some(taken.local_addr().unwrap());
    let (running, mut client) = machine.up();
    let refused = client.request::<String>(&Request::LogInBrowser {});
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("cannot be served"), "{refused}");
    assert_eq!(nodes(&mut client).len(), 1);
    drop(client);
    running.stop();
}

#[test]
fn a_file_left_by_a_dead_daemon_or_another_machine_is_no_daemon() {
    let machine = Machine::new();
    let refused = |machine: &Machine| match Client::connect(&machine.state(), CLIENT) {
        Err(ClientError::NoDaemon(reason)) => reason,
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("there is no daemon"),
    };
    assert!(matches!(refused(&machine), NoDaemon::None));
    let running = machine.start().unwrap();
    let path = machine.ukai().join("daemon.json");
    let left_behind = fs::read(&path).unwrap();
    let own = HostId::current().unwrap().boot_id;
    let renamed = |boot_id: &str| {
        let mut file: DaemonFile = serde_json::from_slice(&left_behind).unwrap();
        file.host_id = HostId {
            hostname: ELSEWHERE.to_owned(),
            boot_id: boot_id.to_owned(),
        };
        fs::write(&path, serde_json::to_vec(&file).unwrap()).unwrap();
    };
    for boot_id in ["", ELSEWHERE] {
        renamed(boot_id);
        assert!(matches!(refused(&machine), NoDaemon::OtherHost(host) if host == ELSEWHERE));
    }
    // This machine got another name.
    renamed(&own);
    drop(machine.client());
    running.stop();
    fs::write(&path, left_behind).unwrap();
    assert!(matches!(refused(&machine), NoDaemon::Stale));
}

#[test]
fn a_second_daemon_is_refused_and_a_restarted_one_keeps_node_token_and_projects() {
    let machine = Machine::new();
    let running = machine.start().unwrap();
    assert!(matches!(machine.start(), Err(StartError::AlreadyRunning)));
    let mut client = machine.client();
    let project = add(&mut client, &machine.folder("app")).unwrap();
    let node = client.welcome.node.clone();
    let token = find(&machine.state()).unwrap().token;
    drop(client);
    running.stop();
    // The directory is no part of the sessions' database.
    fs::remove_file(machine.state().path().join("makima.db")).unwrap();

    let running = machine.start().unwrap();
    let mut client = machine.client();
    assert_eq!(client.welcome.node, node);
    assert_eq!(find(&machine.state()).unwrap().token, token);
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

/// It would take an old list for the current one if it stayed connected.
#[test]
fn a_client_that_missed_events_is_hung_up_on() {
    /// More than fits on the way to somebody who does not read.
    const BIG: usize = 16 << 20;
    /// Together more than the daemon keeps for a client, and the answers alone less.
    const ANSWERS: usize = 900;
    const CHANGES: usize = 200;
    let machine = Machine::new();
    let running = machine.start().unwrap();
    let (mut stalled, mut client) = (machine.client(), machine.client());
    // The refusal names it.
    let big = Request::RemoveProject {
        project: "x".repeat(BIG),
    };
    stalled.send_request(&big).unwrap();
    for _ in 0..ANSWERS {
        stalled.send_request(&Request::ListNodes {}).unwrap();
    }
    let last = Request::AddProject {
        path: machine.folder("app"),
        name: None,
    };
    stalled.send_request(&last).unwrap();
    wait_until(&mut client, |client| !projects(client).is_empty());

    let project = projects(&mut client).remove(0).id;
    let folders = ["one", "other"].map(|name| machine.folder(name));
    for path in folders.iter().cycle().take(CHANGES) {
        let relocate = Request::RelocatePrimary {
            project: project.clone(),
            path: path.clone(),
        };
        client.request::<ProjectInfo>(&relocate).unwrap();
    }

    let over = loop {
        if let Err(over) = stalled.next_event() {
            break over;
        }
    };
    assert!(matches!(over, ClientError::Closed), "{over}");
    drop((stalled, client));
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

/// Another makima has the file open too, and this daemon runs already.
#[test]
fn migration_detect() {
    let machine = Machine::new();
    let log = Arc::new(tempfile::tempfile().unwrap());
    let written = tracing_subscriber::fmt().with_writer(Arc::clone(&log));
    tracing::subscriber::set_global_default(written.finish()).unwrap();
    let store = Arc::new(SqliteStore::open(machine.state().path()).unwrap());
    let running = machine
        .start_with(Arc::clone(&store) as Arc<_>, Duration::from_millis(1))
        .unwrap();
    let mut early = [machine.client(), machine.client()];
    for client in &mut early {
        assert_eq!(nodes(client).len(), 1);
    }

    let newer = SqliteStore::open(machine.state().path()).unwrap();
    newer.pretend_newer_schema().unwrap();

    let warned = |client: &mut Client| {
        let event = client.next_event().unwrap();
        assert!(matches!(event, Event::RestartNeeded { .. }), "{event:?}");
    };
    early.iter_mut().for_each(warned);
    let mut late = machine.client();
    warned(&mut late);
    drop((early, late));
    running.stop();
    let mut logged = String::new();
    let mut log = &*log;
    log.rewind().unwrap();
    log.read_to_string(&mut logged).unwrap();
    assert!(logged.contains("restart the daemon"), "{logged}");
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

fn nodes(client: &mut Client) -> Vec<NodeInfo> {
    client.request(&Request::ListNodes {}).unwrap()
}

/// Waits until `check` holds, looking again whenever the directory changes.
fn wait_until(client: &mut Client, check: impl Fn(&mut Client) -> bool) {
    while !check(client) {
        client.next_event().unwrap();
    }
}

fn sees_online(client: &mut Client, other: &str, online: bool) -> bool {
    nodes(client)
        .iter()
        .any(|node| node.id == other && node.online == online)
}

fn invitation(client: &mut Client) -> Invitation {
    client.request(&Request::Invite {}).unwrap()
}

/// For a machine.
fn ticket(client: &mut Client) -> String {
    invitation(client).ticket
}

fn enroll(client: &mut Client, ticket: &str) -> Result<Value, ClientError> {
    client.request(&Request::Enroll {
        ticket: ticket.to_owned(),
    })
}

/// `newcomer` joins with a ticket of `issuer`, and both see each other.
fn join(issuer: &mut Client, newcomer: &mut Client) {
    enroll(newcomer, &ticket(issuer)).unwrap();
    let (issuer_id, newcomer_id) = (issuer.welcome.node.clone(), newcomer.welcome.node.clone());
    wait_until(issuer, |client| sees_online(client, &newcomer_id, true));
    wait_until(newcomer, |client| sees_online(client, &issuer_id, true));
}

fn revoke(client: &mut Client, node: &str) {
    client
        .request::<Value>(&Request::RevokeNode {
            node: node.to_owned(),
            keep_nodes: Vec::new(),
            decline_revocations: Vec::new(),
        })
        .unwrap();
}

#[test]
fn enroll_spends_a_ticket_and_projects_spread() {
    let (desk, laptop, tablet) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let (tablet_up, mut at_tablet) = tablet.up();
    let project = add(&mut at_desk, &desk.folder("before")).unwrap();
    let used = ticket(&mut at_desk);
    enroll(&mut at_laptop, &used).unwrap();
    wait_until(&mut at_laptop, |client| {
        projects(client) == [project.clone()]
    });
    let second = add(&mut at_laptop, &laptop.folder("after")).unwrap();
    wait_until(&mut at_desk, |client| projects(client).contains(&second));

    let refused = |client: &mut Client, ticket: &str| {
        let error = enroll(client, ticket).unwrap_err().to_string();
        assert!(error.contains(BAD_SECRET), "{error}");
    };
    refused(&mut at_tablet, &used);
    let late = ticket(&mut at_desk);
    let lifetime = TICKET_LIFETIME.as_millis() as u64;
    desk.clock.fetch_add(lifetime, Ordering::Relaxed);
    refused(&mut at_tablet, &late);
    let fresh = ticket(&mut at_desk);
    assert!(enroll(&mut at_tablet, "ukai1nonsense").is_err());
    assert!(
        enroll(&mut at_desk, &fresh).is_err(),
        "enrolled with itself"
    );
    drop((at_desk, at_laptop, at_tablet));
    for running in [desk_up, laptop_up, tablet_up] {
        running.stop();
    }
}

/// The other end of a link, as a machine that says only what a test tells it to.
struct Actor {
    net: Net,
    key: SigningKey,
}

impl Actor {
    fn new(seed: u8) -> Self {
        let secret = [seed; 32];
        let options = ukai_net::Options {
            secret,
            relay: Relay::Off,
            discovery: false,
            local_discovery: false,
            bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
        };
        Self {
            net: Net::start(options).unwrap(),
            key: SigningKey::from_bytes(&secret),
        }
    }

    fn node(&self) -> String {
        NodeId::of(&self.key).to_string()
    }

    fn dial(&self, to: &Running) -> Link {
        self.net.learn(to.address.clone());
        self.net.dial(to.address.node()).recv().unwrap().unwrap()
    }

    /// A ticket as a daemon would print it.
    fn ticket(&self) -> String {
        let places = self.net.address().places().join(",");
        format!("ukai1{}{ACTOR_SECRET}{places}", self.node())
    }

    fn write(&self, key: Key, body: Body) -> SignedEntry {
        let mut directory = Directory::new(NodeId::of(&self.key));
        directory.write(key, body, &self.key, 1).unwrap()
    }

    /// What it says about itself, as the first entry of its directory.
    fn entry(&self) -> SignedEntry {
        let node = NodeId::of(&self.key);
        let body = Body::Node(Node {
            name: "actor".to_owned(),
            introduced_by: node,
            asked_by: None,
        });
        self.write(Key::Node { node }, body)
    }

    /// What it signed that it is.
    fn kind(&self, client_only: bool) -> SignedEntry {
        self.write(Key::Kind, Body::Kind { client_only })
    }
}

fn say(link: &Link, line: &Value) {
    link.outgoing.send(format!("{line}\n")).unwrap();
}

fn hear(link: &Link) -> Value {
    let line = link.incoming.recv_timeout(Duration::from_secs(20)).unwrap();
    serde_json::from_str(&line).unwrap()
}

/// Of a machine.
fn hello(actor: &Actor, secret: Option<&str>) -> Value {
    let kind = actor.kind(false);
    json!({ "type": "hello", "version": PEER_VERSION, "name": "actor", "secret": secret, "kind": kind })
}

#[test_case(PEER_VERSION - 1, "actor has an older version of ukai; update makima there, then enroll it again" ; "the other one")]
#[test_case(PEER_VERSION + 1, "this machine has an older version of ukai than actor; update makima here" ; "this one")]
fn an_enrollment_names_the_machine_to_update(version: u32, says: &str) {
    let laptop = Machine::new();
    let (laptop_up, mut at_laptop) = laptop.up();
    let issuer = Actor::new(9);
    let ticket = issuer.ticket();
    let refused = thread::scope(|scope| {
        let enrolling = scope.spawn(|| enroll(&mut at_laptop, &ticket));
        let link = issuer.net.links().recv().unwrap();
        hear(&link);
        let mut hello = hello(&issuer, None);
        hello["version"] = json!(version);
        say(&link, &hello);
        enrolling.join().unwrap().unwrap_err()
    });
    assert!(refused.to_string().contains(says), "{refused}");
    drop((at_laptop, issuer));
    laptop_up.stop();
}

/// Or one that was not updated would go on trusting whoever was revoked. It is good for nothing else.
#[test]
fn revocations_pass_between_versions() {
    let says = "this machine has an older version of ukai than actor; update makima here";
    let (desk, laptop, tablet) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let (tablet_up, mut at_tablet) = tablet.up();
    join(&mut at_desk, &mut at_laptop);
    join(&mut at_desk, &mut at_tablet);
    let actor = Actor::new(9);
    let id = actor.node();
    let meet = |hello: &Value| {
        let link = actor.dial(&desk_up);
        say(&link, hello);
        assert_eq!(hear(&link)["type"], "hello");
        assert_eq!(hear(&link)["type"], "welcome");
        say(&link, &json!({ "type": "welcome" }));
        assert_eq!(hear(&link)["type"], "digest");
        link
    };
    let ticket = ticket(&mut at_desk);
    let link = meet(&hello(&actor, Some(copies::secret_of(&ticket))));
    say(
        &link,
        &json!({ "type": "entries", "entries": [actor.entry()] }),
    );
    wait_until(&mut at_desk, |client| sees_online(client, &id, true));
    link.streams.cut();
    drop(link);
    wait_until(&mut at_desk, |client| sees_online(client, &id, false));

    let mut other = hello(&actor, None);
    other["version"] = json!(PEER_VERSION + 1);
    let link = meet(&other);
    let hash = "00".repeat(32);
    let unknown = json!([{ "kind": "from_the_future" }, id, { "wall_ms": 1, "counter": 0 }, hash]);
    say(&link, &json!({ "type": "from_the_future" }));
    say(&link, &json!({ "type": "digest", "digest": [unknown] }));
    while hear(&link)["type"] != "entries" {}
    assert!(sees_online(&mut at_desk, &id, false));
    let known = nodes(&mut at_desk).into_iter().find(|node| node.id == id);
    assert_eq!(known.unwrap().problem.as_deref(), Some(says));
    let asked = Request::PromptThread {
        machine: id.clone(),
        thread: SESSION.to_owned(),
        text: "hi".to_owned(),
    };
    let refused = at_desk.request::<Value>(&asked).unwrap_err().to_string();
    assert!(refused.contains(says), "{refused}");

    let [laptop_id, tablet_id] = [&at_laptop, &at_tablet].map(|client| client.welcome.node.clone());
    revoke(&mut at_desk, &laptop_id);
    while !hear(&link).to_string().contains("revocation") {}
    let node = NodeId::try_from(tablet_id.clone()).unwrap();
    let body = Body::Revocation {
        declined: BTreeSet::new(),
    };
    let revocation = actor.write(Key::Revocation { node }, body);
    say(
        &link,
        &json!({ "type": "entries", "entries": [revocation] }),
    );
    wait_until(&mut at_desk, |client| {
        nodes(client).iter().all(|node| node.id != tablet_id)
    });
    drop((link, actor, at_desk, at_laptop, at_tablet));
    for running in [desk_up, laptop_up, tablet_up] {
        running.stop();
    }
}

/// A message for a thread that is not there certainly did not reach it.
#[test]
fn a_message_for_no_thread_is_not_sent() {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let prompt = Request::PromptThread {
        machine: at_desk.welcome.node.clone(),
        thread: SESSION.to_owned(),
        text: "hi".to_owned(),
    };
    let refused = at_desk.request::<Value>(&prompt).unwrap_err();
    let ClientError::Daemon(error) = refused else {
        panic!("{refused}");
    };
    assert_eq!(Failure::of(&error), Some(Failure::NotSent), "{error:?}");
    drop(at_desk);
    desk_up.stop();
}

/// A message for a machine that is away never left this one. One that went out may have arrived,
/// though no answer came, or the machine said no as an older one does.
#[test_case("away", Some(Failure::NotSent) ; "to_a_machine_that_is_away_is_not_sent")]
#[test_case("silent", None ; "that_got_no_answer_may_have_arrived")]
#[test_case("refuses", None ; "that_a_machine_refuses_may_have_arrived")]
fn a_message_for_another_machine_is_not_sent_only_before_it_leaves(
    machine: &str,
    failure: Option<Failure>,
) {
    const REFUSED: &str = "the ukai on that machine does not know this yet; update makima there";
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let actor = Actor::new(9);
    let id = actor.node();
    let link = admit(&desk_up, &mut at_desk, &actor, false);
    let refuses = machine == "refuses";
    // It is also asked to tell of its threads.
    let streams = link.streams.accept();
    let other = thread::spawn(move || {
        while let Ok(stream) = streams.recv() {
            let (mut reader, mut asked) = (BufReader::new(stream.reader), String::new());
            reader.read_line(&mut asked).unwrap();
            if refuses && asked.contains(r#""type":"prompt""#) {
                let mut writer = stream.writer;
                let refused = json!({ "Err": { "code": FAILED_CODE, "message": REFUSED } });
                writeln!(writer, "{refused}").unwrap();
                writer.finish().unwrap();
            }
        }
    });
    let link = match machine {
        "away" => {
            drop((link, actor));
            wait_until(&mut at_desk, |client| sees_online(client, &id, false));
            None
        }
        _ => Some((link, actor)),
    };
    let prompt = Request::PromptThread {
        machine: id,
        thread: SESSION.to_owned(),
        text: "hi".to_owned(),
    };
    let refused = at_desk.request::<Value>(&prompt).unwrap_err();
    let ClientError::Daemon(error) = refused else {
        panic!("{refused}");
    };
    assert_eq!(Failure::of(&error), failure, "{error:?}");
    assert!(!refuses || error.message == REFUSED, "{error:?}");
    drop((link, at_desk));
    desk_up.stop();
    other.join().unwrap();
}

/// A machine of an older ukai cannot read the look before a copy is removed, and answers as it does to
/// whatever it does not know. The question before removing still comes.
#[test]
fn a_machine_that_cannot_look_at_its_copy_says_that_it_is_not_known() {
    const OLDER_SAYS: &str = "the ukai on that machine does not know this yet; update makima there";
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let actor = Actor::new(9);
    let id = actor.node();
    let link = admit(&desk_up, &mut at_desk, &actor, false);
    let look = Request::LookAtCopy {
        project: "app".to_owned(),
        machine: id.clone(),
        path: "/copies/app".to_owned(),
    };
    // It is also asked to tell of its threads.
    let streams = link.streams.accept();
    let older = thread::spawn(move || {
        while let Ok(stream) = streams.recv() {
            let (mut reader, mut asked) = (BufReader::new(stream.reader), String::new());
            reader.read_line(&mut asked).unwrap();
            if asked.contains(r#""type":"look""#) {
                let mut writer = stream.writer;
                let refused = json!({ "Err": { "code": FAILED_CODE, "message": OLDER_SAYS } });
                writeln!(writer, "{refused}").unwrap();
                writer.finish().unwrap();
            }
        }
    });
    let said = at_desk.request::<String>(&look);
    assert_eq!(said.unwrap(), format!("{WORK_NOT_KNOWN}: {OLDER_SAYS}."));
    drop((link, actor, at_desk));
    desk_up.stop();
    older.join().unwrap();
}

/// It could check no entry, and would keep whoever is revoked.
#[test]
fn a_machine_that_is_too_old_is_told_so_and_hears_nothing() {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let actor = Actor::new(9);
    let ticket = ticket(&mut at_desk);
    for secret in [None, Some(copies::secret_of(&ticket))] {
        let link = actor.dial(&desk_up);
        let mut old = hello(&actor, secret);
        old["version"] = json!(PEER_VERSION - 1);
        say(&link, &old);
        assert_eq!(hear(&link)["type"], "hello");
        let refused = hear(&link);
        assert_eq!(refused["type"], "refused");
        assert_eq!(refused["reason"], TOO_OLD);
        assert!(link.incoming.recv().is_err());
    }
    assert_eq!(nodes(&mut at_desk).len(), 1);
    drop((actor, at_desk));
    desk_up.stop();
}

/// It would have a say from then on.
#[test_case(true ; "that_says_so")]
#[test_case(false ; "that_calls_itself_a_machine")]
fn nobody_enrolls_with_a_phone(says_so: bool) {
    let laptop = Machine::new();
    let (laptop_up, mut at_laptop) = laptop.up();
    let phone = Actor::new(9);
    let known = (!says_so).then(|| admit_phone(&laptop_up, &mut at_laptop, &phone));
    let before = nodes(&mut at_laptop);
    let ticket = phone.ticket();
    let refused = thread::scope(|scope| {
        let enrolling = scope.spawn(|| enroll(&mut at_laptop, &ticket));
        let link = phone.net.links().recv().unwrap();
        hear(&link);
        let mut hello = hello(&phone, None);
        hello["kind"] = json!(phone.kind(says_so));
        say(&link, &hello);
        assert_eq!(hear(&link)["reason"], NO_MACHINE);
        enrolling.join().unwrap().unwrap_err()
    });
    assert!(refused.to_string().contains(NO_MACHINE), "{refused}");
    let is_phone = |node: &NodeInfo| (node.id.clone(), node.client_only);
    let after = nodes(&mut at_laptop);
    assert!(after.iter().map(is_phone).eq(before.iter().map(is_phone)));
    drop((known, at_laptop, phone));
    laptop_up.stop();
}

/// A phone may have been updated, and the machine where the thread is not.
#[test_case(false ; "here")]
#[test_case(true ; "on_another_machine")]
fn a_thread_is_not_opened_in_another_worker_protocol(is_away: bool) {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    join(&mut at_desk, &mut at_laptop);
    let machine = if is_away { &at_laptop } else { &at_desk };
    let open = Request::OpenThread {
        machine: machine.welcome.node.clone(),
        thread: SESSION.to_owned(),
        worker_protocol: WORKER_PROTOCOL_VERSION + 1,
    };
    let refused = at_desk.request::<Value>(&open).unwrap_err().to_string();
    let says = format!(
        "speaks worker protocol {WORKER_PROTOCOL_VERSION} and this client {}",
        WORKER_PROTOCOL_VERSION + 1
    );
    assert!(refused.contains(&says), "{refused}");
    drop((at_desk, at_laptop));
    for running in [desk_up, laptop_up] {
        running.stop();
    }
}

/// Starts no worker until the test is over.
struct Stuck {
    asked: flume::Sender<()>,
    over: flume::Receiver<()>,
}

impl Spawner for Stuck {
    fn spec(&self, _: &LaunchRequest) -> Result<LaunchSpec, String> {
        let _ = self.asked.send(());
        let _ = self.over.recv();
        Err("the test is over".to_owned())
    }
}

/// A thread without a worker.
fn resting(session: &str, cwd: &str) -> OwnedSession {
    OwnedSession {
        session_id: session.to_owned(),
        project: None,
        cwd: cwd.to_owned(),
        lease: None,
        flags: Vec::new(),
        is_stopped: false,
        cut_off_ms: None,
        is_given_up: false,
    }
}

/// Has `machine`, whose daemon does not run, know a thread with a message that waits for it.
fn leave_a_message(machine: &Machine) {
    let cwd = machine.folder("app");
    let waits = json!({ "project": null, "cwd": cwd, "model": null, "from": null, "since": 0, "prompts": ["hi"] });
    let ukai = UkaiStore::open(&machine.ukai()).unwrap();
    ukai.own_session(&resting(SESSION, &cwd)).unwrap();
    ukai.set_waiting_thread(SESSION, Some(&waits.to_string()))
        .unwrap();
}

/// Whoever gave the session opens it again then.
#[test]
fn a_session_is_not_taken_while_a_worker_of_it_starts() {
    let mut desk = Machine::new();
    let (asked, starting) = flume::unbounded();
    let (end, over) = flume::bounded(0);
    desk.spawner = Arc::new(Stuck { asked, over });
    desk.limits.slice = NEVER;
    desk.limits.call = NEVER;
    let cwd = desk.folder("app");
    let ukai = UkaiStore::open(&desk.ukai()).unwrap();
    ukai.own_session(&resting(SESSION, &cwd)).unwrap();
    drop(ukai);
    let (desk_up, mut at_desk) = desk.up();
    let prompt = Request::PromptThread {
        machine: at_desk.welcome.node.clone(),
        thread: SESSION.to_owned(),
        text: "hi".to_owned(),
    };
    at_desk.send_request(&prompt).unwrap();
    starting.recv_timeout(Duration::from_secs(20)).unwrap();

    let take = Request::TakeThread {
        thread: Box::new(GivenThread {
            session: SESSION.to_owned(),
            cwd,
            flags: Vec::new(),
            first: FirstRun::default(),
        }),
    };
    let mut worker = desk.client();
    let refused = worker.request::<Value>(&take).unwrap_err();
    let ClientError::Daemon(refused) = refused else {
        panic!("{refused}");
    };
    assert_eq!(refused.code, NOT_TAKEN_CODE);
    assert_eq!(refused.message, BUSY);
    drop((end, worker, at_desk));
    desk_up.stop();
}

/// The client that looked is gone, and nobody would ever try the message again.
#[test]
fn a_client_that_leaves_does_not_end_a_try_to_deliver() {
    let mut desk = Machine::new();
    let (asked, starting) = flume::unbounded();
    let (end, over) = flume::bounded(0);
    desk.spawner = Arc::new(Stuck { asked, over });
    leave_a_message(&desk);
    let next_try = |by: &str| {
        let limit = Duration::from_secs(20);
        starting
            .recv_timeout(limit)
            .unwrap_or_else(|_| panic!("no try by {by}"));
    };
    let (desk_up, mut at_desk) = desk.up();
    // By itself, as the daemon begins.
    next_try("the daemon");
    end.send(()).unwrap();
    let open = Request::OpenThread {
        machine: at_desk.welcome.node.clone(),
        thread: SESSION.to_owned(),
        worker_protocol: makima_protocol::hello::PROTOCOL_VERSION,
    };
    let mut looks = desk.client();
    looks.send_request(&open).unwrap();
    next_try("whoever looks");
    drop(looks);
    for name in ["one", "two", "three"] {
        let path = desk.folder(name);
        at_desk
            .request::<Value>(&Request::AddProject { path, name: None })
            .unwrap();
    }
    end.send(()).unwrap();

    let prompt = Request::PromptThread {
        machine: at_desk.welcome.node.clone(),
        thread: SESSION.to_owned(),
        text: "still there?".to_owned(),
    };
    // The last try may not be over when the first of them comes. The one that begins another try is
    // answered only after that.
    let tries_again = (0..50).any(|_| {
        at_desk.send_request(&prompt).unwrap();
        starting.recv_timeout(Duration::from_millis(100)).is_ok()
    });
    assert!(tries_again, "nobody delivers what the thread takes");
    end.send(()).unwrap();
    drop((end, at_desk));
    desk_up.stop();
}

/// The message waits until its worker has it, and that may be never.
#[test]
fn a_message_that_is_stuck_does_not_hold_up_the_news_of_other_machines() {
    let (mut desk, laptop) = (Machine::new(), Machine::new());
    let (asked, starting) = flume::unbounded();
    let (end, over) = flume::bounded(0);
    desk.spawner = Arc::new(Stuck { asked, over });
    desk.limits.slice = NEVER;
    desk.limits.call = NEVER;
    leave_a_message(&desk);
    let ukai = UkaiStore::open(&laptop.ukai()).unwrap();
    ukai.own_session(&resting(ELSEWHERE, &laptop.folder("app")))
        .unwrap();
    drop(ukai);

    let (desk_up, mut at_desk) = desk.up();
    starting.recv_timeout(Duration::from_secs(20)).unwrap();
    let (laptop_up, mut at_laptop) = laptop.up();
    join(&mut at_desk, &mut at_laptop);
    wait_until(&mut at_desk, |client| {
        let threads: Vec<ThreadInfo> = client.request(&Request::ListThreads {}).unwrap();
        threads.iter().any(|thread| thread.id == ELSEWHERE)
    });
    drop((end, at_desk, at_laptop));
    for running in [desk_up, laptop_up] {
        running.stop();
    }
}

/// An invitation has a code for a phone and one for a machine, and whichever is used spends both.
#[test]
fn a_phone_and_a_machine_come_in_with_one_invitation() {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let answer = |phone: &Actor, ticket: &str| {
        let link = phone.dial(&desk_up);
        let mut hello = hello(phone, Some(copies::secret_of(ticket)));
        hello["kind"] = json!(phone.kind(true));
        say(&link, &hello);
        assert_eq!(hear(&link)["type"], "hello");
        hear(&link)
    };
    let used = invitation(&mut at_desk);
    let phone = Actor::new(9);
    assert_eq!(answer(&phone, &used.phone_ticket)["type"], "welcome");
    let id = phone.node();
    let is_phone = |node: &NodeInfo| node.id == id && node.client_only;
    assert!(nodes(&mut at_desk).iter().any(is_phone));
    let refused = enroll(&mut at_laptop, &used.ticket)
        .unwrap_err()
        .to_string();
    assert!(refused.contains(BAD_SECRET), "{refused}");

    let next = invitation(&mut at_desk);
    enroll(&mut at_laptop, &format!("{}\n", next.command())).unwrap();
    let late = invitation(&mut at_desk);
    let lifetime = TICKET_LIFETIME.as_millis() as u64;
    desk.clock.fetch_add(lifetime, Ordering::Relaxed);
    let other = Actor::new(8);
    for invitation in [next, late] {
        assert_eq!(
            answer(&other, &invitation.phone_ticket)["reason"],
            BAD_SECRET
        );
    }
    drop((phone, other, at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

/// Whichever of the two the desk takes first gets in, and the other is refused.
#[test]
fn a_phone_and_a_machine_that_use_one_invitation_at_once_are_not_both_let_in() {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let Invitation {
        ticket,
        phone_ticket,
        ..
    } = invitation(&mut at_desk);
    let (phone, machine) = (Actor::new(9), Actor::new(8));
    let links = [(&phone, &phone_ticket, true), (&machine, &ticket, false)].map(
        |(actor, ticket, is_phone)| {
            let mut hello = hello(actor, Some(copies::secret_of(ticket)));
            hello["kind"] = json!(actor.kind(is_phone));
            (actor.dial(&desk_up), hello)
        },
    );
    for (link, hello) in &links {
        say(link, hello);
    }
    let answers = links.each_ref().map(|(link, _)| {
        assert_eq!(hear(link)["type"], "hello");
        hear(link)
    });
    let welcomed = answers.iter().filter(|answer| answer["type"] == "welcome");
    assert_eq!(welcomed.count(), 1, "{answers:?}");
    let refused = answers.iter().find(|answer| answer["type"] == "refused");
    assert_eq!(refused.unwrap()["reason"], BAD_SECRET, "{answers:?}");
    assert_eq!(nodes(&mut at_desk).len(), 2);
    drop((links, phone, machine, at_desk));
    desk_up.stop();
}

/// A session comes with the environment of a shell, which a phone must not choose.
#[test]
fn only_the_owner_hands_a_session_over() {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let ticket = invitation(&mut at_desk).phone_ticket;
    let phone = Actor::new(9);
    let link = phone.dial(&desk_up);
    let mut greeting = hello(&phone, Some(copies::secret_of(&ticket)));
    greeting["kind"] = json!(phone.kind(true));
    say(&link, &greeting);
    assert_eq!(hear(&link)["type"], "hello");
    assert_eq!(hear(&link)["type"], "welcome");
    say(&link, &json!({ "type": "welcome" }));

    let may_take = Request::MayTakeThread {
        session: "s".to_owned(),
    };
    let take = Request::TakeThread {
        thread: Box::new(GivenThread {
            session: "s".to_owned(),
            cwd: desk.folder("app"),
            flags: Vec::new(),
            first: FirstRun::default(),
        }),
    };
    let mut stream = link.streams.open().recv().unwrap().unwrap();
    let hello = json!({ "method": HELLO, "params": hello_with("") });
    let asked = [&may_take, &take].map(|request| json!(request));
    writeln!(stream.writer, "{}", json!({ "type": "client" })).unwrap();
    for (id, mut request) in [hello].into_iter().chain(asked.clone()).enumerate() {
        request["jsonrpc"] = json!("2.0");
        request["id"] = json!(id);
        writeln!(stream.writer, "{request}").unwrap();
    }
    let mut answers = BufReader::new(stream.reader)
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
        .filter(|message| message.get("id").is_some());
    assert!(answers.next().unwrap()["result"].is_object());
    for over_iroh in answers.by_ref().take(asked.len()) {
        assert_eq!(over_iroh["error"]["message"], OWNER_ONLY, "{over_iroh}");
    }

    at_desk.request::<Value>(&may_take).unwrap();
    drop((answers, link, phone, at_desk));
    desk_up.stop();
}

/// What a device is comes from its own key, and from nobody else.
#[test_case(None ; "nothing")]
#[test_case(Some(8) ; "of_another_key")]
fn a_newcomer_that_did_not_sign_what_it_is_is_refused(signer: Option<u8>) {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let ticket = ticket(&mut at_desk);
    let newcomer = Actor::new(9);
    let link = newcomer.dial(&desk_up);
    let mut hello = hello(&newcomer, Some(copies::secret_of(&ticket)));
    hello["kind"] = json!(signer.map(|seed| Actor::new(seed).kind(false)));
    say(&link, &hello);
    assert_eq!(hear(&link)["type"], "hello");
    assert_eq!(hear(&link)["reason"], NO_KIND);
    assert_eq!(nodes(&mut at_desk).len(), 1);
    drop((link, newcomer, at_desk));
    desk_up.stop();
}

/// Whoever holds a code signs what it is, so the desk decides what the code is for when it makes it.
/// The other code of the invitation still works.
#[test_case(true ; "a_phone_with_the_code_of_a_machine")]
#[test_case(false ; "a_machine_with_the_code_of_a_phone")]
fn a_code_lets_in_only_what_it_was_made_for(is_phone: bool) {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let Invitation {
        ticket,
        phone_ticket,
        ..
    } = invitation(&mut at_desk);
    let (wrong, right, refusal) = if is_phone {
        (ticket, phone_ticket, MACHINE_TICKET)
    } else {
        (phone_ticket, ticket, PHONE_TICKET)
    };
    let newcomer = Actor::new(9);
    let link = newcomer.dial(&desk_up);
    let mut hello = hello(&newcomer, Some(copies::secret_of(&wrong)));
    hello["kind"] = json!(newcomer.kind(is_phone));
    say(&link, &hello);
    assert_eq!(hear(&link)["type"], "hello");
    assert_eq!(hear(&link)["reason"], refusal);
    assert_eq!(nodes(&mut at_desk).len(), 1);
    drop(link);

    let link = admit_with(&desk_up, &mut at_desk, &newcomer, is_phone, &right);
    let id = newcomer.node();
    let known = nodes(&mut at_desk);
    let newcomer_info = known.iter().find(|node| node.id == id).unwrap();
    assert_eq!(newcomer_info.client_only, is_phone);
    drop((link, newcomer, at_desk));
    desk_up.stop();
}

/// Wherever the newcomer is cut off, it gets in with the code that it used, and nobody else does.
#[test_case(0 ; "before its hello was answered")]
#[test_case(1 ; "before it was welcomed")]
#[test_case(2 ; "before it knew the directory")]
fn an_enrollment_that_broke_off_goes_on_with_the_same_code(heard: usize) {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let used = ticket(&mut at_desk);
    let newcomer = Actor::new(9);
    let link = newcomer.dial(&desk_up);
    say(&link, &hello(&newcomer, Some(copies::secret_of(&used))));
    for _ in 0..heard {
        hear(&link);
    }
    let id = newcomer.node();
    // By now the ticket is spent.
    wait_until(&mut at_desk, |client| {
        nodes(client).iter().any(|node| node.id == id)
    });
    link.streams.cut();
    drop(link);

    let again = |actor: &Actor| {
        let link = actor.dial(&desk_up);
        say(&link, &hello(actor, Some(copies::secret_of(&used))));
        assert_eq!(hear(&link)["type"], "hello");
        hear(&link)
    };
    let other = Actor::new(8);
    assert_eq!(again(&other)["reason"], BAD_SECRET);
    let welcome = again(&newcomer);
    assert_eq!(welcome["type"], "welcome", "{welcome}");
    assert_eq!(again(&other)["reason"], BAD_SECRET);
    assert_eq!(nodes(&mut at_desk).len(), 2);
    drop((newcomer, other, at_desk));
    desk_up.stop();
}

/// It signed both kinds, and the desk passes that on as it is, though it lets in no one new.
#[test]
fn a_machine_that_comes_again_as_a_phone_counts_as_one_everywhere() {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    join(&mut at_desk, &mut at_laptop);
    let newcomer = Actor::new(9);
    let id = newcomer.node();
    let is_phone = |client: &mut Client| {
        let known = nodes(client).into_iter().find(|node| node.id == id);
        known.map(|node| node.client_only)
    };
    let first = admit(&desk_up, &mut at_desk, &newcomer, false);
    wait_until(&mut at_laptop, |client| is_phone(client) == Some(false));
    first.streams.cut();
    drop(first);

    let again = admit(&desk_up, &mut at_desk, &newcomer, true);
    assert_eq!(is_phone(&mut at_desk), Some(true));
    wait_until(&mut at_laptop, |client| is_phone(client) == Some(true));
    drop((again, newcomer, at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

/// Only what is on the disk lets the issuer in the next time.
#[test_case(0, false ; "after the hello")]
#[test_case(1, true ; "after the welcome")]
#[test_case(2, true ; "after the directory")]
fn an_enrollment_is_reported_once_it_lasts(says: usize, enrolls: bool) {
    let laptop = Machine::new();
    let (laptop_up, mut at_laptop) = laptop.up();
    let issuer = Actor::new(9);
    let ticket = issuer.ticket();
    let (enrolled, mut at_laptop) = thread::scope(|scope| {
        let enrolling = scope.spawn(|| {
            let enrolled = enroll(&mut at_laptop, &ticket).map_err(|error| error.to_string());
            (enrolled, at_laptop)
        });
        let link = issuer.net.links().recv().unwrap();
        assert_eq!(hear(&link)["secret"], ACTOR_SECRET);
        say(&link, &hello(&issuer, None));
        assert_eq!(hear(&link)["type"], "welcome");
        let rest = [
            json!({ "type": "welcome" }),
            json!({ "type": "entries", "entries": [issuer.entry()] }),
        ];
        for line in &rest[..says] {
            say(&link, line);
        }
        if says == rest.len() {
            // Its answer to the digest of nobody comes after it has taken the entries.
            say(&link, &json!({ "type": "digest", "digest": [] }));
            while hear(&link)["type"] != "entries" {}
        } else if says > 0 {
            assert_eq!(hear(&link)["type"], "digest");
        }
        link.streams.cut();
        drop(link);
        enrolling.join().unwrap()
    });
    assert_eq!(enrolled.is_ok(), enrolls, "{enrolled:?}");
    let id = issuer.node();
    let knows = |client: &mut Client| nodes(client).iter().any(|node| node.id == id);
    assert_eq!(knows(&mut at_laptop), enrolls);
    drop(at_laptop);
    laptop_up.stop();
    let (laptop_up, mut at_laptop) = laptop.up();
    assert_eq!(knows(&mut at_laptop), enrolls);
    drop((at_laptop, issuer));
    laptop_up.stop();
}

/// Between the ticket and the end of the greeting.
#[test]
fn a_node_that_is_revoked_while_it_is_greeted_stays_out() {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let ticket = ticket(&mut at_desk);
    let secret = copies::secret_of(&ticket);
    let newcomer = Actor::new(9);
    let id = newcomer.node();
    let link = newcomer.dial(&desk_up);
    say(&link, &hello(&newcomer, Some(secret)));
    assert_eq!(hear(&link)["type"], "hello");
    assert_eq!(hear(&link)["type"], "welcome");
    wait_until(&mut at_desk, |client| {
        nodes(client).iter().any(|node| node.id == id)
    });
    revoke(&mut at_desk, &id);
    // The desk may have hung up already.
    let _ = link
        .outgoing
        .send(format!("{}\n", json!({ "type": "welcome" })));
    let heard: Vec<String> = link.incoming.iter().collect();
    assert!(heard.is_empty(), "{heard:?}");
    assert!(nodes(&mut at_desk).iter().all(|node| node.id != id));
    drop((link, newcomer, at_desk));
    desk_up.stop();
}

/// It wrote an entry about itself, and a trusted machine passed that on.
#[test]
fn a_stranger_that_a_trusted_node_speaks_of_is_not_let_in() {
    let desk = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let ticket = ticket(&mut at_desk);
    let secret = copies::secret_of(&ticket);
    let (member, stranger) = (Actor::new(9), Actor::new(8));
    let link = member.dial(&desk_up);
    for line in [
        hello(&member, Some(secret)),
        json!({ "type": "welcome" }),
        json!({ "type": "entries", "entries": [member.entry(), stranger.entry()] }),
        // The answer to this comes after the entries were taken.
        json!({ "type": "digest", "digest": [] }),
    ] {
        say(&link, &line);
    }
    while hear(&link)["type"] != "entries" {}
    let refused = stranger.dial(&desk_up);
    say(&refused, &hello(&stranger, None));
    assert_eq!(hear(&refused)["type"], "hello");
    assert_eq!(hear(&refused)["reason"], NOT_ENROLLED);
    let id = stranger.node();
    assert!(nodes(&mut at_desk).iter().all(|node| node.id != id));
    drop((link, refused, member, stranger, at_desk));
    desk_up.stop();
}

/// The tablet goes with the phone that let it in, so what the tablet did is part of the question.
#[test]
fn an_impact_covers_everybody_who_leaves() {
    let (desk, phone, tablet) = (Machine::new(), Machine::new(), Machine::new());
    let laptop = Machine::new();
    let (desk_up, mut at_desk) = desk.up();
    let (phone_up, mut at_phone) = phone.up();
    let (tablet_up, mut at_tablet) = tablet.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    join(&mut at_desk, &mut at_laptop);
    join(&mut at_desk, &mut at_phone);
    join(&mut at_phone, &mut at_tablet);
    let [phone_id, tablet_id, laptop_id] =
        [&at_phone, &at_tablet, &at_laptop].map(|client| client.welcome.node.clone());
    wait_until(&mut at_tablet, |client| nodes(client).len() == 4);
    revoke(&mut at_tablet, &laptop_id);
    wait_until(&mut at_desk, |client| {
        nodes(client).iter().all(|node| node.id != laptop_id)
    });
    let mut impact = |kept: &[&String]| -> RevocationImpact {
        let request = Request::RevocationImpactOf {
            node: phone_id.clone(),
            keep_nodes: kept.iter().map(|id| (*id).clone()).collect(),
            decline_revocations: Vec::new(),
        };
        at_desk.request(&request).unwrap()
    };
    let all = impact(&[]);
    assert_eq!(all.introduced, slice::from_ref(&tablet_id));
    assert_eq!(all.revoked, [laptop_id]);
    let kept = impact(&[&tablet_id]);
    assert_eq!(kept.introduced, [tablet_id]);
    assert!(kept.revoked.is_empty(), "{kept:?}");
    drop((at_desk, at_phone, at_tablet, at_laptop));
    for running in [desk_up, phone_up, tablet_up, laptop_up] {
        running.stop();
    }
}

/// Lets a phone in.
fn admit_phone(desk_up: &Running, at_desk: &mut Client, phone: &Actor) -> Link {
    admit(desk_up, at_desk, phone, true)
}

fn admit(desk_up: &Running, at_desk: &mut Client, actor: &Actor, is_phone: bool) -> Link {
    let Invitation {
        ticket,
        phone_ticket,
        ..
    } = invitation(at_desk);
    let ticket = if is_phone { phone_ticket } else { ticket };
    admit_with(desk_up, at_desk, actor, is_phone, &ticket)
}

fn admit_with(
    desk_up: &Running,
    at_desk: &mut Client,
    actor: &Actor,
    is_phone: bool,
    ticket: &str,
) -> Link {
    let link = actor.dial(desk_up);
    let mut hello = hello(actor, Some(copies::secret_of(ticket)));
    hello["kind"] = json!(actor.kind(is_phone));
    say(&link, &hello);
    say(&link, &json!({ "type": "welcome" }));
    assert_eq!(hear(&link)["type"], "hello");
    assert_eq!(hear(&link)["type"], "welcome");
    let id = actor.node();
    wait_until(at_desk, |client| sees_online(client, &id, true));
    link
}

fn hello_with(token: &str) -> Hello {
    Hello {
        protocol_version: PROTOCOL_VERSION,
        token: token.to_owned(),
        client: "phone".to_owned(),
        ignores_pushes: true,
    }
}

fn ask_over(link: &Link, request: &Request) -> Value {
    let answer = answer_over(link, request);
    assert_eq!(answer.get("error"), None);
    answer["result"].clone()
}

/// Asks a daemon as the page on a phone does.
fn answer_over(link: &Link, request: &Request) -> Value {
    let mut stream = link.streams.open().recv().unwrap().unwrap();
    let mut lines = vec![json!({ "type": "client" })];
    let request = json!(request);
    let calls = [
        (HELLO, json!(hello_with(""))),
        (
            request["method"].as_str().unwrap(),
            request["params"].clone(),
        ),
    ];
    for (id, (method, params)) in calls.into_iter().enumerate() {
        lines.push(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }));
    }
    for line in lines {
        stream
            .writer
            .write_all(format!("{line}\n").as_bytes())
            .unwrap();
    }
    let answers = BufReader::new(stream.reader).lines();
    let mut answers = answers.map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap());
    answers.find(|answer| answer["id"] == 1).unwrap()
}

/// Whoever stole one could otherwise shut out every machine for good.
#[test_case(true ; "a_phone")]
#[test_case(false ; "another_machine")]
fn nobody_revokes_over_the_network(is_phone: bool) {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    join(&mut at_desk, &mut at_laptop);
    let phone = Actor::new(9);
    let link = admit(&desk_up, &mut at_desk, &phone, is_phone);
    let laptop_id = at_laptop.welcome.node.clone();
    let revoke = Request::RevokeNode {
        node: laptop_id.clone(),
        keep_nodes: Vec::new(),
        decline_revocations: Vec::new(),
    };
    let refused = answer_over(&link, &revoke);
    assert_eq!(refused["error"]["message"], NOT_FROM_ELSEWHERE, "{refused}");
    assert!(sees_online(&mut at_desk, &laptop_id, true));
    drop((link, phone, at_desk, at_laptop));
    for running in [desk_up, laptop_up] {
        running.stop();
    }
}

fn brought_in_by(client: &mut Client, node: &str) -> Vec<String> {
    let request = Request::RevocationImpactOf {
        node: node.to_owned(),
        keep_nodes: Vec::new(),
        decline_revocations: Vec::new(),
    };
    let impact: RevocationImpact = client.request(&request).unwrap();
    impact.introduced
}

/// The desk made the tickets and signed for whoever used them, but it was the phone that asked.
#[test]
fn a_revoked_phone_takes_along_whoever_used_a_ticket_it_asked_for() {
    let (desk, laptop, tablet) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let (tablet_up, mut at_tablet) = tablet.up();
    let phone = Actor::new(9);
    let link = admit_phone(&desk_up, &mut at_desk, &phone);
    let invite = || -> String {
        let invitation = ask_over(&link, &Request::Invite {});
        let Invitation { ticket, .. } = serde_json::from_value(invitation).unwrap();
        ticket
    };
    let (used, open) = (invite(), invite());
    enroll(&mut at_laptop, &used).unwrap();
    let (phone_id, laptop_id) = (phone.node(), at_laptop.welcome.node.clone());
    assert_eq!(
        brought_in_by(&mut at_desk, &phone_id),
        slice::from_ref(&laptop_id)
    );

    revoke(&mut at_desk, &phone_id);
    assert_eq!(nodes(&mut at_desk).len(), 1);
    let desk_id = at_desk.welcome.node.clone();
    wait_until(&mut at_laptop, |client| {
        !sees_online(client, &desk_id, true)
    });
    let refused = enroll(&mut at_tablet, &open).unwrap_err().to_string();
    assert!(refused.contains(BAD_SECRET), "{refused}");
    enroll(&mut at_tablet, &ticket(&mut at_desk)).unwrap();
    drop((link, phone, at_desk, at_laptop, at_tablet));
    for running in [desk_up, laptop_up, tablet_up] {
        running.stop();
    }
}

/// The other way in: the phone has the desk use a ticket.
#[test]
fn a_revoked_phone_takes_along_whom_it_had_the_desk_enroll_with() {
    let (desk, other) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (other_up, mut at_other) = other.up();
    let phone = Actor::new(9);
    let link = admit_phone(&desk_up, &mut at_desk, &phone);
    let ticket = ticket(&mut at_other);
    ask_over(&link, &Request::Enroll { ticket });
    let (phone_id, other_id) = (phone.node(), at_other.welcome.node.clone());
    assert!(sees_online(&mut at_desk, &other_id, true));
    assert_eq!(brought_in_by(&mut at_desk, &phone_id), [other_id]);
    revoke(&mut at_desk, &phone_id);
    assert_eq!(nodes(&mut at_desk).len(), 1);
    drop((link, phone, at_desk, at_other));
    desk_up.stop();
    other_up.stop();
}

#[test]
fn a_stranger_learns_nothing() {
    let machine = Machine::new();
    let (running, mut client) = machine.up();
    let project = add(&mut client, &machine.folder("secret")).unwrap();
    let stranger = Net::start(ukai_net::Options {
        secret: [9; 32],
        relay: Relay::Off,
        discovery: false,
        local_discovery: false,
        bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
    })
    .unwrap();
    stranger.learn(running.address.clone());
    let link = stranger
        .dial(running.address.node())
        .recv()
        .unwrap()
        .unwrap();
    for line in [
        json!({ "type": "hello", "version": PEER_VERSION, "name": "x", "secret": null }),
        json!({ "type": "welcome" }),
        json!({ "type": "digest", "digest": [] }),
    ] {
        link.outgoing.send(format!("{line}\n")).unwrap();
    }
    let stream = link.streams.open().recv().unwrap();
    if let Ok(mut stream) = stream {
        let ask = json!({ "type": "remove", "project": project.id, "path": project.primary.path });
        let _ = stream.writer.write_all(format!("{ask}\n").as_bytes());
        assert!(stream.reader.read_to_end(&mut Vec::new()).is_err());
    }
    let heard: Vec<Value> = link
        .incoming
        .iter()
        .map(|line| serde_json::from_str(&line).unwrap())
        .collect();
    let kinds: Vec<&str> = heard
        .iter()
        .map(|message| message["type"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["hello", "refused"]);
    assert_eq!(heard[1]["reason"], NOT_ENROLLED);
    assert_eq!(nodes(&mut client).len(), 1);
    assert_eq!(projects(&mut client), [project]);
    drop((link, stranger, client));
    running.stop();
}

#[test]
fn nodes_that_share_a_member_find_each_other() {
    let (phone, desk, laptop) = (Machine::new(), Machine::new(), Machine::new());
    let (phone_up, mut at_phone) = phone.up();
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    join(&mut at_phone, &mut at_desk);
    join(&mut at_phone, &mut at_laptop);
    let project = add(&mut at_desk, &desk.folder("app")).unwrap();
    wait_until(&mut at_laptop, |client| {
        projects(client) == [project.clone()]
    });
    desk_up.learn.send(laptop_up.address.clone()).unwrap();
    let laptop_id = at_laptop.welcome.node.clone();
    wait_until(&mut at_desk, |client| sees_online(client, &laptop_id, true));
    drop(at_phone);
    phone_up.stop();
    let phone_gone = |client: &mut Client| nodes(client).iter().any(|node| !node.online);
    wait_until(&mut at_desk, phone_gone);
    assert_eq!(nodes(&mut at_desk).len(), 3, "an offline node stays listed");
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

#[test]
fn revoke_reaches_a_daemon_that_was_away() {
    let (desk, laptop, phone) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let (phone_up, mut at_phone) = phone.up();
    join(&mut at_desk, &mut at_laptop);
    join(&mut at_desk, &mut at_phone);
    let (desk_id, phone_id) = (at_desk.welcome.node.clone(), at_phone.welcome.node.clone());
    wait_until(&mut at_laptop, |client| nodes(client).len() == 3);
    drop(at_laptop);
    laptop_up.stop();

    revoke(&mut at_desk, &phone_id);
    assert!(nodes(&mut at_desk).iter().all(|node| node.id != phone_id));
    wait_until(&mut at_phone, |client| sees_online(client, &desk_id, false));
    let refused = enroll(&mut at_phone, &ticket(&mut at_desk)).unwrap_err();
    assert!(refused.to_string().contains(REVOKED), "{refused}");

    let (laptop_up, mut at_laptop) = laptop.up();
    assert!(nodes(&mut at_laptop).iter().any(|node| node.id == phone_id));
    laptop_up.learn.send(desk_up.address.clone()).unwrap();
    wait_until(&mut at_laptop, |client| {
        nodes(client).iter().all(|node| node.id != phone_id)
    });
    let refused = enroll(&mut at_phone, &ticket(&mut at_laptop)).unwrap_err();
    assert!(refused.to_string().contains(REVOKED), "{refused}");
    assert!(refused.to_string().contains(NEW_KEY), "{refused}");
    drop((at_desk, at_laptop, at_phone));
    for running in [desk_up, laptop_up, phone_up] {
        running.stop();
    }
}

/// Whoever a revoked node let in stays if the user says so, also for a machine that comes later.
/// The kept one trusts nobody but itself until it enrolls again: who threw out whom it came in
/// through might be a machine of the thief.
#[test]
fn revoke_spares_a_node_that_the_user_keeps() {
    let (desk, phone, tablet) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (phone_up, mut at_phone) = phone.up();
    let (tablet_up, mut at_tablet) = tablet.up();
    join(&mut at_desk, &mut at_phone);
    join(&mut at_phone, &mut at_tablet);
    let project = add(&mut at_phone, &phone.folder("kept")).unwrap();
    let (phone_id, tablet_id) = (
        at_phone.welcome.node.clone(),
        at_tablet.welcome.node.clone(),
    );
    wait_until(&mut at_desk, |client| {
        nodes(client).len() == 3 && !projects(client).is_empty()
    });
    at_desk
        .request::<Value>(&Request::RevokeNode {
            node: phone_id.clone(),
            keep_nodes: vec![tablet_id.clone()],
            decline_revocations: Vec::new(),
        })
        .unwrap();
    // It is not known here where the tablet is, as the phone had let it in.
    desk_up.learn.send(tablet_up.address.clone()).unwrap();
    let says_why = |client: &mut Client| {
        let this = nodes(client).into_iter().find(|node| node.this).unwrap();
        this.problem
    };
    wait_until(&mut at_tablet, |client| {
        says_why(client).as_deref() == Some(CUT_OFF)
    });
    assert_eq!(nodes(&mut at_tablet).len(), 1);
    let used = ticket(&mut at_desk);
    let secret = copies::secret_of(&used);
    let made_up = used.replacen(secret, &"0".repeat(secret.len()), 1);
    let refused = |client: &mut Client, ticket: &str| {
        let error = enroll(client, ticket).unwrap_err().to_string();
        assert!(error.contains(BAD_SECRET), "{error}");
    };
    refused(&mut at_tablet, &made_up);
    assert_eq!(says_why(&mut at_tablet).as_deref(), Some(CUT_OFF));
    enroll(&mut at_tablet, &used).unwrap();
    wait_until(&mut at_desk, |client| sees_online(client, &tablet_id, true));
    assert_eq!(says_why(&mut at_tablet), None);

    let laptop = Machine::new();
    let (laptop_up, mut at_laptop) = laptop.up();
    refused(&mut at_laptop, &used);
    join(&mut at_desk, &mut at_laptop);
    laptop_up.learn.send(tablet_up.address.clone()).unwrap();
    wait_until(&mut at_laptop, |client| {
        sees_online(client, &tablet_id, true)
    });
    assert_eq!(projects(&mut at_laptop), [project]);
    assert!(nodes(&mut at_laptop).iter().all(|node| node.id != phone_id));
    let refused = enroll(&mut at_phone, &ticket(&mut at_laptop)).unwrap_err();
    assert!(refused.to_string().contains(REVOKED), "{refused}");
    drop((at_desk, at_phone, at_tablet, at_laptop));
    for running in [desk_up, phone_up, tablet_up, laptop_up] {
        running.stop();
    }
}
