//! Threads on other machines: several daemons with stores, workers and providers of their own, which
//! reach each other over real links.

use std::path::Path;
use std::sync::atomic::AtomicBool;

use makima_protocol::method::{ANSWERED, COMMANDS_LIST, FILES_COMPLETE, JOURNAL_SAVED};
use makima_protocol::rpc::Message as Rpc;
use makima_protocol::rpc::RequestId;
use serde::de::DeserializeOwned;
use test_case::test_case;
use ukai_client::{Client as Ukai, ClientError, DaemonFile};
use ukai_net::test_support::TestRelay;
use ukai_protocol::{
    Ask, CONFIRM_CODE, CopyInfo, CopyPlan, Enrolled, Event, Hello, Invitation, Message, ModelInfo,
    NewThread as New, NodeInfo, PRIMARY_OFFLINE_CODE, PROTOCOL_VERSION as UKAI_VERSION, Placement,
    ProjectInfo, Push, Records, Refusal, Remedy, Request, Route, StartedThread, ThreadInfo as Info,
    ThreadState as State,
};

use ukai_daemon::{BROKEN_OFF, INTERRUPTED, NOT_STARTED, RECOVERY_PAUSE};

use super::follower::{LocalDoor, News, Thread};
use super::rc::{DaemonProcess, Halt};
use super::*;

const OF_USER: &str = r#""role":"user""#;
/// Messages with words that no prompt and no tool has.
const FIRST: &str = "what the desk said at dawn";
const SECOND: &str = "what the desk said at noon";
const THIRD: &str = "what the desk said at dusk";

#[path = "both.rs"]
mod both;
#[path = "phone.rs"]
mod phone;
#[path = "talks.rs"]
mod talks;
#[path = "tui.rs"]
mod tui;
#[path = "waiting.rs"]
mod waiting;
#[path = "web.rs"]
mod web;

/// How long it takes to notice that a node is gone, see `SILENCE_LIMIT_MS` in ukai-net.
const SILENCE: Duration = Duration::from_secs(15);
const TABLET: &str = "tablet";
/// How a daemon ends that the user did not let save, as a shell has it for Ctrl-C.
const CUT_SHORT: i32 = 130;
const QUESTION_TEXT: &str = "Which one?";

/// A machine with a daemon and a client of it.
struct Machine {
    home: Home,
    host: Host,
    cli: Ukai,
    node: String,
}

impl Machine {
    fn new() -> Self {
        Self::with(Home::new())
    }

    fn with(home: Home) -> Self {
        let host = Host::start(&home.place);
        Self::on(home, host)
    }

    fn on(home: Home, host: Host) -> Self {
        let cli = connect(&home.place, "test");
        let node = host.daemon.node();
        Self {
            home,
            host,
            cli,
            node,
        }
    }

    fn ask<T: DeserializeOwned>(&mut self, request: &Request) -> T {
        self.cli.request(request).unwrap()
    }

    fn try_ask<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, ClientError> {
        self.cli.request(request)
    }

    fn threads(&mut self) -> Vec<Info> {
        self.ask(&Request::ListThreads {})
    }

    fn thread(&mut self, id: &str) -> Option<Info> {
        self.threads().into_iter().find(|thread| thread.id == id)
    }

    fn wait_for<T>(&mut self, what: &str, mut check: impl FnMut(&mut Self) -> Option<T>) -> T {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            if let Some(found) = check(self) {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "waiting for {what}: {:#?}",
                self.threads()
            );
            thread::sleep(POLL);
        }
    }

    fn wait_state(&mut self, id: &str, what: &str, check: impl Fn(&Info) -> bool) -> Info {
        self.wait_for(what, |machine| machine.thread(id).filter(&check))
    }

    fn start(&mut self, new: New) -> Result<StartedThread, ClientError> {
        let thread = Box::new(new);
        self.try_ask(&Request::StartThread { thread })
    }

    /// Follows a thread through this machine's daemon.
    fn follow(&self, machine: &str, thread: &str, client: &str) -> Follower {
        let door = LocalDoor {
            state: self.home.place.state(),
            client: client.to_owned(),
            machine: machine.to_owned(),
            thread: thread.to_owned(),
        };
        Follower {
            thread: Thread::follow(thread, door).unwrap(),
            records: Vec::new(),
            saved: None,
            resumed: None,
        }
    }

    fn projects(&mut self) -> Vec<ProjectInfo> {
        self.ask(&Request::ListProjects {})
    }

    /// Makes the home's folder a project with one file.
    fn add_project(&mut self, name: &str) -> ProjectInfo {
        let folder = self.home.place.project();
        fs::write(folder.join("file"), "from the primary").unwrap();
        self.ask(&Request::AddProject {
            path: folder.to_string_lossy().into_owned(),
            name: Some(name.to_owned()),
        })
    }

    fn compose(&self, text: &str) {
        fs::write(self.home.place.ukai_config().join("ukai.luau"), text).unwrap();
    }

    fn stop(self) {
        drop(self.cli);
        self.host.stop();
    }
}

fn connect(place: &Place, name: &str) -> Ukai {
    let mut client = Ukai::connect(&place.state(), name).unwrap();
    client.wait_forever().unwrap();
    client
}

/// A client that shows pushes.
pub(super) fn screen(place: &Place) -> Ukai {
    let DaemonFile { port, token, .. } = ukai_client::find(&place.state()).unwrap();
    let hello = Hello {
        protocol_version: UKAI_VERSION,
        token,
        client: PHONE.to_owned(),
        ignores_pushes: false,
    };
    let client = Ukai::connect_with(port, &hello).unwrap();
    client.wait_at_most(HANG_GUARD).unwrap();
    client
}

/// `newcomer` joins `issuer`, and both see each other.
fn join(issuer: &mut Machine, newcomer: &mut Machine) -> Enrolled {
    let Invitation { ticket, .. } = issuer.ask(&Request::Invite {});
    let enrolled = newcomer.ask(&Request::Enroll { ticket });
    let (issuer_node, newcomer_node) = (issuer.node.clone(), newcomer.node.clone());
    issuer.wait_for("the newcomer", |one| {
        online(one, &newcomer_node).then_some(())
    });
    newcomer.wait_for("the issuer", |one| online(one, &issuer_node).then_some(()));
    enrolled
}

fn online(machine: &mut Machine, node: &str) -> bool {
    let nodes: Vec<NodeInfo> = machine.ask(&Request::ListNodes {});
    nodes.iter().any(|other| other.id == node && other.online)
}

fn pair() -> (Machine, Machine) {
    let (mut desk, mut laptop) = (Machine::new(), Machine::new());
    join(&mut desk, &mut laptop);
    (desk, laptop)
}

fn on(machine: &str) -> New {
    New {
        machine: Some(machine.to_owned()),
        ..New::default()
    }
}

/// A client library's view of a thread, with the journal as the client has it.
struct Follower {
    thread: Thread,
    records: Vec<Value>,
    /// The last record that is known to be stored.
    saved: Option<u64>,
    /// Where the last replay went on.
    resumed: Option<u64>,
}

impl Follower {
    fn next(&mut self, what: &str) -> News {
        let news = self.thread.news().recv_timeout(HANG_GUARD);
        let news = news.unwrap_or_else(|error| panic!("waiting for {what}: {error}"));
        match &news {
            News::Record(record) => self.records.push(record.clone()),
            News::Rewind { after_ord } => {
                self.resumed = *after_ord;
                if after_ord.is_none() {
                    self.records.clear();
                }
            }
            News::Message(Rpc::Notification(told)) if told.method == JOURNAL_SAVED => {
                self.saved = told.params["ord"].as_u64();
            }
            // A replay has stored records only.
            News::Ready => self.saved = self.last_ord(),
            _ => {}
        }
        news
    }

    fn last_ord(&self) -> Option<u64> {
        (self.records.len() as u64).checked_sub(1)
    }

    fn wait_ready(&mut self) {
        while !matches!(self.next("the channel"), News::Ready) {}
    }

    fn wait_lost(&mut self) {
        while !matches!(self.next("the link to break"), News::Lost) {}
    }

    /// Waits for a notification other than a record that has `text`.
    fn wait_text(&mut self, text: &str) {
        loop {
            if let News::Message(Rpc::Notification(told)) = self.next(text)
                && told.params.to_string().contains(text)
            {
                return;
            }
        }
    }

    /// The next request or notification with this method.
    fn wait_method(&mut self, wanted: &str) -> (Option<RequestId>, Value) {
        loop {
            match self.next(wanted) {
                News::Message(Rpc::Request(request)) if request.method == wanted => {
                    return (Some(request.id), request.params);
                }
                News::Message(Rpc::Notification(told)) if told.method == wanted => {
                    return (None, told.params);
                }
                _ => {}
            }
        }
    }

    fn wait_answer(&mut self, id: &RequestId) -> Value {
        loop {
            if let News::Message(Rpc::Response(response)) = self.next("an answer")
                && response.id.as_ref() == Some(id)
            {
                return response.into_result().unwrap();
            }
        }
    }

    fn wait_record(&mut self, text: &str) {
        while self.count(text) == 0 {
            self.next(text);
        }
    }

    fn count(&self, text: &str) -> usize {
        let with = self.records.iter();
        with.filter(|record| record.to_string().contains(text))
            .count()
    }

    /// Goes through what came without waiting for more.
    fn drain(&mut self) {
        while !self.thread.news().is_empty() {
            self.next("what is there");
        }
    }
}

fn allow(params: &Value) -> Value {
    let option = &params["options"][0]["optionId"];
    json!({ "outcome": { "outcome": "selected", "optionId": option } })
}

#[test]
fn pm_tui_remote() {
    let (mut desk, mut laptop) = pair();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let started = laptop.start(new).unwrap();
    assert_eq!(started.machine, desk.node);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(PROMPT));

    let id = started.thread.clone();
    let seen = laptop.wait_state(&id, "the working thread", |thread| {
        thread.state == State::Working
    });
    assert!(seen.online && seen.machine == desk.node && seen.project.is_none());
    assert!(Path::new(&seen.cwd).starts_with(desk.home.place.0.join("scratch")));
    let mut follower = laptop.follow(&desk.node, &id, PHONE);
    follower.wait_record(PROMPT);
    turn.finish(ANSWER);
    follower.wait_record(ANSWER);
    laptop.wait_state(&id, "the end of the turn", |thread| {
        thread.state == State::Idle
    });
    assert_eq!(laptop.thread(&id).unwrap().attached, 1);

    laptop.ask::<Value>(&Request::PromptThread {
        machine: desk.node.clone(),
        thread: id.clone(),
        text: "and now?".to_owned(),
    });
    desk.home.provider.next_turn().finish("later");
    follower.wait_record("later");
    drop(follower);
    laptop.wait_state(&id, "the client to leave", |thread| thread.attached == 0);

    laptop.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: id.clone(),
    });
    laptop.wait_state(&id, "the worker to leave", |thread| {
        thread.state == State::Resting
    });
    let read: Records = laptop.ask(&Request::ReadThread {
        machine: desk.node.clone(),
        thread: id.clone(),
        after_ord: None,
    });
    assert!(
        read.records
            .iter()
            .any(|(_, record)| record.contains(ANSWER))
    );
    laptop.ask::<Value>(&Request::DeleteThread {
        machine: desk.node.clone(),
        thread: id.clone(),
    });
    laptop.wait_for("the thread to go", |laptop| {
        laptop.thread(&id).is_none().then_some(())
    });
    assert!(desk.threads().is_empty());
    assert!(!Path::new(&seen.cwd).exists());
    desk.stop();
    laptop.stop();
}

/// It opens every session of the machine, and what a command prints goes to the provider.
#[test]
fn a_command_does_not_get_the_token_of_the_store() {
    let mut desk = Machine::new();
    desk.home.set_init(YOLO);
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    desk.start(new).unwrap();
    let look = json!({ "command": "echo token:${MAKIMA_STORAGE_TOKEN:-none}" });
    desk.home.provider.next_turn().call("bash", &look);
    let request = desk.home.provider.next_turn().request;
    assert!(request.contains("token:none"), "{request}");
    desk.stop();
}

#[test]
fn copy_and_run() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let laptop_node = laptop.node.clone();
    let new = |prompt: &str| New {
        machine: Some(laptop_node.clone()),
        project: Some(project.id.clone()),
        prompt: Some(prompt.to_owned()),
        ..New::default()
    };
    // One from each machine, at the same time.
    let (first, second) = (new("task-first"), new("task-second"));
    let mut other = connect(&laptop.home.place, TABLET);
    let started = thread::scope(|scope| {
        let first = scope.spawn(|| desk.start(first).unwrap());
        let thread = Box::new(second);
        let second: StartedThread = other.request(&Request::StartThread { thread }).unwrap();
        [first.join().unwrap(), second]
    });
    for started in &started {
        assert_eq!(started.machine, laptop.node);
        assert!(
            laptop.thread(&started.thread).is_some(),
            "it is there at once"
        );
    }
    let turns = [
        laptop.home.provider.next_turn(),
        laptop.home.provider.next_turn(),
    ];
    for prompt in ["task-first", "task-second"] {
        assert_eq!(
            turns
                .iter()
                .filter(|turn| turn.request.contains(prompt))
                .count(),
            1
        );
    }
    for turn in turns {
        turn.finish(ANSWER);
    }
    let copies = laptop.projects().remove(0).copies;
    let [copy] = copies.as_slice() else {
        panic!("{copies:?}");
    };
    assert_eq!(
        (&copy.place.machine, &copy.from),
        (&laptop.node, &desk.node)
    );
    let copied = fs::read_to_string(Path::new(&copy.place.path).join("file")).unwrap();
    assert_eq!(copied, "from the primary");
    assert_eq!(
        fs::read_dir(laptop.home.place.0.join("projects"))
            .unwrap()
            .count(),
        1
    );
    for started in &started {
        let thread = laptop.wait_state(&started.thread, "the thread to work", |thread| {
            thread.state == State::Idle
        });
        assert_eq!(thread.cwd, copy.place.path);
        assert_eq!(thread.project.as_ref(), Some(&project.id));
    }

    // The copy is used as it is, and the primary on its own machine.
    fs::write(Path::new(&copy.place.path).join("file"), "changed").unwrap();
    desk.start(new("task-third")).unwrap();
    laptop.home.provider.next_turn().finish(ANSWER);
    let kept = fs::read_to_string(Path::new(&copy.place.path).join("file")).unwrap();
    assert_eq!(kept, "changed");
    let mut at_primary = new("task-fourth");
    at_primary.machine = None;
    let started = laptop.start(at_primary).unwrap();
    assert_eq!(started.machine, desk.node, "routing prefers the primary");
    desk.home.provider.next_turn().finish(ANSWER);
    let thread = desk.thread(&started.thread).unwrap();
    assert_eq!(Path::new(&thread.cwd), desk.home.place.project());
    desk.stop();
    laptop.stop();
}

/// The program itself, with folders and addresses that the user chose.
#[test]
fn a_daemon_does_what_its_flags_say() {
    const PAGE: &str = "https://phone.example/ukai/";
    let mut desk = Machine::new();
    let project = desk.add_project("app");
    let home = Home::new();
    let (projects, relay) = (home.place.0.join("my copies"), TestRelay::start());
    let mut daemon = home
        .command()
        .args(["ukai", "daemon", "--listen=127.0.0.1:0", "--web=off"])
        .args(["--no-discovery", "--no-local-discovery", "--relay"])
        .arg(relay.url())
        .arg("--phone-page")
        .arg(PAGE)
        .arg("--projects-dir")
        .arg(&projects)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = BufReader::new(daemon.stderr.take().unwrap()).lines();
    assert!(said.any(|line| line.unwrap().contains("ready")));
    // Whatever else it says must not fill the pipe.
    let reads = thread::spawn(move || said.for_each(drop));
    let mut client = connect(&home.place, "test");

    let invitation: Invitation = client.request(&Request::Invite {}).unwrap();
    let url = invitation.url.unwrap();
    assert_eq!(url, format!("{PAGE}#{}", invitation.ticket));
    assert!(url.contains(&relay.url()), "{url}");

    let Invitation { ticket, .. } = desk.ask(&Request::Invite {});
    let _: Enrolled = client.request(&Request::Enroll { ticket }).unwrap();
    poll_until("the project", || {
        let known: Vec<ProjectInfo> = client.request(&Request::ListProjects {}).unwrap();
        !known.is_empty()
    });
    let thread = Box::new(New {
        prompt: Some(PROMPT.to_owned()),
        project: Some(project.id),
        ..on(&client.welcome.node)
    });
    let _: StartedThread = client.request(&Request::StartThread { thread }).unwrap();
    home.provider.next_turn().finish(ANSWER);
    let known: Vec<ProjectInfo> = client.request(&Request::ListProjects {}).unwrap();
    let copy = Path::new(&known[0].copies[0].place.path);
    assert!(copy.starts_with(&projects), "{}", copy.display());

    drop(client);
    signal(daemon.id(), libc::SIGTERM);
    assert!(daemon.wait().unwrap().success());
    reads.join().unwrap();
    desk.stop();
}

#[test]
fn transfer_guards() {
    let (mut desk, mut laptop) = pair();
    let mut tablet = Machine::new();
    join(&mut desk, &mut tablet);
    let mut bare = Machine::with(Home::without_provider());
    join(&mut desk, &mut bare);
    let project = desk.add_project("app");
    let new = |machine: &Machine| New {
        machine: Some(machine.node.clone()),
        project: Some(project.id.clone()),
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    for machine in [&mut laptop, &mut tablet, &mut bare] {
        machine.wait_for("the project", |machine| {
            (!machine.projects().is_empty()).then_some(())
        });
    }
    let refused = desk.start(new(&bare)).unwrap_err().to_string();
    assert!(refused.starts_with(NO_PROVIDER), "{refused}");
    assert!(
        bare.projects()[0].copies.is_empty(),
        "nothing was copied for that"
    );

    laptop.compose("return { configure = { ['transfer-policy'] = { confirm_above_bytes = 1 } } }");
    laptop.ask::<Value>(&Request::ReloadPlugins {});
    let Err(ClientError::Daemon(asked)) = desk.start(new(&laptop)) else {
        panic!("nobody was asked");
    };
    assert_eq!(asked.code, CONFIRM_CODE);
    let plan: CopyPlan = serde_json::from_value(asked.data.unwrap()).unwrap();
    assert_eq!((plan.files, &plan.from), (1, &desk.node));
    assert!(plan.confirm.is_some() && laptop.threads().is_empty());
    let mut confirmed = new(&laptop);
    confirmed.confirmed = true;
    desk.start(confirmed).unwrap();
    laptop.home.provider.next_turn().finish(ANSWER);

    tablet.wait_for("the copy", |tablet| {
        (!tablet.projects()[0].copies.is_empty()).then_some(())
    });
    let desk_node = desk.node.clone();
    desk.stop();
    tablet.wait_for("the desk to leave", |tablet| {
        (!online(tablet, &desk_node)).then_some(())
    });
    let Err(ClientError::Daemon(offline)) = tablet.start(new(&tablet)) else {
        panic!("the primary is offline");
    };
    assert_eq!(offline.code, PRIMARY_OFFLINE_CODE);
    let copies: Vec<CopyInfo> = serde_json::from_value(offline.data.unwrap()).unwrap();
    assert_eq!(copies[0].place.machine, laptop.node);
    let (tablet_node, laptop_node) = (tablet.node.clone(), laptop.node.clone());
    // Nobody looks up addresses in tests.
    tablet.host.daemon.learn(laptop.host.daemon.address());
    tablet.wait_for("the other copy's machine", |tablet| {
        online(tablet, &laptop_node).then_some(())
    });
    let mut from_copy = new(&tablet);
    from_copy.from = Some(laptop_node.clone());
    tablet.start(from_copy).unwrap();
    tablet.home.provider.next_turn().finish(ANSWER);
    let copies = tablet.projects().remove(0).copies;
    assert!(
        copies
            .iter()
            .any(|copy| copy.place.machine == tablet_node && copy.from == laptop_node)
    );
    for machine in [laptop, tablet, bare] {
        machine.stop();
    }
}

#[test]
fn project_lifecycle() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    let id = project.id.clone();
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let new = New {
        machine: Some(laptop.node.clone()),
        project: Some(id.clone()),
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    let started = desk.start(new.clone()).unwrap();
    let turn = laptop.home.provider.next_turn();
    let copy = laptop.projects()[0].copies[0].place.path.clone();
    let remove = Request::RemoveCopy {
        project: id.clone(),
        machine: laptop.node.clone(),
        path: copy.clone(),
    };
    let refused = laptop.try_ask::<Value>(&remove).unwrap_err().to_string();
    assert!(refused.contains("is at work in"), "{refused}");
    turn.finish(ANSWER);
    laptop.wait_state(&started.thread, "the turn to end", |thread| {
        thread.state == State::Idle
    });
    laptop.ask::<Value>(&Request::StopThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
    });
    fs::remove_dir_all(&copy).unwrap();

    let laptop_node = laptop.node.clone();
    desk.wait_for("the missing copy", |desk| {
        (desk.projects()[0].missing == [laptop_node.clone()]).then_some(())
    });
    let prompt = Request::PromptThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
        text: "still there?".to_owned(),
    };
    let refused = desk.try_ask::<Value>(&prompt).unwrap_err().to_string();
    assert!(refused.contains(&copy), "{refused}");
    let gone = desk.thread(&started.thread).unwrap();
    assert!(gone.folder_missing);
    let projects = desk.projects();
    assert_eq!(
        gone.remedy(&projects),
        Some(Remedy::CopyAgain(&projects[0]))
    );
    let read: Records = desk.ask(&Request::ReadThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
        after_ord: None,
    });
    assert!(
        read.records
            .iter()
            .any(|(_, record)| record.contains(ANSWER))
    );
    // Copied again, into the same place, so that the thread works again.
    desk.start(new).unwrap();
    laptop.home.provider.next_turn().finish(ANSWER);
    desk.ask::<Value>(&prompt);
    laptop.home.provider.next_turn().finish(ANSWER);

    let at_home = New {
        project: Some(id.clone()),
        prompt: Some(PROMPT.to_owned()),
        ..on(&desk.node)
    };
    let at_home = laptop.start(at_home).unwrap().thread;
    desk.home.provider.next_turn().finish(ANSWER);
    desk.wait_state(&at_home, "the turn to end", |thread| {
        thread.state == State::Idle
    });
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: at_home.clone(),
    });
    let moved = desk.home.place.0.join("moved");
    fs::rename(desk.home.place.project(), &moved).unwrap();
    fs::create_dir_all(desk.home.place.0.join("elsewhere")).unwrap();
    let desk_node = desk.node.clone();
    laptop.wait_for("the missing primary", |laptop| {
        laptop.projects()[0]
            .missing
            .contains(&desk_node)
            .then_some(())
    });
    let on_desk = New {
        project: Some(id.clone()),
        ..on(&desk.node)
    };
    let refused = laptop.start(on_desk.clone()).unwrap_err().to_string();
    assert!(refused.contains("Relocate"), "{refused}");
    let relocated: ProjectInfo = laptop.ask(&Request::RelocatePrimary {
        project: id.clone(),
        path: moved.to_string_lossy().into_owned(),
    });
    assert_eq!(Path::new(&relocated.primary.path), moved);
    // The thread that began in the old folder goes on in the new one.
    assert!(!desk.thread(&at_home).unwrap().folder_missing);
    desk.ask::<Value>(&Request::PromptThread {
        machine: desk.node.clone(),
        thread: at_home.clone(),
        text: "where are you?".to_owned(),
    });
    let mut follower = desk.follow(&desk.node, &at_home, "desk");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(ANSWER));
    turn.call("bash", &json!({ "command": "echo now in $PWD" }));
    let (asked, params) = follower.wait_method(PERMISSION);
    let answer = allow(&params);
    follower.thread.answer(asked.unwrap(), &answer).unwrap();
    let turn = desk.home.provider.next_turn();
    let told = format!("now in {}", moved.display());
    assert!(turn.request.contains(&told), "{}", turn.request);
    turn.finish(ANSWER);
    laptop.start(on_desk).unwrap();

    let promoted: ProjectInfo = desk.ask(&Request::MakePrimary {
        project: id.clone(),
        machine: laptop.node.clone(),
    });
    assert_eq!(promoted.primary.path, copy);
    laptop.wait_for("the new primary", |laptop| {
        (laptop.projects()[0].primary.path == copy).then_some(())
    });
    laptop.ask::<Value>(&Request::RemoveCopy {
        project: id.clone(),
        machine: desk.node.clone(),
        path: moved.to_string_lossy().into_owned(),
    });
    assert!(moved.join("file").exists(), "the user added that folder");
    desk.wait_for("the copy to go", |desk| {
        desk.projects()[0].copies.is_empty().then_some(())
    });
    desk.ask::<Value>(&Request::RemoveProject { project: id });
    assert!(Path::new(&copy).is_dir());
    desk.stop();
    laptop.stop();
}

#[test]
fn routing() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("my app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let route = |machine: &mut Machine, message: Message| -> Result<Route, ClientError> {
        let message = Box::new(message);
        machine.try_ask(&Request::RouteMessage { message })
    };
    let text = |text: &str| Message {
        text: text.to_owned(),
        ..Message::default()
    };
    let plain = route(&mut laptop, text("hello")).unwrap();
    assert_eq!((plain.project, plain.machine), (None, laptop.node.clone()));

    let of_project = route(&mut laptop, text("@project:\"my app\" fix it")).unwrap();
    assert_eq!(of_project.text, "fix it");
    assert_eq!(of_project.project.as_ref(), Some(&project.id));
    assert_eq!(of_project.machine, desk.node, "the primary");
    assert!(!of_project.machine_chosen && of_project.warning.is_none());
    let nodes = (desk.node.clone(), laptop.node.clone());
    let places = |route: &Route| {
        let place = |node: &str| {
            let choice = route.machines.iter().find(|choice| choice.machine == node);
            choice.unwrap().place
        };
        (place(&nodes.0), place(&nodes.1))
    };
    assert_eq!(
        places(&of_project),
        (Placement::Primary, Placement::WillCopy)
    );

    let mention = format!("@node:{} @project:{} go", laptop.node, project.id);
    let chosen = route(&mut laptop, text(&mention)).unwrap();
    assert_eq!((&chosen.text[..], &chosen.machine), ("go", &laptop.node));
    assert!(chosen.machine_chosen);
    // The user picked the machine before the project.
    let kept = Message {
        machine: Some(laptop.node.clone()),
        machine_chosen: true,
        ..text("@project:\"my app\" x")
    };
    assert_eq!(route(&mut laptop, kept).unwrap().machine, laptop.node);
    let unknown = route(&mut laptop, text("@project:nothing x")).unwrap_err();
    assert!(unknown.to_string().contains("'nothing'"));

    let desk_node = desk.node.clone();
    let on_desk = mention.replace(&laptop.node, &desk_node);
    desk.host.daemon.set_reachable(false);
    laptop.wait_for("the desk to leave", |laptop| {
        (!online(laptop, &desk_node)).then_some(())
    });
    let offline = route(&mut laptop, text(&on_desk)).unwrap();
    assert!(offline.warning.is_none(), "it was chosen");
    let suggested = route(&mut laptop, text("@project:\"my app\" x")).unwrap();
    assert!(suggested.warning.unwrap().contains("offline"));
    assert_eq!(places(&offline).0, Placement::Offline);
    desk.stop();
    laptop.stop();
}

#[test]
fn models_of_another_machine() {
    let (desk, mut laptop) = pair();
    let list = |machine: &str| Request::ListModels {
        machine: Some(machine.to_owned()),
        refresh: false,
    };
    let models: Vec<ModelInfo> = laptop.ask(&list(&desk.node));
    assert!(models.iter().any(|model| model.id == "mock/slow"));
    assert!(laptop.threads().is_empty());
    let nobody = laptop.try_ask::<Value>(&list("nobody")).unwrap_err();
    assert!(nobody.to_string().contains("nobody"));
    desk.stop();
    laptop.stop();
}

/// Its user meant it to stop. A worker that starts later, for whoever looks, does not go on with it.
#[test_case(false ; "that_runs")]
#[test_case(true ; "that_a_crash_cut_off")]
fn a_stopped_turn_does_not_go_on(is_crashed: bool) {
    let mut desk = Machine::new();
    let (id, turn) = desk.host.asking(&desk.home);
    if is_crashed {
        // It goes on by itself once, and not a second time so soon.
        desk.host.crash(&id, &turn);
        let again = desk.home.provider.next_turn();
        desk.host.crash(&id, &again);
    }
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: id.clone(),
    });
    let near = desk.follow(&desk.node, &id, "desk");
    desk.host.wait_idle(&id);
    desk.host.prompt(&id, "and now?");
    let next = desk.home.provider.next_turn();
    assert!(next.request.contains("and now?"), "it went on by itself");
    assert!(next.request.contains(PROMPT), "it is still known");
    next.finish(ANSWER);
    desk.host.wait_idle(&id);
    drop(near);
    // Only that one was stopped.
    desk.host.prompt(&id, "one more");
    let turn = desk.home.provider.next_turn();
    desk.host.pass(RECOVERY_PAUSE);
    desk.host.crash(&id, &turn);
    desk.home.provider.next_turn().finish(ANSWER);
    desk.host.wait_idle(&id);
    desk.stop();
}

#[test]
fn a_subagent_goes_on_too_after_a_crash() {
    const LOOK: &str = "look into it";
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    turn.call(
        "task_spawn",
        &json!({ "description": "a look", "prompt": LOOK }),
    );
    let both = || [home.provider.next_turn(), home.provider.next_turn()];
    let before = both();
    host.crash(&session, &before[0]);
    let after = both();
    // The main agent knows the prompt too, from its call.
    let is_main = |turn: &Turn| turn.request.contains(PROMPT);
    assert_eq!(after.iter().filter(|turn| is_main(turn)).count(), 1);
    for turn in after {
        turn.finish(ANSWER);
    }
    // The main agent hears of what the other one found, in a turn that the daemon knows of
    // before the provider does.
    poll_until("the end of all turns", || {
        while home.provider.has_turn() {
            home.provider.next_turn().finish(ANSWER);
        }
        matches!(
            host.info(&session).state,
            ThreadState::Running { working: false, .. }
        )
    });
    host.stop();
}

/// The end of the conversation is in the worker alone.
#[test]
fn a_thread_that_is_not_saved_keeps_its_worker_and_says_so_when_it_is_stopped() {
    let home = Home::new();
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let kept = Arc::clone(&store);
    let host = Host::start_on(kept, &home.place, NetworkAccess::Host, Relay::Off, None);
    let (session, turn) = host.asking(&home);
    let phone = host.attach(&session);
    phone.wait_for_record(PROMPT);
    store.fail_saving(ANSWER, true).unwrap();
    turn.finish(ANSWER);
    host.wait_idle(&session);
    let pid = host.pid(&session);
    phone.wait_for("why it is not saved", |message| {
        message["params"]["save_error"].is_string()
    });
    drop(phone);
    for _ in 0..5 {
        host.pass(IDLE_LIMIT);
        let looked = host.threads.changed();
        let _ = looked.wait_timeout(OFTEN * 4);
    }
    assert_eq!(host.pid(&session), pid, "what it did not save is gone");

    let mut stop = home.command();
    stop.args(["ukai", "thread", "stop", &session]);
    let stopped = stop.output().unwrap();
    let told = String::from_utf8(stopped.stderr).unwrap();
    assert!(
        !stopped.status.success() && told.contains("not saved"),
        "{told}"
    );
    host.wait_for(
        &session,
        "why its end is missing",
        |state| matches!(state, ThreadState::Failed { reason } if reason.contains("not saved")),
    );
    store.fail_saving(ANSWER, false).unwrap();
    host.stop();
}

/// A question or a permission reaches clients of both machines, and is waited for without any.
#[test]
fn fan_out() {
    let (mut desk, mut laptop) = pair();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let id = laptop.start(new).unwrap().thread;
    desk.home
        .provider
        .next_turn()
        .call("bash", &json!({ "command": "true" }));
    laptop.wait_state(&id, "the permission", |thread| {
        thread.state
            == State::Waiting {
                on: Ask::Permission,
            }
    });
    // Nobody follows the thread, so the clients of both machines are pushed to.
    for machine in [&mut desk, &mut laptop] {
        let Push { title, thread, .. } = next_push(&mut screen(&machine.home.place));
        assert!(title.contains("permission"), "{title}");
        assert_eq!(thread.unwrap().thread, id);
    }

    let mut near = desk.follow(&desk.node, &id, "desk");
    let mut far = laptop.follow(&desk.node, &id, PHONE);
    let (_, _) = near.wait_method(PERMISSION);
    let (asked, params) = far.wait_method(PERMISSION);
    far.thread.answer(asked.unwrap(), &allow(&params)).unwrap();
    let (_, answered) = near.wait_method(ANSWERED);
    assert_eq!(answered["client"], PHONE);
    let turn = desk.home.provider.next_turn();
    laptop.wait_state(&id, "the turn to go on", |thread| {
        thread.state == State::Working
    });

    let question = a_question();
    turn.call("question", &question);
    let (asked, _) = near.wait_method(QUESTION);
    far.wait_method(QUESTION);
    laptop.wait_state(&id, "the question", |thread| {
        thread.state == State::Waiting { on: Ask::Question }
    });
    let answer = json!({ "answer": { "answers": [["left"]] } });
    near.thread.answer(asked.unwrap(), &answer).unwrap();
    let (_, answered) = far.wait_method(ANSWERED);
    assert_eq!(answered["client"], "desk");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("left"));
    turn.finish(ANSWER);
    desk.stop();
    laptop.stop();
}

pub(super) fn a_question() -> Value {
    json!({ "questions": [{
        "question": QUESTION_TEXT,
        "header": "Pick",
        "options": [
            { "label": "left", "description": "the left one" },
            { "label": "right", "description": "the right one" },
        ],
    }] })
}

pub(super) fn next_push(client: &mut Ukai) -> Push {
    loop {
        if let Event::Push(push) = client.next_event().unwrap() {
            return push;
        }
    }
}

/// The newest push of a thread waits for the next client that shows it, whoever else connects.
#[test]
fn a_push_waits_for_a_client() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut command = connect(&home.place, "test");
    let (session, turn) = host.asking(&home);
    turn.finish(ANSWER);
    host.wait_idle(&session);
    host.prompt(&session, PROMPT);
    let turn = home.provider.next_turn();
    turn.call("bash", &json!({ "command": "true" }));
    let asks = |thread: &Info| {
        thread.state
            == State::Waiting {
                on: Ask::Permission,
            }
    };
    let list = Request::ListThreads {};
    while !command
        .request::<Vec<Info>>(&list)
        .unwrap()
        .iter()
        .any(asks)
    {
        command.next_event().unwrap();
    }
    drop(connect(&home.place, "test"));
    let mut client = screen(&home.place);
    // The one about the end of the first turn may still be there.
    let push = loop {
        let push = next_push(&mut client);
        if push.title.contains("permission") {
            break push;
        }
    };
    assert_eq!(push.thread.unwrap().thread, session);
    host.stop();
}

const COUNTER: &str = "
local plugin = require '@ukai-plugin'
local commands = require '@ukai-contracts/commands'
local directory = require '@ukai-contracts/directory'
local nodes = require '@ukai-contracts/nodes'
local notify = require '@ukai-contracts/notify'
local threads = require '@ukai-contracts/threads'
return plugin.consumer<<unknown>> {
  name = 'counter',
  requires = { commands, directory, nodes, notify, threads },
  init = function(context)
    local calls, heard = 0, {}
    local function hear(what)
      table.insert(heard, what)
    end
    context:require(directory):subscribe(context.owner, function() hear 'directory' end)
    context:require(nodes):subscribe(context.owner, function(event)
      hear((event.node.online and 'online ' or 'offline ') .. event.node.id)
    end)
    context:require(threads):subscribe(context.owner, function(event)
      hear(event.kind .. ' ' .. event.thread.machine)
    end)
    context:require(notify):subscribe(context.owner, function(warning) hear(warning.text) end)
    context:require(commands):register(context.owner, {
      name = 'count', description = 'Counts its calls',
      run = function()
        calls += 1
        return calls .. ' ' .. table.concat(heard, ', ')
      end,
    })
  end,
}";
const COUNTED: &str = "return {
  add = { { id = 'counter', package = 'counter' } },
  grants = { counter = {
    'ukai/commands', 'ukai/directory', 'ukai/nodes', 'ukai/notify', 'ukai/threads',
  } },
}";

fn with_counter() -> Machine {
    let home = Home::new();
    fs::create_dir_all(home.place.ukai_config().join("plugins")).unwrap();
    fs::write(
        home.place.ukai_config().join("plugins/counter.luau"),
        COUNTER,
    )
    .unwrap();
    fs::write(home.place.ukai_config().join("ukai.luau"), COUNTED).unwrap();
    Machine::with(home)
}

/// How often the plugin was asked since it started, and what it heard.
fn count(machine: &mut Machine) -> (usize, String) {
    let shown: String = machine.ask(&Request::RunCommand {
        name: "count".to_owned(),
        arguments: String::new(),
    });
    let (calls, heard) = shown.split_once(' ').unwrap();
    (calls.parse().unwrap(), heard.to_owned())
}

/// A link that breaks in the middle of a turn, twice, loses nothing and restarts no plugin.
#[test]
fn offline_replay() {
    let (mut desk, mut laptop) = (Machine::new(), with_counter());
    join(&mut desk, &mut laptop);
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let id = laptop.start(new).unwrap().thread;
    let mut turn = desk.home.provider.next_turn();
    let mut follower = laptop.follow(&desk.node, &id, PHONE);
    follower.wait_ready();
    let mut asked = 0;
    for round in ["one", "two"] {
        let (before, _) = count(&mut laptop);
        assert_eq!(before, asked + 1);
        desk.host.daemon.set_reachable(false);
        follower.wait_lost();
        let grey = laptop.wait_state(&id, "the thread to grey out", |thread| !thread.online);
        assert_eq!(grey.machine, desk.node);
        let refused = laptop.try_ask::<Value>(&Request::PromptThread {
            machine: desk.node.clone(),
            thread: id.clone(),
            text: PROMPT.to_owned(),
        });
        assert!(refused.unwrap_err().to_string().contains("offline"));

        // The turn goes on without the link.
        turn.finish(&format!("said in {round}"));
        desk.host.wait_idle(&id);
        desk.host.prompt(&id, &format!("asked in {round}"));
        turn = desk.home.provider.next_turn();

        desk.host.daemon.set_reachable(true);
        follower.wait_ready();
        laptop.wait_state(&id, "the thread to come back", |thread| thread.online);
        for text in [format!("said in {round}"), format!("asked in {round}")] {
            follower.wait_record(&text);
        }
        asked = count(&mut laptop).0;
        assert_eq!(asked, before + 1, "the plugin was started again");
    }
    turn.finish("the end");
    follower.wait_record("the end");
    follower.drain();
    let mut fresh = laptop.follow(&desk.node, &id, TABLET);
    fresh.wait_ready();
    fresh.drain();
    while follower.records.len() < fresh.records.len() {
        follower.next("the last records");
    }
    // The writer numbers a record when it stores it, so a live one has no number yet.
    let said = |follower: &Follower| -> Vec<Value> {
        let mut records = follower.records.clone();
        for record in &mut records {
            record.as_object_mut().unwrap().remove("seq");
        }
        records
    };
    assert_eq!(said(&follower), said(&fresh));
    for text in [
        PROMPT,
        "said in one",
        "asked in one",
        "said in two",
        "asked in two",
        "the end",
    ] {
        assert!(fresh.count(text) > 0, "{text}");
        assert_eq!(follower.count(text), fresh.count(text), "{text}");
    }

    let finished = format!("finished {}", desk.node);
    laptop.wait_for("the news of the last turn", |laptop| {
        count(laptop).1.contains(&finished).then_some(())
    });
    // Once everything is stored, a replay goes on where it was cut off. An agent is idle a moment
    // before the end of its turn is in the journal, so that may come just before the link breaks.
    // Without word that it is stored, the replay starts over.
    desk.host.wait_idle(&id);
    loop {
        while follower.saved != follower.last_ord() {
            follower.next("the journal to be stored");
        }
        desk.host.daemon.set_reachable(false);
        follower.wait_lost();
        let cut_off = follower
            .saved
            .filter(|ord| Some(*ord) == follower.last_ord());
        desk.host.daemon.set_reachable(true);
        follower.wait_ready();
        assert_eq!(follower.resumed, cut_off);
        if cut_off.is_some() {
            break;
        }
    }
    follower.drain();
    // The last turn may have ended for one of them only.
    while fresh.records.len() < follower.records.len() {
        fresh.next("the records that the other client has");
    }
    while follower.records.len() < fresh.records.len() {
        follower.next("the records that the other client has");
    }
    assert_eq!(said(&follower), said(&fresh));

    let (_, heard) = count(&mut laptop);
    for wanted in [
        "directory".to_owned(),
        format!("online {}", desk.node),
        format!("offline {}", desk.node),
    ] {
        assert!(heard.contains(&wanted), "{wanted}: {heard}");
    }
    desk.stop();
    laptop.stop();
}

#[test]
fn plugins_hear_of_permissions_and_questions_elsewhere() {
    let (mut desk, mut laptop) = (Machine::new(), with_counter());
    join(&mut desk, &mut laptop);
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    laptop.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    let desk_node = desk.node.clone();
    let mut heard = |kind: &str| {
        let wanted = format!("{kind} {desk_node}");
        laptop.wait_for(kind, |laptop| {
            count(laptop).1.contains(&wanted).then_some(())
        });
    };
    turn.call("bash", &json!({ "command": "true" }));
    heard("permission");
    let id = desk.threads()[0].id.clone();
    let mut near = desk.follow(&desk.node, &id, "desk");
    let (asked, params) = near.wait_method(PERMISSION);

    // The question begins while nobody can tell the laptop.
    desk.host.daemon.set_reachable(false);
    near.thread.answer(asked.unwrap(), &allow(&params)).unwrap();
    let turn = desk.home.provider.next_turn();
    turn.call("question", &a_question());
    desk.wait_state(&id, "the question", |thread| {
        thread.state == State::Waiting { on: Ask::Question }
    });
    desk.host.daemon.set_reachable(true);
    heard("question");
    drop(near);
    desk.stop();
    laptop.stop();
}

/// The daemon stops serving a client while the worker that this client asked for starts. The worker
/// has the session by then, so it must not get lost.
#[test]
fn a_worker_that_starts_for_a_client_that_leaves_is_kept() {
    let (mut desk, mut laptop) = (Machine::new(), Machine::new());
    let token = join(&mut desk, &mut laptop).device_token.unwrap();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let thread = desk.start(new).unwrap().thread;
    desk.home.provider.next_turn().finish(ANSWER);
    desk.host.wait_idle(&thread);
    let Machine {
        home,
        host,
        cli,
        node,
    } = desk;
    drop(cli);
    host.stop();

    let halt = Halt::at(&home, "owning");
    let _daemon = DaemonProcess::start(&home.place, Some(&halt));
    let hello = Hello {
        protocol_version: UKAI_VERSION,
        token,
        client: TABLET.to_owned(),
        ignores_pushes: true,
    };
    let port = ukai_client::find(&home.place.state()).unwrap().port;
    let mut device = Ukai::connect_with(port, &hello).unwrap();
    let open = Request::OpenThread {
        machine: node.clone(),
        thread: thread.clone(),
        worker_protocol: PROTOCOL_VERSION,
    };
    device.send_request(&open).unwrap();
    device.wait_at_most(HANG_GUARD).unwrap();
    halt.wait();
    let mut owner = connect(&home.place, "owner");
    owner
        .request::<Value>(&Request::RevokeNode {
            node: laptop.node.clone(),
            keep_nodes: Vec::new(),
            decline_revocations: Vec::new(),
        })
        .unwrap();
    let over = loop {
        if let Err(over) = device.next_event() {
            break over;
        }
    };
    assert!(matches!(over, ClientError::Closed), "{over}");
    halt.go_on();

    let opened = owner.open(&node, &thread);
    assert!(opened.is_ok(), "{}", opened.err().unwrap());
    laptop.stop();
}

/// The worker has the session by then, and the daemon did not write down yet that it is a thread.
#[test]
fn a_thread_whose_start_was_cut_off_starts_under_the_next_daemon() {
    let home = Home::new();
    let halt = Halt::at(&home, "owning");
    let mut daemon = DaemonProcess::start(&home.place, Some(&halt));
    let mut client = connect(&home.place, "test");
    let mut new = on(&client.welcome.node);
    new.prompt = Some(PROMPT.to_owned());
    let thread = Box::new(new);
    client
        .send_request(&Request::StartThread { thread })
        .unwrap();
    halt.wait();
    daemon.kill();
    drop(client);

    let desk = Machine::with(home);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(PROMPT), "{}", turn.request);
    turn.finish(ANSWER);
    let threads = desk.host.threads.list();
    let [thread] = threads.as_slice() else {
        panic!("one thread was started: {threads:?}");
    };
    desk.host.wait_idle(&thread.session_id);
    desk.stop();
}

/// The thread in it neither starts nor is shown as one whose folder is gone, and it holds up nothing
/// else.
#[test]
fn a_folder_that_hangs_holds_up_its_own_thread_only() {
    let home = Home::new();
    let away = home.place.0.join("away");
    fs::create_dir(&away).unwrap();
    let is_away = Arc::new(AtomicBool::new(false));
    let (answer, server) = flume::bounded::<()>(0);
    let pace = Pace {
        is_there: {
            let (away, is_away) = (away.clone(), Arc::clone(&is_away));
            Arc::new(move |folder: &Path| {
                if folder == away && is_away.load(Ordering::Acquire) {
                    let _ = server.recv();
                }
                is_there(folder)
            })
        },
        ..Pace::default()
    };
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let network = NetworkAccess::Host;
    let host = Host::start_paced(store, &home.place, network, Relay::Off, None, pace);
    let mut desk = Machine::on(home, host);
    let there = NewThread {
        project: None,
        cwd: away,
        model: None,
    };
    let session = smol::block_on(desk.host.threads.start(there)).unwrap();
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: session.clone(),
    });
    is_away.store(true, Ordering::Release);

    let (threads, opened) = (desk.host.threads.clone(), session.clone());
    let opening = thread::spawn(move || smol::block_on(threads.attach(&opened, PHONE)).map(drop));
    let (other, turn) = desk.host.asking(&desk.home);
    turn.finish(ANSWER);
    desk.host.wait_idle(&other);
    assert!(!desk.thread(&session).unwrap().folder_missing);
    let refused = opening.join().unwrap().unwrap_err();
    assert!(
        matches!(refused, ThreadError::FolderNotKnown(_)),
        "{refused}"
    );

    drop(answer);
    // The look that hung may still be ending.
    poll_until("the folder to be there again", || {
        smol::block_on(desk.host.threads.attach(&session, PHONE)).is_ok()
    });
    desk.host.attach(&session).answer_to(1);
    desk.stop();
}

/// The worker does not answer, so the daemon would wait for it.
#[test]
fn a_second_interrupt_ends_a_daemon_that_waits() {
    let home = Home::new();
    let mut daemon = home.command();
    daemon.args(["ukai", "daemon", "--listen=127.0.0.1:0", "--web=off"]);
    daemon.args(["--relay=off", "--no-discovery", "--no-local-discovery"]);
    let mut daemon = daemon.stderr(Stdio::piped()).spawn().unwrap();
    let mut said = BufReader::new(daemon.stderr.take().unwrap())
        .lines()
        .map(Result::unwrap);
    assert!(said.any(|line| line.contains("ukai daemon ready")));
    let mut client = connect(&home.place, "test");
    let thread = Box::new(on(&client.welcome.node));
    let StartedThread { thread, .. } = client.request(&Request::StartThread { thread }).unwrap();
    let worker = home.place.lease(&thread).unwrap().pid;
    signal(worker, libc::SIGSTOP);

    signal(daemon.id(), libc::SIGINT);
    assert!(said.any(|line| line.contains("press Ctrl-C again")));
    // One that comes at once is taken for the first one, which a supervisor may send twice.
    poll_until("the daemon to end", || {
        signal(daemon.id(), libc::SIGINT);
        daemon.try_wait().unwrap().is_some()
    });
    assert_eq!(daemon.wait().unwrap().code(), Some(CUT_SHORT));
    signal(worker, libc::SIGCONT);
    poll_until("the worker to exit", || !is_running(worker));
}

/// Nothing of it was cut off, so the next crash is the first one.
#[test]
fn the_end_of_a_daemon_is_no_crash_of_an_idle_thread() {
    let home = Home::new();
    let mut daemon = DaemonProcess::start(&home.place, None);
    let mut client = connect(&home.place, "test");
    let thread = Box::new(on(&client.welcome.node));
    let StartedThread { thread, .. } = client.request(&Request::StartThread { thread }).unwrap();
    drop(client);
    daemon.kill();

    let host = Host::start(&home.place);
    host.wait_idle(&thread);
    host.prompt(&thread, PROMPT);
    let turn = home.provider.next_turn();
    host.wait_working(&thread);
    host.crash(&thread, &turn);
    home.provider.next_turn().finish(ANSWER);
    host.wait_idle(&thread);
    host.stop();
}

/// Its turn was cut off once, and it was over when the daemon ended.
#[test]
fn the_end_of_a_daemon_is_no_second_crash_of_an_idle_thread() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    host.crash(&session, &turn);
    home.provider.next_turn().finish(ANSWER);
    host.wait_idle(&session);
    host.stop();

    let mut daemon = DaemonProcess::start(&home.place, None);
    let mut client = connect(&home.place, "test");
    let rename = Request::RenameThread {
        machine: client.welcome.node.clone(),
        thread: session.clone(),
        title: "it has a worker again".to_owned(),
    };
    client.request::<Value>(&rename).unwrap();
    drop(client);
    daemon.kill();

    let host = Host::start(&home.place);
    host.wait_idle(&session);
    host.stop();
}

/// Revoking a machine, or the token of a device, ends what it has open at once.
#[test]
fn revoke_ends_open_channels() {
    let home = Home::new();
    let providers = home.place.config().join("providers.toml");
    let patient = fs::read_to_string(&providers)
        .unwrap()
        .replace("128000", "100000000");
    fs::write(providers, patient).unwrap();
    let (mut desk, mut laptop) = (Machine::with(home), Machine::new());
    let token = join(&mut desk, &mut laptop).device_token.unwrap();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let id = desk.start(new).unwrap().thread;
    let mut far = laptop.follow(&desk.node, &id, PHONE);
    far.wait_ready();
    // More than fits on the way to somebody who does not read, and less than the model takes.
    let big = "x".repeat(8 << 20);
    desk.home
        .provider
        .next_turn()
        .finish(&format!("{big} {ANSWER}"));
    far.wait_record(ANSWER);
    let stalled = connect(&laptop.home.place, "stalled");
    let (_reader, mut writer) = stalled.open(&desk.node, &id).unwrap();
    let subscribe =
        json!({ "jsonrpc": "2.0", "id": 1, "method": SUBSCRIBE, "params": { "session_id": id } });
    writer
        .write_all(format!("{subscribe}\n").as_bytes())
        .unwrap();
    far.thread.prompt("two").unwrap();
    let turn = desk.home.provider.next_turn();
    let port = ukai_client::find(&desk.home.place.state()).unwrap().port;
    let hello = Hello {
        protocol_version: UKAI_VERSION,
        token,
        client: TABLET.to_owned(),
        ignores_pushes: true,
    };
    let mut device = Ukai::connect_with(port, &hello).unwrap();
    assert_eq!(
        device
            .request::<Vec<Info>>(&Request::ListThreads {})
            .unwrap()
            .len(),
        1
    );
    desk.wait_state(&id, "both clients", |thread| thread.attached == 2);

    desk.ask::<Value>(&Request::RevokeNode {
        node: laptop.node.clone(),
        keep_nodes: Vec::new(),
        decline_revocations: Vec::new(),
    });
    let revoked = Instant::now();
    far.wait_lost();
    desk.wait_state(&id, "the channel to end", |thread| thread.attached == 0);
    // Cut off, and not only given up on once it was silent for too long.
    assert!(revoked.elapsed() < SILENCE, "{:?}", revoked.elapsed());
    let over = loop {
        if let Err(over) = device.next_event() {
            break over;
        }
    };
    assert!(matches!(over, ClientError::Closed), "{over}");
    let again = Ukai::connect_with(port, &hello).err().unwrap().to_string();
    assert!(again.contains(&Refusal::WrongToken.to_string()), "{again}");
    let refused = laptop.try_ask::<Value>(&Request::PromptThread {
        machine: desk.node.clone(),
        thread: id.clone(),
        text: PROMPT.to_owned(),
    });
    assert!(refused.is_err());
    turn.finish(ANSWER);
    desk.host.wait_idle(&id);
    desk.stop();
    laptop.stop();
}

/// Somebody who opens a channel and never reads it holds up nobody else.
#[test]
fn a_client_that_does_not_read_stalls_only_itself() {
    let (desk, mut laptop) = pair();
    desk.home.set_init(YOLO);
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let id = laptop.start(new).unwrap().thread;
    let turn = desk.home.provider.next_turn();
    let stuck = connect(&laptop.home.place, "stuck");
    let (_reader, mut writer) = stuck.open(&desk.node, &id).unwrap();
    let subscribe =
        json!({ "jsonrpc": "2.0", "id": 1, "method": SUBSCRIBE, "params": { "session_id": id } });
    writer
        .write_all(format!("{subscribe}\n").as_bytes())
        .unwrap();
    let mut follower = laptop.follow(&desk.node, &id, PHONE);
    follower.wait_ready();
    let big = "x".repeat(4 << 20);
    turn.finish(&format!("{big} one"));
    follower.wait_record(" one");
    for round in ["two", "three", "four"] {
        follower.thread.prompt(round).unwrap();
        desk.home
            .provider
            .next_turn()
            .finish(&format!("{big} {round}"));
        follower.wait_record(&format!("x {round}"));
    }
    assert_eq!(laptop.threads().len(), 1);
    desk.stop();
    laptop.stop();
}

/// Parts of the worker's screen that a client without one can follow, through two daemons.
#[test]
fn ui_bridge() {
    let (desk, mut laptop) = pair();
    desk.home.set_init(YOLO);
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let started = laptop.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    let mut client = laptop.follow(&desk.node, &started.thread, PHONE);
    let (_, commands) = client.wait_method(COMMANDS_LIST);
    assert!(commands.to_string().contains("/compact"));
    let command = format!(
        "echo live one; {}; echo live two; {}",
        until_there("go"),
        until_there("end")
    );
    turn.call("bash", &json!({ "command": command }));
    let info = laptop.thread(&started.thread).unwrap();
    // The first lines come with the buffer, and the others as what changed in it.
    client.wait_text("live one\"");
    fs::write(Path::new(&info.cwd).join("go"), "").unwrap();
    client.wait_text("live two");
    fs::write(Path::new(&info.cwd).join("end"), "").unwrap();
    desk.home.provider.next_turn().finish(ANSWER);
    client.wait_record(ANSWER);

    let complete = json!({ "dir": info.cwd, "query": "go" });
    let asked = client.thread.request(FILES_COMPLETE, &complete).unwrap();
    assert_eq!(client.wait_answer(&asked)["candidates"][0]["path"], "go");

    desk.stop();
    laptop.stop();
}

/// A thread that has an answer, and whose worker was killed.
fn crashed(machine: &mut Machine) -> String {
    let mut new = on(&machine.node);
    new.prompt = Some(PROMPT.to_owned());
    let thread = machine.start(new).unwrap().thread;
    machine.home.provider.next_turn().finish(ANSWER);
    machine.host.wait_idle(&thread);
    signal(machine.host.pid(&thread), libc::SIGKILL);
    thread
}

/// The lease of the worker still looks fresh, and is the daemon's.
#[test]
fn a_thread_whose_worker_crashed_is_deleted_at_once() {
    let mut machine = Machine::new();
    let thread = crashed(&mut machine);
    machine.ask::<Value>(&Request::DeleteThread {
        machine: machine.node.clone(),
        thread: thread.clone(),
    });
    assert!(machine.threads().is_empty());
    let store = SqliteStore::open(machine.home.place.state().path()).unwrap();
    assert_eq!(store.journal_head(&thread).unwrap(), None);
    machine.stop();
}

#[test]
fn a_thread_that_another_makima_has_stays_until_it_can_be_deleted() {
    let mut machine = Machine::new();
    let thread = crashed(&mut machine);
    machine.wait_state(&thread, "the crash", |thread| {
        matches!(thread.state, State::Failed { .. })
    });
    let store = SqliteStore::open(machine.home.place.state().path()).unwrap();
    let taken = store.take_over_lease(&thread, process::id()).unwrap();
    let delete = Request::DeleteThread {
        machine: machine.node.clone(),
        thread: thread.clone(),
    };
    let refused = machine.try_ask::<Value>(&delete).unwrap_err().to_string();
    assert_eq!(refused, StoreError::OpenElsewhere.to_string());
    assert!(machine.thread(&thread).is_some());
    assert!(store.journal_head(&thread).unwrap().is_some());

    store.release(&taken).unwrap();
    machine.ask::<Value>(&delete);
    assert!(machine.threads().is_empty());
    assert_eq!(store.journal_head(&thread).unwrap(), None);
    machine.stop();
}

#[test]
fn a_thread_that_is_opened_while_it_is_deleted_gets_no_worker() {
    let home = Home::new();
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let impatient = Pace {
        patience: Duration::from_secs(2),
        ..Pace::default()
    };
    let host = Host::start_paced(
        store,
        &home.place,
        NetworkAccess::Host,
        Relay::Off,
        None,
        impatient,
    );
    let thread = host.thread(&home);
    let pid = host.pid(&thread);
    // It holds up the deletion until it is killed.
    signal(pid, libc::SIGSTOP);
    poll_until("every thread of it to stop", || is_paused(pid));
    let mut client = connect(&home.place, "test");
    let delete = Request::DeleteThread {
        machine: host.daemon.node(),
        thread: thread.clone(),
    };
    let deleting = client.send_request(&delete).unwrap();
    let ukai = UkaiStore::open(&home.place.ukai()).unwrap();
    poll_until("the deletion to begin", || {
        let owned = ukai.owned_sessions().unwrap();
        owned.iter().any(|owned| owned.is_stopped)
    });

    let opened = smol::block_on(host.threads.attach(&thread, PHONE));

    let refused = opened.err().unwrap().to_string();
    assert_eq!(refused, ThreadError::Unknown(thread).to_string());
    client.answer::<Value>(&deleting).unwrap();
    drop(client);
    host.stop();
}

/// The copy goes on without the thread, which does not come back with it.
#[test]
fn a_thread_deleted_during_its_copy_never_starts() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    // Most of the time the copy is still on its way when the thread goes.
    let big = fs::File::create(desk.home.place.project().join("big")).unwrap();
    big.set_len(256 << 20).unwrap();
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let laptop_node = laptop.node.clone();
    let new = |prompt: &str| New {
        project: Some(project.id.clone()),
        prompt: Some(prompt.to_owned()),
        ..on(&laptop_node)
    };
    let started = laptop.start(new("deleted")).unwrap();
    laptop.wait_for("the thread to go", |laptop| {
        let deleted = laptop.try_ask::<Value>(&Request::DeleteThread {
            machine: started.machine.clone(),
            thread: started.thread.clone(),
        });
        deleted.ok()
    });
    laptop.wait_for("the copy", |laptop| {
        (!laptop.projects()[0].copies.is_empty()).then_some(())
    });
    let kept = laptop.start(new("kept")).unwrap();
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("kept"));
    turn.finish(ANSWER);
    let threads = laptop.threads();
    let ids: Vec<&str> = threads.iter().map(|thread| thread.id.as_str()).collect();
    assert_eq!(ids, [kept.thread.as_str()]);
    desk.stop();
    laptop.stop();
}

/// A daemon that stops before the copy is there finds the thread and its messages again, and goes
/// on by itself.
#[test_case(false ; "from_the_primary")]
#[test_case(true ; "from_another_copy")]
fn a_thread_that_waits_for_its_copy_outlives_the_daemon(is_from_a_copy: bool) {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    let mut tablet = is_from_a_copy.then(|| {
        let mut tablet = Machine::new();
        join(&mut laptop, &mut tablet);
        tablet.host.daemon.learn(desk.host.daemon.address());
        tablet.wait_for("the desk", |tablet| {
            online(tablet, &desk.node).then_some(())
        });
        tablet.wait_for("the project", |tablet| {
            (!tablet.projects().is_empty()).then_some(())
        });
        let mut copy = on(&tablet.node);
        copy.project = Some(project.id.clone());
        tablet.start(copy).unwrap();
        tablet
    });
    let copies = usize::from(is_from_a_copy);
    laptop.wait_for("the project", |laptop| {
        let projects = laptop.projects();
        let known = projects.first()?;
        (known.copies.len() == copies).then_some(())
    });
    let root = laptop.home.place.0.join("projects");
    let _ = fs::remove_dir_all(&root);
    // Nothing can be unpacked into a file.
    fs::write(&root, "").unwrap();
    let new = New {
        project: Some(project.id),
        prompt: Some(FIRST.to_owned()),
        from: tablet.as_ref().map(|tablet| tablet.node.clone()),
        ..on(&laptop.node)
    };
    let started = laptop.start(new).unwrap();
    let read: Records = laptop.ask(&Request::ReadThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
        after_ord: None,
    });
    assert!(read.records.is_empty(), "it waits for its copy");
    laptop.ask::<Value>(&Request::PromptThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
        text: SECOND.to_owned(),
    });
    let Machine {
        home, host, cli, ..
    } = laptop;
    drop(cli);
    host.stop();
    fs::remove_file(&root).unwrap();

    // It is there before the machine that has the project is.
    let mut laptop = {
        let host = Host::start(&home.place);
        Machine::on(home, host)
    };
    // It says that it copies while it looks for that machine.
    laptop.wait_state(
        &started.thread,
        "the other machine",
        |thread| matches!(&thread.state, State::Failed { reason } if reason == INTERRUPTED),
    );
    let source = tablet.as_ref().unwrap_or(&desk);
    laptop.host.daemon.learn(source.host.daemon.address());
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains(FIRST));
    // It may have come in time for the first request.
    let together = turn.request.contains(SECOND);
    turn.finish(ANSWER);
    if !together {
        let turn = laptop.home.provider.next_turn();
        assert!(turn.request.contains(SECOND));
        turn.finish(ANSWER);
    }
    let ids = laptop.threads().into_iter().map(|thread| thread.id);
    let ids: Vec<String> = ids.collect();
    assert!(ids.contains(&started.thread) && ids.len() == 1 + copies);
    if let Some(tablet) = tablet.take() {
        tablet.stop();
    }
    desk.stop();
    laptop.stop();
}

/// The list shows it, so the user may want to stop it.
#[test]
fn a_thread_that_waits_for_its_project_is_not_stopped_but_deleted() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    let big = fs::File::create(desk.home.place.project().join("big")).unwrap();
    big.set_len(8 << 30).unwrap();
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let new = New {
        project: Some(project.id),
        confirmed: true,
        ..on(&laptop.node)
    };
    let started = laptop.start(new).unwrap();
    laptop.wait_state(&started.thread, "the copy to begin", |thread| {
        matches!(thread.state, State::Copying { .. })
    });
    let stop = Request::StopThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
    };
    let refused = laptop.try_ask::<Value>(&stop).unwrap_err();
    assert!(refused.to_string().contains(NOT_STARTED), "{refused}");
    let delete = Request::DeleteThread {
        machine: laptop.node.clone(),
        thread: started.thread,
    };
    laptop.ask::<Value>(&delete);
    desk.stop();
    laptop.stop();
}

/// The user closes the laptop with the project while it is still on its way.
#[test]
fn a_thread_goes_on_once_the_machine_with_its_project_is_back() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    let big = fs::File::create(desk.home.place.project().join("big")).unwrap();
    big.set_len(8 << 30).unwrap();
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let new = New {
        project: Some(project.id),
        prompt: Some(FIRST.to_owned()),
        confirmed: true,
        ..on(&laptop.node)
    };
    let started = laptop.start(new).unwrap();
    laptop.wait_state(&started.thread, "the copy to begin", |thread| {
        matches!(thread.state, State::Copying { bytes: 1.., .. })
    });
    let Machine {
        home, host, cli, ..
    } = desk;
    drop(cli);
    host.stop();
    laptop.wait_state(
        &started.thread,
        "the copy to break off",
        |thread| matches!(&thread.state, State::Failed { reason } if reason == BROKEN_OFF),
    );
    big.set_len(1).unwrap();
    let desk = {
        let host = Host::start(&home.place);
        Machine::on(home, host)
    };
    laptop.host.daemon.learn(desk.host.daemon.address());
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains(FIRST));
    turn.finish(ANSWER);
    desk.stop();
    laptop.stop();
}

const DELEGATE: &str = "--!strict
local plugin = require '@ukai-plugin'
local commands = require '@ukai-contracts/commands'
local threads = require '@ukai-contracts/threads'

return plugin.consumer<<unknown>> {
  name = 'delegate',
  requires = { commands, threads },
  init = function(context, _settings)
    local known = context:require(threads)
    context:require(commands):register(context.owner, {
      name = 'delegate',
      description = 'Has another machine do something',
      run = function(_self: commands.Command, arguments: string): string?
        local words = string.split(arguments, ' ')
        local id = known:start { machine = words[1], project = words[2] }
        known:prompt(id, 'from a plugin')
        return id
      end,
    })
  end,
}
";

/// The task of a thread can only come after its start.
#[test]
fn a_plugin_prompts_what_it_just_started_on_another_machine() {
    let home = Home::new();
    let scripts = home.place.ukai_config().join("plugins");
    fs::create_dir_all(&scripts).unwrap();
    fs::write(scripts.join("delegate.luau"), DELEGATE).unwrap();
    plugins::compose(
        &home,
        "return { add = { { id = 'delegate', package = 'delegate' } }, grants = { delegate = { 'ukai/commands', 'ukai/threads' } } }",
    );
    let (mut desk, mut laptop) = (Machine::with(home), Machine::new());
    join(&mut desk, &mut laptop);
    let project = desk.add_project("app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let run = Request::RunCommand {
        name: "delegate".to_owned(),
        arguments: format!("{} {}", laptop.node, project.id),
    };
    // The first one has to be copied, and the others are there at once.
    for _ in 0..5 {
        let started: Option<String> = desk.ask(&run);
        let turn = laptop.home.provider.next_turn();
        assert!(turn.request.contains("from a plugin"));
        turn.finish(ANSWER);
        laptop.host.wait_idle(&started.unwrap());
    }
    desk.stop();
    laptop.stop();
}

/// How often the thread was told `text`.
/// How often the user says it in the conversation. The record of the turn has it too.
fn times_told(machine: &mut Machine, started: &StartedThread, text: &str) -> usize {
    let read: Records = machine.ask(&Request::ReadThread {
        machine: started.machine.clone(),
        thread: started.thread.clone(),
        after_ord: None,
    });
    let records = read.records.iter();
    let is_told = |record: &str| record.contains(text) && record.contains(OF_USER);
    records.filter(|(_, record)| is_told(record)).count()
}

/// A client that lost its connection cannot know whether the thread is there. It asks again while
/// the first request is under way, after it, and after the machine's daemon was started anew.
#[test]
fn a_thread_started_again_with_its_id_is_there_once() {
    let (desk, mut laptop) = pair();
    let new = New {
        id: Some(MakimaId::generate().to_string()),
        prompt: Some(PROMPT.to_owned()),
        ..on(&desk.node)
    };
    let mut other = connect(&laptop.home.place, "other");
    let (first, second) = thread::scope(|scope| {
        let thread = Box::new(new.clone());
        let second = scope.spawn(move || other.request(&Request::StartThread { thread }));
        let first = laptop.start(new.clone()).unwrap();
        let second: StartedThread = second.join().unwrap().unwrap();
        (first, second)
    });
    assert_eq!(Some(&first.thread), new.id.as_ref());
    assert_eq!(second, first);
    desk.home.provider.next_turn().finish(ANSWER);
    desk.host.wait_idle(&first.thread);
    assert_eq!(laptop.start(new.clone()).unwrap(), first);

    let Machine {
        home, host, cli, ..
    } = desk;
    drop(cli);
    host.stop();
    let mut desk = {
        let host = Host::start(&home.place);
        Machine::on(home, host)
    };
    assert_eq!(desk.start(new).unwrap(), first);
    assert_eq!(desk.threads().len(), 1);
    assert_eq!(times_told(&mut desk, &first, PROMPT), 1);
    desk.stop();
    laptop.stop();
}

/// The daemon stopped after it wrote the thread down and before its worker was there.
#[test]
fn a_thread_that_was_about_to_start_goes_on_with_the_next_daemon() {
    let home = Home::new();
    let id = MakimaId::generate().to_string();
    let waiting = json!({
        "project": null, "cwd": home.place.project(), "model": null, "from": null, "since": 1,
        "prompts": [PROMPT],
    });
    let store = UkaiStore::open(&home.place.ukai()).unwrap();
    store
        .set_waiting_thread(&id, Some(&waiting.to_string()))
        .unwrap();
    let mut machine = Machine::with(home);
    let new = New {
        id: Some(id.clone()),
        prompt: Some(PROMPT.to_owned()),
        ..on(&machine.node)
    };
    let started = machine.start(new).unwrap();
    assert_eq!(started.thread, id);
    machine.home.provider.next_turn().finish(ANSWER);
    machine.host.wait_idle(&id);
    assert_eq!(times_told(&mut machine, &started, PROMPT), 1);
    machine.wait_for("the message to be out", |_| {
        store.waiting_threads().unwrap().is_empty().then_some(())
    });
    machine.stop();
}

/// Nothing is left of it, so the same id starts it once that works.
#[test]
fn a_thread_that_cannot_start_can_be_started_again() {
    let home = plugins::home();
    plugins::compose(&home, &plugins::replaced("wrong = 'build'", ""));
    let store = UkaiStore::open(&home.place.ukai()).unwrap();
    let mut machine = Machine::with(home);
    let new = New {
        id: Some(MakimaId::generate().to_string()),
        prompt: Some(PROMPT.to_owned()),
        ..on(&machine.node)
    };
    let refused = machine.start(new.clone()).unwrap_err().to_string();
    assert!(refused.contains("cannot start"), "{refused}");
    assert!(machine.threads().is_empty());
    assert!(store.waiting_threads().unwrap().is_empty());

    plugins::compose(&machine.home, &plugins::replaced("", ""));
    let started = machine.start(new).unwrap();
    machine.home.provider.next_turn().finish(ANSWER);
    machine.host.wait_idle(&started.thread);
    machine.stop();
}

/// A thread that an earlier daemon began, which stopped before the message `first` was out. The
/// spawner has these settings from now on.
fn with_a_message_left(spawner: &str) -> (Machine, String, UkaiStore) {
    let mut machine = Machine::with(plugins::home());
    let project = machine.add_project("app");
    let new = New {
        project: Some(project.id.clone()),
        prompt: Some("begin".to_owned()),
        ..on(&machine.node)
    };
    let thread = machine.start(new).unwrap().thread;
    machine.home.provider.next_turn().finish(ANSWER);
    machine.host.wait_idle(&thread);
    let Machine {
        home, host, cli, ..
    } = machine;
    drop(cli);
    host.stop();
    let waiting = json!({
        "project": project.id, "model": null, "from": null, "since": 1, "prompts": [FIRST],
    });
    let store = UkaiStore::open(&home.place.ukai()).unwrap();
    store
        .set_waiting_thread(&thread, Some(&waiting.to_string()))
        .unwrap();
    plugins::compose(&home, &plugins::replaced(spawner, ""));

    let host = Host::start(&home.place);
    (Machine::on(home, host), thread, store)
}

/// Waits until the message could not go out, as the spawner does not start.
fn wait_not_taken(machine: &mut Machine, thread: &str) {
    machine.wait_state(
        thread,
        "the reason",
        |thread| matches!(&thread.state, State::Failed { reason } if reason.contains("cannot start")),
    );
}

/// Waits until the model heard these messages, in this order.
fn hear(machine: &mut Machine, texts: &[&str]) {
    let mut rest = texts;
    while !rest.is_empty() {
        // Later ones may join the turn of the first.
        let turn = machine.home.provider.next_turn();
        let came = rest.iter().take_while(|text| turn.request.contains(**text));
        let came = came.count();
        assert!(came > 0, "{rest:?} is not next in {}", turn.request);
        rest = &rest[came..];
        turn.finish(ANSWER);
    }
}

fn wait_all_out(machine: &mut Machine, store: &UkaiStore) {
    machine.wait_for("the last message to be out", |_| {
        store.waiting_threads().unwrap().is_empty().then_some(())
    });
}

/// No worker starts.
#[test_case(false ; "and goes on")]
#[test_case(true ; "and is deleted")]
fn a_message_that_is_not_taken_waits(deletes: bool) {
    let (mut machine, thread, store) = with_a_message_left("wrong = 'build'");
    wait_not_taken(&mut machine, &thread);
    let node = machine.node.clone();
    let say = |machine: &mut Machine, text: &str| {
        machine.ask::<Value>(&Request::PromptThread {
            machine: node.clone(),
            thread: thread.clone(),
            text: text.to_owned(),
        });
    };
    say(&mut machine, SECOND);
    wait_not_taken(&mut machine, &thread);
    assert_eq!(store.waiting_threads().unwrap().len(), 1);
    if deletes {
        machine.ask::<Value>(&Request::DeleteThread {
            machine: machine.node.clone(),
            thread: thread.clone(),
        });
        assert!(machine.threads().is_empty());
        assert!(store.waiting_threads().unwrap().is_empty());
        assert!(store.owned_sessions().unwrap().is_empty());
        machine.stop();
        return;
    }

    plugins::compose(&machine.home, &plugins::replaced("", ""));
    say(&mut machine, THIRD);
    hear(&mut machine, &[FIRST, SECOND, THIRD]);
    machine.host.wait_idle(&thread);
    wait_all_out(&mut machine, &store);
    machine.stop();
}

/// The model hears the message, but the worker crashes before the store took it.
#[test]
fn a_message_that_was_not_saved_outlives_its_worker() {
    let (mut machine, thread, store) = with_a_message_left("wrong = 'build'");
    wait_not_taken(&mut machine, &thread);
    let sessions = SqliteStore::open(machine.home.place.state().path()).unwrap();
    sessions.fail_saving(FIRST, true).unwrap();
    plugins::compose(&machine.home, &plugins::replaced("", ""));
    let say = |text: &str| Request::PromptThread {
        machine: machine.node.clone(),
        thread: thread.clone(),
        text: text.to_owned(),
    };
    let (second, third) = (say(SECOND), say(THIRD));
    let place = machine.home.place.clone();
    // Answered once the thread took the messages, or did not.
    let sending = thread::spawn(move || connect(&place, "sender").request::<Value>(&second));
    let turn = machine.home.provider.next_turn();
    assert!(turn.request.contains(FIRST), "{}", turn.request);
    signal(machine.host.pid(&thread), libc::SIGKILL);
    sending.join().unwrap().unwrap();
    machine.wait_state(&thread, "the crash", |thread| {
        matches!(thread.state, State::Failed { .. })
    });

    sessions.fail_saving(FIRST, false).unwrap();
    machine.ask::<Value>(&third);
    hear(&mut machine, &[FIRST, SECOND, THIRD]);
    machine.host.wait_idle(&thread);
    wait_all_out(&mut machine, &store);
    machine.stop();
}

/// The spawner does not answer, so the message is on its way for as long as the daemon waits for it.
#[test]
fn a_thread_deleted_while_its_messages_go_out_leaves_none() {
    let (mut machine, thread, store) = with_a_message_left("wrong = 'wait'");
    machine.wait_state(&thread, "the delivery", |thread| {
        thread.state == State::Resting
    });
    machine.ask::<Value>(&Request::DeleteThread {
        machine: machine.node.clone(),
        thread,
    });
    assert!(store.waiting_threads().unwrap().is_empty());
    assert!(machine.threads().is_empty());
    machine.stop();
}

/// Another makima has the session, so the thread stays, and so does what waits for it.
#[test]
fn a_deletion_that_fails_keeps_the_waiting_messages() {
    let (mut machine, thread, store) = with_a_message_left("wrong = 'build'");
    wait_not_taken(&mut machine, &thread);
    let sessions = SqliteStore::open(machine.home.place.state().path()).unwrap();
    let taken = sessions.take_over_lease(&thread, process::id()).unwrap();
    let waiting = store.waiting_threads().unwrap();
    let refused = machine.try_ask::<Value>(&Request::DeleteThread {
        machine: machine.node.clone(),
        thread: thread.clone(),
    });
    let refused = refused.unwrap_err().to_string();
    assert_eq!(refused, StoreError::OpenElsewhere.to_string());
    assert_eq!(store.waiting_threads().unwrap(), waiting);

    sessions.release(&taken).unwrap();
    plugins::compose(&machine.home, &plugins::replaced("", ""));
    machine.ask::<Value>(&Request::PromptThread {
        machine: machine.node.clone(),
        thread,
        text: SECOND.to_owned(),
    });
    let turn = machine.home.provider.next_turn();
    assert!(turn.request.contains(FIRST), "{}", turn.request);
    turn.finish(ANSWER);
    machine.stop();
}

/// As after a cancel in the thread: else the model takes up again what nobody answered.
#[test]
fn a_stopped_turn_keeps_what_was_said_and_that_it_was_cut_off() {
    const LOOK: &str = "look into it";
    const SAID: &str = "one, two, three";
    const CUT_OFF: &str = "cut off by user cancel";
    let mut desk = Machine::new();
    desk.home.set_init(YOLO);
    let (id, turn) = desk.host.asking(&desk.home);
    let phone = desk.host.attach(&id);
    turn.call(
        "task_spawn",
        &json!({ "description": "a look", "prompt": LOOK }),
    );
    let turns = [
        desk.home.provider.next_turn(),
        desk.home.provider.next_turn(),
    ];
    for turn in &turns {
        turn.say(SAID);
    }
    // Both of them, and then a message that nobody has read yet.
    let mut said = 0;
    phone.wait_for("both to speak", |message| {
        said += usize::from(message["params"].to_string().contains(SAID));
        said == 2
    });
    desk.host.prompt(&id, "not read yet");
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: id.clone(),
    });
    turns.iter().for_each(Turn::assert_cancelled);
    let store = SqliteStore::open(desk.home.place.state().path()).unwrap();
    let records = store.load_all(&id).unwrap();
    let cut_off = records
        .iter()
        .filter(|record| record.payload.contains(SAID) && record.payload.contains(CUT_OFF));
    assert_eq!(cut_off.count(), 2);

    desk.host.prompt(&id, "and now?");
    let next = desk.home.provider.next_turn();
    for known in [CUT_OFF, "not read yet", "and now?"] {
        assert!(next.request.contains(known), "{known} is gone");
    }
    next.finish(ANSWER);
    desk.stop();
}

#[test]
fn a_stop_ends_a_turn_that_waits_for_a_permission() {
    let mut desk = Machine::new();
    let (id, turn) = desk.host.asking(&desk.home);
    turn.call("bash", &json!({ "command": "true" }));
    desk.wait_state(&id, "the permission", |thread| {
        thread.state
            == State::Waiting {
                on: Ask::Permission,
            }
    });
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: id.clone(),
    });
    assert_eq!(desk.thread(&id).unwrap().state, State::Resting);

    let near = desk.follow(&desk.node, &id, "desk");
    desk.host.prompt(&id, "and now?");
    let next = desk.home.provider.next_turn();
    assert!(next.request.contains("and now?"), "it went on by itself");
    next.finish(ANSWER);
    desk.host.wait_idle(&id);
    drop(near);
    desk.stop();
}

/// A full disk is no reason to let an agent go on that does something wrong.
#[test]
fn a_thread_stops_though_that_cannot_be_recorded() {
    let mut desk = Machine::new();
    let (thread, turn) = desk.host.asking(&desk.home);
    let pid = desk.host.pid(&thread);
    let store = UkaiStore::open(&desk.home.place.ukai()).unwrap();
    store.fail_owning_sessions(true).unwrap();
    let stop = Request::StopThread {
        machine: desk.node.clone(),
        thread: thread.clone(),
    };
    let told = desk.try_ask::<Value>(&stop).unwrap_err().to_string();
    turn.assert_cancelled();
    assert!(!is_running(pid));
    for part in ["was stopped", "could not be recorded", "may go on"] {
        assert!(told.contains(part), "{told}");
    }

    store.fail_owning_sessions(false).unwrap();
    // This daemon knows it all the same.
    desk.host.prompt(&thread, "and now?");
    let next = desk.home.provider.next_turn();
    assert!(next.request.contains("and now?"), "it went on by itself");
    next.finish(ANSWER);
    desk.host.wait_idle(&thread);
    desk.stop();
}

/// Nor to let one go on that was to be deleted.
#[test]
fn a_thread_that_cannot_be_deleted_stops() {
    let mut desk = Machine::new();
    let (thread, turn) = desk.host.asking(&desk.home);
    let pid = desk.host.pid(&thread);
    let store = UkaiStore::open(&desk.home.place.ukai()).unwrap();
    store.fail_owning_sessions(true).unwrap();
    store.set_waiting_thread(&thread, Some("{}")).unwrap();
    store.fail_forgetting_waiting_threads(true).unwrap();
    let delete = Request::DeleteThread {
        machine: desk.node.clone(),
        thread: thread.clone(),
    };
    assert!(desk.try_ask::<Value>(&delete).is_err());
    turn.assert_cancelled();
    assert!(!is_running(pid));

    store.fail_forgetting_waiting_threads(false).unwrap();
    desk.ask::<Value>(&delete);
    assert!(desk.threads().is_empty());
    desk.stop();
}

/// `ukai.db` cannot be written for a while.
#[test]
fn a_deletion_that_is_tried_again_leaves_no_messages_behind() {
    let (mut machine, thread, store) = with_a_message_left("wrong = 'build'");
    wait_not_taken(&mut machine, &thread);
    let delete = Request::DeleteThread {
        machine: machine.node.clone(),
        thread: thread.clone(),
    };
    store.fail_forgetting_waiting_threads(true).unwrap();
    assert!(machine.try_ask::<Value>(&delete).is_err());
    assert!(machine.thread(&thread).is_some());

    store.fail_forgetting_waiting_threads(false).unwrap();
    machine.ask::<Value>(&delete);
    assert!(machine.threads().is_empty());
    assert!(store.waiting_threads().unwrap().is_empty());
    assert!(store.owned_sessions().unwrap().is_empty());
    machine.stop();
}

/// A copy that fails leaves the thread failed. The next message tries again.
#[test]
fn a_thread_whose_copy_failed_tries_again_with_the_next_message() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let root = laptop.home.place.0.join("projects");
    fs::create_dir_all(root.parent().unwrap()).unwrap();
    // Nothing can be unpacked into a file.
    let _ = fs::remove_dir_all(&root);
    fs::write(&root, "").unwrap();
    let new = New {
        project: Some(project.id),
        prompt: Some(FIRST.to_owned()),
        ..on(&laptop.node)
    };
    let mut phone = screen(&laptop.home.place);
    let started = laptop.start(new).unwrap();
    laptop.wait_state(&started.thread, "the copy to fail", |thread| {
        matches!(thread.state, State::Failed { .. })
    });
    let push = next_push(&mut phone);
    assert!(push.title.contains("failed"), "{}", push.title);
    assert_eq!(push.thread.unwrap().thread, started.thread);
    let opened = connect(&laptop.home.place, "early").open(&laptop.node, &started.thread);
    let refused = opened.err().unwrap().to_string();
    assert!(refused.contains("Send a message to try again"), "{refused}");
    fs::remove_file(&root).unwrap();
    laptop.ask::<Value>(&Request::PromptThread {
        machine: laptop.node.clone(),
        thread: started.thread.clone(),
        text: SECOND.to_owned(),
    });
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains(FIRST));
    // It may have come in time for the first request.
    let together = turn.request.contains(SECOND);
    turn.finish(ANSWER);
    if !together {
        let turn = laptop.home.provider.next_turn();
        assert!(turn.request.contains(SECOND));
        turn.finish(ANSWER);
    }
    desk.stop();
    laptop.stop();
}

/// Where the agent was told to write its plan.
fn plan_path(request: &str) -> &str {
    let end = request.find(".md").into_iter().chain(
        request
            .match_indices("/plans/")
            .filter_map(|(at, _)| Some(at + request[at..].find(".md")?)),
    );
    let end = end.last().unwrap() + ".md".len();
    let begin = request[..end].rfind(|letter: char| " `\"\\'(".contains(letter));
    &request[begin.unwrap() + 1..end]
}

/// A copy of a project of {desk} on {laptop}, in which an agent worked: one commit and one changed file
/// are nowhere else yet.
pub(super) fn copy_with_work(desk: &mut Machine, laptop: &mut Machine) -> PathBuf {
    let project = desk.add_project("app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let copy = Request::StartCopy {
        project: project.id,
        to: laptop.node.clone(),
        from: None,
    };
    laptop.ask::<Value>(&copy);
    let copy = laptop.wait_for("the copy", |laptop| {
        let copies = laptop.projects().remove(0).copies;
        copies.first().map(|copy| PathBuf::from(&copy.place.path))
    });
    let git = |args: &[&str]| {
        let who = ["-c", "user.name=ukai", "-c", "user.email=ukai@example.com"];
        let mut git = Command::new("git");
        git.arg("-C").arg(&copy).args(who).args(args);
        assert!(git.output().unwrap().status.success(), "git {args:?}");
    };
    git(&["init", "--quiet"]);
    git(&["add", "--all"]);
    git(&["commit", "--quiet", "--message", "work"]);
    fs::write(copy.join("file"), "changed in the copy").unwrap();
    copy
}
