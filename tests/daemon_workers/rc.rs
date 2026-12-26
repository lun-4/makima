//! `/rc`: a session that a makima runs goes over to the daemon.
//!
//! Where a test kills one side, that side or the other one waits at a named step
//! of the handover (`makima_storage::halt`), so no case depends on timing.

use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::thread;
use std::time::Duration;

use makima_lua::session_host::{CALLED_OFF, DAEMONS_ALREADY, HANDED_OVER, NOT_HANDED_OVER};
use makima_protocol::acp::SESSION_PROMPT;
use makima_protocol::hello::PROTOCOL_VERSION;
use makima_protocol::method::{
    COMMANDS_RUN, HANDOVER, HELLO, SESSION_ACTIVATE, SESSION_CLOSE, SESSION_DELETE, SESSION_OPEN,
    SHUTDOWN, SUBSCRIBE, WORKER_NOTICE,
};
use makima_storage::halt::HALT_ENV;
use makima_storage::session_lock::OPEN_ELSEWHERE_MSG;
use makima_storage::store::{SqliteStore, Store};
use makima_store_remote::discovery::HostId;
use makima_ui::KEPT_BY_DAEMON;
use serde_json::{Value, json};
use test_case::test_case;
use ukai_daemon::{DaemonFile, IDLE_LIMIT, NoDaemon, ThreadState};
use ukai_protocol::{ProjectInfo, Request};

use super::plugins;
use super::terminal::Tui;
use super::{
    ANSWER, Client, HOME_ENV, Home, Host, PERMISSION, PORT_ENV, PROMPT, Place, READY, Turn, WAITS,
    YOLO, has_database_open, is_running, poll_until, signal, until_there,
};

pub(super) const MODEL_ARG: &str = "--model=mock/slow";
const TUI_CLIENT: &str = "tui";
const RC: &str = "/rc";
const DAEMON_FILE: &str = "daemon.json";
const ELSEWHERE: &str = "elsewhere";
const NEWER_PROTOCOL: u32 = 99;
pub(super) const ENTER: &[u8] = b"\r";
pub(super) const ESCAPE: &[u8] = b"\x1b";
pub(super) const INTERRUPT: &[u8] = b"\x03";
const PROMPT_MARK: &str = "❯";
const ON_DAEMON: &str = "[daemon]";
const TO_DAEMON: &str = "[to daemon, after";
const SUBTASK: &str = "look into it";
const FOUND: &str = "nothing was found";
/// In the notice of turns that go on after a restart.
const INTERRUPTED: &str = "interrupted turns";
const DAEMON_LOST: &str = "The ukai daemon stopped";
const LIVE: &str = "still-counting";
/// By then a command that was entered has reached the provider.
const ENTER_LOST: Duration = Duration::from_secs(10);

/// One process that stops at a named step until the test lets it go on.
pub(super) struct Halt {
    dir: PathBuf,
    step: &'static str,
}

impl Halt {
    pub(super) fn at(home: &Home, step: &'static str) -> Self {
        let dir = home.place.0.join("halt");
        fs::create_dir_all(&dir).unwrap();
        Self { dir, step }
    }

    fn env(&self) -> (&'static str, String) {
        (HALT_ENV, format!("{}={}", self.step, self.dir.display()))
    }

    pub(super) fn wait(&self) {
        let reached = self.dir.join(self.step);
        poll_until(self.step, || reached.exists());
    }

    pub(super) fn go_on(&self) {
        fs::remove_file(self.dir.join(self.step)).unwrap();
    }
}

/// A daemon that can be killed. It has no threads of its own.
pub(super) struct DaemonProcess(Child);

impl DaemonProcess {
    pub(super) fn start(place: &Place, halt: Option<&Halt>) -> Self {
        let mut process = Command::new(env::current_exe().unwrap())
            .args(["--exact", "--ignored", "--nocapture", "daemon_alone"])
            .env(HOME_ENV, &place.0)
            .env(PORT_ENV, place.1.to_string())
            .envs(halt.map(Halt::env))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
        assert!(lines.any(|line| line.unwrap().contains(READY)));
        Self(process)
    }

    pub(super) fn kill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A tab of a makima: a plain worker with the only client it has. The test
/// stands in for the TUI.
struct Tab {
    worker: Child,
    stdin: Option<ChildStdin>,
    client: Client,
    session: String,
}

impl Tab {
    fn open(home: &Home, halt: Option<&Halt>) -> Self {
        let new = json!({ "session": { "type": "new" }, "reason": "startup" });
        Self::start(home.command(), halt, &new)
    }

    fn open_with(home: &Home, folder: &Path, flags: &[&str]) -> Self {
        let mut command = home.command();
        command.current_dir(folder).args(flags);
        let new = json!({ "session": { "type": "new" }, "reason": "startup" });
        Self::start(command, None, &new)
    }

    fn resume(home: &Home, session: &str) -> Self {
        let stored = json!({ "session": { "type": "stored", "id": session }, "reason": "reload" });
        Self::start(home.command(), None, &stored)
    }

    fn start(mut command: Command, halt: Option<&Halt>, open: &Value) -> Self {
        let mut worker = command
            .args([MODEL_ARG, "worker"])
            .envs(halt.map(Halt::env))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let ready = super::first_line(&mut worker);
        let client = connect(&ready);
        client.send(json!({ "id": 1, "method": SESSION_OPEN, "params": open }));
        let opened = client.answer_to(1);
        let session = opened["result"]["session_id"].as_str();
        let session = session.unwrap_or_else(|| panic!("{opened}")).to_owned();
        let named = json!({ "session_id": session });
        client.send(json!({ "id": 2, "method": SUBSCRIBE, "params": named }));
        client.answer_to(2);
        client.send(json!({ "method": SESSION_ACTIVATE, "params": named }));
        Self {
            stdin: worker.stdin.take(),
            worker,
            client,
            session,
        }
    }

    /// One that asked the provider something.
    fn asking(home: &Home, halt: Option<&Halt>) -> (Self, Turn) {
        let tab = Self::open(home, halt);
        tab.prompt(PROMPT);
        (tab, home.provider.next_turn())
    }

    fn prompt(&self, text: &str) {
        self.client
            .send(json!({ "id": 3, "method": SESSION_PROMPT, "params": {
            "sessionId": self.session,
            "prompt": [{ "type": "text", "text": text }],
        } }));
    }

    fn rc(&self) {
        self.client
            .send(json!({ "id": 4, "method": COMMANDS_RUN, "params": {
            "session_id": self.session,
            "input": [{ "type": "text", "text": RC }],
        } }));
    }

    fn wait_handover(&self, state: &str) -> Value {
        self.client.wait_for(state, |message| {
            message["method"] == HANDOVER && message["params"]["state"] == state
        })
    }

    /// The state and the notice come in any order.
    fn wait_told(&self, state: &str, notice: &str) {
        let (mut shown, mut told) = (false, false);
        self.client.wait_for(notice, |message| {
            shown |= message["method"] == HANDOVER && message["params"]["state"] == state;
            told |= message["method"] == WORKER_NOTICE && message["params"]["text"] == notice;
            shown && told
        });
    }

    /// Waits until the handover waits for something that has {what} in it.
    fn wait_pending(&self, what: &str) {
        self.client.wait_for(what, |message| {
            message["method"] == HANDOVER
                && message["params"]["waiting_for"].to_string().contains(what)
        });
    }

    fn wait_notice(&self, text: &str) -> String {
        let notice = self.client.wait_for(text, |message| {
            message["method"] == WORKER_NOTICE
                && message["params"]["text"].as_str().unwrap().contains(text)
        });
        notice["params"]["text"].as_str().unwrap().to_owned()
    }

    fn pid(&self) -> u32 {
        self.worker.id()
    }

    /// The makima that had the tab is gone. The worker may live on.
    fn leave(mut self) {
        self.stdin.take();
        let (none, _) = flume::unbounded();
        self.client.to_worker = none;
    }
}

impl Drop for Tab {
    fn drop(&mut self) {
        // One that the daemon runs is a child of this process still.
        if self.stdin.is_some() {
            let _ = self.worker.kill();
            let _ = self.worker.wait();
        }
    }
}

/// Connects like the TUI does, to a worker that said where it listens.
fn connect(ready: &Value) -> Client {
    let port = ready["port"].as_u64().unwrap() as u16;
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    let (to_worker, lines) = flume::unbounded::<String>();
    let (read, from_worker) = flume::unbounded();
    let reader = BufReader::new(stream.try_clone().unwrap());
    thread::spawn(move || {
        for line in reader.lines().map_while(Result::ok) {
            let _ = read.send(line);
        }
    });
    thread::spawn(move || {
        for line in lines {
            if stream.write_all(line.as_bytes()).is_err() {
                break;
            }
        }
        let _ = stream.shutdown(std::net::Shutdown::Both);
    });
    let client = Client {
        to_worker,
        from_worker,
        _attachment: None,
    };
    let hello = json!({
        "protocol_version": PROTOCOL_VERSION,
        "token": ready["token"],
        "client": TUI_CLIENT,
    });
    client.send(json!({ "id": 0, "method": HELLO, "params": hello }));
    assert!(client.answer_to(0)["error"].is_null());
    client
}

fn store(home: &Home) -> SqliteStore {
    SqliteStore::open(home.place.state().path()).unwrap()
}

/// How often a message with {text} is in the journal.
fn stored(store: &SqliteStore, session: &str, text: &str) -> usize {
    fn count(record: &Value, text: &str) -> usize {
        let nested = record["records"].as_array().into_iter().flatten();
        let own = record["t"] == "msg" && record["d"].to_string().contains(text);
        usize::from(own) + nested.map(|record| count(record, text)).sum::<usize>()
    }
    let records = store.load_all(session).unwrap();
    assert!(
        records
            .iter()
            .zip(0..)
            .all(|(record, ord)| record.ord == ord),
        "a hole in the journal"
    );
    let parsed = records
        .iter()
        .map(|record| serde_json::from_str::<Value>(&record.payload).unwrap());
    parsed.map(|record| count(&record, text)).sum()
}

fn wait_stored(home: &Home, session: &str, text: &str) {
    let store = store(home);
    poll_until("the message to be stored", || {
        stored(&store, session, text) > 0
    });
}

fn daemon_file(home: &Home) -> PathBuf {
    home.place.state().path().join(DAEMON_FILE)
}

#[test_case(None, &NoDaemon::None ; "never_ran")]
#[test_case(Some(false), &NoDaemon::Stale ; "left_its_file")]
#[test_case(Some(true), &NoDaemon::OtherHost(ELSEWHERE.to_owned()) ; "on_another_machine")]
fn rc_no_daemon(foreign: Option<bool>, reason: &NoDaemon) {
    let home = Home::new();
    if let Some(foreign) = foreign {
        let mut host_id = HostId::current().unwrap();
        if foreign {
            host_id = HostId {
                hostname: ELSEWHERE.to_owned(),
                boot_id: ELSEWHERE.to_owned(),
            };
        }
        let file = DaemonFile {
            port: 1,
            pid: 1,
            makima_version: String::new(),
            protocol_version: 1,
            worker_protocol_version: PROTOCOL_VERSION,
            host_id,
            token: String::new(),
        };
        fs::write(daemon_file(&home), serde_json::to_vec(&file).unwrap()).unwrap();
    }
    let (tab, turn) = Tab::asking(&home, None);
    tab.rc();
    let told = tab.wait_notice(NOT_HANDED_OVER);
    assert!(told.contains(&reason.to_string()), "{told}");
    turn.finish(ANSWER);
    tab.client.wait_for_record(ANSWER);
}

#[test]
fn rc_refuses_a_daemon_that_speaks_another_worker_protocol() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let text = fs::read(daemon_file(&home)).unwrap();
    let mut file: DaemonFile = serde_json::from_slice(&text).unwrap();
    file.worker_protocol_version = NEWER_PROTOCOL;
    fs::write(daemon_file(&home), serde_json::to_vec(&file).unwrap()).unwrap();
    let tab = Tab::open(&home, None);
    tab.rc();
    let told = tab.wait_notice(NOT_HANDED_OVER);
    assert!(told.contains(&NEWER_PROTOCOL.to_string()), "{told}");
    host.stop();
}

/// The provider of the turns that the handover waits through.
fn finish_and_check(home: &Home, turn: Turn, session: &str) {
    turn.finish(ANSWER);
    wait_stored(home, session, ANSWER);
    let store = store(home);
    assert_eq!(stored(&store, session, PROMPT), 1);
    assert_eq!(stored(&store, session, ANSWER), 1);
}

#[test]
fn rc_waits_on_prompt() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (tab, turn) = Tab::asking(&home, None);
    turn.call("bash", &json!({ "command": "true" }));
    let request = tab.client.wait_for_request(PERMISSION);

    tab.rc();

    tab.wait_pending("bash");
    assert!(host.threads.list().is_empty());
    let allowed = &request["params"]["options"][0]["optionId"];
    let selected = json!({ "outcome": { "outcome": "selected", "optionId": allowed } });
    tab.client.answer(&request, selected);
    tab.wait_handover("done");
    finish_and_check(&home, home.provider.next_turn(), &tab.session);
    assert_eq!(host.pid(&tab.session), tab.pid());
    host.stop();
}

/// Its agent has the answer that it runs, but not what comes of it.
#[test]
fn rc_waits_for_a_call_in_the_background() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let (tab, turn) = Tab::asking(&home, None);
    turn.call("bash", &json!({ "command": WAITS, "background": true }));
    home.provider.next_turn().finish(ANSWER);
    tab.client.wait_for_record(ANSWER);

    tab.rc();

    tab.wait_pending("bash");
    assert!(host.threads.list().is_empty());
    fs::write(home.place.project().join("go"), "").unwrap();
    let told = home.provider.next_turn();
    assert!(told.request.contains("went"));
    tab.wait_handover("done");
    told.finish("thanks");
    wait_stored(&home, &tab.session, "thanks");
    host.stop();
}

#[test]
fn rc_cancel() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let (tab, turn) = Tab::asking(&home, None);
    turn.call("bash", &json!({ "command": WAITS }));
    let started = home.place.project().join("started");
    poll_until("bash to run", || started.exists());
    tab.rc();
    tab.wait_pending("bash");

    tab.rc();

    tab.wait_told("none", CALLED_OFF);
    fs::write(home.place.project().join("go"), "").unwrap();
    finish_and_check(&home, home.provider.next_turn(), &tab.session);
    assert!(host.threads.list().is_empty());
    assert_eq!(home.place.lease(&tab.session), None);
    assert!(has_database_open(tab.pid()));
    let (session, pid) = (tab.session.clone(), tab.pid());
    tab.leave();
    poll_until("the worker to go with its makima", || !is_running(pid));
    assert!(home.place.is_free(&session));
    host.stop();
}

#[derive(Clone, Copy, PartialEq)]
enum Side {
    Worker,
    Daemon,
}

/// Whose the session is once one side is gone.
#[derive(Clone, Copy, PartialEq)]
enum Then {
    /// The worker's, which goes on for its makima.
    Makimas,
    /// The daemon's, which continues it, now or when it starts again.
    Daemons,
    /// Nobody's: any makima can open it.
    Nobodys,
}

use Side::{Daemon, Worker};
use Then::{Daemons, Makimas, Nobodys};

/// {halted} stands still at {step} when {killed} dies.
#[test_case(Worker, "asked", Worker, Nobodys ; "worker_dies_when_it_asked")]
#[test_case(Worker, "asked", Daemon, Makimas ; "daemon_dies_when_it_was_asked")]
#[test_case(Worker, "quiet", Worker, Nobodys ; "worker_dies_at_the_quiet_point")]
#[test_case(Worker, "quiet", Daemon, Makimas ; "daemon_dies_at_the_quiet_point")]
#[test_case(Worker, "saved", Worker, Nobodys ; "worker_dies_when_all_is_saved")]
#[test_case(Worker, "saved", Daemon, Makimas ; "daemon_dies_when_all_is_saved")]
#[test_case(Worker, "held", Worker, Nobodys ; "worker_dies_with_the_store_held")]
#[test_case(Worker, "held", Daemon, Makimas ; "daemon_dies_with_the_store_held")]
#[test_case(Worker, "claimed", Worker, Nobodys ; "worker_dies_when_the_lease_moved")]
#[test_case(Worker, "claimed", Daemon, Makimas ; "daemon_dies_when_the_lease_moved")]
#[test_case(Worker, "sent", Worker, Daemons ; "worker_dies_when_the_token_is_sent")]
#[test_case(Worker, "sent", Daemon, Daemons ; "daemon_dies_when_it_has_the_token")]
#[test_case(Worker, "adopted", Worker, Daemons ; "worker_dies_before_it_lets_go")]
#[test_case(Worker, "adopted", Daemon, Daemons ; "daemon_dies_before_the_worker_lets_go")]
#[test_case(Worker, "released", Worker, Daemons ; "worker_dies_right_after")]
#[test_case(Worker, "released", Daemon, Daemons ; "daemon_dies_right_after")]
#[test_case(Daemon, "adopting", Worker, Nobodys ; "worker_dies_before_the_daemon_connects")]
#[test_case(Daemon, "adopting", Daemon, Nobodys ; "daemon_dies_before_it_connects")]
#[test_case(Daemon, "connected", Worker, Daemons ; "worker_dies_before_the_token_is_stored")]
#[test_case(Daemon, "connected", Daemon, Nobodys ; "daemon_dies_before_it_stored_the_token")]
#[test_case(Daemon, "stored", Worker, Daemons ; "worker_dies_when_the_token_is_stored")]
#[test_case(Daemon, "stored", Daemon, Daemons ; "daemon_dies_when_it_stored_the_token")]
fn rc_handoff_failure(halted: Side, step: &'static str, killed: Side, then: Then) {
    let home = Home::new();
    let halt = Halt::at(&home, step);
    let halt_of = |side| (halted == side).then_some(&halt);
    let mut daemon = DaemonProcess::start(&home.place, halt_of(Daemon));
    let (mut tab, turn) = Tab::asking(&home, halt_of(Worker));
    let session = tab.session.clone();
    tab.rc();
    halt.wait();
    if step == "sent" {
        // The daemon goes on by itself here.
        poll_until("the token to be stored", || {
            home.place.lease(&session).is_some()
        });
    }

    match killed {
        Worker => {
            tab.worker.kill().unwrap();
            tab.worker.wait().unwrap();
        }
        Daemon => daemon.kill(),
    }
    if halted != killed {
        halt.go_on();
    }

    let mut next_daemon = None;
    let goes_on = match then {
        Makimas => {
            tab.wait_notice(NOT_HANDED_OVER);
            assert!(has_database_open(tab.pid()));
            assert!(!home.place.is_free(&session), "nobody has the lease");
            assert_eq!(home.place.lease(&session), None);
            turn
        }
        Daemons => {
            turn.assert_cancelled();
            poll_until("the first worker to leave", || !is_running(tab.pid()));
            if killed == Daemon {
                next_daemon = Some(Host::start(&home.place));
            }
            home.provider.next_turn()
        }
        Nobodys => {
            turn.assert_cancelled();
            poll_until("the first worker to leave", || !is_running(tab.pid()));
            poll_until("the lease to lapse", || home.place.is_free(&session));
            assert_eq!(home.place.lease(&session), None);
            tab = Tab::resume(&home, &session);
            home.provider.next_turn()
        }
    };
    assert!(goes_on.request.contains(PROMPT));
    if let Some(host) = &next_daemon {
        host.wait_working(&session);
    }
    finish_and_check(&home, goes_on, &session);
    assert_eq!(tab.session, session);
    if let Some(host) = next_daemon {
        host.wait_idle(&session);
        host.stop();
    }
}

/// The model asks for a tool while nobody knows whose the session is. The tool
/// would run in a worker that has to go, beside the one that goes on.
#[test_case("sent" ; "before_the_answer")]
#[test_case("adopted" ; "after_the_daemon_said_yes")]
fn a_lost_handover_starts_no_tool(step: &'static str) {
    let home = Home::new();
    home.set_init(YOLO);
    let halt = Halt::at(&home, step);
    let mut daemon = DaemonProcess::start(&home.place, None);
    let (tab, turn) = Tab::asking(&home, Some(&halt));
    tab.rc();
    halt.wait();
    poll_until("the token to be stored", || {
        home.place.lease(&tab.session).is_some()
    });
    turn.call("bash", &json!({ "command": "touch too-late" }));
    tab.client
        .wait_for("the call to reach the worker", |message| {
            message.to_string().contains("too-late")
        });
    daemon.kill();
    halt.go_on();
    poll_until("the worker to leave", || !is_running(tab.pid()));

    let host = Host::start(&home.place);
    let next = home.provider.next_turn();
    assert!(!home.place.project().join("too-late").exists());
    finish_and_check(&home, next, &tab.session);
    host.stop();
}

/// The worker of the makima keeps what it was started with. Those after it, which the daemon starts,
/// have to be held to the same.
#[test]
fn a_handed_over_session_keeps_its_restrictions_in_every_later_worker() {
    const RULE: &str = "only ever, read";
    let home = Home::new();
    let mut host = Host::start(&home.place);
    let added = format!("--append-system-prompt={RULE}");
    let flags = ["--disallowed-tools=bash,write", added.as_str(), "--yolo"];
    let tab = Tab::open_with(&home, &home.place.project(), &flags);
    let session = tab.session.clone();
    tab.rc();
    tab.wait_told("done", HANDED_OVER);
    tab.leave();
    let rests = |host: &Host| {
        poll_until("the worker to rest", || {
            host.pass(IDLE_LIMIT);
            host.info(&session).state == ThreadState::Resting
        });
    };
    rests(&host);
    for _ in 0..2 {
        host.prompt(&session, PROMPT);
        let turn = home.provider.next_turn();
        let asked: Value = serde_json::from_str(&turn.request).unwrap();
        let tools = asked["tools"].as_array().unwrap().iter();
        let tools: Vec<_> = tools
            .filter_map(|tool| tool["function"]["name"].as_str())
            .collect();
        assert!(tools.contains(&"read"), "{tools:?}");
        for forbidden in ["bash", "write"] {
            assert!(
                !tools.contains(&forbidden),
                "{forbidden} is back: {tools:?}"
            );
        }
        assert!(turn.request.contains(RULE), "the added prompt is gone");
        let argv = fs::read(format!("/proc/{}/cmdline", host.pid(&session))).unwrap();
        let argv = String::from_utf8(argv).unwrap();
        assert!(!argv.contains("--yolo"), "it counts for one run: {argv}");
        turn.finish(ANSWER);
        host.wait_idle(&session);
        host.stop();
        host = Host::start(&home.place);
    }
    host.stop();
}

/// Its project may have a sandbox of its own.
#[test]
fn a_session_from_below_a_project_belongs_to_it() {
    let home = plugins::home();
    let host = Host::start(&home.place);
    let mut cli = plugins::Cli::new(&home);
    let project: ProjectInfo = cli
        .ask(&Request::AddProject {
            path: home.place.project().to_string_lossy().into_owned(),
            name: None,
        })
        .unwrap();
    plugins::compose(&home, &plugins::sandboxed(&project.id));
    cli.reload().unwrap();
    let below = home.place.project().join("crates/one");
    fs::create_dir_all(&below).unwrap();
    let tab = Tab::open_with(&home, &below, &[]);
    let session = tab.session.clone();
    tab.rc();
    tab.wait_told("done", HANDED_OVER);
    assert_eq!(host.info(&session).project, Some(project.id));
    tab.leave();
    poll_until("the worker to rest", || {
        host.pass(IDLE_LIMIT);
        host.info(&session).state == ThreadState::Resting
    });

    host.prompt(&session, PROMPT);
    home.provider.next_turn().finish(ANSWER);
    host.wait_idle(&session);
    assert_eq!(
        plugins::mark(&host, &session).as_deref(),
        Some(plugins::SANDBOX)
    );
    host.stop();
}

/// `daemon_recovery` for a session that was handed over a moment ago.
#[test]
fn daemon_recovery_keeps_the_lease_of_a_handed_over_session() {
    let home = Home::new();
    let mut daemon = DaemonProcess::start(&home.place, None);
    let (tab, turn) = Tab::asking(&home, None);
    tab.rc();
    tab.wait_handover("done");
    let lease = home.place.lease(&tab.session).unwrap();
    daemon.kill();
    turn.assert_cancelled();
    let host = Host::start(&home.place);
    let again = home.provider.next_turn();
    assert_eq!(home.place.lease(&tab.session).unwrap().token, lease.token);
    finish_and_check(&home, again, &tab.session);
    host.stop();
}

/// The daemon tells what runs, and lets go of what nobody needs. A makima that
/// is still there counts, although it does not come through the daemon.
#[test]
fn an_adopted_worker_is_a_worker_of_the_daemon() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let (tab, turn) = Tab::asking(&home, None);
    let (session, pid) = (tab.session.clone(), tab.pid());
    tab.rc();
    tab.wait_told("done", HANDED_OVER);
    assert_eq!(host.pid(&session), pid);
    assert!(!has_database_open(pid));

    // Its tools and its provider work as before.
    let written = home.place.project().join("written");
    turn.call("write", &json!({ "path": written, "content": FOUND }));
    let next = home.provider.next_turn();
    assert_eq!(fs::read_to_string(written).unwrap(), FOUND);
    finish_and_check(&home, next, &session);
    host.wait_idle(&session);

    tab.rc();
    tab.client.wait_for(DAEMONS_ALREADY, |message| {
        message["id"] == 4 && message.to_string().contains(DAEMONS_ALREADY)
    });
    for (id, method) in [(5, SHUTDOWN), (6, SESSION_CLOSE)] {
        let params = json!({ "session_id": session, "reason": "parked" });
        tab.client
            .send(json!({ "id": id, "method": method, "params": params }));
        assert_eq!(tab.client.answer_to(id)["result"]["kept"], true);
    }
    let named = json!({ "session_id": session });
    tab.client
        .send(json!({ "id": 7, "method": SESSION_DELETE, "params": named }));
    assert!(tab.client.answer_to(7)["error"].is_object());

    let other = host.thread(&home);
    host.pass(IDLE_LIMIT);
    host.wait_resting(&other);
    assert_eq!(host.pid(&session), pid, "the makima looks at it");
    tab.leave();
    poll_until("the makima to be gone for the daemon", || {
        host.pass(IDLE_LIMIT);
        host.info(&session).state == ThreadState::Resting
    });
    assert!(!is_running(pid));

    host.prompt(&session, "and then?");
    let resumed = home.provider.next_turn();
    assert!(resumed.request.contains(ANSWER));
    resumed.finish("that is all");
    host.wait_idle(&session);
    host.stop();
}

fn open_tui(home: &Home, args: &[&str]) -> Tui {
    let mut command = home.command();
    command.env("TERM", "xterm-256color");
    command.arg(MODEL_ARG).args(args);
    Tui::open(command)
}

/// Shows {session} in a makima that got it from the daemon.
pub(super) fn open_attached(home: &Home, args: &[&str]) -> Tui {
    let tui = open_tui(home, args);
    tui.wait_for_text(ON_DAEMON);
    assert!(tui.workers().is_empty(), "nothing of the project runs here");
    tui
}

fn leave_to_daemon(mut tui: Tui) {
    tui.type_keys(INTERRUPT);
    tui.wait_for_word(KEPT_BY_DAEMON);
    assert!(tui.wait().success());
}

fn assert_refused(tui: Tui) {
    tui.wait_for_word(OPEN_ELSEWHERE_MSG);
    assert!(!tui.wait().success());
}

fn command_line(tui: &mut Tui, command: &str) {
    tui.type_keys(command.as_bytes());
    tui.type_keys(ENTER);
}

/// The one task that `task_spawn` answered with. The tools of the request talk
/// of task ids too.
fn task_id(request: &str) -> String {
    let request: Value = serde_json::from_str(request).unwrap();
    let messages = request["messages"].as_array().unwrap();
    let answers = messages.iter().filter(|message| message["role"] == "tool");
    let told: Vec<&str> = answers
        .filter_map(|message| message["content"].as_str())
        .collect();
    let [spawned] = told.as_slice() else {
        panic!("{messages:?}");
    };
    let spawned: Value = serde_json::from_str(spawned).unwrap();
    spawned["task_id"].as_str().unwrap().to_owned()
}

#[test]
fn rc_mid_turn() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let spawn = json!({ "description": "a look", "prompt": SUBTASK });
    home.provider.next_turn().call("task_spawn", &spawn);
    let turns = [home.provider.next_turn(), home.provider.next_turn()];
    let (parent, child): (Vec<_>, Vec<_>) = turns
        .into_iter()
        .partition(|turn| turn.request.contains(PROMPT));
    let ([parent], [child]) = (
        <[Turn; 1]>::try_from(parent).ok().unwrap(),
        <[Turn; 1]>::try_from(child).ok().unwrap(),
    );
    let wait = json!({ "task_id": task_id(&parent.request) });
    let command = format!(
        "touch started; {}; echo {LIVE}; {WAITS}",
        until_there("live")
    );
    let bash = json!({ "command": command });
    parent.call_all(&[("bash", &bash), ("task_wait", &wait)]);
    let project = home.place.project();
    poll_until("bash to run", || project.join("started").exists());
    let worker = tui.worker();

    command_line(&mut tui, RC);

    tui.wait_for_text(TO_DAEMON);
    fs::write(project.join("live"), "").unwrap();
    tui.wait_for_word(LIVE);
    child.finish(FOUND);
    assert!(host.threads.list().is_empty(), "bash runs still");
    fs::write(project.join("go"), "").unwrap();
    let last = home.provider.next_turn();
    assert!(last.request.contains(FOUND) && last.request.contains("went"));
    tui.wait_for_text(ON_DAEMON);

    // The terminal closes, with the makima in it.
    tui.terminal.take();
    signal(tui.child.id(), libc::SIGHUP);
    tui.wait();
    let threads = host.threads.list();
    let [thread] = threads.as_slice() else {
        panic!("{threads:?}");
    };
    let session = thread.session_id.clone();
    assert_eq!(host.pid(&session), worker);
    assert!(!has_database_open(worker));
    finish_and_check(&home, last, &session);
    host.wait_idle(&session);
    host.stop();
    assert!(!is_running(worker));
}

#[test]
fn a_plugin_answers_in_its_window_after_rc() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);

    // The list of commands takes no Enter while it asks the worker how the text
    // could go on.
    let ask = |tui: &mut Tui, command: &str| {
        tui.type_keys(command.as_bytes());
        tui.wait_for_text(" why");
        loop {
            tui.type_keys(ENTER);
            if let Ok(turn) = home.provider.turns.recv_timeout(ENTER_LOST) {
                return turn;
            }
        }
    };
    let question = ask(&mut tui, "/btw why is that?");
    assert!(question.request.contains(ANSWER));
    tui.wait_for_text("Q: why is that?");
    question.say("because of");
    tui.wait_for_text("because of");
    question.finish(" the milk");
    tui.wait_for_text("because of the milk");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame("because of the milk", false);

    let question = ask(&mut tui, "/btw why now?");
    tui.wait_for_text("Q: why now?");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame("Q: why now?", false);
    question.assert_cut_off();
    leave_to_daemon(tui);
    host.stop();
}

#[test]
fn a_makima_that_quits_leaves_the_daemon_its_session() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut tui = open_tui(&home, &[]);
    let worker = tui.worker();
    tui.wait_for_word(PROMPT_MARK);
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);
    tui.type_keys(INTERRUPT);
    tui.wait_for_word(KEPT_BY_DAEMON);
    assert!(tui.wait().success());
    assert!(is_running(worker));
    host.stop();
}

/// `daemon_death` for a session whose makima is still there.
#[test]
fn daemon_death_shows_in_the_makima_that_handed_over() {
    let home = Home::new();
    let mut daemon = DaemonProcess::start(&home.place, None);
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let worker = tui.worker();
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);
    daemon.kill();
    turn.assert_cancelled();
    poll_until("the worker to leave", || !is_running(worker));
    tui.wait_for_text(DAEMON_LOST);
}

#[test]
fn a_makima_shows_a_session_that_the_daemon_works_on() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    let worker = host.pid(&session);
    let phone = host.attach(&session);

    let mut tui = open_attached(&home, &["-c", &session]);
    // The notice is gone from the screen after a moment.
    poll_until("the notice of the flags", || {
        home.log().contains("without these flags: --model")
    });
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);
    phone.wait_for_record(ANSWER);

    command_line(&mut tui, "and now?");
    let turn = home.provider.next_turn();
    assert!(turn.request.contains("and now?"));
    turn.finish("said to both");
    tui.wait_for_text("said to both");
    phone.wait_for_record("said to both");

    host.wait_idle(&session);
    leave_to_daemon(tui);
    assert!(!home.log().contains(INTERRUPTED), "the turn was running");
    assert_eq!(host.pid(&session), worker);
    host.prompt(&session, "still there?");
    home.provider.next_turn().finish("still here");
    phone.wait_for_record("still here");
    host.stop();
}

/// A tab beside it is one of this makima, in the folder of the session.
#[test]
fn a_new_session_in_an_attached_tab_leaves_the_thread_alone() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    turn.finish(ANSWER);
    host.wait_idle(&session);
    let worker = host.pid(&session);
    let mut tui = open_attached(&home, &["-c", &session]);

    command_line(&mut tui, "/new");

    tui.wait_for_frame(ON_DAEMON, false);
    let own = tui.worker();
    let folder = fs::read_link(format!("/proc/{own}/cwd")).unwrap();
    assert_eq!(folder, home.place.project());
    assert_eq!(host.pid(&session), worker);
    drop(tui);
    host.stop();
}

#[test]
fn the_last_session_goes_on_in_a_new_worker_of_the_daemon() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    turn.finish(ANSWER);
    host.wait_idle(&session);
    host.pass(IDLE_LIMIT);
    host.wait_resting(&session);

    let tui = open_attached(&home, &["-l"]);
    tui.wait_for_text(ANSWER);
    host.wait_idle(&session);
    leave_to_daemon(tui);
    host.stop();
}

#[test]
fn a_session_of_the_daemon_is_picked_like_any_other() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    turn.finish(ANSWER);
    host.wait_idle(&session);

    let mut tui = open_tui(&home, &["-c"]);
    tui.wait_for_text(PROMPT);
    // The first row is the empty session that makima starts with.
    tui.type_keys(b"\x1b[B");
    tui.type_keys(ENTER);
    tui.wait_for_text(ON_DAEMON);
    tui.wait_for_text(ANSWER);
    leave_to_daemon(tui);
    host.stop();
}

/// Without the daemon its session opens here, and the next daemon does not get in the way.
#[test]
fn a_session_opens_here_once_the_daemon_stopped() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    host.stop();
    turn.assert_cancelled();

    let mut tui = open_tui(&home, &["-c", &session]);
    let turn = home.provider.next_turn();
    tui.wait_for_frame(ON_DAEMON, false);
    let host = Host::start(&home.place);
    poll_until("the daemon to give it up", || {
        home.place.lease(&session).is_none()
    });
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);

    assert_refused(open_tui(&home, &["-c", &session]));
    command_line(&mut tui, "are you there?");
    home.provider.next_turn().finish("undisturbed");
    tui.wait_for_text("undisturbed");
    drop(tui);
    host.stop();
}

/// Nobody released the lease of its session.
#[test]
fn a_session_opens_here_after_the_daemon_crashed() {
    let home = Home::new();
    let doomed = super::Doomed::start(&home.place);
    let session = doomed.session.clone();
    let turn = home.provider.next_turn();
    doomed.kill();
    turn.assert_cancelled();

    let tui = open_tui(&home, &["-c", &session]);
    home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
}

#[test]
fn an_attached_tab_goes_on_here_when_its_daemon_died() {
    let home = Home::new();
    let doomed = super::Doomed::start(&home.place);
    let turn = home.provider.next_turn();
    let mut tui = open_attached(&home, &["-c", &doomed.session.clone()]);
    doomed.kill();
    turn.assert_cancelled();
    tui.wait_for_text(DAEMON_LOST);

    tui.type_keys(ENTER);
    home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui.wait_for_frame(ON_DAEMON, false);
}

#[test]
fn a_session_of_another_makima_is_refused_beside_a_daemon() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (tab, turn) = Tab::asking(&home, None);
    wait_stored(&home, &tab.session, PROMPT);
    assert_refused(open_tui(&home, &["-c", &tab.session]));
    turn.finish(ANSWER);
    tab.client.wait_for_record(ANSWER);
    tab.leave();
    host.stop();
}

/// There is nobody to show the thread to, so it says how to write to it.
#[test_case(&["--print", "--input-format=stream-json", "--output-format=stream-json"], true ; "sdk")]
#[test_case(&["acp"], false ; "acp")]
fn a_mode_without_a_tui_names_the_daemon(args: &[&str], by_flag: bool) {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    let mut command = home.command();
    command.arg(MODEL_ARG).args(args);
    if by_flag {
        command.args(["-c", &session]);
    }
    let mut process = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    if !by_flag {
        let mut stdin = process.stdin.take().unwrap();
        let load = json!({ "sessionId": session, "cwd": home.place.project(), "mcpServers": [] });
        for (id, method, params) in [
            (1, "initialize", json!({ "protocolVersion": 1 })),
            (2, "session/load", load),
        ] {
            let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
            writeln!(stdin, "{request}").unwrap();
        }
    }
    let output = process.wait_with_output().unwrap();
    let told = [output.stdout, output.stderr].concat();
    let told = String::from_utf8(told).unwrap();
    let hint = format!("makima ukai thread send {session} <MESSAGE>");
    assert!(told.contains(&hint), "{told}");
    turn.finish(ANSWER);
    host.wait_idle(&session);
    host.stop();
}

/// The terminal reader once left keys unread that came with a resize, until the next key.
#[test]
fn keys_that_come_with_a_resize_arrive() {
    const ROUNDS: usize = 26;
    let home = Home::new();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    let mut typed = String::new();
    for (round, key) in ('a'..='z').take(ROUNDS).enumerate() {
        tui.resize(if round % 2 == 0 { 117 } else { 118 });
        tui.type_keys(key.to_string().as_bytes());
        typed.push(key);
        tui.wait_for_text(&typed);
    }
}

/// Another makima took the session while the daemon was away, so it is not the daemon's to go on.
#[test]
fn a_session_that_a_makima_took_meanwhile_is_given_up() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    host.stop();
    turn.assert_cancelled();
    let tab = Tab::resume(&home, &session);
    let turn = home.provider.next_turn();

    let host = Host::start(&home.place);
    poll_until("the daemon to give it up", || {
        home.place.lease(&session).is_none()
    });
    turn.finish(ANSWER);
    tab.client.wait_for_record(ANSWER);
    tab.leave();
    host.stop();
}
