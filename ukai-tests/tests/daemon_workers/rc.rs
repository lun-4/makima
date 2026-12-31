//! `/rc`: a session of a makima closes there, and the daemon opens it.
//!
//! Where a test kills one side, that side or the other one waits at a named step
//! of the handover (`makima_storage::halt`), so no case depends on timing.

use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use makima_protocol::hello::PROTOCOL_VERSION;
use makima_storage::halt::HALT_ENV;
use makima_storage::session_lock::OPEN_ELSEWHERE_MSG;
use makima_storage::store::{SqliteStore, Store};
use makima_store_remote::discovery::HostId;
use makima_ui::KEPT_BY_DAEMON;
use serde_json::{Value, json};
use test_case::test_case;
use ukai_daemon::{DaemonFile, IDLE_LIMIT, ThreadState};
use ukai_protocol::{ProjectInfo, Request};

use super::plugins;
use super::terminal::Tui;
use super::{
    ANSWER, BROKEN_INIT, HOME_ENV, Home, Host, PORT_ENV, PROMPT, Place, READY, Turn, WAITS, YOLO,
    can_look_into_workers, has_database_open, is_running, poll_until, signal, until_there,
};

pub(super) const MODEL_ARG: &str = "--model=mock/slow";
const RC: &str = "/rc";
const RC_STOP: &str = "/rc stop";
const DAEMON_FILE: &str = "daemon.json";
const ELSEWHERE: &str = "elsewhere";
const NEWER_PROTOCOL: u32 = 99;
pub(super) const ENTER: &[u8] = b"\r";
pub(super) const ESCAPE: &[u8] = b"\x1b";
pub(super) const INTERRUPT: &[u8] = b"\x03";
const PROMPT_MARK: &str = "❯";
const ON_DAEMON: &str = "[daemon]";
const TO_DAEMON: &str = "[to daemon, after";
const HERE_AGAIN: &str = "stays here";
const DRAFT: &str = "half-a-thought";
const SUBTASK: &str = "look into it";
const FOUND: &str = "nothing was found";
/// In the notice of turns that go on after a restart.
const INTERRUPTED: &str = "interrupted turns";
const DAEMON_LOST: &str = "The ukai daemon stopped";
/// Makima names the thread so that serves its own sessions.
const HOST_THREAD: &str = "worker";
const LIVE: &str = "still-counting";
/// By then a command that was entered has reached the provider.
const ENTER_LOST: Duration = Duration::from_secs(10);
/// Opens another tab beside the one in front.
const TAB_COMMAND: &str = "makima.api.register_command({
    name = '/tab', description = 'another tab', tui_only = true,
    handler = function()
        makima.session.new({ focus = true })
        makima.notify('the other tab is open')
    end,
})
makima.api.register_command({
    name = '/first', description = 'the first tab', tui_only = true,
    handler = function() makima.session.focus(makima.session.live()[1].id) end,
})";
/// What `/tab` says once keys go to the new tab. It waits for the turn that still ends.
const TAB_IS_OPEN: &str = "the other tab is open";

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

pub(super) fn store(home: &Home) -> SqliteStore {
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
    home.place.ukai().join(DAEMON_FILE)
}

/// A makima with a session that has an answer.
fn answered(home: &Home, args: &[&str]) -> Tui {
    answered_by(home.command(), home, args)
}

fn answered_by(command: Command, home: &Home, args: &[&str]) -> Tui {
    let tui = open_by(command, &[&["--prompt", PROMPT], args].concat());
    home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui
}

/// The one session that the daemon has.
fn only_thread(host: &Host) -> String {
    let threads = host.threads.list();
    let [thread] = threads.as_slice() else {
        panic!("{threads:?}");
    };
    thread.session_id.clone()
}

/// The one session that there is.
pub(super) fn only_session(home: &Home) -> String {
    let sessions = store(home).list(&Default::default()).unwrap();
    let [session] = sessions.as_slice() else {
        panic!("not one session");
    };
    session.id.to_string()
}

fn arguments(pid: u32) -> String {
    let argv = fs::read(format!("/proc/{pid}/cmdline")).unwrap();
    String::from_utf8(argv).unwrap()
}

fn environment(pid: u32) -> String {
    let env = fs::read(format!("/proc/{pid}/environ")).unwrap();
    String::from_utf8_lossy(&env).into_owned()
}

fn rest(host: &Host, session: &str) {
    poll_until("the worker to rest", || {
        host.pass(IDLE_LIMIT);
        host.info(session).state == ThreadState::Resting
    });
}

/// Every file below {folder} that has {text} in it.
fn files_with(folder: &Path, text: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut folders = vec![folder.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(folder).unwrap().flatten() {
            let (path, kind) = (entry.path(), entry.file_type().unwrap());
            if kind.is_dir() {
                folders.push(path);
            } else if kind.is_file()
                && fs::read(&path)
                    .unwrap_or_default()
                    .windows(text.len())
                    .any(|part| part == text.as_bytes())
            {
                found.push(path);
            }
        }
    }
    found
}

#[test_case(false ; "it_never_ran")]
#[test_case(true ; "it_runs_on_another_machine")]
fn rc_without_a_daemon_changes_nothing(elsewhere: bool) {
    let home = Home::new();
    if elsewhere {
        let file = DaemonFile {
            port: 1,
            pid: 1,
            makima_version: String::new(),
            protocol_version: 1,
            worker_protocol_version: PROTOCOL_VERSION,
            host_id: HostId {
                hostname: ELSEWHERE.to_owned(),
                boot_id: ELSEWHERE.to_owned(),
            },
            token: String::new(),
        };
        fs::create_dir_all(home.place.ukai()).unwrap();
        fs::write(daemon_file(&home), serde_json::to_vec(&file).unwrap()).unwrap();
    }
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    command_line(&mut tui, RC);
    tui.wait_for_text(HERE_AGAIN);
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui.wait_for_frame(TO_DAEMON, false);
}

#[test]
fn rc_refuses_a_daemon_that_speaks_another_worker_protocol() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let text = fs::read(daemon_file(&home)).unwrap();
    let mut file: DaemonFile = serde_json::from_slice(&text).unwrap();
    file.worker_protocol_version = NEWER_PROTOCOL;
    let mut tui = answered(&home, &[]);
    fs::write(daemon_file(&home), serde_json::to_vec(&file).unwrap()).unwrap();
    command_line(&mut tui, RC);
    tui.wait_for_text(HERE_AGAIN);
    assert!(host.threads.list().is_empty());
    drop(tui);
    host.stop();
}

/// Its agent has the answer that the job runs, but not what comes of it. What
/// the user writes meanwhile goes along.
#[test]
fn rc_waits_for_the_turn_and_then_for_the_job_in_the_background() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let job = json!({ "command": WAITS, "background": true });
    home.provider.next_turn().call("bash", &job);
    let turn = home.provider.next_turn();
    let started = home.place.project().join("started");
    poll_until("the job to run", || started.exists());

    command_line(&mut tui, RC);

    tui.wait_for_text(TO_DAEMON);
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui.type_keys(DRAFT.as_bytes());
    tui.wait_for_text(DRAFT);
    tui.wait_for_text(TO_DAEMON);
    assert!(host.threads.list().is_empty(), "the job runs still");
    fs::write(home.place.project().join("go"), "").unwrap();
    let told = home.provider.next_turn();
    assert!(told.request.contains("went"));
    told.finish("thanks");
    tui.wait_for_text(ON_DAEMON);
    tui.wait_for_text(DRAFT);
    tui.wait_for_text(ANSWER);
    let session = only_thread(&host);
    assert_eq!(stored(&store(&home), &session, PROMPT), 1);
    assert_eq!(stored(&store(&home), &session, "thanks"), 1);
    assert!(tui.children().is_empty());
    // The first one is for the draft.
    tui.type_keys(INTERRUPT);
    tui.wait_for_frame(DRAFT, false);
    leave_to_daemon(tui);
    host.stop();
}

#[test]
fn rc_stop_ends_the_job_that_it_waits_for() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let job = json!({ "command": WAITS, "background": true });
    home.provider.next_turn().call("bash", &job);
    home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
    command_line(&mut tui, RC);
    tui.wait_for_text(TO_DAEMON);

    // Its agent hears of it.
    let told = command_until_turn(&home, &mut tui, RC_STOP, "stop");
    told.finish("then not");
    tui.wait_for_text(ON_DAEMON);
    tui.wait_for_text("then not");
    leave_to_daemon(tui);
    host.stop();
}

#[test]
fn rc_again_calls_it_off() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    turn.call("bash", &json!({ "command": WAITS }));
    let started = home.place.project().join("started");
    poll_until("bash to run", || started.exists());
    command_line(&mut tui, RC);
    tui.wait_for_text(TO_DAEMON);

    command_line(&mut tui, RC);

    tui.wait_for_frame(TO_DAEMON, false);
    fs::write(home.place.project().join("go"), "").unwrap();
    home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
    assert!(host.threads.list().is_empty());
    assert!(has_database_open(tui.child.id()));
    drop(tui);
    host.stop();
}

/// The other tab has nothing to do with it.
#[test]
fn another_tab_goes_on_while_one_goes_to_the_daemon() {
    let home = Home::new();
    home.set_init(TAB_COMMAND);
    let host = Host::start(&home.place);
    let mut tui = answered(&home, &[]);
    command_line(&mut tui, "/tab");
    tui.wait_for_text(TAB_IS_OPEN);
    command_line(&mut tui, "beside it");
    let beside = home.provider.next_turn();
    assert!(beside.request.contains("beside it"));
    command_line(&mut tui, "/first");
    tui.wait_for_text(ANSWER);

    command_line(&mut tui, RC);

    tui.wait_for_text(ON_DAEMON);
    beside.finish("not disturbed");
    command_line(&mut tui, "are you there?");
    let turn = home.provider.next_turn();
    assert!(turn.request.contains(ANSWER) && turn.request.contains("are you there?"));
    turn.finish("on the daemon");
    tui.wait_for_text("on the daemon");
    let there = only_thread(&host);
    let sessions = store(&home).list(&Default::default()).unwrap();
    let other = sessions
        .iter()
        .find(|session| session.id.to_string() != there)
        .unwrap();
    wait_stored(&home, &other.id.to_string(), "not disturbed");
    drop(tui);
    host.stop();
}

#[derive(Clone, Copy, PartialEq)]
enum Side {
    Makima,
    Daemon,
}

/// Whose the session is once one side is gone.
#[derive(Clone, Copy, PartialEq)]
enum Then {
    /// The makima's, which opens it again.
    Makimas,
    Daemons,
    /// Nobody's: any makima can open it.
    Nobodys,
}

use Side::{Daemon, Makima};
use Then::{Daemons, Makimas, Nobodys};

/// {halted} stands still at {step} when {killed} dies.
#[test_case(Makima, "given", Makima, Nobodys ; "makima_dies_when_it_closed_the_session")]
#[test_case(Makima, "given", Daemon, Makimas ; "daemon_dies_before_it_hears_of_it")]
#[test_case(Daemon, "taking", Makima, Daemons ; "makima_dies_before_the_daemon_recorded_it")]
#[test_case(Daemon, "taking", Daemon, Makimas ; "daemon_dies_before_it_recorded_it")]
#[test_case(Daemon, "recorded", Makima, Daemons ; "makima_dies_when_the_daemon_recorded_it")]
#[test_case(Daemon, "recorded", Daemon, Makimas ; "daemon_dies_when_it_recorded_it")]
#[test_case(Daemon, "opened", Makima, Daemons ; "makima_dies_before_the_daemon_said_so")]
#[test_case(Daemon, "opened", Daemon, Makimas ; "daemon_dies_before_it_said_so")]
fn rc_handoff_failure(halted: Side, step: &'static str, killed: Side, then: Then) {
    let home = Home::new();
    let halt = Halt::at(&home, step);
    let halt_of = |side| (halted == side).then_some(&halt);
    let mut daemon = DaemonProcess::start(&home.place, halt_of(Daemon));
    let mut command = home.command();
    command.envs(halt_of(Makima).map(Halt::env));
    let mut tui = answered_by(command, &home, &[]);
    let session = only_session(&home);
    tui.type_keys(b"/rc");
    tui.type_keys(ENTER);
    halt.wait();

    match killed {
        Makima => {
            tui.child.kill().unwrap();
            tui.child.wait().unwrap();
        }
        Daemon => daemon.kill(),
    }
    if halted != killed {
        halt.go_on();
    }

    let mut next_daemon = None;
    match then {
        Makimas => {
            tui.wait_for_text(HERE_AGAIN);
            // The next one does not get in the way.
            next_daemon = Some(Host::start(&home.place));
        }
        Daemons => {
            poll_until("a worker of the daemon", || {
                home.place.lease(&session).is_some()
            });
            tui = open_attached(&home, &["-c", &session]);
        }
        Nobodys => {
            poll_until("the session to be free", || home.place.is_free(&session));
            assert_eq!(home.place.lease(&session), None);
            tui = open_tui(&home, &["-c", &session]);
        }
    }
    tui.wait_for_text(ANSWER);
    command_line(&mut tui, "go on");
    let turn = home.provider.next_turn();
    assert!(turn.request.contains(PROMPT) && turn.request.contains("go on"));
    turn.finish("here I am");
    tui.wait_for_text("here I am");
    let store = store(&home);
    for text in [PROMPT, ANSWER, "go on"] {
        assert_eq!(stored(&store, &session, text), 1, "{text}");
    }
    drop(tui);
    if let Some(host) = next_daemon {
        host.stop();
    }
}

/// The plugins of its folder do not load any more, so no worker starts.
#[test]
fn a_session_that_the_daemon_cannot_open_opens_here_again() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut tui = answered(&home, &[]);
    tui.type_keys(DRAFT.as_bytes());
    tui.wait_for_text(DRAFT);
    home.set_init(BROKEN_INIT);
    // In front of the draft, which is no part of the command.
    tui.type_keys(b"\x01\x0b");
    command_line(&mut tui, RC);
    tui.wait_for_text(HERE_AGAIN);
    tui.wait_for_frame(ON_DAEMON, false);
    assert!(host.threads.list().is_empty(), "it is on record nowhere");
    let session = only_session(&home);
    assert!(!home.place.is_free(&session));
    command_line(&mut tui, "still here?");
    let turn = home.provider.next_turn();
    assert!(turn.request.contains(ANSWER));
    turn.finish("yes");
    tui.wait_for_text("yes");
    drop(tui);
    host.stop();
}

/// What the makima was started with. What restricts the session holds in every
/// worker, and what allows more ends with the first one, as the environment of
/// the shell, which is nowhere to be found.
#[test]
fn flags_and_environment_go_along_as_far_as_they_hold() {
    const RULE: &str = "only ever, read";
    const SHELL_ONLY: &str = "SHELL_ONLY";
    const SECRET: &str = "a-secret-of-the-shell";
    if !can_look_into_workers() {
        return;
    }
    let home = Home::new();
    let host = Host::start(&home.place);
    let added = format!("--append-system-prompt={RULE}");
    let flags = ["--disallowed-tools=bash,write", added.as_str(), "--yolo"];
    let mut command = home.command();
    command.env(SHELL_ONLY, SECRET);
    let mut tui = answered_by(command, &home, &flags);
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);
    let session = only_thread(&host);
    let first = host.pid(&session);
    assert!(arguments(first).contains("--yolo"));
    assert!(environment(first).contains(SECRET));
    leave_to_daemon(tui);
    rest(&host, &session);

    host.prompt(&session, PROMPT);
    let turn = home.provider.next_turn();
    let asked: Value = serde_json::from_str(&turn.request).unwrap();
    let tools = asked["tools"].as_array().unwrap().iter();
    let tools: Vec<_> = tools
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    assert!(tools.contains(&"read"), "{tools:?}");
    for forbidden in ["bash", "write"] {
        assert!(!tools.contains(&forbidden), "{forbidden}: {tools:?}");
    }
    assert!(turn.request.contains(RULE), "the added prompt is gone");
    let second = host.pid(&session);
    assert!(!arguments(second).contains("--yolo"));
    assert!(!environment(second).contains(SHELL_ONLY));
    turn.finish(ANSWER);
    host.wait_idle(&session);
    host.stop();
    assert_eq!(files_with(&home.place.0, SECRET), Vec::<PathBuf>::new());
}

/// Its project may have a sandbox of its own.
#[test]
fn a_session_from_below_a_project_belongs_to_it() {
    if !can_look_into_workers() {
        return;
    }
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
    let mut command = home.command();
    command.current_dir(&below);
    let mut tui = answered_by(command, &home, &[]);
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);
    let session = only_thread(&host);
    assert_eq!(host.info(&session).project, Some(project.id));
    // The first worker too starts through the spawner of the project.
    assert_eq!(
        plugins::mark(&host, &session).as_deref(),
        Some(plugins::SANDBOX)
    );
    leave_to_daemon(tui);
    host.stop();
}

fn open_tui(home: &Home, args: &[&str]) -> Tui {
    open_by(home.command(), args)
}

pub(super) fn open_by(mut command: Command, args: &[&str]) -> Tui {
    command.env("TERM", "xterm-256color");
    command.arg(MODEL_ARG).args(args);
    Tui::open(command)
}

/// Shows {session} in a makima that got it from the daemon.
pub(super) fn open_attached(home: &Home, args: &[&str]) -> Tui {
    let tui = open_tui(home, args);
    tui.wait_for_text(ON_DAEMON);
    assert!(!has_plugins(&tui), "nothing of the project runs here");
    tui
}

/// Whether this makima runs a session host of its own.
fn has_plugins(tui: &Tui) -> bool {
    let tasks = fs::read_dir(format!("/proc/{}/task", tui.child.id())).unwrap();
    let mut names = tasks
        .flatten()
        .filter_map(|task| fs::read_to_string(task.path().join("comm")).ok());
    names.any(|name| name.trim_end() == HOST_THREAD)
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

/// Gives a {command} with an argument, of which {shown} is on screen then, and
/// waits for the turn that comes of it. The list of commands takes no Enter while
/// it asks the worker how the text could go on.
fn command_until_turn(home: &Home, tui: &mut Tui, command: &str, shown: &str) -> Turn {
    tui.type_keys(command.as_bytes());
    tui.wait_for_text(shown);
    until_turn(home, tui, ENTER)
}

/// Presses it until the provider hears of it: a key can get lost beside a new size of the terminal.
pub(super) fn until_turn(home: &Home, tui: &mut Tui, key: &[u8]) -> Turn {
    loop {
        tui.type_keys(key);
        if let Ok(turn) = home.provider.turns.recv_timeout(ENTER_LOST) {
            return turn;
        }
    }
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
    if !can_look_into_workers() {
        return;
    }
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

    command_line(&mut tui, RC);

    tui.wait_for_text(TO_DAEMON);
    fs::write(project.join("live"), "").unwrap();
    tui.wait_for_word(LIVE);
    child.finish(FOUND);
    assert!(host.threads.list().is_empty(), "bash runs still");
    fs::write(project.join("go"), "").unwrap();
    let last = home.provider.next_turn();
    assert!(last.request.contains(FOUND) && last.request.contains("went"));
    assert!(host.threads.list().is_empty(), "the turn runs still");
    last.finish(ANSWER);
    tui.wait_for_text(ON_DAEMON);
    tui.wait_for_text(ANSWER);

    // The terminal closes, with the makima in it.
    let session = only_thread(&host);
    let worker = host.pid(&session);
    command_line(&mut tui, "and then?");
    let turn = home.provider.next_turn();
    tui.terminal.take();
    signal(tui.child.id(), libc::SIGHUP);
    tui.wait();
    assert!(!has_database_open(worker));
    turn.finish("it goes on");
    host.wait_idle(&session);
    let store = store(&home);
    poll_until("the answer on the disk", || {
        stored(&store, &session, "it goes on") == 1
    });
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

    let question = command_until_turn(&home, &mut tui, "/btw why is that?", " why");
    assert!(question.request.contains(ANSWER));
    tui.wait_for_text("Q: why is that?");
    question.say("because of");
    tui.wait_for_text("because of");
    question.finish(" the milk");
    tui.wait_for_text("because of the milk");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame("because of the milk", false);

    let question = command_until_turn(&home, &mut tui, "/btw why now?", " why");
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
    tui.wait_for_word(PROMPT_MARK);
    // Also one in which nothing was said.
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);
    let worker = host.pid(&only_thread(&host));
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
    let mut tui = answered(&home, &[]);
    command_line(&mut tui, RC);
    tui.wait_for_text(ON_DAEMON);
    command_line(&mut tui, "and then?");
    let turn = home.provider.next_turn();
    daemon.kill();
    turn.assert_cancelled();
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
    assert!(has_plugins(&tui), "it is one of this makima");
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

/// The bars are drawn from what plugins said last, and those went with the daemon.
#[test]
fn nothing_turns_in_a_tab_whose_daemon_died() {
    const SPINNER: &str =
        "\u{280b}\u{2819}\u{2839}\u{2838}\u{283c}\u{2834}\u{2826}\u{2827}\u{2807}\u{280f}";
    let has_spinner = |frame: &[u8]| {
        let frame = String::from_utf8_lossy(frame);
        frame.contains(|letter| SPINNER.contains(letter))
    };
    let home = Home::new();
    let doomed = super::Doomed::start(&home.place);
    let turn = home.provider.next_turn();
    let tui = open_attached(&home, &["-c", &doomed.session.clone()]);
    tui.wait_until("something that turns", has_spinner);
    doomed.kill();
    turn.assert_cancelled();
    tui.wait_for_text(DAEMON_LOST);
    tui.wait_until("that nothing turns", |frame| !has_spinner(frame));
}

#[test]
fn a_session_of_another_makima_is_refused_beside_a_daemon() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let tui = answered(&home, &[]);
    let session = only_session(&home);
    assert_refused(open_tui(&home, &["-c", &session]));
    drop(tui);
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
