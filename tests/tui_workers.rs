//! The TUI on a pseudo terminal with its real `makima worker` processes: what
//! is left of a session when a terminal closes, or when either process is
//! killed in the middle of a turn, and what a worker says when it cannot start.
//!
//! Linux only: the tests find the workers of a TUI in `/proc`.
#![cfg(target_os = "linux")]

#[path = "support/programs.rs"]
mod programs;
#[path = "support/terminal.rs"]
mod terminal;

use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;
use std::{io, thread};

use makima_domain::id::MakimaId;
use makima_lua::{Frontend, OpenParams, OpenReason, OpenSession, WorkerAddress};
use makima_storage::StateDir;
use makima_storage::session_lock;
use makima_storage::store::SqliteStore;
use serde_json::Value;
use tempfile::TempDir;
use terminal::{Tui, is_worker, wait_for};
use test_case::test_case;

const APP_DIR: &str = makima_storage::paths::APP_NAME;
const API_KEY_ENV: &str = "MOCK_API_KEY";
const MODEL: &str = "mock/slow";
const DEAD_PROXY: &str = "http://127.0.0.1:1";
const LOOPBACK: &str = "127.0.0.1,localhost";
const CATALOG_CACHE_FILE: &str = "models-dev-catalog.json";
const LOG_FILE: &str = "makima.log";
const PROMPT: &str = "never finish";
const ENTER: &[u8] = b"\r";
/// Alt+O.
const EDIT_INPUT: &[u8] = b"\x1bo";
const PROMPT_MARK: &str = "❯";
const WORKER_GONE: &str = "The worker of this session is gone";
const NOT_SAVED: &str = "may not be saved";
const INTERRUPT: &[u8] = b"\x03";
const HANG_GUARD: Duration = Duration::from_secs(60);
/// What a project brings along, once it is trusted.
const SHARED_INIT: &str = "makima.ui.set_status_hint({ { 'sharedinitran', 'bold' } })";
const SHARED_INIT_RAN: &str = "sharedinitran";
/// Only the question whether to trust a folder has it.
const TRUST_CHOICE: &str = "Never";
/// The question is drawn below the cursor, so it asks the terminal where that is.
const WHERE_IS_THE_CURSOR: &str = "\x1b[6n";
const CURSOR_IS_AT_THE_TOP: &[u8] = b"\x1b[1;1R";
const BROKEN_INIT: &str = "error('init is broken')";
const BROKEN_INIT_REASON: &str = "init is broken";
const SSE_START: &str = concat!(
    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n",
    "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"choices\":",
    "[{\"index\":0,\"delta\":{\"content\":\"working on it\"},\"finish_reason\":null}]}\n\n",
);

/// A provider that starts to answer and never ends. Each turn it runs shows up
/// here, and closes once the client hung up.
struct Provider {
    base_url: String,
    turns: Receiver<Receiver<()>>,
}

impl Provider {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (started, turns) = mpsc::channel();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let started = started.clone();
                thread::spawn(move || serve(stream.unwrap(), &started));
            }
        });
        Self { base_url, turns }
    }

    fn next_turn(&self) -> Receiver<()> {
        self.turns
            .recv_timeout(HANG_GUARD)
            .expect("no turn reached the provider")
    }
}

fn serve(mut stream: TcpStream, started: &mpsc::Sender<Receiver<()>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut head = String::new();
    let mut length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
        if head.is_empty() {
            head = line.clone();
        }
        if line == "\r\n" {
            break;
        }
    }
    if !head.starts_with("POST") {
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 11\r\n\r\n{\"data\":[]}");
        return;
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    stream.write_all(SSE_START.as_bytes()).unwrap();
    let (running, turn) = mpsc::channel();
    let _ = started.send(turn);
    // Ends when the client hangs up.
    let _ = reader.read(&mut [0]);
    drop(running);
}

/// A home of its own for each test.
struct Home {
    root: TempDir,
    provider: Provider,
}

impl Drop for Home {
    fn drop(&mut self) {
        if thread::panicking() {
            let log = self.path().join(".local/logs").join(APP_DIR).join(LOG_FILE);
            let log = fs::read_to_string(log).unwrap_or_default();
            eprintln!("the log has:\n{log}");
        } else {
            programs::assert_no_provider_cli(self.path());
        }
    }
}

impl Home {
    fn new() -> Self {
        let home = Self {
            root: tempfile::tempdir().unwrap(),
            provider: Provider::start(),
        };
        let config = home.path().join(".config").join(APP_DIR);
        fs::create_dir_all(&config).unwrap();
        fs::create_dir_all(home.project()).unwrap();
        fs::write(
            config.join("providers.toml"),
            format!(
                "[mock]\nprotocol = \"openai\"\nbase_url = \"{}\"\napi_key_env = \"{API_KEY_ENV}\"\ndiscover_models = false\n\n[[mock.models]]\nid = \"slow\"\ntier = \"strong\"\ncontext_window = 128000\nmax_output_tokens = 16384\n",
                home.provider.base_url
            ),
        )
        .unwrap();
        let state = home.state();
        fs::create_dir_all(state.path()).unwrap();
        fs::write(state.path().join(CATALOG_CACHE_FILE), "{}").unwrap();
        home
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    fn project(&self) -> PathBuf {
        self.path().join("project")
    }

    fn break_config(&self) {
        let config = self.path().join(".config").join(APP_DIR);
        fs::write(config.join("init.lua"), BROKEN_INIT).unwrap();
    }

    fn state(&self) -> StateDir {
        StateDir::from_path(self.path().join(".local/state").join(APP_DIR))
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_makima"));
        let home = self.path();
        command
            .current_dir(self.project())
            .env_clear()
            .env("PATH", programs::path())
            .env("TERM", "xterm-256color")
            .env("HOME", home)
            .env("XDG_CONFIG_HOME", home.join(".config"))
            .env("XDG_STATE_HOME", home.join(".local/state"))
            .env("XDG_DATA_HOME", home.join(".local/share"))
            .env("XDG_CACHE_HOME", home.join(".cache"))
            .env("http_proxy", DEAD_PROXY)
            .env("https_proxy", DEAD_PROXY)
            .env("all_proxy", DEAD_PROXY)
            .env("no_proxy", LOOPBACK)
            .env("OLLAMA_HOST", DEAD_PROXY)
            .env(API_KEY_ENV, "test")
            .arg(format!("--model={MODEL}"));
        command
    }

    /// The one session there is, once it was saved.
    fn session(&self) -> MakimaId {
        let state = self.state();
        let cwd = fs::canonicalize(self.project()).unwrap();
        wait_for("a stored session", || {
            let sessions = makima_ui::AppSession::list(&cwd.to_string_lossy(), &state).ok()?;
            sessions.first().map(|session| session.id)
        })
    }

    /// Whether another makima could open {id} right now.
    fn is_free(&self, id: MakimaId) -> bool {
        !session_lock::open_elsewhere(&self.state(), &id).unwrap()
    }

    /// Whether its worker gave {id} back. A lease that is only stale does not count.
    fn is_released(&self, id: MakimaId) -> bool {
        let store = SqliteStore::open(self.state().path()).unwrap();
        !store.has_lease(&id.to_string()).unwrap()
    }
}

fn open_tui(home: &Home, args: &[&str]) -> Tui {
    let mut command = home.command();
    command.args(args);
    Tui::open(command)
}

fn kill(pid: u32, signal: i32) {
    // SAFETY: no memory is involved.
    let sent = unsafe { libc::kill(pid as i32, signal) };
    assert_eq!(sent, 0, "{}", io::Error::last_os_error());
}

fn assert_cancelled(turn: &Receiver<()>) {
    assert_eq!(
        turn.recv_timeout(HANG_GUARD),
        Err(RecvTimeoutError::Disconnected),
        "the turn goes on"
    );
}

#[derive(Clone, Copy)]
enum End {
    TerminalCloses,
    TuiIsKilled,
}

/// Without its TUI a worker cancels the turn, releases the session so that it
/// can be resumed at once, and exits.
#[test_case(End::TerminalCloses; "terminal closes")]
#[test_case(End::TuiIsKilled; "tui is killed")]
fn tui_crash(end: End) {
    let home = Home::new();
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let worker = tui.worker();
    let session = home.session();
    assert!(!home.is_free(session), "a running session is leased");

    match end {
        End::TerminalCloses => {
            tui.terminal.take();
            // The thread that reads the screen has the terminal open too.
            kill(tui.child.id(), libc::SIGHUP);
        }
        End::TuiIsKilled => kill(tui.child.id(), libc::SIGKILL),
    }

    assert_cancelled(&turn);
    wait_for("the worker to exit", || (!is_worker(worker)).then_some(()));
    assert!(home.is_released(session), "the session is still leased");
    assert!(!tui.wait().success());
}

/// A worker that is asked to stop saves like one whose TUI is gone, and the
/// tab says that it is over.
#[test]
fn terminated_worker_releases_its_session() {
    let home = Home::new();
    let tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let worker = tui.worker();
    let session = home.session();

    kill(worker, libc::SIGTERM);

    assert_cancelled(&turn);
    wait_for("the worker to exit", || (!is_worker(worker)).then_some(()));
    assert!(home.is_released(session), "the session is still leased");
    tui.wait_for_text(WORKER_GONE);
}

/// The tab of a worker that crashed says so and goes on in a new worker, which
/// takes the unfinished turn up again.
#[test]
fn crashed_worker_is_replaced_on_request() {
    let home = Home::new();
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let worker = tui.worker();

    kill(worker, libc::SIGKILL);

    assert_cancelled(&turn);
    tui.wait_for_word("signal");
    assert!(tui.workers().is_empty(), "nothing starts by itself");
    tui.type_keys(ENTER);
    home.provider.next_turn();
    assert_ne!(tui.worker(), worker);
}

fn another_worker(tui: &Tui, before: u32) -> u32 {
    wait_for("another worker", || match *tui.workers() {
        [worker] if worker != before => Some(worker),
        _ => None,
    })
}

/// Every tab goes on in a new worker, which reads the configuration again.
#[test]
fn reload_goes_on_in_a_new_worker() {
    let home = Home::new();
    let mut tui = open_tui(&home, &[]);
    let before = tui.worker();
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(b"/reload\r");
    another_worker(&tui, before);
    tui.wait_for_frame(PROMPT_MARK, true);
    tui.type_keys(PROMPT.as_bytes());
    tui.type_keys(ENTER);
    home.provider.next_turn();
}

/// Of a server that has a port or a file for itself, a second one cannot run.
#[test]
fn a_reload_ends_the_mcp_servers_before_it_starts_new_ones() {
    const EXCLUSIVE: &str = "[mcp.srv]
command = ['sh', '-c', 'exec 9>lock; flock -n 9 || echo twice >> log; echo began >> log; exec cat']
";
    let home = Home::new();
    let config = home.path().join(".config").join(APP_DIR);
    fs::write(config.join("mcp.toml"), EXCLUSIVE).unwrap();
    let log = || fs::read_to_string(home.project().join("log")).unwrap_or_default();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    wait_for("the server", || (log() == "began\n").then_some(()));
    tui.type_keys(b"/reload\r");
    wait_for("the server of the new worker", || {
        (log().lines().count() > 1).then_some(())
    });
    assert_eq!(log(), "began\nbegan\n");
}

/// The worker asks before it reads what a project brings along, and the TUI
/// shows the question. A no lasts for this run, or until `/trust`.
#[test_case(b"t", false; "trusted at once")]
#[test_case(b"n", true; "trusted later")]
fn a_project_is_trusted_by_the_user_alone(answer: &[u8], later: bool) {
    let home = Home::new();
    let shared = home.project().join(".makima");
    fs::create_dir_all(&shared).unwrap();
    fs::write(shared.join("init.lua"), SHARED_INIT).unwrap();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(WHERE_IS_THE_CURSOR);
    tui.type_keys(CURSOR_IS_AT_THE_TOP);
    tui.wait_for_word(TRUST_CHOICE);
    tui.type_keys(answer);
    if later {
        let before = tui.worker();
        tui.wait_for_word(PROMPT_MARK);
        tui.wait_for_frame(SHARED_INIT_RAN, false);
        tui.type_keys(b"/trust\r");
        another_worker(&tui, before);
    }
    tui.wait_for_word(SHARED_INIT_RAN);
}

/// The worker still looks at the references in the message.
#[test]
fn what_was_sent_before_quitting_is_the_draft() {
    let home = Home::new();
    let init = "makima.api.register_expander('slow', function()
        while true do makima.async.sleep(20) end
    end)";
    let config = home.path().join(".config").join(APP_DIR);
    fs::write(config.join("init.lua"), init).unwrap();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(b"@slow:x remember");
    tui.wait_for_word("remember");
    tui.type_keys(ENTER);
    // It left the input, and has not arrived.
    tui.wait_for_frame("remember", false);
    tui.type_keys(INTERRUPT);
    tui.wait_for_word("draft");
    tui.wait_for_word("Warning");
    assert!(tui.wait().success());

    let id = home.session();
    let tui = open_tui(&home, &[&format!("--continue={id}")]);
    tui.wait_for_word("remember");
    assert!(home.provider.turns.try_recv().is_err(), "it was sent");
}

/// A TUI that nobody wants any more takes its worker along.
/// How long a thread of `process` ran, and how many times it got to.
#[cfg(target_os = "linux")]
fn runs_of(process: u32, thread: &str) -> (u64, u64) {
    let tasks = fs::read_dir(format!("/proc/{process}/task")).unwrap();
    let mut tasks = tasks.flatten().map(|task| task.path());
    let is_it = |task: &PathBuf| {
        let name = fs::read_to_string(task.join("comm")).unwrap_or_default();
        name.trim_end() == thread
    };
    let said = fs::read_to_string(tasks.find(is_it).unwrap().join("schedstat")).unwrap();
    let mut said = said.split_whitespace().map(|it| it.parse().unwrap());
    let (nanos, _waited, times) = (said.next().unwrap(), said.next(), said.next().unwrap());
    (nanos, times)
}

/// Crossterm alone polls for a millisecond without a pause at the end of each wait.
#[cfg(target_os = "linux")]
#[test]
fn nothing_typed_costs_nearly_nothing() {
    const WAITS: u64 = 40;
    const MOST: Duration = Duration::from_micros(300);
    let home = Home::new();
    let tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    let runs = || runs_of(tui.child.id(), "input-reader");
    let before = runs();
    let after = wait_for("the reader to wait many times", || {
        Some(runs()).filter(|(_, times)| *times >= before.1 + WAITS)
    });
    let each = Duration::from_nanos((after.0 - before.0) / (after.1 - before.1));
    eprintln!("{each:?} for each wait");
    assert!(each < MOST);
}

#[test]
fn quitting_leaves_no_worker() {
    let home = Home::new();
    let mut tui = open_tui(&home, &[]);
    let worker = tui.worker();
    // Before that an interrupt is a signal, and after the TUI quit it is one
    // again.
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(INTERRUPT);
    assert!(tui.wait().success());
    assert!(!is_worker(worker), "the worker outlived its TUI");
}

/// A worker that does not react any more is killed, and the user learns that
/// the session may miss something. It gets as long as an orderly end may take.
#[test]
fn stuck_worker_is_killed_when_the_tui_quits() {
    let home = Home::new();
    let mut tui = open_tui(&home, &[]);
    let worker = tui.worker();
    tui.wait_for_word(PROMPT_MARK);
    kill(worker, libc::SIGSTOP);
    tui.type_keys(INTERRUPT);
    tui.wait_for_word(NOT_SAVED);
    assert!(tui.wait().success());
    assert!(!is_worker(worker), "the worker outlived its TUI");
}

/// Only the worker reads the `.env` file, and the TUI starts the editor.
#[test_case("EDITOR")]
#[test_case("VISUAL")]
fn the_editor_of_a_dotenv_file_opens(variable: &str) {
    const SECRET: &str = "ONLY_FOR_THE_WORKER";
    let home = Home::new();
    let (editor, seen) = (home.path().join("editor"), home.path().join("seen"));
    let script = format!("env > '{}'\nprintf rewritten > \"$1\"\n", seen.display());
    fs::write(&editor, script).unwrap();
    let config = home.path().join(".config").join(APP_DIR);
    let dotenv = format!("{variable}=\"sh {}\"\n{SECRET}=hush\n", editor.display());
    fs::write(config.join(".env"), dotenv).unwrap();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(EDIT_INPUT);
    // The cursor is on the first letter.
    tui.wait_for_word("ewritten");
    let seen = fs::read_to_string(seen).unwrap();
    assert!(!seen.contains(SECRET), "{seen}");
}

/// The same for the browser, which the TUI opens for a login that the worker does.
#[test]
fn the_browser_of_a_dotenv_file_opens() {
    const BROWSER: &str = "browser-of-the-user";
    const URL: &str = "https://keys.example.test/new";
    let home = Home::new();
    let (bin, seen) = (home.path().join("bin"), home.path().join("seen"));
    fs::create_dir(&bin).unwrap();
    let opener = bin.join("xdg-open");
    let script = format!(
        "#!/bin/sh\necho \"$BROWSER $1\" > '{0}.new' && mv '{0}.new' '{0}'\n",
        seen.display()
    );
    fs::write(&opener, script).unwrap();
    fs::set_permissions(&opener, fs::Permissions::from_mode(0o755)).unwrap();
    let config = home.path().join(".config").join(APP_DIR);
    fs::write(config.join(".env"), format!("BROWSER={BROWSER}\n")).unwrap();
    let init = format!(
        "makima.api.register_provider({{
            id = 'sesame', display_name = 'Sesame', prepare = function() return {{}} end,
            auth = {{ {{ id = 'browser', label = 'Browser', login = function(_, ui)
                assert(ui:open_browser('{URL}'))
                return true
            end }} }},
        }})"
    );
    fs::write(config.join("init.lua"), init).unwrap();
    let mut command = home.command();
    let path = [bin]
        .into_iter()
        .chain(env::split_paths(&programs::path()).collect::<Vec<_>>());
    command.env("PATH", env::join_paths(path).unwrap());
    let mut tui = Tui::open(command);
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(b"/login\r");
    tui.wait_for_word("Provider");
    tui.type_keys(b"sesame");
    tui.wait_for_word("Sesame");
    tui.type_keys(ENTER);
    let opened = wait_for("the browser", || fs::read_to_string(&seen).ok());
    assert_eq!(opened, format!("{BROWSER} {URL}\n"));
}

/// The TUI prints why its worker did not start, and exits.
#[test]
fn broken_config_is_reported_by_the_tui() {
    let home = Home::new();
    home.break_config();
    let tui = open_tui(&home, &[]);
    tui.wait_for_word(BROKEN_INIT_REASON);
    assert!(!tui.wait().success());
}

/// A worker as its launcher has it.
struct Launched {
    child: Child,
    lines: BufReader<std::process::ChildStdout>,
}

impl Launched {
    fn by(home: &Home) -> Self {
        let mut child = home
            .command()
            .arg("worker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap());
        Self { child, lines }
    }

    fn told(&mut self) -> Value {
        let mut line = String::new();
        self.lines.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }

    fn address(&mut self) -> WorkerAddress {
        let ready = self.told();
        assert_eq!(ready["type"], "ready", "{ready}");
        WorkerAddress {
            port: ready["port"].as_u64().unwrap() as u16,
            token: serde_json::from_value(ready["token"].clone()).unwrap(),
        }
    }

    fn wait(mut self) -> ExitStatus {
        wait_for("the worker to exit", || self.child.try_wait().unwrap())
    }
}

#[test]
fn worker_that_cannot_start_says_why_and_exits() {
    let home = Home::new();
    home.break_config();
    let mut worker = Launched::by(&home);
    let failed = worker.told();
    assert_eq!(failed["type"], "failed");
    assert!(
        failed["chain"].to_string().contains(BROKEN_INIT_REASON),
        "{failed}"
    );
    assert!(!worker.wait().success());
}

/// Stdin is the launcher's hold on the worker, also before a client came and
/// after it left.
#[test_case(false; "before a client")]
#[test_case(true; "with a client")]
fn worker_leaves_with_its_launcher(connected: bool) {
    let home = Home::new();
    let mut worker = Launched::by(&home);
    let address = worker.address();
    let client = connected.then(|| {
        let frontend = Frontend::connect(address, "test", None).unwrap();
        let opened = frontend.port().open_session(OpenParams {
            session: OpenSession::New {
                model: None,
                id: None,
            },
            reason: OpenReason::Startup,
            in_place_of: None,
            beside: None,
            previous: None,
        });
        (smol::block_on(opened).unwrap().session_id, frontend)
    });

    drop(worker.child.stdin.take());

    assert!(worker.wait().success());
    if let Some((session, _frontend)) = client {
        assert!(home.is_released(session));
    }
}

/// Once its client had it end the sessions, a worker does not wait for another
/// one.
#[test]
fn worker_exits_after_a_shutdown() {
    let home = Home::new();
    let mut worker = Launched::by(&home);
    let frontend = Frontend::connect(worker.address(), "test", None).unwrap();
    smol::block_on(frontend.port().shutdown()).unwrap();
    let stdin = worker.child.stdin.take();
    drop(frontend);
    assert!(worker.wait().success());
    drop(stdin);
}
