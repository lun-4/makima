//! The TUI on a pseudo terminal with its real `makima worker` processes: what
//! is left of a session when a terminal closes, or when either process is
//! killed in the middle of a turn, and what a worker says when it cannot start.
//!
//! Linux only: the tests find the workers of a TUI in `/proc`.
#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{io, thread};

use makima_domain::id::MakimaId;
use makima_lua::{Frontend, OpenParams, OpenReason, OpenSession, WorkerAddress};
use makima_storage::StateDir;
use makima_storage::session_lock::{self, STALE_AFTER};
use serde_json::Value;
use tempfile::TempDir;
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
const PROMPT_MARK: &str = "❯";
const NOT_SAVED: &str = "may not be saved";
const INTERRUPT: &[u8] = b"\x03";
const HANG_GUARD: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(10);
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
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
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
}

fn wait_for<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        if let Some(found) = check() {
            return found;
        }
        assert!(Instant::now() < deadline, "still waiting for {what}");
        thread::sleep(POLL);
    }
}

/// A TUI in a terminal of its own.
struct Tui {
    child: Child,
    /// Closing it hangs the terminal up.
    terminal: Option<File>,
    screen: Arc<Mutex<Vec<u8>>>,
}

impl Tui {
    fn open(home: &Home, args: &[&str]) -> Self {
        let (terminal, inside) = open_terminal();
        let stdio = || Stdio::from(inside.try_clone().unwrap());
        let mut command = home.command();
        command
            .args(args)
            .stdin(stdio())
            .stdout(stdio())
            .stderr(stdio());
        // SAFETY: both calls are async-signal-safe.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        let screen = Arc::new(Mutex::new(Vec::new()));
        let mut output = terminal.try_clone().unwrap();
        let shown = Arc::clone(&screen);
        thread::spawn(move || {
            let mut chunk = [0; 4096];
            while let Ok(read @ 1..) = output.read(&mut chunk) {
                shown.lock().unwrap().extend_from_slice(&chunk[..read]);
            }
        });
        Self {
            child,
            terminal: Some(terminal),
            screen,
        }
    }

    /// The processes that this one started and that still run.
    fn workers(&self) -> Vec<u32> {
        let tasks = format!("/proc/{}/task", self.child.id());
        let tasks = fs::read_dir(tasks).into_iter().flatten().flatten();
        tasks
            .filter_map(|task| fs::read_to_string(task.path().join("children")).ok())
            .flat_map(|children| {
                let pids = children.split_whitespace().map(|pid| pid.parse().unwrap());
                pids.collect::<Vec<_>>()
            })
            .filter(|pid| is_worker(*pid))
            .collect()
    }

    fn worker(&self) -> u32 {
        wait_for("one worker", || match *self.workers() {
            [worker] => Some(worker),
            _ => None,
        })
    }

    fn type_keys(&mut self, keys: &[u8]) {
        self.terminal.as_mut().unwrap().write_all(keys).unwrap();
    }

    /// The cells are drawn one by one, so only a word is sure to be in one
    /// piece.
    fn wait_for_word(&self, word: &str) {
        wait_for(word, || {
            let screen = self.screen.lock().unwrap();
            let mut windows = screen.windows(word.len());
            windows.any(|shown| shown == word.as_bytes()).then_some(())
        });
    }

    fn wait(mut self) -> ExitStatus {
        wait_for("the TUI to exit", || self.child.try_wait().unwrap())
    }
}

impl Drop for Tui {
    fn drop(&mut self) {
        if thread::panicking() {
            let screen = self.screen.lock().unwrap();
            eprintln!("the terminal got:\n{}", screen.escape_ascii());
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn open_terminal() -> (File, File) {
    let (mut outside, mut inside) = (-1, -1);
    let size = libc::winsize {
        ws_row: 40,
        ws_col: 120,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: the pointers are valid for the call, and both descriptors are
    // new and owned by nobody else.
    unsafe {
        let opened = libc::openpty(
            &mut outside,
            &mut inside,
            std::ptr::null_mut(),
            std::ptr::null(),
            &size,
        );
        assert_eq!(opened, 0, "{}", io::Error::last_os_error());
        for end in [outside, inside] {
            libc::fcntl(end, libc::F_SETFD, libc::FD_CLOEXEC);
        }
        (
            OwnedFd::from_raw_fd(outside).into(),
            OwnedFd::from_raw_fd(inside).into(),
        )
    }
}

fn is_worker(pid: u32) -> bool {
    let command = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
    command.split(|byte| *byte == 0).any(|arg| arg == b"worker")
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
fn worker_goes_with_its_tui(end: End) {
    let home = Home::new();
    let mut tui = Tui::open(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let worker = tui.worker();
    let session = home.session();
    assert!(!home.is_free(session), "a running session is leased");

    let ended = Instant::now();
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
    assert!(home.is_free(session), "the session is still leased");
    assert!(
        ended.elapsed() < STALE_AFTER,
        "a lease that nobody released would be stale by now"
    );
    assert!(!tui.wait().success());
}

/// A worker that is asked to stop saves like one whose TUI is gone, and the
/// tab says that it is over.
#[test]
fn terminated_worker_releases_its_session() {
    let home = Home::new();
    let tui = Tui::open(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let worker = tui.worker();
    let session = home.session();

    kill(worker, libc::SIGTERM);

    assert_cancelled(&turn);
    wait_for("the worker to exit", || (!is_worker(worker)).then_some(()));
    assert!(home.is_free(session), "the session is still leased");
    tui.wait_for_word("worker");
}

/// The tab of a worker that crashed says so and goes on in a new worker, which
/// takes the unfinished turn up again.
#[test]
fn crashed_worker_is_replaced_on_request() {
    let home = Home::new();
    let mut tui = Tui::open(&home, &["--prompt", PROMPT]);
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

/// A TUI that nobody wants any more takes its worker along.
#[test]
fn quitting_leaves_no_worker() {
    let home = Home::new();
    let mut tui = Tui::open(&home, &[]);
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
    let mut tui = Tui::open(&home, &[]);
    let worker = tui.worker();
    tui.wait_for_word(PROMPT_MARK);
    kill(worker, libc::SIGSTOP);
    tui.type_keys(INTERRUPT);
    tui.wait_for_word(NOT_SAVED);
    assert!(tui.wait().success());
    assert!(!is_worker(worker), "the worker outlived its TUI");
}

/// The TUI prints why its worker did not start, and exits.
#[test]
fn broken_config_is_reported_by_the_tui() {
    let home = Home::new();
    home.break_config();
    let tui = Tui::open(&home, &[]);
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
            session: OpenSession::New { model: None },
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
        assert!(home.is_free(session));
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
