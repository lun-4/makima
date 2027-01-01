//! The TUI on a pseudo terminal, which runs its sessions itself: what is left of
//! a session when the terminal closes or the process is killed in the middle of
//! a turn, and what a reload, the trust question and an editor do. Then what
//! `makima worker` does for whoever launched it.
//!
//! Linux only: the tests look at processes in `/proc`.
#![cfg(target_os = "linux")]

#[path = "support/programs.rs"]
mod programs;
#[path = "support/terminal.rs"]
mod terminal;

use std::env;
use std::fs;
use std::future::pending;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;
use std::{io, thread};

use makima_domain::id::MakimaId;
use makima_lua::{Dial, Frontend, OpenParams, OpenReason, OpenSession, WorkerAddress};
use makima_protocol::hello::{
    HelloParams, PROTOCOL_VERSION, UNSUPPORTED_PROTOCOL_VERSION, WRONG_TOKEN, WorkerToken,
};
use makima_protocol::launch::program_version;
use makima_protocol::method::{HELLO, SESSION_OPEN};
use makima_protocol::rpc::{Message, Request, RequestId};
use makima_protocol::session::OpenedSession;
use makima_storage::StateDir;
use makima_storage::session_lock;
use makima_storage::store::{SqliteStore, Store};
use makima_store_remote::protocol::STORE_PATH;
use makima_store_remote::serve_blocking;
use serde_json::Value;
use tempfile::TempDir;
use terminal::{Tui, wait_for};
use test_case::test_case;

const APP_DIR: &str = makima_storage::paths::APP_NAME;
const API_KEY_ENV: &str = "MOCK_API_KEY";
const MODEL: &str = "mock/slow";
const DEAD_PROXY: &str = "http://127.0.0.1:1";
const LOCALHOST: &str = "127.0.0.1";
const LOOPBACK: &str = "127.0.0.1,localhost";
const CATALOG_CACHE_FILE: &str = "models-dev-catalog.json";
const LOG_FILE: &str = "makima.log";
const PROMPT: &str = "never finish";
const ENTER: &[u8] = b"\r";
/// Alt+O.
const EDIT_INPUT: &[u8] = b"\x1bo";
const PROMPT_MARK: &str = "❯";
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
const UPDATED: &str = "makima was updated since the daemon started";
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

    /// Whether a record of the session {id} has {text}.
    fn has_saved(&self, id: MakimaId, text: &str) -> bool {
        let store = SqliteStore::open(self.state().path()).unwrap();
        let records = store.load_all(&id.to_string()).unwrap();
        records.iter().any(|record| record.payload.contains(text))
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

/// The turn is cancelled, and the session released so that it can be resumed at
/// once.
#[test_case(libc::SIGHUP; "terminal closes")]
#[test_case(libc::SIGTERM; "asked to stop")]
fn a_tui_that_has_to_go_releases_its_session(signal: i32) {
    let home = Home::new();
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let session = home.session();
    assert!(!home.is_free(session), "a running session is leased");

    if signal == libc::SIGHUP {
        // The thread that reads the screen has the terminal open too.
        tui.terminal.take();
    }
    kill(tui.child.id(), signal);

    assert_cancelled(&turn);
    assert_eq!(tui.wait().code(), Some(128 + signal));
    assert!(home.is_released(session), "the session is still leased");
}

/// Nobody released it, and the next makima goes on with its turn.
#[test]
fn a_session_of_a_killed_tui_goes_on_in_the_next() {
    let home = Home::new();
    let tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    let session = home.session();

    kill(tui.child.id(), libc::SIGKILL);

    assert_cancelled(&turn);
    assert!(!tui.wait().success());
    wait_for("the lease to lapse", || home.is_free(session).then_some(()));
    let _tui = open_tui(&home, &[&format!("--continue={session}")]);
    home.provider.next_turn();
}

/// The MCP server is all that it starts, and that once.
#[test]
fn several_sessions_share_one_process_and_its_servers() {
    const SERVER: &str = "[mcp.srv]
command = ['sh', '-c', 'echo began >> log; exec cat']
";
    const TAB_COMMAND: &str = "makima.api.register_command({
        name = '/tab', description = 'another tab', tui_only = true,
        handler = function()
            makima.session.new({ focus = true })
            makima.notify('tab ' .. #makima.session.live() .. ' is open')
        end,
    })";
    let home = Home::new();
    let config = home.path().join(".config").join(APP_DIR);
    fs::write(config.join("mcp.toml"), SERVER).unwrap();
    fs::write(config.join("init.lua"), TAB_COMMAND).unwrap();
    let log = || fs::read_to_string(home.project().join("log")).unwrap_or_default();
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let mut turns = vec![home.provider.next_turn()];
    for (tab, is_open) in [("second", "tab 2 is open"), ("third", "tab 3 is open")] {
        tui.wait_for_text("working on it");
        tui.type_keys(b"/tab\r");
        // Until then keys go to the tab before it.
        tui.wait_for_text(is_open);
        tui.type_keys(tab.as_bytes());
        tui.type_keys(ENTER);
        turns.push(home.provider.next_turn());
        tui.wait_for_text("working on it");
    }
    wait_for("the server", || (!log().is_empty()).then_some(()));
    assert_eq!(log(), "began\n");
    let children = tui.children();
    assert_eq!(children.len(), 1, "only the server");

    kill(tui.child.id(), libc::SIGTERM);

    tui.wait();
    for turn in &turns {
        assert_cancelled(turn);
    }
    let server = format!("/proc/{}", children[0]);
    wait_for("the server to end", || {
        (!Path::new(&server).exists()).then_some(())
    });
}

/// It reads the configuration again, and the sessions go on.
#[test]
fn a_reload_reads_the_configuration_again() {
    const HINT: &str = "newhintshows";
    let home = Home::new();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    let config = home.path().join(".config").join(APP_DIR);
    let init = format!("makima.ui.set_status_hint({{ {{ '{HINT}', 'bold' }} }})");
    fs::write(config.join("init.lua"), init).unwrap();
    tui.type_keys(b"/reload\r");
    tui.wait_for_word(HINT);
    tui.wait_for_frame(PROMPT_MARK, true);
    tui.type_keys(PROMPT.as_bytes());
    tui.type_keys(ENTER);
    home.provider.next_turn();
}

/// The old plugins and the session go on.
#[test]
fn a_reload_of_a_broken_configuration_changes_nothing() {
    let home = Home::new();
    let mut tui = open_tui(&home, &["--prompt", PROMPT]);
    let turn = home.provider.next_turn();
    drop(turn);
    tui.wait_for_text("working on it");
    tui.type_keys(b"\x1b[27u\x1b[27u");
    home.break_config();
    tui.type_keys(b"/reload\r");
    tui.wait_for_word("Reload");
    tui.wait_for_frame(PROMPT_MARK, true);
    tui.type_keys(b"still there?");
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
    wait_for("the server after it", || {
        (log().lines().count() > 1).then_some(())
    });
    assert_eq!(log(), "began\nbegan\n");
}

/// Makima asks before it reads what a project brings along. A no lasts for this
/// run, or until `/trust`.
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
        tui.wait_for_word(PROMPT_MARK);
        tui.wait_for_frame(SHARED_INIT_RAN, false);
        tui.type_keys(b"/trust\r");
    }
    tui.wait_for_word(SHARED_INIT_RAN);
}

/// The worker still looks at the references in the message.
#[test_case(false ; "quits")]
#[test_case(true ; "is_killed")]
fn what_was_sent_before_the_tui_ends_is_the_draft(is_killed: bool) {
    let home = Home::new();
    let init = "makima.api.register_expander('slow', function()
        while true do makima.async.sleep(20) end
    end)";
    let config = home.path().join(".config").join(APP_DIR);
    fs::write(config.join("init.lua"), init).unwrap();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(b"@slow:x remember");
    // The keys may come in two turns, and each draws only what is new.
    tui.wait_for_text("remember");
    tui.type_keys(ENTER);
    // It left the input, and has not arrived.
    tui.wait_for_frame("remember", false);
    let id = if is_killed {
        let id = home.session();
        wait_for("the draft", || home.has_saved(id, "remember").then_some(()));
        kill(tui.child.id(), libc::SIGKILL);
        assert!(!tui.wait().success());
        wait_for("the lease to lapse", || home.is_free(id).then_some(()));
        id
    } else {
        tui.type_keys(INTERRUPT);
        tui.wait_for_word("draft");
        tui.wait_for_word("Warning");
        assert!(tui.wait().success());
        home.session()
    };
    let tui = open_tui(&home, &[&format!("--continue={id}")]);
    tui.wait_for_word("remember");
    assert!(home.provider.turns.try_recv().is_err(), "it was sent");
}

/// How long a thread of `process` ran, and how many times it got to.
#[cfg(target_os = "linux")]
fn runs_of(process: u32, thread: &str) -> (u64, u64) {
    let is_it = |task: &PathBuf| {
        let name = fs::read_to_string(task.join("comm")).unwrap_or_default();
        name.trim_end() == thread
    };
    let task = wait_for(thread, || {
        let tasks = fs::read_dir(format!("/proc/{process}/task")).unwrap();
        tasks.flatten().map(|task| task.path()).find(is_it)
    });
    let said = fs::read_to_string(task.join("schedstat")).unwrap();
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

/// The `.env` file is there for the editor too.
#[test_case("EDITOR")]
#[test_case("VISUAL")]
fn the_editor_of_a_dotenv_file_opens(variable: &str) {
    let home = Home::new();
    let editor = home.path().join("editor");
    fs::write(&editor, "printf rewritten > \"$1\"\n").unwrap();
    let config = home.path().join(".config").join(APP_DIR);
    let dotenv = format!("{variable}=\"sh {}\"\n", editor.display());
    fs::write(config.join(".env"), dotenv).unwrap();
    let mut tui = open_tui(&home, &[]);
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(EDIT_INPUT);
    // The cursor is on the first letter.
    tui.wait_for_word("ewritten");
}

/// No copy: a folder has none, and what the editor saves is there at once.
#[test_case("project"; "a folder")]
#[test_case("project/notes"; "a file")]
fn a_plugin_opens_the_editor_on_the_file_itself(opened: &str) {
    let home = Home::new();
    let path = home.path().join(opened);
    if !path.exists() {
        fs::write(&path, "before").unwrap();
    }
    let (editor, seen) = (home.path().join("editor"), home.path().join("seen"));
    let script = format!(
        "#!/bin/sh\nprintf '%s' \"$1\" > '{0}.new' && mv '{0}.new' '{0}'\n",
        seen.display()
    );
    fs::write(&editor, script).unwrap();
    let config = home.path().join(".config").join(APP_DIR);
    let init = format!(
        "makima.api.register_command({{
            name = '/look', description = 'look', tui_only = true,
            handler = function() makima.ui.open_editor('{}') end,
        }})",
        path.display()
    );
    fs::write(config.join("init.lua"), init).unwrap();
    let mut command = home.command();
    command.env("EDITOR", format!("sh {}", editor.display()));
    let mut tui = Tui::open(command);
    tui.wait_for_word(PROMPT_MARK);
    tui.type_keys(b"/look\r");
    let seen = wait_for("the editor", || fs::read_to_string(&seen).ok());
    assert_eq!(Path::new(&seen), fs::canonicalize(&path).unwrap());
}

/// The same for the browser that a login opens.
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

/// The TUI prints why its plugins did not load, and exits.
#[test]
fn broken_config_is_reported_by_the_tui() {
    let home = Home::new();
    home.break_config();
    let tui = open_tui(&home, &[]);
    tui.wait_for_word(BROKEN_INIT_REASON);
    assert!(!tui.wait().success());
}

/// `makima worker` as a daemon launches it, on the store that the daemon serves.
struct Launched {
    child: Child,
    lines: BufReader<std::process::ChildStdout>,
}

impl Launched {
    fn by(home: &Home) -> Self {
        const TOKEN: &str = "the token of the store";
        let store = Arc::new(SqliteStore::open(home.state().path()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
        thread::spawn(move || serve_blocking(store, listener, TOKEN.to_owned(), pending()));
        let started_by = format!("--started-by={}", program_version());
        Self::on(home, &url, TOKEN, &["worker", &started_by])
    }

    fn on(home: &Home, store: &str, token: &str, arguments: &[&str]) -> Self {
        let mut child = home
            .command()
            .arg(format!("--storage-server={store}"))
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        writeln!(child.stdin.as_mut().unwrap(), "{token}").unwrap();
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

/// The file of a daemon that runs may be of a newer version, which would migrate its store.
#[test_case(&["worker", "--started-by=0.1.0/1"]; "of another one")]
#[test_case(&["worker"]; "of one that did not say it yet")]
fn a_worker_of_another_version_opens_no_store(arguments: &[&str]) {
    let home = Home::new();
    let store = TcpListener::bind((LOCALHOST, 0)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", store.local_addr().unwrap());
    let mut worker = Launched::on(&home, &url, "a token", arguments);
    let failed = worker.told();
    assert_eq!(failed["type"], "failed");
    assert!(failed["chain"].to_string().contains(UPDATED), "{failed}");
    assert!(!worker.wait().success());
    store.set_nonblocking(true).unwrap();
    assert!(store.accept().is_err(), "it asked for the store");
    assert!(!home.state().path().join("makima.db").exists());
}

/// What a worker says to whoever does not have its token, or speaks another
/// version. The daemon's half is in `ukai-daemon/tests/daemon.rs`.
#[test_case(Some("guess"), PROTOCOL_VERSION, WRONG_TOKEN; "wrong token")]
#[test_case(None, PROTOCOL_VERSION + 1, UNSUPPORTED_PROTOCOL_VERSION; "other protocol")]
fn a_worker_refuses(token: Option<&str>, protocol_version: u32, refusal: &str) {
    let home = Home::new();
    let mut worker = Launched::by(&home);
    let address = worker.address();
    let hello = HelloParams {
        protocol_version,
        token: token.map_or(address.token, |token| WorkerToken(token.to_owned())),
        client: "test".to_owned(),
        owner: false,
    };
    let request = Request::new(RequestId::Number(0), HELLO, &hello).unwrap();
    let line = Message::Request(request).encode().unwrap();
    let mut stream = TcpStream::connect((LOCALHOST, address.port)).unwrap();
    stream.write_all(line.as_bytes()).unwrap();
    let mut heard = String::new();
    stream.read_to_string(&mut heard).unwrap();
    let answer: Value = serde_json::from_str(heard.trim()).unwrap();
    assert_eq!(answer["error"]["message"], refusal);
    drop(worker.child.stdin.take());
    assert!(worker.wait().success());
}

/// Has the worker open a session, as the daemon does.
fn open_as_owner(address: &WorkerAddress) -> (MakimaId, TcpStream) {
    let mut stream = TcpStream::connect((LOCALHOST, address.port)).unwrap();
    let hello = HelloParams {
        protocol_version: PROTOCOL_VERSION,
        token: address.token.clone(),
        client: "the daemon".to_owned(),
        owner: true,
    };
    let open = OpenParams {
        session: OpenSession::New {
            model: None,
            id: None,
        },
        reason: OpenReason::Startup,
        in_place_of: None,
        beside: None,
        previous: None,
    };
    let mut answers = BufReader::new(stream.try_clone().unwrap()).lines();
    let mut ask = |id: i64, request: Result<Request, serde_json::Error>| {
        let line = Message::Request(request.unwrap()).encode().unwrap();
        stream.write_all(line.as_bytes()).unwrap();
        let mut answers = answers.by_ref().map(|line| line.unwrap());
        let answer = answers.find_map(|line| match Message::decode(&line).unwrap() {
            Message::Response(answer) if answer.id == Some(RequestId::Number(id)) => Some(answer),
            _ => None,
        });
        answer.unwrap()
    };
    ask(0, Request::new(RequestId::Number(0), HELLO, &hello));
    let opened = ask(1, Request::new(RequestId::Number(1), SESSION_OPEN, &open));
    let opened: OpenedSession = opened.into_result().unwrap();
    (opened.session_id, stream)
}

#[derive(Clone, Copy)]
enum Left {
    /// Stdin is the hold that the daemon has on the worker.
    LauncherIsGone,
    Signalled(&'static [i32]),
}

#[test_case(false, Left::LauncherIsGone; "before a client")]
#[test_case(true, Left::LauncherIsGone; "with a client")]
#[test_case(true, Left::Signalled(&[libc::SIGHUP]); "hung up")]
#[test_case(true, Left::Signalled(&[libc::SIGTERM]); "asked to stop")]
#[test_case(true, Left::Signalled(&[libc::SIGTERM, libc::SIGHUP]); "at the end of a login session")]
fn a_worker_saves_and_releases_when_it_has_to_leave(connected: bool, left: Left) {
    let home = Home::new();
    let mut worker = Launched::by(&home);
    let address = worker.address();
    let client = connected.then(|| {
        let (session, owner) = open_as_owner(&address);
        let (running, gone) = flume::bounded(0);
        let frontend = Frontend::through(Arc::new(Dial::new(address, "test")), gone).unwrap();
        (session, owner, frontend, running)
    });

    let stdin = worker.child.stdin.take();
    match left {
        Left::LauncherIsGone => drop(stdin),
        Left::Signalled(signals) => {
            for signal in signals {
                kill(worker.child.id(), *signal);
            }
            // The daemon is still there.
            std::mem::forget(stdin);
        }
    }

    assert!(worker.wait().success());
    if let Some((session, _owner, _frontend, _running)) = client {
        assert!(home.is_released(session));
    }
}
