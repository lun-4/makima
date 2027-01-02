//! Every mode of makima, ended by a signal while its agent runs a bash command
//! and an MCP server that ignores the end of its input runs beside it. Each
//! must end both, give up the lease of its session and exit with 128 plus the
//! signal. The headless modes do so also when their client stopped reading
//! with their stdout full.
//!
//! Every wait is for an event (a line in a pipe, the end of a pipe, an answer
//! of makima, the end of a process), and all waits of a test share one
//! deadline, [`TEST_LIMIT`], which only ends a test that would hang. It is
//! well below the limit of nextest, so a hang says what it waited for and
//! ends what it started.
//!
//! Unix only: Windows has none of the signals.
#![cfg(unix)]

#[path = "support/programs.rs"]
mod programs;
#[allow(dead_code, reason = "the other half serves tests/stop_signals.rs")]
#[path = "support/signals.rs"]
mod signals;

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{self, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

use makima_storage::paths::APP_NAME;
use makima_storage::store::{CwdKey, SqliteStore, Store};
use serde_json::{Value, json};
use signals::{Pipe, PseudoTerminal, Running, Signalled, check, left, open_nonblocking, provider};
use tempfile::TempDir;
use test_case::test_case;

const PROMPT: &str = "run the command";
const PROVIDER: &str = "mock";
const MODEL: &str = "model";
const API_KEY_ENV: &str = "MOCK_API_KEY";
/// Any request that leaves loopback dies here instead of reaching the network.
const DEAD_PROXY: &str = "http://127.0.0.1:1";
const LOOPBACK: &str = "127.0.0.1,localhost";
const WORK: &str = "work";
const TERM: &str = "xterm-256color";
/// Below the 300 s after which nextest ends a test.
const TEST_LIMIT: Duration = Duration::from_secs(180);
/// Longer than [`TEST_LIMIT`]; `sleep infinity` is not portable.
const LONG_SECS: u32 = 600;
const COMMAND_PIPE: &str = "command";
const SERVER_PIPE: &str = "server";
const OUTPUT_PIPE: &str = "stdout";
const ACP_INITIALIZE_ID: u64 = 1;
const ACP_NEW_SESSION_ID: u64 = 2;
const ACP_PROMPT_ID: u64 = 3;
const NO_EXIT: &str = "makima did not exit";
const NO_ANSWER: &str = "makima never answered";
const NO_STALL: &str = "the reader of makima's stdout never stopped";
const NO_SERVER: &str = "the MCP server never started";
const NO_STDERR_END: &str = "makima's stderr never ended";
const TERMINAL_IS_READ: &str = "a terminal is always read";
const PANICKED: &str = "panicked";
const LEASE_HELD: &str = "the lease was not released";
const NO_RESULT: &str = "SDK mode sent no result for the turn that it stopped";
const RESULT_TYPE: &str = "result";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Tui,
    Print,
    Sdk,
    Acp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Client {
    Reading,
    /// Keeps stdout open, reads no more of it, and fills it.
    Stalled,
}

#[test_case(Mode::Tui, Client::Reading, libc::SIGTERM ; "tui_sigterm")]
#[test_case(Mode::Tui, Client::Reading, libc::SIGINT ; "tui_sigint")]
#[test_case(Mode::Tui, Client::Reading, libc::SIGHUP ; "tui_sighup")]
#[test_case(Mode::Print, Client::Reading, libc::SIGTERM ; "print_sigterm")]
#[test_case(Mode::Print, Client::Reading, libc::SIGINT ; "print_sigint")]
#[test_case(Mode::Print, Client::Reading, libc::SIGHUP ; "print_sighup")]
#[test_case(Mode::Print, Client::Stalled, libc::SIGTERM ; "print_sigterm_with_a_stalled_client")]
#[test_case(Mode::Sdk, Client::Reading, libc::SIGTERM ; "sdk_sigterm")]
#[test_case(Mode::Sdk, Client::Reading, libc::SIGINT ; "sdk_sigint")]
#[test_case(Mode::Sdk, Client::Reading, libc::SIGHUP ; "sdk_sighup")]
#[test_case(Mode::Sdk, Client::Stalled, libc::SIGTERM ; "sdk_sigterm_with_a_stalled_client")]
#[test_case(Mode::Acp, Client::Reading, libc::SIGTERM ; "acp_sigterm")]
#[test_case(Mode::Acp, Client::Reading, libc::SIGINT ; "acp_sigint")]
#[test_case(Mode::Acp, Client::Reading, libc::SIGHUP ; "acp_sighup")]
#[test_case(Mode::Acp, Client::Stalled, libc::SIGTERM ; "acp_sigterm_with_a_stalled_client")]
fn a_signal_ends_the_mode_and_all_it_started(mode: Mode, client: Client, signal: i32) {
    let started = Started::new(mode);
    if client == Client::Stalled {
        started.makima.stall();
    }

    started.makima.signal(signal);

    if (mode, client) == (Mode::Sdk, Client::Reading) {
        started.makima.assert_stopped_turn_reported();
    }
    started.assert_all_ended(signal);
}

/// Only Linux tells makima that nobody reads its stdout any more, which counts
/// as SIGHUP. Print mode must not panic at its next write either.
#[cfg(target_os = "linux")]
#[test]
fn print_mode_ends_when_its_client_goes_away() {
    let mut started = Started::new(Mode::Print);

    started.makima.go_away();

    started.assert_all_ended(libc::SIGHUP);
}

/// A makima in {mode} whose bash command and MCP server both run.
struct Started {
    world: World,
    mode: Mode,
    makima: Makima,
    command: Running,
    server: Running,
}

impl Started {
    fn new(mode: Mode) -> Self {
        let world = World::new();
        let server = world.watch(SERVER_PIPE);
        let makima = world.start(mode);
        let command = world
            .pipe(COMMAND_PIPE)
            .wait_for_start_until(Signalled::Group, world.deadline);
        let server = server.join().expect(NO_SERVER);
        Self {
            world,
            mode,
            makima,
            command,
            server,
        }
    }

    /// Makima exited as after {signal}, ended both, gave up its lease and did
    /// not panic.
    fn assert_all_ended(self, signal: i32) {
        let Self {
            world,
            mode,
            makima,
            command,
            server,
        } = self;
        let status = makima.exit_status();
        command.wait_for_end_until(world.deadline);
        server.wait_for_end_until(world.deadline);
        // Only now, as the processes that it started may hold it too.
        let stderr = makima.stderr();
        assert_eq!(
            status.code(),
            Some(128 + signal),
            "{status:?}\n{stderr}\n{}",
            world.log()
        );
        assert!(!stderr.contains(PANICKED), "{stderr}");
        // Print mode keeps no session, so it has no lease either.
        if mode != Mode::Print {
            world.assert_session_saved_and_free();
        }
        programs::assert_no_provider_cli(world.home.path());
    }
}

/// An isolated home whose only provider answers {PROMPT} with a bash command
/// that never ends, and whose MCP server never ends either.
struct World {
    home: TempDir,
    deadline: Instant,
}

impl World {
    fn new() -> Self {
        let world = Self {
            home: TempDir::new().unwrap(),
            deadline: Instant::now() + TEST_LIMIT,
        };
        let work = world.home.path().join(WORK);
        for dir in [&world.config(), &world.state(), &work] {
            fs::create_dir_all(dir).unwrap();
        }
        let command = Pipe::new(world.pipe(COMMAND_PIPE).0);
        let server = Pipe::new(world.pipe(SERVER_PIPE).0);
        fs::write(
            world.config().join("providers.toml"),
            format!(
                "[{PROVIDER}]\nprotocol = \"openai\"\nbase_url = \"{}\"\n\
                 api_key_env = \"{API_KEY_ENV}\"\ndiscover_models = false\n\n\
                 [[{PROVIDER}.models]]\nid = \"{MODEL}\"\ntier = \"strong\"\n\
                 context_window = 32768\nmax_output_tokens = 4096\n",
                provider(PROMPT, bash_command(&command))
            ),
        )
        .unwrap();
        fs::write(world.config().join("mcp.toml"), mcp_config(&server)).unwrap();
        fs::write(world.state().join("models-dev-catalog.json"), "{}").unwrap();
        world
    }

    fn config(&self) -> PathBuf {
        self.home.path().join(".config").join(APP_NAME)
    }

    fn state(&self) -> PathBuf {
        self.home.path().join(".local/state").join(APP_NAME)
    }

    /// Canonical, as makima keys its sessions by it.
    fn work(&self) -> PathBuf {
        fs::canonicalize(self.home.path().join(WORK)).unwrap()
    }

    fn pipe(&self, name: &str) -> Pipe {
        Pipe(self.home.path().join(name))
    }

    /// Waits for the start of what writes to the pipe {name} on a thread of
    /// its own, since it may wait for makima, which waits for the other one.
    fn watch(&self, name: &str) -> thread::JoinHandle<Running> {
        let pipe = self.pipe(name);
        let deadline = self.deadline;
        thread::spawn(move || pipe.wait_for_start_until(Signalled::Group, deadline))
    }

    fn log(&self) -> String {
        let log = self.home.path().join(".local/logs").join(APP_NAME);
        fs::read_to_string(log.join("makima.log")).unwrap_or_default()
    }

    fn start(&self, mode: Mode) -> Makima {
        let home = self.home.path();
        let spec = format!("{PROVIDER}/{MODEL}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_makima"));
        match mode {
            Mode::Tui => command.args(["--yolo", "-m", &spec, "-p", PROMPT]),
            Mode::Print => command.args(["--print", "--yolo", "-m", &spec, "-p", PROMPT]),
            Mode::Sdk => command.args(["--print", "--yolo", "-m", &spec]).args([
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
            ]),
            Mode::Acp => command.args(["acp", "--yolo", "-m", &spec]),
        };
        command
            .current_dir(self.work())
            .env_clear()
            .env("PATH", programs::path())
            .env("TERM", TERM)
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
            .env(API_KEY_ENV, "test");
        Makima::spawn(command, mode, self)
    }

    fn session(&self) -> (SqliteStore, String) {
        let store = SqliteStore::open(&self.state()).unwrap();
        let cwd = self.work();
        let session = store.latest(&CwdKey::new(&cwd.to_string_lossy())).unwrap();
        (store, session.expect("the session is stored"))
    }

    fn assert_session_saved_and_free(&self) {
        let (store, session) = self.session();
        let records = store.load_all(&session).unwrap();
        assert!(records.iter().any(|record| record.payload.contains(PROMPT)));
        let lease = store.claim(&session, process::id(), None).unwrap();
        assert!(lease.is_some(), "{LEASE_HELD}");
    }
}

/// What the agent runs. It keeps {pipe} open for as long as it lives.
fn bash_command(pipe: &Pipe) -> Value {
    json!({
        "command": format!("exec 3>{}; echo $$ $PPID >&3; sleep {LONG_SECS}", pipe.0.display()),
        "description": "never ends",
    })
}

/// An MCP server `srv` with one tool, which goes on after its input ended and
/// ignores SIGHUP. It keeps {pipe} open for as long as it lives.
fn mcp_config(pipe: &Pipe) -> String {
    format!(
        r#"
[mcp.srv]
command = ["sh", "-c", '''
trap '' HUP
exec 3>{pipe}
echo $$ $PPID >&3
while read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  [ -n "$id" ] || continue
  case $line in
    *'"initialize"'*) result='{{"protocolVersion":"2025-03-26","capabilities":{{"tools":{{}}}},"serverInfo":{{"name":"srv","version":"1"}}}}' ;;
    *'"tools/list"'*) result='{{"tools":[{{"name":"get","inputSchema":{{"type":"object"}}}}]}}' ;;
    *) result='{{}}' ;;
  esac
  printf '{{"jsonrpc":"2.0","id":%s,"result":%s}}\n' "$id" "$result"
done
sleep {LONG_SECS}
''']
"#,
        pipe = pipe.0.display()
    )
}

/// A makima in a session of its own. A failed test ends its group.
struct Makima {
    pid: libc::pid_t,
    exited: Receiver<ExitStatus>,
    deadline: Instant,
    /// Keep makima's input open, since its end is not a request to stop.
    _terminal: Option<PseudoTerminal>,
    stdin: Option<ChildStdin>,
    output: Option<Output>,
    /// All that makima wrote to stderr, once it has ended. The TUI writes it
    /// to its terminal.
    stderr: Option<Receiver<String>>,
}

impl Makima {
    fn spawn(mut command: Command, mode: Mode, world: &World) -> Self {
        let terminal = (mode == Mode::Tui).then(PseudoTerminal::open);
        let mut output = None;
        if let Some((_, slave)) = &terminal {
            let tty = || Stdio::from(slave.try_clone().unwrap());
            command.stdin(tty()).stdout(tty()).stderr(tty());
        } else {
            let stdin = match mode {
                Mode::Print => Stdio::null(),
                _ => Stdio::piped(),
            };
            let (opened, stdout) = Output::open(world.home.path().join(OUTPUT_PIPE));
            output = Some(opened);
            command.stdin(stdin).stdout(stdout).stderr(Stdio::piped());
        }
        let on_terminal = terminal.is_some();
        // SAFETY: only async-signal-safe calls between fork and exec.
        unsafe {
            command.pre_exec(move || {
                for signal in [libc::SIGHUP, libc::SIGINT, libc::SIGTERM] {
                    libc::signal(signal, libc::SIG_DFL);
                }
                check(libc::setsid())?;
                if on_terminal {
                    check(libc::ioctl(libc::STDOUT_FILENO, libc::TIOCSCTTY as _, 0))?;
                }
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        // Only makima may hold the writing end, or its end would not show.
        drop(command);
        let stdin = child.stdin.take();
        let stderr = child.stderr.take().map(|mut pipe| {
            let (text_tx, text) = mpsc::channel();
            thread::spawn(move || {
                let mut written = String::new();
                let _ = pipe.read_to_string(&mut written);
                let _ = text_tx.send(written);
            });
            text
        });
        let pid = child.id() as libc::pid_t;
        let (exited_tx, exited) = mpsc::channel();
        thread::spawn(move || exited_tx.send(child.wait().unwrap()));
        let mut makima = Self {
            pid,
            exited,
            deadline: world.deadline,
            _terminal: terminal.map(|(terminal, _)| terminal),
            stdin,
            output,
            stderr,
        };
        match (mode, &mut makima.stdin, &makima.output) {
            (Mode::Sdk, Some(stdin), _) => send(
                stdin,
                json!({"type": "user", "message": {"role": "user", "content": PROMPT}}),
            ),
            (Mode::Acp, Some(stdin), Some(output)) => {
                acp_prompt(stdin, &output.lines, &world.work(), world.deadline)
            }
            _ => {}
        }
        makima
    }

    fn signal(&self, signal: i32) {
        // SAFETY: the child was not waited for while no exit was received.
        assert_eq!(unsafe { libc::kill(self.pid, signal) }, 0);
    }

    /// Reads no more of what makima writes, and lets nothing more of it fit.
    fn stall(&self) {
        let filler = self.stop_reading();
        // The reader may have taken a part of the first filling.
        fill_with_lines(&filler);
    }

    /// Closes the reading end of makima's stdout.
    #[cfg(target_os = "linux")]
    fn go_away(&mut self) {
        drop(self.stop_reading());
        self.output = None;
    }

    /// Stops the reader between two lines. Returns a writer of the test's own,
    /// with which the pipe was filled, so that a reader that waited for a
    /// line got to its end.
    fn stop_reading(&self) -> File {
        let output = self.output.as_ref().expect(TERMINAL_IS_READ);
        output.stop.send(()).unwrap();
        let filler = open_nonblocking(&output.fifo, false);
        fill_with_lines(&filler);
        output
            .stopped
            .recv_timeout(left(self.deadline))
            .expect(NO_STALL);
        filler
    }

    /// SDK mode ends the turn that a stop cut short with a failed `result`.
    fn assert_stopped_turn_reported(&self) {
        let output = self.output.as_ref().expect(TERMINAL_IS_READ);
        let result = loop {
            let message = output
                .lines
                .recv_timeout(left(self.deadline))
                .expect(NO_RESULT);
            if message["type"] == RESULT_TYPE {
                break message;
            }
        };
        assert_eq!(result["is_error"], true, "{result}");
    }

    fn stderr(&self) -> String {
        self.stderr.as_ref().map_or_else(String::new, |text| {
            text.recv_timeout(left(self.deadline)).expect(NO_STDERR_END)
        })
    }

    fn exit_status(&self) -> ExitStatus {
        let status = self
            .exited
            .recv_timeout(left(self.deadline))
            .expect(NO_EXIT);
        assert!(status.signal().is_none(), "makima was ended by {status:?}");
        status
    }
}

impl Drop for Makima {
    fn drop(&mut self) {
        // SAFETY: only sends a signal. Once makima has exited, its group is
        // gone or only what it left behind.
        unsafe { libc::killpg(self.pid, libc::SIGKILL) };
    }
}

/// Makima's stdout, a named pipe, so that the test can fill it while it
/// keeps it open. A thread reads it until [`Makima::stall`].
struct Output {
    fifo: PathBuf,
    lines: Receiver<Value>,
    /// Dropped at the end of the test, which lets the reader close the pipe.
    stop: Sender<()>,
    stopped: Receiver<()>,
}

impl Output {
    /// Also returns the end for makima.
    fn open(fifo: PathBuf) -> (Self, File) {
        Pipe::new(fifo.clone());
        // Without a writer only a reader that does not wait can open it.
        let reading = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .unwrap();
        let writing = OpenOptions::new().write(true).open(&fifo).unwrap();
        // SAFETY: the descriptor is open for as long as `reading` lives.
        check(unsafe { libc::fcntl(reading.as_raw_fd(), libc::F_SETFL, 0) }).unwrap();
        let (lines_tx, lines) = mpsc::channel();
        let (stop, stop_rx) = mpsc::channel();
        let (stopped_tx, stopped) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = BufReader::new(reading);
            let mut line = String::new();
            while stop_rx.try_recv().is_err() {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
                }
                if let Ok(message) = serde_json::from_str(&line) {
                    let _ = lines_tx.send(message);
                }
            }
            let _ = stopped_tx.send(());
            let _ = stop_rx.recv();
        });
        let output = Self {
            fifo,
            lines,
            stop,
            stopped,
        };
        (output, writing)
    }
}

/// `initialize`, `session/new` in {work}, then `session/prompt` with {PROMPT}.
fn acp_prompt(stdin: &mut ChildStdin, output: &Receiver<Value>, work: &Path, deadline: Instant) {
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": ACP_INITIALIZE_ID, "method": "initialize",
               "params": {"protocolVersion": 1, "clientCapabilities": {}}}),
    );
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": ACP_NEW_SESSION_ID, "method": "session/new",
               "params": {"cwd": work, "mcpServers": []}}),
    );
    let opened = loop {
        let message = output.recv_timeout(left(deadline)).expect(NO_ANSWER);
        if message["id"] == ACP_NEW_SESSION_ID {
            break message;
        }
    };
    let session = &opened["result"]["sessionId"];
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": ACP_PROMPT_ID, "method": "session/prompt",
               "params": {"sessionId": session, "prompt": [{"type": "text", "text": PROMPT}]}}),
    );
}

/// Writes empty lines until nobody else can without waiting. Lines, so that a
/// reader in the middle of one gets to its end.
fn fill_with_lines(mut file: &File) {
    while file.write(b"\n").is_ok() {}
}

fn send(stdin: &mut ChildStdin, message: Value) {
    writeln!(stdin, "{message}").unwrap();
    stdin.flush().unwrap();
}
