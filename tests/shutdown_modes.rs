//! Every mode of makima, ended by a signal while its agent runs a bash command
//! and an MCP server that ignores the end of its input runs beside it. Each
//! must end both, give up the lease of its session and exit with 128 plus the
//! signal.
//!
//! Every wait is for an event (a line in a pipe, the end of a pipe, an answer
//! of makima, the end of a process), so [`HANG_GUARD`] only ends a test that
//! would hang.
//!
//! Unix only: Windows has none of the signals.
#![cfg(unix)]

#[path = "support/programs.rs"]
mod programs;
#[allow(dead_code, reason = "the other half serves tests/stop_signals.rs")]
#[path = "support/signals.rs"]
mod signals;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{self, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;

use makima_storage::paths::APP_NAME;
use makima_storage::store::{CwdKey, SqliteStore, Store};
use serde_json::{Value, json};
use signals::{HANG_GUARD, Pipe, PseudoTerminal, Running, Signalled, check, provider};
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
/// Longer than [`HANG_GUARD`]; `sleep infinity` is not portable.
const LONG_SECS: u32 = 600;
const COMMAND_PIPE: &str = "command";
const SERVER_PIPE: &str = "server";
const ACP_INITIALIZE_ID: u64 = 1;
const ACP_NEW_SESSION_ID: u64 = 2;
const ACP_PROMPT_ID: u64 = 3;
const NO_EXIT: &str = "makima did not exit";
const NO_ANSWER: &str = "makima never answered";
const LEASE_HELD: &str = "the lease was not released";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Tui,
    Print,
    Sdk,
    Acp,
}

#[test_case(Mode::Tui, libc::SIGTERM ; "tui_sigterm")]
#[test_case(Mode::Tui, libc::SIGINT ; "tui_sigint")]
#[test_case(Mode::Tui, libc::SIGHUP ; "tui_sighup")]
#[test_case(Mode::Print, libc::SIGTERM ; "print_sigterm")]
#[test_case(Mode::Print, libc::SIGINT ; "print_sigint")]
#[test_case(Mode::Print, libc::SIGHUP ; "print_sighup")]
#[test_case(Mode::Sdk, libc::SIGTERM ; "sdk_sigterm")]
#[test_case(Mode::Sdk, libc::SIGINT ; "sdk_sigint")]
#[test_case(Mode::Sdk, libc::SIGHUP ; "sdk_sighup")]
#[test_case(Mode::Acp, libc::SIGTERM ; "acp_sigterm")]
#[test_case(Mode::Acp, libc::SIGINT ; "acp_sigint")]
#[test_case(Mode::Acp, libc::SIGHUP ; "acp_sighup")]
fn a_signal_ends_the_mode_and_all_it_started(mode: Mode, signal: i32) {
    let world = World::new();
    let server = world.watch(SERVER_PIPE);
    let makima = world.start(mode);
    let command = world.pipe(COMMAND_PIPE).wait_for_start(Signalled::Group);
    let server = server.join().expect("the MCP server never started");

    makima.signal(signal);

    let status = makima.exit_status();
    assert_eq!(
        status.code(),
        Some(128 + signal),
        "{status:?}\n{}",
        world.log()
    );
    command.wait_for_end();
    server.wait_for_end();
    // Print mode keeps no session, so it has no lease either.
    if mode != Mode::Print {
        world.assert_session_saved_and_free();
    }
    programs::assert_no_provider_cli(world.home.path());
}

/// An isolated home whose only provider answers {PROMPT} with a bash command
/// that never ends, and whose MCP server never ends either.
struct World {
    home: TempDir,
}

impl World {
    fn new() -> Self {
        let world = Self {
            home: TempDir::new().unwrap(),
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
        thread::spawn(move || pipe.wait_for_start(Signalled::Group))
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
        Makima::spawn(command, mode, &self.work())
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
    /// Keeps makima's input open, since its end is not a request to stop.
    _terminal: Option<PseudoTerminal>,
    _stdin: Option<ChildStdin>,
}

impl Makima {
    fn spawn(mut command: Command, mode: Mode, work: &Path) -> Self {
        let terminal = (mode == Mode::Tui).then(PseudoTerminal::open);
        if let Some((_, slave)) = &terminal {
            let tty = || Stdio::from(slave.try_clone().unwrap());
            command.stdin(tty()).stdout(tty()).stderr(tty());
        } else {
            let stdin = match mode {
                Mode::Print => Stdio::null(),
                _ => Stdio::piped(),
            };
            command.stdin(stdin).stdout(Stdio::piped());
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
        let mut stdin = child.stdin.take();
        if let Some(stdout) = child.stdout.take() {
            let output = json_lines(stdout);
            match (mode, &mut stdin) {
                (Mode::Sdk, Some(stdin)) => send(
                    stdin,
                    json!({"type": "user", "message": {"role": "user", "content": PROMPT}}),
                ),
                (Mode::Acp, Some(stdin)) => acp_prompt(stdin, &output, work),
                _ => {}
            }
        }
        let pid = child.id() as libc::pid_t;
        let (exited_tx, exited) = mpsc::channel();
        thread::spawn(move || exited_tx.send(child.wait().unwrap()));
        Self {
            pid,
            exited,
            _terminal: terminal.map(|(terminal, _)| terminal),
            _stdin: stdin,
        }
    }

    fn signal(&self, signal: i32) {
        // SAFETY: the child was not waited for while no exit was received.
        assert_eq!(unsafe { libc::kill(self.pid, signal) }, 0);
    }

    fn exit_status(&self) -> ExitStatus {
        let status = self.exited.recv_timeout(HANG_GUARD).expect(NO_EXIT);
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

/// `initialize`, `session/new` in {work}, then `session/prompt` with {PROMPT}.
fn acp_prompt(stdin: &mut ChildStdin, output: &Receiver<Value>, work: &Path) {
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
        let message = output.recv_timeout(HANG_GUARD).expect(NO_ANSWER);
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

fn send(stdin: &mut ChildStdin, message: Value) {
    writeln!(stdin, "{message}").unwrap();
    stdin.flush().unwrap();
}

/// Reads stdout to its end, so makima never finds it closed. Takes only JSON.
fn json_lines(stdout: ChildStdout) -> Receiver<Value> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Ok(message) = serde_json::from_str(&line) {
                let _ = tx.send(message);
            }
        }
    });
    rx
}
