//! The TUI in a pseudo terminal, ended from outside while the agent runs a
//! bash command: by each signal, and by closing the terminal, also with SIGHUP
//! ignored as under `nohup`. Each time it must shut down as on a normal exit.
//!
//! Every wait is for an event (a line in a pipe, the end of a pipe, output of
//! the terminal, the end of a process), so [`HANG_GUARD`] only ends a test that
//! would hang.
//!
//! Unix only: Windows has none of the signals.
#![cfg(unix)]

use std::ffi::CString;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};
use std::{io, mem, process, ptr};

use makima_agent::tools::BASH_TOOL_NAME;
use makima_config::PROJECT_DIR;
use makima_config::project::GatedFile;
use makima_storage::paths::APP_NAME;
use makima_storage::store::{CwdKey, SqliteStore, Store};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

const HANG_GUARD: Duration = Duration::from_secs(120);
const PROMPT: &str = "run the command";
/// Its last character shows on the screen once all of it was typed.
const DRAFT: &str = "a draft\u{a7}";
const DRAFT_END: &str = "\u{a7}";
/// One word of the question, since blank cells are skipped, not drawn.
const TRUST_QUESTION: &str = "restricted";
const LEAVE_ALTERNATE_SCREEN: &str = "\u{1b}[?1049l";
const TEXT_REPLY: &str = "ok";
const ALT_O: &[u8] = b"\x1bo";
const CTRL_Z: &[u8] = b"\x1a";
/// Longer than [`HANG_GUARD`]; `sleep infinity` is not portable.
const LONG_SECS: u32 = 600;
const COLUMNS: u16 = 110;
const ROWS: u16 = 34;
/// How a shell exits that a signal did not end.
const SURVIVED: i32 = 7;
const TERMINAL_GONE_LOG: &str = "terminal is gone, shutting down";
const SIGNAL_LOG: &str = "signal received, shutting down";
const FORCED_LOG: &str = "exiting without a shutdown";
/// Any request that leaves loopback dies here instead of reaching the network.
const DEAD_PROXY: &str = "http://127.0.0.1:1";
/// Goes on once the TUI is suspended, and ends it as a user does from the
/// shell. `wait` answers 148, a job stopped by SIGTSTP, until bash has noticed
/// that the job runs again.
const JOB_CONTROL_SHELL: &str = r#"
set -m
"$0" "$@"
kill -TERM %1
status=148
while [ $status = 148 ]; do wait %1; status=$?; done
exit $status
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Signal(i32),
    CloseTerminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    Plain,
    /// As under `nohup`.
    HangupIgnored,
    /// The prompt comes on stdin, so crossterm opens the terminal itself.
    PipedPrompt,
}

#[test_case(Start::Plain, End::Signal(libc::SIGTERM), libc::SIGTERM ; "sigterm")]
#[test_case(Start::Plain, End::Signal(libc::SIGINT), libc::SIGINT ; "sigint")]
#[test_case(Start::Plain, End::Signal(libc::SIGHUP), libc::SIGHUP ; "sighup")]
#[test_case(Start::Plain, End::CloseTerminal, libc::SIGHUP ; "closed_terminal")]
#[test_case(Start::HangupIgnored, End::CloseTerminal, libc::SIGHUP ; "closed_terminal_with_sighup_ignored")]
#[test_case(Start::PipedPrompt, End::CloseTerminal, libc::SIGHUP ; "closed_terminal_with_a_piped_prompt")]
fn the_tui_shuts_down(start: Start, end: End, signal: i32) {
    let world = World::new();
    let mut makima = world.start(start);
    let command = world.running_command();
    makima.terminal.write(DRAFT.as_bytes());
    makima.terminal.wait_for(DRAFT_END);

    match end {
        End::Signal(signal) => makima.signal(signal),
        End::CloseTerminal => makima.terminal.close(),
    }

    assert_eq!(makima.exit_code(), 128 + signal);
    command.wait_for_end();
    world.assert_session_saved_and_free();
    world.assert_saved(DRAFT);
    let log = world.log();
    assert!(!log.contains(FORCED_LOG), "{log}");
    if end == End::CloseTerminal {
        assert!(log.contains(TERMINAL_GONE_LOG), "{log}");
    } else {
        assert!(log.contains(SIGNAL_LOG), "{log}");
        makima.terminal.assert_restored();
    }
}

/// A signal that the command ignores or blocks would let it survive Esc and
/// the end of its session.
#[test_case(Start::Plain, "" ; "none_is_ignored")]
#[test_case(Start::HangupIgnored, "HUP " ; "only_what_makima_was_started_with")]
fn a_command_gets_the_signal_handling_of_makima_s_parent(start: Start, survived: &str) {
    let world = World::new();
    let mut makima = world.start(start);
    let command = world.running_command();
    makima.signal(libc::SIGTERM);
    makima.exit_code();
    assert_eq!(command.survived, survived);
}

#[test]
fn an_open_editor_can_save_before_the_tui_ends() {
    let world = World::new();
    let mut makima = world.start(Start::Plain);
    let command = world.running_command();
    makima.terminal.write(ALT_O);
    let editor = world.running_editor();

    makima.signal(libc::SIGTERM);

    assert_eq!(makima.exit_code(), 128 + libc::SIGTERM);
    editor.wait_for_end();
    assert!(world.editor_saved().exists());
    command.wait_for_end();
    world.assert_session_saved_and_free();
    makima.terminal.assert_restored();
}

#[test]
fn a_suspended_tui_shuts_down_from_the_background() {
    let world = World::new();
    let mut command = Command::new("bash");
    command
        .args(["-c", JOB_CONTROL_SHELL, env!("CARGO_BIN_EXE_makima")])
        .args(["--yolo", "-p", PROMPT]);
    let mut shell = world.spawn(command, Start::Plain);
    let command = world.running_command();
    shell.terminal.write(DRAFT.as_bytes());
    shell.terminal.wait_for(DRAFT_END);

    shell.terminal.write(CTRL_Z);

    assert_eq!(shell.exit_code(), 128 + libc::SIGTERM);
    command.wait_for_end();
    world.assert_session_saved_and_free();
    world.assert_saved(DRAFT);
    shell.terminal.assert_restored();
}

/// No session is open yet, so nothing waits for the answer.
#[test_case(Start::Plain, End::Signal(libc::SIGTERM), libc::SIGTERM ; "sigterm")]
#[test_case(Start::HangupIgnored, End::CloseTerminal, libc::SIGHUP ; "closed_terminal_with_sighup_ignored")]
fn the_folder_trust_question_ends(start: Start, end: End, signal: i32) {
    let world = World::new();
    let project = world.work().join(PROJECT_DIR);
    fs::create_dir_all(&project).unwrap();
    fs::write(project.join(GatedFile::InitLua.file_name()), "").unwrap();
    let mut makima = world.start(start);
    makima.terminal.wait_for(TRUST_QUESTION);

    match end {
        End::Signal(signal) => makima.signal(signal),
        End::CloseTerminal => makima.terminal.close(),
    }

    assert_eq!(makima.exit_code(), 128 + signal);
    if end != End::CloseTerminal {
        makima.terminal.assert_cooked();
    }
}

/// An isolated home whose only provider answers {PROMPT} with a bash command
/// that never ends.
struct World {
    home: TempDir,
}

impl World {
    fn new() -> Self {
        let world = Self {
            home: TempDir::new().unwrap(),
        };
        let config = world.home.path().join(".config").join(APP_NAME);
        for dir in [&config, &world.state(), &world.work()] {
            fs::create_dir_all(dir).unwrap();
        }
        for fifo in [world.command_pipe(), world.editor_pipe()] {
            let path = CString::new(fifo.as_os_str().as_bytes()).unwrap();
            // SAFETY: `path` is a valid C string.
            assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        }
        fs::write(
            config.join("providers.toml"),
            format!(
                "[mock]\nprotocol = \"openai\"\nbase_url = \"{}\"\n\
                 api_key_env = \"MOCK_API_KEY\"\ndiscover_models = false\n\n\
                 [[mock.models]]\nid = \"model\"\ntier = \"strong\"\n\
                 context_window = 32768\nmax_output_tokens = 4096\n",
                provider(self::command(&world.command_pipe()))
            ),
        )
        .unwrap();
        fs::write(world.state().join("models-dev-catalog.json"), "{}").unwrap();
        world
    }

    fn work(&self) -> PathBuf {
        self.home.path().join("work")
    }

    fn state(&self) -> PathBuf {
        self.home.path().join(".local/state").join(APP_NAME)
    }

    fn command_pipe(&self) -> PathBuf {
        self.home.path().join("command")
    }

    fn editor_pipe(&self) -> PathBuf {
        self.home.path().join("editor")
    }

    /// What the editor writes when it is asked to end.
    fn editor_saved(&self) -> PathBuf {
        self.home.path().join("saved")
    }

    fn log(&self) -> String {
        let logs = self.home.path().join(".local/logs").join(APP_NAME);
        fs::read_to_string(logs.join("makima.log")).unwrap()
    }

    fn start(&self, start: Start) -> Makima {
        let mut command = Command::new(env!("CARGO_BIN_EXE_makima"));
        command.arg("--yolo");
        if start != Start::PipedPrompt {
            command.args(["-p", PROMPT]);
        }
        self.spawn(command, start)
    }

    fn spawn(&self, mut command: Command, start: Start) -> Makima {
        let home = self.home.path();
        let editor = format!(
            "bash -c 'exec 3>{}; trap \"touch {}; exit\" TERM; echo started >&3; \
             sleep {LONG_SECS} & wait' editor",
            self.editor_pipe().display(),
            self.editor_saved().display(),
        );
        command
            .current_dir(self.work())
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
            .env("no_proxy", "127.0.0.1,localhost")
            .env("MOCK_API_KEY", "test")
            .env("EDITOR", editor);
        Makima::spawn(command, start)
    }

    fn running_command(&self) -> Running {
        Running::wait_for(&self.command_pipe())
    }

    fn running_editor(&self) -> Running {
        Running::wait_for(&self.editor_pipe())
    }

    fn session(&self) -> (SqliteStore, String) {
        let store = SqliteStore::open(&self.state()).unwrap();
        let cwd = fs::canonicalize(self.work()).unwrap();
        let session = store.latest(&CwdKey::new(&cwd.to_string_lossy())).unwrap();
        (store, session.expect("the session is stored"))
    }

    fn assert_saved(&self, text: &str) {
        let (store, session) = self.session();
        let records = store.load_all(&session).unwrap();
        assert!(records.iter().any(|record| record.payload.contains(text)));
    }

    fn assert_session_saved_and_free(&self) {
        self.assert_saved(PROMPT);
        let (store, session) = self.session();
        let lease = store.claim(&session, process::id(), None).unwrap();
        assert!(lease.is_some(), "the lease was not released");
    }
}

/// What the agent runs. It tells which signals a child of it survives, and
/// keeps {pipe} open for as long as it or a child of it lives.
fn command(pipe: &Path) -> Value {
    json!({
        "command": format!(
            "exec 3>{}; survived=; for s in HUP INT TERM; do \
             sh -c \"kill -$s \\$\\$; exit {SURVIVED}\"; \
             [ $? = {SURVIVED} ] && survived=\"$survived$s \"; \
             done; echo \"$survived\" >&3; sleep {LONG_SECS}",
            pipe.display()
        ),
        "description": "never ends",
    })
}

/// A process that holds the write end of a named pipe.
struct Running {
    survived: String,
    ended: Receiver<()>,
}

impl Running {
    fn wait_for(pipe: &Path) -> Self {
        let pipe = pipe.to_owned();
        let (line_tx, line_rx) = mpsc::channel();
        let (ended_tx, ended) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = BufReader::new(File::open(pipe).unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let _ = line_tx.send(line);
            let _ = reader.read_to_end(&mut Vec::new());
            let _ = ended_tx.send(());
        });
        let line = line_rx
            .recv_timeout(HANG_GUARD)
            .expect("the process never started");
        let survived = line.strip_suffix('\n').expect("the process ended early");
        Self {
            survived: survived.to_owned(),
            ended,
        }
    }

    fn wait_for_end(&self) {
        self.ended
            .recv_timeout(HANG_GUARD)
            .expect("the process went on after makima");
    }
}

struct Makima {
    pid: libc::pid_t,
    exited: Receiver<ExitStatus>,
    status: Option<ExitStatus>,
    terminal: PseudoTerminal,
}

impl Makima {
    fn spawn(mut command: Command, start: Start) -> Self {
        let (terminal, slave) = PseudoTerminal::open();
        let tty = || Stdio::from(slave.try_clone().unwrap());
        let piped = start == Start::PipedPrompt;
        let stdin = if piped { Stdio::piped() } else { tty() };
        command.stdin(stdin).stdout(tty()).stderr(tty());
        let on_hangup = match start {
            Start::HangupIgnored => libc::SIG_IGN,
            _ => libc::SIG_DFL,
        };
        // SAFETY: only async-signal-safe calls between fork and exec.
        unsafe {
            command.pre_exec(move || {
                libc::signal(libc::SIGHUP, on_hangup);
                libc::signal(libc::SIGINT, libc::SIG_DFL);
                libc::signal(libc::SIGTERM, libc::SIG_DFL);
                check(libc::setsid())?;
                check(libc::ioctl(libc::STDOUT_FILENO, libc::TIOCSCTTY as _, 0))?;
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(PROMPT.as_bytes()).unwrap();
        }
        let pid = child.id() as libc::pid_t;
        let (exited_tx, exited) = mpsc::channel();
        thread::spawn(move || exited_tx.send(child.wait().unwrap()));
        Self {
            pid,
            exited,
            status: None,
            terminal,
        }
    }

    fn signal(&self, signal: i32) {
        // SAFETY: the child was not waited for while no exit was received.
        assert_eq!(unsafe { libc::kill(self.pid, signal) }, 0);
    }

    fn exit_code(&mut self) -> i32 {
        let status = self
            .exited
            .recv_timeout(HANG_GUARD)
            .expect("makima did not exit");
        self.status = Some(status);
        status
            .code()
            .unwrap_or_else(|| panic!("makima was ended by signal {:?}", status.signal()))
    }
}

impl Drop for Makima {
    fn drop(&mut self) {
        if self.status.is_none() && self.exited.try_recv().is_err() {
            // SAFETY: no exit was received, so the pid is still the child's.
            unsafe { libc::kill(self.pid, libc::SIGKILL) };
        }
    }
}

/// The side of the terminal emulator. A thread takes the output, or makima
/// would block on it.
struct PseudoTerminal {
    master: Option<Arc<File>>,
    /// Closing it ends the thread, which holds the master too.
    stop: Option<UnixStream>,
    reader: Option<thread::JoinHandle<()>>,
    output: Receiver<Vec<u8>>,
    seen: Vec<u8>,
    slave: OwnedFd,
    mode: libc::termios,
}

impl PseudoTerminal {
    fn open() -> (Self, OwnedFd) {
        let (mut master, mut slave): (RawFd, RawFd) = (-1, -1);
        let mut size = libc::winsize {
            ws_row: ROWS,
            ws_col: COLUMNS,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: the pointers are valid, and the call fills both descriptors,
        // which nothing else owns.
        let (master, slave) = unsafe {
            check(libc::openpty(
                &mut master,
                &mut slave,
                ptr::null_mut(),
                ptr::null_mut(),
                &raw mut size,
            ))
            .unwrap();
            for fd in [master, slave] {
                check(libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC)).unwrap();
            }
            (File::from_raw_fd(master), OwnedFd::from_raw_fd(slave))
        };
        let master = Arc::new(master);
        let (stop, stopped) = UnixStream::pair().unwrap();
        let (output_tx, output) = mpsc::channel();
        let reading = Arc::clone(&master);
        let reader = thread::spawn(move || {
            let mut chunk = [0; 4096];
            while wait_readable(&*reading, &stopped)
                && let Ok(read @ 1..) = (&*reading).read(&mut chunk)
            {
                let _ = output_tx.send(chunk[..read].to_vec());
            }
        });
        let terminal = Self {
            master: Some(master),
            stop: Some(stop),
            reader: Some(reader),
            output,
            seen: Vec::new(),
            slave: slave.try_clone().unwrap(),
            mode: mode_of(&slave),
        };
        (terminal, slave)
    }

    fn write(&self, keys: &[u8]) {
        let mut master = self.master.as_deref().unwrap();
        master.write_all(keys).unwrap();
    }

    fn wait_for(&mut self, text: &str) {
        let deadline = Instant::now() + HANG_GUARD;
        while !self.has(text) {
            let chunk = self
                .output
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|_| panic!("{text:?} never showed: {}", self.text()));
            self.seen.extend(chunk);
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.seen).into_owned()
    }

    fn has(&self, text: &str) -> bool {
        self.seen
            .windows(text.len())
            .any(|window| window == text.as_bytes())
    }

    fn close(&mut self) {
        self.stop = None;
        self.reader.take().unwrap().join().unwrap();
        self.master = None;
    }

    fn assert_cooked(&self) {
        let (now, before) = (mode_of(&self.slave), self.mode);
        assert_eq!(
            (now.c_iflag, now.c_oflag, now.c_cflag, now.c_lflag),
            (
                before.c_iflag,
                before.c_oflag,
                before.c_cflag,
                before.c_lflag
            ),
        );
    }

    fn assert_restored(&mut self) {
        self.assert_cooked();
        self.wait_for(LEAVE_ALTERNATE_SCREEN);
    }
}

fn mode_of(terminal: &impl AsRawFd) -> libc::termios {
    // SAFETY: a zeroed termios is valid, and the call fills it.
    unsafe {
        let mut mode = mem::zeroed();
        check(libc::tcgetattr(terminal.as_raw_fd(), &mut mode)).unwrap();
        mode
    }
}

/// Waits for output, and answers `false` once `stopped` is closed.
fn wait_readable(output: &impl AsRawFd, stopped: &impl AsRawFd) -> bool {
    let mut fds = [output.as_raw_fd(), stopped.as_raw_fd()].map(|fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    });
    // SAFETY: the pointer and the length describe `fds`.
    unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
    fds[1].revents == 0
}

fn check(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// An OpenAI-compatible server that answers {PROMPT} with a bash call of
/// `input` and everything else with text.
fn provider(input: Value) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let body = read_body(&stream);
            let asked = body["tools"].is_array()
                && body["messages"]
                    .as_array()
                    .and_then(|messages| messages.last())
                    .is_some_and(|last| last.to_string().contains(PROMPT));
            let (delta, finish) = if asked {
                let call = json!({
                    "index": 0, "id": "call_1", "type": "function",
                    "function": { "name": BASH_TOOL_NAME, "arguments": input.to_string() },
                });
                (json!({ "tool_calls": [call] }), "tool_calls")
            } else {
                (json!({ "content": TEXT_REPLY }), "stop")
            };
            let chunk = json!({
                "id": "c", "object": "chat.completion.chunk",
                "choices": [{ "index": 0, "delta": delta, "finish_reason": finish }],
                "usage": { "prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2 },
            });
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
                 data: {chunk}\n\ndata: [DONE]\n\n"
            );
        }
    });
    base
}

fn read_body(stream: impl Read) -> Value {
    let mut reader = BufReader::new(stream);
    let mut length = 0;
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
        line.clear();
    }
    let mut body = vec![0; length];
    let _ = reader.read_exact(&mut body);
    serde_json::from_slice(&body).unwrap_or_default()
}
