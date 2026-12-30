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

use std::ffi::{CStr, CString};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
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
/// One word that only the question has, since blank cells are not drawn.
const TRUST_QUESTION: &str = "remember";
const ENTER_ALTERNATE_SCREEN: &str = "\u{1b}[?1049h";
const LEAVE_ALTERNATE_SCREEN: &str = "\u{1b}[?1049l";
const SHOW_CURSOR: &str = "\u{1b}[?25h";
const CURSOR_QUERY: &[u8] = b"\x1b[6n";
const CURSOR_REPLY: &[u8] = b"\x1b[1;1R";
const TEXT_REPLY: &str = "ok";
const RELOAD: &[u8] = b"/reload\r";
#[cfg(target_os = "linux")]
const ENTER: &[u8] = b"\r";
/// Shows once the TUI takes input.
#[cfg(target_os = "linux")]
const STATUS_BAR: &str = "mock";
/// The mask of blocked signals as Linux shows it in `/proc`.
#[cfg(target_os = "linux")]
const NO_SIGNALS: &str = "0000000000000000";
const ALT_O: &[u8] = b"\x1bo";
const CTRL_C: &[u8] = b"\x03";
const CTRL_Z: &[u8] = b"\x1a";
/// Longer than [`HANG_GUARD`]; `sleep infinity` is not portable.
const LONG_SECS: u32 = 600;
const MORE_THAN_A_TERMINAL_HOLDS: usize = 1 << 20;
const COLUMNS: u16 = 110;
const ROWS: u16 = 34;
/// How a shell exits that a signal did not end.
const SURVIVED: i32 = 7;
const TERMINAL_GONE_LOG: &str = "terminal is gone, shutting down";
const SIGNAL_LOG: &str = "signal received, shutting down";
const FORCED_LOG: &str = "exiting without a shutdown";
const LATE_LOG: &str = "shutdown did not end in time";
/// Plugins get a time of their own to end, which this is below.
const LESS_THAN_A_WORKER_GETS: Duration = Duration::from_secs(20);
const STUCK_LOG: &str = "plugins did not end in time";
const LIMIT_ENV: &str = "MAKIMA_SHUTDOWN_LIMIT_SECS";
const SHORT_LIMIT: &str = "1";
/// How often a signal is sent until the process ends. Only one that comes a
/// second after the first ends it at once.
const INSIST_INTERVAL: Duration = Duration::from_millis(100);
/// Any request that leaves loopback dies here instead of reaching the network.
const DEAD_PROXY: &str = "http://127.0.0.1:1";
/// Goes on once the TUI is stopped, and ends it as a user does from the shell.
/// `wait` answers that the job is stopped, 145 to 148 for the signals that do
/// so, until bash has noticed that it runs again. By then it can have ended,
/// and bash knows it only by its pid. dash has no pid for it here, and still knows the job.
const KILL_STOPPED_JOB: &str = r#"
set -m
"$0" "$@"
job=$(jobs -p %1)
kill -TERM %1
kill -CONT %1 2>/dev/null
status=148
while [ $status -gt 143 ]; do wait ${job:-%1}; status=$?; done
exit $status
"#;
/// The bash of macOS never notices in a script that a job was stopped.
const JOB_SHELL: &str = if cfg!(target_os = "macos") {
    "/bin/dash"
} else {
    "bash"
};
/// Changes its mind about where the stopped TUI goes on. The pause only lets
/// the TUI see that it is in the background; without it nothing is tested.
const CONTINUE_STOPPED_JOB: &str = r#"
set -m
"$0" "$@"
bg %1
sleep 0.3
fg %1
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
#[test_case(Start::HangupIgnored, "HUP" ; "only_what_makima_was_started_with")]
fn a_command_gets_the_signal_handling_of_makima_s_parent(start: Start, survived: &str) {
    let world = World::new();
    let mut makima = world.start(start);
    let command = world.running_command();
    makima.signal(libc::SIGTERM);
    makima.exit_code();
    assert_eq!(command.survived, survived);
}

/// What starts after a `/reload` descends from the thread that restored the
/// terminal for it.
#[cfg(target_os = "linux")]
#[test]
fn a_command_after_a_reload_blocks_no_signal() {
    let world = World::new();
    let mut makima = world.start(Start::Plain);
    let command = world.running_command();
    assert_eq!(command.blocked, NO_SIGNALS);

    makima.terminal.write(RELOAD);
    makima.terminal.wait_for(ENTER_ALTERNATE_SCREEN);
    command.wait_for_end();
    makima.terminal.wait_for(LEAVE_ALTERNATE_SCREEN);
    makima.terminal.wait_for(ENTER_ALTERNATE_SCREEN);
    makima.terminal.wait_for(STATUS_BAR);
    makima.terminal.write(PROMPT.as_bytes());
    makima.terminal.write(ENTER);

    assert_eq!(world.running_command().blocked, NO_SIGNALS);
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

/// The editor leaves the terminal in its normal mode, so Ctrl+C is a signal,
/// also for makima.
#[test]
fn ctrl_c_in_an_editor_ends_only_the_editor() {
    let world = World::new();
    let mut makima = world.start(Start::Plain);
    let _command = world.running_command();
    makima.terminal.write(ALT_O);
    let editor = world.running_editor();
    makima.terminal.wait_for(LEAVE_ALTERNATE_SCREEN);

    makima.terminal.write(CTRL_C);

    editor.wait_for_end();
    makima.terminal.wait_for(ENTER_ALTERNATE_SCREEN);
    makima.signal(libc::SIGTERM);
    assert_eq!(makima.exit_code(), 128 + libc::SIGTERM);
}

/// Suspended by the user, or stopped from outside, which leaves the terminal
/// as the UI has it.
#[test_case(true ; "suspended")]
#[test_case(false ; "stopped")]
fn a_stopped_tui_shuts_down_from_the_background(suspended: bool) {
    let world = World::new();
    let mut shell = world.start_from_shell(KILL_STOPPED_JOB);
    let command = world.running_command();
    let makima = Stray::tui_of(&command);
    shell.terminal.write(DRAFT.as_bytes());
    shell.terminal.wait_for(DRAFT_END);

    if suspended {
        shell.terminal.write(CTRL_Z);
    } else {
        makima.signal(libc::SIGSTOP);
    }

    assert_eq!(shell.exit_code(), 128 + libc::SIGTERM);
    command.wait_for_end();
    world.assert_session_saved_and_free();
    world.assert_saved(DRAFT);
    shell.terminal.assert_restored();
}

#[test]
fn a_suspended_tui_comes_back_right_after_bg() {
    let world = World::new();
    let mut shell = world.start_from_shell(CONTINUE_STOPPED_JOB);
    let command = world.running_command();
    let makima = Stray::tui_of(&command);

    shell.terminal.write(CTRL_Z);

    shell.terminal.wait_for(LEAVE_ALTERNATE_SCREEN);
    shell.terminal.wait_for(ENTER_ALTERNATE_SCREEN);
    makima.signal(libc::SIGTERM);
    assert_eq!(shell.exit_code(), 128 + libc::SIGTERM);
}

/// No session is open yet, so nothing waits for the answer.
#[test_case(Start::Plain, End::Signal(libc::SIGTERM), libc::SIGTERM ; "sigterm")]
#[test_case(Start::Plain, End::Signal(libc::SIGINT), libc::SIGINT ; "sigint")]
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
        makima.terminal.wait_for(SHOW_CURSOR);
    }
}

/// The tabs have the old plugins until the new ones are there, so this is a
/// normal exit. The new ones that hang get no time for it.
#[test]
fn a_reload_that_hangs_ends_at_once() {
    let world = World::new();
    let mut makima = world.start(Start::Plain);
    let command = world.running_command();
    let loading = Pipe::new(world.home.path().join("loading"));
    fs::write(
        world.config().join("init.lua"),
        format!(
            "makima.fn.jobstart({{ \"sh\", \"-c\", \"{}\" }}, {{ owner = \"plugin\" }})\nwhile true do end",
            loading.greeting()
        ),
    )
    .unwrap();

    makima.terminal.write(RELOAD);
    loading.wait_for_start(Signalled::Process);
    makima.signal(libc::SIGINT);
    assert!(makima.exits_within(LESS_THAN_A_WORKER_GETS));

    assert_eq!(makima.exit_code(), 128 + libc::SIGINT);
    let log = world.log();
    assert!(!log.contains(FORCED_LOG), "{log}");
    assert!(!log.contains(LATE_LOG), "{log}");
    assert!(!log.contains(STUCK_LOG), "{log}");
    command.wait_for_end();
    world.assert_session_saved_and_free();
    makima.terminal.assert_restored();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stuck {
    /// Every thread that logs waits, as on a network file system that hangs.
    Log,
    /// The main thread waits in the output of a frame.
    #[cfg_attr(target_os = "macos", allow(dead_code))]
    Terminal,
}

/// The shutdown cannot end, whatever its own limits. On macOS the kernel keeps the leader of a session, which
/// makima is here, until the terminal took all of its output, even after SIGKILL. Below a shell it is none.
#[test_case(Stuck::Log, true ; "second_signal_with_a_stuck_log")]
#[test_case(Stuck::Log, false ; "limit_with_a_stuck_log")]
#[cfg_attr(
    not(target_os = "macos"),
    test_case(Stuck::Terminal, true ; "second_signal_with_a_stuck_terminal"),
    test_case(Stuck::Terminal, false ; "limit_with_a_stuck_terminal")
)]
fn a_shutdown_that_hangs_is_cut_short(stuck: Stuck, insist: bool) {
    let world = World::new();
    let log = (stuck == Stuck::Log).then(|| Pipe::new(world.log_file()));
    // Opened for reading too, or makima would wait for a reader.
    let log = log.map(|pipe| open_nonblocking(&pipe.0, true));
    let mut command = world.makima(Start::Plain);
    if !insist {
        command.env(LIMIT_ENV, SHORT_LIMIT);
    }
    let mut makima = world.spawn(command, Start::Plain);
    let _command = world.running_command();
    match &log {
        Some(log) => fill(log),
        None => makima.terminal.freeze(),
    }

    makima.signal(libc::SIGTERM);
    if insist {
        let deadline = Instant::now() + HANG_GUARD;
        while !makima.exits_within(INSIST_INTERVAL) && Instant::now() < deadline {
            // It may be over by now, so the answer does not count.
            // SAFETY: only sends a signal.
            unsafe { libc::kill(makima.pid, libc::SIGTERM) };
        }
    }

    assert_eq!(makima.exit_code(), 128 + libc::SIGTERM);
    match stuck {
        Stuck::Log => makima.terminal.assert_restored(),
        Stuck::Terminal => {
            makima.terminal.assert_cooked();
            let log = world.log();
            assert!(log.contains(FORCED_LOG), "{log}");
        }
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
        let logs = world.log_file();
        for dir in [
            &world.config(),
            &world.state(),
            &world.work(),
            logs.parent().unwrap(),
        ] {
            fs::create_dir_all(dir).unwrap();
        }
        let command = Pipe::new(world.command_pipe());
        Pipe::new(world.editor_pipe());
        fs::write(
            world.config().join("providers.toml"),
            format!(
                "[mock]\nprotocol = \"openai\"\nbase_url = \"{}\"\n\
                 api_key_env = \"MOCK_API_KEY\"\ndiscover_models = false\n\n\
                 [[mock.models]]\nid = \"model\"\ntier = \"strong\"\n\
                 context_window = 32768\nmax_output_tokens = 4096\n",
                provider(self::command(&command))
            ),
        )
        .unwrap();
        fs::write(world.state().join("models-dev-catalog.json"), "{}").unwrap();
        world
    }

    fn config(&self) -> PathBuf {
        self.home.path().join(".config").join(APP_NAME)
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

    fn log_file(&self) -> PathBuf {
        let logs = self.home.path().join(".local/logs").join(APP_NAME);
        logs.join("makima.log")
    }

    fn log(&self) -> String {
        fs::read_to_string(self.log_file()).unwrap()
    }

    fn makima(&self, start: Start) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_makima"));
        command.arg("--yolo");
        if start != Start::PipedPrompt {
            command.args(["-p", PROMPT]);
        }
        command
    }

    fn start(&self, start: Start) -> Makima {
        self.spawn(self.makima(start), start)
    }

    /// Runs {script} with makima and its arguments as `"$0" "$@"`.
    fn start_from_shell(&self, script: &str) -> Makima {
        let makima = self.makima(Start::Plain);
        let mut shell = Command::new(JOB_SHELL);
        shell
            .args(["-c", script])
            .arg(makima.get_program())
            .args(makima.get_args());
        self.spawn(shell, Start::Plain)
    }

    fn spawn(&self, mut command: Command, start: Start) -> Makima {
        let home = self.home.path();
        // Its children do not hold the pipe, so that ends with the editor.
        let editor = format!(
            "bash -c 'exec 3>{}; trap \"touch {}; exit\" TERM; echo $$ $PPID >&3; \
             while :; do sleep 1 3>&- & wait; done' editor",
            self.editor_pipe().display(),
            self.editor_saved().display(),
        );
        let limit = command
            .get_envs()
            .find_map(|(name, value)| (name == LIMIT_ENV).then(|| value.unwrap().to_owned()));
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
            .env("EDITOR", editor)
            .envs(limit.map(|limit| (LIMIT_ENV, limit)));
        Makima::spawn(command, start)
    }

    fn running_command(&self) -> Running {
        Pipe(self.command_pipe()).wait_for_start(Signalled::Group)
    }

    fn running_editor(&self) -> Running {
        Pipe(self.editor_pipe()).wait_for_start(Signalled::Process)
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

/// What the agent runs. It tells which signals a child of it blocks, where the
/// system shows that, and which ones the child survives. It keeps {pipe} open
/// for as long as it or a child of it lives.
fn command(pipe: &Pipe) -> Value {
    json!({
        "command": format!(
            "exec 3>{}; survived=; for s in HUP INT TERM; do \
             sh -c \"kill -$s \\$\\$; exit {SURVIVED}\"; \
             [ $? = {SURVIVED} ] && survived=\"$survived $s\"; \
             done; blocked=$(sed -n 's/^SigBlk:[[:space:]]*//p' /proc/self/status 2>&-); \
             echo $$ $PPID ${{blocked:--}} $survived >&3; sleep {LONG_SECS}",
            pipe.0.display()
        ),
        "description": "never ends",
    })
}

/// A named pipe through which a process says that it runs. The end of the pipe
/// tells the end of the process.
struct Pipe(PathBuf);

impl Pipe {
    fn new(path: PathBuf) -> Self {
        let name = CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `name` is a valid C string.
        check(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }).unwrap();
        Self(path)
    }

    /// A shell command for [`Self::wait_for_start`].
    fn greeting(&self) -> String {
        format!("echo $$ $PPID > {}", self.0.display())
    }

    fn wait_for_start(&self, signalled: Signalled) -> Running {
        let path = self.0.clone();
        let (line_tx, line_rx) = mpsc::channel();
        let (ended_tx, ended) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = BufReader::new(File::open(path).unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let _ = line_tx.send(line);
            let _ = reader.read_to_end(&mut Vec::new());
            let _ = ended_tx.send(());
        });
        let line = line_rx
            .recv_timeout(HANG_GUARD)
            .expect("the process never started");
        let line = line.strip_suffix('\n').expect("the process ended early");
        let mut words = line.splitn(4, ' ');
        let mut pid = || words.next().unwrap().parse::<libc::pid_t>().unwrap();
        let (own, parent) = (pid(), pid());
        Running {
            target: match signalled {
                Signalled::Process => own,
                Signalled::Group => -own,
            },
            parent,
            blocked: words.next().unwrap_or_default().to_owned(),
            survived: words.next().unwrap_or_default().trim().to_owned(),
            ended,
            gone: false,
        }
    }
}

/// What to end with a process that a failed test leaves behind.
enum Signalled {
    Process,
    /// The process leads a group of its own.
    Group,
}

struct Running {
    /// For `kill`.
    target: libc::pid_t,
    parent: libc::pid_t,
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    blocked: String,
    survived: String,
    ended: Receiver<()>,
    gone: bool,
}

impl Running {
    fn wait_for_end(mut self) {
        self.ended
            .recv_timeout(HANG_GUARD)
            .expect("the process went on after makima");
        self.gone = true;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.gone && self.ended.try_recv().is_err() {
            // SAFETY: the pipe is open, so the process or its group is alive.
            unsafe { libc::kill(self.target, libc::SIGKILL) };
        }
    }
}

/// A makima that is not a child of the test. A failed test ends it.
struct Stray(libc::pid_t);

impl Stray {
    /// The TUI runs the commands of its agents itself.
    fn tui_of(command: &Running) -> Self {
        Self(command.parent)
    }

    fn signal(&self, signal: i32) {
        // SAFETY: only sends a signal.
        check(unsafe { libc::kill(self.0, signal) }).unwrap();
    }
}

impl Drop for Stray {
    fn drop(&mut self) {
        if thread::panicking() {
            // SAFETY: only sends a signal.
            unsafe { libc::kill(self.0, libc::SIGKILL) };
        }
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

    fn exits_within(&mut self, limit: Duration) -> bool {
        if self.status.is_none() {
            self.status = self.exited.recv_timeout(limit).ok();
        }
        self.status.is_some()
    }

    fn exit_code(&mut self) -> i32 {
        assert!(self.exits_within(HANG_GUARD), "makima did not exit");
        let status = self.status.unwrap();
        status
            .code()
            .unwrap_or_else(|| panic!("makima was ended by signal {:?}", status.signal()))
    }
}

impl Drop for Makima {
    fn drop(&mut self) {
        if !self.exits_within(Duration::ZERO) {
            // SAFETY: no exit was received, so the pid is still the child's.
            unsafe { libc::kill(self.pid, libc::SIGKILL) };
        }
    }
}

/// The side of the terminal emulator. A thread takes the output, or makima
/// would block on it, and tells where the cursor is, or the folder trust
/// question would not be drawn.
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
            // What can be the start of a query that the next chunk ends.
            let mut tail = Vec::new();
            while wait_readable(&*reading, &stopped)
                && let Ok(read @ 1..) = (&*reading).read(&mut chunk)
            {
                tail.extend_from_slice(&chunk[..read]);
                if find(&tail, CURSOR_QUERY).is_some() {
                    tail.clear();
                    let _ = (&*reading).write_all(CURSOR_REPLY);
                }
                tail.drain(..tail.len().saturating_sub(CURSOR_QUERY.len() - 1));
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

    /// Waits for {text} after what an earlier call waited for.
    fn wait_for(&mut self, text: &str) {
        let deadline = Instant::now() + HANG_GUARD;
        let start = loop {
            if let Some(start) = find(&self.seen, text.as_bytes()) {
                break start;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            let chunk = self.output.recv_timeout(left).unwrap_or_else(|_| {
                let seen = String::from_utf8_lossy(&self.seen);
                panic!("{text:?} never showed: {seen}")
            });
            self.seen.extend(chunk);
        };
        self.seen.drain(..start + text.len());
    }

    fn close(&mut self) {
        self.stop_reading();
        self.master = None;
    }

    /// Takes no more output. One write that cannot end keeps every other
    /// writer waiting: the kernel moves what is written on for a while, so a
    /// terminal that is full now may take a little more later.
    fn freeze(&mut self) {
        self.stop_reading();
        let mut slave = File::from(self.slave.try_clone().unwrap());
        thread::spawn(move || slave.write_all(&[b'x'; MORE_THAN_A_TERMINAL_HOLDS]));
        let mut name = [0; 128];
        // SAFETY: the call writes at most the given length, with its end.
        let name = unsafe {
            let failed = libc::ttyname_r(self.slave.as_raw_fd(), name.as_mut_ptr(), name.len());
            assert_eq!(failed, 0);
            CStr::from_ptr(name.as_ptr())
        };
        fill(&open_nonblocking(Path::new(name.to_str().unwrap()), false));
    }

    fn stop_reading(&mut self) {
        self.stop = None;
        self.reader.take().unwrap().join().unwrap();
    }

    fn assert_cooked(&self) {
        // macOS takes the slave from everybody once makima, which leads the session, has ended.
        let now = match self.master.as_deref() {
            Some(master) => mode_of(master),
            None => mode_of(&self.slave),
        };
        let before = self.mode;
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

fn find(bytes: &[u8], wanted: &[u8]) -> Option<usize> {
    bytes.windows(wanted.len()).position(|part| part == wanted)
}

fn open_nonblocking(path: &Path, read: bool) -> File {
    OpenOptions::new()
        .read(read)
        .write(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)
        .unwrap()
}

/// Writes until nobody else can without waiting.
fn fill(mut file: &File) {
    while file.write(b"x").is_ok() {}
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
