//! Processes that say through a named pipe when they start and end, the side
//! of the terminal emulator of a pseudo terminal, and a provider that answers a
//! prompt with a bash command: for tests that end makima from outside.

use std::ffi::{CStr, CString};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};
use std::{io, mem, ptr};

use makima_agent::tools::BASH_TOOL_NAME;
use serde_json::{Value, json};

pub const HANG_GUARD: Duration = Duration::from_secs(120);
pub const LEAVE_ALTERNATE_SCREEN: &str = "\u{1b}[?1049l";
const CURSOR_QUERY: &[u8] = b"\x1b[6n";
const CURSOR_REPLY: &[u8] = b"\x1b[1;1R";
const TEXT_REPLY: &str = "ok";
const MORE_THAN_A_TERMINAL_HOLDS: usize = 1 << 20;
const COLUMNS: u16 = 110;
const ROWS: u16 = 34;

/// A named pipe through which a process says that it runs. The end of the pipe
/// tells the end of the process.
pub struct Pipe(pub PathBuf);

impl Pipe {
    pub fn new(path: PathBuf) -> Self {
        let name = CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `name` is a valid C string.
        check(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }).unwrap();
        Self(path)
    }

    /// A shell command for [`Self::wait_for_start`].
    pub fn greeting(&self) -> String {
        format!("echo $$ $PPID > {}", self.0.display())
    }

    pub fn wait_for_start(&self, signalled: Signalled) -> Running {
        self.wait_for_start_until(signalled, Instant::now() + HANG_GUARD)
    }

    pub fn wait_for_start_until(&self, signalled: Signalled, deadline: Instant) -> Running {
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
            .recv_timeout(left(deadline))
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
pub enum Signalled {
    Process,
    /// The process leads a group of its own.
    Group,
}

pub struct Running {
    /// For `kill`.
    target: libc::pid_t,
    pub parent: libc::pid_t,
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    pub blocked: String,
    pub survived: String,
    ended: Receiver<()>,
    gone: bool,
}

impl Running {
    pub fn wait_for_end(self) {
        self.wait_for_end_until(Instant::now() + HANG_GUARD);
    }

    pub fn wait_for_end_until(mut self, deadline: Instant) {
        self.ended
            .recv_timeout(left(deadline))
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

/// The side of the terminal emulator. A thread takes the output, or makima
/// would block on it, and tells where the cursor is, or the folder trust
/// question would not be drawn.
pub struct PseudoTerminal {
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
    pub fn open() -> (Self, OwnedFd) {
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

    pub fn write(&self, keys: &[u8]) {
        let mut master = self.master.as_deref().unwrap();
        master.write_all(keys).unwrap();
    }

    /// Waits for {text} after what an earlier call waited for.
    pub fn wait_for(&mut self, text: &str) {
        let deadline = Instant::now() + HANG_GUARD;
        let start = loop {
            if let Some(start) = find(&self.seen, text.as_bytes()) {
                break start;
            }
            let chunk = self
                .output
                .recv_timeout(left(deadline))
                .unwrap_or_else(|_| {
                    let seen = String::from_utf8_lossy(&self.seen);
                    panic!("{text:?} never showed: {seen}")
                });
            self.seen.extend(chunk);
        };
        self.seen.drain(..start + text.len());
    }

    pub fn close(&mut self) {
        self.stop_reading();
        self.master = None;
    }

    /// Takes no more output. One write that cannot end keeps every other
    /// writer waiting: the kernel moves what is written on for a while, so a
    /// terminal that is full now may take a little more later.
    pub fn freeze(&mut self) {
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

    pub fn assert_cooked(&self) {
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

    pub fn assert_restored(&mut self) {
        self.assert_cooked();
        self.wait_for(LEAVE_ALTERNATE_SCREEN);
    }
}

/// What is left until {deadline}, for a bounded wait.
pub fn left(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

fn find(bytes: &[u8], wanted: &[u8]) -> Option<usize> {
    bytes.windows(wanted.len()).position(|part| part == wanted)
}

pub fn open_nonblocking(path: &Path, read: bool) -> File {
    OpenOptions::new()
        .read(read)
        .write(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)
        .unwrap()
}

/// Writes until nobody else can without waiting.
pub fn fill(mut file: &File) {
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

pub fn check(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// An OpenAI-compatible server that answers {prompt} with a bash call of
/// `input` and everything else with text.
pub fn provider(prompt: &'static str, input: Value) -> String {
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
                    .is_some_and(|last| last.to_string().contains(prompt));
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
