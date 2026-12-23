//! The TUI on a pseudo terminal, for tests that look at its real processes.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const HANG_GUARD: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(10);
/// How long a whole frame may take before the test asks for another one.
const REDRAW: Duration = Duration::from_millis(300);
const COLUMNS: u16 = 120;

pub fn wait_for<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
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
pub struct Tui {
    pub child: Child,
    /// Closing it hangs the terminal up.
    pub terminal: Option<File>,
    screen: Arc<Mutex<Vec<u8>>>,
}

impl Tui {
    pub fn open(mut command: Command) -> Self {
        let (terminal, inside) = open_terminal();
        let stdio = || Stdio::from(inside.try_clone().unwrap());
        command.stdin(stdio()).stdout(stdio()).stderr(stdio());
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
    pub fn workers(&self) -> Vec<u32> {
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

    pub fn worker(&self) -> u32 {
        wait_for("one worker", || match *self.workers() {
            [worker] => Some(worker),
            _ => None,
        })
    }

    pub fn type_keys(&mut self, keys: &[u8]) {
        self.terminal.as_mut().unwrap().write_all(keys).unwrap();
    }

    /// The cells are drawn one by one, so only a word is sure to be in one
    /// piece.
    pub fn wait_for_word(&self, word: &str) {
        wait_for(word, || {
            let screen = self.screen.lock().unwrap();
            let mut windows = screen.windows(word.len());
            windows.any(|shown| shown == word.as_bytes()).then_some(())
        });
    }

    /// Forgets what was drawn before. The TUI draws everything anew.
    pub fn resize(&self, columns: u16) {
        self.screen.lock().unwrap().clear();
        let size = size(columns);
        // SAFETY: the descriptor is open, and the size outlives the call.
        let resized = unsafe {
            libc::ioctl(
                self.terminal.as_ref().unwrap().as_raw_fd(),
                libc::TIOCSWINSZ,
                &size,
            )
        };
        assert_eq!(resized, 0, "{}", io::Error::last_os_error());
    }

    /// Waits for text of one style in one line, which the TUI draws in one piece
    /// when it draws everything anew. That it does for a new size.
    pub fn wait_for_text(&self, text: &str) {
        self.wait_for_frame(text, true);
    }

    /// Waits for a whole frame with the text, or for one without it.
    pub fn wait_for_frame(&self, text: &str, with: bool) {
        let mut columns = COLUMNS;
        let what = format!("a frame {} {text}", if with { "with" } else { "without" });
        wait_for(&what, || {
            columns = if columns == COLUMNS {
                COLUMNS - 1
            } else {
                COLUMNS
            };
            self.resize(columns);
            thread::sleep(REDRAW);
            let screen = self.screen.lock().unwrap();
            let mut windows = screen.windows(text.len());
            let found = windows.any(|shown| shown == text.as_bytes());
            (!screen.is_empty() && found == with).then_some(())
        });
    }

    pub fn wait(mut self) -> ExitStatus {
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

fn size(columns: u16) -> libc::winsize {
    libc::winsize {
        ws_row: 40,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

fn open_terminal() -> (File, File) {
    let (mut outside, mut inside) = (-1, -1);
    let size = size(COLUMNS);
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

pub fn is_worker(pid: u32) -> bool {
    let command = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
    command.split(|byte| *byte == 0).any(|arg| arg == b"worker")
}
