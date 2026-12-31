//! The TUI on a pseudo terminal, for tests that look at its real processes.

use std::cell::Cell;
#[cfg(target_os = "linux")]
use std::fs;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const HANG_GUARD: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(10);
/// How long a whole frame may take before the test asks for another one: a TUI that is still
/// starting may miss a new size.
const REDRAW: Duration = Duration::from_secs(5);
const CLEAR: &[u8] = b"\x1b[2J";
const HIDE_CURSOR: &[u8] = b"\x1b[?25l";
const SHOW_CURSOR: &[u8] = b"\x1b[?25h";
const COLUMNS: u16 = 120;
#[cfg(target_os = "macos")]
const MOST_CHILDREN: usize = 1 << 10;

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

fn find(bytes: &[u8], wanted: &[u8]) -> Option<usize> {
    let mut windows = bytes.windows(wanted.len());
    windows.position(|window| window == wanted)
}

/// What was drawn since the screen was cleared last, once all of it is there: ratatui clears for a
/// new size, and shows or hides the cursor after the last cell.
fn whole_frame(screen: &[u8]) -> Option<&[u8]> {
    let mut windows = screen.windows(CLEAR.len());
    let drawn = &screen[windows.rposition(|window| window == CLEAR)? + CLEAR.len()..];
    let ends = [HIDE_CURSOR, SHOW_CURSOR].map(|end| find(drawn, end));
    ends.into_iter().flatten().min().map(|end| &drawn[..end])
}

#[test]
fn a_frame_that_is_still_drawn_is_no_whole_one() {
    assert_eq!(whole_frame(b"old\x1b[?25l"), None);
    assert_eq!(whole_frame(b"old\x1b[?25l\x1b[2Jhalf"), None);
    let screen = b"old\x1b[?25l\x1b[2J\x1b[2Jnew\x1b[?25h\x1b[1;1Hlater\x1b[?25l";
    assert_eq!(whole_frame(screen), Some(&b"new"[..]));
}

/// A TUI in a terminal of its own.
pub struct Tui {
    pub child: Child,
    /// Closing it hangs the terminal up.
    pub terminal: Option<File>,
    screen: Arc<Mutex<Vec<u8>>>,
    columns: Cell<u16>,
    /// The width of the last whole frame that a wait saw.
    drawn: Cell<u16>,
    has_drawn: Cell<bool>,
}

impl Tui {
    pub fn open(command: Command) -> Self {
        let (terminal, child) = spawn_in_terminal(command);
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
            columns: Cell::new(COLUMNS),
            drawn: Cell::new(COLUMNS),
            has_drawn: Cell::new(false),
        }
    }

    /// The processes that this one started and that still run.
    #[cfg(target_os = "linux")]
    pub fn children(&self) -> Vec<u32> {
        let tasks = format!("/proc/{}/task", self.child.id());
        let tasks = fs::read_dir(tasks).into_iter().flatten().flatten();
        tasks
            .filter_map(|task| fs::read_to_string(task.path().join("children")).ok())
            .flat_map(|children| {
                let pids = children.split_whitespace().map(|pid| pid.parse().unwrap());
                pids.collect::<Vec<_>>()
            })
            .collect()
    }

    /// The processes that this one started and that still run.
    #[cfg(target_os = "macos")]
    pub fn children(&self) -> Vec<u32> {
        let mut pids = vec![0 as libc::pid_t; MOST_CHILDREN];
        let bytes = i32::try_from(pids.len() * size_of::<libc::pid_t>()).unwrap();
        let parent = libc::pid_t::try_from(self.child.id()).unwrap();
        // SAFETY: the buffer has room for as many bytes as it is said to have.
        let found = unsafe { libc::proc_listchildpids(parent, pids.as_mut_ptr().cast(), bytes) };
        pids.truncate(usize::try_from(found).unwrap_or(0));
        pids.into_iter()
            .filter_map(|pid| u32::try_from(pid).ok())
            .collect()
    }

    pub fn type_keys(&mut self, keys: &[u8]) {
        self.terminal.as_mut().unwrap().write_all(keys).unwrap();
    }

    /// The cells are drawn one by one, so only a word is sure to be in one
    /// piece.
    pub fn wait_for_word(&self, word: &str) {
        wait_for(word, || {
            find(&self.screen.lock().unwrap(), word.as_bytes()).map(drop)
        });
    }

    /// Forgets what was drawn before. The TUI draws everything anew.
    pub fn resize(&self, columns: u16) {
        self.screen.lock().unwrap().clear();
        self.columns.set(columns);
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
        let what = format!("a frame {} {text}", if with { "with" } else { "without" });
        self.wait_until(&what, |frame| {
            find(frame, text.as_bytes()).is_some() == with
        });
    }

    /// Until its first frame a TUI may miss a new size, and the next one is asked for only much later.
    fn wait_for_first_frame(&self) {
        let asked = Instant::now();
        while !self.has_drawn.get() && asked.elapsed() < REDRAW {
            let screen = self.screen.lock().unwrap();
            let ends = [HIDE_CURSOR, SHOW_CURSOR];
            let has_drawn = ends.iter().any(|end| find(&screen, end).is_some());
            drop(screen);
            self.has_drawn.set(has_drawn);
            thread::sleep(POLL);
        }
    }

    /// Waits for a whole frame that `check` likes.
    pub fn wait_until(&self, what: &str, check: impl Fn(&[u8]) -> bool) {
        self.wait_for_first_frame();
        wait_for(what, || {
            // The TUI has the size that was set last, or that of the last frame if it has not drawn
            // since, and it draws nothing for the same size again.
            let other = [self.columns.get(), self.drawn.get()];
            let columns = (COLUMNS - 2..=COLUMNS)
                .rev()
                .find(|columns| !other.contains(columns));
            self.resize(columns.unwrap());
            let asked = Instant::now();
            while asked.elapsed() < REDRAW {
                if let Some(frame) = whole_frame(&self.screen.lock().unwrap()) {
                    self.drawn.set(self.columns.get());
                    return check(frame).then_some(());
                }
                thread::sleep(POLL);
            }
            None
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

/// Starts the leader of a new session, with a terminal that nobody reads. To close that hangs it up.
pub fn spawn_in_terminal(mut command: Command) -> (File, Child) {
    let (terminal, inside) = open_terminal();
    let stdio = || Stdio::from(inside.try_clone().unwrap());
    command.stdin(stdio()).stdout(stdio()).stderr(stdio());
    // SAFETY: both calls are async-signal-safe.
    unsafe {
        command.pre_exec(|| {
            // The type of the request differs between Linux and macOS.
            if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    (terminal, command.spawn().unwrap())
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
    let mut size = size(COLUMNS);
    // SAFETY: the pointers are valid for the call, and both descriptors are
    // new and owned by nobody else.
    unsafe {
        let opened = libc::openpty(
            &mut outside,
            &mut inside,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &raw mut size,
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
