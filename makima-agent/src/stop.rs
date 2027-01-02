//! Ending a process from outside: a signal, a terminal that is gone, or a
//! client that no longer reads. Every mode of makima stops through this.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::time::Duration;

use async_lock::OnceCell;

/// Added to the number of a signal, as shells report a process it ended.
const SIGNAL_EXIT_BASE: i32 = 128;
const NO_SIGNAL: i32 = 0;
/// The number of SIGHUP on every system that has it. A terminal or a client
/// that is gone counts as one.
const HANGUP: i32 = 1;
/// `timeout` and some supervisors signal the process and then its group, so
/// one request can arrive twice. Only a later signal is a second request.
const REPEAT_AFTER: Duration = Duration::from_secs(1);
/// The sum of the limits of a normal shutdown, so it only ends one that hangs
/// where no limit holds: 3 s for what was sent, 25 s until the sessions have
/// saved, 3 s for settings, and 29 s until they are over.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(60);
/// Another limit in seconds, for tests.
const SHUTDOWN_LIMIT_ENV: &str = "MAKIMA_SHUTDOWN_LIMIT_SECS";
/// Without any time, every signal would be a forced exit.
const MIN_SHUTDOWN_LIMIT: Duration = Duration::from_secs(1);
/// For a hangup that does not wake `poll`, and a deferral that ends.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// What a process watches, besides the signals and its terminal.
#[derive(Default)]
pub struct Watching {
    /// The process draws on its terminal, as a TUI does. Once the terminal is
    /// gone, that counts as SIGHUP, also where SIGHUP is ignored.
    pub terminal: bool,
    /// Standard output goes to a program that is the only client, as in print
    /// mode, SDK mode and ACP. Once it reads no more, that counts as SIGHUP.
    /// Only Linux tells it before the next write.
    pub client_on_stdout: bool,
    /// Runs on the watching thread right before a forced exit, where the other
    /// threads may hold any lock: it must take none and must not wait.
    pub before_forced_exit: Option<Box<dyn Fn() + Send + Sync>>,
}

/// SIGHUP, SIGINT, SIGTERM, a terminal that is gone, or a client that is gone.
/// A second signal, or a shutdown that takes longer than its limit, ends the
/// process at once. Clones share one request. Windows only has Ctrl+C, which
/// is a key while a TUI has the console.
#[derive(Clone, Default)]
pub struct StopRequest(Arc<Shared>);

#[derive(Default)]
struct Shared {
    /// The number of the signal that asked first.
    signal: AtomicI32,
    /// Set after `signal`, for those who wait for it.
    requested: OnceCell<()>,
    deferrals: AtomicUsize,
    /// Whether the request came from a client that is gone.
    client_gone: AtomicBool,
    #[cfg(unix)]
    watched: Option<unix::Watched>,
}

impl StopRequest {
    /// The exit code a request asks for, once there is one.
    pub fn exit_code(&self) -> Option<i32> {
        let signal = self.0.signal.load(Ordering::Acquire);
        (signal != NO_SIGNAL).then_some(SIGNAL_EXIT_BASE + signal)
    }

    pub fn is_requested(&self) -> bool {
        self.exit_code().is_some()
    }

    /// Whether the request came from a client that reads no more, and no
    /// signal came before.
    pub fn is_client_gone(&self) -> bool {
        self.0.client_gone.load(Ordering::Acquire)
    }

    pub async fn requested(&self) {
        self.0.requested.wait().await;
    }

    /// Makes a request wait for as long as the result lives. While nobody
    /// defers, no session needs saving, so a request ends the process at once,
    /// as during startup.
    #[must_use]
    pub fn defer(&self) -> Deferral {
        self.0.deferrals.fetch_add(1, Ordering::AcqRel);
        Deferral(self.clone())
    }

    #[cfg(debug_assertions)]
    pub fn request_for_test(&self) {
        const ANY_SIGNAL: i32 = 15;
        self.record(ANY_SIGNAL, false);
    }

    pub fn is_deferred(&self) -> bool {
        self.0.deferrals.load(Ordering::Acquire) > 0
    }

    /// The client reads no more, as a failed write tells: a request as SIGHUP,
    /// on every system. Where the process watches, the watching thread makes it.
    pub fn lose_client(&self) {
        #[cfg(unix)]
        if let Some(watched) = &self.0.watched {
            return watched.pass_client_lost();
        }
        self.record(HANGUP, true);
    }

    /// Records the first request and wakes those who wait for it. Takes a lock,
    /// so the watching thread of Unix leaves it to its other thread.
    fn record(&self, signal: i32, client_gone: bool) {
        let first = &self.0.signal;
        if client_gone && first.load(Ordering::Acquire) == NO_SIGNAL {
            self.0.client_gone.store(true, Ordering::Release);
        }
        let _ = first.compare_exchange(NO_SIGNAL, signal, Ordering::AcqRel, Ordering::Acquire);
        let _ = self.0.requested.set_blocking(());
    }
}

/// A share in what makes a [`StopRequest`] wait.
pub struct Deferral(StopRequest);

impl Drop for Deferral {
    fn drop(&mut self) {
        self.0.0.deferrals.fetch_sub(1, Ordering::AcqRel);
    }
}

fn shutdown_limit(setting: Option<&str>) -> Duration {
    setting
        .and_then(|secs| secs.parse().ok())
        .map_or(SHUTDOWN_LIMIT, Duration::from_secs)
        .max(MIN_SHUTDOWN_LIMIT)
}

fn configured_limit() -> Duration {
    shutdown_limit(std::env::var(SHUTDOWN_LIMIT_ENV).ok().as_deref())
}

/// Whether a signal insists on a request made {since} ago. A closing window
/// can send SIGHUP several times, from the kernel, the shell and the
/// terminal, so a repeated one never cuts the shutdown short.
fn insists(signal: i32, since: Duration) -> bool {
    signal != HANGUP && since >= REPEAT_AFTER
}

#[cfg(not(unix))]
mod other {
    use std::io;
    use std::process;
    use std::thread;
    use std::time::Instant;

    use async_signal::{Signal, Signals};
    use futures_lite::StreamExt;
    use futures_lite::future::{self, or};
    use tracing::{info, warn};

    use super::{CHECK_INTERVAL, StopRequest, Watching, configured_limit, insists};

    const INTERRUPT: i32 = 2;

    impl StopRequest {
        /// Ctrl+C asks, as SIGINT does elsewhere.
        pub fn watch(_watching: Watching) -> io::Result<Self> {
            let mut signals = Signals::new([Signal::Int])?;
            let request = Self::default();
            let watching = request.clone();
            let limit = configured_limit();
            thread::Builder::new()
                .name("stop-watch".into())
                .spawn(move || {
                    smol::block_on(async {
                        let mut signalled_at = None;
                        if or(interrupted(&mut signals), async {
                            watching.requested().await;
                            false
                        })
                        .await
                        {
                            signalled_at = Some(Instant::now());
                            watching.record(INTERRUPT, false);
                            info!(signal = INTERRUPT, "signal received, shutting down");
                        }
                        let at = Instant::now();
                        loop {
                            let left = limit.saturating_sub(at.elapsed());
                            if !watching.is_deferred() || left.is_zero() {
                                break;
                            }
                            let again = or(interrupted(&mut signals), async {
                                smol::Timer::after(left.min(CHECK_INTERVAL)).await;
                                false
                            });
                            if !again.await {
                                continue;
                            }
                            match signalled_at {
                                Some(first) if insists(INTERRUPT, first.elapsed()) => break,
                                Some(_) => {}
                                None => {
                                    signalled_at = Some(Instant::now());
                                    watching.record(INTERRUPT, false);
                                }
                            }
                        }
                        warn!("exiting without a shutdown");
                        process::exit(watching.exit_code().unwrap_or_default());
                    })
                })?;
            Ok(request)
        }

        pub fn check_terminal(&self) {}

        pub fn leave_interrupts_to_editor(&self, _editing: bool) {}
    }

    /// Whether Ctrl+C came. Never resolves once nothing can come any more.
    async fn interrupted(signals: &mut Signals) -> bool {
        match signals.next().await {
            Some(_) => true,
            None => future::pending().await,
        }
    }
}

#[cfg(unix)]
pub use unix::is_ignored;

#[cfg(unix)]
mod unix {
    use std::fs::{File, OpenOptions};
    use std::io::{self, Read, Write};
    use std::mem;
    use std::os::fd::{AsRawFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::process;
    use std::ptr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    use futures_lite::future::or;
    use signal_hook_registry::register;
    use tracing::{info, warn};

    use super::{
        CHECK_INTERVAL, NO_SIGNAL, Shared, StopRequest, Watching, configured_limit, insists,
    };

    const STOP_SIGNALS: [i32; 3] = [libc::SIGHUP, libc::SIGINT, libc::SIGTERM];
    const STANDARD_FDS: [RawFd; 3] = [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO];
    const NULL_DEVICE: &str = "/dev/null";
    /// `poll` skips a negative descriptor.
    const NO_FD: RawFd = -1;
    /// The thread that gets a Ctrl+C can be so slow to handle it that the editor
    /// it ended is gone by then.
    const LATE_INTERRUPT: Duration = Duration::from_secs(2);
    /// A log that takes no writes must not hold up a forced exit.
    const LOG_TIMEOUT: Duration = Duration::from_millis(500);
    /// Passed on like a signal, whose numbers are all below it.
    const CLIENT_LOST: u8 = u8::MAX;

    pub(super) struct Watched {
        /// The standard descriptors that were a terminal at startup.
        terminal: Vec<RawFd>,
        /// Standard output, while it goes to the client through a pipe or a socket.
        client: Option<RawFd>,
        nowhere: Nowhere,
        before_forced_exit: Option<Box<dyn Fn() + Send + Sync>>,
        start: Instant,
        /// Until when Ctrl+C is meant for an editor, in milliseconds after
        /// `start`.
        editing_until: AtomicU64,
        news: UnixStream,
        limit: Duration,
        /// Where the signals go to the watching thread.
        signals: Arc<UnixStream>,
    }

    /// Where the descriptors of a closed terminal or client lead: input that is
    /// never ready, and output that is dropped.
    struct Nowhere {
        input: UnixStream,
        _writer: UnixStream,
        output: File,
    }

    /// What the watching thread did, one byte each.
    mod news {
        pub(super) const SIGNAL: u8 = 0;
        pub(super) const TERMINAL_GONE: u8 = 1;
        pub(super) const TOO_LATE: u8 = 2;
        pub(super) const EXITING: u8 = 3;
        pub(super) const CLIENT_GONE: u8 = 4;
    }

    impl Watched {
        fn now(&self) -> u64 {
            self.start.elapsed().as_millis() as u64
        }

        pub(super) fn pass_client_lost(&self) {
            let _ = (&*self.signals).write(&[CLIENT_LOST]);
        }
    }

    impl StopRequest {
        /// Watches on a thread of its own, since the main thread may be in an
        /// editor, a plugin load or a shutdown that hangs. A signal that is
        /// ignored, as `nohup` does, stays ignored, here and in child processes.
        pub fn watch(watching: Watching) -> io::Result<Self> {
            let terminal: Vec<_> = STANDARD_FDS
                .into_iter()
                .filter(|&fd| watching.terminal && is_terminal(fd))
                .collect();
            let client = (watching.client_on_stdout && is_pipe(libc::STDOUT_FILENO))
                .then_some(libc::STDOUT_FILENO);
            let (input, writer) = UnixStream::pair()?;
            input.set_nonblocking(true)?;
            let (news, told) = UnixStream::pair()?;
            news.set_nonblocking(true)?;
            let (sender, signals) = UnixStream::pair()?;
            sender.set_nonblocking(true)?;
            signals.set_nonblocking(true)?;
            let sender = Arc::new(sender);
            let watched = Watched {
                terminal,
                client,
                nowhere: Nowhere {
                    input,
                    _writer: writer,
                    output: OpenOptions::new().write(true).open(NULL_DEVICE)?,
                },
                before_forced_exit: watching.before_forced_exit,
                start: Instant::now(),
                editing_until: AtomicU64::new(0),
                news,
                limit: configured_limit(),
                signals: Arc::clone(&sender),
            };
            let request = Self(Arc::new(Shared {
                watched: Some(watched),
                ..Shared::default()
            }));

            let own = process::id();
            for signal in STOP_SIGNALS.into_iter().filter(|&s| !is_ignored(s)) {
                let (sender, request) = (Arc::clone(&sender), request.clone());
                // SAFETY: `pass_on` does only what a signal handler may do.
                unsafe { register(signal, move || request.pass_on(signal, &sender, own))? };
            }
            let telling = request.clone();
            thread::Builder::new()
                .name("stop-tell".into())
                .spawn(move || telling.tell_on(told))?;
            let watching = request.clone();
            thread::Builder::new()
                .name("stop-watch".into())
                .spawn(move || watching.run(signals))?;
            Ok(request)
        }

        /// The signal handler of the process {own}. A child has it too until it
        /// execs, and the socket with it, but its signals are not for makima.
        /// Loads atomics, reads the clock, and makes system calls.
        fn pass_on(&self, signal: i32, mut sender: &UnixStream, own: u32) {
            let for_editor = signal == libc::SIGINT && self.is_editing();
            if process::id() == own && !for_editor {
                let _ = sender.write(&[signal as u8]);
            }
        }

        /// Turns a terminal that is gone into a request now. Output can fail
        /// before the watching thread sees why.
        pub fn check_terminal(&self) {
            // On macOS a closed terminal still counts as one, and only `poll` tells.
            let is_gone = |fd| hung_up(fd, Duration::ZERO) || !is_terminal(fd);
            if self.terminal().is_some_and(is_gone)
                && let Some(watched) = &self.0.watched
            {
                self.lead_nowhere(&watched.terminal);
                self.request(libc::SIGHUP, news::TERMINAL_GONE);
            }
        }

        /// Whether the shell keeps this process in the background, where it is
        /// stopped for changing the terminal. Without job control it never is.
        pub fn in_background(&self) -> bool {
            self.terminal().is_some_and(|fd| {
                // SAFETY: both only read process state.
                let (owner, own) = unsafe { (libc::tcgetpgrp(fd), libc::getpgrp()) };
                owner >= 0 && owner != own
            })
        }

        /// While an editor has the terminal, Ctrl+C in it reaches this process
        /// too unless the editor made it a key.
        pub fn leave_interrupts_to_editor(&self, editing: bool) {
            if let Some(watched) = &self.0.watched {
                let until = if editing {
                    u64::MAX
                } else {
                    watched.now() + LATE_INTERRUPT.as_millis() as u64
                };
                watched.editing_until.store(until, Ordering::Release);
            }
        }

        fn is_editing(&self) -> bool {
            let watched = self.0.watched.as_ref();
            watched.is_some_and(|it| it.now() < it.editing_until.load(Ordering::Acquire))
        }

        pub fn requested_within(&self, limit: Duration) -> bool {
            smol::block_on(or(
                async {
                    self.requested().await;
                    true
                },
                async {
                    smol::Timer::after(limit).await;
                    false
                },
            ))
        }

        fn terminal(&self) -> Option<RawFd> {
            self.0.watched.as_ref()?.terminal.first().copied()
        }

        /// The watching thread. It must be able to end the process whatever the
        /// others do, so it only makes system calls that do not wait and uses
        /// atomics: no log, no standard output, no lock, no memory allocation.
        /// [`Self::tell_on`] does the rest for it.
        fn run(&self, mut signals: UnixStream) {
            let Some(watched) = &self.0.watched else {
                return;
            };
            let mut terminal = self.terminal();
            let mut client = watched.client;
            // When the shutdown began, for its limit, and when the first signal
            // came, which only a later signal insists on.
            let mut requested_at: Option<Instant> = None;
            let mut signalled_at: Option<Instant> = None;
            loop {
                let mut limit = CHECK_INTERVAL;
                if let Some(at) = requested_at {
                    if !self.is_deferred() {
                        self.exit_now(watched);
                    }
                    let left = watched.limit.saturating_sub(at.elapsed());
                    if left.is_zero() {
                        self.tell(news::TOO_LATE);
                        self.exit_now(watched);
                    }
                    limit = limit.min(left);
                }
                let [_, terminal_hung_up, client_hung_up] =
                    wait(signals.as_raw_fd(), [terminal, client], limit);
                // Before the signals, since what they wake may print.
                let terminal_lost = terminal.is_some_and(|fd| terminal_hung_up || !is_terminal(fd));
                if terminal_lost {
                    terminal = None;
                    self.lead_nowhere(&watched.terminal);
                }
                let mut client_lost = client.is_some() && client_hung_up;
                if client_lost {
                    client = None;
                    self.lead_nowhere(watched.client.as_slice());
                }
                let mut byte = [0];
                while let Ok(1) = signals.read(&mut byte) {
                    if byte[0] == CLIENT_LOST {
                        client_lost = true;
                        continue;
                    }
                    let signal = i32::from(byte[0]);
                    match signalled_at {
                        None => {
                            let now = Instant::now();
                            signalled_at = Some(now);
                            requested_at.get_or_insert(now);
                            self.request(signal, news::SIGNAL);
                        }
                        Some(at) if insists(signal, at.elapsed()) => self.exit_now(watched),
                        Some(_) => {}
                    }
                }
                // After the signals, so that one that came with a hangup names
                // the request.
                for (lost, why) in [
                    (terminal_lost, news::TERMINAL_GONE),
                    (client_lost, news::CLIENT_GONE),
                ] {
                    if lost {
                        requested_at.get_or_insert_with(Instant::now);
                        self.request(libc::SIGHUP, why);
                    }
                }
            }
        }

        /// Leads the descriptors of a closed terminal or client nowhere.
        /// Otherwise output fails, on which `eprintln!` panics, and input is at
        /// its end, which crossterm reads again and again without a pause.
        fn lead_nowhere(&self, lost: &[RawFd]) {
            let Some(Watched { nowhere, .. }) = &self.0.watched else {
                return;
            };
            for &fd in lost {
                let to = if fd == libc::STDIN_FILENO {
                    nowhere.input.as_raw_fd()
                } else {
                    nowhere.output.as_raw_fd()
                };
                // SAFETY: replaces a standard descriptor, which nothing owns.
                unsafe { libc::dup2(to, fd) };
            }
        }

        fn request(&self, signal: i32, news: u8) {
            let first = &self.0.signal;
            if news == news::CLIENT_GONE && first.load(Ordering::Acquire) == NO_SIGNAL {
                self.0.client_gone.store(true, Ordering::Release);
            }
            let _ = first.compare_exchange(NO_SIGNAL, signal, Ordering::AcqRel, Ordering::Acquire);
            self.tell(news);
        }

        fn tell(&self, news: u8) {
            if let Some(watched) = &self.0.watched {
                let _ = (&watched.news).write(&[news]);
            }
        }

        /// Wakes those who wait for a request, and logs why it was made. Both
        /// take locks, and the log may take no writes, so this has a thread of
        /// its own. The end of `told` tells that the last news is in the log.
        fn tell_on(&self, mut told: UnixStream) {
            let mut news = [0];
            while told.read_exact(&mut news).is_ok() {
                let _ = self.0.requested.set_blocking(());
                let signal = self.0.signal.load(Ordering::Acquire);
                match news[0] {
                    news::SIGNAL => info!(signal, "signal received, shutting down"),
                    news::TERMINAL_GONE => info!("terminal is gone, shutting down"),
                    news::CLIENT_GONE => info!("client is gone, shutting down"),
                    news::TOO_LATE => warn!("shutdown did not end in time"),
                    _ => {
                        warn!(signal, "exiting without a shutdown");
                        return;
                    }
                }
            }
        }

        /// Ends the process from the watching thread, wherever the others are.
        /// What runs before the exit comes last, since a frame may still follow
        /// until then. Skips the exit handlers, which could wait for another
        /// thread.
        fn exit_now(&self, watched: &Watched) -> ! {
            self.tell(news::EXITING);
            let until = Instant::now() + LOG_TIMEOUT;
            loop {
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() || hung_up(watched.news.as_raw_fd(), left) {
                    break;
                }
            }
            if let Some(before) = &watched.before_forced_exit {
                before();
            }
            // SAFETY: ends the process and touches no memory of it.
            unsafe { libc::_exit(self.exit_code().unwrap_or_default()) }
        }
    }

    fn is_terminal(fd: RawFd) -> bool {
        // SAFETY: only asks the kernel about the descriptor.
        unsafe { libc::isatty(fd) == 1 }
    }

    /// Whether {fd} is a pipe or a socket, whose reader `poll` can tell is gone.
    /// Only Linux tells it for a pipe that is written to.
    fn is_pipe(fd: RawFd) -> bool {
        if !cfg!(target_os = "linux") {
            return false;
        }
        // SAFETY: a zeroed stat is valid, and the call only fills it.
        unsafe {
            let mut status: libc::stat = mem::zeroed();
            libc::fstat(fd, &mut status) == 0
                && matches!(
                    status.st_mode & libc::S_IFMT,
                    libc::S_IFIFO | libc::S_IFSOCK
                )
        }
    }

    /// Whether nothing in this process, or in what it starts, hears of {signal}.
    pub fn is_ignored(signal: i32) -> bool {
        // SAFETY: a zeroed sigaction is valid, and without a new action the
        // call only reads the current one into it.
        unsafe {
            let mut current: libc::sigaction = mem::zeroed();
            libc::sigaction(signal, ptr::null(), &mut current) == 0
                && current.sa_sigaction == libc::SIG_IGN
        }
    }

    fn hung_up(fd: RawFd, limit: Duration) -> bool {
        wait(NO_FD, [Some(fd), None], limit)[1]
    }

    /// Waits until `input` is ready or one of `peers` hangs up, or reads no
    /// more, and answers for each of them whether it did. What a peer has to
    /// read does not wake it. macOS reports a hangup only when it is asked for.
    fn wait(input: RawFd, peers: [Option<RawFd>; 2], limit: Duration) -> [bool; 3] {
        let watch = |fd, events| libc::pollfd {
            fd,
            events,
            revents: 0,
        };
        let [first, second] = peers.map(|peer| watch(peer.unwrap_or(NO_FD), libc::POLLHUP));
        let mut fds = [watch(input, libc::POLLIN), first, second];
        let limit = i32::try_from(limit.as_millis()).unwrap_or(i32::MAX);
        // SAFETY: the pointer and the length describe `fds`.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, limit) };
        let gone = libc::POLLHUP | libc::POLLERR;
        fds.map(|fd| ready > 0 && fd.revents & gone != 0)
    }

    #[cfg(test)]
    mod tests {
        use std::panic;

        #[cfg(target_os = "linux")]
        use test_case::test_case;

        use super::*;

        #[test]
        fn a_signal_to_a_child_before_its_exec_is_not_passed_on() {
            let request = StopRequest::default();
            let (sender, mut signals) = UnixStream::pair().unwrap();
            signals.set_nonblocking(true).unwrap();
            let own = process::id();
            let mut signal = [0];

            // SAFETY: the child only makes system calls and never returns.
            unsafe {
                let child = libc::fork();
                if child == 0 {
                    request.pass_on(libc::SIGTERM, &sender, own);
                    libc::_exit(0);
                }
                assert_eq!(libc::waitpid(child, ptr::null_mut(), 0), child);
            }
            let from_child = signals.read(&mut signal).unwrap_err();
            assert_eq!(from_child.kind(), io::ErrorKind::WouldBlock);

            request.pass_on(libc::SIGTERM, &sender, own);
            assert_eq!(signals.read(&mut signal).unwrap(), 1);
            assert_eq!(i32::from(signal[0]), libc::SIGTERM);
        }

        #[test]
        fn a_panic_gives_a_deferral_back() {
            let request = StopRequest::default();
            let deferral = request.defer();
            let holder = thread::spawn(move || {
                let _deferral = deferral;
                panic::resume_unwind(Box::new(()));
            });
            assert!(holder.join().is_err());
            assert!(!request.is_deferred());
        }

        #[cfg(target_os = "linux")]
        #[test_case(true ; "reader_gone")]
        #[test_case(false ; "reader_there")]
        fn a_pipe_tells_when_its_reader_is_gone(gone: bool) {
            let (reader, writer) = io::pipe().unwrap();
            if gone {
                drop(reader);
            }
            assert_eq!(hung_up(writer.as_raw_fd(), Duration::ZERO), gone);
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const TERMINATE: i32 = 15;
    const INTERRUPT: i32 = 2;

    #[test_case(TERMINATE, Duration::ZERO, false ; "same_request_sent_twice")]
    #[test_case(TERMINATE, REPEAT_AFTER, true ; "second_request")]
    #[test_case(INTERRUPT, REPEAT_AFTER, true ; "second_request_with_ctrl_c")]
    #[test_case(HANGUP, REPEAT_AFTER, false ; "late_hangup_of_a_closing_window")]
    fn only_a_later_signal_insists(signal: i32, since: Duration, expected: bool) {
        assert_eq!(insists(signal, since), expected);
    }

    #[test_case(None, SHUTDOWN_LIMIT ; "unset")]
    #[test_case(Some("abc"), SHUTDOWN_LIMIT ; "no_number")]
    #[test_case(Some("5"), Duration::from_secs(5) ; "set")]
    #[test_case(Some("0"), MIN_SHUTDOWN_LIMIT ; "zero_would_force_every_exit")]
    fn the_shutdown_limit_is_never_zero(setting: Option<&str>, expected: Duration) {
        assert_eq!(shutdown_limit(setting), expected);
    }

    #[test_case(false, HANGUP, true ; "the_client_asks_first")]
    #[test_case(true, TERMINATE, false ; "a_signal_asked_before")]
    fn a_lost_client_names_the_request_only_when_it_came_first(
        signalled: bool,
        signal: i32,
        client_gone: bool,
    ) {
        let request = StopRequest::default();
        if signalled {
            request.record(TERMINATE, false);
        }
        request.lose_client();
        assert_eq!(request.exit_code(), Some(SIGNAL_EXIT_BASE + signal));
        assert_eq!(request.is_client_gone(), client_gone);
        assert!(request.0.requested.is_initialized());
    }
}
