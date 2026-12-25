//! Ending the TUI from outside: a signal, or a terminal that is gone.

use std::sync::Arc;

use async_lock::OnceCell;
use async_signal::Signal;

/// Added to the number of a signal, as shells report a process it ended.
const SIGNAL_EXIT_BASE: i32 = 128;

/// SIGHUP, SIGINT, SIGTERM, or a terminal that is gone, which counts as SIGHUP.
/// Clones share one request. Windows never makes one: it has none of the
/// signals, Ctrl+C is a key, and closing the console ends the process.
#[derive(Clone, Default)]
pub struct StopRequest(Arc<Shared>);

#[derive(Default)]
struct Shared {
    signal: OnceCell<Signal>,
    #[cfg(unix)]
    watched: unix::Watched,
}

impl StopRequest {
    /// The exit code a request asks for, once there is one.
    pub fn exit_code(&self) -> Option<i32> {
        self.0.signal.get().copied().map(exit_code)
    }

    pub(crate) fn is_requested(&self) -> bool {
        self.0.signal.is_initialized()
    }

    pub(crate) async fn requested(&self) {
        self.0.signal.wait().await;
    }
}

fn exit_code(signal: Signal) -> i32 {
    SIGNAL_EXIT_BASE + signal as i32
}

#[cfg(not(unix))]
impl StopRequest {
    pub fn watch() -> std::io::Result<Self> {
        Ok(Self::default())
    }

    pub fn defer(&self) {}

    pub(crate) fn check_terminal(&self) {}
}

#[cfg(unix)]
mod unix {
    use std::fs::OpenOptions;
    use std::io;
    use std::mem;
    use std::os::fd::{AsRawFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::ptr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    use async_signal::{Signal, Signals};
    use futures_lite::StreamExt;
    use futures_lite::future::{block_on, or, poll_once};
    use tracing::{info, warn};

    use super::{Shared, StopRequest, exit_code};
    use crate::terminal;

    const STOP_SIGNALS: [Signal; 3] = [Signal::Hup, Signal::Int, Signal::Term];
    const STANDARD_FDS: [RawFd; 3] = [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO];
    const NULL_DEVICE: &str = "/dev/null";
    /// `poll` skips a negative descriptor.
    const NO_FD: RawFd = -1;
    /// `timeout` and some supervisors signal the process and then its group, so
    /// one request can arrive twice. Only a later signal is a second request.
    const REPEAT_AFTER: Duration = Duration::from_secs(1);
    /// Above the sum of the limits of a normal shutdown, about 45 s, so it only
    /// ends one that hangs where no limit holds.
    const SHUTDOWN_LIMIT: Duration = Duration::from_secs(60);
    /// For a hangup that does not wake `poll`.
    const TERMINAL_CHECK_INTERVAL: Duration = Duration::from_secs(1);
    /// A terminal that takes no output must not hold up a forced exit.
    const RELEASE_TIMEOUT: Duration = Duration::from_millis(500);

    #[derive(Default)]
    pub(super) struct Watched {
        /// The standard descriptors that were a terminal at startup.
        terminal: Vec<RawFd>,
        /// Whether a request waits for the UI to shut down.
        deferred: AtomicBool,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Reaction {
        Request,
        Ignore,
        ExitNow,
    }

    /// A closing window can send SIGHUP several times, from the kernel, the
    /// shell and the terminal, so a repeated one never cuts the shutdown short.
    fn react(signal: Signal, since_request: Option<Duration>, deferred: bool) -> Reaction {
        match since_request {
            _ if !deferred => Reaction::ExitNow,
            None => Reaction::Request,
            Some(since) if signal != Signal::Hup && since >= REPEAT_AFTER => Reaction::ExitNow,
            Some(_) => Reaction::Ignore,
        }
    }

    impl StopRequest {
        /// Watches on a thread of its own, since the main thread may be in an
        /// editor, a plugin load or a shutdown that hangs. A signal that is
        /// ignored, as `nohup` does, stays ignored, here and in child processes.
        pub fn watch() -> io::Result<Self> {
            let signals = Signals::new(STOP_SIGNALS.into_iter().filter(|&s| !is_ignored(s)))?;
            let terminal = STANDARD_FDS.into_iter().filter(|&fd| is_terminal(fd));
            let request = Self(Arc::new(Shared {
                watched: Watched {
                    terminal: terminal.collect(),
                    ..Watched::default()
                },
                ..Shared::default()
            }));
            let watching = request.clone();
            thread::Builder::new()
                .name("stop-watch".into())
                .spawn(move || watching.run(signals))?;
            Ok(request)
        }

        /// From here on the caller shuts down when asked. Before, no session is
        /// open that would need it, so a request ends the process at once, also
        /// while startup waits for a plugin, the store or an answer.
        pub fn defer(&self) {
            self.0.watched.deferred.store(true, Ordering::Release);
        }

        fn is_deferred(&self) -> bool {
            self.0.watched.deferred.load(Ordering::Acquire)
        }

        fn terminal(&self) -> Option<RawFd> {
            self.0.watched.terminal.first().copied()
        }

        /// Turns a terminal that is gone into a request now. Output can fail
        /// before the watching thread sees why.
        pub(crate) fn check_terminal(&self) {
            if self.terminal().is_some_and(|fd| !is_terminal(fd)) {
                self.lose_terminal();
            }
        }

        /// Whether the shell keeps this process in the background, where it is
        /// stopped for changing the terminal. Without job control it never is.
        pub(crate) fn in_background(&self) -> bool {
            self.terminal().is_some_and(|fd| {
                // SAFETY: both only read process state.
                let (owner, own) = unsafe { (libc::tcgetpgrp(fd), libc::getpgrp()) };
                owner >= 0 && owner != own
            })
        }

        pub(crate) fn requested_within(&self, limit: Duration) -> bool {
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

        fn request(&self, signal: Signal) {
            let _ = self.0.signal.set_blocking(signal);
        }

        fn run(&self, mut signals: Signals) {
            let mut terminal = self.terminal();
            let mut requested: Option<(Signal, Instant)> = None;
            loop {
                let mut limit = TERMINAL_CHECK_INTERVAL;
                if let Some((signal, at)) = requested {
                    let left = SHUTDOWN_LIMIT.saturating_sub(at.elapsed());
                    if left.is_zero() {
                        warn!(limit = ?SHUTDOWN_LIMIT, "shutdown did not end in time");
                        exit_now(signal);
                    }
                    limit = limit.min(left);
                }
                let hung_up = wait(&signals, terminal, limit);
                // Before the signals, since what they wake may print.
                if terminal.is_some_and(|fd| hung_up || !is_terminal(fd)) {
                    terminal = None;
                    self.lose_terminal();
                    if !self.is_deferred() {
                        exit_now(Signal::Hup);
                    }
                    requested.get_or_insert_with(|| (Signal::Hup, Instant::now()));
                }
                while let Some(Some(Ok(signal))) = block_on(poll_once(signals.next())) {
                    let since_request = requested.map(|(_, at)| at.elapsed());
                    match react(signal, since_request, self.is_deferred()) {
                        Reaction::Request => {
                            info!(?signal, "signal received, shutting down");
                            requested = Some((signal, Instant::now()));
                            self.request(signal);
                        }
                        Reaction::Ignore => {}
                        Reaction::ExitNow => exit_now(signal),
                    }
                }
            }
        }

        fn lose_terminal(&self) {
            if let Err(error) = detach(&self.0.watched.terminal) {
                warn!(%error, "the closed terminal stays open");
            }
            info!("terminal is gone, shutting down");
            self.request(Signal::Hup);
        }
    }

    /// Ends the process from the watching thread, wherever the others are.
    /// Skips the exit handlers, which could wait for one of them.
    fn exit_now(signal: Signal) -> ! {
        warn!(?signal, "exiting without a shutdown");
        let (releasing, released) = flume::bounded::<()>(0);
        let _ = thread::Builder::new().spawn(move || {
            terminal::abandon();
            drop(releasing);
        });
        let _ = released.recv_timeout(RELEASE_TIMEOUT);
        // SAFETY: ends the process and touches no memory of it.
        unsafe { libc::_exit(exit_code(signal)) }
    }

    fn is_terminal(fd: RawFd) -> bool {
        // SAFETY: only asks the kernel about the descriptor.
        unsafe { libc::isatty(fd) == 1 }
    }

    fn is_ignored(signal: Signal) -> bool {
        // SAFETY: a zeroed sigaction is valid, and without a new action the
        // call only reads the current one into it.
        unsafe {
            let mut current: libc::sigaction = mem::zeroed();
            libc::sigaction(signal as i32, ptr::null(), &mut current) == 0
                && current.sa_sigaction == libc::SIG_IGN
        }
    }

    /// Waits for a signal or for `terminal` to hang up, and answers whether it
    /// did. What is typed there does not wake it.
    fn wait(signals: &Signals, terminal: Option<RawFd>, limit: Duration) -> bool {
        let watch = |fd, events| libc::pollfd {
            fd,
            events,
            revents: 0,
        };
        let mut fds = [
            watch(signals.as_raw_fd(), libc::POLLIN),
            watch(terminal.unwrap_or(NO_FD), libc::POLLHUP),
        ];
        let limit = i32::try_from(limit.as_millis()).unwrap_or(i32::MAX);
        // SAFETY: the pointer and the length describe `fds`.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, limit) };
        ready > 0 && fds[1].revents & libc::POLLHUP != 0
    }

    /// Leads the descriptors of a closed terminal nowhere. Output is dropped
    /// then instead of failing, on which `eprintln!` panics, and input is never
    /// ready instead of at its end, which crossterm reads again without a pause.
    fn detach(terminal: &[RawFd]) -> io::Result<()> {
        let output = OpenOptions::new().write(true).open(NULL_DEVICE)?;
        let (input, writer) = UnixStream::pair()?;
        input.set_nonblocking(true)?;
        mem::forget(writer);
        for &fd in terminal {
            let nowhere = if fd == libc::STDIN_FILENO {
                input.as_raw_fd()
            } else {
                output.as_raw_fd()
            };
            // SAFETY: replaces a standard descriptor, which nothing owns.
            if unsafe { libc::dup2(nowhere, fd) } < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use test_case::test_case;

        use super::*;

        const AT_ONCE: Option<Duration> = Some(Duration::ZERO);
        const LATER: Option<Duration> = Some(REPEAT_AFTER);

        #[test_case(Signal::Term, None, true, Reaction::Request ; "first_signal_asks")]
        #[test_case(Signal::Hup, None, true, Reaction::Request ; "first_hangup_asks")]
        #[test_case(Signal::Term, AT_ONCE, true, Reaction::Ignore ; "same_request_sent_twice")]
        #[test_case(Signal::Hup, LATER, true, Reaction::Ignore ; "late_hangup_of_a_closing_window")]
        #[test_case(Signal::Int, LATER, true, Reaction::ExitNow ; "second_request_forces")]
        #[test_case(Signal::Term, None, false, Reaction::ExitNow ; "startup_has_nothing_to_save")]
        #[test_case(Signal::Hup, None, false, Reaction::ExitNow ; "hangup_during_startup")]
        fn signals_are_told_apart(
            signal: Signal,
            since_request: Option<Duration>,
            deferred: bool,
            expected: Reaction,
        ) {
            assert_eq!(react(signal, since_request, deferred), expected);
        }
    }
}
