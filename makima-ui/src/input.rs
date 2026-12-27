//! Terminal input on a dedicated thread so the event loop can wait for input,
//! plugin UI actions, and agent events together.

#[cfg(unix)]
use std::fs::File;
#[cfg(unix)]
use std::io::{self, IsTerminal};
#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use crossterm::event::{self, Event};
use tracing::warn;

/// How often the reader re-checks for control messages; bounds how long
/// pausing (before handing the tty to $EDITOR) or shutdown can take.
const CTL_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// To look whether crossterm has anything that does not show on the terminal: a new size, or an event
/// that it read before. It polls without a pause for as long as this.
#[cfg(unix)]
const GLANCE: Duration = Duration::from_micros(20);
/// To read what is there. Only a part of an event takes that long.
const READING: Duration = Duration::from_millis(1);
/// How long the reader may take to act on a control message.
const CTL_TIMEOUT: Duration = Duration::from_millis(500);

enum Ctl {
    Pause(flume::Sender<()>),
    Resume,
    Stop,
}

/// Reads crossterm events on its own thread and forwards them to a channel.
/// On a read error the thread exits and the channel disconnects, which the
/// event loop treats as fatal. Clones share the thread. Dropping the last one
/// joins it so no input is consumed after the UI hands the terminal back, but
/// not for ever: crossterm does not return while a terminal that is gone reports
/// its end.
#[derive(Clone)]
pub(crate) struct InputReader {
    rx: flume::Receiver<Event>,
    ctl_tx: flume::Sender<Ctl>,
    _thread: Option<Arc<ReaderThread>>,
}

struct ReaderThread {
    ctl_tx: flume::Sender<Ctl>,
    /// The thread, and a channel that closes when it ends.
    join: Option<(JoinHandle<()>, flume::Receiver<()>)>,
}

impl InputReader {
    #[cfg(test)]
    pub(crate) fn disconnected() -> Self {
        Self::from_receiver(flume::unbounded().1)
    }

    #[cfg(test)]
    pub(crate) fn from_receiver(rx: flume::Receiver<Event>) -> Self {
        Self {
            rx,
            ctl_tx: flume::unbounded().0,
            _thread: None,
        }
    }

    pub(crate) fn spawn() -> Self {
        let (tx, rx) = flume::unbounded::<Event>();
        let (ctl_tx, ctl_rx) = flume::unbounded::<Ctl>();
        let (running, ended) = flume::bounded::<()>(0);
        let join = std::thread::Builder::new()
            .name("input-reader".into())
            .spawn(move || {
                let _running = running;
                read_loop(&tx, &ctl_rx);
            })
            .expect("failed to spawn input reader thread");
        let thread = ReaderThread {
            ctl_tx: ctl_tx.clone(),
            join: Some((join, ended)),
        };
        Self {
            rx,
            ctl_tx,
            _thread: Some(Arc::new(thread)),
        }
    }

    pub(crate) fn receiver(&self) -> &flume::Receiver<Event> {
        &self.rx
    }

    /// Park the reader so another process (editor, suspended shell) can own
    /// the tty. Blocks until the reader acknowledges it is out of
    /// `event::read`; the guard resumes reading on drop.
    pub(crate) fn pause(&self) -> PauseGuard<'_> {
        let (ack_tx, ack_rx) = flume::bounded::<()>(1);
        let _ = self.ctl_tx.send(Ctl::Pause(ack_tx));
        if ack_rx.recv_timeout(CTL_TIMEOUT).is_err() {
            warn!("input reader did not acknowledge pause");
        }
        PauseGuard(self)
    }
}

impl Drop for ReaderThread {
    fn drop(&mut self) {
        let _ = self.ctl_tx.send(Ctl::Stop);
        let Some((join, ended)) = self.join.take() else {
            return;
        };
        if ended.recv_timeout(CTL_TIMEOUT) == Err(flume::RecvTimeoutError::Timeout) {
            warn!("input reader did not stop, leaving it behind");
        } else if join.join().is_err() {
            warn!("input reader thread panicked");
        }
    }
}

pub(crate) struct PauseGuard<'a>(&'a InputReader);

impl Drop for PauseGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.ctl_tx.send(Ctl::Resume);
    }
}

/// The terminal that crossterm reads. Crossterm ends each wait with a millisecond of polling without
/// a pause, so the reader waits here.
#[cfg(unix)]
struct Terminal(Option<OwnedFd>);

#[cfg(unix)]
impl Terminal {
    fn open() -> Self {
        let stdin = io::stdin();
        let opened = match stdin.is_terminal() {
            true => stdin.as_fd().try_clone_to_owned(),
            false => File::open("/dev/tty").map(Into::into),
        };
        Self(
            opened
                .inspect_err(|error| warn!(%error, "crossterm waits for the terminal"))
                .ok(),
        )
    }

    /// Returns how long crossterm may look for an event now.
    fn wait(&self, limit: Duration) -> Duration {
        let Some(terminal) = &self.0 else {
            return limit;
        };
        let mut terminal = libc::pollfd {
            fd: terminal.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let millis = i32::try_from(limit.as_millis()).unwrap_or(i32::MAX);
        // SAFETY: the pointer is valid for the one entry that it is said to have.
        let ready = unsafe { libc::poll(&raw mut terminal, 1, millis) };
        looks_for(ready, terminal.revents, limit)
    }
}

/// How long crossterm may look for an event after `poll` gave {ready} and {revents}.
#[cfg(unix)]
fn looks_for(ready: i32, revents: libc::c_short, limit: Duration) -> Duration {
    match ready {
        // macOS cannot poll `/dev/tty` and says so at once, so crossterm waits instead.
        1.. if revents & libc::POLLNVAL != 0 => limit,
        1.. => READING,
        // The time is over, or a signal came, which may be about the size.
        _ => GLANCE,
    }
}

#[cfg(not(unix))]
struct Terminal;

#[cfg(not(unix))]
impl Terminal {
    fn open() -> Self {
        Self
    }

    fn wait(&self, limit: Duration) -> Duration {
        limit
    }
}

fn read_loop(tx: &flume::Sender<Event>, ctl_rx: &flume::Receiver<Ctl>) {
    let terminal = Terminal::open();
    // One read may bring many events.
    let mut had_event = false;
    loop {
        match ctl_rx.try_recv() {
            Ok(Ctl::Pause(ack)) => {
                let _ = ack.send(());
                loop {
                    match ctl_rx.recv() {
                        Ok(Ctl::Resume) => break,
                        Ok(Ctl::Pause(ack)) => {
                            let _ = ack.send(());
                        }
                        Ok(Ctl::Stop) | Err(_) => return,
                    }
                }
            }
            Ok(Ctl::Resume) | Err(flume::TryRecvError::Empty) => {}
            Ok(Ctl::Stop) | Err(flume::TryRecvError::Disconnected) => return,
        }
        let looks_for = match had_event {
            true => READING,
            false => terminal.wait(CTL_POLL_INTERVAL),
        };
        let polled = event::poll(looks_for);
        had_event = matches!(polled, Ok(true));
        match polled {
            Ok(false) => {}
            Ok(true) => match event::read() {
                Ok(ev) => {
                    if tx.send(ev).is_err() {
                        return;
                    }
                }
                Err(e) => {
                    warn!(error = %e, "terminal input read failed");
                    return;
                }
            },
            Err(e) => {
                warn!(error = %e, "terminal input poll failed");
                return;
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case(1, libc::POLLIN, READING ; "input")]
    #[test_case(1, libc::POLLHUP, READING ; "the_terminal_is_gone")]
    #[test_case(1, libc::POLLNVAL, CTL_POLL_INTERVAL ; "it_cannot_be_polled")]
    #[test_case(0, 0, GLANCE ; "the_time_is_over")]
    #[test_case(-1, 0, GLANCE ; "a_signal")]
    fn crossterm_looks_only_as_long_as_it_has_to(
        ready: i32,
        revents: libc::c_short,
        expected: Duration,
    ) {
        assert_eq!(looks_for(ready, revents, CTL_POLL_INTERVAL), expected);
    }
}
