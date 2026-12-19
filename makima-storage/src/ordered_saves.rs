//! Blocking saves run off the caller's thread, one at a time, in the order
//! they were queued, so an older value never lands after a newer one.

use std::collections::VecDeque;
use std::mem;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Condvar, LazyLock, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use makima_domain::LockExt;
use tracing::warn;

type Save = Box<dyn FnOnce() + Send>;

/// Every queue in the process, so shutdown can wait for all of them.
static QUEUES: LazyLock<Mutex<Vec<Weak<Shared>>>> = LazyLock::new(Mutex::default);

#[derive(Clone)]
pub struct OrderedSaves(Arc<Shared>);

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    idle: Condvar,
}

/// `scheduled` while a worker runs the saves, until the queue is empty.
#[derive(Default)]
struct Queue {
    saves: VecDeque<Save>,
    scheduled: bool,
}

impl Default for OrderedSaves {
    fn default() -> Self {
        let shared = Arc::new(Shared::default());
        let mut queues = QUEUES.lock_unpoisoned();
        queues.retain(|queue| queue.strong_count() > 0);
        queues.push(Arc::downgrade(&shared));
        Self(shared)
    }
}

impl OrderedSaves {
    /// Blocks until every save queued anywhere in the process has run, at
    /// most `timeout`; false when time ran out first. Shutdown calls it so a
    /// change made just before quitting is not lost.
    pub fn flush_all(timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let queues: Vec<_> = QUEUES
            .lock_unpoisoned()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        queues.iter().all(|queue| queue.wait_idle(deadline))
    }

    /// Queues `save` behind every save queued before it. One worker on the
    /// blocking pool runs a queue's saves until it is empty.
    pub fn queue(&self, save: impl FnOnce() + Send + 'static) {
        let mut queue = self.0.queue.lock_unpoisoned();
        queue.saves.push_back(Box::new(save));
        if !mem::replace(&mut queue.scheduled, true) {
            let shared = Arc::clone(&self.0);
            smol::unblock(move || shared.work()).detach();
        }
    }
}

impl Shared {
    /// A save that panics is logged and the ones behind it still run.
    fn work(&self) {
        loop {
            let save = {
                let mut queue = self.queue.lock_unpoisoned();
                let Some(save) = queue.saves.pop_front() else {
                    queue.scheduled = false;
                    self.idle.notify_all();
                    return;
                };
                save
            };
            if panic::catch_unwind(AssertUnwindSafe(save)).is_err() {
                warn!("a queued save panicked; the saves behind it still run");
            }
        }
    }

    fn wait_idle(&self, deadline: Instant) -> bool {
        let mut queue = self.queue.lock_unpoisoned();
        while queue.scheduled {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            queue = self
                .idle
                .wait_timeout(queue, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    const SAVES: usize = 8;
    const HANG_GUARD: Duration = Duration::from_secs(30);

    /// The first save stalls until every other one is queued; they still
    /// run after it, in order.
    #[test]
    fn saves_run_in_queue_order_behind_a_stalled_one() {
        let saves = OrderedSaves::default();
        let (release, released) = mpsc::channel::<()>();
        let (done_tx, done) = mpsc::channel();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut stall = Some(released);
        for index in 0..SAVES {
            let (order, done_tx, stall) = (Arc::clone(&order), done_tx.clone(), stall.take());
            saves.queue(move || {
                if let Some(stall) = stall {
                    stall.recv_timeout(HANG_GUARD).unwrap();
                }
                order.lock_unpoisoned().push(index);
                done_tx.send(()).unwrap();
            });
        }
        release.send(()).unwrap();
        for _ in 0..SAVES {
            done.recv_timeout(HANG_GUARD).unwrap();
        }
        assert_eq!(*order.lock_unpoisoned(), (0..SAVES).collect::<Vec<_>>());
    }

    /// Flushing waits for a stalled save, up to its timeout, and for every
    /// save queued behind it.
    #[test]
    fn flush_all_waits_for_queued_saves() {
        let saves = OrderedSaves::default();
        let (release, released) = mpsc::channel::<()>();
        let ran = Arc::new(Mutex::new(0));
        let first = Arc::clone(&ran);
        saves.queue(move || {
            released.recv_timeout(HANG_GUARD).unwrap();
            *first.lock_unpoisoned() += 1;
        });
        let second = Arc::clone(&ran);
        saves.queue(move || *second.lock_unpoisoned() += 1);

        assert!(!OrderedSaves::flush_all(Duration::ZERO));
        release.send(()).unwrap();
        assert!(OrderedSaves::flush_all(HANG_GUARD));
        assert_eq!(*ran.lock_unpoisoned(), 2);
    }

    /// A save that panics neither stops the saves behind it nor a flush.
    #[test]
    fn panicking_save_leaves_the_queue_running() {
        const SAVE_BUG: &str = "save bug";
        let saves = OrderedSaves::default();
        let (release, released) = mpsc::channel::<()>();
        saves.queue(move || {
            released.recv_timeout(HANG_GUARD).unwrap();
            panic!("{SAVE_BUG}");
        });
        let ran = Arc::new(Mutex::new(false));
        let after = Arc::clone(&ran);
        saves.queue(move || *after.lock_unpoisoned() = true);

        release.send(()).unwrap();

        assert!(OrderedSaves::flush_all(HANG_GUARD));
        assert!(*ran.lock_unpoisoned());
    }
}
