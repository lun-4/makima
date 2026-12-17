//! Blocking saves run off the caller's thread, one at a time, in the order
//! they were queued, so an older value never lands after a newer one.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;

type Save = Box<dyn FnOnce() + Send>;

#[derive(Clone, Default)]
pub struct OrderedSaves(Arc<Shared>);

#[derive(Default)]
struct Shared {
    queue: Mutex<VecDeque<Save>>,
    writing: Mutex<()>,
}

impl OrderedSaves {
    /// Queues `save` behind every save queued before it, on the blocking
    /// pool.
    pub fn queue(&self, save: impl FnOnce() + Send + 'static) {
        self.0.queue.lock_unpoisoned().push_back(Box::new(save));
        let shared = Arc::clone(&self.0);
        smol::unblock(move || shared.drain()).detach();
    }
}

impl Shared {
    fn drain(&self) {
        let _writing = self.writing.lock_unpoisoned();
        while let Some(save) = self.queue.lock_unpoisoned().pop_front() {
            save();
        }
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
}
