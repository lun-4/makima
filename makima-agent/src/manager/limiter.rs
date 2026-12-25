//! The permits that bound how many managed turns run at once.
//!
//! A free permit goes to the waiting agent closest to the root, and among
//! agents of one depth to the one that waited longest. In arrival order, the
//! agent that coordinates the others would wait behind all of them.

use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

/// Depth in the agent graph, then arrival.
type Place = (usize, u64);

pub(super) struct TurnLimiter {
    state: Mutex<LimiterState>,
}

struct LimiterState {
    /// Never above zero while somebody waits.
    free: usize,
    arrivals: u64,
    waiting: BTreeMap<Place, Waker>,
}

impl TurnLimiter {
    pub(super) fn new(permits: usize) -> Self {
        Self {
            state: Mutex::new(LimiterState {
                free: permits,
                arrivals: 0,
                waiting: BTreeMap::new(),
            }),
        }
    }

    pub(super) fn acquire(self: &Arc<Self>, depth: usize) -> AcquirePermit {
        AcquirePermit {
            limiter: Arc::clone(self),
            depth,
            place: None,
        }
    }

    /// Taking a waiter off the queue is what hands it the permit, so nobody
    /// who arrives before it is polled can get in between.
    fn release(&self) {
        let next = {
            let mut state = self.state.lock_unpoisoned();
            let next = state.waiting.pop_first();
            if next.is_none() {
                state.free += 1;
            }
            next
        };
        if let Some((_, waker)) = next {
            waker.wake();
        }
    }

    #[cfg(test)]
    pub(super) fn waiting(&self) -> usize {
        self.state.lock_unpoisoned().waiting.len()
    }
}

pub(super) struct TurnPermit(Arc<TurnLimiter>);

impl Drop for TurnPermit {
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(super) struct AcquirePermit {
    limiter: Arc<TurnLimiter>,
    depth: usize,
    place: Option<Place>,
}

impl Future for AcquirePermit {
    type Output = TurnPermit;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<TurnPermit> {
        let limiter = Arc::clone(&self.limiter);
        let mut state = limiter.state.lock_unpoisoned();
        match self.place {
            Some(place) => {
                if let Some(waker) = state.waiting.get_mut(&place) {
                    waker.clone_from(context.waker());
                    return Poll::Pending;
                }
                self.place = None;
            }
            None if state.free > 0 => state.free -= 1,
            None => {
                let place = (self.depth, state.arrivals);
                state.arrivals += 1;
                state.waiting.insert(place, context.waker().clone());
                self.place = Some(place);
                return Poll::Pending;
            }
        }
        drop(state);
        Poll::Ready(TurnPermit(limiter))
    }
}

impl Drop for AcquirePermit {
    fn drop(&mut self) {
        let Some(place) = self.place else {
            return;
        };
        let queued = self.limiter.state.lock_unpoisoned().waiting.remove(&place);
        if queued.is_none() {
            self.limiter.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::future::{block_on, poll_once};
    use test_case::test_case;

    fn poll(acquire: &mut AcquirePermit) -> Option<TurnPermit> {
        block_on(poll_once(acquire))
    }

    fn queued(limiter: &Arc<TurnLimiter>, depth: usize) -> AcquirePermit {
        let mut acquire = limiter.acquire(depth);
        assert!(poll(&mut acquire).is_none());
        acquire
    }

    #[test_case(&[2, 1, 0] => vec![2, 1, 0] ; "the_root_before_the_agents_under_it")]
    #[test_case(&[1, 1, 1] => vec![0, 1, 2] ; "arrival_order_within_a_depth")]
    #[test_case(&[1, 2, 1, 0] => vec![3, 0, 2, 1] ; "depth_before_arrival")]
    fn permits_go_to(depths: &[usize]) -> Vec<usize> {
        let limiter = Arc::new(TurnLimiter::new(1));
        let mut held = poll(&mut limiter.acquire(0));
        let mut waiting: Vec<_> = depths
            .iter()
            .map(|&depth| queued(&limiter, depth))
            .collect();
        depths
            .iter()
            .map(|_| {
                drop(held.take());
                let ready: Vec<_> = waiting
                    .iter_mut()
                    .enumerate()
                    .filter(|(_, acquire)| acquire.place.is_some())
                    .filter_map(|(index, acquire)| Some((index, poll(acquire)?)))
                    .collect();
                let [(index, permit)] = <[_; 1]>::try_from(ready).ok().expect("one permit");
                held = Some(permit);
                index
            })
            .collect()
    }

    #[test_case(false ; "while_queued")]
    #[test_case(true ; "after_it_was_handed_the_permit")]
    fn a_dropped_waiter_leaves_its_permit_to_the_next(handed: bool) {
        let limiter = Arc::new(TurnLimiter::new(1));
        let held = poll(&mut limiter.acquire(0));
        let first = queued(&limiter, 0);
        let mut second = queued(&limiter, 1);
        if handed {
            drop(held);
            drop(first);
        } else {
            drop(first);
            drop(held);
        }
        assert!(poll(&mut second).is_some());
        assert!(poll(&mut limiter.acquire(0)).is_some());
    }

    #[test]
    fn a_newcomer_cannot_take_a_permit_that_was_handed_over() {
        let limiter = Arc::new(TurnLimiter::new(1));
        let held = poll(&mut limiter.acquire(0));
        let mut waiter = queued(&limiter, 1);
        drop(held);
        let _newcomer = queued(&limiter, 0);
        assert!(poll(&mut waiter).is_some());
    }
}
