//! Who a worker goes with: whoever launched it, or a daemon.

use std::mem;
use std::sync::{Arc, Mutex};

use event_listener::Event;
use makima_agent::{CancelToken, CancelTrigger};
use makima_domain::LockExt;
use makima_protocol::session::Handover;

use crate::published::Published;

#[derive(Default)]
pub struct Custody {
    keeper: Mutex<Keeper>,
    changed: Event,
    shown: Arc<Published<Handover>>,
}

#[derive(Default)]
enum Keeper {
    #[default]
    Launcher,
    /// The daemon is to have the worker. Dropping the trigger calls that off.
    Asked {
        _cancel: CancelTrigger,
    },
    /// The daemon hears of the lease, and may have it by now.
    Deciding {
        /// The daemon connected as the owner, and is gone again.
        owner_left: bool,
    },
    Daemon,
}

/// What [`Custody::ask`] found.
pub(super) enum Asking {
    Asked(CancelToken),
    /// It was asked before, and that is called off now.
    CalledOff,
    TooLate,
    Daemons,
}

impl Custody {
    fn set(&self, keeper: &mut Keeper, next: Keeper) -> Keeper {
        self.shown.store(match next {
            Keeper::Launcher => Handover::None,
            Keeper::Asked { .. } | Keeper::Deciding { .. } => Handover::Pending {
                waiting_for: Vec::new(),
            },
            Keeper::Daemon => Handover::Done,
        });
        self.changed.notify(usize::MAX);
        mem::replace(keeper, next)
    }

    pub(crate) fn shown(&self) -> &Arc<Published<Handover>> {
        &self.shown
    }

    /// The user wants the daemon to have the worker, or not any more.
    pub(super) fn ask(&self) -> Asking {
        let mut keeper = self.keeper.lock_unpoisoned();
        match &*keeper {
            Keeper::Launcher => {
                let (cancel, cancelled) = CancelToken::new();
                self.set(&mut keeper, Keeper::Asked { _cancel: cancel });
                Asking::Asked(cancelled)
            }
            Keeper::Asked { .. } => {
                self.set(&mut keeper, Keeper::Launcher);
                Asking::CalledOff
            }
            Keeper::Deciding { .. } => Asking::TooLate,
            Keeper::Daemon => Asking::Daemons,
        }
    }

    /// Tells the user what the daemon waits for.
    pub(super) fn show_waiting(&self, waiting_for: Vec<String>) {
        let keeper = self.keeper.lock_unpoisoned();
        let next = Handover::Pending { waiting_for };
        if matches!(*keeper, Keeper::Asked { .. }) && **self.shown.load() != next {
            self.shown.store(next);
        }
    }

    /// From here on the daemon may have the worker, until [`Self::settle`]. False
    /// when that was called off.
    pub(super) fn begin(&self) -> bool {
        let mut keeper = self.keeper.lock_unpoisoned();
        let asked = matches!(*keeper, Keeper::Asked { .. });
        if asked {
            self.set(&mut keeper, Keeper::Deciding { owner_left: false });
        }
        asked
    }

    /// {daemon} has the worker, or not. True when the daemon left already.
    pub(super) fn settle(&self, daemon: bool) -> bool {
        let next = match daemon {
            true => Keeper::Daemon,
            false => Keeper::Launcher,
        };
        let mut keeper = self.keeper.lock_unpoisoned();
        let before = self.set(&mut keeper, next);
        matches!(before, Keeper::Deciding { owner_left: true })
    }

    /// Whether the worker could belong to somebody else any moment.
    pub(super) fn is_deciding(&self) -> bool {
        matches!(*self.keeper.lock_unpoisoned(), Keeper::Deciding { .. })
    }

    pub(crate) fn is_daemons(&self) -> bool {
        matches!(*self.keeper.lock_unpoisoned(), Keeper::Daemon)
    }

    pub(crate) fn owner_came(&self) {
        let mut keeper = self.keeper.lock_unpoisoned();
        if matches!(*keeper, Keeper::Launcher) {
            self.set(&mut keeper, Keeper::Daemon);
        }
    }

    /// Whether the worker goes with the owner that just left.
    pub(crate) fn owner_left(&self) -> bool {
        match &mut *self.keeper.lock_unpoisoned() {
            Keeper::Daemon => true,
            Keeper::Deciding { owner_left } => {
                *owner_left = true;
                false
            }
            Keeper::Launcher | Keeper::Asked { .. } => false,
        }
    }

    /// Calls a pending handover off. False when it is too late for that, or
    /// the daemon has the worker.
    pub(crate) fn call_off(&self) -> bool {
        let mut keeper = self.keeper.lock_unpoisoned();
        match &*keeper {
            Keeper::Launcher => true,
            Keeper::Asked { .. } => {
                self.set(&mut keeper, Keeper::Launcher);
                true
            }
            Keeper::Deciding { .. } | Keeper::Daemon => false,
        }
    }

    /// Whether the worker stays without its launcher. Calls a pending handover
    /// off, and waits for one that cannot be.
    pub async fn stays(&self) -> bool {
        loop {
            let changed = self.changed.listen();
            if self.call_off() {
                return false;
            }
            if self.is_daemons() {
                return true;
            }
            changed.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_lite::future::{block_on, poll_once};
    use test_case::test_case;

    use super::{Asking, Custody};
    use makima_protocol::session::Handover;

    fn asked(custody: &Custody) {
        assert!(matches!(custody.ask(), Asking::Asked(_)));
    }

    #[test]
    fn asking_twice_calls_it_off() {
        let custody = Custody::default();
        let Asking::Asked(cancelled) = custody.ask() else {
            panic!("nobody asked before");
        };
        assert!(matches!(custody.ask(), Asking::CalledOff));
        assert!(cancelled.is_cancelled());
        assert!(!custody.begin());
        assert_eq!(**custody.shown().load(), Handover::None);
    }

    #[test_case(true ; "the_daemon_has_it")]
    #[test_case(false ; "it_was_refused")]
    fn whoever_leaves_waits_for_the_decision(daemon: bool) {
        let custody = Custody::default();
        asked(&custody);
        assert!(custody.begin());
        custody.owner_came();
        assert!(matches!(custody.ask(), Asking::TooLate));
        block_on(async {
            let mut stays = Box::pin(custody.stays());
            assert!(poll_once(&mut stays).await.is_none());
            assert!(!custody.owner_left(), "not decided yet");
            assert!(custody.settle(daemon), "the owner left meanwhile");
            assert_eq!(stays.await, daemon);
        });
    }

    #[test]
    fn a_daemon_that_launched_the_worker_has_it_at_once() {
        let custody = Custody::default();
        custody.owner_came();
        assert!(matches!(custody.ask(), Asking::Daemons));
        assert!(block_on(custody.stays()));
        assert!(custody.owner_left());
    }

    #[test]
    fn a_refused_owner_takes_nothing_along() {
        let custody = Custody::default();
        asked(&custody);
        assert!(custody.begin());
        custody.owner_came();
        assert!(!custody.settle(false));
        assert!(!custody.owner_left());
        assert!(!block_on(custody.stays()));
    }
}
