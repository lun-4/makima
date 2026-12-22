//! Whether anybody needs a thread's worker.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use event_listener::Event;
use makima_domain::id::AgentId;

use crate::state::Now;

/// Counted from the moment that nobody is attached and no agent works. An agent that waits for an
/// approval or an answer works.
pub(crate) struct Activity {
    now: Now,
    doing: Mutex<Doing>,
    /// Shared by every thread: whoever lists them looks again.
    changed: Arc<Event>,
}

struct Doing {
    working: HashSet<AgentId>,
    attached: usize,
    idle_since_ms: u64,
}

impl Doing {
    fn is_idle(&self) -> bool {
        self.working.is_empty() && self.attached == 0
    }
}

impl Activity {
    pub(crate) fn new(now: Now, changed: Arc<Event>) -> Self {
        let doing = Doing {
            working: HashSet::new(),
            attached: 0,
            idle_since_ms: now(),
        };
        Self {
            now,
            doing: Mutex::new(doing),
            changed,
        }
    }

    fn doing(&self) -> MutexGuard<'_, Doing> {
        self.doing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, change: impl FnOnce(&mut Doing)) {
        let mut doing = self.doing();
        let was_idle = doing.is_idle();
        change(&mut doing);
        if doing.is_idle() && !was_idle {
            doing.idle_since_ms = (self.now)();
        }
        drop(doing);
        self.changed.notify(usize::MAX);
    }

    pub(crate) fn agent(&self, agent: AgentId, works: bool) {
        self.change(|doing| {
            if works {
                doing.working.insert(agent);
            } else {
                doing.working.remove(&agent);
            }
        });
    }

    pub(crate) fn worker_ended(&self) {
        self.change(|doing| doing.working.clear());
    }

    /// The thread was just used, so the time starts over.
    pub(crate) fn touch(&self) {
        self.doing().idle_since_ms = (self.now)();
    }

    pub(crate) fn attach(self: &Arc<Self>) -> Attached {
        self.change(|doing| doing.attached += 1);
        Attached(Arc::clone(self))
    }

    pub(crate) fn is_working(&self) -> bool {
        !self.doing().working.is_empty()
    }

    pub(crate) fn attached(&self) -> usize {
        self.doing().attached
    }

    pub(crate) fn idle_for(&self, limit: Duration) -> bool {
        let doing = self.doing();
        let idle = (self.now)().saturating_sub(doing.idle_since_ms);
        doing.is_idle() && u128::from(idle) >= limit.as_millis()
    }
}

/// One client that is attached to a thread, until this is dropped.
pub(crate) struct Attached(Arc<Activity>);

impl Drop for Attached {
    fn drop(&mut self) {
        self.0.change(|doing| doing.attached -= 1);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    const LIMIT: Duration = Duration::from_millis(100);

    #[test]
    fn time_counts_only_while_nobody_needs_the_worker() {
        let clock = Arc::new(AtomicU64::new(0));
        let now = Arc::clone(&clock);
        let now: Now = Arc::new(move || now.load(Ordering::Relaxed));
        let activity = Arc::new(Activity::new(now, Arc::default()));
        let pass = |time| clock.fetch_add(time, Ordering::Relaxed);
        pass(99);
        assert!(!activity.idle_for(LIMIT));
        pass(1);
        assert!(activity.idle_for(LIMIT));

        let agent = AgentId::generate();
        activity.agent(agent, true);
        let client = activity.attach();
        pass(1000);
        activity.agent(agent, false);
        assert!(!activity.idle_for(LIMIT), "a client is there");
        pass(1000);
        drop(client);
        pass(99);
        activity.agent(agent, false);
        assert!(!activity.idle_for(LIMIT));
        pass(1);
        assert!(activity.idle_for(LIMIT));
        activity.touch();
        assert!(!activity.idle_for(LIMIT));
    }
}
