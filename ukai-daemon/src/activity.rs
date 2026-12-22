//! Whether anybody needs a thread's worker.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
    time::Duration,
};

use event_listener::Event;
use makima_domain::id::AgentId;
use makima_protocol::{
    hello::ClientId,
    input::{InputState, TurnStatus},
};
use ukai_plugins::contracts::Happening;
use ukai_protocol::Ask;

use crate::state::Now;

/// Counted from the moment that nobody is attached and no agent works. An agent that waits for an
/// approval or an answer works.
pub(crate) struct Activity {
    now: Now,
    doing: Mutex<Doing>,
    /// Shared by every thread: whoever lists them looks again.
    changed: Arc<Event>,
    session: OnceLock<String>,
    tell: Option<Box<Tell>>,
}

/// Hears what happens in the session it is told.
type Tell = dyn Fn(&str, Happening) + Send + Sync;

/// Whether calls in the background keep a worker. The plan (S3) names only turns, so one that has
/// nothing but those leaves in the end.
const BACKGROUND_CALLS_ARE_WORK: bool = false;

/// What keeps a worker that nobody is attached to.
pub(crate) fn is_work(input: &InputState) -> bool {
    let queued = !input.held && !input.queue.is_empty();
    let calls = BACKGROUND_CALLS_ARE_WORK && input.background_calls > 0;
    (input.status != TurnStatus::Idle || queued || calls) && !input.lifecycle.is_over()
}

struct Doing {
    working: HashSet<AgentId>,
    attached: usize,
    /// The connections that the daemon made to the worker itself.
    ours: HashSet<ClientId>,
    /// Everybody who is connected to the worker, as it says.
    clients: Vec<ClientId>,
    idle_since_ms: u64,
    /// What agents wait for the user with, by the key of the ask.
    asks: Vec<(String, Ask)>,
}

impl Doing {
    /// A makima that handed its session over is connected to the worker without the daemon.
    fn is_idle(&self) -> bool {
        self.working.is_empty()
            && self.attached == 0
            && self.clients.iter().all(|client| self.ours.contains(client))
    }
}

impl Activity {
    pub(crate) fn new(now: Now, changed: Arc<Event>) -> Self {
        let doing = Doing {
            working: HashSet::new(),
            attached: 0,
            ours: HashSet::new(),
            clients: Vec::new(),
            idle_since_ms: now(),
            asks: Vec::new(),
        };
        Self {
            now,
            doing: Mutex::new(doing),
            changed,
            session: OnceLock::new(),
            tell: None,
        }
    }

    pub(crate) fn telling(self, tell: impl Fn(&str, Happening) + Send + Sync + 'static) -> Self {
        Self {
            tell: Some(Box::new(tell)),
            ..self
        }
    }

    /// A new session gets its id after its worker has started.
    pub(crate) fn belongs_to(&self, session: &str) {
        self.session.get_or_init(|| session.to_owned());
    }

    pub(crate) fn happened(&self, kind: Happening) {
        if let (Some(tell), Some(session)) = (&self.tell, self.session.get()) {
            tell(session, kind);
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
        let mut finished = false;
        self.change(|doing| {
            if works {
                doing.working.insert(agent);
            } else {
                finished = doing.working.remove(&agent) && doing.working.is_empty();
                if doing.working.is_empty() {
                    doing.asks.clear();
                }
            }
        });
        if finished {
            self.happened(Happening::Finished);
        }
    }

    pub(crate) fn worker_ended(&self) {
        self.change(|doing| {
            doing.working.clear();
            doing.asks.clear();
            // The next worker counts from the start again.
            doing.clients.clear();
            doing.ours.clear();
        });
    }

    pub(crate) fn connected(&self, client: ClientId) {
        self.change(|doing| {
            doing.ours.insert(client);
        });
    }

    pub(crate) fn clients(&self, clients: Vec<ClientId>) {
        self.change(|doing| doing.clients = clients);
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

    /// An agent asks the user something. A worker that is asked again to tell says it again.
    pub(crate) fn asked(&self, key: String, ask: Ask) {
        let mut is_new = false;
        self.change(|doing| {
            is_new = doing.asks.iter().all(|(known, _)| *known != key);
            if is_new {
                doing.asks.push((key, ask));
            }
        });
        if is_new {
            self.happened(match ask {
                Ask::Permission => Happening::Permission,
                Ask::Question => Happening::Question,
            });
        }
    }

    /// Somebody answered, or nobody has to any more.
    pub(crate) fn settled(&self, key: &str) {
        self.change(|doing| doing.asks.retain(|(known, _)| known != key));
    }

    /// What the oldest open ask is about.
    pub(crate) fn waiting(&self) -> Option<Ask> {
        self.doing().asks.first().map(|(_, ask)| *ask)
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

    #[test]
    fn a_client_that_came_without_the_daemon_counts() {
        let clock = Arc::new(AtomicU64::new(0));
        let now = Arc::clone(&clock);
        let now: Now = Arc::new(move || now.load(Ordering::Relaxed));
        let activity = Activity::new(now, Arc::default());
        let (tui, phone) = (ClientId(0), ClientId(7));
        activity.connected(phone);
        activity.clients(vec![tui, phone]);
        clock.fetch_add(1000, Ordering::Relaxed);
        assert!(!activity.idle_for(LIMIT));
        activity.clients(vec![phone]);
        assert!(!activity.idle_for(LIMIT), "the time starts now");
        clock.fetch_add(100, Ordering::Relaxed);
        assert!(activity.idle_for(LIMIT));
    }
}
