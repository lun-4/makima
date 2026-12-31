//! Whether anybody needs a thread's worker.

use std::{
    collections::{HashMap, HashSet},
    mem,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
    time::Duration,
};

use event_listener::{Event, EventListener};
use makima_domain::{LockExt, id::AgentId};
use makima_protocol::{
    hello::ClientId,
    input::{InputState, TurnStatus},
};
use ukai_plugins::contracts::Happening;
use ukai_protocol::Ask;

use crate::state::Now;

/// Counted from the moment that nobody is attached and no agent has work. An agent that waits for
/// an approval or an answer has some.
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

/// What an agent needs its worker for, also while nobody is attached.
#[derive(Clone, Copy, Default)]
pub(crate) struct Work {
    /// It runs a turn or is about to. Only this makes a thread look busy, tells the user when it is
    /// over, and goes on under the next daemon.
    turn: bool,
    /// Its calls in the background, which end with the worker.
    jobs: usize,
}

impl Work {
    pub(crate) fn of(input: &InputState) -> Self {
        if input.lifecycle.is_over() {
            return Self::default();
        }
        let queued = !input.held && !input.queue.is_empty();
        Self {
            turn: input.status != TurnStatus::Idle || queued,
            jobs: input.background_calls,
        }
    }

    fn is_some(self) -> bool {
        self.turn || self.jobs > 0
    }
}

/// What ended in the middle of a turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CutOff {
    Worker,
    /// The last daemon, and every worker with it, maybe not in a turn.
    Daemon,
}

struct Doing {
    /// Every agent that has some.
    work: HashMap<AgentId, Work>,
    attached: usize,
    /// The connections that the daemon made to the worker itself.
    ours: HashSet<ClientId>,
    /// Everybody who is connected to the worker, as it says.
    clients: Vec<ClientId>,
    idle_since_ms: u64,
    /// What agents wait for the user with, by the key of the ask.
    asks: Vec<(String, Ask)>,
    /// Nobody looked into it yet.
    cut_off: Option<CutOff>,
    /// The worker has records that it could not save, and nobody else has them.
    has_unsaved: bool,
    /// The user stops the thread, and does not have to be told that its turn is over.
    is_stopping: bool,
}

impl Doing {
    /// A makima that handed its session over is connected to the worker without the daemon.
    fn is_idle(&self) -> bool {
        self.work.is_empty()
            && !self.has_unsaved
            && self.attached == 0
            && self.clients.iter().all(|client| self.ours.contains(client))
    }

    fn has_turn(&self) -> bool {
        self.work.values().any(|work| work.turn)
    }
}

impl Activity {
    pub(crate) fn new(now: Now, changed: Arc<Event>) -> Self {
        let doing = Doing {
            work: HashMap::new(),
            attached: 0,
            ours: HashSet::new(),
            clients: Vec::new(),
            idle_since_ms: now(),
            asks: Vec::new(),
            cut_off: None,
            has_unsaved: false,
            is_stopping: false,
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
        self.doing.lock_unpoisoned()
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

    pub(crate) fn agent(&self, agent: AgentId, work: Work) {
        let mut finished = false;
        self.change(|doing| {
            let had_turn = doing.has_turn();
            if work.is_some() {
                doing.work.insert(agent, work);
            } else {
                doing.work.remove(&agent);
            }
            finished = had_turn && !doing.has_turn() && !doing.is_stopping;
            // A call in the background may ask too.
            if doing.work.is_empty() {
                doing.asks.clear();
            }
        });
        if finished {
            self.happened(Happening::Finished);
        }
    }

    pub(crate) fn saves(&self, is_saved: bool) {
        self.change(|doing| doing.has_unsaved = !is_saved);
    }

    pub(crate) fn stops(&self) {
        self.change(|doing| doing.is_stopping = true);
    }

    pub(crate) fn changed(&self) -> EventListener {
        self.changed.listen()
    }

    pub(crate) fn worker_ended(&self) {
        self.change(|doing| {
            doing.has_unsaved = false;
            doing.is_stopping = false;
            if doing.has_turn() {
                doing.cut_off = Some(CutOff::Worker);
            }
            doing.work.clear();
            doing.asks.clear();
            // The next worker counts from the start again.
            doing.clients.clear();
            doing.ours.clear();
        });
    }

    pub(crate) fn cuts_off(&self, by: CutOff) {
        self.doing().cut_off = Some(by);
    }

    pub(crate) fn cut_off(&self) -> Option<CutOff> {
        self.doing().cut_off
    }

    /// What cut a turn off since the last call.
    pub(crate) fn take_cut_off(&self) -> Option<CutOff> {
        mem::take(&mut self.doing().cut_off)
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

    /// Whether an agent runs a turn, or waits for the user in one.
    pub(crate) fn is_working(&self) -> bool {
        self.doing().has_turn()
    }

    /// How many calls run in the background.
    pub(crate) fn jobs(&self) -> usize {
        self.doing().work.values().map(|work| work.jobs).sum()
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

    use makima_protocol::input::AgentLifecycle;

    use super::*;

    const LIMIT: Duration = Duration::from_millis(100);
    const NOTHING: Work = Work {
        turn: false,
        jobs: 0,
    };
    const A_TURN: Work = Work {
        turn: true,
        jobs: 0,
    };
    const A_JOB: Work = Work {
        turn: false,
        jobs: 1,
    };

    fn clocked() -> (Arc<AtomicU64>, Activity) {
        let clock = Arc::new(AtomicU64::new(0));
        let now = Arc::clone(&clock);
        let now: Now = Arc::new(move || now.load(Ordering::Relaxed));
        (clock, Activity::new(now, Arc::default()))
    }

    fn input(change: impl FnOnce(&mut InputState)) -> Work {
        let mut input = InputState {
            session_id: String::new(),
            agent: AgentId::generate(),
            lifecycle: AgentLifecycle::Live,
            incarnation: None,
            status: TurnStatus::Idle,
            held: false,
            compaction_pending: false,
            presentation: 0,
            queue: Vec::new(),
            background_calls: 0,
            missed_text: false,
        };
        change(&mut input);
        Work::of(&input)
    }

    #[test]
    fn a_call_in_the_background_is_work_but_no_turn() {
        let job = input(|input| input.background_calls = 2);
        assert!(!job.turn && job.is_some());
        let turn = input(|input| input.status = TurnStatus::Running);
        assert!(turn.turn && turn.is_some());
        assert!(!input(|_| ()).is_some());
        let over = input(|input| {
            input.background_calls = 1;
            input.lifecycle = AgentLifecycle::Closed;
        });
        assert!(!over.is_some());
    }

    #[test]
    fn a_job_keeps_the_worker_after_its_turn() {
        let (clock, activity) = clocked();
        let (told, happened) = flume::unbounded();
        let activity = activity.telling(move |_, kind| told.send(kind).unwrap());
        activity.belongs_to("session");
        let (agent, other) = (AgentId::generate(), AgentId::generate());
        activity.agent(
            agent,
            Work {
                turn: true,
                jobs: 1,
            },
        );
        activity.agent(other, A_JOB);
        assert_eq!((activity.is_working(), activity.jobs()), (true, 2));

        activity.agent(agent, A_JOB);
        assert_eq!((activity.is_working(), activity.jobs()), (false, 2));
        assert!(matches!(happened.try_recv(), Ok(Happening::Finished)));
        clock.fetch_add(1000, Ordering::Relaxed);
        activity.agent(other, NOTHING);
        assert!(!activity.idle_for(LIMIT), "one job is left");
        activity.agent(agent, NOTHING);
        assert!(!activity.idle_for(LIMIT), "the time starts now");
        clock.fetch_add(100, Ordering::Relaxed);
        assert!(activity.idle_for(LIMIT));
        assert!(happened.is_empty(), "the end of a job is no end of a turn");

        activity.agent(agent, A_JOB);
        activity.worker_ended();
        assert_eq!(activity.jobs(), 0);
    }

    #[test]
    fn only_a_turn_is_cut_off_by_the_end_of_its_worker() {
        let (_clock, activity) = clocked();
        let agent = AgentId::generate();
        activity.agent(agent, A_JOB);
        activity.worker_ended();
        assert_eq!(activity.take_cut_off(), None);

        activity.agent(agent, A_TURN);
        // The end of the connection, and that of the process.
        activity.worker_ended();
        activity.worker_ended();
        assert_eq!(activity.take_cut_off(), Some(CutOff::Worker));
        assert_eq!(activity.take_cut_off(), None);
    }

    #[test]
    fn a_job_that_asks_goes_on_asking_after_its_turn() {
        let (_clock, activity) = clocked();
        let agent = AgentId::generate();
        activity.agent(
            agent,
            Work {
                turn: true,
                jobs: 1,
            },
        );
        activity.asked("ask".to_owned(), Ask::Permission);
        activity.agent(agent, A_JOB);
        assert_eq!(activity.waiting(), Some(Ask::Permission));
        activity.agent(agent, NOTHING);
        assert_eq!(activity.waiting(), None);
    }

    #[test]
    fn time_counts_only_while_nobody_needs_the_worker() {
        let (clock, activity) = clocked();
        let activity = Arc::new(activity);
        let pass = |time| clock.fetch_add(time, Ordering::Relaxed);
        pass(99);
        assert!(!activity.idle_for(LIMIT));
        pass(1);
        assert!(activity.idle_for(LIMIT));

        let agent = AgentId::generate();
        activity.agent(agent, A_TURN);
        let client = activity.attach();
        pass(1000);
        activity.agent(agent, NOTHING);
        assert!(!activity.idle_for(LIMIT), "a client is there");
        pass(1000);
        drop(client);
        pass(99);
        activity.agent(agent, NOTHING);
        assert!(!activity.idle_for(LIMIT));
        pass(1);
        assert!(activity.idle_for(LIMIT));
        activity.touch();
        assert!(!activity.idle_for(LIMIT));
    }

    #[test]
    fn a_client_that_came_without_the_daemon_counts() {
        let (clock, activity) = clocked();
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
