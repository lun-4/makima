//! Per-outer-session agent graph and production actor factory.
//!
//! The manager owns topology, actor tasks, graph limits, and managed turn
//! admission. Node ids describe topology but grant no authority: descendants
//! can only be created with a manager-issued token for a currently executing
//! turn. Idle reservation takes the graph lock before the actor state lock;
//! actor callbacks run without the state lock, and no graph lock is held across awaits.

mod manager_error;
#[cfg(test)]
mod report_restart_tests;
#[cfg(test)]
mod restore_tests;
#[cfg(test)]
mod result_tests;
#[cfg(debug_assertions)]
mod test_support;
#[cfg(test)]
mod tests;
#[cfg(debug_assertions)]
use crate::test_util::Checkpoints;
#[cfg(debug_assertions)]
pub use test_support::ManagerCheckpoint;
mod activation;
mod calls;
mod limiter;
mod managed;
mod types;
mod work;
use limiter::TurnLimiter;
pub(crate) use managed::{
    LeaseInner, PromptWaitInner, enter_managed_compaction, enter_managed_turn, manage_execution,
};
mod restore;
mod retire;
mod shutdown;
mod spawn;
mod tools;
pub(crate) use work::{WorkAdmission, WorkLedger, WorkReservation};

pub use manager_error::{ManagerError, ReactivationError, SubmitError, WakeError};
pub use types::{
    AgentIncarnation, AgentInputState, AgentLimits, AgentMetadata, AgentNodeSnapshot, AgentRef,
    AgentResidency, CurrentManagedTurn, GraphLifecycle, LocalCancel, ManagedCompactionWait,
    ManagedPromptWait, ManagedWait, PromptWaitError, ReactivationInput, ResidentAgent,
    ResidentInitialization, ResidentInitializer, RetainedTurn, ShutdownReport, SpawnPublication,
    SpawnRestoration, SubmitOptions, TurnPermitLease, UsageLedger,
};

use makima_domain::LockExt;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::{self, Error as IoError, ErrorKind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;

use async_lock::RwLock;
use event_listener::{Event, EventListener};
use makima_providers::{Message, ModelId, TokenUsage, provider::BoxFuture};
use tracing::warn;

use crate::actor::delivery::{ChildDelivery, DeliveryRejection, admit_delivery_bound};
use crate::actor::{ActorIdleGuard, ToolFact, TranscriptRequest, TranscriptSnapshot};
use crate::agent::request_inputs::{ForkSeed, RequestBaseline, RequestInputs};
use crate::calls::ToolGate;
use crate::input_watch::{InputWatch, InputWatchers, WatchedGuard, WatchedMutex};
use crate::journal::{JournalIncarnation, SessionJournal};
use crate::tools::ToolActivation;
use crate::tools::offload::OffloadStore;
use crate::types::OwedCharge;
use crate::{
    ActorError, ActorEvent, ActorLifecycle, AgentActorHandle, AgentId, HistorySnapshot, TurnId,
    TurnTicket,
};
use makima_storage::plugin_session::PluginSession;
use makima_storage::session_state::{
    SessionStateView, StoredAgentLifecycle, StoredCall, StoredOffloadRef,
};

const OPAQUE_BACKEND: &str = "agent backend has no stored restoration specification";
const TOOL_RECONCILE_TIMEOUT: Duration = Duration::from_secs(3);
/// Bounds what a plugin can run past `max_concurrent_agent_turns`.
const MAX_TURNS_ASIDE: usize = 1;
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(10);
const UNKNOWN_AGENT: &str = "agent is unknown";
const HISTORY_UNAVAILABLE: &str = "agent history is unavailable";
const DURABLE_CHILD_OF_TEMPORARY: &str = "children of a temporary agent must be temporary";
const FORK_SOURCE_NOT_RESIDENT: &str = "the agent to fork is not resident";
static NEXT_MANAGER_GENERATION: AtomicU64 = AtomicU64::new(1);
static NEXT_TURN_NONCE: AtomicU64 = AtomicU64::new(1);

struct ActivationAttempt {
    result: Mutex<Option<Result<(), ManagerError>>>,
    completed: Event,
}

impl ActivationAttempt {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            completed: Event::new(),
        }
    }

    fn complete(&self, result: Result<(), ManagerError>) {
        let mut current = self.result.lock_unpoisoned();
        if current.is_none() {
            *current = Some(result);
            self.completed.notify(usize::MAX);
        }
    }

    async fn wait(&self) -> Result<(), ManagerError> {
        loop {
            let listener = self.completed.listen();
            if let Some(result) = self.result.lock_unpoisoned().clone() {
                return result;
            }
            listener.await;
        }
    }
}

struct ActivationGuard {
    manager: AgentManagerHandle,
    incarnation: AgentIncarnation,
    committed: bool,
}

impl Drop for ActivationGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.manager
                .rollback_activation(&self.incarnation, Some(ReactivationError::Cancelled.into()));
        }
    }
}

struct SpawnPublicationGuard<'a> {
    manager: &'a AgentManagerHandle,
    actor: &'a AgentActorHandle,
    reservation: u64,
    armed: bool,
}

impl Drop for SpawnPublicationGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.actor.close();
            self.manager
                .finish_failed_commit(self.actor.agent_id(), self.reservation);
        }
    }
}

type DeliveryWork = Mutex<HashMap<(AgentId, AgentId, TurnId), Vec<WorkReservation>>>;
type RunnerTask = smol::Task<()>;

struct RetainedTask {
    _task: RunnerTask,
    finished: Arc<AtomicBool>,
}

struct TaskCompletion {
    manager: Weak<ManagerInner>,
    finished: Arc<AtomicBool>,
}

impl Drop for TaskCompletion {
    fn drop(&mut self) {
        self.finished.store(true, Ordering::Release);
        if let Some(manager) = self.manager.upgrade() {
            manager.reaped.notify(usize::MAX);
        }
    }
}

impl RetainedTask {
    fn new(manager: &AgentManagerHandle, task: impl Future<Output = ()> + Send + 'static) -> Self {
        let finished = Arc::new(AtomicBool::new(false));
        let completion = TaskCompletion {
            manager: Arc::downgrade(&manager.0),
            finished: Arc::clone(&finished),
        };
        Self {
            _task: smol::spawn(async move {
                let _completion = completion;
                task.await;
            }),
            finished,
        }
    }

    fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }
}

pub struct GraphEvents {
    manager: Weak<ManagerInner>,
    events: flume::Receiver<(AgentId, ActorEvent)>,
}

impl GraphEvents {
    /// The next event and its agent, whether or not that agent is still live.
    pub async fn recv(&self) -> Option<(AgentRef, ActorEvent)> {
        let (agent_id, event) = self.events.recv_async().await.ok()?;
        let manager = AgentManagerHandle(self.manager.upgrade()?);
        Some((manager.reference(agent_id), event))
    }

    /// The next event already emitted.
    pub fn try_recv(&self) -> Option<(AgentRef, ActorEvent)> {
        let (agent_id, event) = self.events.try_recv().ok()?;
        let manager = AgentManagerHandle(self.manager.upgrade()?);
        Some((manager.reference(agent_id), event))
    }
}

impl AgentManagerHandle {
    pub fn prepare_idle_subtree(&self, agent_id: AgentId) -> Result<ActorIdleGuard, ManagerError> {
        let graph = self.lock_graph();
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        let root = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if root.lifecycle != GraphLifecycle::Live {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        let ids = Self::subtree_ids(&graph, agent_id);
        if graph.active_turns.keys().any(|(id, _)| ids.contains(id))
            || ids
                .iter()
                .skip(1)
                .any(|id| Self::descendant_busy(&graph.nodes[id]))
        {
            return Err(ManagerError::BusySubtree(agent_id));
        }
        let actor = root
            .actor
            .as_ref()
            .ok_or(ManagerError::NonLiveAgent(agent_id))?;
        actor.prepare_idle().map_err(|error| match error {
            ActorError::Closed | ActorError::Shutdown => ManagerError::NonLiveAgent(agent_id),
            _ => ManagerError::BusySubtree(agent_id),
        })
    }

    /// Live descendants stay registered after their turn (e.g. background
    /// tasks awaiting despawn), so only their actor's work makes them busy.
    fn descendant_busy(node: &Node) -> bool {
        match node.lifecycle {
            GraphLifecycle::Live => node
                .actor
                .as_ref()
                .is_none_or(AgentActorHandle::has_pending_work),
            lifecycle => lifecycle.consumes_capacity(),
        }
    }
}

struct Node {
    parent_id: Option<AgentId>,
    root_id: AgentId,
    depth: usize,
    children: Vec<AgentId>,
    lifecycle: GraphLifecycle,
    residency: AgentResidency,
    activation: Option<Arc<ActivationAttempt>>,
    activation_finishing: bool,
    revision_pending: bool,
    actor: Option<AgentActorHandle>,
    task: Option<RunnerTask>,
    metadata: AgentMetadata,
    reservation: u64,
    reservation_pending: bool,
    detach_pending: bool,
    cancel_on_commit: bool,
    turn_owner: Option<(AgentId, TurnId)>,
    terminal: Arc<Mutex<Option<AgentNodeSnapshot>>>,
    temporary: Option<Arc<TemporaryUsage>>,
    /// The agent's last request as delivered, for forks to reuse.
    last_request: Option<Arc<RequestBaseline>>,
}

impl Node {
    /// A node with no actor, task or children yet; a `Reserved` node starts
    /// with its reservation pending.
    fn new(
        parent_id: Option<AgentId>,
        root_id: AgentId,
        depth: usize,
        lifecycle: GraphLifecycle,
        residency: AgentResidency,
        metadata: AgentMetadata,
        reservation: u64,
    ) -> Self {
        Self {
            parent_id,
            root_id,
            depth,
            children: Vec::new(),
            lifecycle,
            residency,
            activation: None,
            activation_finishing: false,
            revision_pending: false,
            actor: None,
            task: None,
            metadata,
            reservation,
            reservation_pending: lifecycle == GraphLifecycle::Reserved,
            detach_pending: false,
            cancel_on_commit: false,
            turn_owner: None,
            terminal: Arc::new(Mutex::new(None)),
            temporary: None,
            last_request: None,
        }
    }
}

/// A temporary agent's spend sink. Each response is charged once to every
/// creating ledger up to the first durable ancestor, and once to the
/// session's per-model spend.
pub(crate) struct TemporaryUsage {
    ledgers: Vec<UsageLedger>,
    manager: Weak<ManagerInner>,
}

impl TemporaryUsage {
    /// Whether this agent, or a temporary creator of it, works for a
    /// compaction.
    pub(crate) fn serves_compaction(&self) -> bool {
        self.ledgers
            .iter()
            .any(|ledger| matches!(ledger, UsageLedger::Compaction(_)))
    }

    /// Marks a response this agent is getting as owed to every creating run
    /// ledger until it is charged or abandoned.
    pub(crate) fn owe(&self) -> Vec<OwedCharge> {
        self.ledgers
            .iter()
            .filter_map(|ledger| match ledger {
                UsageLedger::Run(run) | UsageLedger::Compaction(run) => Some(run.owe()),
                UsageLedger::Agent(_) => None,
            })
            .collect()
    }

    pub(crate) fn journal(&self) -> Option<Arc<SessionJournal>> {
        self.manager
            .upgrade()
            .map(|manager| Arc::clone(&manager.journal))
    }

    pub(crate) fn charge(
        &self,
        model: &ModelId,
        usage: TokenUsage,
        cost: Option<f64>,
        list_cost: Option<f64>,
    ) {
        let Some(manager) = self.manager.upgrade() else {
            return;
        };
        for ledger in &self.ledgers {
            match ledger {
                UsageLedger::Run(run) | UsageLedger::Compaction(run) => {
                    run.add(usage, cost, list_cost)
                }
                UsageLedger::Agent(agent_id) => {
                    let actor = manager
                        .graph
                        .lock_unpoisoned()
                        .nodes
                        .get(agent_id)
                        .and_then(|node| node.actor.clone());
                    if let Some(actor) = actor {
                        actor.add_usage(usage);
                    }
                    if let Err(error) = manager.journal.record_agent_usage(*agent_id, usage, cost) {
                        warn!(%error, %agent_id, "temporary usage could not be journaled");
                    }
                }
            }
        }
        manager.journal.record_usage(model, usage, cost);
    }
}

struct CapturedNodeSnapshot {
    agent_id: AgentId,
    parent_id: Option<AgentId>,
    root_id: AgentId,
    depth: usize,
    children: Vec<AgentId>,
    graph_lifecycle: GraphLifecycle,
    residency: AgentResidency,
    actor: Option<AgentActorHandle>,
    metadata: AgentMetadata,
}

impl CapturedNodeSnapshot {
    fn snapshot(self) -> AgentNodeSnapshot {
        AgentNodeSnapshot {
            agent_id: self.agent_id,
            parent_id: self.parent_id,
            root_id: self.root_id,
            depth: self.depth,
            children: self.children,
            graph_lifecycle: self.graph_lifecycle,
            residency: self.residency,
            actor: self.actor.map(|actor| actor.snapshot()),
            metadata: self.metadata,
        }
    }
}

#[derive(Default)]
struct WatcherRegistry {
    tasks: HashMap<u64, smol::Task<()>>,
    reapable: HashSet<u64>,
}

struct GraphState {
    root_id: Option<AgentId>,
    nodes: HashMap<AgentId, Node>,
    active_turns: HashMap<(AgentId, TurnId), u64>,
    revision: u64,
    next_reservation: u64,
    shutting_down: bool,
    observers: Vec<(u64, flume::Sender<(AgentId, ActorEvent)>)>,
}

/// Reactivates a dormant agent through `ensure_resident_with` in the same manager.
pub trait AgentReactivator: Send + Sync {
    fn reactivate(
        &self,
        manager: AgentManagerHandle,
        agent_id: AgentId,
    ) -> BoxFuture<'static, Result<(), WakeError>>;
}

impl<F> AgentReactivator for F
where
    F: Fn(AgentManagerHandle, AgentId) -> BoxFuture<'static, Result<(), WakeError>> + Send + Sync,
{
    fn reactivate(
        &self,
        manager: AgentManagerHandle,
        agent_id: AgentId,
    ) -> BoxFuture<'static, Result<(), WakeError>> {
        self(manager, agent_id)
    }
}

pub(crate) struct ManagerInner {
    generation: u64,
    tool_attachments: AtomicBool,
    plugin_session: Mutex<Option<PluginSession>>,
    limits: AgentLimits,
    graph: WatchedMutex<GraphState>,
    pub(crate) inputs: Arc<InputWatchers>,
    pub(crate) journal: Arc<SessionJournal>,
    pub(crate) work: Arc<WorkLedger>,
    restored_delivery_work: DeliveryWork,
    result_store: Mutex<Option<Arc<OffloadStore>>>,
    reactivator: Mutex<Option<Arc<dyn AgentReactivator>>>,
    activation_completion: Arc<RwLock<()>>,
    cleanup_tasks: Mutex<Vec<RetainedTask>>,
    tool_completions: Mutex<Vec<(AgentId, RetainedTask)>>,
    tool_gate: Arc<ToolGate>,
    limiter: Arc<TurnLimiter>,
    /// Beside {limiter}, for temporary agents that no turn started.
    aside_limiter: Arc<TurnLimiter>,
    watchers: Mutex<WatcherRegistry>,
    next_watcher: AtomicU64,
    shutdown: AtomicBool,
    shutdown_started: Event,
    reaped: Event,
    #[cfg(debug_assertions)]
    checkpoints: Checkpoints<ManagerCheckpoint>,
}

#[derive(Clone)]
pub struct AgentManagerHandle(Arc<ManagerInner>);

#[derive(Clone)]
pub struct WeakAgentManagerHandle(Weak<ManagerInner>);

impl WeakAgentManagerHandle {
    pub fn upgrade(&self) -> Option<AgentManagerHandle> {
        self.0.upgrade().map(AgentManagerHandle)
    }

    /// How many handles are left, for tests that take the last one away.
    #[cfg(debug_assertions)]
    pub fn strong_count(&self) -> usize {
        self.0.strong_count()
    }
}

impl AgentManagerHandle {
    pub fn downgrade(&self) -> WeakAgentManagerHandle {
        WeakAgentManagerHandle(Arc::downgrade(&self.0))
    }
    pub fn new(limits: AgentLimits) -> Result<Self, ManagerError> {
        Self::new_with_journal(limits, Arc::new(SessionJournal::default()))
    }

    pub fn new_with_journal(
        limits: AgentLimits,
        journal: Arc<SessionJournal>,
    ) -> Result<Self, ManagerError> {
        if limits.max_concurrent_agent_turns == 0
            || limits.max_agent_depth == 0
            || limits.max_children_per_agent == 0
            || limits.max_active_agents == 0
            || limits.max_retained_agents == 0
        {
            return Err(ManagerError::InvalidLimits);
        }
        let inputs = Arc::new(InputWatchers::default());
        Ok(AgentManagerHandle(Arc::new(ManagerInner {
            generation: NEXT_MANAGER_GENERATION.fetch_add(1, Ordering::Relaxed),
            tool_attachments: AtomicBool::new(false),
            plugin_session: Mutex::new(None),
            limiter: Arc::new(TurnLimiter::new(limits.max_concurrent_agent_turns)),
            aside_limiter: Arc::new(TurnLimiter::new(MAX_TURNS_ASIDE)),
            limits,
            work: WorkLedger::new(limits),
            restored_delivery_work: Mutex::new(HashMap::new()),
            result_store: Mutex::new(None),
            reactivator: Mutex::new(None),
            activation_completion: Arc::new(RwLock::new(())),
            cleanup_tasks: Mutex::new(Vec::new()),
            tool_completions: Mutex::new(Vec::new()),
            tool_gate: Arc::default(),
            journal,
            watchers: Mutex::new(WatcherRegistry::default()),
            next_watcher: AtomicU64::new(1),
            graph: WatchedMutex::graph(
                GraphState {
                    root_id: None,
                    nodes: HashMap::new(),
                    active_turns: HashMap::new(),
                    revision: 0,
                    next_reservation: 1,
                    shutting_down: false,
                    observers: Vec::new(),
                },
                Arc::clone(&inputs),
            ),
            inputs,
            shutdown: AtomicBool::new(false),
            shutdown_started: Event::new(),
            reaped: Event::new(),
            #[cfg(debug_assertions)]
            checkpoints: Checkpoints::default(),
        })))
    }
}

impl AgentManagerHandle {
    /// Remembers the request {turn}'s agent just delivered, while the turn is
    /// still the active one.
    pub(crate) fn record_request(&self, turn: &CurrentManagedTurn, baseline: Arc<RequestBaseline>) {
        let mut graph = self.lock_graph();
        if graph.active_turns.get(&(turn.agent_id(), turn.turn_id())) == Some(&turn.token.nonce)
            && let Some(node) = graph.nodes.get_mut(&turn.agent_id())
        {
            node.last_request = Some(baseline);
        }
    }

    /// What a fork of the resident {agent_id} starts from: its history and
    /// the request its next turn would send, or its last request when that
    /// is still exactly what it would send. {live} includes a running turn,
    /// as `full_history`. A fork from the agent's own running {turn}
    /// assembles under it, so it sees the turn's attachments.
    pub async fn fork_seed(
        &self,
        agent_id: AgentId,
        live: bool,
        turn: Option<CurrentManagedTurn>,
    ) -> Result<ForkSeed, ActorError> {
        let actor = self
            .open_resident_actor(agent_id)?
            .ok_or_else(|| ActorError::InvalidConfig(FORK_SOURCE_NOT_RESIDENT.into()))?;
        let current = actor.assemble_request_inputs(turn).await?;
        Ok(self
            .seed_fork(agent_id, &actor.history_view(live), current)
            .await)
    }

    /// A fork of {agent_id} from a compaction's {history} snapshot and the
    /// {inputs} assembled for it, or the agent's next request without them.
    pub async fn fork_seed_from(
        &self,
        agent_id: AgentId,
        history: &HistorySnapshot,
        inputs: Option<RequestInputs>,
    ) -> Result<ForkSeed, ActorError> {
        let current = match inputs {
            Some(inputs) => inputs,
            None => {
                self.open_resident_actor(agent_id)?
                    .ok_or_else(|| ActorError::InvalidConfig(FORK_SOURCE_NOT_RESIDENT.into()))?
                    .assemble_request_inputs(None)
                    .await?
            }
        };
        Ok(self.seed_fork(agent_id, history, current).await)
    }

    async fn seed_fork(
        &self,
        agent_id: AgentId,
        history: &HistorySnapshot,
        current: RequestInputs,
    ) -> ForkSeed {
        let baseline = self
            .lock_graph()
            .nodes
            .get(&agent_id)
            .and_then(|node| node.last_request.clone());
        ForkSeed::new(history, current, baseline.as_deref()).await
    }

    pub fn is_temporary(&self, agent_id: AgentId) -> bool {
        self.lock_graph()
            .nodes
            .get(&agent_id)
            .is_some_and(|node| node.temporary.is_some())
    }

    pub fn is_live(&self, agent_id: AgentId) -> bool {
        let graph = self.lock_graph();
        graph.nodes.get(&agent_id).is_some_and(|node| {
            node.lifecycle == GraphLifecycle::Live
                && node.residency == AgentResidency::Resident
                && !node.detach_pending
        })
    }

    pub(crate) fn take_delivery_work(
        &self,
        parent: AgentId,
        source: AgentId,
        turn: TurnId,
    ) -> Vec<WorkReservation> {
        self.0
            .restored_delivery_work
            .lock_unpoisoned()
            .get(&(parent, source, turn))
            .cloned()
            .unwrap_or_default()
    }

    pub fn journal(&self) -> Arc<SessionJournal> {
        Arc::clone(&self.0.journal)
    }

    pub(crate) fn from_inner(inner: Arc<ManagerInner>) -> Self {
        Self(inner)
    }

    pub(crate) fn deliver_reserved_for(
        &self,
        parent_id: AgentId,
        delivery: Arc<ChildDelivery>,
        work: Vec<WorkReservation>,
        source_incarnation: Option<JournalIncarnation>,
    ) -> Result<(), DeliveryRejection> {
        let graph = self.lock_graph();
        if let Some(source) = &source_incarnation
            && graph
                .nodes
                .get(&source.agent)
                .is_some_and(|node| node.reservation != source.reservation || node.detach_pending)
        {
            return Err(DeliveryRejection::ParentUnavailable);
        }
        self.deliver_locked(&graph, parent_id, delivery, work, source_incarnation)
    }

    fn deliver_locked(
        &self,
        graph: &GraphState,
        parent_id: AgentId,
        delivery: Arc<ChildDelivery>,
        work: Vec<WorkReservation>,
        source_incarnation: Option<JournalIncarnation>,
    ) -> Result<(), DeliveryRejection> {
        let target = if let Some(node) = graph.nodes.get(&parent_id) {
            if node.revision_pending
                || (!graph.shutting_down
                    && matches!(
                        node.lifecycle,
                        GraphLifecycle::Closing
                            | GraphLifecycle::Closed
                            | GraphLifecycle::Retired
                            | GraphLifecycle::Removed
                    ))
            {
                return Err(DeliveryRejection::ParentClosed);
            }
            ((node.lifecycle == GraphLifecycle::Live && node.residency == AgentResidency::Resident
                || node.activation_finishing)
                && !node.detach_pending)
                .then_some(node.actor.as_ref())
                .flatten()
        } else {
            match self.0.journal.agent(parent_id) {
                Some(record) if record.lifecycle == StoredAgentLifecycle::Open => None,
                Some(_) => return Err(DeliveryRejection::ParentClosed),
                None => return Err(DeliveryRejection::ParentUnavailable),
            }
        };
        match target {
            Some(parent) => admit_delivery_bound(&parent.inner, delivery, work, source_incarnation),
            None => {
                let preview = delivery.preview(None);
                let bytes = preview
                    .input()
                    .preamble
                    .remove(0)
                    .first_text_content()
                    .map_or(0, str::len);
                let source_agent = delivery.result.outcome.agent_id();
                let turn = delivery.result.outcome.turn_id();
                if self.0.journal.queue_delivery_for(
                    parent_id,
                    delivery,
                    bytes,
                    &source_incarnation.into_iter().collect::<Vec<_>>(),
                )? {
                    self.retain_delivery_work(parent_id, source_agent, turn, work);
                }
                Ok(())
            }
        }
    }

    /// Final publication point for actual advertised bindings after all
    /// filters. An intervening cut removes the schema from this request.
    /// Records that {turn} advertised {owner}'s attachment: a fork advertises
    /// the attachments of the agent it was forked from.
    pub(crate) fn record_tool_exposure(
        &self,
        owner: AgentId,
        turn: &CurrentManagedTurn,
        name: &str,
        activation: &ToolActivation,
    ) -> bool {
        // Only the owner records exposure: another agent, such as a fork
        // that keeps the schema for its cache, sends it request-only, so it
        // never replaces the owner's exposure.
        let records = owner == turn.agent_id();
        self.with_tool_root(owner, |state| {
            if !state.tool_attachments.get(name).is_some_and(|current| {
                current.id == activation.id && current.matches(&activation.entry)
            }) {
                return false;
            }
            if let Some(mailbox) = state.tool_mailboxes.get_mut(name) {
                if !mailbox.accepts(activation.id)
                    || mailbox
                        .facts
                        .iter()
                        .any(|fact| !matches!(fact, ToolFact::Exposed { .. }))
                {
                    return false;
                }
                if records && let Some(scope) = mailbox.scope {
                    let turn = turn.turn_id();
                    if mailbox.last_exposure != Some((turn, scope)) {
                        mailbox.push(ToolFact::Exposed { turn, scope });
                        mailbox.last_exposure = Some((turn, scope));
                    }
                }
                !mailbox.faulted
            } else {
                true
            }
        })
        .unwrap_or(false)
    }

    pub(crate) fn retain_delivery_work(
        &self,
        parent: AgentId,
        source: AgentId,
        turn: TurnId,
        work: Vec<WorkReservation>,
    ) {
        if !work.is_empty() {
            self.0
                .restored_delivery_work
                .lock_unpoisoned()
                .entry((parent, source, turn))
                .or_default()
                .extend(work);
        }
    }

    pub fn transcript_key_in_use(&self, transcript_key: &str) -> bool {
        self.transcript_key_in_use_locked(&self.lock_graph(), transcript_key, None)
    }

    fn transcript_key_in_use_locked(
        &self,
        graph: &GraphState,
        transcript_key: &str,
        except: Option<AgentId>,
    ) -> bool {
        graph.nodes.iter().any(|(id, node)| {
            Some(*id) != except && node.metadata.transcript_key.as_deref() == Some(transcript_key)
        }) || self.0.journal.transcript_key_in_use(transcript_key, except)
    }

    pub fn same_manager(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn validate_live_ref(&self, agent: &AgentRef) -> Result<(), ManagerError> {
        if !self.same_manager(&agent.manager) {
            return Err(ManagerError::WrongManager);
        }
        let graph = self.lock_graph();
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        let Some(node) = graph.nodes.get(&agent.agent_id) else {
            return Err(if agent.terminal.lock_unpoisoned().is_some() {
                ManagerError::NonLiveAgent(agent.agent_id)
            } else {
                ManagerError::UnknownAgent(agent.agent_id)
            });
        };
        if node.lifecycle != GraphLifecycle::Live
            || node.detach_pending
            || node
                .actor
                .as_ref()
                .is_none_or(|actor| actor.lifecycle() != ActorLifecycle::Open)
        {
            return Err(ManagerError::NonLiveAgent(agent.agent_id));
        }
        Ok(())
    }

    /// The whole history of a resident agent, or its checkpoint when dormant.
    /// See [`AgentActorHandle::full_history`] for `live`.
    pub fn full_history(&self, agent_id: AgentId, live: bool) -> Result<Vec<Message>, ActorError> {
        if let Some(actor) = self.open_resident_actor(agent_id)? {
            return Ok(actor.full_history(live));
        }
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ActorError::InvalidConfig)?;
        let history = snapshot
            .histories
            .get(&agent_id)
            .ok_or_else(|| ActorError::InvalidConfig(HISTORY_UNAVAILABLE.into()))?;
        Ok(history.messages.as_ref().clone())
    }

    /// The turn whose last request [`crate::SubmitWhen::Resend`] would send
    /// again now, as its checkpoint has it when the agent is dormant.
    pub fn resendable_turn(&self, agent_id: AgentId) -> Option<TurnId> {
        if let Some(actor) = self.open_resident_actor(agent_id).ok()? {
            return actor.resendable_turn();
        }
        if self.lock_graph().nodes.get(&agent_id)?.lifecycle != GraphLifecycle::Dormant {
            return None;
        }
        let snapshot = self.0.journal.checkpoint_snapshot().ok()?;
        let reduced = snapshot.reduced().ok()?;
        let (turn, result) = reduced.last_run(agent_id)?;
        let end = result.outcome.request_end?;
        let history = snapshot.histories.get(&agent_id)?;
        history.ids.contains(&end).then_some(*turn)
    }

    fn open_resident_actor(
        &self,
        agent_id: AgentId,
    ) -> Result<Option<AgentActorHandle>, ActorError> {
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or_else(|| ActorError::InvalidConfig(UNKNOWN_AGENT.into()))?;
        Ok((node.lifecycle == GraphLifecycle::Live
            && node.residency == AgentResidency::Resident
            && !node.detach_pending)
            .then(|| node.actor.clone())
            .flatten())
    }

    /// Resolves a retained ticket without granting live mutation authority.
    pub fn transcript(
        &self,
        agent_id: AgentId,
        request: TranscriptRequest,
    ) -> Result<TranscriptSnapshot, ActorError> {
        if let Some(actor) = self.open_resident_actor(agent_id)? {
            return actor.transcript(request);
        }
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ActorError::InvalidConfig)?;
        let history = snapshot
            .histories
            .get(&agent_id)
            .ok_or_else(|| ActorError::InvalidConfig("agent transcript is unavailable".into()))?;
        if let Some(turn) = request.through_turn {
            let view = snapshot
                .fold()
                .map_err(|error| ActorError::InvalidConfig(error.to_string()))?;
            return Err(
                if view
                    .scopes
                    .get(&Some(agent_id))
                    .is_some_and(|scope| scope.results.iter().any(|(id, _)| *id == turn))
                {
                    ActorError::UnavailableTurnHistory(turn)
                } else {
                    ActorError::UnknownTurn(turn)
                },
            );
        }
        crate::actor::transcript_snapshot(history, &request)
    }

    pub fn bind_result_store(&self, store: Arc<OffloadStore>) -> Result<(), ManagerError> {
        let mut current = self.0.result_store.lock_unpoisoned();
        if current
            .as_ref()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &store))
        {
            return Err(ManagerError::InvalidGraph(
                "result store is already bound".into(),
            ));
        }
        *current = Some(store);
        Ok(())
    }

    fn resolve_result_payload(&self, reference: &StoredOffloadRef) -> io::Result<Vec<u8>> {
        if Some(reference.session) != self.0.journal.session_id() {
            return Err(IoError::new(
                ErrorKind::PermissionDenied,
                "stored result belongs to another session",
            ));
        }
        let store = self
            .0
            .result_store
            .lock_unpoisoned()
            .clone()
            .ok_or_else(|| {
                IoError::new(
                    ErrorKind::NotFound,
                    "owning session result store is not bound",
                )
            })?;
        let name = reference.path.to_str().ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                "stored result artifact name is not UTF-8",
            )
        })?;
        store.read(name, reference.bytes)
    }

    /// Select an observable turn without starting the agent. Restored admissions
    /// take precedence over older terminal results.
    pub fn observe_retained_turn(
        &self,
        agent: &AgentRef,
        turn: Option<TurnId>,
        resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<Option<RetainedTurn>, ManagerError> {
        if !self.same_manager(&agent.manager) {
            return Err(ManagerError::WrongManager);
        }
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent.agent_id)
            .ok_or(ManagerError::UnknownAgent(agent.agent_id))?;
        if let Some(actor) = &node.actor
            && node.residency != AgentResidency::Activating
        {
            match turn {
                None => return Ok(actor.latest_ticket().map(RetainedTurn::Ticket)),
                Some(turn) => {
                    if let Some(ticket) = actor.turn_ticket(turn) {
                        return Ok(Some(RetainedTurn::Ticket(ticket)));
                    }
                }
            }
        }
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        let scope = view.scopes.get(&Some(agent.agent_id));
        if !graph.shutting_down
            && node.lifecycle == GraphLifecycle::Dormant
            && let Some(scope) = scope
        {
            let admitted = match turn {
                Some(turn) => scope.admitted.contains_key(&turn).then_some(turn),
                None => scope.admitted.last_key_value().map(|(turn, _)| *turn),
            };
            if let Some(turn) = admitted {
                return Ok(Some(RetainedTurn::Restoring(turn)));
            }
        }
        let stored = turn.or_else(|| scope?.last_known_turn());
        drop(graph);
        stored
            .map(|turn| self.stored_turn_ticket(agent.agent_id, turn, &view, resolve))
            .transpose()
            .map(|ticket| ticket.map(RetainedTurn::Ticket))
    }

    /// Resolve a restored admission after activation or recovery failure.
    pub async fn wait_for_restored_turn(
        &self,
        agent: &AgentRef,
        turn: TurnId,
        mut resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<TurnTicket, ManagerError> {
        loop {
            let changed = self.0.reaped.listen();
            let converted = self.0.journal.listen_for_progress();
            match self.observe_retained_turn(agent, Some(turn), &mut resolve)? {
                Some(RetainedTurn::Ticket(ticket)) => return Ok(ticket),
                Some(RetainedTurn::Restoring(_)) => {
                    futures_lite::future::or(changed, converted).await
                }
                None => {
                    return Err(ManagerError::TurnResultUnavailable {
                        agent_id: agent.agent_id,
                        turn_id: turn,
                    });
                }
            }
        }
    }

    pub fn retained_turn_ticket(
        &self,
        agent: &AgentRef,
        turn_id: TurnId,
    ) -> Result<crate::TurnTicket, ManagerError> {
        self.retained_turn_ticket_inner(agent, turn_id, |reference| {
            self.resolve_result_payload(reference)
        })
    }

    fn retained_turn_ticket_inner(
        &self,
        agent: &AgentRef,
        turn_id: TurnId,
        resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<crate::TurnTicket, ManagerError> {
        if !self.same_manager(&agent.manager) {
            return Err(ManagerError::WrongManager);
        }
        let actor = {
            let graph = self.lock_graph();
            let node = graph
                .nodes
                .get(&agent.agent_id)
                .ok_or(ManagerError::UnknownAgent(agent.agent_id))?;
            node.actor.clone()
        };
        if let Some(ticket) = actor.and_then(|actor| actor.turn_ticket(turn_id)) {
            return Ok(ticket);
        }
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        self.stored_turn_ticket(agent.agent_id, turn_id, &view, resolve)
    }

    fn stored_turn_ticket(
        &self,
        agent_id: AgentId,
        turn_id: TurnId,
        view: &SessionStateView,
        mut resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<TurnTicket, ManagerError> {
        let stored = view
            .scopes
            .get(&Some(agent_id))
            .and_then(|scope| scope.results.iter().find(|(turn, _)| *turn == turn_id))
            .map(|(_, result)| result.clone())
            .ok_or(ManagerError::TurnResultUnavailable { agent_id, turn_id })?;
        let owning_session = self.0.journal.session_id();
        let result = crate::actor::TurnResult::from_stored(stored, |reference| {
            if Some(reference.session) != owning_session {
                return Err(IoError::new(
                    ErrorKind::PermissionDenied,
                    "stored result belongs to another session",
                ));
            }
            resolve(reference)
        })
        .map_err(|_| ManagerError::TurnResultUnavailable { agent_id, turn_id })?;
        Ok(crate::TurnTicket::from_result(result))
    }

    /// A reference to {agent_id} that grants nothing until validated, for
    /// naming an agent that may already have left the graph.
    pub fn reference(&self, agent_id: AgentId) -> AgentRef {
        let terminal = self
            .lock_graph()
            .nodes
            .get(&agent_id)
            .map(|node| node.terminal.clone())
            .unwrap_or_default();
        AgentRef {
            manager: self.clone(),
            agent_id,
            terminal,
        }
    }

    pub fn lookup(&self, agent_id: AgentId) -> Result<AgentRef, ManagerError> {
        let terminal = self
            .lock_graph()
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?
            .terminal
            .clone();
        let agent = AgentRef {
            manager: self.clone(),
            agent_id,
            terminal,
        };
        Ok(agent)
    }

    pub fn root(&self) -> Result<AgentRef, ManagerError> {
        self.lookup(self.root_id()?)
    }

    /// Every event of every actor in this graph, actors committed later
    /// included, tagged with the agent that emitted it, or `None` when
    /// {subscriber} already listens. Holds the manager weakly, so it ends
    /// once the graph is dropped.
    pub fn subscribe_events(&self, subscriber: u64) -> Option<GraphEvents> {
        let mut graph = self.lock_graph();
        graph
            .observers
            .retain(|(_, sender)| !sender.is_disconnected());
        if graph.observers.iter().any(|(key, _)| *key == subscriber) {
            return None;
        }
        let (sender, events) = flume::unbounded();
        // A spawn attaches observers at commit, while its publication still
        // keeps the node from being resident; only an activation attaches
        // them later, once it makes the node resident.
        for actor in graph
            .nodes
            .values()
            .filter(|node| node.activation.is_none() && node.temporary.is_none())
            .filter_map(|node| node.actor.as_ref())
        {
            actor.attach_graph_observer(sender.clone());
        }
        graph.observers.push((subscriber, sender));
        Some(GraphEvents {
            manager: Arc::downgrade(&self.0),
            events,
        })
    }

    /// Durable agents only; temporary agents stay out of every listing.
    pub fn list(&self) -> Vec<AgentRef> {
        let ids = self
            .lock_graph()
            .nodes
            .iter()
            .filter(|(_, node)| node.temporary.is_none())
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        ids.into_iter()
            .filter_map(|id| self.lookup(id).ok())
            .collect()
    }

    /// Waits for work and child results to settle, excluding work held until
    /// new input arrives. Rechecks if an actor drains mid-pass, since it may
    /// have handed work to an actor already checked.
    pub async fn wait_settled(&self) {
        let actors = || {
            self.list()
                .into_iter()
                .filter_map(|agent| agent.actor().ok())
                .collect()
        };
        self.wait_until(actors, AgentActorHandle::is_settled).await;
    }

    /// Also waits for background calls and the turns their results start,
    /// those of temporary agents included. Once no agent has run a turn for
    /// {limit}, it interrupts the calls left and returns them.
    pub async fn wait_finished(&self, limit: Option<Duration>) -> Vec<StoredCall> {
        let finished = || {
            self.wait_until(
                || self.actors(),
                |actor| !actor.has_moved_calls() && actor.is_settled(),
            )
        };
        let idle = async {
            match limit {
                Some(limit) => self.idle_for(limit).await,
                None => std::future::pending().await,
            }
        };
        let timed_out = futures_lite::future::or(
            async {
                finished().await;
                false
            },
            async {
                idle.await;
                true
            },
        )
        .await;
        if !timed_out {
            return Vec::new();
        }
        let calls = self.interrupt_background_calls();
        finished().await;
        calls
    }

    /// Returns once no agent has run a turn for {limit}, background calls
    /// aside. Each turn that ends starts the clock again.
    async fn idle_for(&self, limit: Duration) {
        loop {
            self.wait_until(|| self.actors(), AgentActorHandle::is_settled)
                .await;
            let mut drained = listen_drained(&self.actors());
            let elapsed = futures_lite::future::or(
                async {
                    smol::Timer::after(limit).await;
                    true
                },
                async {
                    any_drained(&mut drained).await;
                    false
                },
            )
            .await;
            if elapsed && self.actors().iter().all(AgentActorHandle::is_settled) {
                return;
            }
        }
    }

    async fn wait_until(
        &self,
        actors: impl Fn() -> Vec<AgentActorHandle>,
        settled: impl Fn(&AgentActorHandle) -> bool,
    ) {
        loop {
            let actors = actors();
            let mut drained = listen_drained(&actors);
            if actors.iter().all(&settled) {
                let mut changed = false;
                for listener in &mut drained {
                    changed |= futures_lite::future::poll_once(listener).await.is_some();
                }
                if !changed {
                    return;
                }
                continue;
            }
            any_drained(&mut drained).await;
        }
    }

    pub fn limits(&self) -> AgentLimits {
        self.0.limits
    }

    pub fn generation(&self) -> u64 {
        self.0.generation
    }

    pub fn root_id(&self) -> Result<AgentId, ManagerError> {
        self.lock_graph().root_id.ok_or(ManagerError::MissingRoot)
    }

    /// Removed nodes have no runner resources remaining.
    pub fn runner_finished(&self, agent_id: AgentId) -> Result<bool, ManagerError> {
        let mut graph = self.lock_graph();
        Self::reclaim_finished_closings(&mut graph, &self.0.journal, &self.0.work);
        Ok(graph.nodes.get(&agent_id).is_none_or(|node| {
            !node.reservation_pending && !node.revision_pending && node.task.is_none()
        }))
    }

    pub fn actor_for_incarnation(
        &self,
        incarnation: &AgentIncarnation,
    ) -> Result<AgentActorHandle, ManagerError> {
        if incarnation.manager_generation != self.generation() {
            return Err(ManagerError::WrongManager);
        }
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&incarnation.agent_id)
            .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
        if node.reservation != incarnation.reservation
            || node.lifecycle != GraphLifecycle::Live
            || node.residency != AgentResidency::Resident
            || node.detach_pending
        {
            return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
        }
        node.actor
            .clone()
            .ok_or(ManagerError::NonLiveAgent(incarnation.agent_id))
    }

    pub(crate) fn actor_for_ticket(
        &self,
        ticket: &TurnTicket,
    ) -> Result<AgentActorHandle, ManagerError> {
        self.lock_graph()
            .nodes
            .values()
            .filter_map(|node| node.actor.as_ref())
            .find(|actor| actor.owns_ticket(ticket))
            .cloned()
            .ok_or(ManagerError::WrongManager)
    }

    pub fn actor(&self, agent_id: AgentId) -> Result<AgentActorHandle, ManagerError> {
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if node.lifecycle != GraphLifecycle::Live || node.detach_pending {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        node.actor
            .clone()
            .ok_or(ManagerError::NonLiveAgent(agent_id))
    }

    pub fn effective_config(
        &self,
        agent_id: AgentId,
    ) -> Result<Option<Arc<crate::actor::EffectiveAgentConfig>>, ManagerError> {
        Ok(self.actor(agent_id)?.effective_config())
    }

    pub fn node(&self, agent_id: AgentId) -> Result<AgentNodeSnapshot, ManagerError> {
        let node = {
            let graph = self.lock_graph();
            let node = graph
                .nodes
                .get(&agent_id)
                .ok_or(ManagerError::UnknownAgent(agent_id))?;
            Self::capture_node_snapshot(agent_id, node)
        };
        Ok(node.snapshot())
    }

    /// Tells which agents to look at again with [`Self::input_state`].
    pub fn watch_inputs(&self) -> InputWatch {
        self.0.inputs.watch()
    }

    /// Every agent of the graph, temporary ones included.
    pub fn lifecycles(&self) -> HashMap<AgentId, GraphLifecycle> {
        self.lock_graph()
            .nodes
            .iter()
            .map(|(id, node)| (*id, node.lifecycle))
            .collect()
    }

    /// `None` once the agent left the graph.
    pub fn input_state(&self, agent_id: AgentId) -> Option<AgentInputState> {
        let (lifecycle, actor, open, reservation) = {
            let graph = self.lock_graph();
            let node = graph.nodes.get(&agent_id)?;
            let live = node.lifecycle == GraphLifecycle::Live && !node.detach_pending;
            let actor = node.actor.clone().filter(|_| live);
            let open = !graph.shutting_down
                && actor
                    .as_ref()
                    .is_some_and(|actor| actor.lifecycle() == ActorLifecycle::Open);
            (node.lifecycle, actor, open, node.reservation)
        };
        Some(AgentInputState {
            lifecycle,
            incarnation: open.then(|| AgentIncarnation {
                agent_id,
                manager_generation: self.generation(),
                reservation,
            }),
            actor: actor.map(|actor| actor.input()),
        })
    }

    pub fn snapshot(&self) -> Vec<AgentNodeSnapshot> {
        let nodes = {
            let graph = self.lock_graph();
            graph
                .nodes
                .iter()
                .filter(|(_, node)| node.temporary.is_none())
                .map(|(&id, node)| Self::capture_node_snapshot(id, node))
                .collect::<Vec<_>>()
        };
        let mut nodes = nodes
            .into_iter()
            .map(CapturedNodeSnapshot::snapshot)
            .collect::<Vec<_>>();
        nodes.sort_by_key(|node| (node.depth, node.agent_id.to_string()));
        nodes
    }

    /// The durable descendants of {parent}; temporary agents stay hidden.
    pub(crate) fn descendant_snapshots(&self, parent: AgentId) -> Vec<AgentNodeSnapshot> {
        let nodes = {
            let graph = self.lock_graph();
            Self::subtree_ids(&graph, parent)
                .into_iter()
                .skip(1)
                .filter_map(|id| {
                    graph
                        .nodes
                        .get(&id)
                        .filter(|node| node.temporary.is_none())
                        .map(|node| Self::capture_node_snapshot(id, node))
                })
                .collect::<Vec<_>>()
        };
        let mut nodes = nodes
            .into_iter()
            .map(CapturedNodeSnapshot::snapshot)
            .collect::<Vec<_>>();
        nodes.sort_by_key(|node| (node.depth, node.agent_id.to_string()));
        nodes
    }

    fn next_reservation(graph: &mut GraphState) -> u64 {
        let value = graph.next_reservation;
        graph.next_reservation += 1;
        value
    }

    fn lock_graph(&self) -> WatchedGuard<'_, GraphState> {
        self.0.graph.lock_unpoisoned()
    }
}

fn listen_drained(actors: &[AgentActorHandle]) -> Vec<EventListener> {
    actors
        .iter()
        .map(|actor| actor.inner.drained.listen())
        .collect()
}

async fn any_drained(drained: &mut [EventListener]) {
    std::future::poll_fn(|context| {
        if drained
            .iter_mut()
            .any(|listener| Pin::new(listener).poll(context).is_ready())
        {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}
