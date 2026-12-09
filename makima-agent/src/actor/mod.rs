//! Single-actor turn scheduler.
//!
//! One persistent actor owns a stable [`AgentId`], the [`History`], and a
//! lock-backed FIFO deque of work. It admits turns with an immediately
//! allocated [`TurnId`] ([`AgentActorHandle::admit_turn`] returns a
//! [`TurnTicket`] whose async wait is exact and cannot strand), runs them
//! strictly in order through an [`ActorBackend`], and retains the terminal
//! [`TurnOutcome`] of every admitted turn for lookup and exact waiting.
//!
//! Ordinary submissions share an eligible open turn or reserve a successor.
//! Exact admissions always reserve a separate turn. Controls and compaction
//! have no turn identity. Removed queued turns receive a terminal outcome.

mod actor_error;
mod config;
pub use config::{
    ConfigChange, ConfigCommit, ConfigPatch, ModeCeiling, PreparedModel, rediscovered_model,
};
pub(crate) mod delivery;
pub use delivery::{
    ChildDelivery, DeliveryEvent, DeliveryRejection, DeliveryStatus, MAX_DELIVERY_BATCH,
    MAX_DELIVERY_BATCH_BYTES, MAX_DELIVERY_PREVIEW_BYTES, MAX_PENDING_DELIVERIES,
    MAX_PENDING_PREVIEW_BYTES,
};
mod inbox;
pub use inbox::{MAX_PENDING_INSTRUCTION_BYTES, MAX_PENDING_INSTRUCTIONS, TurnInbox};
mod idle;
pub(crate) mod persistence;
use idle::IdleReservation;
pub use idle::{ActorIdleGuard, ActorSourceSnapshot};
use makima_domain::LockExt;
pub use persistence::{StoredTurnProgress, TurnResultStorageError};
mod prepared;
pub(crate) use prepared::ConfigPublicationGuard;
pub use prepared::{
    PreparedCommit, PreparedFinalization, PreparedOperationTicket, PreparedPublication,
    PreparedTransaction, PreparedTransactionSnapshot, PreparedTurn,
};
mod queue;
mod runner;
mod tickets;
mod transcript;
pub(crate) use transcript::transcript_snapshot;
pub use transcript::{TranscriptRequest, TranscriptSnapshot};
mod context;
mod types;
pub use context::AgentContextSnapshot;
mod history_edit;
mod tool_lifecycle;
pub use history_edit::{HistoryChange, HistoryEditWork};
pub(crate) use tool_lifecycle::ToolMailbox;
pub use tool_lifecycle::{ToolFact, ToolIdleFence, ToolLifecycleTrigger, ToolTransition};

#[cfg(test)]
mod tests;

pub use actor_error::ActorError;
pub use inbox::{PendingQueueEntry, PendingSubmission, SubmissionId};
pub use queue::{ActorQueue, InterruptQueue, QueueProjection};
pub use tickets::{
    CompactionHandle, TurnOrigin, TurnOutput, TurnProvenance, TurnResult, TurnTicket,
};

const TERMINAL_CHECKPOINT_PANICKED: &str = "terminal checkpoint callback panicked";
const ADMISSION_PREPARATION_PANICKED: &str = "admission preparation panicked";
const REQUEST_ASSEMBLY_UNSUPPORTED: &str = "this agent cannot assemble a request outside a turn";
const REQUEST_ASSEMBLY_NO_POLICY: &str =
    "this agent has no committed configuration to assemble under";

#[cfg(any(test, feature = "test-util"))]
const QUIESCENCE_BARRIER_ROUNDS: usize = 128;

#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorRuntimeProbe {
    pub operations: usize,
    pub queued: usize,
    pub deliveries: usize,
    pub pending_publications: usize,
    pub retained_results: usize,
    pub processing: bool,
}

#[cfg(any(test, feature = "test-util"))]
impl ActorRuntimeProbe {
    pub fn is_quiescent(&self) -> bool {
        self.operations == 0
            && self.queued == 0
            && self.deliveries == 0
            && self.pending_publications == 0
            && !self.processing
    }
}

#[cfg(any(test, feature = "test-util"))]
pub async fn graph_quiescence_barrier(
    actors: &[AgentActorHandle],
) -> Result<Vec<ActorRuntimeProbe>, ActorError> {
    let mut previous = None;
    for _ in 0..QUIESCENCE_BARRIER_ROUNDS {
        let mut probes = Vec::with_capacity(actors.len());
        for actor in actors {
            probes.push(actor.runtime_barrier().await?);
        }
        if probes.iter().all(ActorRuntimeProbe::is_quiescent) && previous.as_ref() == Some(&probes)
        {
            return Ok(probes);
        }
        previous = Some(probes);
        smol::future::yield_now().await;
    }
    Err(ActorError::Busy)
}

/// Sees each committed config in commit order, under the actor lock, so it
/// must not take that lock. Returning false stops it.
pub(crate) type ConfigFollower = Box<dyn FnMut(&EffectiveAgentConfig) -> bool + Send>;

pub type AdmissionPolicyConstraint =
    Arc<dyn Fn(&EffectiveAgentConfig) -> Result<(), String> + Send + Sync>;

#[derive(Clone, Default)]
pub struct TurnAdmissionOptions {
    pub idle_only: bool,
    pub existing_only: bool,
    pub after_turn: Option<TurnId>,
    pub tool_fence: Option<ToolIdleFence>,
    pub provenance: TurnProvenance,
    pub policy_constraint: Option<AdmissionPolicyConstraint>,
    pub already_displayed: bool,
    pub mcp_startup_notice: Option<usize>,
    /// The presentation the frontend already associates with this submission.
    /// When set, admission uses it verbatim instead of allocating one, because
    /// the app has already drawn (or will draw) the bubble under that id.
    pub displayed_presentation: Option<u64>,
}

#[derive(Clone)]
pub enum ActorEvent {
    Start {
        agent_id: AgentId,
        turn_id: TurnId,
        provenance: TurnProvenance,
        config: Option<ConfigCommit>,
    },
    End(TurnResult),
    SubmissionConsumed(PendingSubmission),
    Delivery(DeliveryEvent),
    DeliveryContinuationFailed {
        parent_turn_id: TurnId,
        reason: Option<TurnCancellationReason>,
    },
    Idle {
        agent_id: AgentId,
        /// The work that settled last, or `None` when the actor went idle
        /// without running any.
        settled: Option<ActorWorkIdentity>,
    },
    Config(ConfigCommit),
    /// A compaction settled, idle or inside a turn. Emitted once per compaction.
    CompactionDone {
        status: CompactionStatus,
        context_size: Option<u32>,
        error: Option<String>,
    },
    Close {
        agent_id: AgentId,
        lifecycle: ActorLifecycle,
    },
}

pub use crate::agent::compaction::CompactionStatus;

pub(crate) use types::ManagedTurnAdmission;

/// Settles the compactions a turn runs, through the actor that admitted it.
#[derive(Clone)]
pub struct CompactionSettler {
    inner: Arc<ActorInner>,
    settlements: CompactSettlements,
}

impl CompactionSettler {
    /// Settles {op} (or an anonymous compaction), charging its spend to the
    /// turn's {ledger} and reporting on the turn's {events}. A queued
    /// request is reported only once its settlement is on disk, unless
    /// suspension {interrupted} it before the user cancelled it. Returns the outcome reported, which the
    /// turn goes on with.
    pub async fn settle(
        &self,
        op: Option<MakimaId>,
        mut report: CompactionReport,
        interrupted: bool,
        events: &EventSender,
        ledger: &RunLedger,
    ) -> CompactionOutcome {
        if let Some(op) = op {
            // Cancelling the request itself takes it off the turn first.
            let user_cancelled = self
                .inner
                .state
                .lock_unpoisoned()
                .extracted_compaction
                .as_ref()
                .is_none_or(|extracted| extracted.journal_id != op);
            persist_compact_settlement(
                &self.inner,
                &self.settlements,
                op,
                &mut report,
                interrupted && !user_cancelled,
            )
            .await;
        }
        let outcome = report.outcome.clone();
        self.inner.state.lock_unpoisoned().settle_compaction(
            &self.inner,
            op,
            report,
            Some(events),
            Some(ledger),
        );
        outcome
    }
}

/// Waits until the journal has the settlement of the queued compact {op} on
/// disk, so a result reported afterwards never runs again after a crash: the
/// replacement's commit when one settled it, otherwise a `CompactSettled`
/// recorded here. Only a request suspension {interrupted} records nothing,
/// so it runs again after restart. A settlement that cannot be saved makes
/// {report} a failure. Returns whether {op} was still pending.
pub(crate) async fn persist_compact_settlement(
    inner: &ActorInner,
    settlements: &CompactSettlements,
    op: MakimaId,
    report: &mut CompactionReport,
    interrupted: bool,
) -> bool {
    let pending = {
        let mut settlements = settlements.lock_unpoisoned();
        settlements
            .iter()
            .position(|(id, _)| *id == op)
            .map(|index| settlements.remove(index))
    };
    let recorded = match pending {
        Some(_) if interrupted => Ok(()),
        Some((id, generation)) => inner
            .record_compacts_settled(generation, [id])
            .map_err(|error| error.to_string()),
        None => Ok(()),
    };
    let saved = match (recorded, &inner.journal) {
        (Ok(()), Some(journal)) if journal.has_writer() => journal.flush().await,
        (recorded, _) => recorded,
    };
    if let Err(error) = saved {
        tracing::warn!(%error, agent_id = %inner.agent_id, "compact settlement could not be persisted");
        report.outcome = report.outcome.clone().unsaved(&error);
    }
    pending.is_some()
}
pub use types::{
    ActorBackend, ActorLifecycle, ActorSnapshot, ActorStatus, AdmissionPreparation, BackendResult,
    CompletionPolicy, ControlWork, EffectiveAgentConfig, PreparedReadiness, TerminalCheckpoint,
    TerminalCheckpointSnapshot, TurnAdmission, TurnContext, WorkKind,
};

use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Deref;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, Weak};

use async_lock::RwLockReadGuardArc;
use event_listener::Event;
use futures_lite::FutureExt;

use makima_providers::{Message, TokenUsage};
use tracing::info;

use crate::agent::CompactSettlements;
use crate::agent::compaction::{CompactionOutcome, CompactionReport};
use crate::agent::isolated_turn::{IsolatedPrompt, IsolatedSnapshot, IsolatedTurnError};
use crate::agent::request_inputs::{RequestAssembler, RequestAssembly, RequestInputs};
use crate::agent::{TurnAdmissionSnapshot, resolve_prompt_inputs};
use crate::cancel::{CancelToken, PublicationGuard, ReasonedCancelToken, ReasonedCancelTrigger};
use crate::context::ContextPolicy;
use crate::journal::{
    JournalChange, JournalCommit, JournalError, JournalIncarnation, SessionJournal, TerminalGuard,
};
use crate::manager::WorkReservation;
use crate::state::StateAccess;
use crate::tools::ToolActivation;
use crate::tools::offload::OffloadStore;
use crate::types::{
    ActorWorkIdentity, ActorWorkKind, AgentEvent, AgentId, EventSender, RunLedger,
    TurnCancellationReason, TurnId, TurnOutcome,
};
use crate::{
    AgentInput, AgentMode, CancelTrigger, CurrentManagedTurn, History, HistorySnapshot, ModeDef,
    RunSettings, SharedMessages,
};
use makima_storage::conversation::ConversationState;
use makima_storage::id::MakimaId;
use makima_storage::session_state::{
    ContextMeasurement, MAX_STORED_TURN_RESULTS, StateChange, StoredJoinedInput,
};

/// One scheduler operation. Every admitted turn settles into one outcome;
/// controls and compaction do not produce turn outcomes.
pub enum ActorWork {
    Turn(Box<TurnAdmission>),
    HistoryEdit(HistoryEditWork),
    Control(ControlWork),
    Compact {
        operation_id: u64,
        run_id: u64,
        instructions: Option<String>,
        generation: u64,
        policy: Option<Arc<EffectiveAgentConfig>>,
        work: ActorWorkIdentity,
        journal_id: MakimaId,
    },
}

impl ActorWork {
    fn compact_journal_id(&self) -> Option<MakimaId> {
        match self {
            Self::Compact { journal_id, .. } => Some(*journal_id),
            _ => None,
        }
    }

    /// The settlement identity for work that retires no turn. Turns record
    /// theirs when the outcome is finalized.
    pub(crate) fn identity(&self) -> Option<ActorWorkIdentity> {
        match self {
            Self::Control(control) => Some(control.work),
            Self::Compact { work, .. } => Some(*work),
            Self::Turn(_) | Self::HistoryEdit(_) => None,
        }
    }
    /// Every correlation targeted cancels can match this work by. Compacts
    /// re-derive theirs from the run id (see [`run_correlation`]), so they
    /// match cancels like run work but never retire precancel marks; see
    /// `ActorState::retire_superseded_precancels`.
    fn correlations(&self) -> Vec<String> {
        match self {
            Self::Turn(admission) => vec![admission.correlation.clone()],
            Self::HistoryEdit(_) => Vec::new(),
            Self::Control(control) => vec![control.correlation.clone()],
            Self::Compact { run_id, .. } => vec![run_correlation(*run_id)],
        }
    }
}

/// The mutable half of an actor, shared with every clone of the handle.
pub(crate) struct ActorInner {
    pub(crate) agent_id: AgentId,
    pub(crate) identity: Arc<()>,
    #[cfg(any(test, feature = "test-util"))]
    runtime_probes: Mutex<Vec<flume::Sender<ActorRuntimeProbe>>>,
    pub(crate) state: Mutex<ActorState>,
    pub(crate) policy_changed: Event,
    /// Notified each time the runner has run out of work.
    pub(crate) drained: Event,
    pub(crate) config_waiters: Mutex<VecDeque<Arc<()>>>,
    pub(crate) queue: Arc<ActorQueue>,
    pub(crate) outcomes: Mutex<HashMap<TurnId, TurnOutcome>>,
    pub(crate) tickets: Mutex<HashMap<TurnId, TurnTicket>>,
    retained_tickets: Mutex<HashMap<TurnId, TurnTicket>>,
    latest_admitted: Mutex<Option<TurnId>>,
    history: SharedMessages,
    isolated_prompt: Option<IsolatedPrompt>,
    coverage: Mutex<HashMap<TurnId, Option<(u64, usize)>>>,
    pub(crate) managed_admission: Option<ManagedTurnAdmission>,
    pub(crate) journal: Option<Arc<SessionJournal>>,
    pub(crate) journal_incarnation: Option<JournalIncarnation>,
    terminal_checkpoint: Option<TerminalCheckpoint>,
    persist_turn_results: bool,
    hold_input_after_failure: bool,
    mode_ceiling: Option<config::ModeCeiling>,
    pub(crate) completion_policy: types::CompletionPolicy,
    offload: Option<Arc<OffloadStore>>,
    admission_preparation: Option<AdmissionPreparation>,
    request_assembler: Option<RequestAssembler>,
    prepared_readiness: Option<PreparedReadiness>,
    context_event_sender: Option<EventSender>,
    /// The provider measurement of the last turn whose final reply ended the
    /// history, handed to the next turn's check before it takes its input.
    pub(crate) measurement: Mutex<Option<ContextMeasurement>>,
    #[cfg(test)]
    pub(crate) after_pop: Mutex<Option<(flume::Sender<()>, flume::Receiver<()>)>>,
    #[cfg(test)]
    after_close_cut: Mutex<Option<(flume::Sender<()>, flume::Receiver<()>)>>,
    #[cfg(test)]
    after_work_execution: Mutex<Option<(flume::Sender<()>, flume::Receiver<()>)>>,
    #[cfg(any(test, feature = "test-util"))]
    after_finalization_retire: Mutex<Option<(flume::Sender<()>, flume::Receiver<()>)>>,
    #[cfg(test)]
    before_snapshot_state: Mutex<Option<(flume::Sender<()>, flume::Receiver<()>)>>,
    /// Runs once, right after a turn's inbox handed out its instructions.
    #[cfg(test)]
    pub(super) after_instruction_take: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    stale_preparation: Mutex<Option<flume::Sender<()>>>,
}

impl ActorInner {
    fn is_temporary(&self) -> bool {
        self.managed_admission
            .as_ref()
            .is_some_and(|managed| managed.temporary)
    }

    fn context_journal(&self) -> Option<(Arc<SessionJournal>, JournalIncarnation)> {
        self.journal
            .clone()
            .zip(self.journal_incarnation.clone())
            .or_else(|| {
                let managed = self.managed_admission.as_ref()?;
                let manager = managed.manager.upgrade()?;
                Some((
                    Arc::clone(&manager.journal),
                    JournalIncarnation {
                        agent: self.agent_id,
                        reservation: managed.reservation,
                    },
                ))
            })
    }

    fn bind_prompt_context(
        snapshot: &mut TurnAdmissionSnapshot,
        access: Option<StateAccess>,
    ) -> Result<(), ActorError> {
        if let Some(prompt) = snapshot.prompt_inputs.as_mut()
            && let Some(access) = access
        {
            Arc::make_mut(prompt)
                .bind_context(access)
                .map_err(|error| ActorError::InvalidConfig(error.to_string()))?;
        }
        Ok(())
    }

    pub(super) fn validate_mode_config(
        &self,
        config: &EffectiveAgentConfig,
    ) -> Result<(), ActorError> {
        match &self.mode_ceiling {
            Some(ceiling) => ceiling.validate(&config.mode, config.mode_def.as_ref()),
            None => Ok(()),
        }
    }

    fn validate_effect_admission(&self) -> Result<(), ActorError> {
        if let Some(work) = self
            .managed_admission
            .as_ref()
            .and_then(|managed| managed.work.as_ref())
        {
            work.validate_open()
                .map_err(|error| ActorError::WorkAdmission(error.to_string()))?;
        }
        Ok(())
    }

    pub(super) fn reserve_turn_work(
        &self,
        state: &ActorState,
    ) -> Result<Vec<WorkReservation>, ActorError> {
        let reporting = state
            .parent_delivery_policy
            .as_ref()
            .is_some_and(|policy| policy.auto_deliver);
        self.managed_admission
            .as_ref()
            .and_then(|managed| managed.work.as_ref())
            .map(|work| {
                if work.agent_id() != self.agent_id {
                    return Err(crate::ManagerError::ActorMismatch {
                        expected_id: self.agent_id,
                        actual_id: work.agent_id(),
                    });
                }
                if reporting {
                    work.try_reserve_reporting(true)
                } else {
                    work.try_reserve()
                }
            })
            .transpose()
            .map(|work| work.into_iter().collect())
            .map_err(|error| ActorError::WorkAdmission(error.to_string()))
    }

    /// Journals the admission, then registers the ticket. A turn whose
    /// admission is not journaled would be lost on restart, so it is refused.
    pub(crate) fn admit_ticket(
        &self,
        turn_id: TurnId,
        ticket: TurnTicket,
        input: Option<&AgentInput>,
        release_input: bool,
        generation: u64,
    ) -> Result<(), ActorError> {
        self.journal_admission(turn_id, &ticket, input, release_input, generation)?;
        self.register_ticket(turn_id, ticket);
        Ok(())
    }

    /// For admissions that cannot be refused once reached: the turn still
    /// runs, and the failure is shown as a persistence error until this
    /// turn's terminal checkpoint saves its history.
    pub(crate) fn admit_ticket_flagging_failure(
        &self,
        turn_id: TurnId,
        ticket: TurnTicket,
        input: Option<&AgentInput>,
        generation: u64,
    ) {
        if let Err(error) = self.journal_admission(turn_id, &ticket, input, false, generation) {
            tracing::warn!(%error, agent_id = %self.agent_id, %turn_id, "turn admission could not be journaled");
            if let Some(journal) = &self.journal {
                journal.set_admission_error(self.agent_id, turn_id, error.to_string());
            }
        }
        self.register_ticket(turn_id, ticket);
    }

    fn journal_admission(
        &self,
        turn_id: TurnId,
        ticket: &TurnTicket,
        input: Option<&AgentInput>,
        release_input: bool,
        generation: u64,
    ) -> Result<(), ActorError> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        self.record_admission_input(journal, turn_id, ticket, input, release_input, generation)
            .map_err(ActorError::WorkAdmission)
    }

    fn register_ticket(&self, turn_id: TurnId, ticket: TurnTicket) {
        self.tickets.lock_unpoisoned().insert(turn_id, ticket);
        *self.latest_admitted.lock_unpoisoned() = Some(turn_id);
    }

    fn record_admission_input(
        &self,
        journal: &SessionJournal,
        turn_id: TurnId,
        ticket: &TurnTicket,
        input: Option<&AgentInput>,
        release_input: bool,
        generation: u64,
    ) -> Result<(), String> {
        let input = input
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| error.to_string())?;
        journal
            .commit(JournalCommit {
                incarnations: self.journal_incarnation.clone().into_iter().collect(),
                changes: vec![JournalChange {
                    agent: Some(self.agent_id),
                    generation,
                    change: StateChange::Admitted {
                        turn: turn_id,
                        origin: ticket.provenance().origin.clone().into(),
                    },
                }]
                .into_iter()
                .chain(input.map(|input| JournalChange {
                    agent: Some(self.agent_id),
                    generation,
                    change: StateChange::TurnInput {
                        turn: turn_id,
                        input: Some(input),
                        promoted: None,
                        preambles: Vec::new(),
                    },
                }))
                .chain(release_input.then_some(JournalChange {
                    agent: Some(self.agent_id),
                    generation,
                    change: StateChange::InputHold { held: false },
                }))
                .collect(),
                ..Default::default()
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn admit_input(
        &self,
        state: &mut ActorState,
        ticket: TurnTicket,
        input: &mut AgentInput,
        eligible: bool,
    ) -> Result<usize, ActorError> {
        let turn = ticket.turn_id();
        let user = eligible && ticket.provenance().origin == TurnOrigin::User;
        let release = user && state.input_held;
        let pending = user && !state.preambles.is_empty();
        if pending {
            input.preamble.splice(
                ..0,
                state
                    .preambles
                    .iter()
                    .map(|(_, text)| Message::user(text.clone())),
            );
        }
        let bytes = submission_bytes(input)?;
        state.check_instruction_capacity(bytes)?;
        if pending {
            self.record_input_change(
                state.policy_generation,
                StateChange::TurnInput {
                    turn,
                    input: Some(
                        serde_json::to_value(input).map_err(|_| ActorError::InvalidInstruction)?,
                    ),
                    promoted: None,
                    preambles: state.preambles.iter().map(|(id, _)| *id).collect(),
                },
            )?;
            state.preambles.clear();
            self.register_ticket(turn, ticket);
            state.input_held = false;
        } else {
            self.admit_ticket(turn, ticket, Some(input), release, state.policy_generation)?;
            state.input_held &= !release;
        }
        Ok(bytes)
    }

    fn record_input_change(&self, generation: u64, change: StateChange) -> Result<(), ActorError> {
        if let Some(journal) = &self.journal {
            journal
                .commit(JournalCommit {
                    incarnations: self.journal_incarnation.clone().into_iter().collect(),
                    changes: vec![JournalChange {
                        agent: Some(self.agent_id),
                        generation,
                        change,
                    }],
                    ..Default::default()
                })
                .map_err(|error| ActorError::WorkAdmission(error.to_string()))?;
        }
        Ok(())
    }

    /// A compaction that settled its request and was then rolled back leaves
    /// no pending request. While suspending the request is queued again so it
    /// runs after restart; otherwise it stays discarded like a failed one.
    pub(crate) fn requeue_rolled_back_compact(&self, id: MakimaId, instructions: Option<String>) {
        let state = self.state.lock_unpoisoned();
        if !state.suspended {
            return;
        }
        if let Err(error) = self.record_input_change(
            state.policy_generation,
            StateChange::CompactQueued { id, instructions },
        ) {
            tracing::warn!(%error, agent_id = %self.agent_id, "rolled back compact could not be queued again");
        }
    }

    /// Must not hold the state lock.
    pub(crate) fn settle_compacts(self: &Arc<Self>, ids: impl IntoIterator<Item = MakimaId>) {
        self.settle_drained_compacts(&mut self.state.lock_unpoisoned(), ids);
    }

    /// Settles queued compacts that left the queue without running. A
    /// suspended actor keeps them, so they run again after restart. Callers
    /// hold the state lock under which the work was removed, so a removal
    /// made before suspension is always settled.
    fn settle_drained_compacts(
        self: &Arc<Self>,
        state: &mut ActorState,
        ids: impl IntoIterator<Item = MakimaId>,
    ) {
        let ids: Vec<MakimaId> = ids.into_iter().collect();
        if ids.is_empty() {
            return;
        }
        if state.suspended {
            for id in ids {
                state.settle_compaction(
                    self,
                    Some(id),
                    CompactionReport::unrun(CompactionOutcome::Cancelled),
                    None,
                    None,
                );
            }
            return;
        }
        let recorded = self
            .record_compacts_settled(state.policy_generation, ids.iter().copied())
            .map_err(|error| error.to_string());
        self.report_cancelled_compacts(state, ids, recorded);
    }

    /// Reports queued compacts that left the queue cancelled once their
    /// {recorded} settlement is on disk, or as failed when it cannot be
    /// saved, since they may run again after restart. A report still
    /// waiting for the journal counts as a pending publication, so the
    /// actor neither goes idle nor closes before its `CompactionDone`.
    fn report_cancelled_compacts(
        self: &Arc<Self>,
        state: &mut ActorState,
        ids: Vec<MakimaId>,
        recorded: Result<(), String>,
    ) {
        let outcome = |saved: Result<(), String>| match saved {
            Ok(()) => CompactionOutcome::Cancelled,
            Err(error) => {
                tracing::warn!(%error, "queued compact settlement could not be persisted");
                CompactionOutcome::Cancelled.unsaved(&error)
            }
        };
        let journal = self.journal.as_ref().filter(|journal| journal.has_writer());
        let (Some(journal), Ok(())) = (journal, &recorded) else {
            let outcome = outcome(recorded);
            for id in ids {
                state.settle_compaction(
                    self,
                    Some(id),
                    CompactionReport::unrun(outcome.clone()),
                    None,
                    None,
                );
            }
            return;
        };
        state.pending_publications += 1;
        let journal = Arc::clone(journal);
        let inner = Arc::clone(self);
        smol::spawn(async move {
            let outcome = outcome(journal.flush().await);
            let mut state = inner.state.lock_unpoisoned();
            for id in ids {
                state.settle_compaction(
                    &inner,
                    Some(id),
                    CompactionReport::unrun(outcome.clone()),
                    None,
                    None,
                );
            }
            state.pending_publications -= 1;
            state.finish_close(&inner);
            state.publish_idle(&inner);
            drop(state);
            inner.queue.notify();
        })
        .detach();
    }

    fn record_compacts_settled(
        &self,
        generation: u64,
        ids: impl IntoIterator<Item = MakimaId>,
    ) -> Result<(), ActorError> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        let changes: Vec<_> = ids
            .into_iter()
            .map(|id| self.compact_settled(id, generation))
            .collect();
        if changes.is_empty() {
            return Ok(());
        }
        journal
            .commit(JournalCommit {
                incarnations: self.journal_incarnation.clone().into_iter().collect(),
                changes,
                ..Default::default()
            })
            .map(|_| ())
            .map_err(|error| ActorError::WorkAdmission(error.to_string()))
    }

    fn compact_settled(&self, id: MakimaId, generation: u64) -> JournalChange {
        JournalChange {
            agent: Some(self.agent_id),
            generation,
            change: StateChange::CompactSettled { id },
        }
    }
}

pub(crate) struct ProcessingWork {
    turn_id: Option<TurnId>,
    /// A standalone compaction, which a local cancel stops like a turn.
    compact: bool,
    correlations: Vec<String>,
    cancellation_reason: Option<TurnCancellationReason>,
}

impl ProcessingWork {
    fn new(work: &ActorWork) -> Self {
        let turn_id = match work {
            ActorWork::Turn(admission) => Some(admission.turn_id),
            _ => None,
        };
        Self {
            turn_id,
            compact: matches!(work, ActorWork::Compact { .. }),
            correlations: work.correlations(),
            cancellation_reason: None,
        }
    }

    fn matches_correlation(&self, correlation: &str) -> bool {
        self.correlations.iter().any(|key| key == correlation)
    }
}

/// A queued `/compact` the running turn took over, still reachable by its
/// own run correlation until it settles.
pub(crate) struct ExtractedCompaction {
    pub(crate) journal_id: MakimaId,
    pub(crate) correlation: String,
    pub(crate) trigger: CancelTrigger,
}

/// Lifecycle, run status, retained totals, and the active turn's
/// cancellation wiring. One lock keeps admission/close and snapshots of
/// lifecycle, status, queue, and latest outcome consistent.
/// `cancelled_correlations` remembers correlations cancelled before their
/// work was pushed (precancel), so a later matching push is dropped or
/// terminalized immediately. Marks for run correlations are retired once a
/// run starts; runs always push with the latest run id, so an older mark can
/// never match again.
pub(crate) struct ActorState {
    instructions: HashMap<TurnId, inbox::InstructionInbox>,
    pub(super) turn_work: HashMap<TurnId, Vec<WorkReservation>>,
    pub(super) deliveries: HashMap<TurnId, delivery::PendingDelivery>,
    pub(super) delivery_order: VecDeque<TurnId>,
    pub(super) delivery_seen: VecDeque<TurnId>,
    pub(super) delivery_runs: HashMap<TurnId, Vec<TurnId>>,
    pub(super) delivery_suspended: bool,
    input_held: bool,
    preambles: Vec<(MakimaId, String)>,
    pub(super) delivery_held: bool,
    pub(super) parent_delivery_policy: Option<delivery::ParentDeliveryPolicy>,

    pub(crate) lifecycle: ActorLifecycle,
    pub(crate) tool_attachments: HashMap<String, ToolActivation>,
    pub(crate) tool_mailboxes: HashMap<String, ToolMailbox>,
    close_pending: bool,
    suspended: bool,
    publication_registrations: Vec<Weak<PublicationGuard>>,
    pending_publications: usize,
    pending_terminal_publications: usize,
    idle_pending: bool,
    /// The runner took work and has not run out yet; set across the whole
    /// batch, so a child's result is with its parent before this clears.
    runner_busy: bool,
    pub(crate) status: ActorStatus,
    pub(crate) active: Option<ActiveCancel>,
    pub(crate) processing: Option<ProcessingWork>,
    idle: Option<IdleReservation>,
    pub(crate) cancelled_correlations: HashMap<String, TurnCancellationReason>,
    pub(crate) extracted_compaction: Option<ExtractedCompaction>,
    pub(crate) cancellation_generation: u64,
    pub(crate) policy_generation: u64,
    pub(crate) policy: Option<Arc<EffectiveAgentConfig>>,
    pub(crate) latest: Option<TurnOutcome>,
    latest_history_turn: Option<(TurnId, u64, usize)>,
    /// The committed history when the running turn started, before its
    /// input; readers outside the turn see it even after the turn compacts.
    turn_base: Option<Arc<crate::HistorySnapshot>>,
    retained_order: VecDeque<TurnId>,
    presentation: u64,
    usage: TokenUsage,
    operations: VecDeque<ActorOperation>,
    preparing: Option<u64>,
    prepared_publication: Option<prepared::PreparedPublicationState>,
    config_publication: Option<Arc<()>>,
    config_observers: Vec<flume::Sender<ConfigCommit>>,
    config_followers: Vec<ConfigFollower>,
    event_observers: Vec<flume::Sender<ActorEvent>>,
    graph_observers: Vec<(AgentId, flume::Sender<(AgentId, ActorEvent)>)>,
    next_operation_id: u64,
    next_submission_id: u64,
    /// Handles of queued and running compactions, by journal id, until they settle.
    compactions: HashMap<MakimaId, CompactionHandle>,
    /// Identity of the work that settled most recently, published with the
    /// idle notification so a frontend can fence the settlement against the
    /// presentation that actually produced it.
    settled: Option<ActorWorkIdentity>,
}

enum ActorOperation {
    Prepared(Box<prepared::PreparedOperation>),
    Control {
        id: u64,
        control: ControlWork,
    },
    Turn {
        id: u64,
        input: Box<AgentInput>,
        event_sender: Option<EventSender>,
        correlation: String,
        ticket: TurnTicket,
        policy_constraint: Option<AdmissionPolicyConstraint>,
        identity: ActorWorkIdentity,
    },
    Compact {
        id: u64,
        run_id: u64,
        instructions: Option<String>,
        presentation_id: u64,
        journal_id: MakimaId,
    },
}

impl ActorOperation {
    fn compact_journal_id(&self) -> Option<MakimaId> {
        match self {
            Self::Compact { journal_id, .. } => Some(*journal_id),
            _ => None,
        }
    }

    fn id(&self) -> u64 {
        match self {
            Self::Prepared(pending) => pending.id,
            Self::Turn { id: after, .. }
            | Self::Control { id: after, .. }
            | Self::Compact { id: after, .. } => *after,
        }
    }

    fn projection(&self) -> Option<QueueProjection> {
        match self {
            Self::Prepared(pending) => pending
                .turn
                .as_ref()
                .map(|turn| QueueProjection::Turn(turn.correlation.clone())),
            Self::Control { control, .. } => Some(QueueProjection::Control(control.name.clone())),
            Self::Turn { correlation, .. } => Some(QueueProjection::Turn(correlation.clone())),
            Self::Compact { instructions, .. } => {
                Some(QueueProjection::Compact(instructions.clone()))
            }
        }
    }
}

fn lifecycle_error(lifecycle: ActorLifecycle) -> ActorError {
    match lifecycle {
        ActorLifecycle::Closed => ActorError::Closed,
        ActorLifecycle::Shutdown => ActorError::Shutdown,
        ActorLifecycle::Open => unreachable!(),
    }
}

fn settle_deferred(
    inner: &Arc<ActorInner>,
    admissions: Vec<ActorOperation>,
    reason: TurnCancellationReason,
) {
    for admission in admissions {
        if let ActorOperation::Prepared(pending) = admission {
            pending.fail(ActorError::PolicyCancelled);
            inner.policy_changed.notify(usize::MAX);
            continue;
        }
        if let ActorOperation::Turn {
            input,
            event_sender,
            correlation,
            ticket,
            identity,
            ..
        } = admission
        {
            let turn_id = ticket.turn_id();
            let outcome = cancelled_outcome(inner.agent_id, turn_id, reason);
            let admission = TurnAdmission {
                turn_id,
                input: Some(*input),
                event_sender,
                correlation,
                work: identity,
                generation: 0,
                policy: None,
                admission: None,
                ticket,
            };
            finalize_turn(inner, turn_id, outcome, &admission, true);
        }
    }
    inner.state.lock_unpoisoned().publish_idle(inner);
}

fn drive_operations(inner: &Arc<ActorInner>, state: &mut ActorState) {
    if state.prepared_publication.is_some()
        || state.config_publication.is_some()
        || state.idle.as_ref().is_some_and(|idle| idle.committing)
    {
        return;
    }
    inner.policy_changed.notify(usize::MAX);
    state.idle_pending |= state.has_pending_work(&inner.queue);
    loop {
        if state.lifecycle != ActorLifecycle::Open {
            return;
        }
        let Some(head) = state.operations.front() else {
            state.preparing = None;
            return;
        };
        if state.idle.is_some()
            && !matches!(
                head,
                ActorOperation::Prepared(_) | ActorOperation::Turn { .. }
            )
        {
            return;
        }
        let id = head.id();
        if state.preparing == Some(id) {
            return;
        }
        state.preparing = None;
        if matches!(head, ActorOperation::Prepared(_)) {
            prepared::drive(inner, state);
            return;
        }
        if let ActorOperation::Turn { ticket, .. } = head
            && let Some(inbox) = state.instructions.get_mut(&ticket.turn_id())
        {
            inbox.policy = state.policy.clone();
        }
        if let ActorOperation::Turn {
            policy_constraint: Some(constraint),
            ..
        } = head
        {
            let constraint = Arc::clone(constraint);
            let policy = state.policy.clone();
            let inner = Arc::clone(inner);
            state.preparing = Some(id);
            smol::spawn(async move {
                let result = smol::unblock(move || {
                    catch_unwind(AssertUnwindSafe(|| {
                        let policy = policy
                            .ok_or_else(|| "actor configuration is not initialized".to_string())?;
                        constraint(&policy)
                    }))
                    .unwrap_or_else(|_| Err("admission policy constraint panicked".into()))
                })
                .await;
                let mut state = inner.state.lock_unpoisoned();
                if state.preparing != Some(id)
                    || state.operations.front().is_none_or(|work| work.id() != id)
                {
                    return;
                }
                state.preparing = None;
                match result {
                    Ok(()) => {
                        if let Some(ActorOperation::Turn {
                            policy_constraint, ..
                        }) = state.operations.front_mut()
                        {
                            *policy_constraint = None;
                        }
                        drive_operations(&inner, &mut state);
                    }
                    Err(diagnostic) => {
                        let work = state.operations.pop_front().unwrap();
                        state.pending_publications += 1;
                        drop(state);
                        fail_admission(&inner, work, diagnostic, false);
                        let mut state = inner.state.lock_unpoisoned();
                        drive_operations(&inner, &mut state);
                    }
                }
            })
            .detach();
            return;
        }
        let input = match head {
            ActorOperation::Turn { input, .. } => Some(input),
            _ => None,
        };
        if let (Some(input), Some(prepare)) = (input, &inner.admission_preparation) {
            let policy = state.policy.clone();
            let input = preparation_input(input);
            let prepare = Arc::clone(prepare);
            let access = inner
                .context_journal()
                .map(|(journal, _)| journal.state_access(inner.agent_id, None));
            let inner = Arc::clone(inner);
            state.preparing = Some(id);
            smol::spawn(async move {
                let snapshot = smol::unblock(move || {
                    catch_unwind(AssertUnwindSafe(|| {
                        let mut snapshot = prepare(&input, policy.as_deref());
                        if let Some(config) = policy
                            && let Some(mode_def) = &config.mode_def
                        {
                            snapshot.mode_def = Some(Arc::new(mode_def.clone()));
                        }
                        snapshot
                    }))
                })
                .await;
                let preparation_panicked = snapshot.is_err();
                let snapshot = snapshot
                    .map_err(|_| ActorError::InvalidConfig(ADMISSION_PREPARATION_PANICKED.into()));
                let snapshot = AssertUnwindSafe(async {
                    let mut snapshot = snapshot?;
                    ActorInner::bind_prompt_context(&mut snapshot, access)?;
                    if snapshot
                        .prompt_inputs
                        .as_ref()
                        .is_some_and(|prompt| prompt.context.is_some())
                    {
                        resolve_prompt_inputs(snapshot, false, ContextPolicy::Admission).await
                    } else {
                        Ok(snapshot)
                    }
                })
                .catch_unwind()
                .await;
                let (snapshot, preparation_panicked) = match snapshot {
                    Ok(snapshot) => (snapshot, preparation_panicked),
                    Err(_) => (
                        Err(ActorError::InvalidConfig(
                            ADMISSION_PREPARATION_PANICKED.into(),
                        )),
                        true,
                    ),
                };
                let mut state = inner.state.lock_unpoisoned();
                if state.lifecycle != ActorLifecycle::Open
                    || state.preparing != Some(id)
                    || state.operations.front().is_none_or(|head| head.id() != id)
                {
                    #[cfg(test)]
                    if let Some(sender) = inner.stale_preparation.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    return;
                }
                state.preparing = None;
                let work = state.operations.pop_front().unwrap();
                let snapshot = snapshot.and_then(|snapshot| {
                    if let Some(update) = snapshot
                        .prompt_inputs
                        .as_ref()
                        .and_then(|prompt| prompt.context_update())
                    {
                        if !inner.is_temporary() {
                            let (journal, incarnation) =
                                inner.context_journal().ok_or_else(|| {
                                    ActorError::InvalidConfig(
                                        "context update requires a session journal".into(),
                                    )
                                })?;
                            journal
                                .commit_for(
                                    incarnation,
                                    JournalCommit {
                                        context_updates: vec![update.clone()],
                                        ..Default::default()
                                    },
                                )
                                .map_err(|error| {
                                    ActorError::HistoryCheckpoint(error.to_string())
                                })?;
                        }
                        let sender = inner.context_event_sender.as_ref().or(match &work {
                            ActorOperation::Turn { event_sender, .. } => event_sender.as_ref(),
                            _ => None,
                        });
                        if let Some(sender) = sender {
                            update.notify(sender);
                        }
                    }
                    Ok(snapshot)
                });
                match snapshot {
                    Ok(snapshot) => {
                        materialize(&inner, &mut state, work, Some(snapshot));
                        drive_operations(&inner, &mut state);
                    }
                    Err(error) => {
                        state.pending_publications += 1;
                        drive_operations(&inner, &mut state);
                        drop(state);
                        let diagnostic = if preparation_panicked {
                            ADMISSION_PREPARATION_PANICKED.into()
                        } else {
                            error.to_string()
                        };
                        fail_admission(&inner, work, diagnostic, preparation_panicked);
                    }
                }
            })
            .detach();
            return;
        }
        let work = state.operations.pop_front().unwrap();
        materialize(inner, state, work, None);
    }
}

fn fail_admission(
    inner: &Arc<ActorInner>,
    work: ActorOperation,
    diagnostic: String,
    retryable: bool,
) {
    tracing::error!(agent_id = %inner.agent_id, %diagnostic, retryable, "turn admission failed");
    if let ActorOperation::Turn {
        input,
        event_sender,
        correlation,
        ticket,
        identity,
        ..
    } = work
    {
        let turn_id = ticket.turn_id();
        let admission = TurnAdmission {
            turn_id,
            input: Some(*input),
            event_sender,
            correlation,
            work: identity,
            ticket,
            generation: 0,
            policy: None,
            admission: None,
        };
        let outcome = TurnOutcome::failed(
            inner.agent_id,
            turn_id,
            TokenUsage::default(),
            0,
            crate::types::TurnFailure {
                kind: crate::types::TurnFailureKind::Internal,
                diagnostic,
                user_message: "The agent could not start this turn.".into(),
                retryable,
            },
        );
        finalize_turn(inner, turn_id, outcome, &admission, true);
    }
    let mut state = inner.state.lock_unpoisoned();
    state.pending_publications -= 1;
    state.finish_close(inner);
    state.publish_idle(inner);
}

fn submission_bytes(input: &AgentInput) -> Result<usize, ActorError> {
    Ok(input.message.len()
        + serde_json::to_vec(&input.preamble)
            .map_err(|_| ActorError::InvalidInstruction)?
            .len())
}

fn preparation_input(input: &AgentInput) -> AgentInput {
    AgentInput {
        message: input.message.clone(),
        images: input.images.clone(),
        preamble: input.preamble.clone(),
        prompt: input.prompt.clone(),
    }
}

fn materialize(
    inner: &ActorInner,
    state: &mut ActorState,
    work: ActorOperation,
    snapshot: Option<crate::agent::TurnAdmissionSnapshot>,
) {
    match work {
        ActorOperation::Turn {
            input,
            event_sender,
            correlation,
            ticket,
            identity,
            ..
        } => {
            if !state.delivery_runs.contains_key(&ticket.turn_id()) {
                state
                    .instructions
                    .entry(ticket.turn_id())
                    .or_insert_with(|| {
                        inbox::InstructionInbox::new(ticket.clone(), identity.presentation_id)
                    });
            }
            if state
                .instructions
                .get(&ticket.turn_id())
                .is_some_and(|inbox| inbox.initial.is_none())
            {
                let presentation = state.pending_submission(ticket.turn_id(), &input, false, None);
                state
                    .instructions
                    .get_mut(&ticket.turn_id())
                    .unwrap()
                    .initial = Some(presentation);
            }
            if let Some(inbox) = state.instructions.get_mut(&ticket.turn_id()) {
                inbox.policy = state.policy.clone();
                if let Some(initial) = &mut inbox.initial {
                    initial.mcp_startup_notice = initial.mcp_startup_notice.or(snapshot
                        .as_ref()
                        .and_then(|snapshot| snapshot.mcp_startup_notice));
                }
            }
            inner.queue.push(ActorWork::Turn(Box::new(TurnAdmission {
                turn_id: ticket.turn_id(),
                input: Some(*input),
                event_sender,
                correlation,
                work: identity,
                ticket,
                generation: state.policy_generation,
                policy: state.policy.clone(),
                admission: snapshot,
            })));
        }
        ActorOperation::Compact {
            id,
            run_id,
            instructions,
            presentation_id,
            journal_id,
        } => inner.queue.push(ActorWork::Compact {
            operation_id: id,
            run_id,
            instructions,
            generation: state.policy_generation,
            policy: state.policy.clone(),
            work: ActorWorkIdentity::new(
                inner.agent_id,
                ActorWorkKind::Compact { operation_id: id },
                presentation_id,
            ),
            journal_id,
        }),
        ActorOperation::Control { control, .. } => inner.queue.push(ActorWork::Control(control)),
        ActorOperation::Prepared(_) => unreachable!(),
    }
}

impl ActorState {
    fn set_input_hold(&mut self, inner: &ActorInner, held: bool) {
        if self.input_held == held {
            return;
        }
        if let Err(error) =
            inner.record_input_change(self.policy_generation, StateChange::InputHold { held })
        {
            tracing::warn!(%error, agent_id = %inner.agent_id, held, "input hold could not be journaled");
        }
        self.input_held = held;
        inner.queue.notify();
    }

    fn hold_queued_input(&mut self, inner: &ActorInner, failed: Option<TurnId>) {
        if inner.hold_input_after_failure
            && !self.suspended
            && self.lifecycle == ActorLifecycle::Open
            && self.instructions.iter().any(|(id, inbox)| {
                Some(*id) != failed
                    && self.processing.as_ref().and_then(|work| work.turn_id) != Some(*id)
                    && inbox.ticket.provenance().origin == TurnOrigin::User
            })
        {
            self.set_input_hold(inner, true);
        }
    }

    fn check_instruction_capacity(&self, bytes: usize) -> Result<(), ActorError> {
        let (count, total) = self
            .instructions
            .values()
            .map(inbox::InstructionInbox::outstanding)
            .fold((0, 0), |(count, bytes), (n, b)| (count + n, bytes + b));
        if count >= MAX_PENDING_INSTRUCTIONS || total + bytes > MAX_PENDING_INSTRUCTION_BYTES {
            return Err(ActorError::InstructionOverflow);
        }
        Ok(())
    }

    /// Allocates the next presentation id, never reusing or going below the
    /// given floor.
    fn reserve_presentation(&mut self, displayed: u64) -> u64 {
        self.presentation = self.presentation.max(displayed) + 1;
        self.presentation
    }

    fn push_compact(
        &mut self,
        run_id: u64,
        instructions: Option<String>,
        journal_id: MakimaId,
    ) -> CompactionHandle {
        let handle = self.register_compaction(run_id, journal_id);
        let presentation_id = self.reserve_presentation(0);
        self.operations.push_back(ActorOperation::Compact {
            id: handle.operation_id(),
            run_id,
            instructions,
            presentation_id,
            journal_id,
        });
        handle
    }

    fn register_compaction(&mut self, run_id: u64, journal_id: MakimaId) -> CompactionHandle {
        self.next_operation_id = self.next_operation_id.wrapping_add(1);
        let handle = CompactionHandle::new(self.next_operation_id, run_id);
        self.compactions.insert(journal_id, handle.clone());
        handle
    }

    /// The only place a compaction settles: it charges the compaction's spend
    /// to {ledger} (the actor's cumulative usage without one), emits the one
    /// `CompactionDone`, and resolves the handle of {op}. An {op} that already
    /// settled is ignored; `None` settles a compaction no handle waits for.
    pub(super) fn settle_compaction(
        &mut self,
        inner: &ActorInner,
        op: Option<MakimaId>,
        report: CompactionReport,
        events: Option<&EventSender>,
        ledger: Option<&RunLedger>,
    ) {
        self.extracted_compaction
            .take_if(|extracted| Some(extracted.journal_id) == op);
        let handle = match op {
            Some(op) => match self.compactions.remove(&op) {
                Some(handle) => Some(handle),
                None => return,
            },
            None => None,
        };
        let totals = report.usage.totals();
        match ledger {
            Some(ledger) => ledger.add(totals.usage, totals.cost, totals.list_cost),
            // No turn stores this spend, so the agent's record keeps it for
            // reactivation.
            None => {
                self.usage += totals.usage;
                if totals.usage != TokenUsage::default()
                    && let Some(journal) = &inner.journal
                    && let Err(error) =
                        journal.record_agent_usage(inner.agent_id, totals.usage, totals.cost)
                {
                    tracing::warn!(%error, agent_id = %inner.agent_id, "compaction spend could not be journaled");
                }
            }
        }
        let status = report.outcome.status();
        let context_size = report.outcome.context_size();
        let error = match &report.outcome {
            CompactionOutcome::Failed { message } => Some(message.clone()),
            _ => None,
        };
        info!(agent_id = %inner.agent_id, ?status, context_size, error, "compaction settled");
        self.emit(ActorEvent::CompactionDone {
            status,
            context_size,
            error: error.clone(),
        });
        if let Some(events) = events.or(inner.context_event_sender.as_ref()) {
            let _ = events.send(AgentEvent::CompactionDone {
                status,
                context_size,
                summary: report.installed_summary(),
                error,
                cost: totals.cost,
                reported: handle.as_ref().is_some_and(CompactionHandle::is_reported),
            });
        }
        if let Some(handle) = handle {
            handle.resolve(report.outcome, totals.cost);
        }
    }

    /// Uses the presentation the frontend already holds, or allocates one.
    /// The counter still moves past it so later work cannot reuse the id.
    fn adopt_presentation(&mut self, displayed: Option<u64>) -> u64 {
        match displayed {
            Some(displayed) => {
                self.presentation = self.presentation.max(displayed);
                displayed
            }
            None => self.reserve_presentation(0),
        }
    }

    fn pending_submission(
        &mut self,
        turn_id: TurnId,
        input: &AgentInput,
        already_displayed: bool,
        mcp_startup_notice: Option<usize>,
    ) -> PendingSubmission {
        self.next_submission_id += 1;
        PendingSubmission {
            id: SubmissionId(self.next_submission_id),
            journal_id: None,
            turn_id,
            text: input.message.clone(),
            images: input.images.clone(),
            already_displayed,
            mcp_startup_notice,
        }
    }

    pub(super) fn publish_idle(&mut self, inner: &ActorInner) {
        if self.idle_pending
            && self.lifecycle == ActorLifecycle::Open
            && self.pending_publications == 0
            && !self.has_pending_work(&inner.queue)
            && inner.tickets.lock_unpoisoned().is_empty()
        {
            self.idle_pending = false;
            self.emit(ActorEvent::Idle {
                agent_id: inner.agent_id,
                settled: self.settled,
            });
        }
    }

    pub(super) fn emit(&mut self, event: ActorEvent) {
        if let ActorEvent::Delivery(event) = &event {
            let delivery = &event.delivery;
            info!(
                child_id = %delivery.result.outcome.agent_id(),
                child_turn_id = %delivery.result.outcome.turn_id(),
                status = ?event.status,
                origin = ?delivery.result.provenance.origin,
                plugin = ?delivery.result.provenance.plugin,
                plugin_generation = ?delivery.result.provenance.plugin_generation,
                "child lifecycle delivery"
            );
        }
        self.event_observers
            .retain(|sender| sender.send(event.clone()).is_ok());
        self.graph_observers
            .retain(|(agent_id, sender)| sender.send((*agent_id, event.clone())).is_ok());
    }
    /// Emits `Close` once nothing can report anymore: the runner is done, no
    /// publication is pending and the close has drained the runner queue,
    /// whose compactions report their settlement first.
    pub(super) fn finish_close(&mut self, inner: &ActorInner) {
        if self.close_pending
            && self.processing.is_none()
            && self.pending_publications == 0
            && inner.queue.is_empty()
            && inner.tickets.lock_unpoisoned().is_empty()
        {
            self.close_pending = false;
            self.emit(ActorEvent::Close {
                agent_id: inner.agent_id,
                lifecycle: self.lifecycle,
            });
            self.event_observers.clear();
            self.graph_observers.clear();
            self.config_observers.clear();
            self.config_followers.clear();
        }
    }

    /// After Close, a new subscriber gets a disconnected channel rather than
    /// one that never receives anything.
    fn close_emitted(&self) -> bool {
        self.lifecycle != ActorLifecycle::Open && !self.close_pending
    }

    pub(crate) fn active_matches_correlation(&self, correlation: &str) -> bool {
        self.active.as_ref().is_some_and(|active| {
            active.correlation() == Some(correlation)
                || self
                    .processing
                    .as_ref()
                    .is_some_and(|processing| processing.matches_correlation(correlation))
        })
    }

    /// The turn being processed while it has not taken its input yet.
    fn pre_input_turn(&self) -> Option<TurnId> {
        let turn = self.processing.as_ref()?.turn_id?;
        self.instructions
            .get(&turn)
            .is_some_and(|inbox| inbox.initial.is_some())
            .then_some(turn)
    }

    /// The one way a cancel or close drops turn inboxes: it drops those `cut`
    /// selects but never the inbox of the turn that has not taken its input
    /// yet, which writes what joined it to its history together with its
    /// input before it settles, so accepted input is never lost.
    fn cut_inboxes(&mut self, cut: impl Fn(TurnId) -> bool) {
        let kept = self.pre_input_turn();
        self.instructions
            .retain(|id, _| kept == Some(*id) || !cut(*id));
    }

    fn cut_inbox(&mut self, turn_id: TurnId) {
        self.cut_inboxes(|id| id == turn_id);
    }

    fn drain_work(&mut self) -> Vec<ActorOperation> {
        self.drain_work_except(|_| false)
    }

    /// Drains queued work, keeping configuration barriers and entries `keep`
    /// selects in their original order.
    fn drain_work_except(&mut self, keep: impl Fn(&ActorOperation) -> bool) -> Vec<ActorOperation> {
        let mut work = Vec::new();
        let mut configs = VecDeque::new();
        for entry in self.operations.drain(..) {
            if matches!(&entry, ActorOperation::Prepared(pending) if pending.turn.is_none())
                || keep(&entry)
            {
                configs.push_back(entry);
            } else {
                work.push(entry);
            }
        }
        self.operations = configs;
        work
    }

    pub(crate) fn settle_runner(&mut self) {
        self.active = None;
        self.processing = None;
        self.status = ActorStatus::Idle;
    }

    /// A started run supersedes every precancel mark it could match: pushes
    /// stamp the latest run id, and no mark can exist for a run that is
    /// starting (its own pushes already matched). Non-run correlations keep
    /// their marks; nothing here knows when their pushes stop.
    fn retire_superseded_precancels(&mut self, work: &ActorWork) {
        let correlation = match work {
            // A compact starts under a run that already started, so its own
            // pushes already matched; surviving marks still guard later
            // pushes into that run.
            ActorWork::Compact { .. } | ActorWork::HistoryEdit(_) => return,
            ActorWork::Turn(admission) => &admission.correlation,
            ActorWork::Control(control) => &control.correlation,
        };
        if correlation_run_id(correlation).is_none() {
            return;
        }
        self.cancelled_correlations
            .retain(|marked, _| correlation_run_id(marked).is_none());
    }

    fn idle(policy: Option<Arc<EffectiveAgentConfig>>) -> Self {
        Self {
            instructions: HashMap::new(),
            turn_work: HashMap::new(),
            deliveries: HashMap::new(),
            delivery_order: VecDeque::new(),
            delivery_seen: VecDeque::new(),
            delivery_runs: HashMap::new(),
            delivery_suspended: false,
            input_held: false,
            preambles: Vec::new(),
            delivery_held: false,
            parent_delivery_policy: None,
            lifecycle: ActorLifecycle::Open,
            tool_attachments: HashMap::new(),
            tool_mailboxes: HashMap::new(),
            close_pending: false,
            suspended: false,
            publication_registrations: Vec::new(),
            pending_publications: 0,
            pending_terminal_publications: 0,
            idle_pending: false,
            runner_busy: false,
            status: ActorStatus::Idle,
            active: None,
            processing: None,
            idle: None,
            cancelled_correlations: HashMap::new(),
            extracted_compaction: None,
            cancellation_generation: 0,
            policy_generation: 0,
            policy,
            latest: None,
            latest_history_turn: None,
            turn_base: None,
            retained_order: VecDeque::new(),
            presentation: 0,
            usage: TokenUsage::default(),
            operations: VecDeque::new(),
            preparing: None,
            prepared_publication: None,
            config_publication: None,
            config_observers: Vec::new(),
            config_followers: Vec::new(),
            event_observers: Vec::new(),
            graph_observers: Vec::new(),
            next_operation_id: 0,
            next_submission_id: 0,
            compactions: HashMap::new(),
            settled: None,
        }
    }
}

pub(crate) struct ActorCloseCut {
    deferred: Vec<ActorOperation>,
    deliveries: Vec<Arc<ChildDelivery>>,
    reason: TurnCancellationReason,
    edit: Option<HistoryEditWork>,
    lifecycle: ActorLifecycle,
}

pub(crate) struct LocalCancellationCut {
    pub(crate) turn_id: Option<TurnId>,
    pub(crate) fence: u64,
    deferred: Vec<ActorOperation>,
    drained: Vec<ActorWork>,
}

pub(crate) struct TurnCancelCut {
    deferred: Vec<ActorOperation>,
    queued: Option<TurnAdmission>,
}

pub(crate) struct CorrelationCancelCut {
    pub(crate) active_turn: Option<TurnId>,
    deferred: Vec<ActorOperation>,
    matched: Vec<ActorWork>,
}

/// Per-turn cancellation wiring: a plain token aborts the run, a reasoned
/// token records why, and the actor fires both when the turn must stop. The
/// correlation lets a targeted cancel match only its own active run.
pub(crate) struct ActiveCancel {
    plain: CancelTrigger,
    reasoned: ReasonedCancelTrigger,
    correlation: Option<String>,
}

impl ActiveCancel {
    pub(crate) fn new(correlation: Option<String>) -> (Self, CancelToken, ReasonedCancelToken) {
        let (plain, plain_token) = CancelToken::new();
        let (reasoned, reasoned_token) = ReasonedCancelToken::new();
        (
            Self {
                plain,
                reasoned,
                correlation,
            },
            plain_token,
            reasoned_token,
        )
    }

    pub(crate) fn correlation(&self) -> Option<&str> {
        self.correlation.as_deref()
    }

    /// Installs the winning reason on the token `Agent::run` reads, then
    /// fires the abort signal so the run unwinds. First reason wins.
    pub(crate) fn fire(self, reason: TurnCancellationReason) {
        self.reasoned.cancel(reason);
        self.plain.cancel();
    }

    fn suspend(self) {
        self.reasoned.suspend();
        self.plain.cancel();
    }
}

/// Retains one outcome and retires its cancellation and ticket registration.
/// The first call wins; terminal registration is gone before any waiter or
/// event recipient can observe the outcome. When `settle_runner` is set, the
/// runner's active slot clears in the same critical section, so no snapshot
/// pairs a running or idle status with the wrong latest outcome.
fn retire_turn(
    inner: &ActorInner,
    turn_id: TurnId,
    outcome: &mut TurnOutcome,
    settled: ActorWorkIdentity,
    settle_runner: bool,
    history_ready: bool,
) -> Option<Option<TurnTicket>> {
    let mut outcomes = inner.outcomes.lock_unpoisoned();
    let mut state = inner.state.lock_unpoisoned();
    let cancellation_reason = state
        .processing
        .as_ref()
        .filter(|processing| processing.turn_id == Some(turn_id))
        .and_then(|processing| processing.cancellation_reason);
    if state.suspended
        && cancellation_reason != Some(TurnCancellationReason::User)
        && !matches!(
            outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        )
    {
        state.instructions.remove(&turn_id);
        state.turn_work.remove(&turn_id);
        if settle_runner {
            state.settle_runner();
        }
        inner.tickets.lock_unpoisoned().remove(&turn_id);
        return None;
    }
    if let Some(reason) = cancellation_reason
        && !matches!(outcome, TurnOutcome::Cancelled { reason: actual, .. } if reason != TurnCancellationReason::User || *actual == reason)
    {
        *outcome = TurnOutcome::Cancelled {
            agent_id: outcome.agent_id(),
            turn_id,
            usage: outcome.usage(),
            num_turns: outcome.num_turns(),
            reason,
            cost: outcome.cost(),
            list_cost: outcome.list_cost(),
            context_size: outcome.context_size(),
            context_window: outcome.context_window(),
        };
    }
    if matches!(outcome, TurnOutcome::Failed { .. }) {
        state.hold_queued_input(inner, Some(turn_id));
    }
    state.instructions.remove(&turn_id);
    if settle_runner {
        state.settle_runner();
    }
    let std::collections::hash_map::Entry::Vacant(vacant) = outcomes.entry(turn_id) else {
        return None;
    };
    let mut tickets = inner.tickets.lock_unpoisoned();
    vacant.insert(outcome.clone());
    state.tool_settled(turn_id, outcome, settle_runner);
    if state.release_idle_permission(turn_id) {
        inner.queue.notify();
        inner.policy_changed.notify(usize::MAX);
    }
    let history = inner.history.load();
    inner.coverage.lock_unpoisoned().insert(
        turn_id,
        history_ready.then_some((history.epoch, history.messages.len())),
    );
    state.latest = Some(outcome.clone());
    state.settled = Some(settled);
    if history_ready {
        state.latest_history_turn = Some((turn_id, history.epoch, history.messages.len()));
    }
    state.retained_order.push_back(turn_id);
    if state.retained_order.len() > MAX_STORED_TURN_RESULTS
        && let Some(evicted) = state.retained_order.pop_front()
    {
        outcomes.remove(&evicted);
        inner.retained_tickets.lock_unpoisoned().remove(&evicted);
        inner.coverage.lock_unpoisoned().remove(&evicted);
    }
    state.usage += outcome.usage();
    state.pending_publications += 1;
    state.pending_terminal_publications += 1;
    let ticket = tickets.remove(&turn_id);
    if let Some(ticket) = &ticket {
        inner
            .retained_tickets
            .lock_unpoisoned()
            .insert(turn_id, ticket.clone());
    }
    Some(ticket)
}

pub(crate) fn finalize_turn(
    inner: &Arc<ActorInner>,
    turn_id: TurnId,
    outcome: TurnOutcome,
    admission: &TurnAdmission,
    deliver: bool,
) {
    retire_and_publish(inner, turn_id, outcome, admission, deliver, false, false);
}

/// Finalizes the runner's own turn, clearing its active slot atomically
/// with retaining the outcome.
pub(crate) fn settle_and_finalize_turn(
    inner: &Arc<ActorInner>,
    admission: &TurnAdmission,
    outcome: TurnOutcome,
    deliver: bool,
    history_ready: bool,
) {
    retire_and_publish(
        inner,
        admission.turn_id,
        outcome,
        admission,
        deliver,
        true,
        history_ready,
    );
}

/// Stages the turn's terminal record; `Err` when the journal refused it.
fn record_terminal(
    inner: &ActorInner,
    result: TurnResult,
) -> Result<Option<TerminalGuard>, JournalError> {
    let Some(journal) = inner
        .journal
        .as_ref()
        .filter(|_| inner.persist_turn_results)
    else {
        return Ok(None);
    };
    journal
        .record_terminal_for(
            inner.journal_incarnation.clone(),
            result,
            inner.offload.clone(),
        )
        .inspect_err(|error| {
            tracing::warn!(%error, agent_id = %inner.agent_id, "terminal result could not be staged");
        })
}

fn retire_and_publish(
    inner: &Arc<ActorInner>,
    turn_id: TurnId,
    outcome: TurnOutcome,
    admission: &TurnAdmission,
    deliver: bool,
    settle_runner: bool,
    history_ready: bool,
) {
    let presentation = admission
        .event_sender
        .as_ref()
        .filter(|_| deliver)
        .map(|sender| sender.with_identity_of(sender.identity().or(Some(admission.work))));
    if let TurnOutcome::Completed {
        measured_tip: Some(measured),
        context_size,
        ..
    } = &outcome
    {
        *inner.measurement.lock_unpoisoned() = Some(ContextMeasurement {
            tip: measured.tip,
            request: measured.request,
            context_size: *context_size,
        });
    }
    let mut outcome = outcome;
    if let Some(ticket) = retire_turn(
        inner,
        turn_id,
        &mut outcome,
        admission.work,
        settle_runner,
        history_ready,
    ) {
        #[cfg(any(test, feature = "test-util"))]
        if let Some((retired, release)) = inner.after_finalization_retire.lock_unpoisoned().take() {
            let _ = retired.send(());
            let _ = release.recv();
        }
        let terminal = ticket
            .as_ref()
            .and_then(|ticket| {
                ticket.seal(&outcome);
                ticket.peek_result()
            })
            .map(|result| record_terminal(inner, result));
        let staged = matches!(terminal, Some(Ok(Some(_))));
        let registered_sender = ticket
            .as_ref()
            .and_then(|ticket| ticket.output().take_terminal_sender());
        if let Some(ticket) = &ticket {
            delivery::publish(inner, ticket);
        }
        drop(terminal);
        let sender = registered_sender.or(presentation);
        if let Some(checkpoint) = inner.terminal_checkpoint.clone()
            && let Some(result) = ticket.as_ref().and_then(TurnTicket::peek_result)
        {
            let history = inner.history.load_full().as_ref().clone();
            let inner = Arc::clone(inner);
            smol::spawn(async move {
                let checkpoint_result = match catch_unwind(AssertUnwindSafe(|| checkpoint(TerminalCheckpointSnapshot {
                    result,
                    history,
                    journal: inner.journal.clone(),
                }))) {
                    Ok(future) => AssertUnwindSafe(future).catch_unwind().await
                        .unwrap_or_else(|_| Err(TERMINAL_CHECKPOINT_PANICKED.into())),
                    Err(_) => Err(TERMINAL_CHECKPOINT_PANICKED.into()),
                };
                let outcome = if let Err(error) = checkpoint_result {
                    tracing::warn!(%error, agent_id = %inner.agent_id, %turn_id, "terminal checkpoint failed");
                    if let Some(journal) = &inner.journal {
                        journal.set_checkpoint_error(Some(error.clone()));
                    }
                    let outcome = outcome.checkpoint_failed(error);
                    replace_terminal_outcome(&inner, ticket.as_ref(), &outcome);
                    outcome
                } else {
                    if let Some(journal) = &inner.journal {
                        journal.set_checkpoint_error(None);
                        if staged && journal.terminal_published(inner.agent_id, turn_id) {
                            journal.clear_admission_error(inner.agent_id, turn_id);
                        }
                    }
                    outcome
                };
                publish_terminal(&inner, turn_id, outcome, ticket, sender);
            }).detach();
        } else if let Some(journal) = inner.journal.clone().filter(|journal| journal.has_writer()) {
            let inner = Arc::clone(inner);
            smol::spawn(async move {
                let outcome = if let Err(error) = journal.flush().await {
                    tracing::warn!(%error, agent_id = %inner.agent_id, %turn_id, "terminal journal flush failed");
                    let outcome = outcome.checkpoint_failed(error);
                    replace_terminal_outcome(&inner, ticket.as_ref(), &outcome);
                    outcome
                } else {
                    if staged && journal.terminal_published(inner.agent_id, turn_id) {
                        journal.clear_admission_error(inner.agent_id, turn_id);
                    }
                    outcome
                };
                publish_terminal(&inner, turn_id, outcome, ticket, sender);
            })
            .detach();
        } else {
            publish_terminal(inner, turn_id, outcome, ticket, sender);
        }
    }
}

/// The request {inner}'s next turn would send, assembled under its committed
/// policy, or the {pinned} one a queued operation runs under, without
/// admitting a turn, and under {managed_turn} when a
/// standalone compaction holds one, whose conditional tools are reconciled
/// first as a request would. Context updates the admission computes are
/// discarded.
pub(crate) async fn assemble_request_inputs(
    inner: &Arc<ActorInner>,
    managed_turn: Option<CurrentManagedTurn>,
    pinned: Option<Arc<EffectiveAgentConfig>>,
) -> Result<RequestInputs, ActorError> {
    let unsupported = || ActorError::InvalidConfig(REQUEST_ASSEMBLY_UNSUPPORTED.into());
    let assembler = inner.request_assembler.clone().ok_or_else(unsupported)?;
    if let Some(turn) = &managed_turn {
        turn.manager().reconcile_request_tools(turn).await;
    }
    let prepare = inner
        .admission_preparation
        .clone()
        .ok_or_else(unsupported)?;
    let policy = pinned
        .or_else(|| inner.state.lock_unpoisoned().policy.clone())
        .ok_or_else(|| ActorError::InvalidConfig(REQUEST_ASSEMBLY_NO_POLICY.into()))?;
    let access = inner
        .context_journal()
        .map(|(journal, _)| journal.state_access(inner.agent_id, None));
    let candidate = Arc::clone(&policy);
    let mut admission = smol::unblock(move || {
        let mut snapshot = prepare(
            &crate::AgentInput::new(String::new(), Vec::new()),
            Some(&candidate),
        );
        if let Some(mode_def) = &candidate.mode_def {
            snapshot.mode_def = Some(Arc::new(mode_def.clone()));
        }
        snapshot
    })
    .await;
    ActorInner::bind_prompt_context(&mut admission, access)?;
    let admission = resolve_prompt_inputs(admission, false, ContextPolicy::Admission).await?;
    let manager = inner
        .managed_admission
        .as_ref()
        .and_then(|managed| managed.manager.upgrade())
        .map(crate::AgentManagerHandle::from_inner);
    assembler(RequestAssembly {
        agent_id: inner.agent_id,
        policy,
        admission,
        managed_turn,
        manager,
    })
    .await
    .map_err(|error| ActorError::InvalidConfig(error.to_string()))
}

fn replace_terminal_outcome(
    inner: &ActorInner,
    ticket: Option<&TurnTicket>,
    outcome: &TurnOutcome,
) {
    let mut outcomes = inner.outcomes.lock_unpoisoned();
    let mut state = inner.state.lock_unpoisoned();
    outcomes.insert(outcome.turn_id(), outcome.clone());
    if state
        .latest
        .as_ref()
        .is_some_and(|latest| latest.turn_id() == outcome.turn_id())
    {
        state.latest = Some(outcome.clone());
    }
    if let Some(ticket) = ticket {
        ticket.replace_sealed_outcome(outcome);
    }
    if let Some(journal) = &inner.journal
        && let Err(error) =
            journal.replace_terminal_outcome_for(inner.journal_incarnation.clone(), outcome)
    {
        tracing::warn!(%error, agent_id = %inner.agent_id, "checkpoint failure could not be journaled");
    }
}

fn publish_terminal(
    inner: &ActorInner,
    turn_id: TurnId,
    outcome: TurnOutcome,
    ticket: Option<TurnTicket>,
    sender: Option<EventSender>,
) {
    if let Some(sender) = sender {
        let _ = sender.send(AgentEvent::TurnOutcome(outcome.clone()));
    }
    delivery::settle(
        inner,
        turn_id,
        match &outcome {
            TurnOutcome::Cancelled { reason, .. } => Some(*reason),
            _ => None,
        },
    );
    let mut state = inner.state.lock_unpoisoned();
    if let Some(ticket) = ticket {
        ticket.resolve(outcome);
        if let Some(result) = ticket.peek_result() {
            state.emit(ActorEvent::End(result));
        }
    }
    state.turn_work.remove(&turn_id);
    state.pending_publications -= 1;
    state.pending_terminal_publications -= 1;
    state.finish_close(inner);
    state.publish_idle(inner);
    inner.queue.notify();
}

fn terminalize_work(
    inner: &Arc<ActorInner>,
    drained: Vec<ActorWork>,
    reason: TurnCancellationReason,
) {
    for work in drained {
        if let ActorWork::Turn(admission) = work {
            let outcome = cancelled_outcome(inner.agent_id, admission.turn_id, reason);
            finalize_turn(inner, admission.turn_id, outcome, &admission, true);
        }
    }
    inner.state.lock_unpoisoned().publish_idle(inner);
}

pub(super) fn cancelled_outcome(
    agent_id: AgentId,
    turn_id: TurnId,
    reason: TurnCancellationReason,
) -> TurnOutcome {
    TurnOutcome::cancelled(agent_id, turn_id, TokenUsage::default(), 0, reason)
}

/// Canonical correlation for root/compact run work. The TUI addresses runs
/// as `r{run_id}` (e.g. `r7`); compacts carry only a bare `run_id`, so every
/// comparison against `cancelled_correlations` and every queue correlation
/// view must use this same encoding or targeted cancels miss.
pub(crate) fn run_correlation(run_id: u64) -> String {
    format!("r{run_id}")
}

pub(crate) fn correlation_run_id(correlation: &str) -> Option<u64> {
    correlation.strip_prefix('r')?.parse().ok()
}

#[derive(Debug, thiserror::Error)]
pub enum HistoryMutationError {
    #[error("history publication failed: {0}")]
    Publication(#[from] JournalError),
}

pub struct ActorHistory<'a> {
    history: &'a mut History,
    permitted: bool,
}

pub struct HistoryBatch<'a> {
    history: &'a mut History,
    _permit: Option<RwLockReadGuardArc<()>>,
}

impl<'a> ActorHistory<'a> {
    pub fn new(history: &'a mut History) -> Self {
        history.synchronize_prepared_mirror();
        Self {
            history,
            permitted: false,
        }
    }

    pub fn reborrow(&mut self) -> ActorHistory<'_> {
        ActorHistory {
            history: self.history,
            permitted: self.permitted,
        }
    }

    pub async fn input_batch(&mut self) -> HistoryBatch<'_> {
        let permit = self.permit().await;
        HistoryBatch {
            history: self.history,
            _permit: permit,
        }
    }

    async fn permit(&self) -> Option<RwLockReadGuardArc<()>> {
        if self.permitted {
            None
        } else {
            self.history.publication_permit().await
        }
    }

    pub async fn push(&mut self, message: Message) -> Result<(), HistoryMutationError> {
        let mut batch = self.input_batch().await;
        batch.push(message);
        Ok(())
    }

    pub fn push_observation(&mut self, message: Message) -> Result<(), HistoryMutationError> {
        self.history.checked_observation(message)
    }

    pub async fn replace_snapshot(&mut self, snapshot: HistorySnapshot) {
        let _permit = self.permit().await;
        self.history.replace_snapshot(snapshot);
    }

    pub async fn replace_compacted(
        &mut self,
        messages: Vec<Message>,
    ) -> Result<Option<Arc<str>>, HistoryMutationError> {
        self.replace_compacted_with_reason(messages, None).await
    }

    pub async fn replace_compacted_with_reason(
        &mut self,
        messages: Vec<Message>,
        reason: Option<String>,
    ) -> Result<Option<Arc<str>>, HistoryMutationError> {
        let _permit = self.permit().await;
        self.history
            .replace_compacted_with_reason(messages, &[], reason)
    }

    /// Commits the compaction unless {cancel} fires first, including while
    /// the publication permit is awaited. The commit holds the token's
    /// publication gate, so a cancel either lands before it and prevents it
    /// or waits for it. `None` means it was cancelled.
    pub async fn replace_compacted_unless_cancelled(
        &mut self,
        messages: Vec<Message>,
        origins: &[MakimaId],
        reason: Option<String>,
        cancel: &CancelToken,
    ) -> Option<Result<Option<Arc<str>>, HistoryMutationError>> {
        let _permit = cancel.race(self.permit()).await.ok()?;
        let history = &mut *self.history;
        CancelToken::with_effect(&[cancel], || {
            history.replace_compacted_with_reason(messages, origins, reason)
        })
    }

    pub async fn restore_compacted(
        &mut self,
        snapshot: HistorySnapshot,
        conversation: ConversationState,
    ) {
        let _permit = self.permit().await;
        self.history.restore_compacted(snapshot, conversation);
    }

    pub async fn sanitize_cancelled(&mut self, rollback_len: usize) {
        if self.len() <= rollback_len {
            return;
        }
        let _permit = self.permit().await;
        self.history.sanitize_cancelled(rollback_len);
    }

    pub fn mark_sent(&mut self) {
        self.history.mark_sent();
    }
    pub fn continue_cancelled_conversation(&mut self) -> Option<Arc<str>> {
        self.history.continue_conversation(true)
    }
}

impl HistoryBatch<'_> {
    pub(crate) fn append_turn_input(&mut self, turn: TurnId, messages: Vec<Message>) {
        self.history.append_turn_input(turn, messages);
    }

    pub(crate) fn append_joined_input(
        &mut self,
        turn: TurnId,
        id: MakimaId,
        messages: Vec<Message>,
    ) {
        self.history.append_joined_input(turn, id, messages);
    }

    pub fn push_observation(&mut self, message: Message) -> Result<(), HistoryMutationError> {
        self.history.checked_observation(message)
    }

    pub fn push(&mut self, message: Message) {
        self.history.push(message);
    }
}

impl Deref for HistoryBatch<'_> {
    type Target = History;
    fn deref(&self) -> &History {
        self.history
    }
}

impl Deref for ActorHistory<'_> {
    type Target = History;
    fn deref(&self) -> &History {
        self.history
    }
}

pub struct RestoredTurnAdmission {
    pub turn_id: TurnId,
    pub input: AgentInput,
    pub provenance: TurnProvenance,
    pub(crate) work: Vec<WorkReservation>,
    pub(crate) joined: Vec<(MakimaId, AgentInput, Option<usize>)>,
}

pub struct ActorRestoration {
    pub admitted: Vec<RestoredTurnAdmission>,
    /// Queued compacts by journal id, in queue order.
    pub compacts: Vec<(MakimaId, Option<String>)>,
    pub input_held: bool,
    pub preambles: Vec<(MakimaId, String)>,
    pub history: HistorySnapshot,
    pub results: Vec<TurnResult>,
    pub deliveries: Vec<Arc<ChildDelivery>>,
    pub delivery_seen: Vec<TurnId>,
    pub usage: TokenUsage,
    pub generation: u64,
    pub measurement: Option<ContextMeasurement>,
}

#[derive(Clone)]
pub struct AgentActorHandle {
    pub(crate) inner: Arc<ActorInner>,
    wake: Arc<runner::WakeFlag>,
}

impl AgentActorHandle {
    /// Spawns the actor task. The restored history is sanitized and
    /// published to `shared_messages` synchronously, before the handle is
    /// handed out.
    pub fn spawn(
        agent_id: AgentId,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
    ) -> (Self, smol::Task<()>) {
        Self::spawn_inner(
            agent_id,
            initial_messages,
            shared_messages,
            backend,
            None,
            None,
            None,
        )
    }

    /// Spawns a manager-owned actor. With `start`, the runner waits for that
    /// signal before consuming any work.
    pub(crate) fn spawn_managed(
        agent_id: AgentId,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
        managed_admission: ManagedTurnAdmission,
        initial_config: Option<EffectiveAgentConfig>,
        start: Option<flume::Receiver<()>>,
    ) -> (Self, smol::Task<()>) {
        Self::spawn_inner(
            agent_id,
            initial_messages,
            shared_messages,
            backend,
            Some(managed_admission),
            initial_config.map(Arc::new),
            start,
        )
    }

    pub(crate) fn spawn_managed_restored(
        agent_id: AgentId,
        restoration: ActorRestoration,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
        managed_admission: ManagedTurnAdmission,
        config: EffectiveAgentConfig,
        start: flume::Receiver<()>,
    ) -> (Self, smol::Task<()>) {
        Self::spawn_history(
            agent_id,
            History::restored_exact(restoration.history.clone()),
            shared_messages,
            backend,
            Some(managed_admission),
            Some(Arc::new(config)),
            Some(start),
            Some(restoration),
        )
    }

    fn spawn_inner(
        agent_id: AgentId,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
        managed_admission: Option<ManagedTurnAdmission>,
        initial_config: Option<Arc<EffectiveAgentConfig>>,
        start: Option<flume::Receiver<()>>,
    ) -> (Self, smol::Task<()>) {
        Self::spawn_history(
            agent_id,
            History::restored(initial_messages),
            shared_messages,
            backend,
            managed_admission,
            initial_config,
            start,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn spawn_history(
        agent_id: AgentId,
        mut history: History,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
        managed_admission: Option<ManagedTurnAdmission>,
        initial_config: Option<Arc<EffectiveAgentConfig>>,
        start: Option<flume::Receiver<()>>,
        restoration: Option<ActorRestoration>,
    ) -> (Self, smol::Task<()>) {
        let mirror = shared_messages.unwrap_or_else(|| {
            Arc::new(arc_swap::ArcSwap::from_pointee(
                crate::HistorySnapshot::default(),
            ))
        });
        let runtime_journal = managed_admission
            .as_ref()
            .filter(|managed| !managed.temporary)
            .and_then(|managed| managed.manager.upgrade())
            .map(|manager| Arc::clone(&manager.journal));
        let journal = runtime_journal
            .as_ref()
            .filter(|journal| journal.is_persistent())
            .cloned();
        history = if restoration.is_some() {
            history.with_restored_mirror(Arc::clone(&mirror))
        } else {
            history.with_mirror(Arc::clone(&mirror))
        };
        let runtime_incarnation = runtime_journal.as_ref().map(|journal| JournalIncarnation {
            agent: agent_id,
            reservation: managed_admission.as_ref().map_or_else(
                || journal.incarnation(agent_id).reservation,
                |managed| managed.reservation,
            ),
        });
        let journal_incarnation = journal.as_ref().and(runtime_incarnation.clone());
        if let Some(journal) = &runtime_journal {
            history = history.with_journal_bound(
                runtime_incarnation.unwrap(),
                Arc::clone(journal),
                restoration.is_none(),
            );
        }
        let initial_config = initial_config.map(|config| {
            if restoration.is_some() {
                config
            } else {
                Arc::new(config.as_ref().clone().normalize_initial_mode())
            }
        });
        let admission_preparation = backend.admission_preparation();
        let mode_ceiling = managed_admission
            .as_ref()
            .filter(|managed| managed.is_child)
            .and(initial_config.as_deref())
            .map(config::ModeCeiling::new);
        let initial_config = initial_config.map(|config| {
            let authority = mode_ceiling
                .clone()
                .or_else(|| config.mode_authority())
                .unwrap_or_default();
            Arc::new(config.as_ref().clone().with_mode_authority(authority))
        });
        let inner = Arc::new(ActorInner {
            agent_id,
            identity: Arc::new(()),
            #[cfg(any(test, feature = "test-util"))]
            runtime_probes: Mutex::new(Vec::new()),
            state: Mutex::new(ActorState::idle(initial_config)),
            policy_changed: Event::new(),
            drained: Event::new(),
            config_waiters: Mutex::default(),
            queue: Arc::new(ActorQueue::new()),
            outcomes: Mutex::new(HashMap::new()),
            tickets: Mutex::new(HashMap::new()),
            retained_tickets: Mutex::new(HashMap::new()),
            latest_admitted: Mutex::new(None),
            history: mirror,
            isolated_prompt: backend.isolated_prompt(),
            coverage: Mutex::new(HashMap::new()),
            completion_policy: if managed_admission
                .as_ref()
                .is_some_and(|managed| managed.parent_delivery.is_some())
            {
                types::CompletionPolicy::JoinReportingChildren
            } else {
                types::CompletionPolicy::Independent
            },
            managed_admission,
            journal,
            journal_incarnation,
            mode_ceiling,
            offload: backend.offload_store(),
            admission_preparation,
            request_assembler: backend.request_assembler(),
            prepared_readiness: backend.prepared_readiness(),
            context_event_sender: backend.context_event_sender(),
            terminal_checkpoint: backend.terminal_checkpoint(),
            persist_turn_results: backend.persist_turn_results(),
            hold_input_after_failure: backend.hold_input_after_failure(),
            measurement: Mutex::new(
                restoration
                    .as_ref()
                    .and_then(|restoration| restoration.measurement),
            ),
            #[cfg(test)]
            after_pop: Mutex::new(None),
            #[cfg(test)]
            after_close_cut: Mutex::new(None),
            #[cfg(test)]
            after_work_execution: Mutex::new(None),
            #[cfg(any(test, feature = "test-util"))]
            after_finalization_retire: Mutex::new(None),
            #[cfg(test)]
            before_snapshot_state: Mutex::new(None),
            #[cfg(test)]
            after_instruction_take: Mutex::new(None),
            #[cfg(test)]
            stale_preparation: Mutex::new(None),
        });
        if let Some(restoration) = restoration {
            let mut state = inner.state.lock_unpoisoned();
            state.usage = restoration.usage;
            state.input_held = restoration.input_held;
            state.preambles = restoration.preambles;
            state.policy_generation = restoration.generation;
            state.delivery_seen = restoration.delivery_seen.into();
            let latest_continuation = restoration
                .admitted
                .last()
                .map(|admission| admission.turn_id);
            let mut compacts = restoration.compacts.into_iter().peekable();
            for admission in restoration.admitted {
                let turn_id = admission.turn_id;
                while let Some((journal_id, instructions)) =
                    compacts.next_if(|(id, _)| *id < turn_id.makima_id())
                {
                    let run_id = state.reserve_presentation(0);
                    state.push_compact(run_id, instructions, journal_id);
                }
                let ticket = TurnTicket::new(turn_id, Arc::clone(&inner.identity))
                    .with_provenance(admission.provenance);
                state.turn_work.insert(turn_id, admission.work);
                state.next_operation_id = state.next_operation_id.wrapping_add(1);
                let operation_id = state.next_operation_id;
                let presentation = state.reserve_presentation(0);
                let mut inbox = inbox::InstructionInbox::new(ticket.clone(), presentation);
                inbox.operation = operation_id;
                inbox.batchable = crate::batchable(&admission.input);
                if state.input_held {
                    inbox.initial =
                        Some(state.pending_submission(turn_id, &admission.input, false, None));
                }
                for (id, input, notice) in admission.joined {
                    let presentation = state.pending_submission(turn_id, &input, false, notice);
                    let bytes = submission_bytes(&input).unwrap_or(MAX_PENDING_INSTRUCTION_BYTES);
                    inbox.pending.push_back(inbox::InstructionEntry {
                        journal_id: Some(id),
                        presentation,
                        input,
                        provenance: Default::default(),
                        bytes,
                    });
                }
                inbox.drained.push((ticket.provenance().clone(), 0));
                state.instructions.insert(turn_id, inbox);
                inner
                    .tickets
                    .lock_unpoisoned()
                    .insert(turn_id, ticket.clone());
                state.operations.push_back(ActorOperation::Turn {
                    id: operation_id,
                    input: Box::new(admission.input),
                    event_sender: None,
                    correlation: turn_id.to_string(),
                    ticket,
                    policy_constraint: None,
                    identity: ActorWorkIdentity::new(
                        agent_id,
                        ActorWorkKind::Turn {
                            operation_id,
                            turn_id,
                        },
                        presentation,
                    ),
                });
            }
            for (journal_id, instructions) in compacts {
                let run_id = state.reserve_presentation(0);
                state.push_compact(run_id, instructions, journal_id);
            }
            let manager = inner
                .managed_admission
                .as_ref()
                .and_then(|managed| managed.manager.upgrade())
                .map(crate::AgentManagerHandle::from_inner);
            for delivery in restoration.deliveries {
                let source = delivery.result.outcome.agent_id();
                let turn = delivery.result.outcome.turn_id();
                let work = manager.as_ref().map_or_else(Vec::new, |manager| {
                    manager.take_delivery_work(agent_id, source, turn)
                });
                delivery::restore_pending(&mut state, delivery, work);
            }
            let mut outcomes = inner.outcomes.lock_unpoisoned();
            let mut tickets = inner.retained_tickets.lock_unpoisoned();
            for result in restoration
                .results
                .into_iter()
                .rev()
                .take(MAX_STORED_TURN_RESULTS)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
            {
                let turn = result.outcome.turn_id();
                state.latest = Some(result.outcome.clone());
                state.retained_order.push_back(turn);
                outcomes.insert(turn, result.outcome.clone());
                tickets.insert(
                    turn,
                    TurnTicket::from_result_for_actor(result, Arc::clone(&inner.identity)),
                );
                *inner.latest_admitted.lock_unpoisoned() = Some(turn);
                inner.coverage.lock_unpoisoned().insert(turn, None);
            }
            if let Some(turn) = latest_continuation {
                *inner.latest_admitted.lock_unpoisoned() = Some(turn);
            }
        }
        let actor = Arc::downgrade(&inner);
        history = history.with_user_input_check(Arc::new(move || {
            let Some(inner) = actor.upgrade() else {
                return false;
            };
            let mut state = inner.state.lock_unpoisoned();
            let explicit_user = state
                .processing
                .as_ref()
                .and_then(|processing| processing.turn_id)
                .and_then(|turn| state.instructions.get(&turn))
                .is_some_and(|inbox| {
                    inbox.ticket.provenance().origin == TurnOrigin::User
                        || inbox
                            .drained
                            .iter()
                            .any(|(provenance, _)| provenance.origin == TurnOrigin::User)
                });
            if explicit_user && inner.journal.is_none() {
                state.delivery_held = false;
                state.delivery_suspended = false;
            }
            explicit_user
        }));
        let wake = Arc::new(runner::WakeFlag::new());
        let handle = Self {
            inner: Arc::clone(&inner),
            wake: Arc::clone(&wake),
        };
        let deferred_handle = handle.clone();
        let task = smol::spawn(async move {
            if let Some(start) = start {
                let started =
                    futures_lite::future::or(async { start.recv_async().await.is_ok() }, async {
                        loop {
                            let listener = inner.policy_changed.listen();
                            if inner.state.lock_unpoisoned().lifecycle != ActorLifecycle::Open {
                                return false;
                            }
                            listener.await;
                        }
                    })
                    .await;
                if !started {
                    deferred_handle.close();
                    return;
                }
            }
            {
                let mut state = inner.state.lock_unpoisoned();
                drive_operations(&inner, &mut state);
            }
            drop(deferred_handle);
            runner::Runner::new(inner, history, backend, wake)
                .run()
                .await;
        });
        (handle, task)
    }

    pub fn configure_restored_parent_delivery(&self, auto_deliver: bool) -> Result<(), ActorError> {
        let managed = self
            .inner
            .managed_admission
            .as_ref()
            .ok_or(ActorError::Busy)?;
        let manager = managed
            .manager
            .upgrade()
            .map(crate::AgentManagerHandle::from_inner)
            .ok_or(ActorError::Busy)?;
        let incarnation = manager
            .incarnation(self.agent_id())
            .map_err(|_| ActorError::Busy)?;
        if incarnation.reservation != managed.reservation {
            return Err(ActorError::Busy);
        }
        manager
            .validate_activation(&incarnation)
            .map_err(|_| ActorError::Busy)?;
        self.configure_parent_delivery_inner(auto_deliver, true)
    }

    /// Sets child-result routing before any work is admitted.
    pub fn configure_parent_delivery(&self, auto_deliver: bool) -> Result<(), ActorError> {
        self.configure_parent_delivery_inner(auto_deliver, false)
    }

    fn configure_parent_delivery_inner(
        &self,
        auto_deliver: bool,
        restoring: bool,
    ) -> Result<(), ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        if (!restoring && state.next_operation_id != 0) || state.parent_delivery_policy.is_some() {
            return Err(ActorError::Busy);
        }
        if let Some(work) = self
            .inner
            .managed_admission
            .as_ref()
            .and_then(|managed| managed.work.as_ref())
        {
            work.set_reporting(auto_deliver)
                .map_err(|error| ActorError::WorkAdmission(error.to_string()))?;
        }
        state.parent_delivery_policy = Some(delivery::ParentDeliveryPolicy { auto_deliver });
        Ok(())
    }

    pub fn agent_id(&self) -> AgentId {
        self.inner.agent_id
    }

    /// Any admitted turn whose ticket has not resolved, including one retired
    /// but still publishing its delivery.
    pub(crate) fn unsettled_ticket(&self) -> Option<TurnTicket> {
        let active = self
            .inner
            .tickets
            .lock_unpoisoned()
            .values()
            .find(|ticket| ticket.peek().is_none())
            .cloned();
        active.or_else(|| {
            self.inner
                .retained_tickets
                .lock_unpoisoned()
                .values()
                .find(|ticket| ticket.peek().is_none())
                .cloned()
        })
    }

    /// Whether settled turns are published to the recorded parent's inbox.
    pub(crate) fn reports_to_parent(&self) -> bool {
        self.inner
            .managed_admission
            .as_ref()
            .is_some_and(|managed| managed.parent_delivery.is_some())
            && self
                .inner
                .state
                .lock_unpoisoned()
                .parent_delivery_policy
                .as_ref()
                .is_some_and(|policy| policy.auto_deliver)
    }

    pub(crate) fn isolated_snapshot(&self) -> Result<IsolatedSnapshot, IsolatedTurnError> {
        let state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle).into());
        }
        if state.policy.is_none() {
            return Err(IsolatedTurnError::NoConfig);
        }
        Ok(IsolatedSnapshot {
            history: self.inner.history.load_full(),
            prompt: self.inner.isolated_prompt.clone(),
        })
    }

    pub(crate) async fn wait_closed(&self) {
        loop {
            let changed = self.inner.policy_changed.listen();
            if self.lifecycle() != ActorLifecycle::Open {
                return;
            }
            changed.await;
        }
    }

    pub(crate) fn lifecycle(&self) -> ActorLifecycle {
        self.inner.state.lock_unpoisoned().lifecycle
    }

    /// Captures the nominal processing turn, including the pop/install gap.
    #[cfg(test)]
    pub(crate) fn processing_turn_id(&self) -> Option<TurnId> {
        self.inner
            .state
            .lock_unpoisoned()
            .processing
            .as_ref()
            .and_then(|processing| processing.turn_id)
    }

    pub fn cancel_local(&self, displayed: u64) -> (Option<TurnId>, u64) {
        let mut state = self.inner.state.lock_unpoisoned();
        let cut = self.capture_local_cancel(&mut state, displayed);
        drop(state);
        let captured = (cut.turn_id, cut.fence);
        self.settle_local_cancel(cut);
        captured
    }

    pub(crate) fn capture_local_cancel(
        &self,
        state: &mut ActorState,
        displayed: u64,
    ) -> LocalCancellationCut {
        state.stop_tools("cancelled");
        state.cancel_prepared_where(|turn| turn.is_some());
        let turn_id = state
            .processing
            .as_ref()
            .and_then(|processing| processing.turn_id)
            .or(match state.status {
                ActorStatus::Running(id) => Some(id),
                ActorStatus::Idle | ActorStatus::Compacting(_) => None,
            });
        if let Some(processing) = &mut state.processing
            && (processing.turn_id.is_some() || processing.compact)
        {
            processing
                .cancellation_reason
                .get_or_insert(TurnCancellationReason::User);
        }
        let deliveries: HashSet<_> = state.delivery_runs.keys().copied().collect();
        state.cut_inboxes(|id| !deliveries.contains(&id));
        state.cancellation_generation = state.cancellation_generation.wrapping_add(1);
        let deferred = state.drain_work_except(|work| match work {
            ActorOperation::Turn { ticket, .. } => deliveries.contains(&ticket.turn_id()),
            ActorOperation::Prepared(pending) => pending.turn.is_none(),
            _ => true,
        });
        let compacting = matches!(state.status, ActorStatus::Compacting(_));
        if (turn_id.is_some() || compacting)
            && let Some(active) = state.active.take()
        {
            active.fire(TurnCancellationReason::User);
        }
        let drained = self.inner.queue.drain_except(|work| {
            !matches!(work,
            ActorWork::Turn(admission) if !deliveries.contains(&admission.turn_id))
        });
        drive_operations(&self.inner, state);
        LocalCancellationCut {
            turn_id,
            fence: state.reserve_presentation(displayed),
            deferred,
            drained,
        }
    }

    pub(crate) fn settle_local_cancel(&self, cut: LocalCancellationCut) {
        settle_deferred(&self.inner, cut.deferred, TurnCancellationReason::User);
        terminalize_work(&self.inner, cut.drained, TurnCancellationReason::User);
        self.clear_empty_input_hold();
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn runtime_barrier(&self) -> Result<ActorRuntimeProbe, ActorError> {
        let (send, receive) = flume::bounded(1);
        {
            let state = self.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open {
                return Err(lifecycle_error(state.lifecycle));
            }
            self.inner.runtime_probes.lock_unpoisoned().push(send);
            self.inner.queue.notify();
        }
        receive.recv_async().await.map_err(|_| ActorError::Closed)
    }

    pub fn pending_queue(&self) -> Vec<PendingQueueEntry> {
        let state = self.inner.state.lock_unpoisoned();
        let messages = |turn_id| {
            state
                .instructions
                .get(&turn_id)
                .map_or_else(Vec::new, |inbox| {
                    inbox
                        .initial
                        .iter()
                        .cloned()
                        .chain(inbox.pending.iter().map(|entry| entry.presentation.clone()))
                        .map(PendingQueueEntry::Message)
                        .collect()
                })
        };
        let mut entries = state
            .processing
            .as_ref()
            .and_then(|work| work.turn_id)
            .map_or_else(Vec::new, messages);
        entries.extend(self.inner.queue.project_pending(&messages));
        entries.extend(
            state
                .operations
                .iter()
                .flat_map(|operation| match operation {
                    ActorOperation::Turn { ticket, .. } => messages(ticket.turn_id()),
                    ActorOperation::Compact {
                        id,
                        run_id,
                        instructions,
                        ..
                    } => vec![PendingQueueEntry::Compact {
                        operation_id: *id,
                        run_id: *run_id,
                        instructions: instructions.clone(),
                    }],
                    _ => Vec::new(),
                }),
        );
        entries
    }

    /// Journals the removal before dropping the request, so a removal that
    /// cannot be saved leaves it queued and returns `None`, like
    /// [`Self::remove_submission`]. Its handle resolves once the removal is
    /// on disk.
    pub fn remove_pending_compact(&self, operation_id: u64) -> Option<PendingQueueEntry> {
        let mut state = self.inner.state.lock_unpoisoned();
        let deferred = state
            .operations
            .iter()
            .enumerate()
            .find_map(|(index, operation)| match operation {
                ActorOperation::Compact { id, journal_id, .. } if *id == operation_id => {
                    Some((index, *journal_id))
                }
                _ => None,
            });
        let journal_id = match deferred {
            Some((_, journal_id)) => journal_id,
            None => self.inner.queue.compact_journal_id(operation_id)?,
        };
        if let Err(error) = self
            .inner
            .record_compacts_settled(state.policy_generation, [journal_id])
        {
            tracing::warn!(%error, agent_id = %self.inner.agent_id, operation_id, "queued compact removal could not be journaled");
            return None;
        }
        let Some((index, _)) = deferred else {
            let removed = self.inner.queue.remove_compact(operation_id);
            self.inner
                .report_cancelled_compacts(&mut state, vec![journal_id], Ok(()));
            return removed;
        };
        let Some(ActorOperation::Compact {
            run_id,
            instructions,
            ..
        }) = state.operations.remove(index)
        else {
            return None;
        };
        self.inner
            .report_cancelled_compacts(&mut state, vec![journal_id], Ok(()));
        drive_operations(&self.inner, &mut state);
        Some(PendingQueueEntry::Compact {
            operation_id,
            run_id,
            instructions,
        })
    }

    /// Cancels the compaction {handle} waits for, whether it is queued or
    /// running. Its handle resolves `cancelled` unless it already settled.
    pub fn cancel_compaction(&self, handle: &CompactionHandle) {
        self.cancel_correlation(
            &run_correlation(handle.run_id()),
            TurnCancellationReason::User,
        );
    }

    pub(crate) fn record_preamble(&self, message: String) -> Result<(), ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        let id = MakimaId::generate();
        self.inner.record_input_change(
            state.policy_generation,
            StateChange::Preamble {
                id,
                message: message.clone(),
            },
        )?;
        state.preambles.push((id, message));
        Ok(())
    }

    pub fn input_held(&self) -> bool {
        self.inner.state.lock_unpoisoned().input_held
    }

    /// Whether a standalone compaction runs, waits for a permit, or is
    /// queued: input submitted now waits behind it.
    pub fn compaction_pending(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        matches!(state.status, ActorStatus::Compacting(_))
            || state
                .operations
                .iter()
                .any(|operation| matches!(operation, ActorOperation::Compact { .. }))
    }

    pub fn pending_submissions(&self) -> Vec<PendingSubmission> {
        let state = self.inner.state.lock_unpoisoned();
        let mut pending: Vec<_> = state
            .instructions
            .values()
            .flat_map(|inbox| {
                inbox
                    .initial
                    .iter()
                    .cloned()
                    .chain(inbox.pending.iter().map(|entry| entry.presentation.clone()))
            })
            .collect();
        pending.sort_by_key(|submission| submission.id);
        pending
    }

    pub fn remove_submission(&self, id: SubmissionId) -> Option<PendingSubmission> {
        let mut state = self.inner.state.lock_unpoisoned();
        let turn_id = state.instructions.iter().find_map(|(turn_id, inbox)| {
            (inbox.initial.as_ref().is_some_and(|entry| entry.id == id)
                || inbox
                    .pending
                    .iter()
                    .any(|entry| entry.presentation.id == id))
            .then_some(*turn_id)
        })?;
        let generation = state.policy_generation;
        let inbox = state.instructions.get_mut(&turn_id)?;
        if let Some(index) = inbox
            .pending
            .iter()
            .position(|entry| entry.presentation.id == id)
        {
            if let Some(id) = inbox.pending[index].journal_id {
                self.inner
                    .record_input_change(
                        generation,
                        StateChange::JoinedInput {
                            turn: turn_id,
                            id,
                            input: None,
                        },
                    )
                    .ok()?;
            }
            return inbox.pending.remove(index).map(|entry| entry.presentation);
        }
        // Initial input is held by the operation until the runner commits it.
        if state
            .processing
            .as_ref()
            .is_some_and(|work| work.turn_id == Some(turn_id))
        {
            return None;
        }
        if state.preparing.is_some_and(|operation| {
            state.operations.iter().any(|work| {
                matches!(work, ActorOperation::Turn { id, ticket, .. }
                if *id == operation && ticket.turn_id() == turn_id)
            })
        }) {
            return None;
        }
        if self.inner.queue.has_prepared_turn(turn_id) {
            return None;
        }
        if let Some(entry) = state.instructions.get(&turn_id)?.pending.front()
            && let Some(id) = entry.journal_id
        {
            self.inner
                .record_input_change(
                    state.policy_generation,
                    StateChange::TurnInput {
                        turn: turn_id,
                        input: Some(serde_json::to_value(&entry.input).ok()?),
                        promoted: Some(id),
                        preambles: Vec::new(),
                    },
                )
                .ok()?;
        }
        let submission = state.instructions.get_mut(&turn_id)?.initial.take()?;
        if let Some(entry) = state.instructions.get_mut(&turn_id)?.pending.pop_front() {
            let replacement = if let Some(ActorOperation::Turn { input, .. }) = state.operations.iter_mut()
                .find(|work| matches!(work, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == turn_id))
            {
                **input = entry.input;
                Ok(())
            } else {
                self.inner.queue.replace_turn_input(turn_id, entry.input)
            };
            if replacement.is_ok() {
                let inbox = state.instructions.get_mut(&turn_id)?;
                inbox.initial = Some(entry.presentation);
                inbox.drained.clear();
                inbox.drained.push((entry.provenance, entry.bytes));
                return Some(submission);
            }
            return None;
        }
        let cut = self
            .capture_turn_cancel(&mut state, turn_id, TurnCancellationReason::User)
            .ok()?;
        drop(state);
        self.settle_turn_cancel(cut, TurnCancellationReason::User);
        Some(submission)
    }

    pub fn presentation_id(&self) -> u64 {
        self.inner.state.lock_unpoisoned().presentation
    }

    pub fn observe_presentation(&self, id: u64) {
        let mut state = self.inner.state.lock_unpoisoned();
        state.presentation = state.presentation.max(id);
    }

    pub fn reserve_presentation(&self, displayed: u64) -> u64 {
        self.inner
            .state
            .lock_unpoisoned()
            .reserve_presentation(displayed)
    }

    pub fn allocate_processing_presentation(
        &self,
        turn_id: TurnId,
        displayed: Option<u64>,
    ) -> Result<u64, ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        let processing = state
            .processing
            .as_ref()
            .filter(|processing| processing.turn_id == Some(turn_id))
            .ok_or(ActorError::UnknownTurn(turn_id))?;
        if processing.cancellation_reason.is_some() {
            return Err(ActorError::PolicyCancelled);
        }
        if displayed == Some(state.presentation) {
            return Ok(state.presentation);
        }
        state.presentation += 1;
        Ok(state.presentation)
    }

    pub fn identity(&self) -> Arc<()> {
        Arc::clone(&self.inner.identity)
    }

    /// Tags every later event with this actor's id for a whole-graph
    /// subscriber.
    pub(crate) fn attach_graph_observer(&self, sender: flume::Sender<(AgentId, ActorEvent)>) {
        let mut state = self.inner.state.lock_unpoisoned();
        if !state.close_emitted() {
            state.graph_observers.push((self.inner.agent_id, sender));
        }
    }

    /// Whether close has settled, including publication of terminal tickets.
    pub fn close_emitted(&self) -> bool {
        self.inner.state.lock_unpoisoned().close_emitted()
    }

    pub fn subscribe_events(&self) -> flume::Receiver<ActorEvent> {
        let (sender, receiver) = flume::unbounded();
        let mut state = self.inner.state.lock_unpoisoned();
        if !state.close_emitted() {
            state.event_observers.push(sender);
        }
        receiver
    }

    /// The ticket of the most recently admitted turn, whatever admitted it,
    /// while it is live or retained.
    pub(crate) fn history_epoch(&self) -> u64 {
        self.inner.history.load().epoch
    }

    pub fn latest_ticket(&self) -> Option<TurnTicket> {
        let turn_id = (*self.inner.latest_admitted.lock_unpoisoned())?;
        self.turn_ticket(turn_id)
    }

    pub fn turn_ticket(&self, turn_id: TurnId) -> Option<TurnTicket> {
        self.inner
            .tickets
            .lock_unpoisoned()
            .get(&turn_id)
            .cloned()
            .or_else(|| {
                self.inner
                    .retained_tickets
                    .lock_unpoisoned()
                    .get(&turn_id)
                    .cloned()
            })
    }

    /// Builds a follower from the current config (`None` before the first)
    /// and runs it on every later commit until the actor closes. Both happen
    /// under the actor lock, so no commit falls between them.
    pub(crate) fn follow_config(
        &self,
        start: impl FnOnce(Option<&EffectiveAgentConfig>) -> ConfigFollower,
    ) {
        let mut state = self.inner.state.lock_unpoisoned();
        let follower = start(state.policy.as_deref());
        if !state.close_emitted() {
            state.config_followers.push(follower);
        }
    }

    /// Runs `read` on the committed config (`None` before the first, or once
    /// the actor closed) under the actor lock, ordered with every commit.
    pub(crate) fn with_committed_config<R>(
        &self,
        read: impl FnOnce(Option<&EffectiveAgentConfig>) -> R,
    ) -> R {
        let state = self.inner.state.lock_unpoisoned();
        read(state.policy.as_deref().filter(|_| !state.close_emitted()))
    }

    pub fn subscribe_config_commits(&self) -> flume::Receiver<ConfigCommit> {
        let (sender, receiver) = flume::unbounded();
        let mut state = self.inner.state.lock_unpoisoned();
        if !state.close_emitted() {
            state.config_observers.push(sender);
        }
        receiver
    }

    pub(crate) fn same_actor(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner.identity, &other.inner.identity)
    }

    pub(crate) fn owns_ticket(&self, ticket: &TurnTicket) -> bool {
        ticket.belongs_to(&self.inner.identity)
    }

    #[cfg(test)]
    pub(crate) fn pause_after_next_pop(&self) -> (flume::Receiver<()>, flume::Sender<()>) {
        let (popped_tx, popped_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        *self.inner.after_pop.lock_unpoisoned() = Some((popped_tx, release_rx));
        (popped_rx, release_tx)
    }

    #[cfg(test)]
    pub(crate) fn pause_before_next_snapshot_state(
        &self,
    ) -> (flume::Receiver<()>, flume::Sender<()>) {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        *self.inner.before_snapshot_state.lock_unpoisoned() = Some((entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    /// Runs {probe} once, right after a turn's inbox next hands out its
    /// instructions and before anything else touches the actor.
    #[cfg(test)]
    pub(crate) fn after_next_instruction_take(&self, probe: Box<dyn FnOnce() + Send>) {
        *self.inner.after_instruction_take.lock_unpoisoned() = Some(probe);
    }

    /// Pauses the next turn finalization after its final observation is
    /// published and before its terminal outcome is recorded.
    #[cfg(any(test, feature = "test-util"))]
    pub fn pause_after_next_finalization_retire(&self) -> (flume::Receiver<()>, flume::Sender<()>) {
        let (retired_tx, retired_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        *self.inner.after_finalization_retire.lock_unpoisoned() = Some((retired_tx, release_rx));
        (retired_rx, release_tx)
    }

    /// Admits one turn. Preparation runs before the actor state lock; the
    /// admission and close decision then linearize under that lock, so a
    /// concurrent `close()`/`shutdown()` cannot admit after the queue drains.
    pub fn admit_turn(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
    ) -> Result<TurnTicket, ActorError> {
        self.admit_turn_with_options(
            input,
            event_sender,
            correlation,
            TurnAdmissionOptions::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn admit_turn_if_idle(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        after_turn: Option<TurnId>,
    ) -> Result<TurnTicket, ActorError> {
        self.admit_turn_with_options(
            input,
            event_sender,
            correlation,
            TurnAdmissionOptions {
                idle_only: true,
                after_turn,
                ..TurnAdmissionOptions::default()
            },
        )
    }

    /// Starts ordinary work or steers its open instruction admission. The host
    /// must authorize the sender before calling; provenance never changes the
    /// execution's original authority. Lock order is actor state, then queue or
    /// tickets. No policy callback or backend operation runs under these locks.
    pub fn submit(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<TurnTicket, ActorError> {
        self.submit_presented(input, event_sender, correlation, options)
            .map(|(ticket, _)| ticket)
    }

    /// `submit`, also returning the presentation the input landed under: the
    /// open turn it folded into, or the new turn's.
    pub fn submit_presented(
        &self,
        mut input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<(TurnTicket, u64), ActorError> {
        let bytes = submission_bytes(&input)?;
        let batchable = crate::batchable(&input);
        if bytes > MAX_PENDING_INSTRUCTION_BYTES {
            return Err(ActorError::InstructionOverflow);
        }
        loop {
            let mut state = self.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open {
                return Err(lifecycle_error(state.lifecycle));
            }
            self.inner.validate_effect_admission()?;
            let active =
                state
                    .processing
                    .as_ref()
                    .and_then(|work| work.turn_id)
                    .or(match state.status {
                        ActorStatus::Running(id) => Some(id),
                        ActorStatus::Idle | ActorStatus::Compacting(_) => None,
                    });
            let target = active
                .filter(|_| !state.input_held)
                .filter(|id| {
                    state.instructions.get(id).is_some_and(|inbox| {
                        inbox.open
                            && batchable
                            && inbox.batchable
                            && match (&inbox.policy, &state.policy) {
                                (Some(active), Some(current)) => Arc::ptr_eq(active, current),
                                (None, None) => true,
                                _ => false,
                            }
                            && !state
                                .operations
                                .iter()
                                .any(|work| work.id() > inbox.operation)
                            && self.inner.queue.is_empty()
                    })
                })
                .or_else(|| {
                    state.instructions.iter().find_map(|(id, inbox)| {
                        (!state.input_held
                            && inbox.open
                            && batchable
                            && inbox.batchable
                            && inbox.submit_operation == Some(state.next_operation_id))
                        .then_some(*id)
                    })
                });
            if let Some(target) = target.filter(|_| {
                options.provenance.origin != TurnOrigin::User || state.preambles.is_empty()
            }) {
                if options.idle_only || options.after_turn.is_some() {
                    return Err(ActorError::Busy);
                }
                if state.cancelled_correlations.contains_key(&correlation) {
                    return Err(ActorError::Busy);
                }
                let deferred_constraint = options.policy_constraint.is_some()
                    && state
                        .instructions
                        .get(&target)
                        .is_some_and(|inbox| inbox.policy.is_none());
                if let Some(constraint) = &options.policy_constraint
                    && !deferred_constraint
                {
                    let generation = state.policy_generation;
                    let operation_boundary = state.next_operation_id;
                    let policy = state.instructions[&target].policy.clone().unwrap();
                    drop(state);
                    constraint(&policy).map_err(ActorError::InvalidConfig)?;
                    state = self.inner.state.lock_unpoisoned();
                    if state.input_held
                        || (options.provenance.origin == TurnOrigin::User
                            && !state.preambles.is_empty())
                        || state.policy_generation != generation
                        || state.next_operation_id != operation_boundary
                        || state.cancelled_correlations.contains_key(&correlation)
                        || state.lifecycle != ActorLifecycle::Open
                        || state.instructions.get(&target).is_none_or(|inbox| {
                            !inbox.open
                                || !batchable
                                || !inbox.batchable
                                || (inbox.submit_operation != Some(operation_boundary)
                                    && (state
                                        .operations
                                        .iter()
                                        .any(|work| work.id() > inbox.operation)
                                        || !self.inner.queue.is_empty()
                                        || inbox
                                            .policy
                                            .as_ref()
                                            .zip(state.policy.as_ref())
                                            .is_some_and(|(active, current)| {
                                                !Arc::ptr_eq(active, current)
                                            })))
                        })
                    {
                        continue;
                    }
                }
                state.check_instruction_capacity(bytes)?;
                if deferred_constraint && !state.operations.iter().any(
                    |work| matches!(work, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == target),
                ) {
                    return Err(ActorError::PolicyPending);
                }
                let journal_id = if self.inner.journal.is_some() {
                    let id = MakimaId::generate();
                    let payload =
                        serde_json::to_value(&input).map_err(|_| ActorError::InvalidInstruction)?;
                    self.inner.record_input_change(
                        state.policy_generation,
                        StateChange::JoinedInput {
                            turn: target,
                            id,
                            input: Some(StoredJoinedInput {
                                input: payload,
                                mcp_startup_notice: options.mcp_startup_notice,
                            }),
                        },
                    )?;
                    Some(id)
                } else {
                    None
                };
                if deferred_constraint {
                    let Some(ActorOperation::Turn { policy_constraint, .. }) = state.operations.iter_mut()
                        .find(|work| matches!(work, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == target))
                    else {
                        return Err(ActorError::PolicyPending);
                    };
                    let constraint = options.policy_constraint.as_ref().unwrap().clone();
                    let previous = policy_constraint.take();
                    *policy_constraint = Some(Arc::new(move |policy| {
                        if let Some(previous) = &previous {
                            previous(policy)?;
                        }
                        constraint(policy)
                    }));
                }
                if let Some(processing) = &mut state.processing
                    && processing.turn_id == Some(target)
                    && !processing.correlations.contains(&correlation)
                {
                    processing.correlations.push(correlation.clone());
                }
                let presentation = state.pending_submission(
                    target,
                    &input,
                    options.already_displayed,
                    options.mcp_startup_notice,
                );
                let inbox = state
                    .instructions
                    .get_mut(&target)
                    .expect("target checked under actor lock");
                if !inbox.correlations.contains(&correlation) {
                    inbox.correlations.push(correlation.clone());
                }
                inbox.pending.push_back(inbox::InstructionEntry {
                    journal_id,
                    presentation,
                    input,
                    provenance: options.provenance,
                    bytes,
                });
                return Ok((inbox.ticket.clone(), inbox.presentation));
            }
            if options.existing_only {
                return Err(ActorError::Busy);
            }
            if (options.idle_only || options.after_turn.is_some())
                && (state.idle.is_some() || state.has_pending_work(&self.inner.queue))
            {
                return Err(ActorError::Busy);
            }
            if let Some(after) = options.after_turn
                && state.latest.as_ref().map(TurnOutcome::turn_id) != Some(after)
            {
                return Err(ActorError::StaleTurn);
            }
            if self.inner.tickets.lock_unpoisoned().len() >= MAX_STORED_TURN_RESULTS {
                return Err(ActorError::InstructionOverflow);
            }
            let work = self.inner.reserve_turn_work(&state)?;
            let turn_id = TurnId::generate();
            let ticket = TurnTicket::new(turn_id, Arc::clone(&self.inner.identity))
                .with_provenance(options.provenance);
            let reason = state.cancelled_correlations.get(&correlation).copied();
            let bytes =
                self.inner
                    .admit_input(&mut state, ticket.clone(), &mut input, reason.is_none())?;
            state.turn_work.insert(turn_id, work);
            state.next_operation_id = state.next_operation_id.wrapping_add(1);
            let id = state.next_operation_id;
            let presentation_id = state.adopt_presentation(options.displayed_presentation);
            let identity = ActorWorkIdentity::new(
                self.inner.agent_id,
                ActorWorkKind::Turn {
                    operation_id: id,
                    turn_id,
                },
                presentation_id,
            );
            let mut inbox = inbox::InstructionInbox::new(ticket.clone(), presentation_id);
            inbox.drained.push((ticket.provenance().clone(), bytes));
            inbox.submit_operation = Some(id);
            inbox.operation = id;
            inbox.batchable = batchable;
            inbox.initial = Some(state.pending_submission(
                turn_id,
                &input,
                options.already_displayed,
                options.mcp_startup_notice,
            ));
            state.delivery_suspended = false;
            state.instructions.insert(turn_id, inbox);
            let work = ActorOperation::Turn {
                id,
                input: Box::new(input),
                event_sender,
                correlation,
                ticket: ticket.clone(),
                policy_constraint: options.policy_constraint,
                identity,
            };
            if let Some(reason) = reason {
                state.cut_inbox(turn_id);
                drop(state);
                settle_deferred(&self.inner, vec![work], reason);
            } else {
                state.operations.push_back(work);
                drive_operations(&self.inner, &mut state);
            }
            return Ok((ticket, presentation_id));
        }
    }

    pub fn admit_turn_with_options(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<TurnTicket, ActorError> {
        self.admit_turn_presented(input, event_sender, correlation, options)
            .map(|(ticket, _)| ticket)
    }

    pub(crate) fn admit_turn_presented(
        &self,
        mut input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<(TurnTicket, u64), ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        if (options.idle_only || options.after_turn.is_some())
            && (state.idle.is_some() || state.has_pending_work(&self.inner.queue))
        {
            return Err(ActorError::Busy);
        }
        if let Some(fence) = &options.tool_fence
            && (!options.idle_only
                || options.after_turn.is_none()
                || (!state.delivery_suspended && !state.deliveries.is_empty())
                || !state.matches_tool_idle_fence(fence, self.inner.history.load().epoch))
        {
            return Err(ActorError::StaleTurn);
        }
        if let Some(after) = options.after_turn
            && state.latest.as_ref().map(TurnOutcome::turn_id) != Some(after)
        {
            return Err(ActorError::StaleTurn);
        }
        if self.inner.tickets.lock_unpoisoned().len() >= MAX_STORED_TURN_RESULTS {
            return Err(ActorError::InstructionOverflow);
        }
        let work = self.inner.reserve_turn_work(&state)?;
        let turn_id = TurnId::generate();
        let ticket = TurnTicket::new(turn_id, Arc::clone(&self.inner.identity))
            .with_provenance(options.provenance);
        let reason = state.cancelled_correlations.get(&correlation).copied();
        let bytes =
            self.inner
                .admit_input(&mut state, ticket.clone(), &mut input, reason.is_none())?;
        state.turn_work.insert(turn_id, work);
        state.delivery_suspended = false;
        state.next_operation_id = state.next_operation_id.wrapping_add(1);
        let after = state.next_operation_id;
        let presentation_id = state.adopt_presentation(options.displayed_presentation);
        state.instructions.insert(
            turn_id,
            inbox::InstructionInbox::new(ticket.clone(), presentation_id),
        );
        let identity = ActorWorkIdentity::new(
            self.inner.agent_id,
            ActorWorkKind::Turn {
                operation_id: after,
                turn_id,
            },
            presentation_id,
        );
        let presentation = state.pending_submission(
            turn_id,
            &input,
            options.already_displayed,
            options.mcp_startup_notice,
        );
        if let Some(inbox) = state.instructions.get_mut(&turn_id) {
            inbox.initial = Some(presentation);
            inbox.drained.push((ticket.provenance().clone(), bytes));
            inbox.operation = after;
        }
        let work = ActorOperation::Turn {
            id: after,
            input: Box::new(input),
            event_sender,
            correlation,
            ticket: ticket.clone(),
            policy_constraint: options.policy_constraint,
            identity,
        };
        if let Some(reason) = reason {
            drop(state);
            settle_deferred(&self.inner, vec![work], reason);
        } else {
            state.operations.push_back(work);
            drive_operations(&self.inner, &mut state);
        }
        Ok((ticket, presentation_id))
    }

    /// Installs a policy snapshot for subsequent admissions.
    pub fn effective_config(&self) -> Option<Arc<EffectiveAgentConfig>> {
        self.inner.state.lock_unpoisoned().policy.clone()
    }

    /// The request this agent's next turn would send, assembled under its
    /// committed policy without admitting a turn, and under its running
    /// {turn} when given. Context updates the admission computes are
    /// discarded.
    pub async fn assemble_request_inputs(
        &self,
        turn: Option<CurrentManagedTurn>,
    ) -> Result<RequestInputs, ActorError> {
        assemble_request_inputs(&self.inner, turn, None).await
    }

    /// Checks a resolved mode against the child's immutable creation ceiling.
    /// Root actors have no mode ceiling.
    pub fn validate_mode_change(
        &self,
        mode: &AgentMode,
        mode_def: &ModeDef,
    ) -> Result<(), ActorError> {
        match &self.inner.mode_ceiling {
            Some(ceiling) => ceiling.validate(mode, Some(mode_def)),
            None => Ok(()),
        }
    }

    pub fn config_snapshot(&self) -> Option<ConfigCommit> {
        let state = self.inner.state.lock_unpoisoned();
        state.policy.clone().map(|config| ConfigCommit {
            identity: Arc::clone(&self.inner.identity),
            generation: state.policy_generation,
            config,
        })
    }

    pub fn policy_snapshot(&self) -> Option<Arc<RunSettings>> {
        self.effective_config()
            .map(|config| Arc::new(config.settings.clone()))
    }

    pub fn initialize_config(&self, config: EffectiveAgentConfig) -> Result<u64, ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(match state.lifecycle {
                ActorLifecycle::Closed => ActorError::Closed,
                ActorLifecycle::Shutdown => ActorError::Shutdown,
                ActorLifecycle::Open => unreachable!(),
            });
        }
        if state.policy.is_some()
            || state.status != ActorStatus::Idle
            || !state.operations.is_empty()
            || !self.inner.queue.is_empty()
        {
            return Err(ActorError::PolicyPending);
        }
        if matches!(config.mode, crate::AgentMode::Custom(_)) && config.mode_def.is_none() {
            return Err(ActorError::InvalidConfig(
                "custom mode requires a resolved definition".into(),
            ));
        }
        let config = Arc::new(config.normalize_initial_mode());
        if matches!(config.mode, crate::AgentMode::Plan(_)) {
            state.stop_tools("plan mode");
        }
        state.policy = Some(Arc::clone(&config));
        state.config_followers.retain_mut(|follow| follow(&config));
        let generation = state.policy_generation;
        state.emit(ActorEvent::Config(ConfigCommit {
            identity: Arc::clone(&self.inner.identity),
            generation,
            config,
        }));
        Ok(generation)
    }

    pub fn push_control(
        &self,
        name: String,
        correlation: String,
        payload: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Result<(), ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        self.inner.validate_effect_admission()?;
        state.next_operation_id = state.next_operation_id.wrapping_add(1);
        let id = state.next_operation_id;
        let presentation_id = state.reserve_presentation(0);
        state.operations.push_back(ActorOperation::Control {
            id,
            control: ControlWork {
                name,
                correlation,
                work: ActorWorkIdentity::new(
                    self.inner.agent_id,
                    ActorWorkKind::Control { operation_id: id },
                    presentation_id,
                ),
                payload,
            },
        });
        drive_operations(&self.inner, &mut state);
        Ok(())
    }

    /// Queues a standalone compaction and returns the handle its settlement
    /// resolves. A compact whose run was precancelled settles `cancelled`
    /// at once instead of queueing.
    pub fn push_compact(
        &self,
        run_id: u64,
        instructions: Option<String>,
    ) -> Result<CompactionHandle, ActorError> {
        self.push_compact_reported(run_id, instructions, false)
    }

    /// [`Self::push_compact`] for a caller whose own result reports the
    /// compaction's cost when {reported}.
    pub(crate) fn push_compact_reported(
        &self,
        run_id: u64,
        instructions: Option<String>,
        reported: bool,
    ) -> Result<CompactionHandle, ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(match state.lifecycle {
                ActorLifecycle::Closed => ActorError::Closed,
                ActorLifecycle::Shutdown => ActorError::Shutdown,
                ActorLifecycle::Open => unreachable!(),
            });
        }
        self.inner.validate_effect_admission()?;
        let journal_id = MakimaId::generate();
        if state
            .cancelled_correlations
            .contains_key(&run_correlation(run_id))
        {
            let handle = state.register_compaction(run_id, journal_id);
            if reported {
                handle.mark_reported();
            }
            state.settle_compaction(
                &self.inner,
                Some(journal_id),
                CompactionReport::unrun(CompactionOutcome::Cancelled),
                None,
                None,
            );
            return Ok(handle);
        }
        self.inner.record_input_change(
            state.policy_generation,
            StateChange::CompactQueued {
                id: journal_id,
                instructions: instructions.clone(),
            },
        )?;
        let handle = state.push_compact(run_id, instructions, journal_id);
        if reported {
            handle.mark_reported();
        }
        drive_operations(&self.inner, &mut state);
        Ok(handle)
    }

    /// Removes an admitted turn from the queue and terminalizes it instead
    /// of stranding it.
    pub fn remove(&self, turn_id: TurnId) -> Result<TurnOutcome, ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        let deferred = state
            .operations
            .iter()
            .position(|admission| matches!(admission, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == turn_id))
            .and_then(|index| state.operations.remove(index));
        let queued = self.inner.queue.remove_turn(turn_id);
        if deferred.is_some() || queued.is_some() {
            state.cut_inbox(turn_id);
        }
        drive_operations(&self.inner, &mut state);
        drop(state);
        if let Some(admission) = deferred {
            let outcome =
                cancelled_outcome(self.inner.agent_id, turn_id, TurnCancellationReason::User);
            settle_deferred(&self.inner, vec![admission], TurnCancellationReason::User);
            return Ok(outcome);
        }
        let Some(admission) = queued else {
            return Err(ActorError::UnknownTurn(turn_id));
        };
        let outcome = cancelled_outcome(self.inner.agent_id, turn_id, TurnCancellationReason::User);
        finalize_turn(&self.inner, turn_id, outcome.clone(), &admission, true);
        Ok(outcome)
    }

    /// Clears every queued item, terminalizing the admitted turns. Returns
    /// the number of items removed.
    pub fn clear(&self) -> usize {
        self.clear_except(false)
    }

    /// Clears queued user work after a failed turn while keeping child-result
    /// deliveries, which the user did not author and cannot resubmit.
    pub fn clear_user_work(&self) -> usize {
        self.clear_except(true)
    }

    fn clear_except(&self, keep_deliveries: bool) -> usize {
        let mut state = self.inner.state.lock_unpoisoned();
        if !keep_deliveries {
            delivery::discard(&self.inner, &mut state, TurnCancellationReason::User);
        }
        let deliveries = if keep_deliveries {
            state.delivery_runs.keys().copied().collect()
        } else {
            HashSet::new()
        };
        let deferred = state.drain_work_except(|entry| {
            matches!(entry, ActorOperation::Turn { ticket, .. } if deliveries.contains(&ticket.turn_id()))
        });
        let drained = self.inner.queue.drain_except(
            |work| matches!(work, ActorWork::Turn(admission) if deliveries.contains(&admission.turn_id)),
        );
        for work in &drained {
            if let ActorWork::Turn(admission) = work {
                state.cut_inbox(admission.turn_id);
            }
        }
        for work in &deferred {
            if let ActorOperation::Turn { ticket, .. } = work {
                state.cut_inbox(ticket.turn_id());
            }
        }
        self.inner.settle_drained_compacts(
            &mut state,
            deferred
                .iter()
                .filter_map(ActorOperation::compact_journal_id)
                .chain(drained.iter().filter_map(ActorWork::compact_journal_id)),
        );
        drive_operations(&self.inner, &mut state);
        let len = drained.len()
            + deferred
                .iter()
                .filter(|entry| entry.projection().is_some())
                .count();
        drop(state);
        settle_deferred(&self.inner, deferred, TurnCancellationReason::User);
        terminalize_work(&self.inner, drained, TurnCancellationReason::User);
        self.clear_empty_input_hold();
        len
    }

    /// Cancels the active turn, terminalizes every queued admitted turn, and
    /// drops queued roots/controls. The actor stays open and reusable.
    pub fn cancel_all(&self) {
        self.cancel_existing();
    }

    /// Cancels exactly the active and queued work present at one actor cut.
    /// The state lock spans active removal and queue draining, so a runner
    /// cannot move a turn through the pop/install gap without observing the cut.
    pub fn cancel_existing(&self) {
        let mut state = self.inner.state.lock_unpoisoned();
        state.cancel_prepared_where(|turn| turn.is_some());
        state.stop_tools("cancelled");
        state.cut_inboxes(|_| true);
        state.cancellation_generation = state.cancellation_generation.wrapping_add(1);
        if let Some(processing) = &mut state.processing {
            processing
                .cancellation_reason
                .get_or_insert(TurnCancellationReason::User);
        }
        let deferred = state.drain_work();
        let active = state.active.take();
        let drained = self.inner.queue.drain_all();
        self.inner.settle_drained_compacts(
            &mut state,
            deferred
                .iter()
                .filter_map(ActorOperation::compact_journal_id)
                .chain(drained.iter().filter_map(ActorWork::compact_journal_id)),
        );
        drive_operations(&self.inner, &mut state);
        drop(state);
        settle_deferred(&self.inner, deferred, TurnCancellationReason::User);
        if let Some(active) = active {
            active.fire(TurnCancellationReason::User);
        }
        terminalize_work(&self.inner, drained, TurnCancellationReason::User);
        self.clear_empty_input_hold();
    }

    fn clear_empty_input_hold(&self) {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.input_held
            && !state
                .instructions
                .values()
                .any(|inbox| inbox.ticket.provenance().origin == TurnOrigin::User)
        {
            state.set_input_hold(&self.inner, false);
        }
    }

    /// Cancels one already-admitted turn by nominal identity. The exact turn
    /// is caught while queued, active, or between queue pop and active install.
    /// Unknown and already-terminal turns are rejected; no future admission is
    /// affected.
    pub fn cancel_turn(&self, turn_id: TurnId) -> Result<(), ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        let cut = self.capture_turn_cancel(&mut state, turn_id, TurnCancellationReason::User)?;
        drop(state);
        self.settle_turn_cancel(cut, TurnCancellationReason::User);
        Ok(())
    }

    pub(crate) fn capture_turn_cancel(
        &self,
        state: &mut ActorState,
        turn_id: TurnId,
        reason: TurnCancellationReason,
    ) -> Result<TurnCancelCut, ActorError> {
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        if !self.inner.tickets.lock_unpoisoned().contains_key(&turn_id) {
            return Err(ActorError::UnknownTurn(turn_id));
        }
        state.cut_inbox(turn_id);
        let running = state.status == ActorStatus::Running(turn_id);
        if let Some(processing) = &mut state.processing
            && (running || processing.turn_id == Some(turn_id))
        {
            processing.cancellation_reason.get_or_insert(reason);
        }
        if reason == TurnCancellationReason::User
            && (running
                || state
                    .processing
                    .as_ref()
                    .is_some_and(|work| work.turn_id == Some(turn_id)))
        {
            state.stop_tools("cancelled");
        }
        if running && let Some(active) = state.active.take() {
            active.fire(reason);
        }
        let queued = self.inner.queue.remove_turn(turn_id);
        let deferred = state.operations.iter().position(|admission| {
            matches!(admission, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == turn_id)
        }).and_then(|index| state.operations.remove(index));
        drive_operations(&self.inner, state);
        Ok(TurnCancelCut {
            deferred: deferred.into_iter().collect(),
            queued,
        })
    }

    pub(crate) fn settle_turn_cancel(&self, cut: TurnCancelCut, reason: TurnCancellationReason) {
        settle_deferred(&self.inner, cut.deferred, reason);
        if let Some(admission) = cut.queued {
            let outcome = cancelled_outcome(self.inner.agent_id, admission.turn_id, reason);
            finalize_turn(&self.inner, admission.turn_id, outcome, &admission, true);
        }
        self.clear_empty_input_hold();
    }

    /// Closes the actor: admissions are rejected, the active turn is
    /// cancelled with `Closed`, queued turns terminalize immediately, and the
    /// runner retains the active backend outcome before emitting `Close` and exiting.
    pub fn close(&self) {
        if let Some(cut) = self.capture_close(false) {
            self.settle_close(cut);
        }
    }

    pub fn shutdown(&self) {
        if let Some(cut) = self.capture_close(true) {
            self.settle_close(cut);
        }
    }

    /// Cancels work matching one correlation: the active run if its
    /// correlation matches (first reason wins), every queue item carrying
    /// that correlation (admitted turns are terminalized exactly once and
    /// delivered, roots/compacts are dropped), and remembers the correlation
    /// so a later push with it is precancelled. Unrelated work is untouched,
    /// and the actor stays open and reusable.
    pub fn cancel_correlation(&self, correlation: &str, reason: TurnCancellationReason) {
        let mut state = self.inner.state.lock_unpoisoned();
        let cut = self.capture_correlation_cancel(&mut state, correlation, reason);
        drop(state);
        self.settle_correlation_cancel(cut, correlation, reason);
    }

    pub(crate) fn capture_correlation_cancel(
        &self,
        state: &mut ActorState,
        correlation: &str,
        reason: TurnCancellationReason,
    ) -> CorrelationCancelCut {
        state.cancel_prepared_where(|turn| turn == Some(correlation));
        let matched_active = state.active_matches_correlation(correlation);
        let active_turn = match state.status {
            ActorStatus::Running(turn_id) if matched_active => Some(turn_id),
            ActorStatus::Running(_) | ActorStatus::Idle | ActorStatus::Compacting(_) => None,
        };
        if matched_active && let Some(active) = state.active.take() {
            active.fire(reason);
        }
        let matched_extracted = state
            .extracted_compaction
            .take_if(|extracted| extracted.correlation == correlation)
            .map(|extracted| extracted.trigger.cancel())
            .is_some();
        let matched_processing = state.processing.as_mut().is_some_and(|processing| {
            if !processing.matches_correlation(correlation) {
                return false;
            }
            processing.cancellation_reason.get_or_insert(reason);
            true
        });
        if reason == TurnCancellationReason::User
            && (active_turn.is_some()
                || (matched_processing
                    && state
                        .processing
                        .as_ref()
                        .is_some_and(|work| work.turn_id.is_some())))
        {
            state.stop_tools("cancelled");
        }
        // Scan the queue under the state lock so the request linearizes with
        // admission/close; turn out the matching items.
        let joined: HashSet<_> = state
            .instructions
            .iter()
            .filter_map(|(id, inbox)| {
                inbox
                    .correlations
                    .iter()
                    .any(|key| key == correlation)
                    .then_some(*id)
            })
            .collect();
        let mut matched: Vec<ActorWork> = self
            .inner
            .queue
            .remove_correlation(correlation)
            .into_iter()
            .collect();
        for id in &joined {
            if let Some(admission) = self.inner.queue.remove_turn(*id) {
                matched.push(ActorWork::Turn(Box::new(admission)));
            }
        }
        let mut deferred = Vec::new();
        let mut remaining = VecDeque::new();
        while let Some(admission) = state.operations.pop_front() {
            let matches = match &admission {
                ActorOperation::Control { .. } => false,
                ActorOperation::Prepared(pending) => pending
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.correlation == correlation),
                ActorOperation::Turn {
                    correlation: key,
                    ticket,
                    ..
                } => key == correlation || joined.contains(&ticket.turn_id()),
                ActorOperation::Compact { run_id, .. } => run_correlation(*run_id) == correlation,
            };
            if matches {
                deferred.push(admission);
            } else {
                remaining.push_back(admission);
            }
        }
        if let Some(id) = active_turn {
            state.cut_inbox(id);
        }
        if matched_processing
            && let Some(id) = state.processing.as_ref().and_then(|work| work.turn_id)
        {
            state.cut_inbox(id);
        }
        for work in &matched {
            if let ActorWork::Turn(admission) = work {
                state.cut_inbox(admission.turn_id);
            }
        }
        for work in &deferred {
            if let ActorOperation::Turn { ticket, .. } = work {
                state.cut_inbox(ticket.turn_id());
            }
        }
        state.operations = remaining;
        self.inner.settle_drained_compacts(
            state,
            deferred
                .iter()
                .filter_map(ActorOperation::compact_journal_id)
                .chain(matched.iter().filter_map(ActorWork::compact_journal_id)),
        );
        drive_operations(&self.inner, state);
        if !matched_active
            && !matched_extracted
            && !matched_processing
            && matched.is_empty()
            && deferred.is_empty()
        {
            // Nothing matched now; precancel any later push with this
            // correlation, remembering the reason to terminalize with.
            state
                .cancelled_correlations
                .insert(correlation.to_owned(), reason);
        }
        CorrelationCancelCut {
            active_turn,
            deferred,
            matched,
        }
    }

    pub(crate) fn settle_correlation_cancel(
        &self,
        cut: CorrelationCancelCut,
        correlation: &str,
        reason: TurnCancellationReason,
    ) {
        settle_deferred(&self.inner, cut.deferred, reason);

        terminalize_work(&self.inner, cut.matched, reason);
        info!(
            agent_id = %self.inner.agent_id,
            %correlation,
            ?reason,
            "correlation cancelled"
        );
    }

    /// Whether the actor has settled without another input to release a hold.
    /// Closed actors still wait for terminal publications to settle.
    pub(crate) fn is_settled(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        state.pending_publications == 0
            && (state.lifecycle != ActorLifecycle::Open
                || !(state.runner_busy
                    || state.preparing.is_some()
                    || state.has_pending_unheld_work(&self.inner.queue)
                    || (!state.input_held && !state.deliveries.is_empty())
                    || !state.delivery_runs.is_empty()))
    }

    /// Runs a nonblocking delivery under the actor lock, before the active turn can retire or be cancelled.
    pub fn with_live_turn<T>(&self, turn_id: TurnId, deliver: impl FnOnce() -> T) -> Option<T> {
        let state = self.inner.state.lock_unpoisoned();
        (state.lifecycle == ActorLifecycle::Open
            && state.status == ActorStatus::Running(turn_id)
            && state.active.is_some())
        .then(deliver)
    }

    /// Folds spend made outside this agent's turns into its cumulative usage.
    pub(crate) fn add_usage(&self, usage: TokenUsage) {
        self.inner.state.lock_unpoisoned().usage += usage;
    }

    pub fn snapshot(&self) -> ActorSnapshot {
        #[cfg(test)]
        if let Some((entered, release)) = self.inner.before_snapshot_state.lock_unpoisoned().take()
        {
            entered.send(()).unwrap();
            release.recv().unwrap();
        }
        let state = self.inner.state.lock_unpoisoned();
        let lifecycle = state.lifecycle;
        let status = state.status;
        let active_turn = match status {
            ActorStatus::Running(turn_id) => Some(turn_id),
            ActorStatus::Idle | ActorStatus::Compacting(_) => None,
        };
        let mut queue = self.inner.queue.snapshot();
        queue.extend(
            state
                .operations
                .iter()
                .filter_map(ActorOperation::projection),
        );
        ActorSnapshot {
            lifecycle,
            status,
            active_turn,
            queued: queue
                .iter()
                .filter(|item| !matches!(item, QueueProjection::Control(_)))
                .count(),
            queue,
            latest: state.latest.clone(),
            cumulative_usage: state.usage,
        }
    }

    pub fn outcome(&self, turn_id: TurnId) -> Option<TurnOutcome> {
        self.inner.outcomes.lock_unpoisoned().get(&turn_id).cloned()
    }

    /// Exact wait for a turn's published outcome, including its terminal checkpoint.
    pub async fn wait_outcome(&self, turn_id: TurnId) -> Result<TurnOutcome, ActorError> {
        if let Some(ticket) = self.turn_ticket(turn_id) {
            return Ok(ticket.wait().await);
        }
        self.outcome(turn_id)
            .ok_or(ActorError::UnknownTurn(turn_id))
    }

    pub(crate) fn preserve_unfinished_turns(&self) {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle == ActorLifecycle::Open {
            state.suspended = true;
        }
    }

    pub(crate) fn capture_close(&self, shutdown: bool) -> Option<ActorCloseCut> {
        self.capture_close_inner(shutdown, false)
    }

    pub(crate) fn capture_suspend(&self) -> Option<ActorCloseCut> {
        self.capture_close_inner(true, true)
    }

    fn capture_close_inner(&self, shutdown: bool, suspend: bool) -> Option<ActorCloseCut> {
        let (lifecycle, reason) = if shutdown {
            (ActorLifecycle::Shutdown, TurnCancellationReason::Shutdown)
        } else {
            (ActorLifecycle::Closed, TurnCancellationReason::Closed)
        };
        let (deferred, deliveries, edit) = {
            let mut state = self.inner.state.lock_unpoisoned();
            // First terminal lifecycle/reason wins: repeated close/shutdown are
            // idempotent no-ops, so a race cannot overwrite Closed with Shutdown
            // or vice versa.
            if state.lifecycle != ActorLifecycle::Open {
                return None;
            }
            state.suspended |= suspend;
            if let Some(processing) = &mut state.processing {
                processing.cancellation_reason.get_or_insert(reason);
            }
            if let Some(work) = self
                .inner
                .managed_admission
                .as_ref()
                .and_then(|managed| managed.work.as_ref())
                && let Err(error) = work.set_open(false)
            {
                tracing::warn!(%error, agent_id = %self.inner.agent_id, "actor work admission could not be closed");
            }
            PublicationGuard::cancel_all(&mut state.publication_registrations);
            state.cancel_prepared_where(|_| true);
            state.cut_inboxes(|_| true);
            let deliveries = delivery::take_pending(&self.inner, &mut state, shutdown);
            if !shutdown {
                for delivery in &deliveries {
                    delivery::record_drop(&self.inner, delivery);
                }
            }
            state.lifecycle = lifecycle;
            state.tool_attachments.clear();
            state.tool_mailboxes.clear();
            state.close_pending = true;
            state.preparing = None;
            for entry in &state.operations {
                if let ActorOperation::Prepared(pending) = entry {
                    pending
                        .failure
                        .lock_unpoisoned()
                        .get_or_insert_with(|| lifecycle_error(lifecycle));
                }
            }
            state.cancelled_correlations.clear();
            let edit = state.idle.take().and_then(|idle| idle.edit);
            if let Some(id) = edit.as_ref().and_then(HistoryEditWork::prepared_id) {
                state.end_prepared_publication(id);
            }
            if let Some(active) = state.active.take() {
                let active_reason = state
                    .processing
                    .as_ref()
                    .and_then(|processing| processing.cancellation_reason)
                    .unwrap_or(reason);
                if state.suspended && active_reason == TurnCancellationReason::Shutdown {
                    active.suspend();
                } else {
                    active.fire(active_reason);
                }
            }
            let deferred = state.operations.drain(..).collect::<Vec<_>>();
            self.inner.settle_drained_compacts(
                &mut state,
                deferred
                    .iter()
                    .filter_map(ActorOperation::compact_journal_id),
            );
            (deferred, deliveries, edit)
        };
        Some(ActorCloseCut {
            deferred,
            deliveries,
            reason,
            edit,
            lifecycle,
        })
    }

    pub(crate) fn settle_close(&self, cut: ActorCloseCut) {
        let ActorCloseCut {
            deferred,
            deliveries,
            reason,
            edit,
            lifecycle,
        } = cut;
        self.inner.policy_changed.notify(usize::MAX);
        {
            let mut state = self.inner.state.lock_unpoisoned();
            for delivery in deliveries {
                state.emit(ActorEvent::Delivery(DeliveryEvent {
                    delivery,
                    status: DeliveryStatus::Discarded(reason),
                }));
            }
        }
        #[cfg(test)]
        if let Some((captured, release)) = self.inner.after_close_cut.lock().unwrap().take() {
            let _ = captured.send(());
            let _ = release.recv();
        }
        if let Some(edit) = edit {
            edit.fail(lifecycle_error(lifecycle));
        }
        settle_deferred(&self.inner, deferred, reason);
        let drained = {
            let mut state = self.inner.state.lock_unpoisoned();
            let drained = self.inner.queue.drain_all();
            self.inner.settle_drained_compacts(
                &mut state,
                drained.iter().filter_map(ActorWork::compact_journal_id),
            );
            drained
        };
        terminalize_work(&self.inner, drained, reason);
        {
            let mut state = self.inner.state.lock_unpoisoned();
            state.finish_close(&self.inner);
        }
        self.inner.queue.notify();
        self.wake.wake();
        info!(agent_id = %self.inner.agent_id, ?reason, ?lifecycle, "actor closed");
    }
}
