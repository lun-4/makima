//! Single-actor turn scheduler.
//!
//! One persistent actor owns a stable [`AgentId`], the [`History`], and a
//! lock-backed FIFO deque of work. It admits turns with an immediately
//! allocated [`TurnId`] ([`AgentActorHandle::submit`] returns a
//! [`TurnTicket`] whose async wait is exact and cannot strand), runs them
//! strictly in order through an [`ActorBackend`], and retains the terminal
//! [`TurnOutcome`] of every admitted turn for lookup and exact waiting.
//!
//! Ordinary submissions share an eligible open turn or reserve a successor.
//! Exact admissions always reserve a separate turn. Compaction and history
//! edits have no turn identity. Removed queued turns receive a terminal outcome.

mod actor_error;
pub(crate) mod calls;
mod config;
pub use config::{ConfigChange, ConfigCommit, ConfigPatch, ModeCeiling, rediscovered_model};
pub(crate) mod delivery;
pub use delivery::{ChildDelivery, DeliveryEvent, DeliveryRejection, DeliveryStatus};
mod limits;
pub use limits::{
    MAX_DELIVERY_BATCH, MAX_DELIVERY_BATCH_BYTES, MAX_DELIVERY_PREVIEW_BYTES,
    MAX_PENDING_DELIVERIES, MAX_PENDING_INSTRUCTION_BYTES, MAX_PENDING_INSTRUCTIONS,
    MAX_PENDING_PREVIEW_BYTES,
};
mod inbox;
pub use inbox::TurnInbox;
mod idle;
pub(crate) mod persistence;
pub use idle::{ActorIdleGuard, ActorSourceSnapshot};
use makima_domain::LockExt;
pub use persistence::{StoredTurnProgress, TurnResultStorageError};
use tracing::warn;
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
pub use compaction::CompactionSettler;
pub(crate) use compaction::persist_compact_settlement;
mod compaction;
use state::ActorOperation;
pub(crate) use state::ActorState;
pub use types::{
    ActorBackend, ActorIdentity, ActorLifecycle, ActorSnapshot, ActorStatus, AdmissionPreparation,
    BackendResult, CompletionPolicy, EffectiveAgentConfig, PreparedReadiness, TerminalCheckpoint,
    TerminalCheckpointSnapshot, TurnAdmission, TurnContext, WorkKind,
};
mod state;
pub(crate) use cut::{ActiveCancel, ActorCloseCut};
mod cut;
use finalize::{cancelled_outcome, record_terminal, terminalize_work};
pub(crate) use finalize::{finalize_turn, settle_and_finalize_turn};
mod finalize;
pub use history::{ActorHistory, HistoryBatch, HistoryMutationError};
mod history;
pub use history_edit::{HistoryChange, HistoryEditWork};
pub(crate) use tool_lifecycle::ToolMailbox;
pub use tool_lifecycle::{ToolFact, ToolIdleFence, ToolLifecycleTrigger, ToolTransition};

#[cfg(debug_assertions)]
mod test_support;
#[cfg(test)]
mod tests;
#[cfg(debug_assertions)]
use crate::test_util::Checkpoints;
#[cfg(debug_assertions)]
pub(crate) use test_support::settle_quiescent;
#[cfg(debug_assertions)]
pub use test_support::{ActorCheckpoint, ActorRuntimeProbe, graph_quiescence_barrier};

pub use actor_error::ActorError;
pub use inbox::{PendingQueueEntry, PendingSubmission, SubmissionId};
pub use queue::{ActorQueue, InterruptQueue, QueueProjection};
pub use tickets::{
    AwaitedMessage, CompactionHandle, TurnOrigin, TurnOutput, TurnProvenance, TurnResult,
    TurnTicket,
};

const TERMINAL_CHECKPOINT_PANICKED: &str = "terminal checkpoint callback panicked";
const ADMISSION_PREPARATION_PANICKED: &str = "admission preparation panicked";
const REQUEST_ASSEMBLY_UNSUPPORTED: &str = "this agent cannot assemble a request outside a turn";
const REQUEST_ASSEMBLY_NO_POLICY: &str =
    "this agent has no committed configuration to assemble under";

pub type AdmissionPolicyConstraint =
    Arc<dyn Fn(&EffectiveAgentConfig) -> Result<(), String> + Send + Sync>;

#[derive(Clone, Default)]
pub struct TurnAdmissionOptions {
    pub when: SubmitWhen,
    pub provenance: TurnProvenance,
    pub policy_constraint: Option<AdmissionPolicyConstraint>,
    pub presentation: SubmissionPresentation,
}

impl From<SubmitWhen> for TurnAdmissionOptions {
    fn from(when: SubmitWhen) -> Self {
        Self {
            when,
            ..Default::default()
        }
    }
}

/// When a submission becomes work.
#[derive(Clone, Default)]
pub enum SubmitWhen {
    /// Joins compatible work or admits a new turn later input can join.
    #[default]
    Join,
    /// Joins compatible work or admits nothing.
    Existing,
    /// Admits a distinct turn behind existing work.
    Queue,
    /// Admits a distinct turn only when the actor is idle.
    Idle,
    /// Admits a turn later input can join, only when the actor is idle and
    /// {turn} is its latest settled turn, and with a {tool_fence} only while
    /// the tools are as that fence saw them.
    After {
        turn: TurnId,
        tool_fence: Option<ToolIdleFence>,
    },
    /// Admits a turn that sends {turn}'s last request again, only when the
    /// actor is idle and that request is the last one of its history.
    Resend { turn: TurnId },
}

/// How the frontend already presents a submission.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubmissionPresentation {
    /// The presentation the frontend already associates with this submission.
    /// When set, admission uses it verbatim instead of allocating one, because
    /// the app has already drawn (or will draw) the bubble under that id.
    pub id: Option<u64>,
    /// The last presentation a frontend showed that shows no run now. Unless
    /// held input or a compaction goes first, the submission starts a run
    /// there: it gets a later presentation, or that of the turn it joins.
    pub after: Option<u64>,
    /// With `after`, only as far as the submission starts a run.
    pub already_displayed: bool,
}

/// What became of a submission.
pub struct Admission {
    pub ticket: TurnTicket,
    pub message: SubmissionId,
    /// The open turn's it joined, or the new turn's.
    pub presentation: u64,
    /// See [`SubmissionPresentation::after`].
    pub starting: bool,
}

/// How an actor stands towards new input.
pub struct ActorInput {
    pub status: ActorStatus,
    pub held: bool,
    pub compaction_pending: bool,
    pub presentation: u64,
    pub queue: Vec<PendingQueueEntry>,
    /// How many of them, from the first, the running turn takes at its next step.
    pub joined: usize,
    /// Calls that the model knows to run in the background.
    pub background_calls: usize,
}

#[derive(Clone)]
pub enum ActorEvent {
    Start {
        agent_id: AgentId,
        turn_id: TurnId,
        provenance: TurnProvenance,
        config: Option<ConfigCommit>,
        /// The message that started the turn, empty when none did.
        text: String,
    },
    End {
        result: TurnResult,
        /// False for a turn that ended without a [`Self::Start`].
        started: bool,
    },
    SubmissionConsumed(PendingSubmission),
    Delivery(DeliveryEvent),
    DeliveryContinuationFailed {
        parent_turn_id: TurnId,
        reason: Option<TurnCancellationReason>,
    },
    Idle {
        agent_id: AgentId,
        /// The work that settled last, or `None` when nothing settled since
        /// the previous idle.
        settled: Option<ActorWorkIdentity>,
    },
    Config(ConfigCommit),
    /// A compaction settled, idle or inside a turn. Emitted once per compaction.
    CompactionDone {
        status: CompactionStatus,
        context_size: Option<u32>,
        /// The history a completed compaction installed.
        messages: Option<Arc<Vec<Message>>>,
        error: Option<String>,
    },
    Close {
        agent_id: AgentId,
        lifecycle: ActorLifecycle,
    },
}

pub use crate::agent::compaction::CompactionStatus;

pub(crate) use types::ManagedTurnAdmission;

use std::collections::{HashMap, VecDeque};
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

use event_listener::Event;
use futures_lite::FutureExt;

use makima_providers::{Message, TokenUsage};

use crate::agent::compaction::{CompactionOutcome, CompactionReport};
use crate::agent::prefix::PrefixSlot;
use crate::agent::request_inputs::{RequestAssembler, RequestAssembly, RequestInputs};
use crate::agent::{TurnAdmissionSnapshot, resolve_prompt_inputs};
use crate::context::ContextPolicy;
use crate::input_watch::WatchedMutex;
use crate::journal::{
    JournalChange, JournalCommit, JournalError, JournalIncarnation, SessionJournal,
};
use crate::manager::WorkReservation;
use crate::state::StateAccess;
use crate::tools::offload::OffloadStore;
use crate::types::{
    ActorWorkIdentity, ActorWorkKind, AgentId, EventSender, TurnCancellationReason, TurnId,
    TurnOutcome,
};
use crate::{
    AgentEvent, AgentInput, AgentMode, CancelTrigger, CurrentManagedTurn, History, HistorySnapshot,
    ModeDef, SharedMessages,
};
use makima_domain::id::MakimaId;
use makima_storage::session_state::{
    ContextMeasurement, MAX_STORED_TURN_RESULTS, StateChange, StoredJoinedInput,
};

/// One scheduler operation. Every admitted turn settles into one outcome;
/// history edits and compaction do not produce turn outcomes.
pub enum ActorWork {
    Turn(Box<TurnAdmission>),
    HistoryEdit(HistoryEditWork),
    Compact {
        operation_id: u64,
        run_id: u64,
        instructions: Option<String>,
        generation: u64,
        /// Of the last change before it that somebody asked for.
        asked_generation: u64,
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
            Self::Compact { run_id, .. } => vec![run_correlation(*run_id)],
        }
    }
}

/// The mutable half of an actor, shared with every clone of the handle.
pub(crate) struct ActorInner {
    pub(crate) agent_id: AgentId,
    pub(crate) identity: ActorIdentity,
    #[cfg(debug_assertions)]
    pub(crate) checkpoints: Checkpoints<ActorCheckpoint>,
    pub(crate) state: WatchedMutex<ActorState>,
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
    /// The system prompt and tools the agent keeps sending. A restored
    /// actor starts without, so opening a session records them anew.
    pub(crate) prefix: PrefixSlot,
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
            warn!(%error, agent_id = %self.agent_id, %turn_id, "turn admission could not be journaled");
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
        if self.journal.is_none() {
            return Ok(());
        }
        let changes = self
            .admission_changes(turn_id, ticket, input, release_input, generation)
            .map_err(|error| ActorError::WorkAdmission(error.to_string()))?;
        self.commit_changes(changes)
            .map_err(|error| ActorError::WorkAdmission(error.to_string()))
    }

    pub(super) fn register_ticket(&self, turn_id: TurnId, ticket: TurnTicket) {
        self.tickets.lock_unpoisoned().insert(turn_id, ticket);
        *self.latest_admitted.lock_unpoisoned() = Some(turn_id);
    }

    /// Saves {changes} in one commit.
    pub(super) fn commit_changes(&self, changes: Vec<JournalChange>) -> Result<(), JournalError> {
        let Some(journal) = self.journal.as_ref().filter(|_| !changes.is_empty()) else {
            return Ok(());
        };
        journal
            .commit(JournalCommit {
                incarnations: self.journal_incarnation.clone().into_iter().collect(),
                changes,
                ..Default::default()
            })
            .map(drop)
    }

    pub(super) fn admission_changes(
        &self,
        turn_id: TurnId,
        ticket: &TurnTicket,
        input: Option<&AgentInput>,
        release_input: bool,
        generation: u64,
    ) -> Result<Vec<JournalChange>, serde_json::Error> {
        let input = input.map(serde_json::to_value).transpose()?;
        let change = |change| JournalChange {
            agent: Some(self.agent_id),
            generation,
            change,
        };
        Ok([StateChange::Admitted {
            turn: turn_id,
            origin: ticket.provenance().origin.clone().into(),
        }]
        .into_iter()
        .chain(input.map(|input| StateChange::TurnInput {
            turn: turn_id,
            input: Some(input),
            promoted: None,
            preambles: Vec::new(),
            after_message: None,
            policy_generation: None,
        }))
        .chain(release_input.then_some(StateChange::InputHold {
            held: false,
            every_origin: false,
        }))
        .map(change)
        .collect())
    }

    /// Returns the input's size and the pending preambles it took.
    fn admit_input(
        &self,
        state: &mut ActorState,
        ticket: TurnTicket,
        input: &mut AgentInput,
        eligible: bool,
    ) -> Result<(usize, Vec<(MakimaId, String)>), ActorError> {
        let turn = ticket.turn_id();
        let user = eligible && ticket.provenance().origin == TurnOrigin::User;
        let release = eligible && state.input_held && self.queue.holds(&ticket.provenance().origin);
        let pending = user && input.resend.is_none() && !state.preambles.is_empty();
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
                    after_message: None,
                    policy_generation: None,
                },
            )?;
            self.register_ticket(turn, ticket);
            state.input_held = false;
            return Ok((bytes, mem::take(&mut state.preambles)));
        }
        self.admit_ticket(turn, ticket, Some(input), release, state.policy_generation)?;
        state.input_held &= !release;
        Ok((bytes, Vec::new()))
    }

    /// The history no longer holds the end of a request that a rewind or a
    /// compaction took away.
    fn last_request(&self, state: &ActorState) -> Option<(TurnId, MakimaId)> {
        state
            .last_request
            .filter(|(_, end)| self.history.load().ids.contains(end))
    }

    fn record_input_change(&self, generation: u64, change: StateChange) -> Result<(), ActorError> {
        self.commit_changes(vec![JournalChange {
            agent: Some(self.agent_id),
            generation,
            change,
        }])
        .map_err(|error| ActorError::WorkAdmission(error.to_string()))
    }

    /// Drops the messages of the user that joined a turn. The log has to say so,
    /// or a restart would bring them back. Other agents have a ticket for
    /// theirs, which the turn answers.
    fn drop_user_input(&self, state: &mut ActorState, turn: TurnId) {
        let generation = state.policy_generation;
        let Some(inbox) = state.instructions.get_mut(&turn) else {
            return;
        };
        let (dropped, kept): (VecDeque<_>, _) = inbox
            .pending
            .drain(..)
            .partition(|entry| entry.presentation.is_users());
        inbox.pending = kept;
        for entry in &dropped {
            inbox.ticket.drop_message(entry.presentation.id);
        }
        if inbox.pending.is_empty() {
            inbox.correlations.clear();
        }
        let dropped = dropped
            .into_iter()
            .filter_map(|entry| entry.journal_id)
            .map(|id| JournalChange {
                agent: Some(self.agent_id),
                generation,
                change: StateChange::JoinedInput {
                    turn,
                    id,
                    input: None,
                },
            })
            .collect();
        if let Err(error) = self.commit_changes(dropped) {
            warn!(%error, agent_id = %self.agent_id, %turn, "cancelled messages could not be journaled");
        }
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
            warn!(%error, agent_id = %self.agent_id, "rolled back compact could not be queued again");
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
                warn!(%error, "queued compact settlement could not be persisted");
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
        let changes = ids
            .into_iter()
            .map(|id| self.compact_settled(id, generation))
            .collect();
        self.commit_changes(changes)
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
    /// Of the policy that a turn runs with.
    generation: u64,
    /// A standalone compaction, which a local cancel stops like a turn.
    compact: bool,
    correlations: Vec<String>,
    cancellation_reason: Option<TurnCancellationReason>,
}

impl ProcessingWork {
    fn new(work: &ActorWork) -> Self {
        let (turn_id, generation) = match work {
            ActorWork::Turn(admission) => (Some(admission.turn_id), admission.generation),
            _ => (None, 0),
        };
        Self {
            turn_id,
            generation,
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
                ticket: *ticket,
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
            inbox.generation = state.policy_generation;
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
                    #[cfg(debug_assertions)]
                    inner.checkpoints.hit(ActorCheckpoint::StalePreparation);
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
        // A restored turn has no sender of its own.
        let event_sender = event_sender.or_else(|| inner.context_event_sender.clone());
        // The history never gets this input, so it is shown with the failure.
        if let Some(sender) = event_sender
            .as_ref()
            .map(|sender| sender.for_work(identity))
        {
            let inbox = inbox::ActorTurnInbox::source(inner, turn_id, None);
            let joined = inbox.seal_presented_instructions();
            let submissions = inbox
                .take_initial_submission()
                .into_iter()
                .chain(joined.into_iter().map(|(submission, _)| submission));
            for submission in submissions {
                sender.try_send(AgentEvent::QueueItemConsumed {
                    text: submission.text,
                    images: submission.images,
                    mcp_startup_notice: None,
                    already_displayed: submission.already_displayed,
                });
            }
        }
        let admission = TurnAdmission {
            turn_id,
            input: Some(*input),
            event_sender,
            correlation,
            work: identity,
            ticket: *ticket,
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
        resend: input.resend,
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
            state
                .instructions
                .entry(ticket.turn_id())
                .or_insert_with(|| {
                    inbox::InstructionInbox::new((*ticket).clone(), identity.presentation_id)
                });
            if state
                .instructions
                .get(&ticket.turn_id())
                .is_some_and(|inbox| inbox.initial.is_none())
            {
                let origin = Some(ticket.provenance().origin.clone());
                let presentation =
                    state.pending_submission(ticket.turn_id(), &input, Default::default(), origin);
                state
                    .instructions
                    .get_mut(&ticket.turn_id())
                    .unwrap()
                    .initial = Some(presentation);
            }
            if let Some(inbox) = state.instructions.get_mut(&ticket.turn_id()) {
                inbox.policy = state.policy.clone();
                inbox.generation = state.policy_generation;
            }
            inner.queue.push(ActorWork::Turn(Box::new(TurnAdmission {
                turn_id: ticket.turn_id(),
                input: Some(*input),
                event_sender,
                correlation,
                work: identity,
                ticket: *ticket,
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
            asked_generation: state.asked_generation,
            policy: state.policy.clone(),
            work: ActorWorkIdentity::new(
                inner.agent_id,
                ActorWorkKind::Compact { operation_id: id },
                presentation_id,
            ),
            journal_id,
        }),
        ActorOperation::Prepared(_) => unreachable!(),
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
        prefix: inner.prefix.clone(),
    })
    .await
    .map_err(|error| ActorError::InvalidConfig(error.to_string()))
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

pub struct RestoredTurnAdmission {
    pub turn_id: TurnId,
    /// The input of a turn that never started; a started turn's input is
    /// already in its history.
    pub input: Option<AgentInput>,
    pub provenance: TurnProvenance,
    pub(crate) work: Vec<WorkReservation>,
    pub(crate) joined: Vec<(MakimaId, AgentInput)>,
}

pub struct ActorRestoration {
    pub admitted: Vec<RestoredTurnAdmission>,
    /// Queued compacts by journal id, in queue order.
    pub compacts: Vec<(MakimaId, Option<String>)>,
    pub input_held: bool,
    pub hold_every_origin: bool,
    pub preambles: Vec<(MakimaId, String)>,
    pub history: HistorySnapshot,
    pub results: Vec<TurnResult>,
    /// From the last stored result, also when {results} lacks it because its
    /// payload could not be read.
    pub last_request: Option<(TurnId, MakimaId)>,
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

    /// Spawns a restored actor that waits for `start`. A gate dropped before it
    /// fires means the activation never committed, so the actor shuts down and
    /// keeps its restored work for the rollback instead of closing, which would
    /// journal its restored deliveries as dropped.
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
        let restored = restoration.is_some();
        history = if restored {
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
            identity: ActorIdentity::default(),
            #[cfg(debug_assertions)]
            checkpoints: Checkpoints::default(),
            state: WatchedMutex::agent(
                ActorState::idle(initial_config),
                agent_id,
                managed_admission
                    .as_ref()
                    .and_then(|managed| managed.manager.upgrade())
                    .map(|manager| Arc::clone(&manager.inputs)),
            ),
            policy_changed: Event::new(),
            drained: Event::new(),
            config_waiters: Mutex::default(),
            queue: Arc::default(),
            outcomes: Mutex::new(HashMap::new()),
            tickets: Mutex::new(HashMap::new()),
            retained_tickets: Mutex::new(HashMap::new()),
            latest_admitted: Mutex::new(None),
            history: mirror,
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
            prefix: PrefixSlot::default(),
        });
        if let Some(restoration) = restoration {
            let mut state = inner.state.lock_unpoisoned();
            state.usage = restoration.usage;
            state.input_held = restoration.input_held;
            inner
                .queue
                .set_holds_every_turn(restoration.hold_every_origin);
            state.preambles = restoration.preambles;
            state.policy_generation = restoration.generation;
            state.last_request = restoration.last_request;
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
                let ticket = TurnTicket::new(turn_id, inner.identity.clone())
                    .with_provenance(admission.provenance);
                state.turn_work.insert(turn_id, admission.work);
                state.next_operation_id = state.next_operation_id.wrapping_add(1);
                let operation_id = state.next_operation_id;
                let presentation = state.reserve_presentation(0);
                let mut inbox = inbox::InstructionInbox::new(ticket.clone(), presentation);
                inbox.operation = operation_id;
                let queued = admission.input.is_some();
                if !queued {
                    // No input waits, so the turn may have worked before the
                    // restart, and its messages may follow the last request.
                    ticket.mark_started();
                    state.last_request = None;
                }
                let input = admission
                    .input
                    .unwrap_or_else(|| AgentInput::new(String::new(), Vec::new()));
                inbox.batchable = crate::batchable(&input);
                if queued || state.input_held {
                    let origin = Some(ticket.provenance().origin.clone());
                    inbox.initial =
                        Some(state.pending_submission(turn_id, &input, Default::default(), origin));
                }
                for (id, input) in admission.joined {
                    let presentation =
                        state.pending_submission(turn_id, &input, Default::default(), None);
                    let bytes = submission_bytes(&input).unwrap_or(MAX_PENDING_INSTRUCTION_BYTES);
                    // The record does not say who sent the input.
                    let provenance = TurnProvenance::default();
                    ticket.note_joined(&provenance.origin);
                    inbox.pending.push_back(inbox::InstructionEntry {
                        journal_id: Some(id),
                        presentation,
                        input,
                        provenance,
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
                    input: Box::new(input),
                    event_sender: None,
                    correlation: turn_id.to_string(),
                    ticket: Box::new(ticket),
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
                let outcome = result.outcome.clone();
                let ticket = TurnTicket::from_result_for_actor(result, inner.identity.clone());
                if ticket.has_started() {
                    state.latest = Some(outcome.clone());
                }
                if !ticket.known_to_user_only() {
                    let mut latest_admitted = inner.latest_admitted.lock_unpoisoned();
                    *latest_admitted = (*latest_admitted).max(Some(turn));
                }
                state.retained_order.push_back(turn);
                outcomes.insert(turn, outcome);
                tickets.insert(turn, ticket);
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
                    if restored {
                        deferred_handle.shutdown();
                    } else {
                        deferred_handle.close();
                    }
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

    /// Sets child-result routing on a restored actor that may already hold
    /// restored work, while it is still its agent's current activation.
    pub(crate) fn configure_restored_parent_delivery(
        &self,
        auto_deliver: bool,
    ) -> Result<(), ActorError> {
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

    /// Any admitted turn that settles without the user: its ticket has not
    /// resolved, and no input hold keeps it waiting. This includes a turn
    /// retired but still publishing its delivery.
    pub(crate) fn unheld_ticket(&self) -> Option<TurnTicket> {
        let unsettled = |tickets: &Mutex<HashMap<TurnId, TurnTicket>>| {
            let tickets = tickets.lock_unpoisoned();
            let unsettled = tickets.values().filter(|ticket| ticket.peek().is_none());
            unsettled.cloned().collect::<Vec<_>>()
        };
        // A turn that ends moves from the first map to the second.
        let mut tickets = unsettled(&self.inner.tickets);
        tickets.extend(unsettled(&self.inner.retained_tickets));
        let state = self.inner.state.lock_unpoisoned();
        tickets
            .into_iter()
            .find(|ticket| !state.holds_turn(&self.inner.queue, ticket))
    }

    /// Resolves once {ticket} has settled or an input hold keeps its turn
    /// waiting for the user.
    pub(crate) async fn settled_or_held(&self, ticket: &TurnTicket) {
        let held = async {
            loop {
                let changed = self.inner.policy_changed.listen();
                if self
                    .inner
                    .state
                    .lock_unpoisoned()
                    .holds_turn(&self.inner.queue, ticket)
                {
                    return;
                }
                changed.await;
            }
        };
        futures_lite::future::or(async { drop(ticket.wait().await) }, held).await;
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

    pub(crate) fn lifecycle(&self) -> ActorLifecycle {
        self.inner.state.lock_unpoisoned().lifecycle
    }

    pub fn pending_queue(&self) -> Vec<PendingQueueEntry> {
        self.queue_of(&self.inner.state.lock_unpoisoned())
    }

    pub fn input(&self) -> ActorInput {
        let state = self.inner.state.lock_unpoisoned();
        ActorInput {
            status: state.status,
            held: state.input_held,
            compaction_pending: state.compaction_pending(&self.inner.queue),
            presentation: state.presentation,
            queue: self.queue_of(&state),
            joined: self.joined(&state),
            background_calls: state.calls.iter().filter(|call| call.receipted).count(),
        }
    }

    /// Whether a run started now would go first: nothing runs, waits, is held
    /// or reserves the actor.
    pub fn is_free(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        state.lifecycle == ActorLifecycle::Open
            && !state.input_held
            && state.idle.is_none()
            && !state.has_pending_work(&self.inner.queue)
    }

    /// See [`ActorInput::joined`].
    fn joined(&self, state: &ActorState) -> usize {
        let Some(work) = &state.processing else {
            return 0;
        };
        let Some(turn) = work.turn_id else {
            return 0;
        };
        let messages = state.instructions.get(&turn).map_or(0, |inbox| {
            usize::from(inbox.initial.is_some()) + inbox.pending.len()
        });
        messages + usize::from(self.inner.queue.has_interrupt(work.generation))
    }

    fn queue_of(&self, state: &ActorState) -> Vec<PendingQueueEntry> {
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
            warn!(%error, agent_id = %self.inner.agent_id, operation_id, "queued compact removal could not be journaled");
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
        self.inner
            .state
            .lock_unpoisoned()
            .compaction_pending(&self.inner.queue)
    }

    /// Removes a message the agent has not taken. The first message of a turn
    /// can go while the turn waits: the next one that joined moves up and
    /// keeps what was prepared for the turn, and without one the turn ends
    /// cancelled. Returns `None` once the turn has started, or when the
    /// removal cannot be journaled.
    pub fn remove_submission(&self, id: SubmissionId) -> Option<PendingSubmission> {
        let mut guard = self.inner.state.lock_unpoisoned();
        let state = &mut *guard;
        let turn_id = state.instructions.iter().find_map(|(turn_id, inbox)| {
            (inbox.initial.as_ref().is_some_and(|entry| entry.id == id)
                || inbox
                    .pending
                    .iter()
                    .any(|entry| entry.presentation.id == id))
            .then_some(*turn_id)
        })?;
        let generation = state.policy_generation;
        let waits =
            state.lifecycle == ActorLifecycle::Open && state.turn_waits(&self.inner.queue, turn_id);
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
            inbox.ticket.take_out(id);
            return inbox.pending.remove(index).map(|entry| entry.presentation);
        }
        let removable = waits && !inbox.ticket.has_started();
        let submission = inbox.initial.clone().filter(|_| removable)?;
        let change = |change| JournalChange {
            agent: Some(self.inner.agent_id),
            generation,
            change,
        };
        let preambles = inbox.preambles.clone();
        let mut changes: Vec<_> = preambles
            .iter()
            .map(|(id, message)| {
                change(StateChange::Preamble {
                    id: *id,
                    message: message.clone(),
                })
            })
            .collect();
        let Some(mut next) = inbox.pending.pop_front() else {
            let reason = TurnCancellationReason::User;
            let ticket = inbox.ticket.clone();
            let result = TurnResult {
                outcome: cancelled_outcome(self.inner.agent_id, turn_id, reason),
                text: String::new(),
                output: Vec::new(),
                provenance: ticket.provenance().clone(),
                duration_ms: 0,
                background_calls: state.background_calls(),
            };
            // Settling the turn below releases the record. Staging it here
            // ends the turn and returns the preambles in one commit.
            let _terminal = record_terminal(&self.inner, result, changes).ok()?;
            ticket.take_out(id);
            state.return_preambles(preambles);
            let cut = self.cut_turn(state, turn_id, reason);
            drop(guard);
            self.settle_turn_cancel(cut, reason);
            return Some(submission);
        };
        let journaled = serde_json::to_value(&next.input)
            .map_err(|error| error.to_string())
            .and_then(|input| {
                changes.push(change(StateChange::TurnInput {
                    turn: turn_id,
                    input: Some(input),
                    promoted: next.journal_id,
                    preambles: Vec::new(),
                    after_message: None,
                    policy_generation: None,
                }));
                self.inner
                    .commit_changes(changes)
                    .map_err(|error| error.to_string())
            });
        if let Err(error) = journaled {
            warn!(agent_id = %self.inner.agent_id, %turn_id, %error, "queued submission removal could not be journaled");
            inbox.pending.push_front(next);
            return None;
        }
        let deferred = state.operations.iter_mut().find_map(|work| match work {
            ActorOperation::Turn { input, ticket, .. } if ticket.turn_id() == turn_id => {
                Some(input)
            }
            _ => None,
        });
        let replaced = match deferred {
            Some(input) => {
                **input = next.input;
                Ok(())
            }
            None => self.inner.queue.replace_turn_input(turn_id, next.input),
        };
        if let Err(input) = replaced {
            tracing::error!(agent_id = %self.inner.agent_id, %turn_id, "a waiting turn left the queue during a removal; its messages stay");
            next.input = *input;
            inbox.pending.push_front(next);
            return None;
        }
        inbox.ticket.take_out(id);
        inbox.initial = Some(next.presentation);
        inbox.drained = vec![(next.provenance, next.bytes)];
        inbox.preambles.clear();
        state.return_preambles(preambles);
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

    pub fn identity(&self) -> ActorIdentity {
        self.inner.identity.clone()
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

    /// The next request records its system prompt and tools anew.
    pub(crate) fn rebuild_prefix(&self) {
        self.inner.prefix.rebuild();
    }

    pub(crate) fn history_epoch(&self) -> u64 {
        self.inner.history.load().epoch
    }

    /// The ticket of the most recently admitted turn, whatever admitted it,
    /// while it is live or retained.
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

    pub fn subscribe_config_commits(&self) -> flume::Receiver<ConfigCommit> {
        let (sender, receiver) = flume::unbounded();
        let mut state = self.inner.state.lock_unpoisoned();
        if !state.close_emitted() {
            state.config_observers.push(sender);
        }
        receiver
    }

    pub(crate) fn same_actor(&self, other: &Self) -> bool {
        self.inner.identity == other.inner.identity
    }

    pub(crate) fn owns_ticket(&self, ticket: &TurnTicket) -> bool {
        ticket.belongs_to(&self.inner.identity)
    }

    /// Admits {input} as {options}.when decides. Preparation runs before the
    /// actor state lock; the admission and close decision then linearize
    /// under that lock, so a concurrent `close()`/`shutdown()` cannot admit
    /// after the queue drains. The host must authorize the sender before
    /// calling; provenance never changes the execution's original authority.
    /// Lock order is actor state, then queue or tickets. No policy callback
    /// or backend operation runs under these locks.
    pub fn submit(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<TurnTicket, ActorError> {
        self.admit(input, event_sender, correlation, options)
            .map(|admission| admission.ticket)
    }

    /// `submit`, also returning the presentation the input landed under: the
    /// open turn it joined, or the new turn's.
    pub fn submit_presented(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<(TurnTicket, u64), ActorError> {
        self.admit(input, event_sender, correlation, options)
            .map(|admission| (admission.ticket, admission.presentation))
    }

    /// `submit`, also returning how the input is presented.
    pub fn admit(
        &self,
        input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<Admission, ActorError> {
        match options.when {
            SubmitWhen::Join | SubmitWhen::Existing => {
                self.join_or_admit(input, event_sender, correlation, options)
            }
            SubmitWhen::Queue
            | SubmitWhen::Idle
            | SubmitWhen::After { .. }
            | SubmitWhen::Resend { .. } => {
                self.admit_distinct(input, event_sender, correlation, options)
            }
        }
    }

    /// The turn that a message sent now goes into: the running one, or one
    /// that waits, as long as nothing came after it that separates them.
    fn joinable(&self, state: &ActorState, batchable: bool) -> Option<TurnId> {
        if state.input_held || !batchable {
            return None;
        }
        let active =
            state
                .processing
                .as_ref()
                .and_then(|work| work.turn_id)
                .or(match state.status {
                    ActorStatus::Running(id) => Some(id),
                    ActorStatus::Idle | ActorStatus::Compacting(_) => None,
                });
        let accepts = |inbox: &inbox::InstructionInbox| inbox.open && inbox.batchable;
        active
            .filter(|id| {
                state.instructions.get(id).is_some_and(|inbox| {
                    accepts(inbox)
                        && inbox.policy.is_some() == state.policy.is_some()
                        && state.asked_generation <= inbox.generation
                        && !state
                            .operations
                            .iter()
                            .any(|work| work.separates() && work.id() > inbox.operation)
                        && self.inner.queue.is_empty()
                })
            })
            .or_else(|| {
                let last = Some(state.next_operation_id);
                let mut inboxes = state.instructions.iter();
                inboxes.find_map(|(id, inbox)| {
                    (accepts(inbox) && inbox.submit_operation == last).then_some(*id)
                })
            })
            .filter(|id| !state.is_cancelling(*id))
    }

    fn join_or_admit(
        &self,
        mut input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<Admission, ActorError> {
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
            let target = self.joinable(&state, batchable);
            if let Some(target) = target.filter(|_| {
                options.provenance.origin != TurnOrigin::User || state.preambles.is_empty()
            }) {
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
                    let policy = state.instructions[&target].policy.clone().unwrap();
                    drop(state);
                    constraint(&policy).map_err(ActorError::InvalidConfig)?;
                    state = self.inner.state.lock_unpoisoned();
                    if state.lifecycle != ActorLifecycle::Open
                        || self.joinable(&state, batchable) != Some(target)
                        || state.policy_generation != generation
                        || (options.provenance.origin == TurnOrigin::User
                            && !state.preambles.is_empty())
                        || state.cancelled_correlations.contains_key(&correlation)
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
                            input: Some(StoredJoinedInput { input: payload }),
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
                let starting = state.starts_run(&self.inner.queue, options.presentation);
                let presentation = state.pending_submission(
                    target,
                    &input,
                    options.presentation.settled(starting),
                    Some(options.provenance.origin.clone()),
                );
                let inbox = state
                    .instructions
                    .get_mut(&target)
                    .expect("target checked under actor lock");
                if !inbox.correlations.contains(&correlation) {
                    inbox.correlations.push(correlation.clone());
                }
                inbox.ticket.note_joined(&options.provenance.origin);
                let message = presentation.id;
                inbox.ticket.await_end();
                inbox.pending.push_back(inbox::InstructionEntry {
                    journal_id,
                    presentation,
                    input,
                    provenance: options.provenance,
                    bytes,
                });
                return Ok(Admission {
                    ticket: inbox.ticket.clone(),
                    message,
                    presentation: inbox.presentation,
                    starting,
                });
            }
            if matches!(options.when, SubmitWhen::Existing) {
                return Err(ActorError::Busy);
            }
            if self.inner.tickets.lock_unpoisoned().len() >= MAX_STORED_TURN_RESULTS {
                return Err(ActorError::InstructionOverflow);
            }
            let work = self.inner.reserve_turn_work(&state)?;
            let turn_id = TurnId::generate();
            let ticket = TurnTicket::new(turn_id, self.inner.identity.clone())
                .with_provenance(options.provenance);
            let reason = state.cancelled_correlations.get(&correlation).copied();
            let starting = state.starts_run(&self.inner.queue, options.presentation);
            let shown = options.presentation.settled(starting);
            let (bytes, preambles) =
                self.inner
                    .admit_input(&mut state, ticket.clone(), &mut input, reason.is_none())?;
            state.turn_work.insert(turn_id, work);
            state.next_operation_id = state.next_operation_id.wrapping_add(1);
            let id = state.next_operation_id;
            let presentation_id = state.present(shown, starting);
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
            inbox.preambles = preambles;
            let origin = Some(ticket.provenance().origin.clone());
            let presentation = state.pending_submission(turn_id, &input, shown, origin);
            let message = presentation.id;
            inbox.initial = Some(presentation);
            state.delivery_suspended = false;
            state.instructions.insert(turn_id, inbox);
            let work = ActorOperation::Turn {
                id,
                input: Box::new(input),
                event_sender,
                correlation,
                ticket: Box::new(ticket.clone()),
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
            return Ok(Admission {
                ticket,
                message,
                presentation: presentation_id,
                starting,
            });
        }
    }

    fn admit_distinct(
        &self,
        mut input: AgentInput,
        event_sender: Option<EventSender>,
        correlation: String,
        options: TurnAdmissionOptions,
    ) -> Result<Admission, ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(lifecycle_error(state.lifecycle));
        }
        if !matches!(options.when, SubmitWhen::Queue)
            && (state.idle.is_some() || state.has_pending_work(&self.inner.queue))
        {
            return Err(ActorError::Busy);
        }
        if let SubmitWhen::After { turn, tool_fence } = &options.when {
            if let Some(fence) = tool_fence
                && (state.delivery_wakes()
                    || !state.matches_tool_idle_fence(fence, self.inner.history.load().epoch))
            {
                return Err(ActorError::StaleTurn);
            }
            if state.latest.as_ref().map(TurnOutcome::turn_id) != Some(*turn) {
                return Err(ActorError::StaleTurn);
            }
        }
        if let SubmitWhen::Resend { turn } = options.when {
            input.resend = self
                .inner
                .last_request(&state)
                .and_then(|(last, end)| (last == turn).then_some(end));
            if input.resend.is_none() {
                return Err(ActorError::RequestGone);
            }
        }
        if self.inner.tickets.lock_unpoisoned().len() >= MAX_STORED_TURN_RESULTS {
            return Err(ActorError::InstructionOverflow);
        }
        let work = self.inner.reserve_turn_work(&state)?;
        let turn_id = TurnId::generate();
        let ticket = TurnTicket::new(turn_id, self.inner.identity.clone())
            .with_provenance(options.provenance);
        let reason = state.cancelled_correlations.get(&correlation).copied();
        let starting = state.starts_run(&self.inner.queue, options.presentation);
        let shown = options.presentation.settled(starting);
        let (bytes, preambles) =
            self.inner
                .admit_input(&mut state, ticket.clone(), &mut input, reason.is_none())?;
        state.turn_work.insert(turn_id, work);
        state.delivery_suspended = false;
        state.next_operation_id = state.next_operation_id.wrapping_add(1);
        let after = state.next_operation_id;
        let presentation_id = state.present(shown, starting);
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
        let origin = Some(ticket.provenance().origin.clone());
        let presentation = state.pending_submission(turn_id, &input, shown, origin);
        let message = presentation.id;
        if let Some(inbox) = state.instructions.get_mut(&turn_id) {
            let follow_up = matches!(options.when, SubmitWhen::After { .. });
            inbox.batchable = input.resend.is_some() || follow_up && crate::batchable(&input);
            inbox.submit_operation = follow_up.then_some(after);
            inbox.initial = Some(presentation);
            inbox.preambles = preambles;
            inbox.drained.push((ticket.provenance().clone(), bytes));
            inbox.operation = after;
        }
        let work = ActorOperation::Turn {
            id: after,
            input: Box::new(input),
            event_sender,
            correlation,
            ticket: Box::new(ticket.clone()),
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
        Ok(Admission {
            ticket,
            message,
            presentation: presentation_id,
            starting,
        })
    }

    /// Installs a policy snapshot for subsequent admissions.
    pub fn effective_config(&self) -> Option<Arc<EffectiveAgentConfig>> {
        self.inner.state.lock_unpoisoned().policy.clone()
    }

    /// The turn whose last request [`SubmitWhen::Resend`] would send again now.
    pub fn resendable_turn(&self) -> Option<TurnId> {
        let state = self.inner.state.lock_unpoisoned();
        if state.idle.is_some() || state.has_pending_work(&self.inner.queue) {
            return None;
        }
        self.inner.last_request(&state).map(|(turn, _)| turn)
    }

    /// What the actor is doing now, without the allocations of a full
    /// [`Self::snapshot`].
    pub fn status(&self) -> ActorStatus {
        self.inner.state.lock_unpoisoned().status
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
            identity: self.inner.identity.clone(),
            generation: state.policy_generation,
            config,
        })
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
        let generation = state.policy_generation;
        state.emit(ActorEvent::Config(ConfigCommit {
            identity: self.inner.identity.clone(),
            generation,
            config,
        }));
        Ok(generation)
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

    /// Whether the actor has settled without another input to release a hold.
    /// Closed actors still wait for terminal publications to settle.
    pub(crate) fn is_settled(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        state.pending_publications == 0
            && (state.lifecycle != ActorLifecycle::Open
                || !(state.runner_busy
                    || state.preparing.is_some()
                    || state.has_pending_unheld_work(&self.inner.queue)
                    || (!state.input_held && state.delivery_wakes())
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
        #[cfg(debug_assertions)]
        self.inner
            .checkpoints
            .hit(ActorCheckpoint::BeforeSnapshotState);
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

    pub(crate) fn preserve_unfinished_turns(&self) {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle == ActorLifecycle::Open {
            state.suspended = true;
        }
    }
}
