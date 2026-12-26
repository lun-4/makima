use super::actor_error::ActorError;
use super::calls::AgentCall;
use super::config::ConfigCommit;
use super::cut::ActiveCancel;
use super::idle::IdleReservation;
use super::inbox::{PendingSubmission, SubmissionId};
use super::limits::{MAX_PENDING_INSTRUCTION_BYTES, MAX_PENDING_INSTRUCTIONS};
use super::queue::{ActorQueue, QueueProjection};
use super::tickets::{CompactionHandle, TurnOrigin, TurnTicket};
use super::tool_lifecycle::ToolMailbox;
use super::types::{ActorLifecycle, ActorStatus, EffectiveAgentConfig};
use super::{
    ActorEvent, ActorInner, ActorWork, AdmissionPolicyConstraint, ExtractedCompaction,
    ProcessingWork, SubmissionPresentation, correlation_run_id, delivery, inbox, prepared,
};
use crate::AgentInput;
use crate::agent::compaction::{CompactionOutcome, CompactionReport};
use crate::cancel::PublicationGuard;
use crate::manager::WorkReservation;
use crate::tools::ToolActivation;
use crate::types::{
    ActorWorkIdentity, AgentEvent, AgentId, EventSender, RunLedger, TurnCancellationReason, TurnId,
    TurnOutcome,
};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_providers::TokenUsage;
use makima_storage::session_state::StateChange;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Weak};
use tracing::info;

/// Lifecycle, run status, retained totals, and the active turn's
/// cancellation wiring. One lock keeps admission/close and snapshots of
/// lifecycle, status, queue, and latest outcome consistent.
/// `cancelled_correlations` remembers correlations cancelled before their
/// work was pushed (precancel), so a later matching push is dropped or
/// terminalized immediately. Marks for run correlations are retired once a
/// run starts; runs always push with the latest run id, so an older mark can
/// never match again.
pub(crate) struct ActorState {
    pub(super) instructions: HashMap<TurnId, inbox::InstructionInbox>,
    pub(crate) turn_work: HashMap<TurnId, Vec<WorkReservation>>,
    pub(super) calls: Vec<AgentCall>,
    /// Keyed by the child's turn for a report, by the call's key for a result.
    pub(crate) deliveries: HashMap<MakimaId, delivery::PendingDelivery>,
    pub(crate) delivery_order: VecDeque<MakimaId>,
    pub(crate) delivery_seen: VecDeque<TurnId>,
    pub(crate) delivery_runs: HashMap<TurnId, Vec<MakimaId>>,
    pub(crate) delivery_suspended: bool,
    /// The main agent was not told yet which subagents hold the result of a
    /// call from before the restart.
    pub(super) restored_calls_unreported: bool,
    pub(super) input_held: bool,
    pub(super) preambles: Vec<(MakimaId, String)>,
    pub(crate) delivery_held: bool,
    pub(crate) parent_delivery_policy: Option<delivery::ParentDeliveryPolicy>,

    pub(crate) lifecycle: ActorLifecycle,
    pub(crate) tool_attachments: HashMap<String, ToolActivation>,
    pub(crate) tool_mailboxes: HashMap<String, ToolMailbox>,
    pub(super) close_pending: bool,
    pub(super) suspended: bool,
    pub(super) publication_registrations: Vec<Weak<PublicationGuard>>,
    pub(super) pending_publications: usize,
    pub(super) pending_terminal_publications: usize,
    pub(super) idle_pending: bool,
    /// The runner took work and has not run out yet; set across the whole
    /// batch, so a child's result is with its parent before this clears.
    pub(super) runner_busy: bool,
    pub(crate) status: ActorStatus,
    pub(crate) active: Option<ActiveCancel>,
    pub(crate) processing: Option<ProcessingWork>,
    pub(super) idle: Option<IdleReservation>,
    pub(crate) cancelled_correlations: HashMap<String, TurnCancellationReason>,
    pub(crate) extracted_compaction: Option<ExtractedCompaction>,
    pub(crate) cancellation_generation: u64,
    pub(crate) policy_generation: u64,
    /// The generation of the last change that somebody asked for. Work from
    /// before it takes no messages that were sent after it.
    pub(super) asked_generation: u64,
    pub(crate) policy: Option<Arc<EffectiveAgentConfig>>,
    pub(crate) latest: Option<TurnOutcome>,
    pub(super) latest_history_turn: Option<(TurnId, u64, usize)>,
    /// The turn that sent the last request, and that request's last message.
    pub(super) last_request: Option<(TurnId, MakimaId)>,
    /// The committed history when the running turn started, before its
    /// input; readers outside the turn see it even after the turn compacts.
    pub(super) turn_base: Option<Arc<crate::HistorySnapshot>>,
    pub(super) retained_order: VecDeque<TurnId>,
    pub(super) presentation: u64,
    pub(super) usage: TokenUsage,
    pub(super) operations: VecDeque<ActorOperation>,
    pub(super) preparing: Option<u64>,
    pub(super) prepared_publication: Option<prepared::PreparedPublicationState>,
    pub(super) config_publication: Option<Arc<()>>,
    pub(super) config_observers: Vec<flume::Sender<ConfigCommit>>,
    pub(super) event_observers: Vec<flume::Sender<ActorEvent>>,
    pub(super) graph_observers: Vec<(AgentId, flume::Sender<(AgentId, ActorEvent)>)>,
    pub(super) next_operation_id: u64,
    pub(super) next_submission_id: u64,
    /// Handles of queued and running compactions, by journal id, until they settle.
    pub(super) compactions: HashMap<MakimaId, CompactionHandle>,
    /// Identity of the work that settled most recently and is not reported
    /// yet, published once with the idle notification so a frontend can fence
    /// the settlement against the presentation that actually produced it.
    pub(super) settled: Option<ActorWorkIdentity>,
}

pub(super) enum ActorOperation {
    Prepared(Box<prepared::PreparedOperation>),
    Turn {
        id: u64,
        input: Box<AgentInput>,
        event_sender: Option<EventSender>,
        correlation: String,
        ticket: Box<TurnTicket>,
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
    pub(super) fn compact_journal_id(&self) -> Option<MakimaId> {
        match self {
            Self::Compact { journal_id, .. } => Some(*journal_id),
            _ => None,
        }
    }

    pub(super) fn id(&self) -> u64 {
        match self {
            Self::Prepared(pending) => pending.id,
            Self::Turn { id: after, .. } | Self::Compact { id: after, .. } => *after,
        }
    }

    /// Whether messages sent after it stay out of the work before it.
    pub(super) fn separates(&self) -> bool {
        !matches!(self, Self::Prepared(pending) if pending.unasked)
    }

    pub(super) fn projection(&self) -> Option<QueueProjection> {
        match self {
            Self::Prepared(pending) => pending
                .turn
                .as_ref()
                .map(|turn| QueueProjection::Turn(turn.correlation.clone())),
            Self::Turn { correlation, .. } => Some(QueueProjection::Turn(correlation.clone())),
            Self::Compact { instructions, .. } => {
                Some(QueueProjection::Compact(instructions.clone()))
            }
        }
    }
}

impl SubmissionPresentation {
    /// With what a frontend shows of its own settled.
    pub(super) fn settled(mut self, starting: bool) -> Self {
        self.already_displayed &= starting || self.after.is_none();
        self
    }
}

impl ActorState {
    pub(super) fn set_input_hold(&mut self, inner: &ActorInner, held: bool) {
        if self.input_held != held {
            self.change_hold(inner, held, false);
        }
    }

    pub(super) fn hold_every_turn(&mut self, inner: &ActorInner) {
        self.change_hold(inner, true, true);
    }

    fn change_hold(&mut self, inner: &ActorInner, held: bool, every_origin: bool) {
        if let Err(error) = inner.record_input_change(
            self.policy_generation,
            StateChange::InputHold { held, every_origin },
        ) {
            tracing::warn!(%error, agent_id = %inner.agent_id, held, "input hold could not be journaled");
        }
        self.input_held = held;
        inner.queue.set_holds_every_turn(every_origin);
        inner.queue.notify();
        inner.policy_changed.notify(usize::MAX);
    }

    pub(super) fn hold_queued_input(&mut self, inner: &ActorInner, failed: Option<TurnId>) {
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

    pub(super) fn check_instruction_capacity(&self, bytes: usize) -> Result<(), ActorError> {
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
    pub(super) fn reserve_presentation(&mut self, displayed: u64) -> u64 {
        self.presentation = self.presentation.max(displayed) + 1;
        self.presentation
    }

    pub(super) fn push_compact(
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

    pub(super) fn register_compaction(
        &mut self,
        run_id: u64,
        journal_id: MakimaId,
    ) -> CompactionHandle {
        self.next_operation_id = self.next_operation_id.wrapping_add(1);
        let handle = CompactionHandle::new(self.next_operation_id, run_id);
        self.compactions.insert(journal_id, handle.clone());
        handle
    }

    /// The only place a compaction settles: it charges the compaction's spend
    /// to {ledger} (the actor's cumulative usage without one), emits the one
    /// `CompactionDone`, and resolves the handle of {op}. An {op} that already
    /// settled is ignored; `None` settles a compaction no handle waits for.
    pub(crate) fn settle_compaction(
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
            messages: report.installed_messages(),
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
    pub(super) fn adopt_presentation(&mut self, displayed: Option<u64>) -> u64 {
        match displayed {
            Some(displayed) => {
                self.presentation = self.presentation.max(displayed);
                displayed
            }
            None => self.reserve_presentation(0),
        }
    }

    /// Whether {presentation} is of a frontend that shows no run, and nothing
    /// goes before the submission.
    pub(super) fn starts_run(
        &self,
        queue: &ActorQueue,
        presentation: SubmissionPresentation,
    ) -> bool {
        let messages_wait = || self.instructions.values().any(|inbox| inbox.has_waiting());
        presentation.after.is_some()
            && !self.input_held
            && !self.compaction_pending(queue)
            && !messages_wait()
    }

    pub(super) fn compaction_pending(&self, queue: &ActorQueue) -> bool {
        matches!(self.status, ActorStatus::Compacting(_))
            || self.processing.as_ref().is_some_and(|work| work.compact)
            || self
                .operations
                .iter()
                .any(|operation| matches!(operation, ActorOperation::Compact { .. }))
            || queue.has_compact()
    }

    /// The presentation of a new turn. One that starts a run gets a later one
    /// than the frontend showed last.
    pub(super) fn present(&mut self, shown: SubmissionPresentation, starting: bool) -> u64 {
        match shown.after.filter(|_| starting) {
            Some(after) => self.reserve_presentation(after),
            None => self.adopt_presentation(shown.id),
        }
    }

    pub(super) fn pending_submission(
        &mut self,
        turn_id: TurnId,
        input: &AgentInput,
        presentation: SubmissionPresentation,
        origin: Option<TurnOrigin>,
    ) -> PendingSubmission {
        self.next_submission_id += 1;
        PendingSubmission {
            id: SubmissionId(self.next_submission_id),
            journal_id: None,
            turn_id,
            text: input.message.clone(),
            images: input.images.clone(),
            // A resend, or a turn that goes on after a restart, has no
            // message of its own to show.
            already_displayed: presentation.already_displayed
                || (input.message.trim().is_empty() && input.images.is_empty()),
            origin,
        }
    }

    pub(crate) fn publish_idle(&mut self, inner: &ActorInner) {
        if self.idle_pending
            && self.lifecycle == ActorLifecycle::Open
            && self.pending_publications == 0
            && !self.has_pending_work(&inner.queue)
            && inner.tickets.lock_unpoisoned().is_empty()
        {
            self.idle_pending = false;
            let settled = self.settled.take();
            self.emit(ActorEvent::Idle {
                agent_id: inner.agent_id,
                settled,
            });
        }
    }

    pub(crate) fn emit(&mut self, event: ActorEvent) {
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
    pub(crate) fn finish_close(&mut self, inner: &ActorInner) {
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
        }
    }

    /// After Close, a new subscriber gets a disconnected channel rather than
    /// one that never receives anything.
    pub(super) fn close_emitted(&self) -> bool {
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

    /// Why the turn has to stop, if it is being processed and has to.
    pub(super) fn cancellation_reason(&self, turn_id: TurnId) -> Option<TurnCancellationReason> {
        self.processing
            .as_ref()
            .filter(|processing| processing.turn_id == Some(turn_id))?
            .cancellation_reason
    }

    /// Whether the turn stays admitted when it stops, so a restart runs it
    /// again with what joined it: suspension stopped it, not the user.
    pub(super) fn resumes_after_restart(&self, turn_id: TurnId) -> bool {
        self.suspended && self.cancellation_reason(turn_id) != Some(TurnCancellationReason::User)
    }

    /// The turn being processed while it has not taken its input yet.
    pub(super) fn pre_input_turn(&self) -> Option<TurnId> {
        let turn = self.processing.as_ref()?.turn_id?;
        self.instructions
            .get(&turn)
            .is_some_and(|inbox| inbox.initial.is_some())
            .then_some(turn)
    }

    /// Whether a cancel has reached the turn being processed. Its inbox can
    /// still be open then, for the input it had accepted before.
    pub(super) fn is_cancelling(&self, turn: TurnId) -> bool {
        self.processing.as_ref().is_some_and(|processing| {
            processing.turn_id == Some(turn) && processing.cancellation_reason.is_some()
        })
    }

    /// The one way a cancel or close drops turn inboxes: it drops those `cut`
    /// selects but never the inbox of the turn that has not taken its input
    /// yet, which writes what joined it to its history together with its
    /// input before it settles, so accepted input is never lost. After a
    /// suspension the journal keeps what joined it instead.
    pub(super) fn cut_inboxes(&mut self, cut: impl Fn(TurnId) -> bool) {
        let kept = self.pre_input_turn();
        self.instructions
            .retain(|id, _| kept == Some(*id) || !cut(*id));
    }

    pub(super) fn cut_inbox(&mut self, turn_id: TurnId) {
        self.cut_inboxes(|id| id == turn_id);
    }

    /// Lets {preambles} wait for the next user input again, in the order the
    /// user made them.
    pub(super) fn return_preambles(&mut self, preambles: Vec<(MakimaId, String)>) {
        self.preambles.extend(preambles);
        self.preambles.sort_unstable_by_key(|(id, _)| *id);
    }

    /// Whether {turn} still waits to run, prepared or not. The runner takes a
    /// turn from {queue} under the state lock, so the answer holds as long as
    /// the caller keeps that lock.
    pub(super) fn turn_waits(&self, queue: &ActorQueue, turn: TurnId) -> bool {
        queue.contains_turn(turn)
            || self.operations.iter().any(|work| {
                matches!(work, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == turn)
            })
    }

    /// Whether the input hold keeps the turn of {ticket} waiting for the user.
    pub(super) fn holds_turn(&self, queue: &ActorQueue, ticket: &TurnTicket) -> bool {
        self.input_held
            && queue.holds(&ticket.provenance().origin)
            && self.turn_waits(queue, ticket.turn_id())
    }

    pub(super) fn drain_work(&mut self) -> Vec<ActorOperation> {
        self.drain_work_except(|_| false)
    }

    /// Drains queued work, keeping configuration barriers and entries `keep`
    /// selects in their original order.
    pub(super) fn drain_work_except(
        &mut self,
        keep: impl Fn(&ActorOperation) -> bool,
    ) -> Vec<ActorOperation> {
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
    pub(super) fn retire_superseded_precancels(&mut self, work: &ActorWork) {
        let correlation = match work {
            // A compact starts under a run that already started, so its own
            // pushes already matched; surviving marks still guard later
            // pushes into that run.
            ActorWork::Compact { .. } | ActorWork::HistoryEdit(_) => return,
            ActorWork::Turn(admission) => &admission.correlation,
        };
        if correlation_run_id(correlation).is_none() {
            return;
        }
        self.cancelled_correlations
            .retain(|marked, _| correlation_run_id(marked).is_none());
    }

    pub(super) fn idle(policy: Option<Arc<EffectiveAgentConfig>>) -> Self {
        Self {
            instructions: HashMap::new(),
            turn_work: HashMap::new(),
            calls: Vec::new(),
            deliveries: HashMap::new(),
            delivery_order: VecDeque::new(),
            delivery_seen: VecDeque::new(),
            delivery_runs: HashMap::new(),
            delivery_suspended: false,
            restored_calls_unreported: false,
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
            asked_generation: 0,
            policy,
            latest: None,
            latest_history_turn: None,
            last_request: None,
            turn_base: None,
            retained_order: VecDeque::new(),
            presentation: 0,
            usage: TokenUsage::default(),
            operations: VecDeque::new(),
            preparing: None,
            prepared_publication: None,
            config_publication: None,
            config_observers: Vec::new(),
            event_observers: Vec::new(),
            graph_observers: Vec::new(),
            next_operation_id: 0,
            next_submission_id: 0,
            compactions: HashMap::new(),
            settled: None,
        }
    }
}
