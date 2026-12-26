use tracing::info;

use super::actor_error::ActorError;
use super::calls::change;
use super::delivery::{ChildDelivery, DeliveryEvent, DeliveryStatus};
use super::finalize::{cancelled_outcome, finalize_turn, terminalize_work};
use super::history_edit::HistoryEditWork;
use super::inbox::{PendingQueueEntry, PendingSubmission};
use super::state::{ActorOperation, ActorState};
#[cfg(debug_assertions)]
use super::test_support::ActorCheckpoint;
use super::types::{ActorLifecycle, ActorStatus, TurnAdmission};
use super::{
    ActorEvent, ActorInner, ActorWork, AgentActorHandle, delivery, drive_operations,
    lifecycle_error, run_correlation, settle_deferred,
};
use crate::CancelTrigger;
use crate::cancel::{CancelToken, PublicationGuard, ReasonedCancelToken, ReasonedCancelTrigger};
use crate::journal::JournalChange;
use crate::types::{TurnCancellationReason, TurnId};
use makima_domain::LockExt;
use makima_storage::session_state::{StateChange, StoredCallOp};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

pub(crate) struct ActorCloseCut {
    pub(super) deferred: Vec<ActorOperation>,
    pub(super) deliveries: Vec<Arc<ChildDelivery>>,
    pub(super) reason: TurnCancellationReason,
    pub(super) edit: Option<HistoryEditWork>,
    pub(super) lifecycle: ActorLifecycle,
}

pub(crate) struct LocalCancellationCut {
    pub(crate) turn_id: Option<TurnId>,
    pub(crate) fence: u64,
    /// Messages of the user that were thrown away and whose sender is not here
    /// to hear of it.
    pub(crate) unheard: Vec<PendingSubmission>,
    pub(super) deferred: Vec<ActorOperation>,
    pub(super) drained: Vec<ActorWork>,
}

pub(crate) struct TurnCancelCut {
    pub(super) deferred: Vec<ActorOperation>,
    pub(super) queued: Option<TurnAdmission>,
}

pub(crate) struct CorrelationCancelCut {
    pub(crate) active_turn: Option<TurnId>,
    pub(super) deferred: Vec<ActorOperation>,
    pub(super) matched: Vec<ActorWork>,
}

/// Per-turn cancellation wiring: a plain token aborts the run, a reasoned
/// token records why, and the actor fires both when the turn must stop. The
/// correlation lets a targeted cancel match only its own active run.
pub(crate) struct ActiveCancel {
    pub(super) plain: CancelTrigger,
    pub(super) reasoned: ReasonedCancelTrigger,
    pub(super) correlation: Option<String>,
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

    pub(super) fn suspend(self) {
        self.reasoned.suspend();
        self.plain.cancel();
    }
}

impl ActorInner {
    /// Saves that the user cancels the turn that runs, which then still waits for
    /// its calls and their output hooks. After a crash in that time, recovery
    /// would go on with the turn. What the turn saves at its end replaces this.
    ///
    /// Not before the turn took its input, which would be lost with it, and not
    /// for a subagent, since its parent has to hear of the end too. A stop of the
    /// whole thread needs none: its hold says it, and what joined the turn would
    /// go with this.
    fn save_user_cancel(&self, state: &ActorState) {
        let ActorStatus::Running(turn) = state.status else {
            return;
        };
        let managed = self.managed_admission.as_ref();
        let has_parent = managed.is_some_and(|managed| managed.parent_delivery.is_some());
        if state.active.is_none()
            || state.pre_input_turn() == Some(turn)
            || !self.persist_turn_results
            || has_parent
        {
            return;
        }
        let ticket = self.tickets.lock_unpoisoned().get(&turn).cloned();
        let session = self
            .journal
            .as_ref()
            .and_then(|journal| journal.session_id());
        let Some((ticket, session)) = ticket.zip(session) else {
            return;
        };
        let outcome = cancelled_outcome(self.agent_id, turn, TurnCancellationReason::User);
        match ticket.interim_result(outcome).to_stored(session, None) {
            Ok(result) => {
                self.record_changes(vec![JournalChange {
                    agent: Some(self.agent_id),
                    generation: 0,
                    change: StateChange::Turn { turn, result },
                }]);
            }
            Err(error) => {
                tracing::warn!(%error, agent_id = %self.agent_id, %turn, "cancel could not be saved");
            }
        }
    }
}

impl AgentActorHandle {
    pub(crate) fn mark_dropped(&self, turn: TurnId) {
        if let Some(ticket) = self.inner.tickets.lock_unpoisoned().get(&turn) {
            ticket.mark_dropped();
        }
    }

    /// Gives the user back what joined {turn} and goes with it, before its inbox
    /// is cut. A turn that did not take its input yet takes that too.
    fn drop_joined(&self, state: &mut ActorState, turn: TurnId) {
        if state.pre_input_turn() != Some(turn) {
            self.inner.drop_user_input(state, turn);
        }
    }

    /// Messages of the user that wait and that no sender waits for.
    fn unheard(&self, state: &ActorState) -> Vec<PendingSubmission> {
        let messages = self.queue_of(state).into_iter();
        let messages = messages.filter_map(|entry| match entry {
            PendingQueueEntry::Message(message) => Some(message),
            PendingQueueEntry::Compact { .. } => None,
        });
        let is_unheard = |message: &PendingSubmission| {
            let inbox = state.instructions.get(&message.turn_id);
            message.is_users()
                && !message.already_displayed
                && !inbox.is_some_and(|inbox| inbox.ticket.is_awaited(message.id))
        };
        messages.filter(is_unheard).collect()
    }

    /// The turn that the runner has.
    fn mark_cancelled(state: &mut ActorState) -> Option<TurnId> {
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
        turn_id
    }

    fn fire_active(state: &mut ActorState, turn_id: Option<TurnId>) {
        let compacting = matches!(state.status, ActorStatus::Compacting(_));
        if (turn_id.is_some() || compacting)
            && let Some(active) = state.active.take()
        {
            active.fire(TurnCancellationReason::User);
        }
    }

    /// Cancels the turn under way alone. What joined it goes into its history,
    /// and what waits is held until somebody writes again, also a turn that the
    /// runner has and that did not start.
    pub(crate) fn capture_stop(&self, state: &mut ActorState) -> Option<TurnId> {
        state.end_cancelled_calls();
        state.hold_every_turn(&self.inner);
        state.stop_tools("cancelled");
        let turn_id = Self::mark_cancelled(state);
        if let Some(inbox) = turn_id.and_then(|id| state.instructions.get_mut(&id)) {
            inbox.outlives_cancel = true;
        }
        state.cancellation_generation = state.cancellation_generation.wrapping_add(1);
        Self::fire_active(state, turn_id);
        turn_id
    }

    pub(crate) fn capture_local_cancel(
        &self,
        state: &mut ActorState,
        displayed: u64,
    ) -> LocalCancellationCut {
        let mut unheard = self.unheard(state);
        state.end_cancelled_calls();
        state.stop_tools("cancelled");
        state.cancel_prepared_where(|turn| turn.is_some());
        let turn_id = Self::mark_cancelled(state);
        let deliveries: HashSet<_> = state
            .delivery_runs
            .keys()
            .copied()
            .filter(|id| Some(*id) != turn_id)
            .collect();
        if let Some(turn) = turn_id {
            self.drop_joined(state, turn);
        }
        state.cut_inboxes(|id| !deliveries.contains(&id));
        for id in &deliveries {
            self.inner.drop_user_input(state, *id);
        }
        state.cancellation_generation = state.cancellation_generation.wrapping_add(1);
        let deferred = state.drain_work_except(|work| match work {
            ActorOperation::Turn { ticket, .. } => deliveries.contains(&ticket.turn_id()),
            ActorOperation::Prepared(pending) => pending.turn.is_none(),
            _ => true,
        });
        self.inner.save_user_cancel(state);
        Self::fire_active(state, turn_id);
        let drained = self.inner.queue.drain_except(|work| {
            !matches!(work,
            ActorWork::Turn(admission) if !deliveries.contains(&admission.turn_id))
        });
        for work in &deferred {
            if let ActorOperation::Turn { ticket, .. } = work {
                ticket.mark_dropped();
            }
        }
        for work in &drained {
            if let ActorWork::Turn(admission) = work {
                self.mark_dropped(admission.turn_id);
            }
        }
        let kept: HashSet<_> = self.unheard(state).iter().map(|it| it.id).collect();
        unheard.retain(|message| !kept.contains(&message.id));
        drive_operations(&self.inner, state);
        LocalCancellationCut {
            unheard,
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
    /// Cancels exactly the active and queued work present at one actor cut.
    /// The state lock spans active removal and queue draining, so a runner
    /// cannot move a turn through the pop/install gap without observing the cut.
    pub fn cancel_existing(&self) {
        let mut state = self.inner.state.lock_unpoisoned();
        state.cancel_prepared_where(|turn| turn.is_some());
        state.stop_tools("cancelled");
        let turns: Vec<_> = state.instructions.keys().copied().collect();
        for turn in turns {
            self.drop_joined(&mut state, turn);
        }
        state.cut_inboxes(|_| true);
        state.cancellation_generation = state.cancellation_generation.wrapping_add(1);
        if let Some(processing) = &mut state.processing {
            processing
                .cancellation_reason
                .get_or_insert(TurnCancellationReason::User);
        }
        let deferred = state.drain_work();
        self.inner.save_user_cancel(&state);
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
                .any(|inbox| self.inner.queue.holds(&inbox.ticket.provenance().origin))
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
        Ok(self.cut_turn(state, turn_id, reason))
    }

    /// Takes a turn that is known to be admitted out of the actor.
    pub(super) fn cut_turn(
        &self,
        state: &mut ActorState,
        turn_id: TurnId,
        reason: TurnCancellationReason,
    ) -> TurnCancelCut {
        if reason == TurnCancellationReason::User {
            self.drop_joined(state, turn_id);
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
        if running && reason == TurnCancellationReason::User {
            self.inner.save_user_cancel(state);
        }
        if running && let Some(active) = state.active.take() {
            active.fire(reason);
        }
        let queued = self.inner.queue.remove_turn(turn_id);
        let deferred = state.operations.iter().position(|admission| {
            matches!(admission, ActorOperation::Turn { ticket, .. } if ticket.turn_id() == turn_id)
        }).and_then(|index| state.operations.remove(index));
        drive_operations(&self.inner, state);
        TurnCancelCut {
            deferred: deferred.into_iter().collect(),
            queued,
        }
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
        if matched_active && reason == TurnCancellationReason::User {
            self.inner.save_user_cancel(state);
        }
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
            // After the turn's own cancel: a call that moved before it is still
            // here, and one that tries to move after it is refused.
            let end = if shutdown {
                StoredCallOp::interrupted()
            } else {
                StoredCallOp::Dropped
            };
            let ended = state
                .calls
                .iter()
                .filter(|call| call.receipted)
                .map(|call| change(self.inner.agent_id, call.scope.key(), end.clone()))
                .collect();
            self.inner.record_changes(ended);
            for call in &state.calls {
                call.scope.end_now();
            }
            // A suspended turn can still save a receipt, together with the
            // result of a call that ended before it.
            state.calls.retain(|call| shutdown && !call.receipted);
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
        #[cfg(debug_assertions)]
        self.inner.checkpoints.hit(ActorCheckpoint::AfterCloseCut);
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
