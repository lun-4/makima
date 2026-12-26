#[cfg(debug_assertions)]
use super::test_support::ActorCheckpoint;
use super::tickets::{TurnResult, TurnTicket};
use super::types::{TerminalCheckpointSnapshot, TurnAdmission};
use super::{ActorEvent, ActorInner, ActorWork, TERMINAL_CHECKPOINT_PANICKED, delivery};
use crate::journal::{JournalChange, JournalError, TerminalGuard};
use crate::types::{
    ActorWorkIdentity, AgentEvent, AgentId, EventSender, TurnCancellationReason, TurnId,
    TurnOutcome,
};
use futures_lite::FutureExt;
use makima_domain::LockExt;
use makima_providers::TokenUsage;
use makima_storage::session_state::{ContextMeasurement, MAX_STORED_TURN_RESULTS};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Retains one outcome and retires its cancellation and ticket registration.
/// The first call wins; terminal registration is gone before any waiter or
/// event recipient can observe the outcome. When `settle_runner` is set, the
/// runner's active slot clears in the same critical section, so no snapshot
/// pairs a running or idle status with the wrong latest outcome.
///
/// A turn that never ran leaves no trace in what others read as the agent's
/// last work: `latest`, the tool controllers, and `settled` while work that
/// did run waits for its idle report.
pub(super) fn retire_turn(
    inner: &ActorInner,
    turn_id: TurnId,
    outcome: &mut TurnOutcome,
    settled: ActorWorkIdentity,
    settle_runner: bool,
    history_ready: bool,
) -> Option<Option<TurnTicket>> {
    let mut outcomes = inner.outcomes.lock_unpoisoned();
    let mut state = inner.state.lock_unpoisoned();
    let cancellation_reason = state.cancellation_reason(turn_id);
    let started = {
        let tickets = inner.tickets.lock_unpoisoned();
        tickets.get(&turn_id).is_some_and(TurnTicket::has_started)
    };
    // The log has its input, and the hold of the stop keeps it for the user.
    let waits_after_stop = !started
        && state
            .instructions
            .get(&turn_id)
            .is_some_and(|inbox| inbox.outlives_cancel && inbox.initial.is_some());
    if waits_after_stop
        || state.resumes_after_restart(turn_id)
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
            request_end: outcome.request_end(),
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
    state.tool_settled(turn_id, outcome, started);
    if state.release_idle_permission(turn_id) {
        inner.queue.notify();
        inner.policy_changed.notify(usize::MAX);
    }
    let history = inner.history.load();
    inner.coverage.lock_unpoisoned().insert(
        turn_id,
        history_ready.then_some((history.epoch, history.messages.len())),
    );
    if started {
        state.latest = Some(outcome.clone());
    }
    if let Some(end) = outcome.request_end() {
        state.last_request = Some((turn_id, end));
    }
    // A failure to start is shown to the user, a cancelled wait is not.
    if started || state.settled.is_none() || matches!(outcome, TurnOutcome::Failed { .. }) {
        state.settled = Some(settled);
    }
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
    let is_cancelled = matches!(
        outcome,
        TurnOutcome::Cancelled {
            reason: TurnCancellationReason::User,
            ..
        }
    );
    if let Some(ticket) = ticket.as_ref().filter(|_| is_cancelled && !started) {
        ticket.mark_dropped();
    }
    let mut retained = inner.retained_tickets.lock_unpoisoned();
    if ticket.as_ref().is_some_and(TurnTicket::known_to_user_only) {
        let mut latest_admitted = inner.latest_admitted.lock_unpoisoned();
        if *latest_admitted == Some(turn_id) {
            let known = retained
                .iter()
                .filter(|(_, ticket)| !ticket.known_to_user_only())
                .map(|(turn, _)| turn);
            *latest_admitted = tickets.keys().chain(known).max().copied();
        }
    }
    if let Some(ticket) = &ticket {
        retained.insert(turn_id, ticket.clone());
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

/// Stages the turn's terminal record together with {changes}; `Err` when the
/// journal refused it. A record that is still held is staged only once.
pub(super) fn record_terminal(
    inner: &ActorInner,
    result: TurnResult,
    changes: Vec<JournalChange>,
) -> Result<Option<TerminalGuard>, JournalError> {
    let Some(journal) = inner
        .journal
        .as_ref()
        .filter(|_| inner.persist_turn_results)
    else {
        return inner.commit_changes(changes).map(|()| None);
    };
    journal
        .stage_terminal(
            inner.journal_incarnation.clone(),
            result,
            inner.offload.clone(),
            0,
            changes,
        )
        .inspect_err(|error| {
            tracing::warn!(%error, agent_id = %inner.agent_id, "terminal result could not be staged");
        })
}

pub(super) fn retire_and_publish(
    inner: &Arc<ActorInner>,
    turn_id: TurnId,
    outcome: TurnOutcome,
    admission: &TurnAdmission,
    deliver: bool,
    settle_runner: bool,
    history_ready: bool,
) {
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
        #[cfg(debug_assertions)]
        inner
            .checkpoints
            .hit(ActorCheckpoint::AfterFinalizationRetire);
        // A turn that no message started has no sender of its own. Retiring it
        // closed its inbox, so nothing joins after this check.
        let presentation = admission
            .event_sender
            .as_ref()
            .or_else(|| {
                let session = inner.context_event_sender.as_ref();
                session.filter(|_| admission.ticket.end_awaited())
            })
            .filter(|_| deliver)
            .map(|sender| sender.with_identity_of(sender.identity().or(Some(admission.work))));
        let terminal = ticket
            .as_ref()
            .and_then(|ticket| {
                ticket.seal(&outcome, inner.background_calls());
                ticket.peek_result()
            })
            .map(|result| record_terminal(inner, result, Vec::new()));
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

pub(super) fn replace_terminal_outcome(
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

pub(super) fn publish_terminal(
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
            state.emit(ActorEvent::End {
                result,
                started: ticket.has_started(),
            });
        }
    }
    state.turn_work.remove(&turn_id);
    state.pending_publications -= 1;
    state.pending_terminal_publications -= 1;
    state.finish_close(inner);
    state.publish_idle(inner);
    inner.queue.notify();
}

pub(super) fn terminalize_work(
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

pub(crate) fn cancelled_outcome(
    agent_id: AgentId,
    turn_id: TurnId,
    reason: TurnCancellationReason,
) -> TurnOutcome {
    TurnOutcome::cancelled(agent_id, turn_id, TokenUsage::default(), 0, reason)
}
