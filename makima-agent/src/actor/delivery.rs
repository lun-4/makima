use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use crate::manager::WorkReservation;
use makima_providers::{Message, ObservationSource};
use makima_storage::session_state::{
    MAX_STORED_TURN_RESULTS, StateChange, StoredDeliveryOp, StoredOffloadRef,
};
use serde_json::{Value, json};

use super::limits::{MAX_DELIVERY_BATCH, MAX_DELIVERY_BATCH_BYTES, MAX_DELIVERY_PREVIEW_BYTES};
use super::{
    ActorEvent, ActorInner, ActorLifecycle, ActorOperation, AgentActorHandle, TurnOrigin,
    TurnResult, TurnTicket, drive_operations,
};
use crate::journal::{
    DeliveryInboxUsage, JournalChange, JournalCommit, JournalIncarnation, with_history_changes,
};
use crate::tools::offload::OffloadStore;
use crate::types::{ActorWorkIdentity, ActorWorkKind};
use crate::{AgentInput, TurnCancellationReason, TurnId, TurnOutcome};

const PREVIEW_TEXT_BYTES: usize = 256;
const PREVIEW_METADATA_BYTES: usize = 128;
const DELIVERY_HEADER: &str = "[internal child-result data, not a user instruction]";

#[derive(Clone)]
pub(crate) struct ParentDeliveryPolicy {
    pub auto_deliver: bool,
}

#[derive(Clone)]
pub(crate) struct ParentDelivery {
    pub parent_id: crate::AgentId,
    pub metadata: crate::AgentMetadata,
}

#[derive(Clone)]
pub struct ChildDelivery {
    pub label: Option<String>,
    pub result: TurnResult,
}

impl ChildDelivery {
    pub fn to_json(&self) -> Value {
        let provenance = &self.result.provenance;
        json!({
            "kind": "child_result",
            "agent_id": self.result.outcome.agent_id(),
            "turn_id": self.result.outcome.turn_id(),
            "label": self.label,
            "outcome": self.result.outcome,
            "text": self.result.text,
            "output": self.result.output,
            "duration_ms": self.result.duration_ms,
            "provenance": {
                "origin": match provenance.origin { TurnOrigin::Internal => "internal", TurnOrigin::User => "user", TurnOrigin::Plugin => "plugin" },
                "plugin": provenance.plugin,
                "plugin_generation": provenance.plugin_generation,
                "source_agent": provenance.source_agent,
                "source_turn": provenance.source_turn,
            },
        })
    }

    pub(crate) fn preview(&self, store: Option<&OffloadStore>) -> Self {
        let serialized = self.to_json().to_string();
        if serialized.len() + DELIVERY_HEADER.len() < MAX_DELIVERY_PREVIEW_BYTES {
            return self.clone();
        }
        self.truncated_preview(store, &serialized)
    }

    pub(crate) fn truncated_preview(&self, store: Option<&OffloadStore>, serialized: &str) -> Self {
        let mut preview = self.clone();
        {
            preview.result.text = bounded(&self.result.text, PREVIEW_TEXT_BYTES);
            let mut reference = json!({
                "truncated": true,
                "full_result": {
                    "agent_id": self.result.outcome.agent_id(),
                    "turn_id": self.result.outcome.turn_id(),
                    "lookup": "retained turn result",
                },
            });
            if let Some(store) = store {
                match store.put(serialized) {
                    Ok(saved) => {
                        let path = store.path_of(&saved);
                        if path.as_os_str().len() <= PREVIEW_TEXT_BYTES {
                            reference["offload"] = json!({
                                "path": path,
                                "original_bytes": saved.original_bytes,
                                "saved_bytes": saved.saved_bytes,
                                "complete": saved.original_bytes == saved.saved_bytes,
                                "lookup": "read or grep",
                            });
                            if saved.saved_bytes < saved.original_bytes {
                                reference["diagnostic"] = json!(
                                    "offload file capped; use retained result lookup for the full result"
                                );
                            }
                        } else {
                            reference["diagnostic"] = json!(
                                "offload path exceeds preview budget; use retained result lookup"
                            );
                        }
                    }
                    Err(error) => {
                        reference["diagnostic"] = json!(format!(
                            "file offload failed: {}; use retained result lookup",
                            bounded(&error.to_string(), PREVIEW_METADATA_BYTES),
                        ));
                    }
                }
            } else {
                reference["diagnostic"] = json!(
                    "file offload unavailable: no session offload store; use retained result lookup"
                );
            }
            preview.result.output = vec![reference];
            if let TurnOutcome::Failed { failure, .. } = &mut preview.result.outcome {
                failure.diagnostic = bounded(&failure.diagnostic, PREVIEW_TEXT_BYTES);
                failure.user_message = bounded(&failure.user_message, PREVIEW_TEXT_BYTES);
            }
        }
        preview.label = preview
            .label
            .map(|text| bounded(&text, PREVIEW_METADATA_BYTES));
        preview.result.provenance.plugin = preview
            .result
            .provenance
            .plugin
            .map(|text| bounded(&text, PREVIEW_METADATA_BYTES));
        preview
    }

    pub(crate) fn input(&self) -> AgentInput {
        let envelope = self.to_json();
        AgentInput {
            message: String::new(),
            images: Vec::new(),
            preamble: vec![Message {
                observation_source: Some(ObservationSource::ChildResult {
                    agent_id: self.result.outcome.agent_id().to_string(),
                    turn_id: self.result.outcome.turn_id().to_string(),
                }),
                ..Message::observation(format!("{DELIVERY_HEADER}\n{}", without_nulls(envelope)))
            }],
            prompt: None,
        }
    }
}

fn bounded(text: &str, limit: usize) -> String {
    let mut end = text.len().min(limit);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

/// Absent and null read the same to the model, so the rendered envelope
/// drops null fields rather than spending tokens on them.
fn without_nulls(value: Value) -> Value {
    match value {
        Value::Object(fields) => fields
            .into_iter()
            .filter(|(_, field)| !field.is_null())
            .map(|(key, field)| (key, without_nulls(field)))
            .collect(),
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryRejection {
    ParentUnavailable,
    ParentClosed,
    Overflow,
    Journal(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryStatus {
    Accepted,
    Rejected(DeliveryRejection),
    Discarded(TurnCancellationReason),
    Executed { parent_turn_id: TurnId },
}

#[derive(Clone)]
pub struct DeliveryEvent {
    pub delivery: Arc<ChildDelivery>,
    pub status: DeliveryStatus,
}

pub(crate) struct PendingDelivery {
    /// The report of a child; `None` for the result of a background call.
    pub report: Option<Arc<ChildDelivery>>,
    pub message: Message,
    pub bytes: usize,
    pub(crate) work: Vec<WorkReservation>,
    cancellation_retried: bool,
    arrived_during_run: bool,
}

pub(super) fn restore_pending(
    state: &mut super::ActorState,
    delivery: Arc<ChildDelivery>,
    work: Vec<WorkReservation>,
) {
    let turn = delivery.result.outcome.turn_id();
    let id = turn.makima_id();
    if state.deliveries.contains_key(&id) {
        return;
    }
    let preview = Arc::new(delivery.preview(None));
    let message = preview.input().preamble.remove(0);
    let bytes = message.first_text_content().map_or(0, str::len);
    if !state.delivery_seen.contains(&turn) {
        state.delivery_seen.push_back(turn);
    }
    state.delivery_order.push_back(id);
    state.deliveries.insert(
        id,
        PendingDelivery {
            report: Some(preview),
            message,
            bytes,
            work,
            cancellation_retried: false,
            arrived_during_run: false,
        },
    );
}

#[cfg(test)]
pub(crate) fn admit_delivery(
    inner: &Arc<ActorInner>,
    delivery: Arc<ChildDelivery>,
) -> Result<(), DeliveryRejection> {
    admit_delivery_reserved(inner, delivery, Vec::new())
}

#[cfg(test)]
pub(crate) fn admit_delivery_reserved(
    inner: &Arc<ActorInner>,
    delivery: Arc<ChildDelivery>,
    work: Vec<WorkReservation>,
) -> Result<(), DeliveryRejection> {
    admit_delivery_bound(inner, delivery, work, None)
}

pub(crate) fn admit_delivery_bound(
    inner: &Arc<ActorInner>,
    delivery: Arc<ChildDelivery>,
    work: Vec<WorkReservation>,
    source: Option<JournalIncarnation>,
) -> Result<(), DeliveryRejection> {
    let bindings = source
        .into_iter()
        .chain(inner.journal_incarnation.clone())
        .collect::<Vec<_>>();
    let store = if inner.journal.is_some() {
        None
    } else {
        inner.offload.as_deref()
    };
    let preview = Arc::new(delivery.preview(store));
    let message = preview.input().preamble.remove(0);
    let bytes = message.first_text_content().map_or(0, str::len);
    let mut state = inner.state.lock_unpoisoned();
    if state.lifecycle == ActorLifecycle::Shutdown {
        let journal = inner
            .journal
            .as_ref()
            .ok_or(DeliveryRejection::ParentClosed)?;
        if journal.queue_delivery_for(inner.agent_id, Arc::clone(&delivery), bytes, &bindings)? {
            retain_work(inner, &delivery, work);
        }
        return Ok(());
    }
    if state.lifecycle != ActorLifecycle::Open {
        return Err(DeliveryRejection::ParentClosed);
    }
    let id = delivery.result.outcome.turn_id();
    if state.deliveries.contains_key(&id.makima_id()) || state.delivery_seen.contains(&id) {
        return Ok(());
    }
    if let Some(journal) = &inner.journal {
        if !journal.queue_delivery_for(inner.agent_id, Arc::clone(&delivery), bytes, &bindings)? {
            return Ok(());
        }
    } else {
        DeliveryInboxUsage::from_sizes(
            state
                .deliveries
                .values()
                .filter(|pending| pending.report.is_some())
                .map(|pending| pending.bytes),
        )
        .admit(bytes)?;
    }
    enqueue_live(inner, &mut state, preview, message, bytes, work);
    Ok(())
}

fn enqueue_live(
    inner: &ActorInner,
    state: &mut super::ActorState,
    delivery: Arc<ChildDelivery>,
    message: Message,
    bytes: usize,
    work: Vec<WorkReservation>,
) {
    let id = delivery.result.outcome.turn_id();
    state.delivery_seen.push_back(id);
    if state.delivery_seen.len() > MAX_STORED_TURN_RESULTS {
        state.delivery_seen.pop_front();
    }
    state.emit(ActorEvent::Delivery(DeliveryEvent {
        delivery: Arc::clone(&delivery),
        status: DeliveryStatus::Accepted,
    }));
    enqueue(
        inner,
        state,
        id.makima_id(),
        PendingDelivery {
            report: Some(delivery),
            message,
            bytes,
            work,
            cancellation_retried: false,
            arrived_during_run: true,
        },
    );
}

/// Queues the result of a background call. The agent was told to expect it, so
/// the limits on waiting child reports neither refuse it nor count it.
pub(super) fn queue_call_result(
    inner: &ActorInner,
    state: &mut super::ActorState,
    call: MakimaId,
    text: String,
    work: Vec<WorkReservation>,
) {
    enqueue(
        inner,
        state,
        call,
        PendingDelivery {
            report: None,
            bytes: text.len(),
            message: Message::observation(text),
            work,
            cancellation_retried: false,
            arrived_during_run: true,
        },
    );
}

fn enqueue(
    inner: &ActorInner,
    state: &mut super::ActorState,
    id: MakimaId,
    pending: PendingDelivery,
) {
    state.delivery_suspended = false;
    state.delivery_order.push_back(id);
    state.deliveries.insert(id, pending);
    inner.queue.notify();
}

pub(super) fn publish(inner: &ActorInner, ticket: &TurnTicket) {
    let Some(target) = inner
        .managed_admission
        .as_ref()
        .and_then(|managed| managed.parent_delivery.as_ref())
    else {
        return;
    };
    if matches!(
        ticket.peek_result().map(|result| result.outcome),
        Some(TurnOutcome::Cancelled {
            reason: TurnCancellationReason::Closed | TurnCancellationReason::Shutdown,
            ..
        })
    ) {
        return;
    }
    let policy = {
        let state = inner.state.lock_unpoisoned();
        state.parent_delivery_policy.clone()
    };
    if !policy.is_some_and(|policy| policy.auto_deliver) {
        return;
    }
    let Some(result) = ticket.peek_result() else {
        return;
    };
    let delivery = Arc::new(ChildDelivery {
        label: target.metadata.label.clone(),
        result,
    });
    let work = inner
        .state
        .lock_unpoisoned()
        .turn_work
        .get_mut(&ticket.turn_id())
        .into_iter()
        .flatten()
        .filter_map(WorkReservation::take_report)
        .collect();
    let result = inner
        .managed_admission
        .as_ref()
        .and_then(|managed| managed.manager.upgrade())
        .ok_or(DeliveryRejection::ParentUnavailable)
        .and_then(|manager| {
            crate::AgentManagerHandle::from_inner(manager).deliver_reserved_for(
                target.parent_id,
                Arc::clone(&delivery),
                work,
                inner.journal_incarnation.clone(),
            )
        });
    if let Err(reason) = result {
        inner
            .state
            .lock_unpoisoned()
            .emit(ActorEvent::Delivery(DeliveryEvent {
                delivery,
                status: DeliveryStatus::Rejected(reason),
            }));
    }
}

impl AgentActorHandle {
    pub(crate) fn reconcile_pending_deliveries(
        &self,
        mut work: impl FnMut(crate::AgentId, TurnId) -> Vec<WorkReservation>,
        mut resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<(), super::ActorError> {
        let mut state = self.inner.state.lock_unpoisoned();
        let Some(journal) = &self.inner.journal else {
            return Ok(());
        };
        let mut pending = journal
            .pending_deliveries(self.inner.agent_id)
            .map_err(super::ActorError::HistoryCheckpoint)?;
        if pending.iter().any(|(_, turn, delivery)| {
            delivery.is_none() && !state.deliveries.contains_key(&turn.makima_id())
        }) {
            let view = journal
                .snapshot()
                .fold()
                .map_err(|error| super::ActorError::HistoryCheckpoint(error.to_string()))?;
            for (source, turn, delivery) in &mut pending {
                if delivery.is_some() || state.deliveries.contains_key(&turn.makima_id()) {
                    continue;
                }
                let Some(StoredDeliveryOp::Queued(stored)) = view
                    .scopes
                    .get(&Some(self.inner.agent_id))
                    .and_then(|scope| scope.deliveries.get(&(*source, *turn)))
                else {
                    return Err(super::ActorError::HistoryCheckpoint(
                        "queued delivery is missing from the journal".into(),
                    ));
                };
                let result = TurnResult::from_stored(stored.result.clone(), &mut resolve)
                    .map_err(|error| super::ActorError::HistoryCheckpoint(error.to_string()))?;
                *delivery = Some(Arc::new(ChildDelivery {
                    label: stored.label.clone(),
                    result,
                }));
            }
        }
        let ids = pending
            .iter()
            .map(|(_, turn, _)| turn.makima_id())
            .collect::<Vec<_>>();
        state.deliveries.retain(|id, _| ids.contains(id));
        state.delivery_order.clear();
        for (source, turn, delivery) in pending {
            let id = turn.makima_id();
            if !state.deliveries.contains_key(&id) {
                let delivery = delivery.ok_or_else(|| {
                    super::ActorError::HistoryCheckpoint(
                        "stored delivery was not hydrated before initialization".into(),
                    )
                })?;
                restore_pending(&mut state, delivery, work(source, turn));
            }
            if let Some(pending) = state.deliveries.get_mut(&id)
                && pending.work.is_empty()
            {
                pending.work = work(source, turn);
            }
            if !state.delivery_order.contains(&id) {
                state.delivery_order.push_back(id);
            }
        }
        Ok(())
    }

    pub fn withdraw_child_delivery(&self, child_turn: TurnId) -> bool {
        let mut state = self.inner.state.lock_unpoisoned();
        let child_turn = child_turn.makima_id();
        let Some(delivery) = state
            .deliveries
            .get(&child_turn)
            .and_then(|pending| pending.report.clone())
        else {
            return false;
        };
        if !record_operation(&self.inner, &delivery, StoredDeliveryOp::Withdrawn) {
            return false;
        }
        state.deliveries.remove(&child_turn);
        state.delivery_order.retain(|id| *id != child_turn);
        state.emit(ActorEvent::Delivery(DeliveryEvent {
            delivery,
            status: DeliveryStatus::Discarded(TurnCancellationReason::Withdrawn),
        }));
        true
    }
}

pub(crate) fn change(
    parent_id: crate::AgentId,
    delivery: &ChildDelivery,
    op: StoredDeliveryOp,
) -> JournalChange {
    JournalChange {
        agent: Some(parent_id),
        generation: 0,
        change: StateChange::Delivery {
            id: (
                delivery.result.outcome.agent_id(),
                delivery.result.outcome.turn_id(),
            ),
            op,
        },
    }
}

pub(super) fn record_drop(inner: &ActorInner, delivery: &ChildDelivery) {
    record_operation(inner, delivery, StoredDeliveryOp::Dropped);
}

fn record_operation(inner: &ActorInner, delivery: &ChildDelivery, op: StoredDeliveryOp) -> bool {
    let Some(journal) = &inner.journal else {
        return true;
    };
    match journal.commit(JournalCommit {
        incarnations: inner.journal_incarnation.clone().into_iter().collect(),
        changes: vec![change(inner.agent_id, delivery, op)],
        ..Default::default()
    }) {
        Ok(_) => true,
        Err(error) => {
            tracing::warn!(%error, agent_id = %inner.agent_id, "delivery transition could not be journaled");
            false
        }
    }
}

fn retain_work(inner: &ActorInner, delivery: &ChildDelivery, work: Vec<WorkReservation>) {
    if let Some(manager) = inner
        .managed_admission
        .as_ref()
        .and_then(|managed| managed.manager.upgrade())
    {
        crate::AgentManagerHandle::from_inner(manager).retain_delivery_work(
            inner.agent_id,
            delivery.result.outcome.agent_id(),
            delivery.result.outcome.turn_id(),
            work,
        );
    }
}

/// Empties the queue and returns the child reports in it.
pub(super) fn take_pending(
    inner: &ActorInner,
    state: &mut super::ActorState,
    preserve: bool,
) -> Vec<Arc<ChildDelivery>> {
    state.delivery_order.clear();
    state
        .deliveries
        .drain()
        .filter_map(|(_, pending)| {
            let report = pending.report?;
            if preserve {
                retain_work(inner, &report, pending.work);
            }
            Some(report)
        })
        .collect()
}

pub(super) fn discard(
    inner: &ActorInner,
    state: &mut super::ActorState,
    reason: TurnCancellationReason,
) {
    for delivery in take_pending(inner, state, reason == TurnCancellationReason::Shutdown) {
        if reason != TurnCancellationReason::Shutdown {
            record_drop(inner, &delivery);
        }
        state.emit(ActorEvent::Delivery(DeliveryEvent {
            delivery,
            status: DeliveryStatus::Discarded(reason),
        }));
    }
}

pub(super) fn settle(inner: &ActorInner, turn_id: TurnId, reason: Option<TurnCancellationReason>) {
    let mut state = inner.state.lock_unpoisoned();
    if let Some(batch) = state.delivery_runs.remove(&turn_id)
        && batch.iter().any(|id| state.deliveries.contains_key(id))
    {
        let new_completion = state
            .deliveries
            .values()
            .any(|pending| pending.arrived_during_run);
        let retry_cancellation = reason.is_some_and(|reason| {
            !matches!(
                reason,
                TurnCancellationReason::Closed | TurnCancellationReason::Shutdown
            )
        }) && batch.iter().any(|id| {
            state
                .deliveries
                .get(id)
                .is_some_and(|pending| !pending.cancellation_retried)
        });
        if retry_cancellation {
            for id in &batch {
                if let Some(pending) = state.deliveries.get_mut(id) {
                    pending.cancellation_retried = true;
                }
            }
        }
        state.delivery_suspended = !new_completion && !retry_cancellation;
        state.emit(ActorEvent::DeliveryContinuationFailed {
            parent_turn_id: turn_id,
            reason,
        });
    }
}

pub(super) fn drain(inner: &Arc<ActorInner>, turn_id: TurnId) -> Vec<Message> {
    let mut messages = Vec::new();
    commit(inner, turn_id, &mut |message| messages.push(message));
    messages
}

pub(super) fn commit(inner: &Arc<ActorInner>, turn_id: TurnId, commit: &mut dyn FnMut(Message)) {
    let mut state = inner.state.lock_unpoisoned();
    if state.lifecycle != ActorLifecycle::Open
        || held(inner, &state)
        || state
            .processing
            .as_ref()
            .is_some_and(|work| work.cancellation_reason.is_some())
    {
        return;
    }
    let eligible = state.delivery_runs.get(&turn_id).cloned();
    if eligible.is_none()
        && state
            .instructions
            .get(&turn_id)
            .is_none_or(|inbox| !inbox.open)
    {
        return;
    }
    let mut committed = 0;
    let mut bytes = 0;
    while let Some(id) = state.delivery_order.front().copied() {
        let Some(pending) = state.deliveries.get(&id) else {
            state.delivery_order.pop_front();
            continue;
        };
        // A continuation takes the reports it was started for. Call results
        // join it like any other turn, as its own calls can end while it runs.
        if pending.report.is_some() && eligible.as_ref().is_some_and(|batch| !batch.contains(&id)) {
            break;
        }
        if !joins_batch(committed, bytes + pending.bytes) {
            break;
        }
        let pending = state
            .deliveries
            .remove(&id)
            .expect("head checked under actor lock");
        state.delivery_order.pop_front();
        state
            .turn_work
            .entry(turn_id)
            .or_default()
            .extend(pending.work);
        bytes += pending.bytes;
        let consumed = pending
            .report
            .iter()
            .map(|report| change(inner.agent_id, report, StoredDeliveryOp::Consumed))
            .collect();
        with_history_changes(consumed, || commit(pending.message));
        committed += 1;
        if let Some(delivery) = pending.report {
            state.emit(ActorEvent::Delivery(DeliveryEvent {
                delivery,
                status: DeliveryStatus::Executed {
                    parent_turn_id: turn_id,
                },
            }));
        }
    }
}

/// Whether an entry that brings a batch to {bytes} still joins the {taken}
/// entries before it. A call result can exceed the byte limit by itself, so
/// the first entry always does.
fn joins_batch(taken: usize, bytes: usize) -> bool {
    taken == 0 || (taken < MAX_DELIVERY_BATCH && bytes <= MAX_DELIVERY_BATCH_BYTES)
}

pub(super) fn held(inner: &ActorInner, state: &super::ActorState) -> bool {
    let Some(journal) = &inner.journal else {
        return state.delivery_held;
    };
    let snapshot = journal.snapshot();
    let mut deliveries = BTreeMap::new();
    for record in snapshot.state.iter() {
        if record.agent == Some(inner.agent_id)
            && let StateChange::Delivery { id, op } = &record.change
        {
            deliveries.insert(*id, op);
        }
    }
    deliveries
        .values()
        .any(|op| matches!(op, StoredDeliveryOp::Queued(delivery) if delivery.held))
}

/// Reserve only after explicit FIFO work has drained. Records are not claimed
/// until the model loop inserts them into history at a safe request boundary.
pub(super) fn schedule(inner: &Arc<ActorInner>, state: &mut super::ActorState) {
    if state.lifecycle != ActorLifecycle::Open
        || state.idle.is_some()
        || state.delivery_suspended
        || state.input_held
        || held(inner, state)
        || state.deliveries.is_empty()
        || !state.delivery_runs.is_empty()
        || state.has_pending_work(&inner.queue)
        || !state.operations.is_empty()
    {
        return;
    }
    let turn_id = TurnId::generate();
    let ticket = TurnTicket::new(turn_id, inner.identity.clone());
    let mut bytes = 0;
    let batch: Vec<_> = state
        .delivery_order
        .iter()
        .copied()
        .enumerate()
        .take_while(|(taken, id)| {
            bytes += state.deliveries.get(id).map_or(0, |pending| pending.bytes);
            joins_batch(*taken, bytes)
        })
        .map(|(_, id)| id)
        .collect();
    let work = batch
        .iter()
        .filter_map(|id| state.deliveries.get(id))
        .flat_map(|pending| pending.work.iter().map(WorkReservation::hold_only))
        .collect::<Vec<_>>();
    state.turn_work.insert(turn_id, work);
    inner.admit_ticket_flagging_failure(turn_id, ticket.clone(), None, state.policy_generation);
    for pending in state.deliveries.values_mut() {
        pending.arrived_during_run = false;
    }
    state.delivery_runs.insert(turn_id, batch);
    state.next_operation_id = state.next_operation_id.wrapping_add(1);
    let id = state.next_operation_id;
    let presentation_id = state.reserve_presentation(0);
    let identity = ActorWorkIdentity::new(
        inner.agent_id,
        ActorWorkKind::Turn {
            operation_id: id,
            turn_id,
        },
        presentation_id,
    );
    state.operations.push_back(ActorOperation::Turn {
        id,
        input: Box::new(AgentInput::new(String::new(), Vec::new())),
        event_sender: None,
        correlation: "child-results".into(),
        ticket: Box::new(ticket),
        policy_constraint: None,
        identity,
    });
    drive_operations(inner, state);
}

#[cfg(test)]
mod tests;
