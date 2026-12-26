//! Exact outcome waiting for admitted turns.
//!
//! A [`TurnTicket`] is created the moment a turn is admitted, so an async
//! waiter can never strand: it resolves as soon as the actor retains the
//! turn's outcome, whether the turn completed, failed, was cancelled, was
//! removed, or was terminalized by a close/clear.

use makima_domain::LockExt;
use std::mem::take;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use event_listener::Event;
use makima_storage::session_state::{StoredCall, turn_ran};
use serde::{Deserialize, Serialize};

use super::ActorIdentity;
use super::inbox::SubmissionId;
use crate::agent::compaction::CompactionOutcome;
use crate::types::{RetryInfo, TurnId, TurnOutcome};

/// Tells a turn that ran from one that never did, which has a duration of 0.
const MIN_RUN_MS: u64 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnResult {
    pub outcome: TurnOutcome,
    pub text: String,
    pub output: Vec<serde_json::Value>,
    pub provenance: TurnProvenance,
    pub duration_ms: u64,
    /// The background calls that still ran when the turn ended.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_calls: Vec<StoredCall>,
}

impl TurnResult {
    fn ran(&self) -> bool {
        let cancelled = match &self.outcome {
            TurnOutcome::Cancelled { reason, .. } => Some((*reason).into()),
            _ => None,
        };
        turn_ran(self.duration_ms, cancelled.as_ref())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOrigin {
    #[default]
    Internal,
    User,
    Plugin,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnProvenance {
    pub origin: TurnOrigin,
    pub plugin: Option<String>,
    pub plugin_generation: Option<u64>,
    pub source_agent: Option<crate::AgentId>,
    pub source_turn: Option<TurnId>,
}

#[derive(Debug, Default)]
struct OutputState {
    text: String,
    retry: Option<RetryInfo>,
    output: Vec<serde_json::Value>,
    result: Option<TurnResult>,
    started: Option<Instant>,
    terminal_sender: Option<crate::EventSender>,
}

impl OutputState {
    fn run_ms(&self) -> u64 {
        self.started.map_or(0, |start| {
            let elapsed = u64::try_from(start.elapsed().as_millis());
            elapsed.unwrap_or(u64::MAX).max(MIN_RUN_MS)
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct TurnOutput(Arc<Mutex<OutputState>>);

impl TurnOutput {
    /// Registers the presentation sink used only after the actor seals its result.
    pub fn set_terminal_sender(&self, sender: crate::EventSender) {
        self.0.lock_unpoisoned().terminal_sender = Some(sender.without_output());
    }

    pub(super) fn take_terminal_sender(&self) -> Option<crate::EventSender> {
        self.0.lock_unpoisoned().terminal_sender.take()
    }

    pub fn begin_text_attempt(&self) {
        let mut state = self.0.lock_unpoisoned();
        if state.result.is_none() {
            state.text.clear();
        }
    }

    /// The request failed, so its text is void, and it is sent again.
    pub fn begin_retry(&self, retry: RetryInfo) {
        let mut state = self.0.lock_unpoisoned();
        if state.result.is_none() {
            state.text.clear();
            state.retry = Some(retry);
        }
    }

    pub fn end_retry(&self) {
        self.0.lock_unpoisoned().retry = None;
    }

    pub fn reconcile_text_attempt(&self, text: &str) {
        let mut state = self.0.lock_unpoisoned();
        if state.result.is_none() {
            state.text.clear();
            state.text.push_str(text);
        }
    }

    pub fn append_text(&self, text: &str) {
        let mut state = self.0.lock_unpoisoned();
        if state.result.is_none() {
            state.retry = None;
            state.text.push_str(text);
        }
    }

    pub fn append_output(&self, output: serde_json::Value) {
        let mut state = self.0.lock_unpoisoned();
        if state.result.is_none() {
            state.output.push(output);
        }
    }
}

#[derive(Clone)]
pub struct TurnTicket {
    turn_id: TurnId,
    actor_identity: ActorIdentity,
    shared: Arc<Shared>,
    output: TurnOutput,
    provenance: TurnProvenance,
}

pub struct AwaitedMessage {
    shared: Arc<Shared>,
    message: SubmissionId,
}

impl Drop for AwaitedMessage {
    fn drop(&mut self) {
        let mut awaited = self.shared.awaited.lock_unpoisoned();
        awaited.retain(|message| *message != self.message);
    }
}

#[derive(Default)]
struct Shared {
    outcome: Mutex<Option<TurnOutcome>>,
    dropped: AtomicBool,
    /// Messages of this turn that were taken out of the queue.
    taken_out: Mutex<Vec<SubmissionId>>,
    /// Messages that a stop threw out of this turn, which goes on.
    dropped_alone: Mutex<Vec<SubmissionId>>,
    /// Messages whose senders hear how they end.
    awaited: Mutex<Vec<SubmissionId>>,
    /// Input that did not come from the user joined this turn.
    joined_by_others: AtomicBool,
    /// A message joined this turn while it was live, so its sender waits for
    /// the end of a turn that it did not start.
    end_awaited: AtomicBool,
    event: Event,
}

impl TurnTicket {
    pub fn from_result(result: TurnResult) -> Self {
        Self::from_result_for_actor(result, ActorIdentity::default())
    }

    pub(crate) fn from_result_for_actor(result: TurnResult, actor_identity: ActorIdentity) -> Self {
        Self {
            turn_id: result.outcome.turn_id(),
            actor_identity,
            provenance: result.provenance.clone(),
            shared: Arc::new(Shared {
                outcome: Mutex::new(Some(result.outcome.clone())),
                ..Default::default()
            }),
            output: TurnOutput(Arc::new(Mutex::new(OutputState {
                started: result.ran().then(Instant::now),
                result: Some(result),
                ..Default::default()
            }))),
        }
    }

    pub(crate) fn new(turn_id: TurnId, actor_identity: ActorIdentity) -> Self {
        Self {
            turn_id,
            actor_identity,
            output: TurnOutput::default(),
            provenance: TurnProvenance::default(),
            shared: Arc::default(),
        }
    }

    /// Assigns a ticket when a root input starts rather than when it queues.
    pub(crate) fn with_provenance(mut self, provenance: TurnProvenance) -> Self {
        self.provenance = provenance;
        self
    }

    pub fn provenance(&self) -> &TurnProvenance {
        &self.provenance
    }

    pub fn output(&self) -> TurnOutput {
        self.output.clone()
    }

    pub fn peek_result(&self) -> Option<TurnResult> {
        self.output.0.lock_unpoisoned().result.clone()
    }

    /// The settled result's text, or what the current reply streamed so far.
    pub fn text(&self) -> String {
        let state = self.output.0.lock_unpoisoned();
        state
            .result
            .as_ref()
            .map_or(&state.text, |result| &result.text)
            .clone()
    }

    /// The retry the turn waits for, until the next request gets a reply.
    pub fn retry(&self) -> Option<RetryInfo> {
        self.output.0.lock_unpoisoned().retry.clone()
    }

    pub async fn wait_result(&self) -> TurnResult {
        self.wait().await;
        self.peek_result()
            .expect("resolved ticket has a frozen result")
    }

    pub(crate) fn belongs_to(&self, actor_identity: &ActorIdentity) -> bool {
        self.actor_identity == *actor_identity
    }

    pub fn turn_id(&self) -> TurnId {
        self.turn_id
    }

    /// Whoever holds it tells the sender of {message} what became of it.
    pub fn await_message(&self, message: SubmissionId) -> AwaitedMessage {
        self.shared.awaited.lock_unpoisoned().push(message);
        AwaitedMessage {
            shared: Arc::clone(&self.shared),
            message,
        }
    }

    pub(super) fn is_awaited(&self, message: SubmissionId) -> bool {
        self.shared.awaited.lock_unpoisoned().contains(&message)
    }

    /// Before it is resolved.
    pub(super) fn mark_dropped(&self) {
        self.shared.dropped.store(true, Ordering::Release);
    }

    /// A stop or a rewind threw the turn away while it waited, so that its
    /// input is nowhere in the conversation.
    pub fn was_dropped(&self) -> bool {
        self.shared.dropped.load(Ordering::Acquire)
    }

    pub(super) fn take_out(&self, message: SubmissionId) {
        self.shared.taken_out.lock_unpoisoned().push(message);
    }

    pub(super) fn drop_message(&self, message: SubmissionId) {
        self.shared.dropped_alone.lock_unpoisoned().push(message);
        self.shared.event.notify(usize::MAX);
    }

    /// Whether [`Self::was_dropped`] holds for {message}, with its turn or
    /// alone. One that was taken out before belongs to whoever did that.
    pub fn has_dropped(&self, message: SubmissionId) -> bool {
        self.dropped_alone(message)
            || (self.was_dropped() && !self.shared.taken_out.lock_unpoisoned().contains(&message))
    }

    fn dropped_alone(&self, message: SubmissionId) -> bool {
        self.shared
            .dropped_alone
            .lock_unpoisoned()
            .contains(&message)
    }

    pub(crate) fn mark_started(&self) {
        let mut state = self.output.0.lock_unpoisoned();
        if state.result.is_none() && state.started.is_none() {
            state.started = Some(Instant::now());
        }
    }

    /// Whether the turn ran. This is the one record of it: a turn starts in
    /// the critical section that emits [`super::ActorEvent::Start`]. A restored
    /// turn that goes on has started before.
    pub(crate) fn has_started(&self) -> bool {
        self.output.0.lock_unpoisoned().started.is_some()
    }

    pub(crate) fn note_joined(&self, origin: &TurnOrigin) {
        if *origin != TurnOrigin::User {
            self.shared.joined_by_others.store(true, Ordering::Release);
        }
    }

    pub(crate) fn await_end(&self) {
        self.shared.end_awaited.store(true, Ordering::Release);
    }

    pub(crate) fn end_awaited(&self) -> bool {
        self.shared.end_awaited.load(Ordering::Acquire)
    }

    /// Whether only the user knows of this turn: it never ran, and nobody
    /// else sent input to it.
    pub(crate) fn known_to_user_only(&self) -> bool {
        self.provenance.origin == TurnOrigin::User
            && !self.shared.joined_by_others.load(Ordering::Acquire)
            && !self.has_started()
    }

    /// The result of a turn that still runs, when {outcome} is all that is known
    /// of its end.
    pub(crate) fn interim_result(&self, outcome: TurnOutcome) -> TurnResult {
        TurnResult {
            outcome,
            text: String::new(),
            output: Vec::new(),
            provenance: self.provenance.clone(),
            duration_ms: self.output.0.lock_unpoisoned().run_ms(),
            background_calls: Vec::new(),
        }
    }

    /// Freezes the result for [`Self::peek_result`] without waking waiters.
    pub(crate) fn seal(&self, outcome: &TurnOutcome, background_calls: Vec<StoredCall>) {
        let mut state = self.output.0.lock_unpoisoned();
        if state.result.is_none() {
            state.retry = None;
            state.result = Some(TurnResult {
                outcome: outcome.clone(),
                text: take(&mut state.text),
                output: take(&mut state.output),
                provenance: self.provenance.clone(),
                duration_ms: state.run_ms(),
                background_calls,
            });
        }
    }

    pub(crate) fn replace_sealed_outcome(&self, outcome: &TurnOutcome) {
        let mut state = self.output.0.lock_unpoisoned();
        if let Some(result) = &mut state.result {
            result.outcome = outcome.clone();
        }
    }

    pub(crate) fn resolve(&self, outcome: TurnOutcome) {
        let mut outcome_slot = self.shared.outcome.lock_unpoisoned();
        if outcome_slot.is_none() {
            self.seal(&outcome, Vec::new());
            *outcome_slot = Some(outcome);
            self.shared.event.notify(usize::MAX);
        }
    }

    /// Waits exactly for this turn's outcome. Returns immediately when it is
    /// already resolved; wakes the moment the actor retains it. Cannot strand.
    pub async fn wait(&self) -> TurnOutcome {
        self.wait_until(|| self.peek()).await
    }

    /// What [`Self::wait`] gives, or `None` once a stop threw {message} out of
    /// the turn, which then ends without an answer to it.
    pub async fn wait_for(&self, message: SubmissionId) -> Option<TurnOutcome> {
        self.wait_until(|| {
            if self.dropped_alone(message) {
                Some(None)
            } else {
                self.peek().map(Some)
            }
        })
        .await
    }

    async fn wait_until<T>(&self, ready: impl Fn() -> Option<T>) -> T {
        loop {
            if let Some(value) = ready() {
                return value;
            }
            let listener = self.shared.event.listen();
            if let Some(value) = ready() {
                return value;
            }
            listener.await;
        }
    }

    pub fn peek(&self) -> Option<TurnOutcome> {
        self.shared.outcome.lock_unpoisoned().clone()
    }
}

/// Resolves once with how one queued compaction settled.
#[derive(Clone)]
pub struct CompactionHandle {
    operation_id: u64,
    run_id: u64,
    shared: Arc<CompactionShared>,
}

struct CompactionShared {
    outcome: Mutex<Option<CompactionOutcome>>,
    cost: Mutex<Option<f64>>,
    reported: AtomicBool,
    started: AtomicBool,
    event: Event,
}

impl CompactionHandle {
    pub(crate) fn new(operation_id: u64, run_id: u64) -> Self {
        Self {
            operation_id,
            run_id,
            shared: Arc::new(CompactionShared {
                outcome: Mutex::new(None),
                cost: Mutex::new(None),
                reported: AtomicBool::new(false),
                started: AtomicBool::new(false),
                event: Event::new(),
            }),
        }
    }

    /// The queue operation id `push_compact` allocated.
    pub fn operation_id(&self) -> u64 {
        self.operation_id
    }

    pub(crate) fn run_id(&self) -> u64 {
        self.run_id
    }

    pub(crate) fn resolve(&self, outcome: CompactionOutcome, cost: Option<f64>) {
        let mut slot = self.shared.outcome.lock_unpoisoned();
        if slot.is_none() {
            *self.shared.cost.lock_unpoisoned() = cost;
            *slot = Some(outcome);
            self.shared.event.notify(usize::MAX);
        }
    }

    /// Marks that the caller's own result reports what this compaction
    /// spends, so turn results leave it out.
    pub(crate) fn mark_reported(&self) {
        self.shared.reported.store(true, Ordering::Release);
    }

    pub(crate) fn is_reported(&self) -> bool {
        self.shared.reported.load(Ordering::Acquire)
    }

    /// What the compaction spent, failed or not, once it settled.
    pub fn cost(&self) -> Option<f64> {
        *self.shared.cost.lock_unpoisoned()
    }

    pub fn peek(&self) -> Option<CompactionOutcome> {
        self.shared.outcome.lock_unpoisoned().clone()
    }

    /// The actor holds what the compaction needs and runs it.
    pub(crate) fn mark_started(&self) {
        self.shared.started.store(true, Ordering::Release);
        self.shared.event.notify(usize::MAX);
    }

    /// Waits until the actor starts running this compaction: true once it
    /// does, false when it settles without ever running.
    pub async fn started(&self) -> bool {
        loop {
            if self.shared.started.load(Ordering::Acquire) {
                return true;
            }
            if self.peek().is_some() {
                return false;
            }
            let listener = self.shared.event.listen();
            if self.shared.started.load(Ordering::Acquire) {
                return true;
            }
            if self.peek().is_some() {
                return false;
            }
            listener.await;
        }
    }

    pub async fn wait(&self) -> CompactionOutcome {
        loop {
            if let Some(outcome) = self.peek() {
                return outcome;
            }
            let listener = self.shared.event.listen();
            if let Some(outcome) = self.peek() {
                return outcome;
            }
            listener.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_lite::future::poll_once;
    use makima_providers::TokenUsage;
    use serde_json::json;
    use test_case::test_case;

    use super::{TurnOrigin, TurnProvenance, TurnResult, TurnTicket};
    use crate::{AgentId, TurnCancellationReason, TurnId, TurnOutcome};

    const TEXT: &str = "frozen response";
    const LATE_TEXT: &str = "late response";
    const PLUGIN: &str = "task";

    #[test_case(true; "ran")]
    #[test_case(false; "never_ran")]
    fn a_result_keeps_whether_the_turn_ran(ran: bool) {
        let ticket = TurnTicket::new(TurnId::generate(), Default::default());
        if ran {
            ticket.mark_started();
        }
        ticket.resolve(TurnOutcome::cancelled(
            AgentId::generate(),
            ticket.turn_id(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::User,
        ));
        let restored = TurnTicket::from_result(ticket.peek_result().unwrap());
        assert_eq!(restored.has_started(), ran);
    }

    #[test]
    fn restored_ticket_is_resolved_without_actor_execution() {
        let result = TurnResult {
            outcome: TurnOutcome::cancelled(
                AgentId::generate(),
                TurnId::generate(),
                TokenUsage::default(),
                2,
                TurnCancellationReason::Interrupted,
            ),
            text: TEXT.into(),
            output: vec![json!({ "answer": [1, true, null] })],
            provenance: TurnProvenance {
                origin: TurnOrigin::Plugin,
                plugin: Some(PLUGIN.into()),
                plugin_generation: Some(3),
                source_agent: Some(AgentId::generate()),
                source_turn: Some(TurnId::generate()),
            },
            duration_ms: 42,
            background_calls: Vec::new(),
        };
        let encoded = serde_json::to_vec(&result).unwrap();
        assert_eq!(
            serde_json::from_slice::<TurnResult>(&encoded).unwrap(),
            result
        );
        let ticket = TurnTicket::from_result(result.clone());
        assert_eq!(ticket.turn_id(), result.outcome.turn_id());
        assert_eq!(ticket.provenance(), &result.provenance);
        assert!(!ticket.belongs_to(&super::ActorIdentity::default()));
        assert_eq!(
            smol::block_on(poll_once(ticket.wait())),
            Some(result.outcome.clone())
        );
        assert_eq!(
            smol::block_on(poll_once(ticket.wait_result())),
            Some(result.clone())
        );
        ticket.output().append_text(LATE_TEXT);
        ticket.output().append_output(json!(LATE_TEXT));
        ticket.output().begin_text_attempt();
        ticket.mark_started();
        ticket.resolve(TurnOutcome::cancelled(
            result.outcome.agent_id(),
            result.outcome.turn_id(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::User,
        ));
        assert_eq!(ticket.peek_result(), Some(result.clone()));
        assert_eq!(ticket.peek(), Some(result.outcome));
    }
}
