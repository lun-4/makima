//! The actor's sole FIFO deque.
//!
//! Every push, pop, interrupt extraction, removal, clear, snapshot, and drain
//! goes through this one lock-backed deque.

use makima_domain::LockExt;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::{
    ActorInner, ActorWork, ExtractedCompaction, PendingQueueEntry, TurnAdmission, TurnOrigin,
};
use crate::agent::CompactSettlements;
use crate::cancel::CancelToken;
use crate::types::TurnId;
use crate::{AgentInput, ExtractedCommand};
use makima_domain::id::MakimaId;

/// Neutral projection of one queued item, enough for the TUI to draw the
/// queue panel without importing UI types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueProjection {
    Compact(Option<String>),
    Control(String),
    Turn(String),
}

impl From<&ActorWork> for QueueProjection {
    fn from(work: &ActorWork) -> Self {
        match work {
            ActorWork::Compact { instructions, .. } => Self::Compact(instructions.clone()),
            ActorWork::HistoryEdit(_) => Self::Control("rewind".into()),
            ActorWork::Turn(admission) => Self::Turn(admission.correlation.clone()),
        }
    }
}

/// One lock-backed FIFO deque of [`ActorWork`]. Shared through `Arc`.
pub struct ActorQueue {
    items: Mutex<VecDeque<ActorWork>>,
    /// Whether the input hold keeps every turn waiting, as a stop does, and a
    /// restart with continuation off a child's. Any other keeps only the user's.
    holds_every_turn: AtomicBool,
    notify_tx: flume::Sender<()>,
    notify_rx: Mutex<Option<flume::Receiver<()>>>,
}

impl Default for ActorQueue {
    fn default() -> Self {
        let (notify_tx, notify_rx) = flume::bounded::<()>(1);
        Self {
            items: Mutex::new(VecDeque::new()),
            holds_every_turn: AtomicBool::new(false),
            notify_tx,
            notify_rx: Mutex::new(Some(notify_rx)),
        }
    }
}

impl ActorQueue {
    /// Pushes `work` at the back and wakes the runner.
    pub fn push(&self, work: ActorWork) {
        self.items.lock_unpoisoned().push_back(work);
        self.notify();
    }

    /// Pops the front item, or `None` when the queue is empty.
    pub fn pop(&self) -> Option<ActorWork> {
        self.items.lock_unpoisoned().pop_front()
    }

    /// Whether an input hold keeps a turn from `origin` waiting.
    pub(super) fn holds(&self, origin: &TurnOrigin) -> bool {
        self.holds_every_turn.load(Ordering::Relaxed) || *origin == TurnOrigin::User
    }

    pub(super) fn set_holds_every_turn(&self, every: bool) {
        self.holds_every_turn.store(every, Ordering::Relaxed);
    }

    fn runs_during_input_hold(&self, work: &ActorWork) -> bool {
        !matches!(work, ActorWork::Turn(admission) if self.holds(&admission.ticket.provenance().origin))
    }

    pub(super) fn pop_unheld(&self) -> Option<ActorWork> {
        let mut items = self.items.lock_unpoisoned();
        let index = items
            .iter()
            .position(|work| self.runs_during_input_hold(work))?;
        items.remove(index)
    }

    pub(super) fn has_unheld_work(&self) -> bool {
        self.items
            .lock_unpoisoned()
            .iter()
            .any(|work| self.runs_during_input_hold(work))
    }

    #[cfg(debug_assertions)]
    pub(super) fn unheld_len(&self) -> usize {
        self.items
            .lock_unpoisoned()
            .iter()
            .filter(|work| self.runs_during_input_hold(work))
            .count()
    }

    /// Extracts the given admitted turn from anywhere in the queue without
    /// disturbing the others. Returns `None` when it is not queued (already
    /// running or already consumed).
    pub fn remove_turn(&self, turn_id: TurnId) -> Option<TurnAdmission> {
        let mut items = self.items.lock_unpoisoned();
        let index = items
            .iter()
            .position(|w| matches!(w, ActorWork::Turn(a) if a.turn_id == turn_id))?;
        match items.remove(index) {
            Some(ActorWork::Turn(admission)) => Some(*admission),
            _ => unreachable!("remove_turn position matched a Turn"),
        }
    }

    pub(super) fn has_compact(&self) -> bool {
        self.items
            .lock_unpoisoned()
            .iter()
            .any(|work| matches!(work, ActorWork::Compact { .. }))
    }

    pub(super) fn compact_journal_id(&self, operation_id: u64) -> Option<MakimaId> {
        self.items
            .lock_unpoisoned()
            .iter()
            .find_map(|work| match work {
                ActorWork::Compact {
                    operation_id: id,
                    journal_id,
                    ..
                } if *id == operation_id => Some(*journal_id),
                _ => None,
            })
    }

    pub(super) fn remove_compact(&self, operation_id: u64) -> Option<PendingQueueEntry> {
        let mut items = self.items.lock_unpoisoned();
        let index = items.iter().position(
            |work| matches!(work, ActorWork::Compact { operation_id: id, .. } if *id == operation_id),
        )?;
        match items.remove(index)? {
            ActorWork::Compact {
                run_id,
                instructions,
                ..
            } => Some(PendingQueueEntry::Compact {
                operation_id,
                run_id,
                instructions,
            }),
            _ => None,
        }
    }

    pub(super) fn has_prepared_turn(&self, turn_id: TurnId) -> bool {
        self.items.lock_unpoisoned().iter().any(|work| {
            matches!(work, ActorWork::Turn(admission)
                if admission.turn_id == turn_id && admission.admission.is_some())
        })
    }

    pub fn replace_turn_input(
        &self,
        turn_id: TurnId,
        input: AgentInput,
    ) -> Result<(), Box<AgentInput>> {
        let mut items = self.items.lock_unpoisoned();
        for work in items.iter_mut() {
            if let ActorWork::Turn(admission) = work
                && admission.turn_id == turn_id
            {
                admission.input = Some(input);
                return Ok(());
            }
        }
        Err(Box::new(input))
    }

    /// Turns carry a host correlation; compacts use their canonical `r{run_id}` encoding.
    fn correlation_of(work: &ActorWork) -> Option<Cow<'_, str>> {
        match work {
            ActorWork::Turn(a) => Some(Cow::Borrowed(a.correlation.as_str())),
            ActorWork::Compact { run_id, .. } => Some(Cow::Owned(super::run_correlation(*run_id))),
            ActorWork::HistoryEdit(_) => None,
        }
    }

    /// Removes every queued item whose correlation matches, returning them in
    /// FIFO order. Unrelated items stay untouched.
    pub fn remove_correlation(&self, correlation: &str) -> Vec<ActorWork> {
        let mut items = self.items.lock_unpoisoned();
        let matching: Vec<usize> = items
            .iter()
            .enumerate()
            .filter(|(_, w)| Self::correlation_of(w).as_deref() == Some(correlation))
            .map(|(i, _)| i)
            .collect();
        let mut removed = Vec::with_capacity(matching.len());
        for index in matching.into_iter().rev() {
            if let Some(work) = items.remove(index) {
                removed.push(work);
            }
        }
        removed.reverse();
        removed
    }

    pub fn len(&self) -> usize {
        self.items.lock_unpoisoned().len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.lock_unpoisoned().is_empty()
    }

    /// Removes every item and returns them in FIFO order.
    pub fn drain_all(&self) -> Vec<ActorWork> {
        let mut items = self.items.lock_unpoisoned();
        std::mem::take(&mut *items).into()
    }

    /// Drains every item `keep` does not select; kept items stay in order.
    pub fn drain_except(&self, keep: impl Fn(&ActorWork) -> bool) -> Vec<ActorWork> {
        let mut items = self.items.lock_unpoisoned();
        let mut drained = Vec::new();
        let mut kept = VecDeque::with_capacity(items.len());
        for work in std::mem::take(&mut *items) {
            if keep(&work) {
                kept.push_back(work);
            } else {
                drained.push(work);
            }
        }
        *items = kept;
        drained
    }

    /// A neutral snapshot of the queue for the TUI projection.
    pub(super) fn project_pending(
        &self,
        messages: &impl Fn(TurnId) -> Vec<PendingQueueEntry>,
    ) -> Vec<PendingQueueEntry> {
        self.items
            .lock_unpoisoned()
            .iter()
            .flat_map(|work| match work {
                ActorWork::Turn(turn) => messages(turn.turn_id),
                ActorWork::Compact {
                    operation_id,
                    run_id,
                    instructions,
                    ..
                } => vec![PendingQueueEntry::Compact {
                    operation_id: *operation_id,
                    run_id: *run_id,
                    instructions: instructions.clone(),
                }],
                _ => Vec::new(),
            })
            .collect()
    }

    pub fn snapshot(&self) -> Vec<QueueProjection> {
        self.items
            .lock_unpoisoned()
            .iter()
            .map(Into::into)
            .collect()
    }

    /// Wakes the runner. Debounced by the bounded channel: at most one token
    /// is pending while the runner drains everything in one pass.
    pub fn notify(&self) {
        let _ = self.notify_tx.try_send(());
    }

    /// Hands the runner its notify receiver. Called exactly once per queue.
    pub(crate) fn take_notify_rx(&self) -> flume::Receiver<()> {
        self.notify_rx
            .lock_unpoisoned()
            .take()
            .expect("actor queue notify receiver taken once")
    }

    /// Whether {work} is a compaction for the turn that runs with policy
    /// {turn}: nobody asked for another policy between them.
    fn is_interrupt(work: &ActorWork, turn: u64) -> bool {
        matches!(work, ActorWork::Compact { generation, asked_generation, .. }
            if (*asked_generation..=*generation).contains(&turn))
    }

    pub(super) fn has_interrupt(&self, turn: u64) -> bool {
        let items = self.items.lock_unpoisoned();
        items
            .front()
            .is_some_and(|work| Self::is_interrupt(work, turn))
    }

    /// Extracts a compaction for that turn without crossing ordered work.
    pub(crate) fn pop_interrupt(&self, turn: u64) -> Option<(ExtractedCommand, MakimaId, u64)> {
        let mut items = self.items.lock_unpoisoned();
        items
            .front()
            .filter(|work| Self::is_interrupt(work, turn))?;
        match items.pop_front()? {
            ActorWork::Compact {
                instructions,
                journal_id,
                run_id,
                ..
            } => Some((
                ExtractedCommand::Compact {
                    instructions,
                    op: Some(journal_id),
                    cancel: None,
                },
                journal_id,
                run_id,
            )),
            _ => unreachable!("front was matched as compact"),
        }
    }
}

/// A scheduler-side [`InterruptSource`](crate::InterruptSource) for compaction
/// commands handled between model requests.
#[derive(Clone)]
pub struct InterruptQueue {
    inner: Arc<ActorInner>,
    cancellation_generation: u64,
    policy_generation: u64,
    settlements: CompactSettlements,
    cancel: CancelToken,
}

impl InterruptQueue {
    pub(crate) fn new(
        inner: Arc<ActorInner>,
        cancellation_generation: u64,
        policy_generation: u64,
        settlements: CompactSettlements,
        cancel: CancelToken,
    ) -> Self {
        Self {
            inner,
            cancellation_generation,
            policy_generation,
            settlements,
            cancel,
        }
    }
}

impl crate::InterruptSource for InterruptQueue {
    fn poll_ready(&self) -> Pin<Box<dyn Future<Output = Option<ExtractedCommand>> + Send + '_>> {
        Box::pin(async { self.poll() })
    }

    /// An extracted compaction keeps its own cancellation route: cancelling
    /// its run correlation fires a child of the turn's token.
    fn poll(&self) -> Option<ExtractedCommand> {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.cancellation_generation != self.cancellation_generation {
            return None;
        }
        let (mut command, journal_id, run_id) =
            self.inner.queue.pop_interrupt(self.policy_generation)?;
        if let ExtractedCommand::Compact { cancel, .. } = &mut command {
            if let Some(handle) = state.compactions.get(&journal_id) {
                handle.mark_started();
            }
            let (trigger, token) = self.cancel.child();
            state.extracted_compaction = Some(ExtractedCompaction {
                journal_id,
                correlation: super::run_correlation(run_id),
                trigger,
            });
            *cancel = Some(token);
        }
        self.settlements
            .lock_unpoisoned()
            .push((journal_id, self.policy_generation));
        Some(command)
    }
}

#[cfg(test)]
mod tests {
    use super::ActorQueue;
    use crate::ExtractedCommand;
    use crate::actor::{ActorIdentity, ActorWork, TurnAdmission, TurnTicket};
    use crate::types::{ActorWorkIdentity, ActorWorkKind, AgentId, TurnId};
    use makima_domain::id::MakimaId;

    const INSTRUCTIONS: &str = "retain decisions";

    fn compact(generation: u64) -> ActorWork {
        ActorWork::Compact {
            operation_id: generation,
            run_id: generation,
            instructions: Some(INSTRUCTIONS.into()),
            generation,
            asked_generation: generation,
            policy: None,
            work: ActorWorkIdentity::new(
                AgentId::generate(),
                ActorWorkKind::Compact {
                    operation_id: generation,
                },
                generation,
            ),
            journal_id: MakimaId::generate(),
        }
    }

    #[test_case::test_case(1, true; "same_generation")]
    #[test_case::test_case(2, false; "different_generation")]
    fn compaction_interrupt_respects_policy_generation(generation: u64, compatible: bool) {
        let queue = ActorQueue::default();
        queue.push(compact(1));
        let extracted = queue.pop_interrupt(generation);
        assert_eq!(extracted.is_some(), compatible);
        assert_eq!(queue.len(), usize::from(!compatible));
        if let Some((ExtractedCommand::Compact { instructions, .. }, _, _)) = extracted {
            assert_eq!(instructions.as_deref(), Some(INSTRUCTIONS));
        } else {
            assert!(!compatible);
        }
    }

    #[test]
    fn compaction_interrupt_does_not_cross_queued_turn() {
        let queue = ActorQueue::default();
        let turn_id = TurnId::generate();
        queue.push(ActorWork::Turn(Box::new(TurnAdmission {
            turn_id,
            input: None,
            event_sender: None,
            correlation: String::new(),
            work: ActorWorkIdentity::new(
                AgentId::generate(),
                ActorWorkKind::Turn {
                    operation_id: 0,
                    turn_id,
                },
                0,
            ),
            generation: 1,
            policy: None,
            ticket: TurnTicket::new(turn_id, ActorIdentity::default()),
            admission: None,
        })));
        queue.push(compact(1));
        assert!(queue.pop_interrupt(1).is_none());
        assert_eq!(queue.len(), 2);
        assert!(matches!(queue.pop(), Some(ActorWork::Turn(_))));
        assert!(matches!(
            queue.pop_interrupt(1),
            Some((ExtractedCommand::Compact { .. }, _, _))
        ));
        assert!(queue.is_empty());
    }

    #[test]
    fn compaction_interrupt_preserves_fifo_across_policy_boundary() {
        let queue = ActorQueue::default();
        queue.push(compact(1));
        queue.push(compact(2));
        assert!(queue.pop_interrupt(2).is_none());
        assert!(matches!(
            queue.pop_interrupt(1),
            Some((ExtractedCommand::Compact { .. }, _, _))
        ));
        assert!(queue.pop_interrupt(1).is_none());
        assert!(matches!(
            queue.pop_interrupt(2),
            Some((ExtractedCommand::Compact { .. }, _, _))
        ));
        assert!(queue.is_empty());
    }
}
