use std::sync::Arc;

use super::{
    ActorError, ActorInner, ActorLifecycle, AgentActorHandle, ChildDelivery, DeliveryRejection,
    PendingSubmission, SubmitWhen, TurnAdmissionOptions, TurnOrigin, TurnProvenance, TurnResult,
    TurnTicket, delivery, lifecycle_error,
};
use crate::AgentInput;
use crate::test_util::Checkpoints;
use crate::types::{AgentId, DoneReason, TurnId, TurnOutcome};

const QUIESCENCE_BARRIER_ROUNDS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActorCheckpoint {
    AfterPop,
    AfterWorkExecution,
    AfterCloseCut,
    /// After a turn's final observation is published and before its
    /// terminal outcome is recorded.
    AfterFinalizationRetire,
    BeforeSnapshotState,
    /// Right after a turn's inbox handed out its instructions, before
    /// anything else touches the actor.
    AfterInstructionTake,
    StalePreparation,
    /// After a transcript read captured its history, before it renders it.
    AfterTranscriptSnapshot,
    /// The runner ran out of work.
    Drained,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorRuntimeProbe {
    pub operations: usize,
    pub queued: usize,
    pub deliveries: usize,
    pub pending_publications: usize,
    pub retained_results: usize,
    pub processing: bool,
}

impl ActorRuntimeProbe {
    pub fn is_quiescent(&self) -> bool {
        self.operations == 0
            && self.queued == 0
            && self.deliveries == 0
            && self.pending_publications == 0
            && !self.processing
    }
}

impl ActorRuntimeProbe {
    fn of(inner: &ActorInner) -> Self {
        let state = inner.state.lock_unpoisoned();
        Self {
            operations: state.operations.len(),
            queued: if state.input_held {
                inner.queue.unheld_len()
            } else {
                inner.queue.len()
            },
            deliveries: if state.input_held {
                0
            } else {
                state.deliveries.len()
            },
            pending_publications: state.pending_publications,
            retained_results: state.retained_order.len(),
            processing: state.processing.is_some()
                || state.active.is_some()
                || state.preparing.is_some(),
        }
    }
}

impl AgentActorHandle {
    pub fn checkpoints(&self) -> &Checkpoints<ActorCheckpoint> {
        &self.inner.checkpoints
    }

    /// Resolves the next time the runner runs out of work.
    pub async fn runtime_barrier(&self) -> Result<ActorRuntimeProbe, ActorError> {
        let receive = {
            let state = self.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open {
                return Err(lifecycle_error(state.lifecycle));
            }
            let receive = self.next_drain();
            self.inner.queue.notify();
            receive
        };
        receive.recv_async().await.map_err(|_| ActorError::Closed)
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

    pub fn cancel_local(&self, displayed: u64) -> (Option<TurnId>, u64) {
        let mut state = self.inner.state.lock_unpoisoned();
        let cut = self.capture_local_cancel(&mut state, displayed);
        drop(state);
        let captured = (cut.turn_id, cut.fence);
        self.settle_local_cancel(cut);
        captured
    }

    #[cfg(test)]
    pub(crate) fn stop_turn(&self) {
        self.capture_stop(&mut self.inner.state.lock_unpoisoned());
    }

    /// Hands this agent the report of a child that finished with {text}.
    pub fn receive_report(&self, text: &str) -> Result<(), DeliveryRejection> {
        let result = TurnResult {
            outcome: TurnOutcome::completed(
                AgentId::generate(),
                TurnId::generate(),
                Default::default(),
                1,
                DoneReason::EndTurn,
            ),
            text: text.into(),
            output: Vec::new(),
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        };
        let report = Arc::new(ChildDelivery {
            label: None,
            result,
        });
        delivery::admit_delivery_bound(&self.inner, report, Vec::new(), None)
    }

    /// Starts a turn after the latest one, as `/goal` starts its follow-ups.
    pub fn follow_up(&self, text: &str) -> Result<TurnTicket, ActorError> {
        let latest = self.snapshot().latest.ok_or(ActorError::StaleTurn)?;
        let options = TurnAdmissionOptions {
            when: SubmitWhen::After {
                turn: latest.turn_id(),
                tool_fence: None,
            },
            provenance: TurnProvenance {
                origin: TurnOrigin::Plugin,
                ..Default::default()
            },
            ..Default::default()
        };
        let input = AgentInput::new(text.into(), Vec::new());
        self.submit(input, None, String::new(), options)
    }

    pub fn committed_message_count(&self) -> usize {
        self.inner.history.load().messages.len()
    }

    /// Receives a probe the next time the runner runs out of work.
    pub(crate) fn next_drain(&self) -> flume::Receiver<ActorRuntimeProbe> {
        let (sender, receiver) = flume::bounded(1);
        let inner = Arc::downgrade(&self.inner);
        self.checkpoints().probe(ActorCheckpoint::Drained, move || {
            if let Some(inner) = inner.upgrade() {
                let _ = sender.send(ActorRuntimeProbe::of(&inner));
            }
        });
        receiver
    }
}

#[cfg(test)]
impl AgentActorHandle {
    pub(crate) fn allocate_processing_presentation(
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

    /// Exact wait for a turn's published outcome, including its terminal checkpoint.
    pub(crate) async fn wait_outcome(&self, turn_id: TurnId) -> Result<TurnOutcome, ActorError> {
        if let Some(ticket) = self.turn_ticket(turn_id) {
            return Ok(ticket.wait().await);
        }
        self.outcome(turn_id)
            .ok_or(ActorError::UnknownTurn(turn_id))
    }

    /// Captures the nominal processing turn, including the pop/install gap.
    pub(crate) fn processing_turn_id(&self) -> Option<TurnId> {
        self.inner
            .state
            .lock_unpoisoned()
            .processing
            .as_ref()
            .and_then(|processing| processing.turn_id)
    }
}

/// Resolves once two consecutive rounds of `probe_round` return the same
/// probes and every probe is quiescent.
pub(crate) async fn settle_quiescent<K: PartialEq>(
    mut probe_round: impl AsyncFnMut() -> Result<Vec<(K, ActorRuntimeProbe)>, ActorError>,
) -> Result<Vec<(K, ActorRuntimeProbe)>, ActorError> {
    let mut previous = None;
    for _ in 0..QUIESCENCE_BARRIER_ROUNDS {
        let probes = probe_round().await?;
        if probes.iter().all(|(_, probe)| probe.is_quiescent())
            && previous.as_ref() == Some(&probes)
        {
            return Ok(probes);
        }
        previous = Some(probes);
        smol::future::yield_now().await;
    }
    Err(ActorError::Busy)
}

pub async fn graph_quiescence_barrier(
    actors: &[AgentActorHandle],
) -> Result<Vec<ActorRuntimeProbe>, ActorError> {
    let probes = settle_quiescent(async || {
        let mut probes = Vec::with_capacity(actors.len());
        for actor in actors {
            probes.push(((), actor.runtime_barrier().await?));
        }
        Ok(probes)
    })
    .await?;
    Ok(probes.into_iter().map(|(_, probe)| probe).collect())
}
