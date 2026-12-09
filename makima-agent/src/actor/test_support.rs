use std::sync::Mutex;

use makima_domain::LockExt;

use super::queue::ActorQueue;
use super::{ActorError, ActorLifecycle, ActorState, AgentActorHandle, lifecycle_error};
#[cfg(test)]
use super::{TurnAdmissionOptions, TurnTicket};
use crate::test_util::Checkpoints;
#[cfg(test)]
use crate::{AgentInput, EventSender, types::TurnId};

const QUIESCENCE_BARRIER_ROUNDS: usize = 128;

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
}

#[derive(Default)]
pub(crate) struct ActorTestHooks {
    pub(crate) checkpoints: Checkpoints<ActorCheckpoint>,
    probes: Mutex<Vec<flume::Sender<ActorRuntimeProbe>>>,
}

impl ActorTestHooks {
    /// Receives a probe the next time the runner runs out of work.
    pub(crate) fn next_drain(&self) -> flume::Receiver<ActorRuntimeProbe> {
        let (sender, receiver) = flume::bounded(1);
        self.probes.lock_unpoisoned().push(sender);
        receiver
    }

    pub(super) fn publish_probe(&self, state: &ActorState, queue: &ActorQueue) {
        let mut probes = self.probes.lock_unpoisoned();
        if probes.is_empty() {
            return;
        }
        let probe = ActorRuntimeProbe {
            operations: state.operations.len(),
            queued: if state.input_held {
                queue.unheld_len()
            } else {
                queue.len()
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
        };
        for observer in probes.drain(..) {
            let _ = observer.send(probe.clone());
        }
    }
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

impl AgentActorHandle {
    pub fn checkpoints(&self) -> &Checkpoints<ActorCheckpoint> {
        &self.inner.hooks.checkpoints
    }

    /// Resolves the next time the runner runs out of work.
    pub async fn runtime_barrier(&self) -> Result<ActorRuntimeProbe, ActorError> {
        let receive = {
            let state = self.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open {
                return Err(lifecycle_error(state.lifecycle));
            }
            let receive = self.inner.hooks.next_drain();
            self.inner.queue.notify();
            receive
        };
        receive.recv_async().await.map_err(|_| ActorError::Closed)
    }
}

#[cfg(test)]
impl AgentActorHandle {
    /// Captures the nominal processing turn, including the pop/install gap.
    pub(crate) fn processing_turn_id(&self) -> Option<TurnId> {
        self.inner
            .state
            .lock_unpoisoned()
            .processing
            .as_ref()
            .and_then(|processing| processing.turn_id)
    }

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
}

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
