#[cfg(test)]
use std::sync::{Arc, Mutex};

use super::AgentManagerHandle;
#[cfg(test)]
use super::{
    AgentMetadata, AgentResidency, GraphLifecycle, ManagedTurnAdmission, ManagerError, Node,
};
use crate::actor::ActorRuntimeProbe;
#[cfg(test)]
use crate::actor::{AgentActorHandle, ChildDelivery, DeliveryRejection};
#[cfg(test)]
use crate::journal::JournalCommit;
#[cfg(test)]
use crate::manager::WorkReservation;
use crate::test_util::Checkpoints;
use crate::{ActorError, ActorLifecycle, AgentId};

const MAX_GRAPH_DRAIN_PASSES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ManagerCheckpoint {
    Commit,
    PromptWaitRegistration,
    DescendantCut,
    ShutdownCut,
    ManagedAcquire,
}

impl AgentManagerHandle {
    pub fn checkpoints(&self) -> &Checkpoints<ManagerCheckpoint> {
        &self.0.checkpoints
    }

    pub async fn drain_graph_for_test(
        &self,
    ) -> Result<Vec<(AgentId, ActorRuntimeProbe)>, ActorError> {
        let mut previous = None;
        for _ in 0..MAX_GRAPH_DRAIN_PASSES {
            let actors: Vec<_> = self
                .snapshot()
                .into_iter()
                .filter_map(|node| {
                    let actor = self.actor(node.agent_id).ok()?;
                    (actor.snapshot().lifecycle == ActorLifecycle::Open)
                        .then_some((node.agent_id, actor))
                })
                .collect();
            let mut probes = Vec::with_capacity(actors.len());
            for (id, actor) in actors {
                match actor.runtime_barrier().await {
                    Ok(probe) => probes.push((id, probe)),
                    Err(ActorError::Closed | ActorError::Shutdown) => {}
                    Err(error) => return Err(error),
                }
            }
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
}

#[cfg(test)]
impl AgentManagerHandle {
    pub fn active_agent_count(&self) -> usize {
        self.0.work.active_agents()
    }

    pub fn active_child_count(&self, parent_id: AgentId) -> usize {
        self.0.work.active_children(parent_id)
    }

    pub(crate) fn deliver_reserved(
        &self,
        parent_id: AgentId,
        delivery: Arc<ChildDelivery>,
        work: Vec<WorkReservation>,
    ) -> Result<(), DeliveryRejection> {
        self.deliver_reserved_for(parent_id, delivery, work, None)
    }

    pub(crate) fn deliver(
        &self,
        parent_id: AgentId,
        delivery: Arc<ChildDelivery>,
    ) -> Result<(), DeliveryRejection> {
        self.deliver_reserved(parent_id, delivery, Vec::new())
    }

    pub(crate) fn register_delivery_actor_for_test(&self, actor: &AgentActorHandle) {
        let id = actor.agent_id();
        let node = Node {
            parent_id: None,
            root_id: id,
            depth: 0,
            children: Vec::new(),
            lifecycle: GraphLifecycle::Live,
            residency: AgentResidency::Resident,
            activation: None,
            activation_finishing: false,
            revision_pending: false,
            actor: Some(actor.clone()),
            task: None,
            metadata: AgentMetadata::default(),
            reservation: 0,
            reservation_pending: false,
            detach_pending: false,
            cancel_on_commit: false,
            turn_owner: None,
            terminal: Arc::new(Mutex::new(None)),
            temporary: None,
            last_request: None,
        };
        self.0.work.register(id, None, 0, true);
        let commit = self.agent_spawn_commit(id, &node, actor, None).unwrap();
        self.0.journal.commit(commit).unwrap();
        self.lock_graph().nodes.insert(id, node);
    }

    pub(crate) fn delivery_admission_for_test(
        &self,
        agent_id: AgentId,
        parent_id: AgentId,
    ) -> ManagedTurnAdmission {
        let mut admission = ManagedTurnAdmission::new(Arc::downgrade(&self.0), agent_id);
        admission.parent_delivery = Some(crate::actor::delivery::ParentDelivery {
            parent_id,
            metadata: AgentMetadata::default(),
        });
        admission
    }

    pub fn set_agent_transcript_key(
        &self,
        agent_id: AgentId,
        transcript_key: String,
    ) -> Result<(), ManagerError> {
        let graph = self.lock_graph();
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        if let Some(node) = graph.nodes.get(&agent_id)
            && (node.reservation_pending
                || node.revision_pending
                || node.lifecycle != GraphLifecycle::Live)
        {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        let mut record = self
            .0
            .journal
            .agent(agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if record.parent.is_none() || transcript_key.is_empty() {
            return Err(ManagerError::Policy(
                "child transcript key must be nonempty".into(),
            ));
        }
        if record.transcript_key == transcript_key {
            return Ok(());
        }
        if self.transcript_key_in_use_locked(&graph, &transcript_key, Some(agent_id)) {
            return Err(ManagerError::Policy(
                "child transcript key is already assigned".into(),
            ));
        }
        record.transcript_key = transcript_key;
        self.0
            .journal
            .commit(JournalCommit {
                agents: vec![record],
                ..Default::default()
            })
            .map_err(|error| ManagerError::Policy(error.to_string()))?;
        Ok(())
    }

    pub fn close_descendants(&self, agent_id: AgentId) -> Result<(), ManagerError> {
        let actors = self.capture_subtree(agent_id, false)?;
        for (actor, cut) in actors {
            actor.settle_close(cut);
        }
        Ok(())
    }

    pub(super) async fn wait_until_reaped(&self) {
        loop {
            let listener = self.0.reaped.listen();
            let done = self.lock_graph().nodes.values().all(|node| {
                !node.reservation_pending && !node.revision_pending && node.task.is_none()
            });
            if done && self.cleanup_finished() {
                return;
            }
            listener.await;
        }
    }
}
