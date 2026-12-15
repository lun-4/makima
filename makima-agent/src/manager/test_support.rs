#[cfg(test)]
use std::io;
#[cfg(test)]
use std::sync::Arc;

use makima_providers::Message;
use makima_storage::session_state::StoredAgentSpec;
#[cfg(test)]
use makima_storage::session_state::StoredOffloadRef;

use super::{AgentIncarnation, AgentManagerHandle, AgentRef, GraphLifecycle, ManagerError};
#[cfg(test)]
use super::{AgentMetadata, AgentResidency, Node};
use crate::actor::{ActorRuntimeProbe, settle_quiescent};
#[cfg(test)]
use crate::actor::{AgentActorHandle, ChildDelivery, DeliveryRejection, ManagedTurnAdmission};
use crate::journal::JournalCommit;
#[cfg(test)]
use crate::manager::WorkReservation;
use crate::test_util::Checkpoints;
#[cfg(test)]
use crate::types::TurnId;
use crate::{ActorBackend, ActorError, ActorLifecycle, AgentId, SharedMessages, TurnTicket};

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

    /// Read the latest admitted ticket even while its actor is closing or closed.
    /// Nonresident agents fall back to their latest stored terminal result.
    pub fn latest_retained_turn_ticket(
        &self,
        agent: &AgentRef,
    ) -> Result<Option<TurnTicket>, ManagerError> {
        if !self.same_manager(&agent.manager) {
            return Err(ManagerError::WrongManager);
        }
        let actor = {
            let graph = self.lock_graph();
            let node = graph
                .nodes
                .get(&agent.agent_id)
                .ok_or(ManagerError::UnknownAgent(agent.agent_id))?;
            node.actor.clone()
        };
        if let Some(actor) = actor {
            return Ok(actor.latest_ticket());
        }
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        view.scopes
            .get(&Some(agent.agent_id))
            .and_then(|scope| scope.results.back())
            .map(|(turn, _)| self.retained_turn_ticket(agent, *turn))
            .transpose()
    }

    pub fn set_agent_restoration(
        &self,
        incarnation: &AgentIncarnation,
        spec: StoredAgentSpec,
        restorable: Result<(), String>,
    ) -> Result<(), ManagerError> {
        let graph = self.lock_graph();
        if incarnation.manager_generation != self.generation() {
            return Err(ManagerError::WrongManager);
        }
        let node = graph
            .nodes
            .get(&incarnation.agent_id)
            .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
        if node.reservation != incarnation.reservation {
            return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
        }
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        if node.reservation_pending
            || node.revision_pending
            || node.lifecycle != GraphLifecycle::Live
        {
            return Err(ManagerError::NonLiveAgent(incarnation.agent_id));
        }
        let mut record = self
            .0
            .journal
            .agent(incarnation.agent_id)
            .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
        record.spec = Some(spec);
        record.restorable = restorable;
        self.0
            .journal
            .commit(JournalCommit {
                agents: vec![record],
                ..Default::default()
            })
            .map_err(|error| ManagerError::Policy(error.to_string()))?;
        Ok(())
    }

    pub async fn create_root_deferred_with_config<F, E>(
        &self,
        config: Option<crate::actor::EffectiveAgentConfig>,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
        start: flume::Receiver<()>,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.create_root_deferred_with_id_and_config(
            AgentId::generate(),
            config,
            initial_messages,
            shared_messages,
            factory,
            start,
        )
        .await
    }

    pub async fn drain_graph_for_test(
        &self,
    ) -> Result<Vec<(AgentId, ActorRuntimeProbe)>, ActorError> {
        settle_quiescent(async || {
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
            Ok(probes)
        })
        .await
    }
}

#[cfg(test)]
impl AgentManagerHandle {
    pub(crate) fn retained_turn_ticket_with(
        &self,
        agent: &AgentRef,
        turn_id: TurnId,
        resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<crate::TurnTicket, ManagerError> {
        self.retained_turn_ticket_inner(agent, turn_id, resolve)
    }

    pub(crate) fn pending_continuation_agents(&self) -> Result<Vec<AgentId>, ManagerError> {
        let view = self
            .0
            .journal
            .snapshot()
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        let graph = self.lock_graph();
        Ok(view
            .scopes
            .iter()
            .filter_map(|(agent, scope)| {
                let agent = (*agent)?;
                (scope.has_pending_continuation(view.is_child(agent))
                    && graph.nodes.get(&agent).is_some_and(|node| {
                        node.lifecycle == GraphLifecycle::Dormant
                            && node.residency == AgentResidency::Dormant
                    }))
                .then_some(agent)
            })
            .collect())
    }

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
            actor: Some(actor.clone()),
            ..Node::new(
                None,
                id,
                0,
                GraphLifecycle::Live,
                AgentResidency::Resident,
                AgentMetadata::default(),
                0,
            )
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
