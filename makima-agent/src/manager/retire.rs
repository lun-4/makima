use super::manager_error::{ManagerError, ReactivationError};
use super::types::{
    AgentIncarnation, AgentRef, AgentResidency, CurrentManagedTurn, GraphLifecycle,
};
use super::{AgentManagerHandle, GraphState, work};
use crate::input_watch::WatchedGuard;
use crate::journal::{JournalCommit, JournalError};
use crate::{AgentActorHandle, AgentId};
use futures_lite::future::or;
use makima_storage::session_state::{StoredAgentLifecycle, StoredAgentRecord, StoredDeliveryOp};
use tracing::warn;

impl AgentManagerHandle {
    /// Retires a leaf at rest. One that is still detaching, as right after a
    /// close, is waited for.
    pub async fn retire(
        &self,
        current: &CurrentManagedTurn,
        agent_id: AgentId,
    ) -> Result<(), ManagerError> {
        self.validate_manager(current)?;
        self.retire_inner(agent_id, Some(current)).await
    }

    pub async fn retire_trusted(&self, agent: &AgentRef) -> Result<(), ManagerError> {
        if !self.same_manager(&agent.manager) {
            return Err(ManagerError::WrongManager);
        }
        self.retire_inner(agent.agent_id, None).await
    }

    pub(super) async fn retire_inner(
        &self,
        agent_id: AgentId,
        current: Option<&CurrentManagedTurn>,
    ) -> Result<(), ManagerError> {
        let result = loop {
            let shutdown = self.0.shutdown_started.listen();
            let progress = self.0.journal.listen_for_progress();
            let detached = self.0.reaped.listen();
            {
                let mut graph = self.lock_graph();
                if graph.shutting_down {
                    return Err(ManagerError::GraphShutdown);
                }
                let ready = !self.0.journal.agent_revision_blocked() && {
                    Self::authorize_retirement(&graph, agent_id, current)?;
                    graph
                        .nodes
                        .get(&agent_id)
                        .is_none_or(|node| !node.detach_pending)
                };
                if ready {
                    let Some((commit, work_idle)) = self.prepare_retirement(&graph, agent_id)?
                    else {
                        return Ok(());
                    };
                    match self.0.journal.begin_agent_revision(commit) {
                        Ok(None) => {
                            return self.finish_retirement(graph, agent_id, work_idle, Ok(()));
                        }
                        Ok(Some((revision, receipt))) => {
                            graph.nodes.get_mut(&agent_id).unwrap().revision_pending = true;
                            let manager = self.clone();
                            let (done, result) = flume::bounded(1);
                            smol::spawn(async move {
                                let ack = receipt.await;
                                let graph = manager.lock_graph();
                                let ack = manager.0.journal.finish_agent_revision(revision, ack);
                                let finished =
                                    manager.finish_retirement(graph, agent_id, work_idle, ack);
                                manager.0.journal.drain_state_notices();
                                let _ = done.send(finished);
                            })
                            .detach();
                            break result;
                        }
                        Err(JournalError::AgentPublicationPending) => (),
                        Err(error) => return Err(Self::agent_revision_error(error)),
                    }
                }
            }
            or(or(progress, detached), shutdown).await;
        };
        result
            .recv_async()
            .await
            .map_err(|_| ManagerError::GraphShutdown)?
    }

    /// Whether the turn in {current} may retire {agent_id}: it is running, and
    /// the agent descends from its own.
    fn authorize_retirement(
        graph: &GraphState,
        agent_id: AgentId,
        current: Option<&CurrentManagedTurn>,
    ) -> Result<(), ManagerError> {
        if let Some(current) = current {
            if graph
                .nodes
                .get(&current.agent_id())
                .is_some_and(|node| node.detach_pending)
            {
                return Err(ManagerError::NonLiveAgent(current.agent_id()));
            }
            if graph
                .active_turns
                .get(&(current.agent_id(), current.turn_id()))
                != Some(&current.token.nonce)
            {
                return Err(ManagerError::InactiveTurn {
                    agent_id: current.agent_id(),
                    turn_id: current.turn_id(),
                });
            }
            let mut cursor = agent_id;
            loop {
                let parent = graph
                    .nodes
                    .get(&cursor)
                    .ok_or(ManagerError::UnknownAgent(cursor))?
                    .parent_id
                    .ok_or(ManagerError::NotDescendant {
                        parent_id: current.agent_id(),
                        child_id: agent_id,
                    })?;
                if parent == current.agent_id() {
                    break;
                }
                cursor = parent;
            }
        }
        Ok(())
    }

    fn prepare_retirement(
        &self,
        graph: &GraphState,
        agent_id: AgentId,
    ) -> Result<Option<(JournalCommit, work::WorkIdleGuard)>, ManagerError> {
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if node.lifecycle == GraphLifecycle::Retired {
            return Ok(None);
        }
        if node.parent_id.is_none()
            || node.children.iter().any(|id| {
                graph
                    .nodes
                    .get(id)
                    .is_some_and(|child| child.lifecycle != GraphLifecycle::Retired)
            })
        {
            return Err(ManagerError::NotLeaf(agent_id));
        }
        if node.reservation_pending
            || node.revision_pending
            || self.0.work.is_busy(agent_id)
            || node
                .actor
                .as_ref()
                .is_some_and(AgentActorHandle::has_pending_work)
        {
            return Err(ManagerError::BusySubtree(agent_id));
        }
        let work_idle = self.0.work.freeze_if_idle(agent_id)?;
        let record = self
            .0
            .journal
            .agent(agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        if view.scopes.iter().any(|(target, scope)| {
            scope.deliveries.iter().any(|((source, _), delivery)| {
                (*source == agent_id || *target == Some(agent_id))
                    && matches!(delivery, StoredDeliveryOp::Queued(_))
            })
        }) {
            return Err(ManagerError::BusySubtree(agent_id));
        }
        // After a restart, nothing wakes an idle agent for these.
        if !self
            .0
            .journal
            .background_calls(agent_id)
            .map_err(ManagerError::InvalidGraph)?
            .is_empty()
        {
            return Err(ManagerError::HoldsCalls(agent_id));
        }
        Ok(Some((
            JournalCommit {
                agents: vec![StoredAgentRecord {
                    lifecycle: StoredAgentLifecycle::Retired,
                    ..record
                }],
                ..Default::default()
            },
            work_idle,
        )))
    }

    pub(super) fn finish_retirement(
        &self,
        mut graph: WatchedGuard<'_, GraphState>,
        agent_id: AgentId,
        work_idle: work::WorkIdleGuard,
        ack: Result<(), JournalError>,
    ) -> Result<(), ManagerError> {
        let node = graph.nodes.get_mut(&agent_id).unwrap();
        node.revision_pending = false;
        if let Err(error) = ack {
            drop(work_idle);
            self.0.reaped.notify(usize::MAX);
            return Err(Self::agent_revision_error(error));
        }
        node.lifecycle = GraphLifecycle::Retired;
        work_idle.commit();
        let actor = node.actor.clone();
        graph.revision += 1;
        drop(graph);
        if let Some(actor) = actor {
            actor.close();
        }
        self.0.reaped.notify(usize::MAX);
        Ok(())
    }

    pub fn detach_incarnation(&self, incarnation: &AgentIncarnation) -> Result<(), ManagerError> {
        let Some(_completion) = self.0.activation_completion.try_write_arc() else {
            let manager = self.clone();
            let incarnation = incarnation.clone();
            smol::spawn(async move {
                let completion = manager.0.activation_completion.write_arc().await;
                let result = manager.detach_incarnation_after_completion(&incarnation);
                drop(completion);
                match result {
                    Err(ManagerError::StaleIncarnation(_) | ManagerError::UnknownAgent(_)) | Ok(()) => {}
                    Err(error) => {
                        warn!(agent_id = %incarnation.agent_id, %error, "deferred activation detach failed");
                    }
                }
            })
            .detach();
            return Ok(());
        };
        self.detach_incarnation_after_completion(incarnation)
    }

    pub(super) fn detach_incarnation_after_completion(
        &self,
        incarnation: &AgentIncarnation,
    ) -> Result<(), ManagerError> {
        if !self.tool_completions_finished(Some(incarnation.agent_id)) {
            return self.defer_incarnation_cleanup(incarnation, false, None);
        }
        let Some(_publication) = self.0.journal.try_publication_read() else {
            return self.defer_incarnation_cleanup(incarnation, false, None);
        };
        let Some(actor) = self.begin_incarnation_cleanup(incarnation, false, None)? else {
            return Ok(());
        };
        if self.detach_ready(incarnation, actor.as_ref()) {
            self.detach_incarnation_held(incarnation)
        } else {
            self.schedule_incarnation_cleanup(incarnation, false, actor);
            Ok(())
        }
    }

    pub(super) fn defer_incarnation_cleanup(
        &self,
        incarnation: &AgentIncarnation,
        rollback: bool,
        abandonment: Option<ManagerError>,
    ) -> Result<(), ManagerError> {
        if let Some(actor) = self.begin_incarnation_cleanup(incarnation, rollback, abandonment)? {
            self.schedule_incarnation_cleanup(incarnation, rollback, actor);
        }
        Ok(())
    }

    pub(super) fn begin_incarnation_cleanup(
        &self,
        incarnation: &AgentIncarnation,
        rollback: bool,
        abandonment: Option<ManagerError>,
    ) -> Result<Option<Option<AgentActorHandle>>, ManagerError> {
        if incarnation.manager_generation != self.generation() {
            return Err(ManagerError::WrongManager);
        }
        let actor = {
            let mut graph = self.lock_graph();
            let node = graph
                .nodes
                .get_mut(&incarnation.agent_id)
                .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
            if node.reservation != incarnation.reservation {
                return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
            }
            if rollback
                && (!node.reservation_pending
                    || (abandonment.is_some() && node.activation_finishing))
            {
                return Ok(None);
            }
            if node.detach_pending {
                return Ok(None);
            }
            if node.revision_pending {
                return Err(ManagerError::BusySubtree(incarnation.agent_id));
            }
            self.0.work.set_open_for_incarnation(
                incarnation.agent_id,
                incarnation.reservation,
                false,
            )?;
            node.detach_pending = true;
            if let Some(error) = abandonment
                && let Some(attempt) = &node.activation
            {
                attempt.complete(Err(error));
            }
            node.activation_finishing = false;
            self.0.journal.revoke_state_agent(incarnation.agent_id);
            let actor = node.actor.clone();
            graph.revision += 1;
            actor
        };
        if let Some(actor) = &actor {
            actor.shutdown();
        }
        Ok(Some(actor))
    }

    pub(super) fn detach_ready(
        &self,
        incarnation: &AgentIncarnation,
        actor: Option<&AgentActorHandle>,
    ) -> bool {
        actor.is_none_or(AgentActorHandle::close_emitted)
            && self
                .0
                .journal
                .incarnation_terminals_ready(incarnation.agent_id, incarnation.reservation)
            && self.tool_completions_finished(Some(incarnation.agent_id))
    }

    pub(super) fn schedule_incarnation_cleanup(
        &self,
        incarnation: &AgentIncarnation,
        rollback: bool,
        actor: Option<AgentActorHandle>,
    ) {
        let manager = self.clone();
        let incarnation = incarnation.clone();
        self.retain_cleanup_task(smol::spawn(async move {
            manager.drain_tool_completions(incarnation.agent_id).await;
            if !rollback {
                if let Some(actor) = actor {
                    let events = actor.subscribe_events();
                    while events.recv_async().await.is_ok() {}
                }
                loop {
                    let changed = manager.0.journal.listen_for_progress();
                    if manager
                        .0
                        .journal
                        .incarnation_terminals_ready(incarnation.agent_id, incarnation.reservation)
                    {
                        break;
                    }
                    changed.await;
                }
            }
            let _completion = manager.0.activation_completion.write_arc().await;
            let _publication = manager.0.journal.publication_read().await;
            if rollback {
                manager.rollback_activation_held(&incarnation, None);
            } else if let Err(error) = manager.detach_incarnation_held(&incarnation)
                && !matches!(error, ManagerError::StaleIncarnation(_))
            {
                warn!(agent_id = %incarnation.agent_id, %error, "deferred agent cleanup failed");
            }
            manager.0.reaped.notify(usize::MAX);
        }));
    }

    pub(super) fn detach_incarnation_held(
        &self,
        incarnation: &AgentIncarnation,
    ) -> Result<(), ManagerError> {
        self.validate_incarnation(incarnation)?;
        let resources = {
            let mut graph = self.lock_graph();
            let replacement = Self::next_reservation(&mut graph);
            let node = graph
                .nodes
                .get_mut(&incarnation.agent_id)
                .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
            if node.reservation != incarnation.reservation {
                return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
            }
            self.0
                .work
                .bind_closed_incarnation(incarnation.agent_id, replacement)?;
            self.0
                .journal
                .set_incarnation(incarnation.agent_id, replacement);
            node.reservation = replacement;
            node.detach_pending = false;
            node.reservation_pending = false;
            node.residency = AgentResidency::Dormant;
            if node.lifecycle == GraphLifecycle::Closing {
                node.lifecycle = GraphLifecycle::Closed;
            } else if !matches!(
                node.lifecycle,
                GraphLifecycle::Closed | GraphLifecycle::Retired
            ) {
                node.lifecycle = GraphLifecycle::Dormant;
            }
            node.activation_finishing = false;
            if let Some(attempt) = node.activation.take() {
                attempt.complete(Err(ReactivationError::Cancelled.into()));
            }
            let resources = (node.actor.take(), node.task.take());
            graph
                .active_turns
                .retain(|(id, _), _| *id != incarnation.agent_id);
            self.0.journal.revoke_state_agent(incarnation.agent_id);
            graph.revision += 1;
            resources
        };
        if let Some(actor) = resources.0 {
            actor.shutdown();
        }
        if let Some(task) = resources.1 {
            self.retain_cleanup_task(task);
        }
        self.0.reaped.notify(usize::MAX);
        Ok(())
    }

    /// Whether {incarnation} is still an open agent, so cleanup registered
    /// for it still has something to close.
    pub fn incarnation_open(&self, incarnation: &AgentIncarnation) -> bool {
        incarnation.manager_generation == self.generation()
            && self
                .lock_graph()
                .nodes
                .get(&incarnation.agent_id)
                .is_some_and(|node| {
                    node.reservation == incarnation.reservation
                        && matches!(
                            node.lifecycle,
                            GraphLifecycle::Reserved | GraphLifecycle::Live
                        )
                })
    }

    pub fn incarnation(&self, agent_id: AgentId) -> Result<AgentIncarnation, ManagerError> {
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        Ok(AgentIncarnation {
            agent_id,
            manager_generation: self.generation(),
            reservation: node.reservation,
        })
    }
}
