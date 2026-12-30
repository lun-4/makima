use super::manager_error::ManagerError;
#[cfg(debug_assertions)]
use super::test_support::ManagerCheckpoint;
use super::types::{AgentIncarnation, AgentResidency, GraphLifecycle, LocalCancel, ShutdownReport};
use super::work::WorkLedger;
use super::{
    AgentManagerHandle, CapturedNodeSnapshot, DeliveryWork, GraphState, Node,
    SHUTDOWN_POLL_INTERVAL,
};
use crate::actor::calls::change;
use crate::actor::{ActorCloseCut, ActorState};
use crate::journal::{JournalChange, JournalCommit, SessionJournal};
use crate::{
    ActorError, ActorLifecycle, AgentActorHandle, AgentId, TurnCancellationReason, TurnId,
    TurnOutcome,
};
use async_lock::RwLockWriteGuardArc;
use makima_domain::LockExt;
use makima_storage::session_state::{
    StateChange, StoredAgentLifecycle, StoredCallOp, StoredDeliveryOp,
};
use std::collections::HashSet;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::{info, warn};

impl AgentManagerHandle {
    /// Ends the turn of every agent as a cancel by the user does. Nothing starts
    /// after that before the user writes again, and what waits is not lost.
    pub fn stop_turns(&self) {
        let agents: Vec<_> = self.lock_graph().nodes.keys().copied().collect();
        for agent in agents {
            // One that is not live has no turn.
            let _ = self.cut_local(agent, |actor, state| (actor.capture_stop(state), ()));
        }
    }

    /// Cuts local work and its managed authority without closing descendants.
    pub fn local_cancel(
        &self,
        agent_id: AgentId,
        displayed: u64,
    ) -> Result<(Option<TurnId>, u64), ManagerError> {
        let cancelled = self.cancel_by_user(agent_id, displayed)?;
        Ok((cancelled.turn_id, cancelled.fence))
    }

    /// As [`Self::local_cancel`], for somebody who gives back what nobody else
    /// hears of.
    pub fn cancel_by_user(
        &self,
        agent_id: AgentId,
        displayed: u64,
    ) -> Result<LocalCancel, ManagerError> {
        let (actor, mut cut) = self.cut_local(agent_id, |actor, state| {
            let cut = actor.capture_local_cancel(state, displayed);
            (cut.turn_id, cut)
        })?;
        let captured = LocalCancel {
            turn_id: cut.turn_id,
            fence: cut.fence,
            unheard: mem::take(&mut cut.unheard),
        };
        actor.settle_local_cancel(cut);
        Ok(captured)
    }

    /// `capture` says which turn it ended.
    fn cut_local<T>(
        &self,
        agent_id: AgentId,
        capture: impl FnOnce(&AgentActorHandle, &mut ActorState) -> (Option<TurnId>, T),
    ) -> Result<(AgentActorHandle, T), ManagerError> {
        let mut graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if !node.lifecycle.consumes_capacity() {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        let actor = node
            .actor
            .clone()
            .ok_or(ManagerError::NonLiveAgent(agent_id))?;
        let mut state = actor.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        let (turn_id, cut) = capture(&actor, &mut state);
        if let Some(turn_id) = turn_id {
            graph.active_turns.remove(&(agent_id, turn_id));
            self.0.journal.revoke_state_turn(agent_id, turn_id);
        }
        drop(state);
        Ok((actor, cut))
    }

    pub fn cancel_agent(&self, agent_id: AgentId) -> Result<(), ManagerError> {
        let actors = self.capture_cancel_cut(agent_id, false)?;
        for actor in actors {
            actor.cancel_existing();
        }
        Ok(())
    }

    pub fn cancel_subtree(&self, agent_id: AgentId) -> Result<(), ManagerError> {
        let actors = self.capture_cancel_cut(agent_id, true)?;
        for actor in actors {
            actor.cancel_existing();
        }
        Ok(())
    }

    pub fn close_incarnation(&self, incarnation: &AgentIncarnation) -> Result<(), ManagerError> {
        if incarnation.manager_generation != self.generation() {
            return Err(ManagerError::WrongManager);
        }
        let actors = {
            let mut graph = self.lock_graph();
            let node = graph
                .nodes
                .get(&incarnation.agent_id)
                .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
            if node.reservation != incarnation.reservation {
                return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
            }
            Self::capture_subtree_locked(
                &self.0.journal,
                &self.0.work,
                &self.0.restored_delivery_work,
                &mut graph,
                incarnation.agent_id,
                true,
            )?
        };
        for (actor, cut) in actors {
            actor.settle_close(cut);
        }
        self.0.reaped.notify(usize::MAX);
        Ok(())
    }

    pub fn close_subtree(&self, agent_id: AgentId) -> Result<(), ManagerError> {
        let actors = self.capture_subtree(agent_id, true)?;
        for (actor, cut) in actors {
            actor.settle_close(cut);
        }
        self.0.reaped.notify(usize::MAX);
        Ok(())
    }

    /// Cancels one nominal turn and closes only its delegated child subtrees.
    pub fn cancel_turn(
        &self,
        agent_id: AgentId,
        turn_id: TurnId,
        reason: TurnCancellationReason,
    ) -> Result<(), ManagerError> {
        let (actor, cut, descendants) = {
            let mut graph = self.lock_graph();
            if Self::subtree_ids(&graph, agent_id).iter().any(|id| {
                graph
                    .nodes
                    .get(id)
                    .is_some_and(|node| node.activation_finishing)
            }) {
                return Err(ManagerError::BusySubtree(agent_id));
            }
            let node = graph
                .nodes
                .get(&agent_id)
                .ok_or(ManagerError::UnknownAgent(agent_id))?;
            if !node.lifecycle.consumes_capacity() {
                return Err(ManagerError::NonLiveAgent(agent_id));
            }
            let actor = node
                .actor
                .clone()
                .ok_or(ManagerError::NonLiveAgent(agent_id))?;
            let mut state = actor.inner.state.lock_unpoisoned();
            let cut = match actor.capture_turn_cancel(&mut state, turn_id, reason) {
                Ok(cut) => cut,
                Err(ActorError::Closed | ActorError::Shutdown) => {
                    return Err(ManagerError::NonLiveAgent(agent_id));
                }
                Err(_) => {
                    drop(state);
                    // The runner can retire a turn the UI already cut before
                    // this request arrives; its delegated children still go.
                    if !matches!(actor.outcome(turn_id), Some(TurnOutcome::Cancelled { .. })) {
                        return Err(ManagerError::InactiveTurn { agent_id, turn_id });
                    }
                    let descendants = Self::capture_turn_children(
                        &self.0.journal,
                        &self.0.work,
                        &self.0.restored_delivery_work,
                        &mut graph,
                        agent_id,
                        Some(turn_id),
                    )?;
                    drop(graph);
                    for (descendant, close) in descendants {
                        descendant.settle_close(close);
                    }
                    return Err(ManagerError::InactiveTurn { agent_id, turn_id });
                }
            };
            let descendants = Self::capture_turn_children(
                &self.0.journal,
                &self.0.work,
                &self.0.restored_delivery_work,
                &mut graph,
                agent_id,
                Some(turn_id),
            )?;
            drop(state);
            (actor, cut, descendants)
        };
        #[cfg(debug_assertions)]
        self.0.checkpoints.hit(ManagerCheckpoint::DescendantCut);
        actor.settle_turn_cancel(cut, reason);
        for (descendant, close) in descendants {
            descendant.settle_close(close);
        }
        Ok(())
    }

    /// Cancels matching root work and atomically retires its descendant authority.
    pub fn cancel_correlation(
        &self,
        agent_id: AgentId,
        correlation: &str,
        reason: TurnCancellationReason,
    ) -> Result<(), ManagerError> {
        let (actor, cut, descendants) = {
            let mut graph = self.lock_graph();
            if Self::subtree_ids(&graph, agent_id).iter().any(|id| {
                graph
                    .nodes
                    .get(id)
                    .is_some_and(|node| node.activation_finishing)
            }) {
                return Err(ManagerError::BusySubtree(agent_id));
            }
            let node = graph
                .nodes
                .get(&agent_id)
                .ok_or(ManagerError::UnknownAgent(agent_id))?;
            if !node.lifecycle.consumes_capacity() {
                return Err(ManagerError::NonLiveAgent(agent_id));
            }
            let actor = node
                .actor
                .clone()
                .ok_or(ManagerError::NonLiveAgent(agent_id))?;
            let mut state = actor.inner.state.lock_unpoisoned();
            let cut = actor.capture_correlation_cancel(&mut state, correlation, reason);
            let descendants = Self::capture_turn_children(
                &self.0.journal,
                &self.0.work,
                &self.0.restored_delivery_work,
                &mut graph,
                agent_id,
                cut.active_turn,
            )?;
            drop(state);
            (actor, cut, descendants)
        };
        #[cfg(debug_assertions)]
        self.0.checkpoints.hit(ManagerCheckpoint::DescendantCut);
        actor.settle_correlation_cancel(cut, correlation, reason);
        for (descendant, close) in descendants {
            descendant.settle_close(close);
        }
        Ok(())
    }

    pub async fn shutdown(&self, timeout: Duration) -> ShutdownReport {
        let completion = self.0.activation_completion.write_arc().await;
        self.shutdown_after_completion(timeout, completion, false)
            .await
    }

    /// Stops this runtime without terminalizing unfinished turns in the journal.
    /// Outstanding turn tickets remain unresolved; use a new manager on reopen.
    pub async fn suspend(&self, timeout: Duration) -> ShutdownReport {
        let completion = self.0.activation_completion.write_arc().await;
        self.shutdown_after_completion(timeout, completion, true)
            .await
    }

    pub(super) async fn shutdown_after_completion(
        &self,
        timeout: Duration,
        completion: RwLockWriteGuardArc<()>,
        preserve_turns: bool,
    ) -> ShutdownReport {
        let deadline = std::time::Instant::now() + timeout;
        let publication = if let Some(publication) = self.0.journal.try_publication_read() {
            Some(publication)
        } else if timeout.is_zero() {
            None
        } else {
            futures_lite::future::or(
                async { Some(self.0.journal.publication_read().await) },
                async {
                    smol::Timer::at(deadline).await;
                    None
                },
            )
            .await
        };
        let Some(publication) = publication else {
            let mut timed_out = {
                let mut graph = self.lock_graph();
                if preserve_turns {
                    for actor in graph.nodes.values().filter_map(|node| node.actor.as_ref()) {
                        actor.preserve_unfinished_turns();
                    }
                }
                graph.shutting_down = true;
                self.0.journal.revoke_all_state_turns();
                self.0.shutdown.store(true, Ordering::Release);
                self.0.shutdown_started.notify(usize::MAX);
                graph
                    .nodes
                    .iter()
                    .filter_map(|(&id, node)| {
                        let pending = node.lifecycle.consumes_capacity()
                            || node.reservation_pending
                            || node.revision_pending
                            || node.task.as_ref().is_some_and(|task| !task.is_finished());
                        if pending {
                            self.0.work.set_open(id, false);
                        }
                        pending.then_some(id)
                    })
                    .collect::<Vec<_>>()
            };
            self.0.reaped.notify(usize::MAX);
            drop(completion);
            for &id in &timed_out {
                if let Ok(incarnation) = self.incarnation(id)
                    && let Err(error) = self.defer_incarnation_cleanup(&incarnation, false, None)
                {
                    warn!(agent_id = %id, %error, "timed-out agent could not start incarnation cleanup");
                }
            }
            timed_out.sort_by_key(ToString::to_string);
            let manager = self.clone();
            smol::spawn(async move {
                manager.reap_shutdown().await;
            })
            .detach();
            return ShutdownReport {
                joined: Vec::new(),
                timed_out,
            };
        };
        let (ids, actors, finished_tombstone_tasks) = {
            let mut graph = self.lock_graph();
            let ids: Vec<_> = graph
                .nodes
                .iter()
                .filter_map(|(&id, node)| {
                    (node.lifecycle.consumes_capacity()
                        || node.reservation_pending
                        || node.revision_pending
                        || node.task.as_ref().is_some_and(|task| !task.is_finished()))
                    .then_some(id)
                })
                .collect();
            let actors = ids
                .iter()
                .filter_map(|id| {
                    let actor = graph.nodes[id].actor.clone()?;
                    let cut = if preserve_turns {
                        actor.capture_suspend()?
                    } else {
                        actor.capture_close(true)?
                    };
                    Some((actor, cut))
                })
                .collect::<Vec<_>>();
            graph.shutting_down = true;
            self.0.journal.revoke_all_state_turns();
            self.0.shutdown.store(true, Ordering::Release);
            self.0.shutdown_started.notify(usize::MAX);
            for id in &ids {
                let replacement = Self::next_reservation(&mut graph);
                if let Some(node) = graph.nodes.get_mut(id) {
                    self.0.work.set_open(*id, false);
                    node.activation_finishing = false;
                    if let Some(attempt) = node.activation.take() {
                        attempt.complete(Err(ManagerError::GraphShutdown));
                        node.reservation_pending = false;
                        if let Err(error) = self.0.work.bind_closed_incarnation(*id, replacement) {
                            warn!(agent_id = %id, %error, "could not rebind work during shutdown");
                        } else {
                            self.0.journal.set_incarnation(*id, replacement);
                            node.reservation = replacement;
                        }
                        node.detach_pending = false;
                        node.residency = AgentResidency::Dormant;
                        node.lifecycle = GraphLifecycle::Dormant;
                    } else if node.lifecycle.consumes_capacity() {
                        node.lifecycle = GraphLifecycle::Closing;
                    }
                }
            }
            self.0.reaped.notify(usize::MAX);
            let finished_tombstone_tasks = graph
                .nodes
                .values_mut()
                .filter(|node| {
                    !node.lifecycle.consumes_capacity()
                        && !node.reservation_pending
                        && !node.revision_pending
                        && node.task.as_ref().is_some_and(smol::Task::is_finished)
                })
                .filter_map(|node| node.task.take())
                .collect::<Vec<_>>();
            (ids, actors, finished_tombstone_tasks)
        };
        drop(publication);
        drop(completion);
        #[cfg(debug_assertions)]
        self.0.checkpoints.hit(ManagerCheckpoint::ShutdownCut);
        for (actor, cut) in actors {
            actor.settle_close(cut);
        }
        for task in finished_tombstone_tasks {
            task.await;
        }
        loop {
            let done = self.finished_nodes(&ids);
            if (done.len() == ids.len() && self.is_all_over())
                || std::time::Instant::now() >= deadline
            {
                let mut joined: Vec<_> = done.into_iter().collect();
                joined.sort_by_key(ToString::to_string);
                let mut timed_out: Vec<_> = ids
                    .iter()
                    .copied()
                    .filter(|id| !joined.contains(id))
                    .collect();
                timed_out.sort_by_key(ToString::to_string);
                if timed_out.is_empty() && self.is_all_over() {
                    self.take_finished_tasks(&joined).await;
                    self.take_watcher_tasks().await;
                } else {
                    warn!(
                        manager_generation = self.0.generation,
                        timed_out = timed_out.len(),
                        "agent graph shutdown timed out; cleanup transferred to reaper"
                    );
                    let inner = Arc::clone(&self.0);
                    smol::spawn(async move {
                        AgentManagerHandle(inner).reap_shutdown().await;
                    })
                    .detach();
                }
                return ShutdownReport { joined, timed_out };
            }
            smol::Timer::after(SHUTDOWN_POLL_INTERVAL).await;
        }
    }

    /// Whether nothing is left that writes to the session. A call saves its end only after its tool is
    /// done.
    fn is_all_over(&self) -> bool {
        self.cleanup_finished() && self.tool_gate().under_way().is_empty()
    }

    pub(super) async fn take_finished_tasks(&self, ids: &[AgentId]) {
        let tasks = {
            let mut graph = self.lock_graph();
            ids.iter()
                .filter_map(|id| graph.nodes.get_mut(id)?.task.take())
                .collect::<Vec<_>>()
        };
        for task in tasks {
            task.await;
        }
    }

    pub(super) async fn take_watcher_tasks(&self) {
        let tasks = {
            let mut watchers = self.0.watchers.lock_unpoisoned();
            watchers.reapable.clear();
            watchers
                .tasks
                .drain()
                .map(|(_, task)| task)
                .collect::<Vec<_>>()
        };
        for task in tasks {
            task.await;
        }
    }

    pub(super) async fn reap_shutdown(&self) {
        loop {
            let pending = {
                let graph = self.lock_graph();
                graph
                    .nodes
                    .iter()
                    .filter_map(|(&id, node)| {
                        (node.reservation_pending || node.revision_pending || node.task.is_some())
                            .then_some(id)
                    })
                    .collect::<Vec<_>>()
            };
            if pending.is_empty() && self.cleanup_finished() {
                break;
            }
            let finished = self.finished_nodes(&pending);
            if finished.is_empty() {
                smol::Timer::after(SHUTDOWN_POLL_INTERVAL).await;
                continue;
            }
            self.take_finished_tasks(&finished.into_iter().collect::<Vec<_>>())
                .await;
        }
        self.take_watcher_tasks().await;
        self.0.reaped.notify(usize::MAX);
    }

    pub(super) fn reclaim_finished_closings(
        graph: &mut GraphState,
        journal: &SessionJournal,
        work: &WorkLedger,
    ) {
        for (&id, node) in &mut graph.nodes {
            if node.reservation_pending
                || node.revision_pending
                || node.detach_pending
                || node.task.as_ref().is_some_and(|task| !task.is_finished())
            {
                continue;
            }
            if node.lifecycle == GraphLifecycle::Closing {
                node.lifecycle = GraphLifecycle::Closed;
                node.residency = AgentResidency::Dormant;
                graph.revision += 1;
            }
            if matches!(
                node.lifecycle,
                GraphLifecycle::Closed | GraphLifecycle::Retired | GraphLifecycle::Dormant
            ) {
                if node.residency != AgentResidency::Dormant {
                    node.residency = AgentResidency::Dormant;
                    graph.revision += 1;
                }
                if let Some(task) = node.task.take() {
                    task.detach();
                }
                graph
                    .active_turns
                    .retain(|(agent_id, _), _| *agent_id != id);
                journal.revoke_state_agent(id);
            }
        }
        Self::reap_temporaries(graph, work);
    }

    /// Closed temporary nodes have nothing to restore, so they leave the
    /// graph instead of being retained. Leaves go first, so a parent is
    /// reaped once its last child is.
    pub(super) fn reap_temporaries(graph: &mut GraphState, work: &WorkLedger) {
        loop {
            let reapable = graph
                .nodes
                .iter()
                .filter(|(_, node)| {
                    node.temporary.is_some()
                        && node.task.is_none()
                        && node.children.is_empty()
                        && !node.reservation_pending
                        && !node.detach_pending
                        && matches!(
                            node.lifecycle,
                            GraphLifecycle::Closed
                                | GraphLifecycle::Retired
                                | GraphLifecycle::Dormant
                        )
                })
                .map(|(id, node)| (*id, node.parent_id))
                .collect::<Vec<_>>();
            if reapable.is_empty() {
                return;
            }
            for (id, parent_id) in reapable {
                graph.nodes.remove(&id);
                work.remove(id);
                if let Some(parent) = parent_id.and_then(|parent| graph.nodes.get_mut(&parent)) {
                    parent.children.retain(|child| *child != id);
                }
            }
            graph.revision += 1;
        }
    }

    pub(super) fn finished_nodes(&self, ids: &[AgentId]) -> HashSet<AgentId> {
        let mut graph = self.lock_graph();
        let shutting_down = graph.shutting_down;
        let done: HashSet<_> = ids
            .iter()
            .copied()
            .filter(|id| {
                graph.nodes.get(id).is_none_or(|node| {
                    !node.reservation_pending
                        && !node.revision_pending
                        && node.task.as_ref().is_none_or(smol::Task::is_finished)
                })
            })
            .collect();
        for id in &done {
            if let Some(node) = graph.nodes.get_mut(id)
                && !node.detach_pending
            {
                if shutting_down
                    && matches!(
                        node.lifecycle,
                        GraphLifecycle::Closing | GraphLifecycle::Closed
                    )
                    && node
                        .actor
                        .as_ref()
                        .is_some_and(|actor| actor.lifecycle() == ActorLifecycle::Shutdown)
                {
                    node.lifecycle = GraphLifecycle::Dormant;
                    node.residency = AgentResidency::Dormant;
                } else if !matches!(
                    node.lifecycle,
                    GraphLifecycle::Retired | GraphLifecycle::Dormant
                ) {
                    node.lifecycle = GraphLifecycle::Closed;
                }
            }
        }
        Self::reclaim_finished_closings(&mut graph, &self.0.journal, &self.0.work);
        done
    }

    pub(super) fn capture_cancel_cut(
        &self,
        agent_id: AgentId,
        subtree: bool,
    ) -> Result<Vec<AgentActorHandle>, ManagerError> {
        let mut graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if !node.lifecycle.consumes_capacity() {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        let ids = if subtree {
            Self::subtree_ids(&graph, agent_id)
        } else {
            vec![agent_id]
        };
        let mut actors = Vec::new();
        let mut reserved_marked_count = 0;
        for id in ids {
            self.0.journal.revoke_state_agent(id);
            let Some(node) = graph.nodes.get_mut(&id) else {
                continue;
            };
            if node.lifecycle == GraphLifecycle::Reserved {
                node.cancel_on_commit = true;
                reserved_marked_count += 1;
            } else if let Some(actor) = &node.actor {
                actors.push(actor.clone());
            }
        }
        graph.revision += 1;
        let revision = graph.revision;
        let captured_actor_count = actors.len();
        drop(graph);
        info!(
            manager_generation = self.0.generation,
            target = %agent_id,
            subtree,
            revision,
            captured_actor_count,
            reserved_marked_count,
            "agent cancellation cut captured"
        );
        Ok(actors)
    }

    pub(super) fn capture_subtree(
        &self,
        agent_id: AgentId,
        include_root: bool,
    ) -> Result<Vec<(AgentActorHandle, ActorCloseCut)>, ManagerError> {
        let mut graph = self.lock_graph();
        Self::capture_subtree_locked(
            &self.0.journal,
            &self.0.work,
            &self.0.restored_delivery_work,
            &mut graph,
            agent_id,
            include_root,
        )
    }

    pub(super) fn capture_subtree_locked(
        journal: &SessionJournal,
        work: &WorkLedger,
        delivery_work: &DeliveryWork,
        graph: &mut GraphState,
        agent_id: AgentId,
        include_root: bool,
    ) -> Result<Vec<(AgentActorHandle, ActorCloseCut)>, ManagerError> {
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if node.lifecycle == GraphLifecycle::Retired {
            return Err(ManagerError::Retired(agent_id));
        }
        let mut ids = Self::subtree_ids(graph, agent_id);
        if !include_root {
            ids.remove(0);
        }
        if ids.iter().any(|id| {
            graph.nodes.get(id).is_some_and(|node| {
                node.activation_finishing || (node.revision_pending && !node.reservation_pending)
            })
        }) {
            return Err(ManagerError::BusySubtree(agent_id));
        }
        // Temporary agents have nothing durable, so closing only them never
        // depends on the journal.
        let durable = ids.iter().any(|id| {
            graph
                .nodes
                .get(id)
                .is_some_and(|node| node.temporary.is_none())
        });
        if durable {
            Self::journal_subtree_close(journal, graph, &ids)?;
        }
        delivery_work
            .lock_unpoisoned()
            .retain(|(target, _, _), _| !ids.contains(target));
        let mut transitioned = false;
        let actors = ids
            .into_iter()
            .filter_map(|id| {
                journal.revoke_state_agent(id);
                let node = graph.nodes.get_mut(&id)?;
                if matches!(
                    node.lifecycle,
                    GraphLifecycle::Closed | GraphLifecycle::Retired | GraphLifecycle::Removed
                ) {
                    return None;
                }
                work.set_open(id, false);
                if let Some(attempt) = node.activation.take() {
                    attempt.complete(Err(ManagerError::NonLiveAgent(id)));
                }
                let actor = node.actor.clone();
                let cut = actor.as_ref().and_then(|actor| actor.capture_close(false));
                if node.lifecycle != GraphLifecycle::Closing {
                    node.lifecycle = if actor.is_some() || node.reservation_pending {
                        GraphLifecycle::Closing
                    } else {
                        GraphLifecycle::Closed
                    };
                    transitioned = true;
                }
                actor.zip(cut)
            })
            .collect();
        graph.revision += u64::from(transitioned);
        Ok(actors)
    }

    /// Closes the durable agents of a subtree in the journal and drops the
    /// deliveries and background calls of the dormant ones.
    pub(super) fn journal_subtree_close(
        journal: &SessionJournal,
        graph: &GraphState,
        ids: &[AgentId],
    ) -> Result<(), ManagerError> {
        let agents = ids
            .iter()
            .filter_map(|id| journal.agent(*id))
            .filter_map(|mut record| {
                if record.lifecycle != StoredAgentLifecycle::Open {
                    return None;
                }
                record.lifecycle = StoredAgentLifecycle::Closed;
                Some(record)
            })
            .collect();
        let snapshot = journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        let dormant = ids.iter().filter(|id| {
            graph
                .nodes
                .get(id)
                .is_some_and(|node| node.residency != AgentResidency::Resident)
        });
        let mut changes: Vec<_> = dormant
            .clone()
            .flat_map(|id| {
                view.scopes
                    .get(&Some(*id))
                    .into_iter()
                    .flat_map(move |scope| {
                        scope
                            .deliveries
                            .iter()
                            .filter(|(_, op)| matches!(op, StoredDeliveryOp::Queued(_)))
                            .map(move |(delivery, _)| JournalChange {
                                agent: Some(*id),
                                generation: scope.generation,
                                change: StateChange::Delivery {
                                    id: *delivery,
                                    op: StoredDeliveryOp::Dropped,
                                },
                            })
                    })
            })
            .collect();
        for id in dormant {
            let calls = journal
                .background_calls(*id)
                .map_err(ManagerError::InvalidGraph)?;
            changes.extend(
                calls
                    .into_iter()
                    .map(|(call, _)| change(*id, call, StoredCallOp::Dropped)),
            );
        }
        journal
            .commit(JournalCommit {
                agents,
                changes,
                ..Default::default()
            })
            .map_err(|error| ManagerError::Policy(error.to_string()))?;
        Ok(())
    }

    pub(super) fn capture_turn_children(
        journal: &SessionJournal,
        work: &WorkLedger,
        delivery_work: &DeliveryWork,
        graph: &mut GraphState,
        agent_id: AgentId,
        turn_id: Option<TurnId>,
    ) -> Result<Vec<(AgentActorHandle, ActorCloseCut)>, ManagerError> {
        let Some(turn_id) = turn_id else {
            return Ok(Vec::new());
        };
        graph.active_turns.remove(&(agent_id, turn_id));
        journal.revoke_state_turn(agent_id, turn_id);
        let owned = graph
            .nodes
            .get(&agent_id)
            .map(|node| {
                node.children
                    .iter()
                    .copied()
                    .filter(|id| {
                        graph.nodes.get(id).is_some_and(|child| {
                            child.turn_owner == Some((agent_id, turn_id))
                                && child.lifecycle.consumes_capacity()
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let mut actors = Vec::new();
        for id in owned {
            actors.extend(Self::capture_subtree_locked(
                journal,
                work,
                delivery_work,
                graph,
                id,
                true,
            )?);
        }
        Ok(actors)
    }

    pub(super) fn subtree_ids(graph: &GraphState, root: AgentId) -> Vec<AgentId> {
        let mut result = Vec::new();
        let mut pending = vec![root];
        while let Some(id) = pending.pop() {
            result.push(id);
            if let Some(node) = graph.nodes.get(&id) {
                pending.extend(node.children.iter().rev().copied());
            }
        }
        result
    }

    pub(super) fn capture_node_snapshot(agent_id: AgentId, node: &Node) -> CapturedNodeSnapshot {
        CapturedNodeSnapshot {
            agent_id,
            parent_id: node.parent_id,
            root_id: node.root_id,
            depth: node.depth,
            children: node.children.clone(),
            graph_lifecycle: node.lifecycle,
            residency: node.residency,
            actor: node.actor.clone(),
            metadata: node.metadata.clone(),
        }
    }
}
