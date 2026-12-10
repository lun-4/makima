use super::manager_error::{ManagerError, ReactivationError, WakeError};
use super::types::{
    AgentIncarnation, AgentMetadata, AgentRef, AgentResidency, GraphLifecycle, ReactivationInput,
    ResidentAgent, ResidentInitialization,
};
use super::{
    ActivationAttempt, ActivationGuard, AgentManagerHandle, AgentReactivator, GraphState,
    RetainedTask, RunnerTask,
};
use crate::actor::delivery::ChildDelivery;
use crate::actor::{ActorRestoration, ManagedTurnAdmission};
use crate::journal::SessionJournalSnapshot;
use crate::{ActorError, ActorLifecycle, AgentActorHandle, AgentId};
use futures_lite::FutureExt;
use makima_domain::LockExt;
use makima_domain::StoredTokenUsage;
use makima_providers::TokenUsage;
use makima_storage::session_state::{
    StateChange, StoredAgentLifecycle, StoredAgentRecord, StoredDeliveryOp,
};
use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::task::Poll;
use tracing::warn;

/// Shuts an unstarted restored actor down before its last start gate drops: a
/// dropped gate alone makes the actor close itself, and closing journals its
/// restored deliveries as dropped while the rollback would have kept them.
/// A gate still held elsewhere (a finishing initialization) owns the outcome.
struct UnstartedActor {
    actor: AgentActorHandle,
    start: flume::Sender<()>,
    started: bool,
}

impl UnstartedActor {
    fn start(mut self) {
        let _ = self.start.try_send(());
        self.started = true;
    }
}

impl Drop for UnstartedActor {
    fn drop(&mut self) {
        if !self.started && self.start.sender_count() == 1 {
            self.actor.shutdown();
        }
    }
}

impl AgentManagerHandle {
    pub fn set_reactivator(&self, reactivator: Option<Arc<dyn AgentReactivator>>) {
        let previous = std::mem::replace(&mut *self.0.reactivator.lock_unpoisoned(), reactivator);
        drop(previous);
    }

    pub(crate) fn resident_actor(
        &self,
        agent_id: AgentId,
    ) -> Result<AgentActorHandle, ManagerError> {
        Self::wake_target(&self.lock_graph(), agent_id)?.ok_or(ManagerError::NonLiveAgent(agent_id))
    }

    pub(crate) async fn wake_agent(&self, agent_id: AgentId) -> Result<(), WakeError> {
        let attempt = {
            let graph = self.lock_graph();
            if Self::wake_target(&graph, agent_id)?.is_some() {
                return Ok(());
            }
            graph.nodes[&agent_id].activation.clone()
        };
        if let Some(attempt) = attempt {
            attempt.wait().await?;
        } else {
            let reactivator = self.0.reactivator.lock_unpoisoned().clone();
            let reactivator = reactivator.ok_or(WakeError::ReactivatorUnavailable(agent_id))?;
            reactivator.reactivate(self.clone(), agent_id).await?;
        }
        self.resident_actor(agent_id)?;
        Ok(())
    }

    pub(super) fn wake_target(
        graph: &GraphState,
        agent_id: AgentId,
    ) -> Result<Option<AgentActorHandle>, ManagerError> {
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if node.detach_pending {
            return Err(ReactivationError::Cancelled.into());
        }
        match node.lifecycle {
            GraphLifecycle::Retired => Err(ManagerError::Retired(agent_id)),
            GraphLifecycle::Dormant => Ok(None),
            GraphLifecycle::Live if node.residency == AgentResidency::Resident => node
                .actor
                .as_ref()
                .filter(|actor| actor.lifecycle() == ActorLifecycle::Open)
                .cloned()
                .map(Some)
                .ok_or(ManagerError::NonLiveAgent(agent_id)),
            _ => Err(ManagerError::NonLiveAgent(agent_id)),
        }
    }

    pub async fn ensure_resident_with<F, Fut>(
        &self,
        agent_id: AgentId,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(ReactivationInput) -> Fut,
        Fut: Future<Output = Result<ResidentAgent, ReactivationError>>,
    {
        let (attempt, incarnation, input) = {
            let mut graph = self.lock_graph();
            if graph.shutting_down {
                return Err(ManagerError::GraphShutdown);
            }
            let node = graph
                .nodes
                .get(&agent_id)
                .ok_or(ManagerError::UnknownAgent(agent_id))?;
            if node.detach_pending || node.revision_pending {
                return Err(ReactivationError::Cancelled.into());
            }
            if node.lifecycle == GraphLifecycle::Retired {
                return Err(ManagerError::Retired(agent_id));
            }
            if node.lifecycle == GraphLifecycle::Live
                && node.residency == AgentResidency::Resident
                && node
                    .actor
                    .as_ref()
                    .is_some_and(|actor| actor.lifecycle() == ActorLifecycle::Open)
            {
                return Ok(AgentRef {
                    manager: self.clone(),
                    agent_id,
                    terminal: node.terminal.clone(),
                });
            }
            if let Some(attempt) = node.activation.clone() {
                (attempt, None, None)
            } else {
                if node.lifecycle != GraphLifecycle::Dormant {
                    return Err(ManagerError::NonLiveAgent(agent_id));
                }
                if !self.tool_completions_finished(Some(agent_id)) {
                    return Err(ReactivationError::ToolCompletionPending.into());
                }
                let record = self
                    .0
                    .journal
                    .agent(agent_id)
                    .ok_or(ManagerError::UnknownAgent(agent_id))?;
                if record.lifecycle != StoredAgentLifecycle::Open {
                    return Err(ManagerError::NonLiveAgent(agent_id));
                }
                if let Err(reason) = &record.restorable {
                    return Err(ReactivationError::NotRestorable {
                        reason: reason.clone(),
                    }
                    .into());
                }
                let snapshot = self
                    .0
                    .journal
                    .checkpoint_snapshot()
                    .map_err(ManagerError::InvalidGraph)?;
                let view = snapshot
                    .fold()
                    .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
                let input = ReactivationInput {
                    config: view
                        .scopes
                        .get(&Some(agent_id))
                        .and_then(|scope| scope.config.clone()),
                    history: snapshot.histories.get(&agent_id).cloned().ok_or_else(|| {
                        ManagerError::InvalidGraph("agent transcript snapshot is missing".into())
                    })?,
                    record,
                };
                let reservation = Self::next_reservation(&mut graph);
                self.0.work.bind_closed_incarnation(agent_id, reservation)?;
                self.0.journal.set_incarnation(agent_id, reservation);
                let attempt = Arc::new(ActivationAttempt::new());
                let node = graph.nodes.get_mut(&agent_id).unwrap();
                node.reservation = reservation;
                node.reservation_pending = true;
                node.residency = AgentResidency::Activating;
                node.activation = Some(attempt.clone());
                let incarnation = AgentIncarnation {
                    agent_id,
                    manager_generation: self.generation(),
                    reservation,
                };
                (attempt, Some(incarnation), Some(input))
            }
        };
        let Some(incarnation) = incarnation else {
            attempt.wait().await?;
            return Ok(self.reference(agent_id));
        };
        let mut guard = ActivationGuard {
            manager: self.clone(),
            incarnation: incarnation.clone(),
            committed: false,
        };
        let result = self
            .activate_reserved(
                &incarnation,
                input.ok_or(ManagerError::UnknownAgent(agent_id))?,
                factory,
            )
            .await;
        match &result {
            Ok(_) => attempt.complete(Ok(())),
            Err(error) => self.rollback_activation(&incarnation, Some(error.clone())),
        }
        guard.committed = true;
        result
    }

    pub(super) async fn activate_reserved<F, Fut>(
        &self,
        incarnation: &AgentIncarnation,
        input: ReactivationInput,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(ReactivationInput) -> Fut,
        Fut: Future<Output = Result<ResidentAgent, ReactivationError>>,
    {
        let record = input.record.clone();
        let history = input.history.clone();
        let future = catch_unwind(AssertUnwindSafe(|| factory(input)))
            .map_err(|_| ReactivationError::Panicked)?;
        let mut future = Box::pin(future);
        let resident = poll_fn(|context| {
            match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(context))) {
                Ok(Poll::Ready(result)) => Poll::Ready(result),
                Ok(Poll::Pending) => Poll::Pending,
                Err(_) => Poll::Ready(Err(ReactivationError::Panicked)),
            }
        })
        .await?;
        Self::validate_restored_ceiling(&record, &resident.config)?;
        let mut admission =
            ManagedTurnAdmission::new(Arc::downgrade(&self.0), incarnation.agent_id);
        admission.reservation = incarnation.reservation;
        admission.work = Some({
            let graph = self.lock_graph();
            let node = graph
                .nodes
                .get(&incarnation.agent_id)
                .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
            if graph.shutting_down {
                return Err(ManagerError::GraphShutdown);
            }
            if node.reservation != incarnation.reservation
                || node.detach_pending
                || node.lifecycle != GraphLifecycle::Dormant
                || !node.reservation_pending
            {
                return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
            }
            self.0
                .work
                .bind_incarnation(incarnation.agent_id, incarnation.reservation)?
        });
        admission.is_child = record.parent.is_some();
        admission.parent_delivery =
            record
                .parent
                .map(|parent_id| crate::actor::delivery::ParentDelivery {
                    parent_id,
                    metadata: AgentMetadata {
                        label: record.label.clone(),
                        spawned_by_tool_use_id: record.spawned_by_tool_use_id.clone(),
                        transcript_key: Some(record.transcript_key.clone()),
                    },
                });
        let (start, ready) = flume::bounded(1);
        let actor_start = if let Some(external_start) = resident.start {
            let (combined, receiver) = flume::bounded(1);
            smol::spawn(async move {
                if ready.recv_async().await.is_ok() && external_start.recv_async().await.is_ok() {
                    let _ = combined.try_send(());
                }
            })
            .detach();
            receiver
        } else {
            ready
        };
        let snapshot = self
            .0
            .journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        let scope = view.scopes.get(&Some(incarnation.agent_id));
        let results = scope
            .into_iter()
            .flat_map(|scope| &scope.results)
            .filter_map(|(_, result)| {
                crate::actor::TurnResult::from_stored(result.clone(), |reference| {
                    self.resolve_result_payload(reference)
                })
                .ok()
            })
            .collect();
        let mut deliveries = Vec::new();
        let mut delivery_seen = Vec::new();
        if let Some(scope) = scope {
            for ((source, turn), op) in &scope.deliveries {
                match op {
                    StoredDeliveryOp::Queued(delivery) => {
                        let result = crate::actor::TurnResult::from_stored(
                            delivery.result.clone(),
                            |reference| self.resolve_result_payload(reference),
                        )
                        .map_err(|_| {
                            ManagerError::TurnResultUnavailable {
                                agent_id: *source,
                                turn_id: *turn,
                            }
                        })?;
                        deliveries.push(Arc::new(ChildDelivery {
                            label: delivery.label.clone(),
                            result,
                        }));
                    }
                    _ => delivery_seen.push(*turn),
                }
            }
        }
        let admitted = scope
            .into_iter()
            .flat_map(|scope| &scope.admitted)
            .map(|(turn_id, origin)| {
                Ok(crate::actor::RestoredTurnAdmission {
                    turn_id: *turn_id,
                    input: scope
                        .and_then(|scope| scope.turn_inputs.get(turn_id))
                        .map(|input| serde_json::from_value(input.clone()))
                        .transpose()
                        .map_err(|error| {
                            ManagerError::InvalidGraph(format!(
                                "invalid saved input for {turn_id}: {error}"
                            ))
                        })?
                        .unwrap_or_else(|| crate::AgentInput::new(String::new(), Vec::new())),
                    joined: scope
                        .and_then(|scope| scope.joined_inputs.get(turn_id))
                        .into_iter()
                        .flatten()
                        .map(|(id, saved)| {
                            let input =
                                serde_json::from_value(saved.input.clone()).map_err(|error| {
                                    ManagerError::InvalidGraph(format!(
                                        "invalid saved joined input for {turn_id}: {error}"
                                    ))
                                })?;
                            Ok((*id, input, saved.mcp_startup_notice))
                        })
                        .collect::<Result<_, ManagerError>>()?,
                    provenance: crate::actor::TurnProvenance {
                        origin: origin.clone().into(),
                        ..Default::default()
                    },
                    work: vec![self.0.work.restore_hold(incarnation.agent_id)?],
                })
            })
            .collect::<Result<Vec<_>, ManagerError>>()?;
        let restoration = ActorRestoration {
            admitted,
            compacts: scope.map_or_else(Vec::new, |scope| {
                scope
                    .compacts
                    .iter()
                    .map(|(id, instructions)| (*id, instructions.clone()))
                    .collect()
            }),
            input_held: scope.is_some_and(|scope| scope.input_held),
            preambles: scope.map_or_else(Vec::new, |scope| scope.preambles.clone()),
            history,
            results,
            deliveries,
            delivery_seen,
            usage: Self::restored_usage(&snapshot, &record),
            generation: scope.map_or(0, |scope| scope.generation),
            measurement: scope.and_then(|scope| scope.last_measurement),
        };
        let (actor, task) = AgentActorHandle::spawn_managed_restored(
            incarnation.agent_id,
            restoration,
            resident.shared_messages,
            resident.backend,
            admission,
            resident.config,
            actor_start,
        );
        let unstarted = UnstartedActor {
            actor: actor.clone(),
            start,
            started: false,
        };
        let task = self.track_runner(
            incarnation.agent_id,
            incarnation.reservation,
            actor.clone(),
            task,
        );
        let agent = {
            let mut graph = self.lock_graph();
            if graph.shutting_down {
                drop(graph);
                actor.shutdown();
                task.detach();
                return Err(ManagerError::GraphShutdown);
            }
            let node = graph
                .nodes
                .get_mut(&incarnation.agent_id)
                .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
            if node.reservation != incarnation.reservation
                || node.detach_pending
                || node.lifecycle != GraphLifecycle::Dormant
                || node.residency != AgentResidency::Activating
            {
                drop(graph);
                actor.shutdown();
                task.detach();
                return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
            }
            node.actor = Some(actor.clone());
            node.task = Some(task);
            AgentRef {
                manager: self.clone(),
                agent_id: incarnation.agent_id,
                terminal: node.terminal.clone(),
            }
        };

        if let Some(initialize) = resident.initialize {
            let future = catch_unwind(AssertUnwindSafe(|| {
                initialize(ResidentInitialization {
                    agent: agent.clone(),
                    actor: actor.clone(),
                    incarnation: incarnation.clone(),
                    start: unstarted.start.clone(),
                })
            }))
            .map_err(|_| ReactivationError::Panicked)?;
            let mut future = future;
            poll_fn(|context| {
                match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(context))) {
                    Ok(Poll::Ready(result)) => Poll::Ready(result),
                    Ok(Poll::Pending) => Poll::Pending,
                    Err(_) => Poll::Ready(Err(ReactivationError::Panicked)),
                }
            })
            .await?;
        }
        if let Some(attempt) = self.finish_activation(incarnation, &actor, false)? {
            attempt.wait().await?;
        }
        unstarted.start();
        Ok(agent)
    }

    pub(super) fn finish_activation(
        &self,
        incarnation: &AgentIncarnation,
        actor: &AgentActorHandle,
        prepared: bool,
    ) -> Result<Option<Arc<ActivationAttempt>>, ManagerError> {
        {
            let mut graph = self.lock_graph();
            if !prepared && graph.shutting_down {
                return Err(ManagerError::GraphShutdown);
            }
            let node = graph
                .nodes
                .get_mut(&incarnation.agent_id)
                .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
            if !prepared && node.reservation == incarnation.reservation {
                if node.activation_finishing {
                    return Ok(node.activation.clone());
                }
                if node.lifecycle == GraphLifecycle::Live
                    && node.residency == AgentResidency::Resident
                    && !node.detach_pending
                {
                    return Ok(None);
                }
            }
            if !prepared
                && (node.reservation != incarnation.reservation
                    || node.detach_pending
                    || node.lifecycle != GraphLifecycle::Dormant
                    || node.residency != AgentResidency::Activating)
            {
                return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
            }
            if actor.lifecycle() != ActorLifecycle::Open {
                return Err(
                    ReactivationError::Initialization(ActorError::Closed.to_string()).into(),
                );
            }
            if !prepared {
                actor
                    .reconcile_pending_deliveries(
                        |source, turn| self.take_delivery_work(incarnation.agent_id, source, turn),
                        |reference| self.resolve_result_payload(reference),
                    )
                    .map_err(|error| ReactivationError::Initialization(error.to_string()))?;
                self.0.work.set_open_for_incarnation(
                    incarnation.agent_id,
                    incarnation.reservation,
                    true,
                )?;
            }
            node.lifecycle = GraphLifecycle::Live;
            node.residency = AgentResidency::Resident;
            node.reservation_pending = false;
            node.activation = None;
            node.activation_finishing = false;
            self.0
                .restored_delivery_work
                .lock_unpoisoned()
                .retain(|(parent, _, _), _| *parent != incarnation.agent_id);
            graph.revision += 1;
            for (_, observer) in &graph.observers {
                actor.attach_graph_observer(observer.clone());
            }
        }
        self.0.reaped.notify(usize::MAX);
        Ok(None)
    }

    pub(super) async fn finish_initialization(
        &self,
        initialization: ResidentInitialization,
        work: impl Future<Output = Result<(), ReactivationError>> + Send + 'static,
    ) -> Result<(), ReactivationError> {
        let completion = self.0.activation_completion.read_arc().await;
        let attempt = {
            let mut graph = self.lock_graph();
            if graph.shutting_down {
                return Err(ReactivationError::Cancelled);
            }
            let node = graph
                .nodes
                .get_mut(&initialization.agent.id())
                .filter(|node| {
                    node.reservation == initialization.incarnation.reservation
                        && !node.detach_pending
                        && !node.activation_finishing
                })
                .ok_or(ReactivationError::Cancelled)?;
            if node.lifecycle != GraphLifecycle::Dormant
                || node.residency != AgentResidency::Activating
            {
                return Err(ReactivationError::Cancelled);
            }
            if initialization.actor.lifecycle() != ActorLifecycle::Open {
                return Err(ReactivationError::Initialization(
                    ActorError::Closed.to_string(),
                ));
            }
            initialization
                .actor
                .reconcile_pending_deliveries(
                    |source, turn| self.take_delivery_work(initialization.agent.id(), source, turn),
                    |reference| self.resolve_result_payload(reference),
                )
                .map_err(|error| ReactivationError::Initialization(error.to_string()))?;
            self.0
                .work
                .set_open_for_incarnation(
                    initialization.agent.id(),
                    initialization.incarnation.reservation,
                    true,
                )
                .map_err(|error| ReactivationError::Initialization(error.to_string()))?;
            let attempt = node
                .activation
                .clone()
                .ok_or(ReactivationError::Cancelled)?;
            node.activation_finishing = true;
            attempt
        };
        let manager = self.clone();
        let waiting = attempt.clone();
        self.retain_cleanup_task(smol::spawn(async move {
            let _completion = completion;
            let result = AssertUnwindSafe(work)
                .catch_unwind()
                .await
                .map_err(|_| ManagerError::from(ReactivationError::Panicked))
                .and_then(|result| result.map_err(ManagerError::from))
                .and_then(|()| {
                    manager
                        .finish_activation(&initialization.incarnation, &initialization.actor, true)
                        .map(|_| ())
                });
            if result.is_err() {
                manager.rollback_activation(&initialization.incarnation, None);
            } else {
                let _ = initialization.start.try_send(());
            }
            attempt.complete(result);
        }));
        waiting
            .wait()
            .await
            .map_err(|error| ReactivationError::Initialization(error.to_string()))
    }

    /// The stored turn totals plus what the record kept of usage outside
    /// any turn.
    pub(crate) fn restored_usage(
        snapshot: &SessionJournalSnapshot,
        record: &StoredAgentRecord,
    ) -> TokenUsage {
        let usage = |stored: &StoredTokenUsage| TokenUsage {
            input: stored.input,
            output: stored.output,
            cache_creation: stored.cache_creation,
            cache_read: stored.cache_read,
        };
        let mut seen = HashSet::new();
        let mut total = usage(&record.usage);
        for state in snapshot.state.iter().rev() {
            if state.agent == Some(record.id)
                && state.seq <= snapshot.seq
                && let StateChange::Turn { turn, result } = &state.change
                && seen.insert(*turn)
            {
                total += usage(&result.outcome.usage);
            }
        }
        total
    }

    pub(super) fn validate_restored_ceiling(
        record: &StoredAgentRecord,
        config: &crate::actor::EffectiveAgentConfig,
    ) -> Result<(), ManagerError> {
        let Some(spec) = record.spec.as_ref() else {
            return Ok(());
        };
        let mode = config.mode_def.as_ref().ok_or_else(|| {
            ReactivationError::ModeCeiling("resolved mode definition is missing".into())
        })?;
        if spec.mode_ceiling.restrict_write_to.is_some()
            && spec.mode_ceiling.restrict_write_to != mode.restrict_write_to
        {
            return Err(ReactivationError::ModeCeiling(
                "saved write restriction would be widened".into(),
            )
            .into());
        }
        if let Some(allowed) = &spec.mode_ceiling.tools
            && !mode
                .tools
                .as_ref()
                .is_some_and(|tools| tools.iter().all(|tool| allowed.contains(tool)))
        {
            return Err(ReactivationError::ModeCeiling(
                "saved tool ceiling would be widened".into(),
            )
            .into());
        }
        Ok(())
    }

    pub(crate) fn retain_tool_completion(
        &self,
        agent: AgentId,
        completion: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ManagerError> {
        let graph = self.lock_graph();
        if graph.shutting_down {
            return Err(ManagerError::GraphShutdown);
        }
        let node = graph
            .nodes
            .get(&agent)
            .ok_or(ManagerError::UnknownAgent(agent))?;
        if node.detach_pending || node.lifecycle != GraphLifecycle::Live {
            return Err(ManagerError::NonLiveAgent(agent));
        }
        let mut tasks = self.0.tool_completions.lock_unpoisoned();
        tasks.retain(|(_, task)| !task.is_finished());
        tasks.push((agent, RetainedTask::new(self, completion)));
        self.0.reaped.notify(usize::MAX);
        Ok(())
    }

    pub(super) fn tool_completions_finished(&self, agent: Option<AgentId>) -> bool {
        let mut tasks = self.0.tool_completions.lock_unpoisoned();
        tasks.retain(|(_, task)| !task.is_finished());
        !tasks
            .iter()
            .any(|(id, _)| agent.is_none_or(|agent| agent == *id))
    }

    pub(super) async fn drain_tool_completions(&self, agent: AgentId) {
        loop {
            let changed = self.0.reaped.listen();
            if self.tool_completions_finished(Some(agent)) {
                return;
            }
            changed.await;
        }
    }

    pub(super) fn retain_cleanup_task(&self, task: RunnerTask) {
        let mut tasks = self.0.cleanup_tasks.lock_unpoisoned();
        tasks.retain(|task| !task.is_finished());
        tasks.push(RetainedTask::new(self, task));
        self.0.reaped.notify(usize::MAX);
    }

    pub(super) fn cleanup_finished(&self) -> bool {
        self.cleanup_tasks_finished() && self.tool_completions_finished(None)
    }

    pub(super) fn cleanup_tasks_finished(&self) -> bool {
        let mut tasks = self.0.cleanup_tasks.lock_unpoisoned();
        tasks.retain(|task| !task.is_finished());
        tasks.is_empty()
    }

    pub(super) fn rollback_activation(
        &self,
        incarnation: &AgentIncarnation,
        abandonment: Option<ManagerError>,
    ) {
        let Some(_publication) = self.0.journal.try_publication_read() else {
            if let Err(error) = self.defer_incarnation_cleanup(incarnation, true, abandonment) {
                warn!(agent_id = %incarnation.agent_id, %error, "activation rollback could not start incarnation cleanup");
            }
            return;
        };
        self.rollback_activation_held(incarnation, abandonment);
    }

    pub(super) fn rollback_activation_held(
        &self,
        incarnation: &AgentIncarnation,
        abandonment: Option<ManagerError>,
    ) {
        let resources = {
            let mut graph = self.lock_graph();
            let replacement = Self::next_reservation(&mut graph);
            let Some(node) = graph.nodes.get_mut(&incarnation.agent_id) else {
                return;
            };
            if node.reservation != incarnation.reservation
                || !node.reservation_pending
                || (abandonment.is_some() && (node.activation_finishing || node.detach_pending))
            {
                return;
            }
            if let Err(error) = self
                .0
                .work
                .bind_closed_incarnation(incarnation.agent_id, replacement)
            {
                warn!(agent_id = %incarnation.agent_id, %error, "could not rebind work during activation rollback");
            } else {
                self.0
                    .journal
                    .set_incarnation(incarnation.agent_id, replacement);
                node.reservation = replacement;
            }
            node.detach_pending = false;
            node.reservation_pending = false;
            if let Some(attempt) = node.activation.take()
                && let Some(error) = abandonment
            {
                attempt.complete(Err(error));
            }
            node.activation_finishing = false;
            node.residency = AgentResidency::Dormant;
            if node.lifecycle == GraphLifecycle::Closing
                && node.actor.is_none()
                && node.task.is_none()
            {
                node.lifecycle = GraphLifecycle::Closed;
            }
            let resources = (node.actor.take(), node.task.take());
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
    }

    pub fn validate_incarnation(&self, incarnation: &AgentIncarnation) -> Result<(), ManagerError> {
        if incarnation.manager_generation != self.generation() {
            return Err(ManagerError::WrongManager);
        }
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&incarnation.agent_id)
            .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
        if node.reservation != incarnation.reservation {
            return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
        }
        Ok(())
    }

    pub fn validate_activation(&self, incarnation: &AgentIncarnation) -> Result<(), ManagerError> {
        if incarnation.manager_generation != self.generation() {
            return Err(ManagerError::WrongManager);
        }
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&incarnation.agent_id)
            .ok_or(ManagerError::UnknownAgent(incarnation.agent_id))?;
        if node.reservation != incarnation.reservation
            || node.detach_pending
            || !matches!(
                node.residency,
                AgentResidency::Activating | AgentResidency::Resident
            )
        {
            return Err(ManagerError::StaleIncarnation(incarnation.agent_id));
        }
        Ok(())
    }
}
