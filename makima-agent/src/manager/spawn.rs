use super::managed::{PermitSuspensionGuard, PromptWaitInner};
use super::manager_error::ManagerError;
#[cfg(any(test, feature = "test-util"))]
use super::test_support::ManagerCheckpoint;
use super::types::{
    AgentIncarnation, AgentMetadata, AgentRef, AgentResidency, CurrentManagedTurn, GraphLifecycle,
    ManagedCompactionWait, ManagedPromptWait, ManagedWait, PromptWaitError, SpawnPublication,
    SpawnRestoration, TurnPermitLease,
};
use super::{
    AgentManagerHandle, DURABLE_CHILD_OF_TEMPORARY, GraphState, Node, OPAQUE_BACKEND, RunnerTask,
    SpawnPublicationGuard, TemporaryUsage,
};
use crate::actor::{CompactionHandle, ManagedTurnAdmission};
use crate::journal::{JournalChange, JournalCommit, JournalError};
use crate::{ActorBackend, ActorLifecycle, AgentActorHandle, AgentId, SharedMessages};
use event_listener::Event;
use futures_lite::future::or;
use makima_domain::LockExt;
use makima_providers::Message;
use makima_storage::session_state::{
    StateChange, StoredAgentLifecycle, StoredAgentRecord, StoredAgentSpec,
};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tracing::{info, warn};

impl AgentManagerHandle {
    pub async fn create_root(
        &self,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
    ) -> Result<AgentRef, ManagerError> {
        self.create_root_with(initial_messages, shared_messages, |_| {
            Ok::<_, String>(backend)
        })
        .await
    }

    pub async fn create_root_with<F, E>(
        &self,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.create_root_with_config(None, initial_messages, shared_messages, factory)
            .await
    }

    pub async fn create_root_with_config<F, E>(
        &self,
        config: Option<crate::actor::EffectiveAgentConfig>,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.create_root_with_id_and_config(
            AgentId::generate(),
            config,
            initial_messages,
            shared_messages,
            factory,
        )
        .await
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

    pub async fn create_root_with_id_and_config<F, E>(
        &self,
        agent_id: AgentId,
        config: Option<crate::actor::EffectiveAgentConfig>,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.create_root_inner(
            agent_id,
            config,
            initial_messages,
            shared_messages,
            factory,
            None,
        )
        .await
    }

    pub async fn create_root_deferred_with_id_and_config<F, E>(
        &self,
        agent_id: AgentId,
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
        self.create_root_inner(
            agent_id,
            config,
            initial_messages,
            shared_messages,
            factory,
            Some(start),
        )
        .await
    }

    pub(super) async fn create_root_inner<F, E>(
        &self,
        agent_id: AgentId,
        config: Option<crate::actor::EffectiveAgentConfig>,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
        start: Option<flume::Receiver<()>>,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        let config = config.map(crate::actor::EffectiveAgentConfig::normalize_initial_mode);
        if let Some(config) = &config {
            crate::session::checkpoint::stored_agent_config(config, Default::default())
                .map_err(|error| ManagerError::Policy(error.to_string()))?;
        }
        let reservation = {
            let mut graph = self.lock_graph();
            if graph.shutting_down {
                return Err(ManagerError::GraphShutdown);
            }
            if graph.root_id.is_some() {
                return Err(ManagerError::DuplicateRoot);
            }
            let snapshot = self.0.journal.snapshot();
            if snapshot.agent_revisions.iter().any(|(_, record)| {
                (record.parent.is_none() && record.id != agent_id)
                    || (record.id == agent_id && record.parent.is_some())
            }) {
                return Err(ManagerError::Policy(
                    "root identity conflicts with persisted graph".into(),
                ));
            }
            let reservation = Self::next_reservation(&mut graph);
            self.0.journal.set_incarnation(agent_id, reservation);
            self.0.work.register(agent_id, None, reservation, false);
            graph.root_id = Some(agent_id);
            graph.nodes.insert(
                agent_id,
                Node {
                    parent_id: None,
                    root_id: agent_id,
                    depth: 0,
                    children: Vec::new(),
                    lifecycle: GraphLifecycle::Reserved,
                    residency: AgentResidency::Activating,
                    activation: None,
                    activation_finishing: false,
                    revision_pending: false,
                    actor: None,
                    task: None,
                    metadata: AgentMetadata::default(),
                    reservation,
                    reservation_pending: true,
                    detach_pending: false,
                    cancel_on_commit: false,
                    turn_owner: None,
                    terminal: Arc::new(Mutex::new(None)),
                    temporary: None,
                    last_request: None,
                },
            );
            graph.revision += 1;
            reservation
        };
        let backend = match catch_unwind(AssertUnwindSafe(|| factory(agent_id))) {
            Ok(Ok(backend)) => backend,
            Ok(Err(error)) => {
                self.rollback_reservation(agent_id, reservation);
                return Err(ManagerError::Factory(error.to_string()));
            }
            Err(_) => {
                self.rollback_reservation(agent_id, reservation);
                return Err(ManagerError::Factory("agent factory panicked".into()));
            }
        };
        self.commit_actor(agent_id, reservation, None, |admission| {
            AgentActorHandle::spawn_managed(
                agent_id,
                initial_messages,
                shared_messages,
                backend,
                admission,
                config,
                start,
            )
        })
        .await
    }

    pub async fn spawn_child(
        &self,
        current: &CurrentManagedTurn,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        backend: Box<dyn ActorBackend>,
    ) -> Result<AgentRef, ManagerError> {
        self.spawn_child_with(current, metadata, initial_messages, shared_messages, |_| {
            Ok::<_, String>(backend)
        })
        .await
    }

    pub async fn spawn_child_with<F, E>(
        &self,
        current: &CurrentManagedTurn,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.validate_active(current)?;
        let parent_mode = current.mode.clone().ok_or_else(|| {
            ManagerError::Policy("child delegation requires a parent mode snapshot".into())
        })?;
        let inherited_config = current.policy_snapshot().ok_or_else(|| {
            ManagerError::Policy("child delegation requires a parent policy snapshot".into())
        })?;
        let inherited_config = crate::actor::EffectiveAgentConfig::new(
            (**inherited_config).clone(),
            parent_mode.clone(),
        )
        .with_mode_def(current.mode_def.clone())
        .with_context(current.context.clone().ok_or_else(|| {
            ManagerError::Policy("child delegation requires a parent context snapshot".into())
        })?)
        .with_compaction(current.compaction.clone());
        self.spawn_child_with_config(
            current,
            inherited_config,
            metadata,
            initial_messages,
            shared_messages,
            factory,
        )
        .await
    }

    pub async fn spawn_child_with_config<F, E>(
        &self,
        current: &CurrentManagedTurn,
        config: crate::actor::EffectiveAgentConfig,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.spawn_child_with_publication(
            current,
            config,
            metadata,
            initial_messages,
            shared_messages,
            SpawnPublication::Durable(None),
            factory,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub async fn spawn_child_with_publication<F, E>(
        &self,
        current: &CurrentManagedTurn,
        config: crate::actor::EffectiveAgentConfig,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        publication: SpawnPublication,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.validate_active(current)?;
        self.spawn_child_inner(
            current.agent_id(),
            Some(current),
            config,
            metadata,
            initial_messages,
            shared_messages,
            publication,
            factory,
        )
        .await
    }

    /// Host-only admission. Do not expose this as model tool authority.
    pub async fn spawn_child_trusted_with_config<F, E>(
        &self,
        parent: &AgentRef,
        config: crate::actor::EffectiveAgentConfig,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.spawn_child_trusted_with_publication(
            parent,
            config,
            metadata,
            initial_messages,
            shared_messages,
            SpawnPublication::Durable(None),
            factory,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub async fn spawn_child_trusted_with_publication<F, E>(
        &self,
        parent: &AgentRef,
        config: crate::actor::EffectiveAgentConfig,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        publication: SpawnPublication,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        self.validate_live_ref(parent)?;
        self.spawn_child_inner(
            parent.id(),
            None,
            config,
            metadata,
            initial_messages,
            shared_messages,
            publication,
            factory,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn spawn_child_inner<F, E>(
        &self,
        parent_id: AgentId,
        current: Option<&CurrentManagedTurn>,
        config: crate::actor::EffectiveAgentConfig,
        metadata: AgentMetadata,
        initial_messages: Vec<Message>,
        shared_messages: Option<SharedMessages>,
        publication: SpawnPublication,
        factory: F,
    ) -> Result<AgentRef, ManagerError>
    where
        F: FnOnce(AgentId) -> Result<Box<dyn ActorBackend>, E>,
        E: ToString,
    {
        if matches!(config.mode, crate::AgentMode::Custom(_)) && config.mode_def.is_none() {
            return Err(ManagerError::Policy(
                "custom mode requires a resolved definition".into(),
            ));
        }
        let child_id = AgentId::generate();
        let reservation = {
            let mut graph = self.lock_graph();
            if graph.shutting_down {
                return Err(ManagerError::GraphShutdown);
            }
            Self::reclaim_finished_closings(&mut graph, &self.0.journal, &self.0.work);
            if let Some(current) = current
                && graph.active_turns.get(&(parent_id, current.turn_id()))
                    != Some(&current.token.nonce)
            {
                return Err(ManagerError::InactiveTurn {
                    agent_id: parent_id,
                    turn_id: current.turn_id(),
                });
            }
            let (root_id, depth, temporary) = {
                let parent = graph
                    .nodes
                    .get(&parent_id)
                    .ok_or(ManagerError::UnknownAgent(parent_id))?;
                if parent.lifecycle != GraphLifecycle::Live
                    || parent.revision_pending
                    || parent.detach_pending
                    || parent
                        .actor
                        .as_ref()
                        .is_none_or(|actor| actor.lifecycle() != ActorLifecycle::Open)
                {
                    return Err(ManagerError::NonLiveAgent(parent_id));
                }
                let temporary = match &publication {
                    SpawnPublication::Durable(_) if parent.temporary.is_some() => {
                        return Err(ManagerError::Policy(DURABLE_CHILD_OF_TEMPORARY.into()));
                    }
                    SpawnPublication::Durable(_) => None,
                    SpawnPublication::Temporary(ledger) => Some(Arc::new(TemporaryUsage {
                        ledgers: std::iter::once(ledger.clone())
                            .chain(
                                parent
                                    .temporary
                                    .iter()
                                    .flat_map(|usage| usage.ledgers.iter().cloned()),
                            )
                            .collect(),
                        manager: Arc::downgrade(&self.0),
                    })),
                };
                (parent.root_id, parent.depth + 1, temporary)
            };
            // A temporary agent is part of its creator's work, not new graph
            // capacity: the live-temporary cap below bounds it, and with it how
            // deep temporaries can nest, so an agent at the depth limit can
            // still run its compaction helpers.
            if temporary.is_none() && depth > self.0.limits.max_agent_depth {
                return Err(ManagerError::DepthExceeded {
                    depth,
                    max: self.0.limits.max_agent_depth,
                });
            }
            if let Some(key) = &metadata.transcript_key
                && (key.is_empty() || self.transcript_key_in_use_locked(&graph, key, None))
            {
                return Err(ManagerError::Policy(
                    "child transcript key is empty or already assigned".into(),
                ));
            }
            // Temporary agents have no durable identity, so the retention
            // quota never counts them; `max_active_agents` bounds the live
            // ones instead. A closing one already gave its place back.
            if temporary.is_some() {
                let temporary_nodes = graph
                    .nodes
                    .values()
                    .filter(|node| {
                        node.temporary.is_some()
                            && matches!(
                                node.lifecycle,
                                GraphLifecycle::Reserved | GraphLifecycle::Live
                            )
                    })
                    .count();
                if temporary_nodes >= self.0.limits.max_active_agents {
                    return Err(ManagerError::TemporaryLimit {
                        max: self.0.limits.max_active_agents,
                    });
                }
            } else {
                let retained_nodes = graph
                    .nodes
                    .iter()
                    .filter(|(id, node)| {
                        node.temporary.is_none()
                            && node.lifecycle != GraphLifecycle::Retired
                            && !self
                                .0
                                .journal
                                .agent(**id)
                                .is_some_and(|record| record.legacy)
                    })
                    .count();
                if retained_nodes >= self.0.limits.max_retained_agents {
                    return Err(ManagerError::RetentionLimit {
                        max: self.0.limits.max_retained_agents,
                    });
                }
            }
            let reservation = Self::next_reservation(&mut graph);
            if temporary.is_none() {
                self.0.journal.set_incarnation(child_id, reservation);
            }
            let work = self
                .0
                .work
                .register(child_id, Some(parent_id), reservation, false);
            if temporary.is_some() {
                work.ride_on_parent();
            }
            graph
                .nodes
                .get_mut(&parent_id)
                .unwrap()
                .children
                .push(child_id);
            graph.nodes.insert(
                child_id,
                Node {
                    parent_id: Some(parent_id),
                    root_id,
                    depth,
                    children: Vec::new(),
                    lifecycle: GraphLifecycle::Reserved,
                    residency: AgentResidency::Activating,
                    activation: None,
                    activation_finishing: false,
                    revision_pending: false,
                    actor: None,
                    task: None,
                    metadata,
                    reservation,
                    reservation_pending: true,
                    detach_pending: false,
                    cancel_on_commit: false,
                    turn_owner: current.map(|current| (parent_id, current.turn_id())),
                    terminal: Arc::new(Mutex::new(None)),
                    temporary,
                    last_request: None,
                },
            );
            graph.revision += 1;
            reservation
        };
        let backend = match catch_unwind(AssertUnwindSafe(|| factory(child_id))) {
            Ok(Ok(backend)) => backend,
            Ok(Err(error)) => {
                self.rollback_reservation(child_id, reservation);
                return Err(ManagerError::Factory(error.to_string()));
            }
            Err(_) => {
                self.rollback_reservation(child_id, reservation);
                return Err(ManagerError::Factory("agent factory panicked".into()));
            }
        };
        let restoration = match publication {
            SpawnPublication::Durable(restoration) => restoration.map(|restoration| *restoration),
            SpawnPublication::Temporary(_) => None,
        };
        self.commit_actor(child_id, reservation, restoration, |admission| {
            AgentActorHandle::spawn_managed(
                child_id,
                initial_messages,
                shared_messages,
                backend,
                admission,
                Some(config),
                None,
            )
        })
        .await
    }

    pub(super) fn validate_manager(
        &self,
        current: &CurrentManagedTurn,
    ) -> Result<(), ManagerError> {
        if Arc::ptr_eq(&self.0, &current.token.manager.0) {
            Ok(())
        } else {
            Err(ManagerError::WrongManager)
        }
    }

    pub(super) fn validate_active(&self, current: &CurrentManagedTurn) -> Result<(), ManagerError> {
        self.validate_manager(current)?;
        let graph = self.lock_graph();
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
        let node = graph
            .nodes
            .get(&current.agent_id())
            .ok_or(ManagerError::UnknownAgent(current.agent_id()))?;
        if node.lifecycle != GraphLifecycle::Live || node.detach_pending {
            return Err(ManagerError::NonLiveAgent(current.agent_id()));
        }
        Ok(())
    }

    pub(super) fn validate_descendant(
        &self,
        current: &CurrentManagedTurn,
        child_id: AgentId,
    ) -> Result<MutexGuard<'_, GraphState>, ManagerError> {
        self.validate_manager(current)?;
        let graph = self.lock_graph();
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
        let mut cursor = child_id;
        loop {
            let node = graph
                .nodes
                .get(&cursor)
                .ok_or(ManagerError::UnknownAgent(cursor))?;
            let Some(parent_id) = node.parent_id else {
                return Err(ManagerError::NotDescendant {
                    parent_id: current.agent_id(),
                    child_id,
                });
            };
            if parent_id == current.agent_id() {
                return Ok(graph);
            }
            cursor = parent_id;
        }
    }

    pub(super) fn register_turn_wait(
        &self,
        current: &CurrentManagedTurn,
        lease: &TurnPermitLease,
        child_id: AgentId,
        ticket: crate::TurnTicket,
        timeout: Option<Duration>,
    ) -> Result<ManagedPromptWait, ManagerError> {
        if !Arc::ptr_eq(&lease.inner, &current.lease.inner) {
            return Err(ManagerError::WrongManager);
        }
        let graph = self.validate_descendant(current, child_id)?;
        let node = &graph.nodes[&child_id];
        let managed_actor = node
            .actor
            .as_ref()
            .filter(|_| {
                !node.detach_pending
                    && matches!(
                        node.lifecycle,
                        GraphLifecycle::Live | GraphLifecycle::Closing | GraphLifecycle::Closed
                    )
            })
            .ok_or(ManagerError::NonLiveAgent(child_id))?;
        if !managed_actor.owns_ticket(&ticket) {
            return Err(ManagerError::TicketActorMismatch {
                agent_id: child_id,
                turn_id: ticket.turn_id(),
            });
        }
        drop(graph);
        #[cfg(any(test, feature = "test-util"))]
        self.0
            .checkpoints
            .hit(ManagerCheckpoint::PromptWaitRegistration);
        let result_ticket = ticket.clone();
        Ok(ManagedPromptWait {
            wait: self.lend_permit(lease, timeout, async move { ticket.wait().await })?,
            ticket: result_ticket,
        })
    }

    pub(super) fn register_compaction_wait(
        &self,
        current: &CurrentManagedTurn,
        lease: &TurnPermitLease,
        child_id: AgentId,
        handle: CompactionHandle,
        timeout: Option<Duration>,
    ) -> Result<ManagedCompactionWait, ManagerError> {
        if !Arc::ptr_eq(&lease.inner, &current.lease.inner) {
            return Err(ManagerError::WrongManager);
        }
        drop(self.validate_descendant(current, child_id)?);
        self.lend_permit(lease, timeout, async move { handle.wait().await })
    }

    /// Lends {lease}'s permit to whatever {settled} waits on until it
    /// resolves, times out or the wait is cancelled.
    pub(super) fn lend_permit<T: Clone + Send + 'static>(
        &self,
        lease: &TurnPermitLease,
        timeout: Option<Duration>,
        settled: impl Future<Output = T> + Send + 'static,
    ) -> Result<ManagedWait<T>, ManagerError> {
        let watcher_id = self.0.next_watcher.fetch_add(1, Ordering::Relaxed);
        let (cancel, cancel_token) = crate::ReasonedCancelToken::new();
        lease.inner.suspend(watcher_id, cancel.clone())?;
        let wait = Arc::new(PromptWaitInner {
            lease: Arc::clone(&lease.inner),
            manager: Arc::downgrade(&self.0),
            watcher_id,
            result: Mutex::new(None),
            completed: Event::new(),
        });
        let watcher_wait = Arc::clone(&wait);
        let suspension = PermitSuspensionGuard {
            lease: Arc::clone(&lease.inner),
            watcher_id,
        };
        let task = smol::spawn(async move {
            let outcome = match timeout {
                Some(duration) => {
                    let timed = futures_lite::future::race(async { Ok(settled.await) }, async {
                        smol::Timer::after(duration).await;
                        Err(PromptWaitError::Timeout)
                    });
                    cancel_token
                        .race(timed)
                        .await
                        .unwrap_or(Err(PromptWaitError::Cancelled))
                }
                None => cancel_token
                    .race(settled)
                    .await
                    .map_err(|_| PromptWaitError::Cancelled),
            };
            drop(suspension);
            watcher_wait.complete(outcome);
            watcher_wait.mark_reapable();
        });
        let task = {
            let mut watchers = self.0.watchers.lock_unpoisoned();
            if watchers.reapable.remove(&watcher_id) {
                Some(task)
            } else {
                watchers.tasks.insert(watcher_id, task);
                None
            }
        };
        if let Some(task) = task {
            smol::spawn(async move {
                task.await;
            })
            .detach();
        }
        Ok(ManagedWait {
            inner: wait,
            _cancel: cancel,
        })
    }

    pub(super) fn rollback_reservation(&self, agent_id: AgentId, reservation: u64) {
        let mut graph = self.lock_graph();
        let Some(node) = graph.nodes.get(&agent_id) else {
            return;
        };
        if node.reservation != reservation || node.actor.is_some() || !node.reservation_pending {
            return;
        }
        let parent_id = node.parent_id;
        graph.nodes.remove(&agent_id);
        let _ = self.0.work.remove(agent_id);
        if let Some(parent_id) = parent_id
            && let Some(parent) = graph.nodes.get_mut(&parent_id)
        {
            parent.children.retain(|id| *id != agent_id);
        }
        if graph.root_id == Some(agent_id) {
            graph.root_id = None;
        }
        graph.revision += 1;
        self.0.reaped.notify(usize::MAX);
        warn!(manager_generation = self.0.generation, %agent_id, revision = graph.revision, "agent reservation rolled back");
    }

    pub(super) fn track_runner(
        &self,
        agent_id: AgentId,
        reservation: u64,
        actor: AgentActorHandle,
        task: RunnerTask,
    ) -> RunnerTask {
        let manager = Arc::downgrade(&self.0);
        smol::spawn(async move {
            task.await;
            let Some(manager) = manager.upgrade() else {
                return;
            };
            let mut graph = manager.graph.lock_unpoisoned();
            let closed = actor.lifecycle() == ActorLifecycle::Closed;
            if let Some(node) = graph.nodes.get_mut(&agent_id)
                && node.reservation == reservation
                && !node.reservation_pending
                && !node.revision_pending
                && !node.detach_pending
                && node.lifecycle == GraphLifecycle::Live
            {
                let _ = manager
                    .work
                    .set_open_for_incarnation(agent_id, reservation, false);
                node.residency = AgentResidency::Dormant;
                node.lifecycle = if closed {
                    GraphLifecycle::Closed
                } else {
                    GraphLifecycle::Dormant
                };
                if closed && let Some(mut record) = manager.journal.agent(agent_id) {
                    record.lifecycle = StoredAgentLifecycle::Closed;
                    if let Err(error) = manager.journal.commit(JournalCommit {
                        agents: vec![record],
                        ..Default::default()
                    }) {
                        warn!(%agent_id, %error, "failed to record agent closure");
                    }
                }
                graph.revision += 1;
            }
            if !closed
                && let Some(node) = graph.nodes.get_mut(&agent_id)
                && node.reservation == reservation
                && node.lifecycle == GraphLifecycle::Closing
                && !node.reservation_pending
                && !node.revision_pending
                && !node.detach_pending
            {
                node.lifecycle = GraphLifecycle::Dormant;
                node.residency = AgentResidency::Dormant;
                graph.revision += 1;
            }
            if let Some(node) = graph.nodes.get_mut(&agent_id)
                && node.temporary.is_some()
                && node.reservation == reservation
                && !node.reservation_pending
                && !node.revision_pending
                && !node.detach_pending
                && let Some(runner) = node.task.take()
            {
                node.lifecycle = GraphLifecycle::Closed;
                node.residency = AgentResidency::Dormant;
                runner.detach();
            }
            Self::reclaim_finished_closings(&mut graph, &manager.journal, &manager.work);
            manager.reaped.notify(usize::MAX);
        })
    }

    pub(super) async fn commit_actor(
        &self,
        agent_id: AgentId,
        reservation: u64,
        restoration: Option<SpawnRestoration>,
        spawn: impl FnOnce(ManagedTurnAdmission) -> (AgentActorHandle, RunnerTask),
    ) -> Result<AgentRef, ManagerError> {
        let mut admission = ManagedTurnAdmission::new(Arc::downgrade(&self.0), agent_id);
        admission.reservation = reservation;
        {
            let graph = self.lock_graph();
            if graph
                .nodes
                .get(&agent_id)
                .is_none_or(|node| node.reservation != reservation || !node.reservation_pending)
            {
                return Err(ManagerError::StaleIncarnation(agent_id));
            }
            admission.work = Some(self.0.work.bind_incarnation(agent_id, reservation)?);
            admission.is_child = graph
                .nodes
                .get(&agent_id)
                .is_some_and(|node| node.parent_id.is_some());
            admission.temporary = graph
                .nodes
                .get(&agent_id)
                .is_some_and(|node| node.temporary.is_some());
            if let Some(node) = graph.nodes.get(&agent_id)
                && let Some(parent_id) = node.parent_id
            {
                admission.parent_delivery = Some(crate::actor::delivery::ParentDelivery {
                    parent_id,
                    metadata: node.metadata.clone(),
                });
            }
        }
        let (actor, task) = spawn(admission);
        let task = self.track_runner(agent_id, reservation, actor.clone(), task);
        let (closing, shutting_down) = {
            let mut graph = self.lock_graph();
            let can_commit = graph.nodes.get(&agent_id).is_some_and(|node| {
                node.reservation == reservation
                    && node.reservation_pending
                    && matches!(
                        node.lifecycle,
                        GraphLifecycle::Reserved | GraphLifecycle::Closing
                    )
            });
            if !can_commit {
                drop(graph);
                actor.shutdown();
                task.detach();
                self.rollback_reservation(agent_id, reservation);
                return Err(ManagerError::NonLiveAgent(agent_id));
            }
            let shutting_down = graph.shutting_down;
            let node = graph.nodes.get_mut(&agent_id).unwrap();
            let closing = node.lifecycle == GraphLifecycle::Closing;
            let temporary = node.temporary.is_some();
            node.actor = Some(actor.clone());
            node.task = Some(task);
            graph
                .observers
                .retain(|(_, sender)| !sender.is_disconnected());
            if !temporary {
                for (_, observer) in &graph.observers {
                    actor.attach_graph_observer(observer.clone());
                }
            }
            (closing, shutting_down)
        };
        if closing {
            if shutting_down {
                actor.shutdown();
            } else {
                actor.close();
            }
            self.finish_failed_commit(agent_id, reservation);
            return Err(if shutting_down {
                ManagerError::GraphShutdown
            } else {
                ManagerError::NonLiveAgent(agent_id)
            });
        }
        let mut publication = SpawnPublicationGuard {
            manager: self,
            actor: &actor,
            reservation,
            armed: true,
        };
        let result = loop {
            let shutdown = self.0.shutdown_started.listen();
            let progress = self.0.journal.listen_for_progress();
            {
                let mut graph = self.lock_graph();
                let can_publish = !graph.shutting_down
                    && graph.nodes.get(&agent_id).is_some_and(|node| {
                        node.reservation == reservation
                            && node.reservation_pending
                            && node.lifecycle == GraphLifecycle::Reserved
                            && node.actor.is_some()
                            && node.task.is_some()
                    });
                if !can_publish {
                    let shutting_down = graph.shutting_down;
                    drop(graph);
                    if shutting_down {
                        actor.shutdown();
                    }
                    return Err(if shutting_down {
                        ManagerError::GraphShutdown
                    } else {
                        ManagerError::NonLiveAgent(agent_id)
                    });
                }
                if std::mem::take(&mut graph.nodes.get_mut(&agent_id).unwrap().cancel_on_commit) {
                    drop(graph);
                    actor.cancel_existing();
                    #[cfg(any(test, feature = "test-util"))]
                    self.0.checkpoints.hit(ManagerCheckpoint::Commit);
                    continue;
                }
                if graph.nodes[&agent_id].temporary.is_some() {
                    publication.armed = false;
                    return self.finish_spawn(graph, agent_id, reservation, &actor, Ok(()));
                }
                if !self.0.journal.agent_revision_blocked() {
                    let commit = self.agent_spawn_commit(
                        agent_id,
                        &graph.nodes[&agent_id],
                        &actor,
                        restoration.as_ref(),
                    )?;
                    match self.0.journal.begin_agent_revision(commit) {
                        Ok(None) => {
                            publication.armed = false;
                            return self.finish_spawn(graph, agent_id, reservation, &actor, Ok(()));
                        }
                        Ok(Some((revision, receipt))) => {
                            graph.nodes.get_mut(&agent_id).unwrap().revision_pending = true;
                            publication.armed = false;
                            drop(publication);
                            let manager = self.clone();
                            let (done, result) = flume::bounded(1);
                            smol::spawn(async move {
                                let ack = receipt.await;
                                let graph = manager.lock_graph();
                                let ack = manager.0.journal.finish_agent_revision(revision, ack);
                                let finished =
                                    manager.finish_spawn(graph, agent_id, reservation, &actor, ack);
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
            or(progress, shutdown).await;
        };
        result
            .recv_async()
            .await
            .map_err(|_| ManagerError::GraphShutdown)?
    }

    pub(super) fn finish_spawn(
        &self,
        mut graph: MutexGuard<'_, GraphState>,
        agent_id: AgentId,
        reservation: u64,
        actor: &AgentActorHandle,
        ack: Result<(), JournalError>,
    ) -> Result<AgentRef, ManagerError> {
        let node = graph.nodes.get_mut(&agent_id).unwrap();
        node.revision_pending = false;
        if let Err(error) = ack {
            self.finish_failed_commit_locked(&mut graph, agent_id, reservation);
            drop(graph);
            actor.close();
            return Err(Self::agent_revision_error(error));
        }
        let closing = node.lifecycle == GraphLifecycle::Closing;
        if closing
            && actor.lifecycle() == ActorLifecycle::Closed
            && let Some(mut record) = self.0.journal.agent(agent_id)
            && record.lifecycle == StoredAgentLifecycle::Open
        {
            record.lifecycle = StoredAgentLifecycle::Closed;
            if let Err(error) = self.0.journal.commit(JournalCommit {
                agents: vec![record],
                ..Default::default()
            }) {
                warn!(%agent_id, %error, "could not record close during agent publication");
            }
        }
        if !closing {
            self.0
                .work
                .set_open(agent_id, true)
                .expect("reserved agent has work admission");
            node.lifecycle = GraphLifecycle::Live;
            node.residency = AgentResidency::Resident;
        }
        node.reservation_pending = false;
        graph.revision += 1;
        let revision = graph.revision;
        let depth = graph.nodes[&agent_id].depth;
        let terminal = graph.nodes[&agent_id].terminal.clone();
        let live_count = graph
            .nodes
            .values()
            .filter(|node| node.lifecycle.consumes_capacity())
            .count();
        drop(graph);
        self.0.reaped.notify(usize::MAX);
        info!(manager_generation = self.0.generation, %agent_id, depth, revision, live_count, "agent node committed");
        Ok(AgentRef {
            manager: self.clone(),
            agent_id,
            terminal,
        })
    }

    pub(super) fn agent_spawn_commit(
        &self,
        agent_id: AgentId,
        node: &Node,
        actor: &AgentActorHandle,
        restoration: Option<&SpawnRestoration>,
    ) -> Result<JournalCommit, ManagerError> {
        let existing = self.0.journal.agent(agent_id);
        if existing
            .as_ref()
            .is_some_and(|record| record.parent != node.parent_id)
        {
            return Err(ManagerError::Policy(
                "persisted agent parent does not match graph".into(),
            ));
        }
        let depth =
            u32::try_from(node.depth).map_err(|error| ManagerError::Policy(error.to_string()))?;
        if let Some(key) = &node.metadata.transcript_key
            && (key.is_empty() || self.0.journal.transcript_key_in_use(key, Some(agent_id)))
        {
            return Err(ManagerError::Policy(
                "child transcript key is empty or already assigned".into(),
            ));
        }
        let mut record = existing.unwrap_or_else(|| StoredAgentRecord {
            id: agent_id,
            parent: node.parent_id,
            depth,
            transcript_key: if node.parent_id.is_none() {
                String::new()
            } else {
                node.metadata
                    .transcript_key
                    .clone()
                    .unwrap_or_else(|| agent_id.to_string())
            },
            lifecycle: StoredAgentLifecycle::Open,
            ancestry_unknown: false,
            label: node.metadata.label.clone(),
            spawned_by_tool_use_id: node.metadata.spawned_by_tool_use_id.clone(),
            spec: None,
            restorable: if node.parent_id.is_none() {
                Ok(())
            } else {
                Err(OPAQUE_BACKEND.into())
            },
            usage: Default::default(),
            created_seq: 0,
            updated_seq: 0,
            legacy: false,
        });
        record.lifecycle = StoredAgentLifecycle::Open;
        if let Some(restoration) = restoration {
            record.spec = Some(restoration.spec.clone());
            record.restorable.clone_from(&restoration.restorable);
        }
        if node.parent_id.is_some() {
            record.label.clone_from(&node.metadata.label);
            record
                .spawned_by_tool_use_id
                .clone_from(&node.metadata.spawned_by_tool_use_id);
        }
        let mut commit = JournalCommit {
            agents: vec![record],
            histories: [(agent_id, actor.committed_history_snapshot())].into(),
            ..Default::default()
        };
        if let Some(config) = actor.config_snapshot()
            && !self.0.journal.snapshot().state.iter().any(|record| {
                record.agent == Some(agent_id) && matches!(record.change, StateChange::Config(_))
            })
        {
            let mut effective = (*config.config).clone();
            if effective.mode_def.is_none()
                && !matches!(effective.mode, crate::AgentMode::Custom(_))
            {
                effective.mode_def = Some(crate::ModeDef::default_for(effective.mode.id()));
            }
            let stored =
                crate::session::checkpoint::stored_agent_config(&effective, Default::default())
                    .map_err(|error| ManagerError::Policy(error.to_string()))?;
            commit.changes.push(JournalChange {
                agent: Some(agent_id),
                generation: config.generation,
                change: StateChange::Config(stored),
            });
        }
        if let Some(config) = actor.config_snapshot()
            && let Some(path) = config.config.mode.plan_path()
            && let Some(edit) = crate::plan_state::allocation_edit_with_access(
                &self.0.journal.state_access(agent_id, None),
                path,
            )
            .map_err(|error| ManagerError::Policy(error.to_string()))?
        {
            commit.state_edits.push(edit);
        }
        Ok(commit)
    }

    pub(super) fn agent_revision_error(error: JournalError) -> ManagerError {
        match error {
            JournalError::AgentPublicationPending | JournalError::Writer(_) => {
                ManagerError::Persistence(error.to_string())
            }
            _ => ManagerError::Policy(error.to_string()),
        }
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

    pub(super) fn finish_failed_commit(&self, agent_id: AgentId, reservation: u64) {
        self.finish_failed_commit_locked(&mut self.lock_graph(), agent_id, reservation);
    }

    pub(super) fn finish_failed_commit_locked(
        &self,
        graph: &mut GraphState,
        agent_id: AgentId,
        reservation: u64,
    ) {
        if self.0.journal.agent(agent_id).is_none() {
            if let Some(node) = graph.nodes.get(&agent_id)
                && node.reservation == reservation
            {
                let parent = node.parent_id;
                graph.nodes.remove(&agent_id);
                let _ = self.0.work.remove(agent_id);
                if let Some(parent) = parent.and_then(|id| graph.nodes.get_mut(&id)) {
                    parent.children.retain(|id| *id != agent_id);
                }
                if graph.root_id == Some(agent_id) {
                    graph.root_id = None;
                }
            }
            self.0.reaped.notify(usize::MAX);
            return;
        }
        if let Some(node) = graph.nodes.get_mut(&agent_id)
            && node.reservation == reservation
        {
            node.reservation_pending = false;
        }
        Self::reclaim_finished_closings(graph, &self.0.journal, &self.0.work);
        self.0.reaped.notify(usize::MAX);
    }
}
