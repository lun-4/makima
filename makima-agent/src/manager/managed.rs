use super::limiter::{TurnLimiter, TurnPermit};
use super::manager_error::ManagerError;
#[cfg(debug_assertions)]
use super::test_support::ManagerCheckpoint;
use super::types::{CurrentManagedTurn, GraphLifecycle, PromptWaitError, TurnPermitLease};
use super::{AgentManagerHandle, ManagerInner, NEXT_TURN_NONCE, types};
use crate::{ActorLifecycle, ActorStatus, AgentId, ReasonedCancelTrigger, TurnId};
use event_listener::Event;
use futures_lite::future::or;
use makima_domain::LockExt;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

/// Where an execution takes its permit from.
#[derive(Clone)]
pub(super) struct Capacity {
    pub(super) turns: Arc<TurnLimiter>,
    /// Tried first, so that a user's question to a busy session is answered.
    pub(super) aside: Option<Arc<TurnLimiter>>,
    pub(super) depth: usize,
}

impl Capacity {
    async fn acquire(self) -> TurnPermit {
        let turn = self.turns.acquire(self.depth);
        match self.aside {
            Some(aside) => or(aside.acquire(self.depth), turn).await,
            None => turn.await,
        }
    }
}

pub(super) struct LeaseState {
    pub(super) permit: Option<TurnPermit>,
    pub(super) owns_permit: bool,
    pub(super) suspensions: usize,
    pub(super) suspensions_sealed: bool,
    pub(super) closing: bool,
    pub(super) wake: Option<std::task::Waker>,
    pub(super) watcher_cancels: HashMap<u64, Option<ReasonedCancelTrigger>>,
}

pub(crate) struct LeaseInner {
    pub(super) agent_id: AgentId,
    pub(super) turn_id: TurnId,
    pub(super) capacity: Capacity,
    pub(super) state: Mutex<LeaseState>,
    pub(super) owned: Event,
}

impl LeaseInner {
    pub(super) fn suspend(
        &self,
        watcher_id: u64,
        cancel: ReasonedCancelTrigger,
    ) -> Result<(), ManagerError> {
        let mut state = self.state.lock_unpoisoned();
        if state.closing || state.suspensions_sealed {
            return Err(ManagerError::InactiveTurn {
                agent_id: self.agent_id,
                turn_id: self.turn_id,
            });
        }
        state.watcher_cancels.insert(watcher_id, Some(cancel));
        state.suspensions += 1;
        if state.suspensions == 1 {
            state.permit.take();
            state.owns_permit = false;
        }
        if let Some(wake) = state.wake.take() {
            wake.wake();
        }
        Ok(())
    }

    pub(super) fn retire(&self, watcher_id: u64) -> Option<ReasonedCancelTrigger> {
        let mut state = self.state.lock_unpoisoned();
        let cancel = state.watcher_cancels.remove(&watcher_id)?;
        state.suspensions -= 1;
        if state.suspensions == 0
            && let Some(wake) = state.wake.take()
        {
            wake.wake();
        }
        cancel
    }

    pub(super) fn cancel_waiters(&self) {
        let cancels = {
            let mut state = self.state.lock_unpoisoned();
            state.suspensions_sealed = true;
            state
                .watcher_cancels
                .values_mut()
                .filter_map(Option::take)
                .collect::<Vec<_>>()
        };
        drop(cancels);
    }

    pub(super) fn close(&self) {
        let cancels = {
            let mut state = self.state.lock_unpoisoned();
            state.closing = true;
            state.permit.take();
            state.owns_permit = false;
            if let Some(wake) = state.wake.take() {
                wake.wake();
            }
            state
                .watcher_cancels
                .values_mut()
                .filter_map(Option::take)
                .collect::<Vec<_>>()
        };
        drop(cancels);
        self.owned.notify(usize::MAX);
    }

    pub(super) async fn wait_until_owned(&self) {
        loop {
            let listener = self.owned.listen();
            let ready = {
                let state = self.state.lock_unpoisoned();
                state.closing || (state.suspensions == 0 && state.owns_permit)
            };
            if ready {
                return;
            }
            listener.await;
        }
    }
}

pub(crate) struct PromptWaitInner<T> {
    pub(super) lease: Arc<LeaseInner>,
    pub(super) manager: Weak<ManagerInner>,
    pub(super) watcher_id: u64,
    pub(super) result: Mutex<Option<Result<T, PromptWaitError>>>,
    pub(super) completed: Event,
}

impl<T: Clone> PromptWaitInner<T> {
    pub(super) fn complete(&self, result: Result<T, PromptWaitError>) {
        let mut slot = self.result.lock_unpoisoned();
        if slot.is_none() {
            *slot = Some(result);
            self.completed.notify(usize::MAX);
        }
    }

    pub(super) async fn wait_result(&self) -> Result<T, PromptWaitError> {
        loop {
            if let Some(result) = self.result.lock_unpoisoned().clone() {
                return result;
            }
            let listener = self.completed.listen();
            if let Some(result) = self.result.lock_unpoisoned().clone() {
                return result;
            }
            listener.await;
        }
    }

    pub(super) fn mark_reapable(&self) {
        let Some(manager) = self.manager.upgrade() else {
            return;
        };
        let task = {
            let mut watchers = manager.watchers.lock_unpoisoned();
            if let Some(task) = watchers.tasks.remove(&self.watcher_id) {
                Some(task)
            } else {
                watchers.reapable.insert(self.watcher_id);
                None
            }
        };
        if let Some(task) = task {
            smol::spawn(async move {
                task.await;
            })
            .detach();
        }
    }
}

pub(super) struct PermitSuspensionGuard {
    pub(super) lease: Arc<LeaseInner>,
    pub(super) watcher_id: u64,
}

impl Drop for PermitSuspensionGuard {
    fn drop(&mut self) {
        self.lease.retire(self.watcher_id);
    }
}

pub(crate) struct ManagedTurnGuard {
    pub(super) manager: Weak<ManagerInner>,
    pub(super) lease: Arc<LeaseInner>,
    pub(super) agent_id: AgentId,
    pub(super) turn_id: TurnId,
    pub(super) nonce: u64,
}

impl Drop for ManagedTurnGuard {
    fn drop(&mut self) {
        if let Some(manager) = self.manager.upgrade() {
            let mut graph = manager.graph.lock_unpoisoned();
            if graph.active_turns.get(&(self.agent_id, self.turn_id)) == Some(&self.nonce) {
                graph.active_turns.remove(&(self.agent_id, self.turn_id));
                manager
                    .journal
                    .revoke_state_turn(self.agent_id, self.turn_id);
            }
        }
        self.lease.close();
    }
}

pub(crate) struct ManagedExecutionFuture<'a> {
    pub(super) backend: Pin<Box<dyn Future<Output = crate::BackendResult> + Send + 'a>>,
    pub(super) guard: Option<ManagedTurnGuard>,
    pub(super) lease: Arc<LeaseInner>,
    pub(super) acquire: Option<Pin<Box<dyn Future<Output = TurnPermit> + Send>>>,
    pub(super) cancellation:
        Pin<Box<dyn Future<Output = crate::TurnCancellationReason> + Send + 'static>>,
    pub(super) cancellation_observed: bool,
}

impl Future for ManagedExecutionFuture<'_> {
    type Output = crate::BackendResult;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            let cancellation_ready =
                !self.cancellation_observed && self.cancellation.as_mut().poll(context).is_ready();
            if cancellation_ready {
                self.cancellation_observed = true;
                self.lease.cancel_waiters();
                if let Some(manager) = self
                    .guard
                    .as_ref()
                    .and_then(|guard| guard.manager.upgrade())
                {
                    let guard = self
                        .guard
                        .as_ref()
                        .expect("guard exists while execution is active");
                    let mut graph = manager.graph.lock_unpoisoned();
                    if graph.active_turns.get(&(guard.agent_id, guard.turn_id))
                        == Some(&guard.nonce)
                    {
                        graph.active_turns.remove(&(guard.agent_id, guard.turn_id));
                        manager
                            .journal
                            .revoke_state_turn(guard.agent_id, guard.turn_id);
                    }
                }
            }
            let mut state = self.lease.state.lock_unpoisoned();
            if state.suspensions > 0 {
                state.wake = Some(context.waker().clone());
                drop(state);
                self.acquire = None;
                return Poll::Pending;
            }
            if let Some(permit) = state.permit.take() {
                state.wake = Some(context.waker().clone());
                drop(state);
                let result = self.backend.as_mut().poll(context);
                let mut state = self.lease.state.lock_unpoisoned();
                let restored_ownership =
                    result.is_pending() && state.suspensions == 0 && !state.closing;
                if restored_ownership {
                    state.permit = Some(permit);
                    state.owns_permit = true;
                }
                drop(state);
                if restored_ownership {
                    self.lease.owned.notify(usize::MAX);
                }
                if result.is_ready() {
                    self.guard.take();
                }
                return result;
            }
            if state.closing {
                state.wake = Some(context.waker().clone());
                return Poll::Pending;
            }
            state.wake = Some(context.waker().clone());
            drop(state);

            let capacity = self.lease.capacity.clone();
            let acquire = self
                .acquire
                .get_or_insert_with(|| Box::pin(capacity.acquire()));
            let Poll::Ready(permit) = acquire.as_mut().poll(context) else {
                return Poll::Pending;
            };
            self.acquire = None;
            let mut state = self.lease.state.lock_unpoisoned();
            if state.suspensions == 0 && !state.closing {
                state.permit = Some(permit);
                state.owns_permit = true;
                self.lease.owned.notify(usize::MAX);
            }
        }
    }
}

impl Drop for ManagedExecutionFuture<'_> {
    fn drop(&mut self) {
        self.guard.take();
        self.lease.close();
    }
}

pub(crate) fn manage_execution<'a>(
    backend: Pin<Box<dyn Future<Output = crate::BackendResult> + Send + 'a>>,
    guard: ManagedTurnGuard,
    lease: Arc<LeaseInner>,
    cancel: crate::ReasonedCancelToken,
) -> ManagedExecutionFuture<'a> {
    let cancellation = Box::pin(async move { cancel.cancelled().await });
    ManagedExecutionFuture {
        backend,
        guard: Some(guard),
        lease,
        acquire: None,
        cancellation,
        cancellation_observed: false,
    }
}

pub(crate) async fn enter_managed_turn(
    manager: &Weak<ManagerInner>,
    agent_id: AgentId,
    turn_id: TurnId,
    cancel: &crate::ReasonedCancelToken,
) -> Result<(ManagedTurnGuard, CurrentManagedTurn), crate::TurnCancellationReason> {
    enter_managed(
        manager,
        agent_id,
        turn_id,
        ActorStatus::Running(turn_id),
        cancel,
    )
    .await
}

/// The lease of a standalone compaction: a work permit like a turn's, under
/// an invocation id of its own, with no durable state turn.
pub(crate) async fn enter_managed_compaction(
    manager: &Weak<ManagerInner>,
    agent_id: AgentId,
    operation_id: u64,
    cancel: &crate::ReasonedCancelToken,
) -> Result<(ManagedTurnGuard, CurrentManagedTurn), crate::TurnCancellationReason> {
    enter_managed(
        manager,
        agent_id,
        TurnId::generate(),
        ActorStatus::Compacting(operation_id),
        cancel,
    )
    .await
}

pub(super) async fn enter_managed(
    manager: &Weak<ManagerInner>,
    agent_id: AgentId,
    turn_id: TurnId,
    status: ActorStatus,
    cancel: &crate::ReasonedCancelToken,
) -> Result<(ManagedTurnGuard, CurrentManagedTurn), crate::TurnCancellationReason> {
    let turn = matches!(status, ActorStatus::Running(_));
    let Some(inner) = manager.upgrade() else {
        return Err(crate::TurnCancellationReason::Shutdown);
    };
    #[cfg(debug_assertions)]
    inner.checkpoints.hit(ManagerCheckpoint::ManagedAcquire);
    let capacity = {
        let graph = inner.graph.lock_unpoisoned();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(crate::TurnCancellationReason::Closed)?;
        let started_by_no_turn = node.temporary.is_some() && node.turn_owner.is_none();
        Capacity {
            turns: Arc::clone(&inner.limiter),
            aside: started_by_no_turn.then(|| Arc::clone(&inner.aside_limiter)),
            depth: node.depth,
        }
    };
    let permit = cancel.race(capacity.clone().acquire()).await?;
    if inner.shutdown.load(Ordering::Acquire) {
        return Err(crate::TurnCancellationReason::Shutdown);
    }
    let nonce = NEXT_TURN_NONCE.fetch_add(1, Ordering::Relaxed);
    let (registered, temporary) = {
        let mut graph = inner.graph.lock_unpoisoned();
        if graph.shutting_down {
            return Err(crate::TurnCancellationReason::Shutdown);
        }
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(crate::TurnCancellationReason::Closed)?;
        if node.lifecycle != GraphLifecycle::Live || node.detach_pending {
            return Err(crate::TurnCancellationReason::Closed);
        }
        let actor = node
            .actor
            .as_ref()
            .ok_or(crate::TurnCancellationReason::Closed)?;
        let state = actor.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return Err(match state.lifecycle {
                ActorLifecycle::Shutdown => crate::TurnCancellationReason::Shutdown,
                ActorLifecycle::Open | ActorLifecycle::Closed => {
                    crate::TurnCancellationReason::Closed
                }
            });
        }
        let registered = state.status == status && state.active.is_some();
        drop(state);
        let temporary = node.temporary.clone();
        if registered {
            graph.active_turns.insert((agent_id, turn_id), nonce);
            if turn && temporary.is_none() {
                inner.journal.register_state_turn(agent_id, turn_id, nonce);
            }
        }
        (registered, temporary)
    };
    if !registered {
        drop(permit);
        return Err(cancel.cancelled().await);
    }
    let token = types::ManagedTurnToken {
        manager: AgentManagerHandle(Arc::clone(&inner)),
        agent_id,
        turn_id,
        nonce,
    };
    let lease = Arc::new(LeaseInner {
        agent_id,
        turn_id,
        capacity,
        state: Mutex::new(LeaseState {
            permit: Some(permit),
            owns_permit: true,
            suspensions: 0,
            suspensions_sealed: false,
            closing: false,
            wake: None,
            watcher_cancels: HashMap::new(),
        }),
        owned: Event::new(),
    });
    let current = CurrentManagedTurn {
        state_access: inner
            .journal
            .state_access(agent_id, turn.then_some((turn_id, nonce))),
        token,
        tool_call: None,
        lease: TurnPermitLease {
            inner: Arc::clone(&lease),
        },
        policy: None,
        mode: None,
        mode_def: None,
        context: None,
        compaction: None,
        temporary,
    };
    Ok((
        ManagedTurnGuard {
            manager: Arc::downgrade(&inner),
            lease,
            agent_id,
            turn_id,
            nonce,
        },
        current,
    ))
}
