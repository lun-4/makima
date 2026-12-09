use super::{
    CANCELLED_MSG, GC_STEP_INTERVAL, HANDLER_TIMEOUT_MSG, MAX_INFLIGHT_TOOLS, TaskHandle, lock_cell,
};
use crate::agent_errors::AgentApiError;
use event_listener::Event;
use makima_agent::cancel::CancelToken;
use makima_agent::tools::Deadline;
use mlua::Lua;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

/// Caps concurrent coroutines to avoid blowing the Lua stack.
/// Also serves as a drain barrier for load/clear ops.
pub(super) struct InflightGate {
    pub(super) lua: Lua,
    pub(super) count: Cell<usize>,
    pub(super) ops_since_gc: Cell<usize>,
    pub(super) event: Event,
}

impl InflightGate {
    pub(super) fn new(lua: Lua) -> Self {
        Self {
            lua,
            count: Cell::new(0),
            ops_since_gc: Cell::new(0),
            event: Event::new(),
        }
    }

    pub(super) fn increment(&self) {
        self.count.set(self.count.get() + 1);
    }

    pub(super) fn decrement(&self) {
        self.count.set(self.count.get().saturating_sub(1));
        self.event.notify(usize::MAX);
        let ops = self.ops_since_gc.get() + 1;
        if ops >= GC_STEP_INTERVAL {
            self.ops_since_gc.set(0);
            self.lua.gc_step().ok();
        } else {
            self.ops_since_gc.set(ops);
        }
    }

    pub(super) async fn wait_below(&self, limit: usize) {
        loop {
            if self.count.get() < limit {
                return;
            }
            let listener = self.event.listen();
            if self.count.get() < limit {
                return;
            }
            listener.await;
        }
    }

    /// Guards are taken on a task's first poll (`acquire`), so one yield
    /// lets just-spawned tasks register before the barrier reads the count;
    /// a `drain` queued right behind a spawn cannot slip past it.
    pub(super) async fn drain(&self) {
        smol::future::yield_now().await;
        self.wait_below(1).await;
    }

    /// Admission and accounting in one step, on the task's own poll: the
    /// dispatcher can spawn a whole backlog in one go without ever parking,
    /// and the cap still holds because no coroutine is created before its
    /// guard exists.
    pub(super) async fn acquire(self: &Rc<Self>) -> GateGuard {
        self.wait_below(MAX_INFLIGHT_TOOLS).await;
        GateGuard::new(self)
    }

    /// [`Self::acquire`] for a call the host cannot interrupt yet. A call
    /// still queued here has no [`TaskCell`], so the watchdog and
    /// [`until_abandoned`] have nothing to end. The wait ends itself once
    /// nobody is left waiting for the reply, and reports what the handler
    /// would have reported.
    pub(super) async fn acquire_before_abandoned(
        self: &Rc<Self>,
        cancel: &CancelToken,
        deadline: &Deadline,
    ) -> Result<GateGuard, &'static str> {
        let lapsed = async {
            deadline.lapsed().await;
            HANDLER_TIMEOUT_MSG
        };
        let cancelled = async {
            cancel.cancelled().await;
            CANCELLED_MSG
        };
        futures_lite::future::or(async { Ok(self.acquire().await) }, async {
            Err(futures_lite::future::or(cancelled, lapsed).await)
        })
        .await
    }
}

thread_local! {
    static SLOT_COVERED: Cell<bool> = const { Cell::new(false) };
    pub(super) static MUTATION_TASK: RefCell<Option<TaskHandle>> = const { RefCell::new(None) };
}

/// Whether the caller already runs under an in-flight slot.
///
/// A tool call made from there cannot finish before its caller does, and the
/// caller holds its slot all that time. Charge the child a slot of its own and
/// the gate deadlocks against itself: park as many callers as there are slots
/// and no child is ever admitted, so no caller ever returns. The child rides
/// the caller's slot instead, which also keeps the drain barrier honest, since
/// that slot outlives the whole subtree.
pub(crate) fn under_inflight_slot() -> bool {
    SLOT_COVERED.get()
}

pin_project_lite::pin_project! {
    /// `slot` is `None` when an ancestor holds the slot for this work. The
    /// flag goes up on every poll and back down after, because other tasks on
    /// the same executor run in between and must not inherit the cover.
    pub(super) struct SlotCovered<F> {
        _slot: Option<GateGuard>,
        #[pin]
        inner: F,
    }
}

impl<F: Future> Future for SlotCovered<F> {
    type Output = F::Output;
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let prev = SLOT_COVERED.replace(true);
        let result = self.project().inner.poll(cx);
        SLOT_COVERED.set(prev);
        result
    }
}

pub(super) struct ActiveMutationTask(pub(super) Option<TaskHandle>);

impl Drop for ActiveMutationTask {
    fn drop(&mut self) {
        MUTATION_TASK.set(self.0.take());
    }
}

pub(super) fn validate_mutation_task(handle: Option<TaskHandle>) -> Result<(), String> {
    let mut current = handle;
    while let Some(handle) = current {
        let cell = lock_cell(&handle);
        cell.validate_plugin_effect()?;
        if !cell.mutations_open {
            return Err(AgentApiError::InvocationExpired.into());
        }
        current = cell.mutation_owner.clone();
    }
    Ok(())
}

pub(crate) fn validate_fs_mutation(lua: &Lua) -> Result<(), String> {
    validate_mutation_task(
        lua.app_data_ref::<TaskHandle>()
            .map(|handle| handle.clone()),
    )
}

pub(crate) struct MutationGuard(pub(super) Option<TaskHandle>);

impl MutationGuard {
    pub(crate) fn capture() -> Result<Self, String> {
        let handle = MUTATION_TASK.with_borrow(Clone::clone);
        validate_mutation_task(handle.clone())?;
        let mut current = handle.clone();
        while let Some(handle) = current {
            let mut cell = lock_cell(&handle);
            cell.pending_mutations += 1;
            current = cell.mutation_owner.clone();
        }
        Ok(Self(handle))
    }
}

impl Drop for MutationGuard {
    fn drop(&mut self) {
        let mut current = self.0.take();
        while let Some(handle) = current {
            let mut cell = lock_cell(&handle);
            cell.pending_mutations -= 1;
            cell.mutations_changed.notify(usize::MAX);
            current = cell.mutation_owner.clone();
        }
    }
}

pub(crate) async fn drain_mutations(handle: &TaskHandle) {
    lock_cell(handle).mutations_open = false;
    loop {
        let changed = {
            let cell = lock_cell(handle);
            if cell.pending_mutations == 0 {
                return;
            }
            cell.mutations_changed.listen()
        };
        changed.await;
    }
}

#[cfg(test)]
pub(crate) async fn covered_for_test<F: Future>(inner: F) -> F::Output {
    covered(None, inner).await
}

pub(super) fn covered<F: Future>(slot: Option<GateGuard>, inner: F) -> SlotCovered<F> {
    SlotCovered { _slot: slot, inner }
}

pub(super) fn retain_nested_slot(gate: &Rc<InflightGate>, nested: bool) -> Option<GateGuard> {
    nested.then(|| GateGuard::new(gate))
}

pub(super) struct GateGuard(pub(super) Rc<InflightGate>);

impl GateGuard {
    pub(super) fn new(gate: &Rc<InflightGate>) -> Self {
        gate.increment();
        Self(Rc::clone(gate))
    }
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        self.0.decrement();
    }
}
