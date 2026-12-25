use super::gate::{GateGuard, InflightGate, covered, drain_mutations};
use super::task::{
    CommandTaskInvocation, DelegatedTool, TaskCell, TaskHandle, TaskScope, bind_plugin_owner,
    lock_cell, resolve_root_buf, run_detached,
};
use super::tool_call::strip_traceback;
use super::{CANCELLED_MSG, HANDLER_TIMEOUT_MSG, committed_plugin_generation};
use crate::agent_errors::AgentApiError;
use crate::api::registry::release_keys;
use crate::api::util::ctx::LuaCtx;
use crate::orchestration::{PluginAuthority, TrustedTarget, plugin_authority};
use makima_agent::calls::CallStatus;
use makima_agent::cancel::CancelToken;
use makima_agent::manager::AgentIncarnation;
use makima_agent::{AgentRef, CallFeed, CurrentManagedTurn, SharedBuf};
use makima_domain::LockExt;
use makima_protocol::hello::ClientId;
use mlua::{Function, Lua, RegistryKey, Value as LuaValue};
use std::future::Future;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Wall clock a cancelled handler gets before the host stops waiting for
/// it. The watchdog alone never ends a task that parks in an await: it
/// runs no Lua to interrupt and renews its grace at every yield.
pub(super) const CANCEL_ABANDON_AFTER: Duration = Duration::from_secs(5);

pub(crate) struct PendingAsyncTask {
    pub work_fn: RegistryKey,
    pub cancel: CancelToken,
    pub deadline: Option<Instant>,
    pub live_ctx: Option<Arc<CallFeed>>,
    pub owner: Option<Arc<BufsClaim>>,
    pub plugin_grant: Option<(Arc<str>, Arc<PluginAuthority>)>,
    pub managed_turn: Option<CurrentManagedTurn>,
    pub ancestors: Arc<[u64]>,
    pub delegated_tool: Option<DelegatedTool>,
    pub command_depth: u8,
    pub command_invocation: Option<CommandTaskInvocation>,
    pub pinned_target: Option<TrustedTarget>,
    pub caller: Option<AgentRef>,
    pub call: TaskCall,
}

pub(crate) enum TaskCall {
    Plain,
    /// Timer fires pass their id as the first argument.
    Timer(u64),
    /// A toast's `on_close` gets its close reason. It runs only while the
    /// copy of {plugin} that registered it, by load {generation}, is live.
    Close {
        plugin: Arc<str>,
        generation: u64,
        reason: &'static str,
    },
    /// Event callbacks get a trusted ctx for the pinned target, or nothing
    /// when the event has no agent.
    Event {
        plugin: Arc<str>,
        event: Arc<str>,
        depth: u8,
        incarnation: Option<Result<AgentIncarnation, String>>,
        /// Whose key or click led to the event.
        client: Option<ClientId>,
    },
}

/// Shared ownership of a task's `bufs` between the scope and its queued
/// `makima.async.run` tasks. Dropping the last clone clears the store,
/// breaking Lua GC watcher/click cycles.
pub(crate) struct BufsClaim(pub(super) TaskHandle);

impl BufsClaim {
    pub(super) fn root_buf(&self) -> Option<Arc<SharedBuf>> {
        resolve_root_buf(&self.0)
    }
}

impl Drop for BufsClaim {
    fn drop(&mut self) {
        lock_cell(&self.0).bufs.clear();
    }
}

/// Channel of `makima.async.run` tasks. The dispatcher recvs the `rx` side as
/// one arm of its biased select, so a send wakes the loop even while the
/// enqueuing coroutine stays parked.
pub(crate) struct SpawnQueue {
    pub(super) tx: flume::Sender<PendingAsyncTask>,
    pub(super) rx: flume::Receiver<PendingAsyncTask>,
}

impl SpawnQueue {
    pub(super) fn new() -> Self {
        let (tx, rx) = flume::unbounded();
        Self { tx, rx }
    }
}

/// Fire-and-forget callback queued from Lua. Runs on the Lua thread's
/// executor after `delay`, outside any TaskScope: no cancel token, no
/// script deadline.
///
/// `cancel` is what the `Timer` handed back to Lua flips, and what
/// [`DeferQueue::cancel_plugin`] flips on unload.
pub(crate) struct DeferredCallback {
    pub func: RegistryKey,
    pub delay: Duration,
    pub plugin: Arc<str>,
    pub cancel: Arc<AtomicBool>,
}

pub(crate) struct DeferQueue {
    pub(super) tx: flume::Sender<DeferredCallback>,
    pub(crate) rx: flume::Receiver<DeferredCallback>,
    /// A sleeping timer holds no [`GateGuard`], so [`drain_barrier`] walks past
    /// it; [`LuaRuntime::clear_plugin`] cancels these so none wakes against a
    /// torn down env.
    timers: Mutex<Vec<(Arc<str>, Arc<AtomicBool>)>>,
}

impl DeferQueue {
    pub(crate) fn new() -> Self {
        let (tx, rx) = flume::unbounded();
        Self {
            tx,
            rx,
            timers: Mutex::new(Vec::new()),
        }
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, Vec<(Arc<str>, Arc<AtomicBool>)>> {
        self.timers.lock_unpoisoned()
    }

    /// Hands the callback to the dispatcher and remembers it as pending, so
    /// the two can never drift apart.
    pub(crate) fn push(&self, cb: DeferredCallback) -> Result<(), DeferredCallback> {
        let pending = (Arc::clone(&cb.plugin), Arc::clone(&cb.cancel));
        self.tx.try_send(cb).map_err(|e| e.into_inner())?;
        self.locked().push(pending);
        Ok(())
    }

    pub(super) fn forget(&self, cancel: &Arc<AtomicBool>) {
        self.locked().retain(|(_, c)| !Arc::ptr_eq(c, cancel));
    }

    pub(super) fn cancel_plugin(&self, plugin: &str) {
        self.locked().retain(|(owner, cancel)| {
            let doomed = &**owner == plugin;
            if doomed {
                cancel.store(true, Ordering::Release);
            }
            !doomed
        });
    }
}

pub(super) fn spawn_deferred_callback(
    lua: &Lua,
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    cb: DeferredCallback,
) {
    let owner = plugin_authority(lua, cb.plugin.clone());
    let lua = lua.clone();
    let gate = Rc::clone(gate);
    ex.spawn(async move {
        smol::Timer::after(cb.delay).await;
        let _guard = gate.acquire().await;
        // Only now stop advertising the timer as pending: up to here a
        // `clear_plugin` can still flip the flag we read below, and from here
        // on the drain barrier waits for the guard instead.
        if let Some(queue) = lua.app_data_ref::<DeferQueue>() {
            queue.forget(&cb.cancel);
        }
        if cb.cancel.load(Ordering::Acquire) {
            release_keys(&lua, [cb.func]);
            return;
        }
        let run = async {
            bind_plugin_owner(&lua, cb.plugin.clone(), owner)?;
            let func: Function = lua.registry_value(&cb.func)?;
            func.call_async::<()>(()).await
        };
        if let Err(e) = run_detached(&lua, run).await {
            tracing::warn!(plugin = %cb.plugin, error = %strip_traceback(&e), "defer_fn callback failed");
        }
        release_keys(&lua, [cb.func]);
    })
    .detach();
}

/// Ends `fut` once nobody waits for its reply any more: at `deadline`, or
/// [`CANCEL_ABANDON_AFTER`] past a cancel, answering with why. The watchdog
/// cannot do this on its own, because a task parked in an await runs no Lua
/// to interrupt and renews its grace at every yield. `or`, not `race`: a
/// handler that finished in the same slice deserves to have its result
/// reported, even one whose deadline had already lapsed when it started.
pub(super) async fn until_abandoned<T>(
    fut: impl Future<Output = T>,
    handle: &TaskHandle,
) -> Result<T, &'static str> {
    let cancel = lock_cell(handle).cancel.clone();
    let timed_out = async {
        loop {
            // Listen before reading: a `ctx:set_deadline` landing between the
            // two wakes us instead of leaving us armed on the stale deadline.
            let changed = lock_cell(handle).deadline_changed.listen();
            // Cloned out: the guard would outlive the await.
            let deadline = lock_cell(handle).deadline.borrow().clone();
            futures_lite::future::or(deadline.lapsed(), changed).await;
            let mut cell = lock_cell(handle);
            if cell.call.as_ref().is_some_and(|call| call.is_moved()) {
                cell.deadline.take();
                continue;
            }
            if cell
                .effective_deadline()
                .is_none_or(|deadline| deadline > Instant::now())
            {
                continue;
            }
            if cell.expire_to_background() {
                continue;
            }
            cell.invalidate_publications();
            break;
        }
        HANDLER_TIMEOUT_MSG
    };
    let cancelled = async {
        cancel.cancelled().await;
        smol::Timer::after(CANCEL_ABANDON_AFTER).await;
        CANCELLED_MSG
    };
    futures_lite::future::or(async { Ok(fut.await) }, async {
        Err(futures_lite::future::or(timed_out, cancelled).await)
    })
    .await
}

pub(super) async fn run_work_fn(
    lua: &Lua,
    work_fn: &RegistryKey,
    handle: &TaskHandle,
    call: &TaskCall,
) -> Result<LuaValue, mlua::Error> {
    let func: Function = lua.registry_value(work_fn)?;
    let fut = match call {
        TaskCall::Plain => func.call_async::<LuaValue>(()),
        TaskCall::Timer(id) => func.call_async::<LuaValue>((*id,)),
        TaskCall::Close { reason, .. } => func.call_async::<LuaValue>(*reason),
        TaskCall::Event {
            plugin,
            incarnation,
            ..
        } => {
            let target = lock_cell(handle).pinned_target.clone();
            let ctx = target.map(|target| {
                LuaCtx::trusted_context_with_incarnation(
                    lua,
                    target,
                    plugin.clone(),
                    incarnation
                        .clone()
                        .unwrap_or_else(|| Err(AgentApiError::InvocationExpired.into())),
                )
            });
            func.call_async::<LuaValue>(ctx)
        }
    };
    until_abandoned(fut, handle)
        .await
        .unwrap_or_else(|msg| Err(mlua::Error::runtime(msg)))
}

/// Event callbacks count against {callbacks}, not the tool capacity in
/// {gate}, so callbacks parked on a child's turn never starve that child's
/// tools.
pub(super) fn spawn_async_task(
    lua: &Lua,
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    callbacks: &Rc<InflightGate>,
    mut task: PendingAsyncTask,
) {
    // A call that ends cancels its work as well. What it drew last, such as the
    // coloring of its body, can still wait here then. It gets the same time to
    // finish as work that has already begun.
    let finished = task
        .live_ctx
        .as_ref()
        .is_some_and(|live| live.status() == CallStatus::Ended);
    if task.cancel.is_cancelled() && !finished {
        tracing::debug!(
            tool_id = task.live_ctx.as_ref().map(|live| live.call().id.as_str()),
            "async.run: cancelled before spawn"
        );
        release_keys(lua, [task.work_fn]);
        return;
    }

    let lua = lua.clone();
    let g = Rc::clone(gate);
    let callback = matches!(task.call, TaskCall::Event { .. }).then(|| GateGuard::new(callbacks));

    ex.spawn(async move {
        let slot = match callback {
            Some(_) => None,
            None => Some(g.acquire().await),
        };
        let _callback = callback;
        if let TaskCall::Close {
            plugin, generation, ..
        } = &task.call
        {
            let Some(owner) = live_copy(&lua, plugin, *generation) else {
                release_keys(&lua, [task.work_fn]);
                return;
            };
            task.plugin_grant = Some((Arc::clone(plugin), owner));
        }

        let mut cell = TaskCell::new(task.cancel.clone(), task.deadline, task.live_ctx.clone());
        cell.managed_turn = task.managed_turn;
        cell.ancestors = task.ancestors;
        cell.delegated_tool = task.delegated_tool;
        cell.command_depth = task.command_depth;
        cell.command_invocation = task.command_invocation;
        cell.pinned_target = task.pinned_target;
        cell.caller = task.caller;
        if let TaskCall::Event { depth, client, .. } = &task.call {
            cell.event_depth = *depth;
            cell.client = *client;
        }
        if let Some(owner) = &task.owner {
            let owner_handle = Arc::clone(&owner.0);
            let owner = lock_cell(&owner_handle);
            if owner.delegated_tool.is_some() {
                cell.mutation_owner = Some(Arc::clone(&owner_handle));
            }
            cell.client = owner.client;
            cell.set_plugin_origin(owner.plugin_origin.clone());
            cell.plugin_owner = owner.plugin_owner.clone();
        }
        if let Some((plugin, owner)) = &task.plugin_grant {
            cell.set_plugin_origin(Some((Arc::clone(plugin), owner.generation())));
            cell.plugin_owner = Some(Arc::clone(owner));
        }
        let scope = TaskScope::new(&lua, cell);
        let handle = Arc::clone(scope.handle());
        let result = covered(slot, async {
            let result = scope
                .scope_future(run_work_fn(&lua, &task.work_fn, &handle, &task.call))
                .await;
            drain_mutations(&handle).await;
            result
        })
        .await;
        if let Err(e) = &result {
            match &task.call {
                TaskCall::Event { plugin, event, .. } if !task.cancel.is_cancelled() => {
                    tracing::warn!(error = %e, %plugin, %event, "autocmd callback failed");
                }
                TaskCall::Close { plugin, reason, .. } => {
                    tracing::warn!(error = %e, %plugin, reason, "toast on_close failed");
                }
                _ => {
                    let tool_id = task.live_ctx.as_ref().map(|live| live.call().id.as_str());
                    tracing::debug!(error = %e, tool_id, "async.run: task failed");
                }
            }
        }

        if let Some(ref live) = task.live_ctx
            && let Some(buf) = task.owner.as_ref().and_then(|c| c.root_buf())
        {
            // Not `read_if_dirty`: the consume-once flag races the UI's
            // per-frame poll.
            live.show_live_body(&buf);
        }

        drop(scope);
        release_keys(&lua, [task.work_fn]);
    })
    .detach();
}

/// {plugin}'s authority, if its copy at load {generation} is the live one.
/// An unload revokes the authority, and a reload commits a later generation.
fn live_copy(lua: &Lua, plugin: &Arc<str>, generation: u64) -> Option<Arc<PluginAuthority>> {
    let owner = plugin_authority(lua, Arc::clone(plugin));
    (owner.is_alive() && committed_plugin_generation(lua, plugin) == Some(generation))
        .then_some(owner)
}

/// Barrier for load/clear ops: drains queued `makima.async.run` tasks and
/// waits for every in-flight task, looping until both are quiescent. A bare
/// `gate.drain()` is not enough: a click handler that runs during the drain
/// can enqueue an async job into the spawn queue, which only the dispatcher
/// loop would spawn - after the barrier already passed.
pub(super) async fn drain_barrier(
    lua: &Lua,
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    callbacks: &Rc<InflightGate>,
    spawn_rx: &flume::Receiver<PendingAsyncTask>,
) {
    loop {
        while let Ok(task) = spawn_rx.try_recv() {
            spawn_async_task(lua, ex, gate, callbacks, task);
        }
        tracing::debug!(tool_count = gate.count.get(), "Lua reload barrier started");
        gate.drain().await;
        tracing::debug!(tool_count = gate.count.get(), "Lua reload barrier drained");
        if spawn_rx.is_empty() {
            return;
        }
    }
}
