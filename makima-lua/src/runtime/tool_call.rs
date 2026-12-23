use super::async_task::until_abandoned;
use super::gate::{GateGuard, InflightGate, covered, drain_mutations};
use super::plugins::{PluginMap, ToolKeys};
use super::task::{
    DelegatedTool, KillReason, LiveTasks, TaskCell, TaskHandle, TaskScope, WarmTool, WarmTools,
    fire_cancel_hooks, lock_cell, resolve_root_buf, run_callback, with_jobs,
};
use super::{CANCELLED_MSG, DISPATCH_POLL_INTERVAL, HANDLER_TIMEOUT_MSG, LiveCtx, WARM_TOOL_CAP};
use crate::api::r#fn::{JobOwner, deliver_job_event};
use crate::api::tool::ToolCallReply;
use crate::api::ui::buf::BufHandle;
use crate::api::util::convert::json_to_lua;
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::into_lua_serde;
use makima_agent::cancel::CancelToken;
use makima_agent::tools::offload::OutputLimits;
use makima_agent::tools::{HeaderResult, ToolLive};
use makima_agent::{SnapshotLine, SnapshotSpan, SpanStyle};
use makima_domain::id::MakimaId;
use mlua::{Function, Lua, RegistryKey, Value as LuaValue};
use serde::Serialize;
use serde_json::Value;
use std::future::Future;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MUTABLE_PATH_UNAVAILABLE: &str = "mutable_path callback is unavailable";
const MUTABLE_PATH_INVALID_RESULT: &str = "mutable_path callback must return a string or nil";
const NIL_WITHOUT_FINISH_MSG: &str =
    "handler returned nil without calling ctx:finish() or starting jobs";
/// Events of one job delivered between two looks at the clock and the kill
/// flag. The rest stay queued, so no event is held across a pause, where
/// another waiter on the job could overtake it.
const DELIVERY_BATCH: usize = 64;
/// How long a job that never runs dry may keep the Lua thread.
const DELIVERY_SLICE: Duration = Duration::from_millis(10);
/// The pause after it. The executor polls the loop that takes new requests
/// only when it runs out of ready tasks, so a bare yield would not do.
const DELIVERY_PAUSE: Duration = Duration::from_millis(1);

/// The context a mutable_path callback receives.
#[derive(Serialize)]
struct MutablePathContext {
    cwd: String,
}

into_lua_serde!(MutablePathContext);

#[allow(clippy::too_many_arguments)]
pub(super) async fn compute_mutable_path(
    lua: &Lua,
    plugins: &PluginMap,
    gate: &Rc<InflightGate>,
    plugin: &Arc<str>,
    tool: &str,
    generation: u64,
    input: Value,
    cwd: PathBuf,
    session: Option<MakimaId>,
    cancel: CancelToken,
    deadline: Instant,
    expired: impl Future<Output = ()>,
) -> Result<Option<String>, String> {
    let func = {
        let plugins = plugins.borrow();
        let keys = plugins
            .get(plugin.as_ref())
            .and_then(|plugin| plugin.tools.get(tool))
            .ok_or(MUTABLE_PATH_UNAVAILABLE)?;
        if keys.generation != generation {
            return Err(format!("tool binding changed: {tool}"));
        }
        let key = keys.mutable_path.as_ref().ok_or(MUTABLE_PATH_UNAVAILABLE)?;
        lua.registry_value::<Function>(key)
            .map_err(|error| error.to_string())?
    };
    let owner = crate::orchestration::plugin_authority(lua, plugin.clone());
    let mut cell = TaskCell::new(cancel.clone(), Some(deadline), None);
    cell.set_plugin_origin(Some((plugin.clone(), owner.generation())));
    cell.plugin_owner = Some(owner);
    cell.delegated_tool = Some(DelegatedTool { session });
    let scope = TaskScope::new(lua, cell);
    let run = async {
        let input = json_to_lua(lua, &input)?;
        let context = MutablePathContext {
            cwd: cwd.to_string_lossy().into_owned(),
        };
        func.call_async::<LuaValue>((input, context)).await
    };
    let stopped = async {
        futures_lite::future::or(
            async {
                cancel.cancelled().await;
                Err(mlua::Error::runtime(CANCELLED_MSG))
            },
            async {
                expired.await;
                Err(mlua::Error::runtime(HANDLER_TIMEOUT_MSG))
            },
        )
        .await
    };
    let result = covered(Some(GateGuard::new(gate)), async {
        let result = scope
            .scope_future(futures_lite::future::or(stopped, run))
            .await;
        drain_mutations(scope.handle()).await;
        result
    })
    .await
    .map_err(|error| error.to_string())?;
    match result {
        LuaValue::Nil => Ok(None),
        LuaValue::String(path) => path
            .to_str()
            .map(|path| Some(path.to_owned()))
            .map_err(|error| error.to_string()),
        _ => Err(MUTABLE_PATH_INVALID_RESULT.into()),
    }
}

/// Resolves a plugin callback and converts its json input, warning on
/// failure. `None` when the tool has no such callback registered.
pub(super) fn plugin_fn(
    lua: &Lua,
    plugins: &PluginMap,
    plugin: &str,
    tool: &str,
    callback: &'static str,
    key: impl FnOnce(&ToolKeys) -> Option<&RegistryKey>,
    input: &Value,
) -> Option<(Function, LuaValue)> {
    let func = {
        let plugins = plugins.borrow();
        let key = key(plugins.get(plugin)?.tools.get(tool)?)?;
        match lua.registry_value::<Function>(key) {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(plugin, tool, callback, error = %e, "callback registry lookup failed");
                return None;
            }
        }
    };
    match json_to_lua(lua, input) {
        Ok(v) => Some((func, v)),
        Err(e) => {
            tracing::warn!(plugin, tool, callback, error = %e, "callback input conversion failed");
            None
        }
    }
}

/// Async so header fns can yield (highlight, markdown). A sync call
/// would hit the C-call boundary and silently fall back to the plain name.
pub(super) async fn compute_header(
    lua: &Lua,
    plugins: &PluginMap,
    plugin: &str,
    tool: &str,
    input: Value,
) -> HeaderResult {
    let Some((func, input_lua)) = plugin_fn(
        lua,
        plugins,
        plugin,
        tool,
        "header",
        |tk| tk.header.as_ref(),
        &input,
    ) else {
        return HeaderResult::plain(tool.to_string());
    };

    let result = run_callback(lua, func.call_async::<LuaValue>(input_lua)).await;

    match result {
        Ok(LuaValue::String(s)) => match s.to_str() {
            Ok(s) => HeaderResult::plain(s.to_owned()),
            Err(_) => HeaderResult::plain(tool.to_string()),
        },
        Ok(LuaValue::UserData(ud)) => match ud.borrow::<BufHandle>() {
            Ok(h) => HeaderResult::Styled(h.buf.take()),
            Err(_) => HeaderResult::plain(tool.to_string()),
        },
        Ok(_) => HeaderResult::plain(tool.to_string()),
        Err(e) => {
            tracing::warn!(plugin, tool, error = %e, "header fn call failed");
            HeaderResult::plain(tool.to_string())
        }
    }
}

/// The last slice a doomed handler gets: its cancel hooks run (firing twice
/// is free, they drain once), and a reply they queue through `ctx:finish`
/// wins, because it carries the output the user already watched stream by.
fn cancel_hook_reply(
    lua: &Lua,
    handle: &TaskHandle,
    finish_rx: &flume::Receiver<ToolCallReply>,
    reason: KillReason,
) -> Option<ToolCallReply> {
    fire_cancel_hooks(lua, handle, reason);
    finish_rx.try_recv().ok().map(|mut reply| {
        reply.timeout_cleanup = matches!(reason, KillReason::Deadline);
        reply
    })
}

/// Handler returned nil, meaning it went async. Polls job events
/// until `ctx:finish()`, all jobs die, or the deadline expires.
pub(super) async fn dispatch_async(
    lua: &Lua,
    handle: TaskHandle,
    plugin: &str,
    tool: &str,
    finish_rx: flume::Receiver<ToolCallReply>,
) -> ToolCallReply {
    let owner = JobOwner::Task(lock_cell(&handle).id);
    if with_jobs(lua, |store| store.is_empty(&owner)) {
        lua.gc_collect().ok();
        smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
        return match finish_rx.try_recv() {
            Ok(reply) => reply,
            _ => ToolCallReply::err(NIL_WITHOUT_FINISH_MSG),
        };
    }

    let mut event_buf = Vec::new();
    let mut slice_start = Instant::now();

    loop {
        // No grace here: the handler already returned, so there is no Lua
        // frame left to unwind. Bound before the match so the guard drops
        // before `timeout_reply`, which locks the same cell.
        let kill = lock_cell(&handle).doomed(Instant::now());
        if let Some(reason) = kill {
            if let Some(reply) = cancel_hook_reply(lua, &handle, &finish_rx, reason) {
                return reply;
            }
            return match reason {
                KillReason::Cancelled => ToolCallReply::err(CANCELLED_MSG),
                KillReason::Deadline => timeout_reply(&handle, plugin, tool),
            };
        }

        match finish_rx.try_recv() {
            Ok(reply) => return reply,
            Err(flume::TryRecvError::Disconnected) => {
                return ToolCallReply::err(NIL_WITHOUT_FINISH_MSG);
            }
            Err(flume::TryRecvError::Empty) => {}
        }

        with_jobs(lua, |store| {
            store.drain_batch(&owner, DELIVERY_BATCH, &mut event_buf);
        });

        if event_buf.is_empty() {
            if with_jobs(lua, |store| store.is_empty(&owner)) {
                smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
                return match finish_rx.try_recv() {
                    Ok(reply) => reply,
                    _ => ToolCallReply::err(NIL_WITHOUT_FINISH_MSG),
                };
            }
            smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
            slice_start = Instant::now();
            continue;
        }

        for (job_id, event) in event_buf.drain(..) {
            if let Err(e) = deliver_job_event(lua, job_id, &event) {
                return ToolCallReply::err(format!("job callback error: {}", strip_traceback(&e)));
            }
        }
        if slice_start.elapsed() >= DELIVERY_SLICE {
            smol::Timer::after(DELIVERY_PAUSE).await;
            slice_start = Instant::now();
        }
    }
}

pub(crate) fn strip_traceback(err: &mlua::Error) -> String {
    match err {
        mlua::Error::CallbackError { cause, .. } => {
            let mut inner = cause;
            while let mlua::Error::CallbackError { cause, .. } = inner.as_ref() {
                inner = cause;
            }
            inner.to_string()
        }
        other => other.to_string(),
    }
}

/// Only for a tool whose cancel hooks queued nothing; one that words its
/// own partial reply never gets here. The message format is load-bearing
/// for those: the bash plugin's `restore` parses it to re-render the
/// timeout sentinel on session reload.
pub(super) fn timeout_reply(handle: &TaskHandle, plugin: &str, tool: &str) -> ToolCallReply {
    let secs = lock_cell(handle).deadline_secs.get().unwrap_or(0);
    let live_buf = resolve_root_buf(handle);
    let qualified = if plugin == tool || plugin.is_empty() {
        tool.to_owned()
    } else {
        format!("{plugin}.{tool}")
    };

    if let Some(ref buf) = live_buf {
        buf.append(SnapshotLine {
            spans: vec![SnapshotSpan {
                text: format!("Timed out after {secs}s"),
                style: SpanStyle::Named("dim".into()),
            }],
        });
    }

    let mut reply = ToolCallReply::err(format!("tool {qualified} timed out after {secs}s"));
    reply.live_buf = live_buf;
    reply
}

pub(super) fn run_describe(
    lua: &Lua,
    plugins: &PluginMap,
    plugin: &str,
    tool: &str,
    dctx: &Value,
) -> Option<String> {
    let func: Function = {
        let plugins_ref = plugins.borrow();
        let key = plugins_ref
            .get(plugin)?
            .tools
            .get(tool)?
            .describe
            .as_ref()?;
        lua.registry_value(key).ok()?
    };
    let arg = match json_to_lua(lua, dctx) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(plugin, tool, error = %e, "describe dctx conversion failed");
            return None;
        }
    };
    // Runs inline on the dispatcher: without its own scope it executes under
    // whatever handle a parked coroutine left installed, and that task's
    // cancel/deadline would kill the callback (see TaskScope::detached).
    let _scope = TaskScope::detached(lua);
    match func.call::<String>(arg) {
        Ok(s) => Some(s),
        Err(e) => {
            tracing::warn!(plugin, tool, error = %e, "describe callback failed");
            None
        }
    }
}

/// Sends no `ToolSnapshot` on completion: the preview buf must stay live so
/// the UI keeps polling it until the handler's own `LiveToolBuf` takes over.
pub(super) async fn run_tool_start(
    lua: &Lua,
    func: Function,
    tool: &str,
    input: Value,
    live: LiveCtx,
    mut ctx: Box<LuaCtx>,
) {
    let mut cell = TaskCell::new(ctx.cancel.clone(), None, Some(live));
    cell.delegated_tool = Some(ctx.delegated_tool());
    let scope = TaskScope::new(lua, cell);
    ctx.bind_origin(scope.handle());
    let run = async {
        let input_lua = json_to_lua(lua, &input)?;
        let ctx_ud = lua.create_userdata(*ctx)?;
        func.call_async::<LuaValue>((input_lua, ctx_ud)).await
    };
    if let Err(e) = scope.scope_future(run).await {
        tracing::warn!(tool, error = %e, "start callback failed");
    }
}

/// Two layers of deadline enforcement: the watchdog interrupt catches
/// tight CPU loops, the dispatch loop catches I/O waits.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_tool_call(
    lua: Lua,
    plugin: Arc<str>,
    tool: Arc<str>,
    generation: u64,
    input: Value,
    mut ctx: Box<LuaCtx>,
    worker_cancel: CancelToken,
    live: Option<LiveCtx>,
    live_tasks: LiveTasks,
    warm_tools: WarmTools,
    plugins: PluginMap,
    shutdown: Arc<AtomicBool>,
) -> ToolCallReply {
    let handler: Function = {
        let plugins_ref = plugins.borrow();
        let Some(owner) = plugins_ref.get(&*plugin) else {
            return ToolCallReply::err(format!("plugin not loaded: {plugin}"));
        };
        let Some(tool_keys) = owner.tools.get(&*tool) else {
            return ToolCallReply::err(format!("tool not found: {tool}"));
        };
        if tool_keys.generation != generation {
            return ToolCallReply::err(format!("tool binding changed: {tool}"));
        }
        match lua.registry_value(&tool_keys.handler) {
            Ok(handler) => handler,
            Err(e) => return ToolCallReply::err(strip_traceback(&e)),
        }
    };
    if shutdown.load(Ordering::Acquire) {
        return ToolCallReply::err("plugin host shutting down");
    }

    let (finish_tx, finish_rx) = flume::bounded::<ToolCallReply>(1);
    ctx.finish_tx = Some(finish_tx);
    let cancel = ctx.cancel.clone();

    let input_lua = match json_to_lua(&lua, &input) {
        Ok(v) => v,
        Err(e) => return ToolCallReply::err(strip_traceback(&e)),
    };
    let Some(agent) = ctx.agent() else {
        return ToolCallReply::err("tool handler context required");
    };
    let output_limits = OutputLimits::from_config(&agent.config);
    let live_sink = ctx.agent().and_then(|agent| agent.live_sink.clone());
    let managed_turn = ctx.agent().and_then(|agent| agent.managed_turn.clone());
    let live_id = live.as_ref().map(|l| l.tool_use_id.clone());
    let mut cell = TaskCell::new(cancel.clone(), None, live);
    *cell.deadline.get_mut() = agent.deadline.clone();
    cell.worker_cancel = Some(worker_cancel);
    cell.call = ctx.agent().and_then(|agent| agent.call.clone());
    cell.delegated_tool = Some(ctx.delegated_tool());
    cell.live_sink = live_sink;
    cell.managed_turn = managed_turn;
    let owner = crate::orchestration::plugin_authority(&lua, plugin.clone());
    cell.set_plugin_origin(Some((plugin.clone(), owner.generation())));
    cell.plugin_owner = Some(owner);
    let scope = TaskScope::new(&lua, cell);
    let handle = Arc::clone(scope.handle());
    ctx.bind_origin(&handle);
    let ctx_ud = match lua.create_userdata(*ctx) {
        Ok(u) => u,
        Err(e) => return ToolCallReply::err(strip_traceback(&e)),
    };

    let async_thread = handler.call_async::<LuaValue>((input_lua, ctx_ud));
    if let Some(id) = &live_id {
        live_tasks
            .borrow_mut()
            .insert(id.clone(), Arc::clone(&handle));
    }

    let call_future = scope.scope_future(async {
        let result = until_abandoned(async_thread, &handle)
            .await
            .unwrap_or_else(|msg| Err(mlua::Error::runtime(msg)));
        lock_cell(&handle).mutations_open = false;
        match result {
            Ok(LuaValue::Nil) => {
                let (live, sink) = {
                    let cell = lock_cell(&handle);
                    (cell.live.clone(), cell.live_sink.clone())
                };
                if let Some(buf) = resolve_root_buf(&handle) {
                    if let Some(live) = live {
                        let _ = live.event_tx.send(makima_agent::AgentEvent::LiveToolBuf {
                            id: live.tool_use_id.clone(),
                            body: Arc::clone(&buf),
                        });
                    }
                    if let Some(sink) = sink {
                        let _ = sink.send(ToolLive::Buf(buf));
                    }
                }
                dispatch_async(&lua, Arc::clone(&handle), &plugin, &tool, finish_rx).await
            }
            Ok(val) => {
                if cancel.is_cancelled()
                    && let Ok(reply) = finish_rx.try_recv()
                    && reply.has_output_limits()
                {
                    return reply;
                }
                if let Some(buf) = crate::api::ui::buf::buf_from_reply(&lua, &val) {
                    lock_cell(&handle).root_buf = Some(buf);
                }
                ToolCallReply::from_lua_value_with_limits(&lua, &val, output_limits)
            }
            // Bound before the `and_then` so the guard drops before the
            // hooks run: they lock the same cell.
            Err(e) => {
                let kill = lock_cell(&handle).doomed(Instant::now());
                match kill.and_then(|reason| cancel_hook_reply(&lua, &handle, &finish_rx, reason)) {
                    // The reply wins, but a doom-window error is still the
                    // only trace of a plugin bug that raised on its way out.
                    Some(reply) => {
                        tracing::debug!(%tool, error = %strip_traceback(&e), "handler error superseded by cancel hook reply");
                        reply
                    }
                    None => ToolCallReply::err(strip_traceback(&e)),
                }
            }
        }
    });

    let mut reply = call_future.await;
    drain_mutations(&handle).await;
    reply.deadline = lock_cell(&handle).effective_deadline();
    if let Some(id) = &live_id {
        live_tasks.borrow_mut().remove(id);
        // Best-effort cache: any tool with a root buf can serve clicks.
        // Warming a tool the UI never watches is harmless because its
        // clicks arrive as restore requests, which evict the entry.
        if let Some(root) = resolve_root_buf(&handle) {
            // A fresh cell, because the original's cancel token and
            // deadline are stale: the watchdog interrupt would use them to
            // kill warm clicks.
            let mut cell = TaskCell::new(CancelToken::none(), None, None);
            cell.root_buf = Some(root);
            let mut warm = warm_tools.borrow_mut();
            warm.push_back(WarmTool {
                id: id.clone(),
                handle: Arc::new(Mutex::new(cell)),
                _claim: scope.bufs_claim(),
            });
            if warm.len() > WARM_TOOL_CAP {
                warm.pop_front();
            }
        }
    }
    drop(scope);
    reply
}
