use super::async_task::run_work_fn;
use super::gate::{InflightGate, covered};
use super::plugins::{LuaRuntime, PluginMap};
use super::task::{TaskCell, TaskScope, lock_cell, resolve_root_buf};
use super::tool_call::compute_header;
use super::{LiveCtx, RESTORE_ITEM_TIMEOUT};
use crate::api::registry::release_keys;
use crate::api::ui::buf::BufHandle;
use crate::api::util::convert::json_to_lua;
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::{table_expected, to_lua};
use makima_agent::cancel::CancelToken;
use makima_agent::{BufferSnapshot, SharedBuf};
use mlua::{FromLua, Function, Lua, Value as LuaValue};
use serde::Serialize;
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Async tasks spawned during restore may spawn further tasks; cap the rounds.
const RESTORE_SPAWN_ROUNDS: usize = 8;
/// Keeps a buggy plugin's restore task from freezing the lua loop.
const RESTORE_ASYNC_DEADLINE: Duration = Duration::from_secs(10);
const BODY_KEY: &str = "body";
const HEADER_KEY: &str = "header";
const AGENT_KEY: &str = "agent";
const RESTORE_REPLY_TYPE: &str = "restore reply";

pub struct RestoreItem {
    pub tool: Arc<str>,
    pub tool_use_id: String,
    pub output: String,
    pub input: Value,
    pub is_error: bool,
    pub tool_output_lines: makima_config::ToolOutputLines,
    /// Lets the UI discard snapshots from a stale theme.
    pub theme_gen: Option<u64>,
    /// Buf rows the user clicked since the tool completed, replayed in
    /// order after restore so the tool's own toggle logic reproduces the
    /// expansion state (each row was measured against the layout the
    /// previous replays produce).
    pub clicks: Vec<usize>,
    /// Structured state the tool persisted alongside its output.
    pub state: Option<Value>,
    pub state_target: Option<makima_agent::AgentRef>,
}

/// Takes the reply. Dropped without a call when there is none.
pub(crate) type RestoreSink = Box<dyn FnOnce(RestoreReply) + Send>;

pub(crate) struct ClickFallback {
    pub item: RestoreItem,
    pub sink: RestoreSink,
}

pub(crate) struct RestoreReply {
    pub body: Option<BufferSnapshot>,
    pub header: Option<BufferSnapshot>,
    pub agent: Option<String>,
}

/// A restore fn returns its body buf, or `{ body = buf, header = buf, agent = id }`.
impl FromLua for RestoreReply {
    fn from_lua(value: LuaValue, _: &Lua) -> mlua::Result<Self> {
        let snapshot = |value: LuaValue| {
            let ud = value.as_userdata()?;
            let handle = ud.borrow::<BufHandle>().ok()?;
            Some(handle.buf.take())
        };
        match value {
            LuaValue::UserData(ud) => {
                let handle = ud.borrow::<BufHandle>()?;
                Ok(Self {
                    body: Some(handle.buf.take()),
                    header: None,
                    agent: None,
                })
            }
            LuaValue::Table(reply) => Ok(Self {
                body: reply.get(BODY_KEY).ok().and_then(snapshot),
                header: reply.get(HEADER_KEY).ok().and_then(snapshot),
                agent: reply.get(AGENT_KEY)?,
            }),
            other => Err(table_expected(&other, RESTORE_REPLY_TYPE)),
        }
    }
}

/// The click a restore replays on the tool's root buf.
#[derive(Serialize)]
struct ReplayedClick {
    row: usize,
}

/// The UI restores tool bodies from these events; a send can only fail when
/// the receiver is gone, but that still loses the snapshot, so it gets a log.
pub(crate) fn send_render_event(
    event_tx: &makima_agent::EventSender,
    tool_id: &str,
    what: &str,
    event: makima_agent::AgentEvent,
) {
    if event_tx.send(event).is_err() {
        tracing::warn!(tool_id, what, "tool render event dropped: channel closed");
    }
}

/// Sends the current lines of {buf} as the body of a live tool. The caller of
/// the tool and the Lua thread both do this, and the UI keeps the last one.
pub(crate) fn send_live_body(
    event_tx: &makima_agent::EventSender,
    tool_id: &str,
    what: &str,
    buf: &SharedBuf,
) {
    buf.send_snapshot(|snapshot| {
        send_render_event(
            event_tx,
            tool_id,
            what,
            makima_agent::AgentEvent::ToolSnapshot {
                id: tool_id.to_owned(),
                snapshot,
                theme_gen: None,
            },
        );
    });
}

impl RestoreReply {
    /// Emits the reply to {item} on {event_tx}.
    pub(crate) fn emit_on(item: &RestoreItem, event_tx: makima_agent::EventSender) -> RestoreSink {
        let (id, theme_gen) = (item.tool_use_id.clone(), item.theme_gen);
        Box::new(move |reply| {
            reply.emit(&id, theme_gen, |what, event| {
                send_render_event(&event_tx, &id, what, event);
            });
        })
    }

    /// Hands the parts of the reply to {send}, each with what to call it.
    pub(crate) fn emit(
        self,
        tool_use_id: &str,
        theme_gen: Option<u64>,
        send: impl Fn(&str, makima_agent::AgentEvent),
    ) {
        if let Some(snapshot) = self.body {
            send(
                "body_snapshot",
                makima_agent::AgentEvent::ToolSnapshot {
                    id: tool_use_id.to_owned(),
                    snapshot,
                    theme_gen,
                },
            );
        }
        if let Some(snapshot) = self.header {
            send(
                "header_snapshot",
                makima_agent::AgentEvent::ToolHeaderSnapshot {
                    id: tool_use_id.to_owned(),
                    snapshot,
                    theme_gen,
                    agent: self.agent,
                },
            );
        }
    }
}

/// Restore items run as spawned tasks, so queue order no longer says when a
/// batch is done: the App sends its `restoring` flag after the items, and the
/// flag may only clear once every in-flight item has finished (it drives the
/// restore spinner).
#[derive(Default)]
pub(super) struct RestoreTracker {
    pub(super) inflight: Cell<usize>,
    pub(super) idle_waiters: RefCell<Vec<Box<dyn FnOnce() + Send>>>,
}

impl RestoreTracker {
    /// Waiters are global across sessions on purpose: any batch reaching
    /// idle releases every registered waiter.
    pub(super) fn release_if_idle(&self) {
        if self.inflight.get() == 0 {
            let waiters = std::mem::take(&mut *self.idle_waiters.borrow_mut());
            for on_idle in waiters {
                on_idle();
            }
        }
    }

    pub(super) fn finish(&self) {
        self.inflight.set(self.inflight.get().saturating_sub(1));
        self.release_if_idle();
    }

    pub(super) fn complete(&self, on_idle: Box<dyn FnOnce() + Send>) {
        self.idle_waiters.borrow_mut().push(on_idle);
        self.release_if_idle();
    }

    /// Counts one in-flight item until the guard drops, so an early return
    /// (or future refactor) inside a restore task can't strand the spinner.
    pub(super) fn track(self: &Rc<Self>) -> RestoreGuard {
        self.inflight.set(self.inflight.get() + 1);
        RestoreGuard(Rc::clone(self))
    }
}

pub(super) struct RestoreGuard(pub(super) Rc<RestoreTracker>);

impl Drop for RestoreGuard {
    fn drop(&mut self) {
        self.0.finish();
    }
}

pub(super) async fn restore_item(
    lua: &Lua,
    plugins: &PluginMap,
    item: RestoreItem,
) -> Option<RestoreReply> {
    let (func, plugin_name) = {
        let plugins = plugins.borrow();
        let (pname, tk) = plugins.iter().find_map(|(pname, owner)| {
            owner.tools.get(&*item.tool).map(|tk| (pname.clone(), tk))
        })?;
        let key = tk.restore.as_ref()?;
        (lua.registry_value::<Function>(key).ok()?, pname)
    };
    let input_lua = json_to_lua(lua, &item.input).ok()?;

    let (dummy_tx, _) = flume::unbounded();
    let cell = TaskCell::new(
        CancelToken::none(),
        Some(Instant::now() + RESTORE_ITEM_TIMEOUT),
        Some(LiveCtx {
            event_tx: makima_agent::EventSender::new(dummy_tx),
            tool_use_id: item.tool_use_id.clone(),
        }),
    );

    let scope = TaskScope::new(lua, cell);
    let mut ctx = LuaCtx::restore(item.tool_output_lines, item.state, item.state_target);
    ctx.bind_origin(scope.handle());
    let ctx = lua.create_userdata(ctx).ok()?;
    let inner = func.call_async::<LuaValue>((input_lua, &*item.output, item.is_error, ctx));
    lock_cell(scope.handle()).inline_spawn = Some(Vec::new());
    let ret = scope
        .scope_future(inner)
        .await
        .inspect_err(|e| tracing::warn!(tool = &*item.tool, error = %e, "restore callback failed"))
        .ok()?;
    run_inline_tasks(lua, &scope).await;

    if let Some(buf) = crate::api::ui::buf::buf_from_reply(lua, &ret) {
        lock_cell(scope.handle()).root_buf = Some(buf);
    }

    if !item.clicks.is_empty()
        && let Some(root) = resolve_root_buf(scope.handle())
        && let Some(func) = crate::api::ui::buf::click_fn(&root)
    {
        for &row in &item.clicks {
            let data = match to_lua(lua, &ReplayedClick { row }) {
                Ok(data) => data,
                Err(e) => {
                    tracing::warn!(tool = &*item.tool, error = %e, "click replay data failed");
                    break;
                }
            };
            if let Err(e) = scope.scope_future(func.call_async::<()>(data)).await {
                tracing::warn!(tool = &*item.tool, error = %e, "click replay failed");
                break;
            }
            run_inline_tasks(lua, &scope).await;
        }
    }

    drop(scope);

    let mut reply = RestoreReply::from_lua(ret, lua).ok()?;
    if reply.header.is_none() {
        reply.header = Some(
            compute_header(lua, plugins, &plugin_name, &item.tool, item.input)
                .await
                .into_snapshot(),
        );
    }
    Some(reply)
}

/// Runs `makima.async.run` tasks queued during restore inline, so their
/// buf mutations land before the snapshot is extracted. Tasks may queue
/// more tasks, hence the rounds.
pub(super) async fn run_inline_tasks(lua: &Lua, scope: &TaskScope) {
    for _ in 0..RESTORE_SPAWN_ROUNDS {
        let tasks = {
            let mut cell = lock_cell(scope.handle());
            match cell.inline_spawn.as_mut() {
                Some(queue) if !queue.is_empty() => std::mem::take(queue),
                _ => return,
            }
        };
        for task in tasks {
            if !task.cancel.is_cancelled() {
                // Its own cell: the window is per task, not the restore
                // scope's, and only `until_abandoned` reads it.
                let handle = TaskCell::new(
                    task.cancel.clone(),
                    Some(Instant::now() + RESTORE_ASYNC_DEADLINE),
                    None,
                )
                .into_handle();
                if let Err(e) = scope
                    .scope_future(run_work_fn(lua, &task.work_fn, &handle, &task.call))
                    .await
                {
                    tracing::debug!(error = %e, "restore inline async task failed");
                }
            }
            release_keys(lua, [task.work_fn]);
        }
    }
}

/// Spawns one restore item as a gated task. The restore supersedes any
/// warm click handle, so evict it first: a later click must not resurface
/// the stale view.
pub(super) fn spawn_restore(
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    restores: &Rc<RestoreTracker>,
    rt: &LuaRuntime,
    item: RestoreItem,
    sink: RestoreSink,
) {
    rt.evict_warm(&item.tool_use_id);
    let tracker = restores.track();
    let lua = rt.lua.clone();
    let plugins = Rc::clone(&rt.plugins);
    let g = Rc::clone(gate);
    ex.spawn(async move {
        let _tracker = tracker;
        // Acquired before the timeout race starts, so the per-item deadline
        // measures the item's own run, not time queued behind the whole batch.
        let slot = Some(g.acquire().await);
        let tool = Arc::clone(&item.tool);
        let res = covered(
            slot,
            futures_lite::future::race(restore_item(&lua, &plugins, item), async {
                smol::Timer::after(RESTORE_ITEM_TIMEOUT).await;
                tracing::warn!(tool = &*tool, "restore item timed out");
                None
            }),
        )
        .await;
        if let Some(reply) = res {
            sink(reply);
        }
    })
    .detach();
}
