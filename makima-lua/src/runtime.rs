use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use makima_agent::cancel::CancelToken;
use makima_agent::prompt::SlotKind;
use makima_agent::tools::hook::{Authority, HookStage, Layers};
use makima_agent::{AgentId, AgentRef};
use mlua::RegistryKey;

use serde_json::Value;

use crate::api::registry::PluginRegistry;
use crate::api::util::ctx::LuaCtx;
use crate::error::PluginError;

mod async_task;
mod commands;
mod gate;
mod hooks;
mod modules;
mod plugins;
mod request;
mod restore;
mod task;
mod tool_call;
mod watchdog;
mod worker;
pub(crate) use self::async_task::{DeferQueue, DeferredCallback, PendingAsyncTask, TaskCall};
pub(crate) use self::hooks::{LUA_TRACEBACK_MARKER, RUNTIME_ERROR_PREFIX};
pub(crate) use self::plugins::{
    LUA_MEMORY_LIMIT, LoadingPlugin, committed_plugin_generation, loading_plugin,
    loading_plugin_generation, loading_plugin_is, require_plugin_load,
};
pub(crate) use self::request::{Request, RequestLanes, RequestTx, SplashFrameRequest, reply_to};
pub(crate) use self::task::{
    DelegatedTool, TaskCell, TaskHandle, TaskScope, act_for, acting_client, active_task,
    active_task_id, bind_plugin_owner, calling_agent, command_depth, command_invocation,
    current_managed_turn, current_plugin, delegated_tool, deny_delegated_registration,
    enqueue_async_task, enqueue_callback, enqueue_close_callback, event_depth, in_delegated_tool,
    job_task_id, lock_cell, pinned_target, register_cancel_hook, register_defer_close,
    register_defer_close_while, same_invocation, tool_call_agent, validate_plugin_effect,
    with_jobs, with_task_bufs,
};
pub(crate) use self::tool_call::strip_traceback;
pub(crate) use self::worker::{LuaThread, SpawnConfig, spawn};

#[cfg(debug_assertions)]
pub(crate) use self::commands::LuaCommandBehavior;
pub use self::commands::{CommandArgumentContext, CommandArgumentLifecycle};
pub(crate) use self::commands::{
    CommandArgumentLifecycleRequest, CommandArgumentRequest, publish_registered_commands,
};
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) use self::gate::{MutationGuard, under_inflight_slot, validate_fs_mutation};
pub use self::restore::RestoreItem;
pub(crate) use self::restore::{ClickFallback, RestoreReply, RestoreSink};

pub const COMMAND_HANDLER_UNAVAILABLE: &str = "command handler is unavailable";
static NEXT_COMMAND_GENERATION: AtomicU64 = AtomicU64::new(1);
const DISPATCH_POLL_INTERVAL: Duration = Duration::from_millis(50);
pub(crate) const CANCELLED_MSG: &str = "cancelled";
const HANDLER_TIMEOUT_MSG: &str = "timeout";
pub const MAX_INFLIGHT_TOOLS: usize = 64;
/// Finished tools kept clickable without a restore round-trip; a miss falls
/// back to the request's restore item. The UI reuses this cap for how many
/// finished bufs it keeps watching.
pub const WARM_TOOL_CAP: usize = 32;

pub(crate) fn next_command_generation() -> u64 {
    NEXT_COMMAND_GENERATION.fetch_add(1, Ordering::Relaxed)
}
/// Once the watchdog has left this much waiting out of one
/// [`KILL_GRACE`](luau_host::KILL_GRACE), it counts all time again. It cannot
/// tell a native call that waits from one that works, so without an end a loop
/// of slow ones would hold the Lua thread for minutes. The host waits as long
/// for a cancelled handler that parks.
const MAX_FORGIVEN_WAIT: Duration = async_task::CANCEL_ABANDON_AFTER;
pub(crate) const ASYNC_RUN_DEFAULT_DEADLINE: Duration = Duration::from_secs(60);
/// Upper bound for `makima.timer.set` seconds values: `f64::MAX` seconds
/// would panic in `Duration::from_secs_f64`.
pub(crate) const MAX_LUA_SECONDS: f64 = 1e9;
/// Hard cap on one whole restore item. The watchdog interrupt only lands
/// while Lua runs, so a restore parked on a never-resolving await would otherwise
/// hold its gate slot forever and deadlock `gate.drain()` in the dispatcher.
/// Generous: a wrongly killed restore loses the tool's rendered output.
pub(crate) const RESTORE_ITEM_TIMEOUT: Duration = Duration::from_secs(60);

pub type LoadResult = Result<(), PluginError>;
pub(crate) enum HintContent {
    Static(String),
    Callback(RegistryKey),
}

impl HintContent {
    pub(crate) fn into_key(self) -> Option<RegistryKey> {
        match self {
            Self::Callback(key) => Some(key),
            Self::Static(_) => None,
        }
    }
}

pub(crate) struct PromptHintRegistration {
    /// The templates it is for; all that declare its slot when `None`.
    pub(crate) prompts: Option<Vec<Arc<str>>>,
    pub(crate) slot: Arc<str>,
    /// `many` from `register_prompt_hint`, `single` from `set_prompt`.
    pub(crate) kind: SlotKind,
    pub(crate) name: Arc<str>,
    pub(crate) content: HintContent,
}

pub(crate) type PromptHintCallbacks = BTreeMap<Arc<str>, Vec<PromptHintRegistration>>;

/// The plugin, slot and name of a prompt hint.
pub(crate) type HintKey = (Arc<str>, Arc<str>, Arc<str>);

/// What each hint callback last answered, so one that fails keeps giving it.
/// A plugin that unloads or registers its hints anew starts without any.
#[derive(Default)]
pub(crate) struct LastHintAnswers(HashMap<HintKey, Option<String>>);

impl PluginRegistry for LastHintAnswers {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.0.retain(|(owner, _, _), _| **owner != *plugin);
    }
}
pub(crate) type PendingPromptHintCallbacks = Arc<Mutex<PromptHintCallbacks>>;

pub(crate) struct HookRun {
    pub stage: HookStage,
    pub slot: String,
    pub authority: Authority,
    /// Until when somebody waits for the chain, so a layer that parks does not
    /// outlive the call it filters.
    pub cancel: CancelToken,
    pub deadline: Instant,
    /// Plugins that must still have a layer on {slot}.
    pub promised: Layers,
    pub caller: Option<AgentRef>,
    pub value: Value,
    pub call: Value,
}

pub(crate) struct PreToolHookRun {
    pub agent_id: AgentId,
    pub deadline: Instant,
    /// `{ tool, tool_id, input, origin }`
    pub call: Value,
    pub ctx: Box<LuaCtx>,
}

/// Names this host to the graphs it observes, so each graph feeds it once.
pub(crate) struct HostId(pub(crate) u64);

#[cfg(test)]
mod tests;
