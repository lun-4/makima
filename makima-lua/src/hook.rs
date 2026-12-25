//! The bridges between [`makima_agent::tools::hook`] and what plugins
//! register: the global slot chains and the per-agent pre-tool-call hooks.
//! Everything here is a hop: dispatch asks, the Lua thread answers, and
//! nothing decides anything on the way.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use flume::Sender;
use makima_agent::manager::AgentIncarnation;
use makima_agent::tools::hook::{
    HOOK_FAILED_REJECTION, HookCall, HookStage, Layers, PreToolCall, PreToolCallHook,
    PreToolVerdict, ToolHook, Verdict,
};
use makima_agent::tools::registry::BoxFuture;
use makima_agent::{AgentId, WeakAgentManagerHandle};
use makima_domain::LockExt;
use mlua::{Function, Lua, RegistryKey};
use serde_json::{Value, json};

use crate::api::slot::{LayeredTools, host_slot_name};
use crate::api::util::ctx::LuaCtx;
use crate::orchestration::PluginAuthority;
use crate::runtime::{HookRun, PreToolHookRun, Request};

pub const OUTPUT_HELD_BACK: &str = "output held back: the layers on";
const NO_VERDICT: &str = "gave no answer";

pub(crate) struct SlotHook {
    pub(crate) tx: Sender<Request>,
    pub(crate) layered: Arc<LayeredTools>,
}

impl ToolHook for SlotHook {
    fn layers(&self, tool: &str, stage: HookStage) -> Layers {
        self.layered.layers(tool, stage)
    }

    fn run<'a>(
        &'a self,
        stage: HookStage,
        value: Value,
        call: &'a HookCall<'a>,
    ) -> BoxFuture<'a, Verdict> {
        let (reply, answer) = flume::bounded(1);
        let slot = host_slot_name(call.tool, stage);
        let request = Request::RunHook {
            run: HookRun {
                stage,
                slot: slot.clone(),
                authority: call.authority,
                cancel: call.cancel.clone(),
                deadline: call.deadline,
                promised: call.promised.into(),
                caller: call.agent.clone(),
                value,
                // The `ctx` table a layer receives.
                call: json!({
                    "tool": call.tool,
                    "tool_id": call.tool_id,
                    "session_id": call.session_id,
                    "origin": call.origin.as_str(),
                    "output_mode": call.output_mode.as_str(),
                }),
            },
            reply,
        };
        // The runtime can be gone, or drop the request on the way down.
        Box::pin(async move {
            if self.tx.send_async(request).await.is_err() {
                return no_verdict(stage, &slot);
            }
            let verdict = answer.recv_async().await;
            verdict.unwrap_or_else(|_| no_verdict(stage, &slot))
        })
    }
}

/// What stands when the layers on {slot} came to no verdict. A missing opinion
/// about a call is not a failure of that call, so its input goes on. Its output
/// can hold what a layer takes out, so nobody gets that.
pub(crate) fn no_verdict(stage: HookStage, slot: &str) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Denied(format!("{OUTPUT_HELD_BACK} {slot} {NO_VERDICT}")),
    }
}

/// A hook's function and the plugin generation it runs as.
pub(crate) type HookHandler = (Function, Arc<str>, Arc<PluginAuthority>);

/// The per-agent `pre_tool_call` hooks plugins installed with
/// `agent:set_pre_tool_call_hook`. Lives in Lua app data; `hooked` is the
/// copy dispatch reads without a hop.
#[derive(Default)]
pub(crate) struct AgentHooks {
    hooked: Arc<Mutex<HashSet<AgentId>>>,
    entries: HashMap<AgentId, AgentHookEntry>,
}

pub(crate) struct AgentHookEntry {
    pub(crate) handler: RegistryKey,
    pub(crate) plugin: Arc<str>,
    pub(crate) owner: Arc<PluginAuthority>,
    pub(crate) manager: WeakAgentManagerHandle,
    pub(crate) incarnation: AgentIncarnation,
}

impl AgentHookEntry {
    /// A hook lives as long as the plugin generation that set it and the
    /// actor incarnation it was set on.
    fn is_current(&self) -> bool {
        self.owner.is_alive()
            && self.manager.upgrade().is_some_and(|manager| {
                manager.is_live(self.incarnation.agent_id)
                    && manager
                        .incarnation(self.incarnation.agent_id)
                        .is_ok_and(|current| current == self.incarnation)
            })
    }
}

impl AgentHooks {
    pub(crate) fn hooked(&self) -> Arc<Mutex<HashSet<AgentId>>> {
        Arc::clone(&self.hooked)
    }

    /// Installs, replaces or (with `None`) removes {agent}'s hook.
    pub(crate) fn set(&mut self, lua: &Lua, agent: AgentId, entry: Option<AgentHookEntry>) {
        self.sweep(lua);
        let replaced = match entry {
            Some(entry) => {
                self.hooked.lock_unpoisoned().insert(agent);
                self.entries.insert(agent, entry)
            }
            None => {
                self.hooked.lock_unpoisoned().remove(&agent);
                self.entries.remove(&agent)
            }
        };
        free(lua, replaced);
    }

    /// The handler to run for {agent} and the plugin it runs as, or `None`
    /// when its hook was cleared.
    pub(crate) fn lookup(
        &mut self,
        lua: &Lua,
        agent: AgentId,
    ) -> Option<mlua::Result<HookHandler>> {
        self.sweep(lua);
        let entry = self.entries.get(&agent)?;
        Some(
            lua.registry_value(&entry.handler)
                .map(|handler| (handler, Arc::clone(&entry.plugin), Arc::clone(&entry.owner))),
        )
    }

    /// Drops hooks whose plugin generation or actor incarnation ended.
    pub(crate) fn sweep(&mut self, lua: &Lua) {
        let stale: Vec<AgentId> = self
            .entries
            .iter()
            .filter(|(_, entry)| !entry.is_current())
            .map(|(agent, _)| *agent)
            .collect();
        for agent in stale {
            self.hooked.lock_unpoisoned().remove(&agent);
            free(lua, self.entries.remove(&agent));
        }
    }
}

fn free(lua: &Lua, entry: Option<AgentHookEntry>) {
    if let Some(entry) = entry
        && let Err(error) = lua.remove_registry_value(entry.handler)
    {
        tracing::warn!(%error, "failed to free pre-tool-call hook");
    }
}

pub(crate) struct PreToolCallBridge {
    pub(crate) tx: Sender<Request>,
    pub(crate) hooked: Arc<Mutex<HashSet<AgentId>>>,
}

impl PreToolCallHook for PreToolCallBridge {
    fn hooks(&self, agent: AgentId) -> bool {
        self.hooked.lock_unpoisoned().contains(&agent)
    }

    fn run<'a>(&'a self, call: PreToolCall<'a>) -> BoxFuture<'a, PreToolVerdict> {
        let (reply, answer) = flume::bounded(1);
        let request = Request::RunPreToolCallHook {
            run: PreToolHookRun {
                agent_id: call.agent_id,
                deadline: call.deadline,
                call: json!({
                    "tool": call.tool,
                    "tool_id": call.tool_id,
                    "input": call.input,
                    "origin": call.origin.as_str(),
                }),
                ctx: Box::new(LuaCtx::handler(call.ctx)),
            },
            reply,
        };
        // Fails closed: a runtime that is gone cannot vouch for the call.
        Box::pin(async move {
            if self.tx.send_async(request).await.is_err() {
                return PreToolVerdict::Reject(HOOK_FAILED_REJECTION.to_owned());
            }
            answer
                .recv_async()
                .await
                .unwrap_or_else(|_| PreToolVerdict::Reject(HOOK_FAILED_REJECTION.to_owned()))
        })
    }
}
