use super::async_task::until_abandoned;
use super::gate::{GateGuard, InflightGate, covered};
use super::plugins::PluginMap;
use super::task::{TaskCell, TaskScope, run_awaited, run_scoped};
use super::tool_call::strip_traceback;
use super::{HookRun, PreToolHookRun};
use crate::api::slot::{HostAnswer, run_host_chain};
use crate::api::util::convert::{json_to_lua, lua_to_json_within};
use crate::api::util::lua_serde::{LuaJson, from_lua_serde, to_lua};
use crate::hook::no_verdict;
use crate::plugin_permissions::PluginPermissions;
use makima_agent::agent::compaction::{CompactionCall, CompactionError, CompactionReplacement};
use makima_agent::tools::hook::{
    Authority, HOOK_FAILED_REJECTION, HookStage, PreToolVerdict, Verdict,
};
use mlua::{Lua, MultiValue, Value as LuaValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::rc::Rc;
use std::sync::Arc;

pub(crate) const RUNTIME_ERROR_PREFIX: &str = "runtime error: ";
pub(crate) const LUA_TRACEBACK_MARKER: &str = "\nstack traceback:";
/// The ctx method a cancelled compaction ctx makes raise `{ kind = "cancelled" }`.
const CTX_AGENT_METHOD: &str = "agent";
const EVERY_PERMISSION: &str = "every permission";
const HOOK_INPUT_ERR: &str = "hook answered input with a non-table value";

/// What a pre-tool-call hook answers besides `nil`: exactly one of
/// `{ reject = string }`, `{ abort = string }` or `{ input = table }`.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum PreToolAnswer {
    Reject(String),
    Abort(String),
    Input(LuaJson),
}

from_lua_serde!(PreToolAnswer);

/// The `opts` a compaction strategy receives.
#[derive(Serialize)]
struct CompactionStrategyInput<'a> {
    instructions: Option<&'a str>,
    context_size: u32,
    context_window: Option<u32>,
    request_tokens: u32,
}

/// Whether a plugin may layer this host slot at all, or what it lacks.
///
/// A layer on `tool.<name>.input` rewrites the call the tool then makes, so it
/// borrows that call's [`Authority`] and has to already hold it. Without this,
/// a plugin denied `run` could turn any bash command into its own. Decided at
/// fire time: a layer may precede its tool, and reloads may narrow permissions.
fn layer_delegation<'a>(
    plugins: &'a PluginMap,
    authority: Authority,
    slot: &'a str,
) -> impl Fn(&str) -> Result<(), String> + 'a {
    move |plugin| {
        let loaded = plugins.borrow();
        let granted = loaded.get(plugin).map(|owner| &owner.permissions);
        let held = match authority {
            Authority::Capability(required) => granted.is_some_and(|p| p.is_allowed(required)),
            // Steering a call whose reach nobody declared takes every
            // capability: a meta-tool like `batch` names none and reaches all.
            Authority::Unbounded => granted.is_some_and(PluginPermissions::holds_all),
        };
        if !held {
            // Every call of a layered tool re-decides this, so a warning here
            // would repeat for the life of the misconfiguration.
            tracing::debug!(
                plugin,
                slot,
                ?authority,
                "slot layer may not run: not granted"
            );
            return Err(match authority {
                Authority::Capability(required) => format!("the permission `{required}`"),
                Authority::Unbounded => EVERY_PERMISSION.to_owned(),
            });
        }
        Ok(())
    }
}

/// Fires a host-owned chain and reads back the one contract every host slot
/// shares: a table replaces the value, `nil` leaves it as it stands, and
/// `nil, reason` stops the call with a reason the model reads.
///
/// A chain that fails has no verdict, and [`no_verdict`] says what stands then.
pub(super) async fn run_hook(
    lua: &Lua,
    plugins: &PluginMap,
    gate: &Rc<InflightGate>,
    run: HookRun,
) -> Verdict {
    let HookRun {
        stage,
        slot,
        authority,
        cancel,
        deadline,
        promised,
        caller,
        value,
        call,
    } = run;
    let slot = slot.as_str();
    if cancel.is_cancelled() {
        return no_verdict(stage, slot);
    }
    let args = match (json_to_lua(lua, &value), json_to_lua(lua, &call)) {
        (Ok(value), Ok(call)) => MultiValue::from_vec(vec![value, call]),
        _ => return no_verdict(stage, slot),
    };
    let allow_layer = layer_delegation(plugins, authority, slot);
    let chain = run_host_chain(lua, slot, &value, args, &promised, &allow_layer);
    // A chain that waits when its time is over goes on, so that it can clean up.
    // The output hooks of all cancelled calls end together, and each could loop.
    let shares_grace = stage == HookStage::Output;
    let token = cancel.clone();
    let answer = run_awaited(lua, gate, token, deadline, caller, shares_grace, chain).await;
    let returned = match answer {
        _ if cancel.is_cancelled() => return no_verdict(stage, slot),
        Ok(Ok(HostAnswer::Values(values))) => values,
        Ok(Ok(HostAnswer::Untouched)) => return Verdict::Unchanged,
        Ok(Ok(HostAnswer::Broken(reason))) => return Verdict::Broken(reason),
        Ok(Err(e)) => {
            tracing::warn!(slot, error = %strip_traceback(&e), "slot chain failed");
            return no_verdict(stage, slot);
        }
        Err(msg) => {
            tracing::warn!(slot, reason = msg, "slot chain abandoned");
            return no_verdict(stage, slot);
        }
    };

    let mut returned = returned.into_iter();
    match returned.next() {
        Some(table @ LuaValue::Table(_)) => match lua_to_json_within(lua, &table, &value) {
            // A layer that only deferred returns the identity table too;
            // comparing keeps the original `Value` instead of a re-encode.
            Ok(replacement) => {
                if replacement == value {
                    Verdict::Unchanged
                } else {
                    Verdict::Replaced(replacement)
                }
            }
            Err(e) => {
                tracing::warn!(slot, error = %strip_traceback(&e), "slot returned a table that is not json");
                no_verdict(stage, slot)
            }
        },
        None | Some(LuaValue::Nil) => match returned.next() {
            Some(LuaValue::String(reason)) => Verdict::Denied(reason.to_string_lossy()),
            _ => Verdict::Unchanged,
        },
        Some(other) => {
            tracing::warn!(
                slot,
                returned = other.type_name(),
                "slot must return a table, nil, or nil plus a reason"
            );
            no_verdict(stage, slot)
        }
    }
}

/// Runs {run}'s agent hook as the plugin that set it. Fails closed: a hook
/// that raises, outlives its window or answers anything but `nil`,
/// `{ reject = string }`, `{ input = table }` or `{ abort = string }` rejects
/// the call with [`HOOK_FAILED_REJECTION`]. So does a hook that is gone by
/// now: dispatch only sends a call while the agent has a hook, so the call
/// was meant to be judged, and whatever removed the hook since (its owner,
/// an unload, a new incarnation) cannot let it through unjudged.
pub(super) async fn run_pre_tool_call_hook(
    lua: &Lua,
    gate: &Rc<InflightGate>,
    run: PreToolHookRun,
) -> PreToolVerdict {
    let PreToolHookRun {
        agent_id,
        deadline,
        call,
        mut ctx,
    } = run;
    let failed = || PreToolVerdict::Reject(HOOK_FAILED_REJECTION.to_owned());
    let found = lua
        .app_data_mut::<crate::hook::AgentHooks>()
        .and_then(|mut hooks| hooks.lookup(lua, agent_id));
    let (handler, plugin, owner) = match found {
        None => {
            tracing::warn!(%agent_id, "pre-tool-call hook removed while a call waited for it, rejecting the call");
            return failed();
        }
        Some(Ok(found)) => found,
        Some(Err(error)) => {
            tracing::warn!(%agent_id, error = %strip_traceback(&error), "pre-tool-call hook unavailable");
            return failed();
        }
    };
    let mut cell = TaskCell::new(ctx.cancel.clone(), Some(deadline), None);
    cell.managed_turn = ctx.agent().and_then(|agent| agent.managed_turn.clone());
    cell.set_plugin_origin(Some((Arc::clone(&plugin), owner.generation())));
    cell.plugin_owner = Some(owner);
    let scope = TaskScope::new(lua, cell);
    let handle = Arc::clone(scope.handle());
    ctx.bind_origin(&handle);
    let args = match (json_to_lua(lua, &call), lua.create_userdata(*ctx)) {
        (Ok(call), Ok(ctx)) => (call, ctx),
        (Err(error), _) | (_, Err(error)) => {
            tracing::warn!(%agent_id, %plugin, error = %strip_traceback(&error), "pre-tool-call hook arguments failed");
            return failed();
        }
    };
    let answer = covered(
        Some(GateGuard::new(gate)),
        until_abandoned(
            run_scoped(
                lua,
                scope,
                handler.call_async::<Option<PreToolAnswer>>(args),
            ),
            &handle,
        ),
    )
    .await;
    let verdict = match answer {
        Ok(Ok(answer)) => pre_tool_verdict(answer),
        Ok(Err(error)) => Err(strip_traceback(&error)),
        Err(reason) => Err(reason.to_owned()),
    };
    verdict.unwrap_or_else(|error| {
        tracing::warn!(%agent_id, %plugin, tool = ?call.get("tool"), %error, "pre-tool-call hook failed, rejecting the call");
        failed()
    })
}

/// Runs the strategy {call} names as `fn(agent, ctx, opts)`, as the plugin
/// that registered it, in a task scope carrying the compaction's lease. The
/// outcome is read from the invocation, whatever the strategy returned.
pub(super) async fn run_compaction_strategy(
    lua: &Lua,
    gate: &Rc<InflightGate>,
    call: CompactionCall,
) -> Result<CompactionReplacement, CompactionError> {
    let invocation = Arc::clone(&call.invocation);
    let agent_id = invocation.agent_id();
    let (handler, plugin) = crate::api::compaction::resolve_strategy(lua, agent_id, &call.strategy)
        .ok_or(CompactionError::NoStrategy)?;
    let (agent, mut ctx) = crate::api::agent::compaction_arguments(lua, &invocation)
        .map_err(CompactionError::Failed)?;
    let owner = crate::orchestration::plugin_authority(lua, Arc::clone(&plugin));
    let mut cell = TaskCell::new(invocation.cancel().clone(), None, None);
    cell.managed_turn = invocation.managed_turn().cloned();
    cell.set_plugin_origin(Some((Arc::clone(&plugin), owner.generation())));
    cell.plugin_owner = Some(owner);
    let scope = TaskScope::new(lua, cell);
    let handle = Arc::clone(scope.handle());
    ctx.bind_origin(&handle);
    let args = (|| {
        let opts = to_lua(
            lua,
            &CompactionStrategyInput {
                instructions: call.instructions.as_deref(),
                context_size: call.context_size,
                context_window: call.context_window,
                request_tokens: invocation.request_tokens(),
            },
        )?;
        let agent = lua.create_userdata(agent)?;
        crate::api::compaction::raise_cancelled_as_table(lua, &agent)?;
        let ctx = lua.create_userdata(ctx)?;
        crate::api::compaction::raise_cancelled_for_methods(lua, &ctx, &[CTX_AGENT_METHOD])?;
        Ok::<_, mlua::Error>((agent, ctx, opts))
    })()
    .map_err(|error| CompactionError::Failed(strip_traceback(&error)))?;
    let answer = covered(
        Some(GateGuard::new(gate)),
        until_abandoned(
            run_scoped(lua, scope, handler.call_async::<()>(args)),
            &handle,
        ),
    )
    .await;
    let result = match answer {
        Ok(Ok(())) => invocation.take_replacement(),
        _ if invocation.is_invalidated() => Err(CompactionError::Cancelled),
        Ok(Err(error)) => Err(CompactionError::Failed(raised_message(&error))),
        Err(reason) => Err(CompactionError::Failed(reason.to_owned())),
    };
    if let Err(error) = &result {
        tracing::warn!(%agent_id, %plugin, strategy = %call.strategy, %error, "compaction strategy failed");
    }
    result
}

/// What a strategy or command handler raised, as the user reads it: mlua's
/// error kind prefix and the Lua stack trace say nothing the message does not.
pub(super) fn raised_message(error: &mlua::Error) -> String {
    let message = strip_traceback(error);
    let message = message
        .strip_prefix(RUNTIME_ERROR_PREFIX)
        .unwrap_or(&message);
    message
        .split_once(LUA_TRACEBACK_MARKER)
        .map_or(message, |(message, _)| message)
        .to_owned()
}

fn pre_tool_verdict(answer: Option<PreToolAnswer>) -> Result<PreToolVerdict, String> {
    match answer {
        None => Ok(PreToolVerdict::Run),
        Some(PreToolAnswer::Reject(text)) => Ok(PreToolVerdict::Reject(text)),
        Some(PreToolAnswer::Abort(reason)) => Ok(PreToolVerdict::Abort(reason)),
        Some(PreToolAnswer::Input(LuaJson(input @ Value::Object(_)))) => {
            Ok(PreToolVerdict::Replace(input))
        }
        Some(PreToolAnswer::Input(_)) => Err(HOOK_INPUT_ERR.to_owned()),
    }
}
