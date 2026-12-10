//! `makima.agent` exposes subagent primitives to Lua plugins. Policy (retries,
//! validation, concurrency) lives in the task plugin, not here.

use makima_providers::PreparedProvider;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod activation;
mod actor;
mod handles;
mod reactivation;
mod relay;
mod spawn;
mod structured_output;

use self::activation::{InvocationGuard, ensure_agent_resident};
pub(crate) use self::activation::{reactivate_agent, wake_restored_children};
use self::actor::{LuaActorBackend, LuaActorState, RestoredSession, SessionBlueprint};
use self::relay::{LiveCallbacks, dispatch_racing_live, relay_session_events_scoped};
use self::spawn::build_fork;
use self::spawn::{
    ChildSettings, SessionOptions, SessionTools, agent_params, build_session, definition_name,
    validate_required_output_mode,
};

pub(crate) use handles::{
    AGENT_DOCS, COMPACTION_DOCS, LuaAgent, LuaAgentRef, REF_DOCS, SUBSCRIPTION_DOCS, TURN_DOCS,
    compaction_arguments, current, focused_agent_ref, lookup_agent, origin_json, result_json,
    selection_json,
};
use handles::{
    compaction_guard, get__doc, get__register, list__doc, list__register, root__doc,
    root__register, spawn__doc, spawn__register,
};

use makima_agent::agent::tool_dispatch;
use makima_agent::config_change::{ConfigChangeError, prepare_model, unresolved_model};
use makima_agent::headless::default_model_preparer;
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::template::env_vars_for;
use makima_agent::tools::interpreter_bridge;
use makima_agent::tools::registry::ToolRegistry;
use makima_agent::tools::{
    Deadline, DescriptionContext, PermissionScopes, ToolAudience, ToolContext, ToolFilter,
    ToolLive, ToolOutputMode,
};
use makima_agent::{AgentActorHandle, AgentEvent, AgentId, AgentRef, Envelope, Post, SubagentInfo};
use makima_config::ToolKey;
use makima_lua_macro::{lua_fn, lua_table};
use makima_providers::model::ModelTier;
use makima_providers::provider;
use makima_providers::{Model, ModelError, ModelId};
use mlua::{Function, Lua, LuaSerdeExt, Result as LuaResult, Table, Value as LuaValue};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use tracing::info;

use crate::agent_errors::AgentApiError;
use crate::api::tool::audiences_to_lua;
use crate::api::util::convert::{json_to_lua, lua_to_json, lua_tool_result};
use crate::api::util::ctx::{AgentContext, LuaCtx};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::api::util::selection::{ModelAddress, model_id_from_lua};
use crate::orchestration::{OrchestrationServices, TrustedContext};
use crate::runtime::{TaskHandle, lock_cell};

const RECORDED_INSTRUCTIONS_UNAVAILABLE: &str =
    "recorded instructions are unavailable for this invocation";
const MANAGED_POLICY_MISSING_ERR: &str = "managed agent turn is missing its admitted configuration";
const COMPACT_PARAMS_MISSING_ERR: &str = "compaction requires initialized agent parameters";
const COMPACT_CONFIG_MISSING_ERR: &str =
    "compaction was admitted without an effective agent configuration";
const INVALID_SHOW_OPTION: &str = "show must be a boolean or string";
const OUTPUT_MODE_ERR: &str = "output_mode must be 'full' or 'compact'";
const UNNAMED_AGENT_LABEL: &str = "agent";
const LOCAL_TOOLS_NOT_RESTORABLE: &str = "agent uses plugin-local tools";
const SYSTEM_OPTION_SHAPE: &str = "system must be a string or { replace = string }";
const SPAWN_OPTIONS: &[&str] = &[
    "audience",
    "auto_deliver",
    "compaction",
    "inherit_provider",
    "local_tools",
    "mcp",
    "messages",
    "model",
    "name",
    "output_schema",
    "show",
    "silent",
    "system",
    "temporary",
    "tools",
];

pub type SessionProviderPreparer =
    Arc<dyn Fn(Model) -> Result<(Model, Arc<dyn provider::Provider>), String> + Send + Sync>;

/// Resolve a child's model and provider, optionally reusing the parent's provider.
async fn build_session_provider(
    model: Option<&ModelId>,
    inherit_provider: bool,
    agent_ctx: &AgentContext,
    prepare: Option<SessionProviderPreparer>,
) -> Result<(Model, Arc<dyn provider::Provider>), String> {
    let Some(model) = model.filter(|_| !inherit_provider) else {
        return Ok((
            Model::clone(&agent_ctx.model),
            Arc::clone(&agent_ctx.provider),
        ));
    };
    let preparer = session_model_preparer(agent_ctx, prepare);
    let prepared = prepare_model(model, &agent_ctx.model_policy, &preparer)
        .await
        .map_err(|error| error.to_string())?;
    Ok((prepared.model, prepared.provider))
}

fn session_model_preparer(
    agent_ctx: &AgentContext,
    prepare: Option<SessionProviderPreparer>,
) -> ModelPreparer {
    let providers = Arc::clone(&agent_ctx.providers);
    match prepare {
        Some(prepare) => Arc::new(move |id| {
            let prepared = providers
                .model(&id)
                .map_err(unresolved_model)
                .and_then(|model| {
                    prepare(model)
                        .map(|(model, provider)| PreparedProvider { model, provider })
                        .map_err(|error| ConfigChangeError::ModelPreparation(error.into()))
                });
            Box::pin(async move { prepared })
        }),
        None => default_model_preparer(providers),
    }
}

fn resolve_model_from_ctx(ctx: &AgentContext, tier: Option<ModelTier>) -> Result<Model, String> {
    let Some(requested) = tier else {
        return Ok(Model::clone(&ctx.model));
    };
    let effective = requested.capped_at(ctx.model.tier);
    if effective == ctx.model.tier {
        return Ok(Model::clone(&ctx.model));
    }
    let slug = &ctx.model.id.provider;
    ctx.providers
        .id_for_tier(slug, effective)
        .or_else(|| ctx.providers.id_for_tier_any(effective))
        .filter(|id| ctx.model_policy.allows(id))
        .and_then(|id| ctx.providers.model(&id).ok())
        .map(Ok)
        .unwrap_or_else(|| {
            ctx.providers
                .model_for_tier(slug, effective, &ctx.model_policy)
                .map_err(|e| e.to_string())
        })
}

fn allowed_model(ctx: &AgentContext, model: &ModelId) -> Result<Model, ModelError> {
    if !ctx.model_policy.allows(model) {
        return Err(ModelError::NotAllowed(model.clone()));
    }
    ctx.providers.model(model)
}

/// `makima.agent.resolve_model` options.
#[derive(Deserialize, Default)]
struct ResolveModelOptions {
    #[serde(default)]
    tier: Option<ModelTier>,
    #[serde(default)]
    model: Option<ModelAddress>,
}

fn dispatch_ctx<'a>(lua: &Lua, ctx: &'a LuaCtx, method: &str) -> Result<&'a AgentContext, String> {
    ctx.validate_origin(lua)?;
    ctx.agent()
        .ok_or_else(|| ctx.cap_err(&format!("makima.agent.{method}")))
}

/// Runtime resolution touches no actor state, so a trusted invocation may
/// resolve against its pinned target's template where dispatch would not.
fn resolve_ctx<'a>(lua: &Lua, ctx: &'a LuaCtx) -> Result<&'a AgentContext, String> {
    ctx.validate_origin(lua)?;
    ctx.model_context()
        .ok_or_else(|| ctx.cap_err("makima.agent.resolve_model"))
}

/// Look up the model that the current agent is using, or pick a cheaper one.
/// You might want a cheaper model for simple subtasks (summaries, classification)
/// without hard-coding a model name.
///
/// The returned table is the model, as `makima.model.info` describes it.
///
/// @param ctx LuaCtx Agent context.
/// @param opts table? Optional fields:
///   `tier` (string?) - target tier, one of `"weak"`, `"medium"`, `"strong"`.
///     Clamped to the parent tier so you cannot escalate.
///   `model` (table|string?) - an exact model: any table carrying `provider`
///     and `id`, or its `"provider/model-id"` text. Takes precedence over `tier`.
/// @return (table?, string?) The model on success, or `(nil, err)` on failure.
/// @example
/// local model, err = makima.agent.resolve_model(ctx, { tier = "weak" })
/// if err then error(err) end
/// print(model.provider, model.id, model.tier)
#[lua_fn]
async fn resolve_model(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
    opts: Option<LuaValue>,
) -> LuaResult<Pair<LuaValue>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(resolve_ctx(&lua, &ctx));
    let opts: ResolveModelOptions = match opts {
        Some(opts) => try_pair!(lua.from_value(opts).map_err(|error| error.to_string())),
        None => ResolveModelOptions::default(),
    };
    let model = match opts.model {
        Some(model) => try_pair!(allowed_model(agent, &try_pair!(model.into_id()))),
        None => try_pair!(resolve_model_from_ctx(agent, opts.tier)),
    };
    Ok((Some(crate::api::model::model_value(&lua, &model)?), None))
}

/// Build a system prompt from a built-in template. Environment variables like
/// `{cwd}` are substituted automatically. Use this when you need a ready-made
/// prompt for a subagent session.
///
/// @param ctx LuaCtx Agent context.
/// @param opts table Required fields:
///   `prompt_id` (string) - one of `"research"`, `"general"`, `"system"`.
/// Optional fields:
///   `instructions` (string|boolean?) - extra text appended to the prompt.
///     `true` uses the invoking turn's recorded instructions.
///     `false` or nil omits them.
/// @return (string?, string?) The assembled prompt string, or `(nil, err)` on failure.
/// @example
/// local prompt, err = makima.agent.system_prompt(ctx, {
///   prompt_id = "research",
///   instructions = true,
/// })
/// if err then error(err) end
#[lua_fn]
async fn system_prompt(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
    opts: Table,
) -> LuaResult<Pair<String>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "system_prompt"));
    let root_context = agent.root_context.clone();
    let slots = root_context.as_ref().map_or_else(
        || Arc::clone(&agent.prompt_slots),
        |context| Arc::clone(&context.slots),
    );
    let vars = env_vars_for(&agent.cwd);
    let invocation = try_pair!(InvocationGuard::capture(&lua));
    drop(ctx);
    let prompt_id_str: String = opts.get("prompt_id")?;
    let prompt_id = match prompt_id_str.as_str() {
        "research" => makima_agent::prompt::PromptId::Research,
        "general" => makima_agent::prompt::PromptId::General,
        "system" => makima_agent::prompt::PromptId::System,
        other => return Ok(err_pair(format!("unknown prompt_id: {other}"))),
    };

    let instructions_val: LuaValue = opts.get("instructions")?;
    let instructions = match instructions_val {
        LuaValue::Boolean(true) => try_pair!(
            root_context
                .as_ref()
                .map(|context| context.instructions.text.clone())
                .ok_or(RECORDED_INSTRUCTIONS_UNAVAILABLE)
        ),
        LuaValue::Boolean(false) | LuaValue::Nil => String::new(),
        LuaValue::String(s) => s.to_str()?.to_owned(),
        _ => return Err(mlua::Error::runtime("instructions must be bool or string")),
    };

    try_pair!(invocation.validate(&lua));
    let assembled = makima_agent::prompt::assemble(prompt_id, &slots, &instructions);
    Ok((Some(vars.apply(&assembled).into_owned()), None))
}

/// Get the list of tool definitions for a given audience. Pass the result
/// straight into `makima.agent.spawn()` or use it to inspect what tools are
/// available.
///
/// @param ctx LuaCtx Agent context.
/// @param opts table Required fields:
///   `audience` (string) - tool audience filter, e.g. `"general"`, `"subagent"`,
///     `"general_sub"`.
/// Optional fields:
///   `only` (string[]?) - include only these tool names.
///   `except` (string[]?) - exclude these tool names.
///   `workflow` (boolean?) - use workflow-mode descriptions. Default: `false`.
///   `model` (table|string?) - evaluate capability exclusions against this
///     model: any table carrying `provider` and `id`, or its text.
/// @return (table?, string?) Array of tool definition tables, or `(nil, err)` on failure.
/// @example
/// local defs, err = makima.agent.tools(ctx, {
///   audience = "general_sub",
///   except = { "bash", "write" },
/// })
/// if err then error(err) end
/// print(#defs .. " tools available")
#[lua_fn]
async fn tools(lua: Lua, ctx: mlua::UserDataRef<LuaCtx>, opts: Table) -> LuaResult<Pair<LuaValue>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "tools"));
    let audience_str: String = opts.get("audience")?;
    let audience = try_pair!(
        ToolAudience::parse_name(&audience_str)
            .ok_or_else(|| format!("unknown audience: {audience_str}"))
    );

    let only: Option<Vec<String>> = opts.get("only")?;
    let except: Option<Vec<String>> = opts.get("except")?;
    let workflow: bool = opts.get::<Option<bool>>("workflow")?.unwrap_or(false);
    let model: LuaValue = opts.get("model")?;
    let mcp_enabled: bool = opts.get::<Option<bool>>("mcp")?.unwrap_or(true);

    let parsed = (!model.is_nil())
        .then(|| model_id_from_lua(&lua, model).ok())
        .flatten()
        .and_then(|model| allowed_model(agent, &model).ok());
    let model = parsed.as_ref().unwrap_or(&agent.model);

    let base = match (only, except) {
        (Some(o), _) => ToolFilter::Only(o),
        (_, Some(e)) => ToolFilter::AllExcept(e),
        _ => ToolFilter::All,
    };
    let disabled: Vec<&str> = agent
        .config
        .disabled_tools
        .iter()
        .map(String::as_str)
        .collect();
    let filter = base
        .excluding(&disabled)
        .excluding(makima_agent::tools::capability_exclusions(model));

    let vars = env_vars_for(&agent.cwd);
    let ctx_desc = DescriptionContext {
        filter: &filter,
        audience,
        workflow,
        mcp: mcp_enabled && agent.mcp.is_some(),
    };
    // Base definitions only: the session injects MCP definitions per
    // request, so baking them into a tools array would freeze the catalog.
    let defs = ToolRegistry::global().definitions(&vars, &ctx_desc, model.supports_tool_examples());

    Ok((Some(json_to_lua(&lua, &defs)?), None))
}

/// Every tool name this context can dispatch: registry tools, MCP tools
/// (deferred ones included), host tools (ACP client tools, a subagent's
/// `structured_output`) and `tool_search`. Reach for it when you expose tools
/// inside a sandbox and need the names to bind. `makima.api.get_tools()` covers
/// the registry alone and has no view of the session.
///
/// The list already accounts for this session's audience, the config's
/// `disabled_tools` and the model's capabilities. Read `audiences` to layer
/// your own policy on top. A sandbox wants `interpreter`.
///
/// Each name shows up once, described by the tool a call would really reach, so
/// a host tool that shadows a registry name reports its own audience rather
/// than the shadowed one's.
///
/// @param ctx LuaCtx Agent context.
/// @return (table?, string?) Array of `{ name, alias?, source, audiences, schema? }`,
///   or `(nil, err)` on failure. `source` is one of `"native"`, `"local"`,
///   `"mcp"`. `alias` is a safe identifier to bind, set only when `name` is not
///   one (say `srv__get-docs`). Dispatch `name` in every case. `schema` comes
///   with registry tools only.
/// @example
/// local tools, err = makima.agent.callable_tools(ctx)
/// if err then error(err) end
/// for _, t in ipairs(tools) do
///   print(t.source, t.alias or t.name)
/// end
#[lua_fn]
async fn callable_tools(lua: Lua, ctx: mlua::UserDataRef<LuaCtx>) -> LuaResult<Pair<Table>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "callable_tools"));
    let out = lua.create_table()?;
    for (i, tool) in tool_dispatch::callable(&agent.to_tool_context())
        .into_iter()
        .enumerate()
    {
        let t = lua.create_table()?;
        t.set("name", tool.name)?;
        if let Some(alias) = tool.alias {
            t.set("alias", alias)?;
        }
        t.set("source", tool.source)?;
        t.set("audiences", audiences_to_lua(&lua, tool.audience)?)?;
        if let Some(schema) = tool.schema {
            t.set("schema", json_to_lua(&lua, &schema)?)?;
        }
        out.set(i + 1, t)?;
    }
    Ok((Some(out), None))
}

/// Run a tool by name and wait for the result. This is how you call built-in
/// tools (like `read`, `bash`, `glob`) from Lua without going through the LLM.
///
/// Live events (streaming output, annotations, cumulative usage) are delivered
/// through optional callbacks while the tool runs.
///
/// @param ctx LuaCtx Agent context.
/// @param name string Tool name, e.g. `"bash"`, `"read"`.
/// @param input table|any Tool input (JSON-serializable). Must match the tool's `input_schema`.
/// @param opts table? Optional fields:
///   `timeout` (integer?) - deadline in seconds.
///   `output_mode` (string?) - "full" (default) returns complete text.
///     "compact" applies model output limits and automatic RTK rewriting.
///     Hooks receive the mode in both cases so presentation filters can skip
///     full results. Permissions and redaction still apply in both modes.
///   `on_live_buf` (function?) - called with a `BufHandle` for each live buffer
///     the tool publishes. Must not yield.
///   `on_annotation` (function?) - called with an annotation string for each
///     annotation event. Must not yield.
///   `on_usage` (function?) - called with a formatted cumulative token usage
///     string. Must not yield.
/// @return (string?, string?, any) Tool output text, or `(nil, err)` on
///   failure. The third value is the tool's `state` (see `register_tool`),
///   for callers that hand it back to the tool's `restore` later.
/// @example
/// local out, err = makima.agent.call_tool(ctx, "bash", {
///   command = "ls -la",
///   timeout = 10,
/// })
/// if err then error(err) end
/// print(out)
#[lua_fn]
async fn call_tool(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
    name: String,
    input: LuaValue,
    opts: Option<Table>,
) -> LuaResult<(Option<String>, Option<String>, LuaValue)> {
    compaction_guard(&ctx, None)?;
    if let Err(error) = ctx.validate_origin(&lua) {
        return Ok((None, Some(error), LuaValue::Nil));
    }
    let invocation = match InvocationGuard::capture(&lua) {
        Ok(invocation) => invocation,
        Err(error) => return Ok((None, Some(error), LuaValue::Nil)),
    };
    let input_json = lua_to_json(&lua, &input)?;
    let agent = match dispatch_ctx(&lua, &ctx, "call_tool") {
        Ok(a) => a,
        Err(e) => return Ok((None, Some(e.to_string()), LuaValue::Nil)),
    };
    let mut tctx = agent.to_tool_context();
    tctx.output_mode = ToolOutputMode::Full;
    let (mut on_buf, mut on_ann, mut on_usage, mut rx) = (None, None, None, None);
    if let Some(o) = opts {
        if let Some(mode) = o.get::<Option<String>>("output_mode")? {
            let Some(mode) = ToolOutputMode::parse(&mode) else {
                return Ok((None, Some(OUTPUT_MODE_ERR.to_owned()), LuaValue::Nil));
            };
            tctx.output_mode = mode;
        }
        if let Some(secs) = o.get::<Option<u64>>("timeout")? {
            tctx.deadline = tctx
                .deadline
                .min(&Deadline::after(Duration::from_secs(secs)));
        }
        on_buf = o.get::<Option<Function>>("on_live_buf")?;
        on_ann = o.get::<Option<Function>>("on_annotation")?;
        on_usage = o.get::<Option<Function>>("on_usage")?;
        if on_buf.is_some() || on_ann.is_some() || on_usage.is_some() {
            let (tx, r) = flume::unbounded();
            tctx.live_sink = Some(tx);
            rx = Some(r);
        }
    }
    drop(ctx);
    if let Err(e) = tctx.deadline.check() {
        return Ok((None, Some(e.to_string()), LuaValue::Nil));
    }
    let cbs = LiveCallbacks {
        tool: &name,
        authority: Some((&lua, &invocation)),
        on_buf,
        on_ann,
        on_usage,
    };
    let done = dispatch_racing_live(&tctx, &name, &input_json, rx, &cbs).await;
    if let Err(error) = invocation.validate(&lua) {
        return Ok((None, Some(error), LuaValue::Nil));
    }
    // Same fallback the UI applies on tool completion, so a batch child's
    // header carries the annotation its standalone run would get.
    let annotation = done
        .annotation
        .clone()
        .or_else(|| (!done.is_error).then(|| done.output.annotation()).flatten());
    if let Some(a) = annotation {
        cbs.deliver(ToolLive::Annotation(a)).await;
    }
    let state = match done.output.state() {
        Some(v) => json_to_lua(&lua, v)?,
        None => LuaValue::Nil,
    };
    match interpreter_bridge::flatten(&done) {
        Ok(text) => Ok((Some(text), None, state)),
        Err(err) => Ok((None, Some(err), state)),
    }
}

/// Run the normal interactive permission prompt for a tool call, without
/// dispatching the tool. This is how a plugin escalates a classifier deny or
/// failure to the same allow/deny/remember choices a user would see with
/// automode off.
/// Allow and deny rules apply exactly as they do for a plain tool call.
///
/// @param ctx LuaCtx Agent context.
/// @param opts table Required fields:
///   `tool` (string) - tool key to prompt for, e.g. `"bash"`.
///   `scopes` (string[]) - permission scopes to prompt for.
/// Optional fields:
///   `force_prompt` (boolean?) - prompt even for scopes an allow rule claims.
/// @return (boolean?, string?) `true` when the call is allowed, or
///   `(nil, err)` with the permission-denied message when denied.
/// @example
/// local ok, err = makima.agent.permission_prompt(ctx, {
///   tool = "bash",
///   scopes = { "echo hello" },
///   force_prompt = false,
/// })
/// if not ok then return { llm_output = err, is_error = true } end
#[lua_fn]
async fn permission_prompt(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
    opts: Table,
) -> LuaResult<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "permission_prompt"));
    let invocation = try_pair!(InvocationGuard::capture(&lua));
    let tool: String = opts.get("tool")?;
    if tool.is_empty() || tool.contains('.') {
        return Err(mlua::Error::runtime(format!(
            "permission_prompt: tool must be a native tool name, got {tool:?}"
        )));
    }
    let scopes: Vec<String> = opts.get("scopes")?;
    let deny_scopes: Vec<String> = opts.get::<Option<_>>("deny_scopes")?.unwrap_or_default();
    let force_prompt: bool = opts.get::<Option<bool>>("force_prompt")?.unwrap_or(false);
    // Clone the ToolContext and drop the ctx borrow before awaiting: the
    // prompt wait must not hold the LuaCtx userdata's shared lock, or a
    // cancel hook firing meanwhile would deadlock on `ctx:finish`. A plain
    // clone (not `to_tool_context`, which clears it) keeps `tool_use_id` so
    // the TUI/ACP binds the prompt to the outer tool call.
    let tctx: ToolContext = (**agent).clone();
    drop(ctx);
    let tool_key = ToolKey::native(&tool);
    let perm_scopes = PermissionScopes {
        scopes,
        deny_scopes,
        force_prompt,
        ignore_command_head_case: crate::api::env::uses_native_windows_shell(&lua, &tool),
    };
    // The task's own deadline holds `ctx:set_deadline` on top of the call's.
    let deadline = lua
        .app_data_ref::<TaskHandle>()
        .map_or_else(Deadline::default, |task| {
            lock_cell(&task).deadline.borrow().clone()
        })
        .min(&tctx.deadline);
    let result = deadline
        .paused_while(tctx.permissions.enforce(
            &tool_key,
            &perm_scopes,
            &tctx.event_tx,
            tctx.answer_scope(),
            tctx.tool_use_id.as_deref().unwrap_or(""),
            &tctx.cancel,
            tctx.restrict_write_to().as_deref(),
        ))
        .await;
    try_pair!(invocation.validate(&lua));
    match result {
        Ok(()) => Ok((Some(true), None)),
        Err(e) => Ok((None, Some(e.to_string()))),
    }
}

fn request_tools_json(lua: &Lua, value: &LuaValue) -> LuaResult<JsonValue> {
    if let LuaValue::Table(table) = value
        && table.is_empty()
    {
        return Ok(JsonValue::Array(Vec::new()));
    }
    let definitions = lua_to_json(lua, value)?;
    if !definitions.is_array() {
        return Err(mlua::Error::runtime("tools must be an array"));
    }
    Ok(definitions)
}

/// Puts {post} in the chat of {target}. A Lua child shares its parent's event
/// stream, so its posts carry its identity to land in its own chat.
pub(crate) fn send_post(lua: &Lua, target: &TrustedContext, post: Post) -> Result<(), String> {
    let agent = target.target.id();
    let journal = target.target.manager().journal();
    let (sender, subagent) = if let Some(state) = handles::session_state(lua, agent) {
        if state.silent {
            return Err(AgentApiError::PostTargetSilent.into());
        }
        let subagent = state
            .subagent_info
            .get()
            .ok_or(AgentApiError::PostTargetNotStarted)?;
        (state.parent_event_tx.clone(), Some(subagent.clone()))
    } else {
        let record = journal.agent(agent);
        if record
            .as_ref()
            .is_some_and(|record| record.spec.as_ref().is_some_and(|spec| spec.silent))
        {
            return Err(AgentApiError::PostTargetSilent.into());
        }
        let subagent = record
            .filter(|record| record.parent.is_some())
            .map(|record| SubagentInfo {
                agent_id: record.id,
                parent_agent_id: record.parent,
                parent_tool_use_id: record.transcript_key,
                name: record.label.unwrap_or_else(|| record.id.to_string()),
                prompt: None,
                model: None,
                opts: None,
                cancel: None,
            });
        (target.template.event_tx.clone(), subagent)
    };
    journal.record_post(agent, post.clone());
    sender
        .send_envelope(Envelope {
            event: AgentEvent::Post(post),
            subagent,
            identity: sender.identity(),
        })
        .map_err(|error| error.to_string())
}

lua_table! {
    /// Subagent primitives for plugins that need to talk to an LLM.
    ///
    /// This module gives you the building blocks: resolve which model to use,
    /// build a system prompt, list available tools, call a tool directly, or
    /// spawn an agent with its own conversation history.
    ///
    /// Policy like retries, validation, and concurrency lives in the calling
    /// plugin, not here.
    ///
    /// ```lua
    /// local tools = makima.agent.tools(ctx, { audience = "general_sub" })
    /// local agent = assert(makima.agent.spawn(ctx, {
    ///   system = "You are a helpful assistant.",
    ///   tools = tools,
    /// }))
    /// local r = assert(assert(agent:send(ctx, "Hello!", { when = "idle" })):wait(ctx))
    /// print(r.text)
    /// agent:close(ctx)
    /// ```
    "makima.agent" => pub(crate) fn create_agent_table(), DOCS [
        resolve_model, system_prompt, tools, callable_tools, call_tool, permission_prompt,
        root, list, get, spawn,
    ]
}

pub(crate) fn detach_all_agents(lua: &Lua) {
    handles::detach_all_agents(lua);
}

pub(crate) fn close_plugin_agents(lua: &Lua, plugin: &str) {
    handles::close_plugin_agents(lua, plugin);
}

struct LuaSession {
    agent_id: AgentId,
    actor: Arc<AgentActorHandle>,
    state: Arc<LuaActorState>,
    agent: AgentRef,
    incarnation: AgentIncarnation,
    services: Option<Arc<dyn OrchestrationServices>>,
}

impl LuaSession {
    fn close_controlled(&self) {
        if self
            .agent
            .manager()
            .close_incarnation(&self.incarnation)
            .is_err()
        {
            return;
        }
        self.state.notify_closed_ordered();
    }
}

impl Drop for LuaSession {
    fn drop(&mut self) {
        self.state.detached.store(true, Ordering::Release);
        if let Some(services) = &self.services {
            services.unregister_child_target(&self.agent, &self.actor.identity());
        }
        if let Err(error) = self.agent.manager().detach_incarnation(&self.incarnation) {
            tracing::debug!(agent_id = %self.agent_id, %error, "dropped agent session was already detached");
        }
        let snapshot = self.actor.snapshot();
        info!(
            name = %self.state.name,
            agent_id = %self.agent_id,
            duration_ms = self.state.start.elapsed().as_millis() as u64,
            input_tokens = snapshot.cumulative_usage.total_input(),
            output_tokens = snapshot.cumulative_usage.output,
            "subagent session dropped",
        );
    }
}

/// Weak Lua ref avoids a reference cycle when the session is stored in userdata.
fn call_local_tool(
    weak: &mlua::WeakLua,
    f: &Function,
    input: &JsonValue,
    commit: Option<&Arc<Mutex<Option<JsonValue>>>>,
    capture_input: bool,
) -> Result<String, String> {
    let lua = weak.try_upgrade().ok_or("Lua runtime shut down")?;
    let arg = json_to_lua(&lua, input).map_err(|e| e.to_string())?;
    let values = f.call::<mlua::MultiValue>(arg);
    let result = lua_tool_result(values.map_err(|e| e.to_string())?);
    if result.is_ok()
        && capture_input
        && let Some(commit) = commit
    {
        *commit.lock().unwrap() = Some(input.clone());
    }
    result
}

#[cfg(test)]
mod tests;
