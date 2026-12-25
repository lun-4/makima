//! `makima.agent` exposes subagent primitives to Lua plugins. Policy (retries,
//! validation, concurrency) lives in the task plugin, not here.

use futures_lite::future::or;
use makima_providers::PreparedProvider;
use smol::Timer;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
use makima_agent::template::{IDENTITY_NAME_VAR, env_vars_for};
use makima_agent::tools::interpreter_bridge;
use makima_agent::tools::registry::ToolRegistry;
use makima_agent::tools::{
    Deadline, DescriptionContext, PermissionScopes, ToolAudience, ToolContext, ToolFilter,
    ToolLive, ToolOutputMode,
};
use makima_agent::{AgentActorHandle, AgentEvent, AgentId, AgentRef, Envelope, Post, SubagentInfo};
use makima_config::ToolKey;
use makima_domain::ModelPolicy;
use makima_domain::id::SessionRef;
use makima_lua_macro::{lua_fn, lua_table};
use makima_providers::model::ModelTier;
use makima_providers::provider;
use makima_providers::{Model, ModelError, ModelId, ProviderRegistry};
use mlua::{FromLua, Function, Lua, Result as LuaResult, Value as LuaValue};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use tracing::info;

use crate::agent_errors::AgentApiError;
use crate::api::tool::ToolAudiences;
use crate::api::top::warn_session;
use crate::api::util::convert::{json_to_lua, lua_to_json, lua_tool_result};
use crate::api::util::ctx::{AgentContext, LuaCtx};
use crate::api::util::lua_serde::{
    LuaJson, error_text, from_lua, from_lua_data, into_lua_serde, table_expected, to_lua,
};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::api::util::selection::ModelAddress;
use crate::orchestration::{OrchestrationServices, TrustedContext};
use crate::runtime::{TaskHandle, lock_cell};

/// How long a subagent's tier waits for the auth checks that decide it.
const TIER_CHECK_BOUND: Duration = Duration::from_secs(5);
const TIER_NOTICE_KEY: &str = "model_tier";
const RECORDED_INSTRUCTIONS_UNAVAILABLE: &str =
    "recorded instructions are unavailable for this invocation";
const MANAGED_POLICY_MISSING_ERR: &str = "managed agent turn is missing its admitted configuration";
const COMPACT_PARAMS_MISSING_ERR: &str = "compaction requires initialized agent parameters";
const COMPACT_CONFIG_MISSING_ERR: &str =
    "compaction was admitted without an effective agent configuration";
const OUTPUT_MODE_ERR: &str = "output_mode must be 'full' or 'compact'";
const UNNAMED_AGENT_LABEL: &str = "agent";
const LOCAL_TOOLS_NOT_RESTORABLE: &str = "agent uses plugin-local tools";
const TOOLS_NOT_ARRAY: &str = "tools must be an array";
const CALL_TOOL_OPTS_TYPE: &str = "call_tool options";
const ON_LIVE_BUF_KEY: &str = "on_live_buf";
const ON_ANNOTATION_KEY: &str = "on_annotation";
const ON_USAGE_KEY: &str = "on_usage";

#[derive(Deserialize)]
struct SystemPromptOpts {
    prompt_id: String,
    instructions: Option<Instructions>,
}

/// `true` takes the invoking turn's recorded instructions, `false` omits them.
#[derive(Deserialize)]
#[serde(untagged, expecting = "instructions must be bool or string")]
enum Instructions {
    Recorded(bool),
    Text(String),
}

#[derive(Deserialize)]
struct ToolsOpts {
    audience: String,
    only: Option<Vec<String>>,
    except: Option<Vec<String>>,
    #[serde(default)]
    workflow: bool,
    model: Option<ModelAddress>,
    mcp: Option<bool>,
}

/// One entry of `makima.agent.callable_tools`.
#[derive(Serialize)]
struct CallableTool {
    name: String,
    alias: Option<String>,
    source: &'static str,
    audiences: ToolAudiences,
    schema: Option<LuaJson>,
}

#[derive(Deserialize)]
struct CallToolFields {
    timeout: Option<u64>,
    output_mode: Option<String>,
}

/// `makima.agent.call_tool` options; the live callbacks are read by hand.
#[derive(Default)]
struct CallToolOpts {
    timeout: Option<u64>,
    output_mode: Option<String>,
    on_live_buf: Option<Function>,
    on_annotation: Option<Function>,
    on_usage: Option<Function>,
}

impl FromLua for CallToolOpts {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(opts) = &value else {
            return Err(table_expected(&value, CALL_TOOL_OPTS_TYPE));
        };
        let on_live_buf = opts.get(ON_LIVE_BUF_KEY)?;
        let on_annotation = opts.get(ON_ANNOTATION_KEY)?;
        let on_usage = opts.get(ON_USAGE_KEY)?;
        let CallToolFields {
            timeout,
            output_mode,
        } = from_lua_data(value)?;
        Ok(Self {
            timeout,
            output_mode,
            on_live_buf,
            on_annotation,
            on_usage,
        })
    }
}

#[derive(Deserialize)]
struct PermissionPromptOpts {
    tool: String,
    scopes: Vec<String>,
    #[serde(default)]
    deny_scopes: Vec<String>,
    #[serde(default)]
    force_prompt: bool,
}

into_lua_serde!(CallableTool);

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

/// The model for {tier}, or for the next tier that has one, but never above
/// {own}, the agent's model, which is the last resort. The second value tells
/// the user why the model is not the one that comes first.
async fn model_for_tier(
    providers: &ProviderRegistry,
    policy: &ModelPolicy,
    own: &Model,
    tier: ModelTier,
) -> (Model, Option<String>) {
    let deadline = Instant::now() + TIER_CHECK_BOUND;
    // The user may have assigned it in another tab or thread.
    let refresh = async {
        providers.tiers().refresh().await;
    };
    or(refresh, async {
        Timer::at(deadline).await;
    })
    .await;
    let mut passed_over = Vec::new();
    let mut found = None;
    for step in tier.up_to(own.tier) {
        let search = providers
            .search_tier(&own.id.provider, step, policy, deadline)
            .await;
        found = search.model;
        for reason in search.passed_over {
            if !passed_over.contains(&reason) {
                passed_over.push(reason);
            }
        }
        if found.is_some() {
            break;
        }
    }
    let model = found
        .and_then(|id| providers.model(&id).ok())
        .unwrap_or_else(|| own.clone());
    let passed_over = passed_over.join("; ");
    if tier < own.tier && model.tier != tier {
        info!(%tier, model = %model.id, used = %model.tier, passed_over, "no model for the tier");
    }
    let notice = (!passed_over.is_empty())
        .then(|| format!("Using {} for the {tier} tier: {passed_over}", model.id));
    (model, notice)
}

fn allowed_model(ctx: &AgentContext, model: &ModelId) -> Result<Model, ModelError> {
    let resolved = ctx.providers.model(model)?;
    if !resolved.allowed_by(&ctx.model_policy) {
        return Err(ModelError::NotAllowed(model.clone()));
    }
    Ok(resolved)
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
///     Clamped to the parent tier so you cannot escalate. The model the user
///     assigned to the tier is tried first, then the agent's own provider,
///     then the other providers you are logged in to. When none has the tier, the
///     next one up is tried, and at last you get the agent's own model. The
///     user gets a notice when an assigned model, or a provider whose login
///     check failed, had to be passed over.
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
        Some(opts) => try_pair!(from_lua(opts).map_err(|error| error_text(&error))),
        None => ResolveModelOptions::default(),
    };
    if let Some(model) = opts.model {
        let model = try_pair!(allowed_model(agent, &model.0));
        return Ok((Some(to_lua(&lua, &model)?), None));
    }
    let own = Arc::clone(&agent.model);
    let Some(tier) = opts.tier else {
        return Ok((Some(to_lua(&lua, &*own)?), None));
    };
    let (providers, policy) = (
        Arc::clone(&agent.providers),
        Arc::clone(&agent.model_policy),
    );
    let session = agent.session_id.as_ref().map(SessionRef::id);
    drop(ctx);
    let (model, notice) = model_for_tier(&providers, &policy, &own, tier).await;
    if let Some(notice) = notice {
        warn_session(&lua, session, TIER_NOTICE_KEY, notice);
    }
    Ok((Some(to_lua(&lua, &model)?), None))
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
    opts: LuaValue,
) -> LuaResult<Pair<String>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "system_prompt"));
    let root_context = agent.root_context.clone();
    let slots = root_context.as_ref().map_or_else(
        || Arc::clone(&agent.prompt_slots),
        |context| Arc::clone(&context.slots),
    );
    let vars =
        env_vars_for(&agent.cwd).with_custom(IDENTITY_NAME_VAR, agent.config.identity_name.clone());
    let invocation = try_pair!(InvocationGuard::capture(&lua));
    drop(ctx);
    let opts: SystemPromptOpts = from_lua(opts)?;
    let prompt_id = match opts.prompt_id.as_str() {
        "research" => makima_agent::prompt::PromptId::Research,
        "general" => makima_agent::prompt::PromptId::General,
        "system" => makima_agent::prompt::PromptId::System,
        other => return Ok(err_pair(format!("unknown prompt_id: {other}"))),
    };

    let instructions = match opts.instructions {
        Some(Instructions::Recorded(true)) => try_pair!(
            root_context
                .as_ref()
                .map(|context| context.instructions.text.clone())
                .ok_or(RECORDED_INSTRUCTIONS_UNAVAILABLE)
        ),
        Some(Instructions::Recorded(false)) | None => String::new(),
        Some(Instructions::Text(text)) => text,
    };

    try_pair!(invocation.validate(&lua));
    let assembled = makima_agent::prompt::assemble(prompt_id, &slots, &instructions, &vars);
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
async fn tools(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
    opts: LuaValue,
) -> LuaResult<Pair<LuaJson>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "tools"));
    let ToolsOpts {
        audience,
        only,
        except,
        workflow,
        model,
        mcp,
    } = from_lua(opts)?;
    let audience = try_pair!(
        ToolAudience::parse_name(&audience).ok_or_else(|| format!("unknown audience: {audience}"))
    );
    let mcp_enabled = mcp.unwrap_or(true);

    let parsed = model.and_then(|model| allowed_model(agent, &model.0).ok());
    let model = parsed.as_ref().unwrap_or(&agent.model);

    let base = match (only, except) {
        (Some(o), _) => ToolFilter::only(o),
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

    Ok((Some(LuaJson(defs)), None))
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
async fn callable_tools(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
) -> LuaResult<Pair<Vec<CallableTool>>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "callable_tools"));
    let tools = tool_dispatch::callable(&agent.to_tool_context())
        .into_iter()
        .map(|tool| CallableTool {
            name: tool.name,
            alias: tool.alias,
            source: tool.source,
            audiences: ToolAudiences(tool.audience),
            schema: tool.schema.map(LuaJson),
        })
        .collect();
    Ok((Some(tools), None))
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
    opts: Option<LuaValue>,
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
    let CallToolOpts {
        timeout,
        output_mode,
        on_live_buf: on_buf,
        on_annotation: on_ann,
        on_usage,
    } = opts
        .map(|opts| CallToolOpts::from_lua(opts, &lua))
        .transpose()?
        .unwrap_or_default();
    if let Some(mode) = output_mode {
        let Some(mode) = ToolOutputMode::parse(&mode) else {
            return Ok((None, Some(OUTPUT_MODE_ERR.to_owned()), LuaValue::Nil));
        };
        tctx.output_mode = mode;
    }
    if let Some(secs) = timeout {
        tctx.deadline = tctx
            .deadline
            .min(&Deadline::after(Duration::from_secs(secs)));
    }
    let mut rx = None;
    if on_buf.is_some() || on_ann.is_some() || on_usage.is_some() {
        let (tx, r) = flume::unbounded();
        tctx.live_sink = Some(tx);
        rx = Some(r);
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
    opts: LuaValue,
) -> LuaResult<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    let agent = try_pair!(dispatch_ctx(&lua, &ctx, "permission_prompt"));
    let invocation = try_pair!(InvocationGuard::capture(&lua));
    let PermissionPromptOpts {
        tool,
        scopes,
        deny_scopes,
        force_prompt,
    } = from_lua(opts)?;
    if tool.is_empty() || tool.contains('.') {
        return Err(mlua::Error::runtime(format!(
            "permission_prompt: tool must be a native tool name, got {tool:?}"
        )));
    }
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

/// A spawn's `tools`: an array of request definitions, where `{}` is empty.
fn request_tools_json(LuaJson(tools): LuaJson) -> LuaResult<JsonValue> {
    match tools {
        JsonValue::Object(map) if map.is_empty() => Ok(JsonValue::Array(Vec::new())),
        JsonValue::Array(_) => Ok(tools),
        _ => Err(mlua::Error::runtime(TOOLS_NOT_ARRAY)),
    }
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
