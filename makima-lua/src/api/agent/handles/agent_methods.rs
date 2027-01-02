use std::collections::BTreeMap;
use std::sync::Arc;

use makima_agent::actor::{ActorError, ActorLifecycle, ActorStatus, ConfigChange, ConfigPatch};
use makima_agent::agent::compaction::{
    CompactionError, CompactionReplacement, ContinueMessage, DEFAULT_REPLACE_REASON,
};
use makima_agent::config_change::prepare_selection;
use makima_agent::manager::{AgentIncarnation, RetainedTurn};
use makima_agent::session::coordinator::SessionCoordinatorHandle;
use makima_agent::session::options::{
    COMPACTION_OPTION_ID, DISABLED_VALUE, ENABLED_VALUE, FAST_OPTION_ID, MODEL_OPTION_ID,
    SessionOptionError, THINKING_OPTION_ID, WORKFLOW_OPTION_ID,
};
use makima_agent::tools::ToolRegistry;
use makima_agent::{
    AgentInput, AgentManagerHandle, AgentRef, CurrentManagedTurn, GraphLifecycle, ManagerError,
    SubmitError, SubmitOptions, SubmitWhen, TranscriptRequest, TurnAdmissionOptions, TurnId,
    TurnOrigin, TurnProvenance, remove_orphaned_tool_results,
};
use makima_lua_macro::{lua_class, lua_fn};
use makima_providers::{
    ContentBlock, ImageSource, ModelReport, ModelSelection, ModelSettings, ProviderRegistry,
};
use makima_storage::checkpoint::CheckpointPublication;
use mlua::{AnyUserData, Function, IntoLuaMulti, Lua, MultiValue, UserDataRef, Value as LuaValue};
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};

use super::authority::{
    authorize, context_graph, destination_template, lookup, observe, retire_closed, scope,
};
use super::module_fns::retain_session;
use super::projection::model_report;
use super::subscriptions::{
    on_close__doc, on_close__register, on_config_change__doc, on_config_change__register,
    on_idle__doc, on_idle__register, on_turn_end__doc, on_turn_end__register, on_turn_start__doc,
    on_turn_start__register,
};
use super::tickets::observe_turn;
use super::tool_lifecycle::{
    new_revision_id__doc, register_methods, tool_transition__doc, wake_with_tool__doc,
};
use super::{
    AgentOwners, LuaAgent, LuaAgentCompaction, LuaAgentRef, LuaAgentTurn, compacting,
    compaction_guard, session_state,
};
use crate::agent_errors::AgentApiError;
use crate::api::agent::{
    SessionProviderPreparer, build_fork, ensure_agent_resident, session_model_preparer,
    validate_required_output_mode,
};
use crate::api::compaction::{CompactionCancelled, raise_cancelled_as_table};
use crate::api::env::host_state_dir;
use crate::api::session_option::{ensure_validation_not_in_progress, validate_option_value};
use crate::api::util::convert::{json_to_lua, messages_from_lua};
use crate::api::util::ctx::{AgentContext, LuaCtx};
use crate::api::util::image::LuaImages;
use crate::api::util::lua_serde::{LuaJson, from_lua, from_lua_serde, into_lua_serde, to_lua};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::api::util::selection::selection_from_lua;
use crate::hook::{AgentHookEntry, AgentHooks};
use crate::orchestration::{self, save_choice};
use crate::runtime::{
    current_managed_turn, current_plugin, in_delegated_tool, register_defer_close_while,
    validate_plugin_effect,
};
use crate::session_snapshot::{STATUS_CLOSED, STATUS_IDLE, STATUS_WORKING};

const MODE_KEY: &str = "mode";
const SEND_WHEN_REQUIRED: &str = "send: opts.when must be \"idle\", \"join\" or \"queue\"";
const EXISTING_ONLY_NEEDS_JOIN: &str = "send: existing_only needs when = \"join\"";
const AFTER_TURN_NEEDS_IDLE: &str = "send: after_turn needs when = \"idle\"";
const NO_SESSION_OPTIONS: &str = "agent belongs to no session with options";
const TYPED_OPTIONS: [&str; 3] = [MODEL_OPTION_ID, THINKING_OPTION_ID, FAST_OPTION_ID];

/// `Agent:status` fields.
#[derive(Serialize)]
struct AgentStatus {
    id: String,
    live: bool,
    status: &'static str,
    queued: usize,
    active_turn: Option<String>,
    resend_turn: Option<String>,
    input_tokens: u32,
    output_tokens: u32,
}

#[derive(Deserialize)]
struct TranscriptOpts {
    through_turn: Option<String>,
    last_messages: usize,
    max_bytes: usize,
}

/// `Agent:transcript`'s bounded committed history.
#[derive(Serialize)]
struct Transcript {
    agent_id: String,
    messages: LuaJson,
    through_turn: Option<String>,
    epoch: u64,
    total_messages: usize,
    omitted_messages: usize,
    omitted_tool_groups: usize,
    compacted: bool,
    bytes: usize,
    truncated: bool,
}

#[derive(Deserialize)]
struct ReplaceHistoryOpts {
    reason: Option<String>,
    #[serde(rename = "continue")]
    continuation: Option<Continuation>,
}

/// `continue = true | false | "text"`.
#[derive(Deserialize)]
#[serde(
    untagged,
    expecting = "replace_history: opts.continue must be a boolean or a string"
)]
enum Continuation {
    Send(bool),
    Custom(String),
}

#[derive(Default, Deserialize)]
struct ForkOpts {
    #[serde(default)]
    temporary: bool,
    max_continuation_turns: Option<u32>,
    #[serde(flatten)]
    unknown: BTreeMap<String, IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryOpts {
    image_data: Option<bool>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetModelOpts {
    #[serde(default)]
    save_default: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum SendWhen {
    Idle,
    Join,
    Queue,
}

#[derive(Deserialize)]
struct SendOptions {
    when: Option<SendWhen>,
    existing_only: Option<bool>,
    after_turn: Option<TurnId>,
    #[serde(default)]
    images: LuaImages,
}

#[derive(Deserialize)]
struct CompactOpts {
    instructions: Option<String>,
}

from_lua_serde!(ForkOpts, HistoryOpts, SendOptions, SetModelOpts);
into_lua_serde!(AgentStatus, Transcript);

/// Read the durable agent ID, retained across session restart.
/// @return (string?, string?) Agent ID, distinct from the session ID and turn IDs.
#[lua_fn(name = "id")]
fn agent_id(_lua: &Lua, this: &LuaAgent) -> mlua::Result<Pair<String>> {
    Ok((Some(this.identity()), None))
}

/// Attach an opt-in tool registered by this plugin to the pinned TUI root.
/// The next new model request can advertise it, even in the same turn. In-flight
/// requests and their retries do not change. Repeated calls keep the existing
/// activation identity; this is not a plugin-state revision or commit fence.
/// @param ctx LuaCtx Trusted invocation pinned to this exact root.
/// @param name string Registered tool name (`enabled_by_default = false`).
/// @return (boolean?, string?) Success.
#[lua_fn(name = "add_tool")]
fn agent_add_tool(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    name: String,
) -> mlua::Result<Pair<bool>> {
    set_tool_attachment(lua, this, &ctx, &name, true)
}

/// Detach the plugin's opt-in tool from the pinned TUI root without unregistering it.
/// Only new requests change. Removing a tool that is already detached succeeds.
/// @param ctx LuaCtx Trusted invocation pinned to this exact root.
/// @param name string Registered tool name (`enabled_by_default = false`).
/// @return (boolean?, string?) Success.
#[lua_fn(name = "remove_tool")]
fn agent_remove_tool(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    name: String,
) -> mlua::Result<Pair<bool>> {
    set_tool_attachment(lua, this, &ctx, &name, false)
}

fn set_tool_attachment(
    lua: &Lua,
    this: &LuaAgent,
    ctx: &LuaCtx,
    name: &str,
    attach: bool,
) -> mlua::Result<Pair<bool>> {
    if in_delegated_tool(lua) {
        return Ok(err_pair(
            "tool attachments require trusted plugin authority",
        ));
    }
    let trusted = try_pair!(ctx.trusted(lua));
    if trusted.target.id() != this.id || !trusted.target.manager().same_manager(&this.manager) {
        return Ok(err_pair("tool attachments require the exact pinned root"));
    }
    try_pair!(trusted.validate_target(lua, &trusted.target));
    try_pair!(ensure_validation_not_in_progress(lua));
    let registry = try_pair!(
        lua.app_data_ref::<Arc<ToolRegistry>>()
            .ok_or("tool registry is unavailable")
    );
    try_pair!(this.manager.set_tool_attachment(
        this.id,
        &registry,
        name,
        &trusted.plugin,
        trusted.plugin_revocation(),
        attach
    ));
    Ok((Some(true), None))
}

/// Check whether this agent currently has an open resident actor.
/// @return (boolean?, string?) Liveness without restoring the agent.
#[lua_fn(name = "is_live")]
fn agent_is_live(_lua: &Lua, this: &LuaAgent) -> mlua::Result<Pair<bool>> {
    Ok((Some(this.manager.is_live(this.id)), None))
}

/// Read lifecycle, active turn, queue size, and cumulative usage.
/// @param ctx LuaCtx Invocation context.
/// @return (table?, string?) Fields: id (string), live (boolean, whether an open resident actor exists), status ("idle", "working", or "closed", the vocabulary `makima.session` uses, which adds "needs_input"), queued (integer), active_turn (string or nil), resend_turn (string or nil, the turn `Agent:resend` accepts now), input_tokens and output_tokens (cumulative integers). Dormant agents report live=false without reactivation. Authorized held managed handles retain a closed snapshot after graph removal.
#[lua_fn(name = "status")]
fn agent_status(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<AgentStatus>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, this));
    let node = try_pair!(
        this.manager
            .reference(this.id)
            .snapshot()
            .or_else(|error| { this.held.as_ref().map_or(Err(error), AgentRef::snapshot) })
    );
    let live = this.manager.is_live(this.id);
    let resend_turn = this
        .manager
        .resendable_turn(this.id)
        .map(|turn| turn.to_string());
    let Some(snapshot) = node.actor else {
        let record = try_pair!(
            this.manager
                .journal()
                .agent(this.id)
                .ok_or("agent snapshot is unavailable")
        );
        let status = match node.graph_lifecycle {
            GraphLifecycle::Closed | GraphLifecycle::Retired | GraphLifecycle::Removed => {
                STATUS_CLOSED
            }
            _ => STATUS_IDLE,
        };
        return Ok((
            Some(AgentStatus {
                id: this.identity(),
                live,
                status,
                queued: 0,
                active_turn: None,
                resend_turn,
                input_tokens: record.usage.total_input(),
                output_tokens: record.usage.output,
            }),
            None,
        ));
    };
    let status = match snapshot.lifecycle {
        ActorLifecycle::Closed | ActorLifecycle::Shutdown => STATUS_CLOSED,
        ActorLifecycle::Open => match snapshot.status {
            ActorStatus::Idle => STATUS_IDLE,
            _ => STATUS_WORKING,
        },
    };
    Ok((
        Some(AgentStatus {
            id: this.identity(),
            live,
            status,
            queued: snapshot.queued,
            active_turn: snapshot.active_turn.map(|id| id.to_string()),
            resend_turn,
            input_tokens: snapshot.cumulative_usage.total_input(),
            output_tokens: snapshot.cumulative_usage.output,
        }),
        None,
    ))
}

/// The coordinator of the session {agent} works in; a child shares its
/// root's.
fn session_coordinator(lua: &Lua, agent: &LuaAgent) -> Result<SessionCoordinatorHandle, String> {
    let root_id = agent
        .manager
        .node(agent.id)
        .map_err(|error| error.to_string())?
        .root_id;
    let root = lookup(agent.manager.clone(), root_id, lua)?;
    let template = destination_template(lua, &root)?;
    let session = template.session_id.as_ref().ok_or(NO_SESSION_OPTIONS)?;
    SessionCoordinatorHandle::resolve(session.id()).map_err(|error| error.to_string())
}

/// Read the committed configuration without reactivating a dormant agent.
/// @param ctx LuaCtx Invocation context.
/// @return (table?, string?) `{ version, model, mode, options }`. version is the committed config generation; model is the reported selection: `{provider, id, thinking, fast}` plus every `makima.model.info` field when the model resolves, and only those four when its provider is no longer loaded (thinking is a setting string or budget integer, disabled options are "off" and false); mode is the registered mode name; options maps every other session option id (workflow, yolo, plugin options such as `bash.auto_mode`) to its value. workflow and compaction (the agent's `makima.compaction` strategy name) are the agent's own; yolo and plugin options belong to the session, so a child reads its root's. The committed config is what the next turn admits; `ctx:model()` and `ctx:mode()` describe the turn already running.
#[lua_fn(name = "config")]
fn agent_config(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<AgentConfigView>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, this));
    if !this.manager.is_live(this.id) {
        let snapshot = try_pair!(this.manager.journal().checkpoint_snapshot());
        let view = try_pair!(snapshot.fold());
        let scope = try_pair!(
            view.scopes
                .get(&Some(this.id))
                .ok_or(AgentApiError::AgentConfigUnavailable)
        );
        let stored = try_pair!(
            scope
                .config
                .as_ref()
                .ok_or(AgentApiError::AgentConfigUnavailable)
        );
        let selection = ModelSelection::new(
            stored.model.clone(),
            ModelSettings {
                thinking: stored.thinking.into(),
                fast: stored.fast,
            },
        );
        let model = match lua.app_data_ref::<Arc<ProviderRegistry>>() {
            Some(providers) => providers.report(selection),
            None => ModelReport::Unresolved(selection),
        };
        let root = try_pair!(this.manager.node(this.id)).root_id;
        let session_config = view
            .scopes
            .get(&Some(root))
            .and_then(|scope| scope.config.as_ref())
            .unwrap_or(stored);
        let mut options: BTreeMap<String, Option<String>> = match session_coordinator(lua, this) {
            Ok(coordinator) => session_option_values(&coordinator),
            Err(_) => session_config
                .options
                .values
                .iter()
                .filter(|(id, _)| !TYPED_OPTIONS.contains(&id.as_str()))
                .map(|(id, value)| (id.clone(), Some(value.clone())))
                .collect(),
        };
        insert_agent_options(&mut options, stored.workflow, stored.compaction.clone());
        return Ok((
            Some(AgentConfigView {
                version: scope.generation,
                model,
                mode: stored.mode.id.as_str().to_owned(),
                options,
            }),
            None,
        ));
    }
    let actor = try_pair!(this.manager.actor(this.id));
    let commit = try_pair!(
        actor
            .config_snapshot()
            .ok_or(AgentApiError::AgentConfigUnavailable)
    );
    let mut options = session_coordinator(lua, this)
        .map(|coordinator| session_option_values(&coordinator))
        .unwrap_or_default();
    insert_agent_options(
        &mut options,
        commit.config.settings.workflow,
        commit.config.compaction.clone(),
    );
    Ok((
        Some(AgentConfigView {
            version: commit.generation,
            model: model_report(&commit.config),
            mode: commit.config.mode.id().key().to_owned(),
            options,
        }),
        None,
    ))
}

/// What `Agent:config` reports.
#[derive(Serialize)]
pub(super) struct AgentConfigView {
    version: u64,
    model: ModelReport,
    mode: String,
    options: BTreeMap<String, Option<String>>,
}

into_lua_serde!(AgentConfigView);

fn session_option_values(
    coordinator: &SessionCoordinatorHandle,
) -> BTreeMap<String, Option<String>> {
    coordinator
        .read()
        .options()
        .options
        .iter()
        .filter(|state| !TYPED_OPTIONS.contains(&state.definition.id.as_ref()))
        .map(|state| {
            (
                state.definition.id.to_string(),
                Some(state.current_value.to_string()),
            )
        })
        .collect()
}

fn insert_agent_options(
    options: &mut BTreeMap<String, Option<String>>,
    workflow: bool,
    compaction: Option<String>,
) {
    options.insert(
        WORKFLOW_OPTION_ID.to_owned(),
        Some(toggle_value(workflow).to_owned()),
    );
    options.insert(COMPACTION_OPTION_ID.to_owned(), compaction);
}

/// Set one option: workflow, compaction, yolo or a plugin option. Model,
/// thinking, fast and mode have typed setters (`set_model`, `set_mode`) and
/// are refused here. workflow and compaction apply to this agent; compaction
/// must name a registered `makima.compaction` strategy, and children spawned
/// later inherit it. yolo and plugin options belong to
/// the session, so they are set on its root and refused on a child. Plugin
/// options run their owner's validator first.
/// See [Configuration changes](/docs/modes/#configuration-changes).
/// @param ctx LuaCtx Invocation context.
/// @param id string Option id.
/// @param value string Selectable value id.
/// @return (boolean?, string?) Success.
#[lua_fn(name = "set_option")]
async fn agent_set_option(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    id: String,
    value: String,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    if TYPED_OPTIONS.contains(&id.as_str()) || id == MODE_KEY {
        return Ok(err_pair(AgentApiError::TypedOptionSetter));
    }
    try_pair!(authorize(&lua, &ctx, &this));
    try_pair!(validate_plugin_effect(&lua));
    try_pair!(ensure_validation_not_in_progress(&lua));
    let target = try_pair!(this.manager.lookup(this.id));
    if id == COMPACTION_OPTION_ID {
        try_pair!(crate::api::compaction::validate_strategy(&lua, &value));
        let patch = ConfigPatch {
            compaction: Some(Some(value)),
            ..Default::default()
        };
        try_pair!(commit_agent_patch(&lua, this, ctx, &target, patch).await);
        return Ok((Some(true), None));
    }
    if try_pair!(target.snapshot()).parent_id.is_some() {
        if id != WORKFLOW_OPTION_ID {
            return Ok(err_pair(AgentApiError::SessionLevelOption));
        }
        try_pair!(set_child_workflow(&lua, this, ctx, &target, value).await);
        return Ok((Some(true), None));
    }
    let coordinator = try_pair!(session_coordinator(&lua, &this));
    let publication = CheckpointPublication::default();
    let claim = try_pair!(ctx.agent_publication_claim(&lua, &target, &publication));
    let _origin_registrations = if let Ok(trusted) = ctx.trusted(&lua) {
        let incarnation = try_pair!(trusted.target_incarnation(&trusted.target));
        let origin = try_pair!(trusted.target.manager().actor_for_incarnation(&incarnation));
        try_pair!(origin.register_publication(&publication))
    } else {
        Vec::new()
    };
    drop(this);
    drop(ctx);
    let snapshot = coordinator.read().options();
    if let Some(option) = snapshot
        .options
        .iter()
        .find(|option| option.definition.id.as_ref() == id)
    {
        try_pair!(validate_option_value(&lua, option, &value));
    }
    try_pair!(
        coordinator
            .set_option_if_version_with_claim(id, value, Some(snapshot.version), publication, claim)
            .await
    );
    Ok((Some(true), None))
}

/// Judge every tool call this agent makes before it runs, nested ones
/// (`batch`, `code_execution`) and MCP tools included. The hook runs before
/// global `tool.<name>.input` slots and permission prompts. One hook per
/// agent: a new call replaces it and `nil` removes it. It lives in memory and
/// is cleared when the plugin that set it unloads or reloads, or when the
/// agent closes or is reactivated. Forks do not copy it.
/// The hook is called as `hook(call, ctx)` with `call = { tool, tool_id,
/// input, origin }` (`tool` is `server__tool` for an MCP tool, and `origin` is
/// `"model"`, `"nested"` or `"plugin"`, see
/// [Hooks](/docs/hooks/#tool-slots)) and a tool handler ctx. It answers `nil` to run the call, `{ reject = text }` to return
/// `text` as the tool's error, `{ input = table }` to run it with that input,
/// or `{ abort = reason }` to reject it, reject every call of the turn that
/// has not started yet, and fail the turn with `error.kind = "aborted"`.
/// It fails closed: a hook that raises, times out or answers anything else
/// rejects the call. See [Hooks](/docs/hooks/#per-agent-pre-tool-call-hook).
/// @param ctx LuaCtx Invocation context, with the same authority as `set_option`.
/// @param hook function? Hook to install, or nil to remove it.
/// @return (boolean?, string?) Success.
#[lua_fn(name = "set_pre_tool_call_hook")]
fn agent_set_pre_tool_call_hook(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    hook: Option<Function>,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(lua, &ctx, this));
    try_pair!(validate_plugin_effect(lua));
    let entry = match hook {
        Some(handler) => {
            let (plugin, _) = try_pair!(current_plugin(lua).ok_or(AgentApiError::HookNeedsPlugin));
            Some(AgentHookEntry {
                handler: lua.create_registry_value(handler)?,
                owner: orchestration::plugin_authority(lua, Arc::clone(&plugin)),
                plugin,
                manager: this.manager.downgrade(),
                incarnation: try_pair!(this.manager.incarnation(this.id)),
            })
        }
        None => None,
    };
    if entry.is_some() && !this.manager.is_live(this.id) {
        return Ok(err_pair(ManagerError::NonLiveAgent(this.id)));
    }
    let mut hooks = try_pair!(
        lua.app_data_mut::<AgentHooks>()
            .ok_or("pre-tool-call hooks are unavailable")
    );
    hooks.set(lua, this.id, entry);
    Ok((Some(true), None))
}

fn toggle_value(enabled: bool) -> &'static str {
    if enabled {
        ENABLED_VALUE
    } else {
        DISABLED_VALUE
    }
}

/// A child's workflow is its own config, committed through its config FIFO
/// like `set_model`.
async fn set_child_workflow(
    lua: &Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    target: &AgentRef,
    value: String,
) -> Result<(), String> {
    let enabled = match value.as_str() {
        ENABLED_VALUE => true,
        DISABLED_VALUE => false,
        _ => {
            return Err(SessionOptionError::InvalidValue {
                id: WORKFLOW_OPTION_ID.into(),
                value: value.into(),
            }
            .to_string());
        }
    };
    let patch = ConfigPatch {
        workflow: Some(enabled),
        ..Default::default()
    };
    commit_agent_patch(lua, this, ctx, target, patch).await
}

/// Commits {patch} to {target}'s own config through its config FIFO.
async fn commit_agent_patch(
    lua: &Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    target: &AgentRef,
    patch: ConfigPatch,
) -> Result<(), String> {
    let services = orchestration::services(lua).ok_or(AgentApiError::NoOrchestrationServices)?;
    services.validate_target(target)?;
    orchestration::commit_config_change(&*services, target, async |publication, _| {
        let claim = ctx.agent_publication_claim(lua, target, &publication)?;
        authorize(lua, &ctx, &this)?;
        drop(this);
        drop(ctx);
        Ok((claim, ConfigChange::Patch(patch)))
    })
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// List the authenticated, policy-filtered models without changing focus.
/// @param ctx LuaCtx Invocation context.
/// @return (table?, string?) Array of models, each as `makima.model.info` describes it.
#[lua_fn(name = "available_models")]
fn agent_available_models(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<LuaValue>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, this));
    let service =
        try_pair!(orchestration::services(lua).ok_or("host model catalog is unavailable"));
    let target = try_pair!(this.manager.lookup(this.id));
    let models = try_pair!(service.available_models(&target));
    Ok((Some(to_lua(lua, &models)?), None))
}

/// Read a bounded committed transcript, optionally through a completed turn.
/// Omitted through_turn selects the latest history-bearing terminal turn; no
/// completed history returns an empty snapshot. Pending and unknown turns fail
/// explicitly. A boundary removed by compaction returns transcript_unavailable.
/// Snapshots are bounded history views, not an archive immune to compaction.
/// @param ctx LuaCtx Invocation context.
/// @param opts table Required last_messages (1..1000) and max_bytes (2..1048576); optional through_turn. max_bytes bounds compact JSON of the messages array, not metadata.
/// @return (table?, string?) agent_id, through_turn, messages, epoch, total_messages, omitted_messages, omitted_tool_groups, compacted, bytes, truncated. Tool-call/response groups are indivisible; omitted_tool_groups counts omitted groups, not calls. compacted identifies a history containing a compaction summary, independently of bounded truncation.
#[lua_fn(name = "transcript")]
fn agent_transcript(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    opts: LuaValue,
) -> mlua::Result<Pair<Transcript>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, this));
    let opts: TranscriptOpts = from_lua(opts)?;
    let through_turn = try_pair!(opts.through_turn.map(|id| id.parse::<TurnId>()).transpose());
    let snapshot = try_pair!(this.manager.transcript(
        this.id,
        TranscriptRequest {
            through_turn,
            last_messages: opts.last_messages,
            max_bytes: opts.max_bytes,
        }
    ));
    Ok((
        Some(Transcript {
            agent_id: this.identity(),
            messages: LuaJson(snapshot.messages),
            through_turn: snapshot.through_turn.map(|id| id.to_string()),
            epoch: snapshot.epoch,
            total_messages: snapshot.total_messages,
            omitted_messages: snapshot.omitted_messages,
            omitted_tool_groups: snapshot.omitted_tool_groups,
            compacted: snapshot.compacted,
            bytes: snapshot.bytes,
            truncated: snapshot.truncated,
        }),
        None,
    ))
}

/// Read the whole history as provider messages, uncapped. A ctx of this
/// agent's own running turn sees the live history, including the turn's
/// messages so far; any other ctx sees what was committed before a running
/// turn started. A dormant agent is read from its checkpoint without
/// reactivation. A spawned agent with no turn yet returns its seed messages.
/// A compaction strategy's ctx sees the history the compaction started from.
/// @param ctx LuaCtx Invocation context.
/// @param opts table? `image_data` (boolean, default true): `false` leaves the `source.data` of every image empty. A session keeps images as they came, and all of them together may not fit in the memory of the plugin VM.
/// @return (table?, string?) Array of messages `{ role, content, display_text?, kind? }`; content is an array of blocks tagged by `type` (text, thinking, tool_use, tool_result, image, ...). The same shape `Agent:replace_history` and spawn's `messages` accept.
#[lua_fn(name = "history")]
fn agent_history(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<HistoryOpts>,
) -> mlua::Result<Pair<LuaValue>> {
    compaction_guard(&ctx, None)?;
    let mut messages = match compacting(&ctx, this.id) {
        Some(invocation) => invocation.history().messages.to_vec(),
        None => {
            let current = try_pair!(observe(lua, &ctx, this));
            let live = current.is_some_and(|active| active.agent_id() == this.id);
            try_pair!(this.manager.full_history(this.id, live))
        }
    };
    if opts.and_then(|opts| opts.image_data) == Some(false) {
        for block in messages.iter_mut().flat_map(|message| &mut message.content) {
            if let ContentBlock::Image { source } = block {
                *source = ImageSource::new(source.media_type, Arc::default());
            }
        }
    }
    let messages = serde_json::to_value(messages).map_err(mlua::Error::external)?;
    Ok((Some(json_to_lua(lua, &messages)?), None))
}

/// Validates a replacement history: decodes it, drops tool results whose
/// call is gone, and rejects an empty result.
fn replacement(
    lua: &Lua,
    messages: &LuaValue,
    opts: Option<ReplaceHistoryOpts>,
) -> mlua::Result<Result<CompactionReplacement, String>> {
    let ReplaceHistoryOpts {
        reason,
        continuation,
    } = opts.unwrap_or(ReplaceHistoryOpts {
        reason: None,
        continuation: None,
    });
    let continue_message = match continuation {
        None | Some(Continuation::Send(true)) => ContinueMessage::Default,
        Some(Continuation::Send(false)) => ContinueMessage::None,
        Some(Continuation::Custom(text)) => ContinueMessage::Custom(text),
    };
    let mut messages = match messages_from_lua(lua, messages)? {
        Ok(messages) => messages,
        Err(error) => return Ok(Err(error)),
    };
    remove_orphaned_tool_results(&mut messages);
    if messages.is_empty() {
        return Ok(Err(AgentApiError::EmptyHistory.message().to_owned()));
    }
    Ok(Ok(CompactionReplacement {
        messages,
        reason: reason.unwrap_or_else(|| DEFAULT_REPLACE_REASON.to_owned()),
        continue_message,
    }))
}

/// Replace this agent's whole history. The replacement is journaled like a
/// compaction and starts a fresh provider conversation. Only an idle agent can
/// be replaced; a busy one returns the busy error. With the ctx of a
/// compaction of this agent the call records the compaction's result
/// instead, which the host installs when the strategy returns; a second call
/// raises and fails the compaction, even one with malformed arguments.
/// @param ctx LuaCtx Invocation context.
/// @param messages table Provider messages in the shape `Agent:history` returns. Tool results whose tool call is not in the list are dropped; an empty list is rejected.
/// @param opts table? `reason` (string, default "compaction") is journaled with the replacement. `continue` applies to a compaction inside a turn: `true` or nil sends the `compaction_continue` text (`makima.api.register_prompt_text`) and then the `post_compaction_instructions` setting, or whichever of the two there is, a string sends that text, `false` sends nothing.
/// @return (boolean?, string?) Success.
#[lua_fn(name = "replace_history")]
async fn agent_replace_history(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    messages: LuaValue,
    opts: Option<LuaValue>,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    let compaction = compacting(&ctx, this.id);
    let raise = |error: CompactionError| match error {
        CompactionError::Cancelled => mlua::Error::external(CompactionCancelled),
        error => mlua::Error::runtime(error),
    };
    if let Some(invocation) = compaction {
        invocation.admit_replacement().map_err(raise)?;
    }
    let opts = opts.map(from_lua::<ReplaceHistoryOpts>).transpose()?;
    let replacement = try_pair!(replacement(&lua, &messages, opts)?);
    if let Some(invocation) = compaction {
        invocation.record(replacement).map_err(raise)?;
        return Ok((Some(true), None));
    }
    try_pair!(authorize(&lua, &ctx, &this));
    try_pair!(validate_plugin_effect(&lua));
    let agent = (*this).clone();
    drop(this);
    let context = (*ctx).clone();
    drop(ctx);
    try_pair!(ensure_agent_resident(&lua, &context, &agent).await);
    let actor = try_pair!(agent.manager.actor(agent.id));
    let guard = try_pair!(actor.prepare_idle().map_err(busy_error));
    try_pair!(
        guard
            .replace_history(replacement.messages, replacement.reason)
            .await
            .map_err(busy_error)
    );
    Ok((Some(true), None))
}

/// Spawn a child, like `spawn`, that continues this agent's conversation on a
/// copy of its history, with dangling tool calls closed on the copy only. The
/// copy holds what `Agent:history` returns for {ctx}, and with a trusted ctx
/// (command, keymap, autocmd) also what a running turn has added so far, which
/// leaves out a reply still streaming. Its requests send this agent's system
/// prompt, tools, model and options verbatim: the ones of its last request
/// when they are still what its next turn would send and that request's
/// messages still begin the copy, so the provider can reuse its cache;
/// otherwise what its next turn would send. The fork runs in this agent's
/// mode and authorization, with its compaction strategy, and compacts like
/// any agent: a durable fork whose copy is above the compaction threshold
/// compacts it before its first request. Its tools stay
/// bound to the registrations they had at fork time: a tool unloaded or
/// replaced since then fails the call as unavailable. The source's
/// `structured_output` stays in the sent tools but the fork cannot call it,
/// so a fork never reports into its source's turn. A durable fork saves its system prompt and tools; on
/// reactivation each tool is bound to its current registration and tools
/// that no longer exist, or that the configuration now blocks, are dropped.
/// @param ctx LuaCtx Invocation context; the fork is a child of its agent.
/// @param opts table? `temporary` (boolean, default false) as for `makima.agent.spawn`. `max_continuation_turns` (integer, temporary forks only) replaces the `agent.max_continuation_turns` setting: how often a reply cut at the output limit is sent back to be continued. With 0 a reply without tool calls ends the turn as it is, even when it is cut or empty.
/// @return (Agent?, string?) The fork.
#[lua_fn(name = "fork")]
async fn agent_fork(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<ForkOpts>,
) -> mlua::Result<Pair<LuaAgent>> {
    let ForkOpts {
        temporary,
        max_continuation_turns,
        unknown,
    } = opts.unwrap_or_default();
    if let Some(key) = unknown.keys().next() {
        return Err(mlua::Error::runtime(format!(
            "{}: {key}",
            AgentApiError::UnknownForkOption
        )));
    }
    if max_continuation_turns.is_some() && !temporary {
        return Err(mlua::Error::runtime(AgentApiError::DurableForkContinuation));
    }
    compaction_guard(&ctx, None)?;
    let active = try_pair!(authorize(&lua, &ctx, &this));
    try_pair!(validate_plugin_effect(&lua));
    let (_, parent) = try_pair!(context_graph(&lua, &ctx));
    try_pair!(scope(&lua, &ctx, parent));
    let live = active
        .as_ref()
        .is_none_or(|active| active.agent_id() == this.id);
    let snapshot = compacting(&ctx, this.id).cloned();
    let owner = ctx
        .trusted(&lua)
        .ok()
        .map(|trusted| Arc::clone(&trusted.plugin))
        .or_else(|| current_plugin(&lua).map(|(plugin, _)| plugin));
    let agent = (*this).clone();
    drop(this);
    let context = (*ctx).clone();
    drop(ctx);
    try_pair!(ensure_agent_resident(&lua, &context, &agent).await);
    let seed = match snapshot {
        Some(invocation) => try_pair!(
            agent
                .manager
                .fork_seed_from(
                    agent.id,
                    invocation.history(),
                    invocation.request_inputs().cloned()
                )
                .await
        ),
        None => {
            let turn = active.filter(|_| live);
            try_pair!(agent.manager.fork_seed(agent.id, live, turn).await)
        }
    };
    let source = agent.manager.reference(agent.id);
    let session = try_pair!(
        build_fork(
            &lua,
            &context,
            &source,
            seed,
            temporary,
            max_continuation_turns
        )
        .await
    );
    let fork = try_pair!(lookup(session.agent.manager(), session.agent_id, &lua));
    retain_session(&lua, session, owner);
    Ok((Some(fork), None))
}

fn busy_error(error: ActorError) -> String {
    match error {
        ActorError::Busy => AgentApiError::AgentBusy.message().to_owned(),
        other => other.to_string(),
    }
}

/// Return another nonowning handle to this agent.
/// @return (AgentRef?, string?) Stable reference.
#[lua_fn(name = "ref")]
fn agent_ref(_lua: &Lua, this: &LuaAgent) -> mlua::Result<Pair<LuaAgentRef>> {
    Ok((Some(this.reference()), None))
}

fn admit(
    lua: &Lua,
    agent: &LuaAgent,
    ctx: &LuaCtx,
    input: AgentInput,
    admission: TurnAdmissionOptions,
) -> Result<LuaAgentTurn, String> {
    authorize(lua, ctx, agent)?;
    let target = agent.manager.reference(agent.id);
    target
        .actor()
        .map_err(|error| error.to_string())?
        .effective_config()
        .ok_or(AgentApiError::AgentConfigUnavailable)?;
    let provenance = if let Ok(trusted) = ctx.trusted(lua) {
        TurnProvenance {
            origin: TurnOrigin::Plugin,
            plugin: Some(trusted.plugin.to_string()),
            plugin_generation: Some(trusted.generation),
            ..Default::default()
        }
    } else {
        let current = current_managed_turn(lua);
        let plugin = current_plugin(lua);
        TurnProvenance {
            origin: TurnOrigin::Plugin,
            plugin: plugin.as_ref().map(|plugin| plugin.0.to_string()),
            plugin_generation: plugin.map(|plugin| plugin.1),
            source_agent: current.as_ref().map(CurrentManagedTurn::agent_id),
            source_turn: current.as_ref().map(CurrentManagedTurn::turn_id),
        }
    };
    let options = SubmitOptions {
        admission: TurnAdmissionOptions {
            provenance,
            ..admission
        },
        ..Default::default()
    };
    let (ticket, _) = target.submit(input, options).map_err(|error| match error {
        SubmitError::Admission(ActorError::Busy) => AgentApiError::AgentBusy.message().to_owned(),
        SubmitError::Admission(ActorError::StaleTurn) => {
            AgentApiError::StaleTurn.message().to_owned()
        }
        other => other.to_string(),
    })?;
    Ok(LuaAgentTurn::new(agent, RetainedTurn::Ticket(ticket)))
}

impl SendOptions {
    /// A malformed combination is a programmer error.
    fn admission(&self) -> mlua::Result<TurnAdmissionOptions> {
        let when = match self.when {
            Some(SendWhen::Idle) => SubmitWhen::Idle,
            Some(SendWhen::Join) => SubmitWhen::Join,
            Some(SendWhen::Queue) => SubmitWhen::Queue,
            None => return Err(mlua::Error::runtime(SEND_WHEN_REQUIRED)),
        };
        if self.existing_only.is_some() && !matches!(when, SubmitWhen::Join) {
            return Err(mlua::Error::runtime(EXISTING_ONLY_NEEDS_JOIN));
        }
        if self.after_turn.is_some() && !matches!(when, SubmitWhen::Idle) {
            return Err(mlua::Error::runtime(AFTER_TURN_NEEDS_IDLE));
        }
        let when = match (when, self.existing_only, self.after_turn) {
            (SubmitWhen::Join, Some(true), _) => SubmitWhen::Existing,
            (SubmitWhen::Idle, _, Some(turn)) => SubmitWhen::After {
                turn,
                tool_fence: None,
            },
            (when, _, _) => when,
        };
        Ok(when.into())
    }
}

/// Send a user message and get the ticket of the turn that carries it.
/// `when` decides how the message meets other work: `"idle"` admits a turn
/// only when the agent has no active, preparing or queued work; `"join"`
/// joins compatible admitted work, reaching its next safe model request
/// without interrupting a provider request or tool, or starts a turn when
/// there is none; `"queue"` queues a distinct turn behind admitted work.
/// Wait for the result with `AgentTurn:wait`.
/// A dormant agent is reactivated from its saved configuration and capabilities
/// before admission, without the tools that the configuration now blocks.
/// Reactivation can fail with `not_restorable`,
/// `provider_unavailable`, `model_unavailable`, `tool_unavailable`,
/// `mcp_unavailable`, or `tool_completion_pending` while earlier writes settle.
/// A failed reactivation admits no turn.
/// @param ctx LuaCtx Invocation context.
/// @param message string User message text.
/// @param opts table Required `when` ("idle", "join" or "queue"). `existing_only` (join only) joins compatible work or returns busy without starting a turn. `after_turn` (idle only) must match the latest turn that ran, including failure or cancellation, and lets later messages join the new turn, which a plain "idle" turn does not. The ticket then stands for those messages too: `wait` returns the answer to all of them, and `cancel` drops them. `images` is a list of `{ media_type, data }` images to send with the text, `data` in base64, each at most 20 MB before encoding.
/// @return (AgentTurn?, string?) Exact-turn ticket, or an admission error. Bounded inbox rejection does not cancel accepted work.
#[lua_fn(name = "send")]
async fn agent_send(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    message: String,
    opts: SendOptions,
) -> mlua::Result<Pair<AnyUserData>> {
    let options = opts.admission()?;
    let images = try_pair!(opts.images.into_sources());
    start_turn(lua, this, ctx, AgentInput::new(message, images), options).await
}

async fn start_turn(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    input: AgentInput,
    options: TurnAdmissionOptions,
) -> mlua::Result<Pair<AnyUserData>> {
    compaction_guard(&ctx, Some(this.id))?;
    try_pair!(authorize(&lua, &ctx, &this));
    let agent = (*this).clone();
    drop(this);
    let context = (*ctx).clone();
    drop(ctx);
    try_pair!(ensure_agent_resident(&lua, &context, &agent).await);
    let turn = try_pair!(admit(&lua, &agent, &context, input, options));
    let turn = lua.create_userdata(turn)?;
    raise_cancelled_as_table(&lua, &turn)?;
    Ok((Some(turn), None))
}

/// Send the last model request of a turn again, under the configuration the
/// agent has now and without a new message. The new turn starts from the
/// transcript as that request sent it: the answer it got leaves the context,
/// with what a cancellation added after it. A turn sends a request after
/// each round of tool calls, and only the last one is sent again, so tool
/// calls that finished stay in the transcript and do not run again. A round
/// that a cancellation cut short is dropped, and what its calls already did
/// is not undone.
/// If the request fails before it is answered, the old answer comes back and
/// the turn can be sent again. A cancelled one takes its place.
/// Only the last request of an idle agent can be sent again. A later turn, a
/// rewind or a compaction takes that away.
/// @param ctx LuaCtx Invocation context.
/// @param turn_id string The turn that sent the request, `resend_turn` of `Agent:status`.
/// @return (AgentTurn?, string?) Ticket of the new turn, or an admission error.
#[lua_fn(name = "resend")]
async fn agent_resend(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    turn_id: String,
) -> mlua::Result<Pair<AnyUserData>> {
    let turn = try_pair!(turn_id.parse());
    let options = SubmitWhen::Resend { turn }.into();
    let input = AgentInput::new(String::new(), Vec::new());
    start_turn(lua, this, ctx, input, options).await
}

/// Queue a compaction of this agent, run by its selected strategy, and get
/// the handle its settlement resolves. An idle agent compacts as soon as it
/// can; a busy one at its next safe point. A strategy cannot compact the
/// agent it is compacting.
/// @param ctx LuaCtx Invocation context.
/// @param opts table? `instructions` (string) steers this one compaction, next to the configured `compaction_instructions`.
/// @return (AgentCompaction?, string?) The compaction handle, or an admission error.
#[lua_fn(name = "compact")]
async fn agent_compact(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<LuaValue>,
) -> mlua::Result<Pair<AnyUserData>> {
    compaction_guard(&ctx, Some(this.id))?;
    let instructions = opts
        .map(from_lua::<CompactOpts>)
        .transpose()?
        .and_then(|opts| opts.instructions);
    try_pair!(authorize(&lua, &ctx, &this));
    try_pair!(validate_plugin_effect(&lua));
    let agent = (*this).clone();
    drop(this);
    let context = (*ctx).clone();
    drop(ctx);
    try_pair!(ensure_agent_resident(&lua, &context, &agent).await);
    let actor = try_pair!(agent.manager.actor(agent.id));
    let run_id = actor.reserve_presentation(actor.presentation_id());
    let handle = try_pair!(actor.push_compact(run_id, instructions));
    let compaction = lua.create_userdata(LuaAgentCompaction { agent, handle })?;
    raise_cancelled_as_table(&lua, &compaction)?;
    Ok((Some(compaction), None))
}

/// Resolve an exact retained turn without starting or restoring the agent.
/// @param ctx LuaCtx Invocation context.
/// @param turn_id string Stable turn ID.
/// @return (AgentTurn?, string?) Exact-turn ticket or a retention error.
#[lua_fn(name = "turn")]
fn agent_turn(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    turn_id: String,
) -> mlua::Result<Pair<AnyUserData>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, this));
    let turn_id = try_pair!(turn_id.parse::<TurnId>());
    let turn = try_pair!(observe_turn(lua, this, Some(turn_id)));
    Ok((
        turn.map(|turn| turn_handle(lua, this, turn)).transpose()?,
        None,
    ))
}

/// A ticket handle whose methods raise `{ kind = "cancelled" }` for a
/// cancelled compaction ctx, however the ticket was obtained.
fn turn_handle(lua: &Lua, agent: &LuaAgent, turn: RetainedTurn) -> mlua::Result<AnyUserData> {
    let turn = lua.create_userdata(LuaAgentTurn::new(agent, turn))?;
    raise_cancelled_as_table(lua, &turn)?;
    Ok(turn)
}

/// Read the most recently admitted turn, including turns the runtime admitted
/// to deliver a child's result. It passes over a message of the user that was
/// deleted or cancelled before it ran.
/// @param ctx LuaCtx Invocation context.
/// @return (AgentTurn?, string?) Exact-turn ticket, or nil without an error when no turn was admitted or it is no longer retained.
#[lua_fn(name = "latest_turn")]
fn agent_latest_turn(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<AnyUserData>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, this));
    let turn = try_pair!(observe_turn(lua, this, None));
    Ok((
        turn.map(|turn| turn_handle(lua, this, turn)).transpose()?,
        None,
    ))
}

/// Switch model through a reserved actor configuration operation. It saves
/// no default for new sessions unless `opts.save_default` says the user chose
/// this: then, on a session's main agent where the frontend saves defaults,
/// the patched fields (model, thinking) are saved as committed, ordered where
/// the change commits so a newer choice still wins. While nothing is saved
/// yet, the other field is saved as committed too. The write runs in the
/// background; `makima.session.confirm_default_thinking` reports its outcome.
/// On a subagent, or in print, the option saves nothing.
/// @param ctx LuaCtx Invocation context.
/// @param patch table|string Partial selection `{provider?, id?, thinking?, fast?}` (provider and id together; any model or reported selection passes, its other keys ignored), or `"provider/model-id"` text.
/// @param opts table? `save_default` (boolean, default false): save the choice as the default for new sessions.
/// @return (table?, string?) The committed selection, reported as `Agent:config` reports `model`; it is accepted as a subsequent patch, subject to destination policy.
#[lua_fn(name = "set_model")]
async fn agent_set_model(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    patch: LuaValue,
    opts: Option<SetModelOpts>,
) -> mlua::Result<Pair<LuaValue>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(&lua, &ctx, &this));
    let selection = try_pair!(selection_from_lua(patch));
    let template = try_pair!(destination_template(&lua, &this));
    let target = try_pair!(this.manager.lookup(this.id));
    let services =
        try_pair!(orchestration::services(&lua).ok_or(AgentApiError::NoOrchestrationServices));
    try_pair!(services.validate_target(&target));
    let defaults = (opts.unwrap_or_default().save_default
        && this.manager.root_id().is_ok_and(|root| root == this.id))
    .then(|| session_coordinator(&lua, &this).ok())
    .flatten();
    let mut choice = None;
    let commit = orchestration::commit_config_change(
        &*services,
        &target,
        async |publication, predecessor| {
            choice = defaults
                .as_ref()
                .and_then(SessionCoordinatorHandle::order_default_choice);
            let claim = ctx.agent_publication_claim(&lua, &target, &publication)?;
            let mut captured = template.for_template();
            captured.apply_effective_config(&predecessor);
            let template = AgentContext::from(&captured);
            let prepare = lua
                .app_data_ref::<SessionProviderPreparer>()
                .map(|prepare| Arc::clone(&prepare));
            let prepare = session_model_preparer(&template, prepare);
            let patch = prepare_selection(&selection, &template.model_policy, &prepare).await?;
            authorize(&lua, &ctx, &this)?;
            drop(this);
            drop(ctx);
            Ok((claim, ConfigChange::Patch(patch)))
        },
    )
    .await;
    let commit = try_pair!(commit);
    save_choice(
        services.model_catalog().filter(|_| defaults.is_some()),
        choice,
        &commit.config,
        &selection,
        false,
    );
    Ok((Some(to_lua(&lua, &model_report(&commit.config))?), None))
}

fn mode_is_restricted(context: &AgentContext) -> bool {
    context.restrict_write_to().is_some()
        || context
            .mode_def
            .as_ref()
            .is_some_and(|mode| mode.tools.is_some())
}

/// Switch mode through the actor configuration FIFO.
/// @param ctx LuaCtx Invocation context.
/// @param name string Registered mode name.
/// @return (string?, string?) Committed mode name or error.
#[lua_fn(name = "set_mode")]
async fn agent_set_mode(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    name: String,
) -> mlua::Result<Pair<String>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(&lua, &ctx, &this));
    let target = try_pair!(this.manager.lookup(this.id));
    let services =
        try_pair!(orchestration::services(&lua).ok_or(AgentApiError::NoOrchestrationServices));
    try_pair!(services.validate_target(&target));
    let template = try_pair!(destination_template(&lua, &this));
    if ctx.trusted(&lua).is_err()
        && (mode_is_restricted(&template) || ctx.agent().is_some_and(mode_is_restricted))
    {
        return Ok(err_pair(AgentApiError::RestrictedModeChange));
    }
    let structured = session_state(&lua, this.id).is_some_and(|state| state.structured.is_some());
    let state_dir = try_pair!(host_state_dir(&lua));
    let ticket = try_pair!(orchestration::reserve_config_change(&*services, &target));
    let commit = ticket
        .commit_mode(
            &target,
            &template.modes,
            &name,
            &state_dir,
            None,
            async |publication, definition| {
                validate_required_output_mode(structured, Some(definition))?;
                let claim = ctx.agent_publication_claim(&lua, &target, &publication)?;
                authorize(&lua, &ctx, &this)?;
                drop(this);
                drop(ctx);
                Ok(claim)
            },
        )
        .await;
    let commit = try_pair!(commit);
    Ok((Some(commit.config.mode.id().key().to_string()), None))
}

/// Cancel existing work without closing the agent.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or error.
#[lua_fn(name = "cancel")]
fn agent_cancel(lua: &Lua, this: &LuaAgent, ctx: UserDataRef<LuaCtx>) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(lua, &ctx, this));
    try_pair!(this.manager.cancel_agent(this.id));
    Ok((Some(true), None))
}

/// Cancel existing work in this agent and its descendants.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or error.
#[lua_fn(name = "cancel_subtree")]
fn agent_cancel_subtree(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(lua, &ctx, this));
    try_pair!(this.manager.cancel_subtree(this.id));
    Ok((Some(true), None))
}

/// Permanently close this agent and its descendants.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or error.
#[lua_fn(name = "close")]
fn agent_close(lua: &Lua, this: &LuaAgent, ctx: UserDataRef<LuaCtx>) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(lua, &ctx, this));
    if let Ok(trusted) = ctx.trusted(lua) {
        let incarnation = try_pair!(trusted.target_incarnation(&this.manager.reference(this.id)));
        try_pair!(this.manager.close_incarnation(&incarnation));
    } else {
        try_pair!(this.manager.close_subtree(this.id));
    }
    retire_closed(lua);
    Ok((Some(true), None))
}

/// Retire a quiescent leaf, preserving its retained results and transcript.
/// A close still under way is waited for.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or a retirement error.
#[lua_fn(name = "retire")]
async fn agent_retire(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    let active = try_pair!(authorize(&lua, &ctx, &this));
    let manager = this.manager.clone();
    let id = this.id;
    try_pair!(match active {
        Some(active) => manager.retire(&active, id).await,
        None => manager.retire_trusted(&manager.reference(id)).await,
    });
    retire_closed(&lua);
    Ok((Some(true), None))
}

/// Close this agent at the end of the current host task, even on cancellation.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Cleanup registered.
#[lua_fn(name = "defer_close")]
fn agent_defer_close(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(lua, &ctx, this));
    let incarnation = try_pair!(this.manager.incarnation(this.id));
    try_pair!(close_at_scope_end(lua, this.manager.clone(), incarnation));
    Ok((Some(true), None))
}

/// Closes {incarnation} when the running host task ends, even on cancellation.
pub(crate) fn close_at_scope_end(
    lua: &Lua,
    manager: AgentManagerHandle,
    incarnation: AgentIncarnation,
) -> Result<(), String> {
    let sessions = lua
        .app_data_ref::<AgentOwners>()
        .map(|sessions| sessions.clone());
    let open = {
        let manager = manager.clone();
        let incarnation = incarnation.clone();
        Box::new(move || manager.incarnation_open(&incarnation))
    };
    register_defer_close_while(
        lua,
        open,
        Box::new(move || {
            if manager.close_incarnation(&incarnation).is_err() {
                return;
            }
            if let Some(sessions) = sessions {
                sessions.retire_settled();
            }
        }),
    )
}

/// Read a registered agent-scoped slot without reactivating this agent.
/// Uses the same topology authorization as makima.agent.get. Values are copied.
/// Older values return a migrated copy without journaling; slot:get journals owner migrations.
/// Unknown keys return state_slot_unavailable; session-scoped slots are rejected.
/// @param ctx LuaCtx Invocation context.
/// @param key string Plugin-qualified slot key, <plugin>/<name>.
/// @return (any?, integer|string) Value and stored revision, including nil for an absent value, or nil and error.
#[lua_fn(name = "state")]
fn agent_state(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
    key: String,
) -> mlua::Result<MultiValue> {
    compaction_guard(&ctx, None)?;
    let context = (*ctx).clone();
    drop(ctx);
    let result: Result<_, String> = (|| {
        observe(lua, &context, this)?;
        let access = context.state_access(lua)?;
        Ok(if access.target() == this.id {
            access
        } else {
            this.manager.reference(this.id).state_access()
        }
        .read_only())
    })();
    match result {
        Ok(access) => crate::api::state::retained(lua, &context, access, &key),
        Err(error) => err_pair::<LuaValue>(error).into_lua_multi(lua),
    }
}

lua_class! {
    /// A nonowning agent handle. Garbage collection never closes its actor.
    /// Reads and effects require current invocation authority; identity is context-free.
    /// A held managed handle retains authorized closed-status reads, not mutation rights.
    "makima.agent.Agent" => LuaAgent, AGENT_DOCS [
        agent_id, agent_is_live, agent_turn, agent_latest_turn, agent_status, agent_config, agent_available_models,
        agent_transcript, agent_history, agent_replace_history, agent_fork, agent_state, agent_ref, agent_send, agent_resend, agent_compact, agent_add_tool, agent_remove_tool, agent_set_model,
        agent_set_mode, agent_set_option, agent_set_pre_tool_call_hook, agent_cancel, agent_cancel_subtree, agent_close, agent_retire, agent_defer_close,
        on_turn_start, on_turn_end, on_idle, on_config_change, on_close,
        manual tool_transition, manual wake_with_tool, manual new_revision_id,
    ] extra register_methods
}
