use std::sync::{Arc, Mutex};

use makima_agent::actor::{ActorError, ActorLifecycle, ActorStatus, ConfigChange, ConfigPatch};
use makima_agent::config_change::prepare_selection;
use makima_agent::manager::RetainedTurn;
use makima_agent::session_coordinator::SessionCoordinatorHandle;
use makima_agent::session_defaults;
use makima_agent::session_options::{
    DISABLED_VALUE, ENABLED_VALUE, FAST_OPTION_ID, MODEL_OPTION_ID, SessionOptionError,
    THINKING_OPTION_ID, WORKFLOW_OPTION_ID,
};
use makima_agent::tools::ToolRegistry;
use makima_agent::{
    AgentInput, AgentRef, CurrentManagedTurn, GraphLifecycle, SubmitError, SubmitOptions,
    SubmitWhen, TranscriptRequest, TurnAdmissionOptions, TurnId, TurnOrigin, TurnProvenance,
};
use makima_domain::LockExt;
use makima_lua_macro::{lua_class, lua_fn};
use makima_providers::CompleteModelSelection;
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::defaults::DefaultsStore;
use mlua::{IntoLuaMulti, Lua, MultiValue, Table, UserDataRef, Value as LuaValue};

use super::authority::{authorize, destination_template, lookup, observe, retire_closed};
use super::projection::selection_table;
use super::subscriptions::{
    on_close__doc, on_close__register, on_config_change__doc, on_config_change__register,
    on_idle__doc, on_idle__register, on_turn_end__doc, on_turn_end__register, on_turn_start__doc,
    on_turn_start__register,
};
use super::tickets::observe_turn;
use super::tool_lifecycle::{
    new_revision_id__doc, register_methods, tool_transition__doc, wake_with_tool__doc,
};
use super::{AgentOwners, LuaAgent, LuaAgentRef, LuaAgentTurn, session_state};
use crate::agent_errors::{
    AGENT_BUSY, AGENT_CONFIG_UNAVAILABLE, NO_ORCHESTRATION_SERVICES, RESTRICTED_MODE_CHANGE,
    SESSION_LEVEL_OPTION, STALE_TURN, TYPED_OPTION_SETTER,
};
use crate::api::agent::{
    SessionProviderPreparer, ensure_agent_resident, session_model_preparer,
    validate_required_output_mode,
};
use crate::api::env::host_state_dir;
use crate::api::session::NoPreferences;
use crate::api::session_option::{ensure_validation_not_in_progress, validate_option_value};
use crate::api::util::convert::json_to_lua;
use crate::api::util::ctx::{AgentContext, LuaCtx};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::api::util::selection::selection_from_lua;
use crate::orchestration;
use crate::runtime::{
    current_managed_turn, current_plugin, in_delegated_tool, register_defer_close,
    validate_plugin_effect,
};
use crate::session_snapshot::{STATUS_CLOSED, STATUS_IDLE, STATUS_WORKING};

const MODE_KEY: &str = "mode";
const SEND_WHEN_REQUIRED: &str = "send: opts.when must be \"idle\", \"join\" or \"queue\"";
const EXISTING_ONLY_NEEDS_JOIN: &str = "send: existing_only needs when = \"join\"";
const AFTER_TURN_NEEDS_IDLE: &str = "send: after_turn needs when = \"idle\"";
const NO_SESSION_OPTIONS: &str = "agent belongs to no session with options";
const TYPED_OPTIONS: [&str; 3] = [MODEL_OPTION_ID, THINKING_OPTION_ID, FAST_OPTION_ID];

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
/// @return (table?, string?) Fields: id (string), live (boolean, whether an open resident actor exists), status ("idle", "working", or "closed", the vocabulary `makima.session` uses, which adds "needs_input"), queued (integer), active_turn (string or nil), input_tokens and output_tokens (cumulative integers). Dormant agents report live=false without reactivation. Authorized held managed handles retain a closed snapshot after graph removal.
#[lua_fn(name = "status")]
fn agent_status(lua: &Lua, this: &LuaAgent, ctx: UserDataRef<LuaCtx>) -> mlua::Result<Pair<Table>> {
    try_pair!(observe(lua, &ctx, this));
    let table = lua.create_table()?;
    table.set("id", this.identity())?;
    let node = try_pair!(
        this.manager
            .reference(this.id)
            .snapshot()
            .or_else(|error| { this.held.as_ref().map_or(Err(error), AgentRef::snapshot) })
    );
    table.set("live", this.manager.is_live(this.id))?;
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
        table.set("status", status)?;
        table.set("queued", 0)?;
        table.set("input_tokens", record.usage.total_input())?;
        table.set("output_tokens", record.usage.output)?;
        return Ok((Some(table), None));
    };
    let status = match snapshot.lifecycle {
        ActorLifecycle::Closed | ActorLifecycle::Shutdown => STATUS_CLOSED,
        ActorLifecycle::Open => match snapshot.status {
            ActorStatus::Idle => STATUS_IDLE,
            _ => STATUS_WORKING,
        },
    };
    table.set("status", status)?;
    table.set("queued", snapshot.queued)?;
    table.set("active_turn", snapshot.active_turn.map(|id| id.to_string()))?;
    table.set("input_tokens", snapshot.cumulative_usage.total_input())?;
    table.set("output_tokens", snapshot.cumulative_usage.output)?;
    Ok((Some(table), None))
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
/// @return (table?, string?) `{ version, model, mode, options }`. version is the committed config generation; model is the normalized selection `{spec, thinking, fast}` (thinking is a setting string or budget integer, disabled options are "off" and false); mode is the registered mode name; options maps every other session option id (workflow, yolo, plugin options such as `bash.auto_mode`) to its value. workflow is the agent's own; yolo and plugin options belong to the session, so a child reads its root's. The committed config is what the next turn admits; `ctx:model()` and `ctx:mode()` describe the turn already running.
#[lua_fn(name = "config")]
fn agent_config(lua: &Lua, this: &LuaAgent, ctx: UserDataRef<LuaCtx>) -> mlua::Result<Pair<Table>> {
    try_pair!(observe(lua, &ctx, this));
    if !this.manager.is_live(this.id) {
        let snapshot = try_pair!(this.manager.journal().checkpoint_snapshot());
        let view = try_pair!(snapshot.fold());
        let scope = try_pair!(
            view.scopes
                .get(&Some(this.id))
                .ok_or(AGENT_CONFIG_UNAVAILABLE)
        );
        let stored = try_pair!(scope.config.as_ref().ok_or(AGENT_CONFIG_UNAVAILABLE));
        let config = lua.create_table()?;
        config.set("version", scope.generation)?;
        let selection = CompleteModelSelection {
            spec: Arc::from(stored.model.as_str()),
            thinking: stored.thinking.map(Into::into).unwrap_or_default(),
            fast: stored.fast,
        };
        config.set(
            "model",
            json_to_lua(
                lua,
                &serde_json::to_value(selection).map_err(mlua::Error::external)?,
            )?,
        )?;
        config.set("mode", stored.mode.id.as_str())?;
        let options = lua.create_table()?;
        let root = try_pair!(this.manager.node(this.id)).root_id;
        let session_config = view
            .scopes
            .get(&Some(root))
            .and_then(|scope| scope.config.as_ref())
            .unwrap_or(stored);
        if let Ok(coordinator) = session_coordinator(lua, this) {
            for state in coordinator.read().options().options.iter() {
                let id = state.definition.id.as_ref();
                if !TYPED_OPTIONS.contains(&id) {
                    options.set(id, state.current_value.as_ref())?;
                }
            }
        } else {
            for (id, value) in &session_config.options {
                if !TYPED_OPTIONS.contains(&id.as_str()) {
                    options.set(id.as_str(), value.as_str())?;
                }
            }
        }
        options.set(WORKFLOW_OPTION_ID, toggle_value(stored.workflow))?;
        config.set("options", options)?;
        return Ok((Some(config), None));
    }
    let actor = try_pair!(this.manager.actor(this.id));
    let commit = try_pair!(actor.config_snapshot().ok_or(AGENT_CONFIG_UNAVAILABLE));
    let options = lua.create_table()?;
    if let Ok(coordinator) = session_coordinator(lua, this) {
        for state in coordinator.read().options().options.iter() {
            let id = state.definition.id.as_ref();
            if !TYPED_OPTIONS.contains(&id) {
                options.set(id, state.current_value.as_ref())?;
            }
        }
    }
    options.set(
        WORKFLOW_OPTION_ID,
        toggle_value(commit.config.settings.workflow),
    )?;
    let config = lua.create_table()?;
    config.set("version", commit.generation)?;
    config.set("model", selection_table(lua, &commit.config)?)?;
    config.set("mode", commit.config.mode.id().key())?;
    config.set("options", options)?;
    Ok((Some(config), None))
}

/// Set one option: workflow, yolo or a plugin option. Model, thinking, fast
/// and mode have typed setters (`set_model`, `set_mode`) and are refused
/// here. workflow applies to this agent. yolo and plugin options belong to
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
    if TYPED_OPTIONS.contains(&id.as_str()) || id == MODE_KEY {
        return Ok(err_pair(TYPED_OPTION_SETTER));
    }
    try_pair!(authorize(&lua, &ctx, &this));
    try_pair!(validate_plugin_effect(&lua));
    try_pair!(ensure_validation_not_in_progress(&lua));
    let target = try_pair!(this.manager.lookup(this.id));
    if try_pair!(target.snapshot()).parent_id.is_some() {
        if id != WORKFLOW_OPTION_ID {
            return Ok(err_pair(SESSION_LEVEL_OPTION));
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
    let services = orchestration::services(lua).ok_or(NO_ORCHESTRATION_SERVICES)?;
    services.validate_target(target)?;
    orchestration::commit_config_change(&*services, target, async |publication, _| {
        let claim = ctx.agent_publication_claim(lua, target, &publication)?;
        authorize(lua, &ctx, &this)?;
        drop(this);
        drop(ctx);
        let patch = ConfigPatch {
            workflow: Some(enabled),
            ..Default::default()
        };
        Ok((claim, ConfigChange::Patch(patch)))
    })
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// List authenticated, policy-filtered model spec strings without changing focus.
/// @param ctx LuaCtx Invocation context.
/// @return (table?, string?) Array of available model spec strings.
#[lua_fn(name = "available_models")]
fn agent_available_models(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<Table>> {
    try_pair!(observe(lua, &ctx, this));
    let service =
        try_pair!(orchestration::services(lua).ok_or("host model catalog is unavailable"));
    let target = try_pair!(this.manager.lookup(this.id));
    let models = try_pair!(service.available_models(&target));
    Ok((Some(lua.create_sequence_from(models)?), None))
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
    opts: Table,
) -> mlua::Result<Pair<Table>> {
    try_pair!(observe(lua, &ctx, this));
    let through_turn = opts.get::<Option<String>>("through_turn")?;
    let through_turn = try_pair!(through_turn.map(|id| id.parse::<TurnId>()).transpose());
    let snapshot = try_pair!(this.manager.transcript(
        this.id,
        TranscriptRequest {
            through_turn,
            last_messages: opts.get::<usize>("last_messages")?,
            max_bytes: opts.get::<usize>("max_bytes")?,
        }
    ));
    let table = lua.create_table()?;
    table.set("agent_id", this.identity())?;
    table.set("messages", json_to_lua(lua, &snapshot.messages)?)?;
    table.set(
        "through_turn",
        snapshot.through_turn.map(|id| id.to_string()),
    )?;
    table.set("epoch", snapshot.epoch)?;
    table.set("total_messages", snapshot.total_messages)?;
    table.set("omitted_messages", snapshot.omitted_messages)?;
    table.set("omitted_tool_groups", snapshot.omitted_tool_groups)?;
    table.set("compacted", snapshot.compacted)?;
    table.set("bytes", snapshot.bytes)?;
    table.set("truncated", snapshot.truncated)?;
    Ok((Some(table), None))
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
    message: String,
    when: SubmitWhen,
    admission: TurnAdmissionOptions,
) -> Result<LuaAgentTurn, String> {
    authorize(lua, ctx, agent)?;
    let target = agent.manager.reference(agent.id);
    target
        .actor()
        .map_err(|error| error.to_string())?
        .effective_config()
        .ok_or(AGENT_CONFIG_UNAVAILABLE)?;
    let input = AgentInput {
        message,
        images: Vec::new(),
        preamble: Vec::new(),
        prompt: None,
    };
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
        when,
        admission: TurnAdmissionOptions {
            provenance,
            ..admission
        },
        ..Default::default()
    };
    let (ticket, _) = target.submit(input, options).map_err(|error| match error {
        SubmitError::Admission(ActorError::Busy) => AGENT_BUSY.to_owned(),
        SubmitError::Admission(ActorError::StaleTurn) => STALE_TURN.to_owned(),
        other => other.to_string(),
    })?;
    Ok(LuaAgentTurn::new(agent, RetainedTurn::Ticket(ticket)))
}

/// Reads `send`'s options; a malformed table is a programmer error.
fn send_options(opts: &Table) -> mlua::Result<(SubmitWhen, TurnAdmissionOptions)> {
    let when = match opts.get::<Option<String>>("when")?.as_deref() {
        Some("idle") => SubmitWhen::Idle,
        Some("join") => SubmitWhen::Join,
        Some("queue") => SubmitWhen::Queue,
        _ => return Err(mlua::Error::runtime(SEND_WHEN_REQUIRED)),
    };
    let existing_only = opts.get::<Option<bool>>("existing_only")?;
    let after_turn = opts
        .get::<Option<String>>("after_turn")?
        .map(|id| id.parse::<TurnId>().map_err(mlua::Error::runtime))
        .transpose()?;
    if existing_only.is_some() && !matches!(when, SubmitWhen::Join) {
        return Err(mlua::Error::runtime(EXISTING_ONLY_NEEDS_JOIN));
    }
    if after_turn.is_some() && !matches!(when, SubmitWhen::Idle) {
        return Err(mlua::Error::runtime(AFTER_TURN_NEEDS_IDLE));
    }
    let options = TurnAdmissionOptions {
        existing_only: existing_only.unwrap_or_default(),
        after_turn,
        ..Default::default()
    };
    Ok((when, options))
}

/// Send a user message and get the ticket of the turn that carries it.
/// `when` decides how the message meets other work: `"idle"` admits a turn
/// only when the agent has no active, preparing or queued work; `"join"`
/// joins compatible admitted work, reaching its next safe model request
/// without interrupting a provider request or tool, or starts a turn when
/// there is none; `"queue"` queues a distinct turn behind admitted work.
/// Wait for the result with `AgentTurn:wait`.
/// A dormant agent is reactivated from its saved configuration and capabilities
/// before admission. Reactivation can fail with `not_restorable`,
/// `provider_unavailable`, `model_unavailable`, `tool_unavailable`,
/// `mcp_unavailable`, or `tool_completion_pending` while earlier writes settle.
/// A failed reactivation admits no turn.
/// @param ctx LuaCtx Invocation context.
/// @param message string User message (text only).
/// @param opts table Required `when` ("idle", "join" or "queue"). `existing_only` (join only) joins compatible work or returns busy without starting a turn. `after_turn` (idle only) must match the latest terminal turn, including failure or cancellation.
/// @return (AgentTurn?, string?) Exact-turn ticket, or an admission error. Bounded inbox rejection does not cancel accepted work.
#[lua_fn(name = "send")]
async fn agent_send(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    message: String,
    opts: Table,
) -> mlua::Result<Pair<LuaAgentTurn>> {
    let (when, options) = send_options(&opts)?;
    try_pair!(authorize(&lua, &ctx, &this));
    let agent = (*this).clone();
    drop(this);
    let context = (*ctx).clone();
    drop(ctx);
    try_pair!(ensure_agent_resident(&lua, &context, &agent).await);
    let turn = try_pair!(admit(&lua, &agent, &context, message, when, options));
    Ok((Some(turn), None))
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
) -> mlua::Result<Pair<LuaAgentTurn>> {
    try_pair!(observe(lua, &ctx, this));
    let turn_id = try_pair!(turn_id.parse::<TurnId>());
    let turn = try_pair!(observe_turn(lua, this, Some(turn_id)));
    Ok((turn.map(|turn| LuaAgentTurn::new(this, turn)), None))
}

/// Read the most recently admitted turn, including turns the runtime admitted
/// to deliver a child's result.
/// @param ctx LuaCtx Invocation context.
/// @return (AgentTurn?, string?) Exact-turn ticket, or nil without an error when no turn was admitted or it is no longer retained.
#[lua_fn(name = "latest_turn")]
fn agent_latest_turn(
    lua: &Lua,
    this: &LuaAgent,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<LuaAgentTurn>> {
    try_pair!(observe(lua, &ctx, this));
    let turn = try_pair!(observe_turn(lua, this, None));
    Ok((turn.map(|turn| LuaAgentTurn::new(this, turn)), None))
}

/// Switch model through a reserved actor configuration operation.
/// @param ctx LuaCtx Invocation context.
/// @param patch string|table Spec string or partial spec/thinking/fast selection.
/// @return (table?, string?) Complete normalized committed selection {spec, thinking, fast}, accepted as a subsequent patch subject to destination policy.
#[lua_fn(name = "set_model")]
async fn agent_set_model(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
    patch: LuaValue,
) -> mlua::Result<Pair<Table>> {
    try_pair!(authorize(&lua, &ctx, &this));
    let selection = try_pair!(selection_from_lua(&lua, patch));
    let template = try_pair!(destination_template(&lua, &this));
    let target = try_pair!(this.manager.lookup(this.id));
    let services = try_pair!(orchestration::services(&lua).ok_or(NO_ORCHESTRATION_SERVICES));
    try_pair!(services.validate_target(&target));
    let saves_default = selection.thinking.is_some()
        && this.manager.root_id().is_ok_and(|root| root == this.id)
        && lua.app_data_ref::<NoPreferences>().is_none();
    let reselection = saves_default
        .then(|| {
            let state_dir = host_state_dir(&lua).ok()?;
            let coordinator = session_coordinator(&lua, &this).ok()?;
            Some((state_dir, coordinator, target.actor().ok()?))
        })
        .flatten();
    let predecessor_thinking = Arc::new(Mutex::new(None));
    let reselection_order = reselection
        .as_ref()
        .map(|(state_dir, ..)| DefaultsStore::shared(state_dir));
    let sequence = Arc::new(Mutex::new(0));
    let commit = orchestration::commit_config_change(
        &*services,
        &target,
        async |publication, predecessor| {
            *predecessor_thinking.lock_unpoisoned() = Some(predecessor.thinking);
            if let Some(store) = &reselection_order {
                *sequence.lock_unpoisoned() = store.next_sequence();
            }
            let claim = ctx.agent_publication_claim(&lua, &target, &publication)?;
            let mut captured = template.to_tool_context();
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
    if let Some((state_dir, coordinator, root)) = reselection
        && *predecessor_thinking.lock_unpoisoned() == Some(commit.config.thinking)
    {
        session_defaults::reselect_thinking(
            &state_dir,
            &root,
            &coordinator,
            commit.config.thinking,
            *sequence.lock_unpoisoned(),
        );
    }
    Ok((Some(selection_table(&lua, &commit.config)?), None))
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
    try_pair!(authorize(&lua, &ctx, &this));
    let target = try_pair!(this.manager.lookup(this.id));
    let services = try_pair!(orchestration::services(&lua).ok_or(NO_ORCHESTRATION_SERVICES));
    try_pair!(services.validate_target(&target));
    let template = try_pair!(destination_template(&lua, &this));
    if ctx.trusted(&lua).is_err()
        && (mode_is_restricted(&template) || ctx.agent().is_some_and(mode_is_restricted))
    {
        return Ok(err_pair(RESTRICTED_MODE_CHANGE));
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
    try_pair!(authorize(lua, &ctx, this));
    try_pair!(this.manager.cancel_subtree(this.id));
    Ok((Some(true), None))
}

/// Permanently close this agent and its descendants.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or error.
#[lua_fn(name = "close")]
fn agent_close(lua: &Lua, this: &LuaAgent, ctx: UserDataRef<LuaCtx>) -> mlua::Result<Pair<bool>> {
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
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or a retirement error.
#[lua_fn(name = "retire")]
async fn agent_retire(
    lua: Lua,
    this: UserDataRef<LuaAgent>,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<bool>> {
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
    try_pair!(authorize(lua, &ctx, this));
    let manager = this.manager.clone();
    let incarnation = try_pair!(manager.incarnation(this.id));
    let sessions = lua
        .app_data_ref::<AgentOwners>()
        .map(|sessions| sessions.clone());
    try_pair!(register_defer_close(
        lua,
        Box::new(move || {
            if manager.close_incarnation(&incarnation).is_err() {
                return;
            }
            if let Some(sessions) = sessions {
                sessions.retire_settled();
            }
        })
    ));
    Ok((Some(true), None))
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
        agent_transcript, agent_state, agent_ref, agent_send, agent_add_tool, agent_remove_tool, agent_set_model,
        agent_set_mode, agent_set_option, agent_cancel, agent_cancel_subtree, agent_close, agent_retire, agent_defer_close,
        on_turn_start, on_turn_end, on_idle, on_config_change, on_close,
        manual tool_transition, manual wake_with_tool, manual new_revision_id,
    ] extra register_methods
}
