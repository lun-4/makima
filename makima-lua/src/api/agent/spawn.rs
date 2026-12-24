use super::structured_output::StructuredOutput;
use super::{
    LOCAL_TOOLS_NOT_RESTORABLE, LuaSession, SessionProviderPreparer, UNNAMED_AGENT_LABEL,
    build_session_provider, call_local_tool, dispatch_ctx, request_tools_json, send_post,
};
use super::{LuaActorBackend, LuaActorState, SessionBlueprint, relay_session_events_scoped};
use crate::agent_errors::AgentApiError;
use crate::api::tool::ToolAudiences;
use crate::api::util::convert::messages_from_lua;
use crate::api::util::ctx::{AgentContext, LuaCtx};
use crate::api::util::lua_serde::{LuaJson, from_lua_data, table_expected, unknown_callback_key};
use crate::api::util::pair::{Pair, try_pair};
use crate::api::util::selection::selection_from_lua;
use crate::orchestration::TrustedContext;
use makima_agent::actor::{ActorBackend, AgentContextSnapshot, EffectiveAgentConfig, ModeCeiling};
use makima_agent::agent::compaction::CompactionInvocation;
use makima_agent::agent::request_inputs::{ForkSeed, RequestInputs};
use makima_agent::agent::{branched_mirror, tool_dispatch};
use makima_agent::cancel::CancelMap;
use makima_agent::context::root_context;
use makima_agent::manager::{SpawnPublication, SpawnRestoration, UsageLedger};
use makima_agent::session::coordinator::SessionCoordinatorHandle;
use makima_agent::tools::schema::sanitize_tool_input_schema;
use makima_agent::tools::{
    FileReadTracker, LocalTool, RequestTools, ToolAudience, ToolContext, ToolLive, TurnToolBindings,
};
use makima_agent::{
    AgentActorHandle, AgentId, AgentManagerHandle, AgentMode, AgentParams, AgentRef,
    CurrentManagedTurn, McpSession, ModeDef, Post, RunSettings, UNAVAILABLE_RESULT,
    close_dangling_tool_calls,
};
use makima_domain::conversation::ConversationLink;
use makima_domain::id::MakimaId;
use makima_providers::provider;
use makima_providers::{Message, Model, ModelSelection, ModelSelectionPatch, ModelSettings};
use makima_storage::session_state::{StoredAgentSpec, StoredForkInputs, StoredModeCeiling};
use mlua::{FromLua, Function, Lua, Result as LuaResult, Value as LuaValue};
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem;
use std::sync::{Arc, Mutex};
use tracing::{info, warn};

const SPAWN_OPTIONS_TYPE: &str = "spawn options";
const LOCAL_TOOL_TYPE: &str = "local tool spec";
const MODEL_KEY: &str = "model";
const MESSAGES_KEY: &str = "messages";
const LOCAL_TOOLS_KEY: &str = "local_tools";
const HANDLER_KEY: &str = "handler";

/// The data fields of `makima.agent.spawn`'s options. `model`, `messages` and
/// `local_tools` are read by hand in [`SpawnOptions`].
#[derive(Deserialize)]
struct SpawnFields {
    system: Option<SystemOption>,
    tools: Option<LuaJson>,
    name: Option<String>,
    audience: Option<String>,
    #[serde(default)]
    inherit_provider: bool,
    mcp: Option<bool>,
    #[serde(default)]
    temporary: bool,
    #[serde(default)]
    silent: bool,
    auto_deliver: Option<bool>,
    compaction: Option<String>,
    show: Option<ShowOption>,
    output_schema: Option<LuaJson>,
    #[serde(flatten)]
    unknown: BTreeMap<String, IgnoredAny>,
}

/// `system = "text"` appends to the mode prompt; `{ replace = "text" }` is the
/// whole system prompt.
#[derive(Deserialize)]
#[serde(
    untagged,
    expecting = "system must be a string or { replace = string }"
)]
enum SystemOption {
    Append(String),
    Replace { replace: String },
}

/// `show = true | false | "description"`.
#[derive(Deserialize)]
#[serde(untagged, expecting = "show must be a boolean or string")]
enum ShowOption {
    Flag(bool),
    Description(String),
}

pub(super) struct SpawnOptions {
    fields: SpawnFields,
    /// A malformed selection is reported, not raised.
    model: Option<Result<ModelSelectionPatch, String>>,
    /// Seed history; a malformed list is reported, not raised.
    messages: Option<LuaValue>,
    local_tools: Option<BTreeMap<String, LocalToolSpec>>,
}

impl FromLua for SpawnOptions {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(opts) = &value else {
            return Err(table_expected(&value, SPAWN_OPTIONS_TYPE));
        };
        let model = opts
            .get::<Option<LuaValue>>(MODEL_KEY)?
            .map(selection_from_lua);
        let messages = opts.get(MESSAGES_KEY)?;
        let local_tools = opts.get(LOCAL_TOOLS_KEY)?;
        let unknown_callback = unknown_callback_key(opts.pairs(), &[])?;
        let mut fields: SpawnFields = from_lua_data(value)?;
        fields
            .unknown
            .extend(unknown_callback.map(|key| (key, IgnoredAny)));
        Ok(Self {
            fields,
            model,
            messages,
            local_tools,
        })
    }
}

#[derive(Deserialize)]
struct LocalToolFields {
    description: Option<String>,
    input_schema: Option<LuaJson>,
    #[serde(default)]
    capture_input: bool,
    audiences: Option<ToolAudiences>,
}

/// One `local_tools` entry; `handler` is a function.
pub(super) struct LocalToolSpec {
    fields: LocalToolFields,
    handler: Option<Function>,
}

impl FromLua for LocalToolSpec {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(spec) = &value else {
            return Err(table_expected(&value, LOCAL_TOOL_TYPE));
        };
        let handler = spec.get(HANDLER_KEY)?;
        Ok(Self {
            fields: from_lua_data(value)?,
            handler,
        })
    }
}

/// Who a new session answers to: the parent agent context it inherits from and
/// the authority that must still hold after every suspension point.
pub(super) struct SessionParent {
    pub(super) context: AgentContext,
    pub(super) trusted: Option<TrustedContext>,
    pub(super) managed_turn: Option<CurrentManagedTurn>,
    pub(super) agent_id: Option<AgentId>,
    /// The compaction whose strategy spawns, which closes its temporaries.
    pub(super) compaction: Option<Arc<CompactionInvocation>>,
}

impl SessionParent {
    pub(super) fn resolve(lua: &Lua, ctx: &LuaCtx) -> Result<Self, String> {
        ctx.validate_origin(lua)?;
        let trusted = ctx.trusted(lua).ok().cloned();
        let context = Self::agent_context(lua, ctx, trusted.as_ref())?;
        let managed_turn = match (
            &context.managed_turn,
            crate::runtime::current_managed_turn(lua),
        ) {
            (Some(expected), Some(active)) if expected.same_authority(&active) => Some(active),
            (None, None) => None,
            _ => return Err(AgentApiError::ManagedAuthorityInactive.into()),
        };
        if managed_turn.is_none() && trusted.is_none() {
            return Err(AgentApiError::ManagedAuthorityInactive.into());
        }
        let agent_id = managed_turn
            .as_ref()
            .map(|current| current.agent_id())
            .or_else(|| trusted.as_ref().map(|trusted| trusted.target.id()));
        Ok(Self {
            context,
            trusted,
            managed_turn,
            agent_id,
            compaction: ctx.compaction_invocation().cloned(),
        })
    }

    pub(super) fn manager(&self) -> Option<AgentManagerHandle> {
        self.managed_turn
            .as_ref()
            .map(CurrentManagedTurn::manager)
            .or_else(|| {
                self.trusted
                    .as_ref()
                    .map(|trusted| trusted.target.manager())
            })
    }

    pub(super) fn is_temporary(&self) -> bool {
        self.manager()
            .zip(self.agent_id)
            .is_some_and(|(manager, id)| manager.is_temporary(id))
    }

    /// The admitted strategy of the parent's running turn, else the committed
    /// one of a trusted parent.
    pub(super) fn compaction(&self) -> Option<String> {
        match (&self.managed_turn, &self.trusted) {
            (Some(current), _) => current.compaction().map(str::to_owned),
            (None, Some(trusted)) => trusted
                .target
                .effective_config()
                .ok()
                .flatten()
                .and_then(|config| config.compaction.clone()),
            (None, None) => None,
        }
    }

    /// A turn ctx charges the turn's own ledger, a compaction ctx the
    /// compaction's; a trusted ctx outside any turn charges its target's
    /// cumulative usage.
    pub(super) fn usage_ledger(&self) -> UsageLedger {
        match (&self.managed_turn, &self.trusted) {
            _ if self.compaction.is_some() => {
                UsageLedger::Compaction(Arc::clone(&self.context.ledger))
            }
            (None, Some(trusted)) => UsageLedger::Agent(trusted.target.id()),
            _ => UsageLedger::Run(Arc::clone(&self.context.ledger)),
        }
    }

    pub(super) fn agent_context(
        lua: &Lua,
        ctx: &LuaCtx,
        trusted: Option<&TrustedContext>,
    ) -> Result<AgentContext, String> {
        if let Some(trusted) = trusted {
            let mut template = trusted.template.clone();
            if let Some(config) = trusted
                .target
                .effective_config()
                .map_err(|error| error.to_string())?
            {
                template.apply_effective_config(&config);
                template.cwd = config.context.cwd().to_path_buf();
            }
            if template.root_context.is_none() {
                template.root_context = root_context(&trusted.target.state_access())
                    .map_err(|error| error.to_string())?;
            }
            return Ok(AgentContext::from(&template));
        }
        dispatch_ctx(lua, ctx, "session").cloned()
    }

    pub(super) async fn ensure_root_context(
        &mut self,
        lua: &Lua,
        ctx: &LuaCtx,
    ) -> Result<(), String> {
        if let Some(trusted) = &self.trusted
            && self.context.root_context.is_none()
            && let Some(session) = &self.context.session_id
            && let Ok(coordinator) = SessionCoordinatorHandle::resolve(session.id())
        {
            let root = trusted
                .target
                .manager()
                .root()
                .map_err(|error| error.to_string())?;
            let actor = root.actor().map_err(|error| error.to_string())?;
            let recorded = coordinator
                .ensure_root_context_for_actor(&actor)
                .await
                .map_err(|error| error.to_string())?;
            self.revalidate(lua, ctx)?;
            let mut template = self.context.to_tool_context();
            template.root_context = Some(recorded);
            self.context = AgentContext::from(&template);
        }
        Ok(())
    }

    pub(super) fn revalidate(&self, lua: &Lua, ctx: &LuaCtx) -> Result<(), String> {
        ctx.validate_origin(lua)?;
        if let Some(current) = &self.managed_turn {
            current
                .validate_active()
                .map_err(|error| error.to_string())?;
        }
        if let Some(trusted) = &self.trusted {
            trusted.validate_target(lua, &trusted.target)?;
        }
        Ok(())
    }

    /// The parent's callable tool context, with turn bindings captured fresh
    /// for trusted parents, and the names it may call.
    pub(super) fn callable_tools(&self) -> (ToolContext, HashSet<String>) {
        let mut context = self.context.to_tool_context();
        if self.trusted.is_some() {
            context.turn_bindings = Arc::new(TurnToolBindings::capture(
                &context.registry,
                &context.local_tools,
                context.mcp.as_ref(),
            ));
        }
        let allowed = tool_dispatch::callable(&context)
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        (context, allowed)
    }
}

pub(super) struct SessionOptions {
    pub(super) selection: ModelSelectionPatch,
    pub(super) system: Option<String>,
    pub(super) replace_system: bool,
    /// Seed history, with dangling tool calls already closed.
    pub(super) messages: Vec<Message>,
    pub(super) tools: Option<JsonValue>,
    pub(super) local_tools: Option<BTreeMap<String, LocalToolSpec>>,
    pub(super) name: String,
    pub(super) audience: ToolAudience,
    pub(super) inherit_provider: bool,
    pub(super) fast: bool,
    pub(super) mcp: bool,
    pub(super) silent: bool,
    pub(super) auto_deliver: bool,
    /// `Some` posts a row for the child in its parent's chat, with an
    /// optional description.
    pub(super) show: Option<Option<String>>,
    /// Requested, or forced by a temporary parent; implies `silent`.
    pub(super) temporary: bool,
    /// Strategy name overriding the parent's.
    pub(super) compaction: Option<String>,
}

impl SessionOptions {
    pub(super) fn parse(
        lua: &Lua,
        opts: SpawnOptions,
        parent: &SessionParent,
    ) -> LuaResult<Result<Self, String>> {
        let SpawnOptions {
            fields,
            model,
            messages,
            local_tools,
        } = opts;
        if let Some(key) = fields
            .unknown
            .keys()
            .find(|key| ![MODEL_KEY, MESSAGES_KEY, LOCAL_TOOLS_KEY].contains(&key.as_str()))
        {
            return Ok(Err(format!(
                "{}: {key}",
                AgentApiError::UnknownSpawnOption.message()
            )));
        }
        let selection = match model {
            Some(Ok(selection)) => selection,
            Some(Err(error)) => return Ok(Err(error)),
            None => Default::default(),
        };
        let (system, replace_system) = match fields.system {
            None => (None, false),
            Some(SystemOption::Append(text)) => (Some(text), false),
            Some(SystemOption::Replace { replace }) => (Some(replace), true),
        };
        let messages = match messages {
            Some(value) => match messages_from_lua(lua, &value)? {
                Ok(mut messages) => {
                    close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);
                    messages
                }
                Err(error) => return Ok(Err(error)),
            },
            None => Vec::new(),
        };
        let tools = fields.tools.map(request_tools_json).transpose()?;
        let audience = match fields.audience {
            Some(s) => match ToolAudience::parse_name(&s) {
                Some(audience) => audience,
                None => return Ok(Err(format!("unknown audience: {s}"))),
            },
            None => parent.context.audience,
        };
        let inherit_provider = fields.inherit_provider;
        let fast = selection.settings.fast.unwrap_or(parent.context.opts.fast);
        let mcp = fields.mcp.unwrap_or(true);
        let temporary = fields.temporary || parent.is_temporary();
        let silent = temporary || fields.silent;
        let auto_deliver = fields.auto_deliver.unwrap_or(true);
        let compaction = fields.compaction;
        if let Some(name) = &compaction
            && let Err(error) = crate::api::compaction::validate_strategy(lua, name)
        {
            return Ok(Err(error));
        }
        let showable = if temporary {
            Err(AgentApiError::ShowTemporaryAgent.message())
        } else if silent {
            Err(AgentApiError::ShowSilentAgent.message())
        } else if parent.context.tool_use_id.is_some() {
            Err(AgentApiError::ShowToolAgent.message())
        } else if parent.trusted.is_none() {
            Err(AgentApiError::ShowUntrustedParent.message())
        } else {
            Ok(())
        };
        let show = match fields.show {
            None => showable.is_ok().then_some(None),
            Some(ShowOption::Flag(false)) => None,
            Some(ShowOption::Flag(true)) => match showable {
                Ok(()) => Some(None),
                Err(error) => return Ok(Err(error.into())),
            },
            Some(ShowOption::Description(description)) => {
                if let Err(error) = showable {
                    return Ok(Err(error.into()));
                }
                if description.trim().is_empty() {
                    return Ok(Err(AgentApiError::BlankPost.into()));
                }
                Some(Some(description))
            }
        };
        Ok(Ok(Self {
            selection,
            system,
            replace_system,
            messages,
            tools,
            local_tools,
            name: fields.name.unwrap_or_default(),
            audience,
            inherit_provider,
            fast,
            mcp,
            silent,
            auto_deliver,
            show,
            temporary,
            compaction,
        }))
    }
}

pub(super) fn validate_required_output_mode(
    required: bool,
    definition: Option<&ModeDef>,
) -> Result<(), String> {
    if required
        && definition
            .and_then(|definition| definition.tools.as_ref())
            .is_some_and(|tools| {
                !tools
                    .iter()
                    .any(|name| name == super::structured_output::TOOL_NAME)
            })
    {
        return Err(format!(
            "output_schema requires tool '{}' but the selected mode excludes it",
            super::structured_output::TOOL_NAME,
        ));
    }
    Ok(())
}

pub(super) struct SessionTools {
    pub(super) request: RequestTools,
    pub(super) local: HashMap<String, LocalTool>,
    pub(super) structured: Option<Arc<StructuredOutput>>,
}

impl SessionTools {
    pub(super) fn assemble(
        lua: &Lua,
        parent: &SessionParent,
        options: &SessionOptions,
        output_schema: Option<&JsonValue>,
        model: &Model,
    ) -> LuaResult<Result<Self, String>> {
        let (parent_tools, parent_allowed) = parent.callable_tools();
        let mut definitions = match &options.tools {
            Some(tools) => tools.clone(),
            None => match inherited_tool_definitions(&parent.context, model, &parent_allowed) {
                Ok(definitions) => definitions,
                Err(error) => return Ok(Err(error)),
            },
        };
        let structured = match output_schema {
            Some(schema) => match StructuredOutput::compile(schema.clone()) {
                Ok(structured) => Some(structured),
                Err(error) => return Ok(Err(error)),
            },
            None => None,
        };
        let mut local = if options.tools.is_none() {
            inherited_local_tools(&parent.context, &definitions)
        } else {
            HashMap::new()
        };
        if let Some(specs) = &options.local_tools
            && let Err(error) = add_lua_local_tools(lua, specs, &mut definitions, &mut local)?
        {
            return Ok(Err(error));
        }
        if let Some(structured) = &structured {
            if local.contains_key(super::structured_output::TOOL_NAME)
                || definition_names(&definitions)
                    .any(|name| name == super::structured_output::TOOL_NAME)
            {
                return Ok(Err(AgentApiError::StructuredOutputConflict.into()));
            }
            definitions
                .as_array_mut()
                .expect("tools checked")
                .push(structured.definition());
            local.insert(
                super::structured_output::TOOL_NAME.into(),
                structured.local_tool(),
            );
        }
        // The array is the caller's, and the filter comes out of it, so whatever
        // the caller left out is also a name this session cannot dispatch or bind
        // inside its sandbox.
        {
            let initial =
                RequestTools::assembled(definitions.clone(), &parent.context.config, model);
            let mut child_tools = parent_tools;
            child_tools.clear_request_attachments();
            child_tools.audience = options.audience;
            child_tools.tool_filter = Arc::clone(initial.filter());
            let mut allowed: HashSet<_> = tool_dispatch::callable(&child_tools)
                .into_iter()
                .map(|tool| tool.name)
                .filter(|name| parent_allowed.contains(name))
                .collect();
            allowed.extend(local.keys().cloned());
            definitions
                .as_array_mut()
                .expect("request tools are an array")
                .retain(|definition| {
                    definition_name(definition).is_some_and(|name| allowed.contains(name))
                });
        }
        Ok(Ok(Self {
            request: RequestTools::assembled(definitions, &parent.context.config, model),
            local,
            structured,
        }))
    }
}

pub(super) fn definition_name(definition: &JsonValue) -> Option<&str> {
    definition.get("name").and_then(JsonValue::as_str)
}

pub(super) fn definition_names(definitions: &JsonValue) -> impl Iterator<Item = &str> {
    definitions
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(definition_name)
}

pub(super) fn inherited_tool_definitions(
    context: &AgentContext,
    model: &Model,
    parent_allowed: &HashSet<String>,
) -> Result<JsonValue, String> {
    let filter = context
        .tool_filter
        .as_ref()
        .clone()
        .excluding(makima_agent::tools::capability_exclusions(model));
    let mut definitions = context
        .request_tools
        .as_ref()
        .ok_or("parent request tools snapshot is unavailable")?
        .definitions()
        .clone();
    if let Some(definitions) = definitions.as_array_mut() {
        definitions.retain(|definition| {
            definition_name(definition).is_some_and(|name| {
                name != super::structured_output::TOOL_NAME
                    && parent_allowed.contains(name)
                    && filter.matches(name)
            })
        });
    }
    Ok(definitions)
}

pub(super) fn inherited_local_tools(
    context: &AgentContext,
    definitions: &JsonValue,
) -> HashMap<String, LocalTool> {
    let published: HashSet<_> = definition_names(definitions).collect();
    context
        .local_tools
        .iter()
        .filter(|(name, _)| {
            name.as_str() != super::structured_output::TOOL_NAME
                && published.contains(name.as_str())
        })
        .map(|(name, tool)| (name.clone(), tool.clone()))
        .collect()
}

pub(super) fn add_lua_local_tools(
    lua: &Lua,
    specs: &BTreeMap<String, LocalToolSpec>,
    definitions: &mut JsonValue,
    local: &mut HashMap<String, LocalTool>,
) -> LuaResult<Result<(), String>> {
    let definitions = definitions.as_array_mut().expect("checked above");
    for (name, spec) in specs {
        let Some(description) = &spec.fields.description else {
            return Ok(Err(format!(
                "local_tools.{name}: 'description' is required"
            )));
        };
        let input_schema = spec
            .fields
            .input_schema
            .as_ref()
            .map_or(JsonValue::Null, |LuaJson(schema)| schema.clone());
        let sanitized_schema = sanitize_tool_input_schema(input_schema);
        let Some(handler) = spec.handler.clone() else {
            return Ok(Err(format!("local_tools.{name}: 'handler' is required")));
        };
        let capture_input = spec.fields.capture_input;
        definitions.push(serde_json::json!({
            "name": name,
            "description": description,
            "input_schema": sanitized_schema,
        }));
        let audience = spec
            .fields
            .audiences
            .map_or(ToolAudience::MODEL, |ToolAudiences(audience)| audience);
        let weak = lua.weak();
        let owner = crate::runtime::current_plugin(lua)
            .map(|(plugin, _)| crate::orchestration::plugin_authority(lua, plugin));
        let handler = lua.create_function(move |_, input: LuaValue| {
            if owner.as_ref().is_some_and(|owner| !owner.is_alive()) {
                return Err(mlua::Error::runtime(AgentApiError::InvocationExpired));
            }
            handler.call::<mlua::MultiValue>(input)
        })?;
        local.insert(
            name.clone(),
            makima_agent::tools::local_tool(audience, move |input, ctx| {
                let result = call_local_tool(
                    &weak,
                    &handler,
                    &input,
                    ctx.local_tool_capture.as_ref(),
                    capture_input,
                );
                Box::pin(async move { result })
            }),
        );
    }
    Ok(Ok(()))
}

/// Model, provider, and mode the child runs with, resolved once the provider
/// is built.
pub(super) struct ChildSettings {
    pub(super) model: Model,
    pub(super) provider: Arc<dyn provider::Provider>,
    pub(super) opts: ModelSettings,
    pub(super) mode: AgentMode,
}

impl ChildSettings {
    pub(super) fn new(
        parent: &SessionParent,
        options: &SessionOptions,
        model: Model,
        provider: Arc<dyn provider::Provider>,
    ) -> Self {
        let parent_thinking = parent.context.opts.thinking;
        let thinking = options
            .selection
            .settings
            .thinking
            .map_or(parent_thinking, |t| t.clamp_to(parent_thinking));
        let opts = model.clamp(ModelSettings {
            thinking,
            fast: options.fast,
        });
        let mode = parent.context.mode.clone();
        Self {
            model,
            provider,
            opts,
            mode,
        }
    }

    pub(super) fn mode_definition(&self, parent: &SessionParent) -> ModeDef {
        parent
            .context
            .mode_def
            .as_deref()
            .cloned()
            .unwrap_or_else(|| parent.context.modes.current(&self.mode))
    }

    pub(super) fn tool_template(
        &self,
        parent: &SessionParent,
        options: &SessionOptions,
        tools: &SessionTools,
        commit: &Arc<Mutex<Option<JsonValue>>>,
    ) -> ToolContext {
        let context = &parent.context;
        let mut template = context.to_tool_context();
        template.clear_request_attachments();
        template.model = Arc::new(self.model.clone());
        template.provider = Arc::clone(&self.provider);
        template.opts = self.opts;
        template.audience = options.audience;
        template.workflow = parent.context.workflow;
        template.mode = self.mode.clone();
        template.mode_def = Some(Arc::new(self.mode_definition(parent)));
        template.tool_filter = Arc::clone(tools.request.filter());
        template.request_tools = Some(tools.request.clone());
        template.managed_turn = None;
        template.local_tools = Arc::new(tools.local.clone());
        template.local_tool_capture = Some(Arc::clone(commit));
        template.mcp = context
            .mcp
            .as_ref()
            .filter(|_| options.mcp)
            .map(McpSession::fresh);
        template
    }

    pub(super) fn initial_config(
        &self,
        parent: &SessionParent,
        options: &SessionOptions,
    ) -> EffectiveAgentConfig {
        EffectiveAgentConfig::new(
            RunSettings {
                provider: Arc::clone(&self.provider),
                model: self.model.clone(),
                thinking: self.opts.thinking,
                fast: self.opts.fast,
                workflow: parent.context.workflow,
            },
            self.mode.clone(),
        )
        .with_mode_def(Some(self.mode_definition(parent)))
        .with_mode_authority(if let Some(trusted) = &parent.trusted {
            trusted
                .target
                .effective_config()
                .ok()
                .flatten()
                .and_then(|config| config.mode_authority())
                .or_else(|| {
                    trusted
                        .target
                        .snapshot()
                        .ok()
                        .filter(|node| node.parent_id.is_none())
                        .map(|_| ModeCeiling::default())
                })
                .unwrap_or_else(|| {
                    ModeCeiling::from_mode(&parent.context.mode, parent.context.mode_def.as_deref())
                })
        } else {
            ModeCeiling::from_mode(&self.mode, Some(&self.mode_definition(parent)))
        })
        .with_context(
            parent
                .trusted
                .as_ref()
                .and_then(|trusted| trusted.target.effective_config().ok().flatten())
                .map(|config| config.context.clone())
                .unwrap_or_else(|| AgentContextSnapshot::new(parent.context.cwd.clone())),
        )
        .with_compaction(options.compaction.clone().or_else(|| parent.compaction()))
    }
}

pub(super) fn agent_params(
    context: &AgentContext,
    agent_id: AgentId,
    model: Model,
    provider: Arc<dyn provider::Provider>,
    audience: ToolAudience,
) -> AgentParams {
    AgentParams {
        agent_id,
        provider,
        model,
        config: context.config.clone(),
        tool_output_lines: makima_config::ToolOutputLines::default(),
        permissions: Arc::clone(&context.permissions),
        session_id: context.session_id.clone(),
        mailbox: None,
        timeouts: context.timeouts,
        file_tracker: FileReadTracker::fresh(),
        prompt_slots: Arc::clone(&context.prompt_slots),
        root_context: context.root_context.clone(),
        modes: Arc::clone(&context.modes),
        subagent_cancels: Arc::new(CancelMap::new()),
        registry: Arc::clone(&context.registry),
        audience,
        question_mode: context.question_mode,
        interactive_reauth: context.interactive_reauth,
        model_policy: Arc::clone(&context.model_policy),
        providers: Arc::clone(&context.providers),
        file_write_locks: Arc::clone(&context.file_write_locks),
        offload: context.offload.clone(),
        managed_turn: None,
    }
}

/// Spawn under the active managed turn or trusted target.
#[expect(clippy::too_many_arguments)]
pub(super) async fn spawn_session_actor(
    lua: &Lua,
    parent: &SessionParent,
    state: &Arc<LuaActorState>,
    initial_config: EffectiveAgentConfig,
    initial_messages: Vec<Message>,
    lineage: Option<ConversationLink>,
    publication: SpawnPublication,
    params: impl FnOnce(AgentId) -> AgentParams,
) -> Result<(AgentActorHandle, AgentRef), String> {
    let seed = lineage.map(branched_mirror);
    let temporary = matches!(publication, SpawnPublication::Temporary(_));
    let backend = || -> Box<dyn ActorBackend> {
        Box::new(LuaActorBackend::new(
            Arc::clone(state),
            parent.context.offload.clone(),
            crate::orchestration::services(lua),
        ))
    };
    let init_params = |agent_id| {
        assert!(
            state.params.set(params(agent_id)).is_ok(),
            "session parameters must only be initialized once"
        );
    };
    let metadata = makima_agent::AgentMetadata {
        transcript_key: Some(state.ui_id.clone()),
        label: (!state.name.is_empty()).then_some(state.name.clone()),
        spawned_by_tool_use_id: parent.context.tool_use_id.clone(),
    };
    let child = if let Some(current) = &parent.managed_turn {
        current
            .manager()
            .spawn_child_with_publication(
                current,
                initial_config,
                metadata,
                initial_messages,
                seed,
                publication,
                |_| Ok::<_, String>(backend()),
            )
            .await
    } else {
        let trusted = parent.trusted.as_ref().expect("trusted spawn checked");
        trusted.validate_target(lua, &trusted.target)?;
        trusted
            .target
            .manager()
            .spawn_child_trusted_with_publication(
                &trusted.target,
                initial_config,
                metadata,
                initial_messages,
                seed,
                publication,
                |_| Ok::<_, String>(backend()),
            )
            .await
    }
    .map_err(|error| error.to_string())?;
    init_params(child.id());
    let actor = child.actor().map_err(|error| error.to_string())?;
    let bound = actor
        .configure_parent_delivery(state.auto_deliver && !state.silent)
        .map_err(|error| error.to_string())
        .and_then(|()| {
            if !temporary {
                return Ok(());
            }
            let incarnation = child
                .manager()
                .incarnation(child.id())
                .map_err(|error| error.to_string())?;
            if let Some(invocation) = &parent.compaction {
                let open = {
                    let manager = child.manager();
                    let incarnation = incarnation.clone();
                    Box::new(move || manager.incarnation_open(&incarnation))
                };
                let manager = child.manager();
                let incarnation = incarnation.clone();
                invocation.on_invalidate(
                    open,
                    Box::new(move || {
                        if let Err(error) = manager.close_incarnation(&incarnation) {
                            tracing::debug!(%error, "temporary agent was already closed on invalidation");
                        }
                    }),
                );
            }
            super::handles::close_at_scope_end(lua, child.manager(), incarnation)
        });
    if let Err(error) = bound {
        if let Err(close_error) = child.close_subtree() {
            warn!(%close_error, "failed to close an agent whose spawn could not bind");
        }
        return Err(error);
    }
    Ok((actor, child))
}

pub(super) fn register_session(
    lua: &Lua,
    sess: LuaSession,
    mut child_template: ToolContext,
) -> Result<LuaSession, String> {
    child_template.execution_agent_id = Some(sess.agent_id);
    if sess.state.template.set(child_template.clone()).is_err() {
        warn!(agent = %sess.agent_id, "spawned session already had a tool template");
    }
    if let Some(service) = crate::orchestration::services(lua)
        && let Err(error) = service.register_child_target(
            crate::orchestration::TrustedTarget {
                target: sess.agent.clone(),
                template: child_template,
            },
            sess.state.ui_id.clone(),
        )
    {
        sess.close_controlled();
        return Err(error.to_string());
    }
    Ok(sess)
}

pub(super) async fn build_session(
    lua: Lua,
    ctx: mlua::UserDataRef<LuaCtx>,
    opts: LuaValue,
) -> LuaResult<Pair<LuaSession>> {
    let mut parent = try_pair!(SessionParent::resolve(&lua, &ctx));
    let mut opts = SpawnOptions::from_lua(opts, &lua)?;
    let output_schema = opts
        .fields
        .output_schema
        .take()
        .map(|LuaJson(schema)| schema);
    let mut options = try_pair!(SessionOptions::parse(&lua, opts, &parent)?);

    let required_output = output_schema.is_some();
    let initial_mode_def = parent
        .context
        .mode_def
        .as_deref()
        .cloned()
        .unwrap_or_else(|| parent.context.modes.current(&parent.context.mode));
    try_pair!(validate_required_output_mode(
        required_output,
        Some(&initial_mode_def)
    ));
    try_pair!(parent.ensure_root_context(&lua, &ctx).await);
    let prepare = lua
        .app_data_ref::<SessionProviderPreparer>()
        .map(|p| Arc::clone(&p));
    let requested = options.selection.model_id();
    let (model, provider) = try_pair!(
        build_session_provider(
            requested.as_ref(),
            options.inherit_provider,
            &parent.context,
            prepare
        )
        .await
    );
    try_pair!(parent.revalidate(&lua, &ctx));

    let tools = try_pair!(SessionTools::assemble(
        &lua,
        &parent,
        &options,
        output_schema.as_ref(),
        &model
    )?);
    let child = ChildSettings::new(&parent, &options, model, provider);
    let commit = Arc::new(Mutex::new(None));
    let child_template = child.tool_template(&parent, &options, &tools, &commit);
    let initial_config = child.initial_config(&parent, &options);
    try_pair!(validate_required_output_mode(
        tools.structured.is_some(),
        initial_config.mode_def.as_ref(),
    ));

    let spec = StoredAgentSpec {
        model: ModelSelection::new(child.model.id.clone(), child.opts).into(),
        system: options.system.clone().unwrap_or_default(),
        replace_system: options.replace_system,
        tools: tools
            .request
            .definitions()
            .as_array()
            .cloned()
            .unwrap_or_default(),
        audience: options.audience.name().unwrap_or("model").into(),
        mcp: child_template.mcp.is_some(),
        output_schema,
        name: (!options.name.is_empty()).then(|| options.name.clone()),
        silent: options.silent,
        auto_deliver: options.auto_deliver,
        inherit_provider: options.inherit_provider,
        mode_ceiling: StoredModeCeiling::from(&initial_config.mode_authority().unwrap_or_default()),
        plugin: crate::runtime::current_plugin(&lua).map(|(plugin, _)| plugin.to_string()),
        fork: None,
    };
    let restorable = if tools
        .local
        .keys()
        .any(|name| name != super::structured_output::TOOL_NAME || tools.structured.is_none())
    {
        Err(LOCAL_TOOLS_NOT_RESTORABLE.to_owned())
    } else {
        Ok(())
    };
    let publication = if options.temporary {
        SpawnPublication::Temporary(parent.usage_ledger())
    } else {
        SpawnPublication::Durable(Some(Box::new(SpawnRestoration { spec, restorable })))
    };
    let seed = SessionSeed {
        messages: mem::take(&mut options.messages),
        commit,
        lineage: None,
        mcp: child_template.mcp.as_ref().map(McpSession::fresh),
        frozen: None,
        max_continuation_turns: None,
    };
    let session = try_pair!(
        open_session(
            &lua,
            &parent,
            options,
            tools,
            child,
            child_template,
            initial_config,
            publication,
            seed,
        )
        .await
    );
    Ok((Some(session), None))
}

/// What a new session starts with besides its options.
pub(super) struct SessionSeed {
    pub(super) messages: Vec<Message>,
    pub(super) commit: Arc<Mutex<Option<JsonValue>>>,
    pub(super) lineage: Option<ConversationLink>,
    pub(super) mcp: Option<McpSession>,
    pub(super) frozen: Option<Arc<RequestInputs>>,
    /// Replaces the setting of the same name.
    pub(super) max_continuation_turns: Option<u32>,
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn open_session(
    lua: &Lua,
    parent: &SessionParent,
    mut options: SessionOptions,
    tools: SessionTools,
    child: ChildSettings,
    child_template: ToolContext,
    initial_config: EffectiveAgentConfig,
    publication: SpawnPublication,
    seed: SessionSeed,
) -> Result<LuaSession, String> {
    let model_annotation = child.model.id.to_string();
    let model_id = child.model.id.clone();
    let audience = options.audience;
    let name = options.name.clone();
    let silent = options.silent;
    let show = options.show.take();
    let ui_id = parent
        .context
        .tool_use_id
        .clone()
        .filter(|key| {
            parent
                .manager()
                .is_none_or(|manager| !manager.transcript_key_in_use(key))
        })
        .unwrap_or_else(|| format!("session-{}", MakimaId::generate()));
    let (state, cancel_slot, sub_rx) = SessionBlueprint {
        options,
        tools,
        opts: child.opts,
        mcp: seed.mcp,
        commit: seed.commit,
        frozen: seed.frozen,
        ui_id,
        parent_event_tx: parent.context.event_tx.clone(),
        parent_agent_id: parent.agent_id,
    }
    .into_state(lua, None);
    let (actor, agent) = spawn_session_actor(
        lua,
        parent,
        &state,
        initial_config,
        seed.messages,
        seed.lineage,
        publication,
        |agent_id| {
            let mut params = agent_params(
                &parent.context,
                agent_id,
                child.model,
                child.provider,
                audience,
            );
            if let Some(turns) = seed.max_continuation_turns {
                params.config.max_continuation_turns = turns;
            }
            params
        },
    )
    .await?;
    let incarnation = agent
        .manager()
        .incarnation(agent.id())
        .map_err(|error| error.to_string())?;
    // A standalone task shows its model via SubagentInfo on the header;
    // a dispatching caller (batch) gets the same thing as a live annotation.
    if !silent && let Some(sink) = &parent.context.live_sink {
        let _ = sink.send(ToolLive::Annotation(model_annotation));
    }
    info!(%name, model = %model_id, "subagent session opened");
    smol::spawn(relay_session_events_scoped(
        sub_rx,
        parent.context.event_tx.clone(),
        Arc::clone(&state.subagent_info),
        parent.context.live_sink.clone(),
        silent,
        Some(Arc::downgrade(&state)),
    ))
    .detach();

    cancel_slot.bind(&actor);

    let sess = LuaSession {
        agent_id: actor.agent_id(),
        actor: Arc::new(actor),
        state,
        incarnation,
        agent,
        services: crate::orchestration::services(lua),
    };
    let session = register_session(lua, sess, child_template)?;
    if let (Some(description), Some(trusted)) = (show, &parent.trusted) {
        let label = if name.is_empty() {
            UNNAMED_AGENT_LABEL
        } else {
            &name
        };
        let post = Post {
            text: description.map_or_else(|| label.to_owned(), |text| format!("{label}: {text}")),
            level: Default::default(),
            agent: Some(session.agent_id.to_string()),
        };
        if let Err(error) = send_post(lua, trusted, post) {
            warn!(%name, %error, "could not show spawned agent");
        }
    }
    Ok(session)
}

/// Spawns a fork of {source} under {ctx}'s agent, like `spawn`: the copied
/// history, the source's committed mode and authorization, and request
/// inputs sent verbatim, pinned to the bindings they were published with.
pub(in crate::api::agent) async fn build_fork(
    lua: &Lua,
    ctx: &LuaCtx,
    source: &AgentRef,
    seed: ForkSeed,
    temporary: bool,
    max_continuation_turns: Option<u32>,
) -> Result<LuaSession, String> {
    let mut parent = SessionParent::resolve(lua, ctx)?;
    parent.ensure_root_context(lua, ctx).await?;
    let ForkSeed {
        messages,
        lineage,
        inputs,
        ..
    } = seed;
    let mut policy = EffectiveAgentConfig::clone(
        &*source
            .effective_config()
            .map_err(|error| error.to_string())?
            .ok_or(AgentApiError::AgentConfigUnavailable)?,
    );
    // The fork sends the captured request, so it runs on what that request
    // was sent with, not on whatever the source has committed since.
    policy.settings.provider = Arc::clone(&inputs.provider);
    policy.settings.model = Model::clone(&inputs.model);
    policy.settings.thinking = inputs.options.thinking;
    policy.settings.fast = inputs.options.fast;
    let source_template = crate::orchestration::services(lua)
        .ok_or(AgentApiError::NoOrchestrationServices)?
        .template(source)?;
    let temporary = temporary || parent.is_temporary();
    let published: HashSet<&str> = definition_names(&inputs.schemas).collect();
    let local: HashMap<String, LocalTool> = inputs
        .local_tools
        .iter()
        // The source's `structured_output` reports into the source's turn, so
        // a fork keeps the published definition but cannot call it.
        .filter(|(name, _)| {
            published.contains(name.as_str())
                && name.as_str() != super::structured_output::TOOL_NAME
        })
        .map(|(name, tool)| (name.clone(), tool.clone()))
        .collect();
    let restorable = if local.is_empty() {
        Ok(())
    } else {
        Err(LOCAL_TOOLS_NOT_RESTORABLE.to_owned())
    };
    let tools = SessionTools {
        request: RequestTools::assembled(
            inputs.schemas.clone(),
            &parent.context.config,
            &policy.model,
        ),
        local,
        structured: None,
    };
    let options = SessionOptions {
        selection: ModelSelection::new(
            policy.model.id.clone(),
            ModelSettings {
                thinking: policy.thinking,
                fast: policy.fast,
            },
        )
        .into(),
        system: Some(inputs.system.clone()),
        replace_system: true,
        messages: Vec::new(),
        tools: None,
        local_tools: None,
        name: String::new(),
        audience: source_template.audience,
        inherit_provider: false,
        fast: policy.fast,
        mcp: inputs.mcp.is_some(),
        silent: temporary,
        auto_deliver: true,
        show: None,
        temporary,
        compaction: policy.compaction.clone(),
    };
    let child = ChildSettings {
        model: policy.model.clone(),
        provider: Arc::clone(&policy.provider),
        opts: ModelSettings {
            thinking: policy.thinking,
            fast: policy.fast,
        },
        mode: policy.mode.clone(),
    };
    let commit = Arc::new(Mutex::new(None));
    let mut child_template = child.tool_template(&parent, &options, &tools, &commit);
    child_template.apply_effective_config(&policy);
    child_template.mcp = inputs.mcp.clone();
    let initial_config = EffectiveAgentConfig::clone(&policy);
    let publication = if temporary {
        SpawnPublication::Temporary(parent.usage_ledger())
    } else {
        let spec = StoredAgentSpec {
            model: options.selection.clone(),
            system: inputs.system.clone(),
            replace_system: true,
            tools: inputs.schemas.as_array().cloned().unwrap_or_default(),
            audience: options.audience.name().unwrap_or("model").into(),
            mcp: options.mcp,
            output_schema: None,
            name: None,
            silent: options.silent,
            auto_deliver: options.auto_deliver,
            inherit_provider: false,
            mode_ceiling: StoredModeCeiling::from(
                &initial_config.mode_authority().unwrap_or_default(),
            ),
            plugin: crate::runtime::current_plugin(lua).map(|(plugin, _)| plugin.to_string()),
            fork: Some(StoredForkInputs {
                tools: inputs.stored_tools(),
            }),
        };
        SpawnPublication::Durable(Some(Box::new(SpawnRestoration { spec, restorable })))
    };
    let seed = SessionSeed {
        messages,
        commit,
        lineage,
        mcp: inputs.mcp.clone(),
        frozen: Some(inputs),
        max_continuation_turns,
    };
    open_session(
        lua,
        &parent,
        options,
        tools,
        child,
        child_template,
        initial_config,
        publication,
        seed,
    )
    .await
}
