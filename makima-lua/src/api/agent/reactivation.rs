use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use makima_agent::McpSession;
use makima_agent::actor::{EffectiveAgentConfig, ModeCeiling};
use makima_agent::agent::request_inputs::RequestInputs;
use makima_agent::cancel::CancelToken;
use makima_agent::config_change::ConfigChangeError;
use makima_agent::manager::ReactivationError;
use makima_agent::mcp::{TOOL_SEARCH_TOOL_NAME, internal_tool_name};
use makima_agent::modes;
use makima_agent::plan_state;
use makima_agent::session::options::SessionOptionError;
use makima_agent::tools::{
    Deadline, RequestTools, ToolAudience, ToolContext, ToolFilter, TurnToolBindings, TurnToolRoute,
    is_builtin_tool,
};
use makima_providers::{ModelError, ModelSelection, ModelSelectionPatch, ModelSettings};
use makima_storage::session_state::{
    SessionStateView, StoredAgentConfig, StoredAgentRecord, StoredAgentSpec, StoredForkInputs,
    StoredForkTool, StoredToolRoute,
};
use mlua::Lua;
use serde_json::Value;

use super::super::util::ctx::AgentContext;
use super::{
    ChildSettings, SessionOptions, SessionProviderPreparer, SessionTools, allowed_model,
    definition_name, prepare_model, session_model_preparer,
    structured_output::{self, StructuredOutput},
    validate_required_output_mode,
};

pub(super) struct PreparedReactivation {
    pub(super) options: SessionOptions,
    pub(super) tools: SessionTools,
    pub(super) child: ChildSettings,
    pub(super) config: EffectiveAgentConfig,
    pub(super) template: ToolContext,
    pub(super) context: AgentContext,
    pub(super) commit: Arc<Mutex<Option<Value>>>,
    pub(super) warning: Option<String>,
    /// A fork's saved request inputs, re-pinned to current registrations.
    pub(super) frozen: Option<Arc<RequestInputs>>,
}

pub(super) async fn prepare(
    lua: &Lua,
    record: &StoredAgentRecord,
    stored: Option<&StoredAgentConfig>,
    context: AgentContext,
    view: &SessionStateView,
) -> Result<PreparedReactivation, ReactivationError> {
    record
        .restorable
        .as_ref()
        .map_err(|reason| not_restorable(reason.clone()))?;
    let spec = record
        .spec
        .as_ref()
        .ok_or_else(|| not_restorable("saved spawn specification is unavailable"))?;
    let stored = stored.ok_or_else(|| not_restorable("saved configuration is unavailable"))?;
    let model = allowed_model(&context, &stored.model).map_err(|error| {
        let reason = error.to_string();
        match error {
            ModelError::UnsupportedProvider(provider) => {
                ReactivationError::ProviderUnavailable { provider, reason }
            }
            _ => ReactivationError::ModelUnavailable {
                model: stored.model.clone(),
                reason,
            },
        }
    })?;
    let catalog_contains_model = || {
        context
            .providers
            .listings()
            .find(|provider| provider.id == model.id.provider.as_ref())
            .is_some_and(|provider| provider.models.iter().any(|info| *info.id == *model.id.id))
    };
    if !catalog_contains_model() {
        let mut warnings = Vec::new();
        let (answered, own_answer) = flume::bounded(1);
        let refresh = context.providers.fetch_all(true, |batch| {
            if batch.provider == model.id.provider && batch.answered {
                warnings = batch.warnings;
                let _ = answered.try_send(());
            }
        });
        // The other providers' answers do not matter here, and one of their
        // checks may take a minute.
        futures_lite::future::or(refresh, async {
            let _ = own_answer.recv_async().await;
        })
        .await;
        if !catalog_contains_model() {
            return Err(if warnings.is_empty() {
                ReactivationError::ModelUnavailable {
                    model: stored.model.clone(),
                    reason: "saved model is absent from the refreshed catalog".into(),
                }
            } else {
                ReactivationError::ProviderUnavailable {
                    provider: model.id.provider.to_string(),
                    reason: warnings.join("; "),
                }
            });
        }
    }
    let prepare = lua
        .app_data_ref::<SessionProviderPreparer>()
        .map(|prepare| Arc::clone(&prepare));
    let preparer = session_model_preparer(&context, prepare);
    let prepared = prepare_model(&stored.model, &context.model_policy, &preparer)
        .await
        .map_err(|error| match error {
            ConfigChangeError::Option(
                SessionOptionError::PolicyRejected(_) | SessionOptionError::UnresolvedModel(_),
            ) => ReactivationError::ModelUnavailable {
                model: stored.model.clone(),
                reason: error.to_string(),
            },
            _ => ReactivationError::Initialization(error.to_string()),
        })?;
    let modes::RestoredMode {
        mode,
        definition,
        warning,
    } = plan_state::prepare_restore_for_agent(view, record.id, &stored.mode, &context.modes)
        .map_err(|error| not_restorable(error.to_string()))?;
    let ceiling = ModeCeiling::from(spec.mode_ceiling.clone());
    ceiling
        .validate(&mode, Some(&definition))
        .map_err(|error| ReactivationError::ModeCeiling(error.to_string()))?;
    validate_required_output_mode(spec.output_schema.is_some(), Some(&definition))
        .map_err(not_restorable)?;
    let config = EffectiveAgentConfig::from_stored(stored, prepared, (mode, definition))
        .map_err(|error| not_restorable(error.to_string()))?
        .with_mode_authority(ceiling);
    let opts = ModelSettings {
        thinking: config.thinking,
        fast: config.fast,
    };
    let audience = ToolAudience::parse_name(&spec.audience)
        .ok_or_else(|| not_restorable(format!("unknown saved audience: {}", spec.audience)))?;
    let options = SessionOptions {
        selection: ModelSelectionPatch::from(ModelSelection::new(config.model.id.clone(), opts)),
        system: Some(spec.system.clone()),
        replace_system: spec.replace_system,
        messages: Vec::new(),
        tools: None,
        local_tools: None,
        name: spec.name.clone().unwrap_or_default(),
        audience,
        inherit_provider: false,
        fast: opts.fast,
        mcp: spec.mcp,
        silent: spec.silent,
        auto_deliver: spec.auto_deliver,
        show: None,
        temporary: false,
        compaction: config.compaction.clone(),
    };
    let child = ChildSettings {
        model: config.model.clone(),
        provider: Arc::clone(&config.provider),
        opts,
        mode: config.mode.clone(),
    };
    let commit = Arc::new(Mutex::new(None));
    let mut template = context.to_tool_context();
    template.apply_effective_config(&config);
    template.execution_agent_id = Some(record.id);
    template.audience = audience;
    template.managed_turn = None;
    template.cancel = CancelToken::none();
    template.deadline = Deadline::default();
    template.pending_output_limits = None;
    template.local_tool_capture = Some(Arc::clone(&commit));
    template.mcp = context
        .mcp
        .as_ref()
        .filter(|_| spec.mcp)
        .map(McpSession::fresh);
    if let Some(mcp) = &template.mcp {
        mcp.ready().await;
    }
    let spec = &permitted_spec(spec, &template);
    let (tools, frozen) = match &spec.fork {
        Some(fork) => {
            let (tools, frozen) = restore_fork_tools(spec, fork, &mut template);
            (tools, Some(frozen))
        }
        None => (restore_tools(spec, &mut template)?, None),
    };
    Ok(PreparedReactivation {
        options,
        tools,
        child,
        config,
        context: AgentContext::from(&template),
        template,
        commit,
        warning,
        frozen,
    })
}

/// The saved spec without the tools that the current configuration blocks. The
/// record itself keeps them, so a later run without the block restores them.
///
/// An allowlist and the model's capabilities speak only about registry tools,
/// so only the denylist takes MCP and host tools away, as at dispatch. A
/// blocked tool goes even when its plugin or MCP server is gone, or its absence
/// would fail the restore. A fork's `tool_search` stays, because its catalog
/// needs more than a yes or no: [`RequestInputs::restored`] renews it.
fn permitted_spec(spec: &StoredAgentSpec, template: &ToolContext) -> StoredAgentSpec {
    let filter = ToolFilter::from_config(&template.config, &template.model, &[]);
    let permits = |name: &str| {
        if template.registry.has(name) || is_builtin_tool(name) {
            filter.matches(name)
        } else {
            filter.matches_mcp(&internal_tool_name(name))
        }
    };
    let mut spec = spec.clone();
    spec.tools
        .retain(|definition| definition_name(definition).is_none_or(permits));
    if let Some(fork) = &mut spec.fork {
        fork.tools.retain(|StoredForkTool { descriptor, .. }| {
            descriptor.route == StoredToolRoute::ToolSearch || permits(&descriptor.name)
        });
    }
    spec
}

/// Resolves each saved schema of a fork to its current registration, which
/// becomes its new pin. A schema that no longer resolves is dropped, so the
/// fork no longer sends exactly what its source did.
fn restore_fork_tools(
    spec: &StoredAgentSpec,
    fork: &StoredForkInputs,
    template: &mut ToolContext,
) -> (SessionTools, Arc<RequestInputs>) {
    template.local_tools = Arc::default();
    template.turn_bindings = Arc::new(TurnToolBindings::capture(
        &template.registry,
        &template.local_tools,
        template.mcp.as_ref(),
    ));
    let inputs = RequestInputs::restored(
        spec.system.clone(),
        &fork.tools,
        &ToolFilter::from_config(&template.config, &template.model, &[]),
        Arc::clone(&template.turn_bindings),
        Arc::clone(&template.local_tools),
        template.mcp.clone(),
        Arc::clone(&template.provider),
        Arc::clone(&template.model),
        template.opts,
    );
    let request =
        RequestTools::assembled(inputs.schemas.clone(), &template.config, &template.model);
    template.tool_filter = Arc::clone(request.filter());
    template.request_tools = Some(request.clone());
    let tools = SessionTools {
        request,
        local: HashMap::new(),
        structured: None,
    };
    (tools, Arc::new(inputs))
}

fn restore_tools(
    spec: &StoredAgentSpec,
    template: &mut ToolContext,
) -> Result<SessionTools, ReactivationError> {
    let structured = spec
        .output_schema
        .clone()
        .map(StructuredOutput::compile)
        .transpose()
        .map_err(not_restorable)?;
    let mut local = HashMap::new();
    let mut definitions = spec.tools.clone();
    if let Some(structured) = &structured {
        let count = definitions
            .iter()
            .filter(|definition| definition_name(definition) == Some(structured_output::TOOL_NAME))
            .count();
        if count > 1 {
            return Err(not_restorable(
                "duplicate saved structured_output definitions",
            ));
        }
        if count == 0 {
            definitions.push(structured.definition());
        }
        local.insert(
            structured_output::TOOL_NAME.to_owned(),
            structured.local_tool(),
        );
    }
    let request =
        RequestTools::assembled(Value::Array(definitions), &template.config, &template.model);
    template.local_tools = Arc::new(local.clone());
    template.tool_filter = Arc::clone(request.filter());
    template.request_tools = Some(request.clone());
    template.turn_bindings = Arc::new(TurnToolBindings::capture(
        &template.registry,
        &template.local_tools,
        template.mcp.as_ref(),
    ));
    let mut names = HashSet::new();
    for definition in request.definitions().as_array().into_iter().flatten() {
        let name = definition_name(definition)
            .ok_or_else(|| not_restorable("saved tool definition has no name"))?;
        if !names.insert(name) {
            return Err(not_restorable(format!(
                "duplicate saved tool definition: {name}"
            )));
        }
        let available = match template.resolve_turn_route(name) {
            Some(TurnToolRoute::Native(entry)) => entry.tool.audience().contains(template.audience),
            Some(TurnToolRoute::Local(tool)) => tool.audience.contains(template.audience),
            Some(TurnToolRoute::Mcp(_) | TurnToolRoute::ToolSearch) => true,
            None => false,
        };
        if !available {
            return Err(unavailable_tool(name));
        }
    }
    Ok(SessionTools {
        request,
        local,
        structured,
    })
}

fn unavailable_tool(name: &str) -> ReactivationError {
    let internal = internal_tool_name(name);
    if name == TOOL_SEARCH_TOOL_NAME || internal.contains('.') {
        ReactivationError::McpUnavailable {
            server: internal
                .split_once('.')
                .map_or(name, |(server, _)| server)
                .to_owned(),
        }
    } else {
        ReactivationError::ToolUnavailable {
            tool: name.to_owned(),
        }
    }
}

fn not_restorable(reason: impl Into<String>) -> ReactivationError {
    ReactivationError::NotRestorable {
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_agent::manager::ReactivationError;
    use makima_agent::mcp::test_support::stub_session;
    use makima_agent::modes::{ModeDef, ModeId};
    use makima_agent::tools::registry::{ToolRegistry, ToolSource};
    use makima_agent::tools::test_support::{mock_off_tool, mock_tool, stub_ctx};
    use makima_agent::tools::{
        BASH_TOOL_NAME, READ_TOOL_NAME, ToolAudience, ToolFilter, TurnToolBindings, TurnToolRoute,
        local_tool,
    };
    use makima_agent::{AgentId, AgentMode};
    use makima_providers::{ModelInfo, test_util::offline_registry};
    use makima_storage::session_state::{
        SessionStateView, StoredAgentConfig, StoredAgentLifecycle, StoredAgentRecord,
        StoredAgentSpec, StoredForkInputs, StoredForkTool, StoredModeCeiling, StoredToolDescriptor,
        StoredToolRoute,
    };
    use mlua::Lua;
    use serde_json::{Value, json};

    use super::{permitted_spec, prepare, restore_fork_tools, restore_tools, structured_output};
    use crate::api::agent::{SessionProviderPreparer, definition_name};
    use crate::api::util::ctx::AgentContext;

    const TOOL: &str = "restored_tool";
    const GONE: &str = "gone_tool";
    const ROOT_LOCAL: &str = "root_local";
    const MCP_TOOL: &str = "server__lookup";
    const MCP_KEY: &str = "server.lookup";
    const MCP_SERVER_KEY: &str = "server.*";
    const MCP_LIKE_TOOL: &str = "plugin__tool";
    const SERVER: &str = "server";
    const SAVED_DESCRIPTION: &str = "saved description";
    const ROOT_REPLY: &str = "root handler must not be inherited";
    const PREPARE_ERROR: &str = "missing credentials for saved model";

    fn spec(tools: Vec<Value>, output_schema: Option<Value>) -> StoredAgentSpec {
        StoredAgentSpec {
            model: Default::default(),
            system: String::new(),
            replace_system: false,
            tools,
            audience: ToolAudience::MAIN.name().unwrap().into(),
            mcp: true,
            output_schema,
            name: None,
            silent: false,
            auto_deliver: true,
            inherit_provider: true,
            mode_ceiling: StoredModeCeiling {
                restrict_write_to: None,
                tools: None,
            },
            plugin: None,
            fork: None,
        }
    }

    #[test_case::test_case(false, false; "falls_back_before_admission")]
    #[test_case::test_case(true, false; "ceiling_rejects_widening")]
    #[test_case::test_case(false, true; "keeps_cached_model_prepare_error")]
    fn reactivation_restores_saved_configuration(restricted: bool, fail_prepare: bool) {
        let directory = tempfile::tempdir().unwrap();
        let blocker = directory.path().join("blocked");
        std::fs::write(&blocker, ROOT_REPLY).unwrap();
        let plan_path = blocker.join("plan.md");
        let mut template = stub_ctx(&AgentMode::Build);
        template.cwd = directory.path().into();
        template.providers = Arc::new(offline_registry(vec![(
            template.model.id.provider.as_ref(),
            vec![ModelInfo::id_only(template.model.id.id.to_string())],
        )]));
        let mut definition = ModeDef::default_for(ModeId::Plan);
        definition.restrict_write_to = Some(plan_path.clone());
        let stored = StoredAgentConfig {
            cwd: directory.path().to_string_lossy().into_owned(),
            model: template.model.id.clone(),
            thinking: None,
            fast: false,
            workflow: false,
            compaction: None,
            mode: definition.stored_snapshot(&AgentMode::Plan(plan_path.clone())),
            options: Default::default(),
        };
        let mut saved_spec = spec(Vec::new(), None);
        saved_spec.mode_ceiling.restrict_write_to = restricted.then_some(plan_path);
        let record = StoredAgentRecord {
            id: AgentId::generate(),
            parent: None,
            depth: 0,
            transcript_key: String::new(),
            lifecycle: StoredAgentLifecycle::Open,
            ancestry_unknown: false,
            label: None,
            spawned_by_tool_use_id: None,
            spec: Some(saved_spec),
            restorable: Ok(()),
            usage: Default::default(),
            created_seq: 0,
            updated_seq: 0,
            legacy: false,
        };
        let before = serde_json::to_vec(&record).unwrap();
        let lua = Lua::new();
        let provider = Arc::clone(&template.provider);
        let preparer: SessionProviderPreparer = Arc::new(move |model| {
            if fail_prepare {
                Err(PREPARE_ERROR.into())
            } else {
                Ok((model, Arc::clone(&provider)))
            }
        });
        lua.set_app_data(preparer);
        let restored = smol::block_on(prepare(
            &lua,
            &record,
            Some(&stored),
            AgentContext::from(&template),
            &SessionStateView::default(),
        ));
        if fail_prepare {
            assert!(
                matches!(restored, Err(ReactivationError::Initialization(reason))
                if reason == format!("model preparation failed: {PREPARE_ERROR}"))
            );
        } else if restricted {
            assert!(matches!(restored, Err(ReactivationError::ModeCeiling(_))));
        } else {
            let restored = restored.unwrap();
            assert!(makima_agent::modes::is_read_only_fallback(
                &restored.config.mode
            ));
            assert_eq!(restored.config.mode_def.unwrap().tools, Some(Vec::new()));
            assert!(restored.warning.is_some());
            assert!(makima_agent::modes::is_read_only_fallback(
                &restored.template.mode
            ));
        }
        assert_eq!(serde_json::to_vec(&record).unwrap(), before);
    }

    #[test]
    fn rebinds_current_registry_handler_without_root_restrictions_or_definition_changes() {
        let mut template = stub_ctx(&AgentMode::Build);
        template.audience = ToolAudience::MODEL;
        template.registry = Arc::new(ToolRegistry::new());
        template
            .registry
            .register(
                mock_tool(TOOL, ToolAudience::MODEL),
                ToolSource::Lua {
                    plugin: TOOL.into(),
                },
            )
            .unwrap();
        template.turn_bindings = Arc::new(TurnToolBindings::capture(
            &template.registry,
            &template.local_tools,
            None,
        ));
        let stale = Arc::clone(&template.turn_bindings);
        template.registry.clear_plugin(TOOL);
        template
            .registry
            .register(
                mock_tool(TOOL, ToolAudience::MODEL),
                ToolSource::Lua {
                    plugin: TOOL.into(),
                },
            )
            .unwrap();
        template.tool_filter = Arc::new(ToolFilter::only(Vec::new()));
        let definitions = vec![
            json!({"name": TOOL, "description": SAVED_DESCRIPTION, "input_schema": {"type": "object", "properties": {"old_field": {"type": "string"}}}}),
        ];
        let tools = restore_tools(&spec(definitions.clone(), None), &mut template).unwrap();
        assert_eq!(tools.request.definitions(), &Value::Array(definitions));
        assert!(!stale.is_current(TOOL, &template.registry, &template.local_tools, None));
        assert!(matches!(
            template.resolve_turn_route(TOOL),
            Some(TurnToolRoute::Native(_))
        ));
        assert!(template.tool_filter.matches(TOOL));
    }

    /// Each saved schema of a fork is bound to its current registration; a
    /// schema whose tool, server or local handler is gone or off is dropped,
    /// and so is an attachment, which only its live owner could re-pin.
    #[test]
    fn fork_reactivation_drops_unresolved_schemas() {
        const OFF: &str = "off_tool";
        const FROZEN_SYSTEM: &str = "frozen fork system";
        let mut template = stub_ctx(&AgentMode::Build);
        template.registry = Arc::new(ToolRegistry::new());
        for tool in [
            mock_tool(TOOL, ToolAudience::MODEL),
            mock_off_tool(OFF, ToolAudience::MODEL),
        ] {
            let plugin = TOOL.into();
            template
                .registry
                .register(tool, ToolSource::Lua { plugin })
                .unwrap();
        }
        template.mcp = Some(stub_session(&[("server.lookup", SAVED_DESCRIPTION)]).fresh());
        let saved = |name: &str, route: StoredToolRoute, mcp_server: Option<&str>| StoredForkTool {
            schema: json!({"name": name, "description": SAVED_DESCRIPTION}),
            descriptor: StoredToolDescriptor {
                route,
                name: name.into(),
                mcp_server: mcp_server.map(Into::into),
                attachment: None,
            },
        };
        let kept = vec![
            saved(TOOL, StoredToolRoute::Native, None),
            saved(MCP_TOOL, StoredToolRoute::Mcp, Some(SERVER)),
        ];
        let fork = StoredForkInputs {
            tools: [
                kept.clone(),
                vec![
                    saved(GONE, StoredToolRoute::Native, None),
                    saved(OFF, StoredToolRoute::Native, None),
                    saved(ROOT_LOCAL, StoredToolRoute::Local, None),
                    saved(TOOL, StoredToolRoute::Attachment, None),
                ],
            ]
            .concat(),
        };
        let mut fork_spec = spec(Vec::new(), None);
        fork_spec.system = FROZEN_SYSTEM.into();
        let (tools, frozen) = restore_fork_tools(&fork_spec, &fork, &mut template);
        assert_eq!(frozen.system, FROZEN_SYSTEM);
        assert_eq!(frozen.stored_tools(), kept);
        assert_eq!(tools.request.definitions(), &frozen.schemas);
        assert!(tools.local.is_empty());
        assert!(matches!(
            template.resolve_turn_route(TOOL),
            Some(TurnToolRoute::Native(_))
        ));
        assert!(template.tool_filter.matches(MCP_TOOL) && !template.tool_filter.matches(GONE));
    }

    #[test_case::test_case(&[], &[TOOL, GONE], &[READ_TOOL_NAME, MCP_LIKE_TOOL, BASH_TOOL_NAME, MCP_TOOL, structured_output::TOOL_NAME]; "denylist")]
    #[test_case::test_case(&[], &[MCP_KEY], &[READ_TOOL_NAME, TOOL, MCP_LIKE_TOOL, GONE, BASH_TOOL_NAME, structured_output::TOOL_NAME]; "mcp_tool")]
    #[test_case::test_case(&[READ_TOOL_NAME], &[MCP_SERVER_KEY, "plugin.*"], &[READ_TOOL_NAME, GONE, structured_output::TOOL_NAME]; "allowlist_and_mcp_servers")]
    #[test_case::test_case(&[], &["plugin.*"], &[READ_TOOL_NAME, TOOL, MCP_LIKE_TOOL, GONE, BASH_TOOL_NAME, MCP_TOOL, structured_output::TOOL_NAME]; "server_named_like_a_plugin_tool")]
    #[test_case::test_case(&[READ_TOOL_NAME], &[], &[READ_TOOL_NAME, GONE, MCP_TOOL, structured_output::TOOL_NAME]; "allowlist")]
    fn permitted_spec_leaves_out_blocked_tools(allowed: &[&str], denied: &[&str], kept: &[&str]) {
        let mut template = stub_ctx(&AgentMode::Build);
        template.registry = Arc::new(ToolRegistry::new());
        let registered = [READ_TOOL_NAME, TOOL, MCP_LIKE_TOOL];
        for name in registered {
            let plugin = name.into();
            template
                .registry
                .register(
                    mock_tool(name, ToolAudience::MODEL),
                    ToolSource::Lua { plugin },
                )
                .unwrap();
        }
        let owned = |names: &[&str]| names.iter().map(|name| (*name).into()).collect();
        template.config.allowed_tools = owned(allowed);
        template.config.disabled_tools = owned(denied);
        let unregistered = [GONE, BASH_TOOL_NAME, MCP_TOOL, structured_output::TOOL_NAME];
        let saved = [&registered[..], &unregistered]
            .concat()
            .iter()
            .map(|name| json!({"name": name}))
            .collect();
        let permitted = permitted_spec(&spec(saved, None), &template);
        let names: Vec<_> = permitted.tools.iter().filter_map(definition_name).collect();
        assert_eq!(names, kept);
    }

    #[test_case::test_case(ToolAudience::empty(); "private")]
    #[test_case::test_case(ToolAudience::INTERPRETER; "wrong_audience")]
    fn saved_native_tool_cannot_restore_without_child_audience(audience: ToolAudience) {
        let mut template = stub_ctx(&AgentMode::Build);
        template.audience = ToolAudience::MAIN;
        template.registry = Arc::new(ToolRegistry::new());
        template
            .registry
            .register(
                mock_tool(TOOL, audience),
                ToolSource::Lua {
                    plugin: TOOL.into(),
                },
            )
            .unwrap();
        assert!(
            matches!(restore_tools(&spec(vec![json!({"name": TOOL})], None), &mut template),
            Err(ReactivationError::ToolUnavailable { tool }) if tool == TOOL)
        );
    }

    #[test]
    fn inherited_local_handler_is_not_a_restoration_source() {
        let mut template = stub_ctx(&AgentMode::Build);
        template.local_tools = Arc::new(
            [(
                ROOT_LOCAL.into(),
                local_tool(ToolAudience::MODEL, |_, _| {
                    Box::pin(async { Ok(ROOT_REPLY.into()) })
                }),
            )]
            .into(),
        );
        template.turn_bindings = Arc::new(TurnToolBindings::capture(
            &template.registry,
            &template.local_tools,
            None,
        ));
        let result = restore_tools(
            &spec(vec![json!({"name": ROOT_LOCAL})], None),
            &mut template,
        );
        assert!(
            matches!(result, Err(ReactivationError::ToolUnavailable { tool }) if tool == ROOT_LOCAL)
        );
        assert!(template.local_tools.is_empty());
    }

    #[test_case::test_case(false; "append_missing_definition")]
    #[test_case::test_case(true; "preserve_saved_definition")]
    fn structured_output_rebuilds_one_handler_and_one_definition(saved_definition: bool) {
        let mut template = stub_ctx(&AgentMode::Build);
        template.audience = ToolAudience::MODEL;
        let schema = json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]});
        let definitions = if saved_definition {
            vec![
                json!({"name": structured_output::TOOL_NAME, "description": SAVED_DESCRIPTION, "input_schema": schema}),
            ]
        } else {
            Vec::new()
        };
        let tools = restore_tools(&spec(definitions.clone(), Some(schema)), &mut template).unwrap();
        assert_eq!(tools.request.definitions().as_array().unwrap().len(), 1);
        if saved_definition {
            assert_eq!(tools.request.definitions(), &Value::Array(definitions));
        }
        assert!(tools.structured.is_some());
        assert_eq!(tools.local.len(), 1);
        assert!(matches!(
            template.resolve_turn_route(structured_output::TOOL_NAME),
            Some(TurnToolRoute::Local(_))
        ));
        tools
            .structured
            .as_ref()
            .unwrap()
            .begin_turn(Default::default());
        let handler = &tools.local[structured_output::TOOL_NAME].handler;
        assert!(smol::block_on(handler(json!({"answer": "done"}), template.clone())).is_ok());
        assert_eq!(
            tools.structured.unwrap().reports(),
            vec![json!({"answer": "done"})]
        );
    }

    #[test_case::test_case(false; "missing_mcp")]
    #[test_case::test_case(true; "current_mcp")]
    fn rebinds_mcp_names_or_returns_server_error(available: bool) {
        let mut template = stub_ctx(&AgentMode::Build);
        if available {
            template.mcp = Some(stub_session(&[("server.lookup", SAVED_DESCRIPTION)]).fresh());
        }
        let definitions = vec![json!({"name": MCP_TOOL, "description": SAVED_DESCRIPTION})];
        let result = restore_tools(&spec(definitions.clone(), None), &mut template);
        if available {
            assert_eq!(
                result.unwrap().request.definitions(),
                &Value::Array(definitions)
            );
            assert!(matches!(
                template.resolve_turn_route(MCP_TOOL),
                Some(TurnToolRoute::Mcp(_))
            ));
        } else {
            assert!(
                matches!(result, Err(ReactivationError::McpUnavailable { server }) if server == SERVER)
            );
        }
    }

    #[test]
    fn structured_output_without_saved_schema_cannot_reuse_root_handler() {
        let mut template = stub_ctx(&AgentMode::Build);
        let root_structured =
            structured_output::StructuredOutput::compile(json!({"type": "object"})).unwrap();
        template.local_tools = Arc::new(
            [(
                structured_output::TOOL_NAME.into(),
                root_structured.local_tool(),
            )]
            .into(),
        );
        let result = restore_tools(
            &spec(vec![json!({"name": structured_output::TOOL_NAME})], None),
            &mut template,
        );
        assert!(
            matches!(result, Err(ReactivationError::ToolUnavailable { tool }) if tool == structured_output::TOOL_NAME)
        );
    }
}
