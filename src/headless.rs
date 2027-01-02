use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_agent::agent::PromptSlotSource;
use makima_agent::command::CustomCommand;
use makima_agent::mcp::McpHandle;
use makima_agent::permissions::PluginRuleStore;
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentConfig, PermissionsConfig};
use makima_commands::CommandRegistry;
use makima_config::{ProjectConfig, SessionDefaults};
use makima_domain::ModelPolicy;
use makima_domain::Timeouts;
use makima_lua::{EventHandle, SessionsElsewhere};
use makima_providers::ProviderRegistry;
use makima_providers::model::Model;

use crate::cli::Cli;

/// What print and SDK mode run with, as the startup bootstrap resolved it.
pub struct HeadlessParams {
    pub cli: Cli,
    pub cwd: PathBuf,
    pub model: Model,
    pub explicit_model: bool,
    pub config: AgentConfig,
    pub permissions_config: PermissionsConfig,
    pub timeouts: Timeouts,
    pub prompt_slots: PromptSlotSource,
    pub defaults: SessionDefaults,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    pub plugin_rules: Arc<PluginRuleStore>,
    pub project_config: ProjectConfig,
    /// `plugins.inherit.mcp`.
    pub inherit_mcp: bool,
    pub commands: Vec<CustomCommand>,
    pub command_registry: CommandRegistry,
    /// Plugin-registered session options, so a tool's options resolve here the
    /// same way they do in the TUI.
    pub session_options: SessionOptionCatalog,
    pub lua_handle: EventHandle,
    /// May have a session that cannot be opened here.
    pub elsewhere: Option<Arc<dyn SessionsElsewhere>>,
}

/// Starts the project's MCP servers and waits until their tools are listed.
/// Warns on stderr about the names in `blocked` (the config's
/// `disabled_tools`) that a server turned out not to publish.
pub(crate) async fn start_mcp(
    cwd: &Path,
    project_config: ProjectConfig,
    inherit: bool,
    commands: CommandRegistry,
    blocked: &[String],
) -> Option<McpHandle> {
    let (handle, errors) = makima_agent::mcp::start(cwd, project_config, inherit, commands).await;
    if let Some(handle) = &handle
        && let Some(warning) = handle
            .blocked_tools_warning(blocked, ToolRegistry::global())
            .await
    {
        eprintln!("warning: {warning}");
    }
    if !errors.is_empty() {
        eprintln!("MCP config error: {errors}");
    }
    handle
}
