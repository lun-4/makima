use crate::BUNDLE;
use std::path::PathBuf;
use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::Context;

use makima_agent::stop::{Deferral, StopRequest};
use makima_agent::{command, model_tiers, tools::ToolRegistry};
use makima_cli::{Front, run_until_stopped};
use makima_config::load_env_files;
use makima_config::project::{self, TrustMode};
use makima_lua::PluginHost;
use makima_lua::ui_sink::{HeadlessUi, HostUi};
use makima_providers::ModelId;
use makima_storage::StateDir;

use crate::cli::Cli;
use crate::setup;
use crate::storage_setup::open_store_or_warn;

pub fn run(
    cli: &Cli,
    cwd: PathBuf,
    model_arg: Option<ModelId>,
    trust_mode: TrustMode,
) -> Result<()> {
    run_until_stopped(Front::Client, |stop, deferral| {
        serve(cli, cwd, model_arg, trust_mode, stop, deferral)
    })
}

fn serve(
    cli: &Cli,
    cwd: PathBuf,
    model_arg: Option<ModelId>,
    trust_mode: TrustMode,
    stop: &StopRequest,
    deferral: &mut Option<Deferral>,
) -> Result<()> {
    let storage = StateDir::resolve().context("resolve data directory")?;
    open_store_or_warn(&cli.storage_selection()?, &storage)?;

    let elsewhere = crate::ukai::sessions(cli, &storage);
    let trust = project::resolve(&storage, &cwd, trust_mode);
    load_env_files(&trust.project_config);

    let command_registry = makima_commands::CommandRegistry::new();
    let mut plugin_host = PluginHost::with_command_registry(
        BUNDLE,
        Arc::clone(ToolRegistry::global()),
        command_registry.clone(),
        !cli.no_jit,
        HostUi::Sink(Box::new(HeadlessUi)),
    )
    .context("initialize lua plugin host")?;

    let mut warnings: Vec<String> = trust.warning.clone().into_iter().collect();
    let config = super::load_config(&plugin_host, cli, &trust.project_config, &mut warnings)?;
    let standard_commands = command::StandardCommands::register(
        &command_registry,
        &command::discover_commands(&cwd, &trust.project_config, &config.plugins),
    )
    .context("register standard commands")?;
    for warning in &warnings {
        eprintln!("warning: {warning}");
    }

    super::start_logging_and_load_builtins(&mut plugin_host, &config)
        .context("load builtin plugins")?;

    let timeouts = makima_domain::Timeouts::from(&config.provider);
    let providers = plugin_host
        .provider_registry(timeouts, model_tiers::load(&storage))
        .context("build provider registry")?;

    let model_arg = model_arg.as_ref().or(cli.model.as_ref());
    let model = setup::resolve_model(&providers, model_arg, None, &config.provider, &storage)?;

    for warning in super::unmatched_permission_rules(&config.permissions, ToolRegistry::global()) {
        eprintln!("warning: {warning}");
    }
    super::check_disallowed_tools(cli, ToolRegistry::global())?;

    let lua_event_handle = plugin_host.event_handle();
    let yolo = config.permissions.yolo;
    *deferral = Some(stop.defer());

    let result = makima_acp::run(makima_acp::AcpParams {
        model,
        model_explicit: model_arg.is_some(),
        config: config.agent,
        permissions_config: config.permissions,
        timeouts,
        initial_wd: cwd,
        storage,
        prompt_slots: lua_event_handle.prompt_slot_source(),
        yolo,
        defaults: config.session_defaults,
        system_prompt_override: cli.system_prompt.clone(),
        append_system_prompt: cli.append_system_prompt.clone(),
        model_policy: Arc::new(config.provider.model_policy.clone()),
        providers,
        plugin_rules: plugin_host.plugin_rules(),
        lua_event_handle,
        command_registry,
        trust_mode,
        trust_policy: Arc::new(config.trust),
        inherit_mcp: config.plugins.inherits_mcp(),
        elsewhere,
        stop: stop.clone(),
    });
    drop(standard_commands);
    result
}
