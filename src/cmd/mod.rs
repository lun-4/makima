mod acp;
mod handshake;
mod launcher;
mod stack;
mod storage;
mod subcmd;
mod tui;
mod ukai;
mod worker;

use std::env;
use std::io;
use std::path::PathBuf;

use color_eyre::Result;
use color_eyre::eyre::{Context, bail};

use makima_agent::mcp::{TOOL_SEARCH_TOOL_NAME, internal_tool_name};
use makima_agent::model_tiers;
use makima_agent::tools::ToolRegistry;
use makima_config::env::ClientEnv;
use makima_config::project::ProjectConfig;
use makima_config::{
    Config, PermissionsConfig, StorageConfig, is_valid_server_name, load_permissions,
};
use makima_lua::{PluginError, PluginHost};
use makima_storage::StateDir;
use makima_ui::UkaiParams;
use tracing::warn;

use ukai_daemon::Web;

use crate::cli::{
    AuthAction, Cli, Command, McpAction, StorageAction, TrustAction, WebAddress, tool_name_forms,
};
use crate::project_trust;
use crate::storage_setup::open_store_or_warn;
use crate::{logging, update};

const CWD_ERR: &str = "cannot read the current directory (was it deleted?)";
const UNMATCHED_RULE_WARNING: &str = "permission rule matches no tool in this project";
const UNKNOWN_DISALLOWED_ERR: &str =
    "--disallowed-tools names a tool that no loaded plugin provides";
const MCP_DISALLOWED_ERR: &str = "--disallowed-tools does not support MCP tools yet";

fn startup_cwd() -> Result<PathBuf> {
    env::current_dir().context(CWD_ERR)
}

/// Seed `plugins.bash.auto_mode` so the loaded bash plugin classifies every
/// command. Call after `into_config`, before `load_builtins`.
pub fn seed_automode(config: &mut makima_config::Config, automode: bool) {
    if automode {
        config
            .plugins
            .opts
            .entry("bash".into())
            .or_default()
            .insert("auto_mode".into(), serde_json::Value::Bool(true));
    }
}

/// The CLI overrides every mode applies on top of the loaded config, so a flag
/// cannot hold in one run path and be ignored in another. The CLI wins over the
/// config file, and `validate` runs after the overrides.
fn apply_cli_overrides(cli: &Cli, config: &mut Config) -> Result<()> {
    if cli.yolo || config.always_yolo {
        config.permissions.yolo = true;
    }
    seed_automode(config, cli.automode || config.always_automode);
    cli.apply_tool_flags(&mut config.agent)?;
    // A turn cap would cut an interactive session short, so only headless runs take it.
    if cli.print {
        config.agent.max_turns = cli.max_turns;
    }
    if let Some(secs) = cli.background_timeout {
        config.agent.background_wait_timeout_secs = secs;
    }
    config.validate()?;
    Ok(())
}

/// The one config load every mode goes through: `init.lua`, `permissions.toml`,
/// then the CLI flags and the checks that follow them.
pub fn load_config(
    plugin_host: &PluginHost,
    cli: &Cli,
    project_config: &ProjectConfig,
    warnings: &mut Vec<String>,
) -> Result<Config> {
    let mut config = plugin_host
        .load_init_files_or_skip(cli.no_plugins, project_config, warnings)
        .context("load init.lua files")?
        .unwrap_or_default()
        .into_config()
        .context("invalid config")?;
    makima_lua::set_allowed_private_hosts(&config.net.allowed_private_hosts);
    config.permissions = load_permissions(project_config)?;
    apply_cli_overrides(cli, &mut config)?;
    Ok(config)
}

/// Starts logging first, so what the bundled plugins log while they load
/// reaches the log file.
fn start_logging_and_load_builtins(
    plugin_host: &mut PluginHost,
    config: &Config,
) -> Result<(), PluginError> {
    logging::init(&config.storage, &ClientEnv::default());
    plugin_host.load_configured_builtins(config)
}

/// Logs each permission rule whose tool nothing registered, and returns it as
/// a startup warning, so a typo'd section such as `[bassh]` shows up.
/// Call once logging is up and every plugin has registered its tools.
fn unmatched_permission_rules(permissions: &PermissionsConfig) -> Vec<String> {
    let registry = ToolRegistry::global();
    permissions
        .unmatched_rules(|tool| registry.get(tool).is_some())
        .into_iter()
        .map(|rule| {
            warn!(rule, "{UNMATCHED_RULE_WARNING}");
            format!("{UNMATCHED_RULE_WARNING}: {rule}")
        })
        .collect()
}

/// Fails on a `--disallowed-tools` name that no loaded plugin registered, so a
/// script cannot carry on with a tool it meant to block. A tool that its plugin
/// registered as off passes, being blocked already. Call once every plugin has
/// registered its tools.
fn check_disallowed_tools(cli: &Cli, registry: &ToolRegistry) -> Result<()> {
    let (mcp, unknown): (Vec<&str>, Vec<&str>) = cli
        .disallowed_tools
        .iter()
        .map(String::as_str)
        .filter(|name| {
            !name.is_empty() && !tool_name_forms(name).iter().any(|form| registry.has(form))
        })
        .partition(|name| {
            *name == TOOL_SEARCH_TOOL_NAME
                || internal_tool_name(name)
                    .split_once('.')
                    .is_some_and(|(server, _)| is_valid_server_name(server))
        });
    let mut errors = Vec::new();
    if !unknown.is_empty() {
        let tools = registry.iter();
        let mut available: Vec<&str> = tools
            .iter()
            .filter(|entry| entry.tool.enabled_by_default())
            .map(|entry| entry.name())
            .collect();
        available.sort_unstable();
        errors.push(format!(
            "{UNKNOWN_DISALLOWED_ERR}: '{}'. Available tools: {}",
            unknown.join("', '"),
            available.join(", ")
        ));
    }
    if !mcp.is_empty() {
        errors.push(format!("{MCP_DISALLOWED_ERR}: '{}'", mcp.join("', '")));
    }
    if !errors.is_empty() {
        bail!(errors.join("\n"));
    }
    Ok(())
}

pub fn dispatch(mut cli: Cli) -> Result<()> {
    // `--trust` and `--no-project` hold for this process, so every entry
    // point under them reads the same shared project config the TUI would.
    // The selection is resolved only by commands that open the store, so a
    // bad MAKIMA_STORAGE_SERVER cannot break `makima update`.
    let trust_mode = cli.trust_mode();
    match cli.command.take() {
        Some(Command::Auth { action }) => {
            let storage = select_store(&cli)?;
            let (_host, providers, config) = subcmd::provider_host(
                &startup_cwd()?,
                cli.no_plugins,
                cli.no_jit,
                trust_mode,
                model_tiers::load(&storage),
            )?;
            match action {
                AuthAction::Login { provider } => subcmd::auth_login(
                    provider.as_deref(),
                    &storage,
                    &providers,
                    &config.provider.model_policy,
                )?,
                AuthAction::Logout { provider } => {
                    subcmd::auth_logout(&provider, &storage, &providers)?
                }
                AuthAction::Status => subcmd::auth_status(&storage, &providers)?,
            }
        }
        Some(Command::Index { path }) => {
            select_store(&cli)?;
            subcmd::index(
                &startup_cwd()?,
                &path,
                cli.no_plugins,
                cli.no_jit,
                trust_mode,
            )?;
        }
        Some(Command::Models { refresh }) => {
            select_store(&cli)?;
            subcmd::models(
                &startup_cwd()?,
                cli.no_plugins,
                cli.no_jit,
                refresh,
                trust_mode,
            )?
        }
        Some(Command::Sessions { json }) => {
            let storage = select_store(&cli)?;
            subcmd::sessions(&storage, json)?;
        }
        Some(Command::Mcp { action }) => {
            let storage = select_store(&cli)?;
            match action {
                McpAction::Auth { server } => {
                    subcmd::mcp_auth(&startup_cwd()?, &server, &storage, trust_mode)?
                }
                McpAction::Logout { server } => subcmd::mcp_logout(&server, &storage)?,
            }
        }
        Some(Command::Update { yes, no_color }) => {
            update::update(yes, no_color).map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
        }
        Some(Command::Rollback) => {
            update::rollback().map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
        }
        Some(Command::Acp {
            model,
            yolo,
            automode,
        }) => {
            cli.yolo |= yolo;
            cli.automode |= automode;
            acp::run(&cli, startup_cwd()?, model, trust_mode)?;
        }
        Some(Command::Daemon {
            action: Some(action),
            ..
        }) => {
            let storage = StateDir::resolve().context("resolve state directory")?;
            ukai::membership(
                action,
                &storage,
                &mut io::stdin().lock(),
                &mut io::stdout().lock(),
            )?;
        }
        Some(Command::Daemon {
            listen,
            advertise,
            relay,
            no_discovery,
            no_local_discovery,
            web: WebAddress(web),
            phone_page,
            projects_dir,
            action: None,
        }) => {
            let storage = StateDir::resolve().context("resolve state directory")?;
            let config = subcmd::global_config(&startup_cwd()?, cli.no_plugins, cli.no_jit)?;
            logging::init(&config.storage, &ClientEnv::default());
            ukai::daemon(
                &storage,
                listen,
                advertise,
                ukai::Reach {
                    network: ukai::network(relay, no_discovery, no_local_discovery),
                    web: Web {
                        listen: web,
                        phone_page,
                    },
                },
                projects_dir,
            )?;
        }
        Some(Command::Ukai { action: None }) => {
            let state = select_store(&cli)?;
            logging::init(&StorageConfig::default(), &ClientEnv::default());
            let cwd = startup_cwd()?;
            makima_ui::run_ukai(UkaiParams { state, cwd }).context("run the ukai TUI")?;
        }
        Some(Command::Ukai {
            action: Some(action),
        }) => {
            let storage = StateDir::resolve().context("resolve state directory")?;
            ukai::run(
                action,
                &storage,
                &mut io::stdin().lock(),
                &mut io::stdout().lock(),
            )?;
        }
        Some(Command::Storage { action }) => {
            let storage = StateDir::resolve().context("resolve state directory")?;
            storage_command(action, &cli, &storage)?;
        }
        Some(Command::Trust { action }) => {
            let storage = select_store(&cli)?;
            match action {
                TrustAction::Add { path, yes } => {
                    project_trust::add(&storage, path.as_deref(), yes)?
                }
                TrustAction::Remove { path } => project_trust::remove(&storage, path.as_deref())?,
                TrustAction::List => {
                    for decision in project_trust::list(&storage)? {
                        println!("{decision}");
                    }
                }
            }
        }
        Some(Command::Prompt {
            variant,
            plan,
            tools,
            names,
        }) => {
            select_store(&cli)?;
            subcmd::prompt(
                &startup_cwd()?,
                &variant,
                plan,
                tools,
                names,
                cli.no_plugins,
                cli.no_jit,
                trust_mode,
            )?;
        }
        Some(Command::Worker {
            beside_model,
            ask_trust,
            owned,
        }) => {
            let launch = worker::Launch {
                cwd: startup_cwd()?,
                beside: beside_model,
                asks_trust: ask_trust,
                owned,
            };
            worker::run(&cli, launch)?;
        }
        None => {
            tui::run(cli, startup_cwd()?)?;
        }
    }
    Ok(())
}

/// Opens the store the flag, the environment or a server file selects, so
/// every command that reads stored state, even only through the shared
/// state dir (trusted folders, saved models), reads the same one.
fn select_store(cli: &Cli) -> Result<StateDir> {
    let storage = StateDir::resolve().context("resolve data directory")?;
    open_store_or_warn(&cli.storage_selection()?, &storage)?;
    Ok(storage)
}

fn storage_command(action: StorageAction, cli: &Cli, storage: &StateDir) -> Result<()> {
    match action {
        StorageAction::Serve { listen, advertise } => {
            let config = subcmd::global_config(&startup_cwd()?, cli.no_plugins, cli.no_jit)?;
            logging::init(&config.storage, &ClientEnv::default());
            storage::serve(storage, listen, advertise)
        }
        StorageAction::Export { session_id } => {
            open_store_or_warn(&cli.storage_selection()?, storage)?;
            storage::export(storage, &session_id, &mut io::stdout().lock())
        }
        StorageAction::PruneArchive { yes } => {
            if open_store_or_warn(&cli.storage_selection()?, storage)?.remote {
                bail!(storage::REMOTE_PRUNE_ERR);
            }
            storage::prune_archive(
                storage,
                yes,
                &mut io::stdin().lock(),
                &mut io::stdout().lock(),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BUNDLE;
    use crate::storage_setup::{INVALID_SELECTION_ERR, STORAGE_SERVER_ENV};
    use std::collections::HashMap;
    use std::env;
    use std::sync::Arc;

    use clap::Parser;
    use test_case::test_case;

    use makima_config::{PluginsConfig, RawConfig};
    use makima_lua::ui_sink::{HeadlessUi, HostUi};

    const ALLOWED: &str = "Read";
    const ALLOWED_NORMALIZED: &str = "read";
    const DISALLOWED: &str = "Bash";
    const DISALLOWED_NORMALIZED: &str = "bash";
    const EXISTING_ALLOWED: &str = "grep";
    const EXISTING_DISALLOWED: &str = "read";
    const UNKNOWN_TOOL: &str = "Bogus";
    const CAPITALS_TOOL: &str = "myDeploy";
    const OFF_TOOL: &str = "insert_lines";
    const LOADED_PLUGINS: [&str; 4] = ["bash", "edit", "plan_submit_tool", "task"];
    const MAX_TURNS: &str = "3";
    const MAX_TURNS_VALUE: u32 = 3;
    const BACKGROUND_TIMEOUT: &str = "0";
    const BACKGROUND_TIMEOUT_VALUE: u64 = 0;
    const INVALID_STORAGE_SERVER: &str = "http://not-a-ws-url";

    /// One entry per run path, as `(global flags, subcommand)`: ACP is the only
    /// mode behind a subcommand, so its global flags must come before it.
    const MODES: [(&[&str], &[&str]); 4] = [
        (&[], &[]),
        (&["--print"], &[]),
        (&["--print", "--input-format", "stream-json"], &[]),
        (&[], &["acp"]),
    ];

    fn cli_args(global: &[&str], subcommand: &[&str], flags: &[&str]) -> Vec<String> {
        std::iter::once("makima")
            .chain(global.iter().copied())
            .chain(flags.iter().copied())
            .chain(subcommand.iter().copied())
            .map(str::to_owned)
            .collect()
    }

    fn default_config() -> Config {
        RawConfig::default().into_config().expect("default config")
    }

    fn overridden(global: &[&str], subcommand: &[&str], flags: &[&str]) -> Config {
        let args = cli_args(global, subcommand, flags);
        let mut config = default_config();
        apply_cli_overrides(&Cli::parse_from(&args), &mut config).expect("overrides apply");
        config
    }

    #[test]
    fn tool_flags_apply_in_every_mode() {
        for (global, subcommand) in MODES {
            let config = overridden(
                global,
                subcommand,
                &["--allowed-tools", ALLOWED, "--disallowed-tools", DISALLOWED],
            );
            assert_eq!(
                config.agent.allowed_tools,
                [ALLOWED_NORMALIZED],
                "{global:?}"
            );
            assert_eq!(
                config.agent.disabled_tools,
                [DISALLOWED, DISALLOWED_NORMALIZED],
                "{global:?}"
            );
        }
    }

    #[test]
    fn tool_flags_replace_the_allowlist_and_extend_the_denylist() {
        let mut config = default_config();
        config.agent.allowed_tools = vec![EXISTING_ALLOWED.into()];
        config.agent.disabled_tools = vec![EXISTING_DISALLOWED.into()];

        apply_cli_overrides(
            &Cli::parse_from(cli_args(
                &[],
                &[],
                &["--allowed-tools", ALLOWED, "--disallowed-tools", DISALLOWED],
            )),
            &mut config,
        )
        .unwrap();

        assert_eq!(config.agent.allowed_tools, [ALLOWED_NORMALIZED]);
        assert_eq!(
            config.agent.disabled_tools,
            [EXISTING_DISALLOWED, DISALLOWED, DISALLOWED_NORMALIZED]
        );
    }

    #[test]
    fn background_timeout_applies_in_every_mode() {
        for (global, subcommand) in MODES {
            let config = overridden(
                global,
                subcommand,
                &["--background-timeout", BACKGROUND_TIMEOUT],
            );
            assert_eq!(
                config.agent.background_wait_timeout_secs, BACKGROUND_TIMEOUT_VALUE,
                "{global:?}"
            );
            assert_eq!(config.agent.background_wait_limit(), None, "{global:?}");
        }
    }

    #[test_case(&[], &[], None ; "tui")]
    #[test_case(&["--print"], &[], Some(MAX_TURNS_VALUE) ; "print")]
    #[test_case(&["--print", "--input-format", "stream-json"], &[], Some(MAX_TURNS_VALUE) ; "sdk")]
    #[test_case(&[], &["acp"], None ; "acp")]
    fn max_turns_reaches_only_headless_modes(
        global: &[&str],
        subcommand: &[&str],
        expected: Option<u32>,
    ) {
        let config = overridden(global, subcommand, &["--max-turns", MAX_TURNS]);
        assert_eq!(config.agent.max_turns, expected, "{global:?}");
    }

    #[test]
    fn cli_flags_apply_on_top_of_config_defaults() {
        let mut config = default_config();
        config.always_yolo = false;
        config.always_automode = false;

        apply_cli_overrides(
            &Cli::parse_from(cli_args(&[], &[], &["--yolo", "--automode"])),
            &mut config,
        )
        .unwrap();

        assert!(config.permissions.yolo);
        assert_eq!(
            config.plugins.opts["bash"]["auto_mode"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn config_defaults_apply_without_cli_flags() {
        let mut config = default_config();
        config.always_yolo = true;
        config.always_automode = true;

        apply_cli_overrides(&Cli::parse_from(cli_args(&[], &[], &[])), &mut config).unwrap();

        assert!(config.permissions.yolo);
        assert_eq!(
            config.plugins.opts["bash"]["auto_mode"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn unknown_allowed_tool_is_rejected_in_every_mode() {
        for (global, subcommand) in MODES {
            let args = cli_args(global, subcommand, &["--allowed-tools", UNKNOWN_TOOL]);
            let mut config = default_config();
            assert!(
                apply_cli_overrides(&Cli::parse_from(&args), &mut config).is_err(),
                "{args:?}"
            );
        }
    }

    /// Runs the check with {LOADED_PLUGINS} and a user plugin's {CAPITALS_TOOL}
    /// loaded. Every other bundled plugin is off.
    fn check_disallowed(names: &str) -> Result<()> {
        let registry = Arc::new(ToolRegistry::new());
        let mut host = PluginHost::with_jit(
            BUNDLE,
            Arc::clone(&registry),
            true,
            HostUi::Sink(Box::new(HeadlessUi)),
        )
        .expect("live host boots");
        host.load_builtins(&PluginsConfig {
            enabled: true,
            names: LOADED_PLUGINS.map(str::to_owned).to_vec(),
            opts: HashMap::new(),
        })
        .expect("builtins load");
        let tool = format!(
            r#"makima.api.register_tool({{
                name = "{CAPITALS_TOOL}", description = "Deploys",
                schema = {{ type = "object", properties = {{}} }},
                handler = function() return "" end,
            }})"#
        );
        host.load_source("deploy", &tool).expect("tool registers");
        let cli = Cli::parse_from(["makima", "--disallowed-tools", names]);
        check_disallowed_tools(&cli, &registry)
    }

    #[test_case(CAPITALS_TOOL ; "plugin_tool_with_capitals")]
    #[test_case("task_spawn,plan_submit" ; "plugin_named_differently")]
    #[test_case(OFF_TOOL ; "registered_as_off")]
    #[test_case("Bash,TaskSpawn" ; "pascal_case")]
    #[test_case("" ; "empty")]
    fn known_disallowed_tools_pass(names: &str) {
        check_disallowed(names).unwrap();
    }

    #[test_case("bash,Bogus", UNKNOWN_DISALLOWED_ERR, "Bogus" ; "unknown")]
    #[test_case("webfetch", UNKNOWN_DISALLOWED_ERR, "webfetch" ; "plugin_is_disabled")]
    #[test_case("WebFetch,Task", UNKNOWN_DISALLOWED_ERR, "WebFetch', 'Task" ; "pascal_case_of_no_tool")]
    #[test_case("providers", UNKNOWN_DISALLOWED_ERR, "providers" ; "plugin_without_tools")]
    #[test_case("Bash(./run.sh:*)", UNKNOWN_DISALLOWED_ERR, "Bash(./run.sh:*)" ; "claude_code_rule")]
    #[test_case("srv.get", MCP_DISALLOWED_ERR, "srv.get" ; "mcp_qualified")]
    #[test_case("srv__get", MCP_DISALLOWED_ERR, "srv__get" ; "mcp_wire")]
    #[test_case("mcp__my_srv__get", MCP_DISALLOWED_ERR, "mcp__my_srv__get" ; "mcp_claude_code")]
    #[test_case(TOOL_SEARCH_TOOL_NAME, MCP_DISALLOWED_ERR, TOOL_SEARCH_TOOL_NAME ; "mcp_search")]
    #[test_case("srv__get,Bogus", UNKNOWN_DISALLOWED_ERR, "Bogus" ; "unknown_beside_mcp")]
    #[test_case("Bogus,srv__get", MCP_DISALLOWED_ERR, "srv__get" ; "mcp_beside_unknown")]
    fn other_disallowed_tools_fail(names: &str, error: &str, rejected: &str) {
        let message = check_disallowed(names).unwrap_err().to_string();
        assert!(
            message.contains(&format!("{error}: '{rejected}'")),
            "{message}"
        );
    }

    #[test]
    fn unknown_disallowed_tool_error_lists_the_tools_that_are_on() {
        let message = check_disallowed(UNKNOWN_TOOL).unwrap_err().to_string();
        assert!(message.contains(CAPITALS_TOOL), "{message}");
        assert!(!message.contains(OFF_TOOL), "{message}");
    }

    #[test]
    fn validation_runs_in_every_mode() {
        for (global, subcommand) in MODES {
            let mut config = default_config();
            config.agent.max_line_bytes = makima_config::MIN_LINE_BYTES - 1;
            let args = cli_args(global, subcommand, &[]);
            assert!(
                apply_cli_overrides(&Cli::parse_from(&args), &mut config).is_err(),
                "{args:?}"
            );
        }
    }

    /// The flags have to survive the real loader, not just the override step.
    #[test]
    fn load_config_applies_the_cli_overrides() {
        use tempfile::tempdir;

        let dir = tempdir().expect("tempdir");
        let mut plugin_host = PluginHost::with_jit(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            true,
            HostUi::Sink(Box::new(HeadlessUi)),
        )
        .expect("live host boots");

        let cli = Cli::parse_from(cli_args(
            &["--print"],
            &[],
            &["--allowed-tools", ALLOWED, "--max-turns", MAX_TURNS],
        ));
        let config = load_config(
            &plugin_host,
            &cli,
            &ProjectConfig::for_project(dir.path()),
            &mut Vec::new(),
        )
        .expect("config loads");

        assert_eq!(config.agent.allowed_tools, [ALLOWED_NORMALIZED]);
        assert_eq!(config.agent.max_turns, Some(MAX_TURNS_VALUE));
        plugin_host.begin_shutdown();
    }

    #[test_case(&["index", "src/main.rs"]; "index")]
    #[test_case(&["models"]; "models")]
    #[test_case(&["prompt"]; "prompt")]
    fn commands_reading_state_honor_the_storage_server_env(command: &[&str]) {
        makima_storage::paths::init_shared_for_test();
        // SAFETY: nextest runs every test in its own process, so no other
        // thread reads the environment meanwhile.
        unsafe { env::set_var(STORAGE_SERVER_ENV, INVALID_STORAGE_SERVER) };

        let result = dispatch(Cli::parse_from(cli_args(&[], command, &[])));
        unsafe { env::remove_var(STORAGE_SERVER_ENV) };

        let error = result.expect_err("an invalid storage server fails the command");
        assert!(error.to_string().contains(INVALID_SELECTION_ERR), "{error}");
    }

    #[test]
    fn invalid_storage_server_env_spares_commands_without_a_store() {
        makima_storage::paths::init_shared_for_test();
        // SAFETY: nextest runs every test in its own process, so no other
        // thread reads the environment meanwhile.
        unsafe { env::set_var(STORAGE_SERVER_ENV, INVALID_STORAGE_SERVER) };

        let error = dispatch(Cli::parse_from(["makima", "rollback"])).unwrap_err();
        unsafe { env::remove_var(STORAGE_SERVER_ENV) };

        assert!(
            !error.to_string().contains(INVALID_SELECTION_ERR),
            "{error}"
        );
    }
}
