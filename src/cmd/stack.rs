//! What sessions run on: the plugin host, the configuration and the model.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use makima_agent::command::{self, CustomCommand};
use makima_agent::tools::ToolRegistry;
use makima_config::project::{self, ProjectDecision, TrustAnswer};
use makima_config::{Config, ProjectConfig, load_env_files};
use makima_domain::id::MakimaId;
use makima_domain::{ModelPolicy, Timeouts};
use makima_lua::PluginHost;
use makima_lua::ui_sink::{HeadlessUi, HostUi};
use makima_providers::model::Model;
use makima_providers::{ModelId, ModelTiers, ProviderRegistry};
use makima_storage::StateDir;
use makima_ui::AppSession;

use super::load_config;
use crate::BUNDLE;
use crate::cli::Cli;
use crate::setup;

const POLICY_GRANT_NOTICE: &str = "folder trusted by trust.paths pattern";

/// A project `.env` is loaded exactly once, when a folder that was not trusted
/// becomes trusted. Every other rebuild must leave the process env alone.
fn should_load_project_env(was_trusted: bool, now_trusted: bool) -> bool {
    !was_trusted && now_trusted
}

pub(super) struct Stack {
    pub(super) plugin_host: PluginHost,
    pub(super) config: Config,
    pub(super) commands: Vec<CustomCommand>,
    pub(super) providers: Arc<ProviderRegistry>,
    pub(super) model: Model,
    pub(super) needs_login: bool,
}

/// A [`Stack`] with how the project's trust was settled.
pub(super) struct Startup {
    pub(super) stack: Stack,
    pub(super) trust: ProjectDecision,
    pub(super) warnings: Vec<String>,
    pub(super) notice: Option<String>,
}

impl Stack {
    pub(super) fn timeouts(&self) -> Timeouts {
        Timeouts::from(&self.config.provider)
    }
}

fn discover_commands(disable: bool, cwd: &Path, project: &ProjectConfig) -> Vec<CustomCommand> {
    if disable {
        return Vec::new();
    }
    command::discover_commands(cwd, project)
}

/// Without a saved model that can be used, it takes {beside}.
fn build_stack(
    cli: &Cli,
    cwd: &Path,
    storage: &StateDir,
    tiers: &ModelTiers,
    trust: &ProjectDecision,
    beside: Option<&ModelId>,
) -> Result<(Stack, Vec<String>)> {
    let mut warnings: Vec<String> = trust.warning.clone().into_iter().collect();

    let headless = cli.print || cli.is_sdk_mode();
    let command_registry = makima_commands::CommandRegistry::new();
    let mut plugin_host = PluginHost::with_command_registry(
        BUNDLE,
        Arc::clone(ToolRegistry::global()),
        command_registry,
        !cli.no_jit,
        if headless {
            HostUi::Sink(Box::new(HeadlessUi))
        } else {
            HostUi::Frontend
        },
    )
    .context("initialize lua plugin host")?;
    // A notice raised while plugins load becomes a toast only once a
    // renderer is attached; the frontend reads the toasts opened by then.
    if !headless {
        plugin_host.attach_toast_renderer();
    }

    let config = load_config(&plugin_host, cli, &trust.project_config, &mut warnings)?;
    super::start_logging_and_load_builtins(&mut plugin_host, &config)
        .context("load builtin plugins")?;

    let commands = discover_commands(cli.no_commands, cwd, &trust.project_config);

    let providers = plugin_host
        .provider_registry(Timeouts::from(&config.provider), tiers.clone())
        .context("build provider registry")?;
    let resolved = setup::resolve_model(
        &providers,
        cli.model.as_ref(),
        beside,
        &config.provider,
        storage,
    );
    let policy = &config.provider.model_policy;
    let StartModel { model, needs_login } = start_model(resolved, &providers, policy, cli.print)?;

    Ok((
        Stack {
            plugin_host,
            config,
            commands,
            providers,
            model,
            needs_login,
        },
        warnings,
    ))
}

struct StartModel {
    model: Model,
    needs_login: bool,
}

/// What a stack starts on: {resolved}, else a placeholder under the login
/// screen. {print} has no login screen, so it fails instead.
fn start_model(
    resolved: Result<Model>,
    providers: &ProviderRegistry,
    policy: &ModelPolicy,
    print: bool,
) -> Result<StartModel> {
    let error = match resolved {
        Ok(model) => {
            return Ok(StartModel {
                model,
                needs_login: false,
            });
        }
        Err(error) => error,
    };
    match providers.startup_placeholder(policy) {
        Some(model) if !print => Ok(StartModel {
            model,
            needs_login: true,
        }),
        _ => Err(error),
    }
}

pub(super) fn initial_workspace(
    cli: &Cli,
    launch_cwd: PathBuf,
    storage: &StateDir,
) -> Result<(PathBuf, Option<MakimaId>)> {
    if cli.print || cli.is_sdk_mode() || session_picker_requested(cli) {
        return Ok((launch_cwd, None));
    }
    let session = if let Some(raw) = cli.continue_session.as_ref().and_then(|id| id.as_deref()) {
        let id: MakimaId = raw
            .parse()
            .map_err(|e| color_eyre::eyre::eyre!("invalid session id {raw:?}: {e}"))?;
        Some(AppSession::load(id, storage)?)
    } else if cli.last_session {
        match AppSession::latest(&launch_cwd.to_string_lossy(), storage) {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(%error, "failed to load latest session, starting new");
                None
            }
        }
    } else {
        None
    };
    let Some(session) = session else {
        return Ok((launch_cwd, None));
    };
    // The directory decides which config and plugins load, so it has to be known
    // before there is a worker to ask. Loading folds the durable root config into
    // `cwd`; the worker loads the session again under its lease.
    let cwd = PathBuf::from(&session.cwd);
    if !cwd.is_absolute() {
        bail!(
            "session {} has a non-absolute working directory: {}",
            session.id,
            cwd.display()
        );
    }
    Ok((cwd, Some(session.id)))
}

/// A bare `-c` (no ID) asks for the session picker; a valued flag
/// continues by ID and an absent flag starts fresh.
pub(super) fn session_picker_requested(cli: &Cli) -> bool {
    matches!(cli.continue_session, Some(None))
}

pub(super) fn build_startup_stack(
    cli: &Cli,
    cwd: &Path,
    storage: &StateDir,
    tiers: &ModelTiers,
    beside: Option<&ModelId>,
    ask_trust: impl FnOnce(&project::TrustQuestion) -> Option<TrustAnswer>,
) -> Result<Startup> {
    let mut trust = project::resolve(storage, cwd, cli.trust_mode());
    load_env_files(&trust.project_config);

    let (mut stack, mut startup_warnings) = build_stack(cli, cwd, storage, tiers, &trust, beside)?;
    let was_trusted = trust.project_config.is_trusted();
    let pattern;
    (trust, pattern) = project::apply_policy(storage, trust, &stack.config.trust);
    let notice = pattern.map(|pattern| format!("{POLICY_GRANT_NOTICE} {pattern}"));
    let asked = match (&notice, trust.state.unanswered()) {
        (None, Some(question)) if stack.config.trust.prompt => ask_trust(question),
        _ => None,
    };
    if let Some(answer) = asked {
        trust = project::apply_answer(storage, trust, answer);
    }
    if notice.is_none() && asked.is_none() {
        startup_warnings.extend(trust.state.restricted_warning());
    } else if should_load_project_env(was_trusted, trust.project_config.is_trusted()) {
        drop(stack);
        ToolRegistry::global().clear_lua();
        load_env_files(&trust.project_config);
        let (new_stack, new_warnings) = build_stack(cli, cwd, storage, tiers, &trust, beside)?;
        stack = new_stack;
        startup_warnings = new_warnings;
    } else {
        startup_warnings.extend(trust.warning.clone());
    }

    Ok(Startup {
        stack,
        trust,
        warnings: startup_warnings,
        notice,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_config::locations::PROJECT_DIR;
    use makima_config::{ProviderConfig, RawConfig};
    use makima_providers::login::AuthState;
    use makima_providers::test_util::{FakeAuth, unchecked_registry};
    use makima_providers::{ModelInfo, ModelTier};
    use makima_storage::session_state::{StoredAgentConfig, StoredModeSnapshot};
    use std::fs;
    use test_case::test_case;

    const STARTUP_MODEL: &str = "openai/gpt-5";
    const LOGGED_OUT_PROVIDER: &str = "logged-out";
    const PLACEHOLDER_ID: &str = "placeholder";
    const HEADER_MODEL: &str = "openai/gpt-4.1";
    const FOLDED_MODEL: &str = "anthropic/claude-opus-4-6";
    const LOAD_NOTICE: &str = "loaded";
    /// Notifies once every built-in plugin, the toasts plugin included, has
    /// loaded, while the stack is still being built.
    const NOTIFY_ON_LOAD: &str = r#"
        makima.api.create_autocmd("PluginsLoaded", {
          callback = function()
            makima.notify("loaded")
          end,
        })
    "#;

    #[test_case(false, true ; "tui_opens_on_a_placeholder")]
    #[test_case(true, false ; "print_fails")]
    fn nothing_logged_in_asks_for_a_login(print: bool, starts: bool) {
        let state = tempfile::tempdir().unwrap();
        let providers = unchecked_registry(
            vec![(
                LOGGED_OUT_PROVIDER,
                FakeAuth::new(AuthState::Missing),
                vec![ModelInfo {
                    tier: Some(ModelTier::Strong),
                    ..ModelInfo::id_only(PLACEHOLDER_ID.into())
                }],
            )],
            ModelTiers::default(),
        );
        let config = ProviderConfig::default();
        let storage = StateDir::from_path(state.path().to_path_buf());
        let start = start_model(
            setup::resolve_model(&providers, None, None, &config, &storage),
            &providers,
            &config.model_policy,
            print,
        );
        assert_eq!(start.is_ok(), starts);
        if let Ok(start) = start {
            assert!(start.needs_login);
            let placeholder = ModelId::new(LOGGED_OUT_PROVIDER, PLACEHOLDER_ID);
            assert_eq!(start.model.id, placeholder);
        }
    }

    fn test_config() -> Config {
        RawConfig::default().into_config().expect("default config")
    }

    fn stored_config(model: &str, cwd: &str) -> StoredAgentConfig {
        StoredAgentConfig {
            cwd: cwd.into(),
            model: ModelId::parse(model).unwrap(),
            thinking: None,
            fast: false,
            workflow: false,
            compaction: None,
            mode: StoredModeSnapshot {
                id: "normal".into(),
                label: "Normal".into(),
                system_prompt: None,
                restrict_write_to: None,
                tools: None,
            },
            options: Default::default(),
        }
    }

    #[test_case(false, false, false ; "untrusted reload leaves the env alone")]
    #[test_case(true, true, false ; "ordinary reload of a trusted folder does not reload the env")]
    #[test_case(true, false, false ; "a revoked folder does not reload the env")]
    #[test_case(false, true, true ; "a fresh grant loads the project env")]
    fn project_env_loads_only_on_the_grant(was_trusted: bool, now_trusted: bool, expected: bool) {
        assert_eq!(should_load_project_env(was_trusted, now_trusted), expected);
    }

    #[test]
    fn seed_automode_wires_bash_opt_when_requested() {
        let mut on = test_config();
        crate::cmd::seed_automode(&mut on, true);
        assert_eq!(
            on.plugins.opts["bash"]["auto_mode"],
            serde_json::json!(true),
            "--automode seeds config.plugins.opts[\"bash\"][\"auto_mode\"]"
        );

        let mut off = test_config();
        crate::cmd::seed_automode(&mut off, false);
        assert!(
            !off.plugins.opts.contains_key("bash"),
            "auto_mode absent when --automode is off"
        );
    }

    /// `--no-plugins` keeps the Lua host live (tools + default keymap
    /// still load) but skips user `init.lua`, so a broken project
    /// `init.lua` must not be executed in that mode.
    #[test]
    fn no_plugins_skips_broken_init_lua_but_keeps_host_alive() {
        use clap::Parser;
        use makima_agent::tools::ToolRegistry;
        use tempfile::tempdir;

        let dir = tempdir().expect("tempdir");
        let makima_dir: PathBuf = dir.path().join(PROJECT_DIR);
        fs::create_dir_all(&makima_dir).expect("mkdir .makima");
        fs::write(
            makima_dir.join("init.lua"),
            "error('broken init lua must not run')",
        )
        .expect("write init.lua");

        let cli = Cli::parse_from(["makima", "--no-plugins"]);
        assert!(cli.no_plugins);

        let mut plugin_host = PluginHost::with_jit(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            true,
            HostUi::Frontend,
        )
        .expect("live host boots under --no-plugins");

        let config = load_config(
            &plugin_host,
            &cli,
            &ProjectConfig::for_project(dir.path()),
            &mut Vec::new(),
        )
        .expect("no-plugins must skip the broken init.lua and still load defaults");
        assert!(
            !config.plugins.names.is_empty(),
            "default builtin plugins must still be enabled under --no-plugins"
        );

        plugin_host
            .load_configured_builtins(&config)
            .expect("builtins load on the live host under --no-plugins");

        plugin_host.begin_shutdown();
    }

    /// Bare `-c` (no ID) is the only shape that opens the picker;
    /// an absent flag must never trip it.
    #[test]
    fn session_picker_requested_requires_bare_resume() {
        use clap::Parser;

        assert!(!session_picker_requested(&Cli::parse_from(["makima"])));
        assert!(session_picker_requested(&Cli::parse_from(["makima", "-c"])));
        assert!(session_picker_requested(&Cli::parse_from([
            "makima",
            "--continue"
        ])));
        assert!(!session_picker_requested(&Cli::parse_from([
            "makima", "-c", "abc"
        ])));
    }

    #[test]
    fn notice_during_plugin_load_becomes_toast() {
        use clap::Parser;
        use makima_config::project::{GatedFile, TrustMode};
        use makima_lua::test_support::PluginHostTestExt;

        let tmp = tempfile::tempdir().unwrap();
        // Picking a model would start the real Claude Code of whoever runs the test.
        // SAFETY: nextest runs each test in its own process, and no other thread is up yet.
        unsafe { std::env::set_var("PATH", tmp.path()) };
        let storage = StateDir::from_path(tmp.path().join("state"));
        let project = tmp.path().join("project");
        let config_dir = project.join(PROJECT_DIR);
        fs::create_dir_all(&config_dir).unwrap();
        fs::write(
            config_dir.join(GatedFile::InitLua.file_name()),
            NOTIFY_ON_LOAD,
        )
        .unwrap();
        let trust = project::apply_answer(
            &storage,
            project::resolve(&storage, &project, TrustMode::Consult),
            TrustAnswer::Trust,
        );

        let (stack, _) = build_stack(
            &Cli::parse_from(["makima"]),
            &project,
            &storage,
            &ModelTiers::default(),
            &trust,
            None,
        )
        .unwrap();
        stack.plugin_host.drain_tasks_for_test();

        let toasts = stack.plugin_host.attach_toast_renderer().load_full();
        let bodies: Vec<String> = toasts
            .entries
            .iter()
            .map(|entry| {
                entry
                    .spec
                    .body
                    .spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect()
            })
            .collect();
        assert_eq!(bodies, [LOAD_NOTICE]);
    }

    #[test_case(Some(TrustAnswer::Trust); "saved_trusted")]
    #[test_case(Some(TrustAnswer::Never); "saved_untrusted")]
    #[test_case(None; "saved_undecided")]
    fn cross_project_resume_builds_only_the_saved_project_stack(answer: Option<TrustAnswer>) {
        use clap::Parser;
        use makima_agent::{mcp, permissions::PermissionManager};
        use makima_config::project::{GatedFile, TrustMode};
        use makima_storage::paths::canonicalize_clean;

        const LAUNCH_MCP: &str = "launch_server";
        const SAVED_MCP: &str = "saved_server";
        let tmp = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(tmp.path().join("state"));
        let launch = tmp.path().join("launch");
        let saved = tmp.path().join("saved");
        for (root, server, init) in [
            (&launch, LAUNCH_MCP, "error('launch project must not load')"),
            (
                &saved,
                SAVED_MCP,
                "makima.setup({ ui = { theme = 'saved-theme' } })",
            ),
        ] {
            let config_dir = root.join(PROJECT_DIR);
            fs::create_dir_all(&config_dir).unwrap();
            fs::write(config_dir.join(GatedFile::InitLua.file_name()), init).unwrap();
            fs::write(
                config_dir.join(GatedFile::Mcp.file_name()),
                format!("[mcp.{server}]\ncommand = ['unused']\nenabled = false\n"),
            )
            .unwrap();
        }
        let decide = |root, answer| {
            let decision = project::resolve(&storage, root, TrustMode::Consult);
            project::apply_answer(&storage, decision, answer)
        };
        let launch_answer = if answer == Some(TrustAnswer::Never) {
            TrustAnswer::Trust
        } else {
            TrustAnswer::Never
        };
        assert_eq!(
            decide(&launch, launch_answer).project_config.is_trusted(),
            launch_answer == TrustAnswer::Trust
        );
        if let Some(answer) = answer {
            decide(&saved, answer);
        }
        let mut session = AppSession::new(
            ModelId::parse(HEADER_MODEL).unwrap(),
            &launch.to_string_lossy(),
        );
        session
            .resolve_legacy_config(stored_config(FOLDED_MODEL, &saved.to_string_lossy()))
            .unwrap();
        session.save(&storage).unwrap();
        let cli = Cli::parse_from(["makima", "-c", &session.id.to_string(), "-m", STARTUP_MODEL]);
        let (cwd, loaded) = initial_workspace(&cli, launch, &storage).unwrap();
        assert_eq!(loaded, Some(session.id));
        assert_eq!(cwd, saved);
        let mut prompted = false;
        let Startup { stack, trust, .. } = build_startup_stack(
            &cli,
            &cwd,
            &storage,
            &ModelTiers::default(),
            None,
            |question| {
                prompted = true;
                assert_eq!(question.folder.path(), canonicalize_clean(&saved));
                Some(TrustAnswer::Trust)
            },
        )
        .unwrap();
        let trusted = answer != Some(TrustAnswer::Never);
        assert_eq!(prompted, answer.is_none());
        assert_eq!(trust.project_config.is_trusted(), trusted);
        assert_eq!(
            stack.config.ui.theme.as_deref(),
            trusted.then_some("saved-theme")
        );
        let (mcp, errors) = mcp::config::load_config(&cwd, trust.project_config.clone());
        assert!(errors.is_empty());
        assert!(!mcp.mcp.contains_key(LAUNCH_MCP));
        assert_eq!(mcp.mcp.contains_key(SAVED_MCP), trusted);
        let permissions = PermissionManager::new(
            stack.config.permissions.clone(),
            cwd,
            trust.project_config,
            stack.plugin_host.plugin_rules(),
        );
        assert_eq!(permissions.project_is_trusted(), trusted);
    }

    /// Negative control for the test above: without `--no-plugins`, the
    /// same broken `init.lua` must surface as an error so the skip path
    /// cannot silently regress into a tautology.
    #[test]
    fn broken_init_lua_errors_without_no_plugins() {
        use clap::Parser;
        use makima_agent::tools::ToolRegistry;
        use tempfile::tempdir;

        let dir = tempdir().expect("tempdir");
        let makima_dir: PathBuf = dir.path().join(PROJECT_DIR);
        fs::create_dir_all(&makima_dir).expect("mkdir .makima");
        fs::write(
            makima_dir.join("init.lua"),
            "error('broken init lua must not run')",
        )
        .expect("write init.lua");

        let cli = Cli::parse_from(["makima"]);
        assert!(!cli.no_plugins);

        let mut plugin_host = PluginHost::with_jit(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            true,
            HostUi::Frontend,
        )
        .expect("live host boots");

        match load_config(
            &plugin_host,
            &cli,
            &ProjectConfig::for_project(dir.path()),
            &mut Vec::new(),
        ) {
            Err(_) => {}
            Ok(_) => panic!("broken init.lua must error without --no-plugins"),
        }

        plugin_host.begin_shutdown();
    }
}
