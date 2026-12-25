use crate::BUNDLE;
use std::env;
use std::io::{self, IsTerminal, Read};
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use crossterm::style::Stylize;

use makima_agent::command::{self, CustomCommand};
use makima_agent::model_tiers;
use makima_agent::tools::ToolRegistry;
use makima_config::project::{self, ProjectDecision, TrustAnswer};
use makima_config::{Config, ProjectConfig, load_env_files};
use makima_domain::id::MakimaId;
use makima_domain::{ModelPolicy, Timeouts};
use makima_lua::PluginHost;
use makima_lua::ui_sink::{HeadlessUi, HostUi};
use makima_providers::model::Model;
use makima_providers::{ModelTiers, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::sessions::SessionError;
use makima_ui::{AppSession, Deferral, RunOutcome, StartupSessions, StopRequest};

use super::load_config;
use crate::cli::Cli;
use crate::headless::HeadlessParams;
use crate::setup;
use crate::storage_setup::open_store;

const CONFIG_FALLBACK_WARNING: &str = "config reload failed, using previous config";
const MODEL_FALLBACK_WARNING: &str = "model resolution failed, keeping previous model";
const PIPED_INPUT_SEPARATOR: &str = "\n\n";
const POLICY_GRANT_NOTICE: &str = "folder trusted by trust.paths pattern";
const PICKER_NEEDS_TUI_ERR: &str = "continuing without a session ID opens the session picker, which needs the TUI; run `makima sessions --json` to list session IDs";

/// A project `.env` is loaded exactly once, when a folder that was not trusted
/// becomes trusted. Every other rebuild must leave the process env alone.
fn should_load_project_env(was_trusted: bool, now_trusted: bool) -> bool {
    !was_trusted && now_trusted
}

/// One generation of the app: everything torn down and rebuilt on `/reload`.
/// Dropping it joins the Lua thread via `PluginHost::drop`.
struct Stack {
    plugin_host: PluginHost,
    config: Config,
    commands: Vec<CustomCommand>,
    providers: Arc<ProviderRegistry>,
    model: Model,
    needs_login: bool,
}

impl Stack {
    fn timeouts(&self) -> Timeouts {
        Timeouts::from(&self.config.provider)
    }
}

/// Background teardown of the previous generation. `defer` keeps the slow
/// drop (a Lua thread join, capped at 2s in `PluginHost::drop`) off the
/// `/reload` hot path. Joining on replace and on drop covers every exit
/// path, including `?` unwinds, so no VM is abandoned mid-shutdown and at
/// most one teardown is ever in flight.
#[derive(Default)]
struct Teardown(Option<JoinHandle<()>>);

impl Teardown {
    fn defer(&mut self, work: impl FnOnce() + Send + 'static) {
        self.join();
        self.0 = Some(thread::spawn(work));
    }

    fn join(&mut self) {
        if let Some(handle) = self.0.take()
            && handle.join().is_err()
        {
            tracing::warn!("background teardown panicked");
        }
    }
}

impl Drop for Teardown {
    fn drop(&mut self) {
        self.join();
    }
}

fn discover_commands(disable: bool, cwd: &Path, project: &ProjectConfig) -> Vec<CustomCommand> {
    if disable {
        return Vec::new();
    }
    command::discover_commands(cwd, project)
}

fn config_or_fallback(
    loaded: Result<Config>,
    fallback: Option<Config>,
    warnings: &mut Vec<String>,
) -> Result<Config> {
    match (loaded, fallback) {
        (Ok(config), _) => Ok(config),
        (Err(e), Some(last_good)) => {
            warnings.push(format!("{CONFIG_FALLBACK_WARNING}: {e:#}"));
            Ok(last_good)
        }
        (Err(e), None) => Err(e),
    }
}

/// The one construction path for a generation: first startup passes
/// `fallback: None` (fail-fast); `/reload` passes the last-good config and
/// model so a broken config reopens the UI with a warning instead of exiting.
fn build_stack(
    cli: &Cli,
    cwd: &Path,
    storage: &StateDir,
    tiers: &ModelTiers,
    trust: &ProjectDecision,
    fallback: Option<(Config, Model)>,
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

    let (fallback_config, fallback_model) = fallback.unzip();
    let reloading = fallback_model.is_some();
    let config = config_or_fallback(
        load_config(&plugin_host, cli, &trust.project_config, &mut warnings),
        fallback_config,
        &mut warnings,
    )?;

    if let Err(e) = super::start_logging_and_load_builtins(&mut plugin_host, &config) {
        let e = color_eyre::eyre::Report::from(e).wrap_err("load builtin plugins");
        if reloading {
            warnings.push(format!("{e:#}"));
        } else {
            return Err(e);
        }
    }

    let commands = discover_commands(cli.no_commands, cwd, &trust.project_config);

    let providers = plugin_host
        .provider_registry(Timeouts::from(&config.provider), tiers.clone())
        .context("build provider registry")?;
    let resolved = setup::resolve_model(&providers, cli.model.as_ref(), &config.provider, storage);
    let StartModel { model, needs_login } = start_model(
        resolved,
        fallback_model,
        &providers,
        &config.provider.model_policy,
        cli.print,
        &mut warnings,
    )?;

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

/// The model a generation starts on: {resolved}, else the last generation's
/// {fallback}, else a placeholder under the login screen. {print} has no
/// login screen, so it fails instead.
fn start_model(
    resolved: Result<Model>,
    fallback: Option<Model>,
    providers: &ProviderRegistry,
    policy: &ModelPolicy,
    print: bool,
    warnings: &mut Vec<String>,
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
    if let Some(model) = fallback {
        warnings.push(format!("{MODEL_FALLBACK_WARNING}: {error:#}"));
        return Ok(StartModel {
            model,
            needs_login: false,
        });
    }
    match providers.startup_placeholder(policy) {
        Some(model) if !print => Ok(StartModel {
            model,
            needs_login: true,
        }),
        _ => Err(error),
    }
}

fn initial_workspace(
    cli: &Cli,
    launch_cwd: PathBuf,
    storage: &StateDir,
) -> Result<(PathBuf, Option<StartupSessions>)> {
    if cli.print || cli.is_sdk_mode() || session_picker_requested(cli) {
        return Ok((launch_cwd, None));
    }
    let by_id = cli.continue_session.as_ref().and_then(|id| id.as_deref());
    let session = if let Some(raw) = by_id {
        let id: MakimaId = raw
            .parse()
            .map_err(|e| color_eyre::eyre::eyre!("invalid session id {raw:?}: {e}"))?;
        Some(AppSession::load_header(id, storage)?)
    } else if cli.last_session {
        match latest_header(&launch_cwd, storage) {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(%error, "failed to load latest session, starting new");
                None
            }
        }
    } else {
        None
    };
    let Some(session) = session.map(Box::new) else {
        return Ok((launch_cwd, None));
    };
    // The history loads once, when the UI opens the session under its lease.
    let cwd = PathBuf::from(&session.cwd);
    if !cwd.is_absolute() {
        bail!(
            "session {} has a non-absolute working directory: {}",
            session.id,
            cwd.display()
        );
    }
    let sessions = match by_id {
        Some(_) => StartupSessions::Open(session),
        None => StartupSessions::Latest(session),
    };
    Ok((cwd, Some(sessions)))
}

fn latest_header(cwd: &Path, storage: &StateDir) -> Result<Option<AppSession>, SessionError> {
    let Some(id) = AppSession::latest_id(&cwd.to_string_lossy(), storage)? else {
        return Ok(None);
    };
    let header = AppSession::load_header(id, storage)?;
    // A session that moved is still found where it was started. Startup enters
    // its directory before the open can refuse the log.
    if Path::new(&header.cwd) != cwd {
        header.check(storage)?;
    }
    Ok(Some(header))
}

/// Piped stdin follows the `--prompt` text, or stands alone without it.
fn read_initial_prompt(
    flag: Option<String>,
    mut stdin: impl Read,
    piped: bool,
) -> Result<Option<String>> {
    if !piped {
        return Ok(flag);
    }
    let mut buf = String::new();
    stdin.read_to_string(&mut buf).context("read stdin")?;
    Ok(match flag {
        Some(prompt) if !buf.trim().is_empty() => {
            Some(format!("{prompt}{PIPED_INPUT_SEPARATOR}{buf}"))
        }
        Some(prompt) => Some(prompt),
        None => Some(buf),
    })
}

/// A bare `-c` (no ID) asks for the session picker; a valued flag
/// continues by ID and an absent flag starts fresh.
fn session_picker_requested(cli: &Cli) -> bool {
    matches!(cli.continue_session, Some(None))
}

/// Exit hint offering both resume options; the flags and the session ID
/// are cyan-highlighted only when stderr is a TTY, so piped output stays
/// plain text.
fn exit_resume_hint(id: &str, colored: bool) -> String {
    if !colored {
        return format!("Resume session:\n\n  makima -c {id}\n  makima -l");
    }
    format!(
        "Resume session:\n\n  makima {} {}\n  makima {}",
        "-c".cyan(),
        id.cyan(),
        "-l".cyan()
    )
}

fn build_startup_stack(
    cli: &Cli,
    cwd: &Path,
    storage: &StateDir,
    tiers: &ModelTiers,
    ask_trust: impl FnOnce(&project::TrustQuestion) -> Option<TrustAnswer>,
) -> Result<(Stack, ProjectDecision, Vec<String>, Option<String>)> {
    let mut trust = project::resolve(storage, cwd, cli.trust_mode());
    load_env_files(&trust.project_config);

    let (mut stack, mut startup_warnings) = build_stack(cli, cwd, storage, tiers, &trust, None)?;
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
        let (new_stack, new_warnings) = build_stack(cli, cwd, storage, tiers, &trust, None)?;
        stack = new_stack;
        startup_warnings = new_warnings;
    } else {
        startup_warnings.extend(trust.warning.clone());
    }

    Ok((stack, trust, startup_warnings, notice))
}

/// Tears the last generation down and ends the process with {code}.
fn leave(stack: Stack, mut teardown: Teardown, code: i32) -> Result<()> {
    let started = Instant::now();
    drop(stack);
    let stack_ms = started.elapsed().as_millis() as u64;
    teardown.join();
    tracing::info!(
        stack_ms,
        teardown_ms = started.elapsed().as_millis() as u64 - stack_ms,
        "plugin host and teardown joined"
    );
    if code != 0 {
        crate::flush_defaults();
        std::process::exit(code);
    }
    Ok(())
}

pub fn run(cli: Cli, launch_cwd: PathBuf) -> Result<()> {
    if cli.print && session_picker_requested(&cli) {
        bail!(PICKER_NEEDS_TUI_ERR);
    }
    let stop = if cli.print || cli.is_sdk_mode() {
        StopRequest::default()
    } else {
        StopRequest::watch().context("watch for signals")?
    };
    let mut deferral = None;
    let result = run_until(cli, launch_cwd, &stop, &mut deferral);
    // The process ends by itself now, and a signal must not cut that short.
    mem::forget(deferral);
    let Some(code) = stop.exit_code() else {
        return result;
    };
    // A request is under way, so a failure is no news: the terminal may be gone.
    if let Err(error) = result {
        tracing::warn!(%error, "failed while asked to stop");
    }
    while !stop.is_deferred() {
        // The watching thread is about to end the process.
        thread::park();
    }
    crate::flush_defaults();
    std::process::exit(code);
}

/// Leaves a share in {deferral} while a UI is open or was closed for good.
fn run_until(
    mut cli: Cli,
    launch_cwd: PathBuf,
    stop: &StopRequest,
    deferral: &mut Option<Deferral>,
) -> Result<()> {
    let explicit_model = cli.model.is_some();
    let mut apply_explicit_model = explicit_model;
    let storage = StateDir::resolve().context("resolve data directory")?;
    let store_warnings =
        open_store(&cli.storage_selection()?, &storage, &mut io::stderr())?.warnings;
    let (cwd, resumed) = initial_workspace(&cli, launch_cwd.clone(), &storage)?;
    if cwd != launch_cwd {
        env::set_current_dir(&cwd)
            .with_context(|| format!("enter saved session directory {}", cwd.display()))?;
    }
    let tiers = model_tiers::load(&storage);

    let mode = cli.trust_mode();
    let can_ask =
        !cli.print && !cli.is_sdk_mode() && io::stdin().is_terminal() && io::stderr().is_terminal();
    let (mut stack, mut trust, mut startup_warnings, mut notice) =
        build_startup_stack(&cli, &cwd, &storage, &tiers, |question| {
            can_ask.then(|| makima_ui::ask_trust(question, stop))
        })?;
    startup_warnings.extend(store_warnings);
    startup_warnings.extend(super::unmatched_permission_rules(&stack.config.permissions));

    if cli.is_sdk_mode() || cli.print {
        for warning in &startup_warnings {
            eprintln!("warning: {warning}");
        }
    }
    super::check_disallowed_tools(&cli, ToolRegistry::global())?;
    super::check_disallowed_servers(
        &stack.config.agent,
        ToolRegistry::global(),
        &cwd,
        &trust.project_config,
    )?;

    if cli.is_sdk_mode() || cli.print {
        let sdk = cli.is_sdk_mode();
        let initial_prompt = if sdk {
            None
        } else {
            read_initial_prompt(cli.prompt.take(), io::stdin(), !io::stdin().is_terminal())?
        };
        let timeouts = stack.timeouts();
        let lua_handle = stack.plugin_host.event_handle().clone();
        let params = HeadlessParams {
            cli,
            cwd,
            model: stack.model,
            explicit_model,
            config: stack.config.agent,
            permissions_config: stack.config.permissions,
            timeouts,
            prompt_slots: lua_handle.prompt_slot_source(),
            defaults: stack.config.session_defaults,
            model_policy: Arc::new(stack.config.provider.model_policy.clone()),
            providers: stack.providers,
            plugin_rules: stack.plugin_host.plugin_rules(),
            project_config: trust.project_config.clone(),
            commands: stack.commands,
            command_registry: stack.plugin_host.command_registry(),
            session_options: lua_handle.session_option_catalog(),
            lua_handle,
        };
        return if sdk {
            crate::sdk_mode::run(params).context("run sdk mode")
        } else {
            crate::print::run(params, initial_prompt).context("run print mode")
        };
    }
    let mut initial_prompt =
        read_initial_prompt(cli.prompt.take(), io::stdin(), !io::stdin().is_terminal())?;

    let cwd_str = cwd.to_string_lossy().into_owned();
    let mut session_picker = session_picker_requested(&cli);
    let mut sessions = resumed.unwrap_or_else(|| {
        StartupSessions::Open(Box::new(AppSession::new(stack.model.id.clone(), &cwd_str)))
    });
    let mut focused = 0;
    let mut warnings = startup_warnings;
    let mut teardown = Teardown::default();
    loop {
        *deferral = Some(stop.defer());
        if let Some(code) = stop.exit_code() {
            return leave(stack, teardown, code);
        }
        let outcome = makima_ui::run(
            makima_ui::EventLoopParams {
                cwd: cwd.clone(),
                model: stack.model.clone(),
                needs_login: stack.needs_login,
                explicit_model: apply_explicit_model,
                commands: std::mem::take(&mut stack.commands),
                sessions,
                focused,
                startup_warnings: std::mem::take(&mut warnings),
                storage: storage.clone(),
                config: stack.config.agent.clone(),
                ui_config: stack.config.ui.clone(),
                input_history_size: stack.config.storage.input_history_size,
                permissions: Arc::new(makima_agent::permissions::PermissionManager::new(
                    stack.config.permissions.clone(),
                    cwd.clone(),
                    trust.project_config.clone(),
                    stack.plugin_host.plugin_rules(),
                )),
                timeouts: stack.timeouts(),
                exit_on_done: cli.exit_on_done,
                command_registry: stack.plugin_host.command_registry(),
                session_picker,
                keymap_reader: stack.plugin_host.keymap_reader(),
                hint_reader: stack.plugin_host.hint_reader(),
                bar_reader: stack.plugin_host.bar_reader(),
                toast_reader: stack.plugin_host.attach_toast_renderer(),
                ui_action_rx: stack.plugin_host.ui_action_rx(),
                lua_event_handle: stack.plugin_host.event_handle(),
                model_policy: Arc::new(stack.config.provider.model_policy.clone()),
                providers: Arc::clone(&stack.providers),
                session_defaults: stack.config.session_defaults,
                system_prompt_override: cli.system_prompt.clone(),
                append_system_prompt: cli.append_system_prompt.clone(),
                project_config: trust.project_config.clone(),
                trust_question: trust.state.question().cloned(),
                startup_notice: notice.take(),
                stop: stop.clone(),
            },
            initial_prompt.take(),
        )
        .context("run UI")?;

        match outcome {
            RunOutcome::Exit { session, code } => {
                if let Some((session_id, title)) = session {
                    tracing::info!(%session_id, %title, "session available to resume");
                    let colored = io::stderr().is_terminal();
                    eprintln!("{}", exit_resume_hint(&session_id.to_string(), colored));
                }
                return leave(stack, teardown, code);
            }
            RunOutcome::Reload {
                tabs: reloaded,
                focused: f,
            } => {
                // The picker is a one-shot startup request; a later
                // `/reload` must reopen a fresh tab instead of re-prompting.
                session_picker = false;
                apply_explicit_model = false;
                let started = Instant::now();
                let last_good = (stack.config.clone(), stack.model.clone());
                let was_trusted = trust.project_config.is_trusted();
                trust = project::resolve(&storage, &cwd, mode);
                // Shut the old host down first so nothing can repopulate
                // the registry after the clear: its senders disconnect, the
                // watchdog aborts in-flight callbacks, and only this thread
                // issues loads.
                stack.plugin_host.begin_shutdown();
                ToolRegistry::global().clear_lua();
                let load_env =
                    should_load_project_env(was_trusted, trust.project_config.is_trusted());
                // The new host may take long to load, and no session is open
                // meanwhile. One that is still being saved defers on its own.
                let deferral = deferral.take();
                let end_old = move || {
                    drop(stack);
                    drop(deferral);
                };
                if load_env {
                    teardown.join();
                    end_old();
                    load_env_files(&trust.project_config);
                } else {
                    teardown.defer(end_old);
                }
                let (new_stack, new_warnings) =
                    build_stack(&cli, &cwd, &storage, &tiers, &trust, Some(last_good))?;
                let tab_count = reloaded.len();
                sessions = StartupSessions::Reload(reloaded);
                stack = new_stack;
                warnings = new_warnings;
                warnings.extend(
                    [
                        super::check_disallowed_tools(&cli, ToolRegistry::global()),
                        super::check_disallowed_servers(
                            &stack.config.agent,
                            ToolRegistry::global(),
                            &cwd,
                            &trust.project_config,
                        ),
                    ]
                    .into_iter()
                    .filter_map(Result::err)
                    .map(|error| error.to_string()),
                );
                focused = f;
                tracing::info!(
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    tabs = tab_count,
                    "reload: rebuilt plugins and config"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use color_eyre::eyre::eyre;
    use makima_config::locations::PROJECT_DIR;
    use makima_config::{ProviderConfig, RawConfig};
    use makima_providers::login::AuthState;
    use makima_providers::test_util::{FakeAuth, unchecked_registry};
    use makima_providers::{Message, ModelId, ModelInfo, ModelTier};
    use makima_storage::session_state::{
        StateChange, StoredAgentConfig, StoredModeSnapshot, StoredStateRecord,
    };
    use makima_storage::sessions::journal_records;
    use serde_json::json;
    use std::fs;
    use std::sync::atomic::{AtomicBool, Ordering};
    use test_case::test_case;

    const PROMPT: &str = "hello";
    const PIPED: &str = "data";
    const STARTUP_MODEL: &str = "openai/gpt-5";
    const HEADER_MODEL: &str = "openai/gpt-4.1";
    const FOLDED_MODEL: &str = "anthropic/claude-opus-4-6";
    const LOGGED_OUT_PROVIDER: &str = "logged-out";
    const PLACEHOLDER_ID: &str = "placeholder";
    /// Stands for the id of the saved session in a test's arguments.
    const SESSION_ID_ARG: &str = "<id>";

    fn combined() -> String {
        format!("{PROMPT}{PIPED_INPUT_SEPARATOR}{PIPED}")
    }

    #[test_case(&["makima", "-p", PROMPT], "", false, Some(PROMPT.into()); "tui_flag_only")]
    #[test_case(&["makima", "--print", "-p", PROMPT], "", false, Some(PROMPT.into()); "print_flag_only")]
    #[test_case(&["makima"], PIPED, true, Some(PIPED.into()); "piped_only")]
    #[test_case(&["makima", "-p", PROMPT], PIPED, true, Some(combined()); "tui_flag_and_pipe")]
    #[test_case(&["makima", "--print", "-p", PROMPT], PIPED, true, Some(combined()); "print_flag_and_pipe")]
    #[test_case(&["makima", "-p", PROMPT], " \n", true, Some(PROMPT.into()); "flag_and_blank_pipe")]
    #[test_case(&["makima"], "", false, None; "neither")]
    fn initial_prompt_resolution(
        args: &[&str],
        stdin: &str,
        piped: bool,
        expected: Option<String>,
    ) {
        use clap::Parser;

        let flag = Cli::parse_from(args).prompt;
        let prompt = read_initial_prompt(flag, stdin.as_bytes(), piped).unwrap();
        assert_eq!(prompt, expected);
    }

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
            setup::resolve_model(&providers, None, &config, &storage),
            None,
            &providers,
            &config.model_policy,
            print,
            &mut Vec::new(),
        );
        assert_eq!(start.is_ok(), starts);
        if let Ok(start) = start {
            assert!(start.needs_login);
            let placeholder = ModelId::new(LOGGED_OUT_PROVIDER, PLACEHOLDER_ID);
            assert_eq!(start.model.id, placeholder);
        }
    }

    #[test_case(false, false, false ; "untrusted reload leaves the env alone")]
    #[test_case(true, true, false ; "ordinary reload of a trusted folder does not reload the env")]
    #[test_case(true, false, false ; "a revoked folder does not reload the env")]
    #[test_case(false, true, true ; "a fresh grant loads the project env")]
    fn project_env_loads_only_on_the_grant(was_trusted: bool, now_trusted: bool, expected: bool) {
        assert_eq!(should_load_project_env(was_trusted, now_trusted), expected);
    }

    /// `second_saw_first` requires both joins: `defer` joining the first
    /// closure before spawning the second, and `Drop` joining the second
    /// before the assert reads the flag.
    #[test]
    fn teardown_defer_joins_previous_and_drop_joins_last() {
        let first_done = Arc::new(AtomicBool::new(false));
        let second_saw_first = Arc::new(AtomicBool::new(false));
        let mut teardown = Teardown::default();

        let set = Arc::clone(&first_done);
        teardown.defer(move || set.store(true, Ordering::Release));

        let read = Arc::clone(&first_done);
        let record = Arc::clone(&second_saw_first);
        teardown.defer(move || record.store(read.load(Ordering::Acquire), Ordering::Release));

        drop(teardown);
        assert!(second_saw_first.load(Ordering::Acquire));
    }

    #[test]
    fn teardown_swallows_panic_and_keeps_working() {
        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));

        let after_panic_ran = Arc::new(AtomicBool::new(false));
        let mut teardown = Teardown::default();
        teardown.defer(|| panic!("intentional"));
        let set = Arc::clone(&after_panic_ran);
        teardown.defer(move || set.store(true, Ordering::Release));
        drop(teardown);

        std::panic::set_hook(prev_hook);
        assert!(after_panic_ran.load(Ordering::Acquire));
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

    #[test]
    fn broken_config_with_fallback_uses_last_good_and_warns() {
        let mut last_good = test_config();
        last_good.session_defaults.fast = true;
        let mut warnings = Vec::new();

        let config = config_or_fallback(Err(eyre!("boom")), Some(last_good), &mut warnings)
            .expect("fallback config");

        assert!(config.session_defaults.fast);
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0].starts_with(CONFIG_FALLBACK_WARNING),
            "{warnings:?}"
        );
        assert!(warnings[0].contains("boom"), "{warnings:?}");
    }

    #[test]
    fn broken_config_without_fallback_is_fatal() {
        let mut warnings = Vec::new();
        let err = match config_or_fallback(Err(eyre!("boom")), None, &mut warnings) {
            Err(e) => e,
            Ok(_) => panic!("expected error without fallback"),
        };
        assert!(err.to_string().contains("boom"));
        assert!(warnings.is_empty());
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
    fn print_mode_bare_continue_errors() {
        use clap::Parser;

        let err = run(
            Cli::parse_from(["makima", "--print", "-c"]),
            PathBuf::from(THIS_CWD),
        )
        .expect_err("bare -c under --print fails before any stack work");
        assert!(err.to_string().contains(PICKER_NEEDS_TUI_ERR));
    }

    const THIS_CWD: &str = "/here";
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

    #[test]
    fn notice_during_plugin_load_becomes_toast() {
        use clap::Parser;
        use makima_config::project::{GatedFile, TrustMode};
        use makima_lua::test_support::PluginHostTestExt;

        let tmp = tempfile::tempdir().unwrap();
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
        assert!(matches!(loaded, Some(StartupSessions::Open(loaded)) if loaded.id == session.id));
        assert_eq!(cwd, saved);
        let mut prompted = false;
        let (stack, trust, _, _) =
            build_startup_stack(&cli, &cwd, &storage, &ModelTiers::default(), |question| {
                prompted = true;
                assert_eq!(question.folder.path(), canonicalize_clean(&saved));
                Some(TrustAnswer::Trust)
            })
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

    /// The load that counts is the one under the lease. Startup must not hold
    /// a copy of the history next to it.
    #[test_case(&["-l"], true; "last_session")]
    #[test_case(&["-c", SESSION_ID_ARG], false; "session_by_id")]
    #[test_case(&["-l", "-c", SESSION_ID_ARG], false; "id_wins_over_last")]
    fn startup_reads_no_history(args: &[&str], last: bool) {
        use clap::Parser;

        let tmp = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(tmp.path().join("state"));
        let cwd = tmp.path().to_path_buf();
        let mut session = AppSession::new(
            ModelId::parse(HEADER_MODEL).unwrap(),
            &cwd.to_string_lossy(),
        );
        session.push_message(Message::user(PROMPT.into()));
        session.save(&storage).unwrap();
        let id = session.id.to_string();
        let args = args
            .iter()
            .map(|arg| if *arg == SESSION_ID_ARG { &id } else { *arg });
        let cli = Cli::parse_from(["makima"].into_iter().chain(args));
        // Only `-l` may start a new session in place of an unreadable one.
        let resumed = match initial_workspace(&cli, cwd, &storage).unwrap().1.unwrap() {
            StartupSessions::Latest(session) if last => session,
            StartupSessions::Open(session) if !last => session,
            _ => panic!("opened the other way"),
        };
        assert_eq!(resumed.id, session.id);
        assert!(resumed.messages().is_empty());
    }

    /// `/cd` moves a session, but `-l` finds it where it was started. Startup
    /// may enter the other directory only for a session that will open there.
    #[test_case(true, false, true; "readable")]
    #[test_case(false, false, false; "unreadable")]
    #[test_case(false, true, false; "unreadable_and_directory_deleted")]
    fn last_session_that_moved(readable: bool, deleted: bool, resumes: bool) {
        use clap::Parser;

        const UNKNOWN_RECORD: &str = r#"{"t":"from_later"}"#;
        let tmp = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(tmp.path().join("state"));
        let launch = tmp.path().join("work");
        let sub = launch.join("sub");
        fs::create_dir_all(&sub).unwrap();
        let mut session = AppSession::new(
            ModelId::parse(HEADER_MODEL).unwrap(),
            &launch.to_string_lossy(),
        );
        session
            .resolve_legacy_config(stored_config(HEADER_MODEL, &launch.to_string_lossy()))
            .unwrap();
        session.save(&storage).unwrap();
        let moved = json!({"t": "state", "d": StoredStateRecord {
            seq: session.next_state_seq(),
            agent: session.root_agent_id(),
            generation: 0,
            change: StateChange::Config(stored_config(HEADER_MODEL, &sub.to_string_lossy())),
        }});
        let mut lines = moved.to_string();
        if !readable {
            lines = format!("{lines}\n{UNKNOWN_RECORD}");
        }
        let store = storage.store().unwrap();
        let id = session.id.to_string();
        let lease = store.claim(&id, std::process::id(), None).unwrap().unwrap();
        let head = store.journal_head(&id).unwrap().unwrap();
        let records = journal_records(lines.as_bytes()).unwrap();
        store.append(&lease, &id, head.next_ord, records).unwrap();
        store.release(&lease).unwrap();
        if deleted {
            fs::remove_dir(&sub).unwrap();
        }

        let cli = Cli::parse_from(["makima", "-l"]);
        let (cwd, resumed) = initial_workspace(&cli, launch.clone(), &storage).unwrap();
        assert_eq!(resumed.is_some(), resumes);
        assert_eq!(cwd, if resumes { sub } else { launch });
    }

    #[test]
    fn exit_resume_hint_plain_mentions_both_flags() {
        let hint = exit_resume_hint("abc", false);
        assert!(hint.contains("makima -c abc"));
        assert!(hint.contains("makima -l"));
        assert!(!hint.contains("\u{1b}["));
    }

    #[test]
    fn exit_resume_hint_colored_highlights_flags_and_id() {
        let hint = exit_resume_hint("abc", true);
        assert!(hint.contains("\u{1b}["));
        assert_eq!(strip_ansi(&hint), exit_resume_hint("abc", false));
    }

    fn strip_ansi(s: &str) -> String {
        let mut out = String::new();
        let mut chars = s.chars();
        while let Some(c) = chars.next() {
            if c == '\u{1b}' {
                for c in chars.by_ref() {
                    if c == 'm' {
                        break;
                    }
                }
            } else {
                out.push(c);
            }
        }
        out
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
