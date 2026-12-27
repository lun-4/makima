use std::collections::BTreeMap;
use std::env;
use std::io::{self, IsTerminal, Read};
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use color_eyre::Result;
use color_eyre::eyre::{Context, bail, eyre};
use crossterm::style::Stylize;
use makima_agent::model_tiers;
use makima_agent::tools::ToolRegistry;
use makima_config::StorageConfig;
use makima_config::env::ClientEnv;
use makima_domain::id::MakimaId;
use makima_lua::OpenSession;
use makima_storage::StateDir;
use makima_storage::store::CwdKey;
use makima_ui::{
    DaemonThread, Deferral, EventLoopParams, Launcher, LocalDaemon, RunFlags, RunOutcome,
    StartupSessions, StopRequest,
};
use ukai_protocol::FirstRun;

use super::host::InProcess;
use super::stack::{
    Build, Startup, build_startup_stack, initial_workspace, session_picker_requested,
};
use crate::cli::Cli;
use crate::headless::HeadlessParams;
use crate::logging;
use crate::storage_setup::open_store;

const PIPED_INPUT_SEPARATOR: &str = "\n\n";
const FLAGS_TOO_LATE: &str = "the ukai daemon runs this session already, without these flags";
const PICKER_NEEDS_TUI_ERR: &str = "continuing without a session ID opens the session picker, which needs the TUI; run `makima sessions --json` to list session IDs";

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

/// The run modes without a TUI have their one session in this process: nothing
/// is drawn meanwhile, and they end with it.
fn run_headless(
    mut cli: Cli,
    cwd: PathBuf,
    storage: &StateDir,
    warnings: Vec<String>,
) -> Result<()> {
    let tiers = model_tiers::load(storage);
    let tools = ToolRegistry::global();
    let build = Build {
        cli: &cli,
        cwd: &cwd,
        storage,
        tiers: &tiers,
        tools,
        model: cli.model.as_ref(),
        beside: None,
    };
    let mut startup = build_startup_stack(build, |_| None)?;
    startup.warnings.extend(warnings);
    let Startup { stack, trust, .. } = startup;
    let mut warnings = startup.warnings;
    warnings.extend(super::unmatched_permission_rules(
        &stack.config.permissions,
        tools,
    ));
    for warning in &warnings {
        eprintln!("warning: {warning}");
    }
    super::check_disallowed_tools(&cli, tools)?;
    super::check_disallowed_servers(&stack.config.agent, tools, &cwd, &trust.project_config)?;
    let sdk = cli.is_sdk_mode();
    let initial_prompt = if sdk {
        None
    } else {
        read_initial_prompt(cli.prompt.take(), io::stdin(), !io::stdin().is_terminal())?
    };
    let timeouts = stack.timeouts();
    let lua_handle = stack.plugin_host.event_handle().clone();
    let params = HeadlessParams {
        explicit_model: cli.model.is_some(),
        cli,
        cwd,
        model: stack.model,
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
    if sdk {
        crate::sdk_mode::run(params).context("run sdk mode")
    } else {
        crate::print::run(params, initial_prompt).context("run print mode")
    }
}

/// The session that the flags name. `None` also for one that nobody can find:
/// whoever opens it says why.
fn wanted_session(cli: &Cli, cwd: &Path, storage: &StateDir) -> Option<MakimaId> {
    let id = match &cli.continue_session {
        Some(id) => id.clone(),
        None if cli.last_session => {
            let cwd = CwdKey::new(&cwd.to_string_lossy());
            storage.store().ok()?.latest(&cwd).ok()?
        }
        None => None,
    };
    id?.parse().ok()
}

/// The session that the flags name, if the daemon of this machine has it. No
/// host starts here for it, so nothing of its project runs here either.
fn attach_first(
    cli: &Cli,
    launch_cwd: &Path,
    storage: &StateDir,
    daemon: &LocalDaemon,
) -> Result<Option<(StartupSessions, PathBuf)>> {
    let Some(id) = wanted_session(cli, launch_cwd, storage) else {
        return Ok(None);
    };
    let attached = daemon.attach(id).map_err(|error| eyre!(error))?;
    Ok(attached.map(|DaemonThread { worker, cwd }| {
        // The folder of a project may have moved since.
        let cwd = Some(cwd).filter(|cwd| cwd.is_dir());
        (
            StartupSessions::Resume(worker, OpenSession::Stored { id }),
            cwd.unwrap_or_else(|| launch_cwd.to_owned()),
        )
    }))
}

/// The environment of this process, without what is no text.
fn shell_env() -> BTreeMap<String, String> {
    env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect()
}

/// Runs {ui}, which a signal or a closed terminal ends as the user does. While
/// {ui} leaves a share in the [`Deferral`], it gets the time for that. Without
/// one the process ends at once.
pub(super) fn run_until_stopped(
    ui: impl FnOnce(&StopRequest, &mut Option<Deferral>) -> Result<()>,
) -> Result<()> {
    let stop = StopRequest::watch().context("watch for signals")?;
    let mut deferral = None;
    let result = ui(&stop, &mut deferral);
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

pub fn run(cli: Cli, launch_cwd: PathBuf) -> Result<()> {
    if cli.print && session_picker_requested(&cli) {
        bail!(PICKER_NEEDS_TUI_ERR);
    }
    if cli.print || cli.is_sdk_mode() {
        let (storage, warnings) = open_state(&cli)?;
        return run_headless(cli, launch_cwd, &storage, warnings);
    }
    run_until_stopped(|stop, deferral| run_tui(cli, launch_cwd, stop, deferral))
}

fn open_state(cli: &Cli) -> Result<(StateDir, Vec<String>)> {
    let storage = StateDir::resolve().context("resolve data directory")?;
    let opened = open_store(&cli.storage_selection()?, &storage, &mut io::stderr())?;
    Ok((storage, opened.warnings))
}

/// Leaves a share in {deferral} once sessions are open.
fn run_tui(
    mut cli: Cli,
    launch_cwd: PathBuf,
    stop: &StopRequest,
    deferral: &mut Option<Deferral>,
) -> Result<()> {
    // Before anything of a `.env` file is in it.
    let run = RunFlags {
        lasting: cli.lasting_args(),
        first: FirstRun {
            flags: cli.first_run_args(),
            env: shell_env(),
        },
    };
    let (storage, mut warnings) = open_state(&cli)?;
    let can_ask = io::stdin().is_terminal() && io::stderr().is_terminal();
    let prompt = cli.prompt.take();
    let cli = Arc::new(cli);
    let daemon = LocalDaemon::new(storage.clone(), run);
    let attached = attach_first(&cli, &launch_cwd, &storage, &daemon)?;
    let (attached, cwd, resumed) = match attached {
        Some((sessions, cwd)) => (Some(sessions), cwd, None),
        None => {
            let (cwd, resumed) = initial_workspace(&cli, launch_cwd, &storage)?;
            (None, cwd, resumed)
        }
    };
    env::set_current_dir(&cwd).with_context(|| format!("enter {}", cwd.display()))?;
    let host = Arc::new(InProcess::new(Arc::clone(&cli), storage, cwd));
    let mut sessions = match attached {
        Some(sessions) => {
            let flags = cli.session_flags();
            if !flags.is_empty() {
                warnings.push(format!("{FLAGS_TOO_LATE}: {}", flags.join(", ")));
            }
            logging::init(&StorageConfig::default(), &ClientEnv::of_global_file());
            sessions
        }
        None => {
            let worker =
                host.start_first(|question| can_ask.then(|| makima_ui::ask_trust(question, stop)))?;
            match resumed {
                Some(session) => StartupSessions::Resume(worker, session),
                None => StartupSessions::New(worker),
            }
        }
    };
    let mut initial_prompt = read_initial_prompt(prompt, io::stdin(), !io::stdin().is_terminal())?;

    let mut session_picker = session_picker_requested(&cli);
    // A reload has the old host until the new one is there, so from here on
    // there is always a session to save.
    *deferral = Some(stop.defer());
    loop {
        let outcome = makima_ui::run(
            EventLoopParams {
                sessions,
                launcher: Arc::clone(&host) as Arc<dyn Launcher>,
                daemon: daemon.clone(),
                startup_warnings: std::mem::take(&mut warnings),
                exit_on_done: cli.exit_on_done,
                session_picker,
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
                host.finish();
                if code != 0 {
                    crate::flush_defaults();
                    std::process::exit(code);
                }
                return Ok(());
            }
            RunOutcome::Reload(reloaded) => {
                // The picker is a one-shot startup request; a later
                // `/reload` must reopen a fresh tab instead of re-prompting.
                session_picker = false;
                sessions = StartupSessions::Reload(reloaded);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const PROMPT: &str = "hello";
    const PIPED: &str = "data";
    const THIS_CWD: &str = "/here";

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
}
