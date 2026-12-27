//! All that this program knows of ukai: its commands, its name, and that its daemon runs sessions.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::Arc;

use clap::Subcommand;
use color_eyre::Result;
use color_eyre::eyre::bail;
use makima_lua::SessionsElsewhere;
use makima_storage::StateDir;
use ukai_cli::{ConfigFlags, LocalDaemon, Program, RunFlags};

use crate::cli::{Cli, STORE_FLAG, flag_name};
use crate::cmd::{startup_cwd, subcmd};

const NAME: &str = "ukai";
const BELOW_MAKIMA: &str = "makima ukai";
/// A worker is makima's own, whatever the file is called that it was started from.
const WORKER: &str = "worker";
const ONE_RUN_FLAGS: [&str; 2] = ["--yolo", "--trust"];
const DAEMON_MOVED: &str = "`makima daemon` is gone; run `makima ukai daemon`, and `makima ukai enroll` or `makima ukai revoke` for its other commands";

#[derive(Subcommand)]
pub enum Command {
    /// Open the threads of all your machines, and manage them. `makima ukai --help` has the commands
    #[command(disable_help_flag = true, disable_help_subcommand = true)]
    Ukai {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        arguments: Vec<OsString>,
    },
    #[command(hide = true, disable_help_flag = true, disable_help_subcommand = true)]
    Daemon {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        arguments: Vec<OsString>,
    },
}

/// What the user wants of ukai, unread: this program is called `ukai`, or that is the first word.
fn wanted(arguments: &[OsString]) -> Option<(&'static str, &[OsString])> {
    let (program, rest) = arguments.split_first()?;
    let first = rest.first().and_then(|word| word.to_str());
    let is_ukai = Path::new(program)
        .file_stem()
        .and_then(OsStr::to_str)
        .is_some_and(|name| name.eq_ignore_ascii_case(NAME));
    match first {
        Some(NAME) if !is_ukai => Some((BELOW_MAKIMA, &rest[1..])),
        Some(WORKER) => None,
        _ => is_ukai.then_some((NAME, rest)),
    }
}

/// Runs what the {arguments} of this process want of ukai, if they do.
pub fn run_as(arguments: &[OsString]) -> Option<Result<()>> {
    let (name, arguments) = wanted(arguments)?;
    let program = Program {
        name,
        config,
        config_flags: ConfigFlags::default(),
        storage_server: None,
    };
    Some(ukai_cli::run(arguments.to_vec(), program))
}

/// Runs a command that came after flags of makima.
pub fn run(command: Command, cli: &Cli) -> Result<()> {
    match command {
        Command::Ukai { arguments } => ukai_cli::run(
            arguments,
            Program {
                name: BELOW_MAKIMA,
                config,
                config_flags: ConfigFlags {
                    no_plugins: cli.no_plugins,
                    no_jit: cli.no_jit,
                },
                storage_server: cli.storage_server.clone(),
            },
        ),
        Command::Daemon { .. } => bail!(DAEMON_MOVED),
    }
}

fn config(flags: ConfigFlags) -> Result<makima_config::Config> {
    subcmd::global_config(&startup_cwd()?, flags.no_plugins, flags.no_jit)
}

/// The sessions that the daemon of this machine has. With the flags and the environment that this
/// process has now, for a session that goes there.
pub fn sessions(cli: &Cli, state: &StateDir) -> Option<Arc<dyn SessionsElsewhere>> {
    let run = RunFlags::now(lasting_args(cli), first_run_args(cli));
    Some(Arc::new(LocalDaemon::new(state.clone(), run)))
}

/// Those that hold for every worker of a session that goes to a daemon, which has a store of its own.
fn lasting_args(cli: &Cli) -> Vec<String> {
    let mut args = cli.worker_args();
    args.retain(|arg| !ONE_RUN_FLAGS.contains(&arg.as_str()) && flag_name(arg) != STORE_FLAG);
    args
}

/// Those that allow more, which count for one run: there for the first worker alone.
fn first_run_args(cli: &Cli) -> Vec<String> {
    let mut args = cli.worker_args();
    args.retain(|arg| ONE_RUN_FLAGS.contains(&arg.as_str()));
    args
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use test_case::test_case;

    use super::*;

    #[test_case(&["makima"], None ; "makima")]
    #[test_case(&["makima", "ukai"], Some((BELOW_MAKIMA, &[])) ; "below_makima")]
    #[test_case(&["makima", "ukai", "--help"], Some((BELOW_MAKIMA, &["--help"])) ; "with_a_flag")]
    #[test_case(&["makima", "-c", "ukai"], None ; "a_word_that_is_no_command")]
    #[test_case(&["/usr/bin/ukai", "nodes"], Some((NAME, &["nodes"])) ; "by_its_name")]
    #[test_case(&["ukai.exe"], Some((NAME, &[])) ; "on_windows")]
    #[test_case(&["/usr/bin/ukai", "worker"], None ; "a_worker_that_its_file_calls_ukai")]
    #[test_case(&["/opt/ukai/makima", "daemon"], None ; "a_folder_is_no_name")]
    fn the_name_or_the_first_word_leads_to_ukai(
        given: &[&str],
        expected: Option<(&'static str, &[&str])>,
    ) {
        let given: Vec<OsString> = given.iter().map(Into::into).collect();
        let expected = expected
            .map(|(name, rest)| (name, rest.iter().map(OsString::from).collect::<Vec<_>>()));
        let wanted = wanted(&given).map(|(name, rest)| (name, rest.to_vec()));
        assert_eq!(wanted, expected);
    }

    #[test_case(&["daemon"] ; "alone")]
    #[test_case(&["daemon", "enroll", "ukai1abc"] ; "with_a_command")]
    #[test_case(&["daemon", "--help"] ; "with_a_flag")]
    fn the_old_command_says_what_to_run(given: &[&str]) {
        let mut cli = Cli::parse_from(["makima"].iter().chain(given));
        let Some(crate::cli::Command::Ukai(command)) = cli.command.take() else {
            panic!("not of ukai");
        };
        let told = run(command, &cli).unwrap_err().to_string();
        assert_eq!(told, DAEMON_MOVED);
    }

    #[test_case(&["--disallowed-tools=bash,write", "--allowed-tools=read"], &["--allowed-tools=read", "--disallowed-tools=bash", "--disallowed-tools=write"] ; "tools")]
    #[test_case(&["--no-project", "--no-plugins", "--no-commands"], &["--no-commands", "--no-plugins", "--no-project"] ; "what_is_not_loaded")]
    #[test_case(&["--system-prompt=a=b", "--append-system-prompt=c"], &["--system-prompt=a=b", "--append-system-prompt=c"] ; "prompts")]
    #[test_case(&["--yolo", "--trust", "--storage-server=off", "--model=openai/gpt-5"], &[] ; "not_what_counts_for_one_run")]
    fn a_session_keeps_what_restricts_it(given: &[&str], expected: &[&str]) {
        let cli = Cli::parse_from(["makima"].iter().chain(given));
        assert_eq!(lasting_args(&cli), expected);
    }

    #[test_case(&["--yolo", "--no-jit"], &["--yolo"] ; "yolo")]
    #[test_case(&["--trust", "--yolo"], &["--yolo", "--trust"] ; "both")]
    #[test_case(&["--storage-server=off", "--no-project"], &[] ; "nothing_that_lasts")]
    fn what_allows_more_counts_for_one_run(given: &[&str], expected: &[&str]) {
        let cli = Cli::parse_from(["makima"].iter().chain(given));
        assert_eq!(first_run_args(&cli), expected);
    }
}
