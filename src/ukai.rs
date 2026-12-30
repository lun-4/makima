//! All that this program knows of ukai: its commands, its name, and that its daemon runs sessions.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::Arc;

use clap::Subcommand;
use color_eyre::Result;
use color_eyre::eyre::bail;
use makima_lua::SessionsElsewhere;
use makima_protocol::launch::{STARTED_BY_FLAG, WORKER_COMMAND};
use makima_storage::StateDir;
use ukai_cli::{ConfigFlags, LocalDaemon, Program, RunFlags};

use crate::cli::{Cli, STORE_FLAG, flag_name};
use crate::cmd::{startup_cwd, subcmd};

const NAME: &str = "ukai";
const BELOW_MAKIMA: &str = "makima ukai";
const ONE_RUN_FLAGS: [&str; 2] = ["--yolo", "--trust"];
const DAEMON: &str = "daemon";
/// Of the flags for sessions, those that count for the daemon too.
const DAEMON_FLAGS: [&str; 2] = ["--no-plugins", "--no-jit"];
const NOT_FOR_UKAI: &str = "ukai does not take these, its threads run without them:";
const DAEMON_MOVED: &str = "`makima daemon` is gone; run `makima ukai daemon`, and `makima ukai enroll` or `makima ukai revoke` for its other commands";

#[derive(Subcommand)]
pub enum Command {
    /// Open the threads of all your machines, and manage them (experimental). `makima ukai --help` has the commands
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
        _ => (is_ukai && !runs_a_worker(rest)).then_some((NAME, rest)),
    }
}

/// A worker is makima's own, and its daemon may have been started from a file that is called `ukai`. The
/// flags of its session come first.
fn runs_a_worker(arguments: &[OsString]) -> bool {
    arguments.windows(2).any(|pair| {
        let flag = pair[1].to_str().map(flag_name);
        pair[0] == WORKER_COMMAND && flag == Some(STARTED_BY_FLAG)
    })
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
        Command::Ukai { arguments } => {
            let dropped = dropped_flags(cli, &arguments);
            if !dropped.is_empty() {
                eprintln!("{NOT_FOR_UKAI} {}", dropped.join(", "));
            }
            let program = Program {
                name: BELOW_MAKIMA,
                config,
                config_flags: ConfigFlags {
                    no_plugins: cli.no_plugins,
                    no_jit: cli.no_jit,
                },
                storage_server: cli.storage_server.clone(),
            };
            ukai_cli::run(arguments, program)
        }
        Command::Daemon { .. } => bail!(DAEMON_MOVED),
    }
}

/// What the user may take for in force in the threads, such as a tool that they do not allow.
fn dropped_flags(cli: &Cli, arguments: &[OsString]) -> Vec<String> {
    let is_daemon = arguments.first().is_some_and(|it| it == DAEMON);
    let mut dropped = cli.session_flags();
    dropped.retain(|flag| !(is_daemon && DAEMON_FLAGS.contains(&flag.as_str())));
    dropped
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
    #[test_case(&["ukai.exe", "--storage-server=ws://x", "--no-jit", "worker", "--started-by=1/1"], None ; "a_worker_that_its_file_calls_ukai")]
    #[test_case(&["ukai", "thread", "send", "id", "worker"], Some((NAME, &["thread", "send", "id", "worker"])) ; "a_message_that_says_worker")]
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

    #[test_case(&["--disallowed-tools=bash,write", "--yolo", "--model=a/b"], &["thread", "start"], &["--model", "--yolo", "--disallowed-tools"] ; "for_sessions")]
    #[test_case(&["--no-jit", "--no-plugins", "--storage-server=off"], &["daemon"], &[] ; "for_the_daemon_too")]
    #[test_case(&["--no-jit", "--no-plugins"], &["thread", "start"], &["--no-jit", "--no-plugins"] ; "for_the_daemon_alone")]
    fn flags_that_ukai_does_not_take_are_named(given: &[&str], of: &[&str], expected: &[&str]) {
        let cli = Cli::parse_from(["makima"].iter().chain(given).chain(&["ukai"]).chain(of));
        let arguments: Vec<OsString> = of.iter().map(OsString::from).collect();
        let mut dropped = dropped_flags(&cli, &arguments);
        let mut expected = expected.to_vec();
        dropped.sort_unstable();
        expected.sort_unstable();
        assert_eq!(dropped, expected);
    }

    #[test_case(&["--yolo", "--no-jit"], &["--yolo"] ; "yolo")]
    #[test_case(&["--trust", "--yolo"], &["--yolo", "--trust"] ; "both")]
    #[test_case(&["--storage-server=off", "--no-project"], &[] ; "nothing_that_lasts")]
    fn what_allows_more_counts_for_one_run(given: &[&str], expected: &[&str]) {
        let cli = Cli::parse_from(["makima"].iter().chain(given));
        assert_eq!(first_run_args(&cli), expected);
    }
}
