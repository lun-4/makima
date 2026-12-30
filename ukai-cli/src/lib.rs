//! ukai's command line, and what it does for makima's sessions. The binary hands the arguments over
//! unread, and what only it knows, as a [`Program`].

mod args;
mod commands;
mod daemon;
mod elsewhere;
mod old_places;
mod sessions;

use std::env;
use std::ffi::OsString;

use clap::{CommandFactory, FromArgMatches};
use color_eyre::Result;
use color_eyre::eyre::Context;
use makima_cli::storage_setup::{StorageServer, open_store_or_warn, select_from_env};
use makima_cli::{logging, run_until_stopped};
use makima_config::env::ClientEnv;
use makima_config::{Config, StorageConfig};
use makima_storage::StateDir;
use ukai_tui::UkaiParams;

use args::{Cli, Command};
pub use elsewhere::{LocalDaemon, RunFlags};

const CWD_ERR: &str = "cannot read the current directory (was it deleted?)";

/// The program that ukai is a part of.
pub struct Program {
    /// How the user calls ukai here, `ukai` or `makima ukai`.
    pub name: &'static str,
    /// Reads the user's configuration of makima, which says how much is logged.
    pub config: fn(ConfigFlags) -> Result<Config>,
    /// What the user said before the arguments of ukai.
    pub config_flags: ConfigFlags,
    pub storage_server: Option<StorageServer>,
}

/// How the configuration of makima is read.
#[derive(Clone, Copy, Debug, Default)]
pub struct ConfigFlags {
    /// Without the user's `init.lua` files.
    pub no_plugins: bool,
    /// Without native code.
    pub no_jit: bool,
}

/// Runs the command that the {arguments} name, which begin after the name of the program.
pub fn run(arguments: impl IntoIterator<Item = OsString>, program: Program) -> Result<()> {
    let arguments = [program.name.into()].into_iter().chain(arguments);
    let matches = Cli::command()
        .bin_name(program.name)
        .get_matches_from(arguments);
    let Cli {
        storage_server,
        command,
    } = Cli::from_arg_matches(&matches).unwrap_or_else(|error| error.exit());
    let state = StateDir::resolve().context("resolve state directory")?;
    match command {
        None => {
            old_places::check(&state)?;
            threads(state, storage_server.or(program.storage_server))
        }
        Some(Command::Daemon(args)) => {
            old_places::check(&state)?;
            let ConfigFlags { no_plugins, no_jit } = program.config_flags;
            let config = (program.config)(ConfigFlags {
                no_plugins: no_plugins || args.no_plugins,
                no_jit: no_jit || args.no_jit,
            })?;
            logging::init(&config.storage, &ClientEnv::default());
            daemon::daemon(&state, args)
        }
        Some(command) => {
            if matches!(command, Command::Check) {
                old_places::check(&state)?;
            }
            commands::on_stdio(|input, out| commands::run(command, &state, input, out))
        }
    }
}

/// The TUI.
fn threads(state: StateDir, storage_server: Option<StorageServer>) -> Result<()> {
    open_store_or_warn(&select_from_env(storage_server)?, &state)?;
    logging::init(&StorageConfig::default(), &ClientEnv::default());
    let cwd = env::current_dir().context(CWD_ERR)?;
    run_until_stopped(|stop, deferral| {
        *deferral = Some(stop.defer());
        let stop = stop.clone();
        let params = UkaiParams { state, cwd, stop };
        ukai_tui::run_ukai(params).context("run the ukai TUI")
    })
}
