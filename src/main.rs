mod cli;
mod cmd;
mod headless;
mod print;
mod project_trust;
mod sdk_mode;
mod setup;
#[cfg(feature = "ukai")]
mod ukai;
#[cfg(not(feature = "ukai"))]
#[path = "without_ukai.rs"]
mod ukai;
mod update;

#[cfg(test)]
mod architecture_tests;

mod command_attachments {
    use std::sync::Arc;

    use color_eyre::Result;
    use color_eyre::eyre::eyre;
    use makima_agent::AgentInput;
    use makima_commands::{AgentTurn, CommandAttachment};
    use makima_providers::ImageSource;

    pub(crate) fn from_images(images: &[ImageSource]) -> Arc<[CommandAttachment]> {
        images
            .iter()
            .map(|image| CommandAttachment {
                media_type: Arc::from(image.media_type.mime()),
                data: Arc::clone(&image.data),
            })
            .collect::<Vec<_>>()
            .into()
    }

    pub(crate) fn into_images(attachments: &[CommandAttachment]) -> Result<Vec<ImageSource>> {
        makima_agent::command::command_images(attachments).map_err(|error| eyre!(error))
    }

    pub(crate) fn agent_input(turn: AgentTurn) -> Result<AgentInput> {
        makima_agent::command::command_input(turn).map_err(|error| eyre!(error))
    }
}

use std::env;
use std::ffi::OsString;

use clap::Parser;

use cli::Cli;
use color_eyre::Result;
use makima_cli::flush_defaults;
pub(crate) use makima_cli::{logging, storage_setup};
use makima_lua::Bundle;

const CARGO_PACKAGE_ENV_PREFIX: &str = "CARGO_PKG_";
const CARGO_PACKAGE_ENV: [&str; 5] = [
    "CARGO_MANIFEST_DIR",
    "CARGO_MANIFEST_PATH",
    "CARGO_CRATE_NAME",
    "CARGO_BIN_NAME",
    "CARGO_PRIMARY_PACKAGE",
];

static BUNDLE: Bundle = Bundle::new(&makima_plugins::PLUGINS);

fn main() {
    strip_cargo_package_env();
    // First, before anything can ask for a path: until this runs the state,
    // config, cache and log directories resolve to nothing, which is what
    // keeps a test binary out of the directories a real run reads and writes.
    makima_storage::paths::init().expect("storage paths must be initialized exactly once");
    color_eyre::install().ok();
    let arguments: Vec<OsString> = env::args_os().collect();
    let result = ukai::run_as(&arguments).unwrap_or_else(|| run(&arguments));
    flush_defaults();
    if let Err(e) = result {
        print_error(&e);
        std::process::exit(1);
    }
}

fn run(arguments: &[OsString]) -> Result<()> {
    let cli = Cli::parse_from(arguments);
    if cli.is_worker()
        && let Err(error) = storage_setup::take_owned_token()
    {
        return Err(error.into());
    }
    cmd::dispatch(cli)
}

/// `cargo run` describes makima's own package in the environment. Build
/// scripts watch some of these variables (`rustls-ffi` reruns on
/// `CARGO_PKG_VERSION`), so a `cargo` that makima starts would see them
/// change and rebuild. Explicit env (jobstart, MCP servers) may set them again.
fn strip_cargo_package_env() {
    let names: Vec<OsString> = env::vars_os()
        .map(|(name, _)| name)
        .filter(|name| {
            name.to_str().is_some_and(|name| {
                name.starts_with(CARGO_PACKAGE_ENV_PREFIX) || CARGO_PACKAGE_ENV.contains(&name)
            })
        })
        .collect();
    for name in names {
        // SAFETY: single-threaded at startup, before any thread or async runtime
        unsafe { env::remove_var(name) };
    }
}

fn print_error(e: &color_eyre::Report) {
    const RED: &str = "\x1b[31m";
    const BOLD_RED: &str = "\x1b[1;31m";
    const DIM: &str = "\x1b[2m";
    const RESET: &str = "\x1b[0m";

    eprintln!();
    eprintln!("{BOLD_RED}✖ {e}{RESET}");
    let causes: Vec<_> = e.chain().skip(1).collect();
    let last = causes.len().saturating_sub(1);
    for (i, cause) in causes.iter().enumerate() {
        let branch = if i == last { "└─" } else { "├─" };
        eprintln!("{DIM}{branch}{RESET} {RED}{cause}{RESET}");
    }
    eprintln!();
}
