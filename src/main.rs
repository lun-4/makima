mod cli;
mod cmd;
mod headless;
mod logging;
mod print;
mod project_trust;
mod sdk_mode;
mod setup;
mod storage_setup;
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
use makima_lua::Bundle;
use makima_storage::defaults::flush_all;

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
    let result = cmd::dispatch(Cli::parse());
    flush_defaults();
    if let Err(e) = result {
        print_error(&e);
        std::process::exit(1);
    }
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

/// Writes the defaults still pending, and says on stderr, after the terminal
/// is restored, what could not be saved.
pub(crate) fn flush_defaults() {
    for unsaved in flush_all() {
        eprintln!("Warning: {unsaved}");
    }
}

// Luau's JIT (mlua's `luau-jit`) calls `__clear_cache`. musl gets it from
// libgcc (the link-arg in .cargo/config.toml); bionic exports no such symbol.
#[cfg(all(target_os = "android", target_arch = "aarch64"))]
#[unsafe(no_mangle)]
extern "C" fn __clear_cache(start: *mut u8, end: *mut u8) {
    use core::arch::asm;

    const LINE: usize = 64;
    let begin = (start as usize) & !(LINE - 1);
    let end = end as usize;
    unsafe {
        let mut addr = begin;
        while addr < end {
            asm!("dc cvau, {addr}", addr = in(reg) addr, options(nostack, preserves_flags));
            addr += LINE;
        }
        asm!("dsb ish", options(nostack, preserves_flags));
        addr = begin;
        while addr < end {
            asm!("ic ivau, {addr}", addr = in(reg) addr, options(nostack, preserves_flags));
            addr += LINE;
        }
        asm!("dsb ish", options(nostack, preserves_flags));
        asm!("isb", options(nostack, preserves_flags));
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
