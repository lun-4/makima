//! Single-threaded ratatui event loop; the agent runs on smol tasks in a separate thread.
//! `RuntimeChannels` bundles all flume channels to the agent. `dispatch()` processes
//! `Action`s returned by `App::update()`. Scroll and drag events are coalesced from
//! the queue to avoid jank.
//!
//! What is public and hidden from the docs is for `ukai-tui`, which draws a session with the same parts.

// Many types are public for `ukai-tui` alone.
#![allow(clippy::new_without_default)]

pub mod animation;
pub mod app;
#[doc(hidden)]
pub mod bench_support;
mod call_rows;
mod chat;
pub mod click;
pub mod clipboard;
mod clock;
pub mod color_compat;
mod command_runtime;
pub mod components;
pub use components::keybindings;
pub mod highlight;
pub use highlight::highlight_ansi;
pub mod image;
mod markdown;
mod model_facts;
pub use markdown::text_to_lines;
mod render_worker;
mod repaint;
pub mod selection;
mod size;
pub use size::format_size;
pub mod splash;
pub mod text_buffer;
pub mod theme;
pub use theme::BUNDLED_THEMES;
pub(crate) mod terminal_image;
mod trust_card;
pub use trust_card::ask_trust;
mod update;
mod workers;
pub mod wrap;
pub use workers::{Launcher, TabWorker, WorkerSetup, ui_config_elsewhere};

mod agent;
mod event_loop;
pub mod input;
pub mod stop;
#[cfg(unix)]
pub use stop::is_ignored;
pub use stop::{Deferral, StopRequest};
pub mod terminal;
mod terminal_da;

use std::time::Instant;

use color_eyre::Result;
use makima_agent::ToolOutput;
use makima_domain::id::MakimaId;
#[cfg(test)]
use makima_lua::Bundle;
use makima_providers::Message;
#[cfg(test)]
use makima_providers::ModelId;
use makima_providers::TokenUsage;

pub type AppSession = makima_storage::sessions::Session<Message, TokenUsage, ToolOutput>;

#[cfg(test)]
static BUNDLE: Bundle = Bundle::new(&makima_plugins::PLUGINS);

/// A test fixture's `provider/model` text as the id it names.
#[cfg(test)]
pub(crate) fn model_id(text: &str) -> ModelId {
    ModelId::parse(text).expect("test model id is provider/model")
}

pub const KEPT_BY_DAEMON: &str = "The ukai daemon goes on with this session";

use event_loop::ShutdownReport;
pub use event_loop::{EventLoopParams, Reloaded, StartupSessions, prepare_theme};

pub enum RunOutcome {
    Exit {
        session: Option<(MakimaId, String)>,
        code: i32,
    },
    /// Every tab goes on in a session host that started anew.
    Reload(Reloaded),
}

fn show(params: EventLoopParams, initial_prompt: Option<String>) -> Result<ShutdownReport> {
    let stop = params.stop.clone();
    // The terminal prints when it is dropped, so a closed one must be known
    // before that.
    let (_guard, mut terminal) =
        terminal::TerminalGuard::init().inspect_err(|_| stop.check_terminal())?;
    color_compat::init(&params.sessions.env());
    event_loop::EventLoop::new(&mut terminal, params)
        .and_then(|event_loop| event_loop.run(initial_prompt))
        .inspect_err(|_| stop.check_terminal())
}

pub fn run(params: EventLoopParams, initial_prompt: Option<String>) -> Result<RunOutcome> {
    let stop = params.stop.clone();
    let report = show(params, initial_prompt)?;
    for notice in report.unsaved.iter().chain(&makima_lua::unsaved_edits()) {
        eprintln!("Warning: {}", notice.replace(char::is_control, " "));
    }
    for title in &report.kept {
        // The first message, which may be a pasted log.
        eprintln!("{KEPT_BY_DAEMON}: {}", terminal::visible_text(title));
    }
    let stopped = stop.exit_code();
    Ok(match report.exit {
        components::ExitRequest::Reload if stopped.is_none() => RunOutcome::Reload(report.reloaded),
        exit => {
            let session = report.resumable();
            let started = Instant::now();
            drop(report);
            makima_lua::remove_unchanged_copies();
            tracing::info!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                "session buffers dropped"
            );
            RunOutcome::Exit {
                session,
                code: stopped.unwrap_or(exit.code()),
            }
        }
    })
}
