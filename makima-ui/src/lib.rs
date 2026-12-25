//! Single-threaded ratatui event loop; the agent runs on smol tasks in a separate thread.
//! `RuntimeChannels` bundles all flume channels to the agent. `dispatch()` processes
//! `Action`s returned by `App::update()`. Scroll and drag events are coalesced from
//! the queue to avoid jank.

mod animation;
mod app;
#[doc(hidden)]
pub mod bench_support;
mod call_rows;
mod chat;
mod click;
mod clipboard;
mod clock;
mod color_compat;
mod command_runtime;
mod components;
mod git_branch;
pub use components::keybindings;
mod highlight;
pub use highlight::highlight_ansi;
pub mod image;
mod markdown;
mod model_capabilities;
pub use markdown::text_to_lines;
mod provider_usage;
mod render_worker;
mod repaint;
mod selection;
pub mod splash;
mod text_buffer;
mod theme;
pub use theme::BUNDLED_THEMES;
pub(crate) mod terminal_image;
mod trust_card;
pub use trust_card::ask_trust;
mod update;
pub mod wrap;

mod agent;
mod event_loop;
mod input;
mod plan_approval;
mod stop;
pub use stop::StopRequest;
mod terminal;
mod terminal_da;

use std::sync::Arc;
use std::time::Instant;

use color_eyre::Result;
use makima_agent::ToolOutput;
use makima_agent::journal::SessionJournalSnapshot;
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

use event_loop::ShutdownReport;
pub use event_loop::{EventLoopParams, StartupSessions};

pub enum RunOutcome {
    Exit {
        session: Option<(MakimaId, String)>,
        code: i32,
    },
    Reload {
        tabs: Vec<Arc<SessionJournalSnapshot>>,
        focused: usize,
    },
}

fn show(params: EventLoopParams, initial_prompt: Option<String>) -> Result<ShutdownReport> {
    let stop = params.stop.clone();
    // The terminal prints when it is dropped, so a closed one must be known
    // before that.
    let (_guard, mut terminal) =
        terminal::TerminalGuard::init().inspect_err(|_| stop.check_terminal())?;
    color_compat::init();
    event_loop::EventLoop::new(&mut terminal, params)
        .and_then(|event_loop| event_loop.run(initial_prompt))
        .inspect_err(|_| stop.check_terminal())
}

pub fn run(params: EventLoopParams, initial_prompt: Option<String>) -> Result<RunOutcome> {
    let stop = params.stop.clone();
    let report = match (show(params, initial_prompt), stop.exit_code()) {
        (Ok(report), _) => report,
        (Err(error), None) => return Err(error),
        (Err(error), Some(code)) => {
            tracing::warn!(%error, "the UI failed while it was asked to stop");
            return Ok(RunOutcome::Exit {
                session: None,
                code,
            });
        }
    };
    for notice in &report.unsaved {
        eprintln!("Warning: {notice}");
    }
    let stopped = stop.exit_code();
    Ok(match report.exit {
        components::ExitRequest::Reload if stopped.is_none() => RunOutcome::Reload {
            tabs: report.tabs,
            focused: report.focused,
        },
        exit => {
            let session = report.resumable();
            let started = Instant::now();
            drop(report);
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
