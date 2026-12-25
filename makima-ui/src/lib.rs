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
pub use components::keybindings;
mod highlight;
pub use highlight::highlight_ansi;
pub mod image;
mod markdown;
mod model_facts;
pub use markdown::text_to_lines;
mod render_worker;
mod repaint;
mod selection;
pub mod splash;
mod text_buffer;
mod theme;
pub use theme::BUNDLED_THEMES;
pub(crate) mod terminal_image;
mod trust_card;
mod ukai;
pub use trust_card::ask_trust;
pub use ukai::{
    DaemonThread, LocalDaemon, Said, UkaiParams, format_size, invitation_help, qr_lines, run_ukai,
    transcript, web_look,
};
mod update;
mod workers;
pub mod wrap;
pub use workers::{Launcher, TabWorker, WorkerProcess, WorkerSetup};

mod agent;
mod event_loop;
mod input;
mod terminal;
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

pub use event_loop::{EventLoopParams, Reloaded, StartupSessions};

pub enum RunOutcome {
    Exit {
        session: Option<(MakimaId, String)>,
        code: i32,
    },
    /// Every tab goes on in a worker that started anew.
    Reload(Reloaded),
}

pub fn run(params: EventLoopParams, initial_prompt: Option<String>) -> Result<RunOutcome> {
    let report = {
        let (_guard, mut terminal) = terminal::TerminalGuard::init()?;
        color_compat::init(&params.sessions.env());
        let el = event_loop::EventLoop::new(&mut terminal, params)?;
        el.run(initial_prompt)?
    };
    for notice in report.unsaved.iter().chain(&makima_lua::unsaved_edits()) {
        eprintln!("Warning: {notice}");
    }
    for title in &report.kept {
        eprintln!("{KEPT_BY_DAEMON}: {title}");
    }
    Ok(match report.exit {
        components::ExitRequest::Reload => RunOutcome::Reload(report.reloaded),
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
                code: exit.code(),
            }
        }
    })
}
