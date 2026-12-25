//! The TUI of ukai: the threads of all your machines through this machine's
//! daemon.
//!
//! A thread on screen is a session like any other: the event loop of the makima
//! TUI draws it, over a connection that the daemon carries to the thread's
//! worker (`event_loop/visit.rs`). What is here are the screens around it. They
//! draw what the core shows, which every client of ukai runs, and `shell.rs`
//! carries out what it says; no protocol, plugin VM or network is in here.

mod compose;
mod daemon;
mod home;
mod local;
mod look;
mod parts;
mod qr;
mod reader;
mod shell;
#[cfg(test)]
mod tests;
mod transcript;
mod views;
mod world;

use std::path::PathBuf;

use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};
use makima_config::env::ClientEnv;
use makima_lua::unsaved_edits;
use makima_storage::StateDir;
use ratatui::DefaultTerminal;

use crate::color_compat;
use crate::event_loop::EventLoop;
use crate::input::InputReader;
use crate::terminal::{self, TerminalGuard};

use home::{Departure, Go, Home, Wake};
pub use local::{DaemonThread, LocalDaemon};
pub use look::web_look;
pub use parts::format_size;
pub use qr::{invitation_help, qr_lines};
use shell::Shell;
pub use transcript::{Said, transcript};

const WINDOW_TITLE: &str = "ukai";

pub struct UkaiParams {
    pub state: StateDir,
    /// Where new threads belong, when a project is there.
    pub cwd: PathBuf,
}

/// Shows the threads until the user quits. They go on.
pub fn run_ukai(params: UkaiParams) -> Result<()> {
    let result = show_threads(params);
    for edit in unsaved_edits() {
        eprintln!("Warning: {edit}");
    }
    result
}

fn show_threads(params: UkaiParams) -> Result<()> {
    let UkaiParams { state, cwd } = params;
    let (_guard, mut terminal) = TerminalGuard::init()?;
    color_compat::init(&ClientEnv::of_global_file());
    EventLoop::prepare_theme();
    let input = InputReader::spawn();
    let shell = Shell::start(state.clone()).context("start the core of ukai")?;
    let mut home = Home::new(state, shell, cwd);
    loop {
        name_window();
        match show(&mut home, &mut terminal, &input)? {
            Go::Quit => {
                home.close();
                return Ok(());
            }
            Go::Suspend => {
                let _paused = input.pause();
                terminal::suspend(&mut terminal);
            }
            Go::Visit(departure) => {
                let Departure {
                    thread,
                    opened,
                    visit,
                } = *departure;
                let visiting = EventLoop::visiting(&mut terminal, input.clone(), opened, visit);
                home.come_back(&thread, visiting.visit()?);
            }
        }
    }
}

fn name_window() {
    if let Err(error) = terminal::set_window_title(WINDOW_TITLE) {
        tracing::warn!(%error, "the window was not named");
    }
}

/// Draws the screens until the user goes elsewhere.
fn show(home: &mut Home, terminal: &mut DefaultTerminal, input: &InputReader) -> Result<Go> {
    loop {
        if let Some(go) = home.catch_up() {
            return Ok(go);
        }
        terminal.draw(|frame| {
            home.draw(frame);
            color_compat::downgrade_if_needed(frame.buffer_mut());
        })?;
        let mut wake = smol::block_on(home.wake(input.receiver()));
        // What is typed fast is handled before the next frame.
        loop {
            match wake {
                Wake::Input(event) => {
                    if let Some(go) = home.handle(event) {
                        return Ok(go);
                    }
                }
                Wake::InputGone => return Err(eyre!("terminal input reader stopped")),
                Wake::Core(news) => {
                    home.hear(news);
                    break;
                }
                Wake::Look => break,
            }
            match input.receiver().try_recv() {
                Ok(event) => wake = Wake::Input(event),
                Err(_) => break,
            }
        }
    }
}
