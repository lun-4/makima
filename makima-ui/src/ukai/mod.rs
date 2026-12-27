//! The TUI of ukai: the threads of all your machines through this machine's
//! daemon.
//!
//! The screens draw what the core shows, which every client of ukai runs, and
//! `shell.rs` carries out what it says; no protocol, plugin VM or network is in
//! here. A thread on screen (`thread.rs`) is drawn with the components of the
//! makima TUI.

mod compose;
mod daemon;
mod dialog;
mod field;
mod home;
mod late;
mod local;
mod look;
mod parts;
mod qr;
mod shell;
mod surfaces;
mod talk;
#[cfg(test)]
mod tests;
mod thread;
mod transcript;
mod views;
mod world;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};
use futures_lite::future::or;
use makima_config::env::ClientEnv;
use makima_lua::passed_on;
use makima_storage::StateDir;
use ratatui::DefaultTerminal;
use ukai_core_host::check_built;

use crate::color_compat;
use crate::event_loop::EventLoop;
use crate::input::InputReader;
use crate::stop::StopRequest;
use crate::terminal::{self, TerminalGuard};
use crate::theme::{self, ThemesProvider};

use home::{Go, Home, WINDOW_TITLE, Wake};
use late::ReturnedCopy;
pub use local::{DaemonThread, LocalDaemon};
pub use look::web_look;
pub use parts::format_size;
pub use qr::{invitation_help, qr_lines};
use shell::Shell;
pub use transcript::{Said, transcript};

/// An editor that returns faster than anybody reads may not have waited.
const AT_ONCE: Duration = Duration::from_secs(2);

pub struct UkaiParams {
    pub state: StateDir,
    /// Where new threads belong, when a project is there.
    pub cwd: PathBuf,
    pub stop: StopRequest,
}

/// Shows the threads until the user quits, or a signal or a closed terminal
/// ends it. They go on.
pub fn run_ukai(params: UkaiParams) -> Result<()> {
    let UkaiParams { state, cwd, stop } = params;
    // On a screen of its own, it would be gone with the screen.
    check_built()?;
    // The terminal prints when it is dropped, so a closed one must be known
    // before that.
    let (guard, mut terminal) = TerminalGuard::init().inspect_err(|_| stop.check_terminal())?;
    let env = ClientEnv::of_global_file();
    color_compat::init(&env);
    EventLoop::prepare_theme();
    let input = InputReader::spawn();
    let appearance = passed_on::appearance(daemon::ui_config().tool_output_lines)?;
    let appearance = serde_json::from_str(&appearance)?;
    let themes = theme::default_provider().clone();
    let shell = Shell::start(state, appearance, themes.names());
    let shell = shell.context("start the core of ukai")?;
    let mut home = Home::new(shell, themes, cwd);
    name_window(WINDOW_TITLE);
    loop {
        let go = match show(&mut home, &mut terminal, &input, &stop) {
            Ok(go) => go,
            Err(error) => {
                stop.check_terminal();
                home.close();
                return Err(error);
            }
        };
        match go {
            Go::Quit => {
                let unsaved = home.close();
                drop(guard);
                for notice in unsaved {
                    eprintln!("Warning: {}", notice.replace(char::is_control, " "));
                }
                return Ok(());
            }
            Go::Suspend => {
                let _paused = input.pause();
                terminal::suspend(&mut terminal, &stop);
            }
            Go::Edit { what, name, text } => {
                home.go_away();
                let began = Instant::now();
                let edited = {
                    let _paused = input.pause();
                    terminal::edit_copy(&name, &text, &env, &mut terminal, &stop)
                };
                let edited = edited.map(|(edited, path)| {
                    let copy = ReturnedCopy {
                        name,
                        path,
                        is_changed: edited != text,
                        known: edited.clone(),
                        at_once: began.elapsed() < AT_ONCE,
                    };
                    home.watch_copy(&what, copy);
                    edited
                });
                home.come_back(what, edited);
            }
        }
    }
}

fn name_window(title: &str) {
    if let Err(error) = terminal::set_window_title(title) {
        tracing::warn!(%error, "the window was not named");
    }
}

/// Draws the screens until the user goes elsewhere.
fn show(
    home: &mut Home,
    terminal: &mut DefaultTerminal,
    input: &InputReader,
    stop: &StopRequest,
) -> Result<Go> {
    loop {
        if stop.is_requested() {
            return Ok(Go::Quit);
        }
        if let Some(go) = home.catch_up() {
            return Ok(go);
        }
        home.resized(terminal.size()?);
        terminal.draw(|frame| {
            home.draw(frame);
            color_compat::downgrade_if_needed(frame.buffer_mut());
        })?;
        home.drawn();
        if let Some(title) = home.take_title() {
            name_window(&title);
        }
        let mut wake = smol::block_on(or(home.wake(input.receiver()), async {
            stop.requested().await;
            Wake::Look
        }));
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
