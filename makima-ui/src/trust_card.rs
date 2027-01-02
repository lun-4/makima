//! The folder-trust question, drawn once before the main UI opens.
//!
//! Not an `App` overlay: it runs while the process is still single-threaded, so
//! a grant can load the project environment through `set_var` before anything
//! long-lived exists. It renders in normal flow rather than the alternate
//! screen, so the main UI opens over it and a declined question stays in
//! scrollback.

use std::io::{self, stdout};
use std::process::exit;

use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind};
use crossterm::terminal;
use makima_config::project::{TRUST_DOCS, TrustAnswer, TrustQuestion, trust_question_lines};
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ratatui::{DefaultTerminal, Frame, Terminal, TerminalOptions, Viewport};

use crate::components::modal::{framed_height, panel_block};
use crate::components::{hint_line, is_ctrl};
use crate::terminal::{Held, hold};
use crate::theme;
use makima_agent::stop::StopRequest;

const TITLE: &str = " Folder Trust ";
const HINTS: &[(&str, &str)] = &[
    ("t/y", "Trust"),
    ("n", "Not now"),
    ("↑/↓", "Select"),
    ("Enter", "Confirm"),
];
/// Ctrl-C at the old stderr prompt killed makima, and continuing into a
/// restricted UI would only make the user quit twice.
const INTERRUPTED_EXIT_CODE: i32 = 130;
const SELECTED_MARKER: &str = "> ";
const UNSELECTED_MARKER: &str = "  ";
const INDENT: &str = "  ";
const FALLBACK_WIDTH: u16 = 80;

struct Choice {
    answer: TrustAnswer,
    label: &'static str,
    effect: &'static str,
}

/// "Not now" sits in the middle and is preselected, so Enter and Esc are both
/// safe. "Never" is reachable only by selecting it: a permanent no should cost
/// a deliberate keystroke, not a mistyped one.
const CHOICES: &[Choice] = &[
    Choice {
        answer: TrustAnswer::Trust,
        label: "Trust this folder",
        effect: "load its shared config now and on every later start",
    },
    Choice {
        answer: TrustAnswer::NotNow,
        label: "Not now",
        effect: "stay restricted this run, ask again next start",
    },
    Choice {
        answer: TrustAnswer::Never,
        label: "Never",
        effect: "remember the no and stop asking",
    },
];
const DEFAULT_CHOICE: usize = 1;

/// Asks, and answers `NotNow` if anything at all goes wrong. There is no path
/// through this module that yields `Trust` without a keypress that says so.
pub fn ask_trust(question: &TrustQuestion, stop: &StopRequest) -> TrustAnswer {
    let mut card = TrustCard::new(question);
    match draw_and_read(&mut card, stop) {
        Ok(answer) => answer,
        Err(error) => {
            tracing::warn!(%error, "could not draw the folder trust card, staying restricted");
            TrustAnswer::NotNow
        }
    }
}

struct TrustCard {
    body: Vec<String>,
    selected: usize,
}

impl TrustCard {
    fn new(question: &TrustQuestion) -> Self {
        Self {
            body: trust_question_lines(question),
            selected: DEFAULT_CHOICE,
        }
    }

    /// Pure, so the key handling is testable without a terminal. Ctrl-C is
    /// deliberately not an answer; the caller turns it into an exit.
    fn handle_key(&mut self, key: KeyEvent) -> Option<TrustAnswer> {
        match key.code {
            KeyCode::Char('t' | 'T' | 'y' | 'Y') => Some(TrustAnswer::Trust),
            KeyCode::Char('n' | 'N') | KeyCode::Esc => Some(TrustAnswer::NotNow),
            KeyCode::Enter => Some(CHOICES[self.selected].answer),
            KeyCode::Up | KeyCode::BackTab => {
                self.selected = (self.selected + CHOICES.len() - 1) % CHOICES.len();
                None
            }
            KeyCode::Down | KeyCode::Tab => {
                self.selected = (self.selected + 1) % CHOICES.len();
                None
            }
            _ => None,
        }
    }

    fn lines(&self) -> Vec<Line<'static>> {
        let theme = theme::current();
        let mut lines = vec![Line::raw("")];
        lines.extend(self.body.iter().map(|line| {
            let text = format!("{INDENT}{line}");
            if line == TRUST_DOCS {
                Line::styled(text, theme.item_desc)
            } else {
                Line::raw(text)
            }
        }));
        lines.push(Line::raw(""));
        for (index, choice) in CHOICES.iter().enumerate() {
            let selected = index == self.selected;
            let marker = if selected {
                SELECTED_MARKER
            } else {
                UNSELECTED_MARKER
            };
            let label = if selected {
                theme.item_selected
            } else {
                theme.item
            };
            lines.push(Line::from(vec![
                Span::raw(INDENT),
                Span::styled(marker, label),
                Span::styled(choice.label, label),
                Span::styled(format!(" — {}", choice.effect), theme.item_desc),
            ]));
        }
        lines.push(Line::raw(""));
        lines.push(hint_line(HINTS));
        lines
    }

    fn height(&self, width: u16) -> u16 {
        framed_height(self.lines(), width)
    }

    fn view(&self, frame: &mut Frame, area: Rect) {
        let theme = theme::current();
        let block = panel_block(TITLE).style(Style::new().bg(theme.background));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        frame.render_widget(
            Paragraph::new(self.lines()).wrap(Wrap { trim: false }),
            inner,
        );
    }
}

fn draw_and_read(card: &mut TrustCard, stop: &StopRequest) -> io::Result<TrustAnswer> {
    let width = terminal::size().map_or(FALLBACK_WIDTH, |(width, _)| width);
    let height = card.height(width);
    hold(Held::RawMode);
    let result = terminal::enable_raw_mode().and_then(|()| run(card, height, stop));
    terminal::disable_raw_mode().ok();
    hold(Held::Nothing);
    result
}

fn run(card: &mut TrustCard, height: u16, stop: &StopRequest) -> io::Result<TrustAnswer> {
    let mut terminal = Terminal::with_options(
        CrosstermBackend::new(stdout()),
        TerminalOptions {
            viewport: Viewport::Inline(height),
        },
    )?;
    // The terminal prints when it is dropped, so a closed one must be known
    // before that.
    ask(&mut terminal, card, height).inspect_err(|_| stop.check_terminal())
}

fn ask(
    terminal: &mut DefaultTerminal,
    card: &mut TrustCard,
    height: u16,
) -> io::Result<TrustAnswer> {
    terminal.hide_cursor()?;

    let answer = loop {
        terminal.draw(|frame| card.view(frame, frame.area()))?;
        match event::read()? {
            Event::Key(key) if key.kind == KeyEventKind::Press => {
                if is_ctrl(&key) && matches!(key.code, KeyCode::Char('c' | 'C')) {
                    terminal.show_cursor().ok();
                    terminal::disable_raw_mode().ok();
                    exit(INTERRUPTED_EXIT_CODE);
                }
                if let Some(answer) = card.handle_key(key) {
                    break answer;
                }
            }
            Event::Resize(..) => terminal.autoresize()?,
            _ => {}
        }
    };

    terminal.draw(|frame| card.view(frame, frame.area()))?;
    terminal.show_cursor()?;
    // Leaves the answered card above the cursor, so the shell prompt after the
    // session does not land on top of it.
    terminal.backend_mut().append_lines(height)?;
    Ok(answer)
}

#[cfg(test)]
mod tests {
    use crossterm::event::KeyModifiers;
    use makima_config::project::GatedFile;
    use makima_storage::trusted_folders::CanonicalFolder;
    use test_case::test_case;

    use super::*;

    const CTRL_C: char = 'c';

    fn card() -> TrustCard {
        let folder = CanonicalFolder::resolve(std::env::temp_dir().as_path()).unwrap();
        TrustCard::new(&TrustQuestion {
            folder,
            present: vec![GatedFile::InitLua],
            added: Vec::new(),
        })
    }

    fn press(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    #[test_case(KeyCode::Char('t'), TrustAnswer::Trust ; "t_trusts")]
    #[test_case(KeyCode::Char('y'), TrustAnswer::Trust ; "y_trusts")]
    #[test_case(KeyCode::Char('n'), TrustAnswer::NotNow ; "n_defers")]
    #[test_case(KeyCode::Esc, TrustAnswer::NotNow ; "esc_defers")]
    #[test_case(KeyCode::Enter, TrustAnswer::NotNow ; "enter_takes_the_safe_default")]
    fn a_key_answers_the_question(code: KeyCode, expected: TrustAnswer) {
        assert_eq!(card().handle_key(press(code)), Some(expected));
    }

    /// The permanent no costs a deliberate selection, so no single keystroke
    /// can reach it.
    #[test_case(KeyCode::Down ; "down")]
    #[test_case(KeyCode::Tab ; "tab")]
    fn never_is_reachable_only_by_selecting_it(code: KeyCode) {
        let mut card = card();

        assert_eq!(card.handle_key(press(code)), None);
        assert_eq!(
            card.handle_key(press(KeyCode::Enter)),
            Some(TrustAnswer::Never)
        );
    }

    #[test]
    fn up_from_the_default_selects_trust() {
        let mut card = card();

        assert_eq!(card.handle_key(press(KeyCode::Up)), None);
        assert_eq!(
            card.handle_key(press(KeyCode::Enter)),
            Some(TrustAnswer::Trust)
        );
    }

    /// Ctrl-C exits the process, so it must never surface as an answer the
    /// caller could record.
    #[test]
    fn ctrl_c_is_not_an_answer() {
        let key = KeyEvent::new(KeyCode::Char(CTRL_C), KeyModifiers::CONTROL);

        assert_eq!(card().handle_key(key), None);
    }
}
