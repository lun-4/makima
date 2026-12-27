//! What the chats draw, for a test that names a file with [`FILE_ENV`]: it gets there what each of them
//! shows, whenever that changed and the worker has nothing more to say. Only builds with debug
//! assertions have it.
//!
//! It leaves out what is written right now, and the time of day beside a call.

use std::collections::BTreeMap;
use std::env;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_config::UiConfig;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;
use ratatui::{Frame, Terminal};
use serde::Serialize;

use crate::app::App;
use crate::components::DisplayMessage;
use crate::components::messages::MessagesPanel;
use crate::theme::ThemesProvider;

const FILE_ENV: &str = "MAKIMA_TEST_CONVERSATIONS";
const WIDTH: u16 = 100;
/// No test has a longer conversation.
const HEIGHT: u16 = 1000;

/// A row, and where in it another style begins.
type Row = (String, String);

#[derive(PartialEq, Serialize)]
struct Shown {
    is_main: bool,
    chat: Vec<Row>,
}

pub(super) struct Beside {
    file: Option<PathBuf>,
    written: BTreeMap<String, Shown>,
}

impl Default for Beside {
    fn default() -> Self {
        Self {
            file: env::var_os(FILE_ENV).map(PathBuf::from),
            written: BTreeMap::new(),
        }
    }
}

impl App {
    /// After each turn of the event loop.
    pub(crate) fn compare_conversations(&mut self) {
        let session = self.queue.session().cloned();
        let Some((session, outbox)) = session.zip(self.queue.outbox.as_mut()) else {
            return;
        };
        let Some(file) = outbox.beside.file.clone() else {
            return;
        };
        let look = Look {
            config: &self.ui_config,
            themes: &self.theme_provider,
        };
        if !session.is_even() || outbox.session.is_asking() {
            return;
        }
        let written = &mut outbox.beside.written;
        for (index, chat) in self.chats.iter().enumerate() {
            let Some(agent) = chat.agent_id.map(|agent| agent.to_string()) else {
                continue;
            };
            let shown = Shown {
                is_main: index == 0,
                chat: look.draw(chat.messages()),
            };
            if written.get(&agent) == Some(&shown) {
                continue;
            }
            if let Err(error) = write(&file, &agent, &shown) {
                tracing::error!(%error, "conversations are not compared");
            }
            written.insert(agent, shown);
        }
    }
}

#[derive(Clone, Copy)]
struct Look<'a> {
    config: &'a UiConfig,
    themes: &'a Arc<dyn ThemesProvider>,
}

impl Look<'_> {
    fn draw(self, messages: &[DisplayMessage]) -> Vec<Row> {
        let mut panel = MessagesPanel::new(self.config.clone(), None, Arc::clone(self.themes));
        let messages = messages.iter().map(|message| DisplayMessage {
            timestamp: None,
            ..message.clone()
        });
        panel.load_messages(messages.collect());
        self.cells(|frame| panel.view(frame, frame.area(), false, true))
    }

    fn cells(self, draw: impl FnOnce(&mut Frame)) -> Vec<Row> {
        let area = Rect::new(0, 0, WIDTH, HEIGHT);
        let Ok(mut terminal) = Terminal::new(TestBackend::new(area.width, area.height));
        let Ok(_) = terminal.draw(draw);
        let cells = terminal.backend().buffer().content();
        let rows = cells.chunks(usize::from(area.width)).map(|cells| {
            let text: String = cells.iter().map(|cell| cell.symbol()).collect();
            let mut style = String::new();
            let mut before = None;
            for (column, cell) in cells.iter().enumerate() {
                let own = (cell.fg, cell.bg, cell.modifier);
                if cell.symbol() != " " && before.replace(own) != Some(own) {
                    style += &format!("{column}{own:?} ");
                }
            }
            (text.trim_end().to_owned(), style)
        });
        rows.filter(|(text, _)| !text.is_empty()).collect()
    }
}

fn write(file: &Path, agent: &str, shown: &Shown) -> io::Result<()> {
    let line = serde_json::to_string(&(agent, shown))?;
    let mut file = OpenOptions::new().create(true).append(true).open(file)?;
    file.write_all(format!("{line}\n").as_bytes())
}
