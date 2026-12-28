//! What the chats draw, for a test that names a file with [`FILE_ENV`]: it gets there what each of them
//! shows, whenever that changed and the worker has nothing more to say. Only builds with debug
//! assertions have it.
//!
//! What the model writes right now is behind the rest, as rows. It leaves out the time of day beside a call.

use std::collections::BTreeMap;
use std::env;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_config::UiConfig;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use serde::Serialize;

use crate::app::App;
use crate::components::messages::MessagesPanel;
use crate::components::tool_display::status_style;
use crate::components::{DisplayMessage, ToolStatus};
use crate::theme::ThemesProvider;

const FILE_ENV: &str = "MAKIMA_TEST_CONVERSATIONS";
const WIDTH: u16 = 100;
const STATUSES: [(ToolStatus, &str); 3] = [
    (ToolStatus::Success, "done"),
    (ToolStatus::Error, "failed"),
    (ToolStatus::InProgress, "runs"),
];
/// No test has a longer conversation.
const HEIGHT: u16 = 1000;

#[derive(PartialEq, Serialize)]
struct Shown {
    is_main: bool,
    /// Each has how its call stands in front, by the colour that says so.
    rows: Vec<String>,
}

pub(super) struct Drawn {
    file: Option<PathBuf>,
    written: BTreeMap<String, Shown>,
}

impl Default for Drawn {
    fn default() -> Self {
        Self {
            file: env::var_os(FILE_ENV).map(PathBuf::from),
            written: BTreeMap::new(),
        }
    }
}

impl App {
    /// After each turn of the event loop.
    pub(crate) fn write_conversations(&mut self) {
        if self.has_heard() {
            return;
        }
        let session = self.queue.session().cloned();
        let Some((session, outbox)) = session.zip(self.queue.outbox.as_mut()) else {
            return;
        };
        let Some(file) = outbox.drawn.file.clone() else {
            return;
        };
        let look = Look {
            config: &self.ui_config,
            themes: &self.theme_provider,
        };
        if !session.is_quiet() || outbox.session.is_asking() {
            return;
        }
        let written = &mut outbox.drawn.written;
        for (index, chat) in self.chats.iter().enumerate() {
            let Some(agent) = chat.agent_id.map(|agent| agent.to_string()) else {
                continue;
            };
            let shown = Shown {
                is_main: index == 0,
                rows: look.draw(chat.messages().iter().cloned().chain(chat.written())),
            };
            if written.get(&agent) == Some(&shown) {
                continue;
            }
            if let Err(error) = write(&file, &agent, &shown) {
                tracing::error!(%error, "conversations are not written down");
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
    fn draw(self, messages: impl Iterator<Item = DisplayMessage>) -> Vec<String> {
        let mut panel = MessagesPanel::new(self.config.clone(), None, Arc::clone(self.themes));
        let messages = messages.map(|message| DisplayMessage {
            timestamp: None,
            ..message
        });
        panel.load_messages(messages.collect());
        let area = Rect::new(0, 0, WIDTH, HEIGHT);
        let Ok(mut terminal) = Terminal::new(TestBackend::new(area.width, area.height));
        let Ok(_) = terminal.draw(|frame| panel.view(frame, frame.area(), false, true));
        let cells = terminal.backend().buffer().content();
        let rows = cells.chunks(usize::from(area.width)).filter_map(|cells| {
            let text: String = cells.iter().map(|cell| cell.symbol()).collect();
            let first = cells.iter().find(|cell| cell.symbol() != " ")?;
            let is_chip = first.modifier.contains(Modifier::BOLD);
            let status = STATUSES.into_iter().find_map(|(status, name)| {
                let is_it = is_chip && status_style(status).fg == Some(first.bg);
                is_it.then_some(name)
            });
            Some(format!(
                "{:7}{}",
                status.unwrap_or_default(),
                text.trim_end()
            ))
        });
        rows.collect()
    }
}

fn write(file: &Path, agent: &str, shown: &Shown) -> io::Result<()> {
    let line = serde_json::to_string(&(agent, shown))?;
    let mut file = OpenOptions::new().create(true).append(true).open(file)?;
    file.write_all(format!("{line}\n").as_bytes())
}
