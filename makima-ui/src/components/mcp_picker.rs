use crossterm::event::KeyEvent;
use ratatui::Frame;
use ratatui::layout::{Position, Rect};

use makima_lua::{McpList, McpReader, McpServer, McpStatus};

use crate::click::{HitTarget, PickerId};
use crate::components::Overlay;
use crate::components::list_picker::{ListPicker, PickerAction, PickerItem};
use crate::repaint::{Cadence, Dirty, Watch};

const TITLE: &str = " MCP Servers ";

fn build_entries(servers: &[McpServer]) -> (Vec<McpEntry>, Vec<bool>) {
    let entries = servers
        .iter()
        .map(|info| McpEntry {
            name: info.name.clone(),
            detail_text: match &info.status {
                McpStatus::Connecting => {
                    format!("{} \u{00b7} connecting\u{2026}", info.transport)
                }
                McpStatus::Running => {
                    let mut parts = vec![info.transport.clone()];
                    if info.tools > 0 {
                        parts.push(format!("{} tools", info.tools));
                    }
                    if info.prompts > 0 {
                        parts.push(format!("{} prompts", info.prompts));
                    }
                    if info.tools == 0 && info.prompts == 0 {
                        parts.push("no capabilities".into());
                    }
                    parts.join(" \u{00b7} ")
                }
                McpStatus::Disabled => {
                    format!("{} \u{00b7} disabled", info.transport)
                }
                McpStatus::Failed { message } => {
                    format!("{} \u{00b7} error: {}", info.transport, message)
                }
                McpStatus::NeedsAuth => {
                    format!(
                        "{} \u{00b7} needs auth \u{00b7} run 'makima mcp auth {}'",
                        info.transport, info.name
                    )
                }
            },
        })
        .collect();
    let enabled = servers.iter().map(|info| info.status.is_active()).collect();
    (entries, enabled)
}

pub enum McpPickerAction {
    Consumed,
    Toggle { server_name: String, enabled: bool },
    Close,
}

struct McpEntry {
    name: String,
    detail_text: String,
}

impl PickerItem for McpEntry {
    fn label(&self) -> &str {
        &self.name
    }

    fn detail(&self) -> Option<&str> {
        Some(&self.detail_text)
    }
}

pub struct McpPicker {
    picker: ListPicker<McpEntry>,
    reader: McpReader,
    servers: Watch<McpList>,
}

impl McpPicker {
    pub fn new(reader: McpReader) -> Self {
        Self {
            picker: ListPicker::new().with_picker(PickerId::Mcp),
            reader,
            servers: Watch::default(),
        }
    }

    pub fn open(&mut self) {
        let list = self.reader.load_full();
        self.picker.set_error_text(list.config_error.clone());
        self.servers = Watch::seeded(list);
        let (entries, enabled) = self.entries();
        self.picker.open_toggleable(entries, enabled, TITLE);
    }

    pub fn refresh(&mut self) -> Dirty {
        if !self.picker.is_open() {
            return Dirty::NO;
        }
        if self.servers.poll(self.reader.load_full()) == Dirty::NO {
            return Dirty::NO;
        }
        let (entries, enabled) = self.entries();
        self.picker.replace_toggleable(entries, enabled);
        Dirty::YES
    }

    fn entries(&self) -> (Vec<McpEntry>, Vec<bool>) {
        self.servers
            .get()
            .map(|list| build_entries(&list.servers))
            .unwrap_or_default()
    }

    pub fn is_open(&self) -> bool {
        self.picker.is_open()
    }

    pub fn handle_paste(&mut self, text: &str) -> bool {
        self.picker.handle_paste(text)
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> McpPickerAction {
        match self.picker.handle_key(key) {
            PickerAction::Consumed => McpPickerAction::Consumed,
            PickerAction::Toggle(idx, enabled) => {
                let server_name = self
                    .picker
                    .item(idx)
                    .expect("toggle idx valid")
                    .name
                    .clone();
                McpPickerAction::Toggle {
                    server_name,
                    enabled,
                }
            }
            PickerAction::Select(..) | PickerAction::Close | PickerAction::Delete(..) => {
                McpPickerAction::Close
            }
        }
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.picker.view(frame, area)
    }
    pub fn select(&mut self, index: usize) -> bool {
        self.picker.select(index)
    }

    pub fn click_input(&mut self, pos: Position) -> bool {
        self.picker.click_input(pos)
    }

    pub fn scroll(&mut self, delta: i32) {
        self.picker.scroll(delta);
    }

    pub fn hits(&self) -> Vec<HitTarget> {
        if self.is_open() {
            self.picker.hits()
        } else {
            Vec::new()
        }
    }

    pub fn scroll_line(&self) -> Option<u16> {
        self.is_open().then(|| self.picker.scroll_line())
    }

    pub fn content_len(&self) -> Option<u16> {
        self.is_open().then(|| self.picker.content_len()).flatten()
    }

    pub fn scroll_to_line(&mut self, line: u16) {
        self.picker.scroll_to_line(line);
    }
}

impl Overlay for McpPicker {
    fn is_open(&self) -> bool {
        self.is_open()
    }

    fn close(&mut self) {
        self.picker.close()
    }

    fn cadence(&self) -> Cadence {
        self.picker.cadence()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::key;
    use crate::components::keybindings::key as kb;
    use crossterm::event::{KeyCode, KeyEvent};
    use test_case::test_case;

    fn test_servers() -> McpReader {
        let server = |name: &str, tools, status| McpServer {
            name: name.into(),
            transport: "stdio".into(),
            tools,
            prompts: 0,
            status,
        };
        McpReader::of(McpList {
            servers: vec![
                server("fs", 5, McpStatus::Running),
                server("github", 3, McpStatus::Disabled),
            ],
            config_error: None,
        })
    }

    #[test]
    fn toggle_returns_server_name_and_new_state() {
        let mut p = McpPicker::new(test_servers());
        p.open();
        let action = p.handle_key(key(KeyCode::Enter));
        assert!(matches!(
            action,
            McpPickerAction::Toggle { ref server_name, enabled: false } if server_name == "fs"
        ));
    }

    #[test_case(key(KeyCode::Esc)       ; "esc_closes")]
    #[test_case(kb::QUIT.to_key_event() ; "ctrl_c_closes")]
    fn close_keys(cancel_key: KeyEvent) {
        let mut p = McpPicker::new(test_servers());
        p.open();
        let action = p.handle_key(cancel_key);
        assert!(matches!(action, McpPickerAction::Close));
        assert!(!p.is_open());
    }
}
