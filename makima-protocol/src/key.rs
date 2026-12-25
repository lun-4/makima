//! Key events and the keymaps plugins bind.

use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyCode {
    Char(char),
    F(u8),
    Enter,
    Esc,
    Tab,
    BackTab,
    Backspace,
    Delete,
    Insert,
    Up,
    Down,
    Left,
    Right,
    Home,
    End,
    PageUp,
    PageDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct KeyEvent {
    pub code: KeyCode,
    #[serde(default, skip_serializing_if = "is_false")]
    pub ctrl: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub alt: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub shift: bool,
}

pub(crate) fn is_false(flag: &bool) -> bool {
    !flag
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeymapEntry {
    pub id: u64,
    pub key: KeyEvent,
    pub desc: String,
    pub plugin: String,
    /// Wakes a dormant agent on screen before the key runs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub wakes_agent: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeymapSnapshot {
    pub entries: Vec<KeymapEntry>,
    pub generation: u64,
}

/// The chat that was focused when a key was pressed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeymapTarget {
    pub session_id: String,
    pub agent: AgentId,
}

/// The user pressed the key of keymap `id`. The callback acts on `target`,
/// wherever the focus goes until it runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeymapPress {
    pub id: u64,
    /// Absent when the focused chat has no agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<KeymapTarget>,
}
