//! Bars, toasts and hints: whole snapshots, pushed when they change. Spinners,
//! countdowns and toast timers run in the client.

use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

use crate::buffer::{Line, Style};
use crate::ui::NoticeLevel;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarRow {
    Top,
    Bottom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarSide {
    Left,
    Right,
}

/// The end of the text that is cut when an item has to shrink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarTruncate {
    Start,
    End,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarScope {
    Global,
    Session(String),
    Agent(AgentId),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarSpanKind {
    Text(String),
    Spinner,
    /// Whole seconds left until this unix time in milliseconds.
    CountdownTo(u64),
    /// Time passed since this unix time in milliseconds.
    ElapsedSince(u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarSpan {
    pub kind: BarSpanKind,
    #[serde(default)]
    pub style: Style,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bold: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dim: bool,
    /// Makes the span a click target of its own, see [`BarClick`]. Once an item
    /// has such a span, only those are clickable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarItem {
    pub bar: BarRow,
    pub side: BarSide,
    pub order: i64,
    pub content: Vec<BarSpan>,
    /// What to show instead when `content` is too wide, in order of preference.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shorter: Vec<Vec<BarSpan>>,
    /// Higher keeps its room longer when the bar is too narrow.
    pub priority: i64,
    /// Absent shows the item whole or not at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncate: Option<BarTruncate>,
    pub min_width: u16,
    /// Leaves no space before the next item on its side.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub joined: bool,
    pub pinned: bool,
    /// Keeps its clicks while the client shows its list of agents.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub over_tasks: bool,
    pub scope: BarScope,
    pub provider_scoped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarEntry {
    /// Names the item in [`BarClick`] and in a builtin action's anchor.
    pub handle: u32,
    pub plugin: String,
    pub id: String,
    pub clickable: bool,
    pub item: BarItem,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarSnapshot {
    pub items: Vec<BarEntry>,
    pub generation: u64,
    /// Provider-scoped items may still show the previous provider: keep their
    /// row, but do not draw them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub provider_stale: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarClick {
    pub handle: u32,
    /// The `id` of the span that was clicked, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToastScope {
    Global,
    Session(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToastSpec {
    pub level: NoticeLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub body: Line,
    /// Absent keeps the toast open until it is dismissed or closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    pub dismissible: bool,
    pub scope: ToastScope,
}

/// Every update bumps `epoch`, which tells an expiry armed for older content
/// apart from one for what is shown now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToastEntry {
    pub id: u32,
    pub epoch: u32,
    pub spec: ToastSpec,
}

/// The open toasts in the order they opened.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToastSnapshot {
    pub entries: Vec<ToastEntry>,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToastEvent {
    Dismissed,
    Expired { epoch: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToastEventParams {
    pub id: u32,
    pub event: ToastEvent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HintEntry {
    pub plugin: String,
    /// `(text, style name)` pairs.
    pub spans: Vec<(String, String)>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HintSnapshot {
    pub entries: Vec<HintEntry>,
    pub generation: u64,
}
