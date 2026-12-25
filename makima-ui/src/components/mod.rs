pub(crate) mod arg_completion;
pub(crate) mod bar;
pub(crate) mod btw_modal;
pub(crate) mod code_view;
mod coherent_completion;
pub mod command;
pub(crate) mod file_completion;
pub(crate) mod file_picker;
mod file_walker;
pub(crate) mod help_modal;
pub mod input;
pub mod keybindings;
pub(crate) mod list_picker;
mod list_view;
pub(crate) mod login_picker;
pub(crate) mod lua_float;
pub(crate) mod lua_picker;
pub(crate) mod mcp_picker;
pub(crate) mod menu;
pub mod messages;
pub(crate) mod modal;
pub(crate) mod model_picker;
pub(crate) mod permission_prompt;
pub(crate) mod plan_form;
pub(crate) mod progress_bar;
pub mod queue_panel;
pub(crate) mod scrollbar;
pub(crate) mod search_modal;
pub(crate) mod split_layout;
pub(crate) mod streaming_content;
pub(crate) mod theme_picker;
pub(crate) mod thinking;
pub(crate) mod toasts;
pub(crate) mod tool_display;
pub(crate) mod truncate;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossterm::event::{KeyEvent, KeyModifiers};
use makima_agent::message_labels::ConfigSeq;
use makima_agent::{
    AgentId, AgentInput, AgentRef, BufferSnapshot, PostLevel, SharedBuf, ToolInput, ToolOutput,
};
use makima_domain::calls::ChildCalls;
use makima_domain::id::MakimaId;
use makima_lua::orchestration::PinnedCommandTarget;
use makima_providers::{ImageSource, ModelId, ModelSelectionPatch, ModelTier};
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};

use self::input::Submission;

pub(crate) use list_view::{ModalScroll, apply_scroll_delta};
pub(crate) use makima_providers::IMAGE_PLACEHOLDER;

pub(crate) const CHEVRON: &str = "❯ ";
/// Marks a row that opens an agent's chat: any row of a post, a tool's header.
pub(crate) const AGENT_LINK: Modifier = Modifier::UNDERLINED;

pub(crate) fn chevron_span() -> Span<'static> {
    Span::styled(CHEVRON, crate::theme::current().tool_dim)
}

pub(crate) trait Overlay {
    fn is_open(&self) -> bool;
    fn close(&mut self);
    /// Modal overlays block mouse interaction behind them.
    fn is_modal(&self) -> bool {
        true
    }
    /// Override when the overlay draws something that moves on the clock
    /// alone, like a spinner or a reveal. `App::cadence` asks every overlay,
    /// so this is the only place one has to say so.
    fn cadence(&self) -> crate::repaint::Cadence {
        crate::repaint::Cadence::IDLE
    }
}

pub(crate) fn hint_line<K: AsRef<str>, V: AsRef<str>>(pairs: &[(K, V)]) -> Line<'static> {
    let t = crate::theme::current();
    let mut spans = Vec::with_capacity(pairs.len() * 3);
    for (key, desc) in pairs {
        spans.push(Span::raw("  "));
        for (i, part) in key.as_ref().split('/').enumerate() {
            if i > 0 {
                spans.push(Span::styled("/", t.tool_dim));
            }
            spans.push(Span::styled(part.to_string(), t.keybind_key));
        }
        spans.push(Span::styled(format!(" {}", desc.as_ref()), t.tool_dim));
    }
    Line::from(spans)
}

pub fn is_ctrl(key: &KeyEvent) -> bool {
    key.modifiers.contains(KeyModifiers::CONTROL) && !key.modifiers.contains(KeyModifiers::ALT)
}

pub fn is_alt(key: &KeyEvent) -> bool {
    key.modifiers.contains(KeyModifiers::ALT) && !key.modifiers.contains(KeyModifiers::CONTROL)
}

/// True when the cursor key should move word-wise in the prompt buffer
/// instead of navigating an open menu (ctrl, alt, and super all have
/// buffer-level bindings for Left/Right).
pub fn menu_navigation_blocked(key: &KeyEvent) -> bool {
    key.modifiers
        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionReplacementKind {
    Reset {
        ended_id: makima_domain::id::MakimaId,
    },
    Linked,
    Planning,
    #[cfg(test)]
    Load,
}

#[derive(Clone)]
pub struct SessionReplacementRequest {
    pub(crate) session: crate::AppSession,
    pub(crate) kind: SessionReplacementKind,
    pub(crate) provider: Option<makima_providers::PreparedProvider>,
}

pub enum Action {
    SendMessage(Box<AgentInput>),
    RunKeybind(u64),
    ManualExit,
    WakeForInput {
        target: AgentRef,
        submission: Submission,
    },
    /// Run a command on the agent it woke, whichever chat is in front.
    AgentCommand {
        agent: AgentId,
        submission: Submission,
    },
    ShellCommand {
        agent: Option<AgentId>,
        submission: Submission,
        command: String,
        visible: bool,
    },
    CancelAgent,
    /// Move the running tool call of this chat to the background.
    MoveToBackground {
        agent: Option<makima_agent::AgentId>,
    },
    BeginRewind,
    CommitRewind(usize),
    ReplaceSession(Box<SessionReplacementRequest>),
    ChangeModel(ModelId),
    /// The model picker's choice for a pinned target: its model was picked
    /// even when `selection` names none because it is the current one.
    SelectPinnedModel {
        target: Box<PinnedCommandTarget>,
        selection: ModelSelectionPatch,
    },
    /// `model_picked`: the user picked the model, also when `selection`
    /// names none because it is the current one.
    SelectModel {
        selection: ModelSelectionPatch,
        model_picked: bool,
    },
    ChangeMode(String),
    /// `model_picked` as for `SelectModel`.
    ApprovePlan {
        clear_context: bool,
        selection: ModelSelectionPatch,
        model_picked: bool,
        parallel: bool,
        path: PathBuf,
    },
    CancelPlanApproval,
    /// A session option toggled from a command. Applied by the event loop
    /// through the coordinator, off the event-loop thread.
    ToggleSessionOption {
        id: &'static str,
    },
    SetSessionOption {
        id: &'static str,
        enabled: bool,
    },
    RefreshProvider {
        slug: String,
    },
    AssignTier(ModelId, ModelTier),
    UnassignTier(ModelId, ModelTier),
    RefreshModels,
    ToggleMcp(String, bool),
    OpenEditor(PathBuf),
    EditInputInEditor,
    Btw(String, Vec<ImageSource>),
    Bell,
    Suspend,
}

const ERROR_DISPLAY: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExitRequest {
    #[default]
    None,
    Success,
    Error,
    Reload,
}

impl ExitRequest {
    pub fn code(&self) -> i32 {
        match self {
            Self::None | Self::Success | Self::Reload => 0,
            Self::Error => 1,
        }
    }
}

#[derive(Debug, Clone)]
pub enum Status {
    Idle,
    Streaming,
    /// The last run failed; its message went out as a notice.
    Error {
        since: Instant,
    },
}

impl Status {
    pub fn error() -> Self {
        Self::Error {
            since: Instant::now(),
        }
    }

    pub fn is_error_expired(&self) -> bool {
        matches!(self, Self::Error { since, .. } if since.elapsed() >= ERROR_DISPLAY)
    }
}

impl PartialEq for Status {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Idle, Self::Idle)
                | (Self::Streaming, Self::Streaming)
                | (Self::Error { .. }, Self::Error { .. })
        )
    }
}

pub struct RetryInfo {
    pub attempt: u32,
    pub message: String,
    /// The deadline as unix milliseconds, taken once so every view of it
    /// agrees.
    pub deadline_ms: u64,
}

impl RetryInfo {
    pub fn new(attempt: u32, message: String, delay: Duration) -> Self {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        Self {
            attempt,
            message,
            deadline_ms: now_ms + delay.as_millis() as u64,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ToolStatus {
    InProgress,
    Success,
    Error,
}

/// Where an assistant or thinking message finds the config its label comes
/// from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LabelOrigin {
    /// Not looked at yet: a reply that streamed in takes the live config.
    #[default]
    Unset,
    /// The history message it renders.
    Message(MakimaId),
    /// Fixed when it streamed in; `None` keeps the default label.
    Config(Option<ConfigSeq>),
}

#[derive(Debug, Clone)]
pub struct DisplayMessage {
    pub role: DisplayRole,
    pub text: String,
    pub images: Vec<ImageSource>,
    pub tool_input: Option<Arc<ToolInput>>,
    pub tool_raw_input: Option<Arc<serde_json::Value>>,
    pub tool_output: Option<Arc<ToolOutput>>,
    pub live_output: Option<String>,
    pub annotation: Option<String>,
    pub plan_path: Option<String>,
    pub result_agent: Option<AgentId>,
    pub result_preview: Option<String>,
    pub result_expanded: bool,
    pub agent_link: Option<AgentId>,
    pub timestamp: Option<String>,
    pub turn_usage: Option<String>,
    pub truncated_lines: usize,
    pub render_snapshot: Option<BufferSnapshot>,
    pub render_header: Option<BufferSnapshot>,
    pub snapshot_theme_gen: u64,
    pub thinking_collapsed: bool,
    pub label_origin: LabelOrigin,
    /// The resolved label prefix; the role's default until it is resolved.
    pub label: Option<Arc<str>>,
    /// The calls this one made, in the order it made them.
    pub calls: Vec<DisplayMessage>,
    /// What those are to its tool.
    pub children: Option<ChildCalls>,
    /// The host ended the call before its tool could answer.
    pub cut_short: bool,
    /// What a running call draws into, until the panel watches it.
    pub live_body: Option<Arc<SharedBuf>>,
    /// An output hook took what the call drew, and its output is still to come.
    pub awaits_output: bool,
    /// The call left its turn.
    pub backgrounded: bool,
}

impl DisplayMessage {
    pub fn new(role: DisplayRole, text: String) -> Self {
        Self {
            role,
            text,
            images: Vec::new(),
            tool_input: None,
            tool_raw_input: None,
            tool_output: None,
            live_output: None,
            annotation: None,
            plan_path: None,
            result_agent: None,
            result_preview: None,
            result_expanded: false,
            agent_link: None,
            timestamp: None,
            turn_usage: None,
            truncated_lines: 0,
            render_snapshot: None,
            render_header: None,
            snapshot_theme_gen: 0,
            thinking_collapsed: false,
            label_origin: LabelOrigin::Unset,
            label: None,
            calls: Vec::new(),
            children: None,
            cut_short: false,
            live_body: None,
            awaits_output: false,
            backgrounded: false,
        }
    }

    pub fn with_images(role: DisplayRole, text: String, images: Vec<ImageSource>) -> Self {
        let text = if text.trim().is_empty() && !images.is_empty() {
            IMAGE_PLACEHOLDER.into()
        } else {
            text
        };
        Self {
            images,
            ..Self::new(role, text)
        }
    }

    pub fn plan(text: String, plan_path: String) -> Self {
        Self {
            plan_path: Some(plan_path),
            ..Self::new(DisplayRole::Assistant, text)
        }
    }

    pub fn snapshot_is_stale(&self, current_gen: u64) -> bool {
        (self.render_snapshot.is_some() || self.render_header.is_some())
            && self.snapshot_theme_gen != current_gen
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolRole {
    pub id: String,
    pub status: ToolStatus,
    pub name: Arc<str>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DisplayRole {
    User,
    Assistant,
    Thinking,
    Tool(Box<ToolRole>),
    Error,
    Done,
    /// A plugin's display-only row; see `makima.ui.post`.
    Post(PostLevel),
}

impl DisplayRole {
    pub fn tool_name(&self) -> Option<&str> {
        match self {
            DisplayRole::Tool(t) => Some(&t.name),
            _ => None,
        }
    }

    pub fn tool_id(&self) -> Option<&str> {
        match self {
            DisplayRole::Tool(t) => Some(&t.id),
            _ => None,
        }
    }

    pub fn tool_status(&self) -> Option<ToolStatus> {
        match self {
            DisplayRole::Tool(t) => Some(t.status),
            _ => None,
        }
    }
}

#[cfg(test)]
use makima_lua::orchestration::ModelCatalog;
#[cfg(test)]
use makima_providers::{ModelPricing, test_util::offline_models};

#[cfg(test)]
pub(crate) const TEST_CONTEXT_WINDOW: u32 = 200_000;

#[cfg(test)]
pub(crate) const TEST_MODEL_PROVIDER: &str = "anthropic";

/// A catalog listing {models}, each `provider/id` text.
#[cfg(test)]
pub(crate) fn test_catalog(models: &[&str]) -> ModelCatalog {
    ModelCatalog::new(Arc::new(offline_models(models)), Arc::default())
}

#[cfg(test)]
pub(crate) fn test_pricing() -> ModelPricing {
    ModelPricing {
        input: 3.0,
        output: 15.0,
        cache_write: 3.75,
        cache_read: 0.30,
        fast: None,
    }
}

#[cfg(test)]
pub(crate) fn test_model() -> makima_providers::Model {
    makima_providers::Model {
        id: makima_providers::ModelId::new(TEST_MODEL_PROVIDER, "test-model"),
        listed_id: None,
        tier: makima_providers::ModelTier::Medium,
        tool_examples: None,
        thinking_support: Some(makima_providers::ThinkingSupport::Yes),
        thinking_levels: None,
        vision: Some(true),
        image_limits: makima_providers::ImageLimits::default(),
        fast_support: None,
        pricing: test_pricing(),
        pricing_schedule: None,
        max_output_tokens: Some(8192),
        context_window: TEST_CONTEXT_WINDOW,
        free: false,
        provider_data: None,
    }
}

/// Every symbol in the buffer, row by row, for `assert!(screen.contains(..))`.
#[cfg(test)]
pub(crate) fn buffer_text(buf: &ratatui::buffer::Buffer) -> String {
    buf.content()
        .iter()
        .map(ratatui::buffer::Cell::symbol)
        .collect()
}

#[cfg(test)]
pub(crate) fn key(code: crossterm::event::KeyCode) -> crossterm::event::KeyEvent {
    crossterm::event::KeyEvent {
        code,
        modifiers: crossterm::event::KeyModifiers::NONE,
        kind: crossterm::event::KeyEventKind::Press,
        state: crossterm::event::KeyEventState::NONE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_agent::{SnapshotLine, SnapshotSpan, SpanStyle};
    use test_case::test_case;

    const SNAPSHOT_GEN: u64 = 7;

    fn snapshot() -> BufferSnapshot {
        BufferSnapshot::from_arc(Arc::new(vec![SnapshotLine {
            spans: vec![SnapshotSpan {
                text: "baked".into(),
                style: SpanStyle::Default,
            }],
        }]))
    }

    #[test_case(false, false, false => false ; "no_snapshot_never_stale")]
    #[test_case(true,  false, true  => false ; "has_snapshot_matching_gen_fresh")]
    #[test_case(true,  false, false => true  ; "has_snapshot_mismatched_gen_stale")]
    fn snapshot_is_stale_cases(has_body: bool, has_header: bool, gen_match: bool) -> bool {
        let mut msg = DisplayMessage::new(DisplayRole::Assistant, "hi".into());
        msg.snapshot_theme_gen = SNAPSHOT_GEN;
        if has_body {
            msg.render_snapshot = Some(snapshot());
        }
        if has_header {
            msg.render_header = Some(snapshot());
        }
        let current_gen = if gen_match {
            SNAPSHOT_GEN
        } else {
            SNAPSHOT_GEN + 1
        };
        msg.snapshot_is_stale(current_gen)
    }
}
