use makima_domain::LockExt;
use std::any::Any;
use std::env;
#[cfg(test)]
use std::fmt;
use std::fmt::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_listener::{Event, EventListener};
use flume::{Receiver, Sender, TrySendError};
use makima_config::ToolKey;
use makima_domain::add_cost;
use makima_domain::calls::ChildCalls;
use makima_domain::id::MakimaId;
pub use makima_domain::id::{AgentId, TurnId};
use makima_domain::{ModelId, Post};
use makima_providers::{
    AgentError, ContentBlock, ImageSource, Message, RetryKind, Role, StopReason, TokenUsage,
};
use makima_storage::session_state::MeasuredTip;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use strum::Display;
use tracing::warn;

use crate::HistorySnapshot;
use crate::calls::{Answers, CallRef};
use crate::paths::relative_path;
use crate::session::AnswerKey;

pub const NO_FILES_FOUND: &str = "No files found";
const CHECKPOINT_FAILED_PREFIX: &str = "failed to checkpoint completed turn";
const TODO_LIST_TEXT: &str = "ok";
const INSTRUCTIONS_HEADER: &str = "\n\n---\nInstructions from: ";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepFileEntry {
    pub path: String,
    pub groups: Vec<GrepMatchGroup>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepMatchGroup {
    pub lines: Vec<GrepLine>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepLine {
    pub line_nr: usize,
    pub text: String,
    pub is_match: bool,
}

impl GrepLine {
    pub fn matched(line_nr: usize, text: impl Into<String>) -> Self {
        Self {
            line_nr,
            text: text.into(),
            is_match: true,
        }
    }

    pub fn context(line_nr: usize, text: impl Into<String>) -> Self {
        Self {
            line_nr,
            text: text.into(),
            is_match: false,
        }
    }
}

impl GrepMatchGroup {
    pub fn single(line_nr: usize, text: impl Into<String>) -> Self {
        Self {
            lines: vec![GrepLine::matched(line_nr, text)],
        }
    }

    pub fn match_count(&self) -> usize {
        self.lines.iter().filter(|l| l.is_match).count()
    }
}

impl GrepFileEntry {
    pub fn match_count(&self) -> usize {
        self.groups.iter().map(|g| g.match_count()).sum()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TodoItem {
    pub content: String,
    pub status: TodoStatus,
    #[serde(default)]
    pub priority: TodoPriority,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TodoStatus {
    Pending,
    InProgress,
    Completed,
    Cancelled,
}

impl TodoStatus {
    pub fn marker(self) -> &'static str {
        match self {
            Self::Completed => "[✓]",
            Self::InProgress => "[•]",
            Self::Pending => "[ ]",
            Self::Cancelled => "[x]",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, strum::Display)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum TodoPriority {
    High,
    #[default]
    Medium,
    Low,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ToolInput {
    Code { language: String, code: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstructionBlock {
    pub path: String,
    pub content: String,
}

fn append_instructions(out: &mut String, blocks: &[InstructionBlock]) {
    for block in blocks {
        out.push_str(INSTRUCTIONS_HEADER);
        out.push_str(&block.path);
        out.push('\n');
        out.push_str(&block.content);
    }
}

fn instructions_len(blocks: &[InstructionBlock]) -> usize {
    blocks
        .iter()
        .map(|block| INSTRUCTIONS_HEADER.len() + block.path.len() + 1 + block.content.len())
        .sum()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextOutput {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<Vec<InstructionBlock>>,
    /// Structured plugin state saved with the session, so `restore` never
    /// has to re-parse its own llm output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<serde_json::Value>,
}

impl From<String> for TextOutput {
    fn from(text: String) -> Self {
        Self {
            text,
            instructions: None,
            state: None,
        }
    }
}

impl From<&str> for TextOutput {
    fn from(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            instructions: None,
            state: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ToolOutput {
    Plain(TextOutput),
    Markdown(TextOutput),
    ReadCode {
        path: String,
        start_line: usize,
        lines: Vec<String>,
        total_lines: usize,
        #[serde(default)]
        instructions: Option<Vec<InstructionBlock>>,
    },
    ReadDir(TextOutput),
    Diff {
        path: String,
        before: String,
        after: String,
        summary: String,
    },
    TodoList(Vec<TodoItem>),

    GrepResult {
        entries: Vec<GrepFileEntry>,
    },
    Instructions {
        blocks: Vec<InstructionBlock>,
    },
    Image {
        source: makima_providers::ImageSource,
        /// Caption for the tool_result block, e.g. "[image: slack.jpeg 222KB]";
        /// the pixels ride separately as a `ContentBlock::Image`.
        text: String,
    },
}

/// Saturating arithmetic so callers can't overflow with any combination of inputs.
fn lines_remaining_after(total: usize, start_line: usize, shown: usize) -> usize {
    let end = start_line.saturating_add(shown).saturating_sub(1);
    total.saturating_sub(end)
}

/// A diff path as the person running makima reads it: relative to the
/// directory the process runs in, which the frontend shares.
fn display_path(path: &str) -> String {
    match env::current_dir() {
        Ok(cwd) => relative_path(path, &cwd),
        Err(_) => path.to_owned(),
    }
}

impl ToolOutput {
    /// Short header suffix summarizing the output, e.g. `12 lines`, for a reply
    /// that has no annotation of its own.
    pub fn annotation(&self) -> Option<String> {
        match self {
            Self::ReadCode {
                lines, total_lines, ..
            } => {
                let shown = lines.len();
                if *total_lines > shown {
                    Some(format!("{shown} of {total_lines} lines"))
                } else {
                    Some(format!("{shown} lines"))
                }
            }
            Self::GrepResult { entries } => {
                let matches: usize = entries.iter().map(|e| e.match_count()).sum();
                let files = entries.len();
                let f = if files == 1 { "file" } else { "files" };
                Some(format!("{matches} matches in {files} {f}"))
            }
            Self::ReadDir(t) => {
                let n = t.text.lines().count();
                Some(format!("{n} entries"))
            }
            Self::Plain(text) | Self::Markdown(text) if !text.text.is_empty() => {
                let n = text.text.lines().count();
                Some(format!("{n} lines"))
            }
            Self::Image { text, .. } => Some(
                text.strip_prefix("[image: ")
                    .and_then(|t| t.strip_suffix(']'))
                    .unwrap_or(text)
                    .to_string(),
            ),
            _ => None,
        }
    }

    pub fn written_path(&self) -> Option<&str> {
        match self {
            Self::Diff { path, .. } => Some(path),
            _ => None,
        }
    }

    pub fn instructions(&self) -> Option<&[InstructionBlock]> {
        match self {
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => t.instructions.as_deref(),
            Self::ReadCode { instructions, .. } => instructions.as_deref(),
            _ => None,
        }
    }

    pub fn owned_instructions(&self) -> Option<Vec<InstructionBlock>> {
        self.instructions()
            .filter(|b| !b.is_empty())
            .map(|b| b.to_vec())
    }

    pub fn is_markdown(&self) -> bool {
        matches!(self, Self::Markdown(_))
    }

    pub fn state(&self) -> Option<&serde_json::Value> {
        match self {
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => t.state.as_ref(),
            _ => None,
        }
    }

    pub fn structured_display_text(&self) -> Option<String> {
        match self {
            Self::Diff { .. }
            | Self::ReadCode { .. }
            | Self::ReadDir(_)
            | Self::GrepResult { .. }
            | Self::TodoList(_) => Some(self.as_display_text()),
            _ => None,
        }
    }

    /// The text of an output that is text and nothing else besides what goes
    /// with it. Only such an output is limited.
    pub fn text_mut(&mut self) -> Option<&mut String> {
        match self {
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => Some(&mut t.text),
            _ => None,
        }
    }

    pub fn is_empty_result(&self) -> bool {
        match self {
            Self::GrepResult { entries } => entries.is_empty(),
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => t.text.is_empty(),
            _ => false,
        }
    }

    pub fn as_text(&self) -> String {
        match self {
            Self::Diff { summary, .. } => summary.clone(),
            Self::TodoList(_) => TODO_LIST_TEXT.into(),
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => {
                let mut out = t.text.clone();
                if let Some(blocks) = &t.instructions {
                    append_instructions(&mut out, blocks);
                }
                out
            }
            Self::ReadCode { instructions, .. } => {
                let mut out = self.as_display_text();
                if let Some(blocks) = instructions {
                    append_instructions(&mut out, blocks);
                }
                out
            }
            _ => self.as_display_text(),
        }
    }

    /// `as_text().len()`, without building the text for the variants that
    /// already hold it.
    pub fn text_len(&self) -> usize {
        match self {
            Self::Diff { summary, .. } => summary.len(),
            Self::TodoList(_) => TODO_LIST_TEXT.len(),
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => {
                t.text.len() + t.instructions.as_deref().map_or(0, instructions_len)
            }
            Self::Image { text, .. } => text.len(),
            Self::Instructions { blocks } => instructions_len(blocks),
            Self::ReadCode { .. } | Self::GrepResult { .. } => self.as_text().len(),
        }
    }

    pub fn as_display_text(&self) -> String {
        match self {
            Self::Plain(t) | Self::Markdown(t) | Self::ReadDir(t) => t.text.clone(),
            Self::ReadCode {
                start_line,
                lines,
                total_lines,
                ..
            } => {
                let mut out: String = lines
                    .iter()
                    .enumerate()
                    .map(|(i, line)| format!("{}: {line}", start_line + i))
                    .collect::<Vec<_>>()
                    .join("\n");
                let remaining = lines_remaining_after(*total_lines, *start_line, lines.len());
                if remaining > 0 {
                    out.push_str(&format!(
                        "\n\n...\n\nTruncated lines: {}-{}. Use offset={} to read further.",
                        start_line + lines.len(),
                        total_lines,
                        start_line + lines.len(),
                    ));
                }
                out
            }
            Self::Diff {
                path,
                before,
                after,
                summary,
            } => crate::diff::unified_text(before, after, summary, &display_path(path)),
            Self::TodoList(items) => {
                if items.is_empty() {
                    return "No todos.".into();
                }
                items
                    .iter()
                    .map(|t| format!("{} ({}) {}", t.status.marker(), t.priority, t.content))
                    .collect::<Vec<_>>()
                    .join("\n")
            }
            Self::GrepResult { entries } => {
                let mut out = String::new();
                for (i, entry) in entries.iter().enumerate() {
                    if i > 0 {
                        out.push('\n');
                    }
                    out.push_str(&entry.path);
                    out.push(':');
                    let has_context = entry.groups.iter().any(|g| g.lines.len() > 1);
                    for (gi, group) in entry.groups.iter().enumerate() {
                        if gi > 0 && has_context {
                            out.push_str("\n  --");
                        }
                        for line in &group.lines {
                            let sep = if line.is_match { ":" } else { " " };
                            let _ = write!(out, "\n  {}{sep} {}", line.line_nr, line.text);
                        }
                    }
                }
                out
            }
            Self::Image { text, .. } => text.clone(),
            Self::Instructions { blocks } => {
                let mut out = String::new();
                append_instructions(&mut out, blocks);
                out
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolStartEvent {
    #[serde(flatten)]
    pub call: CallRef,
    pub tool: Arc<str>,
    pub summary: String,
    pub render_header: Option<BufferSnapshot>,
    pub annotation: Option<String>,
    pub input: Option<ToolInput>,
    pub raw_input: Option<serde_json::Value>,
    pub output: Option<ToolOutput>,
    /// What the calls are that this one will make.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildCalls>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolDoneEvent {
    #[serde(flatten)]
    pub call: CallRef,
    pub tool: Arc<str>,
    pub output: ToolOutput,
    pub is_error: bool,
    pub annotation: Option<String>,
    pub written_path: Option<String>,
    /// `None` for a call that never started executing, like a denied one.
    #[serde(skip)]
    pub run: Option<ToolRun>,
    /// The host ended the call before its tool could answer.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub cut_short: bool,
    /// Known once the call has settled.
    pub answers: Answers,
}

/// What a call executed with and how long the execution alone took, without
/// the wait for a permission or a file lock before it.
#[derive(Debug, Clone)]
pub struct ToolRun {
    pub input: Arc<Value>,
    pub duration: Duration,
}

const UNKNOWN_TOOL: &str = "unknown";

impl ToolDoneEvent {
    pub fn error(call: impl Into<CallRef>, message: impl Into<String>) -> Self {
        Self::failed(call, UNKNOWN_TOOL, message)
    }

    pub fn failed(
        call: impl Into<CallRef>,
        tool: impl Into<Arc<str>>,
        message: impl Into<String>,
    ) -> Self {
        let message: String = message.into();
        Self {
            call: call.into(),
            tool: tool.into(),
            output: ToolOutput::Plain(message.into()),
            is_error: true,
            annotation: None,
            written_path: None,
            run: None,
            cut_short: false,
            answers: Answers::default(),
        }
    }

    /// Where the call wrote. That stays a fact when something made an error of
    /// its output later, like a hook that denied it.
    pub fn written_path(&self) -> Option<&str> {
        let drawn = || self.output.written_path().filter(|_| !self.is_error);
        self.written_path.as_deref().or_else(drawn)
    }

    pub fn wrote_to(&self, plan_path: &Path) -> bool {
        self.written_path()
            .is_some_and(|wp| Path::new(wp) == plan_path)
    }
}

pub fn tool_results(results: Vec<ToolDoneEvent>) -> Message {
    let mut content = Vec::with_capacity(results.len());
    let mut images = Vec::new();
    for r in results {
        content.push(ContentBlock::ToolResult {
            tool_use_id: r.call.id,
            content: r.output.as_text(),
            is_error: r.is_error,
        });
        if let ToolOutput::Image { source, .. } = &r.output {
            images.push(ContentBlock::Image {
                source: source.clone(),
            });
        }
    }
    // Anthropic wants every tool_result before other content in the user
    // message, so images go after all results.
    content.extend(images);
    Message {
        role: Role::User,
        content,
        ..Default::default()
    }
}

/// Why a successfully completed run ended. The provider's `StopReason`
/// describes one model turn, while this describes the whole agent run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Display)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum DoneReason {
    EndTurn,
    MaxTokens,
    MaxTurns,
    /// A manual `/compact` ended the run, but no user turn ended with it, so
    /// a goal loop should not treat this as a turn boundary.
    Compact,
}

impl From<Option<StopReason>> for DoneReason {
    /// We only ask at the end of a turn that called no tool, so a tool-use stop
    /// and a provider that says nothing both mean the same thing: it is over.
    fn from(reason: Option<StopReason>) -> Self {
        match reason {
            Some(StopReason::MaxTokens) => Self::MaxTokens,
            Some(StopReason::EndTurn | StopReason::ToolUse) | None => Self::EndTurn,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Display)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum TurnFailureKind {
    Provider,
    Authentication,
    Timeout,
    Tool,
    Transport,
    InvalidResponse,
    Internal,
    Compaction,
    ContextOverflow,
    Aborted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnFailure {
    pub kind: TurnFailureKind,
    pub diagnostic: String,
    pub user_message: String,
    pub retryable: bool,
}

impl TurnFailure {
    /// Snapshots an agent error into the stable lifecycle error taxonomy.
    /// `AgentError::Cancelled` is not a failure and must be normalized as a
    /// [`TurnOutcome::Cancelled`] instead.
    pub fn from_agent_error(error: &AgentError) -> Self {
        let kind = match error {
            AgentError::Api { overflow: true, .. } => TurnFailureKind::ContextOverflow,
            AgentError::Api { status: 401, .. } => TurnFailureKind::Authentication,
            AgentError::Api { .. } => TurnFailureKind::Provider,
            AgentError::Transport {
                retry: Some(RetryKind::Timeout),
                ..
            } => TurnFailureKind::Timeout,
            AgentError::Tool { .. } => TurnFailureKind::Tool,
            AgentError::Transport { .. } | AgentError::Io(_) => TurnFailureKind::Transport,
            AgentError::Json(_) | AgentError::Config { .. } => TurnFailureKind::InvalidResponse,
            AgentError::Channel => TurnFailureKind::Internal,
            AgentError::Compaction { .. } => TurnFailureKind::Compaction,
            AgentError::Aborted { .. } => TurnFailureKind::Aborted,
            AgentError::Cancelled => unreachable!("cancellation is not a turn failure"),
        };
        Self {
            kind,
            diagnostic: error.to_string(),
            user_message: error.user_message(),
            retryable: error.is_retryable(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Display)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum TurnCancellationReason {
    User,
    Closed,
    Shutdown,
    Interrupted,
    /// A queued child-result delivery whose result the parent already
    /// received through an exact wait.
    Withdrawn,
}

/// The authoritative terminal result of an accepted turn.
///
/// `Agent::run` determines one value, makes one correlated event-delivery
/// attempt, and returns that same value even when delivery fails.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed {
        agent_id: AgentId,
        turn_id: TurnId,
        usage: TokenUsage,
        num_turns: u32,
        reason: DoneReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        list_cost: Option<f64>,
        #[serde(default)]
        context_size: u32,
        #[serde(default)]
        context_window: u32,
        /// The request the provider measured as `context_size`, when it
        /// carried the final reply's history and that history still stands.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        measured_tip: Option<MeasuredTip>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_end: Option<MakimaId>,
    },
    Failed {
        agent_id: AgentId,
        turn_id: TurnId,
        usage: TokenUsage,
        num_turns: u32,
        failure: TurnFailure,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        list_cost: Option<f64>,
        #[serde(default)]
        context_size: u32,
        #[serde(default)]
        context_window: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_end: Option<MakimaId>,
    },
    Cancelled {
        agent_id: AgentId,
        turn_id: TurnId,
        usage: TokenUsage,
        num_turns: u32,
        reason: TurnCancellationReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        list_cost: Option<f64>,
        #[serde(default)]
        context_size: u32,
        #[serde(default)]
        context_window: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_end: Option<MakimaId>,
    },
}

impl TurnOutcome {
    pub fn completed(
        agent_id: AgentId,
        turn_id: TurnId,
        usage: TokenUsage,
        num_turns: u32,
        reason: DoneReason,
    ) -> Self {
        Self::Completed {
            agent_id,
            turn_id,
            usage,
            num_turns,
            reason,
            cost: None,
            list_cost: None,
            context_size: 0,
            context_window: 0,
            measured_tip: None,
            request_end: None,
        }
    }

    pub fn failed(
        agent_id: AgentId,
        turn_id: TurnId,
        usage: TokenUsage,
        num_turns: u32,
        failure: TurnFailure,
    ) -> Self {
        Self::Failed {
            agent_id,
            turn_id,
            usage,
            num_turns,
            failure,
            cost: None,
            list_cost: None,
            context_size: 0,
            context_window: 0,
            request_end: None,
        }
    }

    pub fn cancelled(
        agent_id: AgentId,
        turn_id: TurnId,
        usage: TokenUsage,
        num_turns: u32,
        reason: TurnCancellationReason,
    ) -> Self {
        Self::Cancelled {
            agent_id,
            turn_id,
            usage,
            num_turns,
            reason,
            cost: None,
            list_cost: None,
            context_size: 0,
            context_window: 0,
            request_end: None,
        }
    }

    /// Converts an unsuccessful durability receipt into a failure without replacing cancellation.
    pub fn checkpoint_failed(&self, error: String) -> Self {
        if matches!(self, Self::Cancelled { .. }) {
            return self.clone();
        }
        Self::Failed {
            agent_id: self.agent_id(),
            turn_id: self.turn_id(),
            usage: self.usage(),
            num_turns: self.num_turns(),
            failure: TurnFailure {
                kind: TurnFailureKind::Internal,
                user_message: format!("{CHECKPOINT_FAILED_PREFIX}: {error}"),
                diagnostic: error,
                retryable: true,
            },
            cost: self.cost(),
            list_cost: self.list_cost(),
            context_size: self.context_size(),
            context_window: self.context_window(),
            request_end: self.request_end(),
        }
    }

    pub fn agent_id(&self) -> AgentId {
        match self {
            Self::Completed { agent_id, .. }
            | Self::Failed { agent_id, .. }
            | Self::Cancelled { agent_id, .. } => *agent_id,
        }
    }

    pub fn turn_id(&self) -> TurnId {
        match self {
            Self::Completed { turn_id, .. }
            | Self::Failed { turn_id, .. }
            | Self::Cancelled { turn_id, .. } => *turn_id,
        }
    }

    pub fn usage(&self) -> TokenUsage {
        match self {
            Self::Completed { usage, .. }
            | Self::Failed { usage, .. }
            | Self::Cancelled { usage, .. } => *usage,
        }
    }

    pub fn num_turns(&self) -> u32 {
        match self {
            Self::Completed { num_turns, .. }
            | Self::Failed { num_turns, .. }
            | Self::Cancelled { num_turns, .. } => *num_turns,
        }
    }

    pub fn cost(&self) -> Option<f64> {
        match self {
            Self::Completed { cost, .. }
            | Self::Failed { cost, .. }
            | Self::Cancelled { cost, .. } => *cost,
        }
    }

    pub fn list_cost(&self) -> Option<f64> {
        match self {
            Self::Completed { list_cost, .. }
            | Self::Failed { list_cost, .. }
            | Self::Cancelled { list_cost, .. } => *list_cost,
        }
    }

    pub fn context_size(&self) -> u32 {
        match self {
            Self::Completed { context_size, .. }
            | Self::Failed { context_size, .. }
            | Self::Cancelled { context_size, .. } => *context_size,
        }
    }

    pub fn measured_tip(&self) -> Option<MeasuredTip> {
        match self {
            Self::Completed { measured_tip, .. } => *measured_tip,
            Self::Failed { .. } | Self::Cancelled { .. } => None,
        }
    }

    /// The last message of the turn's last request, which a resend sends
    /// again. `None` when the turn's input never reached the history, when a
    /// restart ended the turn without continuing it, and in the results that
    /// older builds saved.
    pub fn request_end(&self) -> Option<MakimaId> {
        match self {
            Self::Completed { request_end, .. }
            | Self::Failed { request_end, .. }
            | Self::Cancelled { request_end, .. } => *request_end,
        }
    }

    pub fn context_window(&self) -> u32 {
        match self {
            Self::Completed { context_window, .. }
            | Self::Failed { context_window, .. }
            | Self::Cancelled { context_window, .. } => *context_window,
        }
    }
}

/// A request that failed and is sent again, as [`AgentEvent::Retry`] told it.
#[derive(Debug, Clone, PartialEq, Eq)]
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

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    TextDelta {
        text: String,
    },
    ThinkingDelta {
        text: String,
    },
    /// The current reasoning block is complete; the next `ThinkingDelta`
    /// belongs to a new block.
    ThinkingBlockEnd,
    ToolPending {
        #[serde(flatten)]
        call: CallRef,
        name: String,
    },
    ToolStart(Box<ToolStartEvent>),
    ToolExecutionStart {
        #[serde(flatten)]
        call: CallRef,
    },
    /// The one end of a call, whoever made it. A call that left its turn ends
    /// apart from it, so frontends handle that before the run filter.
    ToolDone(Box<ToolDoneEvent>),
    /// A running call moved off its turn. The row stays in the chat and a
    /// `/tasks` entry appears under `summary`.
    ToolMoved {
        #[serde(flatten)]
        call: CallRef,
        tool: Arc<str>,
        summary: String,
    },
    TurnComplete(Box<TurnCompleteEvent>),
    ToolResultsSubmitted {
        message: Box<Message>,
    },
    QueueItemConsumed {
        text: String,
        images: Vec<ImageSource>,
        mcp_startup_notice: Option<usize>,
        already_displayed: bool,
    },
    /// The turn repeats an earlier request, so the history lost what
    /// followed it, or got it back because the repeated request failed. A
    /// frontend shows {history} in place of what it has.
    HistoryRewound {
        #[serde(skip)]
        history: HistorySnapshot,
        context_size: u32,
    },
    /// Actor work settled and the actor queue is empty. Emitted once per
    /// settlement cycle under the actor state lock, carrying the identity of
    /// the work that settled last.
    QueueSettled,
    /// A run picked up a model that changed while it was in flight. Carries
    /// the spec now in use, so a frontend showing the run's model can stop
    /// reporting the one it started on.
    ModelSwitched {
        model: ModelId,
        context_window: u32,
    },
    /// The sole terminal event for an accepted agent turn.
    TurnOutcome(TurnOutcome),
    /// A compaction began: manual, automatic or before a turn. Its
    /// `CompactionDone` follows; one cancelled or failed before it began
    /// reports only that.
    CompactionStarted {
        strategy: String,
        context_size: u32,
        context_window: u32,
    },
    /// A compaction settled. `context_size` estimates the installed history
    /// of a completed one, `summary` is the assistant text of its checkpoint;
    /// `error` says why one failed. `cost` is what the compaction itself
    /// spent, inside a turn or not: its requests and its helpers' reach no
    /// `TurnComplete` a frontend sees. A `reported` one answers a `/compact`
    /// whose own result reports that cost, so no turn's result counts it.
    CompactionDone {
        status: crate::actor::CompactionStatus,
        #[serde(skip_serializing_if = "Option::is_none")]
        context_size: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        reported: bool,
    },
    Retry {
        attempt: u32,
        message: String,
        delay_ms: u64,
    },
    /// Successful completion of a standalone control operation.
    ControlComplete {
        usage: TokenUsage,
    },
    /// A setup or control-operation error outside an accepted turn.
    ControlError {
        message: String,
    },
    PermissionRequest {
        #[serde(flatten)]
        call: CallRef,
        ask: AnswerKey,
        /// What the rules know the permission by. A tool can ask on behalf of
        /// another one.
        tool: ToolKey,
        scopes: Vec<String>,
        /// The tool that was called, and what it was called with.
        called: Arc<str>,
        input: Arc<serde_json::Value>,
    },
    /// Nobody waits for the answer to {ask} anymore, so its prompt can go.
    PermissionWithdrawn {
        #[serde(flatten)]
        call: CallRef,
        ask: AnswerKey,
    },
    /// The `question` tool needs structured input from the user, who sees a form
    /// in the TUI or an ACP host.
    Question {
        #[serde(flatten)]
        call: CallRef,
        ask: AnswerKey,
        questions: serde_json::Value,
    },
    AuthRequired {
        ask: AnswerKey,
    },
    Nudge,
    SubagentHistory {
        tool_use_id: String,
        history_epoch: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        conversation_id: Option<Arc<str>>,
        messages: Vec<Message>,
    },
    /// A live child was permanently closed and no longer accepts input.
    SubagentClosed,
    Post(Post),
    /// The output is not what the tool drew anymore, so the body goes.
    ToolBodyCleared {
        #[serde(flatten)]
        call: CallRef,
    },
    ToolSnapshot {
        #[serde(flatten)]
        call: CallRef,
        snapshot: BufferSnapshot,
        /// Which theme baked these colors. `None` for live output.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        theme_gen: Option<u64>,
    },
    ToolHeaderSnapshot {
        #[serde(flatten)]
        call: CallRef,
        snapshot: BufferSnapshot,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        theme_gen: Option<u64>,
        /// Durable id of the agent the header links to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
    },
    LiveToolBuf {
        #[serde(flatten)]
        call: CallRef,
        body: Arc<SharedBuf>,
    },
    /// A running tool's header links to this durable agent's chat before
    /// its reply arrives.
    ToolAgentLink {
        #[serde(flatten)]
        call: CallRef,
        agent: String,
    },
    PromptProgress {
        processed: u32,
        total: u32,
        cache: u32,
    },
    /// End of a session's event stream. Emitted only by
    /// [`EventStreamGuard::drop`] and swallowed by [`SessionEvents::next`], so
    /// a consumer sees `None` and never this variant.
    StreamClosed,
}

impl AgentEvent {
    /// The call this event is about.
    pub fn call(&self) -> Option<&CallRef> {
        match self {
            Self::ToolStart(start) => Some(&start.call),
            Self::ToolDone(done) => Some(&done.call),
            Self::ToolPending { call, .. }
            | Self::ToolExecutionStart { call }
            | Self::ToolMoved { call, .. }
            | Self::PermissionRequest { call, .. }
            | Self::PermissionWithdrawn { call, .. }
            | Self::Question { call, .. }
            | Self::ToolBodyCleared { call }
            | Self::ToolSnapshot { call, .. }
            | Self::ToolHeaderSnapshot { call, .. }
            | Self::LiveToolBuf { call, .. }
            | Self::ToolAgentLink { call, .. } => Some(call),
            _ => None,
        }
    }
}

/// Append-only buffer for streaming tool output to the UI. Writers append
/// under a Mutex, readers get a cheap Arc clone via `read_if_dirty()`.
pub struct SharedBuf {
    committed: Mutex<Arc<Vec<SnapshotLine>>>,
    dirty: AtomicBool,
    changed: Event,
    /// Opaque click handler owned by the Lua layer. It lives on the buffer
    /// itself, not on any one handle, so every handle reaches the same one.
    click: Mutex<Option<Arc<dyn Any + Send + Sync>>>,
}

impl SharedBuf {
    pub fn new() -> Self {
        Self {
            committed: Mutex::new(Arc::new(Vec::new())),
            dirty: AtomicBool::new(false),
            changed: Event::new(),
            click: Mutex::new(None),
        }
    }

    pub fn set_click(&self, f: Arc<dyn Any + Send + Sync>) {
        *self.click.lock_unpoisoned() = Some(f);
    }

    pub fn click(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.click.lock_unpoisoned().clone()
    }

    pub fn clear_click(&self) {
        *self.click.lock_unpoisoned() = None;
    }

    /// Wakes on the next change. Listen before `read_if_dirty`, so a change
    /// between the two is not missed. Any number of tasks may listen.
    pub fn changed(&self) -> EventListener {
        self.changed.listen()
    }

    pub fn append(&self, line: SnapshotLine) {
        let mut guard = self.committed.lock_unpoisoned();
        Arc::make_mut(&mut guard).push(line);
        drop(guard);
        self.dirty.store(true, Ordering::Release);
        self.changed.notify(usize::MAX);
    }

    pub fn set_lines(&self, lines: Vec<SnapshotLine>) {
        let mut guard = self.committed.lock_unpoisoned();
        *guard = Arc::new(lines);
        drop(guard);
        self.dirty.store(true, Ordering::Release);
        self.changed.notify(usize::MAX);
    }

    pub fn len(&self) -> usize {
        self.committed.lock_unpoisoned().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn read(&self) -> Arc<Vec<SnapshotLine>> {
        let guard = self.committed.lock_unpoisoned();
        Arc::clone(&guard)
    }

    /// The lines, unless they are those that {seen} points to. Unlike
    /// `read_if_dirty`, which tells one reader once, this is for any number of
    /// readers, who each remember what they saw. A write moves the lines.
    pub fn read_since(&self, seen: &Weak<Vec<SnapshotLine>>) -> Option<Arc<Vec<SnapshotLine>>> {
        let lines = self.read();
        (Arc::as_ptr(&lines) != seen.as_ptr()).then_some(lines)
    }

    pub fn read_if_dirty(&self) -> Option<Arc<Vec<SnapshotLine>>> {
        if !self.dirty.swap(false, Ordering::AcqRel) {
            return None;
        }
        let guard = self.committed.lock_unpoisoned();
        Some(Arc::clone(&guard))
    }

    /// Calls {send} with the current lines and keeps writers out until it
    /// returns. When several threads send this buf, a thread that read older
    /// lines can then not send them after newer ones.
    pub fn send_snapshot(&self, send: impl FnOnce(BufferSnapshot)) {
        let guard = self.committed.lock_unpoisoned();
        send(BufferSnapshot::from_arc(Arc::clone(&guard)));
    }

    /// A copy for a tool reply. Leaves the dirty flag alone: only the UI
    /// clears it, and a reply can die on the way there (a cancelled run's
    /// events are stale), which would strand the last repaint a tool made
    /// on its way out. Re-reading the same lines once costs nothing.
    pub fn take(&self) -> BufferSnapshot {
        let guard = self.committed.lock_unpoisoned();
        BufferSnapshot::from_arc(Arc::clone(&guard))
    }
}

impl Default for SharedBuf {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for SharedBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedBuf").finish_non_exhaustive()
    }
}

impl Serialize for SharedBuf {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_unit()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BufferSnapshot {
    pub lines: Arc<Vec<SnapshotLine>>,
}

impl BufferSnapshot {
    pub fn from_arc(lines: Arc<Vec<SnapshotLine>>) -> Self {
        Self { lines }
    }

    pub fn plain_text(text: String) -> Self {
        Self::from_arc(Arc::new(vec![SnapshotLine::plain(text)]))
    }

    pub fn first_line_text(&self) -> String {
        self.lines
            .first()
            .map(|l| l.spans.iter().map(|s| s.text.as_str()).collect())
            .unwrap_or_default()
    }

    /// Search matches against this, so it must mirror exactly what the UI
    /// renders.
    pub fn text(&self) -> String {
        let mut out = String::new();
        for (i, line) in self.lines.iter().enumerate() {
            if i > 0 {
                out.push('\n');
            }
            for span in &line.spans {
                out.push_str(&span.text);
            }
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SnapshotLine {
    pub spans: Vec<SnapshotSpan>,
}

impl SnapshotLine {
    pub fn plain(text: String) -> Self {
        Self {
            spans: vec![SnapshotSpan {
                text,
                style: SpanStyle::Default,
            }],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnapshotSpan {
    pub text: String,
    pub style: SpanStyle,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub enum SpanStyle {
    #[default]
    Default,
    Named(String),
    Inline(InlineStyle),
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InlineStyle {
    pub fg: Option<(u8, u8, u8)>,
    pub bg: Option<(u8, u8, u8)>,
    pub bold: bool,
    pub italic: bool,
    pub underline: bool,
    pub dim: bool,
    pub strikethrough: bool,
    pub reversed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct TurnCompleteEvent {
    pub message: Message,
    pub usage: TokenUsage,
    pub model: ModelId,
    #[serde(skip)]
    pub cost: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_size: Option<u32>,
    /// The model's context window, so consumers can gauge `context_size`
    /// against the ceiling without resolving the model.
    pub context_window: u32,
}

/// What one run spent, itself and everything it spawned.
#[derive(Debug, Clone, Copy, Default)]
pub struct RunTotals {
    pub usage: TokenUsage,
    pub cost: Option<f64>,
    pub list_cost: Option<f64>,
}

/// Spend accumulator for one run.
///
/// A round is added where it was paid for. The turn reports its own totals
/// through `TurnOutcome`; subagent spend is reported on the subagent's own
/// turn, so a ledger is never chained to the run that spawned it.
#[derive(Debug, Default)]
pub struct RunLedger {
    totals: Mutex<RunTotals>,
    /// Responses a temporary agent got and has not charged here yet.
    owed: AtomicUsize,
    charged: Event,
}

/// Holds a ledger's settlement until the charge it covers lands or the
/// response it waits for is abandoned.
pub struct OwedCharge(Arc<RunLedger>);

impl Drop for OwedCharge {
    fn drop(&mut self) {
        if self.0.owed.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.charged.notify(usize::MAX);
        }
    }
}

impl RunLedger {
    pub(crate) fn owe(self: &Arc<Self>) -> OwedCharge {
        self.owed.fetch_add(1, Ordering::AcqRel);
        OwedCharge(Arc::clone(self))
    }

    /// Resolves once no temporary agent still owes this ledger a charge, so
    /// totals read after it include everything this run paid for.
    pub async fn settled(&self) {
        loop {
            if self.owed.load(Ordering::Acquire) == 0 {
                return;
            }
            let listener = self.charged.listen();
            if self.owed.load(Ordering::Acquire) == 0 {
                return;
            }
            listener.await;
        }
    }

    pub fn add(&self, usage: TokenUsage, cost: Option<f64>, list_cost: Option<f64>) {
        let mut totals = self.locked();
        totals.usage += usage;
        add_cost(&mut totals.cost, cost);
        add_cost(&mut totals.list_cost, list_cost);
    }

    pub fn totals(&self) -> RunTotals {
        *self.locked()
    }

    /// A poisoned lock only means another run panicked mid-update. The totals
    /// are still sound, and dropping a session's accounting over it is worse.
    fn locked(&self) -> MutexGuard<'_, RunTotals> {
        self.totals.lock_unpoisoned()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SubagentInfo {
    #[serde(skip)]
    pub agent_id: AgentId,
    #[serde(skip)]
    pub parent_agent_id: Option<AgentId>,
    pub parent_tool_use_id: String,
    #[serde(rename = "parent_name")]
    pub name: String,
    #[serde(rename = "parent_prompt", skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(rename = "parent_model", skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
    /// What the subagent actually runs with, already reconciled against its
    /// model. `None` means unknown (a restore predating it), which reads as
    /// the parent's settings.
    #[serde(skip)]
    pub opts: Option<makima_providers::ModelSettings>,
}

#[cfg(test)]
#[derive(Clone)]
struct EventObserver(Arc<dyn Fn(&AgentEvent) + Send + Sync>);

#[cfg(test)]
impl fmt::Debug for EventObserver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EventObserver")
    }
}

/// Which kind of actor operation a [`ActorWorkIdentity`] belongs to. Turns
/// carry the [`TurnId`] they settle into; control and compact work carry only
/// the operation that identified them in the actor's FIFO.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActorWorkKind {
    Turn { operation_id: u64, turn_id: TurnId },
    Control { operation_id: u64 },
    Compact { operation_id: u64 },
}

impl ActorWorkKind {
    pub fn turn_id(self) -> Option<TurnId> {
        match self {
            Self::Turn { turn_id, .. } => Some(turn_id),
            Self::Control { .. } | Self::Compact { .. } => None,
        }
    }
}

/// One admitted piece of actor work, from admission to settlement.
///
/// Stamped once when the work is admitted and then carried unchanged through
/// the scheduler, [`TurnContext`](crate::actor::TurnContext), every event the
/// backend sends, and the actor's settlement notification. `presentation_id`
/// is the actor-owned id the frontend groups and fences on, so a late event
/// can never be attributed to whichever presentation is current when it
/// finally arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ActorWorkIdentity {
    pub agent_id: AgentId,
    pub kind: ActorWorkKind,
    pub presentation_id: u64,
}

impl ActorWorkIdentity {
    pub fn new(agent_id: AgentId, kind: ActorWorkKind, presentation_id: u64) -> Self {
        Self {
            agent_id,
            kind,
            presentation_id,
        }
    }

    pub fn turn_id(&self) -> Option<TurnId> {
        self.kind.turn_id()
    }
}

#[derive(Debug, Clone)]
pub struct EventSender {
    tx: Sender<Envelope>,
    identity: Option<ActorWorkIdentity>,
    output: Option<crate::TurnOutput>,
    #[cfg(test)]
    observer: Option<EventObserver>,
}

impl EventSender {
    /// A sender that stamps no actor work identity, for streams outside any
    /// actor admission.
    pub fn new(tx: Sender<Envelope>) -> Self {
        Self::with_identity(tx, None)
    }

    /// A sender nobody listens to.
    pub fn unheard() -> Self {
        Self::new(flume::unbounded().0)
    }

    pub fn with_identity(tx: Sender<Envelope>, identity: Option<ActorWorkIdentity>) -> Self {
        Self {
            tx,
            identity,
            output: None,
            #[cfg(test)]
            observer: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_observer(
        mut self,
        observer: impl Fn(&AgentEvent) + Send + Sync + 'static,
    ) -> Self {
        self.observer = Some(EventObserver(Arc::new(observer)));
        self
    }

    pub fn with_output(mut self, output: crate::TurnOutput) -> Self {
        self.output = Some(output);
        self
    }

    pub fn without_output(&self) -> Self {
        self.clone_outputless()
    }

    /// This stream, stamped as {identity}'s events.
    pub(crate) fn for_work(&self, identity: ActorWorkIdentity) -> Self {
        Self {
            identity: Some(identity),
            ..self.clone_outputless()
        }
    }

    fn clone_outputless(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            identity: self.identity,
            output: None,
            #[cfg(test)]
            observer: self.observer.clone(),
        }
    }

    pub fn output(&self) -> Option<&crate::TurnOutput> {
        self.output.as_ref()
    }

    fn capture(&self, event: &AgentEvent) {
        #[cfg(test)]
        if let Some(observer) = &self.observer {
            (observer.0)(event);
        }
        if let Some(output) = &self.output {
            match event {
                AgentEvent::TextDelta { text } => output.append_text(text),
                AgentEvent::Retry {
                    attempt,
                    message,
                    delay_ms,
                } => output.begin_retry(RetryInfo::new(
                    *attempt,
                    message.clone(),
                    Duration::from_millis(*delay_ms),
                )),
                _ => output.end_retry(),
            }
        }
    }

    pub fn send(&self, event: impl Into<AgentEvent>) -> Result<(), AgentError> {
        let event = event.into();
        self.capture(&event);
        self.tx
            .try_send(Envelope {
                event,
                subagent: None,
                identity: self.identity,
            })
            .map_err(|_| AgentError::Channel)
    }

    pub fn send_envelope(&self, envelope: Envelope) -> Result<(), AgentError> {
        self.tx.try_send(envelope).map_err(|_| AgentError::Channel)
    }

    /// A gone receiver is nobody listening; a full channel loses the event,
    /// which is logged.
    pub fn try_send(&self, event: impl Into<AgentEvent>) {
        let event = event.into();
        self.capture(&event);
        warn_if_full(self.tx.try_send(Envelope {
            event,
            subagent: None,
            identity: self.identity,
        }));
    }

    pub fn identity(&self) -> Option<ActorWorkIdentity> {
        self.identity
    }

    /// Same stream, different admitted work. Lets a session body stamp
    /// per-turn identity without keeping the [`EventStreamGuard`] in scope.
    pub fn with_identity_of(&self, identity: Option<ActorWorkIdentity>) -> Self {
        Self {
            tx: self.tx.clone(),
            identity,
            output: self.output.clone(),
            #[cfg(test)]
            observer: self.observer.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Envelope {
    #[serde(flatten)]
    pub event: AgentEvent,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<SubagentInfo>,
    /// Identity of the actor work that produced this event. Absent means the
    /// event came from outside any actor admission, never that it came from a
    /// root.
    #[serde(skip)]
    pub identity: Option<ActorWorkIdentity>,
}

impl Envelope {
    /// The presentation this event belongs to, or `None` when it is not actor
    /// work at all.
    pub fn presentation(&self) -> Option<u64> {
        self.identity.map(|identity| identity.presentation_id)
    }

    /// The ask that waits for somebody to answer this event.
    pub fn ask(&self) -> Option<&AnswerKey> {
        match &self.event {
            AgentEvent::PermissionRequest { ask, .. }
            | AgentEvent::Question { ask, .. }
            | AgentEvent::AuthRequired { ask } => Some(ask),
            _ => None,
        }
    }
}

/// The only way to create a session event stream.
///
/// Never key a loop off sender disconnect instead: Lua tool contexts retain
/// [`EventSender`] clones until the VM garbage-collects them, which never
/// happens on an idle VM.
pub fn event_stream() -> (EventStreamGuard, SessionEvents) {
    let (tx, rx) = flume::unbounded();
    (EventStreamGuard { tx }, SessionEvents { rx, closed: false })
}

/// Dropping this ends the stream, and it is the only thing that does. Handing
/// out [`EventSender`]s is free, none of them extend it.
///
/// Nothing here bounds *when* the drop happens, that is the owner's job. An
/// owner that parks the guard in a struct (the Lua subagent session does) is
/// promising that the struct dies on a path it controls, not on a garbage
/// collector's schedule.
#[derive(Debug)]
pub struct EventStreamGuard {
    tx: Sender<Envelope>,
}

impl EventStreamGuard {
    pub fn tx(&self) -> &Sender<Envelope> {
        &self.tx
    }

    pub fn sender(&self) -> EventSender {
        EventSender::new(self.tx.clone())
    }
}

impl Drop for EventStreamGuard {
    fn drop(&mut self) {
        warn_if_full(self.tx.try_send(Envelope {
            event: AgentEvent::StreamClosed,
            subagent: None,
            identity: None,
        }));
    }
}

fn warn_if_full(sent: Result<(), TrySendError<Envelope>>) {
    if let Err(TrySendError::Full(envelope)) = sent {
        warn!(identity = ?envelope.identity, "event channel full, event dropped");
    }
}

/// The single reader of a session's stream. Not `Clone`: two readers would
/// split the terminal item and one of them would wait forever.
#[derive(Debug)]
pub struct SessionEvents {
    rx: Receiver<Envelope>,
    /// Kept instead of dropping `rx`, so a retained [`EventSender`] still
    /// reports success: the stream ends because the marker said so, never
    /// because a sender happened to notice a dead channel.
    closed: bool,
}

impl SessionEvents {
    pub fn into_receiver(self) -> Receiver<Envelope> {
        self.rx
    }

    /// `None` once the stream closed, forever after. The marker rides the same
    /// FIFO as the events, so everything sent before the guard dropped is
    /// delivered first and everything sent after it is lost. That is why a
    /// session drops its guard only once the run returned and history landed.
    ///
    /// Cancel-safe: the only suspension point is flume's `recv_async`, which
    /// leaves a queued envelope in the queue when dropped.
    pub async fn next(&mut self) -> Option<Envelope> {
        if self.closed {
            return None;
        }
        match self.rx.recv_async().await {
            Ok(envelope) if !matches!(envelope.event, AgentEvent::StreamClosed) => Some(envelope),
            _ => {
                self.closed = true;
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_providers::ImageMediaType;
    use test_case::test_case;

    #[test]
    fn checkpoint_failure_preserves_cancelled_turn() {
        const FAILURE: &str = "session ownership lost";
        let outcome = TurnOutcome::cancelled(
            AgentId::generate(),
            TurnId::generate(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::User,
        );
        assert_eq!(outcome.checkpoint_failed(FAILURE.into()), outcome);
    }

    #[test_case(false; "send")]
    #[test_case(true; "try_send")]
    fn output_capture_is_synchronous_and_frozen_without_a_receiver(best_effort: bool) {
        const FIRST: &str = "first";
        const FAILED: &str = "discarded";
        const SECOND: &str = "second";
        const EXPECTED: &str = SECOND;
        let ticket =
            crate::TurnTicket::new(TurnId::generate(), crate::actor::ActorIdentity::default());
        let (tx, rx) = flume::unbounded();
        drop(rx);
        let sender = EventSender::new(tx).with_output(ticket.output());
        let emit = |event| {
            if best_effort {
                sender.try_send(event);
            } else {
                assert!(matches!(sender.send(event), Err(AgentError::Channel)));
            }
        };
        sender.output().unwrap().begin_text_attempt();
        emit(AgentEvent::TextDelta { text: FIRST.into() });
        sender.output().unwrap().begin_text_attempt();
        emit(AgentEvent::TextDelta {
            text: FAILED.into(),
        });
        emit(AgentEvent::Retry {
            attempt: 1,
            message: FAILED.into(),
            delay_ms: 0,
        });
        emit(AgentEvent::TextDelta {
            text: SECOND.into(),
        });
        assert_eq!(ticket.text(), EXPECTED);
        ticket.resolve(TurnOutcome::cancelled(
            AgentId::generate(),
            ticket.turn_id(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::Closed,
        ));
        emit(AgentEvent::TextDelta {
            text: FAILED.into(),
        });
        emit(AgentEvent::Retry {
            attempt: 2,
            message: FAILED.into(),
            delay_ms: 0,
        });
        assert_eq!(ticket.peek_result().unwrap().text, EXPECTED);
        assert_eq!(ticket.text(), EXPECTED);
    }

    #[test_case(Some(AgentEvent::TextDelta { text: "answer".into() }); "text")]
    #[test_case(Some(AgentEvent::ThinkingDelta { text: "hmm".into() }); "thinking")]
    #[test_case(None; "the_end_of_the_turn")]
    fn a_ticket_tells_of_a_retry_until(end: Option<AgentEvent>) {
        const ATTEMPT: u32 = 2;
        const MESSAGE: &str = "Connection error";
        const DELAY_MS: u64 = 5_000;
        let retry = || AgentEvent::Retry {
            attempt: ATTEMPT,
            message: MESSAGE.into(),
            delay_ms: DELAY_MS,
        };
        let ticket =
            crate::TurnTicket::new(TurnId::generate(), crate::actor::ActorIdentity::default());
        let (tx, _rx) = flume::unbounded();
        let sender = EventSender::new(tx).with_output(ticket.output());
        assert_eq!(ticket.retry(), None);

        let earliest = RetryInfo::new(ATTEMPT, MESSAGE.into(), Duration::from_millis(DELAY_MS));
        sender.try_send(retry());
        let told = ticket.retry().unwrap();
        assert!(told.deadline_ms >= earliest.deadline_ms);
        assert_eq!((told.attempt, told.message.as_str()), (ATTEMPT, MESSAGE));

        match end {
            Some(event) => sender.try_send(event),
            None => {
                ticket.resolve(TurnOutcome::cancelled(
                    AgentId::generate(),
                    ticket.turn_id(),
                    TokenUsage::default(),
                    0,
                    TurnCancellationReason::Closed,
                ));
                sender.try_send(retry());
            }
        }
        assert_eq!(ticket.retry(), None);
    }

    #[test_case(false; "full_channel")]
    #[test_case(true; "disconnected_channel")]
    fn output_capture_preserves_channel_errors_in_derived_senders(disconnected: bool) {
        const TEXT: &str = "captured despite channel failure";
        let ticket =
            crate::TurnTicket::new(TurnId::generate(), crate::actor::ActorIdentity::default());
        let (tx, rx) = flume::bounded(1);
        let sender = EventSender::new(tx).with_output(ticket.output());
        if disconnected {
            drop(rx);
        } else {
            sender.send(AgentEvent::Nudge).unwrap();
        }
        let derived = sender.with_identity_of(None);
        assert!(matches!(
            derived.send(AgentEvent::TextDelta { text: TEXT.into() }),
            Err(AgentError::Channel)
        ));
        assert!(matches!(
            derived.without_output().send(AgentEvent::Nudge),
            Err(AgentError::Channel)
        ));
        ticket.resolve(TurnOutcome::cancelled(
            AgentId::generate(),
            ticket.turn_id(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::Closed,
        ));
        assert_eq!(ticket.peek_result().unwrap().text, TEXT);
    }

    #[test]
    fn relayed_envelopes_do_not_contaminate_turn_output() {
        const RELAYED: &str = "relayed child text";
        let ticket =
            crate::TurnTicket::new(TurnId::generate(), crate::actor::ActorIdentity::default());
        let (tx, _rx) = flume::unbounded();
        let sender = EventSender::new(tx).with_output(ticket.output());
        sender
            .send_envelope(Envelope {
                event: AgentEvent::TextDelta {
                    text: RELAYED.into(),
                },
                subagent: None,
                identity: None,
            })
            .unwrap();
        ticket.resolve(TurnOutcome::cancelled(
            AgentId::generate(),
            ticket.turn_id(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::User,
        ));
        assert!(ticket.peek_result().unwrap().text.is_empty());
    }

    #[test]
    fn test_session_events_guard_emits_stream_closed_on_drop() {
        let (guard, mut events) = event_stream();
        let sender = guard.sender();
        sender.send(AgentEvent::Nudge).unwrap();
        drop(guard);

        smol::block_on(async {
            let first = events.next().await;
            assert!(first.is_some());
            assert!(matches!(first.unwrap().event, AgentEvent::Nudge));

            // StreamClosed causes next() to return None and close the stream.
            let second = events.next().await;
            assert!(second.is_none());
        });
    }

    #[test_case(ToolOutput::Plain("ok".into()),                      Some("1 lines")     ; "plain_short_annotates")]
    #[test_case(ToolOutput::Plain((0..20).map(|i| format!("line {i}")).collect::<Vec<_>>().join("\n").into()), Some("20 lines") ; "plain_long_annotates")]
    #[test_case(ToolOutput::Plain(String::new().into()),             None                ; "plain_empty_no_annotation")]
    #[test_case(ToolOutput::ReadCode { path: "a.rs".into(), start_line: 1, lines: vec!["x".into(); 5], total_lines: 5, instructions: None }, Some("5 lines") ; "read_code_full_file")]
    #[test_case(ToolOutput::ReadCode { path: "a.rs".into(), start_line: 10, lines: vec!["x".into(); 5], total_lines: 100, instructions: None }, Some("5 of 100 lines") ; "read_code_partial")]
    #[test_case(ToolOutput::GrepResult { entries: vec![GrepFileEntry { path: "a.rs".into(), groups: vec![GrepMatchGroup::single(1, "hit")] }] }, Some("1 matches in 1 file") ; "grep_file_count")]
    #[test_case(ToolOutput::Diff { path: "a.rs".into(), before: String::new(), after: String::new(), summary: "ok".into() }, None ; "diff_no_annotation")]
    fn annotation_cases(output: ToolOutput, expected: Option<&str>) {
        assert_eq!(output.annotation().as_deref(), expected);
    }

    #[test_case(None ; "no_stop_reason")]
    #[test_case(Some(StopReason::ToolUse) ; "tool_use")]
    fn stop_reason_without_its_own_ending_becomes_end_turn(stop: Option<StopReason>) {
        assert_eq!(DoneReason::from(stop), DoneReason::EndTurn);
    }

    #[test_case(AgentError::api(500, "down"), TurnFailureKind::Provider ; "provider")]
    #[test_case(AgentError::api(401, "bad key"), TurnFailureKind::Authentication ; "authentication")]
    #[test_case(AgentError::Transport { message: String::new(), retry: Some(RetryKind::Timeout) }, TurnFailureKind::Timeout ; "timeout")]
    #[test_case(AgentError::Transport { message: String::new(), retry: Some(RetryKind::Transient) }, TurnFailureKind::Transport ; "transport")]
    #[test_case(AgentError::Tool { tool: "read".into(), message: "bad".into() }, TurnFailureKind::Tool ; "tool")]
    #[test_case(AgentError::Io(std::io::Error::other("disk")), TurnFailureKind::Transport ; "io")]
    #[test_case(AgentError::Json(serde_json::from_str::<serde_json::Value>("{").unwrap_err()), TurnFailureKind::InvalidResponse ; "json")]
    #[test_case(AgentError::Config { message: "bad config".into() }, TurnFailureKind::InvalidResponse ; "config")]
    #[test_case(AgentError::Channel, TurnFailureKind::Internal ; "channel")]
    #[test_case(AgentError::Compaction { message: "no strategy".into() }, TurnFailureKind::Compaction ; "compaction")]
    #[test_case(AgentError::Aborted { reason: "stop".into() }, TurnFailureKind::Aborted ; "aborted")]
    #[test_case(AgentError::Api { status: 400, message: String::new(), retry_after: None, overflow: true, retry: None }, TurnFailureKind::ContextOverflow ; "overflow_maps_to_context_overflow_kind")]
    fn agent_error_snapshots_to_stable_failure_kind(
        error: AgentError,
        expected_kind: TurnFailureKind,
    ) {
        let expected_diagnostic = error.to_string();
        let expected_user_message = error.user_message();
        let expected_retryable = error.is_retryable();
        let failure = TurnFailure::from_agent_error(&error);
        assert_eq!(failure.kind, expected_kind);
        assert_eq!(failure.diagnostic, expected_diagnostic);
        assert_eq!(failure.user_message, expected_user_message);
        assert_eq!(failure.retryable, expected_retryable);
    }

    /// Search and the UI's error-dedup guard depend on this exact shape:
    /// spans join bare, lines join with one newline, no trailing newline.
    #[test]
    fn buffer_snapshot_text_joins_spans_and_lines() {
        let snap = BufferSnapshot::from_arc(Arc::new(vec![
            SnapshotLine {
                spans: vec![
                    SnapshotSpan {
                        text: "1 ".into(),
                        style: SpanStyle::Named("line_nr".into()),
                    },
                    SnapshotSpan {
                        text: "print('hi')".into(),
                        style: SpanStyle::Default,
                    },
                ],
            },
            SnapshotLine { spans: vec![] },
            SnapshotLine::plain("out".into()),
        ]));
        assert_eq!(snap.text(), "1 print('hi')\n\nout");
        assert_eq!(BufferSnapshot::from_arc(Arc::new(vec![])).text(), "");
    }

    #[test]
    fn as_display_text_diff_renders_unified_text() {
        let output = ToolOutput::Diff {
            path: "src/main.rs".into(),
            before: "keep\nold\n".into(),
            after: "keep\nnew\n".into(),
            summary: "Updated value".into(),
        };
        let display = output.as_display_text();
        assert!(display.starts_with("Updated value"));
        assert!(display.contains("--- src/main.rs"));
        assert!(display.contains("+++ src/main.rs"));
        assert!(display.contains("  keep"));
        assert!(display.contains("- old"));
        assert!(display.contains("+ new"));
        assert_eq!(output.as_text(), "Updated value");
    }

    #[test]
    fn as_text_grep_result_multi_file() {
        let output = ToolOutput::GrepResult {
            entries: vec![
                GrepFileEntry {
                    path: "src/a.rs".into(),
                    groups: vec![
                        GrepMatchGroup::single(3, "fn foo()"),
                        GrepMatchGroup::single(10, "fn bar()"),
                    ],
                },
                GrepFileEntry {
                    path: "src/b.rs".into(),
                    groups: vec![GrepMatchGroup::single(1, "use crate")],
                },
            ],
        };
        let text = output.as_text();
        assert!(text.contains("src/a.rs"));
        assert!(text.contains("3: fn foo()"));
        assert!(text.contains("10: fn bar()"));
        assert!(text.contains("src/b.rs"));
        assert!(text.contains("1: use crate"));
    }

    #[test]
    fn as_text_grep_result_with_context() {
        let output = ToolOutput::GrepResult {
            entries: vec![GrepFileEntry {
                path: "src/a.rs".into(),
                groups: vec![
                    GrepMatchGroup {
                        lines: vec![
                            GrepLine::context(2, "let x = 1;"),
                            GrepLine::matched(3, "fn foo()"),
                            GrepLine::context(4, "let y = 2;"),
                        ],
                    },
                    GrepMatchGroup::single(20, "fn bar()"),
                ],
            }],
        };
        let text = output.as_text();
        assert!(text.contains("2  let x = 1;"), "context before: {text}");
        assert!(text.contains("3: fn foo()"), "match line: {text}");
        assert!(text.contains("4  let y = 2;"), "context after: {text}");
        assert!(text.contains("--"), "group separator: {text}");
        assert!(text.contains("20: fn bar()"), "second group: {text}");
    }

    #[test_case(ToolOutput::Diff { path: "src/lib.rs".into(), before: String::new(), after: String::new(), summary: String::new() }, Some("src/lib.rs") ; "diff")]
    #[test_case(ToolOutput::Plain("ok".into()), None ; "non_write_variant")]
    fn output_written_path(output: ToolOutput, expected: Option<&str>) {
        assert_eq!(output.written_path(), expected);
    }

    #[test]
    fn tool_results_builds_message_with_tool_result_blocks() {
        let msg = tool_results(vec![
            ToolDoneEvent {
                call: "t1".into(),
                tool: Arc::from("bash"),
                output: ToolOutput::Plain("ok".into()),
                is_error: false,
                annotation: None,
                written_path: None,
                run: None,
                cut_short: false,
                answers: Default::default(),
            },
            ToolDoneEvent {
                call: "t2".into(),
                tool: Arc::from("read"),
                output: ToolOutput::Plain("fail".into()),
                is_error: true,
                annotation: None,
                written_path: None,
                run: None,
                cut_short: false,
                answers: Default::default(),
            },
        ]);
        assert!(matches!(msg.role, Role::User));
        assert_eq!(msg.content.len(), 2);
        assert!(
            matches!(&msg.content[0], ContentBlock::ToolResult { tool_use_id, is_error, .. } if tool_use_id == "t1" && !is_error)
        );
        assert!(
            matches!(&msg.content[1], ContentBlock::ToolResult { tool_use_id, is_error, .. } if tool_use_id == "t2" && *is_error)
        );
    }

    #[test]
    fn tool_results_appends_images_after_all_results() {
        let image = |data: &str| ToolOutput::Image {
            source: makima_providers::ImageSource::new(
                makima_providers::ImageMediaType::Png,
                Arc::from(data),
            ),
            text: "[image: pic.png 1KB]".into(),
        };
        let done = |id: &str, output: ToolOutput| ToolDoneEvent {
            call: id.into(),
            tool: Arc::from("t"),
            output,
            is_error: false,
            annotation: None,
            written_path: None,
            run: None,
            cut_short: false,
            answers: Default::default(),
        };

        let msg = tool_results(vec![
            done("t1", image("aGVsbG8=")),
            done("t2", ToolOutput::Plain("ok".into())),
            done("t3", image("aW1n")),
        ]);
        assert_eq!(msg.content.len(), 5);
        assert!(
            matches!(&msg.content[0], ContentBlock::ToolResult { tool_use_id, content, .. } if tool_use_id == "t1" && content == "[image: pic.png 1KB]")
        );
        assert!(
            matches!(&msg.content[1], ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == "t2")
        );
        assert!(
            matches!(&msg.content[2], ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == "t3")
        );
        assert!(
            matches!(&msg.content[3], ContentBlock::Image { source } if &*source.data == "aGVsbG8=")
        );
        assert!(
            matches!(&msg.content[4], ContentBlock::Image { source } if &*source.data == "aW1n")
        );
    }

    #[test_case(
        10,
        vec!["fn foo()".into(), "fn bar()".into()],
        Some(vec![InstructionBlock { path: "AGENTS.md".into(), content: "do stuff".into() }]),
        "10: fn foo()\n11: fn bar()\n\n...\n\nTruncated lines: 12-100. Use offset=12 to read further."
        ; "with_instructions"
    )]
    #[test_case(
        1,
        vec!["line1".into()],
        None,
        "1: line1\n\n...\n\nTruncated lines: 2-100. Use offset=2 to read further."
        ; "without_instructions"
    )]
    fn read_code_display_text(
        start_line: usize,
        lines: Vec<String>,
        instructions: Option<Vec<InstructionBlock>>,
        expected: &str,
    ) {
        let output = ToolOutput::ReadCode {
            path: "a.rs".into(),
            start_line,
            lines,
            total_lines: 100,
            instructions,
        };
        assert_eq!(output.as_display_text(), expected);
    }

    fn instructed(text: &str) -> TextOutput {
        TextOutput {
            text: text.into(),
            instructions: Some(vec![InstructionBlock {
                path: "AGENTS.md".into(),
                content: "do stuff".into(),
            }]),
            state: None,
        }
    }

    #[test_case(ToolOutput::Plain(instructed("plain")) ; "plain_with_instructions")]
    #[test_case(ToolOutput::Markdown("markdown".to_owned().into()) ; "markdown")]
    #[test_case(ToolOutput::ReadDir(instructed("dir")) ; "read_dir")]
    #[test_case(ToolOutput::Diff {
        path: "a.rs".into(),
        before: "old".into(),
        after: "new".into(),
        summary: "Updated".into(),
    } ; "diff")]
    #[test_case(ToolOutput::TodoList(Vec::new()) ; "todo_list")]
    #[test_case(ToolOutput::Instructions {
        blocks: instructed("").instructions.unwrap(),
    } ; "instructions")]
    #[test_case(ToolOutput::ReadCode {
        path: "a.rs".into(),
        start_line: 1,
        lines: vec!["fn main()".into()],
        total_lines: 10,
        instructions: instructed("").instructions,
    } ; "read_code")]
    #[test_case(ToolOutput::Image {
        source: ImageSource::new(ImageMediaType::Png, Arc::from("aGVsbG8=")),
        text: "a picture".into(),
    } ; "image")]
    #[test_case(ToolOutput::GrepResult {
        entries: vec![GrepFileEntry {
            path: "a.rs".into(),
            groups: Vec::new(),
        }],
    } ; "grep")]
    fn text_len_matches_as_text(output: ToolOutput) {
        assert_eq!(output.text_len(), output.as_text().len());
    }

    #[test]
    fn read_code_as_text_includes_instructions() {
        let output = ToolOutput::ReadCode {
            path: "a.rs".into(),
            start_line: 1,
            lines: vec!["fn main()".into()],
            total_lines: 1,
            instructions: Some(vec![InstructionBlock {
                path: "AGENTS.md".into(),
                content: "do stuff".into(),
            }]),
        };
        let text = output.as_text();
        assert!(text.contains("1: fn main()"));
        assert!(text.contains("Instructions from: AGENTS.md"));
        assert!(text.contains("do stuff"));
    }

    #[test]
    fn wrote_to_checks_the_path_and_not_the_later_error() {
        let ok_event = ToolDoneEvent {
            call: "id".into(),
            tool: Arc::from("write"),
            output: ToolOutput::Plain("wrote 10 bytes".into()),
            is_error: false,
            annotation: None,
            written_path: Some("/plans/slug.md".into()),
            run: None,
            cut_short: false,
            answers: Default::default(),
        };
        assert!(!ok_event.wrote_to(Path::new("/plans/other.md")));

        let err_event = ToolDoneEvent {
            is_error: true,
            ..ok_event
        };
        assert!(err_event.wrote_to(Path::new("/plans/slug.md")));
    }

    #[test_case(100, 10, 2, 89 ; "middle_of_file")]
    #[test_case(100, 1, 1, 99  ; "first_line_only")]
    #[test_case(5, 1, 5, 0     ; "all_lines_shown")]
    #[test_case(5, 1, 2, 3     ; "partial_from_start")]
    #[test_case(5, 3, 3, 0     ; "partial_to_end")]
    #[test_case(0, 1, 0, 0     ; "empty_lines_total_zero")]
    #[test_case(10, 10, 1, 0   ; "last_line")]
    fn lines_remaining(total: usize, start: usize, shown: usize, expected: usize) {
        assert_eq!(lines_remaining_after(total, start, shown), expected);
    }

    fn line(text: &str) -> SnapshotLine {
        SnapshotLine {
            spans: vec![SnapshotSpan {
                text: text.into(),
                style: SpanStyle::Default,
            }],
        }
    }

    #[test]
    fn every_reader_sees_every_change_of_a_shared_buf() {
        let buf = SharedBuf::new();
        let mut readers = [Weak::new(), Weak::new()];
        for text in ["one", "two", "three"] {
            buf.append(line(text));
            for seen in &mut readers {
                let lines = buf.read_since(seen).expect("a change for each");
                *seen = Arc::downgrade(&lines);
                drop(lines);
                assert!(buf.read_since(seen).is_none(), "seen already");
            }
        }
        buf.set_lines(vec![line("three")]);
        assert!(readers.iter().all(|seen| buf.read_since(seen).is_some()));
    }

    #[test]
    fn shared_buf_lifecycle() {
        let buf = SharedBuf::new();

        assert!(buf.is_empty());
        assert!(buf.read_if_dirty().is_none());

        for i in 0..3 {
            buf.append(line(&format!("l{i}")));
        }
        assert_eq!(buf.len(), 3);

        let snap = buf.read_if_dirty().expect("dirty after appends");
        assert_eq!(snap.len(), 3);
        assert_eq!(snap[0].spans[0].text, "l0");
        assert!(buf.read_if_dirty().is_none(), "clean after read");

        buf.append(line("l3"));
        let _ = buf.take();
        assert!(
            buf.read_if_dirty().is_some(),
            "take must leave the flag for the UI"
        );
    }

    #[test]
    fn shared_buf_arc_snapshot_isolation() {
        let buf = SharedBuf::new();
        buf.append(line("a"));
        buf.append(line("b"));
        let snap = buf.read_if_dirty().unwrap();
        buf.append(line("c"));
        assert_eq!(snap.len(), 2, "held Arc must not see new appends");
        let snap2 = buf.read_if_dirty().unwrap();
        assert_eq!(snap2.len(), 3);
    }

    #[test]
    fn buffer_snapshot_first_line_text() {
        let empty = BufferSnapshot {
            lines: Arc::new(vec![]),
        };
        assert_eq!(empty.first_line_text(), "");

        let multi = BufferSnapshot {
            lines: Arc::new(vec![SnapshotLine {
                spans: vec![
                    SnapshotSpan {
                        text: "hello ".into(),
                        style: SpanStyle::Default,
                    },
                    SnapshotSpan {
                        text: "world".into(),
                        style: SpanStyle::Named("bold".into()),
                    },
                ],
            }]),
        };
        assert_eq!(multi.first_line_text(), "hello world");
    }

    #[test_case("", true  ; "plain_output_is_empty_for_empty_string")]
    #[test_case("a.rs\nb.rs", false ; "plain_output_not_empty_for_content")]
    fn plain_output_is_empty(text: &str, expected: bool) {
        assert_eq!(ToolOutput::Plain(text.into()).is_empty_result(), expected);
    }

    #[test_case(
        ToolOutput::Diff { path: "/old/path".into(), before: String::new(), after: String::new(), summary: String::new() },
        Some("/new/path".into()), false, Some("/new/path")
        ; "prefers_field_over_output"
    )]
    #[test_case(
        ToolOutput::Diff { path: "/diff/path".into(), before: String::new(), after: String::new(), summary: String::new() },
        None, false, Some("/diff/path")
        ; "falls_back_to_output"
    )]
    #[test_case(
        ToolOutput::Plain("failed".into()), Some("/some/path".into()), true, Some("/some/path")
        ; "an_error_after_the_write"
    )]
    #[test_case(
        ToolOutput::Diff { path: "/diff/path".into(), before: String::new(), after: String::new(), summary: String::new() },
        None, true, None
        ; "a_diff_that_failed"
    )]
    fn tool_done_written_path(
        output: ToolOutput,
        written_path: Option<String>,
        is_error: bool,
        expected: Option<&str>,
    ) {
        let event = ToolDoneEvent {
            call: "id".into(),
            tool: Arc::from("tool"),
            output,
            is_error,
            annotation: None,
            written_path,
            run: None,
            cut_short: false,
            answers: Default::default(),
        };
        assert_eq!(event.written_path(), expected);
    }

    #[test]
    fn plain_with_instructions_as_text_includes_instructions() {
        const INCLUDES_MSG: &str = "as_text must include instructions";
        const EXCLUDES_MSG: &str = "as_display_text must exclude instructions";
        let output = ToolOutput::Plain(TextOutput {
            text: "fn main()".into(),
            instructions: Some(vec![InstructionBlock {
                path: "AGENTS.md".into(),
                content: "do stuff".into(),
            }]),
            state: None,
        });
        let text = output.as_text();
        assert!(text.contains("fn main()"), "{INCLUDES_MSG}");
        assert!(
            text.contains("Instructions from: AGENTS.md"),
            "{INCLUDES_MSG}"
        );
        assert!(text.contains("do stuff"), "{INCLUDES_MSG}");

        let display = output.as_display_text();
        assert!(display.contains("fn main()"), "{EXCLUDES_MSG}");
        assert!(!display.contains("Instructions from:"), "{EXCLUDES_MSG}");
    }

    const STREAM_PRESENTATIONS: [u64; 3] = [1, 2, 3];
    const STILL_PENDING: &str = "an empty stream must not resolve `next()`";
    const NO_LATE_EVENTS: &str = "events queued after the marker must stay invisible";

    fn stamp(presentation: u64) -> ActorWorkIdentity {
        ActorWorkIdentity::new(
            AgentId::generate(),
            ActorWorkKind::Control {
                operation_id: presentation,
            },
            presentation,
        )
    }

    fn drain(events: &mut SessionEvents) -> Vec<Option<u64>> {
        smol::block_on(async {
            let mut seen = Vec::new();
            while let Some(envelope) = events.next().await {
                seen.push(envelope.identity.map(|identity| identity.presentation_id));
            }
            seen
        })
    }

    /// The ordering the whole design rests on: the marker rides the same FIFO
    /// as the events, so nothing queued before it is lost. The first `next()`
    /// is polled on an empty queue and then dropped, the way a `select!` arm
    /// in the SDK pump does, and it must not swallow what lands afterwards.
    #[test]
    fn queued_events_arrive_in_order_before_the_close() {
        use futures_lite::future::poll_once;
        use std::pin::pin;

        let (guard, mut events) = event_stream();
        smol::block_on(async {
            let mut pending = pin!(events.next());
            assert!(
                poll_once(pending.as_mut()).await.is_none(),
                "{STILL_PENDING}"
            );
            for presentation in STREAM_PRESENTATIONS {
                guard
                    .sender()
                    .with_identity_of(Some(stamp(presentation)))
                    .send(AgentEvent::Nudge)
                    .unwrap();
            }
        });
        drop(guard);
        assert_eq!(
            drain(&mut events),
            STREAM_PRESENTATIONS.map(Some),
            "the stream preserves the identity each event was stamped with"
        );
    }

    /// The marker is a point of no return, even for a reader that has not
    /// polled yet. A Lua tool context parks a sender on an idle VM forever, so
    /// its late send has to look fine to it and stay invisible to the reader.
    #[test]
    fn events_sent_after_the_close_are_never_observed() {
        let (guard, mut events) = event_stream();
        let retained = guard
            .sender()
            .with_identity_of(Some(stamp(STREAM_PRESENTATIONS[0])));
        retained.send(AgentEvent::Nudge).unwrap();
        drop(guard);
        retained.send(AgentEvent::Nudge).unwrap();
        assert_eq!(
            drain(&mut events),
            [Some(STREAM_PRESENTATIONS[0])],
            "{NO_LATE_EVENTS}"
        );
        assert!(smol::block_on(events.next()).is_none(), "{NO_LATE_EVENTS}");
    }

    /// A derived sender is just another clone: it stamps its own work identity
    /// on the same FIFO, and dropping it neither ends nor extends the stream.
    #[test]
    fn with_identity_of_restamps_without_forking_the_stream() {
        let (guard, mut events) = event_stream();
        let original = guard
            .sender()
            .with_identity_of(Some(stamp(STREAM_PRESENTATIONS[0])));
        let derived = original.with_identity_of(Some(stamp(STREAM_PRESENTATIONS[1])));
        derived.send(AgentEvent::Nudge).unwrap();
        drop(derived);
        original.send(AgentEvent::Nudge).unwrap();
        drop(guard);
        assert_eq!(
            drain(&mut events),
            [Some(STREAM_PRESENTATIONS[1]), Some(STREAM_PRESENTATIONS[0])],
            "{NO_LATE_EVENTS}"
        );
    }

    /// A consumer that exits first (SDK stdout closed, ACP client gone) leaves
    /// the guard sending the marker into a dead channel, often while unwinding.
    #[test]
    fn dropping_the_guard_after_the_reader_is_harmless() {
        let (guard, events) = event_stream();
        let retained = guard
            .sender()
            .with_identity_of(Some(stamp(STREAM_PRESENTATIONS[0])));
        drop(events);
        drop(guard);
        assert!(matches!(
            retained.send(AgentEvent::Nudge),
            Err(AgentError::Channel)
        ));
    }

    const FIRST_COST: f64 = 0.5;
    const SECOND_COST: f64 = 0.25;
    const FIRST_INPUT: u32 = 10;
    const SECOND_INPUT: u32 = 5;

    fn usage(input: u32) -> TokenUsage {
        TokenUsage {
            input,
            ..Default::default()
        }
    }

    #[test_case::test_case(Some(FIRST_COST), Some(SECOND_COST), Some(FIRST_COST + SECOND_COST) ; "priced_rounds_add_up")]
    #[test_case::test_case(None, None, None ; "unpriced_rounds_stay_unpriced")]
    fn ledger_folds_usage_and_cost_across_adds(
        first: Option<f64>,
        second: Option<f64>,
        expected: Option<f64>,
    ) {
        let ledger = RunLedger::default();
        ledger.add(usage(FIRST_INPUT), first, first);
        ledger.add(usage(SECOND_INPUT), second, second);

        let totals = ledger.totals();
        assert_eq!(totals.usage.input, FIRST_INPUT + SECOND_INPUT);
        assert_eq!(totals.cost, expected);
        assert_eq!(totals.list_cost, expected);
    }
}
