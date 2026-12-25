//! What the agents of a session do, as it happens, except for what they
//! [`ask`](crate::ask), which is a request. Messages, outcomes and tool
//! outputs travel in the JSON form the journal stores them in.

use makima_domain::calls::ChildCalls;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_domain::{ModelId, ModelSettings, Post};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::buffer::BufferSnapshot;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionEventParams {
    pub session_id: String,
    pub event: SessionEvent,
    /// Absent for what no admitted work produced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<Work>,
    /// Absent for the root agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<SubagentEntry>,
}

/// A subagent is described with its first event of a subscription, and again
/// when the description changed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubagentEntry {
    New(Box<Subagent>),
    Known(AgentId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Work {
    pub agent: AgentId,
    pub kind: WorkKind,
    /// Groups the events of one prompt.
    pub presentation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkKind {
    Turn { operation: u64, turn: TurnId },
    Control { operation: u64 },
    Compact { operation: u64 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Subagent {
    pub agent: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<AgentId>,
    /// The tool call that spawned it.
    pub tool_call: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<ModelSettings>,
}

/// Names a tool call in its events, with the calls around it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallRef {
    pub id: String,
    /// The call that made this one. Absent when no call did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// The outermost call, absent when it is this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
}

/// Who gets the result of a call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallAnswers {
    /// The turn that made the call, which waits for it.
    #[default]
    Turn,
    /// The agent, in a message of its own, because the call left its turn.
    Background,
    /// The tool that made the call.
    Parent,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolStarted {
    #[serde(flatten)]
    pub call: CallRef,
    pub tool: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<BufferSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_input: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    /// Absent for a tool that calls no others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildCalls>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolFinished {
    #[serde(flatten)]
    pub call: CallRef,
    pub tool: String,
    pub output: Value,
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_path: Option<String>,
    /// Absent for a call that never ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<ToolRun>,
    /// The host ended the call before its tool could answer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cut_short: bool,
    #[serde(default)]
    pub answers: CallAnswers,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolRun {
    pub input: Value,
    pub duration_us: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEvent {
    TextDelta {
        text: String,
    },
    ThinkingDelta {
        text: String,
    },
    ThinkingBlockEnd,
    ToolPending {
        #[serde(flatten)]
        call: CallRef,
        name: String,
    },
    ToolStart(ToolStarted),
    ToolExecutionStart {
        #[serde(flatten)]
        call: CallRef,
    },
    /// The one end of a call, whoever made it.
    ToolDone(ToolFinished),
    /// A running call moved off its turn.
    ToolMoved {
        #[serde(flatten)]
        call: CallRef,
        tool: String,
        summary: String,
    },
    TurnComplete {
        message: Value,
        usage: Value,
        model: ModelId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_size: Option<u32>,
        context_window: u32,
    },
    ToolResultsSubmitted {
        message: Value,
    },
    QueueItemConsumed {
        text: String,
        images: Vec<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_startup_notice: Option<usize>,
        already_displayed: bool,
    },
    /// `work` ended and the root's queue is empty. Not sent while a run that
    /// started since goes on, which settles in its turn.
    QueueSettled,
    ModelSwitched {
        model: ModelId,
        context_window: u32,
    },
    TurnOutcome {
        outcome: Value,
    },
    CompactionStarted {
        strategy: String,
        context_size: u32,
        context_window: u32,
    },
    CompactionDone {
        status: CompactionStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_size: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost: Option<f64>,
        reported: bool,
    },
    Retry {
        attempt: u32,
        message: String,
        delay_ms: u64,
    },
    ControlComplete {
        usage: Value,
    },
    ControlError {
        message: String,
    },
    Nudge,
    SubagentHistory {
        tool_call: String,
        history_epoch: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        conversation_id: Option<String>,
        messages: Vec<Value>,
    },
    SubagentClosed,
    /// A turn repeats an earlier request, or gave that up: the history ends
    /// after `last` for now, without that being saved. Absent when nothing is
    /// left of it.
    HistoryRewound {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<MakimaId>,
        context_size: u32,
    },
    Post(Post),
    /// The output is not what the tool drew any more, so the body goes.
    ToolBodyCleared {
        #[serde(flatten)]
        call: CallRef,
    },
    ToolSnapshot {
        #[serde(flatten)]
        call: CallRef,
        snapshot: BufferSnapshot,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        theme: Option<u64>,
    },
    ToolHeaderSnapshot {
        #[serde(flatten)]
        call: CallRef,
        snapshot: BufferSnapshot,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        theme: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
    },
    /// A running call shows a buffer from now on, which later
    /// [`ToolBufUpdate`](crate::tool::ToolBufUpdate)s change.
    LiveToolBuf {
        #[serde(flatten)]
        call: CallRef,
        buffer: BufferSnapshot,
    },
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
    StreamClosed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionStatus {
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RootNewsParams {
    pub session_id: String,
    pub news: RootNews,
}

/// What the root agent did outside its event stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RootNews {
    /// The result of a child reached it in turn `turn`.
    Delivered {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        result: Value,
        turn: TurnId,
    },
}
