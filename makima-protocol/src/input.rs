//! How the agents of a session stand towards new input, and what a client does
//! about it besides prompting.

use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::queue::QueueEntry;
use crate::queue::QueueRemoveResult;
use crate::rpc::RequestId;

/// Sent for each agent after a subscription, then whenever it changed, before
/// the event or answer that goes with the change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputState {
    pub session_id: String,
    pub agent: AgentId,
    pub lifecycle: AgentLifecycle,
    /// The activation that takes work now. Absent when none does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<Incarnation>,
    pub status: TurnStatus,
    /// Queued user input waits until the user sends more, or cancels.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub held: bool,
    /// A compaction runs or waits, and goes before new input.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compaction_pending: bool,
    /// The last presentation the agent gave out.
    pub presentation: u64,
    /// In the order they run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queue: Vec<QueueEntry>,
    /// How many tool calls run in the background.
    #[serde(default)]
    pub background_calls: usize,
    /// Only in the first state after a subscription: the agent had begun an
    /// answer that has no record yet, and the client gets only the rest of it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub missed_text: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Idle,
    Running,
    Compacting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentLifecycle {
    Reserved,
    /// Takes input once it was woken.
    Dormant,
    Live,
    Closing,
    Closed,
    Retired,
    /// Nothing more comes about this agent.
    Removed,
}

impl AgentLifecycle {
    /// Whether the agent takes no input any more.
    pub fn is_over(self) -> bool {
        match self {
            Self::Reserved | Self::Dormant | Self::Live => false,
            Self::Closing | Self::Closed | Self::Retired | Self::Removed => true,
        }
    }
}

/// One activation of an agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incarnation {
    pub generation: u64,
    pub reservation: u64,
}

/// What became of the prompt in `request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admitted {
    pub session_id: String,
    pub request: RequestId,
    pub agent: AgentId,
    pub outcome: AdmissionOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionOutcome {
    Admitted(Admission),
    /// Why not, for the user.
    Refused(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admission {
    /// The events of the turn that took the prompt carry it.
    pub presentation: u64,
    /// The client shows a run from now on. Never for a client that did not say
    /// what it showed last.
    pub starting: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cancelled {
    pub session_id: String,
    pub agent: AgentId,
    pub outcome: CancelOutcome,
    /// Messages of the user that ended with it and whose sender is not there any
    /// more, for whoever cancelled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dropped: Vec<QueueRemoveResult>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelOutcome {
    /// Events up to this presentation belong to cancelled work, also those
    /// that still arrive.
    Fence(u64),
    Refused(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactParams {
    pub session_id: String,
    pub agent: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<Incarnation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundParams {
    pub session_id: String,
    /// Absent for the call that started last, whoever made it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundResult {
    /// Tool call id.
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeParams {
    pub session_id: String,
    pub agent: AgentId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellParams {
    pub session_id: String,
    pub agent: AgentId,
    /// The client picks it, to tell its commands apart.
    pub id: String,
    pub command: String,
    /// The agent reads the output with the next prompt.
    pub visible: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellCancel {
    pub session_id: String,
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellNewsParams {
    pub session_id: String,
    pub id: String,
    pub news: ShellNews,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ShellNews {
    /// All of the output so far.
    Output {
        content: String,
    },
    Done {
        output: String,
        is_error: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DraftParams {
    pub session_id: String,
    /// Which draft this is. Every client makes one up for its own.
    pub id: MakimaId,
    /// Whose chat it was typed in. Absent for the main one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<String>,
    /// Handed back as they are when the session opens again. Absent for those that were given to
    /// `id` last, and never the ones of another draft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub images: Option<Vec<Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TitleParams {
    pub session_id: String,
    pub title: String,
}
