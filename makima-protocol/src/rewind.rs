//! Taking an agent's conversation back to an earlier prompt.

use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewindParams {
    pub session_id: String,
    pub agent: AgentId,
}

/// The agent starts nothing while the offer is open. It ends with a commit, a
/// cancel, the next offer to the same client, or the subscription.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewindOffer {
    pub rewind: u64,
    /// Oldest first.
    pub targets: Vec<RewindTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RewindTarget {
    Prompt {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        /// An earlier rewind took it out of the context.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        cut_off: bool,
    },
    /// The session whose plan this one implements.
    PlanningSession,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewindCommit {
    pub session_id: String,
    pub rewind: u64,
    /// Index into the offered targets.
    pub target: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RewindResult {
    /// The journal has the shorter history already.
    Forked { draft: String },
    /// Nothing changed: the client goes to that session instead.
    PlanningSession { session: MakimaId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewindCancel {
    pub session_id: String,
    pub rewind: u64,
}
