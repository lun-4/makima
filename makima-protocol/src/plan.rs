//! An agent's plan: what a client keeps with it, and how the user approves it.

use makima_domain::id::{AgentId, MakimaId};
use makima_domain::{ModelId, ModelSelectionPatch};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanParams {
    pub session_id: String,
    pub agent: AgentId,
    /// Refuses the change when the agent works on another plan.
    pub path: String,
    pub change: PlanChange,
}

/// The user wants to edit an agent's plan. The worker knows which file that
/// is, and answers with an [`OpenEditor`](crate::ui::OpenEditor) request of
/// its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEditParams {
    pub session_id: String,
    pub agent: AgentId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PlanChange {
    /// The agent works on the plan again, so it is not ready any more.
    Reopened,
    /// What the implementation is going to run with.
    Staged {
        selection: ModelSelectionPatch,
        /// The user picked the model, also when `selection` names none because
        /// it is the current one.
        model_picked: bool,
    },
}

/// Asks for the plan that an agent works on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanReadParams {
    pub session_id: String,
    pub agent: AgentId,
    /// The user submits the plan with it. Unless it is empty, it is marked as
    /// ready for review before the answer.
    #[serde(default)]
    pub submits: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanContent {
    pub path: String,
    pub content: String,
}

/// The user approves the plan that an agent works on. An edit that still runs
/// is waited for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApproveParams {
    pub session_id: String,
    /// The client picks it, to tell its approvals apart.
    pub approval: u64,
    pub agent: AgentId,
    /// On the root, the implementation gets a session of its own.
    pub clear_context: bool,
    pub selection: ModelSelectionPatch,
    /// The user picked the model, also when `selection` names none because it
    /// is the current one.
    pub model_picked: bool,
    /// Tells the agent to spread the work over subagents.
    pub parallel: bool,
}

/// The approval still gets its answer, which tells whether this came in time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApproveCancel {
    pub session_id: String,
    pub approval: u64,
}

/// What an approval came to. A failed one answers with an error instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Approved {
    /// The agent implements the plan. Everything its turn does comes after
    /// this, and the client draws the plan and the prompt itself.
    Implementing(Implementation),
    /// The implementation waits in a new session, with `draft` as its prompt.
    Linked { session: MakimaId, draft: String },
    /// Nothing changed.
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Implementation {
    /// The presentation that the turn runs as.
    pub run: u64,
    pub path: String,
    pub content: String,
    pub prompt: String,
    pub model: ModelId,
}
