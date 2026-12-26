//! Messages and compactions waiting for the running turn.

use std::borrow::Cow;

use makima_domain::id::{AgentId, TurnId};
use serde::{Deserialize, Serialize};

use crate::acp::ContentBlock;

pub const COMPACTION: &str = "/compact";
pub const GOES_IN_NEXT_STEP: &str = "Goes in at the next step";
pub const GOES_IN_AFTER_TURN: &str = "Goes in after this turn";
/// Messages stay behind after a turn that failed.
pub const GOES_IN_WITH_NEXT_MESSAGE: &str = "Goes in with your next message";
/// Of an entry that was to be removed.
pub const RAN_ALREADY: &str = "Too late: the agent has this already";
/// Instead of taking a message back into a field that has text.
pub const FIELD_IN_USE: &str = "Send or clear what you are writing first";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueListParams {
    pub session_id: String,
    pub agent: AgentId,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueList {
    pub entries: Vec<QueueEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueEntry {
    pub id: QueueEntryId,
    #[serde(flatten)]
    pub kind: QueueEntryKind,
    /// Absent when no turn runs, and from an older worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goes_in: Option<GoesIn>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoesIn {
    /// The running turn takes it before its next model request.
    NextStep,
    /// A turn of its own, or a compaction, after the running one.
    AfterTurn,
}

impl QueueEntry {
    /// Whether a client lists it as waiting. The client that sent the others drew them already.
    pub fn is_listed(&self) -> bool {
        match self.kind {
            QueueEntryKind::Message {
                already_displayed, ..
            } => !already_displayed,
            QueueEntryKind::Compact { .. } => true,
        }
    }

    pub fn label(&self) -> Cow<'_, str> {
        match &self.kind {
            QueueEntryKind::Message { text, .. } => text.into(),
            QueueEntryKind::Compact { instructions: None } => COMPACTION.into(),
            QueueEntryKind::Compact {
                instructions: Some(extra),
            } => format!("{COMPACTION} {extra}").into(),
        }
    }

    /// Tells the user when it goes in, as far as the worker says so. `held` is that of its agent.
    pub fn waits(&self, held: bool) -> Option<&'static str> {
        match self.goes_in {
            Some(GoesIn::NextStep) => Some(GOES_IN_NEXT_STEP),
            _ if held => Some(GOES_IN_WITH_NEXT_MESSAGE),
            Some(GoesIn::AfterTurn) => Some(GOES_IN_AFTER_TURN),
            None => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueEntryId {
    Submission(u64),
    Operation(u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum QueueEntryKind {
    Message {
        turn_id: TurnId,
        text: String,
        /// The client that sent it drew it already.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        already_displayed: bool,
        /// How many it has. They come along when it is removed.
        #[serde(default, skip_serializing_if = "is_zero")]
        images: usize,
        /// Another agent or a plugin sent it, so it is nothing for the input.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        by_others: bool,
    },
    Compact {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueRemoveParams {
    pub session_id: String,
    pub agent: AgentId,
    pub id: QueueEntryId,
}

/// The removed entry, for a client that puts its text back in the input.
/// Absent when the entry already ran.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueRemoveResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed: Option<QueueEntry>,
    /// Those of the removed message.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ContentBlock>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    fn message(more: serde_json::Value) -> QueueEntry {
        let mut entry = json!({
            "id": { "submission": 1 },
            "type": "message",
            "turn_id": TurnId::generate(),
            "text": "hi",
        });
        let more = more.as_object().unwrap().clone();
        entry.as_object_mut().unwrap().extend(more);
        serde_json::from_value(entry).unwrap()
    }

    #[test_case(json!({}), false, None ; "older_worker")]
    #[test_case(json!({ "goes_in": "next_step" }), true, Some(GOES_IN_NEXT_STEP) ; "next_step")]
    #[test_case(json!({ "goes_in": "after_turn" }), false, Some(GOES_IN_AFTER_TURN) ; "after_turn")]
    #[test_case(json!({ "goes_in": "after_turn" }), true, Some(GOES_IN_WITH_NEXT_MESSAGE) ; "held_behind_a_turn")]
    #[test_case(json!({}), true, Some(GOES_IN_WITH_NEXT_MESSAGE) ; "held")]
    fn an_entry_says_when_it_goes_in(
        entry: serde_json::Value,
        held: bool,
        words: Option<&'static str>,
    ) {
        assert_eq!(message(entry).waits(held), words);
    }

    #[test]
    fn what_a_client_drew_already_is_not_listed() {
        assert!(message(json!({})).is_listed());
        assert!(!message(json!({ "already_displayed": true })).is_listed());
    }
}
