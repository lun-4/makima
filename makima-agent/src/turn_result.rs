use makima_providers::{TokenUsage, add_cost};

use crate::{AgentEvent, DoneReason, Envelope, TurnOutcome};

/// Adds what {event} charged to {total}: each response's cost and each
/// compaction's own, which no response event carries. A compaction whose
/// `/compact` result reports its cost is left to that result.
pub fn add_event_cost(total: &mut Option<f64>, event: &AgentEvent) {
    match event {
        AgentEvent::TurnComplete(turn) => add_cost(total, turn.cost),
        AgentEvent::CompactionDone {
            cost,
            reported: false,
            ..
        } => add_cost(total, *cost),
        _ => {}
    }
}

/// How a turn ended, as the headless frontends report it.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnResult {
    pub num_turns: u32,
    pub usage: TokenUsage,
    /// Set when the turn completed.
    pub stop_reason: Option<DoneReason>,
    pub is_error: bool,
    /// The failure's message, when the turn failed.
    pub failure: Option<String>,
}

impl TurnResult {
    /// The result {envelope} carries for the root's turn, if it carries one.
    pub fn of_root(envelope: &Envelope) -> Option<Self> {
        match &envelope.event {
            AgentEvent::TurnOutcome(outcome) if envelope.subagent.is_none() => {
                Some(Self::from(outcome))
            }
            _ => None,
        }
    }
}

impl From<&TurnOutcome> for TurnResult {
    fn from(outcome: &TurnOutcome) -> Self {
        let (stop_reason, failure) = match outcome {
            TurnOutcome::Completed { reason, .. } => (Some(*reason), None),
            TurnOutcome::Failed { failure, .. } => (None, Some(failure.user_message.clone())),
            TurnOutcome::Cancelled { .. } => (None, None),
        };
        Self {
            num_turns: outcome.num_turns(),
            usage: outcome.usage(),
            is_error: stop_reason.is_none(),
            stop_reason,
            failure,
        }
    }
}
