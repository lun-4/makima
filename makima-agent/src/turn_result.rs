use makima_domain::add_cost;
use makima_providers::TokenUsage;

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

/// How a turn ended.
#[derive(Debug, Clone, PartialEq)]
pub enum TurnEnd {
    Completed(DoneReason),
    Cancelled,
    /// Carries the failure's user-facing message.
    Failed(String),
}

/// How a turn ended, as the headless frontends report it.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnResult {
    pub num_turns: u32,
    pub usage: TokenUsage,
    pub end: TurnEnd,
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
        Self {
            num_turns: outcome.num_turns(),
            usage: outcome.usage(),
            end: match outcome {
                TurnOutcome::Completed { reason, .. } => TurnEnd::Completed(*reason),
                TurnOutcome::Failed { failure, .. } => {
                    TurnEnd::Failed(failure.user_message.clone())
                }
                TurnOutcome::Cancelled { .. } => TurnEnd::Cancelled,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_providers::{Message, ModelId, TokenUsage};
    use test_case::test_case;

    use super::{TurnEnd, TurnResult, add_event_cost};
    use crate::actor::CompactionStatus;
    use crate::{
        AgentEvent, AgentId, DoneReason, TurnCancellationReason, TurnCompleteEvent, TurnFailure,
        TurnFailureKind, TurnId, TurnOutcome,
    };

    const COST: f64 = 0.25;
    const FAILURE: &str = "provider is down";
    const NUM_TURNS: u32 = 3;

    fn usage() -> TokenUsage {
        TokenUsage {
            input: 7,
            ..Default::default()
        }
    }

    fn compaction(reported: bool) -> AgentEvent {
        AgentEvent::CompactionDone {
            status: CompactionStatus::Completed,
            context_size: None,
            summary: None,
            error: None,
            cost: Some(COST),
            reported,
        }
    }

    fn response() -> AgentEvent {
        AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
            message: Message::user(String::new()),
            usage: usage(),
            model: ModelId::new("test", "model"),
            cost: Some(COST),
            context_size: None,
            context_window: 0,
        }))
    }

    #[test_case(response(), Some(COST) ; "response_cost_counts")]
    #[test_case(compaction(false), Some(COST) ; "unreported_compaction_cost_counts")]
    #[test_case(compaction(true), None ; "reported_compaction_cost_is_left_to_its_result")]
    fn add_event_cost_charges_each_cost_once(event: AgentEvent, expected: Option<f64>) {
        let mut total = None;
        add_event_cost(&mut total, &event);
        assert_eq!(total, expected);
    }

    fn failure() -> TurnFailure {
        TurnFailure {
            kind: TurnFailureKind::Provider,
            diagnostic: String::new(),
            user_message: FAILURE.into(),
            retryable: false,
        }
    }

    #[test_case(
        TurnOutcome::completed(AgentId::generate(), TurnId::generate(), usage(), NUM_TURNS, DoneReason::MaxTurns),
        TurnEnd::Completed(DoneReason::MaxTurns) ; "completed")]
    #[test_case(
        TurnOutcome::cancelled(AgentId::generate(), TurnId::generate(), usage(), NUM_TURNS, TurnCancellationReason::User),
        TurnEnd::Cancelled ; "cancelled")]
    #[test_case(
        TurnOutcome::failed(AgentId::generate(), TurnId::generate(), usage(), NUM_TURNS, failure()),
        TurnEnd::Failed(FAILURE.into()) ; "failed")]
    fn outcome_reduces_to_its_end(outcome: TurnOutcome, end: TurnEnd) {
        assert_eq!(
            TurnResult::from(&outcome),
            TurnResult {
                num_turns: NUM_TURNS,
                usage: usage(),
                end,
            }
        );
    }
}
