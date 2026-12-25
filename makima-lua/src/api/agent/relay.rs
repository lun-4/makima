use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, Weak};

use makima_agent::{AgentEvent, CallFeed, Envelope, EventSender, SubagentInfo};
use makima_domain::add_cost;
use makima_providers::TokenUsage;

use super::LuaActorState;

pub(super) async fn relay_session_events_scoped(
    sub_rx: flume::Receiver<Envelope>,
    parent_tx: EventSender,
    subagent_info: Arc<OnceLock<SubagentInfo>>,
    spawned_by: Option<Arc<CallFeed>>,
    silent: bool,
    state: Option<Weak<LuaActorState>>,
) {
    let mut cost = None;
    let mut usage = TokenUsage::default();
    let show_usage = |usage: String| {
        if let Some(call) = &spawned_by {
            call.count_usage(usage);
        }
    };
    let mut in_background = HashSet::new();
    while let Ok(mut envelope) = sub_rx.recv_async().await {
        if let AgentEvent::ToolMoved { call, .. } = &envelope.event {
            in_background.insert(call.id.clone());
        }
        // Closing an agent cancels its background calls, so their end comes
        // after the agent is gone, and that of the calls under them. It also
        // leaves its prompts without anyone who waits for the answer.
        let outlives_agent = matches!(envelope.event, AgentEvent::PermissionWithdrawn { .. })
            || envelope
                .event
                .call()
                .is_some_and(|call| in_background.contains(&call.root));
        if silent
            || !outlives_agent
                && state.as_ref().is_some_and(|state| {
                    state
                        .upgrade()
                        .is_none_or(|state| state.detached.load(Ordering::Acquire))
                })
        {
            continue;
        }
        match &envelope.event {
            AgentEvent::TurnComplete(turn) => {
                add_cost(&mut cost, turn.cost);
                usage = turn.usage;
                show_usage(usage.format_sum_cost(cost));
            }
            // A compaction's spend reaches no `TurnComplete`.
            AgentEvent::CompactionDone {
                cost: Some(compaction),
                ..
            } => {
                add_cost(&mut cost, Some(*compaction));
                show_usage(usage.format_sum_cost(cost));
            }
            AgentEvent::SubagentHistory { .. } if envelope.subagent.is_none() => continue,
            _ => {}
        }
        if envelope.subagent.is_none() {
            envelope.subagent = subagent_info.get().cloned();
        }
        let _ = parent_tx.send_envelope(envelope);
    }
}
