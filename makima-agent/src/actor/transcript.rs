use makima_domain::LockExt;
use std::collections::HashMap;
use std::sync::Arc;

use makima_providers::{ContentBlock, Message};

use super::{ActorError, ActorStatus, AgentActorHandle};
use crate::{HistorySnapshot, TurnId};

const MAX_MESSAGES: usize = 1000;
const MIN_BYTES: usize = 2;
const MAX_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct TranscriptRequest {
    pub through_turn: Option<TurnId>,
    pub last_messages: usize,
    /// Compact JSON byte budget, from 2 (the empty array) through 1 MiB.
    pub max_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct TranscriptSnapshot {
    pub messages: serde_json::Value,
    pub through_turn: Option<TurnId>,
    pub epoch: u64,
    pub total_messages: usize,
    pub omitted_messages: usize,
    /// Omitted indivisible tool-call/response groups, not individual calls.
    pub omitted_tool_groups: usize,
    /// Whether the committed history contains a compaction summary.
    pub compacted: bool,
    pub bytes: usize,
    pub truncated: bool,
}

impl TranscriptRequest {
    fn validate(&self) -> Result<(), ActorError> {
        if !(1..=MAX_MESSAGES).contains(&self.last_messages)
            || !(MIN_BYTES..=MAX_BYTES).contains(&self.max_bytes)
        {
            return Err(ActorError::InvalidTranscriptCaps);
        }
        Ok(())
    }
}

pub(crate) fn transcript_snapshot(
    history: &HistorySnapshot,
    request: &TranscriptRequest,
) -> Result<TranscriptSnapshot, ActorError> {
    request.validate()?;
    if let Some(turn_id) = request.through_turn {
        return Err(ActorError::UnavailableTurnHistory(turn_id));
    }
    bounded_snapshot(
        &history.messages,
        None,
        history.epoch,
        history.compacted,
        request,
    )
}

impl AgentActorHandle {
    pub(crate) fn committed_history_snapshot(&self) -> crate::HistorySnapshot {
        (*self.inner.history.load_full()).clone()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn committed_history(&self) -> std::sync::Arc<Vec<Message>> {
        std::sync::Arc::clone(&self.inner.history.load().messages)
    }

    /// The whole history, uncapped. `live` reads the running turn's view;
    /// otherwise a running turn's messages are left out, so only what was
    /// committed before it started remains.
    pub fn full_history(&self, live: bool) -> Vec<Message> {
        self.history_view(live).messages.as_ref().clone()
    }

    /// [`Self::full_history`] with the conversation it belongs to.
    pub fn history_view(&self, live: bool) -> HistorySnapshot {
        let state = self.inner.state.lock_unpoisoned();
        let history = match (live, state.status, &state.turn_base) {
            (false, ActorStatus::Running(_), Some(base)) => Arc::clone(base),
            _ => self.inner.history.load_full(),
        };
        HistorySnapshot::clone(&history)
    }

    pub fn transcript(&self, request: TranscriptRequest) -> Result<TranscriptSnapshot, ActorError> {
        request.validate()?;
        let (history, through_turn, end) = {
            // Settlement takes outcomes before state, then coverage. Keep that order
            // so a boundary and its history are captured in the same observation.
            let _outcomes = self.inner.outcomes.lock_unpoisoned();
            let state = self.inner.state.lock_unpoisoned();
            let history = self.inner.history.load_full();
            let through_turn = request
                .through_turn
                .or(state.latest_history_turn.map(|(id, _, _)| id));
            let end = if let Some(turn_id) = through_turn {
                let coverage = self.inner.coverage.lock_unpoisoned();
                let latest_boundary = state
                    .latest_history_turn
                    .filter(|(id, _, _)| *id == turn_id)
                    .map(|(_, epoch, end)| Some((epoch, end)));
                match coverage.get(&turn_id).or(latest_boundary.as_ref()) {
                    Some(&Some((epoch, end)))
                        if epoch == history.epoch && end <= history.messages.len() =>
                    {
                        end
                    }
                    Some(None) => return Err(ActorError::UnavailableTurnHistory(turn_id)),
                    Some(Some(_)) => return Err(ActorError::CompactedTurn(turn_id)),
                    None if self.inner.tickets.lock_unpoisoned().contains_key(&turn_id) => {
                        return Err(ActorError::PendingTurn(turn_id));
                    }
                    None => return Err(ActorError::UnknownTurn(turn_id)),
                }
            } else {
                0
            };
            (history, through_turn, end)
        };
        #[cfg(any(test, feature = "test-util"))]
        self.inner
            .checkpoints
            .hit(super::ActorCheckpoint::AfterTranscriptSnapshot);
        bounded_snapshot(
            &history.messages[..end],
            through_turn,
            history.epoch,
            history.compacted,
            &request,
        )
    }
}

fn bounded_snapshot(
    messages: &[Message],
    through_turn: Option<TurnId>,
    epoch: u64,
    compacted: bool,
    request: &TranscriptRequest,
) -> Result<TranscriptSnapshot, ActorError> {
    let end = messages.len();
    let mut blocked_until = vec![0; end + 1];
    let mut calls = HashMap::new();
    for (index, message) in messages.iter().enumerate() {
        for block in &message.content {
            match block {
                ContentBlock::ToolUse { id, .. } => {
                    calls.insert(id, index);
                }
                ContentBlock::ToolResult { tool_use_id, .. } => {
                    if let Some(&start) = calls.get(tool_use_id) {
                        if start < index {
                            blocked_until[start + 1] = blocked_until[start + 1].max(index + 1);
                        }
                    } else {
                        blocked_until[0] = blocked_until[0].max(index + 1);
                    }
                }
                _ => {}
            }
        }
    }
    let mut blocked_end = 0;
    let safe = blocked_until
        .into_iter()
        .enumerate()
        .map(|(index, until)| {
            blocked_end = blocked_end.max(until);
            index >= blocked_end
        })
        .collect::<Vec<_>>();
    let lower = end.saturating_sub(request.last_messages);
    let mut start = end;
    let mut bytes = MIN_BYTES;
    let mut encoded = Vec::new();
    for index in (lower..end).rev() {
        let json = serde_json::to_string(&messages[index])
            .map_err(|error| ActorError::TranscriptSerialization(error.to_string()))?;
        let added = json.len() + usize::from(!encoded.is_empty());
        if added > request.max_bytes - bytes {
            break;
        }
        bytes += added;
        encoded.push(json);
        start = index;
    }
    while !safe[start] {
        let removed = encoded.pop().expect("unsafe boundary has a message");
        bytes -= removed.len() + usize::from(!encoded.is_empty());
        start += 1;
    }
    let mut omitted_tool_groups = 0;
    let mut contains_tool = false;
    for (index, message) in messages[..start].iter().enumerate() {
        contains_tool |= message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolUse { .. } | ContentBlock::ToolResult { .. }
            )
        });
        if safe[index + 1] {
            omitted_tool_groups += usize::from(contains_tool);
            contains_tool = false;
        }
    }
    let values = encoded
        .into_iter()
        .rev()
        .map(|json| {
            serde_json::from_str(&json)
                .map_err(|error| ActorError::TranscriptSerialization(error.to_string()))
        })
        .collect::<Result<Vec<serde_json::Value>, _>>()?;
    Ok(TranscriptSnapshot {
        messages: serde_json::Value::Array(values),
        through_turn,
        epoch,
        total_messages: end,
        omitted_messages: start,
        omitted_tool_groups,
        compacted,
        bytes,
        truncated: start != 0,
    })
}

#[cfg(test)]
mod tests;
