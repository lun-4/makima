use std::sync::Arc;

use makima_storage::session_state::StoredCall;

use super::AgentManagerHandle;
use crate::calls::{CallScope, MoveError, MovedBy};
use crate::{AgentActorHandle, AgentId};

impl AgentManagerHandle {
    /// Moves the call that started last to the background, and returns its id.
    /// {agent} narrows it to the calls of one agent.
    pub fn move_latest_call(&self, agent: Option<AgentId>) -> Result<String, MoveError> {
        let call = self
            .running_calls()
            .into_iter()
            .filter(|(owner, call)| agent.is_none_or(|agent| agent == *owner) && call.can_move())
            .map(|(_, call)| call)
            .max_by_key(|call| call.key())
            .ok_or(MoveError::NothingRunning)?;
        call.move_home(MovedBy::User)?;
        Ok(call.id().to_owned())
    }

    /// Stops the background call {id}, whose final result still arrives as a
    /// message. Agents can repeat an id, so {caller}'s own calls come first.
    pub fn stop_call(&self, caller: AgentId, id: &str) -> Result<(), String> {
        let mut calls = self.running_calls();
        calls.retain(|(_, call)| call.runs_in_background());
        calls.sort_by_key(|(owner, _)| *owner != caller);
        if let Some((_, call)) = calls.iter().find(|(_, call)| call.id() == id) {
            call.end();
            return Ok(());
        }
        let running: Vec<_> = calls.iter().map(|(_, call)| call.id()).collect();
        Err(if running.is_empty() {
            format!("no running background task {id}")
        } else {
            format!(
                "no running background task {id}; running: {}",
                running.join(", ")
            )
        })
    }

    /// Ends the output hooks that still filter what cancelled calls did, for who
    /// does not want to wait for them, nor for the Lua thread that they can hold.
    pub fn end_cancelled_calls(&self) {
        let calls = self.actors().into_iter().flat_map(|actor| actor.calls());
        calls
            .filter(|call| call.cancel().is_cancelled())
            .for_each(|call| call.end_now());
    }

    /// The background calls that did not end yet, in the order they started.
    pub fn background_calls(&self) -> Vec<StoredCall> {
        let mut calls = self.running_calls();
        calls.retain(|(_, call)| call.is_moved());
        calls.sort_by_key(|(_, call)| call.key());
        calls.iter().map(|(_, call)| call.stored()).collect()
    }

    /// Ends every background call, in the order they started, and saves them
    /// as interrupted.
    pub(super) fn interrupt_background_calls(&self) -> Vec<StoredCall> {
        let mut calls: Vec<_> = self
            .actors()
            .iter()
            .flat_map(AgentActorHandle::interrupt_calls)
            .collect();
        calls.sort_by_key(|call| call.key());
        calls.iter().map(|call| call.stored()).collect()
    }

    /// Whether a background call runs, or its result did not reach its agent.
    pub fn awaits_background_calls(&self) -> bool {
        self.actors()
            .iter()
            .any(|actor| actor.has_moved_calls() || actor.has_call_results())
    }

    /// The model's calls that did not answer yet, of every agent, temporary
    /// ones included. Each leads to the calls under it.
    pub fn running_calls(&self) -> Vec<(AgentId, Arc<CallScope>)> {
        self.actors()
            .into_iter()
            .flat_map(|actor| {
                let owner = actor.agent_id();
                actor.calls().into_iter().map(move |call| (owner, call))
            })
            .collect()
    }

    pub(super) fn actors(&self) -> Vec<AgentActorHandle> {
        self.lock_graph()
            .nodes
            .values()
            .filter_map(|node| node.actor.clone())
            .collect()
    }
}
