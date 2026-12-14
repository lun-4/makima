use std::sync::Arc;

use super::AgentManagerHandle;
use crate::AgentId;
use crate::calls::{CallScope, MoveError, MovedBy};

impl AgentManagerHandle {
    /// Moves the call that started last to the background, and returns its id.
    /// {agent} narrows it to the calls of one agent.
    pub fn move_latest_call(&self, agent: Option<AgentId>) -> Result<String, MoveError> {
        let call = self
            .calls()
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
        let mut calls = self.calls();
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

    /// The calls of every agent, temporary ones included.
    fn calls(&self) -> Vec<(AgentId, Arc<CallScope>)> {
        let actors: Vec<_> = self
            .lock_graph()
            .nodes
            .values()
            .filter_map(|node| node.actor.clone())
            .collect();
        actors
            .into_iter()
            .flat_map(|actor| {
                let owner = actor.agent_id();
                actor.calls().into_iter().map(move |call| (owner, call))
            })
            .collect()
    }
}
