use std::sync::Arc;

use event_listener::EventListener;
use makima_storage::session_state::StoredCall;

use super::AgentManagerHandle;
use crate::calls::{CallScope, MoveError, MovedBy, ToolGate, ToolHold};
use crate::{AgentActorHandle, AgentId};

const ROOT_TURN: &str = "the turn";
const SUBAGENT_TURN: &str = "a subagent";
const CANCELLED_CALL: &str = "a cancelled call";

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

    pub(crate) fn tool_gate(&self) -> &Arc<ToolGate> {
        &self.0.tool_gate
    }

    /// Notified when [`Self::hold_tools`] may find something else.
    pub fn tools_changed(&self) -> EventListener {
        self.tool_gate().changed()
    }

    /// Stops new tool calls of every agent, once none is under way and no tool
    /// of a cancelled call still runs. A call in the background is under way
    /// until its agent has the result. Otherwise says what is.
    pub fn hold_tools(&self) -> Result<ToolHold, Vec<String>> {
        let gate = self.tool_gate();
        // Before the hold too: letting go of it wakes everybody who listens to `tools_changed`, so
        // that whoever tries again on that would do nothing else.
        if !self.tool_completions_finished(None) {
            return Err(gate.under_way());
        }
        let hold = gate.try_hold().ok_or_else(|| gate.under_way())?;
        // A call may have come and gone between the two.
        match self.tool_completions_finished(None) {
            true => Ok(hold),
            false => Err(Vec::new()),
        }
    }

    /// What runs in any agent, for the user: the calls under way, those in the
    /// background included, and the turns. Input that is held for the user
    /// does not run.
    pub fn unfinished(&self) -> Vec<String> {
        let mut running = self.tool_gate().under_way();
        let root = self.root_id().ok();
        let turns = self
            .actors()
            .into_iter()
            .filter(|actor| !actor.is_settled());
        running.extend(turns.map(|actor| {
            let is_root = Some(actor.agent_id()) == root;
            if is_root { ROOT_TURN } else { SUBAGENT_TURN }.to_owned()
        }));
        if running.is_empty() && !self.tool_completions_finished(None) {
            running.push(CANCELLED_CALL.to_owned());
        }
        running
    }

    /// Ends the output hooks that still filter what cancelled calls did, for who
    /// does not want to wait for them, nor for the Lua thread that they can hold.
    pub fn end_cancelled_calls(&self) {
        let calls = self.actors().into_iter().flat_map(|actor| actor.calls());
        calls
            .filter(|call| call.cancel().is_cancelled())
            .for_each(|call| call.end_now());
    }

    /// Ends every background call as a user who stops each. Their agents hear of
    /// it.
    pub fn stop_background_calls(&self) {
        let calls = self.running_calls().into_iter().map(|(_, call)| call);
        calls
            .filter(|call| call.runs_in_background())
            .for_each(|call| call.end());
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
