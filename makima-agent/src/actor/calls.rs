//! The tool calls an agent runs. The actor of the agent that made a call holds
//! it from its start until it answers its turn or, once moved to the
//! background, until its result waits in the agent's delivery queue.

use std::sync::Arc;

use makima_domain::LockExt;
use makima_domain::id::{MakimaId, TurnId};

use super::{ActorInner, ActorLifecycle, AgentActorHandle, delivery};
use crate::calls::CallScope;
use crate::manager::WorkReservation;

pub(crate) struct AgentCall {
    pub(super) scope: Arc<CallScope>,
    /// Shares the work of the turn that made the call, so the agent stays
    /// active while the call runs and the limits cannot refuse its result.
    work: Vec<WorkReservation>,
}

/// A call its agent holds. Dropping it makes the agent forget the call.
pub(crate) struct RegisteredCall {
    inner: Arc<ActorInner>,
    key: MakimaId,
}

impl RegisteredCall {
    /// Queues the result of a moved call for its agent. A closed agent holds
    /// no calls, so the result of one it made is discarded.
    pub(crate) fn settle(self, text: String) {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return;
        }
        if let Some(index) = state
            .calls
            .iter()
            .position(|call| call.scope.key() == self.key)
        {
            let call = state.calls.remove(index);
            delivery::queue_call_result(&self.inner, &mut state, self.key, text, call.work);
        }
    }
}

impl Drop for RegisteredCall {
    fn drop(&mut self) {
        self.inner
            .state
            .lock_unpoisoned()
            .calls
            .retain(|call| call.scope.key() != self.key);
    }
}

impl AgentActorHandle {
    pub(crate) fn register_call(&self, turn: TurnId, scope: Arc<CallScope>) -> RegisteredCall {
        let key = scope.key();
        let mut state = self.inner.state.lock_unpoisoned();
        let work = state.turn_work.get(&turn).cloned().unwrap_or_default();
        state.calls.push(AgentCall { scope, work });
        RegisteredCall {
            inner: Arc::clone(&self.inner),
            key,
        }
    }

    pub(crate) fn calls(&self) -> Vec<Arc<CallScope>> {
        self.inner
            .state
            .lock_unpoisoned()
            .calls
            .iter()
            .map(|call| Arc::clone(&call.scope))
            .collect()
    }
}

#[cfg(test)]
mod tests;
