//! The tool calls an agent runs. The actor of the agent that made a call holds
//! it from its start until it answers its turn or, once moved to the
//! background, until its result waits in the agent's delivery queue.

use std::sync::Arc;

use makima_domain::LockExt;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_storage::session_state::{
    StateChange, StoredCall, StoredCallOp, StoredCallResult, StoredCallStatus,
};

use super::{ActorInner, ActorLifecycle, ActorState, AgentActorHandle, delivery};
use crate::agent::RESTART_TOOL_INTERRUPTION;
use crate::calls::CallScope;
use crate::journal::{JournalChange, take_history_changes, with_history_changes};
use crate::manager::WorkReservation;

pub(crate) struct AgentCall {
    pub(super) scope: Arc<CallScope>,
    /// Shares the work of the turn that made the call, so the agent stays
    /// active while the call runs and the limits cannot refuse its result.
    work: Vec<WorkReservation>,
    /// The model was told that the call moved, so its result can follow.
    pub(super) receipted: bool,
    /// What a moved call returned before its receipt was saved.
    result: Option<StoredCallResult>,
}

pub(crate) fn change(agent: AgentId, call: MakimaId, op: StoredCallOp) -> JournalChange {
    JournalChange {
        agent: Some(agent),
        generation: 0,
        change: StateChange::BackgroundCall { id: call, op },
    }
}

pub(super) fn status_label(status: StoredCallStatus) -> &'static str {
    match status {
        StoredCallStatus::Finished => "finished",
        StoredCallStatus::Failed => "failed",
        StoredCallStatus::Lost => "was lost",
        StoredCallStatus::Interrupted => "was interrupted",
    }
}

/// The message that gives an agent the {result} of its background {call}.
pub(super) fn result_text(call: &StoredCall, result: &StoredCallResult) -> String {
    let StoredCall {
        tool_use_id,
        tool,
        summary,
    } = call;
    let text = &result.text;
    let status = status_label(result.status);
    match result.status {
        StoredCallStatus::Finished | StoredCallStatus::Failed => {
            format!("[background] {tool} {status} (call {tool_use_id}, {summary}):\n{text}")
        }
        StoredCallStatus::Lost => format!(
            "[background] {tool} (call {tool_use_id}, {summary}) {status} before it could report a result:\n{text}"
        ),
        StoredCallStatus::Interrupted => format!(
            "[background] {tool} {status} (call {tool_use_id}, {summary}):\n{RESTART_TOOL_INTERRUPTION}"
        ),
    }
}

/// A call its agent holds. Dropping it makes the agent forget the call.
pub(crate) struct RegisteredCall {
    inner: Arc<ActorInner>,
    key: MakimaId,
}

impl RegisteredCall {
    /// Saves the {result} of a moved call and queues it for its agent. A
    /// closed agent holds no calls, so the result of one it made is discarded.
    pub(crate) fn settle(self, result: StoredCallResult) {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open {
            return;
        }
        let Some(index) = state
            .calls
            .iter()
            .position(|call| call.scope.key() == self.key)
        else {
            return;
        };
        if !state.calls[index].receipted {
            state.calls[index].result = Some(result);
            return;
        }
        let call = state.calls.remove(index);
        let finished = StoredCallOp::Finished {
            result: result.clone(),
        };
        self.inner.record_call_changes(
            vec![change(self.inner.agent_id, self.key, finished)],
            [&*call.scope],
        );
        delivery::queue_call_result(&self.inner, &mut state, &call.scope, &result, call.work);
    }
}

impl Drop for RegisteredCall {
    fn drop(&mut self) {
        self.inner
            .state
            .lock_unpoisoned()
            .calls
            .retain(|call| call.scope.key() != self.key || call.result.is_some());
    }
}

impl ActorInner {
    /// Saves {changes} to the {calls}. A refusal leaves their agent what this
    /// process queued for it, which a restart cannot tell it about.
    fn record_call_changes<'a>(
        &self,
        changes: Vec<JournalChange>,
        calls: impl IntoIterator<Item = &'a CallScope>,
    ) {
        if let Err(error) = self.commit_changes(changes) {
            let calls: Vec<_> = calls
                .into_iter()
                .map(|call| format!("{} ({})", call.tool(), call.id()))
                .collect();
            tracing::warn!(
                %error,
                agent_id = %self.agent_id,
                calls = %calls.join(", "),
                "background calls could not be saved; only this process knows how they end"
            );
        }
    }

    pub(super) fn background_calls(&self) -> Vec<StoredCall> {
        self.state.lock_unpoisoned().background_calls()
    }
}

impl ActorState {
    /// Ends the output hooks of a turn that was cancelled before, for somebody
    /// who does not want to wait for it. A call in the background has left it.
    pub(super) fn end_cancelled_calls(&self) {
        let scopes = self.calls.iter().map(|call| &call.scope);
        scopes
            .filter(|scope| !scope.is_moved() && scope.cancel().is_cancelled())
            .for_each(|scope| scope.end_now());
    }

    pub(super) fn background_calls(&self) -> Vec<StoredCall> {
        self.calls
            .iter()
            .filter(|call| call.scope.runs_in_background())
            .map(|call| call.scope.stored())
            .collect()
    }
}

impl AgentActorHandle {
    pub(crate) fn register_call(&self, turn: TurnId, scope: Arc<CallScope>) -> RegisteredCall {
        let key = scope.key();
        let mut state = self.inner.state.lock_unpoisoned();
        let work = state.turn_work.get(&turn).cloned().unwrap_or_default();
        state.calls.push(AgentCall {
            scope,
            work,
            receipted: false,
            result: None,
        });
        RegisteredCall {
            inner: Arc::clone(&self.inner),
            key,
        }
    }

    /// Saves that {moved} went to the background, in one commit with the
    /// history message that {push} adds. Then queues the results of those that
    /// already ended, so that a result never comes before its receipt.
    pub(crate) fn save_receipts<T>(&self, moved: &[Arc<CallScope>], push: impl FnOnce() -> T) -> T {
        let mut state = self.inner.state.lock_unpoisoned();
        let mut changes = Vec::new();
        let mut ended = Vec::new();
        if state.lifecycle != ActorLifecycle::Closed {
            for scope in moved {
                let mut record = |op| changes.push(change(self.inner.agent_id, scope.key(), op));
                record(StoredCallOp::Moved {
                    call: scope.stored(),
                });
                let Some(index) = state
                    .calls
                    .iter()
                    .position(|call| call.scope.key() == scope.key())
                else {
                    continue;
                };
                state.calls[index].receipted = true;
                if let Some(result) = state.calls[index].result.take() {
                    record(StoredCallOp::Finished {
                        result: result.clone(),
                    });
                    ended.push((state.calls.remove(index), result));
                }
            }
        }
        let (pushed, unsaved) = with_history_changes(changes, || (push(), take_history_changes()));
        self.inner
            .record_call_changes(unsaved, moved.iter().map(|scope| &**scope));
        for (call, result) in ended {
            delivery::queue_call_result(&self.inner, &mut state, &call.scope, &result, call.work);
        }
        pushed
    }

    /// Ends {scopes} and forgets them, along with what they returned, for a
    /// turn whose results never reach its history.
    pub(crate) fn end_calls(&self, scopes: &[Arc<CallScope>]) {
        let mut state = self.inner.state.lock_unpoisoned();
        state
            .calls
            .retain(|call| !scopes.iter().any(|scope| scope.key() == call.scope.key()));
        for scope in scopes {
            scope.end();
        }
    }

    /// Ends the calls in the background and saves them as interrupted, so
    /// that their agent hears of them in its next turn rather than now.
    pub(crate) fn interrupt_calls(&self) -> Vec<Arc<CallScope>> {
        let mut state = self.inner.state.lock_unpoisoned();
        let (moved, running): (Vec<_>, Vec<_>) = std::mem::take(&mut state.calls)
            .into_iter()
            .partition(|call| call.scope.is_moved());
        state.calls = running;
        let receipted: Vec<_> = moved.iter().filter(|call| call.receipted).collect();
        self.inner.record_call_changes(
            receipted
                .iter()
                .map(|call| {
                    change(
                        self.inner.agent_id,
                        call.scope.key(),
                        StoredCallOp::interrupted(),
                    )
                })
                .collect(),
            receipted.iter().map(|call| &*call.scope),
        );
        moved
            .into_iter()
            .map(|call| {
                call.scope.end_now();
                call.scope
            })
            .collect()
    }

    pub(crate) fn has_moved_calls(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        state.lifecycle == ActorLifecycle::Open
            && state.calls.iter().any(|call| call.scope.is_moved())
    }

    pub(crate) fn has_call_results(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        state
            .deliveries
            .values()
            .any(|pending| pending.report.is_none())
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
