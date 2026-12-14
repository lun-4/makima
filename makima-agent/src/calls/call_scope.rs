//! One tool call's cancel subtree and the one gate that decides whether the
//! call still answers its turn or has moved to the background.

use makima_domain::LockExt;
use std::sync::{Arc, Mutex};

use event_listener::Event;
use makima_domain::id::MakimaId;
use makima_storage::session_state::StoredCall;
use thiserror::Error;

use crate::cancel::{CancelToken, CancelTrigger};
use crate::types::AgentId;

/// Why a call left its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MovedBy {
    /// The user pressed the background keybind.
    User,
    /// The tool or one of its plugins moved the call.
    Tool,
    /// The call outstayed its deadline.
    Deadline,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallHome {
    pub id: String,
    pub tool: Arc<str>,
    pub summary: String,
    pub moved_by: MovedBy,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MoveError {
    #[error("no running tool call to move")]
    NothingRunning,
    #[error("call already moved to the background")]
    AlreadyMoved,
    #[error("call already ended")]
    Cancelled,
}

struct CallState {
    trigger: Option<CancelTrigger>,
    home: Option<CallHome>,
    /// The call finished before any move, so its real result answers the turn.
    foreground: bool,
    /// The dispatcher told the model the call moved; its result is a message.
    receipt: bool,
}

pub struct CallScope {
    /// Orders calls by their start and stays unique when providers repeat `id`.
    key: MakimaId,
    id: String,
    tool: Arc<str>,
    summary: String,
    agent: Option<AgentId>,
    run: CancelToken,
    cancel: CancelToken,
    state: Mutex<CallState>,
    moved: Event,
    move_tx: Option<flume::Sender<String>>,
}

impl CallScope {
    /// {agent} gets the result of the call if it moves; without one it cannot.
    pub fn new(
        id: String,
        tool: Arc<str>,
        summary: String,
        agent: Option<AgentId>,
        run: &CancelToken,
        move_tx: Option<flume::Sender<String>>,
    ) -> Self {
        let (trigger, cancel) = run.child();
        Self {
            key: MakimaId::generate(),
            id,
            tool,
            summary,
            agent,
            run: run.clone(),
            cancel,
            state: Mutex::new(CallState {
                trigger: Some(trigger),
                home: None,
                foreground: false,
                receipt: false,
            }),
            moved: Event::new(),
            move_tx,
        }
    }

    pub(crate) fn key(&self) -> MakimaId {
        self.key
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn tool(&self) -> &str {
        &self.tool
    }

    pub fn summary(&self) -> &str {
        &self.summary
    }

    pub(crate) fn stored(&self) -> StoredCall {
        StoredCall {
            tool_use_id: self.id.clone(),
            tool: self.tool.as_ref().to_owned(),
            summary: self.summary.clone(),
        }
    }

    pub fn agent(&self) -> Option<AgentId> {
        self.agent
    }

    pub fn cancel(&self) -> &CancelToken {
        &self.cancel
    }

    pub fn home(&self) -> Option<CallHome> {
        self.state.lock_unpoisoned().home.clone()
    }

    pub fn is_moved(&self) -> bool {
        self.state.lock_unpoisoned().home.is_some()
    }

    pub(crate) fn can_move(&self) -> bool {
        let state = self.state.lock_unpoisoned();
        state.home.is_none() && state.trigger.is_some() && !state.foreground
    }

    /// Whether the call runs in the background and nothing ended it yet.
    pub(crate) fn runs_in_background(&self) -> bool {
        let state = self.state.lock_unpoisoned();
        state.home.is_some() && state.trigger.is_some()
    }

    pub fn moved_listener(&self) -> event_listener::EventListener {
        self.moved.listen()
    }

    pub async fn moved(&self) {
        let listener = self.moved_listener();
        if !self.is_moved() {
            listener.await;
        }
    }

    /// Detaches the call from its turn, which no longer cancels it.
    pub fn move_to(&self, home: CallHome) -> Result<(), MoveError> {
        {
            let mut state = self.state.lock_unpoisoned();
            if state.home.is_some() {
                return Err(MoveError::AlreadyMoved);
            }
            if state.trigger.is_none() || state.foreground {
                return Err(MoveError::Cancelled);
            }
            // Unlink before the check: a turn firing after this point cannot
            // reach the call, and one that fired before it is seen here.
            self.cancel.unlink(&self.run);
            if self.cancel.is_cancelled() {
                return Err(MoveError::Cancelled);
            }
            state.home = Some(home);
        }
        if let Some(tx) = &self.move_tx {
            let _ = tx.try_send(self.id.clone());
        }
        self.moved.notify(usize::MAX);
        Ok(())
    }

    pub fn move_home(&self, moved_by: MovedBy) -> Result<(), MoveError> {
        self.move_to(CallHome {
            id: self.id.clone(),
            tool: Arc::clone(&self.tool),
            summary: self.summary.clone(),
            moved_by,
        })
    }

    /// The call finished before a move: its result answers the turn.
    pub fn claim_foreground(&self) -> bool {
        let mut state = self.state.lock_unpoisoned();
        if state.home.is_some() || state.foreground || state.receipt {
            return false;
        }
        state.foreground = true;
        true
    }

    /// A move that still owes the model a receipt. `false` when the call
    /// already claimed its foreground result, which the turn still waits for.
    pub fn claim_receipt(&self) -> bool {
        let mut state = self.state.lock_unpoisoned();
        if state.home.is_some() && !state.foreground {
            state.receipt = true;
            true
        } else {
            false
        }
    }

    /// The model holds a receipt, so the task's result arrives as a message.
    pub fn receipt(&self) -> bool {
        self.state.lock_unpoisoned().receipt
    }

    /// Cancels the call, moved or not.
    pub fn end(&self) {
        let trigger = self.state.lock_unpoisoned().trigger.take();
        drop(trigger);
    }
}

/// Ends the call with the task that runs it, so nothing under it outlives it.
pub struct CallGuard(Arc<CallScope>);

impl CallGuard {
    pub fn new(scope: Arc<CallScope>) -> Self {
        Self(scope)
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        self.0.end();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const CALL_ID: &str = "toolu_1";
    const TOOL: &str = "bash";

    fn scope_under(run: &CancelToken) -> (Arc<CallScope>, CallGuard) {
        let scope = Arc::new(CallScope::new(
            CALL_ID.to_owned(),
            Arc::from(TOOL),
            "cargo test".into(),
            None,
            run,
            None,
        ));
        let guard = CallGuard::new(Arc::clone(&scope));
        (scope, guard)
    }

    fn home() -> CallHome {
        CallHome {
            id: CALL_ID.to_owned(),
            tool: Arc::from(TOOL),
            summary: "cargo test".into(),
            moved_by: MovedBy::User,
        }
    }

    #[test]
    fn the_guard_cancels_the_call_when_it_ends() {
        let (_run_trigger, run) = CancelToken::new();
        let (scope, guard) = scope_under(&run);
        assert!(!scope.cancel().is_cancelled());

        drop(guard);
        assert!(scope.cancel().is_cancelled());
        assert!(!run.is_cancelled());
    }

    #[test]
    fn a_moved_call_runs_until_its_task_or_a_stop_ends_it() {
        let (_run_trigger, run) = CancelToken::new();
        for stop in [false, true] {
            let (scope, guard) = scope_under(&run);
            scope.move_to(home()).unwrap();
            assert!(scope.runs_in_background());

            if stop {
                scope.end();
            } else {
                drop(guard);
            }
            assert!(scope.cancel().is_cancelled());
            assert!(!scope.runs_in_background());
        }
    }

    #[test]
    fn the_run_ending_after_a_move_reaches_nothing() {
        let (run_trigger, run) = CancelToken::new();
        let (scope, _guard) = scope_under(&run);
        let (_nested_trigger, nested) = scope.cancel().child();
        scope.move_to(home()).unwrap();

        run_trigger.cancel();
        assert!(!scope.cancel().is_cancelled());
        assert!(!nested.is_cancelled());
    }

    #[test]
    fn the_run_ending_before_a_move_cancels_the_call_and_refuses_the_move() {
        let (run_trigger, run) = CancelToken::new();
        let (scope, _guard) = scope_under(&run);
        run_trigger.cancel();

        assert!(scope.cancel().is_cancelled());
        assert!(matches!(scope.move_to(home()), Err(MoveError::Cancelled)));
    }

    #[test_case(true, MoveError::AlreadyMoved ; "after_a_move")]
    #[test_case(false, MoveError::Cancelled ; "after_the_call_ended")]
    fn a_second_or_late_move_is_refused(already_moved: bool, expected: MoveError) {
        let (_run_trigger, run) = CancelToken::new();
        let (scope, guard) = scope_under(&run);
        if already_moved {
            scope.move_to(home()).unwrap();
        } else {
            drop(guard);
        }
        assert_eq!(scope.move_to(home()), Err(expected));
    }

    #[test]
    fn the_moved_listener_wakes_on_the_move() {
        let (_run_trigger, run) = CancelToken::new();
        let (scope, _guard) = scope_under(&run);
        let listener = scope.moved_listener();
        assert!(!scope.is_moved());

        scope.move_to(home()).unwrap();
        smol::block_on(listener);
        assert_eq!(scope.home(), Some(home()));
    }

    #[test]
    fn a_finished_foreground_call_keeps_its_result() {
        let (_run_trigger, run) = CancelToken::new();
        let (scope, _guard) = scope_under(&run);
        assert!(scope.claim_foreground());
        assert!(!scope.claim_receipt());
        assert_eq!(scope.move_to(home()), Err(MoveError::Cancelled));
    }

    #[test]
    fn a_moved_call_owes_a_receipt_until_it_finishes_in_the_background() {
        let (_run_trigger, run) = CancelToken::new();
        let (scope, _guard) = scope_under(&run);
        scope.move_to(home()).unwrap();
        assert!(scope.claim_receipt());
        assert!(!scope.claim_foreground());
    }

    #[test]
    fn a_move_notifies_the_batch() {
        let (_run_trigger, run) = CancelToken::new();
        let (tx, rx) = flume::unbounded();
        let scope = Arc::new(CallScope::new(
            CALL_ID.to_owned(),
            Arc::from(TOOL),
            "cargo test".into(),
            None,
            &run,
            Some(tx),
        ));
        let _guard = CallGuard::new(Arc::clone(&scope));
        scope.move_home(MovedBy::User).unwrap();
        assert_eq!(rx.try_recv().as_deref(), Ok(CALL_ID));
    }
}
