//! One tool call's cancel subtree and the one gate that decides whether the
//! call still answers its turn or has moved to the background.

use makima_domain::LockExt;
use std::sync::{Arc, Mutex, Weak};

use event_listener::Event;
use makima_domain::id::MakimaId;
use makima_storage::session_state::StoredCall;
use thiserror::Error;

use crate::cancel::{CancelToken, CancelTrigger};
use crate::types::AgentId;

/// Who made a tool call. A resumed session rebuilds its state from the `ToolUse`
/// blocks in history, and those hold the model's own calls only, so no other
/// call may change what the next request carries.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CallOrigin {
    /// Emitted by the model and recorded in history under its own id.
    Model,
    /// Made by a tool that itself runs as part of a call: batch children,
    /// `code_execution` scripts, Lua `call_tool`.
    Nested,
    /// Made by a plugin with no call around it, such as a compaction strategy.
    Plugin,
}

impl CallOrigin {
    pub fn is_model(self) -> bool {
        matches!(self, Self::Model)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Nested => "nested",
            Self::Plugin => "plugin",
        }
    }
}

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
    #[error("only a call the model made can move to the background")]
    NotAModelCall,
}

struct CallState {
    trigger: Option<CancelTrigger>,
    home: Option<CallHome>,
    /// The call finished before any move, so its real result answers the turn.
    foreground: bool,
    /// The dispatcher told the model the call moved; its result is a message.
    receipt: bool,
}

/// The call a nested one was made from. Weak, because a caller owns its
/// children for as long as it runs.
struct Caller {
    parent: Weak<CallScope>,
    root: Weak<CallScope>,
}

/// One tool call, whoever made it.
pub struct CallScope {
    /// Orders calls by their start.
    key: MakimaId,
    /// Unique in the session.
    id: String,
    origin: CallOrigin,
    caller: Option<Caller>,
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
    /// A call the model made. {agent} gets its result if it moves; without one
    /// it cannot.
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
            origin: CallOrigin::Model,
            caller: None,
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

    /// A call a tool makes while it serves {caller}, or a plugin makes on its
    /// own when there is none. {run} cancels it.
    pub fn nested(
        caller: Option<&Arc<Self>>,
        tool: Arc<str>,
        summary: String,
        run: &CancelToken,
    ) -> Self {
        let scope = Self::new(String::new(), tool, summary, None, run, None);
        Self {
            id: scope.key.to_string(),
            origin: match caller {
                Some(_) => CallOrigin::Nested,
                None => CallOrigin::Plugin,
            },
            caller: caller.map(|parent| Caller {
                parent: Arc::downgrade(parent),
                root: match &parent.caller {
                    Some(caller) => Weak::clone(&caller.root),
                    None => Arc::downgrade(parent),
                },
            }),
            ..scope
        }
    }

    /// A call with the {origin} a test asks for.
    pub fn stub(id: String, tool: &str, origin: CallOrigin, run: &CancelToken) -> Self {
        Self {
            origin,
            ..Self::new(id, tool.into(), String::new(), None, run, None)
        }
    }

    pub fn origin(&self) -> CallOrigin {
        self.origin
    }

    /// The call this one was made from, while that still runs.
    pub fn parent(&self) -> Option<Arc<Self>> {
        self.caller.as_ref()?.parent.upgrade()
    }

    /// The outermost call around this one, which can be itself, while that still
    /// runs.
    pub fn root(self: &Arc<Self>) -> Option<Arc<Self>> {
        match &self.caller {
            Some(caller) => caller.root.upgrade(),
            None => Some(Arc::clone(self)),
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

    /// Detaches the call from its turn, which no longer cancels it. Only the
    /// model can be told of a move, and a nested call would leave its caller
    /// without a result.
    pub fn move_to(&self, home: CallHome) -> Result<(), MoveError> {
        if !self.origin.is_model() {
            return Err(MoveError::NotAModelCall);
        }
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
    fn a_nested_call_knows_its_callers_and_cannot_move() {
        let (_run_trigger, run) = CancelToken::new();
        let (outer, _guard) = scope_under(&run);
        let nested = |caller: &Arc<CallScope>| {
            let run = caller.cancel();
            Arc::new(CallScope::nested(
                Some(caller),
                TOOL.into(),
                String::new(),
                run,
            ))
        };
        let middle = nested(&outer);
        let inner = nested(&middle);

        assert_eq!(inner.origin(), CallOrigin::Nested);
        assert_eq!(inner.parent().unwrap().id(), middle.id());
        assert_eq!(inner.root().unwrap().id(), CALL_ID);
        assert_ne!(inner.id(), middle.id());
        assert_eq!(
            inner.move_home(MovedBy::User),
            Err(MoveError::NotAModelCall)
        );

        outer.end();
        assert!(inner.cancel().is_cancelled());
    }

    #[test]
    fn a_call_without_a_caller_belongs_to_a_plugin() {
        let run = CancelToken::none();
        let scope = CallScope::nested(None, TOOL.into(), String::new(), &run);
        assert_eq!(scope.origin(), CallOrigin::Plugin);
        assert!(scope.parent().is_none());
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
