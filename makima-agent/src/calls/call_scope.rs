//! One tool call's cancel subtree and the one gate that decides whether the
//! call still answers its turn or has moved to the background.

use makima_domain::LockExt;
use makima_domain::calls::ChildCalls;
use std::sync::{Arc, Mutex, Weak};

use event_listener::Event;
use makima_domain::id::MakimaId;
use makima_storage::session_state::StoredCall;
use serde_json::Value;
use thiserror::Error;

use super::CallSaver;
use super::call_feed::{Answers, CallFeed, CallRef, CallStatus, CallView};
use crate::cancel::{CancelToken, CancelTrigger};
use crate::tools::offload::OutputLimits;
use crate::types::{AgentId, EventSender, ToolDoneEvent};

pub(crate) const CALL_CANCELLED: &str = "cancelled";
/// The call around a nested stub.
const STUB_CALLER: &str = "caller";
/// A tool that was told to stop can still finish what it had begun.
const CALL_CANCELLED_WHILE_RUNNING: &str = "cancelled while it ran, it may have completed";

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

/// What a call was made with, before any hook changed it.
#[derive(Clone)]
pub struct CallSpec {
    pub tool: Arc<str>,
    pub summary: String,
    pub input: Arc<Value>,
    pub children: Option<ChildCalls>,
}

impl CallSpec {
    fn view(&self) -> CallView {
        CallView {
            children: self.children,
            ..CallView::new(
                Arc::clone(&self.tool),
                self.summary.clone(),
                Arc::clone(&self.input),
            )
        }
    }
}

/// A call in a message of the model, and who has to do with it.
pub struct ModelCall {
    pub id: String,
    pub spec: CallSpec,
    /// Gets the result if the call moves. Without one it cannot move.
    pub agent: Option<AgentId>,
    pub saver: Option<Arc<CallSaver>>,
    /// How much of what a call under it returned others get to see.
    pub limits: OutputLimits,
    pub events: EventSender,
    /// Hears the id of the call when it moves.
    pub moves: Option<flume::Sender<String>>,
}

impl ModelCall {
    /// A call nobody waits for, which a test fills in.
    pub fn stub(id: &str, tool: &str) -> Self {
        Self {
            id: id.to_owned(),
            spec: CallSpec {
                tool: tool.into(),
                summary: tool.to_owned(),
                input: Arc::default(),
                children: None,
            },
            agent: None,
            saver: None,
            limits: OutputLimits::default(),
            events: EventSender::unheard(),
            moves: None,
        }
    }
}

struct CallState {
    trigger: Option<CancelTrigger>,
    output_hooks: Option<CancelTrigger>,
    home: Option<CallHome>,
    /// The call finished before any move, so its real result answers the turn.
    foreground: bool,
    /// The dispatcher told the model the call moved; its result is a message.
    receipt: bool,
    /// The call has its outcome.
    settled: bool,
    /// The calls this one made that have not settled.
    children: Vec<Arc<CallScope>>,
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
    origin: CallOrigin,
    caller: Option<Caller>,
    spec: CallSpec,
    feed: Arc<CallFeed>,
    saver: Option<Arc<CallSaver>>,
    limits: OutputLimits,
    agent: Option<AgentId>,
    run: CancelToken,
    cancel: CancelToken,
    output_hooks: CancelToken,
    state: Mutex<CallState>,
    moved: Event,
    moves: Option<flume::Sender<String>>,
}

impl CallScope {
    pub fn new(call: ModelCall, run: &CancelToken) -> Self {
        let ModelCall {
            id,
            spec,
            agent,
            saver,
            limits,
            events,
            moves,
        } = call;
        let feed = CallFeed::new(CallRef::outermost(id), Some(events), spec.view());
        if let Some(saver) = &saver {
            saver.opened(feed.call(), &spec);
        }
        Self {
            saver,
            limits,
            agent,
            moves,
            ..Self::with_feed(
                MakimaId::generate(),
                CallOrigin::Model,
                spec,
                feed,
                run,
                None,
            )
        }
    }

    fn with_feed(
        key: MakimaId,
        origin: CallOrigin,
        spec: CallSpec,
        feed: CallFeed,
        run: &CancelToken,
        parent: Option<&Self>,
    ) -> Self {
        let (trigger, cancel) = run.child();
        let (hooks_trigger, output_hooks) =
            parent.map_or_else(CancelToken::new, |parent| parent.output_hooks.child());
        Self {
            key,
            origin,
            caller: None,
            spec,
            feed: Arc::new(feed),
            saver: None,
            limits: OutputLimits::default(),
            agent: None,
            run: run.clone(),
            cancel,
            output_hooks,
            state: Mutex::new(CallState {
                trigger: Some(trigger),
                output_hooks: Some(hooks_trigger),
                home: None,
                foreground: false,
                receipt: false,
                settled: false,
                children: Vec::new(),
            }),
            moved: Event::new(),
            moves: None,
        }
    }

    /// A call a tool makes while it serves {caller}, or a plugin makes on its
    /// own when there is none. {run} cancels it.
    ///
    /// {events} hear of it unless a plugin is at the root of it, or {caller} has
    /// settled and nobody is left to end what it starts.
    pub fn nested(
        caller: Option<&Arc<Self>>,
        spec: CallSpec,
        events: &EventSender,
        run: &CancelToken,
    ) -> Arc<Self> {
        let key = MakimaId::generate();
        let Some(parent) = caller else {
            let feed = CallFeed::new(CallRef::outermost(key.to_string()), None, spec.view());
            return Arc::new(Self::with_feed(
                key,
                CallOrigin::Plugin,
                spec,
                feed,
                run,
                None,
            ));
        };
        let mut family = parent.state.lock_unpoisoned();
        let public = parent.feed.is_public() && !family.settled;
        let feed = CallFeed::new(
            parent.feed.call().child(key.to_string()),
            public.then(|| events.clone()),
            spec.view(),
        );
        let call = Arc::new(Self {
            caller: Some(Caller {
                parent: Arc::downgrade(parent),
                root: match &parent.caller {
                    Some(caller) => Weak::clone(&caller.root),
                    None => Arc::downgrade(parent),
                },
            }),
            saver: parent.saver.clone().filter(|_| public),
            limits: parent.limits.clone(),
            ..Self::with_feed(key, CallOrigin::Nested, spec, feed, run, Some(parent))
        });
        // Held until the call is announced, so its caller cannot end it first.
        let opening = call.state.lock_unpoisoned();
        if !family.settled {
            family.children.push(Arc::clone(&call));
        }
        drop(family);
        if let Some(saver) = &call.saver {
            saver.opened(call.feed.call(), &call.spec);
        }
        call.feed.announce();
        drop(opening);
        call
    }

    /// A call with the {origin} a test asks for, which nobody waits for.
    pub fn stub(
        id: &str,
        tool: &str,
        origin: CallOrigin,
        events: &EventSender,
        run: &CancelToken,
    ) -> Arc<Self> {
        let spec = ModelCall::stub(id, tool).spec;
        let outermost = CallRef::outermost(STUB_CALLER);
        let (call, events) = match origin {
            CallOrigin::Model => (CallRef::outermost(id), Some(events.clone())),
            CallOrigin::Nested => (outermost.child(id.to_owned()), Some(events.clone())),
            CallOrigin::Plugin => (CallRef::outermost(id), None),
        };
        let feed = CallFeed::new(call, events, spec.view());
        let key = MakimaId::generate();
        Arc::new(Self::with_feed(key, origin, spec, feed, run, None))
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
        &self.feed.call().id
    }

    pub fn feed(&self) -> &Arc<CallFeed> {
        &self.feed
    }

    pub fn tool(&self) -> &str {
        &self.spec.tool
    }

    pub fn summary(&self) -> &str {
        &self.spec.summary
    }

    /// The calls this one made that still run, in the order it made them.
    pub fn children(&self) -> Vec<Arc<Self>> {
        self.state.lock_unpoisoned().children.clone()
    }

    pub(crate) fn stored(&self) -> StoredCall {
        StoredCall {
            tool_use_id: self.id().to_owned(),
            tool: self.tool().to_owned(),
            summary: self.summary().to_owned(),
        }
    }

    pub fn agent(&self) -> Option<AgentId> {
        self.agent
    }

    pub fn cancel(&self) -> &CancelToken {
        &self.cancel
    }

    /// Fires when nobody waits for the output hooks of the call. That can be a
    /// while after [`Self::cancel`].
    pub fn output_hooks(&self) -> &CancelToken {
        &self.output_hooks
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
            // Under the lock, which the end of the call takes before it is told.
            self.feed
                .moved(Arc::clone(&self.spec.tool), self.spec.summary.clone());
        }
        if let Some(moves) = &self.moves {
            let _ = moves.try_send(self.id().to_owned());
        }
        self.moved.notify(usize::MAX);
        Ok(())
    }

    pub fn move_home(&self, moved_by: MovedBy) -> Result<(), MoveError> {
        self.move_to(CallHome {
            id: self.id().to_owned(),
            tool: Arc::clone(&self.spec.tool),
            summary: self.spec.summary.clone(),
            moved_by,
        })
    }

    /// The call finished before a move: its result answers the turn.
    fn claim_foreground(&self) -> bool {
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

    /// Cancels the call, moved or not. What it did until then is its outcome,
    /// which [`Self::settle`] takes.
    pub fn end(&self) {
        let trigger = self.state.lock_unpoisoned().trigger.take();
        drop(trigger);
    }

    /// [`Self::end`] for a call whose output nobody waits for. Its output hooks
    /// and those of the calls under it end too, so what they have not filtered
    /// by then is held back.
    pub(crate) fn end_now(&self) {
        let hooks = self.state.lock_unpoisoned().output_hooks.take();
        drop(hooks);
        self.end();
    }

    /// Gives a nested call its outcome, unless it has one.
    pub fn settle(&self, done: ToolDoneEvent) {
        self.settle_with(done, |_| {});
    }

    /// Gives this run of the call its outcome. The first one counts, and also
    /// ends the calls under it that are still open. {deliver} hands the result
    /// to whom it answers, after it is saved and before anyone hears of it.
    ///
    /// It takes the lock of the actor, so nothing that holds that lock may call
    /// this. [`Self::end`] is for there.
    pub(crate) fn settle_with(
        &self,
        mut done: ToolDoneEvent,
        deliver: impl FnOnce(&ToolDoneEvent),
    ) {
        let open = {
            let mut state = self.state.lock_unpoisoned();
            if std::mem::replace(&mut state.settled, true) {
                return;
            }
            std::mem::take(&mut state.children)
        };
        for child in open {
            child.settle(child.cancelled());
        }
        self.cut(&mut done);
        if let Some(saver) = &self.saver {
            saver.ended(&done, self.feed.view().usage);
        }
        done.answers = self.close_gate();
        deliver(&done);
        if let Some(parent) = self.parent() {
            let key = self.key;
            let mut family = parent.state.lock_unpoisoned();
            family.children.retain(|child| child.key != key);
        }
        self.feed.end(done);
    }

    /// The call that made this one has all of its text already, which can be any
    /// length. Everybody else gets as much of it as a model would.
    fn cut(&self, done: &mut ToolDoneEvent) {
        if self.caller.is_none() {
            return;
        }
        let size = done.output.annotation();
        if done
            .output
            .text_mut()
            .is_some_and(|text| self.limits.cut(text))
        {
            done.annotation = done.annotation.take().or(size);
        }
    }

    /// Refuses any later move, which decides who the result answers.
    fn close_gate(&self) -> Answers {
        if !self.origin.is_model() {
            Answers::Parent
        } else if self.claim_foreground() {
            Answers::Turn
        } else {
            // A move took the call, or the dispatcher already claimed the
            // receipt. Either way the result arrives as a message.
            let _ = self.claim_receipt();
            Answers::Background
        }
    }

    /// The outcome of a call that nothing else gives one.
    pub(crate) fn cancelled(&self) -> ToolDoneEvent {
        let view = self.feed.view();
        let reason = match view.status {
            CallStatus::Executing => CALL_CANCELLED_WHILE_RUNNING,
            CallStatus::Pending | CallStatus::Started | CallStatus::Ended => CALL_CANCELLED,
        };
        ToolDoneEvent {
            cut_short: true,
            ..ToolDoneEvent::failed(self.feed.call().clone(), view.tool, reason)
        }
    }
}

/// Cancels the call with the task that runs it, so nothing under it outlives it.
/// A garbage collector can drop it, so it leaves the outcome of the call to the
/// caller, which settles what is still open when it ends.
pub struct CallGuard(Arc<CallScope>);

impl CallGuard {
    pub fn new(scope: Arc<CallScope>) -> Self {
        Self(scope)
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        self.0.end_now();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calls::StartedCall;
    use crate::{AgentEvent, SharedBuf};
    use test_case::test_case;

    const CALL_ID: &str = "toolu_1";
    const TOOL: &str = "bash";

    fn scope_under(run: &CancelToken) -> (Arc<CallScope>, CallGuard) {
        let scope = Arc::new(CallScope::new(ModelCall::stub(CALL_ID, TOOL), run));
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

    /// A call can end as soon as it moved, long before the turn takes its
    /// receipt.
    #[test]
    fn a_move_is_told_before_the_end() {
        let (events, told) = flume::unbounded();
        let call = ModelCall {
            events: EventSender::new(events),
            ..ModelCall::stub(CALL_ID, TOOL)
        };
        let scope = CallScope::new(call, &CancelToken::none());
        scope.move_home(MovedBy::Tool).unwrap();
        scope.settle(ToolDoneEvent::error(CALL_ID, ""));

        let told: Vec<_> = told.drain().map(|envelope| envelope.event).collect();
        assert!(
            matches!(
                told.as_slice(),
                [AgentEvent::ToolMoved { .. }, AgentEvent::ToolDone(done)]
                    if done.answers == Answers::Background
            ),
            "{told:?}"
        );
    }

    /// A task of the call can come late, when a cancel settled it already.
    #[test_case(|feed| feed.start(started()) ; "start")]
    #[test_case(CallFeed::execute ; "execution")]
    #[test_case(|feed| feed.show_body(Arc::default()) ; "body")]
    fn an_ended_call_does_not_go_on(late: fn(&CallFeed)) {
        let (events, told) = flume::unbounded();
        let call = ModelCall {
            events: EventSender::new(events),
            ..ModelCall::stub(CALL_ID, TOOL)
        };
        let scope = CallScope::new(call, &CancelToken::none());
        scope.settle(ToolDoneEvent::error(CALL_ID, ""));
        late(scope.feed());

        let told: Vec<_> = told.drain().map(|envelope| envelope.event).collect();
        assert!(
            matches!(told.as_slice(), [AgentEvent::ToolDone(_)]),
            "{told:?}"
        );
        let view = scope.feed().view();
        assert_eq!(view.status, CallStatus::Ended);
        assert!(view.body.is_none());
    }

    /// A caller that is cancelled drops its calls where they are, so one of them
    /// can end before the hook saw its output. Nobody can say what the hook would
    /// have taken out of the body.
    #[test_case(false ; "hook_never_ran")]
    #[test_case(true ; "hook_left_it_alone")]
    fn a_body_stays_only_when_its_hook_saw_the_output(seen: bool) {
        let (events, told) = flume::unbounded();
        let events = EventSender::new(events);
        let run = CancelToken::none();
        let outer = CallScope::stub(CALL_ID, TOOL, CallOrigin::Model, &events, &run);
        let spec = ModelCall::stub(CALL_ID, TOOL).spec;
        let inner = CallScope::nested(Some(&outer), spec, &events, &run);
        inner.feed().await_hook();
        inner.feed().show_body(Arc::default());
        if seen {
            inner.feed().pass_hook();
        }

        outer.settle(ToolDoneEvent::error(CALL_ID, ""));
        inner.feed().show_live_body(&SharedBuf::default());

        let bodies: Vec<_> = told
            .drain()
            .filter_map(|envelope| match envelope.event {
                AgentEvent::LiveToolBuf { .. } => Some("drawn"),
                AgentEvent::ToolBodyCleared { .. } => Some("cleared"),
                AgentEvent::ToolSnapshot { .. } => Some("drawn late"),
                _ => None,
            })
            .collect();
        let expected = if seen {
            ["drawn", "drawn late"]
        } else {
            ["drawn", "cleared"]
        };
        assert_eq!(bodies, expected);
        assert_eq!(inner.feed().view().body.is_some(), seen);
    }

    fn started() -> StartedCall {
        StartedCall {
            tool: TOOL.into(),
            summary: String::new(),
            input: Arc::default(),
            header: None,
            annotation: None,
            output: None,
        }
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
            let spec = ModelCall::stub(CALL_ID, TOOL).spec;
            CallScope::nested(Some(caller), spec, &EventSender::unheard(), run)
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
        let spec = ModelCall::stub(CALL_ID, TOOL).spec;
        let scope = CallScope::nested(None, spec, &EventSender::unheard(), &run);
        assert_eq!(scope.origin(), CallOrigin::Plugin);
        assert!(scope.parent().is_none());
        assert_eq!(
            scope.move_home(MovedBy::User),
            Err(MoveError::NotAModelCall)
        );
    }

    #[test]
    fn a_move_notifies_the_batch() {
        let (_run_trigger, run) = CancelToken::new();
        let (tx, rx) = flume::unbounded();
        let call = ModelCall {
            moves: Some(tx),
            ..ModelCall::stub(CALL_ID, TOOL)
        };
        let scope = Arc::new(CallScope::new(call, &run));
        let _guard = CallGuard::new(Arc::clone(&scope));
        scope.move_home(MovedBy::User).unwrap();
        assert_eq!(rx.try_recv().as_deref(), Ok(CALL_ID));
    }
}
