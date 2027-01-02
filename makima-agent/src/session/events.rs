use std::future::{Future, poll_fn};
use std::mem::discriminant;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use flume::{Receiver, Sender};
use makima_domain::LockExt;
use makima_domain::id::AgentId;

use crate::calls::CallRef;
use crate::{AgentEvent, Envelope};

#[derive(Clone)]
pub enum SessionEvent {
    Agent(Envelope),
}

type Observer = Box<dyn FnMut(&Envelope) + Send>;

struct Subscriber {
    tx: Sender<SessionEvent>,
    asks_only: bool,
}

struct PumpState {
    observer: Option<Observer>,
    subscribers: Option<Vec<Subscriber>>,
    running: Vec<RunningCall>,
    /// Agents, `None` for the root, that wrote some of an answer that has no record yet. Whoever
    /// joins now gets only the rest of it.
    writing: Vec<Option<AgentId>>,
}

/// A running call, with the last event of each kind that shows something of it.
/// Whoever joins later needs those: the journal tells only that it began.
struct RunningCall {
    call: CallRef,
    shown: Vec<Envelope>,
    /// Goes on after its turn.
    moved: bool,
}

fn agent_of(envelope: &Envelope) -> Option<AgentId> {
    envelope.subagent.as_ref().map(|subagent| subagent.agent_id)
}

/// The call that {event} tells something lasting of.
fn call_of(event: &AgentEvent) -> Option<&CallRef> {
    match event {
        AgentEvent::ToolPending { call, .. }
        | AgentEvent::ToolExecutionStart { call }
        | AgentEvent::ToolMoved { call, .. }
        | AgentEvent::ToolBodyCleared { call }
        | AgentEvent::ToolSnapshot { call, .. }
        | AgentEvent::ToolHeaderSnapshot { call, .. }
        | AgentEvent::LiveToolBuf { call, .. }
        | AgentEvent::ToolAgentLink { call, .. } => Some(call),
        AgentEvent::ToolStart(start) => Some(&start.call),
        AgentEvent::ToolDone(done) => Some(&done.call),
        _ => None,
    }
}

impl RunningCall {
    fn agent(&self) -> Option<AgentId> {
        self.shown.first().and_then(agent_of)
    }

    fn show(&mut self, envelope: &Envelope) {
        let kind = discriminant(&envelope.event);
        let is_start = matches!(envelope.event, AgentEvent::ToolStart(_));
        match self.shown.iter_mut().find(|shown| {
            discriminant(&shown.event) == kind
                || is_start && matches!(shown.event, AgentEvent::ToolPending { .. })
        }) {
            Some(shown) => *shown = envelope.clone(),
            None => self.shown.push(envelope.clone()),
        }
    }
}

impl PumpState {
    fn follow_writing(&mut self, envelope: &Envelope) {
        let agent = agent_of(envelope);
        match &envelope.event {
            AgentEvent::TextDelta { text } | AgentEvent::ThinkingDelta { text }
                if !text.is_empty() && !self.writing.contains(&agent) =>
            {
                self.writing.push(agent);
            }
            AgentEvent::TurnComplete(_) | AgentEvent::TurnOutcome(_) | AgentEvent::Retry { .. } => {
                self.writing.retain(|writer| *writer != agent)
            }
            _ => {}
        }
    }

    fn follow_calls(&mut self, envelope: &Envelope) {
        let agent = agent_of(envelope);
        if matches!(envelope.event, AgentEvent::TurnOutcome(_)) {
            self.running
                .retain(|running| running.moved || running.agent() != agent);
            return;
        }
        let Some(call) = call_of(&envelope.event) else {
            return;
        };
        let index = self
            .running
            .iter()
            .position(|running| running.call.id == call.id && running.agent() == agent);
        match (&envelope.event, index) {
            (AgentEvent::ToolDone(_), _) => {
                self.running.retain(|running| {
                    running.agent() != agent
                        || running.call.id != call.id
                            && running.call.parent.as_ref() != Some(&call.id)
                });
            }
            (AgentEvent::ToolPending { .. } | AgentEvent::ToolStart(_), None) => {
                let moved = self.running.iter().any(|running| {
                    running.moved && running.call.root == call.root && running.agent() == agent
                });
                self.running.push(RunningCall {
                    call: call.clone(),
                    shown: vec![envelope.clone()],
                    moved,
                });
            }
            (_, None) => {}
            // It runs again.
            (AgentEvent::ToolPending { .. }, Some(index)) => {
                self.running[index].shown = vec![envelope.clone()];
            }
            (AgentEvent::ToolBodyCleared { .. }, Some(index)) => {
                self.running[index].shown.retain(|shown| {
                    !matches!(
                        shown.event,
                        AgentEvent::LiveToolBuf { .. } | AgentEvent::ToolSnapshot { .. }
                    )
                });
            }
            (AgentEvent::ToolMoved { .. }, Some(index)) => {
                self.running[index].show(envelope);
                for running in &mut self.running {
                    running.moved |= running.call.root == call.root && running.agent() == agent;
                }
            }
            (_, Some(index)) => self.running[index].show(envelope),
        }
    }

    fn publish(&mut self, envelope: Option<Envelope>) {
        let Some(envelope) = envelope.filter(|_| self.subscribers.is_some()) else {
            self.subscribers = None;
            return;
        };
        if let Some(observe) = &mut self.observer {
            observe(&envelope);
        }
        self.follow_calls(&envelope);
        self.follow_writing(&envelope);
        let Some(subscribers) = self.subscribers.as_mut() else {
            return;
        };
        let closed = matches!(envelope.event, AgentEvent::StreamClosed);
        let is_ask = envelope.ask().is_some();
        subscribers.retain(|subscriber| !subscriber.tx.is_disconnected());
        let mut takers = subscribers
            .iter()
            .filter(|subscriber| is_ask || !subscriber.asks_only)
            .peekable();
        let event = SessionEvent::Agent(envelope);
        while let Some(taker) = takers.next() {
            if takers.peek().is_none() {
                let _ = taker.tx.send(event);
                break;
            }
            let _ = taker.tx.send(event.clone());
        }
        if closed {
            self.subscribers = None;
        }
    }
}

/// A single reader and ordered fan-out for a session. Subscribers drive
/// the pump so a synchronous drain also sees events already in the raw FIFO.
pub struct SessionEventPump {
    raw: Receiver<Envelope>,
    state: Mutex<PumpState>,
}

impl SessionEventPump {
    pub fn new(raw: Receiver<Envelope>) -> Arc<Self> {
        Arc::new(Self {
            raw,
            state: Mutex::new(PumpState {
                observer: None,
                subscribers: Some(Vec::new()),
                running: Vec::new(),
                writing: Vec::new(),
            }),
        })
    }

    pub fn set_observer(&self, observe: impl FnMut(&Envelope) + Send + 'static) {
        self.state.lock_unpoisoned().observer = Some(Box::new(observe));
    }

    pub fn subscribe(self: &Arc<Self>) -> SessionSubscription {
        self.add_subscriber(&mut self.state.lock_unpoisoned(), false, false)
    }

    /// Begins with what there is to see of the calls that run already, for a
    /// client that draws them. Hands out with it the agents, `None` for the
    /// root, whose answer it gets only the rest of.
    pub fn join(self: &Arc<Self>) -> (SessionSubscription, Vec<Option<AgentId>>) {
        let mut state = self.state.lock_unpoisoned();
        let writing = state.writing.clone();
        (self.add_subscriber(&mut state, false, true), writing)
    }

    /// A subscriber for nothing but the asks.
    pub fn asks(self: &Arc<Self>) -> SessionSubscription {
        self.add_subscriber(&mut self.state.lock_unpoisoned(), true, false)
    }

    fn add_subscriber(
        self: &Arc<Self>,
        state: &mut PumpState,
        asks_only: bool,
        joins: bool,
    ) -> SessionSubscription {
        let (tx, rx) = flume::unbounded();
        if let Some(subscribers) = &mut state.subscribers {
            let running = state.running.iter().filter(|_| joins);
            for shown in running.flat_map(|running| &running.shown) {
                let _ = tx.send(SessionEvent::Agent(shown.clone()));
            }
            subscribers.push(Subscriber { tx, asks_only });
        }
        SessionSubscription {
            pump: Arc::clone(self),
            rx,
        }
    }
}

pub struct SessionSubscription {
    pump: Arc<SessionEventPump>,
    rx: Receiver<SessionEvent>,
}

impl SessionSubscription {
    /// Checks both the subscriber backlog and events that have not been published yet.
    pub fn is_empty(&self) -> bool {
        let state = self.pump.state.lock_unpoisoned();
        self.rx.is_empty() && (state.subscribers.is_none() || self.pump.raw.is_empty())
    }

    pub fn try_next(&self) -> Option<SessionEvent> {
        let mut state = self.pump.state.lock_unpoisoned();
        loop {
            if let Ok(event) = self.rx.try_recv() {
                return Some(event);
            }
            state.subscribers.as_ref()?;
            match self.pump.raw.try_recv() {
                Ok(envelope) => state.publish(Some(envelope)),
                Err(flume::TryRecvError::Disconnected) => state.publish(None),
                Err(flume::TryRecvError::Empty) => return None,
            }
        }
    }

    pub async fn next(&self) -> Option<SessionEvent> {
        let mut output = pin!(self.rx.recv_async());
        loop {
            let mut raw = pin!(self.pump.raw.recv_async());
            let published = poll_fn(|cx| {
                let mut state = self.pump.state.lock_unpoisoned();
                if let Poll::Ready(event) = output.as_mut().poll(cx) {
                    return Poll::Ready(Some(event.ok()));
                }
                if let Poll::Ready(event) = raw.as_mut().poll(cx) {
                    state.publish(event.ok());
                    return match output.as_mut().poll(cx) {
                        Poll::Ready(event) => Poll::Ready(Some(event.ok())),
                        // It was for the other subscribers only.
                        Poll::Pending => Poll::Ready(None),
                    };
                }
                Poll::Pending
            })
            .await;
            if let Some(event) = published {
                return event;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_lite::future::poll_once;
    use makima_providers::TokenUsage;
    use test_case::test_case;

    use super::{SessionEvent, SessionEventPump, SessionSubscription};
    use crate::calls::CallRef;
    use crate::session::AnswerRouter;
    use crate::{
        AgentEvent, AgentId, SharedBuf, ToolDoneEvent, TurnCancellationReason, TurnId, TurnOutcome,
        event_stream,
    };

    const TEXT: [&str; 2] = ["first", "second"];

    #[test]
    fn an_asks_subscriber_drives_the_others_and_gets_only_asks() {
        smol::block_on(async {
            let (guard, raw) = event_stream();
            let pump = SessionEventPump::new(raw.into_receiver());
            let all = pump.subscribe();
            let asks = pump.asks();
            let mut waiting = Box::pin(asks.next());
            assert!(poll_once(&mut waiting).await.is_none());
            let ask = AnswerRouter::default().register(AgentId::generate()).key();
            for event in [
                AgentEvent::Nudge,
                AgentEvent::AuthRequired { ask: ask.clone() },
                AgentEvent::Nudge,
            ] {
                guard.sender().send(event).unwrap();
            }
            let Some(SessionEvent::Agent(asked)) = waiting.await else {
                panic!("expected the ask");
            };
            assert_eq!(asked.ask(), Some(&ask));
            assert!(asks.try_next().is_none());
            for expected in [None, Some(&ask), None] {
                let SessionEvent::Agent(event) = all.try_next().unwrap();
                assert_eq!(event.ask(), expected);
            }
        });
    }

    fn shown_ids(events: &SessionSubscription) -> Vec<(String, &'static str)> {
        std::iter::from_fn(|| events.try_next())
            .map(|SessionEvent::Agent(envelope)| match envelope.event {
                AgentEvent::ToolPending { call, .. } => (call.id, "pending"),
                AgentEvent::ToolStart(start) => (start.call.id, "start"),
                AgentEvent::ToolExecutionStart { call } => (call.id, "execution"),
                AgentEvent::LiveToolBuf { call, .. } => (call.id, "body"),
                AgentEvent::ToolMoved { call, .. } => (call.id, "moved"),
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    /// Also those that another call made, and nothing of what ended.
    #[test]
    fn whoever_joins_gets_the_calls_that_run() {
        const SCRIPT: &str = "script";
        const READ: &str = "read";
        const BASH: &str = "bash";
        const PLAIN: &str = "plain";
        let (guard, raw) = event_stream();
        let pump = SessionEventPump::new(raw.into_receiver());
        let first = pump.subscribe();
        let script = CallRef::outermost(SCRIPT);
        let send = |event| guard.sender().send(event).unwrap();
        let begin = |call: &CallRef| {
            send(AgentEvent::ToolPending {
                call: call.clone(),
                name: call.id.clone(),
            });
            send(AgentEvent::ToolExecutionStart { call: call.clone() });
        };
        begin(&script);
        send(AgentEvent::LiveToolBuf {
            call: script.clone(),
            body: SharedBuf::new().into(),
        });
        begin(&script.child(READ.into()));
        begin(&CallRef::outermost(PLAIN));
        send(AgentEvent::ToolDone(Box::new(ToolDoneEvent::error(
            script.child(READ.into()),
            READ,
        ))));
        send(AgentEvent::ToolMoved {
            call: script.clone(),
            tool: SCRIPT.into(),
            summary: SCRIPT.into(),
        });
        send(AgentEvent::ToolBodyCleared {
            call: script.clone(),
        });
        begin(&script.child(BASH.into()));
        while first.try_next().is_some() {}
        let shown = |id: &str, kinds: &[&'static str]| {
            kinds
                .iter()
                .map(|kind| (id.to_owned(), *kind))
                .collect::<Vec<_>>()
        };
        let script_shown = shown(SCRIPT, &["pending", "execution", "moved"]);
        let bash_shown = shown(BASH, &["pending", "execution"]);
        assert_eq!(
            shown_ids(&pump.join().0),
            [
                script_shown.clone(),
                shown(PLAIN, &["pending", "execution"]),
                bash_shown.clone()
            ]
            .concat()
        );

        assert!(pump.subscribe().try_next().is_none());
        send(cancelled());
        while first.try_next().is_some() {}
        assert_eq!(
            shown_ids(&pump.join().0),
            [script_shown, bash_shown].concat()
        );
    }

    fn cancelled() -> AgentEvent {
        AgentEvent::TurnOutcome(TurnOutcome::Cancelled {
            agent_id: AgentId::generate(),
            turn_id: TurnId::generate(),
            usage: TokenUsage::default(),
            num_turns: 1,
            reason: TurnCancellationReason::User,
            cost: None,
            list_cost: None,
            context_size: 0,
            context_window: 0,
            request_end: None,
        })
    }

    fn text() -> AgentEvent {
        AgentEvent::TextDelta {
            text: TEXT[0].into(),
        }
    }

    fn retry() -> AgentEvent {
        AgentEvent::Retry {
            attempt: 1,
            message: TEXT[1].into(),
            delay_ms: 0,
        }
    }

    #[test_case(vec![], false ; "before_the_answer")]
    #[test_case(vec![text()], true ; "in_the_middle_of_it")]
    #[test_case(vec![AgentEvent::ThinkingDelta { text: TEXT[0].into() }], true ; "while_it_thinks")]
    #[test_case(vec![text(), retry()], false ; "after_a_retry")]
    #[test_case(vec![text(), cancelled()], false ; "after_its_turn")]
    fn whoever_joins_hears_whose_answer_began_before(before: Vec<AgentEvent>, is_missed: bool) {
        let (guard, raw) = event_stream();
        let pump = SessionEventPump::new(raw.into_receiver());
        let first = pump.subscribe();
        for event in before {
            guard.sender().send(event).unwrap();
        }
        while first.try_next().is_some() {}
        let (joined, writing) = pump.join();
        assert_eq!(writing, if is_missed { vec![None] } else { vec![] });
        guard.sender().send(text()).unwrap();
        while first.try_next().is_some() {}
        assert!(joined.try_next().is_some(), "what comes after it is heard");
        assert_eq!(pump.join().1, [None]);
    }

    #[test]
    fn observes_before_ordered_fanout() {
        smol::block_on(async {
            let (guard, raw) = event_stream();
            let pump = SessionEventPump::new(raw.into_receiver());
            let (observed, observations) = flume::unbounded();
            pump.set_observer(move |event| {
                if let AgentEvent::TextDelta { text } = &event.event {
                    observed.send(text.clone()).unwrap();
                }
            });
            let first = pump.subscribe();
            let second = pump.subscribe();
            let mut waiting = Box::pin(second.next());
            assert!(poll_once(&mut waiting).await.is_none());
            for text in TEXT {
                guard
                    .sender()
                    .send(AgentEvent::TextDelta { text: text.into() })
                    .unwrap();
            }
            assert!(!first.is_empty());
            assert!(!second.is_empty());
            for text in TEXT {
                let SessionEvent::Agent(event) = first.try_next().unwrap();
                assert!(
                    matches!(event.event, AgentEvent::TextDelta { text: actual } if actual == text)
                );
                assert_eq!(observations.try_recv().unwrap(), text);
            }
            assert!(first.is_empty());
            assert!(!second.is_empty());
            let mut event = waiting.await;
            for text in TEXT {
                let Some(SessionEvent::Agent(envelope)) = event else {
                    panic!("missing text event");
                };
                assert!(
                    matches!(envelope.event, AgentEvent::TextDelta { text: actual } if actual == text)
                );
                event = second.try_next();
            }
            assert!(event.is_none());
            let retained_sender = guard.sender();
            drop(guard);
            retained_sender.send(AgentEvent::QueueSettled).unwrap();
            for sub in [&first, &second] {
                assert!(!sub.is_empty());
                assert!(
                    matches!(sub.next().await, Some(SessionEvent::Agent(event)) if matches!(event.event, AgentEvent::StreamClosed))
                );
                assert!(sub.is_empty());
                assert!(sub.next().await.is_none());
            }
        });
    }
}
