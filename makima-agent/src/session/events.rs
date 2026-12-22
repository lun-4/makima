use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use flume::{Receiver, Sender};
use makima_domain::LockExt;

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
}

impl PumpState {
    fn publish(&mut self, envelope: Option<Envelope>) {
        let Some(subscribers) = self.subscribers.as_mut() else {
            return;
        };
        let Some(envelope) = envelope else {
            self.subscribers = None;
            return;
        };
        if let Some(observe) = &mut self.observer {
            observe(&envelope);
        }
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
            }),
        })
    }

    pub fn set_observer(&self, observe: impl FnMut(&Envelope) + Send + 'static) {
        self.state.lock_unpoisoned().observer = Some(Box::new(observe));
    }

    pub fn subscribe(self: &Arc<Self>) -> SessionSubscription {
        self.add_subscriber(false)
    }

    fn add_subscriber(self: &Arc<Self>, asks_only: bool) -> SessionSubscription {
        let (tx, rx) = flume::unbounded();
        if let Some(subscribers) = &mut self.state.lock_unpoisoned().subscribers {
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
    /// A new subscriber of the same session, for events from now on.
    pub fn again(&self) -> Self {
        self.pump.subscribe()
    }

    /// A new subscriber of the same session, for nothing but the asks from now
    /// on.
    pub fn asks(&self) -> Self {
        self.pump.add_subscriber(true)
    }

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

    use super::{SessionEvent, SessionEventPump};
    use crate::session::AnswerRouter;
    use crate::{AgentEvent, AgentId, event_stream};

    const TEXT: [&str; 2] = ["first", "second"];

    #[test]
    fn an_asks_subscriber_drives_the_others_and_gets_only_asks() {
        smol::block_on(async {
            let (guard, raw) = event_stream();
            let pump = SessionEventPump::new(raw.into_receiver());
            let all = pump.subscribe();
            let asks = all.asks();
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
