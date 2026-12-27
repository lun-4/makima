use std::future::{pending, poll_fn};
use std::task::Poll;
use std::time::Duration;

use crossterm::event::Event;
use futures_lite::future::or;
use makima_agent::actor::ActorEvent;
use makima_agent::calls::RunningCalls;
use makima_agent::{AgentId, Envelope};
use makima_lua::session_host::Refusal;
use makima_lua::{
    CommandEvent, Configured, Passed, PlanContent, RewindResult, SessionNews, UiAction,
};
use makima_providers::provider::BoxFuture;

use crate::app::shell::ShellEvent;

use super::handoff::HandoffNews;
use super::{EventLoop, Opening, SessionOpKind, SessionRuntime, WakeOperation};

/// What came of work off the loop, for the runtime of generation `runtime`.
pub(super) enum InternalEvent {
    AgentWoken {
        runtime: u64,
        agent: AgentId,
        operation: WakeOperation,
        result: Result<(), String>,
    },
    RewindCommitted {
        runtime: u64,
        agent: AgentId,
        result: Result<RewindResult, String>,
    },
    /// See [`SessionOpKind`] for why these do not run inline.
    SessionOp {
        runtime: u64,
        kind: SessionOpKind,
        result: Result<Configured, String>,
    },
    PlanRead {
        runtime: u64,
        agent: AgentId,
        result: Result<PlanContent, String>,
    },
    /// The worker opened a session, or refused to.
    RuntimeOpened {
        opening: Opening,
        result: Result<Box<SessionRuntime>, Refusal>,
    },
    Handoff(HandoffNews),
    /// A store failure from work off the loop the user must see.
    StorageFlash(String),
}

/// One item from any of the event loop's sources; `None` from `next_wake`
/// means the wait timed out (animation/idle tick).
pub(super) enum Wake {
    Input(Event),
    InputGone,
    /// From the worker behind the tab.
    Ui(usize, UiAction),
    Agent(usize, Box<Envelope>),
    Command(usize, CommandEvent),
    /// Of the worker, about messages and the queue.
    Line(usize, Passed),
    /// See [`SessionNews::Resumed`].
    Resumed(usize, Box<RunningCalls>),
    Actor(usize, Box<ActorEvent>),
    Shell(usize, ShellEvent),
    /// Something the session shows changed without an event.
    Changed(usize),
    Internal(InternalEvent),
}

impl Wake {
    /// The session that something happened in, if it did in one.
    pub(super) fn news_of(&self) -> Option<usize> {
        match self {
            Self::Agent(index, _)
            | Self::Command(index, _)
            | Self::Resumed(index, _)
            | Self::Actor(index, _) => Some(*index),
            _ => None,
        }
    }

    pub(super) fn session(index: usize, news: SessionNews) -> Self {
        match news {
            SessionNews::Agent(envelope) => Self::Agent(index, envelope),
            SessionNews::Command(event) => Self::Command(index, event),
            // TODO: these go with the typed calls, which only tests of the worker make now.
            SessionNews::Dropped(_) | SessionNews::Ask(_) => Self::Changed(index),
            SessionNews::Root(event) => Self::Actor(index, event),
            SessionNews::Resumed(running) => Self::Resumed(index, running),
        }
    }
}

/// The loop-wide channels, in the order a wake rotates through them.
#[derive(Clone, Copy)]
pub(super) enum GlobalSource {
    Input,
    Internal,
}

impl GlobalSource {
    const ALL: [Self; 2] = [Self::Input, Self::Internal];
}

/// The channels every session runtime owns.
#[derive(Clone, Copy)]
pub(super) enum TabSource {
    Ui,
    /// Before the events that follow from them.
    Lines,
    Agent,
    Shell,
    Changed,
}

impl TabSource {
    const ALL: [Self; 5] = [
        Self::Ui,
        Self::Lines,
        Self::Agent,
        Self::Shell,
        Self::Changed,
    ];
}

#[derive(Clone, Copy)]
pub(super) enum Source {
    Global(GlobalSource),
    Session(usize, TabSource),
}

impl EventLoop<'_> {
    /// Wait for the next event from any source, or time out so animations
    /// and periodic polls keep running. `Duration::ZERO` drains whatever is
    /// already pending. Sources take turns, starting after the last one that
    /// woke, so a busy one cannot starve the rest. A stop request ends the wait
    /// too; the loop looks for it on every turn.
    pub(super) fn next_wake(&mut self, timeout: Duration) -> Option<Wake> {
        let sources = self.wake_sources();
        let count = sources.len();
        let ready = (0..count).find_map(|offset| {
            let turn = (self.next_wake_source + offset) % count;
            self.try_wake(sources[turn]).map(|wake| (turn, wake))
        });
        let (turn, wake) = match ready {
            Some(ready) => ready,
            None if timeout.is_zero() => return None,
            None => smol::block_on(or(
                async { Some(self.wait_for_wake(&sources).await) },
                or(
                    async {
                        self.stop.requested().await;
                        None
                    },
                    async {
                        smol::Timer::after(timeout).await;
                        None
                    },
                ),
            ))?,
        };
        self.next_wake_source = (turn + 1) % count;
        Some(wake)
    }

    pub(super) fn wake_sources(&self) -> Vec<Source> {
        let sessions = (0..self.sessions.len())
            .flat_map(|index| TabSource::ALL.map(|source| Source::Session(index, source)));
        GlobalSource::ALL
            .map(Source::Global)
            .into_iter()
            .chain(sessions)
            .collect()
    }

    fn try_wake(&self, source: Source) -> Option<Wake> {
        match source {
            Source::Global(GlobalSource::Input) => match self.input.receiver().try_recv() {
                Ok(event) => Some(Wake::Input(event)),
                Err(flume::TryRecvError::Disconnected) => Some(Wake::InputGone),
                Err(flume::TryRecvError::Empty) => None,
            },
            Source::Global(GlobalSource::Internal) => {
                self.internal_rx.try_recv().ok().map(Wake::Internal)
            }
            Source::Session(i, source) => {
                let rt = &self.sessions[i];
                match source {
                    TabSource::Ui => {
                        let action = rt.ctx.worker.actions.try_recv().ok();
                        action.map(|action| Wake::Ui(i, action))
                    }
                    TabSource::Lines => {
                        let line = rt.handles.events.try_line().ok();
                        line.map(|line| Wake::Line(i, line))
                    }
                    TabSource::Agent => rt
                        .handles
                        .events
                        .try_next()
                        .map(|news| Wake::session(i, news)),
                    TabSource::Shell => rt
                        .handles
                        .events
                        .try_next_shell()
                        .map(|news| Wake::Shell(i, news.into())),
                    TabSource::Changed => {
                        rt.handles.events.take_changed().then_some(Wake::Changed(i))
                    }
                }
            }
        }
    }

    pub(super) async fn wait_for_wake(&self, sources: &[Source]) -> (usize, Wake) {
        async fn wake_of<T>(rx: &flume::Receiver<T>, wake: impl FnOnce(T) -> Wake) -> Wake {
            match rx.recv_async().await {
                Ok(event) => wake(event),
                Err(_) => pending().await,
            }
        }

        let input = self.input.receiver();
        let mut waits: Vec<BoxFuture<'_, Wake>> = sources
            .iter()
            .map(|&source| -> BoxFuture<'_, Wake> {
                match source {
                    Source::Global(GlobalSource::Input) => Box::pin(async {
                        input
                            .recv_async()
                            .await
                            .map_or(Wake::InputGone, Wake::Input)
                    }),
                    Source::Global(GlobalSource::Internal) => {
                        Box::pin(wake_of(&self.internal_rx, Wake::Internal))
                    }
                    Source::Session(i, TabSource::Ui) => {
                        let actions = &self.sessions[i].ctx.worker.actions;
                        Box::pin(wake_of(actions, move |action| Wake::Ui(i, action)))
                    }
                    Source::Session(i, TabSource::Lines) => {
                        let events = &self.sessions[i].handles.events;
                        Box::pin(async move {
                            match events.next_line().await {
                                Some(line) => Wake::Line(i, line),
                                None => pending().await,
                            }
                        })
                    }
                    Source::Session(i, TabSource::Agent) => {
                        let events = &self.sessions[i].handles.events;
                        Box::pin(async move {
                            match events.next().await {
                                Some(news) => Wake::session(i, news),
                                None => pending().await,
                            }
                        })
                    }
                    Source::Session(i, TabSource::Shell) => {
                        let events = &self.sessions[i].handles.events;
                        Box::pin(async move {
                            match events.next_shell().await {
                                Some(news) => Wake::Shell(i, news.into()),
                                None => pending().await,
                            }
                        })
                    }
                    Source::Session(i, TabSource::Changed) => {
                        let events = &self.sessions[i].handles.events;
                        Box::pin(async move {
                            events.changed().await;
                            Wake::Changed(i)
                        })
                    }
                }
            })
            .collect();
        poll_fn(|cx| {
            for offset in 0..waits.len() {
                let turn = (self.next_wake_source + offset) % waits.len();
                if let Poll::Ready(wake) = waits[turn].as_mut().poll(cx) {
                    return Poll::Ready((turn, wake));
                }
            }
            Poll::Pending
        })
        .await
    }
}
