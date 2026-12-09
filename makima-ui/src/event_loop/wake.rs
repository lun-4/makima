use std::future::{pending, poll_fn};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use color_eyre::Result;

use crossterm::event::Event;
use futures_lite::future::or;
use makima_agent::AgentId;
use makima_agent::actor::{ActorEvent, PreparedModel};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::rewind::RewindOutcome;
use makima_agent::session::SessionEvent;
use makima_lua::UiAction;
use makima_providers::provider::BoxFuture;
use makima_providers::{Model, PreparedProvider};
use makima_storage::id::MakimaId;

use crate::AppSession;
use crate::agent::ProviderChange;
use crate::agent::pending::PendingProvider;
use crate::app::shell::ShellEvent;
use crate::command_runtime::CommandEvent;
use crate::provider_usage::{ProviderIdentity, ProviderUsageFetchId, ProviderUsageFetchResult};

use super::{
    ApprovalStep, EventLoop, GLOBAL_WAKE_SOURCES, NewTab, RuntimeTarget, SESSION_WAKE_SOURCES,
    SessionOpKind, WakeOperation,
};

pub(super) enum InternalEvent {
    AgentWoken {
        runtime: Arc<()>,
        agent: AgentId,
        operation: WakeOperation,
        result: Result<(), String>,
    },
    RewindCommitted {
        runtime: Arc<()>,
        agent: AgentId,
        result: Result<RewindOutcome, String>,
    },
    ModelsDiscovered,
    /// The UI slot's model prepared differently once discovery landed.
    ModelRediscovered {
        spec: String,
        provider: ProviderIdentity,
        model: Model,
    },
    ModelCapabilitiesResolved,
    ProviderUsageFetched {
        fetch_id: ProviderUsageFetchId,
        provider: ProviderIdentity,
        result: ProviderUsageFetchResult,
    },
    /// A coordinator operation dispatched off the event-loop thread has
    /// finished. See [`SessionOpKind`] for why they cannot run inline.
    SessionOp {
        session: MakimaId,
        runtime: Arc<()>,
        kind: SessionOpKind,
        result: Result<(), String>,
    },
    PlanApprovalReady {
        session: MakimaId,
        runtime: Arc<()>,
        request: Arc<()>,
        result: Result<ApprovalStep, String>,
    },
    /// A startup prepare finished; see [`StartupPrepare`].
    StartupPrepared {
        spec: Arc<str>,
        root: bool,
        targets: Vec<(MakimaId, PreparedModel)>,
        result: Result<PreparedModel, String>,
        fallback_waiter: Option<Arc<PendingProvider>>,
    },
    /// A session's model finished preparing off the loop; see
    /// [`EventLoop::bring_up`].
    RuntimePrepared {
        target: RuntimeTarget,
        session: Box<AppSession>,
        result: Result<PreparedProvider, (Arc<str>, ConfigChangeError)>,
    },
    /// A blank tab's provider finished preparing off the loop; see
    /// [`EventLoop::prepare_new_tab`].
    NewTabPrepared {
        session: Box<AppSession>,
        tab: NewTab,
        result: Result<PreparedProvider, ConfigChangeError>,
    },
    SessionHeartbeat(u64),
}

/// One item from any of the event loop's sources; `None` from `next_wake`
/// means the wait timed out (animation/idle tick).
pub(super) enum Wake {
    Input(Event),
    InputGone,
    Ui(UiAction),
    Agent(usize, Box<makima_agent::Envelope>),
    Actor(usize, ActorEvent),
    Shell(usize, ShellEvent),
    Warn(String),
    Command(CommandEvent),
    ProviderChanged(ProviderChange),
    Internal(InternalEvent),
}

impl EventLoop<'_> {
    /// Wait for the next event from any source, or time out so animations
    /// and periodic polls keep running. `Duration::ZERO` drains whatever is
    /// already pending.
    pub(super) fn next_wake(&mut self, timeout: Duration) -> Option<Wake> {
        let count = GLOBAL_WAKE_SOURCES + SESSION_WAKE_SOURCES * self.sessions.len();
        let ready = (0..count).find_map(|offset| {
            let source = (self.next_wake_source + offset) % count;
            self.try_wake(source).map(|wake| (source, wake))
        });
        let (source, wake) = match ready {
            Some(ready) => ready,
            None if timeout.is_zero() => return None,
            None => smol::block_on(or(async { Some(self.wait_for_wake(count).await) }, async {
                smol::Timer::after(timeout).await;
                None
            }))?,
        };
        self.next_wake_source = (source + 1) % count;
        Some(wake)
    }

    pub(super) fn try_wake(&self, source: usize) -> Option<Wake> {
        match source {
            0 => match self.input.receiver().try_recv() {
                Ok(event) => Some(Wake::Input(event)),
                Err(flume::TryRecvError::Disconnected) => Some(Wake::InputGone),
                Err(flume::TryRecvError::Empty) => None,
            },
            1 => self.ui_action_rx.try_recv().ok().map(Wake::Ui),
            2 => self.warn_rx.try_recv().ok().map(Wake::Warn),
            3 => self.command_rx.try_recv().ok().map(Wake::Command),
            4 => self
                .provider_change_rx
                .try_recv()
                .ok()
                .map(Wake::ProviderChanged),
            5 => self.internal_rx.try_recv().ok().map(Wake::Internal),
            _ => {
                let source = source - GLOBAL_WAKE_SOURCES;
                let i = source / SESSION_WAKE_SOURCES;
                let rt = &self.sessions[i];
                match source % SESSION_WAKE_SOURCES {
                    0 => rt
                        .handles
                        .events
                        .try_next()
                        .map(|SessionEvent::Agent(envelope)| Wake::Agent(i, Box::new(envelope))),
                    1 => rt
                        .handles
                        .actor_rx
                        .try_recv()
                        .ok()
                        .map(|ev| Wake::Actor(i, ev)),
                    _ => rt.shell_rx.try_recv().ok().map(|ev| Wake::Shell(i, ev)),
                }
            }
        }
    }

    pub(super) async fn wait_for_wake(&self, count: usize) -> (usize, Wake) {
        async fn recv<T>(rx: &flume::Receiver<T>, wake: impl FnOnce(T) -> Wake) -> Wake {
            match rx.recv_async().await {
                Ok(event) => wake(event),
                Err(_) => pending().await,
            }
        }

        let input = self.input.receiver();
        let mut sources: Vec<BoxFuture<'_, Wake>> = Vec::with_capacity(count);
        sources.extend([
            Box::pin(async {
                input
                    .recv_async()
                    .await
                    .map_or(Wake::InputGone, Wake::Input)
            }) as BoxFuture<'_, Wake>,
            Box::pin(recv(&self.ui_action_rx, Wake::Ui)),
            Box::pin(recv(&self.warn_rx, Wake::Warn)),
            Box::pin(recv(&self.command_rx, Wake::Command)),
            Box::pin(recv(&self.provider_change_rx, Wake::ProviderChanged)),
            Box::pin(recv(&self.internal_rx, Wake::Internal)),
        ]);
        for (i, rt) in self.sessions.iter().enumerate() {
            let events = &rt.handles.events;
            sources.push(Box::pin(async move {
                match events.next().await {
                    Some(SessionEvent::Agent(envelope)) => Wake::Agent(i, Box::new(envelope)),
                    None => pending().await,
                }
            }));
            sources.push(Box::pin(recv(&rt.handles.actor_rx, move |ev| {
                Wake::Actor(i, ev)
            })));
            sources.push(Box::pin(recv(&rt.shell_rx, move |ev| Wake::Shell(i, ev))));
        }
        poll_fn(|cx| {
            for offset in 0..count {
                let i = (self.next_wake_source + offset) % count;
                if let Poll::Ready(wake) = sources[i].as_mut().poll(cx) {
                    return Poll::Ready((i, wake));
                }
            }
            Poll::Pending
        })
        .await
    }
}
