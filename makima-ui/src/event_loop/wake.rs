use std::future::{pending, poll_fn};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use color_eyre::Result;

use crossterm::event::Event;
use futures_lite::future::or;
use makima_agent::AgentId;
use makima_agent::actor::{ActorEvent, ActorIdentity};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::rewind::RewindOutcome;
use makima_agent::session::SessionEvent;
use makima_domain::id::MakimaId;
use makima_lua::{UiAction, UiReply};
use makima_providers::provider::BoxFuture;
use makima_providers::{Model, ModelId, PreparedProvider};
use makima_storage::defaults::SavedDefaults;
use makima_storage::sessions::SessionError;
use makima_storage::store::{HistoryEntry, StoreStatus};

use crate::AppSession;
use crate::agent::ProviderChanged;
use crate::agent::pending::PendingProvider;
use crate::app::shell::ShellEvent;
use crate::command_runtime::CommandEvent;
use crate::components::SessionReplacementRequest;
use crate::provider_usage::{ProviderIdentity, ProviderUsageFetchId, ProviderUsageFetchResult};

use super::runtime::StoreFailure;
use super::{
    ApprovalStep, EventLoop, NewTab, Opening, RuntimeTarget, SessionOpKind, SessionRuntime,
    WakeOperation,
};

pub(super) enum InternalEvent {
    /// The store went away or came back; `refusal` is why the server turns
    /// this makima away, when it does.
    StorageStatus {
        status: StoreStatus,
        refusal: Option<String>,
    },
    AgentWoken {
        runtime: ActorIdentity,
        agent: AgentId,
        operation: WakeOperation,
        result: Result<(), String>,
    },
    RewindCommitted {
        runtime: ActorIdentity,
        agent: AgentId,
        result: Result<RewindOutcome, String>,
    },
    ModelsDiscovered,
    /// The UI slot's model prepared differently once discovery landed.
    ModelRediscovered {
        id: ModelId,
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
        runtime: ActorIdentity,
        kind: SessionOpKind,
        result: Result<(), String>,
    },
    PlanApprovalReady {
        session: MakimaId,
        runtime: ActorIdentity,
        request: Arc<()>,
        result: Result<ApprovalStep, String>,
    },
    /// A startup prepare finished; see [`StartupPrepare`](super::models::StartupPrepare).
    StartupPrepared {
        model: ModelId,
        root: bool,
        targets: Vec<(MakimaId, PreparedProvider)>,
        result: Result<PreparedProvider, String>,
        fallback_waiter: Option<Arc<PendingProvider>>,
    },
    /// A reset's saved defaults were read off the loop; see
    /// [`EventLoop::request_replacement`].
    ResetDefaultsRead {
        runtime: ActorIdentity,
        request: Box<SessionReplacementRequest>,
        defaults: SavedDefaults,
    },
    /// A session's model finished preparing off the loop; see
    /// [`EventLoop::bring_up`].
    RuntimePrepared {
        target: RuntimeTarget,
        session: Box<AppSession>,
        result: Result<PreparedProvider, (ModelId, ConfigChangeError)>,
    },
    /// A blank tab's saved default model was read off the loop; see
    /// [`EventLoop::open_new_tab`].
    NewTabDefaultsRead {
        tab: NewTab,
        saved: Option<ModelId>,
    },
    /// A runtime was opened and published off the loop; see
    /// [`EventLoop::open_off_loop`].
    RuntimeOpened {
        opening: Opening,
        result: Result<Box<SessionRuntime>, String>,
    },
    /// A blank tab's provider finished preparing off the loop; see
    /// [`EventLoop::prepare_new_tab`].
    NewTabPrepared {
        session: Box<AppSession>,
        tab: NewTab,
        result: Result<PreparedProvider, ConfigChangeError>,
    },
    SessionHeartbeat(u64),
    /// A stored planning session loaded off the loop; see
    /// [`EventLoop::back_to_planning`].
    PlanningLoaded {
        runtime: ActorIdentity,
        id: MakimaId,
        result: Result<Box<AppSession>, SessionError>,
    },
    /// A stored session to focus loaded off the loop, with whether a live
    /// process elsewhere holds it; see [`EventLoop::request_focus`].
    FocusLoaded {
        id: MakimaId,
        reply: flume::Sender<UiReply>,
        result: Result<(Box<AppSession>, bool), StoreFailure>,
    },
    /// The store answered `makima.input_history.list`.
    PromptsListed {
        listed: Result<Arc<Vec<HistoryEntry>>, String>,
        reply_tx: flume::Sender<Result<Arc<Vec<HistoryEntry>>, String>>,
    },
    /// The store answered `makima.input_history.remove`.
    PromptRemoved {
        id: u64,
        removed: Result<bool, String>,
        reply_tx: flume::Sender<Result<bool, String>>,
    },
    /// A store failure from work off the loop the user must see.
    StorageFlash(String),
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
    ProviderChanged,
    Internal(InternalEvent),
}

/// The loop-wide channels, in the order a wake rotates through them.
#[derive(Clone, Copy)]
pub(super) enum GlobalSource {
    Input,
    Ui,
    Warn,
    Command,
    ProviderChanged,
    Internal,
}

impl GlobalSource {
    const ALL: [Self; 6] = [
        Self::Input,
        Self::Ui,
        Self::Warn,
        Self::Command,
        Self::ProviderChanged,
        Self::Internal,
    ];
}

/// The channels every session runtime owns.
#[derive(Clone, Copy)]
pub(super) enum SessionSource {
    Agent,
    Actor,
    Shell,
}

impl SessionSource {
    const ALL: [Self; 3] = [Self::Agent, Self::Actor, Self::Shell];
}

#[derive(Clone, Copy)]
pub(super) enum Source {
    Global(GlobalSource),
    Session(usize, SessionSource),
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
            .flat_map(|index| SessionSource::ALL.map(|source| Source::Session(index, source)));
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
            Source::Global(GlobalSource::Ui) => self.ui_action_rx.try_recv().ok().map(Wake::Ui),
            Source::Global(GlobalSource::Warn) => self.warn_rx.try_recv().ok().map(Wake::Warn),
            Source::Global(GlobalSource::Command) => {
                self.command_rx.try_recv().ok().map(Wake::Command)
            }
            Source::Global(GlobalSource::ProviderChanged) => self
                .provider_change_rx
                .try_recv()
                .ok()
                .map(|ProviderChanged| Wake::ProviderChanged),
            Source::Global(GlobalSource::Internal) => {
                self.internal_rx.try_recv().ok().map(Wake::Internal)
            }
            Source::Session(i, source) => {
                let rt = &self.sessions[i];
                match source {
                    SessionSource::Agent => rt
                        .handles
                        .events
                        .try_next()
                        .map(|SessionEvent::Agent(envelope)| Wake::Agent(i, Box::new(envelope))),
                    SessionSource::Actor => rt
                        .handles
                        .actor_rx
                        .try_recv()
                        .ok()
                        .map(|ev| Wake::Actor(i, ev)),
                    SessionSource::Shell => {
                        rt.shell_rx.try_recv().ok().map(|ev| Wake::Shell(i, ev))
                    }
                }
            }
        }
    }

    pub(super) async fn wait_for_wake(&self, sources: &[Source]) -> (usize, Wake) {
        async fn recv<T>(rx: &flume::Receiver<T>, wake: impl FnOnce(T) -> Wake) -> Wake {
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
                    Source::Global(GlobalSource::Ui) => {
                        Box::pin(recv(&self.ui_action_rx, Wake::Ui))
                    }
                    Source::Global(GlobalSource::Warn) => Box::pin(recv(&self.warn_rx, Wake::Warn)),
                    Source::Global(GlobalSource::Command) => {
                        Box::pin(recv(&self.command_rx, Wake::Command))
                    }
                    Source::Global(GlobalSource::ProviderChanged) => {
                        Box::pin(recv(&self.provider_change_rx, |ProviderChanged| {
                            Wake::ProviderChanged
                        }))
                    }
                    Source::Global(GlobalSource::Internal) => {
                        Box::pin(recv(&self.internal_rx, Wake::Internal))
                    }
                    Source::Session(i, SessionSource::Agent) => {
                        let events = &self.sessions[i].handles.events;
                        Box::pin(async move {
                            match events.next().await {
                                Some(SessionEvent::Agent(envelope)) => {
                                    Wake::Agent(i, Box::new(envelope))
                                }
                                None => pending().await,
                            }
                        })
                    }
                    Source::Session(i, SessionSource::Actor) => {
                        Box::pin(recv(&self.sessions[i].handles.actor_rx, move |ev| {
                            Wake::Actor(i, ev)
                        }))
                    }
                    Source::Session(i, SessionSource::Shell) => {
                        Box::pin(recv(&self.sessions[i].shell_rx, move |ev| {
                            Wake::Shell(i, ev)
                        }))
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
