use makima_agent::AgentId;
use makima_agent::manager::AgentIncarnation;
use makima_domain::{ModelId, ModelSelectionPatch};
use makima_lua::{ConfigureChange, Configured, SaveDefaults};

use crate::app::Notice;
use crate::command_runtime::CLOSED_TARGET_ERR;

use super::{EventLoop, InternalEvent, SessionRuntime};

/// The event loop never waits for a config change: it can wait on the actor's
/// queue and on a durable save, and if the actor is itself waiting on the UI
/// (a permission prompt, a question) the wait is circular. The loop keeps
/// rendering, and the follow-up work named here runs when the answer comes.
pub(super) enum SessionOpKind {
    /// The model the root was switched to.
    ModelChanged {
        model: ModelId,
    },
    /// Nothing to tell unless it failed.
    ProviderRefreshed,
    YoloSet,
    /// The projection follows the new mode.
    ModeChanged,
}

/// Asks for {change} on {agent}, and tells the loop as {kind}.
pub(super) fn dispatch_configure(
    runtime: &SessionRuntime,
    agent: AgentId,
    incarnation: Option<AgentIncarnation>,
    change: ConfigureChange,
    kind: SessionOpKind,
    internal_tx: &flume::Sender<InternalEvent>,
) {
    let runtime_generation = runtime.generation;
    let configured = runtime.handles.events.configure(agent, incarnation, change);
    let internal_tx = internal_tx.clone();
    smol::spawn(async move {
        let result = configured.await;
        let _ = internal_tx.send(InternalEvent::SessionOp {
            runtime: runtime_generation,
            kind,
            result,
        });
    })
    .detach();
}

pub(super) fn dispatch_yolo(
    runtime: &SessionRuntime,
    enabled: Option<bool>,
    internal_tx: &flume::Sender<InternalEvent>,
) {
    dispatch_configure(
        runtime,
        runtime.handles.root,
        None,
        ConfigureChange::Yolo { enabled },
        SessionOpKind::YoloSet,
        internal_tx,
    );
}

impl EventLoop<'_> {
    /// The user logged in with {provider}, so the selected agent goes on with
    /// it.
    pub(super) fn refresh_provider(&self, idx: usize, provider: String) {
        let runtime = &self.sessions[idx];
        let target = runtime.app.selected_activation();
        dispatch_configure(
            runtime,
            target
                .as_ref()
                .map_or(runtime.handles.root, |target| target.agent_id),
            target,
            ConfigureChange::UseProvider { provider },
            SessionOpKind::ProviderRefreshed,
            &self.internal_tx,
        );
    }

    pub(super) fn handle_session_op(
        &mut self,
        runtime: u64,
        kind: SessionOpKind,
        result: Result<Configured, String>,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        let runtime = &mut self.sessions[idx];
        match (kind, result) {
            (SessionOpKind::ModelChanged { model }, Ok(_)) => {
                runtime.app.record_recent_model(&model);
            }
            (SessionOpKind::ProviderRefreshed, Ok(_)) => {}
            (SessionOpKind::YoloSet, Ok(configured)) => {
                if let Some(enabled) = configured.enabled {
                    runtime.app.announce_yolo(enabled);
                }
            }
            (SessionOpKind::ModeChanged, Ok(_)) => runtime.settle_plan_approval(),
            (
                SessionOpKind::ModelChanged { .. }
                | SessionOpKind::ProviderRefreshed
                | SessionOpKind::YoloSet
                | SessionOpKind::ModeChanged,
                Err(error),
            ) => runtime.app.notify(Notice::error(error)),
        }
        runtime.follow_config();
    }

    /// Commits {selection} on {target}; on the root, what {save} names is also
    /// saved as the defaults for new sessions.
    pub(super) fn dispatch_model_selection(
        &mut self,
        idx: usize,
        target: Option<AgentIncarnation>,
        selection: ModelSelectionPatch,
        save: SaveDefaults,
    ) {
        let runtime = &self.sessions[idx];
        let generation = runtime.generation;
        let root = runtime.handles.root;
        let root_model = selection.model_id().filter(|_| {
            target
                .as_ref()
                .is_some_and(|target| target.agent_id == root)
        });
        let configured = target.map(|target| {
            runtime.handles.events.configure(
                target.agent_id,
                Some(target),
                ConfigureChange::Model { selection, save },
            )
        });
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = match configured {
                Some(configured) => configured.await,
                None => Err(CLOSED_TARGET_ERR.to_owned()),
            };
            let tell = |kind, result| {
                let _ = internal_tx.send(InternalEvent::SessionOp {
                    runtime: generation,
                    kind,
                    result,
                });
            };
            if let (Ok(configured), Some(model)) = (&result, root_model) {
                tell(
                    SessionOpKind::ModelChanged { model },
                    Ok(configured.clone()),
                );
            }
            tell(SessionOpKind::ProviderRefreshed, result);
        })
        .detach();
    }
}
