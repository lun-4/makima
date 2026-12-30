//! What the worker has of a session, for tests that look past the client. No
//! production code may use it: there the worker is in another process.

use std::ops::Deref;
use std::sync::Arc;

use makima_agent::session::coordinator::SessionCoordinatorHandle;
use makima_agent::session::{SessionHandle, SessionPersistence};
use makima_agent::tools::ToolContext;
use makima_agent::tools::offload::OffloadStore;
use makima_agent::{AgentId, AgentManagerHandle, AgentRef, EffectiveAgentConfig, SharedMessages};
use makima_domain::id::MakimaId;
use makima_lua::SessionEnding;
use makima_lua::provider_usage::ProviderSlot;
use makima_lua::session_commands::SessionCommands;
use makima_lua::session_host::SessionHost;

use super::RuntimeChannels;
use super::shared_queue::{QueueSender, actor_queue};

const NOT_OPEN: &str = "the host has the session open";

pub(crate) struct LiveSession {
    pub(crate) host: SessionHost,
    pub(crate) session: Arc<SessionHandle>,
    pub(crate) coordinator: SessionCoordinatorHandle,
    pub(crate) commands: SessionCommands,
    pub(crate) checkpoint: SessionPersistence,
    pub(crate) model_slot: Arc<ProviderSlot>,
    pub(crate) history: SharedMessages,
    pub(crate) queue: QueueSender,
    pub(crate) ended: SessionEnding,
    pub(crate) offload: Option<Arc<OffloadStore>>,
    pub(crate) orchestration_template: ToolContext,
}

impl LiveSession {
    pub(crate) fn of(host: &SessionHost, id: MakimaId) -> Self {
        host.with_runtime(id, |runtime| {
            let session = Arc::clone(&runtime.session);
            Self {
                host: host.clone(),
                coordinator: runtime.coordinator.clone(),
                commands: runtime.commands.clone(),
                checkpoint: runtime.checkpoint.clone(),
                model_slot: Arc::clone(&runtime.model_slot),
                history: session.shared_history(),
                queue: actor_queue(Arc::new(session.root().actor().expect("live root"))),
                ended: runtime.ended.clone(),
                offload: session.offload(),
                orchestration_template: session.template().clone(),
                session,
            }
        })
        .expect(NOT_OPEN)
    }

    pub(crate) fn manager_and_root(&self) -> (AgentManagerHandle, AgentId) {
        (self.session.manager.clone(), self.session.root().id())
    }

    /// The agent that {selected} names, while it runs.
    pub(crate) fn live_agent(&self, selected: Option<AgentId>) -> Option<AgentRef> {
        let agent = self.session.manager.lookup(selected?).ok()?;
        agent.validate_live().is_ok().then_some(agent)
    }

    pub(crate) fn config(&self) -> Option<Arc<EffectiveAgentConfig>> {
        self.session.root().effective_config().ok().flatten()
    }
}

impl Deref for RuntimeChannels {
    type Target = LiveSession;

    fn deref(&self) -> &LiveSession {
        &self.live
    }
}
