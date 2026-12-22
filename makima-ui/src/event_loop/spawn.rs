use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::AgentConfig;
#[cfg(test)]
use makima_agent::session::coordinator::ModelPreparer;
use makima_config::UiConfig;
use makima_config::project::TrustQuestion;
use makima_domain::ModelPolicy;
#[cfg(test)]
use makima_lua::session_host::SessionHost;
use makima_lua::session_host::{Refusal, session_has_content};
use makima_lua::{
    BarReader, CloseReason, HintReader, KeymapReader, LuaPort, McpReader, OpenParams,
    OpenedSession, SessionClient, ToastReader, ToolHeader,
};
use makima_storage::StateDir;
use tracing::warn;

use crate::agent::RuntimeChannels;
#[cfg(test)]
use crate::agent::live::LiveSession;
use crate::app::App;
use crate::command_runtime::CommandRuntime;

use super::SessionRuntime;

const NO_CONFIG_ERR: &str = "the worker did not describe the session it opened";

/// What every tab is made with.
#[derive(Clone)]
pub(super) struct TabCtx {
    /// Of this client, for its input history, recent models and trusted
    /// folders. Sessions are the worker's.
    pub(super) storage: StateDir,
    pub(super) config: AgentConfig,
    pub(super) ui_config: UiConfig,
    pub(super) input_history_size: usize,
    pub(super) keymap_reader: KeymapReader,
    pub(super) hint_reader: HintReader,
    pub(super) bar_reader: BarReader,
    pub(super) toast_reader: ToastReader,
    pub(super) mcp_reader: McpReader,
    pub(super) lua_event_handle: LuaPort,
    pub(super) model_policy: Arc<ModelPolicy>,
    pub(super) command_runtime: Arc<CommandRuntime>,
    pub(super) trust_question: Option<TrustQuestion>,
    /// The worker's sessions, for tests that look past the client.
    #[cfg(test)]
    pub(super) host: SessionHost,
    /// What {host} prepares models with, for tests to replace.
    #[cfg(test)]
    pub(super) preparer: Arc<std::sync::Mutex<ModelPreparer>>,
}

/// A session this client follows, before it has a tab.
struct Followed {
    opened: OpenedSession,
    client: SessionClient,
    headers: Vec<ToolHeader>,
}

impl TabCtx {
    /// Has the worker open a session, and resolves with all that its first
    /// frame needs. Its agents wait until [`SessionRuntime::activate_deferred`].
    pub(super) fn open(
        &self,
        params: OpenParams,
    ) -> impl Future<Output = Result<Box<SessionRuntime>, Refusal>> + Send + 'static + use<> {
        let opening = self.lua_event_handle.open_session(params);
        let ctx = self.clone();
        async move { ctx.attach(opening.await?).await }
    }

    pub(super) async fn attach(
        self,
        opened: OpenedSession,
    ) -> Result<Box<SessionRuntime>, Refusal> {
        let id = opened.session_id;
        let port = self.lua_event_handle.clone();
        let attached = match self.follow(opened).await {
            // Reading a long transcript takes a while, so it is done here.
            Ok(followed) => smol::unblock(move || self.runtime(followed)).await,
            Err(error) => Err(eyre!(error)),
        };
        attached.map(Box::new).map_err(|error| {
            drop(port.close_session(id, CloseReason::Unused));
            error.to_string().into()
        })
    }

    async fn follow(&self, opened: OpenedSession) -> Result<Followed, String> {
        let port = &self.lua_event_handle;
        let client = port.subscribe(opened.session_id.to_string()).await?;
        let headers = if opened.resumed {
            let headers = client.tool_headers(None).await;
            headers
                .inspect_err(|error| warn!(%error, "tool calls are headed by their names"))
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        Ok(Followed {
            opened,
            client,
            headers,
        })
    }

    fn runtime(&self, followed: Followed) -> Result<SessionRuntime> {
        let Followed {
            opened,
            client,
            headers,
        } = followed;
        let OpenedSession {
            session_id,
            root,
            resumed: _,
            warnings,
        } = opened;
        let projection = client.projection()?;
        let config = client.config(root).ok_or_else(|| eyre!(NO_CONFIG_ERR))?;
        let resumed = session_has_content(&projection);
        let mut app = App::prepare(
            config,
            &self.config,
            projection,
            self.storage.clone(),
            self.mcp_reader.clone(),
            self.keymap_reader.clone(),
            self.hint_reader.clone(),
            self.bar_reader.clone(),
            self.toast_reader.clone(),
            self.ui_config.clone(),
            self.input_history_size,
            self.lua_event_handle.clone(),
            Arc::clone(&self.model_policy),
            crate::theme::default_provider().clone(),
            Arc::clone(&self.command_runtime),
        )?;
        app.trust_question.clone_from(&self.trust_question);
        app.know_tool_headers(headers);
        let handles = RuntimeChannels {
            events: client,
            root,
            #[cfg(test)]
            live: LiveSession::of(&self.host, session_id),
        };
        handles.apply_to_app(&mut app);
        Ok(SessionRuntime::new(
            session_id, app, handles, resumed, warnings,
        ))
    }
}
