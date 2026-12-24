use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::AgentConfig;
#[cfg(test)]
use makima_agent::session::coordinator::ModelPreparer;
use makima_config::UiConfig;
use makima_config::env::ClientEnv;
use makima_config::project::TrustQuestion;
use makima_domain::{ModelId, ModelPolicy};
#[cfg(test)]
use makima_lua::session_host::SessionHost;
use makima_lua::session_host::{Refusal, session_has_content};
use makima_lua::{
    BarReader, CloseReason, HintReader, KeymapReader, LuaPort, McpReader, OpenParams,
    OpenedSession, SessionClient, ToastReader, ToolHeader,
};
#[cfg(test)]
use makima_storage::StateDir;
use tracing::warn;

use crate::agent::RuntimeChannels;
#[cfg(test)]
use crate::agent::live::LiveSession;
use crate::app::App;
use crate::command_runtime::CommandRuntime;
use crate::components::arg_completion::ThemeCompletion;
use crate::workers::{TabWorker, WorkerLink, WorkerSetup};

use super::SessionRuntime;

const NO_CONFIG_ERR: &str = "the worker did not describe the session it opened";

/// What a tab is made with: its worker, and what that read for the tab.
#[derive(Clone)]
pub(super) struct TabCtx {
    /// The worker's, for tests that look past the client.
    #[cfg(test)]
    pub(super) storage: StateDir,
    pub(super) config: AgentConfig,
    pub(super) ui_config: UiConfig,
    pub(super) env: ClientEnv,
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
    pub(super) worker: WorkerLink,
    /// The worker's sessions, for tests that look past the client.
    #[cfg(test)]
    pub(super) host: SessionHost,
    /// What {host} prepares models with, for tests to replace.
    #[cfg(test)]
    pub(super) preparer: Arc<std::sync::Mutex<ModelPreparer>>,
}

/// Tests make a context around a worker they can look into.
#[cfg(test)]
fn no_fixture() -> (StateDir, SessionHost, Arc<std::sync::Mutex<ModelPreparer>>) {
    unimplemented!("a test has no worker process")
}

/// A session this client follows, before it has a tab.
struct Followed {
    opened: OpenedSession,
    client: SessionClient,
    headers: Vec<ToolHeader>,
}

/// What a worker has to tell when it starts.
pub(super) struct Greeting {
    pub(super) needs_login: bool,
    pub(super) notice: Option<String>,
    pub(super) warnings: Vec<String>,
}

/// Starts a worker for another tab, which starts blank sessions on the given
/// model when the user saved none. Blocks until it is there.
pub(super) type StartWorker =
    Arc<dyn Fn(Option<ModelId>) -> Result<(TabCtx, Greeting), String> + Send + Sync>;

impl TabCtx {
    pub(super) fn new(worker: TabWorker) -> (Self, Greeting) {
        let TabWorker {
            frontend,
            setup,
            process,
        } = worker;
        let WorkerSetup {
            config,
            ui_config,
            input_history_size,
            env,
            model_policy,
            trust_question,
            needs_login,
            notice,
            warnings,
        } = setup;
        #[cfg(test)]
        let (storage, host, preparer) = no_fixture();
        let surfaces = frontend.surfaces();
        let port = frontend.port();
        port.set_clock_format(crate::clock::resolved(ui_config.clock_format));
        let themes = Arc::new(ThemeCompletion::new(
            crate::theme::default_provider().clone(),
        ));
        let ctx = Self {
            #[cfg(test)]
            storage,
            config,
            ui_config,
            env,
            input_history_size,
            keymap_reader: surfaces.keymaps,
            hint_reader: surfaces.hints,
            bar_reader: surfaces.bars,
            toast_reader: surfaces.toasts,
            mcp_reader: surfaces.mcp,
            lua_event_handle: port,
            model_policy: Arc::new(model_policy),
            command_runtime: Arc::new(CommandRuntime::new(surfaces.commands, themes)),
            trust_question,
            worker: WorkerLink::new(frontend, process),
            #[cfg(test)]
            host,
            #[cfg(test)]
            preparer,
        };
        let greeting = Greeting {
            needs_login,
            notice,
            warnings,
        };
        (ctx, greeting)
    }

    pub(super) fn publish_appearance(&self) {
        self.worker
            .publish_appearance(&self.lua_event_handle, &self.ui_config);
    }

    /// Has the worker open a session, and resolves with all that its first
    /// frame needs. Its agents wait until [`SessionRuntime::activate_deferred`].
    pub(super) fn open(
        &self,
        params: OpenParams,
    ) -> impl Future<Output = Result<Box<SessionRuntime>, Refusal>> + Send + 'static + use<> {
        self.publish_appearance();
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
            plan_missing,
            warnings,
            lease: _,
        } = opened;
        let projection = client.projection()?;
        let config = client.config(root).ok_or_else(|| eyre!(NO_CONFIG_ERR))?;
        let resumed = session_has_content(&projection);
        let mut app = App::prepare(
            config,
            &self.config,
            projection,
            plan_missing,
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
        app.worker = Arc::clone(&self.worker.state);
        app.know_tool_headers(headers);
        let handles = RuntimeChannels {
            events: client,
            root,
            #[cfg(test)]
            live: LiveSession::of(&self.host, session_id),
        };
        handles.apply_to_app(&mut app);
        Ok(SessionRuntime::new(
            session_id,
            self.clone(),
            app,
            handles,
            resumed,
            warnings,
        ))
    }
}
