use std::sync::{Arc, Mutex};

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::AgentConfig;
use makima_config::UiConfig;
use makima_config::env::ClientEnv;
use makima_config::project::TrustQuestion;
use makima_domain::{LockExt, ModelId, ModelPolicy};
use makima_lua::session_host::Refusal;
use makima_lua::{
    BarReader, CloseReason, Following, HintReader, KeymapReader, LuaPort, McpReader, OpenParams,
    OpenedSession, ToastReader,
};

use crate::agent::RuntimeChannels;
#[cfg(test)]
use crate::agent::live::LiveSession;
use crate::app::outbox::Outbox;
use crate::app::{App, Mode};
use crate::command_runtime::CommandRuntime;
use crate::components::arg_completion::ThemeCompletion;
use crate::workers::{TabWorker, WorkerLink, WorkerSetup};

use super::SessionRuntime;
#[cfg(test)]
use super::tests::WorkerFixture;

const UNREAD_ERR: &str = "a record of the session could not be read";
const NO_CONFIG_ERR: &str = "the worker did not describe the session it opened";

/// What a tab is made with: its worker, and what that read for its tabs.
#[derive(Clone)]
pub(super) struct TabCtx {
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
    #[cfg(test)]
    pub(super) fixture: Option<WorkerFixture>,
}

/// A session this client follows, before it has a tab.
struct Followed {
    opened: OpenedSession,
    following: Following,
}

/// What a worker has to tell when it starts.
pub(super) struct Greeting {
    pub(super) needs_login: bool,
    pub(super) notice: Option<String>,
    pub(super) warnings: Vec<String>,
}

/// Starts a host for the sessions of this process, which starts blank ones on
/// the given model when the user saved none. Blocks until it is there.
pub(super) type StartWorker =
    Arc<dyn Fn(Option<ModelId>) -> Result<(TabCtx, Greeting), String> + Send + Sync>;

/// The host that all of makima's own sessions share. It starts with the first
/// of them: a makima that only shows threads of the daemon runs nothing of its
/// folder.
#[derive(Clone)]
pub(super) struct OwnWorker {
    pub(super) start: StartWorker,
    running: Arc<Mutex<Option<TabCtx>>>,
}

impl OwnWorker {
    pub(super) fn new(start: StartWorker, running: Option<TabCtx>) -> Self {
        Self {
            start,
            running: Arc::new(Mutex::new(running)),
        }
    }

    /// The one that runs, or else a new one with what it has to tell. Blocks.
    pub(super) fn get(&self, fallback: ModelId) -> Result<(TabCtx, Option<Greeting>), String> {
        let mut running = self.running.lock_unpoisoned();
        if let Some(ctx) = &*running {
            if !ctx.worker.is_gone(&ctx.lua_event_handle) {
                return Ok((ctx.clone(), None));
            }
            // Its sessions are free only then.
            ctx.worker.end();
        }
        *running = None;
        let (ctx, greeting) = (self.start)(Some(fallback))?;
        *running = Some(ctx.clone());
        Ok((ctx, Some(greeting)))
    }
}

impl TabCtx {
    pub(super) fn new(worker: TabWorker) -> (Self, Greeting) {
        let TabWorker { frontend, setup } = worker;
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
            is_daemons,
        } = setup;
        let surfaces = frontend.surfaces();
        let port = frontend.port();
        port.set_clock_format(crate::clock::resolved(ui_config.clock_format));
        let themes = Arc::new(ThemeCompletion::new(
            crate::theme::default_provider().clone(),
        ));
        let worker = WorkerLink::new(frontend);
        worker.state().is_daemons = is_daemons;
        let ctx = Self {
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
            worker,
            #[cfg(test)]
            fixture: None,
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
        self.worker.publish_screen(&self.lua_event_handle);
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
            // Reading a long journal takes a while, so it is done here, while the worker reads it out.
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
        let following = port.follow(opened.session_id.to_string()).await?;
        Ok(Followed { opened, following })
    }

    fn runtime(&self, followed: Followed) -> Result<SessionRuntime> {
        let Followed {
            opened,
            following: Following { client, replayed },
        } = followed;
        let OpenedSession {
            session_id,
            root,
            resumed: _,
            plan_missing,
            warnings,
            lease: _,
        } = opened;
        let outbox = Outbox::replayed(&client, &replayed).map_err(|error| eyre!(error))?;
        let saved = outbox.saved();
        if saved.is_unread() {
            return Err(eyre!(UNREAD_ERR));
        }
        let config = outbox.config(root).ok_or_else(|| eyre!(NO_CONFIG_ERR))?;
        let resumed = !App::is_blank_as(saved, Mode::from(&config.mode));
        let mut app = App::prepare(
            config,
            &self.config,
            session_id,
            saved,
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
        let handles = RuntimeChannels {
            events: client,
            root,
            #[cfg(test)]
            live: LiveSession::of(self.host(), session_id),
        };
        // Before the saved parts are shown, so that their calls are left to the restore.
        if resumed {
            app.hold_draft();
        }
        handles.apply_to_app(&mut app, outbox);
        Ok(SessionRuntime::new(
            session_id,
            self.clone(),
            app,
            handles,
            warnings,
        ))
    }
}
