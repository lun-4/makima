//! What runs the sessions behind the tabs: one host in this process for
//! makima's own, and a worker of the daemon for each of its threads.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

use makima_agent::AgentConfig;
use makima_config::env::ClientEnv;
use makima_config::project::TrustQuestion;
use makima_config::{StorageConfig, UiConfig};
use makima_domain::{LockExt, ModelPolicy};
use makima_lua::{Frontend, LuaPort, SessionElsewhere, UiAction, tty_size};
use makima_providers::ModelId;
use makima_storage::store::StoreStatus;

/// Starts what runs the sessions of this process.
pub trait Launcher: Send + Sync {
    /// Blocks until it can be asked for a session. It starts blank ones on
    /// {fallback} when the user saved no model that can be used.
    fn launch(&self, fallback: Option<ModelId>) -> Result<TabWorker, String>;
}

/// A worker that a client is connected to. The sessions of this process end
/// with the frontend, and those of a daemon go on.
pub struct TabWorker {
    pub frontend: Frontend,
    pub setup: WorkerSetup,
}

impl TabWorker {
    /// Connects to a session that runs elsewhere. Blocks.
    pub fn of_elsewhere(session: SessionElsewhere) -> Result<Self, String> {
        let SessionElsewhere { passage, gone, .. } = session;
        let frontend = Frontend::through(passage, gone).map_err(|error| error.to_string())?;
        Ok(Self {
            frontend,
            setup: WorkerSetup::of_elsewhere(),
        })
    }
}

/// What the worker read from the configuration for its client.
pub struct WorkerSetup {
    pub config: AgentConfig,
    pub ui_config: UiConfig,
    pub input_history_size: usize,
    pub env: ClientEnv,
    pub model_policy: ModelPolicy,
    pub trust_question: Option<TrustQuestion>,
    pub needs_login: bool,
    pub notice: Option<String>,
    pub warnings: Vec<String>,
    /// A daemon runs it for one thread, which goes on without this client.
    pub is_daemons: bool,
}

impl WorkerSetup {
    /// For a session that runs elsewhere. Its worker has read the configuration of its own machine,
    /// and this client none, as that takes a Lua VM.
    #[must_use]
    pub fn of_elsewhere() -> Self {
        Self {
            config: AgentConfig::default(),
            ui_config: ui_config_elsewhere(),
            input_history_size: StorageConfig::default().input_history_size,
            env: ClientEnv::of_global_file(),
            model_policy: ModelPolicy::default(),
            trust_question: None,
            needs_login: false,
            notice: None,
            warnings: Vec::new(),
            is_daemons: true,
        }
    }
}

/// How a session is drawn that runs elsewhere.
#[must_use]
pub fn ui_config_elsewhere() -> UiConfig {
    UiConfig {
        // Every frame of it would cross the network.
        splash_animation: false,
        ..UiConfig::default()
    }
}

/// A tab's end of its worker. Clones share it.
#[derive(Clone)]
pub(crate) struct WorkerLink {
    /// Tells the workers apart.
    id: u64,
    pub(crate) actions: flume::Receiver<UiAction>,
    /// The theme generation the worker has.
    appearance: Arc<Mutex<Option<u64>>>,
    /// The size of the terminal that it knows, in columns and rows.
    screen: Arc<Mutex<Option<(u16, u16)>>>,
    pub(crate) state: Arc<Mutex<WorkerState>>,
    attached: Option<Arc<Attached>>,
}

/// How a worker is, as far as its client heard. The tabs that share it share
/// this.
#[derive(Debug)]
pub(crate) struct WorkerState {
    pub(crate) storage: StoreStatus,
    /// Why the store turns the worker away.
    pub(crate) refusal: Option<String>,
    /// See [`WorkerSetup::is_daemons`].
    pub(crate) is_daemons: bool,
    /// It is gone for good, and the client noticed.
    pub(crate) is_lost: bool,
    /// What its plugins named the terminal window.
    pub(crate) window_title: Option<String>,
}

impl Default for WorkerState {
    fn default() -> Self {
        Self {
            storage: StoreStatus::Connected,
            refusal: None,
            is_daemons: false,
            is_lost: false,
            window_title: None,
        }
    }
}

/// `None` once it was let go.
struct Attached(Mutex<Option<Frontend>>);

impl WorkerLink {
    pub(crate) fn new(frontend: Frontend) -> Self {
        let actions = frontend.actions();
        Self {
            attached: Some(Arc::new(Attached(Mutex::new(Some(frontend))))),
            ..Self::unattached(actions)
        }
    }

    /// Without a worker behind it, as in most tests.
    pub(crate) fn unattached(actions: flume::Receiver<UiAction>) -> Self {
        static NEXT_LINK: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT_LINK.fetch_add(1, Ordering::Relaxed),
            actions,
            appearance: Arc::default(),
            screen: Arc::default(),
            state: Arc::default(),
            attached: None,
        }
    }

    pub(crate) fn is_same(&self, other: &Self) -> bool {
        self.id == other.id
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, WorkerState> {
        self.state.lock_unpoisoned()
    }

    /// Whether nobody answers on {port} any more, for good.
    pub(crate) fn is_gone(&self, port: &LuaPort) -> bool {
        self.attached.is_some() && port.is_disconnected()
    }

    /// Lets go of the worker. Blocks until one of this process saved and
    /// released its sessions and unloaded its plugins.
    pub(crate) fn end(&self) {
        if let Some(attached) = &self.attached {
            let frontend = attached.0.lock_unpoisoned().take();
            drop(frontend);
        }
    }

    /// The worker draws finished tool bodies in our colours, so it hears of a
    /// new theme before the frame that asks for them.
    pub(crate) fn publish_appearance(&self, port: &LuaPort, ui_config: &UiConfig) {
        let generation = makima_highlight::theme_generation();
        if self.appearance.lock_unpoisoned().replace(generation) != Some(generation) {
            port.set_appearance(ui_config.tool_output_lines);
        }
    }

    /// Its plugins wrap text and place windows by it, and it has no terminal.
    pub(crate) fn publish_screen(&self, port: &LuaPort) {
        let Some(size) = tty_size() else {
            return;
        };
        if self.screen.lock_unpoisoned().replace(size) != Some(size) {
            port.set_screen(size);
        }
    }
}

/// Off the calling thread, which may be the UI loop: saving takes a while.
impl Drop for Attached {
    fn drop(&mut self) {
        if let Some(frontend) = self.0.lock_unpoisoned().take() {
            thread::spawn(move || drop(frontend));
        }
    }
}
