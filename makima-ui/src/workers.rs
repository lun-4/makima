//! The worker processes behind the tabs. Each tab has one of its own, which
//! ends with the last thing that holds it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use makima_agent::AgentConfig;
use makima_config::UiConfig;
use makima_config::env::ClientEnv;
use makima_config::project::TrustQuestion;
use makima_domain::{LockExt, ModelPolicy};
use makima_lua::session_host::SHUTDOWN_LIMIT;
use makima_lua::{Frontend, Handover, LuaPort, UiAction, tty_size};
use makima_providers::ModelId;
use makima_storage::store::StoreStatus;
use tracing::warn;

/// How long a worker that was let go gets to save, release and exit.
const EXIT_TIMEOUT: Duration = SHUTDOWN_LIMIT.saturating_add(Duration::from_secs(3));

/// Starts a worker process for each tab.
pub trait Launcher: Send + Sync {
    /// Blocks until the worker can be asked for a session. It starts blank
    /// ones on {fallback} when the user saved no model that can be used.
    fn launch(&self, fallback: Option<ModelId>) -> Result<TabWorker, String>;
}

pub trait WorkerProcess: Send + Sync {
    /// Why the process is over, once it is.
    fn ended(&self) -> Option<String>;
    /// Lets go of the worker, which saves and exits. Blocks until it did, or
    /// until {deadline} had it killed. False when it was killed.
    fn end(&self, deadline: Instant) -> bool;
    /// The worker goes with a daemon now, so {end} leaves it alone.
    fn release(&self);
}

/// A worker that a client is connected to.
pub struct TabWorker {
    pub frontend: Frontend,
    pub setup: WorkerSetup,
    pub process: Arc<dyn WorkerProcess>,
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
    /// `Done` for a worker that a daemon had before this client came.
    pub handover: Handover,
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
    pub(crate) handover: Handover,
    /// It is gone for good, and the client noticed.
    pub(crate) is_lost: bool,
}

impl Default for WorkerState {
    fn default() -> Self {
        Self {
            storage: StoreStatus::Connected,
            refusal: None,
            handover: Handover::None,
            is_lost: false,
        }
    }
}

impl WorkerState {
    /// The daemon runs it for the one session that it has.
    pub(crate) fn is_daemons(&self) -> bool {
        self.handover == Handover::Done
    }
}

struct Attached {
    /// Taken on drop.
    frontend: Mutex<Option<Frontend>>,
    process: Arc<dyn WorkerProcess>,
}

impl WorkerLink {
    pub(crate) fn new(frontend: Frontend, process: Arc<dyn WorkerProcess>) -> Self {
        let actions = frontend.actions();
        let attached = Attached {
            frontend: Mutex::new(Some(frontend)),
            process,
        };
        Self {
            attached: Some(Arc::new(attached)),
            ..Self::unattached(actions)
        }
    }

    /// Without a process behind it, as in most tests.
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

    /// Why nobody answers on {port} any more, once that is so for good.
    pub(crate) fn lost(&self, port: &LuaPort) -> Option<String> {
        const CONNECTION_LOST: &str = "the connection to it was lost";
        let attached = self.attached.as_ref()?;
        port.is_disconnected()
            .then(|| attached.process.ended())
            .map(|ended| ended.unwrap_or_else(|| CONNECTION_LOST.to_owned()))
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

    /// See [`WorkerProcess::release`].
    pub(crate) fn release(&self) {
        if let Some(attached) = &self.attached {
            attached.process.release();
        }
    }

    /// Has the process killed at {deadline} unless it is over by then.
    pub(crate) fn end_by(&self, deadline: Instant) -> bool {
        self.attached
            .as_ref()
            .is_none_or(|attached| attached.process.end(deadline))
    }
}

/// Off the calling thread, which may be the UI loop: a worker takes a while to
/// save.
impl Drop for Attached {
    fn drop(&mut self) {
        let frontend = self.frontend.lock_unpoisoned().take();
        let process = Arc::clone(&self.process);
        thread::spawn(move || {
            drop(frontend);
            if !process.end(Instant::now() + EXIT_TIMEOUT) {
                warn!("a session worker did not exit in time and was killed");
            }
        });
    }
}
