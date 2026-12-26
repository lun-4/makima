//! What a worker of the daemon does not say of itself.

use std::time::Instant;

use makima_config::env::ClientEnv;
use makima_config::{AgentConfig, StorageConfig, UiConfig};
use makima_domain::ModelPolicy;
use makima_lua::Handover;

use crate::workers::{WorkerProcess, WorkerSetup};

/// How a thread is drawn.
pub(super) fn ui_config() -> UiConfig {
    UiConfig {
        // Every frame of it would cross the network.
        splash_animation: false,
        ..UiConfig::default()
    }
}

/// How a thread is drawn in a tab. Its worker has read the configuration of its own
/// machine, and this client none, as that takes a Lua VM.
pub(super) fn setup() -> WorkerSetup {
    WorkerSetup {
        config: AgentConfig::default(),
        ui_config: ui_config(),
        input_history_size: StorageConfig::default().input_history_size,
        env: ClientEnv::of_global_file(),
        model_policy: ModelPolicy::default(),
        trust_question: None,
        needs_login: false,
        notice: None,
        warnings: Vec::new(),
        handover: Handover::Done,
    }
}

/// The daemon's worker, which is not this client's to end.
pub(super) struct Elsewhere;

impl WorkerProcess for Elsewhere {
    fn ended(&self) -> Option<String> {
        None
    }

    fn end(&self, _deadline: Instant) -> bool {
        true
    }

    fn release(&self) {}
}
