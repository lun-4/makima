//! What runs sessions in this process, for the TUI and for `makima worker`. No
//! other module of the binary names the types of a session host.

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{io, mem};

use color_eyre::Result;
use color_eyre::eyre::Context;
use makima_agent::command::StandardCommands;
use makima_agent::model_tiers;
use makima_agent::permissions::PermissionManager;
use makima_agent::tools::ToolRegistry;
use makima_config::env::ClientEnv;
use makima_config::project::{TrustAnswer, TrustQuestion};
use makima_domain::LockExt;
use makima_lua::session_host::{HostParams, SessionHost, SystemPromptOverride};
use makima_lua::{Frontend, HostEnd, Leaving, PluginHost, ServedWorker};
use makima_providers::ModelId;
use makima_storage::StateDir;
use makima_ui::{Launcher, TabWorker, WorkerSetup};
use tracing::{info, warn};

use super::stack::{Build, Startup, build_startup_stack};
use crate::cli::Cli;

/// For the plugins to end. By then every session is saved.
const LEAVE_LIMIT: Duration = Duration::from_secs(5);

pub(super) struct HostSpec<'a> {
    pub(super) cli: &'a Cli,
    pub(super) cwd: &'a Path,
    pub(super) storage: &'a StateDir,
    /// The user named it for this start.
    pub(super) model: Option<&'a ModelId>,
    /// What a blank session starts on without a saved model that can be used.
    pub(super) beside: Option<&'a ModelId>,
    pub(super) is_daemons: bool,
}

/// A host that waits for its first client.
pub(super) struct Hosted {
    end: HostEnd,
    pub(super) setup: WorkerSetup,
    alive: Alive,
}

/// What the sessions of a host live on. Its fields go in this order.
struct Alive {
    _standard_commands: StandardCommands,
    _plugin_host: PluginHost,
}

/// Blocks while the plugins load. {ask_trust} may answer whether to read what
/// the project brings along.
pub(super) fn start(
    spec: HostSpec<'_>,
    ask_trust: impl FnOnce(&TrustQuestion) -> Option<TrustAnswer>,
) -> Result<Hosted> {
    let HostSpec {
        cli,
        cwd,
        storage,
        model,
        beside,
        is_daemons,
    } = spec;
    let tools = Arc::new(ToolRegistry::new());
    let build = Build {
        cli,
        cwd,
        storage,
        tiers: &model_tiers::load(storage),
        tools: &tools,
        model,
        beside,
    };
    let Startup {
        stack,
        trust,
        mut warnings,
        notice,
    } = build_startup_stack(build, ask_trust)?;
    warnings.extend(super::unmatched_permission_rules(
        &stack.config.permissions,
        &tools,
    ));
    super::check_disallowed_tools(cli, &tools)?;
    super::check_disallowed_servers(&stack.config, &tools, cwd, &trust.project_config)?;

    let commands = stack.plugin_host.command_registry();
    let standard_commands = StandardCommands::register(&commands, &stack.commands)
        .context("register standard commands")?;
    let timeouts = stack.timeouts();
    let config = stack.config;
    let model_policy = config.provider.model_policy;
    let sessions = SessionHost::start(HostParams {
        events: stack.plugin_host.event_handle(),
        cwd: cwd.to_owned(),
        model: stack.model,
        needs_login: stack.needs_login,
        explicit_model: model.is_some(),
        is_daemons,
        storage: storage.clone(),
        config: config.agent.clone(),
        tool_output_lines: config.ui.tool_output_lines,
        permissions: Arc::new(PermissionManager::new(
            config.permissions,
            cwd.to_owned(),
            trust.project_config.clone(),
            stack.plugin_host.plugin_rules(),
        )),
        timeouts,
        commands,
        model_policy: Arc::new(model_policy.clone()),
        providers: stack.providers,
        session_defaults: config.session_defaults,
        project_config: trust.project_config.clone(),
        inherit_mcp: config.plugins.inherits_mcp(),
        system_prompt: SystemPromptOverride {
            override_text: cli.system_prompt.clone(),
            append_text: cli.append_system_prompt.clone(),
        },
    });
    Ok(Hosted {
        end: HostEnd::from(&stack.plugin_host).with_sessions(sessions),
        setup: WorkerSetup {
            config: config.agent,
            ui_config: config.ui,
            input_history_size: config.storage.input_history_size,
            env: ClientEnv::of_process(),
            model_policy,
            trust_question: trust.state.question().cloned(),
            needs_login: stack.needs_login,
            notice,
            warnings,
            is_daemons,
        },
        alive: Alive {
            _standard_commands: standard_commands,
            _plugin_host: stack.plugin_host,
        },
    })
}

impl Hosted {
    /// Listens for clients in other processes, and hands out what the host lives
    /// on until it is done with them.
    pub(super) fn serve(self, leaving: Leaving) -> io::Result<(ServedWorker, impl Send)> {
        let end = self.end.for_other_processes();
        Ok((ServedWorker::start_until(end, leaving)?, self.alive))
    }
}

/// The sessions of the TUI, on threads of this process.
pub(super) struct InProcess {
    cli: Arc<Cli>,
    storage: StateDir,
    cwd: PathBuf,
    /// Of each host that was started. Closes once nothing of it is left.
    hosts: Mutex<Vec<flume::Receiver<Infallible>>>,
}

impl InProcess {
    pub(super) fn new(cli: Arc<Cli>, storage: StateDir, cwd: PathBuf) -> Self {
        Self {
            cli,
            storage,
            cwd,
            hosts: Mutex::default(),
        }
    }

    /// Starts a host on the model that the user named, if any.
    pub(super) fn start_first(
        &self,
        ask_trust: impl FnOnce(&TrustQuestion) -> Option<TrustAnswer>,
    ) -> Result<TabWorker> {
        self.start(self.cli.model.as_ref(), None, ask_trust)
    }

    fn start(
        &self,
        model: Option<&ModelId>,
        beside: Option<&ModelId>,
        ask_trust: impl FnOnce(&TrustQuestion) -> Option<TrustAnswer>,
    ) -> Result<TabWorker> {
        let started = Instant::now();
        let spec = HostSpec {
            cli: &self.cli,
            cwd: &self.cwd,
            storage: &self.storage,
            model,
            beside,
            is_daemons: false,
        };
        let Hosted { end, setup, alive } = start(spec, ask_trust)?;
        let (going, gone) = flume::bounded(0);
        self.hosts.lock_unpoisoned().push(gone);
        let frontend = Frontend::inside(end, (alive, going)).context("start the session host")?;
        info!(
            elapsed_ms = started.elapsed().as_millis() as u64,
            "session host started"
        );
        Ok(TabWorker { frontend, setup })
    }

    /// Blocks until nothing of any host is left, or for a while.
    pub(super) fn finish(&self) {
        let deadline = Instant::now() + LEAVE_LIMIT;
        for gone in mem::take(&mut *self.hosts.lock_unpoisoned()) {
            if gone.recv_deadline(deadline) == Err(flume::RecvTimeoutError::Timeout) {
                warn!("plugins did not end in time");
            }
        }
    }
}

impl Launcher for InProcess {
    fn launch(&self, fallback: Option<ModelId>) -> Result<TabWorker, String> {
        self.start(None, fallback.as_ref(), |_| None)
            .map_err(|error| format!("{error:#}"))
    }
}
