use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use makima_agent::permissions::{PluginRuleStore, carries_builtin_defaults};
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::tools::{ToolRegistry, ToolSource};
use makima_agent::{AgentId, AgentManagerHandle, AgentRef, CancelToken};
use makima_commands::CommandRegistry;
use makima_config::{
    Config, DEFAULT_BUILTINS, GatedFile, OPT_IN_BUILTINS, PluginsConfig, ProjectConfig, RawConfig,
};
use makima_domain::Timeouts;
use makima_protocol::hello::ClientId;
use makima_providers::{ModelTiers, ProviderRegistry};
use makima_storage::checkpoint::CheckpointPublication;
use serde_json::json;

use crate::agent_autocmd::ToolEvents;
use crate::api::completion::{CompletionCtx, ItemSpec, parse_at_tokens};
use crate::api::fs::{FsBackend, RealFs};
use crate::api::keymap::KeymapReader;
use crate::api::options::{PluginOptionSpecs, PluginOpts};
use crate::api::session::HeadlessSession;
use crate::api::top::HostNotice;
use crate::api::ui::Screens;
use crate::api::ui::bar::BarReader;
use crate::api::ui::label::{MessageLabel, MessageLabelContext};
use crate::api::ui::toast::{ToastEvent, ToastReader};
use crate::api::ui::view::{ViewPublisher, ViewSnapshot};
#[cfg(debug_assertions)]
use crate::api::util::command::CommandGenerationMap;
use crate::api::util::command::{HintReader, UiAction};
use crate::api::util::picker::PickerEvent;
use crate::bundle::Bundle;
use crate::error::PluginError;
use crate::orchestration::TrustedTarget;
use crate::plugin_permissions::{PluginPermissions, load_plugin_permissions};
use crate::runtime::{
    self, ClickFallback, CommandArgumentContext, CommandArgumentLifecycle,
    CommandArgumentLifecycleRequest, CommandArgumentRequest, Lane, LuaThread, Request,
    RequestLanes, RestoreItem, RestoreReply, RestoreSink, SplashFrameRequest, reply_to,
};
use crate::splash::{SPLASH_PULL_TIMEOUT, SplashFrame, SplashPull};
use crate::ui_sink::HostUi;
use makima_agent::agent::PromptSlotSource;
use makima_agent::paths::home_path;
use makima_agent::prompt::ResolvedSlots;
#[cfg(debug_assertions)]
use std::sync::Mutex;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const PLUGIN_INIT: &str = "init.lua";
pub(crate) const PLUGINS_LOADED_EVENT: &str = "PluginsLoaded";
pub(crate) const GLOBAL_INIT_OWNER: &str = "makima_init.global";
pub(crate) const PROJECT_INIT_OWNER: &str = "makima_init.project";
const PERMISSION_NAME_WARNING: &str = "inherits makima's permission rules for the builtin \
     tool of the same name, together with any \"always allow\" you saved";
const TRUST_SCOPE_WARNING: &str =
    "trust is only read from the global init.lua; ignoring the trust table in";

/// How far user `init.lua` may reach. An untrusted project stops at the global
/// file; the project variant is only built from [`ProjectConfig::gated_path`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InitFiles {
    Disabled,
    Global,
    GlobalAndProject(PathBuf),
}

impl InitFiles {
    pub fn resolve(project_config: &ProjectConfig, no_plugins: bool) -> Self {
        if no_plugins {
            return InitFiles::Disabled;
        }
        match project_config.gated_path(GatedFile::InitLua) {
            Some(path) => InitFiles::GlobalAndProject(path),
            None => InitFiles::Global,
        }
    }
}

pub struct PluginHost {
    pub(crate) inner: LuaThread,
    bundle: Bundle,
    plugin_rules: Arc<PluginRuleStore>,
    registry: Arc<ToolRegistry>,
    command_registry: CommandRegistry,
}

impl Drop for PluginHost {
    fn drop(&mut self) {
        let Some(handle) = self.inner.join.take() else {
            return;
        };
        // Start the shutdown first, or the join below waits for all
        // queued bulk work to drain.
        self.begin_shutdown();
        let (done_tx, done_rx) = flume::bounded(1);
        std::thread::spawn(move || {
            let _ = done_tx.send(handle.join().err().map(|panic| panic_message(&*panic)));
        });
        match done_rx.recv_timeout(SHUTDOWN_TIMEOUT) {
            Ok(Some(panic)) => tracing::warn!(%panic, "lua thread panicked on shutdown"),
            Err(_) => tracing::warn!("lua thread did not stop within timeout, detaching"),
            Ok(None) => {}
        }
    }
}

pub(crate) fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}

impl PluginHost {
    /// A host whose UI actions the caller drains itself, for tests and
    /// tools that never show them.
    pub fn new(bundle: Bundle, registry: Arc<ToolRegistry>) -> Result<Self, PluginError> {
        Self::with_jit(bundle, registry, true, HostUi::Frontend)
    }

    pub fn with_command_registry(
        bundle: Bundle,
        registry: Arc<ToolRegistry>,
        command_registry: CommandRegistry,
        jit: bool,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        Self::spawn(
            bundle,
            registry,
            command_registry,
            jit,
            Arc::new(RealFs),
            None,
            None,
            ui,
        )
    }

    /// `jit: false` (`--no-jit`) runs plugin Lua on the O1 interpreter with
    /// full debug info, for every chunk including init.lua files.
    pub fn with_jit(
        bundle: Bundle,
        registry: Arc<ToolRegistry>,
        jit: bool,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        Self::with_command_registry(bundle, registry, CommandRegistry::new(), jit, ui)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        bundle: Bundle,
        registry: Arc<ToolRegistry>,
        command_registry: CommandRegistry,
        jit: bool,
        fs: Arc<dyn FsBackend>,
        state_dir: Option<PathBuf>,
        session_provider_preparer: Option<crate::api::agent::SessionProviderPreparer>,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        let modes = Arc::new(makima_agent::ModeRegistry::builtin());
        let plugin_rules = Arc::new(PluginRuleStore::default());
        let session_options = SessionOptionCatalog::default();
        let lua = runtime::spawn(
            Arc::clone(&registry),
            runtime::SpawnConfig {
                command_registry: command_registry.clone(),
                modes,
                bundle,
                jit,
                plugin_rules: Arc::clone(&plugin_rules),
                session_options: session_options.clone(),
                state_dir,
                fs,
                session_provider_preparer,
                orchestration_services: Default::default(),
            },
        )?;
        if let HostUi::Sink(sink) = ui {
            let actions = lua.ui_action_rx.clone();
            std::thread::spawn(move || crate::ui_sink::serve(actions, sink));
        }
        Ok(Self {
            inner: lua,
            bundle,
            plugin_rules,
            registry,
            command_registry,
        })
    }

    pub fn registry(&self) -> Arc<ToolRegistry> {
        Arc::clone(&self.registry)
    }

    /// The store that `makima.api.register_permission_rule` writes into. Hand
    /// it to every [`makima_agent::permissions::PermissionManager`] so plugin
    /// rules apply to all sessions.
    pub fn plugin_rules(&self) -> Arc<PluginRuleStore> {
        Arc::clone(&self.plugin_rules)
    }

    /// Stop the Lua thread from taking new work without joining it, so the
    /// caller can rebuild shared state while the old VM winds down. The
    /// watchdog aborts in-flight callbacks, `Shutdown` skips queued bulk work,
    /// and later host calls fail at the send. `Drop` still joins the thread.
    pub fn begin_shutdown(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        let _ = self.inner.lanes.prio_tx.send(Request::Shutdown);
        self.inner.lanes.tx = flume::unbounded().0;
        self.inner.lanes.prio_tx = flume::unbounded().0;
    }

    /// Loads every default bundled plugin without a config, for tests and docgen.
    pub fn with_all_builtins(
        bundle: Bundle,
        registry: Arc<ToolRegistry>,
    ) -> Result<Self, PluginError> {
        let mut host = Self::new(bundle, registry)?;
        host.load_builtins(&PluginsConfig::from_plugins(HashMap::new()))?;
        Ok(host)
    }

    /// `warnings` collects non-fatal startup problems for the caller to surface.
    pub fn load_init_files(
        &self,
        init_files: InitFiles,
        warnings: &mut Vec<String>,
    ) -> Result<Option<RawConfig>, PluginError> {
        self.load_init_files_from_dirs(
            init_files,
            makima_storage::paths::config_dir().ok(),
            warnings,
        )
    }

    fn load_init_files_from_dirs(
        &self,
        init_files: InitFiles,
        global_dirs: impl IntoIterator<Item = PathBuf>,
        warnings: &mut Vec<String>,
    ) -> Result<Option<RawConfig>, PluginError> {
        if init_files == InitFiles::Disabled {
            return Ok(None);
        }

        let mut merged: Option<RawConfig> = None;

        for global_dir in global_dirs {
            self.run_init_file(
                &global_dir.join(GatedFile::InitLua.file_name()),
                GLOBAL_INIT_OWNER,
                true,
                &mut merged,
                warnings,
            )?;
            if merged.is_some() {
                break;
            }
        }
        if let InitFiles::GlobalAndProject(path) = &init_files {
            self.run_init_file(path, PROJECT_INIT_OWNER, false, &mut merged, warnings)?;
        }

        Ok(merged)
    }

    /// `--no-plugins` recovery path: skip every user `init.lua` while the
    /// host and builtin plugins stay live.
    pub fn load_init_files_or_skip(
        &self,
        no_plugins: bool,
        project_config: &ProjectConfig,
        warnings: &mut Vec<String>,
    ) -> Result<Option<RawConfig>, PluginError> {
        if project_config.is_ignored() {
            let _ = self.inner.lanes.tx.send(Request::IgnoreProject);
        }
        self.load_init_files(InitFiles::resolve(project_config, no_plugins), warnings)
    }

    fn run_init_file(
        &self,
        path: &Path,
        owner: &str,
        global: bool,
        merged: &mut Option<RawConfig>,
        warnings: &mut Vec<String>,
    ) -> Result<(), PluginError> {
        if !path.is_file() {
            return Ok(());
        }
        let source = fs::read_to_string(path).map_err(|e| PluginError::Io {
            path: path.to_path_buf(),
            source: e,
        })?;
        let plugin_dir = path.parent().map(Path::to_path_buf);
        if let Some(mut raw) =
            self.send_run_init_lua_as(source, home_path(path), Arc::from(owner), plugin_dir)?
        {
            if !global && std::mem::take(&mut raw.trust).is_set() {
                warnings.push(format!("{TRUST_SCOPE_WARNING} {owner}"));
            }
            match merged {
                Some(existing) => existing.merge(raw),
                None => *merged = Some(raw),
            }
        }
        if let Some(warning) = self.permission_name_warning(owner) {
            warnings.push(warning);
        }
        Ok(())
    }

    pub fn load_configured_builtins(&mut self, config: &Config) -> Result<(), PluginError> {
        self.inner
            .lanes
            .tx
            .send(Request::SetShell(config.agent.shell.clone().into()))
            .map_err(|_| PluginError::HostDead)?;
        self.load_builtins(&config.plugins)
    }

    pub fn load_builtins(&mut self, config: &PluginsConfig) -> Result<(), PluginError> {
        let result = self.send_builtin_loads(config);
        if result.is_ok() {
            self.event_handle()
                .fire_autocmd(PLUGINS_LOADED_EVENT, json!({ "plugins": config.names }));
        }
        // Armed even when a load failed, so a caller that only warns about the
        // error is not left interpreting for the rest of the session.
        let _ = self.inner.lanes.tx.send(Request::WarmJit);
        result
    }

    /// Whether {plugin} is one of makima that this build does without.
    fn is_left_out(&self, plugin: &str) -> bool {
        let is_known = DEFAULT_BUILTINS.contains(&plugin) || OPT_IN_BUILTINS.contains(&plugin);
        is_known && !self.bundle.is_empty() && !self.bundle.contains(plugin)
    }

    fn send_builtin_loads(&self, config: &PluginsConfig) -> Result<(), PluginError> {
        for (plugin, opts) in &config.opts {
            let keys: Vec<&str> = opts.keys().map(String::as_str).collect();
            if self.is_left_out(plugin) {
                continue;
            }
            if !self.bundle.contains(plugin) {
                return Err(PluginError::UnknownPluginOptions {
                    plugin: plugin.clone(),
                    keys: keys.join(", "),
                });
            }
            if !config.names.contains(plugin) {
                tracing::warn!(
                    plugin = plugin.as_str(),
                    keys = keys.join(", "),
                    "plugin is disabled; its plugins.{} options are ignored until re-enabled",
                    plugin
                );
            }
        }
        for builtin in &config.names {
            if self.is_left_out(builtin) {
                tracing::debug!(plugin = builtin.as_str(), "not a part of this makima");
                continue;
            }
            if !self.bundle.contains(builtin) {
                return Err(PluginError::UnknownPlugin {
                    plugin: builtin.clone(),
                });
            }
            let init = self
                .bundle
                .file(builtin, PLUGIN_INIT)
                .ok_or_else(|| PluginError::Lua {
                    plugin: builtin.clone(),
                    source: mlua::Error::runtime("bundled plugin missing init.lua"),
                })?;
            let name: Arc<str> = Arc::from(builtin.as_str());
            let opts = config
                .opts
                .get(builtin.as_str())
                .cloned()
                .map(Arc::new)
                .unwrap_or_default();
            self.send_load(
                name,
                init.to_owned(),
                None,
                PluginPermissions::trusted(),
                opts,
            )?;
        }
        Ok(())
    }

    fn send_load(
        &self,
        name: Arc<str>,
        source: String,
        plugin_dir: Option<PathBuf>,
        permissions: PluginPermissions,
        opts: PluginOpts,
    ) -> Result<(), PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .tx
            .send(Request::LoadSource {
                name,
                source,
                plugin_dir,
                permissions,
                opts,
                reply: reply_tx,
            })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx.recv().map_err(|_| PluginError::HostDead)?
    }

    /// Specs from `makima.api.register_options`, keyed by plugin name.
    pub fn plugin_options(&self) -> Result<PluginOptionSpecs, PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .tx
            .send(Request::CollectPluginOptions { reply: reply_tx })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx.recv().map_err(|_| PluginError::HostDead)
    }

    /// Builds the provider registry from what the loaded plugins registered
    /// and makes it the one `makima.model` reads. `timeouts` are the defaults
    /// for every request a provider sends through `ctx.send`; `tiers` are the
    /// user's tier assignments its models read.
    pub fn provider_registry(
        &self,
        timeouts: Timeouts,
        tiers: ModelTiers,
    ) -> Result<Arc<ProviderRegistry>, PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .tx
            .send(Request::BuildProviderRegistry {
                timeouts,
                tiers,
                reply: reply_tx,
            })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx.recv().map_err(|_| PluginError::HostDead)
    }

    pub fn send_run_init_lua(
        &self,
        source: String,
        source_name: String,
        plugin_dir: Option<PathBuf>,
    ) -> Result<Option<RawConfig>, PluginError> {
        let owner = Arc::from(source_name.as_str());
        self.send_run_init_lua_as(source, source_name, owner, plugin_dir)
    }

    fn send_run_init_lua_as(
        &self,
        source: String,
        source_name: String,
        owner: Arc<str>,
        plugin_dir: Option<PathBuf>,
    ) -> Result<Option<RawConfig>, PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .tx
            .send(Request::RunInitLua {
                source,
                source_name,
                owner,
                plugin_dir,
                reply: reply_tx,
            })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx.recv().map_err(|_| PluginError::HostDead)?
    }

    pub fn unload(&self, plugin: &str) -> Result<(), PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .tx
            .send(Request::ClearPlugin {
                plugin: Arc::from(plugin),
                reply: reply_tx,
            })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx.recv().map_err(|_| PluginError::HostDead)?
    }

    pub fn load_source(&self, name: &str, source: &str) -> Result<(), PluginError> {
        self.load_source_with_opts(name, source, serde_json::Map::new())
    }

    pub fn load_source_with_opts(
        &self,
        name: &str,
        source: &str,
        opts: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), PluginError> {
        self.send_load(
            Arc::from(name),
            source.to_owned(),
            None,
            PluginPermissions::trusted(),
            Arc::new(opts),
        )
    }

    pub fn load_source_with_permissions(
        &self,
        name: &str,
        source: &str,
        permissions: PluginPermissions,
    ) -> Result<(), PluginError> {
        self.send_load(
            Arc::from(name),
            source.to_owned(),
            None,
            permissions,
            PluginOpts::default(),
        )
    }

    pub fn load_plugin_file(&self, path: &Path) -> Result<(), PluginError> {
        let source = fs::read_to_string(path).map_err(|e| PluginError::Io {
            path: path.to_path_buf(),
            source: e,
        })?;
        let plugin_dir = path.parent().map(Path::to_path_buf);
        let permissions = load_plugin_permissions(plugin_dir.as_deref());
        // Test-only: the hardcoded "user" name would collide across real plugin files.
        self.send_load(
            Arc::from("user"),
            source,
            plugin_dir,
            permissions,
            PluginOpts::default(),
        )
    }

    /// Names the plugin registered that makima's permission defaults are keyed
    /// on. One warning lists them all: the TUI flashes only a single warning.
    pub fn permission_name_warning(&self, plugin: &str) -> Option<String> {
        let snapshot = self.registry.iter();
        let names: Vec<String> = snapshot
            .iter()
            .filter(|t| matches!(&t.source, ToolSource::Lua { plugin: p } if p.as_ref() == plugin))
            .filter(|t| carries_builtin_defaults(t.name()))
            .map(|t| format!("`{}`", t.name()))
            .collect();
        if names.is_empty() {
            return None;
        }
        Some(format!(
            "{plugin}: registered {}, so it {PERMISSION_NAME_WARNING}",
            names.join(", ")
        ))
    }
    pub fn event_handle(&self) -> EventHandle {
        EventHandle {
            lanes: self.inner.lanes.clone(),
            shutdown: Arc::clone(&self.inner.shutdown),
            modes: Arc::clone(&self.inner.modes),
            tools: Arc::clone(&self.registry),
            session_options: self.inner.session_options.clone(),
            views: self.inner.views.publisher(),
            #[cfg(debug_assertions)]
            command_generations: Arc::clone(&self.inner.command_generations),
        }
    }

    /// Shared mode registry (built-ins plus whatever plugins defined).
    pub fn mode_registry(&self) -> Arc<makima_agent::ModeRegistry> {
        Arc::clone(&self.inner.modes)
    }

    pub fn command_registry(&self) -> CommandRegistry {
        self.command_registry.clone()
    }

    pub fn keymap_reader(&self) -> KeymapReader {
        self.inner.keymap_reader.clone()
    }

    pub fn hint_reader(&self) -> HintReader {
        self.inner.hint_reader.clone()
    }

    pub fn bar_reader(&self) -> BarReader {
        self.inner.bar_reader.clone()
    }

    /// The open toasts, for the frontend that renders them. Taking them marks
    /// a renderer as attached, so `makima.ui.toast` opens toasts instead of
    /// answering the no-UI error.
    pub fn attach_toast_renderer(&self) -> ToastReader {
        self.inner.toast_reader.attach();
        self.inner.toast_reader.clone()
    }

    pub fn ui_action_rx(&self) -> flume::Receiver<UiAction> {
        self.inner.ui_action_rx.clone()
    }
}

#[derive(Clone)]
pub struct EventHandle {
    pub(crate) lanes: RequestLanes,
    /// A handle holds its own sender clone and outlives `begin_shutdown`;
    /// without this flag it would race the dispatch loop.
    pub(crate) shutdown: Arc<AtomicBool>,
    /// Shared with plugins so they and the Rust agent see the same definitions.
    pub(crate) modes: Arc<makima_agent::ModeRegistry>,
    pub(crate) tools: Arc<ToolRegistry>,
    pub(crate) session_options: SessionOptionCatalog,
    pub(crate) views: ViewPublisher,
    #[cfg(debug_assertions)]
    pub(crate) command_generations: Arc<Mutex<CommandGenerationMap>>,
}

impl EventHandle {
    pub fn mode_registry(&self) -> Arc<makima_agent::ModeRegistry> {
        Arc::clone(&self.modes)
    }

    pub fn tool_registry(&self) -> &Arc<ToolRegistry> {
        &self.tools
    }

    pub fn has_native_tool(&self, name: &str) -> bool {
        self.tools.has(name)
    }

    pub fn session_option_catalog(&self) -> SessionOptionCatalog {
        self.session_options.clone()
    }

    pub async fn set_session_option(
        &self,
        coordinator: makima_agent::session::coordinator::SessionCoordinatorHandle,
        id: impl Into<Arc<str>>,
        value: impl Into<Arc<str>>,
    ) -> Result<
        makima_agent::session::options::SessionOptionsSnapshot,
        crate::SessionOptionMutationError,
    > {
        let id = id.into();
        let value = value.into();
        let snapshot = coordinator.read().options();
        if self.is_disconnected()
            && snapshot.options.iter().any(|option| {
                option.definition.id == id
                    && matches!(
                        option.definition.owner,
                        makima_agent::session::options::SessionOptionOwner::Builtin
                    )
            })
        {
            return coordinator
                .set_option_if_version(id, value, Some(snapshot.version))
                .await
                .map_err(Into::into);
        }
        let publication = CheckpointPublication::default();
        let (trigger, cancel) = CancelToken::new();
        let _caller = (trigger, cancel.register_publication(&publication));
        let (reply, response) = flume::bounded(1);
        self.lanes
            .tx
            .send_async(Request::SetSessionOption {
                coordinator,
                id,
                value,
                publication,
                cancel,
                reply,
            })
            .await
            .map_err(|_| crate::SessionOptionMutationError::HostDead)?;
        response
            .recv_async()
            .await
            .map_err(|_| crate::SessionOptionMutationError::HostDead)?
    }

    /// True when no runtime is draining requests (hostless test handle or a
    /// host whose thread has shut down).
    pub fn is_disconnected(&self) -> bool {
        self.lanes.tx.is_disconnected() && self.lanes.prio_tx.is_disconnected()
    }

    /// Queues {request} on its lane without waiting for it to run. Returns
    /// false when the host has stopped, so the request never runs.
    pub(crate) fn post(&self, request: Request) -> bool {
        let name: &'static str = (&request).into();
        let tx = match request.lane() {
            Lane::Normal => &self.lanes.tx,
            Lane::Priority => &self.lanes.prio_tx,
        };
        let sent = tx.send(request).is_ok();
        if !sent {
            tracing::debug!(request = name, "plugin host stopped; request dropped");
        }
        sent
    }

    pub fn notify_state_restored(&self, target: makima_agent::AgentRef) {
        self.post(Request::NotifyStateRestored(target));
    }

    pub fn install_orchestration_services(
        &self,
        services: Arc<dyn crate::orchestration::OrchestrationServices>,
    ) {
        self.post(Request::InstallOrchestrationServices(
            crate::orchestration::OrchestrationServicesSlot(Some(services)),
        ));
    }

    /// Makes `makima.session.set_default_thinking` refuse, for print, which
    /// saves nothing.
    pub fn save_no_preferences(&self) {
        self.post(Request::SaveNoPreferences);
    }

    /// Drop the services of a host whose session closed, so Lua stops
    /// resolving targets against it and its resources are released.
    pub fn clear_orchestration_services(&self) {
        self.post(Request::InstallOrchestrationServices(
            crate::orchestration::OrchestrationServicesSlot(None),
        ));
    }

    /// Supply session reads for hosts without an interactive event loop.
    pub fn install_headless_session(&self, session: HeadlessSession) {
        self.post(Request::InstallHeadlessSession(session));
    }

    pub fn collect_prompt_slots(&self) -> ResolvedSlots {
        self.request_prompt_slots().recv().unwrap_or_default()
    }

    /// `@`-completion candidates from every registered source; empty when no
    /// host is connected.
    pub fn collect_command_argument_items(
        &self,
        context: CommandArgumentContext,
        cancel: makima_agent::CancelToken,
    ) -> Option<flume::Receiver<Vec<crate::CommandArgumentItem>>> {
        let (reply, rx) = flume::bounded(1);
        self.lanes
            .command_arguments
            .submit(CommandArgumentRequest {
                context,
                callbacks: None,
                cancel,
                reply,
            })
            .then_some(rx)
    }

    pub fn command_argument_lifecycle(
        &self,
        context: CommandArgumentContext,
        event: CommandArgumentLifecycle,
        item: Option<crate::CommandArgumentItem>,
        cancel: makima_agent::CancelToken,
    ) {
        self.lanes
            .command_argument_lifecycle
            .submit(CommandArgumentLifecycleRequest {
                context,
                callbacks: None,
                event,
                item,
                cancel,
                _lifecycle_owner: None,
            });
    }

    pub fn collect_completion_items(&self, ctx: &CompletionCtx) -> Vec<ItemSpec> {
        let (tx, rx) = flume::bounded(1);
        if self
            .lanes
            .tx
            .send(Request::CollectCompletionItems {
                ctx: ctx.clone(),
                reply: reply_to(tx),
            })
            .is_err()
        {
            return Vec::new();
        }
        rx.recv().unwrap_or_default()
    }

    /// Rewrite a finished prompt by dispatching each `@prefix:value` token to
    /// its registered expander. Text without a reference does not wait for the
    /// Lua thread. A disconnected handle (no host) passes the text through
    /// unchanged so plain prompts still submit.
    pub fn expand_references(&self, text: &str) -> Result<String, String> {
        if parse_at_tokens(text).is_empty() {
            return Ok(text.to_string());
        }
        let (tx, rx) = flume::bounded(1);
        if self
            .lanes
            .tx
            .send(Request::ExpandReferences {
                text: text.to_string(),
                reply: reply_to(tx),
            })
            .is_err()
        {
            return Ok(text.to_string());
        }
        rx.recv().unwrap_or_else(|_| Ok(text.to_string()))
    }

    pub fn request_prompt_slots(&self) -> flume::Receiver<ResolvedSlots> {
        let (tx, rx) = flume::bounded(1);
        if !self.shutdown.load(Ordering::Acquire) {
            self.post(Request::CollectPromptSlots { reply: tx });
        }
        rx
    }

    pub fn prompt_slot_source(&self) -> PromptSlotSource {
        let handle = self.clone();
        PromptSlotSource::new(move || handle.request_prompt_slots())
    }

    pub fn request_restore(&self, item: RestoreItem, event_tx: makima_agent::EventSender) {
        let sink = RestoreReply::emit_on(&item, event_tx);
        self.restore_into(item, sink);
    }

    pub(crate) fn restore_into(&self, item: RestoreItem, sink: RestoreSink) {
        self.post(Request::RestoreToolAsync { item, sink });
    }

    /// Runs the `on_click` of the bar item with {id}, on its span named
    /// {span} when the click hit one.
    pub fn click_region(&self, id: u32, span: Option<String>) {
        self.click_region_for(None, id, span);
    }

    /// Like [`Self::click_region`]. What the plugin opens then is for
    /// {client}.
    pub(crate) fn click_region_for(&self, client: Option<ClientId>, id: u32, span: Option<String>) {
        self.post(Request::ClickRegion { id, span, client });
    }

    /// Reports that toast {id} was dismissed or that its timer ran out.
    pub fn toast_event(&self, id: u32, event: ToastEvent) {
        self.post(Request::ToastEvent { id, event });
    }

    /// Hands a host {notice} about session {session_id} to `makima.notify`.
    pub fn notify(&self, session_id: String, notice: HostNotice) {
        self.post(Request::Notify { session_id, notice });
    }

    /// Reports that session {session_id} closed with the chats of its
    /// {agents}: its toasts close, and the bar items scoped to it or to one
    /// of those chats go.
    pub fn session_closed(&self, session_id: String, agents: Vec<AgentId>) {
        self.post(Request::SessionClosed { session_id, agents });
    }

    /// Reports that {agent}'s chat closed while its session stays open: the
    /// bar items scoped to that agent go. Agent-scoped items live as long as
    /// the chat, not the agent, since a chat stays on screen after its agent
    /// stops.
    pub fn chat_closed(&self, agent: AgentId) {
        self.post(Request::ChatClosed { agent });
    }

    /// `row` is the 1-based line in the tool's live buffer, 0 for clicks
    /// outside it (header line etc.).
    pub fn request_click(&self, tool_use_id: String, row: usize) {
        self.post(Request::ClickTool {
            tool_use_id,
            row,
            fallback: None,
        });
    }

    /// Like [`Self::request_click`], but when the runtime no longer holds
    /// a live or warm handle for the tool it restores from `item` (whose
    /// `clicks` must already include `row`) and emits fresh snapshots on
    /// `event_tx`.
    pub fn request_click_with_fallback(
        &self,
        tool_use_id: String,
        row: usize,
        item: RestoreItem,
        event_tx: makima_agent::EventSender,
    ) {
        let sink = RestoreReply::emit_on(&item, event_tx);
        self.click_or_restore(tool_use_id, row, item, sink);
    }

    pub(crate) fn click_or_restore(
        &self,
        tool_use_id: String,
        row: usize,
        item: RestoreItem,
        sink: RestoreSink,
    ) {
        self.post(Request::ClickTool {
            tool_use_id,
            row,
            fallback: Some(Box::new(ClickFallback { item, sink })),
        });
    }

    /// Clears {flag} once every restore item queued so far has finished.
    pub fn send_restore_complete(&self, flag: Arc<AtomicBool>) {
        self.post(Request::RestoreComplete {
            on_idle: Box::new(move || flag.store(false, Ordering::Relaxed)),
        });
    }

    pub fn fire_autocmd(&self, event: &str, data: serde_json::Value) {
        self.post(Request::FireAutocmd {
            event: event.to_owned(),
            data,
            agent: None,
        });
    }

    /// Replaces the views plugins read through `makima.ui.agent_views` and
    /// `makima.ui.session_views`.
    pub fn publish_views(&self, snapshot: ViewSnapshot) {
        self.views.publish(snapshot);
    }

    /// Fires {event} as {agent}'s, so callbacks get its handle and a ctx.
    pub fn fire_agent_autocmd(&self, event: &str, agent: AgentRef, data: serde_json::Value) {
        self.post(Request::FireAutocmd {
            event: event.to_owned(),
            data,
            agent: Some(agent),
        });
    }

    /// Fires the lifecycle autocmds of every agent in {manager}'s graph.
    pub fn observe_agents(&self, manager: &AgentManagerHandle) {
        self.post(Request::ObserveAgents {
            manager: manager.clone(),
            tools: None,
        });
    }

    /// Like [`Self::observe_agents`], with the tool and compaction events of
    /// the session's own stream in their place among the others.
    pub(crate) fn observe_session(&self, tools: ToolEvents) {
        self.post(Request::ObserveAgents {
            manager: tools.root.manager(),
            tools: Some(tools),
        });
    }

    /// Asks {label}'s policy for the label of {ctx} without waiting for the
    /// Lua host. The reply is `None` when the default label applies.
    pub fn request_message_label(
        &self,
        label: MessageLabel,
        ctx: MessageLabelContext,
    ) -> Option<flume::Receiver<Option<String>>> {
        let (reply, receiver) = flume::bounded(1);
        self.lanes
            .tx
            .send(Request::MessageLabel {
                label,
                ctx: Box::new(ctx),
                reply: reply_to(reply),
            })
            .ok()
            .map(|()| receiver)
    }

    /// Queues one `splash.render` frame without waiting for the Lua host.
    /// Requests share the coalesced priority lane, so only the latest queued
    /// frame survives while another render is active.
    pub fn request_splash_frame(
        &self,
        width: u16,
        height: u16,
        elapsed_secs: f32,
        fade: f32,
    ) -> Option<flume::Receiver<Option<SplashFrame>>> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        let request = SplashFrameRequest {
            width,
            height,
            elapsed_secs,
            fade,
            reply: reply_tx,
        };
        (!self.is_disconnected() && self.lanes.splash_frames.submit(request)).then_some(reply_rx)
    }

    /// Blocking compatibility wrapper around [`Self::request_splash_frame`].
    pub fn splash_pull(&self, width: u16, height: u16, elapsed_secs: f32, fade: f32) -> SplashPull {
        let Some(reply_rx) = self.request_splash_frame(width, height, elapsed_secs, fade) else {
            return SplashPull::Unknown;
        };
        match reply_rx.recv_timeout(SPLASH_PULL_TIMEOUT) {
            Ok(Some(frame)) => SplashPull::Frame(frame),
            Ok(None) => SplashPull::Missing,
            Err(_) => SplashPull::Unknown,
        }
    }

    pub fn splash_frame(
        &self,
        width: u16,
        height: u16,
        elapsed_secs: f32,
        fade: f32,
    ) -> Option<SplashFrame> {
        self.splash_pull(width, height, elapsed_secs, fade).frame()
    }

    /// Goes through the priority lane so a frame pull queued right after sees
    /// it in channel order.
    pub fn set_version(&self, current: &str, latest: Option<&str>) {
        self.post(Request::SetVersion {
            current: current.to_owned(),
            latest: latest.map(str::to_owned),
        });
    }

    pub fn set_clock_format(&self, format: makima_config::ClockFormat) {
        self.post(Request::SetClockFormat(format));
    }

    pub(crate) fn set_screens(&self, screens: Screens) {
        self.post(Request::SetScreens(screens));
    }

    pub fn provider_usage_changed(
        &self,
        snapshot: crate::ProviderUsageSnapshot,
        invalidation: Option<crate::ProviderUsageInvalidation>,
    ) -> bool {
        self.post(Request::ProviderUsageChanged {
            snapshot,
            invalidation,
        })
    }

    /// Runs keymap callback {id} against the target the host captured when
    /// the key was pressed.
    pub fn run_keybind_callback(&self, id: u64, target: Option<TrustedTarget>) -> bool {
        self.run_keybind_callback_for(None, id, target)
    }

    /// Like [`Self::run_keybind_callback`]. What the plugin opens then is for
    /// {client}.
    pub(crate) fn run_keybind_callback_for(
        &self,
        client: Option<ClientId>,
        id: u64,
        target: Option<TrustedTarget>,
    ) -> bool {
        self.post(Request::RunKeybindCallback {
            id,
            target: target.map(Box::new),
            client,
        })
    }

    /// Reports a host list-picker dialog event (selection change, idle
    /// timeout, done) to the Lua thread so the callbacks stored with the
    /// dialog fire; `Done` drains the store entry.
    pub fn picker_event(&self, id: u64, ev: PickerEvent) {
        self.post(Request::PickerEvent { id, ev });
    }
}

#[cfg(test)]
mod tests;
