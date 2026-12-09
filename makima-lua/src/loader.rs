use makima_domain::LockExt;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use include_dir::{Dir, include_dir};
use makima_agent::permissions::{PluginRuleStore, carries_builtin_defaults};
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::tools::{ToolRegistry, ToolSource};
use makima_agent::{AgentManagerHandle, AgentRef, CancelToken};
use makima_commands::{CommandBehavior, CommandRegistry};
use makima_config::{Config, GatedFile, PluginsConfig, ProjectConfig, RawConfig};
use makima_providers::{ProviderRegistry, Timeouts};
use makima_storage::checkpoint::CheckpointPublication;

use crate::api::completion::{CompletionCtx, ItemSpec};
use crate::api::fs::{FsBackend, RealFs};
use crate::api::keymap::KeymapReader;
use crate::api::options::{PluginOptionSpecs, PluginOpts};
use crate::api::util::command::{CommandGenerationMap, HintReader, StatusContentReader, UiAction};
use crate::api::util::picker::PickerEvent;
use crate::coalesced_latest::CoalescedLatest;
use crate::error::PluginError;
use crate::orchestration::TrustedTarget;
use crate::plugin_permissions::{PluginPermissions, load_plugin_permissions};
use crate::runtime::{
    self, ClickFallback, CommandArgumentContext, CommandArgumentLifecycle,
    CommandArgumentLifecycleRequest, CommandArgumentRequest, Lane, LuaCommandBehavior, LuaThread,
    Request, RestoreItem, SplashFrameRequest, lifecycle_superseded,
};
use crate::splash::{SPLASH_PULL_TIMEOUT, SplashFrame, SplashPull};
use crate::ui_sink::HostUi;
use makima_agent::agent::PromptSlotSource;
use makima_agent::prompt::ResolvedSlots;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const GLOBAL_INIT_OWNER: &str = "makima_init.global";
const PROJECT_INIT_OWNER: &str = "makima_init.project";
#[allow(dead_code)]
pub const SKIPPED_PLUGIN_WARNING: &str = "skipping plugin lua";
/// Tests assert on this exact text, so a wording tweak here updates them too.
pub const PERMISSION_NAME_WARNING: &str = "inherits makima's permission rules for the builtin \
     tool of the same name, together with any \"always allow\" you saved";
pub const TRUST_SCOPE_WARNING: &str =
    "trust is only read from the global init.lua; ignoring the trust table in";

/// How far user `init.lua` may reach. `--no-plugins` turns it off, and a
/// project folder nobody vouched for stops at the global file.
///
/// The project variant carries the path instead of a trust verdict, so the only
/// way to build one is a `Some` out of [`ProjectConfig::gated_path`] and
/// "trusted" cannot disagree with "which file".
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

struct BundledPlugin {
    name: &'static str,
    dir: Dir<'static>,
}

/// `lib` is not a default builtin; it exists so plugins can
/// `require()` shared modules across boundaries.
static BUNDLED_PLUGINS: &[BundledPlugin] = &[
    BundledPlugin {
        name: "goal",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/goal"),
    },
    BundledPlugin {
        name: "sessions",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/sessions"),
    },
    BundledPlugin {
        name: "usage",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/usage"),
    },
    BundledPlugin {
        name: "index",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/index"),
    },
    BundledPlugin {
        name: "webfetch",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/webfetch"),
    },
    BundledPlugin {
        name: "websearch",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/websearch"),
    },
    BundledPlugin {
        name: "bash",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/bash"),
    },
    BundledPlugin {
        name: "batch",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/batch"),
    },
    BundledPlugin {
        name: "compaction",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/compaction"),
    },
    BundledPlugin {
        name: "grep",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/grep"),
    },
    BundledPlugin {
        name: "glob",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/glob"),
    },
    BundledPlugin {
        name: "skill",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/skill"),
    },
    BundledPlugin {
        name: "memory",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/memory"),
    },
    BundledPlugin {
        name: "question",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/question"),
    },
    BundledPlugin {
        name: "todo_write",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/todo_write"),
    },
    BundledPlugin {
        name: "read",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/read"),
    },
    BundledPlugin {
        name: "write",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/write"),
    },
    BundledPlugin {
        name: "edit",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/edit"),
    },
    BundledPlugin {
        name: "task",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/task"),
    },
    BundledPlugin {
        name: "model",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/model"),
    },
    BundledPlugin {
        name: "thinking",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/thinking"),
    },
    BundledPlugin {
        name: "mode_plan_override",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/mode_plan_override"),
    },
    BundledPlugin {
        name: "options",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/options"),
    },
    BundledPlugin {
        name: "perf",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/perf"),
    },
    BundledPlugin {
        name: "plan_submit_tool",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/plan_submit_tool"),
    },
    BundledPlugin {
        name: "code_execution",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/code_execution"),
    },
    BundledPlugin {
        name: "view_image",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/view_image"),
    },
    BundledPlugin {
        name: "lib",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/lib"),
    },
    BundledPlugin {
        name: "list",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/list"),
    },
    BundledPlugin {
        name: "providers",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/providers"),
    },
    // Bundled splashes: the default starfield plus the named picker entries.
    BundledPlugin {
        name: "splashes_default",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/splashes_default"),
    },
    // Splash picker: presents the `splash` registry as a switchable set.
    BundledPlugin {
        name: "splashes",
        dir: include_dir!("$CARGO_MANIFEST_DIR/../plugins/splashes"),
    },
];

pub(crate) fn is_bundled(plugin: &str) -> bool {
    BUNDLED_PLUGINS.iter().any(|bundled| bundled.name == plugin)
}

pub(crate) fn lib_dir() -> &'static Dir<'static> {
    &BUNDLED_PLUGINS
        .iter()
        .find(|p| p.name == "lib")
        .expect("lib plugin bundled")
        .dir
}

static BUNDLED_DIRS: LazyLock<&'static [&'static Dir<'static>]> = LazyLock::new(|| {
    let dirs: Vec<&'static Dir<'static>> = BUNDLED_PLUGINS.iter().map(|p| &p.dir).collect();
    Vec::leak(dirs)
});

pub struct PluginHost {
    inner: LuaThread,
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
    pub fn new(registry: Arc<ToolRegistry>) -> Result<Self, PluginError> {
        Self::with_jit(registry, true, HostUi::Frontend)
    }

    pub fn with_command_registry(
        registry: Arc<ToolRegistry>,
        command_registry: CommandRegistry,
        jit: bool,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        Self::spawn(
            registry,
            command_registry,
            jit,
            Arc::new(RealFs),
            None,
            None,
            ui,
        )
    }

    /// `jit: false` (the `--no-jit` flag) runs plugin Lua on the O1
    /// interpreter with full debug info. Applied at VM creation, so
    /// every chunk gets it, init.lua files included.
    pub fn with_jit(
        registry: Arc<ToolRegistry>,
        jit: bool,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        Self::with_command_registry(registry, CommandRegistry::new(), jit, ui)
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn with_fs_for_tests(
        registry: Arc<ToolRegistry>,
        fs: Arc<dyn FsBackend>,
        state_dir: PathBuf,
    ) -> Result<Self, PluginError> {
        Self::spawn(
            registry,
            CommandRegistry::new(),
            true,
            fs,
            Some(state_dir),
            None,
            HostUi::Frontend,
        )
    }

    /// A host whose Lua child agents prepare their models through
    /// {session_provider_preparer} instead of the real providers.
    #[cfg(feature = "test-support")]
    pub fn with_session_provider_preparer(
        registry: Arc<ToolRegistry>,
        command_registry: CommandRegistry,
        jit: bool,
        fs: Arc<dyn FsBackend>,
        state_dir: Option<PathBuf>,
        session_provider_preparer: Option<crate::api::agent::SessionProviderPreparer>,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        Self::spawn(
            registry,
            command_registry,
            jit,
            fs,
            state_dir,
            session_provider_preparer,
            ui,
        )
    }

    fn spawn(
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
                bundled_dirs: *BUNDLED_DIRS,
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
            plugin_rules,
            registry,
            command_registry,
        })
    }

    /// The tool registry the host booted with, so tests can execute the
    /// plugins' tools outside the Lua thread.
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
    /// caller can rebuild shared state (like the tool registry) while the
    /// old VM winds down on its own. The flag makes the watchdog abort
    /// in-flight callbacks, `Shutdown` on the priority lane skips ahead of
    /// queued bulk work, and swapping the senders for disconnected ones
    /// makes every later host call fail right at the send; `&mut self`
    /// rules out a call racing the swap. `Drop` still joins the thread.
    pub fn begin_shutdown(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        let _ = self.inner.prio_tx.send(Request::Shutdown);
        self.inner.tx = flume::unbounded().0;
        self.inner.prio_tx = flume::unbounded().0;
    }

    /// Boots the runtime and loads every default bundled plugin into `registry`.
    /// For callers like tests and docgen that want the full builtin set
    /// without building a config.
    pub fn with_all_builtins(registry: Arc<ToolRegistry>) -> Result<Self, PluginError> {
        let mut host = Self::new(registry)?;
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
                "global/init.lua",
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
            self.run_init_file(
                path,
                "project/init.lua",
                PROJECT_INIT_OWNER,
                false,
                &mut merged,
                warnings,
            )?;
        }

        Ok(merged)
    }

    /// `--no-plugins` recovery path: skip every user `init.lua` while the
    /// host and builtin plugins stay live. Centralized so every entry point
    /// (TUI, index, acp, prompt) honors the flag identically.
    pub fn load_init_files_or_skip(
        &self,
        no_plugins: bool,
        project_config: &ProjectConfig,
        warnings: &mut Vec<String>,
    ) -> Result<Option<RawConfig>, PluginError> {
        if project_config.is_ignored() {
            let _ = self.inner.tx.send(Request::IgnoreProject);
        }
        self.load_init_files(InitFiles::resolve(project_config, no_plugins), warnings)
    }

    fn run_init_file(
        &self,
        path: &Path,
        source_name: &str,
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
            self.send_run_init_lua_as(source, source_name.to_owned(), Arc::from(owner), plugin_dir)?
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
            .tx
            .send(Request::SetShell(config.agent.shell.into()))
            .map_err(|_| PluginError::HostDead)?;
        self.load_builtins(&config.plugins)
    }

    pub fn load_builtins(&mut self, config: &PluginsConfig) -> Result<(), PluginError> {
        let result = self.send_builtin_loads(config);
        // Armed even when a load failed, so a caller that only warns about the
        // error is not left interpreting for the rest of the session.
        let _ = self.inner.tx.send(Request::WarmJit);
        result
    }

    fn send_builtin_loads(&self, config: &PluginsConfig) -> Result<(), PluginError> {
        for (plugin, opts) in &config.opts {
            let keys: Vec<&str> = opts.keys().map(String::as_str).collect();
            if !BUNDLED_PLUGINS.iter().any(|p| p.name == plugin.as_str()) {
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
            let dir = match BUNDLED_PLUGINS.iter().find(|p| p.name == builtin.as_str()) {
                Some(p) => &p.dir,
                None => {
                    return Err(PluginError::UnknownPlugin {
                        plugin: builtin.clone(),
                    });
                }
            };
            let init = dir
                .get_file("init.lua")
                .and_then(|f| f.contents_utf8())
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

    #[cfg(feature = "test-support")]
    pub fn pause_worker_for_test(&self) -> flume::Sender<()> {
        let (ready_tx, ready_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        self.inner
            .prio_tx
            .send(Request::TestPause {
                ready: ready_tx,
                release: release_rx,
            })
            .expect("Lua worker is alive");
        ready_rx.recv().expect("Lua worker reached test pause");
        release_tx
    }

    #[cfg(feature = "test-support")]
    pub fn queue_load_source_for_test(
        &self,
        name: &str,
        source: &str,
    ) -> Result<flume::Receiver<Result<(), PluginError>>, PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .prio_tx
            .send(Request::LoadSource {
                name: Arc::from(name),
                source: source.to_owned(),
                plugin_dir: None,
                permissions: PluginPermissions::trusted(),
                opts: PluginOpts::default(),
                reply: reply_tx,
            })
            .map_err(|_| PluginError::HostDead)?;
        Ok(reply_rx)
    }

    #[cfg(feature = "test-support")]
    pub fn collect_garbage_for_test(&self) -> Result<(), PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .tx
            .send(Request::TestCollectGarbage { reply: reply_tx })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx
            .recv()
            .map_err(|_| PluginError::HostDead)?
            .map_err(|source| PluginError::Lua {
                plugin: "<test-gc>".to_owned(),
                source,
            })
    }

    /// Waits until every queued and running Lua task, event callbacks
    /// included, has finished.
    #[cfg(feature = "test-support")]
    pub fn drain_tasks_for_test(&self) {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .tx
            .send(Request::TestDrainTasks { reply: reply_tx })
            .expect("Lua worker is alive");
        reply_rx.recv().expect("Lua worker drained its tasks");
    }

    #[cfg(feature = "test-support")]
    pub fn wait_for_worker_barrier_for_test(&self) {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .tx
            .send(Request::TestBarrier { reply: reply_tx })
            .expect("Lua worker is alive");
        reply_rx.recv().expect("Lua worker reached test barrier");
    }

    /// Option specs declared by loaded plugins via `makima.api.register_options`,
    /// keyed by plugin name. Used by docgen.
    pub fn plugin_options(&self) -> Result<PluginOptionSpecs, PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .tx
            .send(Request::CollectPluginOptions { reply: reply_tx })
            .map_err(|_| PluginError::HostDead)?;
        reply_rx.recv().map_err(|_| PluginError::HostDead)
    }

    /// Builds the provider registry from what the loaded plugins registered
    /// and makes it the one `makima.model` reads. `timeouts` are the defaults
    /// for every request a provider sends through `ctx.send`.
    pub fn provider_registry(
        &self,
        timeouts: Timeouts,
    ) -> Result<Arc<ProviderRegistry>, PluginError> {
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.inner
            .tx
            .send(Request::BuildProviderRegistry {
                timeouts,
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
        // Test-only path today. Once user plugin dirs exist: derive a real
        // plugin name, since the hardcoded "user" would collide across files,
        // pass the `plugins.<name>` opts through, and teach the
        // unknown-plugin guards about user plugin names.
        self.send_load(
            Arc::from("user"),
            source,
            plugin_dir,
            permissions,
            PluginOpts::default(),
        )
    }

    /// The names the plugin registered that makima's own permission defaults are
    /// keyed on. Taking such a name is allowed, and a drop-in replacement may
    /// want the builtin's rules, but the user has to be told which rules the
    /// plugin just inherited. One warning lists them all, because the TUI
    /// flashes a single warning and a per-tool one would drop the rest.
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
            tx: self.inner.tx.clone(),
            shutdown: Arc::clone(&self.inner.shutdown),
            prio_tx: self.inner.prio_tx.clone(),
            modes: Arc::clone(&self.inner.modes),
            tools: Arc::clone(&self.registry),
            session_options: self.inner.session_options.clone(),
            completion: None,
            command_generations: Some(Arc::clone(&self.inner.command_generations)),
            command_arguments: self.inner.command_arguments.clone(),
            command_argument_lifecycle: self.inner.command_argument_lifecycle.clone(),
            splash_frames: self.inner.splash_frames.clone(),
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

    pub fn status_content_reader(&self) -> StatusContentReader {
        self.inner.status_content_reader.clone()
    }

    pub fn ui_action_rx(&self) -> flume::Receiver<UiAction> {
        self.inner.ui_action_rx.clone()
    }
}

#[derive(Clone)]
pub struct EventHandle {
    tx: flume::Sender<Request>,
    /// Set once the host starts shutting down. A handle outlives
    /// `begin_shutdown` -- it holds its own sender clone -- so without this it
    /// would race the dispatch loop for whether a request still gets served.
    shutdown: Arc<AtomicBool>,
    /// User-initiated requests bypass queued bulk work (session restores).
    prio_tx: flume::Sender<Request>,
    /// Shared mode registry; `None`-less so plugins and the Rust agent see
    /// the same definitions. Test handles use an empty builtin set.
    modes: Arc<makima_agent::ModeRegistry>,
    tools: Arc<ToolRegistry>,
    session_options: SessionOptionCatalog,
    /// In-memory stand-in for the Lua completion/expander stores, used only by
    /// tests that build an `App` without a running plugin host. `None` in
    /// production, where the two RPC methods below talk to the Lua thread.
    completion: Option<Arc<TestCompletionBackend>>,
    command_generations: Option<Arc<Mutex<CommandGenerationMap>>>,
    command_arguments: CoalescedLatest<CommandArgumentRequest>,
    command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
    splash_frames: CoalescedLatest<SplashFrameRequest>,
}

/// In-memory completion/expander store for tests with no running Lua thread.
/// Mirrors what the Lua-side stores offer, so `App` code is identical between
/// production (RPC) and tests (direct lookup).
#[derive(Default)]
pub struct TestCompletionBackend {
    sources: std::sync::Mutex<HashMap<String, Vec<ItemSpec>>>,
    expanders: std::sync::Mutex<ExpanderMap>,
}

type ExpanderFn = Box<dyn Fn(&str) -> Result<String, String> + Send + Sync>;
type ExpanderMap = HashMap<String, ExpanderFn>;

impl TestCompletionBackend {
    pub fn new() -> Self {
        Self {
            sources: std::sync::Mutex::new(HashMap::new()),
            expanders: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn register_source(&self, prefix: &str, items: Vec<ItemSpec>) {
        self.sources
            .lock()
            .unwrap()
            .insert(prefix.to_string(), items);
    }

    pub fn register_expander<F>(&self, prefix: &str, f: F)
    where
        F: Fn(&str) -> Result<String, String> + Send + Sync + 'static,
    {
        self.expanders
            .lock()
            .unwrap()
            .insert(prefix.to_string(), Box::new(f));
    }

    fn collect(&self, _ctx: &CompletionCtx) -> Vec<ItemSpec> {
        self.sources
            .lock()
            .unwrap()
            .values()
            .flatten()
            .cloned()
            .collect()
    }

    fn expand(&self, text: &str) -> Result<String, String> {
        let tokens = crate::api::completion::parse_at_tokens(text);
        if tokens.is_empty() {
            return Ok(text.to_string());
        }
        let expanders = self.expanders.lock().unwrap();
        let mut out = String::with_capacity(text.len());
        let mut last_end = 0;
        for tok in &tokens {
            out.push_str(&text[last_end..tok.range.start]);
            match expanders.get(&tok.prefix) {
                Some(f) => out.push_str(&f(&tok.value)?),
                None => out.push_str(&text[tok.range.start..tok.range.end]),
            }
            last_end = tok.range.end;
        }
        out.push_str(&text[last_end..]);
        Ok(out)
    }
}

impl EventHandle {
    pub(crate) fn from_tx(tx: flume::Sender<Request>) -> Self {
        Self {
            tx: tx.clone(),
            shutdown: Arc::default(),
            prio_tx: flume::unbounded().0,
            modes: Arc::new(makima_agent::ModeRegistry::builtin()),
            tools: Arc::new(ToolRegistry::new()),
            session_options: SessionOptionCatalog::default(),
            completion: None,
            command_generations: None,
            command_arguments: CoalescedLatest::new({
                let tx = tx.clone();
                move |work| tx.send(Request::CollectCommandArgumentItems(work)).is_ok()
            }),
            command_argument_lifecycle: CoalescedLatest::with_supersede(
                {
                    let tx = tx.clone();
                    move |work| tx.send(Request::CommandArgumentLifecycle(work)).is_ok()
                },
                lifecycle_superseded,
            ),
            splash_frames: CoalescedLatest::new(move |work| {
                tx.send(Request::SplashFrame(work)).is_ok()
            }),
        }
    }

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
        self.tx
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

    #[doc(hidden)]
    pub fn command_generation_for_test(&self, plugin: &str, command: &str) -> u64 {
        self.command_generations
            .as_ref()
            .and_then(|generations| {
                generations
                    .lock_unpoisoned()
                    .get(&(Arc::from(plugin), Arc::from(command)))
                    .copied()
            })
            .unwrap_or_default()
    }

    /// The behavior the registry runs for {plugin}'s {command}, sending its
    /// `ExecuteCommand` request down this handle.
    #[doc(hidden)]
    pub fn command_behavior_for_test(
        &self,
        plugin: &str,
        command: &str,
    ) -> Arc<dyn CommandBehavior> {
        Arc::new(LuaCommandBehavior {
            plugin: Arc::from(plugin),
            command: Arc::from(command),
            generation: self.command_generation_for_test(plugin, command),
            tx: self.tx.clone(),
        })
    }

    #[doc(hidden)]
    pub fn disconnected_for_test() -> Self {
        Self::from_tx(flume::unbounded().0)
    }

    /// Test sibling of `disconnected_for_test` that carries a specific mode
    /// registry, for exercising mode-gated plan behavior.
    #[doc(hidden)]
    pub fn disconnected_for_test_with_modes(modes: Arc<makima_agent::ModeRegistry>) -> Self {
        Self {
            tx: flume::unbounded().0,
            shutdown: Arc::default(),
            prio_tx: flume::unbounded().0,
            modes,
            tools: Arc::new(ToolRegistry::new()),
            session_options: SessionOptionCatalog::default(),
            completion: None,
            command_generations: None,
            command_arguments: CoalescedLatest::new(|_| false),
            command_argument_lifecycle: CoalescedLatest::new(|_| false),
            splash_frames: CoalescedLatest::new(|_| false),
        }
    }

    /// Test handle backed by an in-memory completion/expander store, so `@`
    /// completion and submit expansion work without a running plugin host.
    #[doc(hidden)]
    pub fn with_completion_for_test(backend: Arc<TestCompletionBackend>) -> Self {
        Self {
            shutdown: Arc::default(),
            tx: flume::unbounded().0,
            prio_tx: flume::unbounded().0,
            modes: Arc::new(makima_agent::ModeRegistry::builtin()),
            tools: Arc::new(ToolRegistry::new()),
            session_options: SessionOptionCatalog::default(),
            completion: Some(backend),
            command_generations: None,
            command_arguments: CoalescedLatest::new(|_| false),
            command_argument_lifecycle: CoalescedLatest::new(|_| false),
            splash_frames: CoalescedLatest::new(|_| false),
        }
    }

    /// True when no runtime is draining requests. Production handles stay
    /// connected for the host's lifetime; the disconnected-for-test handle
    /// and a host whose thread has shut down both report true. Callers use
    /// this to skip async side effects (e.g. a restore-complete flip) that
    /// no live consumer would ever observe.
    pub fn is_disconnected(&self) -> bool {
        self.tx.is_disconnected() && self.prio_tx.is_disconnected()
    }

    /// Test probe sibling of `from_tx`: collapses both senders onto one
    /// channel so a `RequestProbe` sees every request, including the
    /// `prio_tx`-routed commands and keybind callbacks that `from_tx`
    /// would route to a disconnected channel.
    #[cfg(feature = "test-support")]
    pub(crate) fn probed_for_test(shared: flume::Sender<Request>) -> Self {
        Self {
            shutdown: Arc::default(),
            tx: shared.clone(),
            prio_tx: shared.clone(),
            modes: Arc::new(makima_agent::ModeRegistry::builtin()),
            tools: Arc::new(ToolRegistry::new()),
            session_options: SessionOptionCatalog::default(),
            completion: None,
            command_generations: None,
            command_arguments: CoalescedLatest::new({
                let shared = shared.clone();
                move |work| {
                    shared
                        .send(Request::CollectCommandArgumentItems(work))
                        .is_ok()
                }
            }),
            command_argument_lifecycle: CoalescedLatest::with_supersede(
                {
                    let shared = shared.clone();
                    move |work| shared.send(Request::CommandArgumentLifecycle(work)).is_ok()
                },
                lifecycle_superseded,
            ),
            splash_frames: CoalescedLatest::new(move |work| {
                shared.send(Request::SplashFrame(work)).is_ok()
            }),
        }
    }

    /// Queues {request} on its lane without waiting for it to run. Returns
    /// false when the host has stopped, so the request never runs.
    fn post(&self, request: Request) -> bool {
        let name: &'static str = (&request).into();
        let tx = match request.lane() {
            Lane::Normal => &self.tx,
            Lane::Priority => &self.prio_tx,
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

    /// Install explicit agent target and discovery services supplied by the host.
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

    /// Supply session snapshots for hosts without an interactive event loop.
    pub fn install_session_snapshot(&self, provider: crate::api::session::SessionSnapshotFn) {
        self.post(Request::InstallSessionSnapshot { provider });
    }

    pub fn collect_prompt_slots(&self) -> ResolvedSlots {
        self.request_prompt_slots().recv().unwrap_or_default()
    }

    /// Gather `@`-completion candidates from every registered source, for the
    /// popup opened with `ctx` (mode + available models). Returns empty when no
    /// host is connected.
    pub fn collect_command_argument_items(
        &self,
        context: CommandArgumentContext,
        cancel: makima_agent::CancelToken,
    ) -> Option<flume::Receiver<Vec<crate::CommandArgumentItem>>> {
        let (reply, rx) = flume::bounded(1);
        self.command_arguments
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
        self.command_argument_lifecycle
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
        if let Some(backend) = &self.completion {
            return backend.collect(ctx);
        }
        let (tx, rx) = flume::bounded(1);
        if self
            .tx
            .send(Request::CollectCompletionItems {
                ctx: ctx.clone(),
                reply: tx,
            })
            .is_err()
        {
            return Vec::new();
        }
        rx.recv().unwrap_or_default()
    }

    /// Rewrite a finished prompt by dispatching each `@prefix:value` token to
    /// its registered expander. A disconnected handle (no host) passes the text
    /// through unchanged so plain prompts still submit.
    pub fn expand_references(&self, text: &str) -> Result<String, String> {
        if let Some(backend) = &self.completion {
            return backend.expand(text);
        }
        let (tx, rx) = flume::bounded(1);
        if self
            .tx
            .send(Request::ExpandReferences {
                text: text.to_string(),
                reply: tx,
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
        self.post(Request::RestoreToolAsync { item, event_tx });
    }

    /// Runs the callback registered for a clickable `set_status_content`
    /// entry.
    pub fn click_region(&self, id: u32) {
        self.post(Request::ClickRegion { id });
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
    /// `event_tx`. Callers need no knowledge of the runtime's warm cache.
    pub fn request_click_with_fallback(
        &self,
        tool_use_id: String,
        row: usize,
        item: RestoreItem,
        event_tx: makima_agent::EventSender,
    ) {
        self.post(Request::ClickTool {
            tool_use_id,
            row,
            fallback: Some(Box::new(ClickFallback { item, event_tx })),
        });
    }

    /// Clears {flag} once every restore item queued so far has finished.
    pub fn send_restore_complete(&self, flag: Arc<AtomicBool>) {
        self.post(Request::RestoreComplete {
            on_idle: Box::new(move || flag.store(false, Ordering::Relaxed)),
        });
    }

    /// Blocks until every restore item queued so far has finished.
    #[doc(hidden)]
    pub fn wait_restore_complete_for_test(&self) {
        const DEADLINE: Duration = runtime::RESTORE_ITEM_TIMEOUT.saturating_mul(2);
        let (idle_tx, idle_rx) = flume::bounded(1);
        self.post(Request::RestoreComplete {
            on_idle: Box::new(move || {
                let _ = idle_tx.send(());
            }),
        });
        idle_rx
            .recv_timeout(DEADLINE)
            .expect("restore batch never completed");
    }

    pub fn fire_autocmd(&self, event: &str, data: serde_json::Value) {
        self.post(Request::FireAutocmd {
            event: event.to_owned(),
            data,
            agent: None,
        });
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
        self.post(Request::ObserveAgents(manager.clone()));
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
        if self.tx.is_disconnected() && self.prio_tx.is_disconnected() {
            return None;
        }
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.splash_frames
            .submit(SplashFrameRequest {
                width,
                height,
                elapsed_secs,
                fade,
                reply: reply_tx,
            })
            .then_some(reply_rx)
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

    /// Convenience: frame-only view of [`Self::splash_pull`].
    pub fn splash_frame(
        &self,
        width: u16,
        height: u16,
        elapsed_secs: f32,
        fade: f32,
    ) -> Option<SplashFrame> {
        self.splash_pull(width, height, elapsed_secs, fade).frame()
    }

    /// Push fresh version/update info into the Lua-side `VersionStore` via the
    /// priority lane so a frame pull queued right after sees it in channel
    /// order. Only called when the reported version actually changes.
    pub fn set_version(&self, current: &str, latest: Option<&str>) {
        self.post(Request::SetVersion {
            current: current.to_owned(),
            latest: latest.map(str::to_owned),
        });
    }

    pub fn set_clock_format(&self, format: makima_config::ClockFormat) {
        self.post(Request::SetClockFormat(format));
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
        self.post(Request::RunKeybindCallback {
            id,
            target: target.map(Box::new),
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
