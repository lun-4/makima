use super::async_task::{DeferQueue, SpawnQueue};
use super::commands::{
    CommandArgumentLifecycleRequest, CommandArgumentRequest, CommandPublisher,
    command_registrations, replace_command_producer,
};
use super::modules::{BundledModules, CodegenQueue, ModuleLoader, queue_codegen};
use super::request::{Request, RequestLanes, RequestTx};
use super::task::{
    LiveTasks, PermissionScopesContext, TaskCell, TaskScope, WarmTools, run_callback, run_detached,
    validate_plugin_effect, with_jobs,
};
use super::tool_call::{plugin_fn, run_describe};
use super::watchdog::interrupt_reason;
use super::{HintContent, HostId, LastHintAnswers, LoadResult, PromptHintCallbacks};
use crate::api::autocmd::AutocmdStore;
use crate::api::r#fn::{JobOwner, JobStore};
use crate::api::fs::FsBackend;
use crate::api::keymap::{KeymapStore, KeymapWriter};
use crate::api::options::{PluginOptionSpecs, PluginOpts};
use crate::api::prompt::{FailedLoads, PromptStore};
use crate::api::provider::ProviderStore;
use crate::api::registry::{
    PluginRegistrations, abort_live_load, begin_live_load, commit_live_load, release_keys,
};
use crate::api::session_option::{
    SessionOptionStore, SessionOptionValidation, SessionOptionValidators,
    activate_pending as activate_session_options, commit_catalog as commit_session_option_catalog,
    restore as restore_session_options, unload as unload_session_options,
};
use crate::api::slot::{LayeredTools, SlotStore};
use crate::api::store::Store;
use crate::api::timer::TimerStore;
use crate::api::tool::{LocalDescribe, LuaTool, ToolKeys, resolve_rules};
use crate::api::ui::HintStore;
use crate::api::ui::bar::{BarStore, BarWriter};
use crate::api::ui::toast::{ToastStore, ToastWriter};
use crate::api::util::command::{
    CommandEntry, CommandGenerationMap, CommandHandlerMap, HintWriter, PendingCommandMap,
    RetiredCommandHandlerMap, UiAction,
};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::from_lua;
use crate::api::util::picker::PickerCallbacks;
use crate::api::util::setup::ConfigStore;
use crate::api::{completion, create_makima_global};
use crate::bundle::Bundle;
use crate::coalesced_latest::CoalescedLatest;
use crate::ctx::Ctx;
use crate::error::PluginError;
use crate::loader::GLOBAL_INIT_OWNER;
use crate::orchestration::TrustedTarget;
use crate::plugin_permissions::{PluginPermissions, load_plugin_permissions};
use luau_host::{HostConfig, InterruptCheck, LuauHost, Watchdog};
use makima_agent::cancel::CancelToken;
use makima_agent::permissions::PluginRuleStore;
use makima_agent::prompt::{PromptSource, ResolvedSlots};
use makima_agent::shell::ResolvedShell;
use makima_agent::tools::{PermissionScopes, RegistryError, Tool, ToolRegistry, ToolSource};
use makima_commands::{CommandRegistry, Producer, Registration};
use makima_config::{RawConfig, Shell};
use makima_domain::LockExt;
use makima_domain::id::SessionRef;
use mlua::{Function, Lua, Value as LuaValue, ffi};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOOL_LIFECYCLE_BUDGET: Duration = Duration::from_secs(2);
/// Native codegen budget spent inside each splash frame pull: the idle-only
/// drain in the dispatcher starves under a continuous frame stream.
const SPLASH_CODEGEN_BUDGET: Duration = Duration::from_millis(2);
const SPLASH_CODEGEN_MAX_STEPS: usize = 8;
/// Turns a runaway plugin's process OOM-kill into a catchable Lua error.
pub(crate) const LUA_MEMORY_LIMIT: usize = 512 * 1024 * 1024;
static NEXT_HOST_ID: AtomicU64 = AtomicU64::new(1);

pub(super) struct PluginOwner {
    pub(super) generation: u64,
    pub(super) tools: HashMap<Arc<str>, ToolKeys>,
    pub(super) permissions: PluginPermissions,
}

pub(super) type PluginMap = Rc<RefCell<HashMap<Arc<str>, PluginOwner>>>;

pub(crate) struct LoadingPlugin(pub(crate) Arc<str>, pub(crate) u64);

pub(crate) fn loading_plugin_is(lua: &Lua, plugin: &str) -> bool {
    lua.app_data_ref::<LoadingPlugin>()
        .is_some_and(|loading| loading.0.as_ref() == plugin)
}

/// The plugin whose load is running its main chunk.
pub(crate) fn loading_plugin(lua: &Lua) -> Option<Arc<str>> {
    lua.app_data_ref::<LoadingPlugin>()
        .map(|loading| Arc::clone(&loading.0))
}

pub(crate) fn loading_plugin_generation(lua: &Lua, plugin: &str) -> Option<u64> {
    lua.app_data_ref::<LoadingPlugin>()
        .filter(|loading| loading.0.as_ref() == plugin)
        .map(|loading| loading.1)
}

/// The load generation of {plugin}'s committed copy.
pub(crate) fn committed_plugin_generation(lua: &Lua, plugin: &str) -> Option<u64> {
    lua.app_data_ref::<SessionOptionStore>()?.committed(plugin)
}

pub(crate) fn require_plugin_load(lua: &Lua, plugin: &str, api: &str) -> mlua::Result<()> {
    validate_plugin_effect(lua).map_err(mlua::Error::runtime)?;
    if loading_plugin_is(lua, plugin) {
        Ok(())
    } else {
        Err(mlua::Error::runtime(format!(
            "{api} may only be called at the top level during plugin load"
        )))
    }
}

pub(super) struct LuaRuntime {
    /// Held for its Drop (joins the poker thread). Field order doesn't
    /// matter: the thread keeps its own `Lua` clone alive.
    _watchdog: Watchdog,
    /// Held for its Drop, which releases the VM clone it captures.
    _local_describe: LocalDescribe,
    pub(super) lua: Lua,
    plugin_rules: Arc<PluginRuleStore>,
    pub(super) plugins: PluginMap,
    pub(super) live_tasks: LiveTasks,
    pub(super) warm_tools: WarmTools,
    pub(super) registry: Arc<ToolRegistry>,
    pub(super) tx: flume::Sender<Request>,
    pub(super) shutdown: Arc<AtomicBool>,
    pub(super) bundled: BundledModules,
    codegen_queue: CodegenQueue,
    pub(super) ui_action_tx: Option<flume::Sender<UiAction>>,
    command_registry: CommandRegistry,
    pub(super) command_producers: Arc<Mutex<HashMap<Arc<str>, Producer>>>,
    pub(super) command_arguments: CoalescedLatest<CommandArgumentRequest>,
    pub(super) command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
}

impl LuaRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        registry: Arc<ToolRegistry>,
        modes: Arc<makima_agent::ModeRegistry>,
        lanes: RequestLanes,
        shutdown: Arc<AtomicBool>,
        bundle: Bundle,
        ui_action_tx: Option<flume::Sender<UiAction>>,
        command_registry: CommandRegistry,
        command_generations: Arc<Mutex<CommandGenerationMap>>,
        keymap_writer: KeymapWriter,
        hint_writer: HintWriter,
        bar_writer: BarWriter,
        toast_writer: ToastWriter,
        jit: bool,
        plugin_rules: Arc<PluginRuleStore>,
        session_options: makima_agent::session::coordinator::SessionOptionCatalog,
        state_dir: Option<PathBuf>,
        fs: Arc<dyn FsBackend>,
    ) -> Result<Self, PluginError> {
        let RequestLanes {
            tx,
            command_arguments,
            command_argument_lifecycle,
            ..
        } = lanes;
        let LuauHost {
            lua,
            compiler,
            watchdog,
        } = LuauHost::new(HostConfig {
            jit,
            memory_limit: LUA_MEMORY_LIMIT,
            shutdown: Arc::clone(&shutdown),
            interrupt_check: InterruptCheck::new(interrupt_reason),
            explicit_type_instantiation: false,
            introspection: true,
        })
        .map_err(|error| PluginError::Lua {
            plugin: "<init>".to_owned(),
            source: error.into(),
        })?;

        lua.set_app_data(RequestTx(tx.clone()));
        if let Some(sender) = &ui_action_tx {
            lua.set_app_data(sender.clone());
        }
        lua.set_app_data(HostId(NEXT_HOST_ID.fetch_add(1, Ordering::Relaxed)));
        lua.set_app_data(CommandHandlerMap::new());
        lua.set_app_data(crate::api::util::command::RetiredCommandHandlerMap::new());
        lua.set_app_data(Arc::clone(&command_generations));
        lua.set_app_data(JobStore::new());
        lua.set_app_data(bundle);
        lua.set_app_data(SpawnQueue::new());
        lua.set_app_data(DeferQueue::new());
        lua.set_app_data(crate::api::top::NotifyHandler::default());
        lua.set_app_data(PromptHintCallbacks::default());
        lua.set_app_data(LastHintAnswers::default());
        lua.set_app_data(PluginOptionSpecs::default());
        lua.set_app_data(SessionOptionStore::default());
        lua.set_app_data(SessionOptionValidators::default());
        lua.set_app_data(SessionOptionValidation::default());
        lua.set_app_data(session_options);
        lua.set_app_data(AutocmdStore::default());
        lua.set_app_data(crate::api::usage::UsageMirror::default());
        lua.set_app_data(makima_config::ClockFormat::default());
        lua.set_app_data(ResolvedShell::from(Shell::default()));
        lua.set_app_data(TimerStore::new());
        lua.set_app_data(Store::default());
        lua.set_app_data(crate::api::state::StateStore::default());
        lua.set_app_data(ProviderStore::default());
        lua.set_app_data(crate::api::prompt::PromptStore::default());
        lua.set_app_data(FailedLoads::default());
        let strategies = crate::api::compaction::StrategyStore::default();
        let reserves = strategies.reserves();
        lua.set_app_data(strategies);
        lua.set_app_data(crate::credentials::RefreshFlights::default());
        let layered: Arc<LayeredTools> = Arc::default();
        lua.set_app_data(SlotStore::new(Arc::clone(&layered)));
        registry.set_hook(crate::hook::SlotHook {
            tx: tx.clone(),
            layered,
        });
        let agent_hooks = crate::hook::AgentHooks::default();
        registry.set_pre_tool_call_hook(crate::hook::PreToolCallBridge {
            tx: tx.clone(),
            hooked: agent_hooks.hooked(),
        });
        registry.set_compaction_strategy(crate::api::compaction::CompactionBridge {
            tx: tx.clone(),
            reserves,
        });
        lua.set_app_data(crate::api::compaction::StrategyWarnings::default());
        lua.set_app_data(agent_hooks);
        lua.set_app_data(crate::splash::VersionInfo::default());
        lua.set_app_data(crate::splash::PerfInfo::default());
        lua.set_app_data(KeymapStore::new());
        lua.set_app_data(keymap_writer);
        lua.set_app_data(HintStore::new());
        lua.set_app_data(hint_writer);
        lua.set_app_data(crate::api::ui::label::LabelPolicies::default());
        lua.set_app_data(crate::api::renderer::Renderers::default());
        lua.set_app_data(BarStore::new(bar_writer));
        lua.set_app_data(ToastStore::new(toast_writer));
        lua.set_app_data(Arc::clone(&registry));
        lua.set_app_data(Arc::clone(&modes));
        if let Some(state_dir) = state_dir {
            lua.set_app_data(crate::api::env::StateDirOverride(state_dir));
        }
        lua.set_app_data(crate::api::fs::FsBackendHandle(fs));
        let command_producers = Arc::new(Mutex::new(HashMap::new()));
        lua.set_app_data(CommandPublisher {
            registry: command_registry.clone(),
            producers: Arc::clone(&command_producers),
            command_generations: Arc::clone(&command_generations),
            tx: tx.clone(),
            command_arguments: command_arguments.clone(),
            command_argument_lifecycle: command_argument_lifecycle.clone(),
        });
        lua.set_app_data(PickerCallbacks::new());
        completion::install(&lua);

        let plugins: PluginMap = Rc::new(RefCell::new(HashMap::new()));
        let local_describe = {
            let (lua, plugins) = (lua.clone(), Rc::clone(&plugins));
            LocalDescribe::install(move |plugin, tool, dctx| {
                run_describe(&lua, &plugins, plugin, tool, dctx)
            })
        };

        Ok(Self {
            _watchdog: watchdog,
            _local_describe: local_describe,
            lua,
            plugin_rules,
            plugins,
            live_tasks: Rc::new(RefCell::new(HashMap::new())),
            warm_tools: Rc::new(RefCell::new(VecDeque::new())),
            registry,
            tx,
            shutdown,
            bundled: BundledModules {
                bundle,
                compiler,
                bytecode: Arc::default(),
            },
            codegen_queue: jit.then(Arc::default),
            ui_action_tx,
            command_registry,
            command_producers,
            command_arguments,
            command_argument_lifecycle,
        })
    }

    /// False once nothing is left to compile.
    pub(super) fn codegen_step(&self) -> bool {
        let Some(queue) = self.codegen_queue.as_ref() else {
            return false;
        };
        let Some(func) = queue.lock().expect("codegen queue").pop() else {
            return false;
        };
        let compiled = unsafe {
            self.lua
                .exec_raw::<()>(func, |state| ffi::luau_codegen_compile(state, -1))
        };
        if let Err(e) = compiled {
            tracing::debug!(error = %e, "native codegen failed");
        }
        true
    }

    pub(super) fn codegen_budgeted(&self) {
        if self.codegen_queue.is_none() {
            return;
        }
        let deadline = Instant::now() + SPLASH_CODEGEN_BUDGET;
        for _ in 0..SPLASH_CODEGEN_MAX_STEPS {
            if Instant::now() >= deadline || !self.codegen_step() {
                return;
            }
        }
    }

    fn abort_candidate_jobs(&self, plugin: &str, generation: u64) {
        with_jobs(&self.lua, |store| {
            store.abort_candidate(&self.lua, plugin, generation);
        });
    }

    fn promote_candidate_jobs(&self, plugin: &str, generation: u64) {
        with_jobs(&self.lua, |store| {
            store.promote_candidate(plugin, generation)
        });
    }

    pub(super) fn tool_lifecycle(
        &self,
        plugin: Arc<str>,
        tool: &str,
        generation: u64,
        root: makima_agent::AgentRef,
        trigger: makima_agent::actor::ToolLifecycleTrigger,
    ) -> Result<(), String> {
        let callback: Function = {
            let plugins = self.plugins.borrow();
            let key = plugins
                .get(&plugin)
                .filter(|owner| owner.generation == generation)
                .and_then(|owner| owner.tools.get(tool))
                .and_then(|keys| keys.lifecycle.as_ref())
                .ok_or("tool lifecycle generation is unavailable")?;
            self.lua.registry_value(key).map_err(|e| e.to_string())?
        };
        let services =
            crate::orchestration::services(&self.lua).ok_or("tool lifecycle has no host")?;
        let template = services.template(&root)?;
        let _scope = TaskScope::new(
            &self.lua,
            TaskCell::new(
                CancelToken::none(),
                Some(Instant::now() + TOOL_LIFECYCLE_BUDGET),
                None,
            ),
        );
        let ctx = LuaCtx::trusted_context(
            &self.lua,
            TrustedTarget {
                target: root,
                template,
            },
            plugin,
        );
        smol::block_on(futures_lite::future::poll_once(
            callback.call_async::<()>((trigger.as_str(), ctx)),
        ))
        .ok_or("tool lifecycle callback cannot yield")?
        .map_err(|e| e.to_string())
    }

    pub(super) fn drain_tool_lifecycles(&self, plugin: &Arc<str>) {
        let Some(services) = crate::orchestration::services(&self.lua) else {
            return;
        };
        let mut drains = Vec::new();
        for root in services.roots_for_lifecycle() {
            for entry in root
                .manager()
                .close_tool_lifecycles(root.id(), Some(plugin))
            {
                drains.push((root.clone(), entry));
            }
        }
        for (root, entry) in drains {
            let generation = self
                .plugins
                .borrow()
                .get(plugin)
                .filter(|owner| owner.tools.contains_key(entry.name()))
                .map(|owner| owner.generation);
            if let Some(generation) = generation
                && let Err(error) = self.tool_lifecycle(
                    plugin.clone(),
                    entry.name(),
                    generation,
                    root,
                    makima_agent::actor::ToolLifecycleTrigger::Closing,
                )
            {
                tracing::warn!(tool = entry.name(), %error, "conditional tool drain failed");
            }
        }
    }

    /// What the hint callback {func} of {source} gives: its text, nothing
    /// for `nil`, and when it fails what it last gave. One that fails
    /// before it ever answered gives `None`: nobody knows what it holds.
    async fn run_hint_callback(
        &self,
        source: &PromptSource,
        func: Function,
    ) -> Option<Option<String>> {
        let result: mlua::Result<LuaValue> =
            run_detached(&self.lua, func.call_async::<LuaValue>(())).await;
        let key = (
            Arc::clone(&source.plugin),
            Arc::clone(&source.slot),
            Arc::clone(&source.name),
        );
        let answer = match result {
            Ok(LuaValue::String(s)) => Some(s.to_string_lossy()),
            Ok(LuaValue::Nil) => None,
            failed => {
                let last = self
                    .lua
                    .app_data_ref::<LastHintAnswers>()
                    .and_then(|answers| answers.0.get(&key).cloned());
                let error = match failed {
                    Err(error) => error.to_string(),
                    Ok(value) => format!("returned a {}, not a string", value.type_name()),
                };
                tracing::warn!(
                    plugin = %source.plugin,
                    slot = %source.slot,
                    name = %source.name,
                    %error,
                    keeps_last = last.is_some(),
                    "prompt hint callback failed"
                );
                return last;
            }
        };
        if let Some(mut answers) = self.lua.app_data_mut::<LastHintAnswers>() {
            answers.0.insert(key, answer.clone());
        }
        Some(answer)
    }

    /// The templates, texts and failed loads as they are now, and each hint
    /// in every template that declares its slot with its kind. A hint that
    /// names a template which cannot take it is only logged: the template
    /// may register later.
    pub(super) async fn collect_prompt_slots(&self) -> ResolvedSlots {
        struct Pending {
            observations: Vec<PromptSource>,
            content: Option<PendingContent>,
        }
        enum PendingContent {
            Static(String),
            Callback(Function),
        }

        let mut slots = ResolvedSlots::default();
        if let Some(store) = self.lua.app_data_ref::<PromptStore>() {
            store.fill(&mut slots);
        }
        if let Some(failed) = self.lua.app_data_ref::<FailedLoads>() {
            slots.set_failed_loads(failed.list());
        }
        let pending: Vec<Pending> = {
            let Some(map) = self.lua.app_data_ref::<PromptHintCallbacks>() else {
                return slots;
            };
            map.iter()
                .flat_map(|(plugin, regs)| {
                    let slots = &slots;
                    regs.iter().map(move |r| {
                        let observations: Vec<_> = slots
                            .templates()
                            .filter(|(name, entry)| {
                                r.prompts
                                    .as_ref()
                                    .is_none_or(|prompts| prompts.contains(*name))
                                    && entry
                                        .template
                                        .slot(&r.slot)
                                        .is_some_and(|slot| slot.kind == r.kind)
                            })
                            .map(|(name, _)| PromptSource {
                                template: Arc::clone(name),
                                slot: Arc::clone(&r.slot),
                                plugin: Arc::clone(plugin),
                                name: Arc::clone(&r.name),
                                content: None,
                            })
                            .collect();
                        if let Some(prompts) = &r.prompts
                            && prompts.iter().any(|prompt| {
                                !observations
                                    .iter()
                                    .any(|source: &PromptSource| source.template == *prompt)
                            })
                        {
                            tracing::warn!(
                                plugin = %plugin,
                                slot = %r.slot,
                                kind = %r.kind,
                                name = %r.name,
                                templates = ?prompts,
                                "a prompt hint names a template that has no such slot"
                            );
                        }
                        let content = match &r.content {
                            HintContent::Static(s) => Some(PendingContent::Static(s.clone())),
                            HintContent::Callback(key) => match self.lua.registry_value(key) {
                                Ok(func) => Some(PendingContent::Callback(func)),
                                Err(e) => {
                                    tracing::warn!(plugin = %plugin, error = %e, "failed to read prompt hint callback");
                                    None
                                }
                            },
                        };
                        Pending { observations, content }
                    })
                })
                .collect()
        };

        for item in pending {
            let content = match item.content {
                Some(PendingContent::Static(s)) => Some(s),
                Some(PendingContent::Callback(func)) => {
                    let Some(observation) = item.observations.first() else {
                        continue;
                    };
                    let Some(answer) = self.run_hint_callback(observation, func).await else {
                        item.observations
                            .into_iter()
                            .for_each(|observation| slots.mark_unanswered(observation));
                        continue;
                    };
                    answer
                }
                None => None,
            };
            for mut observation in item.observations {
                observation.content = content.clone();
                slots.observe(observation);
            }
        }
        slots
    }

    fn prepare_pending_commands(
        &self,
        plugin: &Arc<str>,
        pending: &crate::api::util::command::PendingCommandMap,
    ) -> Result<Vec<Registration>, PluginError> {
        let pending = pending.lock_unpoisoned();
        let registrations = command_registrations(
            &self.lua,
            Some(&pending),
            plugin,
            &self.tx,
            &self.command_arguments,
            &self.command_argument_lifecycle,
        )
        .map_err(|source| PluginError::Lua {
            plugin: plugin.to_string(),
            source,
        })?;
        makima_commands::validate_registrations(registrations).map_err(|error| PluginError::Lua {
            plugin: plugin.to_string(),
            source: mlua::Error::runtime(format!("invalid command registration: {error}")),
        })
    }

    fn active_command_registrations(
        &self,
        plugin: &Arc<str>,
    ) -> Result<Vec<Registration>, PluginError> {
        let commands = self.lua.app_data_ref::<CommandHandlerMap>();
        command_registrations(
            &self.lua,
            commands.as_ref().and_then(|commands| commands.get(plugin)),
            plugin,
            &self.tx,
            &self.command_arguments,
            &self.command_argument_lifecycle,
        )
        .map_err(|source| PluginError::Lua {
            plugin: plugin.to_string(),
            source,
        })
    }

    fn commit_commands(&self, plugin: &Arc<str>, pending: &PendingCommandMap) {
        let candidate = std::mem::take(&mut *pending.lock_unpoisoned());
        let old = self
            .lua
            .app_data_mut::<CommandHandlerMap>()
            .and_then(|mut live| live.insert(Arc::clone(plugin), candidate));
        if let Some(commands) = self.lua.app_data_ref::<CommandHandlerMap>() {
            let generations = self
                .lua
                .app_data_ref::<Arc<Mutex<CommandGenerationMap>>>()
                .expect("command generation map initialized");
            let mut generations = generations.lock_unpoisoned();
            generations.retain(|(owner, _), _| owner != plugin);
            if let Some(commands) = commands.get(plugin) {
                generations.extend(commands.iter().map(|(name, entry)| {
                    ((Arc::clone(plugin), Arc::clone(name)), entry.generation)
                }));
            }
        }
        if let Some(entries) = old {
            self.retire_commands(plugin, entries);
        }
    }

    /// Retired handlers stay readable until requests queued before the
    /// retirement have run; `DropCommandKeys` releases them after those.
    fn retire_commands(&self, plugin: &Arc<str>, entries: HashMap<Arc<str>, CommandEntry>) {
        if let Some(mut retired) = self.lua.app_data_mut::<RetiredCommandHandlerMap>() {
            retired.push((Arc::clone(plugin), entries));
        }
        if self
            .tx
            .send(Request::DropCommandKeys {
                plugin: Arc::clone(plugin),
            })
            .is_err()
        {
            tracing::warn!(%plugin, "lua thread queue closed; retired command keys stay until shutdown");
        }
    }

    fn build_env(
        &self,
        makima: mlua::Table,
        require_root: Option<PathBuf>,
    ) -> Result<mlua::Table, mlua::Error> {
        let env = self.lua.create_table()?;
        // Luau only enters native code when the function's env is a safe
        // table (CHECK_SAFE_ENV); without it WarmJit compiles dead code.
        env.set_safeenv(true);
        env.set("makima", makima)?;

        if require_root.is_some() || !self.bundled.bundle.is_empty() {
            let require_fn = self.create_require_fn(&env, require_root)?;
            env.set("require", require_fn)?;
        }

        let meta = self.lua.create_table()?;
        meta.set("__index", self.lua.globals())?;
        env.set_metatable(Some(meta))?;
        Ok(env)
    }

    /// Bundled dirs go first so plugins can `require()` shared modules
    /// (like `makima.truncate`) without touching the filesystem.
    fn create_require_fn(
        &self,
        env: &mlua::Table,
        require_root: Option<PathBuf>,
    ) -> Result<Function, mlua::Error> {
        let loader = ModuleLoader {
            bundled: self.bundled.clone(),
            lua_dir: require_root.map(|r| r.canonicalize().unwrap_or(r)),
            env: env.clone(),
            codegen: self.codegen_queue.clone(),
            loaded: self.lua.create_table()?,
            loading: self.lua.create_table()?,
        };

        self.lua
            .create_function(move |lua, modname: String| loader.require(lua, &modname))
    }

    /// `plugins.<name>` options only reach a plugin through
    /// `makima.api.register_options`; if the plugin never declared any, every
    /// key the user set is a typo or unsupported, so fail the load loudly.
    fn check_opts_consumed(
        &self,
        name: &str,
        opts: &PluginOpts,
        pending: &crate::api::options::PendingPluginOptionSpecs,
    ) -> Result<(), mlua::Error> {
        if opts.is_empty() || pending.lock_unpoisoned().is_some() {
            return Ok(());
        }
        let keys: Vec<&str> = opts.keys().map(String::as_str).collect();
        Err(mlua::Error::runtime(format!(
            "unknown options in plugins.{name}: {} (this plugin declares no options via makima.api.register_options)",
            keys.join(", ")
        )))
    }

    pub(super) async fn load_source(
        &mut self,
        identity: (Arc<str>, &str),
        source: &str,
        plugin_dir: Option<PathBuf>,
        permissions: &PluginPermissions,
        opts: PluginOpts,
        config_store: Option<&ConfigStore>,
    ) -> LoadResult {
        let (name, source_name) = identity;
        let map_err = |e: mlua::Error| PluginError::Lua {
            plugin: source_name.to_owned(),
            source: e,
        };
        let generation = self
            .lua
            .app_data_ref::<SessionOptionStore>()
            .map_or(1, |store| store.next_generation(&name));
        let registrations =
            PluginRegistrations::begin(&self.lua, &name, generation).map_err(map_err)?;
        begin_live_load(&self.lua, &name, generation);
        let published = async {
            let require_root = plugin_dir.as_ref().map(|d| d.join("lua"));
            // Global and project config share one root, so a plugin sees the
            // same stores from either.
            let root_name = if config_store.is_some() {
                Arc::from(GLOBAL_INIT_OWNER)
            } else {
                Arc::clone(&name)
            };
            let (makima, root) = create_makima_global(
                &self.lua,
                registrations.clone(),
                Arc::clone(&name),
                root_name,
                self.ui_action_tx.clone(),
                permissions,
                Arc::clone(&opts),
            )
            .map_err(map_err)?;
            if let Some(cs) = config_store {
                let setup_fn = crate::api::util::setup::create_setup_fn(&self.lua, Arc::clone(cs))
                    .map_err(map_err)?;
                makima.set("setup", setup_fn).map_err(map_err)?;
            }
            let env = self.build_env(makima, require_root).map_err(map_err)?;

            self.lua
                .set_app_data(LoadingPlugin(Arc::clone(&name), generation));
            let main_fn = self
                .lua
                .load(source)
                .set_name(source_name)
                .set_environment(env)
                .into_function();
            let exec_result = match main_fn {
                Ok(func) => {
                    queue_codegen(&self.codegen_queue, &func);
                    func.call_async::<()>(Ctx::Plugin(root)).await
                }
                Err(e) => Err(e),
            };
            self.lua.remove_app_data::<LoadingPlugin>();
            exec_result
                .and_then(|()| self.check_opts_consumed(&name, &opts, &registrations.options))
                .map_err(map_err)?;
            self.publish_load(&name, generation, &registrations).await
        }
        .await;
        if let Err(error) = published {
            self.abort_candidate_jobs(&name, generation);
            abort_live_load(&self.lua, &name, generation);
            registrations.discard(&self.lua);
            if let Some(mut failed) = self.lua.app_data_mut::<FailedLoads>() {
                failed.record(&name, error.to_string());
            }
            return Err(error);
        }
        if let Some(mut failed) = self.lua.app_data_mut::<FailedLoads>() {
            failed.forget(&name);
        }

        crate::orchestration::revoke_plugin(&self.lua, &name);
        crate::orchestration::install_plugin_authority(&self.lua, Arc::clone(&name));
        // Hooks of the replaced generation leave the dispatch index now, as
        // on unload, instead of on the first call that would reach them.
        if let Some(mut hooks) = self.lua.app_data_mut::<crate::hook::AgentHooks>() {
            hooks.sweep(&self.lua);
        }
        activate_session_options(&self.lua, &registrations.session_options);
        if let Some(mut store) = self.lua.app_data_mut::<SessionOptionStore>() {
            store.commit(Arc::clone(&name), generation);
        }
        commit_live_load(&self.lua, &name, generation);
        self.commit_commands(&name, &registrations.commands);
        registrations.commit(&self.lua, &name);
        with_jobs(&self.lua, |store| {
            store.kill_owner(&self.lua, &JobOwner::Plugin(Arc::clone(&name)));
        });
        self.promote_candidate_jobs(&name, generation);
        self.warm_tools.borrow_mut().clear();

        let tools = std::mem::take(&mut *registrations.tools.lock_unpoisoned())
            .into_iter()
            .map(|tool| (tool.name, tool.keys))
            .collect();

        let declared = std::mem::take(&mut *registrations.rules.lock_unpoisoned());
        let rules = resolve_rules(&self.registry, &name, permissions, declared);
        self.plugin_rules.replace(&name, rules);
        let replaced = self.plugins.borrow_mut().insert(
            name,
            PluginOwner {
                generation,
                tools,
                permissions: permissions.clone(),
            },
        );
        let replaced = replaced.into_iter().flat_map(|owner| owner.tools);
        release_keys(&self.lua, replaced.flat_map(|(_, keys)| keys.into_keys()));

        Ok(())
    }

    /// Publishes the load's tools, commands and session options. A failure
    /// restores what this step already published; the caller discards the rest.
    async fn publish_load(
        &mut self,
        name: &Arc<str>,
        generation: u64,
        registrations: &PluginRegistrations,
    ) -> LoadResult {
        let registry_entries: Vec<(Arc<dyn Tool>, ToolSource)> = registrations
            .tools
            .lock_unpoisoned()
            .iter()
            .map(|t| {
                let tool: Arc<dyn Tool> = Arc::new(LuaTool {
                    name: Arc::clone(&t.name),
                    description: t.description.clone(),
                    schema: t.schema,
                    enabled_by_default: t.enabled_by_default,
                    audience: t.audience,
                    resumable: t.resumable,
                    children: t.children,
                    kind: t.kind.clone(),
                    tx: self.tx.clone(),
                    plugin: Arc::clone(name),
                    generation,
                    has_header_fn: t.keys.header.is_some(),
                    has_start_fn: t.keys.start.is_some(),
                    permission_scope_kind: t.permission_scope_kind.clone(),
                    permission: t.permission,
                    mutable_path: t.mutable_path.clone(),
                    timeout: t.timeout,
                    start_annotation: t.start_annotation.clone(),
                    examples: t.examples.clone(),
                    has_describe_fn: t.keys.describe.is_some(),
                    has_lifecycle_controller: t.keys.lifecycle.is_some(),
                });
                (
                    tool,
                    ToolSource::Lua {
                        plugin: Arc::clone(name),
                    },
                )
            })
            .collect();
        let name_conflict = |error: RegistryError| match error {
            RegistryError::NameConflict { name: tool, .. } => PluginError::NameConflict {
                plugin: name.to_string(),
                tool,
            },
        };
        self.registry
            .validate_plugin_replacement(name, &registry_entries)
            .map_err(name_conflict)?;
        let command_registrations = self.prepare_pending_commands(name, &registrations.commands)?;
        let previous_command_registrations = self.active_command_registrations(name)?;
        let session_options = self
            .lua
            .app_data_ref::<makima_agent::session::coordinator::SessionOptionCatalog>()
            .expect("session option catalog installed")
            .clone();
        let previous_option_definitions = session_options.plugin_definitions(name);
        commit_session_option_catalog(&self.lua, &session_options, &registrations.session_options)
            .await
            .map_err(|error| PluginError::Lua {
                plugin: name.to_string(),
                source: mlua::Error::runtime(error),
            })?;
        if let Err(error) = replace_command_producer(
            &self.command_registry,
            &self.command_producers,
            name,
            command_registrations,
        ) {
            if let Err(restore_error) =
                restore_session_options(&session_options, name, previous_option_definitions).await
            {
                tracing::error!(plugin = %name, error = %restore_error, "failed to restore session options after command publication");
            }
            return Err(PluginError::Lua {
                plugin: name.to_string(),
                source: mlua::Error::runtime(format!("invalid command registration: {error}")),
            });
        }
        // Drain before swapping registries: the old writer still owns its
        // request binding and session lease at this cutoff.
        self.drain_tool_lifecycles(name);
        if let Err(error) = self.registry.replace_plugin(name, registry_entries) {
            if let Err(restore_error) = replace_command_producer(
                &self.command_registry,
                &self.command_producers,
                name,
                previous_command_registrations,
            ) {
                tracing::error!(plugin = %name, %restore_error, "failed to restore plugin commands after tool publication");
            }
            if let Err(restore_error) =
                restore_session_options(&session_options, name, previous_option_definitions).await
            {
                tracing::error!(plugin = %name, error = %restore_error, "failed to restore session options after tool publication");
            }
            return Err(name_conflict(error));
        }
        Ok(())
    }

    pub(super) async fn clear_plugin(&mut self, plugin: &str) -> Result<(), PluginError> {
        let session_options = self
            .lua
            .app_data_ref::<makima_agent::session::coordinator::SessionOptionCatalog>()
            .expect("session option catalog installed")
            .clone();
        let session_option_error =
            unload_session_options(&self.lua, &session_options, plugin).await;
        if let Err(error) = &session_option_error {
            tracing::warn!(plugin, %error, "failed to unload plugin session options");
        }
        self.registry.clear_plugin(plugin);
        if let Some(mut hooks) = self.lua.app_data_mut::<crate::hook::AgentHooks>() {
            hooks.sweep(&self.lua);
        }
        if let Some(generations) = self.lua.app_data_ref::<Arc<Mutex<CommandGenerationMap>>>() {
            generations
                .lock_unpoisoned()
                .retain(|(owner, _), _| owner.as_ref() != plugin);
        }
        self.plugin_rules.remove(plugin);
        if let Some(queue) = self.lua.app_data_ref::<DeferQueue>() {
            queue.cancel_plugin(plugin);
        }
        crate::api::top::clear_notify_handler(&self.lua, plugin);
        crate::orchestration::revoke_plugin(&self.lua, plugin);
        if let Some(producer) = self.command_producers.lock_unpoisoned().remove(plugin) {
            producer.remove();
        }
        let retired = self
            .lua
            .app_data_mut::<CommandHandlerMap>()
            .and_then(|mut commands| commands.remove(plugin));
        if let Some(entries) = retired {
            self.retire_commands(&Arc::from(plugin), entries);
        }
        self.warm_tools.borrow_mut().clear();
        with_jobs(&self.lua, |store| {
            store.kill_owner(&self.lua, &JobOwner::Plugin(Arc::from(plugin)));
        });
        if let Some(owner) = self.plugins.borrow_mut().remove(plugin) {
            for (_, tool) in owner.tools {
                release_keys(&self.lua, tool.into_keys());
            }
        }
        crate::api::registry::unload_plugin(&self.lua, plugin);
        session_option_error.map_err(|error| PluginError::Unload {
            plugin: plugin.to_owned(),
            error: error.to_string(),
        })
    }

    pub(super) fn evict_warm(&self, tool_use_id: &str) {
        self.warm_tools.borrow_mut().retain(|w| w.id != tool_use_id);
    }

    pub(super) async fn compute_permission_scopes(
        &self,
        plugin: &str,
        tool: &str,
        input: Value,
        session_id: Option<SessionRef>,
    ) -> Option<PermissionScopes> {
        let (func, lua_input) = match plugin_fn(
            &self.lua,
            &self.plugins,
            plugin,
            tool,
            "permission_scopes",
            |tk| tk.permission_scopes.as_ref(),
            &input,
        ) {
            Some(pair) => pair,
            // No callback to ask: fail closed to a prompt.
            None => return Some(PermissionScopes::force_prompt(input.to_string())),
        };
        let context = PermissionScopesContext::new(session_id.as_ref());
        let result: LuaValue =
            match run_callback(&self.lua, func.call_async((lua_input, context))).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(plugin, tool, error = %e, "permission_scopes callback failed");
                    return Some(PermissionScopes::force_prompt(input.to_string()));
                }
            };
        if !result.is_table() {
            // Returning nil means "nothing to enforce": skip the gate
            // entirely (bash auto mode, blank command).
            return None;
        }
        let scopes = match from_lua::<PermissionScopes>(result) {
            Ok(scopes) => scopes,
            Err(error) => {
                tracing::warn!(plugin, tool, %error, "invalid permission scopes");
                return Some(PermissionScopes::force_prompt(input.to_string()));
            }
        };
        if scopes.scopes.is_empty() && scopes.deny_scopes.is_empty() {
            return None;
        }
        Some(PermissionScopes {
            ignore_command_head_case: crate::api::env::uses_native_windows_shell(&self.lua, tool),
            ..scopes
        })
    }

    pub(super) async fn run_init_lua(
        &mut self,
        source: &str,
        source_name: &str,
        owner: Arc<str>,
        plugin_dir: Option<PathBuf>,
    ) -> Result<Option<RawConfig>, PluginError> {
        let config_store: ConfigStore = Arc::new(Mutex::new(None));
        let perms = plugin_dir
            .as_deref()
            .and_then(|dir| {
                let manifest = dir.join(crate::plugin_permissions::MANIFEST_FILE);
                if manifest.is_file() {
                    Some(load_plugin_permissions(Some(dir)))
                } else {
                    None
                }
            })
            .unwrap_or_else(PluginPermissions::trusted);
        self.load_source(
            (owner, source_name),
            source,
            plugin_dir,
            &perms,
            PluginOpts::default(),
            Some(&config_store),
        )
        .await?;
        Ok(config_store.lock().unwrap().take())
    }
}
