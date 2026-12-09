pub(crate) mod agent;
pub(crate) mod r#async;
pub(crate) mod autocmd;
pub(crate) mod base64;
pub(crate) mod compaction;
pub(crate) mod completion;
pub(crate) mod crypto;
pub(crate) mod env;
pub(crate) mod r#fn;
pub(crate) mod fs;
pub(crate) mod host;
pub(crate) mod image;
pub(crate) mod interpreter;
pub(crate) mod json;
pub(crate) mod keymap;
pub(crate) mod log;
pub(crate) mod r#match;
pub(crate) mod mode;
pub(crate) mod model;
pub(crate) mod net;
pub(crate) mod options;
pub(crate) mod perf;
pub(crate) mod provider;
pub(crate) mod session;
pub(crate) mod session_option;
pub(crate) mod slot;
pub(crate) mod split;
pub(crate) mod state;
pub(crate) mod store;
pub(crate) mod text;
pub(crate) mod time;
pub(crate) mod timer;
pub(crate) mod tool;
pub(crate) mod top;
pub(crate) mod treesitter;
pub(crate) mod ui;
pub(crate) mod usage;
pub(crate) mod util;
pub(crate) mod uv;
pub(crate) mod yaml;

use std::sync::{Arc, Mutex};

use mlua::{Lua, Result as LuaResult, Table, Value};

use crate::api::compaction::PendingStrategies;
use crate::api::keymap::PendingKeymapStore;
use crate::api::options::PluginOpts;
use crate::api::provider::PendingProviders;
use crate::api::session_option::PendingSessionOptions;
use crate::api::store::PendingStore;
use crate::api::tool::{PendingRules, PendingTools};
use crate::api::util::command::{PendingCommandMap, UiAction};
use crate::credentials::create_credentials_table;
use crate::ctx::PluginCtx;
use crate::plugin_permissions::PluginPermissions;

/// The `makima.agent` functions a cancelled compaction ctx makes raise:
/// every one that takes a ctx.
const CANCELLABLE_FUNCTIONS: [&str; 10] = [
    "resolve_model",
    "system_prompt",
    "tools",
    "callable_tools",
    "call_tool",
    "permission_prompt",
    "root",
    "list",
    "get",
    "spawn",
];

#[derive(Clone)]
pub(crate) struct PluginLoadContext {
    pub(crate) pending: PendingTools,
    pub(crate) pending_rules: PendingRules,
    pub(crate) pending_autocmds: crate::api::autocmd::PendingAutocmdStore,
    pub(crate) pending_timers: crate::api::timer::PendingTimerStore,
    pub(crate) pending_session_options: PendingSessionOptions,
    pub(crate) pending_commands: PendingCommandMap,
    pub(crate) pending_keymaps: PendingKeymapStore,
    pub(crate) pending_store: PendingStore,
    pub(crate) pending_state: state::PendingState,
    pub(crate) pending_options: crate::api::options::PendingPluginOptionSpecs,
    pub(crate) pending_sources: Arc<Mutex<crate::api::completion::PendingCompletionStore>>,
    pub(crate) pending_expanders: Arc<Mutex<crate::api::completion::PendingExpanderStore>>,
    pub(crate) pending_slots: crate::api::slot::PendingSlotStore,
    pub(crate) pending_prompts: crate::runtime::PendingPromptHintCallbacks,
    pub(crate) pending_hint: crate::api::ui::PendingHintStore,
    pub(crate) pending_providers: PendingProviders,
    pub(crate) pending_strategies: PendingStrategies,
}

/// The plugin's `makima` table and its root ctx, whose stores live under
/// {root_name}.
pub(crate) fn create_makima_global(
    lua: &Lua,
    context: PluginLoadContext,
    plugin: Arc<str>,
    root_name: Arc<str>,
    ui_action_tx: Option<flume::Sender<UiAction>>,
    permissions: &PluginPermissions,
    opts: PluginOpts,
) -> LuaResult<(Table, PluginCtx)> {
    let makima = lua.create_table()?;
    lua.set_app_data(context.pending_prompts.clone());
    lua.set_app_data(context.pending_hint.clone());

    let api = tool::create_api_table(lua, context.clone(), Arc::clone(&plugin), opts)?;
    autocmd::add_autocmd_methods(
        &api,
        lua,
        context.pending_autocmds.clone(),
        Arc::clone(&plugin),
    )?;
    lua.set_app_data(context.pending_slots.clone());
    slot::add_slot_methods(&api, lua, Arc::clone(&plugin))?;
    api.set("mode", mode::create_mode_table(lua)?)?;
    makima.set("api", &api)?;
    makima.set("env", env::create_env_table(lua, permissions)?)?;
    makima.set("fs", fs::create_fs_table(lua, permissions)?)?;
    makima.set("log", log::create_log_table(lua, Arc::clone(&plugin))?)?;
    makima.set("treesitter", treesitter::create_treesitter_table(lua)?)?;
    makima.set("uv", uv::create_uv_table(lua, permissions)?)?;
    makima.set("base64", base64::create_base64_table(lua)?)?;
    makima.set("image", image::create_image_table(lua)?)?;
    makima.set("json", json::create_json_table(lua)?)?;
    makima.set("yaml", yaml::create_yaml_table(lua)?)?;
    let net = net::create_net_table(lua, permissions)?;
    let root = PluginCtx::root(lua, root_name, net.get("send")?)?;
    provider::add_provider_fn(
        &api,
        lua,
        context.pending_providers.clone(),
        Arc::clone(&plugin),
        root.clone(),
        permissions,
    )?;
    makima.set("net", net)?;
    makima.set("credentials", create_credentials_table(lua)?)?;
    makima.set("crypto", crypto::create_crypto_table(lua)?)?;
    makima.set("host", host::create_host_table(lua, permissions)?)?;
    makima.set("text", text::create_text_table(lua)?)?;
    makima.set("match", r#match::create_match_table(lua)?)?;
    makima.set(
        "store",
        store::create_store_table(lua, context.pending_store.clone(), Arc::clone(&plugin))?,
    )?;
    makima.set(
        "session",
        session::create_session_table(lua, ui_action_tx.clone())?,
    )?;
    makima.set(
        "state",
        state::create_state_table(lua, context.pending_state.clone(), Arc::clone(&plugin))?,
    )?;
    makima.set("model", model::create_model_table(lua)?)?;
    makima.set(
        "usage",
        usage::create_usage_table(lua, ui_action_tx.clone(), Arc::clone(&plugin))?,
    )?;
    makima.set(
        "ui",
        ui::create_ui_table(
            lua,
            ui_action_tx.clone(),
            Arc::clone(&plugin),
            Some(context.pending_hint.clone()),
        )?,
    )?;
    makima.set(
        "fn",
        r#fn::create_fn_table(lua, Arc::clone(&plugin), permissions, ui_action_tx.clone())?,
    )?;
    split::split__register(&makima, lua)?;
    makima.set("async", r#async::create_async_table(lua)?)?;
    makima.set(
        "interpreter",
        interpreter::create_interpreter_table(lua, permissions)?,
    )?;
    let agent_table = agent::create_agent_table(lua)?;
    compaction::wrap_cancelled_functions(lua, &agent_table, &CANCELLABLE_FUNCTIONS)?;
    makima.set("agent", agent_table)?;
    makima.set(
        "compaction",
        compaction::create_compaction_table(
            lua,
            context.pending_strategies.clone(),
            Arc::clone(&plugin),
        )?,
    )?;
    makima.set(
        "keymap",
        keymap::create_keymap_table(lua, context.pending_keymaps.clone(), Arc::clone(&plugin))?,
    )?;
    makima.set(
        "timer",
        timer::create_timer_table(lua, context.pending_timers.clone(), Arc::clone(&plugin))?,
    )?;
    makima.set("time", time::create_time_table(lua)?)?;
    makima.set("perf", perf::create_perf_table(lua)?)?;
    crate::splash::register_version_api(lua, &makima)?;
    top::add_top_methods(&makima, lua, Arc::clone(&plugin))?;

    // `notify` sits on the metatable's `__index` rather than on the table
    // itself, because Lua only fires `__newindex` for keys missing from the
    // raw table. That is what gives `makima.notify = fn` somewhere to be caught
    // and routed into the one shared slot, instead of quietly shadowing notify
    // for the assigning plugin alone.
    let index = lua.create_table()?;
    top::notify__register(&index, lua, ui_action_tx, Arc::clone(&plugin))?;
    let notify_router = lua.create_function(
        move |lua, (t, k, v): (Table, String, Value)| match k.as_str() {
            "notify" => top::install_notify_handler(lua, Arc::clone(&plugin), v),
            _ => t.raw_set(k, v),
        },
    )?;
    let meta = lua.create_table()?;
    meta.set("__index", index)?;
    meta.set("__newindex", notify_router)?;
    makima.set_metatable(Some(meta))?;

    Ok((makima, root))
}
