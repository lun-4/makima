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
#[cfg(feature = "ukai")]
pub(crate) mod handover;
pub(crate) mod host;
pub(crate) mod image;
pub(crate) mod input_history;
pub(crate) mod interpreter;
pub(crate) mod json;
pub(crate) mod keymap;
pub(crate) mod log;
pub(crate) mod r#match;
pub(crate) mod mcp;
pub(crate) mod mode;
pub(crate) mod model;
pub(crate) mod net;
pub(crate) mod options;
pub(crate) mod perf;
pub(crate) mod process;
pub(crate) mod prompt;
pub(crate) mod provider;
pub(crate) mod registry;
pub(crate) mod renderer;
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

use std::sync::Arc;

use mlua::{Lua, Result as LuaResult, Table, Value};

use crate::api::options::PluginOpts;
use crate::api::registry::PluginRegistrations;
use crate::api::util::command::UiAction;
use crate::credentials::create_credentials_table;
use crate::ctx::PluginCtx;
use crate::plugin_permissions::PluginPermissions;

/// The plugin's `makima` table and its root ctx, whose stores live under
/// {root_name}.
pub(crate) fn create_makima_global(
    lua: &Lua,
    registrations: PluginRegistrations,
    plugin: Arc<str>,
    root_name: Arc<str>,
    ui_action_tx: Option<flume::Sender<UiAction>>,
    permissions: &PluginPermissions,
    opts: PluginOpts,
) -> LuaResult<(Table, PluginCtx)> {
    let makima = lua.create_table()?;
    let api = tool::create_api_table(lua, &registrations, Arc::clone(&plugin), opts)?;
    autocmd::add_autocmd_methods(
        &api,
        lua,
        registrations.autocmds.clone(),
        Arc::clone(&plugin),
    )?;
    slot::add_slot_methods(&api, lua, Arc::clone(&plugin), permissions.clone())?;
    api.set("mode", mode::create_mode_table(lua)?)?;
    makima.set("api", &api)?;
    makima.set("env", env::create_env_table(lua, permissions)?)?;
    makima.set("fs", fs::create_fs_table(lua, permissions)?)?;
    makima.set("mcp", mcp::create_mcp_table(lua, permissions)?)?;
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
        registrations.providers.clone(),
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
        store::create_store_table(lua, registrations.store.clone(), Arc::clone(&plugin))?,
    )?;
    let session = session::create_session_table(lua, ui_action_tx.clone())?;
    #[cfg(feature = "ukai")]
    handover::add_hand_over(&session, lua, ui_action_tx.clone())?;
    makima.set("session", session)?;
    makima.set(
        "input_history",
        input_history::create_input_history_table(lua, ui_action_tx.clone())?,
    )?;
    makima.set(
        "state",
        state::create_state_table(lua, registrations.state.clone(), Arc::clone(&plugin))?,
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
            Some(registrations.hint.clone()),
        )?,
    )?;
    makima.set(
        "fn",
        r#fn::create_fn_table(lua, Arc::clone(&plugin), permissions, ui_action_tx.clone())?,
    )?;
    makima.set(
        "process",
        process::create_process_table(lua, Arc::clone(&plugin), permissions)?,
    )?;
    split::split__register(&makima, lua)?;
    makima.set("async", r#async::create_async_table(lua)?)?;
    makima.set(
        "interpreter",
        interpreter::create_interpreter_table(lua, permissions)?,
    )?;
    let agent_table = agent::create_agent_table(lua)?;
    // Every `makima.agent` function takes a ctx, so all of them raise for a
    // cancelled compaction.
    compaction::raise_cancelled_in_module(lua, &agent_table)?;
    makima.set("agent", agent_table)?;
    makima.set(
        "compaction",
        compaction::create_compaction_table(
            lua,
            registrations.strategies.clone(),
            Arc::clone(&plugin),
        )?,
    )?;
    makima.set(
        "keymap",
        keymap::create_keymap_table(lua, registrations.keymaps.clone(), Arc::clone(&plugin))?,
    )?;
    makima.set(
        "timer",
        timer::create_timer_table(lua, registrations.timers.clone(), Arc::clone(&plugin))?,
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
