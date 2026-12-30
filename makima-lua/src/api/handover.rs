//! `makima.session.hand_over`: gives a session to whoever else runs sessions on this machine. Only in a
//! makima that knows somebody.

use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult, Value};
use serde::Deserialize;

use super::session::roundtrip;
use crate::agent_errors::AgentApiError;
use crate::api::util::command::{SessionRequest, UiAction};
use crate::api::util::lua_serde::from_lua_serde;
use crate::api::util::pair::{Pair, err_pair, try_pair};

#[derive(Default, Deserialize)]
#[serde(default)]
struct HandOverOpts {
    stops_jobs: bool,
}

from_lua_serde!(HandOverOpts);

/// Closes the session here and has the ukai daemon of this machine open it, so
/// that it goes on when makima exits. The tab shows it there. That happens once
/// nothing runs in it: no turn, tool call, background job, open question or
/// subagent. Until then the session's `daemon` view is "pending". Called again
/// meanwhile, it calls the handover off. A notice tells how it went.
///
/// @param opts table? `stops_jobs` (boolean?) ends the background jobs instead of waiting for them, and calls nothing off.
/// @return (boolean|nil, string|nil) `true` once it is under way or called off, or nil and an error, for example when the daemon has the session already.
/// @example
/// local ok, err = makima.session.hand_over()
/// local ok, err = makima.session.hand_over({ stops_jobs = true })
#[lua_fn]
async fn hand_over(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    opts: Option<HandOverOpts>,
) -> LuaResult<Pair<Value>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedSessionLifecycle));
    }
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    let HandOverOpts { stops_jobs } = opts.unwrap_or_default();
    roundtrip(lua, tx, SessionRequest::HandOver { stops_jobs }).await
}

lua_table! {
    extend "makima.session" => pub(crate) fn add_hand_over(tx: Option<flume::Sender<UiAction>>),
    DOCS [hand_over(tx)]
}
