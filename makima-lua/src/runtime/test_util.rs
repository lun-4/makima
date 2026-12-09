use std::future::Future;

use mlua::{Lua, Value};

use crate::api::tool::ToolCallReply;

use super::gate::covered;
use super::task::{TaskScope, lock_cell};

pub(crate) fn scope_cleanups(scope: &TaskScope) -> usize {
    lock_cell(&scope.handle).defer_close.len()
}

/// Runs {inner} as a tool body outside any in-flight gate slot.
pub(crate) async fn covered_outside_gate<F: Future>(inner: F) -> F::Output {
    covered(None, inner).await
}

/// A reply parsed with the default output limits.
pub(crate) fn reply_from_lua(lua: &Lua, val: &Value) -> ToolCallReply {
    ToolCallReply::from_lua_value_with_config(lua, val, &Default::default())
}
