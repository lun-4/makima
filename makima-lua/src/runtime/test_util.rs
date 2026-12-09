use std::future::Future;
use std::time::Duration;

use mlua::{Lua, Value};

use crate::api::tool::ToolCallReply;

use super::LiveCtx;
use super::gate::covered;
use super::task::{TaskHandle, TaskScope, lock_cell};

/// A working wake lands in microseconds; this only turns a hang into a
/// failure in seconds instead of parking until nextest gives up on the suite,
/// and is generous so a loaded runner cannot trip it.
const WAKE_TIMEOUT: Duration = Duration::from_secs(30);
const WAKE_TIMEOUT_MSG: &str = "timed out waiting for a cancelled task to wake";

pub(crate) fn block_on_or_fail<T>(fut: impl Future<Output = T>) -> T {
    smol::block_on(futures_lite::future::or(fut, async {
        smol::Timer::after(WAKE_TIMEOUT).await;
        panic!("{WAKE_TIMEOUT_MSG}");
    }))
}

pub(crate) fn with_live_ctx<R>(lua: &Lua, f: impl FnOnce(&LiveCtx) -> R) -> Option<R> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    lock_cell(&handle).live.as_ref().map(f)
}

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
