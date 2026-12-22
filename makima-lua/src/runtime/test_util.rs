use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use luau_host::{InterruptCheck, InterruptFn};
use mlua::{Lua, Value, ffi};

use crate::api::tool::ToolCallReply;

use super::gate::covered;
use super::task::{TaskScope, lock_cell};
use super::watchdog::interrupt_reason;

/// The host watchdog with the runtime's own interrupt check.
pub(crate) struct Watchdog {
    _watchdog: luau_host::Watchdog,
}

impl Watchdog {
    pub(crate) fn spawn(lua: &Lua, shutdown: Arc<AtomicBool>) -> Self {
        Self {
            _watchdog: luau_host::Watchdog::spawn(
                lua,
                shutdown,
                InterruptCheck::new(interrupt_reason),
            ),
        }
    }
}

/// Arms an interrupt by hand on a VM that has no watchdog thread.
pub(crate) fn store_interrupt(state: *mut ffi::lua_State, cb: Option<InterruptFn>) {
    unsafe {
        Lua::get_or_init_from_ptr(state).set_app_data(InterruptCheck::new(interrupt_reason));
        luau_host::store_interrupt(state, cb);
    }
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
