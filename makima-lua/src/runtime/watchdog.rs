use super::task::{KillReason, TaskHandle, lock_cell};
use luau_host::INTERRUPT_DEADLINE_MSG;
use mlua::Lua;
use std::time::Instant;

pub(super) const INTERRUPT_CANCELLED_MSG: &str = "plugin interrupted: task cancelled";

/// Whether the watchdog must kill the task whose Lua is running.
pub(super) fn interrupt_reason(lua: &Lua) -> Option<&'static str> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    let reason = lock_cell(&handle).kill_due(Instant::now())?;
    Some(match reason {
        KillReason::Cancelled => INTERRUPT_CANCELLED_MSG,
        KillReason::Deadline => INTERRUPT_DEADLINE_MSG,
    })
}
