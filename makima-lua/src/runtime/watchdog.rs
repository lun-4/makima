use super::task::{KillReason, TaskHandle, lock_cell};
use crate::api::r#fn::JobStore;
use luau_host::INTERRUPT_DEADLINE_MSG;
use mlua::Lua;
use std::time::Instant;

pub(super) const INTERRUPT_CANCELLED_MSG: &str = "plugin interrupted: task cancelled";

/// Whether the watchdog must kill the task whose Lua is running.
pub(super) fn interrupt_reason(lua: &Lua) -> Option<&'static str> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    let now = Instant::now();
    if lock_cell(&handle).holds_thread(now)
        && let Ok(Some(mut jobs)) = lua.try_app_data_mut::<JobStore>()
    {
        jobs.kill_cancelled();
    }
    let reason = lock_cell(&handle).kill_due(now)?;
    Some(match reason {
        KillReason::Cancelled => INTERRUPT_CANCELLED_MSG,
        KillReason::Deadline => INTERRUPT_DEADLINE_MSG,
    })
}
