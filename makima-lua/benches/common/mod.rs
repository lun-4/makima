//! Shared helpers for the makima-lua criterion benches: the one-shot watchdog
//! interrupt the plugin runtime uses (see `luau_perf` for the cancellation
//! strategies comparison).

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use luau_host::{InterruptCheck, Watchdog};
use mlua::Lua;

/// The runtime's watchdog with nothing to kill, so only its cost shows.
pub fn spawn_watchdog(lua: &Lua) -> Watchdog {
    Watchdog::spawn(
        lua,
        Arc::new(AtomicBool::new(false)),
        InterruptCheck::new(|_| None),
    )
}
