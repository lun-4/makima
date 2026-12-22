use std::any::Any;
use std::ffi::c_int;
use std::panic::catch_unwind;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use mlua::{Lua, ffi};

pub const INTERRUPT_SHUTDOWN_MSG: &str = "plugin interrupted: host shutting down";
/// For an [`InterruptCheck`] to report when a task ran past its deadline.
pub const INTERRUPT_DEADLINE_MSG: &str = "plugin interrupted: deadline exceeded";
/// How long a doomed task may run without yielding before the host's
/// [`InterruptCheck`] should report it. Cleanup runs with the interrupt
/// already armed; every yield renews the budget, while a loop that never
/// yields dies within one grace.
pub const KILL_GRACE: Duration = Duration::from_millis(500);
/// Only sets how fast the one-shot interrupt is re-armed after it fires, so
/// the kill still lands within a poll of [`KILL_GRACE`]. The thread ticks even
/// when no Lua runs, so prefer the slowest interval the grace can hide.
const WATCHDOG_POLL_INTERVAL: Duration = Duration::from_millis(50);
const UNKNOWN_PANIC: &str = "non-string panic payload";

pub type InterruptFn = unsafe extern "C-unwind" fn(*mut ffi::lua_State, c_int);

type Check = dyn Fn(&Lua) -> Option<&'static str> + Send + Sync;

/// Decides on the Lua thread whether the running Lua must stop, and with
/// which error message. Lives in the VM's app data, so it must not hold a
/// [`Lua`], which would keep the VM alive forever.
#[derive(Clone)]
pub struct InterruptCheck(Arc<Check>);

impl InterruptCheck {
    pub fn new(check: impl Fn(&Lua) -> Option<&'static str> + Send + Sync + 'static) -> Self {
        Self(Arc::new(check))
    }
}

/// Shutdown flag mirrored into app data so the watchdog interrupt can
/// re-check it on the Lua thread.
struct ShutdownFlag(Arc<AtomicBool>);

/// The poker thread and the VM thread race on this field, so the write
/// must be atomic to stay defined behavior on the Rust side.
///
/// # Safety
/// `state` must point to a live Luau state.
pub unsafe fn store_interrupt(state: *mut ffi::lua_State, cb: Option<InterruptFn>) {
    let raw = cb.map_or(ptr::null_mut(), |f| f as *mut ());
    unsafe {
        let slot = &raw mut (*ffi::lua_callbacks(state)).interrupt;
        AtomicPtr::from_ptr(slot.cast::<*mut ()>()).store(raw, Ordering::Release);
    }
}

/// Cancellation watchdog. A resident mlua interrupt fires at every
/// safepoint and costs ~100ns a pop, which ate most of the codegen win
/// (see `makima-lua/benches/luau_perf.rs`). So the VM runs with no interrupt
/// at all, and this thread arms a one-shot native one every poll tick.
/// Luau documents `lua_callbacks(L)->interrupt` as safe to assign from
/// another thread, and the VM only pays a null check per safepoint.
/// The callback re-checks the shutdown flag and the [`InterruptCheck`] on the
/// Lua thread before raising, so a stale poke never kills the wrong task.
pub struct Watchdog {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Watchdog {
    pub fn spawn(lua: &Lua, shutdown: Arc<AtomicBool>, check: InterruptCheck) -> Self {
        lua.set_app_data(ShutdownFlag(shutdown));
        lua.set_app_data(check);
        let main_state =
            lua.exec_raw_lua(|raw| unsafe { ffi::lua_mainthread(raw.state()) }) as usize;
        let stop = Arc::new(AtomicBool::new(false));
        let thread = thread::spawn({
            let stop = Arc::clone(&stop);
            // Keeps the VM alive while this thread can still write to it,
            // even if a refactor reorders drops.
            let keep_alive = lua.clone();
            move || {
                let _keep_alive = keep_alive;
                loop {
                    thread::park_timeout(WATCHDOG_POLL_INTERVAL);
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    unsafe {
                        store_interrupt(main_state as *mut ffi::lua_State, Some(watchdog_interrupt))
                    };
                }
            }
        });
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            if let Err(panic) = thread.join() {
                tracing::warn!(panic = %panic_message(&*panic), "lua watchdog thread panicked");
            }
        }
    }
}

fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or(UNKNOWN_PANIC)
}

/// One-shot interrupt armed by [`Watchdog`]: disarms itself, re-checks the
/// kill conditions, and raises a plain string error that unwinds like any
/// Lua error. Must not raise during GC (`gc >= 0`), same rule mlua follows.
///
/// Stays armed after an [`InterruptCheck`] kill: Lua can catch the error, and
/// the check then decides at the next safepoint whether to raise again.
///
/// # Safety
/// Only for Luau to call, as the interrupt of a VM created by mlua.
pub unsafe extern "C-unwind" fn watchdog_interrupt(state: *mut ffi::lua_State, gc: c_int) {
    if gc >= 0 {
        return;
    }
    unsafe { store_interrupt(state, None) };
    // A Rust panic must not unwind into the VM; treat it as "no kill".
    let kill = catch_unwind(|| interrupt_reason(state)).unwrap_or(None);
    if let Some(Kill { msg, stay_armed }) = kill {
        unsafe {
            if stay_armed {
                store_interrupt(state, Some(watchdog_interrupt));
            }
            // A safepoint frame may have zero free slots; grow before pushing
            // (raw pushes assert a free slot). On failure the next poke retries.
            if ffi::lua_checkstack(state, 1) == 0 {
                return;
            }
            ffi::lua_pushlstring(state, msg.as_ptr().cast(), msg.len());
            ffi::lua_error(state);
        }
    }
}

struct Kill {
    msg: &'static str,
    stay_armed: bool,
}

fn interrupt_reason(state: *mut ffi::lua_State) -> Option<Kill> {
    let lua = unsafe { Lua::get_or_init_from_ptr(state) };
    if lua
        .app_data_ref::<ShutdownFlag>()
        .is_some_and(|flag| flag.0.load(Ordering::Relaxed))
    {
        return Some(Kill {
            msg: INTERRUPT_SHUTDOWN_MSG,
            stay_armed: false,
        });
    }
    // Cloned so the check runs with no app data borrowed.
    let check = lua.app_data_ref::<InterruptCheck>()?.clone();
    (check.0)(lua).map(|msg| Kill {
        msg,
        stay_armed: true,
    })
}
