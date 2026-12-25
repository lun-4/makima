//! A sandboxed Luau VM for plugin hosts: creation, compiler setup, memory
//! limit, and a watchdog that stops Lua which never yields.

mod watchdog;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use mlua::{Compiler, Lua, Table, Value};

pub use watchdog::{
    INTERRUPT_DEADLINE_MSG, INTERRUPT_SHUTDOWN_MSG, InterruptCheck, InterruptFn, KILL_GRACE,
    WATCHDOG_POLL_INTERVAL, Watchdog, store_interrupt, watchdog_interrupt,
};

const OPT_LEVEL_JIT: u8 = 2;
const OPT_LEVEL_DEBUGGABLE: u8 = 1;
const DEBUG_INFO_FULL: u8 = 2;
const TYPE_INSTANTIATION_FLAG: &str = "LuauExplicitTypeInstantiationSyntax";
const REMOVED_GLOBALS: &[&str] = &["require", "io", "package"];
const ENVIRONMENT_GLOBALS: &[&str] = &["getfenv", "setfenv"];
const DEBUG_LIBRARY: &str = "debug";
const DEBUG_INFO: &str = "info";

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    #[error(transparent)]
    Lua(#[from] mlua::Error),
    #[error("this Luau build has no feature flag {0}")]
    UnknownFeatureFlag(&'static str),
}

impl From<HostError> for mlua::Error {
    fn from(error: HostError) -> Self {
        match error {
            HostError::Lua(error) => error,
            error @ HostError::UnknownFeatureFlag(_) => Self::external(error),
        }
    }
}

pub struct HostConfig {
    pub jit: bool,
    /// In bytes. Turns a runaway plugin's process OOM-kill into a catchable
    /// Lua error.
    pub memory_limit: usize,
    /// Once set, the watchdog interrupts whatever Lua runs.
    pub shutdown: Arc<AtomicBool>,
    pub interrupt_check: InterruptCheck,
    /// Accepts `f<<T>>()`. Luau feature flags are global to the process, so
    /// turning this on affects every VM in it, and `false` leaves the flag as
    /// it is.
    pub explicit_type_instantiation: bool,
    /// Keeps `getfenv`, `setfenv` and `debug.info`. They reach the environment of
    /// any function and the functions on the stack, so a host whose modules keep
    /// something from each other goes without them.
    pub introspection: bool,
}

pub struct LuauHost {
    pub lua: Lua,
    pub compiler: Compiler,
    pub watchdog: Watchdog,
}

impl LuauHost {
    pub fn new(config: HostConfig) -> Result<Self, HostError> {
        if config.explicit_type_instantiation {
            Lua::set_fflag(TYPE_INSTANTIATION_FLAG, true)
                .map_err(|()| HostError::UnknownFeatureFlag(TYPE_INSTANTIATION_FLAG))?;
        }
        let lua = Lua::new();
        let compiler = install_compiler(&lua, config.jit);
        lua.set_memory_limit(config.memory_limit)?;
        let watchdog = Watchdog::spawn(&lua, config.shutdown, config.interrupt_check);

        let globals = lua.globals();
        for name in REMOVED_GLOBALS {
            globals.set(*name, Value::Nil)?;
        }
        if !config.introspection {
            for name in ENVIRONMENT_GLOBALS {
                globals.set(*name, Value::Nil)?;
            }
            globals
                .get::<Table>(DEBUG_LIBRARY)?
                .set(DEBUG_INFO, Value::Nil)?;
        }
        drop(globals);
        lua.sandbox(true)?;

        Ok(Self {
            lua,
            compiler,
            watchdog,
        })
    }
}

/// Called once at VM creation, before any chunk is compiled, and hands back
/// the compiler so chunks precompiled to bytecode compile the same way. Jit
/// off drops to the O1 interpreter with full debug info, the combination that
/// keeps the most usable backtraces.
///
/// Native codegen stays off at load time either way: mlua runs it inline from
/// `Lua::load`, and doing that for every plugin was the single largest cost of
/// makima's startup. The host compiles loaded functions when it has time.
pub fn install_compiler(lua: &Lua, jit: bool) -> Compiler {
    lua.enable_jit(false);
    let compiler = if jit {
        Compiler::new().set_optimization_level(OPT_LEVEL_JIT)
    } else {
        Compiler::new()
            .set_optimization_level(OPT_LEVEL_DEBUGGABLE)
            .set_debug_level(DEBUG_INFO_FULL)
    };
    lua.set_compiler(compiler.clone());
    compiler
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use mlua::{Error, FromLuaMulti};
    use test_case::test_case;

    use super::*;

    const MEMORY_LIMIT: usize = 16 * 1024 * 1024;
    const OVER_MEMORY_LIMIT: usize = 4 * MEMORY_LIMIT;
    const KILL_REASON: &str = "the check said stop";
    const CHECK_PANIC: &str = "the check panicked";
    const READ_ONLY_ERROR: &str = "readonly table";
    const HANG_GUARD: Duration = Duration::from_secs(30);
    const HANG_ERROR: &str = "the Lua code never finished";
    const HEALTHY_POKES: usize = 2;
    const HOT_LOOP: &str = "while true do end";
    const CATCHING_LOOP: &str = "while true do pcall(function() while true do end end) end";

    fn host(check: InterruptCheck) -> LuauHost {
        host_with(true, false, false, check)
    }

    fn host_with(
        jit: bool,
        shutdown: bool,
        explicit_type_instantiation: bool,
        interrupt_check: InterruptCheck,
    ) -> LuauHost {
        LuauHost::new(HostConfig {
            jit,
            memory_limit: MEMORY_LIMIT,
            shutdown: Arc::new(AtomicBool::new(shutdown)),
            interrupt_check,
            explicit_type_instantiation,
            introspection: true,
        })
        .unwrap()
    }

    fn never() -> InterruptCheck {
        InterruptCheck::new(|_| None)
    }

    /// Runs on a helper thread, so a broken watchdog fails the test instead
    /// of hanging it.
    fn run<R: FromLuaMulti + Send + 'static>(lua: &Lua, source: &'static str) -> mlua::Result<R> {
        let lua = lua.clone();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || drop(tx.send(lua.load(source).eval::<R>())));
        rx.recv_timeout(HANG_GUARD).expect(HANG_ERROR)
    }

    #[test_case(true ; "optimized")]
    #[test_case(false ; "debuggable")]
    fn hot_loop_is_interrupted_once_the_check_reports_a_reason(jit: bool) {
        let pokes = Arc::new(AtomicUsize::new(0));
        let check = InterruptCheck::new({
            let pokes = Arc::clone(&pokes);
            move |_| (pokes.fetch_add(1, Ordering::Relaxed) == HEALTHY_POKES).then_some(KILL_REASON)
        });
        let host = host_with(jit, false, false, check);

        let error = run::<()>(&host.lua, HOT_LOOP).unwrap_err();

        assert!(error.to_string().contains(KILL_REASON), "{error}");
        assert_eq!(pokes.load(Ordering::Relaxed), HEALTHY_POKES + 1);
        assert_eq!(run::<i64>(&host.lua, "return 6 * 7").unwrap(), 42);
    }

    #[test_case(true ; "jit")]
    #[test_case(false ; "interpreter")]
    fn catching_the_error_does_not_outlast_the_check(jit: bool) {
        let host = host_with(
            jit,
            false,
            false,
            InterruptCheck::new(|_| Some(KILL_REASON)),
        );

        let error = run::<()>(&host.lua, CATCHING_LOOP).unwrap_err();

        assert!(error.to_string().contains(KILL_REASON), "{error}");
    }

    #[test]
    fn shutdown_outranks_the_check() {
        let host = host_with(
            true,
            true,
            false,
            InterruptCheck::new(|_| Some(KILL_REASON)),
        );

        let error = run::<()>(&host.lua, HOT_LOOP).unwrap_err();

        assert!(
            error.to_string().contains(INTERRUPT_SHUTDOWN_MSG),
            "{error}"
        );
    }

    #[test_case(false ; "no_reason")]
    #[test_case(true ; "panicking_check")]
    fn stale_poke_leaves_the_code_running_to_completion(panics: bool) {
        let pokes = Arc::new(AtomicUsize::new(0));
        let host = host(InterruptCheck::new({
            let pokes = Arc::clone(&pokes);
            move |_| {
                pokes.fetch_add(1, Ordering::Relaxed);
                assert!(!panics, "{CHECK_PANIC}");
                None
            }
        }));
        let poked = host
            .lua
            .create_function(move |_, ()| Ok(pokes.load(Ordering::Relaxed) >= HEALTHY_POKES))
            .unwrap();
        host.lua.globals().set("poked", poked).unwrap();

        assert!(run::<bool>(&host.lua, "while not poked() do end return true").unwrap());
    }

    #[test]
    fn allocating_past_the_memory_limit_errors() {
        let host = host(never());

        let result = host
            .lua
            .load(format!("return buffer.create({OVER_MEMORY_LIMIT})"))
            .exec();

        assert!(matches!(result, Err(Error::MemoryError(_))), "{result:?}");
        assert_eq!(host.lua.load("return 6 * 7").eval::<i64>().unwrap(), 42);
    }

    #[test_case("require")]
    #[test_case("io")]
    #[test_case("package")]
    fn unsafe_global_is_absent(name: &str) {
        let host = host(never());

        let value: Value = host.lua.load(format!("return {name}")).eval().unwrap();

        assert!(value.is_nil(), "{value:?}");
    }

    #[test_case("_G.print = nil" ; "global_table")]
    #[test_case("string.upper = nil" ; "library_table")]
    fn shared_globals_are_read_only(source: &str) {
        let error = host(never()).lua.load(source).exec().unwrap_err();

        assert!(error.to_string().contains(READ_ONLY_ERROR), "{error}");
    }

    /// One test, because the flag is global to the process.
    #[test]
    fn explicit_type_instantiation_parses_only_with_the_option_on() {
        const PROGRAM: &str = "local function id<T>(x: T): T return x end return id<<number>>(42)";

        let off = host(never()).lua.load(PROGRAM).eval::<i64>();
        assert!(matches!(off, Err(Error::SyntaxError { .. })), "{off:?}");

        let on = host_with(true, false, true, never());
        assert_eq!(on.lua.load(PROGRAM).eval::<i64>().unwrap(), 42);
    }
}
