//! Runs `ukai-core.wasm` for the clients that are written in Rust, so that they do what the page
//! does, and not only what the same source would do. `ukai-core-wasm/src/lib.rs` says how memory is
//! shared, and `ukai-core/src/lib.rs` what a client has to keep to.
//!
//! The types of the core are here as well. Its logic is not: a client depends on this crate and
//! never on `ukai-core`.

use std::{fmt::Display, io::Read, sync::LazyLock};

use flate2::read::GzDecoder;
use thiserror::Error;
pub use ukai_core::{
    Action, ComposeAction, DialogAction, Effect, Input, Key, LinkId, NewThreadAction,
    PermissionChoice, QuestionId, Raw, RevokeAction, SEED_BYTES, SaveId, Screen, SourceAnswer,
    Start, StreamId, ThreadAction, Time, Via, View, Written, view,
};
use wasmtime::{
    Config, Engine, Instance, Memory, Module, Store, TypedFunc, WasmParams, WasmResults,
};

/// The file as gzip, if it was built.
const CORE: Option<&[u8]> = include!(concat!(env!("OUT_DIR"), "/core.rs"));
const LENGTH_BYTES: usize = size_of::<u32>();
const MEMORY: &str = "memory";
const NOTHING: u32 = 0;

/// Compiling takes long, and starting what was compiled does not.
static MODULE: LazyLock<Result<Module, Fault>> = LazyLock::new(compile);

#[derive(Clone, Debug, Error)]
pub enum Fault {
    #[error(
        "this makima was built without the core of ukai; to have it, run `just web-all` in the \
         source folder of makima and build it again"
    )]
    NotBuilt,
    #[error("the core of ukai cannot be loaded: {0}")]
    Unusable(String),
    /// Only a new [`Host`] helps, from what was saved.
    #[error("the core of ukai ended: {0}")]
    Ended(String),
    #[error("the core of ukai cannot be understood: {0}")]
    Garbled(String),
}

impl From<serde_json::Error> for Fault {
    fn from(error: serde_json::Error) -> Self {
        Self::Garbled(error.to_string())
    }
}

/// For [`Start::seed`].
///
/// # Panics
///
/// If the system has no random bytes.
#[must_use]
pub fn fresh_seed() -> [u8; SEED_BYTES] {
    let mut seed = [0; SEED_BYTES];
    getrandom::fill(&mut seed).expect("the system has random bytes");
    seed
}

/// A running core.
pub struct Host {
    exports: Exports,
    running: Running,
}

struct Exports {
    alloc: TypedFunc<u32, u32>,
    free: TypedFunc<(u32, u32), ()>,
    start: TypedFunc<(u32, u32), ()>,
    now: TypedFunc<(f64, f64), f64>,
    handle: TypedFunc<(f64, u32, u32), u32>,
    received: TypedFunc<(f64, u32, u32, u32), u32>,
    ticket_problem: TypedFunc<(u32, u32, u32), u32>,
}

struct Running {
    store: Store<()>,
    memory: Memory,
    last_panic: TypedFunc<(), u32>,
}

/// Whether this makima has a core at all, without compiling it.
///
/// # Errors
/// When it was built without the file.
pub fn check_built() -> Result<(), Fault> {
    built().map(drop)
}

fn built() -> Result<&'static [u8], Fault> {
    CORE.ok_or(Fault::NotBuilt)
}

impl Host {
    /// The first one in a process compiles the file, which takes a while.
    ///
    /// # Errors
    /// When makima was built without the file, or it does not run here.
    pub fn new(start: &Start) -> Result<Self, Fault> {
        let module = MODULE.as_ref().map_err(Clone::clone)?;
        let mut host = Self::load(module).map_err(unusable)?;
        let given = host.put(&serde_json::to_vec(start)?)?;
        host.running.call(&host.exports.start, given)?;
        Ok(host)
    }

    fn load(module: &Module) -> wasmtime::Result<Self> {
        let mut store = Store::new(module.engine(), ());
        let instance = Instance::new(&mut store, module, &[])?;
        let exports = Exports {
            alloc: instance.get_typed_func(&mut store, "alloc")?,
            free: instance.get_typed_func(&mut store, "free")?,
            start: instance.get_typed_func(&mut store, "start")?,
            now: instance.get_typed_func(&mut store, "now")?,
            handle: instance.get_typed_func(&mut store, "handle")?,
            received: instance.get_typed_func(&mut store, "received")?,
            ticket_problem: instance.get_typed_func(&mut store, "ticket_problem")?,
        };
        let last_panic = instance.get_typed_func(&mut store, "last_panic")?;
        let memory = instance
            .get_memory(&mut store, MEMORY)
            .ok_or_else(|| wasmtime::Error::msg("it has no memory"))?;
        Ok(Self {
            exports,
            running: Running {
                store,
                memory,
                last_panic,
            },
        })
    }

    /// The time for [`Self::handle`]. `wall_ms` is since 1970 and may jump. `steady_ms` is since
    /// anything, and may stand still while the device sleeps.
    ///
    /// # Errors
    /// When the core ended.
    pub fn now(&mut self, wall_ms: u64, steady_ms: u64) -> Result<Time, Fault> {
        let given = (wall_ms as f64, steady_ms as f64);
        let now = self.running.call(&self.exports.now, given)?;
        Ok(Time(now as u64))
    }

    /// What there is to do after `input`, in this order.
    ///
    /// # Errors
    /// When the core ended.
    pub fn handle(&mut self, now: Time, input: &Input) -> Result<Vec<Effect>, Fault> {
        let now = now.0 as f64;
        let at = if let Input::Received { stream, bytes } = input {
            let (at, length) = self.put(bytes)?;
            let given = (now, stream.0, at, length);
            self.running.call(&self.exports.received, given)?
        } else {
            let (at, length) = self.put(&serde_json::to_vec(input)?)?;
            self.running.call(&self.exports.handle, (now, at, length))?
        };
        self.take(at, effects)
    }

    /// Why `text` lets this device in nowhere, for the user, or `None` if it has a ticket in it.
    /// For a camera or a field, before anything is enrolled.
    ///
    /// # Errors
    /// When the core ended.
    pub fn ticket_problem(
        &mut self,
        text: &str,
        needs_relay: bool,
    ) -> Result<Option<String>, Fault> {
        let (at, length) = self.put(text.as_bytes())?;
        let given = (at, length, needs_relay.into());
        let at = self.running.call(&self.exports.ticket_problem, given)?;
        if at == NOTHING {
            return Ok(None);
        }
        let problem = self.take(at, |text| Ok(String::from_utf8_lossy(text).into_owned()))?;
        Ok(Some(problem))
    }

    /// Where the bytes are in the memory of the core, which frees them.
    fn put(&mut self, bytes: &[u8]) -> Result<(u32, u32), Fault> {
        let length = u32::try_from(bytes.len()).map_err(unusable)?;
        let at = self.running.call(&self.exports.alloc, length)?;
        let Running { store, memory, .. } = &mut self.running;
        memory.write(store, at as usize, bytes).map_err(unusable)?;
        Ok((at, length))
    }

    /// Reads the block at `at` and frees it.
    fn take<T>(
        &mut self,
        at: u32,
        read: impl FnOnce(&[u8]) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let block = self.running.block(at)?;
        let length = block.len() + LENGTH_BYTES;
        let value = read(block)?;
        let length = u32::try_from(length).map_err(unusable)?;
        self.running.call(&self.exports.free, (at, length))?;
        Ok(value)
    }
}

impl Running {
    fn call<Given: WasmParams, Got: WasmResults>(
        &mut self,
        function: &TypedFunc<Given, Got>,
        given: Given,
    ) -> Result<Got, Fault> {
        function.call(&mut self.store, given).map_err(|trap| {
            let reason = self.last_panic();
            Fault::Ended(reason.unwrap_or_else(|| format!("{trap:#}")))
        })
    }

    fn last_panic(&mut self) -> Option<String> {
        let at = self.last_panic.call(&mut self.store, ()).ok()?;
        let text = (at != NOTHING).then(|| self.block(at))?.ok()?;
        Some(String::from_utf8_lossy(text).into_owned())
    }

    fn block(&self, at: u32) -> Result<&[u8], Fault> {
        let memory = self.memory.data(&self.store);
        let (block, _) = first_block(memory.get(at as usize..).unwrap_or_default())?;
        Ok(block)
    }
}

fn compile() -> Result<Module, Fault> {
    let mut wasm = Vec::new();
    GzDecoder::new(built()?)
        .read_to_end(&mut wasm)
        .map_err(unusable)?;
    let mut config = Config::new();
    // The process belongs to a terminal or to Android, and both have signal handlers of their own.
    config.signals_based_traps(false);
    let engine = Engine::new(&config).map_err(unusable)?;
    Module::new(&engine, wasm).map_err(unusable)
}

fn unusable(error: impl Display) -> Fault {
    Fault::Unusable(format!("{error:#}"))
}

/// The first block in `bytes`, and what is behind it.
fn first_block(bytes: &[u8]) -> Result<(&[u8], &[u8]), Fault> {
    let block = bytes.split_first_chunk().and_then(|(length, rest)| {
        let length = u32::from_le_bytes(*length);
        rest.split_at_checked(length as usize)
    });
    block.ok_or_else(|| Fault::Garbled("a block ends too early".to_owned()))
}

fn effects(block: &[u8]) -> Result<Vec<Effect>, Fault> {
    let (json, mut rest) = first_block(block)?;
    let mut effects: Vec<Effect> = serde_json::from_slice(json)?;
    for effect in &mut effects {
        if let Effect::Write { bytes, .. } = effect {
            let (written, behind) = first_block(rest)?;
            *bytes = written.to_vec();
            rest = behind;
        }
    }
    Ok(effects)
}

#[cfg(test)]
mod tests {
    use ukai_core::replay::Replay;

    use super::*;

    const WALL_MS: u64 = 1_000;
    const NO_INPUT: &[u8] = b"no input";
    const NOT_AN_INPUT: &str = "the shell gives an `Input` as JSON";

    #[test]
    fn the_file_imports_nothing() {
        let module = MODULE.as_ref().unwrap();
        let imports: Vec<&str> = module.imports().map(|import| import.name()).collect();
        assert!(imports.is_empty(), "{imports:?}");
    }

    #[test]
    fn a_core_that_ended_says_why_and_a_new_one_starts() {
        let start = Replay::start("");
        let mut host = Host::new(&start).unwrap();
        let (at, length) = host.put(NO_INPUT).unwrap();
        let ended = host.running.call(&host.exports.handle, (0.0, at, length));
        assert!(matches!(ended, Err(Fault::Ended(why)) if why.contains(NOT_AN_INPUT)));
        Host::new(&start).unwrap();
    }

    #[test]
    fn time_goes_on_when_somebody_sets_the_clock_back() {
        let mut host = Host::new(&Replay::start("")).unwrap();
        assert_eq!(host.now(WALL_MS, 0).unwrap(), Time(WALL_MS));
        assert_eq!(host.now(0, 1).unwrap(), Time(WALL_MS + 1));
    }
}
