//! Runs ukai's Luau plugins: the `@ukai-plugin` facade, sandboxed modules, and the host that carries
//! out [`cordis_runtime`] steps in Lua.

mod host;
mod modules;
mod native;

pub use luau_host::HostError;

pub use self::{
    host::{
        CallError, ComposeError, Grants, Guard, Handler, Host, NARROWING_UNKNOWN, NOT_A_DEFINITION,
        NOT_DECLARED, NOT_GRANTED, Options, Package, Plan,
    },
    modules::{FACADE, NATIVE, SCHEMA, SourceTree, host_modules, resolve},
    native::{
        AsyncMethod, Caller, Cancellation, METHODS, NativeEntry, NativeMethod, SyncMethod, TaskId,
    },
};
