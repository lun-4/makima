//! Everything a Cordis host needs above the lifecycle graph, without Lua and without I/O.
//!
//! [`Runtime`] hands out [`Step`]s. The host runs each one without holding the runtime, then
//! reports back by activation, so plugin code may call into the runtime while a step runs.

mod composition;
mod modules;
mod narrowing;
mod patch;
mod runtime;

pub use cordis_graph::{
    ActivationId, Binding, ContractKey, InstanceId, LifecycleState, Realm, Slot,
};

pub use self::{
    composition::{
        Body, Composition, CompositionError, Declaration, Entry, Idle, IdleReason, IncludeError,
        IncludeLoader, Resolved, expand,
    },
    modules::ModuleGraph,
    narrowing::{Layer, Narrowing},
    patch::{Patch, PatchError, apply},
    runtime::{
        EffectId, EffectKind, EntryState, EntryStatus, Event, Limits, ResolveError, Runtime,
        RuntimeError, Step,
    },
};
