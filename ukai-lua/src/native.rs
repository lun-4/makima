//! Contracts that Rust provides.

use std::{collections::BTreeMap, sync::Arc};

use cordis_runtime::{ActivationId, ContractKey, Narrowing};
use mlua::{Lua, MultiValue};

/// Who calls a native method, and what the composition allows it right now.
#[derive(Clone, Debug)]
pub struct Caller {
    pub activation: ActivationId,
    pub narrowing: Narrowing,
}

pub type NativeMethod =
    Arc<dyn Fn(&Lua, &Caller, MultiValue) -> mlua::Result<MultiValue> + Send + Sync>;

/// A protected entry whose service is made of Rust functions.
#[derive(Clone)]
pub struct NativeEntry {
    pub contract: ContractKey,
    pub methods: BTreeMap<String, NativeMethod>,
}
