//! Contracts that Rust provides.

use std::{collections::BTreeMap, sync::Arc};

use cordis_runtime::{ActivationId, ContractKey, Narrowing};
use futures::future::BoxFuture;
use serde_json::Value as Json;

/// The narrowing dimension that every contract has: the methods an entry may use.
pub const METHODS: &str = "methods";

/// Who calls a native method, and what the composition allows it right now.
#[derive(Clone, Debug)]
pub struct Caller {
    /// `None` for the daemon itself.
    pub activation: Option<ActivationId>,
    pub entry: String,
    pub narrowing: Narrowing,
}

impl Caller {
    pub(crate) fn host() -> Self {
        Self {
            activation: None,
            entry: String::new(),
            narrowing: Narrowing::default(),
        }
    }
}

pub type SyncMethod = dyn Fn(&Caller, Vec<Json>) -> Result<Json, String> + Send + Sync;
pub type AsyncMethod =
    dyn Fn(Caller, Vec<Json>) -> BoxFuture<'static, Result<Json, String>> + Send + Sync;

/// Arguments and results are plain data. Errors are for whoever wrote the plugin.
#[derive(Clone)]
pub enum NativeMethod {
    /// Answers at once, so `init` may use it. It must not block.
    Sync(Arc<SyncMethod>),
    Async(Arc<AsyncMethod>),
    /// Takes an owner and a handler, a function or a table of functions, and keeps the handler
    /// until the owner's activation ends.
    Register {
        registry: &'static str,
        /// Strings that a handler table has to have. No two entries share a `name`,
        /// and within one the newest handler counts.
        fields: &'static [&'static str],
    },
}

impl NativeMethod {
    pub fn sync(
        method: impl Fn(&Caller, Vec<Json>) -> Result<Json, String> + Send + Sync + 'static,
    ) -> Self {
        Self::Sync(Arc::new(method))
    }
}

type Validate = dyn Fn(&Json) -> Result<(), String> + Send + Sync;

/// An entry whose service is made of Rust functions.
#[derive(Clone)]
pub struct NativeEntry {
    pub contract: ContractKey,
    pub methods: BTreeMap<String, NativeMethod>,
    /// What a composition may narrow besides [`METHODS`].
    pub dimensions: &'static [&'static str],
    /// Refuses settings that the entry does not understand.
    pub validate: Arc<Validate>,
}
