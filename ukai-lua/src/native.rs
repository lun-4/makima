//! Contracts that Rust provides.

use std::{collections::BTreeMap, convert::Infallible, future::pending, sync::Arc};

use cordis_runtime::{ActivationId, ContractKey, Narrowing};
use futures::future::{BoxFuture, Either, select};
use serde_json::Value as Json;

/// The narrowing dimension that every contract has: the methods an entry may use.
pub const METHODS: &str = "methods";
const STOPPED: &str = "the plugin was stopped meanwhile";

/// Tells the calls of a host apart, in both directions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaskId(pub(crate) u64);

/// Whether the plugin that called is stopped meanwhile.
#[derive(Clone, Debug, Default)]
pub struct Cancellation(pub(crate) Option<flume::Receiver<Infallible>>);

impl Cancellation {
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(flume::Receiver::is_disconnected)
    }

    /// Never returns for the daemon itself.
    pub async fn cancelled(&self) {
        match &self.0 {
            // Nothing is ever sent, so this ends with the plugin.
            Some(ends) => {
                let _ = ends.recv_async().await;
            }
            None => pending().await,
        }
    }
}

/// The call that a native method carries out: who it is for, and what the composition allows them
/// right now. There is no other way to ask for it, so a method that waited cannot mix up two.
#[derive(Clone, Debug)]
pub struct Caller {
    pub task: TaskId,
    pub cancellation: Cancellation,
    /// `None` for the daemon itself.
    pub activation: Option<ActivationId>,
    /// The path of the entry, also when a child of it calls.
    pub entry: String,
    pub narrowing: Narrowing,
}

impl Caller {
    pub(crate) fn host(task: TaskId) -> Self {
        Self {
            task,
            cancellation: Cancellation::default(),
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
        /// The functions that a handler is asked with. It is a table with one of them at least, and
        /// with no other function. Empty for a registry that takes any handler.
        hooks: &'static [&'static str],
    },
}

impl NativeMethod {
    pub fn sync(
        method: impl Fn(&Caller, Vec<Json>) -> Result<Json, String> + Send + Sync + 'static,
    ) -> Self {
        Self::Sync(Arc::new(method))
    }

    /// The work of `method` is dropped when the plugin that called is stopped.
    pub fn cancellable<F>(method: impl Fn(Caller, Vec<Json>) -> F + Send + Sync + 'static) -> Self
    where
        F: Future<Output = Result<Json, String>> + Send + 'static,
    {
        Self::Async(Arc::new(move |caller, arguments| {
            let cancellation = caller.cancellation.clone();
            let work = Box::pin(method(caller, arguments));
            Box::pin(async move {
                match select(work, Box::pin(cancellation.cancelled())).await {
                    Either::Left((answer, _)) => answer,
                    Either::Right(_) => Err(STOPPED.to_owned()),
                }
            })
        }))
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
