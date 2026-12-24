use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use flume::Sender;
use serde_json::Value;

use makima_domain::id::SessionRef;

use crate::model::Model;
use crate::registry::PreparedProvider;
use crate::{
    AgentError, ConversationEnd, Invocation, Message, ModelSettings, ProviderEvent, ProviderUsage,
    RequestDelivery, StreamResponse,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait Provider: Any + Send + Sync {
    /// Resolves a deferred provider and model before the run applies model capabilities and prices.
    fn model_preparation(&self) -> Option<BoxFuture<'_, Result<&PreparedProvider, AgentError>>> {
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        event_tx: &'a Sender<ProviderEvent>,
        opts: ModelSettings,
        session_id: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>>;

    /// Fetch provider-side usage quota (remaining percentage / reset times).
    /// `Ok(None)` means the provider does not expose a programmatic usage endpoint.
    fn fetch_usage(&self) -> BoxFuture<'_, Result<Option<ProviderUsage>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn refresh_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async { Ok(()) })
    }

    fn reload_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async { Ok(()) })
    }

    /// How many keys a retry walk can try before it is back where it started.
    fn key_count(&self) -> usize {
        1
    }

    /// Switch to the next key. `false` means there was nothing to switch to.
    fn rotate_key(&self) -> BoxFuture<'_, bool> {
        Box::pin(async { false })
    }

    /// The host will never send another request for `conversation_id`, and
    /// every stream for it has been dropped. Must be idempotent and accept
    /// ids the provider never saw.
    fn end_conversation(
        &self,
        _conversation_id: &str,
        _reason: ConversationEnd,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// A provider whose every request asks the user to log in.
pub fn unconfigured() -> Arc<dyn Provider> {
    failing(NOT_CONFIGURED.into())
}

/// A provider whose every request fails with {message}.
pub fn failing(message: Arc<str>) -> Arc<dyn Provider> {
    Arc::new(FailingProvider(message))
}

struct FailingProvider(Arc<str>);

const NOT_CONFIGURED: &str = "no provider configured — run /login or `makima auth login`";

impl Provider for FailingProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async {
            Err(AgentError::Config {
                message: self.0.to_string(),
            })
        })
    }
}

/// One landing of `ProviderRegistry::fetch_all`. The models are read from
/// `ProviderRegistry::listed_models`.
pub struct ModelBatch {
    pub provider: Arc<str>,
    /// The provider's discovery landed, or its auth check did and it has no
    /// discovery.
    pub answered: bool,
    pub warnings: Vec<String>,
    /// Set when the auth check landed and failed.
    pub failed_check: Option<FailedCheck>,
}

pub struct FailedCheck {
    /// Names the provider and says why.
    pub reason: String,
    /// The provider's models were listed until now.
    pub was_usable: bool,
}
