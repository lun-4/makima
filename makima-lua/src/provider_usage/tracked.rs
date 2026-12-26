//! Providers with an identity, so that a replaced provider or another login
//! shows.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::{ArcSwap, Guard};
use event_listener::Event;
use makima_agent::session::coordinator::ModelPreparer;
use makima_domain::id::SessionRef;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, ConversationEnd, Invocation, Message, Model, ModelSettings, PreparedProvider,
    ProviderEvent, ProviderUsage, RequestDelivery, StreamResponse,
};

use super::{ProviderAuthGeneration, ProviderIdentity, ProviderInstanceGeneration};

/// A slot's provider was installed or re-authenticated.
pub struct ProviderChanged;

pub struct TrackedProvider {
    inner: Arc<dyn Provider>,
    instance: ProviderInstanceGeneration,
    auth_generation: AtomicU64,
    change_tx: flume::Sender<ProviderChanged>,
    logged_in: Event,
}

impl TrackedProvider {
    fn wrap(provider: Arc<dyn Provider>, change_tx: &flume::Sender<ProviderChanged>) -> Arc<Self> {
        let erased: Arc<dyn Any + Send + Sync> = provider.clone();
        Arc::downcast(erased).unwrap_or_else(|_| {
            Arc::new(Self {
                inner: provider,
                instance: next_provider_instance(),
                auth_generation: AtomicU64::new(0),
                change_tx: change_tx.clone(),
                logged_in: Event::new(),
            })
        })
    }

    /// {provider} as a slot tracks it, if one does.
    pub(super) fn of(provider: &dyn Provider) -> Option<&Self> {
        let provider: &dyn Any = provider;
        provider.downcast_ref()
    }

    /// The provider behind the tracking.
    pub fn inner(&self) -> &dyn Provider {
        self.inner.as_ref()
    }

    pub fn identity(&self) -> ProviderIdentity {
        ProviderIdentity::new(
            self.instance,
            ProviderAuthGeneration(self.auth_generation.load(Ordering::Acquire)),
        )
    }

    /// Resolves once the identity is another than {seen}.
    pub(super) async fn changed_since(&self, seen: ProviderIdentity) {
        loop {
            let logged_in = self.logged_in.listen();
            if self.identity() != seen {
                return;
            }
            logged_in.await;
        }
    }

    fn bump_auth_generation(&self) {
        self.auth_generation.fetch_add(1, Ordering::AcqRel);
        self.logged_in.notify(usize::MAX);
        let _ = self.change_tx.send(ProviderChanged);
    }
}

impl Provider for TrackedProvider {
    fn model_preparation(&self) -> Option<BoxFuture<'_, Result<&PreparedProvider, AgentError>>> {
        self.inner.model_preparation()
    }

    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a serde_json::Value,
        event_tx: &'a flume::Sender<ProviderEvent>,
        opts: ModelSettings,
        session_id: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        self.inner.stream_message(
            model, messages, system, tools, event_tx, opts, session_id, invocation, delivery,
        )
    }

    fn fetch_usage(&self) -> BoxFuture<'_, Result<Option<ProviderUsage>, AgentError>> {
        self.inner.fetch_usage()
    }

    fn refresh_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async {
            self.inner.refresh_auth().await?;
            self.bump_auth_generation();
            Ok(())
        })
    }

    fn reload_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async {
            self.inner.reload_auth().await?;
            self.bump_auth_generation();
            Ok(())
        })
    }

    fn key_count(&self) -> usize {
        self.inner.key_count()
    }

    fn rotate_key(&self) -> BoxFuture<'_, bool> {
        self.inner.rotate_key()
    }

    fn end_conversation(
        &self,
        conversation_id: &str,
        reason: ConversationEnd,
    ) -> BoxFuture<'_, ()> {
        self.inner.end_conversation(conversation_id, reason)
    }
}

pub struct ProviderSnapshot {
    pub model: Model,
    pub provider: Arc<TrackedProvider>,
}

/// Process-wide: every session owns a slot, but the host follows them with one
/// usage coordinator, which compares identities across slots it does not own.
/// A per-slot counter would hand two sessions the same instance generation.
static NEXT_PROVIDER_INSTANCE: AtomicU64 = AtomicU64::new(0);

fn next_provider_instance() -> ProviderInstanceGeneration {
    ProviderInstanceGeneration(NEXT_PROVIDER_INSTANCE.fetch_add(1, Ordering::AcqRel))
}

pub struct ProviderSlot {
    current: ArcSwap<ProviderSnapshot>,
    change_tx: flume::Sender<ProviderChanged>,
}

impl ProviderSlot {
    /// The event loop's own slot: it owns the receiving end every other slot
    /// reports into.
    pub fn new(
        model: Model,
        provider: Arc<dyn Provider>,
    ) -> (Arc<Self>, flume::Receiver<ProviderChanged>) {
        let (change_tx, change_rx) = flume::unbounded();
        (Self::with_change_tx(model, provider, change_tx), change_rx)
    }

    /// A session's slot, sharing the event loop's channel so that installs and
    /// re-auths on a session-local provider still reach the usage coordinator.
    pub fn with_change_tx(
        model: Model,
        provider: Arc<dyn Provider>,
        change_tx: flume::Sender<ProviderChanged>,
    ) -> Arc<Self> {
        let tracked = TrackedProvider::wrap(provider, &change_tx);
        Arc::new(Self {
            current: ArcSwap::from_pointee(ProviderSnapshot {
                model,
                provider: tracked,
            }),
            change_tx,
        })
    }

    pub fn load(&self) -> Guard<Arc<ProviderSnapshot>> {
        self.current.load()
    }

    pub fn change_tx(&self) -> flume::Sender<ProviderChanged> {
        self.change_tx.clone()
    }

    pub fn track_model(&self, mut prepared: PreparedProvider) -> PreparedProvider {
        prepared.provider = TrackedProvider::wrap(prepared.provider, &self.change_tx);
        prepared
    }

    pub fn track_preparation(self: &Arc<Self>, prepare: ModelPreparer) -> ModelPreparer {
        let slot = Arc::clone(self);
        Arc::new(move |model| {
            let prepare = Arc::clone(&prepare);
            let slot = Arc::clone(&slot);
            Box::pin(async move { Ok(slot.track_model(prepare(model).await?)) })
        })
    }

    pub fn project(&self, model: Model, provider: Arc<dyn Provider>) {
        let current = self.load();
        let tracked = Arc::clone(&current.provider) as Arc<dyn Provider>;
        if Arc::ptr_eq(&tracked, &provider) || Arc::ptr_eq(&current.provider.inner, &provider) {
            self.current.store(Arc::new(ProviderSnapshot {
                model,
                provider: Arc::clone(&current.provider),
            }));
        } else {
            drop(current);
            self.install(model, provider);
        }
    }

    pub fn install(&self, model: Model, provider: Arc<dyn Provider>) -> ProviderIdentity {
        let tracked = TrackedProvider::wrap(provider, &self.change_tx);
        let identity = tracked.identity();
        self.current.store(Arc::new(ProviderSnapshot {
            model,
            provider: tracked,
        }));
        let _ = self.change_tx.send(ProviderChanged);
        identity
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use makima_domain::ModelId;

    use super::*;

    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const HANG_GUARD: Duration = Duration::from_secs(30);

    fn model() -> Model {
        Model::from_id(ModelId::new("provider", "model"))
    }

    struct AuthProvider {
        reload_ok: bool,
    }

    impl Provider for AuthProvider {
        fn stream_message<'a>(
            &'a self,
            _model: &'a Model,
            _messages: &'a [Message],
            _system: &'a str,
            _tools: &'a serde_json::Value,
            _event_tx: &'a flume::Sender<ProviderEvent>,
            _opts: ModelSettings,
            _session_id: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(std::future::pending())
        }

        fn refresh_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
            Box::pin(async { Ok(()) })
        }

        fn reload_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
            Box::pin(async move {
                if self.reload_ok {
                    Ok(())
                } else {
                    Err(AgentError::Config {
                        message: "reload failed".into(),
                    })
                }
            })
        }
    }

    fn auth_slot(reload_ok: bool) -> (Arc<ProviderSlot>, flume::Receiver<ProviderChanged>) {
        ProviderSlot::new(model(), Arc::new(AuthProvider { reload_ok }))
    }

    /// Instance generations come from a process-wide counter (sessions each
    /// own a slot and share one usage coordinator), so this asserts the
    /// invariants rather than absolute numbers.
    #[test]
    fn provider_install_increments_instance_and_resets_auth_generation() {
        let (slot, change_rx) = auth_slot(true);
        let before = slot.load().provider.identity();
        assert_eq!(before.auth, ProviderAuthGeneration(0));

        let provider = Arc::clone(&slot.load().provider);
        smol::block_on(provider.reload_auth()).expect("reload succeeds");
        assert_eq!(provider.identity().auth, ProviderAuthGeneration(1));
        change_rx.recv().expect("reload notification");

        let identity = slot.install(model(), Arc::new(AuthProvider { reload_ok: true }));

        assert!(
            identity.instance.0 > before.instance.0,
            "an install must take a fresh instance generation"
        );
        assert_eq!(
            identity.auth,
            ProviderAuthGeneration(0),
            "a new provider starts its auth generation over"
        );
        assert_eq!(slot.load().provider.identity(), identity);
        change_rx.recv().expect("install notification");
    }

    #[test]
    fn successful_auth_operations_bump_and_notify() {
        let (slot, change_rx) = auth_slot(true);
        let provider = Arc::clone(&slot.load().provider);

        smol::block_on(provider.reload_auth()).expect("reload succeeds");
        change_rx.recv().expect("reload notification");
        assert_eq!(provider.identity().auth, ProviderAuthGeneration(1));

        smol::block_on(provider.refresh_auth()).expect("refresh succeeds");
        change_rx.recv().expect("refresh notification");
        assert_eq!(provider.identity().auth, ProviderAuthGeneration(2));
    }

    #[test]
    fn failed_reload_does_not_bump_auth_generation() {
        let (failed_slot, failed_rx) = auth_slot(false);
        let failed = Arc::clone(&failed_slot.load().provider);
        assert!(smol::block_on(failed.reload_auth()).is_err());
        assert_eq!(failed.identity().auth, ProviderAuthGeneration(0));
        assert!(failed_rx.is_empty());
    }

    /// A session owns its provider slot, but the usage coordinator listens on
    /// exactly one channel. A re-auth on a session-local provider has to reach
    /// it, or the status line and usage panel go stale with no way to notice.
    #[test]
    fn session_slot_reports_into_the_shared_change_channel() {
        let (loop_slot, change_rx) = auth_slot(true);
        let session_slot = ProviderSlot::with_change_tx(
            model(),
            Arc::new(AuthProvider { reload_ok: true }),
            loop_slot.change_tx(),
        );
        assert!(
            change_rx.is_empty(),
            "creating a session slot is not itself a provider change"
        );
        assert_ne!(
            session_slot.load().provider.identity().instance,
            loop_slot.load().provider.identity().instance,
            "instance generations must be unique across slots, or the usage \
             coordinator cannot tell two sessions' providers apart"
        );

        let provider = Arc::clone(&session_slot.load().provider);
        smol::block_on(provider.reload_auth()).expect("reload succeeds");
        change_rx
            .recv_timeout(HANG_GUARD)
            .expect("the re-auth reaches the event loop");
        assert_eq!(provider.identity().auth, ProviderAuthGeneration(1));

        let installed = session_slot.install(model(), Arc::new(AuthProvider { reload_ok: true }));
        change_rx
            .recv_timeout(HANG_GUARD)
            .expect("the install reaches the event loop");
        assert_eq!(session_slot.load().provider.identity(), installed);
    }
}
