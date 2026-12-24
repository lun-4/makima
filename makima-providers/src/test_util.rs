//! Registry fakes for tests that need providers without plugins or network,
//! and images heavy enough to meet a limit.

use std::io::Cursor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use flume::{Receiver, Sender};
use image::{ImageFormat, Rgb, RgbImage};
use makima_domain::LockExt;
use serde_json::Value;

use crate::login::{AuthSpec, AuthState, AuthStatus, InteractionService};
use crate::provider::{BoxFuture, unconfigured};
use crate::{
    AgentError, ImageMediaType, ImageSource, Model, ModelInfo, ModelTiers, PreparedProvider,
    ProviderBackend, ProviderRegistry, RegisteredProvider,
};

const NOISE_SEED: u64 = 0x2545_f491_4f6c_dd1d;

/// What a fake provider's auth checks answer. Clones share it, so a test can
/// log the provider in and out, or hold its checks back, under a registry.
#[derive(Clone)]
pub struct FakeAuth(Arc<FakeAuthState>);

struct FakeAuthState {
    status: Mutex<AuthStatus>,
    gate: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    release_on_prepare: AtomicBool,
    checks: AtomicUsize,
}

impl FakeAuth {
    pub fn new(state: AuthState) -> Self {
        Self(Arc::new(FakeAuthState {
            status: Mutex::new(status(state)),
            gate: Mutex::default(),
            release_on_prepare: AtomicBool::new(false),
            checks: AtomicUsize::new(0),
        }))
    }

    pub fn set(&self, state: AuthState) {
        *self.0.status.lock_unpoisoned() = status(state);
    }

    /// Makes the checks fail for {reason}.
    pub fn fail(&self, reason: &str) {
        *self.0.status.lock_unpoisoned() = AuthStatus {
            state: AuthState::Failed,
            detail: Some(reason.to_owned()),
        };
    }

    /// Holds back every check started from now on, until [`Self::release`].
    pub fn hold(&self) {
        *self.0.gate.lock_unpoisoned() = Some(flume::bounded(0));
    }

    /// [`Self::hold`], until the provider prepares a model.
    pub fn hold_until_prepare(&self) {
        self.0.release_on_prepare.store(true, Ordering::SeqCst);
        self.hold();
    }

    pub fn release(&self) {
        *self.0.gate.lock_unpoisoned() = None;
    }

    /// How many checks have started.
    pub fn checks(&self) -> usize {
        self.0.checks.load(Ordering::SeqCst)
    }

    /// One check, which reads the state as it starts.
    pub fn check(&self) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        self.0.checks.fetch_add(1, Ordering::SeqCst);
        let status = self.0.status.lock_unpoisoned().clone();
        let gate = self.0.gate.lock_unpoisoned();
        let gate = gate.as_ref().map(|(_, released)| released.clone());
        Box::pin(async move {
            if let Some(released) = gate {
                let _ = released.recv_async().await;
            }
            Ok(status)
        })
    }
}

fn status(state: AuthState) -> AuthStatus {
    AuthStatus {
        state,
        detail: None,
    }
}

struct OfflineBackend(FakeAuth);

impl ProviderBackend for OfflineBackend {
    fn prepare(
        &self,
        model: Model,
        _info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        if self.0.0.release_on_prepare.load(Ordering::SeqCst) {
            self.0.release();
        }
        Box::pin(async move {
            Ok(PreparedProvider {
                model,
                provider: unconfigured(),
            })
        })
    }

    fn discover(
        &self,
        _refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        None
    }

    fn login(
        &self,
        _method: String,
        _config: Value,
        _ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn auth_status(
        &self,
        _config: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        self.0.check()
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

/// A registry of {providers}, each an id with its curated models and the id
/// as its display name. All are logged in and checked, so their models are
/// listed. Any model id of a listed provider resolves; `prepare` hands out a
/// provider that fails each request.
pub fn offline_registry(providers: Vec<(&str, Vec<ModelInfo>)>) -> ProviderRegistry {
    let configured = FakeAuth::new(AuthState::Configured);
    let registry = unchecked_registry(
        providers
            .into_iter()
            .map(|(id, models)| (id, configured.clone(), models))
            .collect(),
        ModelTiers::default(),
    );
    smol::block_on(registry.check_auth(|| {}));
    registry
}

/// [`offline_registry`] of one provider whose display name is not its id.
pub fn named_registry(id: &str, display_name: &str, models: Vec<ModelInfo>) -> ProviderRegistry {
    let auth = FakeAuth::new(AuthState::Configured);
    let mut provider = offline_provider(id, auth, models);
    provider.display_name = display_name.into();
    let registry = ProviderRegistry::new(vec![provider], ModelTiers::default());
    smol::block_on(registry.check_auth(|| {}));
    registry
}

fn offline_provider(id: &str, auth: FakeAuth, models: Vec<ModelInfo>) -> RegisteredProvider {
    RegisteredProvider {
        id: id.into(),
        display_name: id.into(),
        models,
        backend: Arc::new(OfflineBackend(auth)),
        auth: AuthSpec::default(),
        docs: None,
    }
}

/// [`offline_registry`] with each provider's auth given, and not yet checked.
pub fn unchecked_registry(
    providers: Vec<(&str, FakeAuth, Vec<ModelInfo>)>,
    tiers: ModelTiers,
) -> ProviderRegistry {
    ProviderRegistry::new(
        providers
            .into_iter()
            .map(|(id, auth, models)| offline_provider(id, auth, models))
            .collect(),
        tiers,
    )
}

/// [`offline_registry`] of {models}, each `provider/id` text. Providers are
/// registered in the order they first appear.
pub fn offline_models(models: &[&str]) -> ProviderRegistry {
    let mut providers: Vec<(&str, Vec<ModelInfo>)> = Vec::new();
    for model in models {
        let (provider, id) = model.split_once('/').expect("provider/id text");
        let info = ModelInfo::id_only(id.into());
        match providers.iter_mut().find(|(known, _)| *known == provider) {
            Some((_, models)) => models.push(info),
            None => providers.push((provider, vec![info])),
        }
    }
    offline_registry(providers)
}

/// [`offline_registry`] of {ids} without curated models.
pub fn offline_ids(ids: &[&str]) -> ProviderRegistry {
    offline_registry(ids.iter().map(|id| (*id, Vec::new())).collect())
}

/// A PNG of {width} by {height} noise, always the same one. PNG cannot
/// compress noise, so the image weighs about three bytes a pixel.
pub fn noise_image(width: u32, height: u32) -> ImageSource {
    let mut state = NOISE_SEED;
    let pixels = RgbImage::from_fn(width, height, |_, _| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        Rgb([state as u8, (state >> 8) as u8, (state >> 16) as u8])
    });
    let mut png = Cursor::new(Vec::new());
    pixels
        .write_to(&mut png, ImageFormat::Png)
        .expect("encode a png");
    ImageSource::new(
        ImageMediaType::Png,
        STANDARD.encode(png.into_inner()).into(),
    )
}
