//! Registry fakes for tests that need providers without plugins or network,
//! and images heavy enough to meet a limit.

use std::io::Cursor;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use image::{ImageFormat, Rgb, RgbImage};
use serde_json::Value;

use crate::login::{AuthSpec, AuthStatus, InteractionService};
use crate::provider::{BoxFuture, unconfigured};
use crate::{
    AgentError, ImageMediaType, ImageSource, Model, ModelInfo, ModelTiers, PreparedProvider,
    ProviderBackend, ProviderRegistry, RegisteredProvider,
};

const NOISE_SEED: u64 = 0x2545_f491_4f6c_dd1d;

struct OfflineBackend;

impl ProviderBackend for OfflineBackend {
    fn prepare(
        &self,
        model: Model,
        _info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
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
        _config: Value,
    ) -> Option<BoxFuture<'static, Result<AuthStatus, AgentError>>> {
        None
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

/// A registry of {providers}, each an id with its curated models and the id
/// as its display name. Any model id of a listed provider resolves; `prepare`
/// hands out a provider that fails each request.
pub fn offline_registry(providers: Vec<(&str, Vec<ModelInfo>)>) -> ProviderRegistry {
    ProviderRegistry::new(
        providers
            .into_iter()
            .map(|(id, models)| RegisteredProvider {
                id: id.into(),
                display_name: id.into(),
                models,
                backend: Arc::new(OfflineBackend),
                auth: AuthSpec::default(),
                docs: None,
            })
            .collect(),
        ModelTiers::default(),
    )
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
