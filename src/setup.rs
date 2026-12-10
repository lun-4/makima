use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};

use makima_agent::login::auth_status;
use makima_config::providers::file_path;
use makima_providers::ProviderRegistry;
use makima_providers::login::AuthState;
use makima_providers::model::{Model, ModelTier};
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;

pub fn resolve_model(
    providers: &ProviderRegistry,
    explicit: Option<&str>,
    provider_config: &makima_config::ProviderConfig,
    storage: &StateDir,
) -> Result<Model> {
    let policy = &provider_config.model_policy;
    if let Some(spec) = explicit {
        if !policy.allows(spec) {
            return Err(eyre!(
                "model {spec:?} is not allowed by provider model policy"
            ));
        }
        return providers.model(spec).context("invalid --model spec");
    }
    if let Some(spec) = DefaultsStore::shared(storage).current().model {
        if policy.allows(&spec)
            && let Ok(m) = providers.model(&spec)
        {
            return Ok(m);
        }
        tracing::warn!(
            spec,
            "saved model unavailable or disallowed, falling back to default"
        );
    }
    if let Some(spec) = provider_config.default_model.as_deref() {
        if !policy.allows(spec) {
            return Err(eyre!(
                "default model {spec:?} is not allowed by provider model policy"
            ));
        }
        return providers
            .model(spec)
            .context("invalid default_model in config");
    }
    auto_detect_model(providers, policy, storage).ok_or_else(|| {
        let policy_note = if policy.is_restrictive() {
            "\nnote: an allowed_models/excluded_models policy is active and may exclude every candidate"
        } else {
            ""
        };
        color_eyre::eyre::eyre!(
            "no provider available - set a provider's API key, run `makima auth login`, or use -m to specify a model{policy_note}\n\nSee https://makima.ln4.net/docs/providers/ for setup instructions"
        )
    })
}

/// The first provider, in auth status order, that reports credentials and
/// has a model for the tier.
fn auto_detect_model(
    providers: &ProviderRegistry,
    policy: &makima_domain::ModelPolicy,
    storage: &StateDir,
) -> Option<Model> {
    let usable: Vec<_> = smol::block_on(auth_status(providers, storage, &file_path()))
        .into_iter()
        .filter(|provider| {
            !matches!(
                provider.status.state,
                AuthState::Missing | AuthState::Failed
            )
        })
        .collect();
    usable.iter().find_map(|provider| {
        [ModelTier::Strong, ModelTier::Medium]
            .into_iter()
            .find_map(|tier| providers.model_for_tier(&provider.id, tier, policy).ok())
    })
}
