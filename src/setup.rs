use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};

use makima_agent::login::auth_status;
use makima_config::providers::file_path;
use makima_providers::login::AuthState;
use makima_providers::model::{Model, ModelTier};
use makima_providers::{ModelId, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;

/// {explicit} goes before the saved model, and {beside}, the one the user looks
/// at, before the configured default.
pub fn resolve_model(
    providers: &ProviderRegistry,
    explicit: Option<&ModelId>,
    beside: Option<&ModelId>,
    provider_config: &makima_config::ProviderConfig,
    storage: &StateDir,
) -> Result<Model> {
    let policy = &provider_config.model_policy;
    if let Some(model) = explicit {
        if !policy.allows(model) {
            return Err(eyre!(
                "model \"{model}\" is not allowed by provider model policy"
            ));
        }
        return providers.model(model).context("invalid --model");
    }
    if let Some(saved) = DefaultsStore::shared(storage).current().model {
        if policy.allows(&saved)
            && let Ok(m) = providers.model(&saved)
        {
            return Ok(m);
        }
        tracing::warn!(
            model = %saved,
            "saved model unavailable or disallowed, falling back to default"
        );
    }
    if let Some(model) = beside.filter(|model| policy.allows(model))
        && let Ok(model) = providers.model(model)
    {
        return Ok(model);
    }
    if let Some(text) = provider_config.default_model.as_deref() {
        let model = ModelId::parse(text)
            .with_context(|| format!("invalid default_model {text:?} in config"))?;
        if !policy.allows(&model) {
            return Err(eyre!(
                "default model {text:?} is not allowed by provider model policy"
            ));
        }
        return providers
            .model(&model)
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
