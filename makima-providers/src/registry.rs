//! Providers registered by plugins.
//!
//! Resolution reads descriptors held here and never calls into a backend, so
//! it stays cheap enough for the UI thread.

use makima_domain::RwLockExt;
use std::cmp::Reverse;
use std::collections::HashMap;
use std::iter;
use std::sync::{Arc, RwLock};

use futures::stream::{FuturesUnordered, StreamExt};
use makima_domain::{ModelId, ModelPolicy, ModelSelection, TokenTotals};
use serde::Deserialize;
use serde_json::Value;
use tracing::warn;

use crate::error::AgentError;
use crate::login::{AuthSpec, AuthStatus, InteractionService};
use crate::model::{
    ApiPrice, Model, ModelDefaults, ModelError, ModelInfo, ModelPricing, ModelReport, ModelTier,
};
use crate::model_tiers::ModelTiers;
use crate::provider::{BoxFuture, ModelBatch, Provider};

/// Rates to guess a cost with. The guess is for a report: it is never stored
/// or billed.
#[derive(Debug, Clone)]
pub struct CostEstimate(ModelPricing);

impl CostEstimate {
    pub fn of(&self, tokens: TokenTotals) -> f64 {
        self.0.cost(tokens, false)
    }
}

pub trait ProviderBackend: Send + Sync {
    /// Builds the provider for one model. The returned model may differ from
    /// the requested one where the backend knows better.
    fn prepare(
        &self,
        model: Model,
        info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>>;

    /// What the provider declares for every model whose descriptor does not.
    fn defaults(&self) -> ModelDefaults {
        ModelDefaults::default()
    }

    /// What its models cost over their vendor's API, for a provider that is
    /// paid in another way.
    fn api_prices(&self) -> &[ApiPrice] {
        &[]
    }

    /// Lists the models the provider offers right now; `None` when it only
    /// offers its curated descriptors. {refresh} asks it to bypass any cache.
    /// Building the future starts nothing, so a caller may only check it.
    fn discover(
        &self,
        refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>>;

    /// Logs in with {method}, given the provider's `providers.toml` section
    /// with this login's answers applied. Returns the model id to default to.
    fn login(
        &self,
        method: String,
        config: Value,
        ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>>;

    /// `None` when the provider has no check of its own and its credentials
    /// file decides.
    fn auth_status(
        &self,
        config: Value,
    ) -> Option<BoxFuture<'static, Result<AuthStatus, AgentError>>>;

    /// `None` when deleting the credentials file is all a logout takes.
    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>>;
}

#[derive(Clone)]
pub struct PreparedProvider {
    pub model: Model,
    pub provider: Arc<dyn Provider>,
}

/// What the providers reference page says about a provider beyond its
/// models, login methods and config fields.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderDocs {
    /// Environment variables the provider reads.
    #[serde(default)]
    pub env: Vec<String>,
    /// The endpoint it talks to by default.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Markdown shown under its heading.
    #[serde(default)]
    pub notes: Option<String>,
}

pub struct RegisteredProvider {
    pub id: Arc<str>,
    pub display_name: Arc<str>,
    pub models: Vec<ModelInfo>,
    pub backend: Arc<dyn ProviderBackend>,
    pub auth: AuthSpec,
    pub docs: Option<ProviderDocs>,
}

/// A registered provider as the reference docs read it.
pub struct ProviderListing<'a> {
    pub id: &'a str,
    pub display_name: &'a str,
    pub models: Arc<[ModelInfo]>,
    pub auth: &'a AuthSpec,
    pub docs: Option<&'a ProviderDocs>,
}

pub struct Entry {
    pub display_name: Arc<str>,
    pub backend: Arc<dyn ProviderBackend>,
    pub auth: AuthSpec,
    docs: Option<ProviderDocs>,
    models: RwLock<Arc<[ModelInfo]>>,
}

impl Entry {
    /// Whether the provider serves any model, curated or discovered.
    pub fn offers_models(&self) -> bool {
        !self.models().is_empty() || self.backend.discover(false).is_some()
    }

    fn models(&self) -> Arc<[ModelInfo]> {
        Arc::clone(&self.models.read_unpoisoned())
    }

    /// The descriptor whose id is the longest prefix of {model_id}, as the
    /// providers' own lookup matches a dated or suffixed id, renamed to it,
    /// with the provider's defaults filled in.
    fn resolved(&self, model_id: &str) -> ModelInfo {
        self.models()
            .iter()
            .filter(|info| model_id.starts_with(info.id.as_str()))
            .min_by_key(|info| Reverse(info.id.len()))
            .map_or_else(
                || ModelInfo::id_only(model_id.to_string()),
                |info| ModelInfo {
                    id: model_id.to_string(),
                    ..info.clone()
                },
            )
            .with_defaults(&self.backend.defaults())
    }

    fn allowed_ids(&self, provider: &Arc<str>, policy: &ModelPolicy) -> Vec<ModelId> {
        self.models()
            .iter()
            .filter_map(|info| allowed_ids(provider, info, policy).next())
            .collect()
    }

    /// The listed id of the model that {model_id} names as an unlisted one.
    fn listed_id(&self, model_id: &str) -> Option<String> {
        self.models()
            .iter()
            .find(|info| info.unlisted_ids.iter().any(|id| id == model_id))
            .map(|info| info.id.clone())
    }

    fn tier_ids(&self, provider: &Arc<str>, tier: ModelTier) -> Vec<ModelId> {
        self.models()
            .iter()
            .filter(|info| info.tier == Some(tier))
            .map(|info| ModelId::new(Arc::clone(provider), info.id.as_str()))
            .collect()
    }
}

/// The ids {policy} lets a user pick {info} by, its own first. An unlisted id
/// can stand in where `allowed_models` leaves the listed one out, but not where
/// `excluded_models` names it: that excludes the model.
fn allowed_ids(
    provider: &Arc<str>,
    info: &ModelInfo,
    policy: &ModelPolicy,
) -> impl Iterator<Item = ModelId> {
    let id = |id: &String| ModelId::new(Arc::clone(provider), id.as_str());
    let excluded = policy.excludes(&id(&info.id));
    iter::once(&info.id)
        .chain(&info.unlisted_ids)
        .map(id)
        .filter(move |id| !excluded && policy.allows(id))
}

/// Providers in registration order, which is the order auto-detect, the
/// login picker and the docs follow.
#[derive(Default)]
pub struct ProviderRegistry {
    entries: Vec<(Arc<str>, Entry)>,
    positions: HashMap<Arc<str>, usize>,
    tiers: ModelTiers,
}

impl ProviderRegistry {
    pub fn new(providers: Vec<RegisteredProvider>, tiers: ModelTiers) -> Self {
        let entries: Vec<_> = providers
            .into_iter()
            .map(|provider| {
                let entry = Entry {
                    display_name: provider.display_name,
                    backend: provider.backend,
                    auth: provider.auth,
                    docs: provider.docs,
                    models: RwLock::new(provider.models.into()),
                };
                (provider.id, entry)
            })
            .collect();
        let positions = entries
            .iter()
            .enumerate()
            .map(|(position, (id, _))| (Arc::clone(id), position))
            .collect();
        Self {
            entries,
            positions,
            tiers,
        }
    }

    /// The user's tier assignments every model this registry resolves reads.
    pub fn tiers(&self) -> &ModelTiers {
        &self.tiers
    }

    pub fn entries(&self) -> impl Iterator<Item = (&Arc<str>, &Entry)> {
        self.entries.iter().map(|(id, entry)| (id, entry))
    }

    fn get(&self, provider: &str) -> Option<&Entry> {
        self.get_key_value(provider).map(|(_, entry)| entry)
    }

    fn get_key_value(&self, provider: &str) -> Option<(&Arc<str>, &Entry)> {
        let (id, entry) = &self.entries[*self.positions.get(provider)?];
        Some((id, entry))
    }

    pub fn listings(&self) -> impl Iterator<Item = ProviderListing<'_>> {
        self.entries().map(|(id, entry)| ProviderListing {
            id,
            display_name: &entry.display_name,
            models: entry.models(),
            auth: &entry.auth,
            docs: entry.docs.as_ref(),
        })
    }

    /// A provider id, or else the first alias named {name}, with the
    /// alias's preset method.
    pub fn login_target(&self, name: &str) -> Option<(&Arc<str>, &Entry, Option<&str>)> {
        if let Some((id, entry)) = self.get_key_value(name) {
            return Some((id, entry, None));
        }
        self.entries().find_map(|(id, entry)| {
            let alias = entry.auth.aliases.iter().find(|alias| alias.id == name)?;
            Some((id, entry, Some(alias.method.as_str())))
        })
    }

    pub fn model(&self, id: &ModelId) -> Result<Model, ModelError> {
        let (provider, entry) = self
            .get_key_value(&id.provider)
            .ok_or_else(|| ModelError::UnsupportedProvider(id.provider.to_string()))?;
        Ok(Model {
            listed_id: entry
                .listed_id(&id.id)
                .map(|listed| ModelId::new(Arc::clone(provider), listed)),
            ..Model::from_info(provider, &entry.resolved(&id.id), &self.tiers)
        })
    }

    /// What usage of model {id} would cost over an API at the rates known now,
    /// for usage whose cost was never recorded. `None` when no price is known.
    pub fn cost_estimate(&self, id: &ModelId) -> Option<CostEstimate> {
        let entry = self.get(&id.provider)?;
        let api = || {
            let prices = entry.backend.api_prices().iter();
            prices
                .filter(|price| id.id.starts_with(&price.id))
                .max_by_key(|price| price.id.len())
                .map(|price| price.pricing.clone())
        };
        let listed = entry.resolved(&id.id).pricing;
        listed
            .filter(|pricing| !pricing.is_zero())
            .or_else(api)
            .map(CostEstimate)
    }

    /// Reports {selection} with its whole model when this registry resolves
    /// the address, and as given when it does not.
    pub fn report(&self, selection: ModelSelection) -> ModelReport {
        match self.model(&selection.model) {
            Ok(model) => ModelReport::Resolved(model.resolve(selection.settings)),
            Err(_) => ModelReport::Unresolved(selection),
        }
    }

    /// User overrides first, then the first descriptor declaring the tier
    /// that no override already gave to another tier.
    pub fn id_for_tier(&self, provider: &str, tier: ModelTier) -> Option<ModelId> {
        let (provider, entry) = self.get_key_value(provider)?;
        self.tiers
            .tier_override(tier)
            .filter(|assigned| assigned.provider == *provider)
            .or_else(|| {
                entry.tier_ids(provider, tier).into_iter().find(|id| {
                    self.tiers
                        .override_tiers(id)
                        .iter()
                        .all(|claimed| *claimed == tier)
                })
            })
    }

    pub fn id_for_tier_any(&self, tier: ModelTier) -> Option<ModelId> {
        self.tiers.tier_override(tier).or_else(|| {
            self.entries
                .iter()
                .find_map(|(provider, _)| self.id_for_tier(provider, tier))
        })
    }

    pub fn model_for_tier(
        &self,
        provider: &str,
        tier: ModelTier,
        policy: &ModelPolicy,
    ) -> Result<Model, ModelError> {
        let (provider, entry) = self
            .get_key_value(provider)
            .ok_or_else(|| ModelError::UnsupportedProvider(provider.to_string()))?;
        let assigned = self
            .id_for_tier(provider, tier)
            .and_then(|id| self.model(&id).ok())
            .filter(|model| model.allowed_by(policy));
        if let Some(model) = assigned {
            return Ok(model);
        }
        entry
            .models()
            .iter()
            .filter(|info| info.tier == Some(tier))
            .find_map(|info| allowed_ids(provider, info, policy).next())
            .ok_or_else(|| ModelError::NoAllowedModel(provider.to_string(), tier))
            .and_then(|id| self.model(&id))
    }

    pub fn display_name(&self, provider: &str) -> Option<Arc<str>> {
        self.get(provider)
            .map(|entry| Arc::clone(&entry.display_name))
    }

    pub async fn prepare(&self, model: Model) -> Result<PreparedProvider, AgentError> {
        let Some(entry) = self.get(&model.id.provider) else {
            return Err(AgentError::Config {
                message: format!("unknown provider '{}'", model.id.provider),
            });
        };
        let info = entry.resolved(&model.id.id);
        let listed_id = model.listed_id.clone();
        let mut prepared = entry.backend.prepare(model, info).await?;
        prepared.model.listed_id = listed_id;
        Ok(prepared)
    }

    /// Models known without any network call.
    pub fn offline_ids(&self, policy: &ModelPolicy) -> Vec<ModelId> {
        self.entries()
            .flat_map(|(provider, entry)| entry.allowed_ids(provider, policy))
            .collect()
    }

    /// Ids that name a model but that no list shows.
    pub fn unlisted_ids(&self, policy: &ModelPolicy) -> Vec<ModelId> {
        let mut ids = Vec::new();
        for (provider, entry) in self.entries() {
            for info in entry.models().iter() {
                ids.extend(allowed_ids(provider, info, policy).filter(|id| *id.id != *info.id));
            }
        }
        ids
    }

    /// Every provider's discovery, each batch delivered as it arrives.
    /// {refresh} asks providers to bypass caches.
    pub async fn fetch_all(
        &self,
        policy: &ModelPolicy,
        refresh: bool,
        mut on_ready: impl FnMut(ModelBatch) + Send,
    ) {
        let discoveries = self
            .entries()
            .filter_map(|(provider, entry)| {
                let discovery = entry.backend.discover(refresh)?;
                let provider = Arc::clone(provider);
                Some(async move { (provider, discovery.await) })
            })
            .collect::<FuturesUnordered<_>>();
        futures::pin_mut!(discoveries);
        while let Some((provider, result)) = discoveries.next().await {
            on_ready(self.apply_discovery(provider, result, policy));
        }
    }

    fn apply_discovery(
        &self,
        provider: Arc<str>,
        result: Result<Vec<ModelInfo>, AgentError>,
        policy: &ModelPolicy,
    ) -> ModelBatch {
        let entry = &self.entries[self.positions[&provider]].1;
        let warnings = match result {
            Ok(models) => {
                *entry.models.write_unpoisoned() = models.into();
                Vec::new()
            }
            Err(error) => {
                warn!(provider = %provider, error = %error, "model discovery failed");
                vec![format!("{}: {error}", entry.display_name)]
            }
        };
        ModelBatch {
            models: entry.allowed_ids(&provider, policy),
            provider: Some(provider),
            warnings,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use test_case::test_case;

    use super::*;

    const FAKE: &str = "fake-registered";
    const STRONG: &str = "strong";
    const STRONG_FIRST: &str = "strong-first";
    const STRONG_SECOND: &str = "strong-second";
    const OVERRIDE_HOLDER: &str = "override-holder";
    const WEAK: &str = "weak-only";
    const DISCOVERED: &str = "discovered";
    const UNLISTED: &str = "discovered-by-its-old-id";
    const CONTEXT_WINDOW: u32 = 42_000;
    const DISCOVERY_FAILURE: &str = "listing failed";
    const REGISTERED_FIRST: &str = "zeta";
    const REGISTERED_SECOND: &str = "alpha";
    const PLAN_FAMILY: &str = "plan";
    const PLAN_MODEL: &str = "plan-large";
    const MILLION: u64 = 1_000_000;
    const LISTED_RATE: f64 = 1.0;
    const FAMILY_RATE: f64 = 2.0;
    const MODEL_RATE: f64 = 3.0;

    struct FakeBackend {
        api_prices: Vec<ApiPrice>,
        discovered: Option<Result<Vec<ModelInfo>, String>>,
        prepared: AtomicBool,
    }

    impl ProviderBackend for FakeBackend {
        fn api_prices(&self) -> &[ApiPrice] {
            &self.api_prices
        }

        fn prepare(
            &self,
            model: Model,
            _info: ModelInfo,
        ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
            self.prepared.store(true, Ordering::SeqCst);
            Box::pin(async move {
                Ok(PreparedProvider {
                    model,
                    provider: crate::provider::unconfigured(),
                })
            })
        }

        fn discover(
            &self,
            _refresh: bool,
        ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
            let result = self.discovered.clone()?;
            Some(Box::pin(async move {
                result.map_err(|message| AgentError::Config { message })
            }))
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

    fn info(id: &str, tier: Option<ModelTier>) -> ModelInfo {
        ModelInfo {
            tier,
            context_window: Some(CONTEXT_WINDOW),
            ..ModelInfo::id_only(id.to_string())
        }
    }

    fn input_rate(input: f64) -> ModelPricing {
        ModelPricing {
            input,
            ..ModelPricing::default()
        }
    }

    fn api_price(id: &str, rate: f64) -> ApiPrice {
        ApiPrice {
            id: id.to_owned(),
            pricing: input_rate(rate),
        }
    }

    /// {MILLION} input tokens cost their rate.
    #[test_case(FAKE, WEAK, Some(LISTED_RATE) ; "own_price_goes_first")]
    #[test_case(FAKE, STRONG_FIRST, None ; "no_price")]
    #[test_case(FAKE, "plan-old", Some(FAMILY_RATE) ; "model_no_longer_listed")]
    #[test_case(FAKE, "plan-large-20260101", Some(MODEL_RATE) ; "longest_id_wins")]
    #[test_case("gone", WEAK, None ; "unknown_provider")]
    fn cost_is_estimated_from_the_listed_or_the_api_price(
        provider: &str,
        model: &str,
        expected: Option<f64>,
    ) {
        let mut provider_spec = registered(FAKE, backend(None));
        for model in &mut provider_spec.models {
            let rate = if model.id == WEAK { LISTED_RATE } else { 0.0 };
            model.pricing = Some(input_rate(rate));
        }
        let registry = ProviderRegistry::new(vec![provider_spec], ModelTiers::default());
        let tokens = TokenTotals {
            input: MILLION,
            ..TokenTotals::default()
        };
        let estimate = registry.cost_estimate(&ModelId::new(provider, model));
        assert_eq!(estimate.map(|estimate| estimate.of(tokens)), expected);
    }

    fn registered(id: &str, backend: Arc<FakeBackend>) -> RegisteredProvider {
        RegisteredProvider {
            id: id.into(),
            display_name: id.into(),
            models: vec![
                info(STRONG_FIRST, Some(ModelTier::Strong)),
                info(STRONG_SECOND, Some(ModelTier::Strong)),
                info(WEAK, Some(ModelTier::Weak)),
            ],
            backend,
            auth: AuthSpec::default(),
            docs: None,
        }
    }

    fn backend(discovered: Option<Result<Vec<ModelInfo>, String>>) -> Arc<FakeBackend> {
        Arc::new(FakeBackend {
            api_prices: vec![
                api_price(PLAN_FAMILY, FAMILY_RATE),
                api_price(PLAN_MODEL, MODEL_RATE),
                api_price(WEAK, FAMILY_RATE),
            ],
            discovered,
            prepared: AtomicBool::new(false),
        })
    }

    fn registry_with(
        id: &str,
        discovered: Option<Result<Vec<ModelInfo>, String>>,
    ) -> (ProviderRegistry, Arc<FakeBackend>) {
        let backend = backend(discovered);
        let registry = ProviderRegistry::new(
            vec![registered(id, Arc::clone(&backend))],
            ModelTiers::default(),
        );
        (registry, backend)
    }

    fn policy(allowed: &[&str]) -> ModelPolicy {
        let allowed: Vec<String> = allowed.iter().map(|pattern| (*pattern).into()).collect();
        ModelPolicy::new(&allowed, &[]).unwrap()
    }

    #[test]
    fn registered_provider_resolves_and_prepares() {
        let (registry, backend) = registry_with(FAKE, None);
        let model = registry.model(&ModelId::new(FAKE, STRONG_FIRST)).unwrap();
        assert_eq!(model.context_window, CONTEXT_WINDOW);
        assert_eq!(model.tier, ModelTier::Strong);

        let prepared = smol::block_on(registry.prepare(model)).unwrap();
        assert!(backend.prepared.load(Ordering::SeqCst));
        assert_eq!(&*prepared.model.id.id, STRONG_FIRST);
    }

    #[test_case("strong-first-20260101", ModelTier::Strong ; "dated_variant_of_the_longer_id")]
    #[test_case("strong-second", ModelTier::Medium ; "exact_id_beats_a_shorter_prefix")]
    #[test_case("strong-other", ModelTier::Weak ; "falls_back_to_the_shorter_prefix")]
    fn longest_descriptor_prefix_describes_a_model(model_id: &str, tier: ModelTier) {
        let discovered = vec![
            info(STRONG, Some(ModelTier::Weak)),
            info(STRONG_FIRST, Some(ModelTier::Strong)),
            info(STRONG_SECOND, Some(ModelTier::Medium)),
        ];
        let (registry, _) = registry_with(FAKE, Some(Ok(discovered)));
        smol::block_on(registry.fetch_all(&ModelPolicy::default(), false, |_| {}));
        let model = registry.model(&ModelId::new(FAKE, model_id)).unwrap();
        assert_eq!((&*model.id.id, model.tier), (model_id, tier));
        assert_eq!(model.context_window, CONTEXT_WINDOW);
    }

    #[test]
    fn unknown_model_of_registered_provider_has_unknown_metadata() {
        let (registry, _) = registry_with(FAKE, None);
        let model = registry.model(&ModelId::new(FAKE, "not-listed")).unwrap();
        assert_eq!(model.context_window, crate::model::UNKNOWN_CONTEXT_WINDOW);
        assert_eq!(model.max_output_tokens, None);
        assert_eq!(model.thinking_support, None);
        assert_eq!(model.vision, None);
    }

    #[test]
    fn first_descriptor_is_tier_default_and_override_wins() {
        let (registry, _) = registry_with(FAKE, None);
        let first = ModelId::new(FAKE, STRONG_FIRST);
        let claimed = ModelId::new(FAKE, OVERRIDE_HOLDER);
        assert_eq!(registry.id_for_tier(FAKE, ModelTier::Strong), Some(first));

        registry
            .tiers()
            .assign(claimed.clone(), ModelTier::Compaction);
        assert_eq!(
            registry.id_for_tier(FAKE, ModelTier::Compaction),
            Some(claimed.clone())
        );
        assert_eq!(
            registry.model(&claimed).unwrap().tier,
            ModelTier::Compaction
        );
    }

    #[test_case(&[], STRONG_FIRST ; "default when allowed")]
    #[test_case(&["fake-registered/strong-second"], STRONG_SECOND ; "next allowed descriptor")]
    fn model_for_tier_respects_policy(allowed: &[&str], expected: &str) {
        let (registry, _) = registry_with(FAKE, None);
        let model = registry
            .model_for_tier(FAKE, ModelTier::Strong, &policy(allowed))
            .unwrap();
        assert_eq!(&*model.id.id, expected);
    }

    #[test]
    fn providers_keep_registration_order() {
        let registry = ProviderRegistry::new(
            vec![
                registered(REGISTERED_FIRST, backend(None)),
                registered(REGISTERED_SECOND, backend(None)),
            ],
            ModelTiers::default(),
        );
        let ids: Vec<_> = registry.listings().map(|listing| listing.id).collect();
        assert_eq!(ids, [REGISTERED_FIRST, REGISTERED_SECOND]);
        assert_eq!(
            registry.id_for_tier_any(ModelTier::Strong),
            Some(ModelId::new(REGISTERED_FIRST, STRONG_FIRST))
        );
        assert!(
            registry
                .model(&ModelId::new(REGISTERED_SECOND, WEAK))
                .is_ok()
        );
    }

    #[test]
    fn report_resolves_known_models_and_keeps_unknown_providers_plain() {
        let (registry, _) = registry_with(FAKE, None);
        let known = ModelSelection::from(&Model::from_id(ModelId::new(FAKE, STRONG_FIRST)));
        assert!(matches!(
            registry.report(known),
            ModelReport::Resolved(resolved) if resolved.model.context_window == CONTEXT_WINDOW
        ));
        let gone = ModelSelection::from(&Model::from_id(ModelId::new(REGISTERED_FIRST, WEAK)));
        assert!(matches!(
            registry.report(gone.clone()),
            ModelReport::Unresolved(selection) if selection == gone
        ));
    }

    #[test]
    fn unregistered_provider_does_not_resolve() {
        let registry = ProviderRegistry::default();
        assert!(matches!(
            registry.model(&ModelId::new(FAKE, WEAK)),
            Err(ModelError::UnsupportedProvider(_))
        ));
        assert!(registry.display_name(FAKE).is_none());
    }

    #[test]
    fn offline_ids_respect_policy() {
        let (registry, _) = registry_with(FAKE, None);
        let allowed = ModelId::new(FAKE, WEAK);
        assert_eq!(
            registry.offline_ids(&policy(&[&allowed.to_string()])),
            vec![allowed]
        );
    }

    #[test]
    fn discovery_replaces_model_list() {
        let (registry, _) = registry_with(FAKE, Some(Ok(vec![info(DISCOVERED, None)])));
        let mut batches = Vec::new();
        smol::block_on(registry.fetch_all(&ModelPolicy::default(), false, |batch| {
            batches.push(batch.models);
        }));
        let discovered = ModelId::new(FAKE, DISCOVERED);
        assert_eq!(batches, vec![vec![discovered.clone()]]);
        assert_eq!(registry.id_for_tier(FAKE, ModelTier::Strong), None);
        assert_eq!(
            registry.model(&discovered).unwrap().context_window,
            CONTEXT_WINDOW
        );
    }

    #[test_case(&[], &[], Some(DISCOVERED) ; "the_listed_id_by_default")]
    #[test_case(&[UNLISTED], &[], Some(UNLISTED) ; "an_unlisted_id_alone_allowed")]
    #[test_case(&[DISCOVERED, UNLISTED], &[], Some(DISCOVERED) ; "one_row_when_both_are_allowed")]
    #[test_case(&[], &[DISCOVERED], None ; "the_listed_id_excluded")]
    #[test_case(&[UNLISTED], &[DISCOVERED], None ; "excluded_by_one_id_and_allowed_by_the_other")]
    #[test_case(&[], &[UNLISTED], Some(DISCOVERED) ; "an_unlisted_id_alone_excluded")]
    #[test_case(&[WEAK], &[], None ; "neither_allowed")]
    fn a_policy_picks_the_id_a_model_is_offered_by(
        allowed: &[&str],
        excluded: &[&str],
        expected: Option<&str>,
    ) {
        let specs = |ids: &[&str]| {
            ids.iter()
                .map(|id| format!("{FAKE}/{id}"))
                .collect::<Vec<_>>()
        };
        let policy = ModelPolicy::new(&specs(allowed), &specs(excluded)).unwrap();
        let model = ModelInfo {
            unlisted_ids: vec![UNLISTED.into()],
            ..info(DISCOVERED, Some(ModelTier::Strong))
        };
        let (registry, _) = registry_with(FAKE, Some(Ok(vec![model])));
        let mut listed = Vec::new();
        smol::block_on(registry.fetch_all(&policy, false, |batch| listed.extend(batch.models)));
        let expected: Vec<_> = expected
            .map(|id| ModelId::new(FAKE, id))
            .into_iter()
            .collect();
        assert_eq!(listed, expected);
        assert_eq!(registry.offline_ids(&policy), expected);
        let for_tier = registry.model_for_tier(FAKE, ModelTier::Strong, &policy);
        assert_eq!(
            for_tier.ok().map(|model| model.id),
            expected.first().cloned()
        );
    }

    #[test]
    fn excluding_a_model_excludes_its_unlisted_ids() {
        let id = |id: &str| ModelId::new(FAKE, id);
        let unlisted = ModelInfo {
            unlisted_ids: vec![UNLISTED.into()],
            ..info(DISCOVERED, Some(ModelTier::Strong))
        };
        let next = info(STRONG_SECOND, Some(ModelTier::Strong));
        let (registry, _) = registry_with(FAKE, Some(Ok(vec![unlisted, next])));
        smol::block_on(registry.fetch_all(&ModelPolicy::default(), false, |_| {}));
        registry.tiers().assign(id(UNLISTED), ModelTier::Strong);
        let excluding = |model: &str| ModelPolicy::new(&[], &[id(model).to_string()]).unwrap();
        let named = registry.model(&id(UNLISTED)).unwrap();
        let prepared = smol::block_on(registry.prepare(named.clone())).unwrap();

        let policy = excluding(DISCOVERED);
        assert!(!named.allowed_by(&policy));
        assert!(!prepared.model.allowed_by(&policy));
        assert!(registry.unlisted_ids(&policy).is_empty());
        let strong = registry.model_for_tier(FAKE, ModelTier::Strong, &policy);
        assert_eq!(strong.unwrap().id, id(STRONG_SECOND));

        let policy = excluding(UNLISTED);
        assert!(!named.allowed_by(&policy));
        let listed = registry.model(&id(DISCOVERED)).unwrap();
        assert!(listed.allowed_by(&policy));
    }

    #[test]
    fn failed_discovery_keeps_curated_list() {
        let (registry, _) = registry_with(FAKE, Some(Err(DISCOVERY_FAILURE.into())));
        let mut warnings = Vec::new();
        smol::block_on(registry.fetch_all(&ModelPolicy::default(), false, |batch| {
            warnings.extend(batch.warnings);
        }));
        assert!(warnings[0].contains(DISCOVERY_FAILURE));
        assert!(registry.id_for_tier(FAKE, ModelTier::Strong).is_some());
    }
}
