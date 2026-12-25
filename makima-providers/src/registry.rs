//! Providers registered by plugins.
//!
//! Resolution reads descriptors held here and never calls into a backend, so
//! it stays cheap enough for the UI thread.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::future::Future;
use std::iter;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use futures::future::{FutureExt, Shared, join_all};
use futures::stream::{FuturesUnordered, StreamExt};
use makima_domain::{LockExt, ModelId, ModelPolicy, ModelSelection, RwLockExt, TokenTotals};
use serde::Deserialize;
use serde_json::Value;
use smol::{Task, Timer};
use tracing::warn;

use crate::error::AgentError;
use crate::login::{AuthSpec, AuthState, AuthStatus, InteractionService};
use crate::model::{
    ApiPrice, Model, ModelDefaults, ModelError, ModelInfo, ModelPricing, ModelReport, ModelTier,
};
use crate::model_tiers::ModelTiers;
use crate::provider::{BoxFuture, FailedCheck, ModelBatch, Provider};

/// Above the 30 s Claude Code allows its own start.
const AUTH_CHECK_TIMEOUT: Duration = Duration::from_secs(60);
const AUTH_CHECK_TIMED_OUT: &str = "auth status check timed out";
const AUTH_CHECK_FAILED: &str = "auth status check failed";
const AUTH_CHECK_PENDING: &str = "auth status check still running";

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

    /// Checks the credentials against {config}, or against the provider's
    /// saved `providers.toml` section when `None`.
    fn auth_status(
        &self,
        config: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>>;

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

type PendingCheck = Shared<Task<AuthStatus>>;

/// What [`ProviderRegistry::search_tier`] found.
#[derive(Debug, PartialEq, Eq)]
pub struct TierSearch {
    pub model: Option<ModelId>,
    /// Why each model that comes before it was passed over.
    pub passed_over: Vec<String>,
}

/// What the last auth check said, and the one running now.
#[derive(Default)]
struct AuthCheck {
    /// `None` until a check lands.
    last: Option<AuthStatus>,
    /// Which checks may still record; [`Entry::accept`] retires older ones.
    generation: u64,
    /// `Some` exactly while a check that may record is running.
    pending: Option<PendingCheck>,
}

impl AuthCheck {
    /// Stops the running check from recording and hands it back, to be
    /// dropped outside the lock.
    fn retire(&mut self) -> Option<PendingCheck> {
        self.generation += 1;
        self.pending.take()
    }
}

pub struct Entry {
    pub display_name: Arc<str>,
    pub auth: AuthSpec,
    backend: Arc<dyn ProviderBackend>,
    docs: Option<ProviderDocs>,
    models: RwLock<Arc<[ModelInfo]>>,
    auth_check: Arc<Mutex<AuthCheck>>,
}

impl Entry {
    /// See [`ProviderBackend::login`].
    pub fn login(
        &self,
        method: String,
        config: Value,
        ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        self.backend.login(method, config, ui)
    }

    /// See [`ProviderBackend::logout`].
    pub fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        self.backend.logout()
    }

    /// Checks a login against {config} without recording the answer: the
    /// login may still be rolled back. [`Self::accept`] records it.
    pub fn auth_status(&self, config: Value) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        self.backend.auth_status(Some(config))
    }

    /// Records the status of a login that is final. A check started before it
    /// may have read the old credentials, so it no longer records.
    pub fn accept(&self, status: &AuthStatus) {
        let superseded = {
            let mut check = self.auth_check.lock_unpoisoned();
            check.last = Some(status.clone());
            check.retire()
        };
        drop(superseded);
    }

    /// The running auth check, or a new one. It runs and records on its own,
    /// so a caller that gives up on it loses nothing.
    fn check(&self, provider: &Arc<str>, timeout: Duration) -> PendingCheck {
        let mut check = self.auth_check.lock_unpoisoned();
        if let Some(pending) = &check.pending {
            return pending.clone();
        }
        let backend = Arc::clone(&self.backend);
        let provider = Arc::clone(provider);
        let recorder = Arc::downgrade(&self.auth_check);
        let generation = check.generation;
        let pending = smol::spawn(async move {
            let expired = async {
                Timer::after(timeout).await;
                Err(AgentError::Config {
                    message: AUTH_CHECK_TIMED_OUT.into(),
                })
            };
            let status = smol::future::or(backend.auth_status(None), expired)
                .await
                .unwrap_or_else(|error| AuthStatus {
                    state: AuthState::Failed,
                    detail: Some(error.to_string()),
                });
            if status.state == AuthState::Failed {
                let reason = status.detail.as_deref().unwrap_or_default();
                warn!(%provider, reason, AUTH_CHECK_FAILED);
            }
            if let Some(recorder) = recorder.upgrade() {
                let finished = {
                    let mut check = recorder.lock_unpoisoned();
                    (check.generation == generation).then(|| {
                        check.last = Some(status.clone());
                        check.pending.take()
                    })
                };
                drop(finished);
            }
            status
        })
        .shared();
        check.pending = Some(pending.clone());
        pending
    }

    fn is_usable(&self) -> bool {
        let check = self.auth_check.lock_unpoisoned();
        check
            .last
            .as_ref()
            .is_some_and(|last| last.state.is_usable())
    }

    fn is_logged_out(&self) -> bool {
        let check = self.auth_check.lock_unpoisoned();
        check
            .last
            .as_ref()
            .is_some_and(|last| last.state == AuthState::Missing)
    }

    /// Whether waiting for a check could make the provider usable.
    fn is_undecided(&self) -> bool {
        let check = self.auth_check.lock_unpoisoned();
        match &check.last {
            Some(last) => !last.state.is_usable() && check.pending.is_some(),
            None => true,
        }
    }

    /// What {status} says about the provider, when its check failed.
    fn failure(&self, status: &AuthStatus) -> Option<String> {
        (status.state == AuthState::Failed).then(|| {
            let reason = status.detail.as_deref().unwrap_or(AUTH_CHECK_FAILED);
            format!("{}: {reason}", self.display_name)
        })
    }

    /// Why the provider may be missing from the list although the user is
    /// logged in: its last check failed, or its first one is still running.
    fn uncertainty(&self) -> Option<String> {
        let check = self.auth_check.lock_unpoisoned();
        match &check.last {
            Some(last) => self.failure(last),
            None => (check.pending.is_some())
                .then(|| format!("{}: {AUTH_CHECK_PENDING}", self.display_name)),
        }
    }

    /// Takes over the discovered models, or keeps the current ones and
    /// returns why.
    fn apply_discovery(
        &self,
        provider: &str,
        discovered: Result<Vec<ModelInfo>, AgentError>,
    ) -> Vec<String> {
        match discovered {
            Ok(models) => {
                *self.models.write_unpoisoned() = models.into();
                Vec::new()
            }
            Err(error) => {
                warn!(%provider, %error, "model discovery failed");
                vec![format!("{}: {error}", self.display_name)]
            }
        }
    }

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
///
/// It alone decides which models are offered: [`Self::listed_models`] is
/// computed on every read, so a consumer keeps no list of its own.
pub struct ProviderRegistry {
    entries: Vec<(Arc<str>, Entry)>,
    positions: HashMap<Arc<str>, usize>,
    tiers: ModelTiers,
    auth_check_timeout: Duration,
}

impl Default for ProviderRegistry {
    fn default() -> Self {
        Self::new(Vec::new(), ModelTiers::default())
    }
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
                    auth_check: Arc::default(),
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
            auth_check_timeout: AUTH_CHECK_TIMEOUT,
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
            Ok(model) => ModelReport::Resolved(Box::new(model.resolve(selection.settings))),
            Err(_) => ModelReport::Unresolved(selection),
        }
    }

    /// User overrides first, then the first descriptor declaring the tier
    /// that no override already gave to another tier.
    pub fn id_for_tier(&self, provider: &str, tier: ModelTier) -> Option<ModelId> {
        self.allowed_id_for_tier(provider, tier, &ModelPolicy::default())
    }

    /// [`Self::id_for_tier`] among the models {policy} allows. Like it, this
    /// ignores auth: it answers for one provider the caller already chose.
    fn allowed_id_for_tier(
        &self,
        provider: &str,
        tier: ModelTier,
        policy: &ModelPolicy,
    ) -> Option<ModelId> {
        let (provider, entry) = self.get_key_value(provider)?;
        let is_free = |id: &ModelId| {
            let claimed = self.tiers.override_tiers(id);
            claimed.iter().all(|claimed| *claimed == tier)
        };
        self.tiers
            .tier_override(tier)
            .filter(|assigned| assigned.provider == *provider && self.allows(assigned, policy))
            .or_else(|| {
                entry
                    .models()
                    .iter()
                    .filter(|info| info.tier == Some(tier))
                    .filter(|info| is_free(&ModelId::new(Arc::clone(provider), info.id.as_str())))
                    .find_map(|info| allowed_ids(provider, info, policy).find(is_free))
            })
    }

    fn allows(&self, id: &ModelId, policy: &ModelPolicy) -> bool {
        self.model(id).is_ok_and(|model| model.allowed_by(policy))
    }

    /// The model for {tier} for an agent on provider {own}: the user's
    /// override unless its provider is logged out, then {own}'s, then the
    /// first usable provider with one {policy} allows. {own} is in use, so its
    /// auth check does not matter. Another provider whose check is running is
    /// waited for until {deadline}, but only when it comes before the model
    /// that is found.
    pub async fn search_tier(
        &self,
        own: &str,
        tier: ModelTier,
        policy: &ModelPolicy,
        deadline: Instant,
    ) -> TierSearch {
        let mut passed_over = Vec::new();
        if let Some(assigned) = self.tiers.tier_override(tier) {
            let problem = self.override_problem(&assigned, own, policy, deadline);
            let Some(problem) = problem.await else {
                return TierSearch {
                    model: Some(assigned),
                    passed_over,
                };
            };
            passed_over.push(format!("{assigned} is assigned to it, but {problem}"));
        }
        if let Some(model) = self.allowed_id_for_tier(own, tier, policy) {
            return TierSearch {
                model: Some(model),
                passed_over,
            };
        }
        for (provider, entry) in self.entries() {
            let Some(model) = self.allowed_id_for_tier(provider, tier, policy) else {
                continue;
            };
            self.settle(provider, entry, deadline).await;
            if entry.is_usable() {
                return TierSearch {
                    model: Some(model),
                    passed_over,
                };
            }
            passed_over.extend(entry.uncertainty());
        }
        TierSearch {
            model: None,
            passed_over,
        }
    }

    /// Why the user's tier assignment to {model} cannot be followed. A check
    /// that failed or is still running is no reason: only a request can tell
    /// then, and it fails with the provider's own error.
    async fn override_problem(
        &self,
        model: &ModelId,
        own: &str,
        policy: &ModelPolicy,
        deadline: Instant,
    ) -> Option<String> {
        let Some((provider, entry)) = self.get_key_value(&model.provider) else {
            return Some("its provider is not registered".into());
        };
        if !self.allows(model, policy) {
            return Some("the model policy excludes it".into());
        }
        if *model.provider == *own {
            return None;
        }
        self.settle(provider, entry, deadline).await;
        (entry.is_logged_out()).then(|| format!("you are not logged in to {}", entry.display_name))
    }

    /// Waits until {deadline} for the check that could make {provider}
    /// usable, and starts the first one.
    async fn settle(&self, provider: &Arc<str>, entry: &Entry, deadline: Instant) {
        if entry.is_undecided() {
            let check = self.check(provider, entry);
            let checked = async { drop(check.await) };
            smol::future::or(checked, async { _ = Timer::at(deadline).await }).await;
        }
    }

    fn tier_id_among(
        &self,
        tier: ModelTier,
        policy: &ModelPolicy,
        eligible: impl Fn(&Entry) -> bool,
    ) -> Option<ModelId> {
        self.tiers
            .tier_override(tier)
            .filter(|id| self.allows(id, policy) && self.get(&id.provider).is_some_and(&eligible))
            .or_else(|| {
                self.entries()
                    .filter(|(_, entry)| eligible(entry))
                    .find_map(|(provider, _)| self.allowed_id_for_tier(provider, tier, policy))
            })
    }

    /// A model for the login screen to start on while no provider is logged
    /// in: a strong, else medium, else weak default, else any descriptor. It
    /// ignores auth, so it must never stand for what the user can pick.
    pub fn startup_placeholder(&self, policy: &ModelPolicy) -> Option<Model> {
        [ModelTier::Strong, ModelTier::Medium, ModelTier::Weak]
            .into_iter()
            .find_map(|tier| self.tier_id_among(tier, policy, |_| true))
            .or_else(|| {
                self.entries().find_map(|(provider, entry)| {
                    entry.allowed_ids(provider, policy).into_iter().next()
                })
            })
            .and_then(|id| self.model(&id).ok())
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

    /// The models the user can pick now: those {policy} allows, of providers
    /// whose last auth check found them usable. A provider not checked yet
    /// has none. Every model list comes from here.
    pub fn listed_models(&self, policy: &ModelPolicy) -> Vec<ModelId> {
        self.entries()
            .filter(|(_, entry)| entry.is_usable())
            .flat_map(|(provider, entry)| entry.allowed_ids(provider, policy))
            .collect()
    }

    /// Ids that name one of [`Self::listed_models`] but that no list shows.
    pub fn unlisted_ids(&self, policy: &ModelPolicy) -> Vec<ModelId> {
        let mut ids = Vec::new();
        for (provider, entry) in self.entries().filter(|(_, entry)| entry.is_usable()) {
            for info in entry.models().iter() {
                ids.extend(allowed_ids(provider, info, policy).filter(|id| *id.id != *info.id));
            }
        }
        ids
    }

    /// The models of {provider} that {policy} allows, whatever its auth check
    /// says. Only for the provider an agent already runs on.
    pub fn models_of(&self, provider: &str, policy: &ModelPolicy) -> Vec<ModelId> {
        self.get_key_value(provider)
            .map(|(provider, entry)| entry.allowed_ids(provider, policy))
            .unwrap_or_default()
    }

    /// Why providers with models {policy} allows may be missing from
    /// [`Self::listed_models`] although the user is logged in to them.
    pub fn uncertain_providers(&self, policy: &ModelPolicy) -> Vec<String> {
        self.entries()
            .filter(|(provider, entry)| !entry.allowed_ids(provider, policy).is_empty())
            .filter_map(|(_, entry)| entry.uncertainty())
            .collect()
    }

    /// Checks every provider's auth, joining the checks already running, and
    /// returns the statuses in registration order. {on_landed} runs as each
    /// lands. Dropping the future stops none of the checks.
    pub fn check_auth<F>(
        &self,
        on_landed: F,
    ) -> impl Future<Output = Vec<(Arc<str>, AuthStatus)>> + Send + use<F>
    where
        F: Fn() + Send + Sync,
    {
        let checks: Vec<_> = self
            .entries()
            .map(|(provider, entry)| (Arc::clone(provider), self.check(provider, entry)))
            .collect();
        async move {
            join_all(checks.into_iter().map(async |(provider, check)| {
                let status = check.await;
                on_landed();
                (provider, status)
            }))
            .await
        }
    }

    /// Waits for the auth checks running now and starts none; `None` when
    /// there are none.
    pub fn pending_checks(&self) -> Option<impl Future<Output = ()> + Send + use<>> {
        let pending: Vec<_> = self
            .entries()
            .filter_map(|(_, entry)| entry.auth_check.lock_unpoisoned().pending.clone())
            .collect();
        (!pending.is_empty()).then(|| join_all(pending).map(drop))
    }

    /// Checks {provider} again after its credentials were put back. A check
    /// that ran meanwhile may have read the ones that are gone.
    pub fn recheck_auth(&self, provider: &str) {
        if let Some((provider, entry)) = self.get_key_value(provider) {
            let superseded = entry.auth_check.lock_unpoisoned().retire();
            drop(superseded);
            drop(self.check(provider, entry));
        }
    }

    fn check(&self, provider: &Arc<str>, entry: &Entry) -> PendingCheck {
        entry.check(provider, self.auth_check_timeout)
    }

    /// Every provider's auth check and discovery, each landing reported as it
    /// arrives, so neither waits for the other. {refresh} asks providers to
    /// bypass caches.
    pub async fn fetch_all(&self, refresh: bool, mut on_ready: impl FnMut(ModelBatch) + Send) {
        let landings = FuturesUnordered::<BoxFuture<'_, ModelBatch>>::new();
        for (provider, entry) in self.entries() {
            let discovery = entry.backend.discover(refresh);
            let answered = discovery.is_none();
            let was_usable = entry.is_usable();
            let check = self.check(provider, entry);
            landings.push(Box::pin(async move {
                let reason = entry.failure(&check.await);
                ModelBatch {
                    provider: Arc::clone(provider),
                    answered,
                    warnings: Vec::new(),
                    failed_check: reason.map(|reason| FailedCheck { reason, was_usable }),
                }
            }));
            if let Some(discovery) = discovery {
                landings.push(Box::pin(async move {
                    ModelBatch {
                        provider: Arc::clone(provider),
                        answered: true,
                        warnings: entry.apply_discovery(provider, discovery.await),
                        failed_check: None,
                    }
                }));
            }
        }
        futures::pin_mut!(landings);
        while let Some(batch) = landings.next().await {
            on_ready(batch);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use test_case::test_case;

    use super::*;
    use crate::test_util::{FakeAuth, unchecked_registry};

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
    const CHECK_FAILURE: &str = "too old";
    const REGISTERED_FIRST: &str = "zeta";
    const REGISTERED_SECOND: &str = "alpha";
    /// Two providers land a check and a discovery each, one check gated.
    const UNGATED_LANDINGS: usize = 3;
    const LOGGED_OUT: &str = "logged-out";
    const NO_WEAK: &str = "no-weak";
    const LOGGED_IN: &str = "logged-in";
    const LAST: &str = "last";
    const GONE: &str = "gone";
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
        auth: FakeAuth,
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
            _config: Option<Value>,
        ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
            self.auth.check()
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
            auth: FakeAuth::new(AuthState::Configured),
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
        smol::block_on(registry.fetch_all(false, |_| {}));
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
            search(&registry, GONE, ModelTier::Strong, &ModelPolicy::default()),
            TierSearch {
                model: Some(ModelId::new(REGISTERED_FIRST, STRONG_FIRST)),
                passed_over: Vec::new(),
            }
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

    /// The provider of each listed model.
    fn listed(registry: &ProviderRegistry) -> Vec<String> {
        registry
            .listed_models(&ModelPolicy::default())
            .iter()
            .map(|id| id.provider.to_string())
            .collect()
    }

    fn one_model() -> Vec<ModelInfo> {
        vec![info(WEAK, Some(ModelTier::Weak))]
    }

    /// {FAKE} with one model and {auth}, not yet checked.
    fn unchecked(auth: &FakeAuth) -> ProviderRegistry {
        unchecked_registry(
            vec![(FAKE, auth.clone(), one_model())],
            ModelTiers::default(),
        )
    }

    #[test_case(Some(AuthState::Saved), true ; "saved")]
    #[test_case(Some(AuthState::Env), true ; "env")]
    #[test_case(Some(AuthState::Configured), true ; "configured")]
    #[test_case(Some(AuthState::Missing), false ; "missing")]
    #[test_case(Some(AuthState::Failed), false ; "failed")]
    #[test_case(None, false ; "unchecked")]
    fn listed_models_follow_auth_state(checked: Option<AuthState>, expected: bool) {
        let registry = unchecked(&FakeAuth::new(checked.unwrap_or(AuthState::Configured)));
        if checked.is_some() {
            smol::block_on(registry.check_auth(|| {}));
        }
        assert_eq!(!listed(&registry).is_empty(), expected);
    }

    #[test]
    fn listed_models_respect_policy() {
        let (registry, _) = registry_with(FAKE, None);
        smol::block_on(registry.check_auth(|| {}));
        let allowed = ModelId::new(FAKE, WEAK);
        assert_eq!(
            registry.listed_models(&policy(&[&allowed.to_string()])),
            vec![allowed]
        );
    }

    #[test]
    fn auth_change_updates_the_listing() {
        let auth = FakeAuth::new(AuthState::Missing);
        let registry = unchecked(&auth);
        for (state, expected) in [
            (AuthState::Missing, vec![]),
            (AuthState::Saved, vec![FAKE]),
            (AuthState::Missing, vec![]),
        ] {
            auth.set(state);
            smol::block_on(registry.fetch_all(false, |_| {}));
            assert_eq!(listed(&registry), expected);
        }
    }

    #[test]
    fn slow_check_does_not_hold_back_discovery() {
        let discovered = || Some(Ok(vec![info(DISCOVERED, None)]));
        let (slow, quick) = (backend(discovered()), backend(discovered()));
        let auth = slow.auth.clone();
        auth.hold();
        let registry = ProviderRegistry::new(
            vec![
                registered(REGISTERED_FIRST, slow),
                registered(REGISTERED_SECOND, quick),
            ],
            ModelTiers::default(),
        );
        let mut answered = Vec::new();
        let mut landed = 0;
        smol::block_on(registry.fetch_all(false, |batch| {
            landed += 1;
            if batch.answered {
                answered.push(batch.provider.to_string());
            }
            if landed == UNGATED_LANDINGS {
                assert_eq!(listed(&registry), [REGISTERED_SECOND]);
                auth.release();
            }
        }));
        answered.sort();
        assert_eq!(answered, [REGISTERED_SECOND, REGISTERED_FIRST]);
        assert_eq!(listed(&registry), [REGISTERED_FIRST, REGISTERED_SECOND]);
    }

    #[test]
    fn callers_join_the_pending_check() {
        let auth = FakeAuth::new(AuthState::Configured);
        auth.hold();
        let registry = unchecked(&auth);
        let rounds = (registry.check_auth(|| {}), registry.check_auth(|| {}));
        assert!(registry.pending_checks().is_some());
        auth.release();
        let (first, second) = smol::block_on(futures::future::join(rounds.0, rounds.1));
        assert_eq!(first[0].1.state, second[0].1.state);
        assert_eq!(auth.checks(), 1);
        assert!(registry.pending_checks().is_none());
        smol::block_on(registry.check_auth(|| {}));
        assert_eq!(auth.checks(), 2);
    }

    #[test]
    fn check_records_without_a_caller() {
        let auth = FakeAuth::new(AuthState::Configured);
        auth.hold();
        let registry = unchecked(&auth);
        drop(registry.check_auth(|| {}));
        auth.release();
        while listed(&registry).is_empty() {
            std::thread::yield_now();
        }
        auth.set(AuthState::Missing);
        smol::block_on(registry.check_auth(|| {}));
        assert_eq!(auth.checks(), 2);
        assert!(listed(&registry).is_empty());
    }

    #[test]
    fn a_failed_check_says_why_and_whether_the_provider_was_usable() {
        let auth = FakeAuth::new(AuthState::Configured);
        let registry = unchecked(&auth);
        let failures = || {
            let mut failures = Vec::new();
            smol::block_on(registry.fetch_all(false, |batch| {
                failures.extend(
                    batch
                        .failed_check
                        .map(|failed| (failed.reason, failed.was_usable)),
                );
            }));
            failures
        };
        assert_eq!(failures(), []);
        auth.fail(CHECK_FAILURE);
        let reason = format!("{FAKE}: {CHECK_FAILURE}");
        assert_eq!(failures(), [(reason.clone(), true)]);
        assert_eq!(failures(), [(reason, false)]);
        auth.set(AuthState::Missing);
        assert_eq!(failures(), []);
    }

    #[test]
    fn uncertain_providers_failed_or_are_still_checked() {
        let auth = FakeAuth::new(AuthState::Configured);
        let registry = unchecked(&auth);
        let uncertain = || registry.uncertain_providers(&ModelPolicy::default());
        assert!(uncertain().is_empty());
        auth.hold();
        let check = registry.check_auth(|| {});
        assert_eq!(uncertain(), [format!("{FAKE}: {AUTH_CHECK_PENDING}")]);
        auth.release();
        smol::block_on(check);
        assert!(uncertain().is_empty());

        auth.fail(CHECK_FAILURE);
        smol::block_on(registry.check_auth(|| {}));
        assert_eq!(uncertain(), [format!("{FAKE}: {CHECK_FAILURE}")]);
        let elsewhere = policy(&["elsewhere/*"]);
        assert!(registry.uncertain_providers(&elsewhere).is_empty());
        auth.set(AuthState::Missing);
        smol::block_on(registry.check_auth(|| {}));
        assert!(uncertain().is_empty());
    }

    #[test]
    fn hung_check_becomes_failed() {
        let auth = FakeAuth::new(AuthState::Configured);
        auth.hold();
        let mut registry = unchecked(&auth);
        registry.auth_check_timeout = Duration::ZERO;
        let statuses = smol::block_on(registry.check_auth(|| {}));
        assert_eq!(statuses[0].1.state, AuthState::Failed);
        assert_eq!(statuses[0].1.detail.as_deref(), Some(AUTH_CHECK_TIMED_OUT));

        auth.release();
        registry.auth_check_timeout = AUTH_CHECK_TIMEOUT;
        smol::block_on(registry.check_auth(|| {}));
        assert_eq!(auth.checks(), 2);
        assert_eq!(listed(&registry), [FAKE]);
    }

    fn search(
        registry: &ProviderRegistry,
        own: &str,
        tier: ModelTier,
        policy: &ModelPolicy,
    ) -> TierSearch {
        let deadline = Instant::now() + AUTH_CHECK_TIMEOUT;
        smol::block_on(registry.search_tier(own, tier, policy, deadline))
    }

    #[test_case(&[], &[], LOGGED_IN, &[] ; "first_provider_is_logged_out")]
    #[test_case(&[(ModelTier::Weak, LOGGED_OUT)], &[], LOGGED_IN, &["you are not logged in to logged-out"] ; "override_on_a_logged_out_provider")]
    #[test_case(&[(ModelTier::Weak, GONE)], &[], LOGGED_IN, &["its provider is not registered"] ; "override_on_an_unknown_provider")]
    #[test_case(&[(ModelTier::Weak, LAST)], &[], LAST, &[] ; "override_on_a_usable_provider")]
    #[test_case(&[], &[LAST], LAST, &[] ; "policy_rules_out_the_first_usable")]
    #[test_case(&[(ModelTier::Weak, LOGGED_IN)], &[LAST], LAST, &["the model policy excludes it"] ; "policy_rules_out_the_override")]
    #[test_case(&[(ModelTier::Strong, LOGGED_IN)], &[], LAST, &[] ; "only_weak_model_assigned_to_strong")]
    fn tier_search_skips_logged_out_providers(
        assigned: &[(ModelTier, &str)],
        allowed: &[&str],
        expected: &str,
        problems: &[&str],
    ) {
        let usable = FakeAuth::new(AuthState::Configured);
        let registry = unchecked_registry(
            vec![
                (LOGGED_OUT, FakeAuth::new(AuthState::Missing), one_model()),
                (
                    NO_WEAK,
                    usable.clone(),
                    vec![info(STRONG, Some(ModelTier::Strong))],
                ),
                (LOGGED_IN, usable.clone(), one_model()),
                (LAST, usable, one_model()),
            ],
            ModelTiers::default(),
        );
        for (tier, provider) in assigned {
            registry
                .tiers()
                .assign(ModelId::new(*provider, WEAK), *tier);
        }
        let allowed: Vec<_> = allowed.iter().map(|id| format!("{id}/*")).collect();
        let allowed: Vec<_> = allowed.iter().map(String::as_str).collect();
        let found = search(&registry, NO_WEAK, ModelTier::Weak, &policy(&allowed));
        assert_eq!(found.model, Some(ModelId::new(expected, WEAK)));
        assert_eq!(found.passed_over.len(), problems.len());
        for (reason, problem) in found.passed_over.iter().zip(problems) {
            assert!(reason.ends_with(problem), "{reason}");
        }
    }

    /// The agent runs on {LAST}, which has a weak model of its own and needs
    /// no check, because it is in use.
    #[test_case(None, LAST, None ; "own_provider_before_the_first_usable")]
    #[test_case(Some(LAST), LAST, None ; "assigned_on_the_own_provider")]
    #[test_case(Some(LOGGED_IN), LOGGED_IN, None ; "assigned_on_another_provider")]
    #[test_case(Some(LOGGED_OUT), LAST, Some("you are not logged in to logged-out") ; "assigned_on_a_logged_out_provider")]
    fn an_assigned_tier_comes_before_the_agents_own_provider(
        assigned: Option<&str>,
        expected: &str,
        problem: Option<&str>,
    ) {
        let own = FakeAuth::new(AuthState::Missing);
        let registry = unchecked_registry(
            vec![
                (LOGGED_OUT, FakeAuth::new(AuthState::Missing), one_model()),
                (LOGGED_IN, FakeAuth::new(AuthState::Configured), one_model()),
                (LAST, own.clone(), one_model()),
            ],
            ModelTiers::default(),
        );
        if let Some(provider) = assigned {
            let model = ModelId::new(provider, WEAK);
            registry.tiers().assign(model, ModelTier::Weak);
        }
        let policy = ModelPolicy::default();
        let found = search(&registry, LAST, ModelTier::Weak, &policy);
        assert_eq!(found.model, Some(ModelId::new(expected, WEAK)));
        assert_eq!(found.passed_over.len(), usize::from(problem.is_some()));
        if let Some(problem) = problem {
            assert!(
                found.passed_over[0].ends_with(problem),
                "{:?}",
                found.passed_over
            );
        }
        assert_eq!(own.checks(), 0);
    }

    /// {first}'s provider comes before {LAST}, which is logged in and checked.
    /// Both have a weak model, and {assigned} gives {first}'s the tier.
    fn two_weak_providers(first: &FakeAuth, assigned: bool) -> ProviderRegistry {
        let registry = unchecked_registry(
            vec![
                (FAKE, first.clone(), one_model()),
                (LAST, FakeAuth::new(AuthState::Configured), one_model()),
            ],
            ModelTiers::default(),
        );
        if assigned {
            let model = ModelId::new(FAKE, WEAK);
            registry.tiers().assign(model, ModelTier::Weak);
        }
        drop(registry.check_auth(|| {}));
        while !listed(&registry).contains(&LAST.to_owned()) {
            std::thread::yield_now();
        }
        registry
    }

    #[test_case(true ; "assigned_by_the_user")]
    #[test_case(false ; "first_in_order")]
    fn tier_search_waits_for_a_running_check(assigned: bool) {
        let auth = FakeAuth::new(AuthState::Configured);
        auth.hold();
        let registry = two_weak_providers(&auth, assigned);
        let policy = ModelPolicy::default();
        let deadline = Instant::now() + AUTH_CHECK_TIMEOUT;
        let mut search =
            Box::pin(registry.search_tier(NO_WEAK, ModelTier::Weak, &policy, deadline));
        assert!(search.as_mut().now_or_never().is_none());
        auth.release();
        assert_eq!(
            smol::block_on(search),
            TierSearch {
                model: Some(ModelId::new(FAKE, WEAK)),
                passed_over: Vec::new(),
            }
        );
    }

    #[test_case(Some(CHECK_FAILURE), CHECK_FAILURE ; "failed")]
    #[test_case(None, AUTH_CHECK_PENDING ; "past_the_deadline")]
    fn an_undecided_provider_keeps_its_tier_and_is_never_passed_over_silently(
        failure: Option<&str>,
        reason: &str,
    ) {
        let auth = FakeAuth::new(AuthState::Configured);
        match failure {
            Some(failure) => auth.fail(failure),
            None => auth.hold(),
        }
        let policy = ModelPolicy::default();
        let search = |assigned| {
            let registry = two_weak_providers(&auth, assigned);
            let bound = failure.map_or(Duration::ZERO, |_| AUTH_CHECK_TIMEOUT);
            let deadline = Instant::now() + bound;
            smol::block_on(registry.search_tier(NO_WEAK, ModelTier::Weak, &policy, deadline))
        };
        assert_eq!(
            search(true),
            TierSearch {
                model: Some(ModelId::new(FAKE, WEAK)),
                passed_over: Vec::new(),
            }
        );
        assert_eq!(
            search(false),
            TierSearch {
                model: Some(ModelId::new(LAST, WEAK)),
                passed_over: vec![format!("{FAKE}: {reason}")],
            }
        );
    }

    #[test_case(&[], STRONG_FIRST ; "strong_default")]
    #[test_case(&["fake-registered/weak-only"], WEAK ; "weaker_tier_when_only_it_is_allowed")]
    fn startup_placeholder_ignores_auth(allowed: &[&str], expected: &str) {
        let (registry, backend) = registry_with(FAKE, None);
        backend.auth.set(AuthState::Missing);
        smol::block_on(registry.check_auth(|| {}));
        assert!(listed(&registry).is_empty());
        let placeholder = registry.startup_placeholder(&policy(allowed)).unwrap();
        assert_eq!(placeholder.id, ModelId::new(FAKE, expected));
    }

    #[test]
    fn startup_placeholder_falls_back_to_a_model_without_a_tier() {
        let registry = unchecked_registry(
            vec![(
                FAKE,
                FakeAuth::new(AuthState::Missing),
                vec![info(DISCOVERED, None)],
            )],
            ModelTiers::default(),
        );
        let placeholder = registry.startup_placeholder(&ModelPolicy::default());
        assert_eq!(placeholder.unwrap().id, ModelId::new(FAKE, DISCOVERED));
    }

    #[test]
    fn discovery_replaces_model_list() {
        let (registry, _) = registry_with(FAKE, Some(Ok(vec![info(DISCOVERED, None)])));
        smol::block_on(registry.fetch_all(false, |_| {}));
        let discovered = ModelId::new(FAKE, DISCOVERED);
        assert_eq!(
            registry.listed_models(&ModelPolicy::default()),
            vec![discovered.clone()]
        );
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
        smol::block_on(registry.fetch_all(false, |_| {}));
        let expected: Vec<_> = expected
            .map(|id| ModelId::new(FAKE, id))
            .into_iter()
            .collect();
        assert_eq!(registry.listed_models(&policy), expected);
        let expected = expected.first().cloned();
        let for_tier = registry.model_for_tier(FAKE, ModelTier::Strong, &policy);
        assert_eq!(for_tier.ok().map(|model| model.id), expected);
        for own in [FAKE, GONE] {
            let found = search(&registry, own, ModelTier::Strong, &policy);
            assert_eq!(found.model, expected);
        }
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
        smol::block_on(registry.fetch_all(false, |_| {}));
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
        let found = search(&registry, FAKE, ModelTier::Strong, &policy);
        assert_eq!(found.model, Some(id(STRONG_SECOND)));
        assert!(found.passed_over[0].ends_with("the model policy excludes it"));

        let policy = excluding(UNLISTED);
        assert!(!named.allowed_by(&policy));
        let listed = registry.model(&id(DISCOVERED)).unwrap();
        assert!(listed.allowed_by(&policy));
    }

    #[test_case(AuthState::Saved, true ; "logged_in")]
    #[test_case(AuthState::Missing, false ; "logged_out")]
    fn unlisted_ids_follow_the_login(state: AuthState, expected: bool) {
        let model = ModelInfo {
            unlisted_ids: vec![UNLISTED.into()],
            ..info(DISCOVERED, None)
        };
        let auth = FakeAuth::new(state);
        let registry = unchecked_registry(vec![(FAKE, auth, vec![model])], ModelTiers::default());
        smol::block_on(registry.check_auth(|| {}));
        let unlisted = registry.unlisted_ids(&ModelPolicy::default());
        assert_eq!(!unlisted.is_empty(), expected);
    }

    #[test]
    fn failed_discovery_keeps_curated_list() {
        let (registry, _) = registry_with(FAKE, Some(Err(DISCOVERY_FAILURE.into())));
        let mut warnings = Vec::new();
        smol::block_on(registry.fetch_all(false, |batch| warnings.extend(batch.warnings)));
        assert!(warnings[0].contains(DISCOVERY_FAILURE));
        assert!(registry.id_for_tier(FAKE, ModelTier::Strong).is_some());
    }
}
