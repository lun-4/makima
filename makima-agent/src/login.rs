//! The login flow every frontend drives, and auth status and logout for
//! registered providers. Frontends only implement `InteractionService`.

use std::path::Path;
use std::sync::Arc;

use makima_config::providers::ProvidersConfig;
use makima_domain::ModelPolicy;
use makima_providers::login::{
    AuthStatus, ChoiceOption, ConfigField, InteractionRequest, InteractionService,
};
use makima_providers::registry::{Entry, ProviderRegistry};
use makima_providers::{AgentError, ModelId, ModelTier};
use makima_storage::StateDir;
use makima_storage::auth::{delete_credentials, load_credentials, save_credentials};
use makima_storage::defaults::{DefaultsStore, is_transient};
use serde_json::Value;
use tracing::warn;

const PROVIDER_PROMPT: &str = "Provider";
const METHOD_PROMPT: &str = "Login method";
const NO_METHODS_ERR: &str = "has no login methods";
const NO_CREDENTIALS_ERR: &str = "reports no credentials after login";

pub struct ProviderStatus {
    pub id: Arc<str>,
    pub display_name: Arc<str>,
    pub section: Option<String>,
    pub status: AuthStatus,
    /// False for a provider that only adds others, which has no status of
    /// its own worth listing.
    pub offers_models: bool,
}

pub struct LoginRequest {
    /// A provider id or alias; `None` asks the user.
    pub provider: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct LoginOutcome {
    pub provider: Arc<str>,
    pub display_name: Arc<str>,
    pub model: Option<ModelId>,
}

fn config_error(message: impl Into<String>) -> AgentError {
    AgentError::Config {
        message: message.into(),
    }
}

/// Selects a provider, asks its config fields and login method, and logs in.
/// Config is saved and the default model chosen only after the provider
/// reports credentials; a failed login also restores the credentials file.
pub async fn drive_login(
    registry: &ProviderRegistry,
    ui: Arc<dyn InteractionService>,
    storage: &StateDir,
    providers_file: &Path,
    policy: &ModelPolicy,
    request: LoginRequest,
) -> Result<LoginOutcome, AgentError> {
    let name = match request.provider {
        Some(name) => name,
        None => {
            let options = provider_options(registry).await;
            ui.interact(InteractionRequest::Choice {
                prompt: PROVIDER_PROMPT.into(),
                options,
            })
            .await?
        }
    };
    let Some((id, entry, preset)) = registry.login_target(&name) else {
        return Err(config_error(format!("unknown provider '{name}'")));
    };
    let current = ProvidersConfig::try_load_from(providers_file)
        .map_err(config_error)?
        .get(id)
        .cloned()
        .unwrap_or_default();
    let answers = ask_config(&*ui, &entry.auth.config, &serde_json::to_value(&current)?).await?;
    let pending = current.with_answers(&answers);
    let method = match (preset, entry.auth.methods.as_slice()) {
        (Some(method), _) => method.to_owned(),
        (None, []) => {
            return Err(config_error(format!(
                "{} {NO_METHODS_ERR}",
                entry.display_name
            )));
        }
        (None, [only]) => only.id.clone(),
        (None, methods) => {
            let options = methods
                .iter()
                .map(|method| ChoiceOption {
                    id: method.id.clone(),
                    label: method.label.clone(),
                    ..ChoiceOption::default()
                })
                .collect();
            ui.interact(InteractionRequest::Choice {
                prompt: METHOD_PROMPT.into(),
                options,
            })
            .await?
        }
    };

    let config = serde_json::to_value(&pending)?;
    let mut rollback = CredentialRollback::new(registry, storage, id);
    let (model, status) = checked_login(entry, method, config, ui).await?;
    if !answers.is_empty() {
        let mut providers = ProvidersConfig::try_load_from(providers_file).map_err(config_error)?;
        providers.upsert(id.to_string(), pending);
        providers.save_to(providers_file)?;
    }
    let model = match model {
        Some(model) => Some(ModelId::new(Arc::clone(id), model)),
        None => [ModelTier::Strong, ModelTier::Medium]
            .into_iter()
            .find_map(|tier| registry.model_for_tier(id, tier, policy).ok())
            .map(ModelId::from),
    }
    .filter(|model| policy.allows(model));
    if let Some(model) = &model {
        let (saving, saved) = (storage.clone(), model.clone());
        match smol::unblock(move || DefaultsStore::shared(&saving).save(Some(&saved), None)).await {
            Ok(()) => {}
            Err(error) if is_transient(&error) => {}
            Err(error) => {
                warn!(provider = %id, %model, error = %error, "login default model not saved")
            }
        }
    }
    rollback.disarm();
    entry.accept(&status);
    Ok(LoginOutcome {
        provider: Arc::clone(id),
        display_name: Arc::clone(&entry.display_name),
        model,
    })
}

async fn provider_options(registry: &ProviderRegistry) -> Vec<ChoiceOption> {
    let aliases = registry
        .entries()
        .flat_map(|(_, entry)| &entry.auth.aliases)
        .map(|alias| ChoiceOption {
            id: alias.id.clone(),
            label: alias.label.clone(),
            ..ChoiceOption::default()
        });
    auth_status(registry)
        .await
        .into_iter()
        .map(|provider| ChoiceOption {
            id: provider.id.to_string(),
            label: provider.display_name.to_string(),
            detail: provider.status.state.label().map(str::to_owned),
            section: provider.section,
        })
        .chain(aliases)
        .collect()
}

/// Answers that differ from {current}. An empty answer keeps the current
/// value; a required field without one asks again.
async fn ask_config(
    ui: &dyn InteractionService,
    fields: &[ConfigField],
    current: &Value,
) -> Result<Vec<(String, String)>, AgentError> {
    let mut answers = Vec::new();
    for field in fields {
        let current = current.get(&field.key).and_then(Value::as_str);
        loop {
            let request = if field.choices.is_empty() {
                InteractionRequest::Input {
                    prompt: field.prompt.clone(),
                    secret: field.secret,
                    default: current.map(str::to_owned).or_else(|| field.default.clone()),
                }
            } else {
                InteractionRequest::Choice {
                    prompt: field.prompt.clone(),
                    options: field.choices.clone(),
                }
            };
            let answer = ui.interact(request).await?;
            if answer.is_empty() && !field.optional && current.is_none() {
                continue;
            }
            if !answer.is_empty() && current != Some(answer.as_str()) {
                answers.push((field.key.clone(), answer));
            }
            break;
        }
    }
    Ok(answers)
}

/// Logs in and returns the model to default to and the status verified
/// against {config}, which is not saved yet.
async fn checked_login(
    entry: &Entry,
    method: String,
    config: Value,
    ui: Arc<dyn InteractionService>,
) -> Result<(Option<String>, AuthStatus), AgentError> {
    let model = entry.login(method, config.clone(), ui).await?;
    let status = entry.auth_status(config).await?;
    if !status.state.is_usable() {
        return Err(config_error(format!(
            "{} {NO_CREDENTIALS_ERR}",
            entry.display_name
        )));
    }
    Ok((model, status))
}

struct CredentialRollback<'a> {
    registry: &'a ProviderRegistry,
    storage: &'a StateDir,
    id: &'a str,
    snapshot: Option<Option<Value>>,
}

impl<'a> CredentialRollback<'a> {
    fn new(registry: &'a ProviderRegistry, storage: &'a StateDir, id: &'a str) -> Self {
        Self {
            registry,
            storage,
            id,
            snapshot: Some(load_credentials(storage, id)),
        }
    }

    fn disarm(&mut self) {
        self.snapshot = None;
    }
}

impl Drop for CredentialRollback<'_> {
    fn drop(&mut self) {
        if let Some(snapshot) = self.snapshot.take() {
            restore(self.storage, self.id, snapshot);
            self.registry.recheck_auth(self.id);
        }
    }
}

fn restore(storage: &StateDir, id: &str, snapshot: Option<Value>) {
    let restored = match snapshot {
        Some(value) => save_credentials(storage, id, &value),
        None => delete_credentials(storage, id).map(drop),
    };
    if let Err(error) = restored {
        warn!(provider = id, %error, "credentials not restored after failed login");
    }
}

/// Every registered provider's status, in registration order with sectioned
/// providers last. A failing check is reported as `Failed` and the listing
/// continues.
pub async fn auth_status(registry: &ProviderRegistry) -> Vec<ProviderStatus> {
    let checked = registry.check_auth(|| {}).await;
    let mut statuses: Vec<_> = registry
        .entries()
        .zip(checked)
        .map(|((id, entry), (_, status))| ProviderStatus {
            id: Arc::clone(id),
            display_name: Arc::clone(&entry.display_name),
            section: entry.auth.section.clone(),
            status,
            offers_models: entry.offers_models(),
        })
        .collect();
    statuses.sort_by_key(|status| status.section.is_some());
    statuses
}

/// Logs out of a registered provider or alias and removes its
/// `providers.toml` section. `None` for a name the registry does not know.
pub async fn logout(
    registry: &ProviderRegistry,
    storage: &StateDir,
    providers_file: &Path,
    provider: &str,
) -> Result<Option<Arc<str>>, AgentError> {
    let Some((id, entry, _)) = registry.login_target(provider) else {
        return Ok(None);
    };
    match entry.logout() {
        Some(logout) => logout.await?,
        None => {
            delete_credentials(storage, id).map_err(|error| config_error(error.to_string()))?;
        }
    }
    let mut providers = ProvidersConfig::try_load_from(providers_file).map_err(config_error)?;
    if providers.remove(id) {
        providers.save_to(providers_file)?;
    }
    Ok(Some(Arc::clone(&entry.display_name)))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use makima_config::locations::PROVIDERS_FILE;
    use makima_config::providers::ProviderDef;
    use makima_storage::model::read_model;
    use makima_storage::store::install;
    use serde_json::json;
    use tempfile::TempDir;
    use test_case::test_case;

    use makima_providers::login::{AuthMethod, AuthSpec, AuthState, LoginAlias};
    use makima_providers::provider::BoxFuture;
    use makima_providers::{
        Model, ModelInfo, ModelTiers, PreparedProvider, ProviderBackend, RegisteredProvider,
    };

    use super::*;
    use crate::test_util::{ForbidStoreCalls, GateStore};

    const PROVIDER: &str = "fake-login";
    const FAILING: &str = "a-failing";
    const DISPLAY_NAME: &str = "Fake Login";
    const ALIAS: &str = "fake-device";
    const ALIAS_LABEL: &str = "Fake (device)";
    const KEY_METHOD: &str = "api_key";
    const DEVICE_METHOD: &str = "device";
    const BASE_URL_KEY: &str = "base_url";
    const BASE_URL_PROMPT: &str = "Host URL";
    const DEFAULT_URL: &str = "http://localhost:8080";
    const ANSWERED_URL: &str = "http://example.test";
    const KEY_PROMPT: &str = "API key";
    const KEY: &str = "sk-new";
    const OLD_KEY: &str = "sk-old";
    const STRONG_MODEL: &str = "strong-1";
    const CHOSEN_MODEL: &str = "chosen-1";
    const UNKNOWN: &str = "unknown-provider";
    const STATUS_ERR: &str = "status exploded";
    const LOGIN_ERR: &str = "login exploded";
    const SECTION: &str = "More providers";

    #[derive(Default)]
    struct ScriptedInteraction {
        answers: Mutex<VecDeque<String>>,
        asked: Mutex<Vec<InteractionRequest>>,
    }

    impl ScriptedInteraction {
        fn new(answers: &[&str]) -> Arc<Self> {
            Arc::new(Self {
                answers: Mutex::new(answers.iter().map(|a| (*a).to_owned()).collect()),
                asked: Mutex::default(),
            })
        }

        fn asked(&self) -> Vec<InteractionRequest> {
            self.asked.lock().unwrap().clone()
        }
    }

    /// Runs out of answers the way a user backs out.
    impl InteractionService for ScriptedInteraction {
        fn interact(
            &self,
            request: InteractionRequest,
        ) -> BoxFuture<'_, Result<String, AgentError>> {
            self.asked.lock().unwrap().push(request);
            let answer = self.answers.lock().unwrap().pop_front();
            Box::pin(async move { answer.ok_or(AgentError::Cancelled) })
        }
    }

    #[derive(Clone, Copy)]
    enum Status {
        CredentialsFile,
        Missing,
        Fails,
    }

    struct FakeAuthBackend {
        storage: StateDir,
        status: Status,
        login_fails: bool,
        pending_after_write: bool,
        model: Option<&'static str>,
        method: Arc<Mutex<Option<String>>>,
        /// Taken by the first check, which answers once it disconnects.
        held_check: Arc<Mutex<Option<flume::Receiver<()>>>>,
    }

    impl FakeAuthBackend {
        fn new(storage: &StateDir, status: Status) -> Self {
            Self {
                storage: storage.clone(),
                status,
                login_fails: false,
                pending_after_write: false,
                model: None,
                method: Arc::default(),
                held_check: Arc::default(),
            }
        }
    }

    impl ProviderBackend for FakeAuthBackend {
        fn prepare(
            &self,
            _model: Model,
            _info: ModelInfo,
        ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
            Box::pin(async { Err(config_error("not used")) })
        }

        fn discover(
            &self,
            _refresh: bool,
        ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
            None
        }

        /// Writes the key it is given before failing, so a restore is visible.
        fn login(
            &self,
            method: String,
            _config: Value,
            ui: Arc<dyn InteractionService>,
        ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
            *self.method.lock().unwrap() = Some(method);
            let (storage, fails, pending_after_write, model) = (
                self.storage.clone(),
                self.login_fails,
                self.pending_after_write,
                self.model,
            );
            Box::pin(async move {
                let key = ui
                    .interact(InteractionRequest::Input {
                        prompt: KEY_PROMPT.into(),
                        secret: true,
                        default: None,
                    })
                    .await?;
                save_credentials(&storage, PROVIDER, &json!({ "api_key": key })).unwrap();
                if pending_after_write {
                    std::future::pending::<()>().await;
                }
                match fails {
                    true => Err(config_error(LOGIN_ERR)),
                    false => Ok(model.map(str::to_owned)),
                }
            })
        }

        fn auth_status(
            &self,
            _config: Option<Value>,
        ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
            let state = match self.status {
                Status::CredentialsFile if load_credentials(&self.storage, PROVIDER).is_some() => {
                    AuthState::Saved
                }
                Status::CredentialsFile | Status::Missing => AuthState::Missing,
                Status::Fails => return Box::pin(async { Err(config_error(STATUS_ERR)) }),
            };
            let held = self.held_check.lock().unwrap().take();
            Box::pin(async move {
                if let Some(released) = held {
                    let _ = released.recv_async().await;
                }
                Ok(AuthStatus {
                    state,
                    detail: None,
                })
            })
        }

        fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
            None
        }
    }

    struct Fixture {
        _dir: TempDir,
        storage: StateDir,
        providers_file: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = TempDir::new().unwrap();
            let storage = StateDir::from_path(dir.path().to_path_buf());
            let providers_file = dir.path().join(PROVIDERS_FILE);
            Self {
                _dir: dir,
                storage,
                providers_file,
            }
        }

        fn registry(&self, backend: FakeAuthBackend, methods: &[&str]) -> ProviderRegistry {
            ProviderRegistry::new(
                vec![registered(PROVIDER, backend, methods)],
                ModelTiers::default(),
            )
        }

        fn login(
            &self,
            registry: &ProviderRegistry,
            ui: Arc<ScriptedInteraction>,
            provider: Option<&str>,
        ) -> Result<LoginOutcome, AgentError> {
            smol::block_on(drive_login(
                registry,
                ui,
                &self.storage,
                &self.providers_file,
                &ModelPolicy::default(),
                LoginRequest {
                    provider: provider.map(str::to_owned),
                },
            ))
        }

        fn saved_key(&self) -> Option<Value> {
            load_credentials(&self.storage, PROVIDER).map(|saved| saved["api_key"].clone())
        }

        fn save_section(&self, base_url: &str) {
            let mut providers = ProvidersConfig::default();
            let def =
                ProviderDef::default().with_answers(&[(BASE_URL_KEY.into(), base_url.into())]);
            providers.upsert(PROVIDER.into(), def);
            providers.save_to(&self.providers_file).unwrap();
        }

        fn saved_url(&self) -> Option<String> {
            ProvidersConfig::try_load_from(&self.providers_file)
                .unwrap()
                .get(PROVIDER)
                .and_then(|def| def.0.get(BASE_URL_KEY)?.as_str().map(str::to_owned))
        }
    }

    fn option(id: &str) -> ChoiceOption {
        ChoiceOption {
            id: id.into(),
            label: id.into(),
            ..ChoiceOption::default()
        }
    }

    fn registered(id: &str, backend: FakeAuthBackend, methods: &[&str]) -> RegisteredProvider {
        RegisteredProvider {
            id: id.into(),
            display_name: DISPLAY_NAME.into(),
            models: vec![ModelInfo {
                tier: Some(ModelTier::Strong),
                ..ModelInfo::id_only(STRONG_MODEL.into())
            }],
            backend: Arc::new(backend),
            auth: AuthSpec {
                methods: methods
                    .iter()
                    .map(|id| AuthMethod {
                        id: (*id).into(),
                        label: (*id).into(),
                    })
                    .collect(),
                aliases: vec![LoginAlias {
                    id: ALIAS.into(),
                    label: ALIAS_LABEL.into(),
                    method: DEVICE_METHOD.into(),
                }],
                config: vec![ConfigField {
                    key: BASE_URL_KEY.into(),
                    prompt: BASE_URL_PROMPT.into(),
                    default: Some(DEFAULT_URL.into()),
                    secret: false,
                    optional: true,
                    choices: Vec::new(),
                }],
                section: None,
            },
            docs: None,
        }
    }

    fn url_prompt(default: &str) -> InteractionRequest {
        InteractionRequest::Input {
            prompt: BASE_URL_PROMPT.into(),
            secret: false,
            default: Some(default.into()),
        }
    }

    fn key_prompt() -> InteractionRequest {
        InteractionRequest::Input {
            prompt: KEY_PROMPT.into(),
            secret: true,
            default: None,
        }
    }

    fn logged_in(model: &str) -> LoginOutcome {
        LoginOutcome {
            provider: PROVIDER.into(),
            display_name: DISPLAY_NAME.into(),
            model: Some(ModelId::new(PROVIDER, model)),
        }
    }

    #[test]
    fn explicit_provider_prompts_config_then_logs_in() {
        let fixture = Fixture::new();
        let registry = fixture.registry(
            FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile),
            &[KEY_METHOD],
        );
        let ui = ScriptedInteraction::new(&[ANSWERED_URL, KEY]);
        let store = GateStore::new(fixture.storage.store().unwrap(), |_| Ok(()));
        install(&fixture.storage, Arc::new(store));

        let executor = ForbidStoreCalls::on_this_thread();
        let outcome = fixture.login(&registry, Arc::clone(&ui), Some(PROVIDER));
        drop(executor);

        assert_eq!(outcome.unwrap(), logged_in(STRONG_MODEL));
        assert_eq!(ui.asked(), vec![url_prompt(DEFAULT_URL), key_prompt()]);
        assert_eq!(fixture.saved_url().as_deref(), Some(ANSWERED_URL));
        assert_eq!(fixture.saved_key(), Some(json!(KEY)));
        assert_eq!(
            read_model(&fixture.storage),
            Some(ModelId::new(PROVIDER, STRONG_MODEL))
        );
    }

    #[test]
    fn saved_value_is_the_default_and_method_is_chosen() {
        let fixture = Fixture::new();
        fixture.save_section(ANSWERED_URL);
        let backend = FakeAuthBackend {
            model: Some(CHOSEN_MODEL),
            ..FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile)
        };
        let registry = fixture.registry(backend, &[KEY_METHOD, DEVICE_METHOD]);
        let ui = ScriptedInteraction::new(&["", KEY_METHOD, KEY]);

        let outcome = fixture.login(&registry, Arc::clone(&ui), Some(PROVIDER));

        assert_eq!(outcome.unwrap(), logged_in(CHOSEN_MODEL));
        let method_choice = InteractionRequest::Choice {
            prompt: METHOD_PROMPT.into(),
            options: vec![option(KEY_METHOD), option(DEVICE_METHOD)],
        };
        assert_eq!(
            ui.asked(),
            vec![url_prompt(ANSWERED_URL), method_choice, key_prompt()]
        );
        assert_eq!(fixture.saved_url().as_deref(), Some(ANSWERED_URL));
        assert_eq!(
            read_model(&fixture.storage),
            Some(ModelId::new(PROVIDER, CHOSEN_MODEL))
        );
    }

    #[test]
    fn alias_presets_method() {
        let fixture = Fixture::new();
        let backend = FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile);
        let method = Arc::clone(&backend.method);
        let registry = fixture.registry(backend, &[KEY_METHOD, DEVICE_METHOD]);
        let ui = ScriptedInteraction::new(&[ANSWERED_URL, KEY]);

        fixture
            .login(&registry, Arc::clone(&ui), Some(ALIAS))
            .unwrap();

        assert_eq!(ui.asked(), vec![url_prompt(DEFAULT_URL), key_prompt()]);
        assert_eq!(method.lock().unwrap().as_deref(), Some(DEVICE_METHOD));
    }

    #[test]
    fn provider_selection_lists_status_and_aliases() {
        let fixture = Fixture::new();
        save_credentials(&fixture.storage, PROVIDER, &json!({ "api_key": OLD_KEY })).unwrap();
        let registry = fixture.registry(
            FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile),
            &[KEY_METHOD],
        );
        let ui = ScriptedInteraction::new(&[UNKNOWN]);

        let error = fixture.login(&registry, Arc::clone(&ui), None).unwrap_err();

        assert!(error.to_string().contains(UNKNOWN), "{error}");
        let provider = ChoiceOption {
            id: PROVIDER.into(),
            label: DISPLAY_NAME.into(),
            detail: Some(AuthState::Saved.label().unwrap().into()),
            section: None,
        };
        let alias = ChoiceOption {
            id: ALIAS.into(),
            label: ALIAS_LABEL.into(),
            ..ChoiceOption::default()
        };
        assert_eq!(
            ui.asked(),
            vec![InteractionRequest::Choice {
                prompt: PROVIDER_PROMPT.into(),
                options: vec![provider, alias],
            }]
        );
    }

    #[test]
    fn sectioned_providers_follow_the_rest() {
        let fixture = Fixture::new();
        let backend = || FakeAuthBackend::new(&fixture.storage, Status::Missing);
        let mut sectioned = registered(FAILING, backend(), &[KEY_METHOD]);
        sectioned.auth.section = Some(SECTION.into());
        let registry = ProviderRegistry::new(
            vec![sectioned, registered(PROVIDER, backend(), &[KEY_METHOD])],
            ModelTiers::default(),
        );
        let ui = ScriptedInteraction::new(&[UNKNOWN]);

        let error = fixture.login(&registry, Arc::clone(&ui), None).unwrap_err();
        assert!(error.to_string().contains(UNKNOWN), "{error}");

        let InteractionRequest::Choice { options, .. } = &ui.asked()[0] else {
            panic!("expected the provider choice");
        };
        let listed: Vec<_> = options
            .iter()
            .take(2)
            .map(|option| (option.id.as_str(), option.section.as_deref()))
            .collect();
        assert_eq!(listed, [(PROVIDER, None), (FAILING, Some(SECTION))]);
    }

    #[test_case(true, Status::CredentialsFile, &[ANSWERED_URL, KEY], false ; "login_fails")]
    #[test_case(false, Status::Missing, &[ANSWERED_URL, KEY], false ; "no_credentials_after_login")]
    #[test_case(false, Status::CredentialsFile, &[ANSWERED_URL], true ; "cancelled")]
    fn failed_login_leaves_config_and_credentials_unchanged(
        login_fails: bool,
        status: Status,
        answers: &[&str],
        cancelled: bool,
    ) {
        let fixture = Fixture::new();
        save_credentials(&fixture.storage, PROVIDER, &json!({ "api_key": OLD_KEY })).unwrap();
        let backend = FakeAuthBackend {
            login_fails,
            ..FakeAuthBackend::new(&fixture.storage, status)
        };
        let registry = fixture.registry(backend, &[KEY_METHOD]);

        let error = fixture
            .login(&registry, ScriptedInteraction::new(answers), Some(PROVIDER))
            .unwrap_err();

        assert_eq!(matches!(error, AgentError::Cancelled), cancelled, "{error}");
        assert_eq!(fixture.saved_url(), None);
        assert_eq!(fixture.saved_key(), Some(json!(OLD_KEY)));
        assert_eq!(read_model(&fixture.storage), None);
    }

    #[test]
    fn dropping_login_after_provider_write_restores_credentials() {
        smol::block_on(async {
            let fixture = Fixture::new();
            save_credentials(&fixture.storage, PROVIDER, &json!({ "api_key": OLD_KEY })).unwrap();
            let backend = FakeAuthBackend {
                pending_after_write: true,
                ..FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile)
            };
            let registry = fixture.registry(backend, &[KEY_METHOD]);
            let policy = ModelPolicy::default();
            let mut login = Box::pin(drive_login(
                &registry,
                ScriptedInteraction::new(&[ANSWERED_URL, KEY]),
                &fixture.storage,
                &fixture.providers_file,
                &policy,
                LoginRequest {
                    provider: Some(PROVIDER.into()),
                },
            ));

            assert!(futures::poll!(login.as_mut()).is_pending());
            assert_eq!(fixture.saved_key(), Some(json!(KEY)));
            drop(login);

            assert_eq!(fixture.saved_key(), Some(json!(OLD_KEY)));
            assert_eq!(fixture.saved_url(), None);
            assert_eq!(read_model(&fixture.storage), None);
        });
    }

    #[test]
    fn check_during_a_rolled_back_login_does_not_stay_recorded() {
        smol::block_on(async {
            let fixture = Fixture::new();
            let backend = FakeAuthBackend {
                pending_after_write: true,
                ..FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile)
            };
            let registry = fixture.registry(backend, &[KEY_METHOD]);
            let policy = ModelPolicy::default();
            let mut login = Box::pin(drive_login(
                &registry,
                ScriptedInteraction::new(&[ANSWERED_URL, KEY]),
                &fixture.storage,
                &fixture.providers_file,
                &policy,
                LoginRequest {
                    provider: Some(PROVIDER.into()),
                },
            ));
            assert!(futures::poll!(login.as_mut()).is_pending());
            registry.check_auth(|| {}).await;
            assert!(!registry.listed_models(&policy).is_empty());

            drop(login);
            if let Some(recheck) = registry.pending_checks() {
                recheck.await;
            }
            assert!(registry.listed_models(&policy).is_empty());
        });
    }

    #[test]
    fn disallowed_login_model_is_not_returned_or_persisted() {
        let fixture = Fixture::new();
        let registry = fixture.registry(
            FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile),
            &[KEY_METHOD],
        );
        let policy = ModelPolicy::new(&[], &[format!("{PROVIDER}/{STRONG_MODEL}")]).unwrap();
        let outcome = smol::block_on(drive_login(
            &registry,
            ScriptedInteraction::new(&[ANSWERED_URL, KEY]),
            &fixture.storage,
            &fixture.providers_file,
            &policy,
            LoginRequest {
                provider: Some(PROVIDER.into()),
            },
        ))
        .unwrap();

        assert_eq!(outcome.model, None);
        assert_eq!(fixture.saved_key(), Some(json!(KEY)));
        assert_eq!(read_model(&fixture.storage), None);
    }

    #[test]
    fn login_outranks_an_older_pending_check() {
        let fixture = Fixture::new();
        let (release, held) = flume::bounded(0);
        let backend = FakeAuthBackend {
            held_check: Arc::new(Mutex::new(Some(held))),
            ..FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile)
        };
        let held_check = Arc::clone(&backend.held_check);
        let registry = fixture.registry(backend, &[KEY_METHOD]);
        let older = registry.check_auth(|| {});
        while held_check.lock().unwrap().is_some() {
            std::thread::yield_now();
        }

        let ui = ScriptedInteraction::new(&[ANSWERED_URL, KEY]);
        fixture.login(&registry, ui, Some(PROVIDER)).unwrap();
        drop(release);

        assert_eq!(smol::block_on(older)[0].1.state, AuthState::Missing);
        assert_eq!(
            registry.listed_models(&ModelPolicy::default()),
            [ModelId::new(PROVIDER, STRONG_MODEL)]
        );
    }

    #[test]
    fn auth_status_reports_failure_and_continues() {
        let fixture = Fixture::new();
        save_credentials(&fixture.storage, PROVIDER, &json!({ "api_key": OLD_KEY })).unwrap();
        let registry = ProviderRegistry::new(
            vec![
                registered(
                    FAILING,
                    FakeAuthBackend::new(&fixture.storage, Status::Fails),
                    &[],
                ),
                registered(
                    PROVIDER,
                    FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile),
                    &[],
                ),
            ],
            ModelTiers::default(),
        );

        let statuses = smol::block_on(auth_status(&registry));

        let states: Vec<_> = statuses
            .iter()
            .map(|provider| (&*provider.id, provider.status.state))
            .collect();
        assert_eq!(
            states,
            vec![(FAILING, AuthState::Failed), (PROVIDER, AuthState::Saved)]
        );
        assert_eq!(statuses[0].status.detail.as_deref(), Some(STATUS_ERR));
    }

    #[test]
    fn logout_removes_credentials_and_section() {
        let fixture = Fixture::new();
        save_credentials(&fixture.storage, PROVIDER, &json!({ "api_key": OLD_KEY })).unwrap();
        fixture.save_section(ANSWERED_URL);
        let registry = fixture.registry(
            FakeAuthBackend::new(&fixture.storage, Status::CredentialsFile),
            &[KEY_METHOD],
        );

        let name = smol::block_on(logout(
            &registry,
            &fixture.storage,
            &fixture.providers_file,
            ALIAS,
        ))
        .unwrap();
        let unknown = smol::block_on(logout(
            &registry,
            &fixture.storage,
            &fixture.providers_file,
            UNKNOWN,
        ))
        .unwrap();

        assert_eq!(name.as_deref(), Some(DISPLAY_NAME));
        assert_eq!(unknown, None);
        assert_eq!(fixture.saved_key(), None);
        assert_eq!(fixture.saved_url(), None);
    }
}
