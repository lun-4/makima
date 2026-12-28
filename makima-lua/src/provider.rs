//! Providers registered from Lua, behind `ProviderBackend` and `Provider`.
//! Every call runs as a job on the Lua thread; nothing here touches Lua from
//! any other thread.

use makima_domain::LockExt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use flume::Sender;
use futures::future::LocalBoxFuture;
use makima_agent::cancel::CancelToken;
use makima_config::providers::{self, ProvidersConfig};
use makima_domain::Timeouts;
use makima_domain::id::SessionRef;
use makima_providers::login::{AuthState, AuthStatus, InteractionService};
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, ApiPrice, ContentBlock, ConversationEnd, Invocation, Message, Model, ModelDefaults,
    ModelInfo, ModelSettings, ModelTiers, PreparedProvider, ProviderBackend, ProviderEvent,
    ProviderRegistry, ProviderUsage, RegisteredProvider, RequestDelivery, RequestDeliveryMarker,
    RetryKind, StopReason, StreamResponse, ThinkingConfig, TokenUsage,
};
use makima_storage::auth::load_credentials;
use mlua::{
    AnyUserData, FromLua, Function, IntoLuaMulti, Lua, MultiValue, RegistryKey, UserDataRef,
    Value as LuaValue,
};
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tracing::warn;

use crate::api::env::{host_providers_file, host_state_dir};
use crate::api::provider::{ProviderSpec, ProviderStore};
use crate::api::util::lua_serde::{error_text, from_lua, from_lua_data, table_expected, to_lua};
use crate::api::util::memory::unlimited;
use crate::ctx::Ctx;
use crate::login_ui::LoginUi;
use crate::runtime::{Request, strip_traceback};

pub(crate) const HOST_STOPPED: &str = "plugin host stopped";
const NO_STREAM: &str = "provider instance has no stream function";
const DELIVERY_MARKER_FIELD: &str = "request_delivery_marker";
pub(crate) const DELIVERY_MARKER_AUTO: &str = "auto";
pub(crate) const DELIVERY_MARKER_MANUAL: &str = "manual";
/// Each reader of a session stops at 128 levels, and a record, its group and a line of the wire are around
/// an input. A deeper one would leave a session that nobody opens again.
const MOST_INPUT_LEVELS: usize = 100;
const DEFAULT_KEY_COUNT: usize = 1;
const LOGIN_INCOMPLETE: &str = "login did not complete";
/// The `kind` of an error only the user can fix, which the host never retries.
pub(crate) const CONFIG_KIND: &str = "config";
/// The names an error's `retry` field may take, and the budget each selects.
pub(crate) const RETRY_CLASSES: [(&str, Option<RetryKind>); 5] = [
    ("rate_limit", Some(RetryKind::RateLimit)),
    ("transient", Some(RetryKind::Transient)),
    ("connect", Some(RetryKind::Connect)),
    ("timeout", Some(RetryKind::Timeout)),
    ("none", None),
];
const STATUS_INVALID: &str = "provider error status must be an integer from 0 through 65535";
const INSTANCE_TYPE: &str = "provider instance";
const KEY_COUNT_FIELD: &str = "key_count";
const RETRY_AFTER_INVALID: &str =
    "provider error retry_after must be a non-negative number of seconds";
pub(crate) type ProviderJob = Box<dyn FnOnce(Lua) -> LocalBoxFuture<'static, ()> + Send>;
/// The outer error is raised Lua; the inner one is what the provider returned.
type JobResult<T> = mlua::Result<Result<T, AgentError>>;

pub(crate) fn build_registry(
    lua: &Lua,
    requests: &Sender<Request>,
    timeouts: Timeouts,
    tiers: ModelTiers,
) -> ProviderRegistry {
    let configs = Arc::new(ProviderConfigs::new(host_providers_file(lua)));
    let providers = lua
        .app_data_ref::<ProviderStore>()
        .map(|store| {
            store
                .specs()
                .iter()
                .filter_map(|spec| match registered(lua, requests, spec, timeouts, &configs, &tiers) {
                    Ok(provider) => Some(provider),
                    Err(error) => {
                        warn!(provider = %spec.id, plugin = %spec.plugin, %error, "provider left out of registry");
                        None
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    ProviderRegistry::new(providers, tiers)
}

fn registered(
    lua: &Lua,
    requests: &Sender<Request>,
    spec: &ProviderSpec,
    timeouts: Timeouts,
    configs: &Arc<ProviderConfigs>,
    tiers: &ModelTiers,
) -> mlua::Result<RegisteredProvider> {
    let callbacks = Callbacks {
        id: Arc::clone(&spec.id),
        configs: Arc::clone(configs),
        prepare: lua.create_registry_value(spec.prepare.clone())?,
        discover: optional_key(lua, &spec.discover)?,
        logins: spec
            .auth
            .methods
            .iter()
            .zip(&spec.logins)
            .map(|(method, login)| {
                Ok((method.id.clone(), lua.create_registry_value(login.clone())?))
            })
            .collect::<mlua::Result<_>>()?,
        auth_status: optional_key(lua, &spec.auth_status)?,
        logout: optional_key(lua, &spec.logout)?,
        send: lua.create_registry_value(spec.ctx.provider_send(lua, &timeouts)?)?,
        plugin: lua.create_registry_value(lua.create_userdata(Ctx::Plugin(spec.ctx.clone()))?)?,
    };
    Ok(RegisteredProvider {
        id: Arc::clone(&spec.id),
        display_name: Arc::clone(&spec.display_name),
        models: spec.models.clone(),
        auth: spec.auth.clone(),
        docs: spec.docs.clone(),
        backend: Arc::new(LuaBackend {
            requests: requests.clone(),
            callbacks: Arc::new(callbacks),
            defaults: spec.defaults.clone(),
            api_prices: spec.api_prices.clone(),
            tiers: tiers.clone(),
        }),
    })
}

fn optional_key(lua: &Lua, function: &Option<Function>) -> mlua::Result<Option<RegistryKey>> {
    function
        .clone()
        .map(|function| lua.create_registry_value(function))
        .transpose()
}

/// Runs {call} on the Lua thread. Dropping the returned future cancels the
/// call, which ends the Lua side and its scope's resources.
async fn invoke<T: Send + 'static>(
    requests: &Sender<Request>,
    call: impl FnOnce(Lua) -> LocalBoxFuture<'static, JobResult<T>> + Send + 'static,
) -> Result<T, AgentError> {
    let (_cancel_on_drop, cancel) = CancelToken::new();
    let (reply_tx, reply_rx) = flume::bounded(1);
    let job: ProviderJob = Box::new(move |lua| {
        Box::pin(async move {
            let result = call(lua).await.unwrap_or_else(|error| Err(raised(&error)));
            let _ = reply_tx.send(result);
        })
    });
    requests
        .send(Request::Provider { job, cancel })
        .map_err(|_| config_error(HOST_STOPPED))?;
    reply_rx
        .recv_async()
        .await
        .map_err(|_| config_error(HOST_STOPPED))?
}

/// An input that no journal can keep counts as one that is no JSON: the call has none.
fn bound_inputs(content: &mut [ContentBlock]) {
    for block in content {
        if let ContentBlock::ToolUse { name, input, .. } = block
            && is_deeper(input, MOST_INPUT_LEVELS)
        {
            warn!(tool = name, "an input is nested too deeply");
            *input = Value::Object(Map::new());
        }
    }
}

fn is_deeper(value: &Value, levels: usize) -> bool {
    let is_too_deep = |value: &Value| levels == 0 || is_deeper(value, levels - 1);
    match value {
        Value::Array(items) => levels == 0 || items.iter().any(is_too_deep),
        Value::Object(items) => levels == 0 || items.values().any(is_too_deep),
        _ => false,
    }
}

fn config_error(message: impl Into<String>) -> AgentError {
    AgentError::Config {
        message: message.into(),
    }
}

fn raised(error: &mlua::Error) -> AgentError {
    config_error(strip_traceback(error))
}

/// `nil, err` is a returned failure; anything else is the result.
fn returned(values: MultiValue) -> Result<MultiValue, AgentError> {
    match (values.front(), values.get(1)) {
        (None | Some(LuaValue::Nil), Some(error)) if !error.is_nil() => Err(returned_error(error)),
        _ => Ok(values),
    }
}

fn returned_error(error: &LuaValue) -> AgentError {
    match error {
        error if error.is_table() => table_error(error).unwrap_or_else(|malformed| malformed),
        LuaValue::String(message) => transport_error(message.to_string_lossy(), None),
        other => transport_error(other.type_name().to_owned(), None),
    }
}

/// The error table a provider returns. A field of the wrong type is a
/// provider bug; it fails as a config error naming the field rather than
/// reading as absent.
#[derive(Deserialize)]
struct ProviderErrorFields {
    #[serde(default)]
    message: String,
    kind: Option<String>,
    retry: Option<String>,
    status: Option<i64>,
    retry_after: Option<f64>,
    #[serde(default)]
    overflow: bool,
}

fn table_error(fields: &LuaValue) -> Result<AgentError, AgentError> {
    let fields: ProviderErrorFields = from_lua_data(fields.clone())
        .map_err(|error| config_error(format!("provider error: {}", error_text(&error))))?;
    let message = fields.message;
    if fields.kind.as_deref() == Some(CONFIG_KIND) {
        return Ok(config_error(message));
    }
    let retry = fields.retry.and_then(|class| retry_class(&class, &message));
    let Some(status) = fields.status else {
        return Ok(transport_error(message, retry));
    };
    let status = u16::try_from(status).map_err(|_| config_error(STATUS_INVALID))?;
    Ok(AgentError::Api {
        status,
        message,
        retry_after: fields
            .retry_after
            .map(|secs| {
                Duration::try_from_secs_f64(secs).map_err(|_| config_error(RETRY_AFTER_INVALID))
            })
            .transpose()?,
        overflow: fields.overflow,
        retry,
    })
}

fn transport_error(message: String, retry: Option<RetryKind>) -> AgentError {
    AgentError::Transport { message, retry }
}

/// The budget an error's `retry` names. `none` and an unknown name are not
/// retried; the unknown one is a provider bug worth a log line.
fn retry_class(class: &str, message: &str) -> Option<RetryKind> {
    match RETRY_CLASSES.iter().find(|(name, _)| *name == class) {
        Some((_, kind)) => *kind,
        None => {
            warn!(
                retry = class,
                error = message,
                "unknown retry class, not retrying"
            );
            None
        }
    }
}

fn first(values: MultiValue) -> LuaValue {
    values.into_iter().next().unwrap_or(LuaValue::Nil)
}

/// Calls {function} with {ctx} and {args}. {decode} gets the result, or
/// `None` when there is no function to call.
async fn call_with_ctx<T>(
    lua: &Lua,
    ctx: AnyUserData,
    function: Option<Function>,
    args: impl FnOnce(&Lua) -> mlua::Result<MultiValue>,
    decode: impl FnOnce(&Lua, Option<LuaValue>) -> JobResult<T>,
) -> JobResult<T> {
    let Some(function) = function else {
        return decode(lua, None);
    };
    let mut call_args = args(lua)?;
    call_args.push_front(LuaValue::UserData(ctx));
    let values = function.call_async::<MultiValue>(call_args).await?;
    match returned(values) {
        Ok(values) => decode(lua, Some(first(values))),
        Err(error) => Ok(Err(error)),
    }
}

/// What a provider registered. Sessions hold it through their provider and end
/// on any thread, so everything of the VM is held by key.
struct Callbacks {
    id: Arc<str>,
    configs: Arc<ProviderConfigs>,
    prepare: RegistryKey,
    discover: Option<RegistryKey>,
    logins: Vec<(String, RegistryKey)>,
    auth_status: Option<RegistryKey>,
    logout: Option<RegistryKey>,
    send: RegistryKey,
    plugin: RegistryKey,
}

impl Callbacks {
    fn config(&self) -> Value {
        self.configs.section(&self.id)
    }

    fn ctx(&self, lua: &Lua) -> mlua::Result<AnyUserData> {
        self.call_ctx(lua, None)
    }

    /// The provider ctx for one call, extended with {mark_request_delivery}
    /// when the call offers it.
    fn call_ctx(
        &self,
        lua: &Lua,
        mark_request_delivery: Option<Function>,
    ) -> mlua::Result<AnyUserData> {
        let plugin: UserDataRef<Ctx> = lua.registry_value(&self.plugin)?;
        lua.create_userdata(Ctx::Provider {
            plugin: plugin.plugin().clone(),
            id: Arc::clone(&self.id),
            send: lua.registry_value(&self.send)?,
            mark_request_delivery,
        })
    }
}

#[derive(Clone)]
struct LuaBackend {
    requests: Sender<Request>,
    callbacks: Arc<Callbacks>,
    defaults: ModelDefaults,
    api_prices: Vec<ApiPrice>,
    tiers: ModelTiers,
}

impl LuaBackend {
    /// Calls the callback {key} picks with ctx and {args}. {decode} gets the
    /// result, or `None` when the provider has no such callback.
    fn call_callback<T: Send + 'static>(
        &self,
        key: impl FnOnce(&Callbacks) -> Option<&RegistryKey> + Send + 'static,
        args: impl FnOnce(&Lua) -> mlua::Result<MultiValue> + Send + 'static,
        decode: impl FnOnce(&Lua, Option<LuaValue>) -> JobResult<T> + Send + 'static,
    ) -> BoxFuture<'static, Result<T, AgentError>> {
        let requests = self.requests.clone();
        let callbacks = Arc::clone(&self.callbacks);
        Box::pin(async move {
            invoke(&requests, move |lua| {
                Box::pin(async move {
                    let function = key(&callbacks)
                        .map(|key| lua.registry_value::<Function>(key))
                        .transpose()?;
                    call_with_ctx(&lua, callbacks.ctx(&lua)?, function, args, decode).await
                })
            })
            .await
        })
    }

    /// The status of a provider without an `auth_status`: its credentials
    /// file decides. One with no login method has nothing to log in to.
    async fn default_auth_status(&self) -> Result<AuthStatus, AgentError> {
        let state_dir = invoke(&self.requests, |lua| {
            Box::pin(async move { Ok(host_state_dir(&lua).map_err(config_error)) })
        })
        .await?;
        let id = Arc::clone(&self.callbacks.id);
        let saved = smol::unblock(move || load_credentials(&state_dir, &id)).await;
        Ok(AuthStatus {
            state: if saved.is_some() {
                AuthState::Saved
            } else if self.callbacks.logins.is_empty() {
                AuthState::Configured
            } else {
                AuthState::Missing
            },
            detail: None,
        })
    }
}

impl ProviderBackend for LuaBackend {
    fn prepare(
        &self,
        model: Model,
        info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        let requests = self.requests.clone();
        let callbacks = Arc::clone(&self.callbacks);
        let defaults = self.defaults.clone();
        let tiers = self.tiers.clone();
        Box::pin(async move {
            let job_callbacks = Arc::clone(&callbacks);
            let config = callbacks.config();
            let PreparedInstance {
                instance,
                adjusted,
                key_count,
                delivery_marker,
            } = invoke(&requests, move |lua| {
                Box::pin(
                    async move { prepare_instance(&lua, &job_callbacks, &info, &config).await },
                )
            })
            .await?;
            let model = match adjusted {
                Some(info) if *info.id != *model.id.id => {
                    return Err(config_error(format!(
                        "prepare returned model {:?} for {:?}",
                        info.id, model.id.id
                    )));
                }
                Some(info) => {
                    Model::from_info(&model.id.provider, &info.with_defaults(&defaults), &tiers)
                }
                None => model,
            };
            Ok(PreparedProvider {
                model,
                provider: Arc::new(LuaProvider {
                    requests,
                    callbacks,
                    instance: Arc::new(instance),
                    key_count: AtomicUsize::new(key_count),
                    delivery_marker,
                }),
            })
        })
    }

    fn defaults(&self) -> ModelDefaults {
        self.defaults.clone()
    }

    fn api_prices(&self) -> &[ApiPrice] {
        &self.api_prices
    }

    fn discover(
        &self,
        refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        self.callbacks.discover.as_ref()?;
        let backend = self.clone();
        Some(Box::pin(async move {
            let config = backend.callbacks.config();
            backend
                .call_callback(
                    |callbacks| callbacks.discover.as_ref(),
                    move |lua| (to_lua(lua, &config)?, refresh).into_lua_multi(lua),
                    |_, models| Ok(Ok(from_lua(models.unwrap_or(LuaValue::Nil))?)),
                )
                .await
        }))
    }

    fn login(
        &self,
        method: String,
        config: Value,
        ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let login_ui = LoginUi {
            service: ui,
            cancelled: Arc::clone(&cancelled),
        };
        let unknown = format!("unknown login method {method:?}");
        let call = self.call_callback(
            move |callbacks| {
                let (_, login) = callbacks.logins.iter().find(|(id, _)| *id == method)?;
                Some(login)
            },
            move |lua| {
                let config = to_lua(lua, &config)?;
                (login_ui, config).into_lua_multi(lua)
            },
            |_, result| {
                Ok(match result {
                    None => Err(config_error(unknown)),
                    Some(LuaValue::Nil | LuaValue::Boolean(false)) => {
                        Err(config_error(LOGIN_INCOMPLETE))
                    }
                    Some(result) => Ok(match from_lua_data(result)? {
                        LoginReturn::Result(result) => result.model,
                        LoginReturn::Other(_) => None,
                    }),
                })
            },
        );
        Box::pin(async move {
            let result = call.await;
            // A login that swallowed the cancel must not report a failure.
            if cancelled.load(Ordering::SeqCst) {
                return Err(AgentError::Cancelled);
            }
            result
        })
    }

    fn auth_status(
        &self,
        config: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        let backend = self.clone();
        Box::pin(async move {
            if backend.callbacks.auth_status.is_none() {
                return backend.default_auth_status().await;
            }
            let config = config.unwrap_or_else(|| backend.callbacks.config());
            backend
                .call_callback(
                    |callbacks| callbacks.auth_status.as_ref(),
                    move |lua| config_arg(lua, &config),
                    |_, status| Ok(Ok(from_lua(status.unwrap_or(LuaValue::Nil))?)),
                )
                .await
        })
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        self.callbacks.logout.as_ref()?;
        Some(self.call_callback(
            |callbacks| callbacks.logout.as_ref(),
            no_args,
            |_, _| Ok(Ok(())),
        ))
    }
}

type ConfigStamp = Option<(SystemTime, u64)>;

/// `providers.toml` as of its last change, shared by a registry's providers
/// so a discovery round across all of them parses it once. A login or a hand
/// edit changes the file, and the next read sees it.
pub(crate) struct ProviderConfigs {
    path: PathBuf,
    cached: Mutex<Option<(ConfigStamp, Arc<ProvidersConfig>)>>,
}

impl ProviderConfigs {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            cached: Mutex::default(),
        }
    }

    fn current(&self) -> Arc<ProvidersConfig> {
        let stamp = providers::file_stamp(&self.path);
        let mut cached = self.cached.lock_unpoisoned();
        if let Some((cached_stamp, config)) = &*cached
            && *cached_stamp == stamp
        {
            return Arc::clone(config);
        }
        let config = Arc::new(ProvidersConfig::load_or_default_from(&self.path));
        *cached = Some((stamp, Arc::clone(&config)));
        config
    }

    /// {id}'s section. Serializing a parsed section cannot fail.
    fn section(&self, id: &str) -> Value {
        let section = self.current().get(id).cloned().unwrap_or_default();
        serde_json::to_value(section).unwrap_or_default()
    }
}

fn config_arg(lua: &Lua, config: &Value) -> mlua::Result<MultiValue> {
    to_lua(lua, config)?.into_lua_multi(lua)
}

async fn prepare_instance(
    lua: &Lua,
    callbacks: &Callbacks,
    info: &ModelInfo,
    config: &Value,
) -> JobResult<PreparedInstance> {
    let prepare: Function = lua.registry_value(&callbacks.prepare)?;
    let values = prepare
        .call_async::<MultiValue>((
            callbacks.ctx(lua)?,
            to_lua(lua, info)?,
            to_lua(lua, config)?,
        ))
        .await?;
    let mut values = match returned(values) {
        Ok(values) => values.into_iter(),
        Err(error) => return Ok(Err(error)),
    };
    let Some(instance) = values.next().filter(LuaValue::is_table) else {
        return Ok(Err(config_error("prepare must return an instance table")));
    };
    let parsed = ProviderInstance::from_lua(instance.clone(), lua)?;
    if parsed.method(InstanceMethod::Stream).is_none() {
        return Ok(Err(config_error(NO_STREAM)));
    }
    let adjusted = match values.next() {
        None | Some(LuaValue::Nil) => None,
        Some(model) => Some(from_lua(model)?),
    };
    let delivery_marker = match parsed.delivery_marker {
        LuaValue::Nil => RequestDeliveryMarker::Auto,
        LuaValue::String(value) if value == DELIVERY_MARKER_AUTO => RequestDeliveryMarker::Auto,
        LuaValue::String(value) if value == DELIVERY_MARKER_MANUAL => RequestDeliveryMarker::Manual,
        other => {
            return Ok(Err(config_error(format!(
                "{DELIVERY_MARKER_FIELD} must be \"{DELIVERY_MARKER_AUTO}\" or \"{DELIVERY_MARKER_MANUAL}\", got {}",
                other.to_string()?
            ))));
        }
    };
    let key_count = instance_key_count(lua, callbacks, parsed.key_count).await?;
    Ok(Ok(PreparedInstance {
        instance: lua.create_registry_value(instance)?,
        adjusted,
        key_count,
        delivery_marker,
    }))
}

struct PreparedInstance {
    instance: RegistryKey,
    adjusted: Option<ModelInfo>,
    key_count: usize,
    delivery_marker: RequestDeliveryMarker,
}

/// The instance functions the host calls by name.
#[derive(Clone, Copy)]
enum InstanceMethod {
    Stream,
    FetchUsage,
    RefreshAuth,
    ReloadAuth,
    RotateKey,
    EndConversation,
}

impl InstanceMethod {
    const ALL: [Self; 6] = [
        Self::Stream,
        Self::FetchUsage,
        Self::RefreshAuth,
        Self::ReloadAuth,
        Self::RotateKey,
        Self::EndConversation,
    ];

    const fn key(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::FetchUsage => "fetch_usage",
            Self::RefreshAuth => "refresh_auth",
            Self::ReloadAuth => "reload_auth",
            Self::RotateKey => "rotate_key",
            Self::EndConversation => "end_conversation",
        }
    }
}

/// A prepared provider instance: a Lua object whose functions the host
/// calls. It is read again at every call, so a provider may swap them.
struct ProviderInstance {
    methods: [Option<Function>; InstanceMethod::ALL.len()],
    key_count: LuaValue,
    delivery_marker: LuaValue,
}

impl FromLua for ProviderInstance {
    fn from_lua(value: LuaValue, _: &Lua) -> mlua::Result<Self> {
        let LuaValue::Table(instance) = &value else {
            return Err(table_expected(&value, INSTANCE_TYPE));
        };
        let mut methods = [const { None }; InstanceMethod::ALL.len()];
        for method in InstanceMethod::ALL {
            methods[method as usize] = instance.get(method.key())?;
        }
        Ok(Self {
            methods,
            key_count: instance.get(KEY_COUNT_FIELD)?,
            delivery_marker: instance.get(DELIVERY_MARKER_FIELD)?,
        })
    }
}

impl ProviderInstance {
    fn method(&self, method: InstanceMethod) -> Option<Function> {
        self.methods[method as usize].clone()
    }
}

/// `key_count` is a number, or a function read at prepare and after each
/// auth reload or refresh.
async fn instance_key_count(
    lua: &Lua,
    callbacks: &Callbacks,
    key_count: LuaValue,
) -> mlua::Result<usize> {
    match key_count {
        LuaValue::Nil => Ok(DEFAULT_KEY_COUNT),
        LuaValue::Function(key_count) => key_count.call_async(callbacks.ctx(lua)?).await,
        key_count => from_lua(key_count),
    }
}

/// The model as its own provider addresses it: the provider is implied.
#[derive(Serialize)]
struct RequestModel {
    id: Arc<str>,
    max_output_tokens: Option<u32>,
    context_window: u32,
    provider_data: Option<Arc<Value>>,
}

#[derive(Serialize)]
struct StreamRequest {
    model: RequestModel,
    system: String,
    messages: Vec<Message>,
    tools: Value,
    thinking: ThinkingConfig,
    fast: bool,
    session_id: Option<SessionRef>,
    invocation: Invocation,
}

/// What a login callback returns: a table that may name the model id to
/// default to, or any other truthy value.
#[derive(Deserialize)]
#[serde(untagged)]
enum LoginReturn {
    Result(LoginResult),
    Other(IgnoredAny),
}

#[derive(Deserialize)]
struct LoginResult {
    model: Option<String>,
}

#[derive(Deserialize)]
struct StreamResult {
    message: Message,
    #[serde(default)]
    usage: TokenUsage,
    #[serde(default)]
    stop_reason: Option<StopReason>,
}

struct EmitTarget {
    events: Sender<ProviderEvent>,
    delivery: RequestDelivery,
    mark_on_event: bool,
}

/// The `emit` and `ctx.mark_request_delivery` a Lua stream holds. The Rust
/// side closes it when the call ends, so a closure Lua keeps around can
/// neither hold the event channel open nor mark a retired request.
#[derive(Clone)]
struct Emitter(Arc<Mutex<Option<EmitTarget>>>);

impl Emitter {
    fn send(&self, event: ProviderEvent) -> bool {
        let mut target = self.0.lock_unpoisoned();
        let Some(target) = target.as_mut() else {
            return false;
        };
        if target.events.send(event).is_err() {
            return false;
        }
        if target.mark_on_event {
            target.mark_on_event = false;
            target.delivery.mark();
        }
        true
    }

    fn mark_delivery(&self) -> bool {
        self.0
            .lock_unpoisoned()
            .as_ref()
            .is_some_and(|target| target.delivery.mark())
    }
}

struct CloseOnDrop(Emitter);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.0.lock_unpoisoned().take();
    }
}

struct LuaProvider {
    requests: Sender<Request>,
    callbacks: Arc<Callbacks>,
    instance: Arc<RegistryKey>,
    /// Read at prepare and again after each auth reload or refresh, which
    /// may change the key pool.
    key_count: AtomicUsize,
    delivery_marker: RequestDeliveryMarker,
}

impl LuaProvider {
    /// Calls instance function {name} with ctx and {args}. {decode} gets the
    /// result, or `None` when the instance has no such function.
    fn call<T: Send + 'static>(
        &self,
        method: InstanceMethod,
        args: impl FnOnce(&Lua) -> mlua::Result<MultiValue> + Send + 'static,
        decode: impl FnOnce(&Lua, Option<LuaValue>) -> JobResult<T> + Send + 'static,
    ) -> impl Future<Output = Result<T, AgentError>> + Send + 'static {
        self.call_extending_ctx(method, |_| Ok(None), args, decode)
    }

    /// `call`, with {extend} returning the `mark_request_delivery` only this
    /// call's ctx offers.
    fn call_extending_ctx<T: Send + 'static>(
        &self,
        method: InstanceMethod,
        extend: impl FnOnce(&Lua) -> mlua::Result<Option<Function>> + Send + 'static,
        args: impl FnOnce(&Lua) -> mlua::Result<MultiValue> + Send + 'static,
        decode: impl FnOnce(&Lua, Option<LuaValue>) -> JobResult<T> + Send + 'static,
    ) -> impl Future<Output = Result<T, AgentError>> + Send + 'static {
        let requests = self.requests.clone();
        let callbacks = Arc::clone(&self.callbacks);
        let instance = Arc::clone(&self.instance);
        async move {
            invoke(&requests, move |lua| {
                Box::pin(async move {
                    let instance: ProviderInstance = lua.registry_value(&instance)?;
                    let function = instance.method(method);
                    let ctx = callbacks.call_ctx(&lua, extend(&lua)?)?;
                    call_with_ctx(&lua, ctx, function, args, decode).await
                })
            })
            .await
        }
    }

    /// Calls auth function {name}, then rereads the key count it may have
    /// changed.
    fn call_auth(&self, method: InstanceMethod) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async move {
            self.call(method, no_args, |_, _| Ok(Ok(()))).await?;
            let callbacks = Arc::clone(&self.callbacks);
            let instance = Arc::clone(&self.instance);
            let key_count = invoke(&self.requests, move |lua| {
                Box::pin(async move {
                    let instance: ProviderInstance = lua.registry_value(&instance)?;
                    Ok(Ok(
                        instance_key_count(&lua, &callbacks, instance.key_count).await?
                    ))
                })
            })
            .await?;
            self.key_count.store(key_count, Ordering::Relaxed);
            Ok(())
        })
    }
}

fn no_args(_: &Lua) -> mlua::Result<MultiValue> {
    Ok(MultiValue::new())
}

impl Provider for LuaProvider {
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
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        let request = StreamRequest {
            model: RequestModel {
                id: Arc::clone(&model.id.id),
                max_output_tokens: model.max_output_tokens,
                context_window: model.context_window,
                provider_data: model.provider_data.clone(),
            },
            system: system.to_owned(),
            messages: messages.to_vec(),
            tools: tools.clone(),
            thinking: opts.thinking,
            fast: opts.fast,
            session_id: session_id.cloned(),
            invocation: invocation.clone(),
        };
        let manual = self.delivery_marker == RequestDeliveryMarker::Manual;
        let emitter = Emitter(Arc::new(Mutex::new(Some(EmitTarget {
            events: event_tx.clone(),
            delivery: delivery.clone(),
            mark_on_event: !manual,
        }))));
        let close = CloseOnDrop(emitter.clone());
        let marker = emitter.clone();
        let provider_id = Arc::clone(&self.callbacks.id);
        let conversation_id = Arc::clone(&invocation.conversation_id);
        let operation_id = Arc::clone(&invocation.operation_id);
        let call = self.call_extending_ctx(
            InstanceMethod::Stream,
            move |lua| {
                lua.create_function(move |_, ()| Ok(marker.mark_delivery()))
                    .map(Some)
            },
            move |lua| {
                let emit = lua.create_function(move |_, event: LuaValue| {
                    Ok(emitter.send(from_lua(event)?))
                })?;
                let request = unlimited(lua, || to_lua(lua, &request))?;
                (request, emit).into_lua_multi(lua)
            },
            move |_, result| {
                let Some(result) = result else {
                    return Ok(Err(config_error(NO_STREAM)));
                };
                let mut result: StreamResult = from_lua(result)?;
                bound_inputs(&mut result.message.content);
                if manual && !delivery.is_delivered() {
                    warn!(
                        provider = %provider_id,
                        %conversation_id,
                        %operation_id,
                        "manual request delivery never marked, delivered by its successful return"
                    );
                }
                Ok(Ok(StreamResponse {
                    message: result.message,
                    usage: result.usage,
                    stop_reason: result.stop_reason,
                }))
            },
        );
        Box::pin(async move {
            let _close = close;
            call.await
        })
    }

    fn fetch_usage(&self) -> BoxFuture<'_, Result<Option<ProviderUsage>, AgentError>> {
        Box::pin(self.call(
            InstanceMethod::FetchUsage,
            no_args,
            |_, usage| match usage {
                None | Some(LuaValue::Nil) => Ok(Ok(None)),
                Some(usage) => Ok(Ok(Some(from_lua(usage)?))),
            },
        ))
    }

    fn refresh_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        self.call_auth(InstanceMethod::RefreshAuth)
    }

    fn reload_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        self.call_auth(InstanceMethod::ReloadAuth)
    }

    fn key_count(&self) -> usize {
        self.key_count.load(Ordering::Relaxed)
    }

    fn rotate_key(&self) -> BoxFuture<'_, bool> {
        let call = self.call(InstanceMethod::RotateKey, no_args, |_, rotated| {
            Ok(Ok(matches!(rotated, Some(LuaValue::Boolean(true)))))
        });
        Box::pin(async move {
            call.await.unwrap_or_else(|error| {
                warn!(provider = %self.callbacks.id, %error, "rotate_key failed");
                false
            })
        })
    }

    fn end_conversation(
        &self,
        conversation_id: &str,
        reason: ConversationEnd,
    ) -> BoxFuture<'_, ()> {
        let conversation_id = conversation_id.to_owned();
        let args_id = conversation_id.clone();
        let call = self.call(
            InstanceMethod::EndConversation,
            move |lua| (args_id, reason.to_string()).into_lua_multi(lua),
            |_, _| Ok(Ok(())),
        );
        Box::pin(async move {
            if let Err(error) = call.await {
                warn!(provider = %self.callbacks.id, conversation_id, %error, "end_conversation failed");
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::json;
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;

    const PROVIDERS_FILE: &str = "providers.toml";
    const PROVIDER: &str = "local";
    const FIRST_URL: &str = "http://first.test";
    const EDITED_URL: &str = "http://edited.example.test";

    fn write_section(dir: &TempDir, base_url: &str) {
        let file = format!("[{PROVIDER}]\nbase_url = \"{base_url}\"\n");
        fs::write(dir.path().join(PROVIDERS_FILE), file).unwrap();
    }

    #[test_case(MOST_INPUT_LEVELS, true ; "as_deep_as_a_journal_can_keep")]
    #[test_case(MOST_INPUT_LEVELS + 1, false ; "deeper")]
    fn an_input_stays_that_is(levels: usize, stays: bool) {
        let nested = format!("{}{}", "[".repeat(levels), "]".repeat(levels));
        let input: Value = serde_json::from_str(&nested).unwrap();
        let mut content = [ContentBlock::tool_use("call", "tool", input.clone())];
        bound_inputs(&mut content);
        let expected = if stays { input } else { json!({}) };
        assert_eq!(content, [ContentBlock::tool_use("call", "tool", expected)]);
    }

    #[test]
    fn provider_configs_parse_again_only_when_the_file_changes() {
        let dir = TempDir::new().unwrap();
        let configs = ProviderConfigs::new(dir.path().join(PROVIDERS_FILE));
        assert_eq!(configs.section(PROVIDER), json!({}));

        write_section(&dir, FIRST_URL);
        assert_eq!(configs.section(PROVIDER), json!({ "base_url": FIRST_URL }));
        assert!(Arc::ptr_eq(&configs.current(), &configs.current()));

        write_section(&dir, EDITED_URL);
        assert_eq!(configs.section(PROVIDER), json!({ "base_url": EDITED_URL }));
    }
}
