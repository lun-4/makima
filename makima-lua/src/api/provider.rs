use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use makima_config::providers::{ProviderDef, ProvidersConfig};
use makima_lua_macro::{lua_fn, lua_table};
use makima_providers::login::{AuthMethod, AuthSpec, ConfigField, LoginAlias};
use makima_providers::{ApiPrice, ModelDefaults, ModelInfo, ProviderDocs};
use mlua::{FromLua, Function, Lua, Result as LuaResult, Value};
use serde::de::{Deserializer, Error, Visitor};
use serde::{Deserialize, Serialize};

use crate::api::env::host_providers_file;
use crate::api::registry::PluginRegistry;
use crate::api::util::lua_serde::{
    error_text, from_lua, from_lua_data, reject_unknown_callbacks, table_expected, to_lua,
};
use crate::api::util::pair::{Pair, try_pair};
use crate::ctx::{Ctx, PluginCtx};
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::require_plugin_load;

const ID_PUNCTUATION: &str = "-_.";
const BAD_ID_ERR: &str =
    "must be non-empty ASCII letters, digits, '-', '_' or '.', and not start with '.'";
const BAD_ALIAS_ERR: &str = "must be a valid provider id other than the provider's own";
const BAD_ARGS_ERR: &str = "takes (ctx, spec) or (spec)";
const SPEC_TYPE: &str = "provider spec";
const PREPARE_KEY: &str = "prepare";
const DISCOVER_KEY: &str = "discover";
const AUTH_KEY: &str = "auth";
const LOGIN_KEY: &str = "login";
const AUTH_STATUS_KEY: &str = "auth_status";
const LOGOUT_KEY: &str = "logout";
const CALLBACK_KEYS: [&str; 4] = [PREPARE_KEY, DISCOVER_KEY, AUTH_STATUS_KEY, LOGOUT_KEY];

pub(crate) struct ProviderSpec {
    pub(crate) plugin: Arc<str>,
    pub(crate) id: Arc<str>,
    pub(crate) display_name: Arc<str>,
    pub(crate) models: Vec<ModelInfo>,
    pub(crate) defaults: ModelDefaults,
    pub(crate) api_prices: Vec<ApiPrice>,
    pub(crate) prepare: Function,
    pub(crate) discover: Option<Function>,
    pub(crate) auth: AuthSpec,
    /// The `login` of each of `auth.methods`, in the same order.
    pub(crate) logins: Vec<Function>,
    pub(crate) auth_status: Option<Function>,
    pub(crate) logout: Option<Function>,
    pub(crate) docs: Option<ProviderDocs>,
    /// The ctx it was registered under; its callbacks' ctxs derive from it.
    pub(crate) ctx: PluginCtx,
}

pub(crate) type PendingProviders = Arc<Mutex<Vec<ProviderSpec>>>;

/// Specs of every successfully loaded plugin.
#[derive(Default)]
pub(crate) struct ProviderStore(Vec<ProviderSpec>);

impl ProviderStore {
    pub(crate) fn specs(&self) -> &[ProviderSpec] {
        &self.0
    }

    fn foreign_owner(&self, id: &str, plugin: &str) -> Option<Arc<str>> {
        self.0
            .iter()
            .find(|spec| {
                *spec.plugin != *plugin
                    && (*spec.id == *id || spec.auth.aliases.iter().any(|alias| alias.id == id))
            })
            .map(|spec| Arc::clone(&spec.plugin))
    }
}

impl PluginRegistry for ProviderStore {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.0.retain(|spec| *spec.plugin != *plugin);
    }
}

/// Replaces {plugin}'s committed specs with the ones its load registered.
pub(crate) fn commit_pending(lua: &Lua, plugin: &str, pending: &PendingProviders) {
    let specs = std::mem::take(&mut *pending.lock_unpoisoned());
    if let Some(mut store) = lua.app_data_mut::<ProviderStore>() {
        store.clear_plugin(plugin);
        store.0.extend(specs);
    }
}

/// Serde skips function values in tables, so a present callback never reaches
/// this; anything that does is a wrong type.
#[derive(Default)]
struct Callback;

impl<'de> Deserialize<'de> for Callback {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CallbackVisitor;
        impl Visitor<'_> for CallbackVisitor {
            type Value = Callback;
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a function")
            }
            fn visit_unit<E: Error>(self) -> Result<Callback, E> {
                Ok(Callback)
            }
        }
        deserializer.deserialize_any(CallbackVisitor)
    }
}

/// The data fields of a spec. The callback fields are listed only so that
/// `deny_unknown_fields` accepts them; the callbacks themselves are read from
/// the table as functions.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpecFields {
    id: String,
    display_name: String,
    #[serde(default)]
    models: Vec<ModelInfo>,
    #[serde(default)]
    defaults: ModelDefaults,
    #[serde(default)]
    api_prices: Vec<ApiPrice>,
    #[serde(default, rename = "prepare")]
    _prepare: Callback,
    #[serde(default, rename = "discover")]
    _discover: Callback,
    #[serde(default)]
    auth: Vec<AuthMethod>,
    #[serde(default)]
    aliases: Vec<LoginAlias>,
    #[serde(default)]
    config: Vec<ConfigField>,
    #[serde(default)]
    section: Option<String>,
    #[serde(default)]
    docs: Option<ProviderDocs>,
    #[serde(default, rename = "auth_status")]
    _auth_status: Callback,
    #[serde(default, rename = "logout")]
    _logout: Callback,
}

/// A `register_provider` spec. The callbacks are read from the table by hand,
/// the rest goes through [`SpecFields`].
struct ProviderSpecArg {
    fields: SpecFields,
    prepare: Function,
    discover: Option<Function>,
    logins: Vec<Function>,
    auth_status: Option<Function>,
    logout: Option<Function>,
}

/// The `login` of one `auth` entry.
struct AuthLogin(Option<Function>);

impl FromLua for AuthLogin {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        match &value {
            Value::Table(method) => method.get(LOGIN_KEY).map(Self),
            _ => Err(table_expected(&value, AUTH_KEY)),
        }
    }
}

impl FromLua for ProviderSpecArg {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(spec) = &value else {
            return Err(table_expected(&value, SPEC_TYPE));
        };
        reject_unknown_callbacks(spec.pairs(), &CALLBACK_KEYS)
            .map_err(|error| spec_error(error_text(&error)))?;
        let fields: SpecFields =
            from_lua_data(value.clone()).map_err(|error| spec_error(error_text(&error)))?;
        if !valid_id(&fields.id) {
            return Err(spec_error(format!("id {:?} {BAD_ID_ERR}", fields.id)));
        }
        let prepare = spec
            .get::<Option<Function>>(PREPARE_KEY)?
            .ok_or_else(|| spec_error(format!("provider {:?}: prepare is required", fields.id)))?;
        let logins = spec
            .get::<Option<Vec<AuthLogin>>>(AUTH_KEY)?
            .unwrap_or_default()
            .into_iter()
            .zip(&fields.auth)
            .map(|(AuthLogin(login), method)| {
                login.ok_or_else(|| {
                    spec_error(format!("auth method {:?}: login is required", method.id))
                })
            })
            .collect::<LuaResult<_>>()?;
        Ok(Self {
            prepare,
            discover: spec.get(DISCOVER_KEY)?,
            logins,
            auth_status: spec.get(AUTH_STATUS_KEY)?,
            logout: spec.get(LOGOUT_KEY)?,
            fields,
        })
    }
}

/// The id names the provider's credentials file, so it must be a plain file name.
pub(crate) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && !id.starts_with('.')
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ID_PUNCTUATION.contains(c))
}

/// Checks what serde cannot: references between methods and aliases.
fn validate_auth(id: &str, auth: &AuthSpec) -> Result<(), String> {
    let methods: Vec<&str> = auth.methods.iter().map(|method| &*method.id).collect();
    for (i, method) in methods.iter().enumerate() {
        if methods[..i].contains(method) {
            return Err(format!("auth method {method:?} is listed twice"));
        }
    }
    for alias in &auth.aliases {
        if !valid_id(&alias.id) || alias.id == id {
            return Err(format!("alias {:?} {BAD_ALIAS_ERR}", alias.id));
        }
        if !methods.contains(&&*alias.method) {
            return Err(format!(
                "alias {:?} names unknown auth method {:?}",
                alias.id, alias.method
            ));
        }
    }
    Ok(())
}

fn spec_error(message: impl fmt::Display) -> mlua::Error {
    mlua::Error::runtime(format!("register_provider: {message}"))
}

/// Registers a model provider under {ctx}, or under the plugin's root ctx
/// without one. Call it while the plugin loads, such as from a `setup(ctx)`
/// that `init.lua` calls. A provider id belongs to one plugin; registering
/// an id another plugin already owns fails and names both plugins.
///
/// {spec} fields:
///   `id` (string) Required. The provider part of `provider/model` specs,
///   made of ASCII letters, digits, `-`, `_` and `.`, not starting with `.`.
///   `display_name` (string) Required.
///   `models` (table) Model descriptors: `id` plus optional `unlisted_ids`
///   (other ids for the model, which no list shows but a user may still name
///   or allow; excluding `id` excludes them too), `context_window`, `max_output_tokens`, `pricing`, `pricing_schedule`
///   (`{ windows = { { start, end } }, weekdays_only?, multiplier }`, whole
///   UTC hours that scale `pricing` by `multiplier`), `supports_thinking`,
///   `requires_thinking`, `thinking_levels`, `supports_vision`,
///   `max_image_edge` (the longest side of an image, in pixels),
///   `max_image_bytes` (its size before base64), `max_images` (images in one
///   request), `max_request_image_bytes` (all images of one request together,
///   in base64 as they are sent), `supports_fast`, `supports_tool_examples`,
///   `tier`, `free` (offered at no charge, marked in the model picker) and
///   `provider_data`. The first descriptor with a tier is that tier's default.
///   `supports_fast` may be `"pending"` while the provider cannot tell before
///   its discovery answers: a saved or typed `/fast` then waits for the model
///   prepared after discovery.
///   `thinking_levels` says what `stream` sends for each thinking setting:
///   `off`, `adaptive`, `minimal`, `low`, `medium`, `high`, `xhigh` and
///   `max`, every one required, each `"off"`, `"adaptive"` (the request
///   leaves the level to the model), a level or a token count. Its
///   `max_budget` caps a token budget the user types, or is what the budget
///   is ranked against where levels go out by name; without it a budget goes
///   out as typed. Frontends offer the settings that go out as themselves or
///   as a token count, and every setting without `thinking_levels`.
///   `defaults` (table) Optional. `max_image_edge`, `max_image_bytes`,
///   `max_images` and `max_request_image_bytes` for every model whose
///   descriptor leaves them out. What neither declares is 1568 pixels, 3 MiB,
///   100 images and no limit for all images together. The host shrinks an
///   image over the limits and leaves out the oldest images that a request has
///   no room for, in the request alone: the session keeps every image as it
///   came, so another model gets its own limits from the original. Past
///   `max_request_image_bytes` several images leave at once, so that the next
///   ones do not change the start of the request, which is what a provider
///   caches.
///   `api_prices` (table) Optional. `{ id, pricing }` rows with what the
///   models would cost over their vendor's API, for a provider that is paid
///   in another way, such as a subscription. A row also prices every longer id
///   its `id` starts, and the longest one wins, so models that the provider no
///   longer lists keep a price. Makima only estimates with these, as `makima
///   stats` does for usage without a recorded cost. They never become the
///   cost of a turn, and a model's own `pricing` goes first.
///   `prepare` (function) Required. `prepare(ctx, model, config)` returns an
///   instance for one model descriptor, optionally followed by an adjusted
///   descriptor with the same id, or nil plus an error. `config` is the
///   provider's `providers.toml` section as a table, read at each call.
///   `discover` (function) Optional. `discover(ctx, config, refresh)`
///   returns the descriptors the provider offers now. `refresh` is true when
///   the user asked to bypass caches (`makima models --refresh`).
///   `config` (table) Optional. `providers.toml` fields asked before login:
///   `{ key, prompt, default?, secret?, optional?, choices? }`, where
///   `choices` is a list of `{ id, label, detail? }`. Each answer is saved
///   as a text field of the provider's section, such as `base_url`.
///   `auth` (table) Login methods: `{ id, label, login }`.
///   `login(ctx, ui, config)` gets a `makima.provider.LoginUi` and the
///   provider's section with this login's answers applied, not yet saved.
///   It returns a truthy value, optionally a table with `model` to choose
///   the default model, or nil plus an error.
///   `aliases` (table) Optional. `{ id, label, method }` names that log in
///   with a preset method.
///   `section` (string) Optional. The heading the provider is listed under
///   in the login picker, after the providers without one.
///   `auth_status` (function) Optional. `auth_status(ctx, config)` returns
///   `{ state, detail? }`, where `state` is `saved`, `env`, `configured`,
///   `missing` (known to be logged out) or `failed` (the check could not
///   tell; `detail` says why, for the log and the user). It must work without
///   credentials. The provider's models are listed only while the state is
///   `saved`, `env` or `configured`, so it must not report `missing` when a
///   request would work. Without it, the provider counts as logged in while its credentials
///   file exists, or always when it has no login method.
///   `logout` (function) Optional. `logout(ctx)`. Without it, logout
///   deletes the credentials file.
///   `docs` (table) Optional. What the providers reference page says
///   beyond models, login methods and config fields: `env` (the
///   environment variables it reads), `endpoint` (its default endpoint) and
///   `notes` (Markdown). Providers without it are left off that page.
///
/// Config is saved and the default model chosen only after `login`
/// succeeds and `auth_status` no longer reports `missing`.
///
/// Callbacks receive a provider `makima.Ctx` derived from {ctx}: `id`, `send`
/// (`makima.net.send` with the `[provider]` connect, low-speed and stream
/// timeouts as defaults) and `credentials` (the provider's
/// `makima.credentials.Store`); `makima.credentials.open` reaches {ctx}'s plugin
/// stores through it. Only the registering plugin's callbacks receive it, so
/// a provider id's credentials belong to the plugin that registered it. An instance has
/// `stream(ctx, request, emit)` and optionally `fetch_usage(ctx)`,
/// `refresh_auth(ctx)`, `reload_auth(ctx)`, `rotate_key(ctx)`,
/// `end_conversation(ctx, conversation_id, reason)`, `key_count` (a
/// number, or a function read at prepare and after each `reload_auth` or
/// `refresh_auth`, for a pool those can change) and
/// `request_delivery_marker`. `request` has `model`
/// (`id`, `max_output_tokens`, `context_window` and the descriptor's
/// `provider_data` as discovery last gave it), `system`, `messages`,
/// `tools`, `thinking`, `fast`, `session_id` and `invocation`
/// (`conversation_id`, `operation_id`, `attempt`, `purpose`, `agent_id`,
/// `previous`, `cwd`). `cwd` is the agent's working directory. `purpose` is
/// `compaction` for the requests of the temporary agents a compaction strategy
/// runs, `temporary` for those of any other temporary agent and `agent`
/// otherwise. A temporary agent's conversation ends with it and is never
/// resumed. `previous` is `{ id, relation, shared }` on every request of
/// a conversation started from another: `relation` is `continues` (after a
/// cancel, rewind or resend) or `branches` (a fork or compaction summary), and
/// the first `shared` messages equal those of the last request
/// sent under `id`. `max_output_tokens` is what the model declares. `reason`
/// is `cancelled`, `closed`, `compacted` or `rewound`; the host never uses an
/// ended conversation id again, but a successor may name a `cancelled` or
/// `rewound` one in `previous`. `emit(event)` takes `{ type = "text_delta", text }`
/// and the other provider events, and returns false once the call is over.
/// `stream` returns `{ message, usage, stop_reason }`. A failure returns nil
/// plus an error: `{ kind = "config", message }` is a configuration error,
/// such as a missing key or setting, and is not retried; a table with
/// `status`, `message` and optional `retry_after` seconds is an API error;
/// anything else is a transport error. `overflow = true` on an API error says
/// the request does not fit the model's context. The host never retries such
/// an error, whatever `retry` says, and does not compact because of it: the
/// turn fails with the error kind `context_overflow`. A compaction strategy
/// gets that kind from `AgentTurn:wait` when a request of its helper does not
/// fit, and can try again with less. Any other error is retried only when it
/// names `retry`: `rate_limit`, `transient`, `connect`, `timeout` or `none`.
/// The bundled `http.classify` names it from the status or the
/// `makima.net.send` failure. A bare string and a raised error are not
/// retried. Every callback that returns nil plus an error follows these
/// rules.
///
/// The host links a successor to a conversation, and ends it with
/// `end_conversation`, only once a request under it was delivered: handed to
/// a server that may now hold state for it. `request_delivery_marker`
/// decides when that is. With `"auto"`, the default, a request is delivered
/// at its first accepted `emit`. With `"manual"` the provider decides alone,
/// and `emit` never delivers. In both, `ctx.mark_request_delivery()`, which
/// only `stream`'s ctx has, delivers the request at once and returns true;
/// once the call is over it returns false, and the provider must then not
/// send the request. A successful return always delivers; a manual provider
/// that never marked gets a warning in the log, and a failure without a mark
/// stays undelivered. Delivery holds across the retries of a request. A
/// provider whose server keeps state per conversation should mark right
/// before it sends the model request, since a failure or cancel before the
/// first event would otherwise leave that state behind.
///
/// @param ctx makima.Ctx? The ctx to register under; omit it for the plugin's root ctx.
/// @param spec table Required. Provider definition (see above).
/// @return
/// @example
/// makima.api.register_provider({
///   id = "echo",
///   display_name = "Echo",
///   models = { { id = "echo-1", tier = "strong" } },
///   auth = {
///     { id = "api_key", label = "API key", login = function(ctx, ui, config)
///       local key, err = ui:input("API key", true)
///       if not key then return nil, err end
///       return ctx.credentials:write({ api_key = key })
///     end },
///   },
///   prepare = function(ctx, model, config)
///     return {
///       stream = function(ctx, request, emit)
///         emit({ type = "text_delta", text = "hi" })
///         return {
///           message = { role = "assistant", content = { { type = "text", text = "hi" } } },
///           stop_reason = "end_turn",
///         }
///       end,
///     }
///   end,
/// })
#[lua_fn]
fn register_provider(
    lua: &Lua,
    #[ctx] pending: PendingProviders,
    #[ctx] plugin: Arc<str>,
    #[ctx] root: PluginCtx,
    ctx: Option<Value>,
    spec: Option<Value>,
) -> LuaResult<()> {
    require_plugin_load(lua, &plugin, "register_provider")?;
    let (ctx, spec) = match (ctx, spec) {
        (Some(spec), None) if spec.is_table() => (root, spec),
        (Some(Value::UserData(ctx)), Some(spec)) if spec.is_table() => {
            (ctx.borrow::<Ctx>()?.plugin().clone(), spec)
        }
        _ => return Err(spec_error(BAD_ARGS_ERR)),
    };
    let ProviderSpecArg {
        fields,
        prepare,
        discover,
        logins,
        auth_status,
        logout,
    } = ProviderSpecArg::from_lua(spec, lua)?;
    let auth = AuthSpec {
        methods: fields.auth,
        aliases: fields.aliases,
        config: fields.config,
        section: fields.section,
    };
    validate_auth(&fields.id, &auth).map_err(spec_error)?;
    for (index, alias) in auth.aliases.iter().enumerate() {
        if auth.aliases[..index]
            .iter()
            .any(|other| other.id == alias.id)
        {
            return Err(spec_error(format!("alias {:?} is listed twice", alias.id)));
        }
    }

    let mut pending = pending.lock_unpoisoned();
    let owner = lua
        .app_data_ref::<ProviderStore>()
        .and_then(|store| store.foreign_owner(&fields.id, &plugin))
        .or_else(|| {
            pending
                .iter()
                .find(|spec| {
                    *spec.id == *fields.id
                        || spec.auth.aliases.iter().any(|alias| alias.id == fields.id)
                })
                .map(|spec| Arc::clone(&spec.plugin))
        });
    if let Some(owner) = owner {
        let origin = (*owner != *plugin).then(|| format!(" from plugin {plugin:?}"));
        return Err(spec_error(format!(
            "provider {:?}{} is already registered by plugin {owner:?}",
            fields.id,
            origin.as_deref().unwrap_or_default()
        )));
    }
    for alias in &auth.aliases {
        let owner = lua
            .app_data_ref::<ProviderStore>()
            .and_then(|store| store.foreign_owner(&alias.id, &plugin))
            .or_else(|| {
                pending
                    .iter()
                    .find(|spec| {
                        *spec.id == *alias.id
                            || spec.auth.aliases.iter().any(|other| other.id == alias.id)
                    })
                    .map(|spec| Arc::clone(&spec.plugin))
            });
        if let Some(owner) = owner {
            let origin = (*owner != *plugin).then(|| format!(" from plugin {plugin:?}"));
            return Err(spec_error(format!(
                "alias {:?}{} is already registered by plugin {owner:?}",
                alias.id,
                origin.as_deref().unwrap_or_default()
            )));
        }
    }
    pending.push(ProviderSpec {
        plugin,
        id: fields.id.into(),
        display_name: fields.display_name.into(),
        models: fields.models,
        defaults: fields.defaults,
        api_prices: fields.api_prices,
        prepare,
        discover,
        auth,
        logins,
        auth_status,
        logout,
        docs: fields.docs,
        ctx,
    });
    Ok(())
}

/// Read `providers.toml`: the section of provider {id}, or every section by
/// provider id when {id} is nil. The file is read at each call, so a section
/// saved earlier in the session is seen. A malformed file is logged and
/// treated as empty because this API may run during an active session. A
/// section has the fields a provider's `config` argument has. Use it for a
/// setting another provider's section holds.
///
/// @param id string? Provider id.
/// @return (table?) The section, nil when there is none, or every section.
/// @example
/// local opencode = makima.api.provider_config("opencode") or {}
/// for id, section in pairs(makima.api.provider_config()) do print(id, section.protocol) end
#[lua_fn(guard = Env)]
fn provider_config(lua: &Lua, id: Option<String>) -> LuaResult<Value> {
    let config = ProvidersConfig::load_or_default_from(&host_providers_file(lua));
    match id {
        Some(id) => config
            .get(&id)
            .map_or(Ok(Value::Nil), |def| to_lua(lua, def)),
        None => to_lua(lua, &config.providers),
    }
}

/// Read every `providers.toml` section while registering providers. Unlike
/// `provider_config`, malformed TOML is fatal so startup cannot silently
/// continue with an empty provider registry. This function is only available
/// while the calling plugin is loading.
///
/// @return table Sections by provider id.
#[lua_fn(guard = Env)]
fn startup_provider_config(lua: &Lua, #[ctx] plugin: Arc<str>) -> LuaResult<Value> {
    require_plugin_load(lua, &plugin, "startup_provider_config")?;
    let config = ProvidersConfig::load_from(&host_providers_file(lua));
    to_lua(lua, &config.providers)
}

/// Save {section} as provider {id}'s `providers.toml` section, replacing
/// any section it had. Fields the file does not know are dropped. Fails
/// without touching the file when it does not parse.
///
/// @param id string Provider id.
/// @param section table Fields such as `protocol`, `base_url` and `api_key_env`.
/// @return (boolean?, string?) true, or nil plus an error.
/// @example
/// makima.api.save_provider_config("my-llm", { protocol = "openai", base_url = "http://localhost:8000/v1" })
#[lua_fn(guard = FsWrite)]
fn save_provider_config(lua: &Lua, id: String, section: Value) -> LuaResult<Pair<bool>> {
    if !valid_id(&id) {
        return Ok((None, Some(format!("id {id:?} {BAD_ID_ERR}"))));
    }
    let def: ProviderDef = try_pair!(from_lua(section));
    let path = host_providers_file(lua);
    let mut config = try_pair!(ProvidersConfig::try_load_from(&path));
    config.upsert(id, def);
    try_pair!(config.save_to(&path));
    Ok((Some(true), None))
}

/// The names the provider host reads in what a provider returns, and the
/// error texts `makima.net.send` fails with, so providers never spell them
/// by hand.
///
/// @return table `config_kind` (the `kind` of an error only the user can fix),
/// `retry` (each retry class an error may name, by name), `delivery` (the
/// `request_delivery_marker` values `auto` and `manual`) and `send_errors`
/// (`connect`, which starts the error of a connection never made, and
/// `idle_timeout`, the error of a stalled read).
/// @example
/// local contract = makima.api.provider_contract()
/// return { kind = contract.config_kind, message = "set OPENAI_API_KEY" }
#[lua_fn]
fn provider_contract(lua: &Lua) -> LuaResult<Value> {
    let names = |names: &[&'static str]| names.iter().map(|name| (*name, *name)).collect();
    let retry: Vec<&'static str> = crate::provider::RETRY_CLASSES
        .iter()
        .map(|(name, _)| *name)
        .collect();
    to_lua(
        lua,
        &ProviderContract {
            config_kind: crate::provider::CONFIG_KIND,
            retry: names(&retry),
            delivery: names(&[
                crate::provider::DELIVERY_MARKER_AUTO,
                crate::provider::DELIVERY_MARKER_MANUAL,
            ]),
            send_errors: SendErrors {
                connect: crate::api::net::send::CONNECT_FAILED_ERR,
                idle_timeout: crate::api::net::send::IDLE_TIMEOUT_ERR,
            },
        },
    )
}

#[derive(Serialize)]
struct ProviderContract {
    config_kind: &'static str,
    retry: BTreeMap<&'static str, &'static str>,
    delivery: BTreeMap<&'static str, &'static str>,
    send_errors: SendErrors,
}

#[derive(Serialize)]
struct SendErrors {
    connect: &'static str,
    idle_timeout: &'static str,
}

lua_table! {
    extend "makima.api" => pub(crate) fn add_provider_fn(
        pending: PendingProviders,
        plugin: Arc<str>,
        root: PluginCtx,
        perms: &PluginPermissions
    ), DOCS [
        register_provider(pending, plugin, root),
        provider_config(perms),
        startup_provider_config(perms, plugin),
        save_provider_config(perms),
        provider_contract,
    ]
}

#[cfg(test)]
mod tests {
    use mlua::{FromLua, Lua, Value};

    use super::ProviderSpecArg;

    const MISSPELLED_CALLBACK_ERR: &str =
        "unknown field `discovr`, callbacks are `prepare`, `discover`, `auth_status`, `logout`";

    fn decode(lua: &Lua, extra: &str) -> mlua::Result<ProviderSpecArg> {
        let spec: Value = lua
            .load(format!(
                "return {{ id = 'acme', display_name = 'Acme', prepare = function() end, {extra} }}"
            ))
            .eval()
            .unwrap();
        ProviderSpecArg::from_lua(spec, lua)
    }

    #[test]
    fn declared_callbacks_are_accepted() {
        let lua = Lua::new();
        assert!(decode(&lua, "discover = function() end").is_ok());
    }

    #[test]
    fn misspelled_callback_is_rejected() {
        let lua = Lua::new();
        let error = decode(&lua, "discovr = function() end").err().unwrap();
        assert!(
            error.to_string().contains(MISSPELLED_CALLBACK_ERR),
            "{error}"
        );
    }
}
