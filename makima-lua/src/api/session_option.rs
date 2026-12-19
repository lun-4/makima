use makima_domain::LockExt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use makima_agent::session::coordinator::{
    SessionCoordinatorError, SessionOptionCatalog, settable_builtin_definitions,
};
use makima_agent::session::options::{
    SessionOptionCategory, SessionOptionDefinition, SessionOptionError, SessionOptionOwner,
    SessionOptionState, SessionOptionValue,
};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{FromLua, Function, Lua, MultiValue, Result as LuaResult, Value};
use serde::{Deserialize, Serialize};

use crate::api::util::lua_serde::{
    error_text, from_lua_data, reject_unknown_callbacks, table_expected, to_lua,
};

const SPEC_TYPE: &str = "session option spec";
const VALIDATE_KEY: &str = "validate";
const CALLBACK_KEYS: [&str; 1] = [VALIDATE_KEY];
const UNKNOWN_ID: &str = "<unknown>";
const BUILTIN_OWNER: &str = "builtin";
const VALIDATION_REENTRANT_ERR: &str = "session option validation is already in progress";

#[derive(Clone)]
pub(crate) struct PendingSessionOptions {
    plugin: Arc<str>,
    generation: u64,
    definitions: Arc<Mutex<Vec<SessionOptionDefinition>>>,
    validators: Arc<Mutex<BTreeMap<Arc<str>, Function>>>,
}

#[derive(Default)]
pub(crate) struct SessionOptionStore {
    generations: BTreeMap<Arc<str>, u64>,
}

#[derive(Default)]
pub(crate) struct SessionOptionValidators(BTreeMap<(Arc<str>, u64, Arc<str>), Function>);

pub(crate) struct SessionOptionValidation(Arc<AtomicBool>);

impl Default for SessionOptionValidation {
    fn default() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }
}

struct ValidationGuard(Arc<AtomicBool>);

impl Drop for ValidationGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl PendingSessionOptions {
    pub(crate) fn new(plugin: Arc<str>, generation: u64) -> Self {
        Self {
            plugin,
            generation,
            definitions: Arc::default(),
            validators: Arc::default(),
        }
    }

    pub(crate) fn definitions(&self) -> Vec<SessionOptionDefinition> {
        self.definitions.lock_unpoisoned().clone()
    }

    pub(crate) fn validators(&self) -> BTreeMap<Arc<str>, Function> {
        self.validators.lock_unpoisoned().clone()
    }

    pub(crate) fn insert_validator(&self, id: Arc<str>, function: Function) {
        self.validators.lock_unpoisoned().insert(id, function);
    }
}

impl SessionOptionStore {
    pub(crate) fn next_generation(&self, plugin: &str) -> u64 {
        self.generations.get(plugin).copied().unwrap_or(0) + 1
    }

    pub(crate) fn commit(&mut self, plugin: Arc<str>, generation: u64) {
        self.generations.insert(plugin, generation);
    }

    pub(crate) fn committed(&self, plugin: &str) -> Option<u64> {
        self.generations.get(plugin).copied()
    }

    pub(crate) fn invalidate(&mut self, plugin: &str) {
        if let Some(generation) = self.generations.get_mut(plugin) {
            *generation += 1;
        }
    }
}

fn spec_error(id: &str, message: impl AsRef<str>) -> mlua::Error {
    mlua::Error::runtime(format!(
        "register_session_option: option {id:?}: {}",
        message.as_ref()
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionOptionFields {
    id: Option<String>,
    name: Option<String>,
    description: Option<String>,
    category: Option<String>,
    #[serde(default)]
    values: Vec<SessionOptionValue>,
    initial_value: Option<String>,
    #[serde(default)]
    persistent: bool,
}

/// `register_session_option` spec; `validate` is a function, read by hand.
struct SessionOptionDef {
    fields: SessionOptionFields,
    validate: Option<Function>,
}

impl FromLua for SessionOptionDef {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(spec) = &value else {
            return Err(table_expected(&value, SPEC_TYPE));
        };
        let validate = spec.get(VALIDATE_KEY)?;
        reject_unknown_callbacks(spec.pairs(), &CALLBACK_KEYS)
            .map_err(|error| spec_error(UNKNOWN_ID, error_text(&error)))?;
        let fields =
            from_lua_data(value).map_err(|error| spec_error(UNKNOWN_ID, error_text(&error)))?;
        Ok(Self { fields, validate })
    }
}

fn required(value: Option<String>, id: &str, key: &str) -> LuaResult<Arc<str>> {
    value
        .filter(|value| !value.is_empty())
        .map(Arc::from)
        .ok_or_else(|| spec_error(id, format!("{key} is required")))
}

fn required_category(category: Option<String>, id: &str) -> LuaResult<SessionOptionCategory> {
    match required(category, id, "category")?.as_ref() {
        "model" => Ok(SessionOptionCategory::Model),
        "mode" => Ok(SessionOptionCategory::Mode),
        category => Err(spec_error(id, format!("unknown category {category:?}"))),
    }
}

fn validate_values(
    values: Vec<SessionOptionValue>,
    id: &str,
) -> LuaResult<Arc<[SessionOptionValue]>> {
    if values.is_empty() {
        return Err(spec_error(id, "values must not be empty"));
    }
    for value in &values {
        if value.value.is_empty() {
            return Err(spec_error(id, "value is required"));
        }
        if value.name.is_empty() {
            return Err(spec_error(id, "name is required"));
        }
    }
    let unique = values
        .iter()
        .map(|value| value.value.as_ref())
        .collect::<BTreeSet<_>>();
    if unique.len() != values.len() {
        return Err(spec_error(id, "value ids must be unique"));
    }
    Ok(values.into())
}

fn parse_definition(
    pending: &PendingSessionOptions,
    spec: SessionOptionDef,
) -> LuaResult<(SessionOptionDefinition, Option<Function>)> {
    let fields = spec.fields;
    let id = required(fields.id, UNKNOWN_ID, "id")?;
    let category = required_category(fields.category, &id)?;
    let definition = SessionOptionDefinition {
        id: Arc::clone(&id),
        owner: SessionOptionOwner::Plugin {
            plugin: Arc::clone(&pending.plugin),
            generation: pending.generation,
        },
        name: required(fields.name, &id, "name")?,
        description: required(fields.description, &id, "description")?,
        category,
        values: validate_values(fields.values, &id)?,
        free_value: None,
        initial_value: required(fields.initial_value, &id, "initial_value")?,
        persistent: fields.persistent,
    };
    definition
        .validate()
        .map_err(|error| spec_error(&id, error.to_string()))?;
    Ok((definition, spec.validate))
}

fn validation_guard(lua: &Lua) -> Result<ValidationGuard, SessionOptionError> {
    let state = if let Some(state) = lua
        .app_data_ref::<SessionOptionValidation>()
        .map(|state| Arc::clone(&state.0))
    {
        state
    } else {
        lua.set_app_data(SessionOptionValidation::default());
        Arc::clone(
            &lua.app_data_ref::<SessionOptionValidation>()
                .expect("session validation state was just installed")
                .0,
        )
    };
    state
        .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
        .map(|_| ValidationGuard(state))
        .map_err(|_| SessionOptionError::CallbackFailed(Arc::from(VALIDATION_REENTRANT_ERR)))
}

fn validator_for(lua: &Lua, plugin: &str, generation: u64, id: &str) -> Option<Function> {
    lua.app_data_ref::<SessionOptionValidators>()
        .and_then(|validators| {
            validators
                .0
                .get(&(Arc::from(plugin), generation, Arc::from(id)))
                .cloned()
        })
}

pub(crate) fn ensure_validation_not_in_progress(lua: &Lua) -> Result<(), SessionOptionError> {
    let in_progress = lua
        .app_data_ref::<SessionOptionValidation>()
        .is_some_and(|state| state.0.load(Ordering::Acquire));
    if in_progress {
        Err(SessionOptionError::CallbackFailed(Arc::from(
            VALIDATION_REENTRANT_ERR,
        )))
    } else {
        Ok(())
    }
}

pub(crate) fn validate_option_value(
    lua: &Lua,
    option: &SessionOptionState,
    value: &str,
) -> Result<(), SessionOptionError> {
    match &option.definition.owner {
        SessionOptionOwner::Builtin => Ok(()),
        SessionOptionOwner::Plugin { plugin, generation } => {
            validate_value(lua, plugin, *generation, &option.definition.id, value)
        }
    }
}

fn validate_function(lua: &Lua, function: Function, value: &str) -> Result<(), SessionOptionError> {
    let _guard = validation_guard(lua)?;
    let mut values: MultiValue = function
        .call((value,))
        .map_err(|error| SessionOptionError::CallbackFailed(Arc::from(error.to_string())))?;
    match values.pop_front() {
        Some(Value::Boolean(true)) => Ok(()),
        Some(Value::Boolean(false)) | Some(Value::Nil) | None => {
            let message = values
                .pop_front()
                .and_then(|value| match value {
                    Value::String(message) => {
                        message.to_str().ok().map(|message| message.to_owned())
                    }
                    _ => None,
                })
                .unwrap_or_else(|| "validator rejected value".to_owned());
            Err(SessionOptionError::CallbackFailed(Arc::from(message)))
        }
        Some(Value::String(message)) => Err(SessionOptionError::CallbackFailed(Arc::from(
            message
                .to_str()
                .map_or_else(|_| "validator rejected value".to_owned(), |s| s.to_owned()),
        ))),
        _ => Err(SessionOptionError::CallbackFailed(Arc::from(
            "validator rejected value",
        ))),
    }
}

fn validate_value(
    lua: &Lua,
    plugin: &str,
    generation: u64,
    id: &str,
    value: &str,
) -> Result<(), SessionOptionError> {
    let Some(function) = validator_for(lua, plugin, generation, id) else {
        return Ok(());
    };
    validate_function(lua, function, value)
}

/// Registers one selectable session option owned by the loading plugin.
///
/// The `id` must use the plugin namespace, such as `bash.auto_mode`. Global
/// `init.lua` uses `makima_init.global.*`, and project `init.lua` uses
/// `makima_init.project.*`. Core owns
/// unqualified ids. The definition supplies `name`, `description`, `category`,
/// an ordered non-empty `values` list, and `initial_value`. Set `persistent` to
/// retain each session's value across reloads.
///
/// An optional synchronous `validate(value)` callback returns `true` to accept
/// the candidate. It returns `false, message` or raises an error to reject it.
/// Rejection leaves every session and the active plugin generation unchanged.
/// Validation cannot yield or mutate session options.
///
/// Compatible plugin replacement retains current session values. Read a
/// value through `Agent:config(ctx).options[id]` and change it with
/// `Agent:set_option(ctx, id, value)`.
///
/// @param spec table Session option definition and optional validation callback.
/// @return
#[lua_fn]
fn register_session_option(
    lua: &Lua,
    #[ctx] pending: PendingSessionOptions,
    spec: SessionOptionDef,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &pending.plugin, "register_session_option")?;
    let (definition, validator) = parse_definition(&pending, spec)?;
    let mut definitions = pending.definitions.lock_unpoisoned();
    if definitions
        .iter()
        .any(|current| current.id == definition.id)
    {
        return Err(spec_error(
            &definition.id,
            "option id registered more than once",
        ));
    }
    let id = Arc::clone(&definition.id);
    definitions.push(definition);
    drop(definitions);
    if let Some(validator) = validator {
        pending.insert_validator(id, validator);
    }
    Ok(())
}

/// Lists the definitions of every option `Agent:set_option` accepts: the
/// built-in `workflow` and `yolo` toggles and every plugin's options. The
/// per-agent `compaction` option is not listed: it takes any strategy name
/// `makima.compaction.register` registered. A session's current values are in
/// `Agent:config(ctx).options`.
///
/// @return table Array of `{id, name, description, category, values, owner, persistent}`, where `values` is an array of `{value, name}` and `owner` is "builtin" or the plugin name.
/// @example
/// for _, option in ipairs(makima.api.get_session_options()) do
///   print(option.id, option.name)
/// end
#[lua_fn]
fn get_session_options(lua: &Lua) -> LuaResult<Value> {
    let plugins = lua
        .app_data_ref::<SessionOptionCatalog>()
        .map(|catalog| catalog.definitions())
        .unwrap_or_default();
    let definitions: Vec<SessionOptionDefinition> = settable_builtin_definitions()
        .into_iter()
        .chain(plugins)
        .collect();
    let infos: Vec<SessionOptionInfo<'_>> =
        definitions.iter().map(SessionOptionInfo::from).collect();
    to_lua(lua, &infos)
}

#[derive(Serialize)]
struct SessionOptionInfo<'a> {
    id: &'a str,
    name: &'a str,
    description: &'a str,
    category: SessionOptionCategory,
    persistent: bool,
    owner: &'a str,
    values: &'a [SessionOptionValue],
}

impl<'a> From<&'a SessionOptionDefinition> for SessionOptionInfo<'a> {
    fn from(definition: &'a SessionOptionDefinition) -> Self {
        Self {
            id: &definition.id,
            name: &definition.name,
            description: &definition.description,
            category: definition.category,
            persistent: definition.persistent,
            owner: match &definition.owner {
                SessionOptionOwner::Builtin => BUILTIN_OWNER,
                SessionOptionOwner::Plugin { plugin, .. } => plugin,
            },
            values: &definition.values,
        }
    }
}

lua_table! {
    extend "makima.api" => pub(crate) fn add_session_option_fn(
        pending: PendingSessionOptions
    ), DOCS [register_session_option(pending), get_session_options]
}

pub(crate) async fn commit_catalog(
    lua: &Lua,
    catalog: &SessionOptionCatalog,
    pending: &PendingSessionOptions,
) -> Result<(), String> {
    let validators = pending.validators();
    match catalog
        .replace_plugin_options_with_validator(
            Arc::clone(&pending.plugin),
            pending.definitions(),
            |_, id, value| {
                let lua = lua.clone();
                let plugin = Arc::clone(&pending.plugin);
                let generation = pending.generation;
                let validator = validators.get(&id).cloned();
                async move {
                    let Some(validator) = validator else {
                        return Ok(());
                    };
                    validate_function(&lua, validator, value.as_ref()).map_err(|error| {
                        SessionCoordinatorError::Option(SessionOptionError::CallbackFailed(
                            Arc::from(format!(
                                "{plugin} generation {generation}, option {id}: {error}"
                            )),
                        ))
                    })
                }
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(error @ SessionCoordinatorError::OptionsInstalled(_)) => {
            tracing::warn!(plugin = %pending.plugin, %error);
            Ok(())
        }
        Err(error) => Err(error.to_string()),
    }
}

pub(crate) fn activate_pending(lua: &Lua, pending: &PendingSessionOptions) {
    if let Some(mut active) = lua.app_data_mut::<SessionOptionValidators>() {
        active
            .0
            .retain(|(plugin, _, _), _| plugin != &pending.plugin);
        for (id, validator) in pending.validators() {
            active.0.insert(
                (Arc::clone(&pending.plugin), pending.generation, id),
                validator,
            );
        }
    }
}

pub(crate) async fn restore(
    catalog: &SessionOptionCatalog,
    plugin: &str,
    definitions: Vec<SessionOptionDefinition>,
) -> Result<(), String> {
    catalog
        .replace_plugin_options(plugin, definitions)
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub(crate) async fn unload(
    lua: &Lua,
    catalog: &SessionOptionCatalog,
    plugin: &str,
) -> Result<(), SessionCoordinatorError> {
    let result = catalog
        .replace_plugin_options(plugin, Vec::new())
        .await
        .map(|_| ());
    if matches!(
        &result,
        Ok(()) | Err(SessionCoordinatorError::OptionsInstalled(_))
    ) {
        if let Some(mut validators) = lua.app_data_mut::<SessionOptionValidators>() {
            validators
                .0
                .retain(|(owner, _, _), _| owner.as_ref() != plugin);
        }
        if let Some(mut store) = lua.app_data_mut::<SessionOptionStore>() {
            store.invalidate(plugin);
        }
    }
    result
}

#[cfg(test)]
mod tests {

    use makima_agent::SessionMailbox;
    use makima_agent::session::coordinator::{
        SessionCheckpoint, SessionCoordinatorHandle, SessionCoordinatorParams,
        builtin_option_definitions,
    };
    use makima_domain::ModelId;
    use makima_domain::id::MakimaId;
    use makima_storage::checkpoint::{CheckpointWriter, ClaimingWriter};
    use mlua::Table;
    use test_case::test_case;

    use super::*;

    async fn commit_pending(
        lua: &Lua,
        catalog: &SessionOptionCatalog,
        pending: &PendingSessionOptions,
    ) -> Result<(), String> {
        commit_catalog(lua, catalog, pending).await?;
        activate_pending(lua, pending);
        Ok(())
    }

    fn coordinator(id: MakimaId, catalog: &SessionOptionCatalog) -> SessionCoordinatorHandle {
        let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = ClaimingWriter::accept_all();
        SessionCoordinatorHandle::register(SessionCoordinatorParams {
            session_id: id,
            catalog: catalog.clone(),
            definitions: builtin_option_definitions(
                &ModelId::new("test", "model"),
                [ModelId::new("test", "model")],
                false,
                false,
                false,
                makima_agent::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::default(),
            checkpoint,
            mailbox: SessionMailbox::new(id),
        })
        .unwrap()
    }

    fn option_spec(lua: &Lua) -> Table {
        lua.load(
            r#"return {
                id = "test.choice",
                name = "Choice",
                description = "Test choice",
                category = "mode",
                values = {
                    { value = "a", name = "A" },
                    { value = "b", name = "B" },
                },
                initial_value = "a",
                persistent = true,
            }"#,
        )
        .eval()
        .unwrap()
    }

    #[test]
    fn generations_remain_monotonic_across_unload_and_reload() {
        let mut store = SessionOptionStore::default();
        let plugin = Arc::from("test");

        let first = store.next_generation(&plugin);
        store.commit(Arc::clone(&plugin), first);
        store.invalidate(&plugin);
        let reloaded = store.next_generation(&plugin);
        store.commit(plugin, reloaded);

        assert!(reloaded > first);
    }

    #[test]
    fn listing_has_the_settable_builtins_then_plugin_options() {
        smol::block_on(async {
            let catalog = SessionOptionCatalog::default();
            let lua = Lua::new();
            lua.set_app_data(crate::runtime::LoadingPlugin(Arc::from("test"), 1));
            lua.set_app_data(SessionOptionValidators::default());
            lua.set_app_data(catalog.clone());
            let pending = PendingSessionOptions::new(Arc::from("test"), 1);
            let api = lua.create_table().unwrap();
            add_session_option_fn(&api, &lua, pending.clone()).unwrap();
            lua.globals().set("api", api).unwrap();
            lua.globals().set("spec", option_spec(&lua)).unwrap();
            lua.load("api.register_session_option(spec)")
                .exec()
                .unwrap();
            commit_pending(&lua, &catalog, &pending).await.unwrap();

            let ids: Vec<String> = lua
                .load(
                    "local ids = {} for _, o in ipairs(api.get_session_options()) do ids[#ids + 1] = o.id .. '@' .. o.owner end return ids",
                )
                .eval::<Vec<String>>()
                .unwrap();
            assert_eq!(
                ids,
                ["yolo@builtin", "workflow@builtin", "test.choice@test"]
            );
        });
    }

    /// The validated set `Agent:set_option` runs once it has the session.
    async fn set_choice(
        lua: &Lua,
        session: &SessionCoordinatorHandle,
        value: &str,
    ) -> Result<(), String> {
        let snapshot = session.read().options();
        let option = snapshot
            .options
            .iter()
            .find(|option| option.definition.id.as_ref() == "test.choice")
            .unwrap();
        validate_option_value(lua, option, value).map_err(|error| error.to_string())?;
        session
            .set_option_if_version(
                Arc::from("test.choice"),
                Arc::from(value),
                Some(snapshot.version),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    #[test]
    fn validator_failure_preserves_sessions_and_previous_generation() {
        smol::block_on(async {
            let first_id = MakimaId::generate();
            let second_id = MakimaId::generate();
            let catalog = SessionOptionCatalog::default();
            let first = coordinator(first_id, &catalog);
            let second = coordinator(second_id, &catalog);
            let lua = Lua::new();
            lua.set_app_data(crate::runtime::LoadingPlugin(Arc::from("test"), 1));
            lua.set_app_data(SessionOptionStore::default());
            lua.set_app_data(SessionOptionValidators::default());
            lua.set_app_data(SessionOptionValidation::default());
            lua.globals().set("first", first_id.to_string()).unwrap();
            lua.globals().set("second", second_id.to_string()).unwrap();

            let pending = PendingSessionOptions::new(Arc::from("test"), 1);
            let api = lua.create_table().unwrap();
            add_session_option_fn(&api, &lua, pending.clone()).unwrap();
            lua.globals().set("api", api).unwrap();
            let spec = option_spec(&lua);
            lua.globals().set("reject", false).unwrap();
            spec.set(
                "validate",
                lua.load(
                    r#"function(value)
                        if reject then return false, "value rejected" end
                        return true
                    end"#,
                )
                .eval::<Function>()
                .unwrap(),
            )
            .unwrap();
            lua.globals().set("spec", spec).unwrap();
            lua.load("api.register_session_option(spec)")
                .exec()
                .unwrap();
            commit_pending(&lua, &catalog, &pending).await.unwrap();
            lua.app_data_mut::<SessionOptionStore>()
                .unwrap()
                .commit(Arc::from("test"), 1);

            lua.globals().set("reject", true).unwrap();
            let error = set_choice(&lua, &first, "b").await.unwrap_err();
            assert!(
                error.contains("value rejected"),
                "unexpected validator error: {error}"
            );
            for session in [&first, &second] {
                assert_eq!(
                    session
                        .read()
                        .options()
                        .options
                        .iter()
                        .find(|option| option.definition.id.as_ref() == "test.choice")
                        .unwrap()
                        .current_value
                        .as_ref(),
                    "a"
                );
            }

            let next = PendingSessionOptions::new(Arc::from("test"), 2);
            let next_api = lua.create_table().unwrap();
            add_session_option_fn(&next_api, &lua, next.clone()).unwrap();
            lua.globals().set("next_api", next_api).unwrap();
            let next_spec = option_spec(&lua);
            next_spec.set("initial_value", "b").unwrap();
            next_spec
                .set(
                    "values",
                    lua.load(r#"{{ value = "b", name = "B" }}"#)
                        .eval::<Table>()
                        .unwrap(),
                )
                .unwrap();
            next_spec
                .set(
                    "validate",
                    lua.load(r#"function() return false, "replacement rejected" end"#)
                        .eval::<Function>()
                        .unwrap(),
                )
                .unwrap();
            lua.globals().set("next_spec", next_spec).unwrap();
            lua.load("next_api.register_session_option(next_spec)")
                .exec()
                .unwrap();

            let error = commit_pending(&lua, &catalog, &next).await.unwrap_err();
            assert!(error.contains("replacement rejected"));
            lua.globals().set("reject", false).unwrap();
            set_choice(&lua, &first, "b").await.unwrap();
            assert_eq!(
                first
                    .read()
                    .options()
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == "test.choice")
                    .unwrap()
                    .current_value
                    .as_ref(),
                "b"
            );
            assert_eq!(
                second
                    .read()
                    .options()
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == "test.choice")
                    .unwrap()
                    .current_value
                    .as_ref(),
                "a"
            );
            first.close().await.unwrap();
            second.close().await.unwrap();
        });
    }

    #[test_case("return {}", "validator rejected value"; "table")]
    #[test_case("return 1", "validator rejected value"; "number")]
    #[test_case("return 'invalid result', 'ignored'", "invalid result"; "string_message")]
    fn validator_rejects_invalid_return_values(body: &str, expected: &str) {
        let lua = Lua::new();
        let function = lua
            .load(format!("function() {body} end"))
            .eval::<Function>()
            .unwrap();

        let error = validate_function(&lua, function, "a").unwrap_err();
        assert!(error.to_string().contains(expected));
    }

    #[test]
    fn validator_reentrancy_is_rejected_and_guard_recovers() {
        let lua = Lua::new();
        let nested = lua
            .load("function() return true end")
            .eval::<Function>()
            .unwrap();
        let call_nested = lua
            .create_function(move |lua, ()| {
                validate_function(lua, nested.clone(), "a")
                    .map_err(|error| mlua::Error::runtime(error.to_string()))
            })
            .unwrap();
        lua.globals().set("call_nested", call_nested).unwrap();
        let outer = lua
            .load("function() call_nested(); return true end")
            .eval::<Function>()
            .unwrap();

        let error = validate_function(&lua, outer, "a").unwrap_err();
        assert!(error.to_string().contains(VALIDATION_REENTRANT_ERR));
        let valid = lua
            .load("function() return true end")
            .eval::<Function>()
            .unwrap();
        assert!(validate_function(&lua, valid, "a").is_ok());
    }

    const MISSPELLED_CALLBACK_ERR: &str = "unknown field `validator`, callbacks are `validate`";

    #[test]
    fn misspelled_validate_callback_is_rejected() {
        let lua = Lua::new();
        let spec = option_spec(&lua);
        spec.set("validator", lua.create_function(|_, ()| Ok(true)).unwrap())
            .unwrap();
        let error = SessionOptionDef::from_lua(Value::Table(spec), &lua)
            .err()
            .unwrap();
        assert!(
            error.to_string().contains(MISSPELLED_CALLBACK_ERR),
            "{error}"
        );
    }

    const MISSING_CATEGORY_ERR: &str =
        "register_session_option: option \"test.choice\": category is required";

    #[test_case("spec.category = nil"; "missing")]
    #[test_case("spec.category = ''"; "empty")]
    fn missing_category_is_a_programmer_error(mutation: &str) {
        let lua = Lua::new();
        lua.set_app_data(crate::runtime::LoadingPlugin(Arc::from("test"), 1));
        let pending = PendingSessionOptions::new(Arc::from("test"), 1);
        let api = lua.create_table().unwrap();
        add_session_option_fn(&api, &lua, pending).unwrap();
        lua.globals().set("api", api).unwrap();
        lua.globals().set("spec", option_spec(&lua)).unwrap();

        let error = lua
            .load(format!(
                "{mutation}; return api.register_session_option(spec)"
            ))
            .eval::<Value>()
            .unwrap_err();
        assert!(error.to_string().contains(MISSING_CATEGORY_ERR));
    }

    #[test]
    fn invalid_registration_is_a_programmer_error() {
        let lua = Lua::new();
        lua.set_app_data(crate::runtime::LoadingPlugin(Arc::from("test"), 1));
        let pending = PendingSessionOptions::new(Arc::from("test"), 1);
        let api = lua.create_table().unwrap();
        add_session_option_fn(&api, &lua, pending).unwrap();
        lua.globals().set("api", api).unwrap();

        let error = lua
            .load(
                r#"return api.register_session_option({
                    id = "other.choice",
                    name = "Choice",
                    description = "Bad owner",
                    category = "mode",
                    values = {{ value = "a", name = "A" }},
                    initial_value = "a",
                })"#,
            )
            .eval::<Value>()
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("option ID does not match its owner")
        );
    }
}
