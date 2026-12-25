use makima_domain::LockExt;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

use makima_agent::{
    AgentRef,
    journal::SessionJournal,
    state::{
        StateAccess, StateChangeEvent, StateChangeReason, StateRevision, StateScope, StateSlot,
        StateSlotSpec,
    },
};
use mlua::{
    FromLua, Function, IntoLua, Lua, MultiValue, Table, UserData, UserDataMethods, UserDataRef,
    Value,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::api::agent::LuaAgent;
use crate::api::registry::PluginRegistry;
use crate::{
    api::util::{
        convert::{state_value_from_lua, state_value_to_lua},
        ctx::LuaCtx,
        lua_serde::{
            error_text, from_lua, from_lua_data, reject_unknown_callbacks, table_expected, to_lua,
        },
        pair::{Pair, err_pair, pair},
    },
    runtime::{deny_delegated_registration, require_plugin_load},
};

const MAX_LUA_REVISION: f64 = 9_007_199_254_740_991.0;
const CALLBACK_WRAPPER: &str =
    "local callback, event = ...; return function(ctx) return callback(ctx, event) end";
const SPEC_TYPE: &str = "state slot spec";
const MIGRATE_KEY: &str = "migrate";
const CALLBACK_KEYS: [&str; 1] = [MIGRATE_KEY];
const AGENT_KEY: &str = "agent";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StateSlotFields {
    scope: StateScope,
    version: u32,
}

/// `makima.state.register` spec; `migrate` is a function, read by hand.
struct StateSlotOpts {
    scope: StateScope,
    version: u32,
    migrate: Option<Function>,
}

impl FromLua for StateSlotOpts {
    fn from_lua(value: Value, _: &Lua) -> mlua::Result<Self> {
        let Value::Table(spec) = &value else {
            return Err(table_expected(&value, SPEC_TYPE));
        };
        let migrate = spec.get(MIGRATE_KEY)?;
        reject_unknown_callbacks(spec.pairs(), &CALLBACK_KEYS)?;
        let fields: StateSlotFields = from_lua_data(value)?;
        if fields.version == 0 {
            return Err(mlua::Error::runtime("state slot version must be positive"));
        }
        Ok(Self {
            scope: fields.scope,
            version: fields.version,
            migrate,
        })
    }
}

#[derive(Deserialize)]
struct MutateOpts {
    expect: Option<f64>,
}

#[derive(Serialize)]
struct StateChangeFields {
    revision: u64,
    reason: StateChangeReason,
}

/// The event an `on_change` callback receives; `agent` is a handle, set by hand.
struct StateChange {
    fields: StateChangeFields,
    agent: Option<LuaAgent>,
}

impl IntoLua for StateChange {
    fn into_lua(self, lua: &Lua) -> mlua::Result<Value> {
        let value = to_lua(lua, &self.fields)?;
        if let Value::Table(event) = &value {
            event.set(AGENT_KEY, self.agent)?;
        }
        Ok(value)
    }
}

struct Definition {
    plugin: Arc<str>,
    key: String,
    scope: StateScope,
    version: u32,
    migrate: Option<Function>,
    callbacks: Mutex<Vec<Function>>,
}

#[derive(Clone)]
struct LuaStateSlot(Arc<Definition>);

#[derive(Clone, Default)]
pub(crate) struct PendingState(Arc<Mutex<BTreeMap<String, Arc<Definition>>>>);

#[derive(Default)]
pub(crate) struct StateStore(BTreeMap<String, Arc<Definition>>);

impl PluginRegistry for StateStore {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.0
            .retain(|_, definition| definition.plugin.as_ref() != plugin);
    }
}

pub(crate) fn activate(lua: &Lua, plugin: &str, pending: &PendingState) {
    let definitions = pending.0.lock_unpoisoned().clone();
    if let Some(mut store) = lua.app_data_mut::<StateStore>() {
        store.clear_plugin(plugin);
        store.0.extend(definitions);
    }
}

fn validate_slot(lua: &Lua, slot: &LuaStateSlot) -> Result<(), String> {
    let active = lua
        .app_data_ref::<StateStore>()
        .and_then(|store| store.0.get(&slot.0.key).cloned());
    if active.is_some_and(|active| Arc::ptr_eq(&active, &slot.0)) {
        Ok(())
    } else {
        Err("state_slot_expired".into())
    }
}

pub(crate) fn create_state_table(
    lua: &Lua,
    pending: PendingState,
    plugin: Arc<str>,
) -> mlua::Result<Table> {
    let table = lua.create_table()?;
    table.set("null", Value::NULL)?;
    table.set(
        "register",
        lua.create_function(move |lua, (name, spec): (String, StateSlotOpts)| {
            deny_delegated_registration(lua)?;
            require_plugin_load(lua, &plugin, "makima.state.register")?;
            if name.is_empty() || name.contains('/') {
                return Err(mlua::Error::runtime(
                    "state slot name must be nonempty and contain no slash",
                ));
            }
            let key = format!("{plugin}/{name}");
            if key == "plan/state" {
                return Err(mlua::Error::runtime(
                    "state slot plan/state is reserved for the host",
                ));
            }
            let definition = Arc::new(Definition {
                plugin: plugin.clone(),
                key: key.clone(),
                scope: spec.scope,
                version: spec.version,
                migrate: spec.migrate,
                callbacks: Mutex::default(),
            });
            let mut definitions = pending.0.lock_unpoisoned();
            if definitions.contains_key(&key) {
                return Err(mlua::Error::runtime("state slot already registered"));
            }
            definitions.insert(key, definition.clone());
            Ok(LuaStateSlot(definition))
        })?,
    )?;
    Ok(table)
}

fn host_slot(
    access: &StateAccess,
    definition: &Definition,
) -> Result<StateSlot<JsonValue>, String> {
    access
        .journal()
        .register_state(StateSlotSpec {
            key: definition.key.clone(),
            scope: definition.scope,
            version: definition.version,
        })
        .map_err(|error| error.to_string())
}

fn migrate_value(
    lua: &Lua,
    definition: &Definition,
    stored_version: u32,
    mut value: JsonValue,
) -> Result<JsonValue, String> {
    for version in stored_version..definition.version {
        let migrate = definition
            .migrate
            .as_ref()
            .ok_or("state_migration_required")?;
        let copied = state_value_to_lua(lua, &value).map_err(|error| error.to_string())?;
        let migrated: Value = migrate
            .call((copied, version))
            .map_err(|error| error.to_string())?;
        value = state_value_from_lua(lua, &migrated).map_err(|error| error.to_string())?;
    }
    Ok(value)
}

fn read_value(
    lua: &Lua,
    ctx: &LuaCtx,
    definition: &Definition,
    access: &StateAccess,
) -> Result<(Option<JsonValue>, StateRevision), String> {
    let slot = host_slot(access, definition)?;
    let raw = slot.get_raw(access).map_err(|error| error.to_string())?;
    if raw.version > definition.version {
        return Err(format!(
            "state_newer_version: stored {}, registered {}",
            raw.version, definition.version
        ));
    }
    if raw.version < definition.version
        && let Some(value) = raw.value
    {
        if access.is_read_only() {
            return migrate_value(lua, definition, raw.version, value)
                .map(|value| (Some(value), raw.revision));
        }
        ctx.validate_state_migration(lua, access.target())?;
        let value = migrate_value(lua, definition, raw.version, value)?;
        let revision = ctx.claim_state_effect(lua, || {
            slot.set_json(access, Some(value.clone()), Some(raw.revision))
                .map_err(|error| error.to_string())
        })?;
        return Ok((Some(value), revision));
    }
    Ok((raw.value, raw.revision))
}

fn value_result(
    lua: &Lua,
    result: Result<(Option<JsonValue>, StateRevision), String>,
) -> mlua::Result<MultiValue> {
    let converted = result.and_then(|(value, revision)| {
        let value = value
            .as_ref()
            .map(|value| state_value_to_lua(lua, value))
            .transpose()
            .map_err(|error| error.to_string())?;
        Ok((value, revision))
    });
    match converted {
        Ok((value, revision)) => Ok(MultiValue::from_vec(vec![
            value.unwrap_or(Value::Nil),
            Value::Number(revision.0 as f64),
        ])),
        Err(error) => Ok(MultiValue::from_vec(vec![
            Value::Nil,
            Value::String(lua.create_string(error)?),
        ])),
    }
}

fn expected_revision(opts: Option<Value>) -> Result<Option<StateRevision>, String> {
    let Some(opts) = opts else {
        return Ok(None);
    };
    let MutateOpts { expect } = from_lua(opts).map_err(|error| error_text(&error))?;
    expect
        .map(|value| {
            if !value.is_finite() || value < 0.0 || value.fract() != 0.0 || value > MAX_LUA_REVISION
            {
                Err("state revision must be a nonnegative lossless integer".into())
            } else {
                Ok(StateRevision(value as u64))
            }
        })
        .transpose()
}

fn mutate(
    lua: &Lua,
    this: &LuaStateSlot,
    ctx: &LuaCtx,
    value: Option<Value>,
    opts: Option<Value>,
) -> Result<u64, String> {
    validate_slot(lua, this)?;
    ctx.validate_state_write(lua)?;
    let access = ctx.state_access(lua)?;
    observe(lua, &access.journal(), &ctx.state_target(lua)?);
    let slot = host_slot(&access, &this.0)?;
    let value = value
        .as_ref()
        .map(|value| state_value_from_lua(lua, value))
        .transpose()
        .map_err(|error| error.to_string())?;
    let expect = expected_revision(opts)?;
    ctx.claim_state_effect(lua, || {
        slot.set_json(&access, value, expect)
            .map(|revision| revision.0)
            .map_err(|error| error.to_string())
    })
}

impl UserData for LuaStateSlot {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("get", |lua, this, ctx: UserDataRef<LuaCtx>| {
            let context = (*ctx).clone();
            drop(ctx);
            let ctx = context;
            let result = (|| {
                validate_slot(lua, this)?;
                let access = ctx.state_access(lua)?;
                observe(lua, &access.journal(), &ctx.state_target(lua)?);
                read_value(lua, &ctx, &this.0, &access)
            })();
            value_result(lua, result)
        });
        methods.add_method(
            "set",
            |lua, this, (ctx, value, opts): (UserDataRef<LuaCtx>, Value, Option<Value>)| {
                Ok(pair(mutate(lua, this, &ctx, Some(value), opts)))
            },
        );
        methods.add_method(
            "delete",
            |lua, this, (ctx, opts): (UserDataRef<LuaCtx>, Option<Value>)| {
                Ok(pair(mutate(lua, this, &ctx, None, opts)))
            },
        );
        methods.add_method(
            "update",
            |lua, this, (ctx, callback): (UserDataRef<LuaCtx>, Function)| {
                let context = (*ctx).clone();
                drop(ctx);
                let ctx = context;
                let result = (|| {
                    validate_slot(lua, this)?;
                    ctx.validate_state_write(lua)?;
                    let access = ctx.state_access(lua)?;
                    observe(lua, &access.journal(), &ctx.state_target(lua)?);
                    let (current, revision) = read_value(lua, &ctx, &this.0, &access)?;
                    let copied = current
                        .as_ref()
                        .map(|value| state_value_to_lua(lua, value))
                        .transpose()
                        .map_err(|error| error.to_string())?
                        .unwrap_or(Value::Nil);
                    let value: Value = callback.call(copied).map_err(|error| error.to_string())?;
                    let value =
                        state_value_from_lua(lua, &value).map_err(|error| error.to_string())?;
                    let slot = host_slot(&access, &this.0)?;
                    let revision = ctx.claim_state_effect(lua, || {
                        slot.set(&access, value.clone(), Some(revision))
                            .map_err(|error| error.to_string())
                    })?;
                    Ok((Some(value), revision))
                })();
                value_result(lua, result)
            },
        );
        methods.add_method(
            "on_change",
            |lua, this, callback: Function| -> mlua::Result<Pair<bool>> {
                deny_delegated_registration(lua)?;
                if !crate::runtime::loading_plugin_is(lua, &this.0.plugin) {
                    if let Err(error) = validate_slot(lua, this) {
                        return Ok(err_pair(error));
                    }
                    crate::runtime::validate_plugin_effect(lua).map_err(mlua::Error::runtime)?;
                    if crate::runtime::current_plugin(lua)
                        .is_none_or(|(plugin, _)| plugin != this.0.plugin)
                    {
                        return Ok(err_pair("state slot belongs to another plugin"));
                    }
                }
                this.0.callbacks.lock_unpoisoned().push(callback);
                Ok((Some(true), None))
            },
        );
    }
}

#[derive(Default)]
struct ObservedJournals(Vec<(Weak<SessionJournal>, smol::Task<()>)>);

pub(crate) fn observe(lua: &Lua, journal: &Arc<SessionJournal>, target: &AgentRef) {
    if lua.app_data_ref::<ObservedJournals>().is_none() {
        lua.set_app_data(ObservedJournals::default());
    }
    let Some(tx) = lua
        .app_data_ref::<crate::runtime::RequestTx>()
        .map(|tx| tx.0.clone())
    else {
        return;
    };
    {
        let mut observed = lua
            .app_data_mut::<ObservedJournals>()
            .expect("state observers installed");
        observed.0.retain(|(journal, _)| journal.strong_count() > 0);
        if observed
            .0
            .iter()
            .filter_map(|(journal, _)| journal.upgrade())
            .any(|observed| Arc::ptr_eq(&observed, journal))
        {
            return;
        }
    }
    let events = journal.subscribe_state_changes();
    let manager = target.manager().downgrade();
    let agent = target.id();
    let task = smol::spawn(async move {
        while let Ok(event) = events.recv_async().await {
            let Some(manager) = manager.upgrade() else {
                break;
            };
            let request = crate::runtime::Request::StateChanged {
                target: manager.reference(agent),
                event,
            };
            drop(manager);
            if tx.send(request).is_err() {
                break;
            }
        }
    });
    if let Some(mut observed) = lua.app_data_mut::<ObservedJournals>() {
        observed.0.push((Arc::downgrade(journal), task));
    }
}

pub(crate) fn dispatch(lua: &Lua, target: AgentRef, event: StateChangeEvent) -> mlua::Result<()> {
    let definition = lua
        .app_data_ref::<StateStore>()
        .and_then(|store| store.0.get(&event.key).cloned());
    let Some(definition) = definition else {
        return Ok(());
    };
    let manager = target.manager();
    let agent = match event.agent {
        Some(id) => manager.reference(id),
        None => manager.root().map_err(mlua::Error::external)?,
    };
    let services = crate::orchestration::services(lua)
        .ok_or_else(|| mlua::Error::runtime("state notification target unavailable"))?;
    let template = services
        .template(&agent)
        .or_else(|_| {
            manager
                .root()
                .map_err(|error| error.to_string())
                .and_then(|root| services.template(&root))
        })
        .map_err(mlua::Error::runtime)?;
    let target = crate::orchestration::TrustedTarget {
        target: agent.clone(),
        template,
    };
    let event_agent = event
        .agent
        .map(|id| crate::api::agent::lookup_agent(manager, id, lua))
        .transpose()
        .map_err(mlua::Error::runtime)?;
    let callbacks = definition.callbacks.lock_unpoisoned().clone();
    for callback in callbacks {
        let data = StateChange {
            fields: StateChangeFields {
                revision: event.revision.0,
                reason: event.reason,
            },
            agent: event_agent.clone(),
        };
        let work = lua
            .load(CALLBACK_WRAPPER)
            .set_name("=state_on_change")
            .call::<Function>((callback, data))?;
        crate::runtime::enqueue_callback(
            lua,
            work,
            definition.plugin.clone(),
            "StateChanged",
            makima_agent::cancel::CancelToken::none(),
            Some(target.clone()),
            Some(agent.clone()),
        )?;
    }
    Ok(())
}

pub(crate) fn retained(
    lua: &Lua,
    ctx: &LuaCtx,
    access: StateAccess,
    key: &str,
) -> mlua::Result<MultiValue> {
    let definition = lua
        .app_data_ref::<StateStore>()
        .and_then(|store| store.0.get(key).cloned());
    let result = (|| {
        let definition = definition.ok_or("state_slot_unavailable")?;
        if definition.scope != StateScope::Agent {
            return Err("state slot is not agent-scoped".into());
        }
        read_value(lua, ctx, &definition, &access)
    })();
    value_result(lua, result)
}

pub(crate) const DOCS: crate::docs::ModuleDoc = crate::docs::ModuleDoc {
    name: "makima.state",
    kind: crate::docs::DocKind::Table,
    desc: "Journaled plugin slots, scoped to an agent or session. Values are copied strict JSON data. Agent-scoped values follow the durable agent ID across session restart. Unloaded plugin values remain stored without running plugin code; old slot handles return state_slot_expired after unload or replacement. StateSlot methods are get(ctx), set(ctx, value, opts?), delete(ctx, opts?), update(ctx, callback), and on_change(callback). get returns value, revision on success, including nil, revision for an absent value; update returns the updated value and revision. Passing nil to set or returning nil from an update callback stores JSON null, which reads back as makima.state.null. Use delete to remove a value. Failures return nil, error. set and delete return revision or nil, error. opts.expect requires the observed revision. State writes require a live invocation context; retaining a slot or context does not extend its authority. Notifications for a dormant child keep state access pinned to that child, but currently use the root callback template for model and workflow context when no child template is available.",
    fns: &[
        crate::docs::FnDoc {
            name: "register",
            args: "{name}, {spec}",
            desc: "Register a plugin-qualified slot during load. spec supplies scope (agent or session), positive version, and optional synchronous migrate(value, old_version). Migration calls it once per version from the stored version through version - 1; each result must be valid strict JSON and becomes the next call's input. Migration cannot yield. Only the final value is journaled after all steps succeed. Registration is transactional with plugin load. Names are local to the plugin and contain no slash; plan/state is reserved for the host.",
            params: &[],
            returns: "(StateSlot) Registered slot.",
            example: "local progress = makima.state.register('progress', {\n  scope = 'agent', version = 3,\n  migrate = function(value, old_version)\n    if old_version == 1 then return { count = value } end\n    if old_version == 2 then value.finished = false; return value end\n  end,\n})",
            guard: None,
        },
        crate::docs::FnDoc {
            name: "null",
            args: "",
            desc: "JSON null sentinel, used as makima.state.null without a call. Unlike nil it remains present in arrays and objects.",
            params: &[],
            returns: "",
            example: "",
            guard: None,
        },
    ],
};

#[cfg(test)]
mod tests {
    use super::observe;
    use crate::runtime::RequestTx;
    use makima_agent::{AgentId, AgentLimits, AgentManagerHandle};
    use mlua::{FromLua, Lua, Value};
    use std::sync::Arc;

    use super::StateSlotOpts;

    const MISSPELLED_CALLBACK_ERR: &str = "unknown field `migrat`, callbacks are `migrate`";

    #[test]
    fn misspelled_migrate_callback_is_rejected() {
        let lua = Lua::new();
        let spec: Value = lua
            .load("return { scope = 'agent', version = 1, migrat = function() end }")
            .eval()
            .unwrap();
        let error = StateSlotOpts::from_lua(spec, &lua).err().unwrap();
        assert!(
            error.to_string().contains(MISSPELLED_CALLBACK_ERR),
            "{error}"
        );
    }

    #[test]
    fn state_observer_does_not_keep_manager_or_journal_alive() {
        let lua = Lua::new();
        let (tx, _rx) = flume::unbounded();
        lua.set_app_data(RequestTx(tx));
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let journal = manager.journal();
        let weak_manager = manager.downgrade();
        let weak_journal = Arc::downgrade(&journal);
        let target = manager.reference(AgentId::generate());
        observe(&lua, &journal, &target);
        observe(&lua, &journal, &target);
        drop(target);
        drop(journal);
        drop(manager);
        assert!(weak_manager.upgrade().is_none());
        assert!(weak_journal.upgrade().is_none());
    }
}
