use makima_domain::LockExt;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult, Value};
use serde::Serialize;

use crate::api::autocmd::{self, EventData};
use crate::api::registry::PluginRegistry;

/// Autocmd event fired on every store change. `data` carries `registry` and,
/// for registrations, `key`.
pub(crate) const STORE_CHANGED: &str = "StoreChanged";

struct Entry {
    owner: Arc<str>,
    value: Value,
}

#[derive(Default)]
pub(crate) struct Store {
    entries: HashMap<String, HashMap<String, Entry>>,
}

pub(crate) type PendingStore = Arc<Mutex<Store>>;

impl Store {
    pub(crate) fn register(
        &mut self,
        registry: String,
        key: String,
        owner: Arc<str>,
        value: Value,
    ) -> LuaResult<()> {
        let entries = self.entries.entry(registry.clone()).or_default();
        if let Some(existing) = entries.get(&key)
            && existing.owner != owner
        {
            return Err(mlua::Error::runtime(format!(
                "store entry '{registry}.{key}' is already registered by plugin '{}'",
                existing.owner
            )));
        }
        entries.insert(key, Entry { owner, value });
        Ok(())
    }

    pub(crate) fn drain(&mut self) -> Vec<(String, String, Arc<str>, Value)> {
        std::mem::take(&mut self.entries)
            .into_iter()
            .flat_map(|(registry, entries)| {
                entries
                    .into_iter()
                    .map(move |(key, entry)| (registry.clone(), key, entry.owner, entry.value))
            })
            .collect()
    }
}

impl PluginRegistry for Store {
    type Released = Vec<String>;

    /// Returns the registries that lost at least one entry.
    fn clear_plugin(&mut self, plugin: &str) -> Vec<String> {
        let mut changed = Vec::new();
        for (name, entries) in &mut self.entries {
            let previous_len = entries.len();
            entries.retain(|_, entry| entry.owner.as_ref() != plugin);
            if entries.len() != previous_len {
                changed.push(name.clone());
            }
        }
        self.entries.retain(|_, entries| !entries.is_empty());
        changed
    }

    fn settle(lua: &Lua, changed: Vec<String>) {
        for registry in changed {
            dispatch_changed(lua, &registry, None);
        }
    }
}

#[derive(Serialize)]
struct StoreChanged<'a> {
    registry: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<&'a str>,
}

pub(crate) fn dispatch_changed(lua: &Lua, registry: &str, key: Option<&str>) {
    match serde_json::to_value(StoreChanged { registry, key }) {
        Ok(data) => autocmd::dispatch(lua, STORE_CHANGED, None, EventData::Host(&data), None),
        Err(error) => tracing::warn!(registry, %error, "failed to build StoreChanged data"),
    }
}

/// Replaces {plugin}'s live entries with the ones its load registered, then
/// fires one event per registered key and one per registry that only lost
/// entries.
pub(crate) fn commit_pending(lua: &Lua, plugin: &str, pending: &PendingStore) {
    let candidate = pending.lock_unpoisoned().drain();
    let registered: Vec<(String, String)> = candidate
        .iter()
        .map(|(registry, key, _, _)| (registry.clone(), key.clone()))
        .collect();
    let mut removed = match lua.app_data_mut::<Store>() {
        Some(mut store) => {
            let removed = store.clear_plugin(plugin);
            for (registry, key, owner, value) in candidate {
                store
                    .register(registry, key, owner, value)
                    .expect("candidate store was validated during plugin load");
            }
            removed
        }
        None => Vec::new(),
    };
    removed.sort_unstable();
    removed.dedup();
    removed.retain(|registry| !registered.iter().any(|(r, _)| r == registry));
    for registry in removed {
        dispatch_changed(lua, &registry, None);
    }
    for (registry, key) in registered {
        dispatch_changed(lua, &registry, Some(&key));
    }
}

/// Register a value in a store registry under a stable key. The same plugin
/// may replace its own value; a different plugin cannot claim an existing
/// key. Entries are removed automatically when their plugin unloads or
/// reloads.
///
/// The change fires the `StoreChanged` autocmd event with
/// `data = { registry, key }`, so consumers collect the initial state at
/// load time and then stay fresh from events instead of polling.
///
/// @param registry string Registry name, e.g. `"splash"`.
/// @param key string Stable entry identifier.
/// @param value any Value exposed to registry consumers; tables may contain functions.
/// @return
#[lua_fn]
fn register(
    lua: &Lua,
    #[ctx] pending: PendingStore,
    #[ctx] plugin: Arc<str>,
    registry: String,
    key: String,
    value: Value,
) -> LuaResult<()> {
    if crate::runtime::loading_plugin_is(lua, &plugin) {
        if let Some(store) = lua.app_data_ref::<Store>()
            && let Some(existing) = store
                .entries
                .get(&registry)
                .and_then(|entries| entries.get(&key))
            && existing.owner != plugin
        {
            return Err(mlua::Error::runtime(format!(
                "store entry '{registry}.{key}' is already registered by plugin '{}'",
                existing.owner
            )));
        }
        pending
            .lock_unpoisoned()
            .register(registry, key, plugin, value)?;
        return Ok(());
    }
    let mut store = lua
        .app_data_mut::<Store>()
        .ok_or_else(|| mlua::Error::runtime("store not initialized"))?;
    store.register(registry.clone(), key.clone(), plugin, value)?;
    drop(store);
    dispatch_changed(lua, &registry, Some(&key));
    Ok(())
}

/// Collect the current entries of a store registry. Returns a fresh table
/// keyed by each entry's stable identifier; an unknown registry yields an
/// empty table.
///
/// @param registry string Registry name.
/// @return table Map of entry key to registered value.
#[lua_fn]
fn collect(
    lua: &Lua,
    #[ctx] pending: PendingStore,
    #[ctx] plugin: Arc<str>,
    registry: String,
) -> LuaResult<HashMap<String, Value>> {
    let mut result = HashMap::new();
    let loading = crate::runtime::loading_plugin_is(lua, &plugin);
    if let Some(store) = lua.app_data_ref::<Store>()
        && let Some(entries) = store.entries.get(&registry)
    {
        for (key, entry) in entries {
            if !loading || entry.owner != plugin {
                result.insert(key.clone(), entry.value.clone());
            }
        }
    }
    if loading && let Some(entries) = pending.lock_unpoisoned().entries.get(&registry) {
        for (key, entry) in entries {
            result.insert(key.clone(), entry.value.clone());
        }
    }
    Ok(result)
}

lua_table! {
    /// Shared key-value store for plugin contributions. A plugin registers
    /// values under a (registry, key) pair: the same plugin may replace its
    /// own value, a different plugin cannot claim an existing key, and
    /// entries are removed automatically when their owning plugin unloads or
    /// reloads.
    ///
    /// Every change fires the `StoreChanged` autocmd event: `data =
    /// { registry, key }` on register, `data = { registry }` when an owner
    /// unloads (one event per touched registry, no ordering guarantee).
    /// Gather the initial state at load time and keep it fresh from events;
    /// do not poll.
    "makima.store" => pub(crate) fn create_store_table(pending: PendingStore, plugin: Arc<str>), DOCS [
        register(pending, plugin), collect(pending, plugin),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    const COLLISION: &str = "already registered by plugin 'a'";

    #[test]
    fn ownership_controls_replace_and_clear() {
        let mut store = Store::default();
        store
            .register(
                "kind".into(),
                "key".into(),
                Arc::from("a"),
                Value::Integer(1),
            )
            .unwrap();
        store
            .register(
                "kind".into(),
                "key".into(),
                Arc::from("a"),
                Value::Integer(2),
            )
            .unwrap();

        let error = store
            .register(
                "kind".into(),
                "key".into(),
                Arc::from("b"),
                Value::Integer(3),
            )
            .unwrap_err();
        assert!(error.to_string().contains(COLLISION));
        assert!(matches!(
            store.entries["kind"]["key"].value,
            Value::Integer(2)
        ));

        assert!(store.clear_plugin("b").is_empty());
        assert_eq!(store.clear_plugin("a"), vec!["kind".to_owned()]);
        assert!(store.entries.is_empty());
    }
}
