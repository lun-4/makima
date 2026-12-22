//! Module names, the sources behind them, and `require`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

use cordis_runtime::ModuleGraph;
use mlua::{Function, Lua, Table, Value};

pub const FACADE: &str = "@ukai-plugin";
pub const NATIVE: &str = "@ukai-native";
pub const FACADE_SOURCE: &str = include_str!("../luau/plugin.luau");
pub const NATIVE_TYPES: &str = include_str!("../luau/native.luau");

const ALIAS: char = '@';
const PARENT: &str = "..";
const LOADING: &str = "modules import each other: ";

/// Module sources by name, such as `@user/spawner`.
pub type SourceTree = BTreeMap<String, String>;

/// The module that `path` means inside `requirer`. Relative paths stay inside the requirer's root.
#[must_use]
pub fn resolve(requirer: &str, path: &str) -> Option<String> {
    if path.starts_with(ALIAS) {
        let clean = !path
            .split('/')
            .any(|part| matches!(part, "" | "." | PARENT));
        return clean.then(|| path.to_owned());
    }
    if !path.starts_with("./") && !path.starts_with("../") {
        return None;
    }
    let mut parts: Vec<&str> = requirer.split('/').collect();
    parts.pop();
    for part in path.split('/') {
        match part {
            "." => {}
            PARENT => {
                parts.pop();
            }
            "" => return None,
            name => parts.push(name),
        }
        if parts.is_empty() {
            return None;
        }
    }
    (parts.len() > 1).then(|| parts.join("/"))
}

pub(crate) struct Modules {
    sources: SourceTree,
    loaded: BTreeMap<String, Value>,
    loading: Vec<String>,
    pub(crate) imports: ModuleGraph,
}

pub(crate) type SharedModules = Arc<Mutex<Modules>>;

/// What a failed reload puts back.
pub(crate) struct Previous {
    sources: SourceTree,
    loaded: BTreeMap<String, Value>,
}

impl Modules {
    pub(crate) fn new(sources: SourceTree, native: Table) -> SharedModules {
        Arc::new(Mutex::new(Self {
            sources,
            loaded: BTreeMap::from([(NATIVE.to_owned(), Value::Table(native))]),
            loading: Vec::new(),
            imports: ModuleGraph::default(),
        }))
    }

    /// Swaps in new sources and forgets every module they reach.
    pub(crate) fn update(&mut self, sources: SourceTree) -> (BTreeSet<String>, Previous) {
        let names: BTreeSet<&String> = self.sources.keys().chain(sources.keys()).collect();
        let changed: Vec<&str> = names
            .into_iter()
            .filter(|name| self.sources.get(*name) != sources.get(*name))
            .map(String::as_str)
            .collect();
        let affected = self.imports.affected(changed);
        let previous = Previous {
            loaded: self.loaded.clone(),
            sources: std::mem::replace(&mut self.sources, sources),
        };
        self.loaded.retain(|name, _| !affected.contains(name));
        (affected, previous)
    }

    pub(crate) fn restore(&mut self, previous: Previous) {
        self.sources = previous.sources;
        self.loaded = previous.loaded;
    }
}

fn lock(modules: &SharedModules) -> std::sync::MutexGuard<'_, Modules> {
    modules
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Evaluates a module once, in an environment of its own.
pub(crate) fn load(lua: &Lua, modules: &SharedModules, name: &str) -> mlua::Result<Value> {
    let source = {
        let mut state = lock(modules);
        if let Some(value) = state.loaded.get(name) {
            return Ok(value.clone());
        }
        if let Some(start) = state.loading.iter().position(|open| open == name) {
            let cycle = [&state.loading[start..], &[name.to_owned()]].concat();
            return Err(mlua::Error::runtime(format!(
                "{LOADING}{}",
                cycle.join(" -> ")
            )));
        }
        let source = if name == FACADE {
            FACADE_SOURCE.to_owned()
        } else {
            state
                .sources
                .get(name)
                .cloned()
                .ok_or_else(|| mlua::Error::runtime(format!("no module '{name}'")))?
        };
        state.loading.push(name.to_owned());
        source
    };
    let value = evaluate(lua, modules, name, &source);
    let mut state = lock(modules);
    state.loading.pop();
    let value = value?;
    state.loaded.insert(name.to_owned(), value.clone());
    Ok(value)
}

fn evaluate(lua: &Lua, modules: &SharedModules, name: &str, source: &str) -> mlua::Result<Value> {
    let env = lua.create_table()?;
    env.set("require", require_from(lua, Arc::downgrade(modules), name)?)?;
    let meta = lua.create_table()?;
    meta.set("__index", lua.globals())?;
    env.set_metatable(Some(meta))?;
    env.set_readonly(true);
    lua.load(source)
        .set_name(format!("={name}"))
        .set_environment(env)
        .call(())
}

/// Holds the modules weakly: Luau frees this closure inside a GC sweep, where dropping the last
/// reference to Lua values would touch the VM.
fn require_from(
    lua: &Lua,
    modules: Weak<Mutex<Modules>>,
    requirer: &str,
) -> mlua::Result<Function> {
    let requirer = requirer.to_owned();
    lua.create_function(move |lua, path: String| {
        let modules = modules
            .upgrade()
            .ok_or_else(|| mlua::Error::runtime("the plugin host is gone"))?;
        let name = resolve(&requirer, &path)
            .filter(|name| name != NATIVE || requirer == FACADE)
            .ok_or_else(|| mlua::Error::runtime(format!("'{requirer}' cannot require '{path}'")))?;
        lock(&modules).imports.record(&requirer, &name);
        load(lua, &modules, &name)
    })
}
