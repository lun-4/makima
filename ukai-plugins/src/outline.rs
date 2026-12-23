//! The daemon's entries without what they do, which is enough to check a composition.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use serde::Deserialize;
use serde_json::Value as Json;
use ukai_lua::{ComposeError, Guard, Host, NativeEntry};

use crate::{
    composition::{DAEMON_ENTRIES, SPAWNER, evaluate},
    contracts::{AUTHORITY, EXACT, named},
    files::{BUNDLED, Sources},
    luau::List,
};

/// How `allowed_launchers` names the makima that the daemon belongs to, wherever its program is.
pub const MAKIMA_LAUNCHER: &str = "makima";
pub const GUARD: Guard = Guard {
    contracts: AUTHORITY,
    trusted: BUNDLED,
    exact: &EXACT,
};
const WORKERS: &str = "workers";

/// The settings of the entry `workers`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct WorkersConfig {
    /// Programs that a spawner may start workers with.
    pub allowed_launchers: List<String>,
}

impl Default for WorkersConfig {
    fn default() -> Self {
        Self {
            allowed_launchers: List(vec![MAKIMA_LAUNCHER.to_owned()]),
        }
    }
}

fn check_workers(config: &Json) -> Result<(), String> {
    serde_json::from_value::<WorkersConfig>(config.clone())
        .map(drop)
        .map_err(|error| error.to_string())
}

fn no_settings(config: &Json) -> Result<(), String> {
    match config.as_object().and_then(|config| config.keys().next()) {
        Some(name) => Err(format!("there is no setting {name}")),
        None => Ok(()),
    }
}

/// What the composition says about launchers. Nothing is allowed while there is none.
#[must_use]
pub fn allowed_launchers(host: &Host) -> Vec<String> {
    host.settings_of(WORKERS)
        .and_then(|config| serde_json::from_value::<WorkersConfig>(config).ok())
        .map(|config| config.allowed_launchers.0)
        .unwrap_or_default()
}

/// The native entries by name, without methods.
#[must_use]
pub fn outline() -> BTreeMap<String, NativeEntry> {
    let names = DAEMON_ENTRIES.into_iter().chain([SPAWNER]);
    names
        .filter_map(named)
        .map(|contract| {
            let entry = NativeEntry {
                contract: contract.key(),
                methods: BTreeMap::new(),
                dimensions: contract.dimensions,
                validate: match contract.name {
                    WORKERS => Arc::new(check_workers),
                    _ => Arc::new(no_settings),
                },
            };
            (contract.name.to_owned(), entry)
        })
        .collect()
}

/// Moves `host` to what `ukai.luau` in `config` says with these sources. An error changes nothing.
pub fn recompose(
    host: &mut Host,
    config: &Path,
    sources: &Sources,
    read: &mut dyn FnMut(&Path) -> Result<Option<String>, String>,
) -> Result<(), ComposeError> {
    host.reload(sources.tree.clone(), |host| {
        evaluate(config, sources, read, &|name, text| {
            host.evaluate(name, text)
        })
        .map_err(ComposeError::Evaluation)
    })
}
