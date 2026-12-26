//! The keys of the `settings` table and the one-key reads and writes every
//! module stores its scalar through. Values are JSON.

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{Setting, Store, StoreError};

pub const MODEL: &str = "model";
pub const PREFS: &str = "prefs";
pub const THEME: &str = "theme";
pub const MODEL_TIERS: &str = "model_tiers";
pub const CLIENT_SESSIONS: &str = "client_sessions";
/// The entries of the last `input_history.json` imported, so an older makima
/// still rewriting that file only adds what it wrote since.
pub const HISTORY_IMPORTED: &str = "input_history_imported";
/// Prefixes the key holding the SHA-256 of the last import of a state file,
/// so a file still in place after its move failed is not imported again.
pub const STATE_FILE_IMPORTED: &str = "state_file_imported:";

pub fn setting(key: &str, value: Option<String>) -> Setting {
    Setting {
        key: key.to_owned(),
        value,
    }
}

pub fn read(store: &dyn Store, key: &str) -> Result<Option<String>, StoreError> {
    Ok(store
        .settings(&[key.to_owned()])?
        .pop()
        .and_then(|entry| entry.value))
}

/// `None` for an absent key; a value that does not decode is an error.
pub fn read_json<T: DeserializeOwned>(
    store: &dyn Store,
    key: &str,
) -> Result<Option<T>, StoreError> {
    read(store, key)?
        .map(|raw| serde_json::from_str(&raw).map_err(|error| invalid(key, &error)))
        .transpose()
}

pub fn write_json<T: Serialize + ?Sized>(
    store: &dyn Store,
    key: &str,
    value: &T,
) -> Result<(), StoreError> {
    let encoded = serde_json::to_string(value).map_err(|error| invalid(key, &error))?;
    store.put_settings(&[], &[setting(key, Some(encoded))])?;
    Ok(())
}

/// Applies {change} to the value of {key}, on top of what other processes
/// stored meanwhile.
pub fn update_json<T: Serialize + DeserializeOwned + Default>(
    store: &dyn Store,
    key: &str,
    change: impl Fn(&mut T),
) -> Result<(), StoreError> {
    loop {
        let stored = read(store, key)?;
        let mut value: T = match &stored {
            Some(raw) => serde_json::from_str(raw).map_err(|error| invalid(key, &error))?,
            None => T::default(),
        };
        change(&mut value);
        let encoded = serde_json::to_string(&value).map_err(|error| invalid(key, &error))?;
        if store.put_settings(&[setting(key, stored)], &[setting(key, Some(encoded))])? {
            return Ok(());
        }
    }
}

fn invalid(key: &str, error: &serde_json::Error) -> StoreError {
    StoreError::Sqlite(format!("setting {key}: {error}"))
}
