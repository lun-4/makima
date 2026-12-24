//! Machine state outside sessions: settings, recent models, input history,
//! trusted folders and per-session plugin state.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::journal::fence;
use crate::paths::normalize_path;
use crate::store::clock::epoch_ms;
use crate::store::{FolderDecision, HistoryEntry, LeaseToken, Setting, StoreError, TrustedFolder};

const TRUSTED: &str = "trusted";
const REJECTED: &str = "rejected";

/// The state writes of one [`super::SqliteStore::write_state`] commit.
pub(crate) struct StateTx<'a> {
    tx: &'a Transaction<'a>,
    now: SystemTime,
}

impl<'a> StateTx<'a> {
    pub(super) fn new(tx: &'a Transaction<'a>, now: SystemTime) -> Self {
        Self { tx, now }
    }

    pub(crate) fn setting(&self, key: &str) -> Result<Option<String>, StoreError> {
        setting(self.tx, key)
    }

    pub(crate) fn put_setting(&self, key: &str, value: Option<String>) -> Result<(), StoreError> {
        put_settings(
            self.tx,
            &[],
            &[Setting {
                key: key.to_owned(),
                value,
            }],
        )?;
        Ok(())
    }

    pub(crate) fn push_recent_model(&self, model: &str, max: usize) -> Result<(), StoreError> {
        push_recent_model(self.tx, model, max, self.now)?;
        Ok(())
    }

    /// The imported file kept no times, so the entry gets none either.
    pub(crate) fn push_input_history(&self, entry: &str, cap: usize) -> Result<(), StoreError> {
        push_input_history(self.tx, entry, cap, UNIX_EPOCH)?;
        Ok(())
    }

    pub(crate) fn input_history(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        let entries = input_history(self.tx, limit)?;
        Ok(entries.into_iter().map(|entry| entry.text).collect())
    }

    pub(crate) fn trust_folder(&self, path: &str, files: &[String]) -> Result<(), StoreError> {
        trust_folder(self.tx, path, files)?;
        Ok(())
    }

    pub(crate) fn reject_folder(&self, path: &str) -> Result<(), StoreError> {
        reject_folder(self.tx, path)?;
        Ok(())
    }
}

fn setting(conn: &Connection, key: &str) -> Result<Option<String>, StoreError> {
    Ok(conn
        .query_row("SELECT value FROM settings WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .optional()?)
}

pub(super) fn settings(conn: &Connection, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
    keys.iter()
        .map(|key| {
            Ok(Setting {
                key: key.clone(),
                value: setting(conn, key)?,
            })
        })
        .collect()
}

pub(super) fn put_settings(
    conn: &Connection,
    expected: &[Setting],
    writes: &[Setting],
) -> Result<bool, StoreError> {
    for entry in expected {
        if setting(conn, &entry.key)? != entry.value {
            return Ok(false);
        }
    }
    for entry in writes {
        match &entry.value {
            Some(value) => conn.execute(
                "INSERT INTO settings (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![entry.key, value],
            )?,
            None => conn.execute("DELETE FROM settings WHERE key = ?1", [&entry.key])?,
        };
    }
    Ok(true)
}

/// Stamps after the newest entry even when the clock did not move, so the
/// order of pushes is the order of the list.
pub(super) fn push_recent_model(
    conn: &Connection,
    model: &str,
    max: usize,
    now: SystemTime,
) -> Result<Vec<String>, StoreError> {
    let newest: Option<u64> =
        conn.query_row("SELECT MAX(used_at_ms) FROM recent_models", [], |row| {
            row.get(0)
        })?;
    let used_at = newest.map_or(0, |at| at + 1).max(epoch_ms(now));
    conn.execute(
        "INSERT INTO recent_models (model, used_at_ms) VALUES (?1, ?2)
         ON CONFLICT (model) DO UPDATE SET used_at_ms = excluded.used_at_ms",
        params![model, used_at],
    )?;
    conn.execute(
        "DELETE FROM recent_models WHERE model NOT IN
           (SELECT model FROM recent_models ORDER BY used_at_ms DESC LIMIT ?1)",
        [max],
    )?;
    recent_models(conn, max)
}

/// With the models that sessions began with, since older versions kept only
/// the last four.
pub(super) fn recent_models(conn: &Connection, limit: usize) -> Result<Vec<String>, StoreError> {
    let mut statement = conn.prepare(
        "SELECT model FROM (
           SELECT model, used_at_ms FROM recent_models
           UNION ALL SELECT model, created_at * 1000 FROM sessions WHERE phase = 'live')
         GROUP BY model ORDER BY MAX(used_at_ms) DESC LIMIT ?1",
    )?;
    let models = statement
        .query_map([limit], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(models)
}

/// Ids follow the clock, so the id of a removed newest entry is not given to
/// the next one, as SQLite's own choice would.
pub(super) fn push_input_history(
    conn: &Connection,
    entry: &str,
    cap: usize,
    now: SystemTime,
) -> Result<u64, StoreError> {
    let newest: Option<(u64, String)> = conn
        .query_row(
            "SELECT id, entry FROM input_history ORDER BY id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let sent_at = epoch_ms(now);
    let id = match newest {
        Some((id, newest)) if newest == entry => return Ok(id),
        Some((id, _)) => sent_at.max(id + 1),
        None => sent_at,
    };
    conn.execute(
        "INSERT INTO input_history (id, entry, created_at_ms) VALUES (?1, ?2, ?3)",
        params![id, entry, sent_at],
    )?;
    forget_shared_times(conn)?;
    conn.execute(
        "DELETE FROM input_history WHERE id NOT IN
           (SELECT id FROM input_history ORDER BY id DESC LIMIT ?1)",
        [cap],
    )?;
    Ok(id)
}

/// Imported entries are stamped 0. makima 0.7.0 gave all of them the time of
/// the import instead, so a time that entries share is not when they were sent.
pub(super) fn input_history(
    conn: &Connection,
    limit: usize,
) -> Result<Vec<HistoryEntry>, StoreError> {
    let mut statement = conn.prepare(
        "SELECT id, entry, sent_at_ms FROM
           (SELECT id, entry,
                   CASE COUNT(*) OVER (PARTITION BY created_at_ms)
                     WHEN 1 THEN NULLIF(created_at_ms, 0) END AS sent_at_ms
            FROM input_history ORDER BY id DESC LIMIT ?1)
         ORDER BY id",
    )?;
    let entries = statement
        .query_map([limit], |row| {
            Ok(HistoryEntry {
                id: row.get(0)?,
                text: row.get(1)?,
                sent_at_ms: row.get(2)?,
            })
        })?
        .collect::<Result<_, _>>()?;
    Ok(entries)
}

/// Runs before entries go: the last one left of an import by makima 0.7.0
/// shares its time with no other, and would pass it off as its own.
fn forget_shared_times(conn: &Connection) -> Result<(), StoreError> {
    conn.execute(
        "UPDATE input_history SET created_at_ms = 0 WHERE created_at_ms IN
           (SELECT created_at_ms FROM input_history WHERE created_at_ms > 0
            GROUP BY created_at_ms HAVING COUNT(*) > 1)",
        [],
    )?;
    Ok(())
}

pub(super) fn remove_input_history(conn: &Connection, id: u64) -> Result<bool, StoreError> {
    forget_shared_times(conn)?;
    Ok(conn.execute("DELETE FROM input_history WHERE id = ?1", [id])? > 0)
}

fn decision_name(decision: FolderDecision) -> &'static str {
    match decision {
        FolderDecision::Trusted => TRUSTED,
        FolderDecision::Rejected => REJECTED,
    }
}

fn folder(conn: &Connection, path: &str) -> Result<Option<TrustedFolder>, StoreError> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT decision, files FROM trusted_folders WHERE path = ?1",
            [path],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(decision, files)| decode_folder(path.to_owned(), &decision, &files))
        .transpose()
}

fn decode_folder(path: String, decision: &str, files: &str) -> Result<TrustedFolder, StoreError> {
    let decision = if decision == TRUSTED {
        FolderDecision::Trusted
    } else {
        FolderDecision::Rejected
    };
    let files = serde_json::from_str(files)
        .map_err(|error| StoreError::Sqlite(format!("trusted folder {path} files: {error}")))?;
    Ok(TrustedFolder {
        path,
        decision,
        files,
    })
}

fn put_folder(conn: &Connection, folder: &TrustedFolder) -> Result<(), StoreError> {
    let files = serde_json::to_string(&folder.files)
        .map_err(|error| StoreError::Sqlite(error.to_string()))?;
    conn.execute(
        "INSERT INTO trusted_folders (path, decision, files) VALUES (?1, ?2, ?3)
         ON CONFLICT (path) DO UPDATE SET decision = excluded.decision, files = excluded.files",
        params![folder.path, decision_name(folder.decision), files],
    )?;
    Ok(())
}

pub(super) fn trusted_folders(conn: &Connection) -> Result<Vec<TrustedFolder>, StoreError> {
    let mut statement =
        conn.prepare("SELECT path, decision, files FROM trusted_folders ORDER BY path")?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(path, decision, files)| decode_folder(path, &decision, &files))
        .collect()
}

pub(super) fn trust_folder(
    conn: &Connection,
    path: &str,
    files: &[String],
) -> Result<bool, StoreError> {
    let existing = folder(conn, path)?;
    let mut covered = files.to_vec();
    if let Some(TrustedFolder {
        decision: FolderDecision::Trusted,
        files,
        ..
    }) = &existing
    {
        covered.extend_from_slice(files);
    }
    covered.sort();
    covered.dedup();
    let trusted = TrustedFolder {
        path: path.to_owned(),
        decision: FolderDecision::Trusted,
        files: covered,
    };
    if existing.as_ref() == Some(&trusted) {
        return Ok(false);
    }
    put_folder(conn, &trusted)?;
    Ok(true)
}

pub(super) fn cover_trusted_file(
    conn: &Connection,
    path: &str,
    file: &str,
) -> Result<bool, StoreError> {
    let Some(mut trusted) =
        folder(conn, path)?.filter(|folder| folder.decision == FolderDecision::Trusted)
    else {
        return Ok(false);
    };
    if trusted.files.iter().any(|covered| covered == file) {
        return Ok(false);
    }
    trusted.files.push(file.to_owned());
    trusted.files.sort();
    put_folder(conn, &trusted)?;
    Ok(true)
}

pub(super) fn reject_folder(conn: &Connection, path: &str) -> Result<bool, StoreError> {
    if folder(conn, path)?.is_some_and(|folder| folder.decision == FolderDecision::Rejected) {
        return Ok(false);
    }
    put_folder(
        conn,
        &TrustedFolder {
            path: path.to_owned(),
            decision: FolderDecision::Rejected,
            files: Vec::new(),
        },
    )?;
    Ok(true)
}

pub(super) fn forget_folder(conn: &Connection, candidates: &[String]) -> Result<bool, StoreError> {
    let mut statement = conn.prepare("SELECT path FROM trusted_folders")?;
    let stored = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let names =
        |entry: &str, candidate: &str| normalize_path(Path::new(entry)) == Path::new(candidate);
    let Some(candidate) = candidates
        .iter()
        .find(|candidate| stored.iter().any(|entry| names(entry, candidate)))
    else {
        return Ok(false);
    };
    for entry in stored.iter().filter(|entry| names(entry, candidate)) {
        conn.execute("DELETE FROM trusted_folders WHERE path = ?1", [entry])?;
    }
    Ok(true)
}

pub(super) fn plugin_state_get(
    conn: &Connection,
    lease: &LeaseToken,
    plugin: &str,
    key: &str,
) -> Result<Option<String>, StoreError> {
    fence(conn, lease, &lease.session_id)?;
    Ok(conn
        .query_row(
            "SELECT value FROM plugin_state WHERE session_id = ?1 AND plugin = ?2 AND key = ?3",
            params![lease.session_id, plugin, key],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn plugin_state_put(
    conn: &Connection,
    lease: &LeaseToken,
    plugin: &str,
    key: &str,
    value: &str,
) -> Result<(), StoreError> {
    fence(conn, lease, &lease.session_id)?;
    conn.execute(
        "INSERT INTO plugin_state (session_id, plugin, key, value) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (session_id, plugin, key) DO UPDATE SET value = excluded.value",
        params![lease.session_id, plugin, key, value],
    )?;
    Ok(())
}

pub(super) fn plugin_state_delete(
    conn: &Connection,
    lease: &LeaseToken,
    plugin: &str,
    key: &str,
) -> Result<(), StoreError> {
    fence(conn, lease, &lease.session_id)?;
    conn.execute(
        "DELETE FROM plugin_state WHERE session_id = ?1 AND plugin = ?2 AND key = ?3",
        params![lease.session_id, plugin, key],
    )?;
    Ok(())
}
