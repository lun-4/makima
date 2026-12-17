//! Bulk writes for the legacy importer. They bypass the lease fence, so they
//! stay out of the `Store` trait: only the importer, under the import lock,
//! may call them.

use makima_domain::LockExt;
use rusqlite::{OptionalExtension, params};
use tracing::warn;

#[cfg(test)]
use super::ChunkHook;
use super::SqliteStore;
use super::connection;
use super::journal::{self, IMPORTING, LIVE};
use crate::store::clock::epoch_ms;
use crate::store::summary::SummaryFold;
use crate::store::{NewSession, RecordIn, StoreError};

/// Payload bytes per import transaction, so a heartbeat never waits for a
/// whole session.
pub(crate) const WRITE_CHUNK_BYTES: usize = 8 << 20;

/// Leaves checkpoints to the write connection, spaced out, for as long as an
/// import runs; dropping it hands them back to the checkpointer.
pub(crate) struct BulkImport<'a>(&'a SqliteStore);

impl Drop for BulkImport<'_> {
    fn drop(&mut self) {
        if let Err(error) = connection::set_bulk_checkpoints(&self.0.write.lock_unpoisoned(), false)
        {
            warn!(%error, "restore the checkpoint interval after an import");
        }
        self.0.checkpointer.set_paused(false);
    }
}

/// One `plugin-state/<id>/<plugin>/<key>.json` sidecar.
pub(crate) struct PluginEntry {
    pub plugin: String,
    pub key: String,
    pub value: String,
}

impl SqliteStore {
    pub(crate) fn bulk_import(&self) -> Result<BulkImport<'_>, StoreError> {
        connection::set_bulk_checkpoints(&self.write.lock_unpoisoned(), true)?;
        self.checkpointer.set_paused(true);
        Ok(BulkImport(self))
    }

    /// Creates the session hidden as `importing`, first clearing whatever an
    /// interrupted import left under its id.
    pub(crate) fn import_begin(&self, session: &NewSession) -> Result<(), StoreError> {
        match journal::head(&self.read()?, &session.id)?.map(|head| head.phase) {
            None => {}
            Some(phase) if phase == IMPORTING => self.delete_chunks(&session.id)?,
            Some(_) => {
                return Err(StoreError::AppendConflict {
                    session_id: session.id.clone(),
                    ord: 0,
                });
            }
        }
        let now = self.now();
        self.write(|tx| journal::insert_session(tx, session, IMPORTING, now))
    }

    pub(crate) fn import_chunk(
        &self,
        session_id: &str,
        base_ord: u64,
        records: &[RecordIn],
        fold: &mut SummaryFold,
    ) -> Result<(), StoreError> {
        let now = epoch_ms(self.now());
        self.write(|tx| {
            journal::insert_records(tx, session_id, base_ord, records, fold)?;
            tx.execute(
                "UPDATE sessions SET phase_at_ms = ?2 WHERE id = ?1",
                params![session_id, now],
            )?;
            Ok(())
        })?;
        self.chunk_committed();
        Ok(())
    }

    /// Applies the folded summary and makes the session visible, durable
    /// only after the next [`Self::import_durable`].
    pub(crate) fn import_finish(
        &self,
        session_id: &str,
        fold: &SummaryFold,
        next_ord: u64,
        fingerprint: &str,
    ) -> Result<(), StoreError> {
        let now = epoch_ms(self.now());
        self.write(|tx| {
            journal::write_summary(tx, session_id, fold, next_ord)?;
            tx.execute(
                "UPDATE sessions SET phase = ?2, phase_at_ms = ?3 WHERE id = ?1",
                params![session_id, LIVE, now],
            )?;
            tx.execute(
                "INSERT INTO imported_logs (session_id, sha256) VALUES (?1, ?2)
                 ON CONFLICT (session_id) DO UPDATE SET sha256 = excluded.sha256",
                params![session_id, fingerprint],
            )?;
            Ok(())
        })
    }

    /// The fingerprint of the log `session_id` was imported from.
    pub(crate) fn imported_fingerprint(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, StoreError> {
        Ok(self
            .read()?
            .query_row(
                "SELECT sha256 FROM imported_logs WHERE session_id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Hides the session again and drops its rows chunk by chunk. Unlike a
    /// delete it leaves every file alone: the source log and any archive
    /// under the id stay where they are.
    pub(crate) fn import_abort(&self, session_id: &str) -> Result<(), StoreError> {
        let now = epoch_ms(self.now());
        self.write(|tx| {
            tx.execute(
                "UPDATE sessions SET phase = ?2, phase_at_ms = ?3 WHERE id = ?1",
                params![session_id, IMPORTING, now],
            )?;
            Ok(())
        })?;
        self.delete_chunks(session_id)
    }

    /// A row already stored wins: a session resumed before its plugin state
    /// moved to the archive keeps what it wrote since.
    pub(crate) fn import_plugin_state(
        &self,
        session_id: &str,
        entries: &[PluginEntry],
    ) -> Result<(), StoreError> {
        self.write(|tx| {
            let mut statement = tx.prepare(
                "INSERT INTO plugin_state (session_id, plugin, key, value) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (session_id, plugin, key) DO NOTHING",
            )?;
            for entry in entries {
                statement.execute(params![session_id, entry.plugin, entry.key, entry.value])?;
            }
            Ok(())
        })
    }

    /// A durable commit, which syncs every import commit before it:
    /// once it returns, the logs staged so far may move to the archive. A
    /// commit that changes nothing syncs nothing, so a vanished row fails.
    pub(crate) fn import_durable(&self, session_id: &str) -> Result<(), StoreError> {
        #[cfg(test)]
        if let Some(hook) = self.durable_hook.lock_unpoisoned().as_mut() {
            hook();
        }
        let now = epoch_ms(self.now());
        self.write_durable(|tx| {
            match tx.execute(
                "UPDATE sessions SET phase_at_ms = ?2 WHERE id = ?1",
                params![session_id, now],
            )? {
                0 => Err(StoreError::NotFound(session_id.to_owned())),
                _ => Ok(()),
            }
        })
    }

    #[cfg(test)]
    pub(crate) fn set_chunk_hook(&self, hook: Option<ChunkHook>) {
        *self.chunk_hook.lock_unpoisoned() = hook;
    }

    /// Runs before each durable import commit.
    #[cfg(test)]
    pub(crate) fn set_durable_hook(&self, hook: Option<ChunkHook>) {
        *self.durable_hook.lock_unpoisoned() = hook;
    }
}
