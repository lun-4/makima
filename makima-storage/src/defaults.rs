//! The model and thinking new sessions start from. The whole process shares
//! one store per state dir: reads come from memory, so a session opened right
//! after a change sees it, and writes go through one writer that always
//! persists the latest values, so an older change never lands after a newer
//! one. A write decides from the files themselves, not from memory, and
//! writes the model and thinking together, so a stale cache never makes a
//! save look done and two processes never leave a pair neither chose. A store
//! with nothing of its own pending re-reads the files when another process
//! changed them.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::SystemTime;

use makima_domain::LockExt;
use thiserror::Error;
use tracing::warn;

use crate::model::{MODEL_FILE, persist_model, read_model};
use crate::sessions::{PREFS_FILE, Prefs, StoredThinking, read_prefs, write_prefs};
use crate::{StateDir, StorageError};

pub const SUPERSEDED: &str = "another session changed the default thinking";

pub const NOT_SAVED_PREFIX: &str = "default for new sessions not saved: ";

/// Gets every failed write; returning false unregisters it.
type FailureSink = Box<dyn Fn(&str) -> bool + Send + Sync>;

static STORES: LazyLock<Mutex<HashMap<PathBuf, Arc<DefaultsStore>>>> =
    LazyLock::new(Mutex::default);

#[derive(Debug, Error)]
pub enum ConfirmError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("{SUPERSEDED}")]
    Superseded,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavedDefaults {
    pub model: Option<String>,
    pub thinking: Option<StoredThinking>,
}

pub struct DefaultsStore {
    dir: StateDir,
    recorded: Mutex<Recorded>,
    /// Held across a write, so writers run one at a time.
    writer: Mutex<()>,
    failure_sinks: Mutex<Vec<FailureSink>>,
}

struct Recorded {
    /// What new sessions start from: the files as last read or written, with
    /// `unsaved` on top.
    values: SavedDefaults,
    /// What this process recorded and has not yet written.
    unsaved: SavedDefaults,
    revision: u64,
    persisted: u64,
    /// Modification times of the model and prefs files as last read or written.
    stamp: FileStamp,
}

type FileStamp = [Option<SystemTime>; 2];

impl DefaultsStore {
    /// The process-wide store for `dir`, loaded from disk on first use.
    pub fn shared(dir: &StateDir) -> Arc<Self> {
        let mut stores = STORES.lock_unpoisoned();
        Arc::clone(
            stores
                .entry(dir.path().to_path_buf())
                .or_insert_with(|| Arc::new(Self::load(dir.clone()))),
        )
    }

    fn load(dir: StateDir) -> Self {
        let stamp = Self::stamp(&dir);
        let values = Self::read(&dir);
        Self {
            dir,
            recorded: Mutex::new(Recorded {
                values,
                unsaved: SavedDefaults::default(),
                revision: 0,
                persisted: 0,
                stamp,
            }),
            writer: Mutex::new(()),
            failure_sinks: Mutex::default(),
        }
    }

    fn read(dir: &StateDir) -> SavedDefaults {
        SavedDefaults {
            model: read_model(dir),
            thinking: read_prefs(dir).default_thinking,
        }
    }

    fn stamp(dir: &StateDir) -> FileStamp {
        [MODEL_FILE, PREFS_FILE].map(|name| {
            fs::metadata(dir.path().join(name))
                .and_then(|metadata| metadata.modified())
                .ok()
        })
    }

    /// The saved defaults. Values of this store not yet written win; with
    /// none pending, a change another process made to the files is read.
    pub fn current(&self) -> SavedDefaults {
        {
            let recorded = self.recorded.lock_unpoisoned();
            if recorded.persisted != recorded.revision || recorded.stamp == Self::stamp(&self.dir) {
                return recorded.values.clone();
            }
        }
        let _writer = self.writer.lock_unpoisoned();
        let mut recorded = self.recorded.lock_unpoisoned();
        let stamp = Self::stamp(&self.dir);
        if recorded.persisted == recorded.revision && recorded.stamp != stamp {
            recorded.values = Self::read(&self.dir);
            recorded.stamp = stamp;
        }
        recorded.values.clone()
    }

    /// Records new values in memory (`None` leaves that one as it is on disk)
    /// and returns whether a write is due. A value equal to the cached one
    /// still counts: the files may have changed since, and the writer checks
    /// them.
    pub fn record(&self, model: Option<&str>, thinking: Option<StoredThinking>) -> bool {
        if model.is_none() && thinking.is_none() {
            return false;
        }
        let mut recorded = self.recorded.lock_unpoisoned();
        if let Some(spec) = model {
            recorded.unsaved.model = Some(spec.to_owned());
            recorded.values.model = Some(spec.to_owned());
        }
        if thinking.is_some() {
            recorded.unsaved.thinking = thinking;
            recorded.values.thinking = thinking;
        }
        recorded.revision += 1;
        true
    }

    /// Records and writes at once, for a caller that reports the outcome.
    pub fn save(
        &self,
        model: Option<&str>,
        thinking: Option<StoredThinking>,
    ) -> Result<(), StorageError> {
        self.record(model, thinking);
        self.persist()
    }

    /// Waits for what is recorded to be written, then reports whether
    /// `level` is the saved thinking: the root's own commit recorded it, and
    /// a later commit by another root, or another process, may have replaced
    /// it. Nothing is recorded here, so it cannot overwrite a newer choice.
    pub fn confirm_thinking(&self, level: StoredThinking) -> Result<(), ConfirmError> {
        self.persist()?;
        if self.current().thinking == Some(level) {
            Ok(())
        } else {
            Err(ConfirmError::Superseded)
        }
    }

    /// Writes what is recorded, unless the files hold it already. The files
    /// are read under the writer, and model and thinking are written
    /// together when they differ from them. Blocking: async callers run it
    /// on a blocking thread.
    pub fn persist(&self) -> Result<(), StorageError> {
        let _writer = self.writer.lock_unpoisoned();
        let (unsaved, revision) = {
            let recorded = self.recorded.lock_unpoisoned();
            if recorded.persisted == recorded.revision {
                return Ok(());
            }
            (recorded.unsaved.clone(), recorded.revision)
        };
        let stamp = Self::stamp(&self.dir);
        let on_disk = Self::read(&self.dir);
        let target = SavedDefaults {
            model: unsaved.model.or_else(|| on_disk.model.clone()),
            thinking: unsaved.thinking.or(on_disk.thinking),
        };
        let written = if target == on_disk {
            Ok(stamp)
        } else {
            self.write(&target).map(|()| Self::stamp(&self.dir))
        };
        match written {
            Ok(stamp) => {
                let mut recorded = self.recorded.lock_unpoisoned();
                recorded.stamp = stamp;
                if recorded.revision == revision {
                    recorded.values = target;
                    recorded.unsaved = SavedDefaults::default();
                    recorded.persisted = revision;
                }
                Ok(())
            }
            Err(error) => {
                self.report(&error);
                Err(error)
            }
        }
    }

    fn write(&self, target: &SavedDefaults) -> Result<(), StorageError> {
        if let Some(spec) = target.model.as_deref() {
            persist_model(&self.dir, spec)?;
        }
        write_prefs(
            &self.dir,
            &Prefs {
                default_thinking: target.thinking,
            },
        )
    }

    /// Routes every later failed write to `sink` too, while it returns true.
    pub fn report_failures_to(&self, sink: impl Fn(&str) -> bool + Send + Sync + 'static) {
        self.failure_sinks.lock_unpoisoned().push(Box::new(sink));
    }

    fn report(&self, error: &StorageError) {
        warn!(
            state_dir = %self.dir.path().display(),
            %error,
            "default for new sessions could not be saved"
        );
        let message = format!("{NOT_SAVED_PREFIX}{error}");
        self.failure_sinks
            .lock_unpoisoned()
            .retain(|sink| sink(&message));
    }
}

/// Writes what every store still has pending, for a clean exit.
pub fn flush_all() {
    let stores: Vec<_> = STORES.lock_unpoisoned().values().cloned().collect();
    for store in stores {
        let _ = store.persist();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sessions::Effort;
    use std::fs;
    use std::thread;
    use tempfile::TempDir;

    const FIRST: &str = "anthropic/claude-sonnet-4";
    const SECOND: &str = "openai/gpt-5.4-nano";
    const HIGH: StoredThinking = StoredThinking::Effort {
        level: Effort::High,
    };

    fn store() -> (TempDir, Arc<DefaultsStore>) {
        let directory = TempDir::new().unwrap();
        let store = DefaultsStore::shared(&StateDir::from_path(directory.path().to_path_buf()));
        (directory, store)
    }

    fn on_disk(directory: &TempDir) -> SavedDefaults {
        DefaultsStore::read(&StateDir::from_path(directory.path().to_path_buf()))
    }

    const LOW: StoredThinking = StoredThinking::Effort { level: Effort::Low };

    fn external_write(directory: &TempDir, model: &str, thinking: StoredThinking) {
        let dir = StateDir::from_path(directory.path().to_path_buf());
        persist_model(&dir, model).unwrap();
        write_prefs(
            &dir,
            &Prefs {
                default_thinking: Some(thinking),
            },
        )
        .unwrap();
    }

    fn pair(model: &str, thinking: StoredThinking) -> SavedDefaults {
        SavedDefaults {
            model: Some(model.into()),
            thinking: Some(thinking),
        }
    }

    #[test]
    fn a_save_equal_to_the_stale_cache_still_reaches_the_files() {
        let (directory, store) = store();
        store.save(Some(FIRST), Some(HIGH)).unwrap();
        external_write(&directory, FIRST, LOW);
        store.save(None, Some(HIGH)).unwrap();
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
        assert_eq!(store.current(), pair(FIRST, HIGH));
    }

    #[test]
    fn a_partial_save_keeps_the_value_another_process_wrote() {
        let (directory, store) = store();
        store.save(Some(FIRST), Some(LOW)).unwrap();
        external_write(&directory, SECOND, LOW);
        store.save(None, Some(HIGH)).unwrap();
        assert_eq!(on_disk(&directory), pair(SECOND, HIGH));
        assert_eq!(store.current(), pair(SECOND, HIGH));
    }

    #[test]
    fn a_saved_pair_replaces_the_pair_another_process_wrote() {
        let (directory, store) = store();
        store.save(Some(FIRST), Some(LOW)).unwrap();
        store.record(Some(FIRST), Some(HIGH));
        external_write(&directory, SECOND, LOW);
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
    }

    #[test]
    fn confirming_reports_a_level_another_process_replaced() {
        let (directory, store) = store();
        store.record(None, Some(HIGH));
        store.confirm_thinking(HIGH).unwrap();
        external_write(&directory, FIRST, LOW);
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Superseded)
        ));
        assert_eq!(on_disk(&directory), pair(FIRST, LOW));
    }

    #[test]
    fn a_write_in_flight_never_lands_an_older_value_last() {
        let (directory, store) = store();
        store.record(Some(FIRST), Some(StoredThinking::Off));
        let in_flight = store.writer.lock_unpoisoned();
        let older = thread::spawn({
            let store = Arc::clone(&store);
            move || store.persist()
        });
        store.record(Some(SECOND), Some(HIGH));
        let newer = SavedDefaults {
            model: Some(SECOND.into()),
            thinking: Some(HIGH),
        };
        assert_eq!(store.current(), newer);
        drop(in_flight);
        older.join().unwrap().unwrap();
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), newer);
    }

    #[test]
    fn the_same_dir_shares_one_store() {
        let (directory, store) = store();
        store.record(Some(FIRST), None);
        let again = DefaultsStore::shared(&StateDir::from_path(directory.path().to_path_buf()));
        assert_eq!(again.current().model.as_deref(), Some(FIRST));
    }

    #[test]
    fn failed_writes_reach_the_sinks_and_stay_pending() {
        let (directory, store) = store();
        let (failures, received) = flume::unbounded();
        store.report_failures_to(move |message| failures.send(message.to_owned()).is_ok());
        let blocked = directory.path().join(MODEL_FILE);
        fs::create_dir(&blocked).unwrap();
        assert!(store.save(Some(FIRST), None).is_err());
        assert!(received.try_recv().unwrap().starts_with(NOT_SAVED_PREFIX));
        fs::remove_dir(&blocked).unwrap();
        store.persist().unwrap();
        assert_eq!(on_disk(&directory).model.as_deref(), Some(FIRST));
    }

    #[test]
    fn another_process_writing_the_files_is_observed() {
        let (directory, store) = store();
        assert_eq!(store.current(), SavedDefaults::default());
        let dir = StateDir::from_path(directory.path().to_path_buf());
        persist_model(&dir, SECOND).unwrap();
        write_prefs(
            &dir,
            &Prefs {
                default_thinking: Some(HIGH),
            },
        )
        .unwrap();
        let external = SavedDefaults {
            model: Some(SECOND.into()),
            thinking: Some(HIGH),
        };
        assert_eq!(store.current(), external);
        fs::remove_file(directory.path().join(MODEL_FILE)).unwrap();
        assert_eq!(store.current().model, None);
    }

    #[test]
    fn a_pending_value_is_not_replaced_by_the_files() {
        let (directory, store) = store();
        let blocked = directory.path().join(MODEL_FILE);
        fs::create_dir(&blocked).unwrap();
        assert!(store.save(Some(FIRST), None).is_err());
        fs::remove_dir(&blocked).unwrap();
        persist_model(&StateDir::from_path(directory.path().to_path_buf()), SECOND).unwrap();
        assert_eq!(store.current().model.as_deref(), Some(FIRST));
        store.persist().unwrap();
        assert_eq!(on_disk(&directory).model.as_deref(), Some(FIRST));
        assert_eq!(store.current().model.as_deref(), Some(FIRST));
    }
}
