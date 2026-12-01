//! The model and thinking new sessions start from. The whole process shares
//! one store per state dir: reads come from memory, so a session opened right
//! after a change sees it, and writes go through one writer that always
//! persists the latest values, so an older change never lands after a newer
//! one.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex};

use makima_domain::LockExt;
use tracing::warn;

use crate::model::{persist_model, read_model};
use crate::sessions::{Prefs, StoredThinking, read_prefs, write_prefs};
use crate::{StateDir, StorageError};

pub const NOT_SAVED_PREFIX: &str = "default for new sessions not saved: ";

/// Gets every failed write; returning false unregisters it.
type FailureSink = Box<dyn Fn(&str) -> bool + Send + Sync>;

static STORES: LazyLock<Mutex<HashMap<PathBuf, Arc<DefaultsStore>>>> =
    LazyLock::new(Mutex::default);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavedDefaults {
    pub model: Option<String>,
    pub thinking: Option<StoredThinking>,
}

pub struct DefaultsStore {
    dir: StateDir,
    recorded: Mutex<Recorded>,
    /// What is on disk; held across a write, so writers run one at a time.
    written: Mutex<SavedDefaults>,
    failure_sinks: Mutex<Vec<FailureSink>>,
}

struct Recorded {
    values: SavedDefaults,
    revision: u64,
    persisted: u64,
}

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
        let values = SavedDefaults {
            model: read_model(&dir),
            thinking: read_prefs(&dir).default_thinking,
        };
        Self {
            dir,
            recorded: Mutex::new(Recorded {
                values: values.clone(),
                revision: 0,
                persisted: 0,
            }),
            written: Mutex::new(values),
            failure_sinks: Mutex::default(),
        }
    }

    pub fn current(&self) -> SavedDefaults {
        self.recorded.lock_unpoisoned().values.clone()
    }

    /// Records new values in memory (`None` keeps the saved one) and returns
    /// whether that changed anything, so a write is due.
    pub fn record(&self, model: Option<&str>, thinking: Option<StoredThinking>) -> bool {
        let mut recorded = self.recorded.lock_unpoisoned();
        let model = model.filter(|spec| recorded.values.model.as_deref() != Some(*spec));
        let thinking = thinking.filter(|level| recorded.values.thinking != Some(*level));
        if model.is_none() && thinking.is_none() {
            return false;
        }
        if let Some(spec) = model {
            recorded.values.model = Some(spec.to_owned());
        }
        if thinking.is_some() {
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

    /// Writes the latest recorded values unless they are on disk already.
    /// Blocking: async callers run it on a blocking thread.
    pub fn persist(&self) -> Result<(), StorageError> {
        let mut written = self.written.lock_unpoisoned();
        let (target, revision) = {
            let recorded = self.recorded.lock_unpoisoned();
            if recorded.persisted == recorded.revision {
                return Ok(());
            }
            (recorded.values.clone(), recorded.revision)
        };
        let result = self.write(&mut written, &target);
        match &result {
            Ok(()) => self.recorded.lock_unpoisoned().persisted = revision,
            Err(error) => self.report(error),
        }
        result
    }

    fn write(
        &self,
        written: &mut SavedDefaults,
        target: &SavedDefaults,
    ) -> Result<(), StorageError> {
        if let Some(spec) = target.model.as_deref()
            && written.model.as_deref() != Some(spec)
        {
            persist_model(&self.dir, spec)?;
            written.model = target.model.clone();
        }
        if written.thinking != target.thinking {
            write_prefs(
                &self.dir,
                &Prefs {
                    default_thinking: target.thinking,
                },
            )?;
            written.thinking = target.thinking;
        }
        Ok(())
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
    const MODEL_FILE: &str = "model";
    const HIGH: StoredThinking = StoredThinking::Effort {
        level: Effort::High,
    };

    fn store() -> (TempDir, Arc<DefaultsStore>) {
        let directory = TempDir::new().unwrap();
        let store = DefaultsStore::shared(&StateDir::from_path(directory.path().to_path_buf()));
        (directory, store)
    }

    fn on_disk(directory: &TempDir) -> SavedDefaults {
        let dir = StateDir::from_path(directory.path().to_path_buf());
        SavedDefaults {
            model: read_model(&dir),
            thinking: read_prefs(&dir).default_thinking,
        }
    }

    #[test]
    fn unchanged_values_do_no_io() {
        let (directory, store) = store();
        store.save(Some(FIRST), Some(HIGH)).unwrap();
        fs::remove_file(directory.path().join(MODEL_FILE)).unwrap();
        assert!(!store.record(Some(FIRST), Some(HIGH)));
        store.persist().unwrap();
        assert!(!directory.path().join(MODEL_FILE).exists());
    }

    #[test]
    fn a_write_in_flight_never_lands_an_older_value_last() {
        let (directory, store) = store();
        store.record(Some(FIRST), Some(StoredThinking::Off));
        let in_flight = store.written.lock_unpoisoned();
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
}
