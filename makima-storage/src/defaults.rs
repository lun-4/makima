//! The model and thinking new sessions start from, kept in the store's
//! `model` and `prefs` settings. The whole process shares one
//! [`DefaultsStore`] per state dir: what it recorded and has not yet written
//! wins, and with nothing pending every read comes from the store, so a
//! change another process made is seen at once. Writes go through one writer
//! that always persists the latest values, so an older change never lands
//! after a newer one. Each write is a compare-and-swap against the pair it
//! read, so a stale read never makes a save look done and two processes
//! never leave a pair neither chose.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{
    Arc, LazyLock, Mutex, MutexGuard, OnceLock, TryLockError as MutexTryLockError, Weak,
};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use makima_domain::LockExt;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tracing::warn;

use crate::sessions::Prefs;
use crate::store::settings::{self, setting};
use crate::store::{Setting, Store, StoreError};
use crate::{StateDir, StorageError};
use makima_domain::{ModelId, StoredThinking};

/// How long the exit flush waits for the writer, and the first delay of a
/// background retry.
const WAIT: Duration = Duration::from_secs(5);
const WRITER_POLL: Duration = Duration::from_millis(20);
const RETRY_CAP: Duration = Duration::from_secs(30);
const RETRY_THREAD: &str = "defaults-retry";
/// Swaps lost to other writers before the save counts as busy and is retried
/// later.
const SWAP_ATTEMPTS: usize = 16;
const KEYS: [&str; 2] = [settings::MODEL, settings::PREFS];
pub const SUPERSEDED: &str = "another session changed the default thinking";
pub const UNVERIFIED: &str = "default saved, could not verify: storage is busy or unreachable";
pub const SAVE_PENDING: &str =
    "storage is busy or unreachable; the default stays pending and is retried";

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
    #[error("{SAVE_PENDING}")]
    Pending,
    #[error("{UNVERIFIED}")]
    Unverified,
}

/// A store that is busy or unreachable: the save stays pending and is retried.
pub fn is_transient(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::Store(StoreError::Busy | StoreError::Disconnected | StoreError::Timeout)
    )
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavedDefaults {
    pub model: Option<ModelId>,
    pub thinking: Option<StoredThinking>,
}

/// The pair as the store holds it: the raw entries a write swaps against,
/// and what they decode to. An entry that does not decode reads as unset.
struct Snapshot {
    entries: Vec<Setting>,
    values: SavedDefaults,
    prefs: Prefs,
}

impl Snapshot {
    fn read(store: &dyn Store) -> Result<Self, StoreError> {
        let entries = store.settings(&KEYS.map(str::to_owned))?;
        let [model, prefs] = entries.as_slice() else {
            return Err(StoreError::Protocol(format!(
                "settings answered {} entries for {} keys",
                entries.len(),
                KEYS.len()
            )));
        };
        let prefs: Prefs = decode(prefs).unwrap_or_default();
        Ok(Self {
            values: SavedDefaults {
                model: decode(model),
                thinking: prefs.default_thinking,
            },
            prefs,
            entries,
        })
    }

    /// Writes `target` only while the store still holds this snapshot.
    fn swap(&self, store: &dyn Store, target: &SavedDefaults) -> Result<bool, StorageError> {
        let mut writes = Vec::with_capacity(KEYS.len());
        if let Some(model) = &target.model
            && self.values.model != target.model
        {
            writes.push(setting(
                settings::MODEL,
                Some(serde_json::to_string(model)?),
            ));
        }
        if self.values.thinking != target.thinking {
            let mut prefs = self.prefs.clone();
            prefs.default_thinking = target.thinking;
            writes.push(setting(
                settings::PREFS,
                Some(serde_json::to_string(&prefs)?),
            ));
        }
        Ok(store.put_settings(&self.entries, &writes)?)
    }
}

fn decode<T: DeserializeOwned>(entry: &Setting) -> Option<T> {
    serde_json::from_str(entry.value.as_deref()?).ok()
}

fn read_saved(dir: &StateDir) -> Result<SavedDefaults, StorageError> {
    Ok(Snapshot::read(dir.store()?.as_ref())?.values)
}

pub struct DefaultsStore {
    dir: StateDir,
    wait: Duration,
    recorded: Mutex<Recorded>,
    /// Held across a write, so writers run one at a time.
    writer: Mutex<()>,
    /// Whether a background retry of a busy save owns the pending values.
    retry_active: Mutex<bool>,
    /// Hands out the order of records, taken where each change is committed.
    sequence: AtomicU64,
    /// This store as shared, for the background retry to keep alive.
    shared_as: OnceLock<Weak<DefaultsStore>>,
    failure_sinks: Mutex<Vec<FailureSink>>,
}

struct Recorded {
    /// What new sessions start from: the store as last read or written, with
    /// `unsaved` on top.
    values: SavedDefaults,
    /// What this process recorded and has not yet written.
    unsaved: SavedDefaults,
    /// What this process ran with where nothing was saved: written only for
    /// a field still empty in the store, never as a choice.
    seeded: SavedDefaults,
    revision: u64,
    persisted: u64,
    /// The newest sequence recorded for the model and for the thinking; an
    /// older one is a stale choice of that field alone.
    newest_model: u64,
    newest_thinking: u64,
}

impl DefaultsStore {
    /// The process-wide store for `dir`, loaded on first use.
    pub fn shared(dir: &StateDir) -> Arc<Self> {
        let mut stores = STORES.lock_unpoisoned();
        Arc::clone(stores.entry(dir.path().to_path_buf()).or_insert_with(|| {
            let store = Arc::new(Self::load(dir.clone()));
            let _ = store.shared_as.set(Arc::downgrade(&store));
            store
        }))
    }

    /// A store that cannot be read yet starts empty; the next `current()`
    /// reads it.
    fn load(dir: StateDir) -> Self {
        let values = read_saved(&dir).unwrap_or_default();
        Self {
            dir,
            wait: WAIT,
            recorded: Mutex::new(Recorded {
                values,
                unsaved: SavedDefaults::default(),
                seeded: SavedDefaults::default(),
                revision: 0,
                persisted: 0,
                newest_model: 0,
                newest_thinking: 0,
            }),
            writer: Mutex::new(()),
            retry_active: Mutex::new(false),
            sequence: AtomicU64::new(0),
            shared_as: OnceLock::new(),
            failure_sinks: Mutex::default(),
        }
    }

    /// The saved defaults. Values of this store not yet written win; with
    /// none pending, the store is read, so another process's change shows.
    /// A store that cannot be read answers with the cached values.
    pub fn current(&self) -> SavedDefaults {
        if self.is_pending() {
            return self.cached();
        }
        let read = read_saved(&self.dir);
        let mut recorded = self.recorded.lock_unpoisoned();
        if let Ok(values) = read
            && recorded.persisted == recorded.revision
        {
            recorded.values = values;
        }
        recorded.values.clone()
    }

    fn cached(&self) -> SavedDefaults {
        self.recorded.lock_unpoisoned().values.clone()
    }

    /// Records new values in memory (`None` leaves that one as it is in the
    /// store) and returns whether a write is due. A value equal to the cached
    /// one still counts: the store may have changed since, and the writer
    /// checks it.
    pub fn record(&self, model: Option<&ModelId>, thinking: Option<StoredThinking>) -> bool {
        self.record_while(|| true, model, thinking)
    }

    /// Like [`Self::record`], but only while `current` holds, checked under
    /// the same lock as the record. A follower that was replaced cannot pass
    /// the check, pause, and record after the replacement did. `current` must
    /// be quick and must not call this store.
    pub fn record_while(
        &self,
        current: impl FnOnce() -> bool,
        model: Option<&ModelId>,
        thinking: Option<StoredThinking>,
    ) -> bool {
        self.record_at(None, current, model, thinking)
    }

    /// Offers `values` for each field that has none saved yet, for a root that
    /// changed only one field, so a first save still leaves the other as it
    /// ran with it. They are not choices: they are written only for a field
    /// still empty when the store is read for the write, and any choice of
    /// that field, whatever its sequence, replaces them.
    pub fn seed(&self, current: impl FnOnce() -> bool, values: &SavedDefaults) -> bool {
        let mut recorded = self.recorded.lock_unpoisoned();
        if !current() {
            return false;
        }
        let model = values
            .model
            .as_ref()
            .filter(|_| recorded.values.model.is_none());
        let thinking = values
            .thinking
            .filter(|_| recorded.values.thinking.is_none());
        if model.is_none() && thinking.is_none() {
            return false;
        }
        if let Some(spec) = model {
            recorded.seeded.model = Some(spec.clone());
            recorded.values.model = Some(spec.clone());
        }
        if thinking.is_some() {
            recorded.seeded.thinking = thinking;
            recorded.values.thinking = thinking;
        }
        recorded.revision += 1;
        true
    }

    /// The order of the next choice. Taken where the choice is committed, so
    /// a save that runs later still carries the position it was made at.
    pub fn next_sequence(&self) -> u64 {
        self.sequence.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Like [`Self::record_while`], and dropped when a newer sequence was
    /// recorded already.
    pub fn record_ordered(
        &self,
        sequence: u64,
        current: impl FnOnce() -> bool,
        model: Option<&ModelId>,
        thinking: Option<StoredThinking>,
    ) -> bool {
        self.record_at(Some(sequence), current, model, thinking)
    }

    fn record_at(
        &self,
        sequence: Option<u64>,
        current: impl FnOnce() -> bool,
        model: Option<&ModelId>,
        thinking: Option<StoredThinking>,
    ) -> bool {
        if model.is_none() && thinking.is_none() {
            return false;
        }
        let mut recorded = self.recorded.lock_unpoisoned();
        if !current() {
            return false;
        }
        let model = model.filter(|_| sequence.is_none_or(|order| order >= recorded.newest_model));
        let thinking =
            thinking.filter(|_| sequence.is_none_or(|order| order >= recorded.newest_thinking));
        if model.is_none() && thinking.is_none() {
            return false;
        }
        if let Some(spec) = model {
            recorded.newest_model = recorded.newest_model.max(sequence.unwrap_or_default());
            recorded.unsaved.model = Some(spec.clone());
            recorded.seeded.model = None;
            recorded.values.model = Some(spec.clone());
        }
        if thinking.is_some() {
            recorded.newest_thinking = recorded.newest_thinking.max(sequence.unwrap_or_default());
            recorded.unsaved.thinking = thinking;
            recorded.seeded.thinking = None;
            recorded.values.thinking = thinking;
        }
        recorded.revision += 1;
        true
    }

    /// Records and writes at once, for a caller that reports the outcome.
    pub fn save(
        &self,
        model: Option<&ModelId>,
        thinking: Option<StoredThinking>,
    ) -> Result<(), StorageError> {
        self.record(model, thinking);
        self.persist()
    }

    /// Saves `level` as the thinking choice made at `sequence` and answers
    /// whether it is what the store holds once the write is done, so a newer
    /// choice, recorded first or landed from another process, is reported,
    /// not hidden behind a success.
    pub fn save_thinking(&self, sequence: u64, level: StoredThinking) -> Result<(), ConfirmError> {
        self.record_ordered(sequence, || true, None, Some(level));
        self.confirm_thinking(level)
    }

    /// Waits for what is recorded to be written, then reports whether the
    /// store holds `level` as the thinking default. The root's own commit
    /// recorded it; a later commit by another root, or another process, may
    /// have replaced it. Nothing is recorded here, so it cannot overwrite a
    /// newer choice. The answer comes from the store, read under the writer,
    /// never from pending memory.
    pub fn confirm_thinking(&self, level: StoredThinking) -> Result<(), ConfirmError> {
        let saved = self
            .write_pending(None, || Ok(read_saved(&self.dir)?.thinking))
            .map_err(|error| {
                if is_transient(&error) {
                    self.busy_outcome()
                } else {
                    error.into()
                }
            })?;
        if saved == Some(level) {
            Ok(())
        } else {
            Err(ConfirmError::Superseded)
        }
    }

    /// A busy store leaves the save pending, and retried, only when there is
    /// something left to write; otherwise only the verification was missed.
    fn busy_outcome(&self) -> ConfirmError {
        if !self.is_pending() {
            return ConfirmError::Unverified;
        }
        match self.retry_in_background() {
            Ok(()) => ConfirmError::Pending,
            Err(error) => StorageError::from(error).into(),
        }
    }

    /// Writes what is recorded, unless the store holds it already. While the
    /// store is busy or unreachable nothing is written and the values stay
    /// pending for the next call or the flush at exit, and a background
    /// writer retries it with a growing delay. Blocking: async callers run it
    /// on a blocking thread.
    pub fn persist(&self) -> Result<(), StorageError> {
        let result = self.write_pending(None, || Ok(()));
        if result.as_ref().is_err_and(is_transient)
            && let Err(error) = self.retry_in_background()
        {
            let error = StorageError::from(error);
            self.report(&error);
            return Err(error);
        }
        result
    }

    /// The write for a clean exit: it waits for the writer at most one wait.
    fn persist_for_exit(&self) -> Result<(), StorageError> {
        self.write_pending(Some(Instant::now() + self.wait), || Ok(()))
    }

    /// The writer, waited for until `until` and polled, not spun on.
    fn writer_before(&self, until: Instant) -> Option<MutexGuard<'_, ()>> {
        loop {
            match self.writer.try_lock() {
                Ok(guard) => return Some(guard),
                Err(MutexTryLockError::Poisoned(poisoned)) => return Some(poisoned.into_inner()),
                Err(MutexTryLockError::WouldBlock) if Instant::now() < until => sleep(WRITER_POLL),
                Err(MutexTryLockError::WouldBlock) => return None,
            }
        }
    }

    /// Writes the pending values under the writer, then runs `after` still
    /// holding it. `until` bounds the wait for the writer.
    fn write_pending<R>(
        &self,
        until: Option<Instant>,
        after: impl FnOnce() -> Result<R, StorageError>,
    ) -> Result<R, StorageError> {
        let _writer = match until {
            None => self.writer.lock_unpoisoned(),
            Some(until) => self
                .writer_before(until)
                .ok_or(StorageError::Store(StoreError::Busy))?,
        };
        let pending = {
            let recorded = self.recorded.lock_unpoisoned();
            (recorded.persisted != recorded.revision).then(|| {
                (
                    recorded.unsaved.clone(),
                    recorded.seeded.clone(),
                    recorded.revision,
                )
            })
        };
        if let Some((unsaved, seeded, revision)) = pending {
            self.write_unsaved(&unsaved, &seeded, revision)
                .inspect_err(|error| self.report(error))?;
        }
        after()
    }

    fn write_unsaved(
        &self,
        unsaved: &SavedDefaults,
        seeded: &SavedDefaults,
        revision: u64,
    ) -> Result<(), StorageError> {
        let store = self.dir.store()?;
        for _ in 0..SWAP_ATTEMPTS {
            let snapshot = Snapshot::read(store.as_ref())?;
            let saved = &snapshot.values;
            let target = SavedDefaults {
                model: unsaved
                    .model
                    .clone()
                    .or_else(|| saved.model.clone())
                    .or_else(|| seeded.model.clone()),
                thinking: unsaved.thinking.or(saved.thinking).or(seeded.thinking),
            };
            if target == *saved || snapshot.swap(store.as_ref(), &target)? {
                let mut recorded = self.recorded.lock_unpoisoned();
                if recorded.revision == revision {
                    recorded.values = target;
                    recorded.unsaved = SavedDefaults::default();
                    recorded.seeded = SavedDefaults::default();
                    recorded.persisted = revision;
                }
                return Ok(());
            }
        }
        Err(StoreError::Busy.into())
    }

    fn is_pending(&self) -> bool {
        let recorded = self.recorded.lock_unpoisoned();
        recorded.persisted != recorded.revision
    }

    /// Becomes the owner of the pending values' retry; false when a retry
    /// already is.
    fn claim_retry(&self) -> bool {
        !std::mem::replace(&mut *self.retry_active.lock_unpoisoned(), true)
    }

    /// Gives up the retry, atomically with a request for one: false when
    /// something is pending again, so the worker carries on.
    fn release_retry(&self) -> bool {
        let mut active = self.retry_active.lock_unpoisoned();
        if self.is_pending() {
            return false;
        }
        *active = false;
        true
    }

    /// Keeps trying a save the store kept busy, on a thread of its own, with
    /// a delay that doubles up to [`RETRY_CAP`], until nothing is pending.
    /// Fails when the thread cannot start.
    fn retry_in_background(&self) -> io::Result<()> {
        let Some(store) = self.shared_as.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        if !self.claim_retry() {
            return Ok(());
        }
        thread::Builder::new()
            .name(RETRY_THREAD.into())
            .spawn(move || store.retry_until_written())
            .map(drop)
            .inspect_err(|_| *self.retry_active.lock_unpoisoned() = false)
    }

    fn retry_until_written(&self) {
        let mut delay = self.wait;
        loop {
            sleep(delay);
            match self.write_pending(None, || Ok(())) {
                Err(error) if is_transient(&error) => delay = next_delay(delay),
                Err(_) => {
                    *self.retry_active.lock_unpoisoned() = false;
                    return;
                }
                Ok(()) => {}
            }
            if self.release_retry() {
                return;
            }
        }
    }

    /// Routes every later failed write to `sink` too, while it returns true.
    pub fn report_failures_to(&self, sink: impl Fn(&str) -> bool + Send + Sync + 'static) {
        self.failure_sinks.lock_unpoisoned().push(Box::new(sink));
    }

    fn report(&self, error: &StorageError) {
        if is_transient(error) {
            warn!(
                state_dir = %self.dir.path().display(),
                %error,
                "default for new sessions is pending: storage is busy or unreachable, retrying later"
            );
            return;
        }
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

fn next_delay(delay: Duration) -> Duration {
    (delay * 2).min(RETRY_CAP)
}

/// Writes what every store still has pending, for a clean exit, waiting for
/// the writer as long as a save does. Answers one line for each store that
/// could not.
pub fn flush_all() -> Vec<String> {
    let stores: Vec<_> = STORES.lock_unpoisoned().values().cloned().collect();
    flush(&stores)
}

fn flush(stores: &[Arc<DefaultsStore>]) -> Vec<String> {
    stores
        .iter()
        .filter_map(|store| store.persist_for_exit().err())
        .map(|error| format!("{NOT_SAVED_PREFIX}{error}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{persist_model, read_model};
    use crate::sessions::{read_prefs, write_prefs};
    use crate::store::fault::FaultStore;
    use crate::store::{SqliteStore, install};
    use makima_domain::Effort;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    use tempfile::TempDir;
    use test_case::test_case;

    const HIGH: StoredThinking = StoredThinking::Effort {
        level: Effort::High,
    };
    const LOW: StoredThinking = StoredThinking::Effort { level: Effort::Low };
    const BROKEN: &str = "disk full";
    const RETRY_WAIT: Duration = Duration::from_millis(20);
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const RETRY_DEADLINE: Duration = Duration::from_secs(30);

    fn first_model() -> ModelId {
        ModelId::new("anthropic", "claude-sonnet-4")
    }

    fn second_model() -> ModelId {
        ModelId::new("openai", "gpt-5.4-nano")
    }

    fn state(directory: &TempDir) -> StateDir {
        StateDir::from_path(directory.path().to_path_buf())
    }

    fn store() -> (TempDir, Arc<DefaultsStore>) {
        let directory = TempDir::new().unwrap();
        let store = DefaultsStore::shared(&state(&directory));
        (directory, store)
    }

    /// Installs a store on `directory` that fails reads or writes on demand.
    fn faulty(directory: &TempDir) -> Arc<FaultStore> {
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(directory.path()).unwrap());
        let fault = Arc::new(FaultStore::new(inner));
        install(&state(directory), Arc::clone(&fault) as Arc<dyn Store>);
        fault
    }

    fn broken() -> Option<StoreError> {
        Some(StoreError::Io(BROKEN.to_owned()))
    }

    fn on_disk(directory: &TempDir) -> SavedDefaults {
        read_saved(&state(directory)).unwrap()
    }

    fn external_write(directory: &TempDir, model: &ModelId, thinking: StoredThinking) {
        let dir = state(directory);
        persist_model(&dir, model).unwrap();
        write_prefs(
            &dir,
            &Prefs {
                default_thinking: Some(thinking),
            },
        )
        .unwrap();
    }

    fn pair(model: &ModelId, thinking: StoredThinking) -> SavedDefaults {
        SavedDefaults {
            model: Some(model.clone()),
            thinking: Some(thinking),
        }
    }

    fn other_process(directory: &TempDir) -> DefaultsStore {
        DefaultsStore::load(state(directory))
    }

    fn shared_with_wait(directory: &TempDir, wait: Duration) -> Arc<DefaultsStore> {
        let mut store = other_process(directory);
        store.wait = wait;
        let store = Arc::new(store);
        store.shared_as.set(Arc::downgrade(&store)).unwrap();
        store
    }

    #[test]
    fn a_save_equal_to_the_stale_cache_still_reaches_the_store() {
        let (directory, store) = store();
        store.save(Some(&first_model()), Some(HIGH)).unwrap();
        external_write(&directory, &first_model(), LOW);
        store.save(None, Some(HIGH)).unwrap();
        assert_eq!(on_disk(&directory), pair(&first_model(), HIGH));
        assert_eq!(store.current(), pair(&first_model(), HIGH));
    }

    #[test]
    fn a_partial_save_keeps_the_value_another_process_wrote() {
        let (directory, store) = store();
        store.save(Some(&first_model()), Some(LOW)).unwrap();
        external_write(&directory, &second_model(), LOW);
        store.save(None, Some(HIGH)).unwrap();
        assert_eq!(on_disk(&directory), pair(&second_model(), HIGH));
        assert_eq!(store.current(), pair(&second_model(), HIGH));
    }

    #[test]
    fn a_saved_pair_replaces_the_pair_another_process_wrote() {
        let (directory, store) = store();
        store.save(Some(&first_model()), Some(LOW)).unwrap();
        store.record(Some(&first_model()), Some(HIGH));
        external_write(&directory, &second_model(), LOW);
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(&first_model(), HIGH));
    }

    #[test]
    fn confirming_reports_a_level_another_process_replaced() {
        let (directory, store) = store();
        store.record(None, Some(HIGH));
        store.confirm_thinking(HIGH).unwrap();
        external_write(&directory, &first_model(), LOW);
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Superseded)
        ));
        assert_eq!(on_disk(&directory), pair(&first_model(), LOW));
    }

    #[test]
    fn a_write_in_flight_never_lands_an_older_value_last() {
        let (directory, store) = store();
        store.record(Some(&first_model()), Some(StoredThinking::Off));
        let in_flight = store.writer.lock_unpoisoned();
        let older = thread::spawn({
            let store = Arc::clone(&store);
            move || store.persist()
        });
        store.record(Some(&second_model()), Some(HIGH));
        let newer = pair(&second_model(), HIGH);
        assert_eq!(store.current(), newer);
        drop(in_flight);
        older.join().unwrap().unwrap();
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), newer);
    }

    #[test]
    fn the_same_dir_shares_one_store() {
        let (directory, store) = store();
        store.record(Some(&first_model()), None);
        let again = DefaultsStore::shared(&state(&directory));
        assert_eq!(again.current().model, Some(first_model()));
    }

    #[test]
    fn failed_writes_reach_the_sinks_and_stay_pending() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        let (failures, received) = flume::unbounded();
        store.report_failures_to(move |message| failures.send(message.to_owned()).is_ok());
        fault.fail_writes(broken());
        assert!(store.save(Some(&first_model()), None).is_err());
        let message = received.try_recv().unwrap();
        assert!(message.starts_with(NOT_SAVED_PREFIX), "{message}");
        assert!(message.contains(BROKEN), "{message}");
        fault.fail_writes(None);
        store.persist().unwrap();
        assert_eq!(on_disk(&directory).model, Some(first_model()));
    }

    #[test]
    fn another_process_writing_the_store_is_observed() {
        let (directory, store) = store();
        assert_eq!(store.current(), SavedDefaults::default());
        external_write(&directory, &second_model(), HIGH);
        assert_eq!(store.current(), pair(&second_model(), HIGH));
        let dir = state(&directory);
        dir.store()
            .unwrap()
            .put_settings(&[], &[setting(settings::MODEL, None)])
            .unwrap();
        assert_eq!(store.current().model, None);
    }

    #[test]
    fn a_pending_value_is_not_replaced_by_the_store() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        fault.fail_writes(broken());
        assert!(store.save(Some(&first_model()), None).is_err());
        fault.fail_writes(None);
        persist_model(&state(&directory), &second_model()).unwrap();
        assert_eq!(store.current().model, Some(first_model()));
        store.persist().unwrap();
        assert_eq!(on_disk(&directory).model, Some(first_model()));
        assert_eq!(store.current().model, Some(first_model()));
    }

    #[test]
    fn concurrent_saves_from_two_processes_leave_a_pair_one_of_them_saved() {
        const ROUNDS: usize = 40;
        for _ in 0..ROUNDS {
            let directory = TempDir::new().unwrap();
            let first = other_process(&directory);
            let second = other_process(&directory);
            let barrier = Barrier::new(2);
            thread::scope(|scope| {
                scope.spawn(|| {
                    barrier.wait();
                    first.save(Some(&first_model()), Some(HIGH)).unwrap();
                });
                scope.spawn(|| {
                    barrier.wait();
                    second.save(Some(&second_model()), Some(LOW)).unwrap();
                });
            });
            let saved = on_disk(&directory);
            assert!(
                saved == pair(&first_model(), HIGH) || saved == pair(&second_model(), LOW),
                "mixed pair {saved:?}"
            );
        }
    }

    #[test]
    fn a_process_sees_the_save_another_made_after_its_own_write() {
        let directory = TempDir::new().unwrap();
        let first = other_process(&directory);
        let second = other_process(&directory);
        first.save(Some(&first_model()), Some(HIGH)).unwrap();
        second.save(Some(&second_model()), Some(LOW)).unwrap();
        assert_eq!(first.current(), pair(&second_model(), LOW));
    }

    #[test]
    fn confirming_waits_for_the_store_not_for_memory() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        store.record(None, Some(HIGH));
        fault.fail_writes(broken());
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Storage(_))
        ));
        fault.fail_writes(None);
        store.confirm_thinking(HIGH).unwrap();
        assert_eq!(on_disk(&directory).thinking, Some(HIGH));
    }

    #[test]
    fn saving_a_level_another_save_replaced_is_reported() {
        let directory = TempDir::new().unwrap();
        let first = other_process(&directory);
        first.save(None, Some(HIGH)).unwrap();
        let second = other_process(&directory);
        second.save(None, Some(LOW)).unwrap();
        assert!(matches!(
            first.confirm_thinking(HIGH),
            Err(ConfirmError::Superseded)
        ));
    }

    #[test]
    fn a_thinking_save_ordered_before_a_newer_choice_is_dropped() {
        let (_directory, store) = store();
        let earlier = store.next_sequence();
        assert!(store.record_ordered(store.next_sequence(), || true, None, Some(HIGH)));
        assert!(matches!(
            store.save_thinking(earlier, LOW),
            Err(ConfirmError::Superseded)
        ));
        assert_eq!(store.current().thinking, Some(HIGH));
    }

    #[test]
    fn a_replaced_follower_cannot_record_after_its_replacement() {
        let (_directory, store) = store();
        let published = AtomicBool::new(true);
        let (entered_tx, entered) = flume::bounded(1);
        let (release_tx, release) = flume::bounded::<()>(1);
        thread::scope(|scope| {
            scope.spawn(|| {
                store.record_while(
                    || {
                        let was_published = published.load(Ordering::SeqCst);
                        entered_tx.send(()).unwrap();
                        release.recv().unwrap();
                        was_published
                    },
                    Some(&first_model()),
                    Some(HIGH),
                );
            });
            entered.recv().unwrap();
            published.store(false, Ordering::SeqCst);
            scope.spawn(|| {
                store.record_while(
                    || !published.load(Ordering::SeqCst),
                    Some(&second_model()),
                    Some(LOW),
                );
            });
            release_tx.send(()).unwrap();
        });
        assert_eq!(store.current(), pair(&second_model(), LOW));
    }

    #[test]
    fn a_busy_store_leaves_the_values_pending() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        store.record(Some(&first_model()), Some(HIGH));
        fault.fail_writes(Some(StoreError::Busy));
        assert!(store.persist().is_err_and(|error| is_transient(&error)));
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Pending)
        ));
        assert_eq!(on_disk(&directory), SavedDefaults::default());
        assert_eq!(store.current(), pair(&first_model(), HIGH));
        fault.fail_writes(None);
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(&first_model(), HIGH));
    }

    #[test]
    fn a_store_unreadable_at_load_is_read_on_the_next_current() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        external_write(&directory, &second_model(), LOW);
        fault.fail_reads(Some(StoreError::Busy));
        let loading = other_process(&directory);
        assert_eq!(loading.current(), SavedDefaults::default());
        fault.fail_reads(None);
        assert_eq!(loading.current(), pair(&second_model(), LOW));
    }

    #[test]
    fn a_save_that_landed_but_could_not_be_verified_is_not_pending() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        store.save(Some(&first_model()), Some(HIGH)).unwrap();
        fault.fail_reads(Some(StoreError::Disconnected));
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Unverified)
        ));
        fault.fail_reads(None);
        store.confirm_thinking(HIGH).unwrap();
    }

    #[test]
    fn the_exit_flush_spends_one_wait_on_the_writer() {
        let directory = TempDir::new().unwrap();
        let mut store = other_process(&directory);
        store.wait = RETRY_WAIT;
        let store = Arc::new(store);
        store.record(Some(&first_model()), Some(HIGH));
        let _writer = store.writer.lock_unpoisoned();
        let unsaved = flush(&[Arc::clone(&store)]);
        assert_eq!(unsaved.len(), 1);
        assert!(unsaved[0].starts_with(NOT_SAVED_PREFIX));
    }

    #[test]
    fn an_older_sequence_never_replaces_a_newer_record() {
        let (_directory, store) = store();
        let older = store.next_sequence();
        let newer = store.next_sequence();
        assert!(store.record_ordered(newer, || true, None, Some(HIGH)));
        assert!(!store.record_ordered(older, || true, None, Some(LOW)));
        assert_eq!(store.current().thinking, Some(HIGH));
    }

    #[test]
    fn a_retry_worker_hands_over_only_when_nothing_is_pending() {
        let (_directory, store) = store();
        assert!(store.claim_retry());
        assert!(!store.claim_retry());
        store.record(None, Some(HIGH));
        assert!(!store.release_retry());
        store.persist().unwrap();
        assert!(store.release_retry());
        assert!(store.claim_retry());
    }

    #[test]
    fn current_serves_the_cache_while_the_store_is_unreadable() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        store.save(Some(&first_model()), Some(HIGH)).unwrap();
        external_write(&directory, &second_model(), LOW);
        fault.fail_reads(Some(StoreError::Busy));
        assert_eq!(store.current(), pair(&first_model(), HIGH));
        fault.fail_reads(None);
        assert_eq!(store.current(), pair(&second_model(), LOW));
    }

    #[test_case(StoreError::Busy ; "busy")]
    #[test_case(StoreError::Disconnected ; "disconnected")]
    #[test_case(StoreError::Timeout ; "timeout")]
    fn a_transient_store_error_is_pending_not_a_failed_save(error: StoreError) {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = other_process(&directory);
        let (failures, received) = flume::unbounded();
        store.report_failures_to(move |message| failures.send(message.to_owned()).is_ok());
        store.record(Some(&first_model()), Some(HIGH));
        fault.fail_writes(Some(error));
        assert!(store.persist().is_err_and(|error| is_transient(&error)));
        assert!(received.try_recv().is_err());
    }

    #[test]
    fn the_exit_flush_waits_for_a_writer_done_within_the_wait() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(other_process(&directory));
        store.record(Some(&first_model()), Some(HIGH));
        let held = store.writer.lock_unpoisoned();
        let (started_tx, started) = flume::bounded(1);
        let flushing = thread::spawn({
            let store = Arc::clone(&store);
            move || {
                started_tx.send(()).unwrap();
                flush(&[store])
            }
        });
        started.recv().unwrap();
        drop(held);
        assert!(flushing.join().unwrap().is_empty());
        assert_eq!(on_disk(&directory), pair(&first_model(), HIGH));
    }

    #[test]
    fn the_exit_flush_names_a_save_the_store_prevented() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = Arc::new(other_process(&directory));
        store.record(Some(&first_model()), Some(HIGH));
        fault.fail_writes(Some(StoreError::Busy));
        let unsaved = flush(&[store]);
        assert_eq!(unsaved.len(), 1);
        assert!(unsaved[0].starts_with(NOT_SAVED_PREFIX));
    }

    #[test]
    fn a_save_the_store_kept_busy_is_retried_until_it_lands() {
        let directory = TempDir::new().unwrap();
        let fault = faulty(&directory);
        let store = shared_with_wait(&directory, RETRY_WAIT);
        store.record(Some(&first_model()), Some(HIGH));
        fault.fail_writes(Some(StoreError::Busy));
        assert!(store.persist().is_err_and(|error| is_transient(&error)));
        assert_eq!(on_disk(&directory), SavedDefaults::default());
        fault.fail_writes(None);
        let deadline = Instant::now() + RETRY_DEADLINE;
        while on_disk(&directory) != pair(&first_model(), HIGH) {
            assert!(Instant::now() < deadline, "the retry never wrote");
            thread::yield_now();
        }
    }

    #[test_case(Duration::from_secs(5), Duration::from_secs(10) ; "doubles")]
    #[test_case(Duration::from_secs(20), RETRY_CAP ; "stops_at_the_cap")]
    #[test_case(RETRY_CAP, RETRY_CAP ; "stays_at_the_cap")]
    fn the_retry_delay_grows_to_a_cap(delay: Duration, expected: Duration) {
        assert_eq!(next_delay(delay), expected);
    }

    #[test]
    fn a_record_of_one_field_does_not_order_the_other() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(other_process(&directory));
        let model_change = store.next_sequence();
        let thinking_change = store.next_sequence();
        assert!(store.record_ordered(thinking_change, || true, None, Some(HIGH)));
        assert!(store.record_ordered(model_change, || true, Some(&first_model()), None));
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(&first_model(), HIGH));
        assert_eq!(
            other_process(&directory).current(),
            pair(&first_model(), HIGH)
        );
    }

    #[test]
    fn an_older_model_record_loses_to_a_newer_model_record() {
        let (_directory, store) = store();
        let older = store.next_sequence();
        let newer = store.next_sequence();
        assert!(store.record_ordered(newer, || true, Some(&second_model()), None));
        assert!(!store.record_ordered(older, || true, Some(&first_model()), None));
        assert_eq!(store.current().model, Some(second_model()));
    }

    #[test]
    fn a_seeded_field_is_replaced_by_any_later_choice_of_it() {
        let (_directory, store) = store();
        let choice = store.next_sequence();
        let running = pair(&second_model(), LOW);
        assert!(store.seed(|| true, &running));
        assert!(store.record_ordered(choice, || true, Some(&first_model()), None));
        assert!(!store.seed(|| true, &running));
        assert_eq!(store.current(), pair(&first_model(), LOW));
    }

    #[test]
    fn a_seed_never_overwrites_a_model_another_process_saved() {
        let directory = TempDir::new().unwrap();
        let first = other_process(&directory);
        let second = other_process(&directory);
        second.save(Some(&second_model()), None).unwrap();
        assert!(first.seed(|| true, &pair(&first_model(), LOW)));
        let sequence = first.next_sequence();
        assert!(first.record_ordered(sequence, || true, None, Some(HIGH)));
        first.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(&second_model(), HIGH));
        assert_eq!(
            other_process(&directory).current(),
            pair(&second_model(), HIGH)
        );
        assert_eq!(first.current(), pair(&second_model(), HIGH));
    }

    #[test]
    fn a_seed_fills_the_field_a_first_save_leaves_empty() {
        let (directory, store) = store();
        assert!(store.seed(|| true, &pair(&first_model(), LOW)));
        let sequence = store.next_sequence();
        assert!(store.record_ordered(sequence, || true, None, Some(HIGH)));
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(&first_model(), HIGH));
    }

    #[test]
    fn a_save_keeps_prefs_and_model_in_their_settings() {
        let (directory, store) = store();
        store.save(Some(&first_model()), Some(HIGH)).unwrap();
        let dir = state(&directory);
        assert_eq!(read_model(&dir), Some(first_model()));
        assert_eq!(read_prefs(&dir).default_thinking, Some(HIGH));
    }
}
