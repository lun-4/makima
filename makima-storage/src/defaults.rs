//! The model and thinking new sessions start from. The whole process shares
//! one store per state dir: reads come from memory, so a session opened right
//! after a change sees it, and writes go through one writer that always
//! persists the latest values, so an older change never lands after a newer
//! one. A write decides from the files themselves, not from memory, and an
//! advisory lock file serializes every read-modify-write of the pair across
//! processes, so a stale cache never makes a save look done and two
//! processes never leave a pair neither chose. A store with nothing of its
//! own pending re-reads the files when another process changed them.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, TryLockError as MutexTryLockError, Weak};
use std::thread::{self, sleep};
use std::time::{Duration, Instant, SystemTime};

use makima_domain::LockExt;
use thiserror::Error;
use tracing::warn;

use crate::model::{MODEL_FILE, persist_model, read_model};
use crate::sessions::{PREFS_FILE, Prefs, StoredThinking, read_prefs, write_prefs};
use crate::{StateDir, StorageError};

const LOCK_FILE: &str = "defaults.lock";
const LOCK_WAIT: Duration = Duration::from_secs(5);
const LOCK_POLL: Duration = Duration::from_millis(20);
const RETRY_CAP: Duration = Duration::from_secs(30);
const RETRY_THREAD: &str = "defaults-retry";

pub const SUPERSEDED: &str = "another session changed the default thinking";
pub const SAVE_PENDING: &str =
    "another process is saving; the default stays pending and is retried";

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
}

/// What asking for the cross-process lock came to.
enum LockOutcome {
    Acquired(File),
    /// Another process held it for the whole wait.
    Busy,
    /// The filesystem does not do advisory locks, so the pair is written
    /// without one rather than never saved.
    Unsupported,
    Error(io::Error),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavedDefaults {
    pub model: Option<String>,
    pub thinking: Option<StoredThinking>,
}

enum Settled {
    Acquired,
    Unsupported,
}

impl Settled {
    fn with(self, file: File) -> LockOutcome {
        match self {
            Self::Acquired => LockOutcome::Acquired(file),
            Self::Unsupported => LockOutcome::Unsupported,
        }
    }
}

pub struct DefaultsStore {
    dir: StateDir,
    lock_wait: Duration,
    recorded: Mutex<Recorded>,
    /// Held across a write, so writers run one at a time.
    writer: Mutex<()>,
    /// When the lock last stayed busy for a whole wait.
    busy_since: Mutex<Option<Instant>>,
    /// Set while a background retry of a busy save runs.
    retrying: AtomicBool,
    /// This store as shared, for the background retry to keep alive.
    shared_as: OnceLock<Weak<DefaultsStore>>,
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
        Arc::clone(stores.entry(dir.path().to_path_buf()).or_insert_with(|| {
            let store = Arc::new(Self::load(dir.clone()));
            let _ = store.shared_as.set(Arc::downgrade(&store));
            store
        }))
    }

    fn load(dir: StateDir) -> Self {
        let locked = matches!(
            Self::acquire(&dir, Duration::ZERO),
            LockOutcome::Acquired(_) | LockOutcome::Unsupported
        );
        let stamp = if locked {
            Self::stamp(&dir)
        } else {
            FileStamp::default()
        };
        let values = Self::read(&dir);
        Self {
            dir,
            lock_wait: LOCK_WAIT,
            recorded: Mutex::new(Recorded {
                values,
                unsaved: SavedDefaults::default(),
                revision: 0,
                persisted: 0,
                stamp,
            }),
            writer: Mutex::new(()),
            busy_since: Mutex::new(None),
            retrying: AtomicBool::new(false),
            shared_as: OnceLock::new(),
            failure_sinks: Mutex::default(),
        }
    }

    /// The cross-process lock held across a read of the pair, or a
    /// read-modify-write of it, so no process sees or leaves half of
    /// another's save. Waits up to `wait` for another holder.
    fn acquire(dir: &StateDir, wait: Duration) -> LockOutcome {
        let file = match OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(dir.path().join(LOCK_FILE))
        {
            Ok(file) => file,
            Err(error) => return LockOutcome::Error(error),
        };
        let deadline = Instant::now() + wait;
        loop {
            match Self::settle(file.try_lock()) {
                Some(settled) => return settled.with(file),
                None if Instant::now() < deadline => sleep(LOCK_POLL),
                None => return LockOutcome::Busy,
            }
        }
    }

    /// Classifies one attempt: `None` means another holder, so wait. Any
    /// other failure to lock means the filesystem cannot.
    fn settle(attempt: Result<(), TryLockError>) -> Option<Settled> {
        match attempt {
            Ok(()) => Some(Settled::Acquired),
            Err(TryLockError::WouldBlock) => None,
            Err(TryLockError::Error(_)) => Some(Settled::Unsupported),
        }
    }

    /// The error a lock that was not acquired answers with; `None` when the
    /// caller may go on, holding the lock or on a filesystem without any.
    fn denied(&self, outcome: LockOutcome) -> Result<Option<File>, StorageError> {
        match outcome {
            LockOutcome::Acquired(file) => Ok(Some(file)),
            LockOutcome::Unsupported => Ok(None),
            LockOutcome::Busy => Err(StorageError::LockBusy(self.dir.path().join(LOCK_FILE))),
            LockOutcome::Error(error) => Err(error.into()),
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
    /// none pending, a change another process made to the files is read. It
    /// never waits, for the UI calls it: a writer or lock held elsewhere
    /// answers with the cached values, and the next call refreshes.
    pub fn current(&self) -> SavedDefaults {
        {
            let recorded = self.recorded.lock_unpoisoned();
            if recorded.persisted != recorded.revision || recorded.stamp == Self::stamp(&self.dir) {
                return recorded.values.clone();
            }
        }
        let _writer = match self.writer.try_lock() {
            Ok(guard) => guard,
            Err(MutexTryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(MutexTryLockError::WouldBlock) => return self.cached(),
        };
        let _lock = match Self::acquire(&self.dir, Duration::ZERO) {
            LockOutcome::Acquired(file) => Some(file),
            LockOutcome::Unsupported => None,
            LockOutcome::Busy | LockOutcome::Error(_) => return self.cached(),
        };
        let mut recorded = self.recorded.lock_unpoisoned();
        let stamp = Self::stamp(&self.dir);
        if recorded.persisted == recorded.revision && recorded.stamp != stamp {
            recorded.values = Self::read(&self.dir);
            recorded.stamp = stamp;
        }
        recorded.values.clone()
    }

    fn cached(&self) -> SavedDefaults {
        self.recorded.lock_unpoisoned().values.clone()
    }

    /// Records new values in memory (`None` leaves that one as it is on disk)
    /// and returns whether a write is due. A value equal to the cached one
    /// still counts: the files may have changed since, and the writer checks
    /// them.
    pub fn record(&self, model: Option<&str>, thinking: Option<StoredThinking>) -> bool {
        self.record_while(|| true, model, thinking)
    }

    /// Like [`Self::record`], but only while `current` holds, checked under
    /// the same lock as the record. A follower that was replaced cannot pass
    /// the check, pause, and record after the replacement did. `current` must
    /// be quick and must not call this store.
    pub fn record_while(
        &self,
        current: impl FnOnce() -> bool,
        model: Option<&str>,
        thinking: Option<StoredThinking>,
    ) -> bool {
        if model.is_none() && thinking.is_none() {
            return false;
        }
        let mut recorded = self.recorded.lock_unpoisoned();
        if !current() {
            return false;
        }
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

    /// Saves `level` and answers whether it is what the files hold once the
    /// write is done, so a newer choice that landed first is reported, not
    /// hidden behind a success.
    pub fn save_thinking(&self, level: StoredThinking) -> Result<(), ConfirmError> {
        self.record(None, Some(level));
        self.confirm_thinking(level)
    }

    /// Waits for what is recorded to be written, then reports whether the
    /// files hold `level` as the thinking default. The root's own commit
    /// recorded it; a later commit by another root, or another process, may
    /// have replaced it. Nothing is recorded here, so it cannot overwrite a
    /// newer choice, and the answer comes from the files, not from memory.
    pub fn confirm_thinking(&self, level: StoredThinking) -> Result<(), ConfirmError> {
        self.persist().map_err(Self::pending)?;
        let _lock = self
            .denied(Self::acquire(&self.dir, self.lock_wait))
            .map_err(Self::pending)?;
        let saved = Self::read(&self.dir).thinking;
        if saved == Some(level) {
            Ok(())
        } else {
            Err(ConfirmError::Superseded)
        }
    }

    fn pending(error: StorageError) -> ConfirmError {
        match error {
            StorageError::LockBusy(_) => ConfirmError::Pending,
            other => other.into(),
        }
    }

    /// Writes what is recorded, unless the files hold it already. The files
    /// are read under the writer, and model and thinking are written
    /// together when they differ from them. While another process holds the
    /// lock nothing is written and the values stay pending for the next call
    /// or the flush at exit, and a background writer retries it with a
    /// growing delay. A lock that stayed busy for a whole wait is not waited
    /// on again for another one. Blocking: async callers run it on a
    /// blocking thread.
    pub fn persist(&self) -> Result<(), StorageError> {
        let result = self.persist_waiting(false);
        if matches!(result, Err(StorageError::LockBusy(_))) {
            self.retry_in_background();
        }
        result
    }

    fn persist_waiting(&self, patient: bool) -> Result<(), StorageError> {
        let _writer = self.writer.lock_unpoisoned();
        let (unsaved, revision) = {
            let recorded = self.recorded.lock_unpoisoned();
            if recorded.persisted == recorded.revision {
                return Ok(());
            }
            (recorded.unsaved.clone(), recorded.revision)
        };
        let recently_busy = self
            .busy_since
            .lock_unpoisoned()
            .is_some_and(|since| since.elapsed() < self.lock_wait);
        let lock = if recently_busy && !patient {
            Err(StorageError::LockBusy(self.dir.path().join(LOCK_FILE)))
        } else {
            self.denied(Self::acquire(&self.dir, self.lock_wait))
        };
        let _lock = match lock {
            Ok(lock) => {
                *self.busy_since.lock_unpoisoned() = None;
                lock
            }
            Err(error) => {
                if matches!(error, StorageError::LockBusy(_)) {
                    *self.busy_since.lock_unpoisoned() = Some(Instant::now());
                }
                self.report(&error);
                return Err(error);
            }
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
            self.write(&on_disk, &target)
                .map(|()| Self::stamp(&self.dir))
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

    fn write(&self, on_disk: &SavedDefaults, target: &SavedDefaults) -> Result<(), StorageError> {
        if let Some(spec) = target.model.as_deref()
            && on_disk.model != target.model
        {
            persist_model(&self.dir, spec)?;
        }
        if on_disk.thinking != target.thinking {
            write_prefs(
                &self.dir,
                &Prefs {
                    default_thinking: target.thinking,
                },
            )?;
        }
        Ok(())
    }

    fn is_pending(&self) -> bool {
        let recorded = self.recorded.lock_unpoisoned();
        recorded.persisted != recorded.revision
    }

    /// Keeps trying a save the lock kept busy, on a thread of its own, with a
    /// delay that doubles up to [`RETRY_CAP`], until nothing is pending.
    fn retry_in_background(&self) {
        let Some(store) = self.shared_as.get().and_then(Weak::upgrade) else {
            return;
        };
        if self.retrying.swap(true, Ordering::AcqRel) {
            return;
        }
        let spawned = thread::Builder::new()
            .name(RETRY_THREAD.into())
            .spawn(move || store.retry_until_written());
        if spawned.is_err() {
            self.retrying.store(false, Ordering::Release);
        }
    }

    fn retry_until_written(&self) {
        let mut delay = self.lock_wait;
        while self.is_pending() {
            sleep(delay);
            match self.persist_waiting(true) {
                Err(StorageError::LockBusy(_)) => delay = next_delay(delay),
                Err(_) => break,
                Ok(()) => {}
            }
        }
        self.retrying.store(false, Ordering::Release);
    }

    /// Routes every later failed write to `sink` too, while it returns true.
    pub fn report_failures_to(&self, sink: impl Fn(&str) -> bool + Send + Sync + 'static) {
        self.failure_sinks.lock_unpoisoned().push(Box::new(sink));
    }

    fn report(&self, error: &StorageError) {
        if let StorageError::LockBusy(path) = error {
            warn!(
                state_dir = %self.dir.path().display(),
                lock = %path.display(),
                "default for new sessions is pending: another process holds the lock, retrying later"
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
/// the lock as long as a save does. Answers one line for each store that
/// could not.
pub fn flush_all() -> Vec<String> {
    let stores: Vec<_> = STORES.lock_unpoisoned().values().cloned().collect();
    flush(&stores)
}

fn flush(stores: &[Arc<DefaultsStore>]) -> Vec<String> {
    stores
        .iter()
        .filter_map(|store| store.persist_waiting(true).err())
        .map(|error| format!("{NOT_SAVED_PREFIX}{error}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sessions::Effort;
    use std::fs;
    use std::thread;
    use tempfile::TempDir;
    use test_case::test_case;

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

    fn other_process(directory: &TempDir) -> DefaultsStore {
        DefaultsStore::load(StateDir::from_path(directory.path().to_path_buf()))
    }

    #[test]
    fn concurrent_saves_from_two_processes_leave_a_pair_one_of_them_saved() {
        const ROUNDS: usize = 40;
        for _ in 0..ROUNDS {
            let directory = TempDir::new().unwrap();
            let first = other_process(&directory);
            let second = other_process(&directory);
            let barrier = std::sync::Barrier::new(2);
            thread::scope(|scope| {
                scope.spawn(|| {
                    barrier.wait();
                    first.save(Some(FIRST), Some(HIGH)).unwrap();
                });
                scope.spawn(|| {
                    barrier.wait();
                    second.save(Some(SECOND), Some(LOW)).unwrap();
                });
            });
            let saved = on_disk(&directory);
            assert!(
                saved == pair(FIRST, HIGH) || saved == pair(SECOND, LOW),
                "mixed pair {saved:?}"
            );
        }
    }

    #[test]
    fn a_process_sees_the_save_another_made_after_its_own_write() {
        let directory = TempDir::new().unwrap();
        let first = other_process(&directory);
        let second = other_process(&directory);
        first.save(Some(FIRST), Some(HIGH)).unwrap();
        second.save(Some(SECOND), Some(LOW)).unwrap();
        assert_eq!(first.current(), pair(SECOND, LOW));
    }

    #[test]
    fn confirming_waits_for_the_files_not_for_memory() {
        let (directory, store) = store();
        store.persist().unwrap();
        store.record(None, Some(HIGH));
        let blocked = directory.path().join(PREFS_FILE);
        fs::create_dir(&blocked).unwrap();
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Storage(_))
        ));
        fs::remove_dir(&blocked).unwrap();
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
    fn a_replaced_follower_cannot_record_after_its_replacement() {
        let (_directory, store) = store();
        let published = std::sync::atomic::AtomicBool::new(true);
        let (entered_tx, entered) = flume::bounded(1);
        let (release_tx, release) = flume::bounded::<()>(1);
        thread::scope(|scope| {
            scope.spawn(|| {
                store.record_while(
                    || {
                        let was_published = published.load(std::sync::atomic::Ordering::SeqCst);
                        entered_tx.send(()).unwrap();
                        release.recv().unwrap();
                        was_published
                    },
                    Some(FIRST),
                    Some(HIGH),
                );
            });
            entered.recv().unwrap();
            published.store(false, std::sync::atomic::Ordering::SeqCst);
            scope.spawn(|| {
                store.record_while(
                    || !published.load(std::sync::atomic::Ordering::SeqCst),
                    Some(SECOND),
                    Some(LOW),
                );
            });
            release_tx.send(()).unwrap();
        });
        assert_eq!(store.current(), pair(SECOND, LOW));
    }

    fn impatient(directory: &TempDir) -> DefaultsStore {
        let mut store = other_process(directory);
        store.lock_wait = Duration::ZERO;
        store
    }

    fn hold_lock(directory: &TempDir) -> LockOutcome {
        DefaultsStore::acquire(
            &StateDir::from_path(directory.path().to_path_buf()),
            Duration::ZERO,
        )
    }

    #[test]
    fn a_busy_lock_leaves_the_files_alone_and_the_values_pending() {
        let directory = TempDir::new().unwrap();
        let store = impatient(&directory);
        store.record(Some(FIRST), Some(HIGH));
        let held = hold_lock(&directory);
        assert!(matches!(held, LockOutcome::Acquired(_)));
        assert!(matches!(store.persist(), Err(StorageError::LockBusy(_))));
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Pending)
        ));
        assert_eq!(on_disk(&directory), SavedDefaults::default());
        assert_eq!(store.current(), pair(FIRST, HIGH));
        drop(held);
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
    }

    #[test]
    fn a_lock_file_that_cannot_be_opened_is_a_failed_write() {
        let directory = TempDir::new().unwrap();
        let store = impatient(&directory);
        let (failures, received) = flume::unbounded();
        store.report_failures_to(move |message| failures.send(message.to_owned()).is_ok());
        let blocked = directory.path().join(LOCK_FILE);
        fs::remove_file(&blocked).unwrap();
        fs::create_dir(&blocked).unwrap();
        store.record(Some(FIRST), Some(HIGH));
        assert!(matches!(store.persist(), Err(StorageError::Io(_))));
        assert!(received.try_recv().unwrap().starts_with(NOT_SAVED_PREFIX));
        assert_eq!(on_disk(&directory), SavedDefaults::default());
        fs::remove_dir(&blocked).unwrap();
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
    }

    #[test]
    fn a_filesystem_without_locks_still_saves() {
        let unsupported = io::Error::from(io::ErrorKind::Unsupported);
        assert!(matches!(
            DefaultsStore::settle(Err(TryLockError::Error(unsupported))),
            Some(Settled::Unsupported)
        ));
        assert!(DefaultsStore::settle(Err(TryLockError::WouldBlock)).is_none());
        let directory = TempDir::new().unwrap();
        let store = impatient(&directory);
        assert!(matches!(store.denied(LockOutcome::Unsupported), Ok(None)));
    }

    #[test]
    fn current_does_not_wait_for_a_held_lock() {
        let directory = TempDir::new().unwrap();
        let store = other_process(&directory);
        store.save(Some(FIRST), Some(HIGH)).unwrap();
        external_write(&directory, SECOND, LOW);
        let held = hold_lock(&directory);
        assert_eq!(store.current(), pair(FIRST, HIGH));
        drop(held);
        assert_eq!(store.current(), pair(SECOND, LOW));
    }

    #[test]
    fn a_busy_lock_is_pending_not_a_failed_save() {
        let directory = TempDir::new().unwrap();
        let store = impatient(&directory);
        let (failures, received) = flume::unbounded();
        store.report_failures_to(move |message| failures.send(message.to_owned()).is_ok());
        store.record(Some(FIRST), Some(HIGH));
        let held = hold_lock(&directory);
        assert!(matches!(store.persist(), Err(StorageError::LockBusy(_))));
        assert!(received.try_recv().is_err());
        drop(held);
    }

    #[test]
    fn the_exit_flush_waits_for_a_lock_released_within_the_wait() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(other_process(&directory));
        store.record(Some(FIRST), Some(HIGH));
        let held = hold_lock(&directory);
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
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
    }

    #[test]
    fn the_exit_flush_names_a_save_the_lock_prevented() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(impatient(&directory));
        store.record(Some(FIRST), Some(HIGH));
        let held = hold_lock(&directory);
        let unsaved = flush(&[store]);
        assert_eq!(unsaved.len(), 1);
        assert!(unsaved[0].starts_with(NOT_SAVED_PREFIX));
        drop(held);
    }

    const RETRY_WAIT: Duration = Duration::from_millis(20);
    const RETRY_DEADLINE: Duration = Duration::from_secs(10);

    fn shared_with_wait(directory: &TempDir, wait: Duration) -> Arc<DefaultsStore> {
        let mut store = other_process(directory);
        store.lock_wait = wait;
        let store = Arc::new(store);
        store.shared_as.set(Arc::downgrade(&store)).unwrap();
        store
    }

    #[test]
    fn a_save_the_lock_kept_busy_is_retried_until_it_lands() {
        let directory = TempDir::new().unwrap();
        let store = shared_with_wait(&directory, RETRY_WAIT);
        store.record(Some(FIRST), Some(HIGH));
        let held = hold_lock(&directory);
        assert!(matches!(store.persist(), Err(StorageError::LockBusy(_))));
        assert_eq!(on_disk(&directory), SavedDefaults::default());
        drop(held);
        let deadline = Instant::now() + RETRY_DEADLINE;
        while on_disk(&directory) != pair(FIRST, HIGH) {
            assert!(Instant::now() < deadline, "the retry never wrote");
            thread::yield_now();
        }
    }

    #[test]
    fn a_lock_that_just_stayed_busy_is_not_waited_on_again() {
        let directory = TempDir::new().unwrap();
        let store = shared_with_wait(&directory, Duration::from_secs(60));
        store.record(Some(FIRST), Some(HIGH));
        *store.busy_since.lock_unpoisoned() = Some(Instant::now());
        let held = hold_lock(&directory);
        assert!(matches!(store.persist(), Err(StorageError::LockBusy(_))));
        drop(held);
    }

    #[test_case(Duration::from_secs(5), Duration::from_secs(10) ; "doubles")]
    #[test_case(Duration::from_secs(20), RETRY_CAP ; "stops_at_the_cap")]
    #[test_case(RETRY_CAP, RETRY_CAP ; "stays_at_the_cap")]
    fn the_retry_delay_grows_to_a_cap(delay: Duration, expected: Duration) {
        assert_eq!(next_delay(delay), expected);
    }
}
