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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, TryLockError as MutexTryLockError, Weak};
use std::thread::{self, sleep};
use std::time::{Duration, Instant, SystemTime};

use makima_domain::LockExt;
use thiserror::Error;
use tracing::warn;

use crate::model::{MODEL_FILE, persist_model, read_model};
use crate::sessions::{PREFS_FILE, Prefs, read_prefs, write_prefs};
use crate::{StateDir, StorageError};
use makima_domain::StoredThinking;

const LOCK_FILE: &str = "defaults.lock";
const LOCK_WAIT: Duration = Duration::from_secs(5);
const LOCK_POLL: Duration = Duration::from_millis(20);
const RETRY_CAP: Duration = Duration::from_secs(30);
const RETRY_THREAD: &str = "defaults-retry";
pub const SUPERSEDED: &str = "another session changed the default thinking";
pub const UNVERIFIED: &str = "default saved, could not verify: another process is using it";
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
    #[error("{UNVERIFIED}")]
    Unverified,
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

/// Whether `code` is what a lock attempt fails with on a filesystem that
/// cannot lock at all.
#[cfg(unix)]
fn lacks_locking(code: i32) -> bool {
    use rustix::io::Errno;
    [Errno::NOLCK, Errno::NOSYS, Errno::NOTSUP, Errno::OPNOTSUPP]
        .iter()
        .any(|errno| errno.raw_os_error() == code)
}

#[cfg(not(unix))]
fn lacks_locking(_code: i32) -> bool {
    false
}

/// What one attempt to take the lock came to.
enum Attempt {
    Acquired,
    /// Another holder has it.
    Wait,
    Interrupted,
    Unsupported,
    Failed(io::Error),
}

pub struct DefaultsStore {
    dir: StateDir,
    lock_wait: Duration,
    recorded: Mutex<Recorded>,
    /// Held across a write, so writers run one at a time.
    writer: Mutex<()>,
    /// When the lock last stayed busy for a whole wait.
    busy_since: Mutex<Option<Instant>>,
    /// Whether a background retry of a busy save owns the pending values.
    retry_active: Mutex<bool>,
    /// Hands out the order of records, taken where each change is committed.
    sequence: AtomicU64,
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
    /// What this process ran with where nothing was saved: written only for
    /// a field still empty on disk, never as a choice.
    seeded: SavedDefaults,
    revision: u64,
    persisted: u64,
    /// The newest sequence recorded for the model and for the thinking; an
    /// older one is a stale choice of that field alone.
    newest_model: u64,
    newest_thinking: u64,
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

    /// Reads both files while holding the lock. While another process holds
    /// it, nothing is read: the values start empty with an empty stamp, so the
    /// first `current()` that gets the lock reads them whole.
    fn load(dir: StateDir) -> Self {
        let (values, stamp) = match Self::acquire(&dir, Duration::ZERO) {
            LockOutcome::Acquired(_lock) => (Self::read(&dir), Self::stamp(&dir)),
            LockOutcome::Unsupported => (Self::read(&dir), Self::stamp(&dir)),
            LockOutcome::Busy | LockOutcome::Error(_) => {
                (SavedDefaults::default(), FileStamp::default())
            }
        };
        Self {
            dir,
            lock_wait: LOCK_WAIT,
            recorded: Mutex::new(Recorded {
                values,
                unsaved: SavedDefaults::default(),
                seeded: SavedDefaults::default(),
                revision: 0,
                persisted: 0,
                newest_model: 0,
                newest_thinking: 0,
                stamp,
            }),
            writer: Mutex::new(()),
            busy_since: Mutex::new(None),
            retry_active: Mutex::new(false),
            sequence: AtomicU64::new(0),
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
                Attempt::Acquired => return LockOutcome::Acquired(file),
                Attempt::Unsupported => return LockOutcome::Unsupported,
                Attempt::Failed(error) => return LockOutcome::Error(error),
                Attempt::Interrupted => {}
                Attempt::Wait if Instant::now() < deadline => sleep(LOCK_POLL),
                Attempt::Wait => return LockOutcome::Busy,
            }
        }
    }

    /// Classifies one attempt. Only an error that says the filesystem cannot
    /// lock allows writing without the lock; any other is an operational
    /// failure, and an interruption is simply tried again.
    fn settle(attempt: Result<(), TryLockError>) -> Attempt {
        match attempt {
            Ok(()) => Attempt::Acquired,
            Err(TryLockError::WouldBlock) => Attempt::Wait,
            Err(TryLockError::Error(error)) if error.kind() == io::ErrorKind::Interrupted => {
                Attempt::Interrupted
            }
            Err(TryLockError::Error(error))
                if error.kind() == io::ErrorKind::Unsupported
                    || error.raw_os_error().is_some_and(lacks_locking) =>
            {
                Attempt::Unsupported
            }
            Err(TryLockError::Error(error)) => Attempt::Failed(error),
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
        self.record_at(None, current, model, thinking)
    }

    /// Offers `values` for each field that has none saved yet, for a root that
    /// changed only one field, so a first save still leaves the other as it
    /// ran with it. They are not choices: they are written only for a field
    /// still empty on disk when the files are read under the lock, and any
    /// choice of that field, whatever its sequence, replaces them.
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
        model: Option<&str>,
        thinking: Option<StoredThinking>,
    ) -> bool {
        self.record_at(Some(sequence), current, model, thinking)
    }

    fn record_at(
        &self,
        sequence: Option<u64>,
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
        let model = model.filter(|_| sequence.is_none_or(|order| order >= recorded.newest_model));
        let thinking =
            thinking.filter(|_| sequence.is_none_or(|order| order >= recorded.newest_thinking));
        if model.is_none() && thinking.is_none() {
            return false;
        }
        if let Some(spec) = model {
            recorded.newest_model = recorded.newest_model.max(sequence.unwrap_or_default());
            recorded.unsaved.model = Some(spec.to_owned());
            recorded.seeded.model = None;
            recorded.values.model = Some(spec.to_owned());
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
    /// newer choice. The write and the answer come from the files under one
    /// hold of the lock, never from pending memory.
    pub fn confirm_thinking(&self, level: StoredThinking) -> Result<(), ConfirmError> {
        let saved = self
            .write_pending(false, None, true, || Self::read(&self.dir).thinking)
            .map_err(|error| match error {
                StorageError::LockBusy(_) => self.busy_outcome(),
                other => other.into(),
            })?;
        if saved == Some(level) {
            Ok(())
        } else {
            Err(ConfirmError::Superseded)
        }
    }

    /// A busy lock leaves the save pending, and retried, only when there is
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

    /// Writes what is recorded, unless the files hold it already. The files
    /// are read under the writer, and model and thinking are written
    /// together when they differ from them. While another process holds the
    /// lock nothing is written and the values stay pending for the next call
    /// or the flush at exit, and a background writer retries it with a
    /// growing delay. A lock that stayed busy for a whole wait is not waited
    /// on again for another one. Blocking: async callers run it on a
    /// blocking thread.
    pub fn persist(&self) -> Result<(), StorageError> {
        let result = self.write_pending(false, None, false, || ());
        if matches!(result, Err(StorageError::LockBusy(_)))
            && let Err(error) = self.retry_in_background()
        {
            let error = StorageError::from(error);
            self.report(&error);
            return Err(error);
        }
        result
    }

    /// The write for a clean exit: it waits for the writer and the lock
    /// together for at most one lock wait, retrying a lock that was just busy.
    fn persist_for_exit(&self) -> Result<(), StorageError> {
        self.write_pending(true, Some(self.lock_wait), false, || ())
    }

    fn busy(&self) -> StorageError {
        StorageError::LockBusy(self.dir.path().join(LOCK_FILE))
    }

    /// The writer, waited for until `until` and polled, not spun on.
    fn writer_before(&self, until: Instant) -> Option<std::sync::MutexGuard<'_, ()>> {
        loop {
            match self.writer.try_lock() {
                Ok(guard) => return Some(guard),
                Err(MutexTryLockError::Poisoned(poisoned)) => return Some(poisoned.into_inner()),
                Err(MutexTryLockError::WouldBlock) if Instant::now() < until => sleep(LOCK_POLL),
                Err(MutexTryLockError::WouldBlock) => return None,
            }
        }
    }

    /// Writes the pending values under the writer and the file lock, then
    /// runs `after` still holding both; `verify` takes the lock for `after`
    /// even with nothing to write. `patient` waits even for a lock that was
    /// just busy, and `budget` bounds the writer and the lock together.
    fn write_pending<R>(
        &self,
        patient: bool,
        budget: Option<Duration>,
        verify: bool,
        after: impl FnOnce() -> R,
    ) -> Result<R, StorageError> {
        let until = budget.map(|budget| Instant::now() + budget);
        let _writer = match until {
            None => self.writer.lock_unpoisoned(),
            Some(until) => self.writer_before(until).ok_or_else(|| self.busy())?,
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
        if pending.is_none() && !verify {
            return Ok(after());
        }
        let wait = until.map_or(self.lock_wait, |until| {
            until.saturating_duration_since(Instant::now())
        });
        let recently_busy = self
            .busy_since
            .lock_unpoisoned()
            .is_some_and(|since| since.elapsed() < self.lock_wait);
        let lock = if recently_busy && !patient {
            Err(self.busy())
        } else {
            self.denied(Self::acquire(&self.dir, wait))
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
        if let Some((unsaved, seeded, revision)) = pending {
            self.write_unsaved(unsaved, seeded, revision)?;
        }
        Ok(after())
    }

    fn write_unsaved(
        &self,
        unsaved: SavedDefaults,
        seeded: SavedDefaults,
        revision: u64,
    ) -> Result<(), StorageError> {
        let stamp = Self::stamp(&self.dir);
        let on_disk = Self::read(&self.dir);
        let target = SavedDefaults {
            model: unsaved
                .model
                .or_else(|| on_disk.model.clone())
                .or(seeded.model),
            thinking: unsaved.thinking.or(on_disk.thinking).or(seeded.thinking),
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
                    recorded.seeded = SavedDefaults::default();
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

    /// Keeps trying a save the lock kept busy, on a thread of its own, with a
    /// delay that doubles up to [`RETRY_CAP`], until nothing is pending. Fails
    /// when the thread cannot start.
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
        let mut delay = self.lock_wait;
        loop {
            sleep(delay);
            match self.write_pending(true, None, false, || ()) {
                Err(StorageError::LockBusy(_)) => delay = next_delay(delay),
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
        .filter_map(|store| store.persist_for_exit().err())
        .map(|error| format!("{NOT_SAVED_PREFIX}{error}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_domain::Effort;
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
        let directory = TempDir::new().unwrap();
        let store = impatient(&directory);
        assert!(matches!(store.denied(LockOutcome::Unsupported), Ok(None)));
    }

    #[cfg(unix)]
    #[test_case(rustix::io::Errno::NOLCK.raw_os_error(), "unsupported" ; "no_locks_available")]
    #[test_case(rustix::io::Errno::NOSYS.raw_os_error(), "unsupported" ; "no_flock_syscall")]
    #[test_case(rustix::io::Errno::OPNOTSUPP.raw_os_error(), "unsupported" ; "operation_not_supported")]
    #[test_case(rustix::io::Errno::IO.raw_os_error(), "failed" ; "input_output_error")]
    #[test_case(rustix::io::Errno::INTR.raw_os_error(), "interrupted" ; "interrupted_call")]
    fn only_a_lack_of_locking_allows_writing_without_the_lock(code: i32, expected: &str) {
        let attempt =
            DefaultsStore::settle(Err(TryLockError::Error(io::Error::from_raw_os_error(code))));
        let name = match attempt {
            Attempt::Unsupported => "unsupported",
            Attempt::Failed(_) => "failed",
            Attempt::Interrupted => "interrupted",
            Attempt::Acquired | Attempt::Wait => "other",
        };
        assert_eq!(name, expected);
    }

    #[test]
    fn contention_waits_and_the_unsupported_kind_is_unsupported() {
        assert!(matches!(
            DefaultsStore::settle(Err(TryLockError::WouldBlock)),
            Attempt::Wait
        ));
        let unsupported = io::Error::from(io::ErrorKind::Unsupported);
        assert!(matches!(
            DefaultsStore::settle(Err(TryLockError::Error(unsupported))),
            Attempt::Unsupported
        ));
    }

    #[test]
    fn a_loading_store_never_serves_half_of_a_pair() {
        let directory = TempDir::new().unwrap();
        let dir = StateDir::from_path(directory.path().to_path_buf());
        let held = hold_lock(&directory);
        persist_model(&dir, SECOND).unwrap();
        let loading = other_process(&directory);
        assert_eq!(loading.current(), SavedDefaults::default());
        write_prefs(
            &dir,
            &Prefs {
                default_thinking: Some(LOW),
            },
        )
        .unwrap();
        drop(held);
        assert_eq!(loading.current(), pair(SECOND, LOW));
    }

    #[test]
    fn a_save_that_landed_but_could_not_be_verified_is_not_pending() {
        let directory = TempDir::new().unwrap();
        let store = impatient(&directory);
        store.save(Some(FIRST), Some(HIGH)).unwrap();
        let held = hold_lock(&directory);
        assert!(matches!(
            store.confirm_thinking(HIGH),
            Err(ConfirmError::Unverified)
        ));
        drop(held);
        store.confirm_thinking(HIGH).unwrap();
    }

    #[test]
    fn the_exit_flush_spends_one_budget_on_the_writer_and_the_lock() {
        let directory = TempDir::new().unwrap();
        let mut store = other_process(&directory);
        store.lock_wait = RETRY_WAIT;
        let store = Arc::new(store);
        store.record(Some(FIRST), Some(HIGH));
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
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const RETRY_DEADLINE: Duration = Duration::from_secs(30);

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

    #[test]
    fn a_record_of_one_field_does_not_order_the_other() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(other_process(&directory));
        let model_change = store.next_sequence();
        let thinking_change = store.next_sequence();
        assert!(store.record_ordered(thinking_change, || true, None, Some(HIGH)));
        assert!(store.record_ordered(model_change, || true, Some(FIRST), None));
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
        assert_eq!(other_process(&directory).current(), pair(FIRST, HIGH));
    }

    #[test]
    fn an_older_model_record_loses_to_a_newer_model_record() {
        let (_directory, store) = store();
        let older = store.next_sequence();
        let newer = store.next_sequence();
        assert!(store.record_ordered(newer, || true, Some(SECOND), None));
        assert!(!store.record_ordered(older, || true, Some(FIRST), None));
        assert_eq!(store.current().model.as_deref(), Some(SECOND));
    }

    #[test]
    fn a_seeded_field_is_replaced_by_any_later_choice_of_it() {
        let (_directory, store) = store();
        let choice = store.next_sequence();
        let running = pair(SECOND, LOW);
        assert!(store.seed(|| true, &running));
        assert!(store.record_ordered(choice, || true, Some(FIRST), None));
        assert!(!store.seed(|| true, &running));
        assert_eq!(store.current(), pair(FIRST, LOW));
    }

    #[test]
    fn a_seed_never_overwrites_a_model_another_process_saved() {
        let directory = TempDir::new().unwrap();
        let first = other_process(&directory);
        let second = other_process(&directory);
        second.save(Some(SECOND), None).unwrap();
        assert!(first.seed(|| true, &pair(FIRST, LOW)));
        let sequence = first.next_sequence();
        assert!(first.record_ordered(sequence, || true, None, Some(HIGH)));
        first.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(SECOND, HIGH));
        assert_eq!(other_process(&directory).current(), pair(SECOND, HIGH));
        assert_eq!(first.current(), pair(SECOND, HIGH));
    }

    #[test]
    fn a_seed_fills_the_field_a_first_save_leaves_empty() {
        let (directory, store) = store();
        assert!(store.seed(|| true, &pair(FIRST, LOW)));
        let sequence = store.next_sequence();
        assert!(store.record_ordered(sequence, || true, None, Some(HIGH)));
        store.persist().unwrap();
        assert_eq!(on_disk(&directory), pair(FIRST, HIGH));
    }
}
