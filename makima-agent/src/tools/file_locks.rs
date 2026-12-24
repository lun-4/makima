//! Serialization of mutable-path tool mutations.
//!
//! `FileWriteLocks` is a keyed write-lock registry shared by a root agent
//! context and everything cloned from it (batch siblings, subagents). It
//! serializes read-modify-write critical sections for registered tools that
//! declare a `mutable_path`, so two concurrent calls mutating the same file
//! run in non-overlapping order instead of losing updates. Different keys
//! stay fully concurrent.
//!
//! A registry made with [`FileWriteLocks::across`] also takes an advisory
//! lock on a file in the state directory, so that the workers of several tabs
//! and threads do not interleave either. The kernel drops that lock when its
//! process dies. Shell commands, editors, and anything else outside a
//! dispatched tool invocation are not coordinated. Keys are normalized display
//! paths used only for synchronization identity; they are never passed to
//! filesystem APIs.
//!
//! Reentrancy is detected, not supported: when the owner chain of a
//! dispatch already holds the requested key (a recursive same-path call
//! from inside a locked mutable tool), acquisition fails immediately with
//! `SAME_PATH_MUTATION_IN_PROGRESS` instead of waiting on its own lock.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use makima_storage::lock::{KeyLock, KeyedLocks, LockError};
use makima_storage::paths::canonical_key;
use smol::Timer;
use tracing::warn;

use super::{DEADLINE_EXCEEDED, Deadline};
use crate::cancel::CancelToken;
use crate::paths::resolve_path;

pub const SAME_PATH_MUTATION_IN_PROGRESS: &str = "same-path mutation is already in progress";
pub(crate) const CANCELLED: &str = "cancelled";

/// How often `entry` sweeps idle entries. Quiescent keys (no waiter or
/// guard holds their `Arc`) are dropped so a long session touching many
/// generated paths does not grow the registry monotonically; entries that
/// are held are never removed, so there is no remove-after-unlock race.
const RETAIN_INTERVAL: usize = 128;
const LOCK_DIR: &str = "write-locks";
/// The kernel tells nobody when another process lets go, so whoever waits
/// looks again, less often the longer it takes.
const FIRST_POLL: Duration = Duration::from_millis(5);
const LAST_POLL: Duration = Duration::from_millis(100);
const NOT_COORDINATED: &str = "edits are not coordinated with other makima processes";

/// A keyed write-lock registry. Entries are retained for the lifetime of
/// the registry (`Arc<FileWriteLocks>` lives as long as any cloned tool
/// context can), so one key always maps to one gate with no
/// remove-after-unlock race. Memory cost is one small entry per path
/// touched during a root context.
#[derive(Clone, Default)]
pub struct FileWriteLocks {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    entries: Mutex<HashMap<PathBuf, Arc<KeyEntry>>>,
    next_owner: AtomicU64,
    /// `None` for a registry of this process alone.
    across: Option<Across>,
}

/// The locks that every process of one state directory shares.
struct Across {
    locks: KeyedLocks,
    /// The file system cannot lock.
    unsupported: AtomicBool,
    told: AtomicBool,
}

impl Across {
    /// Waits until no other process has {key}. `None` where that cannot be
    /// told: an edit is not refused for it.
    async fn acquire(&self, key: &Path) -> Option<KeyLock> {
        let mut poll = FIRST_POLL;
        while !self.unsupported.load(Ordering::Relaxed) {
            let (locks, key) = (self.locks.clone(), key.to_owned());
            match smol::unblock(move || locks.acquire(&key)).await {
                Ok(lock) => return Some(lock),
                Err(LockError::Held { .. }) => {
                    Timer::after(poll).await;
                    poll = (poll * 2).min(LAST_POLL);
                }
                Err(error) => {
                    if matches!(error, LockError::Unsupported { .. }) {
                        self.unsupported.store(true, Ordering::Relaxed);
                    }
                    if !self.told.swap(true, Ordering::Relaxed) {
                        warn!(%error, "{NOT_COORDINATED}");
                    }
                    return None;
                }
            }
        }
        None
    }
}

struct KeyEntry {
    gate: Arc<async_lock::Mutex<()>>,
    holder: Mutex<Option<u64>>,
}

impl FileWriteLocks {
    pub fn new() -> Self {
        Self::default()
    }

    /// Shares its locks with every other process that uses {state_dir}.
    pub fn across(state_dir: &Path) -> Self {
        Self {
            inner: Arc::new(Inner {
                across: Some(Across {
                    locks: KeyedLocks::new(state_dir.join(LOCK_DIR)),
                    unsupported: AtomicBool::new(false),
                    told: AtomicBool::new(false),
                }),
                ..Inner::default()
            }),
        }
    }

    /// Expansion and canonicalization shared by every lock key: `~` and
    /// relative paths resolve against the same cwd/home semantics as agent
    /// paths, existing components are walked through symlinks, and a
    /// missing tail falls back to lexical normalization. The result is only
    /// a synchronization key and is never used for filesystem access.
    pub(crate) fn lock_key(path: &str, cwd: &Path) -> Result<PathBuf, String> {
        let resolved = resolve_path(path, cwd)?;
        Ok(canonical_key(Path::new(&resolved)))
    }

    fn entry(&self, key: PathBuf) -> Arc<KeyEntry> {
        let mut entries = self.inner.entries.lock().expect("lock registry poisoned");
        if entries.len().is_multiple_of(RETAIN_INTERVAL) {
            // A count of 1 means only the map holds the entry: no waiter or
            // guard can hold it, so dropping it is safe under the same mutex
            // that `entry` uses for insertion. The next acquire recreates it.
            entries.retain(|_, entry| Arc::strong_count(entry) > 1);
        }
        entries
            .entry(key)
            .or_insert_with(|| {
                Arc::new(KeyEntry {
                    gate: Arc::new(async_lock::Mutex::new(())),
                    holder: Mutex::new(None),
                })
            })
            .clone()
    }

    /// How many calls hold or wait for the lock that most of them want.
    #[cfg(test)]
    pub(crate) fn most_wanted(&self) -> usize {
        let entries = self.inner.entries.lock().expect("lock registry poisoned");
        let wanted = entries.values().map(|entry| Arc::strong_count(entry) - 1);
        wanted.max().unwrap_or(0)
    }

    /// Acquire the gate for `key`, waiting like an independent owner unless
    /// an ancestor owner of this dispatch already holds it (reentry) or the
    /// wait is cut short by cancellation or an expired deadline. The race
    /// order is deterministic: cancellation wins over an expired deadline,
    /// which wins over acquisition.
    pub(crate) async fn acquire(
        &self,
        key: PathBuf,
        ancestors: &[u64],
        cancel: &CancelToken,
        deadline: Deadline,
    ) -> Result<WriteLockGuard, String> {
        if cancel.is_cancelled() {
            return Err(CANCELLED.into());
        }
        let entry = self.entry(key.clone());
        let holder = *entry.holder.lock().expect("lock holder poisoned");
        if holder.is_some_and(|h| ancestors.contains(&h)) {
            return Err(SAME_PATH_MUTATION_IN_PROGRESS.into());
        }
        deadline.check()?;
        let owner = self.inner.next_owner.fetch_add(1, Ordering::Relaxed);
        let locked = async {
            let gate = entry.gate.lock_arc().await;
            let across = match &self.inner.across {
                Some(across) => across.acquire(&key).await,
                None => None,
            };
            (across, gate)
        };
        let (across, gate) = bounded(locked, cancel, deadline).await?;
        *entry.holder.lock().expect("lock holder poisoned") = Some(owner);
        Ok(WriteLockGuard {
            entry,
            owner,
            _across: across,
            _gate: gate,
        })
    }
}

/// Cancellation-safe race of the locks against {cancel} and {deadline}. Once
/// acquired, the guard drops whenever the caller's future returns; this layer
/// never interrupts a permanently hung holder.
async fn bounded<T>(
    locked: impl Future<Output = T>,
    cancel: &CancelToken,
    deadline: Deadline,
) -> Result<T, String> {
    enum WaitOutcome<T> {
        Locked(T),
        Cancelled,
        TimedOut,
    }
    let race = futures_lite::future::or(
        futures_lite::future::or(async { WaitOutcome::Locked(locked.await) }, async {
            cancel.cancelled().await;
            WaitOutcome::Cancelled
        }),
        async {
            deadline.lapsed().await;
            WaitOutcome::TimedOut
        },
    );
    let outcome = race.await;
    // Tie-break after the race: cancellation beats an expired deadline, and
    // an expired deadline beats holding a freshly granted gate.
    if cancel.is_cancelled() {
        return Err(CANCELLED.into());
    }
    if deadline.check().is_err() {
        return Err(DEADLINE_EXCEEDED.into());
    }
    match outcome {
        WaitOutcome::Locked(locked) => Ok(locked),
        WaitOutcome::Cancelled => Err(CANCELLED.into()),
        WaitOutcome::TimedOut => Err(DEADLINE_EXCEEDED.into()),
    }
}

/// Held keyed gate; releases the holder slot and the gate on drop.
pub(crate) struct WriteLockGuard {
    entry: Arc<KeyEntry>,
    owner: u64,
    /// Released before the gate, so that the next one here finds it free.
    _across: Option<KeyLock>,
    /// Released after `Drop` clears the holder; waiters rely on that order.
    _gate: async_lock::MutexGuardArc<()>,
}

impl WriteLockGuard {
    /// The owner token this dispatch acquired the gate with, appended to
    /// the handler context's chain for recursive reentry detection.
    pub(crate) fn owner(&self) -> u64 {
        self.owner
    }
}

impl Drop for WriteLockGuard {
    fn drop(&mut self) {
        let mut holder = self.entry.holder.lock().expect("lock holder poisoned");
        if *holder == Some(self.owner) {
            *holder = None;
        }
    }
}
#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read};
    use std::path::PathBuf;
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};
    use std::{env, fs, io};

    use futures_lite::future::poll_once;

    use super::*;

    /// So small that a timer armed from a snapshot of the paused deadline
    /// fires on its first poll.
    const SPENT_BUDGET: Duration = Duration::from_nanos(1);

    fn key(path: &str) -> PathBuf {
        FileWriteLocks::lock_key(path, &std::env::current_dir().unwrap()).expect("key resolves")
    }

    #[test]
    fn lock_key_normalizes_lexical_aliases() {
        let cwd = std::env::current_dir().unwrap();
        let base = cwd.join("a").join("b");
        let aliases = [
            cwd.join("a").join(".").join("b"),
            cwd.join("a").join("x").join("..").join("b"),
            cwd.join("a").join("c").join("..").join("b"),
        ];
        for alias in aliases {
            assert_eq!(
                key(&base.to_string_lossy()),
                key(&alias.to_string_lossy()),
                "alias {alias:?} must match {base:?}"
            );
        }
    }

    #[test]
    fn lock_key_requires_resolvable_cwd_for_relative_paths() {
        // A relative path resolves against the cwd; the key must be absolute.
        let k = key("some_relative_target");
        assert!(k.is_absolute());
    }

    #[test]
    fn idle_entries_are_reclaimed_while_held_ones_survive() {
        smol::block_on(async {
            let locks = Arc::new(FileWriteLocks::new());
            let (_trigger, cancel) = CancelToken::new();
            let held = PathBuf::from("/reclaim/held");
            let guard = locks
                .acquire(held.clone(), &[], &cancel, Deadline::default())
                .await
                .unwrap();
            for i in 0..RETAIN_INTERVAL + 8 {
                let k = PathBuf::from(format!("/reclaim/idle/{i}"));
                let _ = locks
                    .acquire(k, &[], &cancel, Deadline::default())
                    .await
                    .unwrap();
            }
            drop(guard);
            // The next insert crosses the retain boundary and sweeps the
            // quiescent entries; the held entry must survive.
            let k = PathBuf::from("/reclaim/new");
            let _ = locks
                .acquire(k, &[], &cancel, Deadline::default())
                .await
                .unwrap();
            let entries = locks.inner.entries.lock().expect("lock registry poisoned");
            assert!(
                entries.len() < RETAIN_INTERVAL,
                "idle entries must be reclaimed, got {} retained",
                entries.len()
            );
            assert!(
                entries.contains_key(&held),
                "the held entry must survive reclamation"
            );
        });
    }

    #[test]
    fn lock_wait_honours_a_shared_pause() {
        smol::block_on(async {
            let locks = FileWriteLocks::new();
            let (_trigger, cancel) = CancelToken::new();
            let k = PathBuf::from("/paused");
            let holder = locks
                .acquire(k.clone(), &[], &cancel, Deadline::default())
                .await
                .unwrap();
            let start = Instant::now();
            let deadline = Deadline::at(start + SPENT_BUDGET);
            deadline.pause_at(start);
            let mut waiter = Box::pin(locks.acquire(k, &[], &cancel, deadline.clone()));

            assert!(poll_once(waiter.as_mut()).await.is_none());
            drop(holder);
            assert!(waiter.await.is_ok());
            deadline.resume_at(Instant::now());
        });
    }
    const OTHER_PROCESS: &str = "tools::file_locks::tests::other_process";
    const WORK_ENV: &str = "MAKIMA_TEST_LOCK_WORK";
    const DIR_ENV: &str = "MAKIMA_TEST_LOCK_DIR";
    const COUNT: &str = "count";
    const HOLD: &str = "hold";
    const HOLDING: &str = "holding the lock";
    const EDITED: &str = "edited";
    const ROUNDS: usize = 100;

    fn count_up(locks: &FileWriteLocks, file: &Path) {
        let (_trigger, cancel) = CancelToken::new();
        for _ in 0..ROUNDS {
            let locked = locks.acquire(file.to_owned(), &[], &cancel, Deadline::default());
            let _guard = smol::block_on(locked).unwrap();
            let count: usize = fs::read_to_string(file).unwrap().parse().unwrap();
            fs::write(file, (count + 1).to_string()).unwrap();
        }
    }

    /// Runs in a process of its own, for the tests below.
    #[test]
    #[ignore = "started by other tests"]
    fn other_process() {
        let dir = PathBuf::from(env::var_os(DIR_ENV).unwrap());
        let (locks, file) = (FileWriteLocks::across(&dir), dir.join(EDITED));
        if env::var(WORK_ENV).unwrap() == COUNT {
            return count_up(&locks, &file);
        }
        let (_trigger, cancel) = CancelToken::new();
        let locked = locks.acquire(file, &[], &cancel, Deadline::default());
        let _guard = smol::block_on(locked).unwrap();
        println!("{HOLDING}");
        io::stdin().read_to_end(&mut Vec::new()).unwrap();
    }

    fn start(work: &str, dir: &Path) -> Child {
        Command::new(env::current_exe().unwrap())
            .args(["--exact", "--ignored", "--nocapture", OTHER_PROCESS])
            .env(WORK_ENV, work)
            .env(DIR_ENV, dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    #[test]
    fn processes_that_edit_one_file_lose_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(EDITED);
        fs::write(&file, "0").unwrap();
        let others = [start(COUNT, dir.path()), start(COUNT, dir.path())];
        count_up(&FileWriteLocks::across(dir.path()), &file);
        for other in others {
            assert!(other.wait_with_output().unwrap().status.success());
        }
        assert_eq!(fs::read_to_string(&file).unwrap(), (3 * ROUNDS).to_string());
    }

    #[test]
    fn a_wait_for_another_process_can_be_cut_short_and_ends_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut holder = start(HOLD, dir.path());
        let mut printed = BufReader::new(holder.stdout.take().unwrap()).lines();
        assert!(printed.any(|line| line.unwrap().contains(HOLDING)));
        let (locks, file) = (FileWriteLocks::across(dir.path()), dir.path().join(EDITED));
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            let soon = Deadline::after(SPENT_BUDGET);
            let late = locks.acquire(file.clone(), &[], &cancel, soon).await;
            assert_eq!(late.err().as_deref(), Some(DEADLINE_EXCEEDED));
            let elsewhere = dir.path().join("another file");
            let free = locks.acquire(elsewhere, &[], &cancel, Deadline::default());
            assert!(free.await.is_ok());

            let mut waiting =
                Box::pin(locks.acquire(file.clone(), &[], &cancel, Deadline::default()));
            assert!(poll_once(waiting.as_mut()).await.is_none());
            trigger.cancel();
            assert_eq!(waiting.await.err().as_deref(), Some(CANCELLED));

            let (_trigger, cancel) = CancelToken::new();
            let waiting = locks.acquire(file, &[], &cancel, Deadline::default());
            // Killed, so it cleans up nothing.
            holder.kill().unwrap();
            assert!(waiting.await.is_ok());
        });
        holder.wait().unwrap();
    }

    #[test]
    fn an_edit_goes_on_where_no_lock_file_can_be() {
        let dir = tempfile::tempdir().unwrap();
        let not_a_dir = dir.path().join("state");
        fs::write(&not_a_dir, "").unwrap();
        let locks = FileWriteLocks::across(&not_a_dir);
        let (_trigger, cancel) = CancelToken::new();
        for _ in 0..2 {
            let locked = locks.acquire(key("a"), &[], &cancel, Deadline::default());
            assert!(smol::block_on(locked).is_ok());
        }
    }
}
