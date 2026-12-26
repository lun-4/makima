//! Advisory locks between Makima processes.
//!
//! Makima processes can share checkout directories and state files. Holding a
//! kernel lock across a full read-modify-write keeps concurrent updates from
//! replacing each other. The kernel releases the lock when the process exits.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

/// Held for as long as the operation runs. Dropping it releases the lock.
#[derive(Debug)]
pub struct Lock {
    _file: File,
}

#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error("{path} is locked by another Makima process")]
    Held { path: PathBuf },
    /// The filesystem does not do advisory locks at all.
    #[error("cannot lock {path}: {source}")]
    Unsupported {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("cannot lock {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// What one attempt to take the lock came to.
#[derive(Debug)]
enum Attempt {
    Acquired,
    Held,
    Interrupted,
    Unsupported(io::Error),
    Failed(io::Error),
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

fn classify(attempt: Result<(), TryLockError>) -> Attempt {
    match attempt {
        Ok(()) => Attempt::Acquired,
        Err(TryLockError::WouldBlock) => Attempt::Held,
        Err(TryLockError::Error(error)) if error.kind() == io::ErrorKind::Interrupted => {
            Attempt::Interrupted
        }
        Err(TryLockError::Error(error))
            if error.kind() == io::ErrorKind::Unsupported
                || error.raw_os_error().is_some_and(lacks_locking) =>
        {
            Attempt::Unsupported(error)
        }
        Err(TryLockError::Error(error)) => Attempt::Failed(error),
    }
}

impl Lock {
    /// Takes the lock without waiting, so a caller that cannot proceed can name
    /// who is in the way instead of hanging on a lock nobody is watching.
    pub fn acquire(path: &Path) -> Result<Self, LockError> {
        Self::acquire_within(path, Duration::ZERO, Duration::ZERO)
    }

    /// Polls every `poll` while another holder has the lock, for at most
    /// `wait`, then reports it as [`LockError::Held`].
    pub fn acquire_within(path: &Path, wait: Duration, poll: Duration) -> Result<Self, LockError> {
        let io_error = |source| LockError::Io {
            path: path.to_path_buf(),
            source,
        };
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(io_error)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io_error)?;
        let deadline = Instant::now() + wait;
        loop {
            match classify(file.try_lock()) {
                Attempt::Acquired => return Ok(Self { _file: file }),
                Attempt::Interrupted => {}
                Attempt::Held if Instant::now() < deadline => sleep(poll),
                Attempt::Held => {
                    return Err(LockError::Held {
                        path: path.to_path_buf(),
                    });
                }
                Attempt::Unsupported(source) => {
                    return Err(LockError::Unsupported {
                        path: path.to_path_buf(),
                        source,
                    });
                }
                Attempt::Failed(source) => return Err(io_error(source)),
            }
        }
    }
}

/// Locks on things that other programs replace or delete, so that the lock
/// cannot be on the thing itself. Each key has a small file in one directory,
/// for as long as somebody holds its lock.
#[derive(Debug, Clone)]
pub struct KeyedLocks {
    dir: PathBuf,
}

/// Dropping it releases the key.
#[derive(Debug)]
pub struct KeyLock {
    lock: Lock,
    path: PathBuf,
}

impl KeyedLocks {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Takes the lock of {key} without waiting. Blocks on the disk.
    pub fn acquire(&self, key: &Path) -> Result<KeyLock, LockError> {
        let name = Sha256::digest(key.as_os_str().as_encoded_bytes());
        let path = self.dir.join(format!("{name:x}"));
        loop {
            let lock = Lock::acquire(&path)?;
            // Whoever had the lock before may have deleted this file since.
            if is_at(&lock._file, &path) {
                return Ok(KeyLock { lock, path });
            }
        }
    }
}

#[cfg(unix)]
fn is_at(file: &File, path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (file.metadata(), fs::metadata(path)) {
        (Ok(ours), Ok(there)) => (ours.dev(), ours.ino()) == (there.dev(), there.ino()),
        _ => false,
    }
}

/// Lock files stay where they are: an open file cannot be replaced.
#[cfg(not(unix))]
fn is_at(_file: &File, _path: &Path) -> bool {
    true
}

impl Drop for KeyLock {
    fn drop(&mut self) {
        // While the lock is ours, so that nobody else has this file.
        #[cfg(unix)]
        let _ = fs::remove_file(&self.path);
        // A child that was just forked still has the file open.
        if let Err(error) = self.lock._file.unlock() {
            tracing::warn!(%error, path = %self.path.display(), "lock not released before its file closes");
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use test_case::test_case;

    use super::*;

    fn lock_path(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("state.lock")
    }

    #[test]
    fn a_second_acquire_reports_the_holder_instead_of_waiting() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = lock_path(&dir);

        let _held = Lock::acquire(&path).unwrap();
        let error = Lock::acquire(&path).expect_err("a held lock must not be taken twice");
        assert!(matches!(error, LockError::Held { .. }), "got: {error}");
    }

    #[test]
    fn waiting_still_reports_a_holder_that_outlives_the_wait() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = lock_path(&dir);

        let _held = Lock::acquire(&path).unwrap();
        let error =
            Lock::acquire_within(&path, Duration::from_millis(20), Duration::from_millis(5))
                .expect_err("a genuine holder must outlast the wait");
        assert!(matches!(error, LockError::Held { .. }), "got: {error}");
    }

    #[cfg(unix)]
    #[test_case(rustix::io::Errno::NOLCK.raw_os_error(), "unsupported" ; "no_locks_available")]
    #[test_case(rustix::io::Errno::NOSYS.raw_os_error(), "unsupported" ; "no_flock_syscall")]
    #[test_case(rustix::io::Errno::OPNOTSUPP.raw_os_error(), "unsupported" ; "operation_not_supported")]
    #[test_case(rustix::io::Errno::IO.raw_os_error(), "failed" ; "input_output_error")]
    #[test_case(rustix::io::Errno::INTR.raw_os_error(), "interrupted" ; "interrupted_call")]
    fn only_a_lack_of_locking_is_unsupported(code: i32, expected: &str) {
        let attempt = classify(Err(TryLockError::Error(io::Error::from_raw_os_error(code))));
        let name = match attempt {
            Attempt::Unsupported(_) => "unsupported",
            Attempt::Failed(_) => "failed",
            Attempt::Interrupted => "interrupted",
            Attempt::Acquired | Attempt::Held => "other",
        };
        assert_eq!(name, expected);
    }

    #[test]
    fn contention_is_held_and_the_unsupported_kind_is_unsupported() {
        assert!(matches!(
            classify(Err(TryLockError::WouldBlock)),
            Attempt::Held
        ));
        let unsupported = io::Error::from(io::ErrorKind::Unsupported);
        assert!(matches!(
            classify(Err(TryLockError::Error(unsupported))),
            Attempt::Unsupported(_)
        ));
    }

    #[test]
    fn releasing_lets_the_next_caller_take_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = lock_path(&dir);

        drop(Lock::acquire(&path).unwrap());
        Lock::acquire(&path).expect("a released lock should be free");
        assert!(path.exists());
    }

    #[test]
    fn an_existing_unlocked_file_can_be_locked() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = lock_path(&dir);

        fs::write(&path, "left by an earlier process").unwrap();
        Lock::acquire(&path).expect("file existence does not mean the lock is held");
    }

    #[test]
    fn keys_are_locked_apart_and_leave_no_files() {
        let dir = tempfile::TempDir::new().unwrap();
        let locks = KeyedLocks::new(dir.path().join("keys"));
        let first = locks.acquire(Path::new("/a")).unwrap();
        let second = locks.acquire(Path::new("/b")).unwrap();
        let error = locks.acquire(Path::new("/a")).expect_err("held");
        assert!(matches!(error, LockError::Held { .. }), "got: {error}");
        drop((first, second));
        locks.acquire(Path::new("/a")).unwrap();
        #[cfg(unix)]
        assert_eq!(fs::read_dir(dir.path().join("keys")).unwrap().count(), 0);
    }

    #[test]
    fn missing_parent_directory_is_created() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("nested/deep/state.lock");
        let _lock = Lock::acquire(&path).expect("the lock directory should be created");
        assert!(path.exists());
    }
}
