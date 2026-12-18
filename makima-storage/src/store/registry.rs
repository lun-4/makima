//! The store each state dir resolves to. Holding strong references keeps one
//! write connection per root for the life of the process.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use makima_domain::LockExt;

use super::netfs::shared_mount;
use super::{SqliteStore, Store, StoreError};
use crate::StateDir;
use crate::paths::{canonicalize_clean, normalize_path};

static STORES: LazyLock<Mutex<HashMap<PathBuf, Entry>>> = LazyLock::new(Mutex::default);
const OTHER_STORE_INSTALLED: &str = "another kind of store is installed for this state dir";

#[derive(Clone)]
enum Entry {
    Local(Arc<SqliteStore>),
    Installed(Arc<dyn Store>),
}

impl Entry {
    fn store(&self) -> Arc<dyn Store> {
        match self {
            Self::Local(store) => Arc::clone(store) as Arc<dyn Store>,
            Self::Installed(store) => Arc::clone(store),
        }
    }
}

/// The canonical root a state dir's store is installed under.
pub(crate) fn key(dir: &StateDir) -> PathBuf {
    canonicalize_clean(dir.path())
}

type Stores = HashMap<PathBuf, Entry>;

/// The entry `dir` resolves to, looked up before anything touches the disk:
/// first under the path as spelled, then under its canonical root. A late
/// caller then never recreates a state dir that was removed.
fn cached(stores: &Stores, dir: &StateDir) -> Option<Entry> {
    stores
        .get(&normalize_path(dir.path()))
        .or_else(|| stores.get(&key(dir)))
        .cloned()
}

fn remember(stores: &mut Stores, dir: &StateDir, entry: Entry) {
    stores.insert(key(dir), entry.clone());
    stores.insert(normalize_path(dir.path()), entry);
}

/// Makes `store` what `dir` resolves to for the rest of the process.
pub fn install(dir: &StateDir, store: Arc<dyn Store>) {
    remember(&mut STORES.lock_unpoisoned(), dir, Entry::Installed(store));
}

/// The one local store of `dir` in this process, opened on first use and
/// shared with [`StateDir::store`]. Fails while a store of another kind is
/// installed for `dir`, and for a state dir on a shared mount.
pub fn local(dir: &StateDir) -> Result<Arc<SqliteStore>, StoreError> {
    open_local(dir, shared_mount)
}

fn open_local(
    dir: &StateDir,
    detect: impl FnOnce(&Path) -> Option<String>,
) -> Result<Arc<SqliteStore>, StoreError> {
    match entry(dir, detect)? {
        Entry::Local(store) => Ok(store),
        Entry::Installed(_) => Err(StoreError::Io(format!(
            "{}: {OTHER_STORE_INSTALLED}",
            key(dir).display()
        ))),
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn uninstall(dir: &StateDir) {
    let mut stores = STORES.lock_unpoisoned();
    stores.remove(&key(dir));
    stores.remove(&normalize_path(dir.path()));
}

impl StateDir {
    /// The installed store, or a local one opened on first use. A state dir
    /// on a shared mount is never opened here: SQLite locking does not hold
    /// across one, so such a dir needs a store installed by the caller.
    pub fn store(&self) -> Result<Arc<dyn Store>, StoreError> {
        resolve(self, shared_mount)
    }
}

fn resolve(
    dir: &StateDir,
    detect: impl FnOnce(&Path) -> Option<String>,
) -> Result<Arc<dyn Store>, StoreError> {
    Ok(entry(dir, detect)?.store())
}

/// The cached entry, or a local store opened on first use. The open runs
/// migrations and the sweep, so it runs outside the lock: lookups of other
/// roots never wait for it. Of two threads opening one root at once, the
/// first to finish wins and the other's store is dropped.
fn entry(
    dir: &StateDir,
    detect: impl FnOnce(&Path) -> Option<String>,
) -> Result<Entry, StoreError> {
    if let Some(entry) = cached(&STORES.lock_unpoisoned(), dir) {
        return Ok(entry);
    }
    fs::create_dir_all(dir.path())?;
    let key = key(dir);
    if let Some(fstype) = detect(&key) {
        return Err(StoreError::NetworkFilesystem {
            path: key.display().to_string(),
            fstype,
        });
    }
    let opened = Entry::Local(Arc::new(SqliteStore::open(&key)?));
    let mut stores = STORES.lock_unpoisoned();
    if let Some(winner) = cached(&stores, dir) {
        return Ok(winner);
    }
    remember(&mut stores, dir, opened.clone());
    Ok(opened)
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use test_case::test_case;

    use super::*;
    use crate::store::sqlite::DB_FILE;

    const SHARED_FSTYPE: &str = "virtiofs";
    const HANG_GUARD: Duration = Duration::from_secs(30);

    #[test_case(true; "lazy")]
    #[test_case(false; "local")]
    fn store_refuses_shared_mount(lazy: bool) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let shared = |_: &Path| Some(SHARED_FSTYPE.to_owned());

        let error = if lazy {
            resolve(&dir, shared).err()
        } else {
            open_local(&dir, shared).err()
        };

        assert!(matches!(
            error,
            Some(StoreError::NetworkFilesystem { fstype, .. }) if fstype == SHARED_FSTYPE
        ));
        assert!(!dir.path().join(DB_FILE).exists());
    }

    /// While one thread is still opening a root, another opens it too
    /// without waiting; the first open to finish is the one both get.
    #[test]
    fn concurrent_open_waits_for_no_lock_and_keeps_one_store() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let (entered, opening) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let slow = thread::spawn({
            let dir = dir.clone();
            move || {
                resolve(&dir, move |_| {
                    entered.send(()).unwrap();
                    released.recv().unwrap();
                    None
                })
                .unwrap()
            }
        });
        opening.recv_timeout(HANG_GUARD).unwrap();
        let (done, finished) = mpsc::channel();
        thread::spawn({
            let dir = dir.clone();
            move || done.send(resolve(&dir, |_| None).unwrap()).unwrap()
        });

        let first = finished.recv_timeout(HANG_GUARD).unwrap();
        release.send(()).unwrap();
        let second = slow.join().unwrap();

        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(&first, &dir.store().unwrap()));
        uninstall(&dir);
    }

    #[test]
    fn lazy_store_is_cached_per_root() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());

        let first = resolve(&dir, |_| None).unwrap();
        let again = resolve(&dir, |_| {
            unreachable!("a cached store is not detected again")
        })
        .unwrap();

        assert!(Arc::ptr_eq(&first, &again));
        assert!(dir.path().join(DB_FILE).exists());
        uninstall(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_root_resolves_to_the_same_store() {
        let tmp = tempfile::tempdir().unwrap();
        let real = tmp.path().join("real");
        let link = tmp.path().join("link");
        fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let dir = StateDir::from_path(real);

        let first = resolve(&dir, |_| None).unwrap();
        let aliased = resolve(&StateDir(link), |_| None).unwrap();

        assert!(Arc::ptr_eq(&first, &aliased));
        uninstall(&dir);
    }

    /// A task that outlives its state dir, such as a background save after
    /// the dir was removed, gets the cached store and does not recreate the
    /// dir.
    #[cfg(unix)]
    #[test]
    fn cached_store_does_not_recreate_a_removed_state_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("state");
        let dir = StateDir::from_path(root.clone());
        let first = resolve(&dir, |_| None).unwrap();
        fs::remove_dir_all(&root).unwrap();

        let again = dir.store().unwrap();
        let local = local(&dir).unwrap();

        assert!(Arc::ptr_eq(&first, &again));
        assert!(Arc::ptr_eq(&first, &(local as Arc<dyn Store>)));
        assert!(!root.exists());
        uninstall(&dir);
    }

    #[test]
    fn local_store_is_one_instance_per_root() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());

        let lazy = resolve(&dir, |_| None).unwrap();
        let first = local(&dir).unwrap();
        let again = local(&dir).unwrap();

        assert!(Arc::ptr_eq(&first, &again));
        assert!(Arc::ptr_eq(&lazy, &(first as Arc<dyn Store>)));
        uninstall(&dir);
    }

    #[test]
    fn local_store_refuses_installed_store() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let installed: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        install(&dir, installed);

        let error = local(&dir).err();

        assert!(
            matches!(&error, Some(StoreError::Io(message)) if message.ends_with(OTHER_STORE_INSTALLED)),
            "{error:?}"
        );
        uninstall(&dir);
    }

    #[test]
    fn installed_store_wins_over_lazy_open() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let installed: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        install(&dir, Arc::clone(&installed));

        let resolved = dir.store().unwrap();

        assert!(Arc::ptr_eq(&installed, &resolved));
        uninstall(&dir);
    }
}
