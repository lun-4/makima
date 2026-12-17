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
/// installed for `dir`.
pub fn local(dir: &StateDir) -> Result<Arc<SqliteStore>, StoreError> {
    let mut stores = STORES.lock_unpoisoned();
    match cached(&stores, dir) {
        Some(Entry::Local(store)) => Ok(store),
        Some(Entry::Installed(_)) => Err(StoreError::Io(format!(
            "{}: {OTHER_STORE_INSTALLED}",
            key(dir).display()
        ))),
        None => {
            fs::create_dir_all(dir.path())?;
            let store = Arc::new(SqliteStore::open(&key(dir))?);
            remember(&mut stores, dir, Entry::Local(Arc::clone(&store)));
            Ok(store)
        }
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
    let mut stores = STORES.lock_unpoisoned();
    if let Some(entry) = cached(&stores, dir) {
        return Ok(entry.store());
    }
    fs::create_dir_all(dir.path())?;
    let key = key(dir);
    if let Some(fstype) = detect(&key) {
        return Err(StoreError::NetworkFilesystem {
            path: key.display().to_string(),
            fstype,
        });
    }
    let store = Arc::new(SqliteStore::open(&key)?);
    remember(&mut stores, dir, Entry::Local(Arc::clone(&store)));
    Ok(store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::sqlite::DB_FILE;

    const SHARED_FSTYPE: &str = "virtiofs";

    #[test]
    fn lazy_store_refuses_shared_mount() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());

        let error = resolve(&dir, |_| Some(SHARED_FSTYPE.to_owned())).err();

        assert!(matches!(
            error,
            Some(StoreError::NetworkFilesystem { fstype, .. }) if fstype == SHARED_FSTYPE
        ));
        assert!(!dir.path().join(DB_FILE).exists());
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
