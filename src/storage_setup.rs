//! Opens the store a process runs on, once per entry point and before
//! anything reads the state dir, then installs it so every
//! `StateDir::store()` call in the process resolves to it.

use std::io::{self, Write};
use std::sync::Arc;

use color_eyre::Result;
use makima_storage::StateDir;
use makima_storage::store::netfs::shared_mount;
use makima_storage::store::{self, SqliteStore, StoreError};

pub struct StoreSetup {
    /// Shown with the other startup warnings.
    pub warnings: Vec<String>,
}

/// Opens the local `makima.db` and installs it for `state_dir`. Progress for
/// the user belongs in `_report`, never to stdout, which is a protocol stream in
/// ACP and SDK mode.
pub fn open_store(state_dir: &StateDir, _report: &mut dyn Write) -> Result<StoreSetup> {
    if let Some(fstype) = shared_mount(state_dir.path())? {
        return Err(StoreError::NetworkFilesystem {
            path: state_dir.path().display().to_string(),
            fstype,
        }
        .into());
    }
    let local = Arc::new(SqliteStore::open(state_dir.path())?);
    store::install(state_dir, local);
    Ok(StoreSetup {
        warnings: Vec::new(),
    })
}

/// [`open_store`] for entry points without a startup warnings view: its
/// warnings go to stderr with its report.
pub fn open_store_or_warn(state_dir: &StateDir) -> Result<()> {
    let mut stderr = io::stderr();
    for warning in open_store(state_dir, &mut stderr)?.warnings {
        writeln!(stderr, "warning: {warning}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_storage::store::sqlite::DB_FILE;

    #[test]
    fn open_store_installs_the_local_store() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = StateDir::from_path(tmp.path().to_path_buf());
        let mut report = Vec::new();

        let setup = open_store(&state_dir, &mut report).unwrap();

        assert!(setup.warnings.is_empty());
        assert!(tmp.path().join(DB_FILE).exists());
        assert!(
            state_dir
                .store()
                .unwrap()
                .list(&Default::default())
                .unwrap()
                .is_empty()
        );
    }
}
