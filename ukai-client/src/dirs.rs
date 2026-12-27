//! ukai's own directories. Each lies beside the one of makima of its kind.

use std::io;
use std::path::{Path, PathBuf};

use makima_storage::{StateDir, paths};

const NAME: &str = "ukai";

fn beside(makimas: &Path) -> PathBuf {
    makimas.with_file_name(NAME)
}

/// `ukai.db`, how to find the daemon, and what the TUI keeps. {state} is that of makima.
#[must_use]
pub fn state_dir(state: &StateDir) -> PathBuf {
    beside(state.path())
}

/// `ukai.luau` and the user's plugins. It need not exist.
pub fn config_dir() -> io::Result<PathBuf> {
    Ok(beside(&paths::config_dir()?))
}

/// Copies of projects, and the folders of threads without one. It need not exist.
pub fn data_dir() -> io::Result<PathBuf> {
    Ok(beside(&paths::data_dir()?))
}
