use tracing::warn;

use crate::{StateDir, atomic_write, read_trimmed};

const THEME_FILE: &str = "theme";

pub fn persist_theme_name(dir: &StateDir, name: &str) {
    if let Err(e) = atomic_write(&dir.path().join(THEME_FILE), name.as_bytes()) {
        warn!(error = %e, "failed to persist theme name");
    }
}

pub fn read_theme_name(dir: &StateDir) -> Option<String> {
    read_trimmed(&dir.path().join(THEME_FILE))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn theme_persistence_round_trip() {
        let tmp = TempDir::new().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());

        assert!(read_theme_name(&dir).is_none());

        persist_theme_name(&dir, "gruvbox");
        assert_eq!(read_theme_name(&dir).as_deref(), Some("gruvbox"));

        fs::write(dir.path().join(THEME_FILE), "  \n").unwrap();
        assert!(read_theme_name(&dir).is_none());
    }
}
