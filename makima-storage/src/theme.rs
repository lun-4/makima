use tracing::warn;

use crate::StateDir;
use crate::store::settings;

pub(crate) const THEME_FILE: &str = "theme";

pub fn persist_theme_name(dir: &StateDir, name: &str) {
    let written = dir
        .store()
        .and_then(|store| settings::write_json(store.as_ref(), settings::THEME, name));
    if let Err(error) = written {
        warn!(%error, "failed to persist theme name");
    }
}

pub fn read_theme_name(dir: &StateDir) -> Option<String> {
    let name: String = dir
        .store()
        .and_then(|store| settings::read_json(store.as_ref(), settings::THEME))
        .unwrap_or_else(|error| {
            warn!(%error, "theme name unreadable, ignoring it");
            None
        })?;
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn theme_persistence_round_trip() {
        let tmp = TempDir::new().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());

        assert!(read_theme_name(&dir).is_none());

        persist_theme_name(&dir, "gruvbox");
        assert_eq!(read_theme_name(&dir).as_deref(), Some("gruvbox"));

        persist_theme_name(&dir, "  \n");
        assert!(read_theme_name(&dir).is_none());
    }
}
