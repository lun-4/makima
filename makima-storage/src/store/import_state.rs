//! Moves the machine state files of earlier versions into the store. A file
//! that imports is archived under `sessions/archive/state/`; one that does
//! not parse stays where it is, is reported, and its setting keeps its
//! default. Running it again finds nothing left to import.

use std::error::Error;
use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind};
use std::path::Path;

use tracing::{info, warn};

use super::{SqliteStore, Store, settings};
use crate::input_history::{HISTORY_FILE, MAX_ENTRIES};
use crate::model::{
    MODEL_FILE, RECENT_FILE, parse_model, parse_recents, parse_tier_overrides, push_recent_row,
};
use crate::sessions::{ARCHIVE_DIR, PREFS_FILE, Prefs, SESSIONS_DIR};
use crate::theme::THEME_FILE;
use crate::trusted_folders::{DOCUMENT_FILE, LOCK_FILE as TRUST_LOCK_FILE, parse_document};
use crate::{StateDir, retry_rename};

pub const STATE_ARCHIVE_DIR: &str = "state";
pub const TIERS_FILE: &str = "model-tiers";
const DEFAULTS_LOCK_FILE: &str = "defaults.lock";
const UNREADABLE_MODEL: &str = "not a model id";
const RETIRED_LOCKS: [&str; 2] = [DEFAULTS_LOCK_FILE, TRUST_LOCK_FILE];

type ImportResult = Result<(), Box<dyn Error + Send + Sync>>;
type Importer = fn(&dyn Store, &str) -> ImportResult;

const IMPORTERS: [(&str, Importer); 7] = [
    (MODEL_FILE, import_model),
    (PREFS_FILE, import_prefs),
    (THEME_FILE, import_theme),
    (TIERS_FILE, import_tiers),
    (RECENT_FILE, import_recents),
    (HISTORY_FILE, import_history),
    (DOCUMENT_FILE, import_trusted_folders),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateImportOutcome {
    Imported {
        file: &'static str,
    },
    /// Left in place; `error` says why.
    Failed {
        file: &'static str,
        error: String,
    },
}

/// Whether `dir` still holds a legacy state file to import.
pub(crate) fn pending_state_files(dir: &StateDir) -> bool {
    IMPORTERS
        .iter()
        .any(|(file, _)| dir.path().join(file).exists())
}

/// One outcome per state file found in `dir`. The lock files the state
/// files needed are deleted once no older makima holds them.
pub fn import_state_files(store: &SqliteStore, dir: &StateDir) -> Vec<StateImportOutcome> {
    let outcomes = IMPORTERS
        .into_iter()
        .filter_map(|(file, import)| import_file(store, dir, file, import))
        .collect();
    for lock in RETIRED_LOCKS {
        let path = dir.path().join(lock);
        match remove_if_unlocked(&path) {
            Ok(true) => {}
            Ok(false) => {
                info!(path = %path.display(), "retired lock file still held by an older makima, left in place")
            }
            Err(error) => warn!(path = %path.display(), %error, "retired lock file not removed"),
        }
    }
    outcomes
}

/// Deletes a lock file no one holds; `false` while someone does. Windows
/// cannot delete an open file, so the lock goes first there.
fn remove_if_unlocked(path: &Path) -> io::Result<bool> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    };
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(false),
        Err(TryLockError::Error(error)) => return Err(error),
    }
    #[cfg(windows)]
    drop(file);
    fs::remove_file(path)?;
    Ok(true)
}

/// The import commits durably before the file moves: the archive must never
/// hold the only copy of a setting.
fn import_file(
    store: &SqliteStore,
    dir: &StateDir,
    file: &'static str,
    import: Importer,
) -> Option<StateImportOutcome> {
    let result = match fs::read_to_string(dir.path().join(file)) {
        Err(error) if error.kind() == ErrorKind::NotFound => return None,
        Err(error) => Err(error.into()),
        Ok(raw) if raw.trim().is_empty() => Ok(()),
        Ok(raw) => import(store, &raw),
    }
    .and_then(|()| Ok(store.sync()?))
    .and_then(|()| Ok(archive_state_file(dir, file)?));
    Some(match result {
        Ok(()) => {
            info!(file, "state file imported");
            StateImportOutcome::Imported { file }
        }
        Err(error) => {
            warn!(file, %error, "state file not imported, left in place");
            StateImportOutcome::Failed {
                file,
                error: error.to_string(),
            }
        }
    })
}

/// Moves `dir/file` into the state archive, next to any earlier copy.
pub(crate) fn archive_state_file(dir: &StateDir, file: &str) -> io::Result<()> {
    let archive = dir
        .path()
        .join(SESSIONS_DIR)
        .join(ARCHIVE_DIR)
        .join(STATE_ARCHIVE_DIR);
    fs::create_dir_all(&archive)?;
    let mut destination = archive.join(file);
    let mut copy = 0;
    while destination.try_exists()? {
        copy += 1;
        destination = archive.join(format!("{file}.{copy}"));
    }
    retry_rename(&dir.path().join(file), &destination)
}

fn import_model(store: &dyn Store, raw: &str) -> ImportResult {
    let model = parse_model(raw).ok_or(UNREADABLE_MODEL)?;
    Ok(settings::write_json(store, settings::MODEL, &model)?)
}

fn import_prefs(store: &dyn Store, raw: &str) -> ImportResult {
    let prefs: Prefs = serde_json::from_str(raw)?;
    Ok(settings::write_json(store, settings::PREFS, &prefs)?)
}

fn import_theme(store: &dyn Store, raw: &str) -> ImportResult {
    Ok(settings::write_json(store, settings::THEME, raw.trim())?)
}

fn import_tiers(store: &dyn Store, raw: &str) -> ImportResult {
    let overrides = parse_tier_overrides(raw)?;
    Ok(settings::write_json(
        store,
        settings::MODEL_TIERS,
        &overrides,
    )?)
}

/// Pushed oldest first, so the store ends up in the file's order.
fn import_recents(store: &dyn Store, raw: &str) -> ImportResult {
    for model in parse_recents(raw)?.iter().rev() {
        push_recent_row(store, model)?;
    }
    Ok(())
}

/// An older makima next to this one rewrites the whole file, so only the
/// entries past the longest overlap with the last import are new. They are
/// skipped when the store already ends with them: an import that stopped
/// before it recorded itself.
fn import_history(store: &dyn Store, raw: &str) -> ImportResult {
    let entries: Vec<String> = serde_json::from_str(raw)?;
    let previous: Vec<String> =
        settings::read_json(store, settings::HISTORY_IMPORTED)?.unwrap_or_default();
    let new = &entries[overlap(&previous, &entries)..];
    if !new.is_empty() && store.input_history(new.len())? != new {
        let cap = entries.len().max(MAX_ENTRIES);
        for entry in new {
            store.push_input_history(entry, cap)?;
        }
    }
    Ok(settings::write_json(
        store,
        settings::HISTORY_IMPORTED,
        &entries,
    )?)
}

/// The length of the longest end of `previous` that `entries` starts with.
fn overlap(previous: &[String], entries: &[String]) -> usize {
    (0..=previous.len().min(entries.len()))
        .rev()
        .find(|&len| previous[previous.len() - len..] == entries[..len])
        .unwrap_or(0)
}

/// Rejections first: a folder the file lists both ways was trusted.
fn import_trusted_folders(store: &dyn Store, raw: &str) -> ImportResult {
    let document = parse_document(Path::new(DOCUMENT_FILE), raw)?;
    for path in &document.rejected {
        store.reject_folder(path)?;
    }
    for folder in &document.folders {
        store.trust_folder(&folder.path, &folder.files)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use makima_domain::{Effort, ModelId, StoredThinking};
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::input_history::InputHistory;
    use crate::model::{read_model, read_recents};
    use crate::sessions::read_prefs;
    use crate::store::uninstall;
    use crate::theme::read_theme_name;
    use crate::trusted_folders::{FolderTrustDecision, TrustStatus, TrustedFolders};

    const LEGACY_MODEL: &str = "openrouter/openai/gpt-oss-120b\n";
    const STRUCTURED_MODEL: &str = r#"{"provider":"anthropic","id":"claude-sonnet-4"}"#;
    const PREFS: &str = r#"{"default_thinking":{"kind":"effort","level":"high"}}"#;
    const THEME: &str = "gruvbox\n";
    const STRUCTURED_TIERS: &str = r#"{"strong":{"provider":"anthropic","id":"claude-sonnet-4"}}"#;
    const LEGACY_TIERS: &str = r#"{"strong":"openrouter/openai/gpt-oss-120b","weak":"no-slash"}"#;
    const LEGACY_RECENTS: &str =
        r#"["openrouter/openai/gpt-oss-120b",{"provider":"anthropic","id":"claude-sonnet-4"}]"#;
    const HISTORY: &str = r#"["first","second"]"#;
    const TRUSTED: &str = r#"{"version":2,"folders":[{"path":"/work/trusted","files":["init.lua"]}],"rejected":["/work/rejected","/work/trusted"]}"#;
    const NOT_JSON: &str = "not json";
    const UNSUPPORTED_TRUST: &str = r#"{"version":3,"folders":[],"rejected":[]}"#;
    const NO_SLASH: &str = "no-slash";

    struct Fixture {
        _tmp: TempDir,
        dir: StateDir,
        store: SqliteStore,
    }

    impl Fixture {
        fn new() -> Self {
            let tmp = TempDir::new().unwrap();
            let dir = StateDir::from_path(tmp.path().to_path_buf());
            let store = SqliteStore::open(dir.path()).unwrap();
            Self {
                _tmp: tmp,
                dir,
                store,
            }
        }

        fn plant(&self, file: &str, contents: &str) {
            fs::write(self.dir.path().join(file), contents).unwrap();
        }

        fn import(&self) -> Vec<StateImportOutcome> {
            import_state_files(&self.store, &self.dir)
        }

        fn archived(&self, name: &str) -> std::path::PathBuf {
            self.dir
                .path()
                .join(SESSIONS_DIR)
                .join(ARCHIVE_DIR)
                .join(STATE_ARCHIVE_DIR)
                .join(name)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            uninstall(&self.dir);
        }
    }

    fn sonnet() -> ModelId {
        ModelId::new("anthropic", "claude-sonnet-4")
    }

    fn gpt_oss() -> ModelId {
        ModelId::new("openrouter", "openai/gpt-oss-120b")
    }

    fn tiers(dir: &StateDir) -> BTreeMap<String, ModelId> {
        settings::read_json(dir.store().unwrap().as_ref(), settings::MODEL_TIERS)
            .unwrap()
            .unwrap()
    }

    fn holds_legacy_model(dir: &StateDir) {
        assert_eq!(read_model(dir), Some(gpt_oss()));
    }

    fn holds_structured_model(dir: &StateDir) {
        assert_eq!(read_model(dir), Some(sonnet()));
    }

    fn holds_prefs(dir: &StateDir) {
        assert_eq!(
            read_prefs(dir).default_thinking,
            Some(StoredThinking::Effort {
                level: Effort::High
            })
        );
    }

    fn holds_theme(dir: &StateDir) {
        assert_eq!(read_theme_name(dir).as_deref(), Some(THEME.trim()));
    }

    fn holds_structured_tiers(dir: &StateDir) {
        assert_eq!(
            tiers(dir),
            BTreeMap::from([("strong".to_owned(), sonnet())])
        );
    }

    fn holds_legacy_tiers(dir: &StateDir) {
        assert_eq!(
            tiers(dir),
            BTreeMap::from([("strong".to_owned(), gpt_oss())])
        );
    }

    fn holds_recents(dir: &StateDir) {
        assert_eq!(read_recents(dir), [gpt_oss(), sonnet()]);
    }

    fn holds_history(dir: &StateDir) {
        let history = InputHistory::load(dir, MAX_ENTRIES);
        assert_eq!(
            (0..history.len())
                .filter_map(|i| history.get(i))
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
    }

    fn holds_trusted_folders(dir: &StateDir) {
        assert_eq!(
            TrustedFolders::new(dir).list().unwrap(),
            [
                FolderTrustDecision {
                    path: "/work/rejected".into(),
                    status: TrustStatus::Rejected,
                },
                FolderTrustDecision {
                    path: "/work/trusted".into(),
                    status: TrustStatus::Trusted,
                },
            ]
        );
    }

    fn holds_nothing(_: &StateDir) {}

    #[test_case(MODEL_FILE, LEGACY_MODEL, holds_legacy_model ; "model_legacy_text")]
    #[test_case(MODEL_FILE, STRUCTURED_MODEL, holds_structured_model ; "model_json")]
    #[test_case(MODEL_FILE, " \n", holds_nothing ; "model_blank")]
    #[test_case(PREFS_FILE, PREFS, holds_prefs ; "prefs")]
    #[test_case(THEME_FILE, THEME, holds_theme ; "theme")]
    #[test_case(TIERS_FILE, STRUCTURED_TIERS, holds_structured_tiers ; "model_tiers_json")]
    #[test_case(TIERS_FILE, LEGACY_TIERS, holds_legacy_tiers ; "model_tiers_legacy_text")]
    #[test_case(RECENT_FILE, LEGACY_RECENTS, holds_recents ; "recent_models")]
    #[test_case(HISTORY_FILE, HISTORY, holds_history ; "input_history")]
    #[test_case(DOCUMENT_FILE, TRUSTED, holds_trusted_folders ; "trusted_folders")]
    fn import_state_files_and_archive(file: &'static str, contents: &str, check: fn(&StateDir)) {
        let fixture = Fixture::new();
        fixture.plant(file, contents);

        assert_eq!(fixture.import(), [StateImportOutcome::Imported { file }]);

        check(&fixture.dir);
        assert!(!fixture.dir.path().join(file).exists());
        assert_eq!(
            fs::read_to_string(fixture.archived(file)).unwrap(),
            contents
        );
        assert!(fixture.import().is_empty());
    }

    #[test_case(MODEL_FILE, NO_SLASH ; "model")]
    #[test_case(PREFS_FILE, NOT_JSON ; "prefs")]
    #[test_case(TIERS_FILE, NOT_JSON ; "model_tiers")]
    #[test_case(RECENT_FILE, NOT_JSON ; "recent_models")]
    #[test_case(HISTORY_FILE, NOT_JSON ; "input_history")]
    #[test_case(DOCUMENT_FILE, NOT_JSON ; "trusted_folders_malformed")]
    #[test_case(DOCUMENT_FILE, UNSUPPORTED_TRUST ; "trusted_folders_unsupported_version")]
    fn a_bad_state_file_stays_in_place_and_is_reported(file: &'static str, contents: &str) {
        let fixture = Fixture::new();
        fixture.plant(file, contents);

        let outcomes = fixture.import();

        assert!(
            matches!(outcomes.as_slice(), [StateImportOutcome::Failed { file: failed, .. }] if *failed == file),
            "{outcomes:?}"
        );
        assert_eq!(
            fs::read_to_string(fixture.dir.path().join(file)).unwrap(),
            contents
        );
        assert!(!fixture.archived(file).exists());
    }

    #[test]
    fn a_directory_in_place_of_a_state_file_is_reported() {
        let fixture = Fixture::new();
        fs::create_dir(fixture.dir.path().join(THEME_FILE)).unwrap();

        assert!(matches!(
            fixture.import().as_slice(),
            [StateImportOutcome::Failed {
                file: THEME_FILE,
                ..
            }]
        ));
        assert!(fixture.dir.path().join(THEME_FILE).is_dir());
    }

    #[test]
    fn retired_lock_files_are_removed() {
        let fixture = Fixture::new();
        for lock in RETIRED_LOCKS {
            fixture.plant(lock, "");
        }

        assert!(fixture.import().is_empty());

        for lock in RETIRED_LOCKS {
            assert!(!fixture.dir.path().join(lock).exists(), "{lock}");
        }
    }

    #[test]
    fn retired_lock_file_an_older_makima_holds_stays() {
        let fixture = Fixture::new();
        fixture.plant(DEFAULTS_LOCK_FILE, "");
        let path = fixture.dir.path().join(DEFAULTS_LOCK_FILE);
        let held = File::open(&path).unwrap();
        held.lock().unwrap();

        fixture.import();
        assert!(path.exists());
        drop(held);
        fixture.import();

        assert!(!path.exists());
    }

    #[test]
    fn an_earlier_archived_copy_is_kept() {
        let fixture = Fixture::new();
        fixture.plant(THEME_FILE, THEME);
        fixture.import();
        fixture.plant(THEME_FILE, LEGACY_MODEL);

        fixture.import();

        assert_eq!(
            fs::read_to_string(fixture.archived(THEME_FILE)).unwrap(),
            THEME
        );
        assert_eq!(
            fs::read_to_string(fixture.archived(&format!("{THEME_FILE}.1"))).unwrap(),
            LEGACY_MODEL
        );
    }

    fn history(entries: &[&str]) -> String {
        serde_json::to_string(entries).unwrap()
    }

    #[test_case(&["a", "b"], &["a", "b", "c"], &["a", "b", "c"]; "appended_entries_only")]
    #[test_case(&["a", "b"], &["b", "c"], &["a", "b", "c"]; "front_trimmed_by_the_old_makima")]
    #[test_case(&["a", "b"], &["a", "b"], &["a", "b"]; "unchanged_file")]
    #[test_case(&["a", "b"], &["x"], &["a", "b", "x"]; "unrelated_file")]
    fn input_history_rewritten_by_an_older_makima_adds_only_new_entries(
        first: &[&str],
        second: &[&str],
        expected: &[&str],
    ) {
        let fixture = Fixture::new();
        fixture.plant(HISTORY_FILE, &history(first));
        fixture.import();
        fixture.plant(HISTORY_FILE, &history(second));

        fixture.import();

        assert_eq!(fixture.store.input_history(MAX_ENTRIES).unwrap(), expected);
    }

    #[test]
    fn input_history_is_not_imported_twice_after_a_crash_before_archiving() {
        let fixture = Fixture::new();
        let entries: Vec<String> = serde_json::from_str(HISTORY).unwrap();
        for entry in &entries {
            fixture
                .store
                .push_input_history(entry, MAX_ENTRIES)
                .unwrap();
        }
        fixture.plant(HISTORY_FILE, HISTORY);

        fixture.import();

        holds_history(&fixture.dir);
    }
}
