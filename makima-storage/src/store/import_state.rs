//! Moves the machine state files of earlier versions into the store. A file
//! that imports is archived under `sessions/archive/state/`; one that does
//! not parse stays where it is, is reported, and its setting keeps its
//! default. The import commits with a hash of the file, so a file whose move
//! failed is not imported again over newer settings while it is unchanged.

use std::error::Error;
use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use super::sqlite::StateTx;
use super::{SqliteStore, settings};
use crate::input_history::{HISTORY_FILE, MAX_ENTRIES};
use crate::lock::Lock;
use crate::model::{
    MAX_RECENTS, MODEL_FILE, RECENT_FILE, parse_model, parse_recents, parse_tier_overrides,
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
/// An older makima holds its lock for one read-modify-write of the file.
const LEGACY_LOCK_WAIT: Duration = Duration::from_secs(1);
const LEGACY_LOCK_POLL: Duration = Duration::from_millis(20);

type ImportResult = Result<(), Box<dyn Error + Send + Sync>>;
type Importer = fn(&StateTx, &str) -> ImportResult;

/// Each file with the lock older makimas write it under, if any.
const IMPORTERS: [(&str, Option<&str>, Importer); 7] = [
    (MODEL_FILE, Some(DEFAULTS_LOCK_FILE), import_model),
    (PREFS_FILE, Some(DEFAULTS_LOCK_FILE), import_prefs),
    (THEME_FILE, None, import_theme),
    (TIERS_FILE, None, import_tiers),
    (RECENT_FILE, None, import_recents),
    (HISTORY_FILE, None, import_history),
    (DOCUMENT_FILE, Some(TRUST_LOCK_FILE), import_trusted_folders),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateImportOutcome {
    Imported {
        file: &'static str,
    },
    /// Imported, but left in place; the next start retries only the move.
    NotArchived {
        file: &'static str,
        error: String,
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
        .any(|(file, _, _)| dir.path().join(file).exists())
}

/// One outcome per state file found in `dir`. The lock files the state
/// files needed are deleted once no older makima holds them.
pub fn import_state_files(store: &SqliteStore, dir: &StateDir) -> Vec<StateImportOutcome> {
    let outcomes = IMPORTERS
        .into_iter()
        .filter_map(|(file, lock, import)| import_file(store, dir, file, lock, import))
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
/// hold the only copy of a setting. The lock older makimas write the file
/// under is held from the read through the move, so none of their writes
/// lands in between; for a file they write without one, what was moved is
/// compared with what was imported, and imported again when it changed.
fn import_file(
    store: &SqliteStore,
    dir: &StateDir,
    file: &'static str,
    lock: Option<&str>,
    import: Importer,
) -> Option<StateImportOutcome> {
    let path = dir.path().join(file);
    if !path.exists() {
        return None;
    }
    let imported = legacy_lock(dir, lock).and_then(|lock| {
        let raw = fs::read_to_string(&path)?;
        store.write_state(|state| import_once(state, file, &raw, import))?;
        Ok((lock, raw))
    });
    Some(match imported {
        Ok((_lock, raw)) => match archive_state_file(dir, file) {
            Ok(archived) => match import_if_moved_changed(store, file, &raw, &archived, import) {
                Ok(()) => {
                    info!(file, "state file imported");
                    StateImportOutcome::Imported { file }
                }
                Err(error) => {
                    let error = format!("{error}; the newer copy is {}", archived.display());
                    warn!(
                        file,
                        error, "state file changed while it moved and was not imported"
                    );
                    StateImportOutcome::Failed { file, error }
                }
            },
            Err(error) => {
                warn!(file, %error, "state file imported but not archived, left in place");
                StateImportOutcome::NotArchived {
                    file,
                    error: error.to_string(),
                }
            }
        },
        Err(error) if is_not_found(&*error) => return None,
        Err(error) => {
            warn!(file, %error, "state file not imported, left in place");
            StateImportOutcome::Failed {
                file,
                error: error.to_string(),
            }
        }
    })
}

fn is_not_found(error: &(dyn Error + Send + Sync + 'static)) -> bool {
    error
        .downcast_ref::<io::Error>()
        .is_some_and(|error| error.kind() == ErrorKind::NotFound)
}

fn legacy_lock(
    dir: &StateDir,
    lock: Option<&str>,
) -> Result<Option<Lock>, Box<dyn Error + Send + Sync>> {
    let Some(lock) = lock else {
        return Ok(None);
    };
    Ok(Some(Lock::acquire_within(
        &dir.path().join(lock),
        LEGACY_LOCK_WAIT,
        LEGACY_LOCK_POLL,
    )?))
}

/// An older makima that rewrote the file between the read and the move left
/// its write in the archive; that write is imported too.
fn import_if_moved_changed(
    store: &SqliteStore,
    file: &str,
    raw: &str,
    archived: &Path,
    import: Importer,
) -> ImportResult {
    let moved = fs::read_to_string(archived)?;
    if moved == raw {
        return Ok(());
    }
    store.write_state(|state| import_once(state, file, &moved, import))
}

/// Skips a file this store already imported as it is now.
fn import_once(state: &StateTx, file: &str, raw: &str, import: Importer) -> ImportResult {
    let key = format!("{}{file}", settings::STATE_FILE_IMPORTED);
    let fingerprint = Value::String(format!("{:x}", Sha256::digest(raw))).to_string();
    if state.setting(&key)?.as_deref() == Some(fingerprint.as_str()) {
        return Ok(());
    }
    if !raw.trim().is_empty() {
        import(state, raw)?;
    }
    Ok(state.put_setting(&key, Some(fingerprint))?)
}

/// Moves `dir/file` into the state archive, next to any earlier copy, and
/// says where it went.
pub(crate) fn archive_state_file(dir: &StateDir, file: &str) -> io::Result<PathBuf> {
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
    retry_rename(&dir.path().join(file), &destination)?;
    Ok(destination)
}

fn put_json<T: Serialize + ?Sized>(state: &StateTx, key: &str, value: &T) -> ImportResult {
    Ok(state.put_setting(key, Some(serde_json::to_string(value)?))?)
}

fn import_model(state: &StateTx, raw: &str) -> ImportResult {
    let model = parse_model(raw).ok_or(UNREADABLE_MODEL)?;
    put_json(state, settings::MODEL, &model)
}

fn import_prefs(state: &StateTx, raw: &str) -> ImportResult {
    let prefs: Prefs = serde_json::from_str(raw)?;
    put_json(state, settings::PREFS, &prefs)
}

fn import_theme(state: &StateTx, raw: &str) -> ImportResult {
    put_json(state, settings::THEME, raw.trim())
}

fn import_tiers(state: &StateTx, raw: &str) -> ImportResult {
    put_json(state, settings::MODEL_TIERS, &parse_tier_overrides(raw)?)
}

/// Pushed oldest first, so the store ends up in the file's order.
fn import_recents(state: &StateTx, raw: &str) -> ImportResult {
    for model in parse_recents(raw)?.iter().rev() {
        state.push_recent_model(&serde_json::to_string(model)?, MAX_RECENTS)?;
    }
    Ok(())
}

/// An older makima next to this one rewrites the whole file, so only the
/// entries past the longest overlap with the last import are new. With no
/// import before, only the ones past what the store already ends with are:
/// an interrupted first import stored some. After an import, a run the
/// store ends with is a prompt sequence the user repeated.
fn import_history(state: &StateTx, raw: &str) -> ImportResult {
    let entries: Vec<String> = serde_json::from_str(raw)?;
    let previous: Vec<String> = state
        .setting(settings::HISTORY_IMPORTED)?
        .map(|imported| serde_json::from_str(&imported))
        .transpose()?
        .unwrap_or_default();
    let mut new = &entries[overlap(&previous, &entries)..];
    if previous.is_empty() {
        new = &new[overlap(&state.input_history(new.len())?, new)..];
    }
    let cap = entries.len().max(MAX_ENTRIES);
    for entry in new {
        state.push_input_history(entry, cap)?;
    }
    put_json(state, settings::HISTORY_IMPORTED, &entries)
}

/// The length of the longest end of `previous` that `entries` starts with.
fn overlap(previous: &[String], entries: &[String]) -> usize {
    (0..=previous.len().min(entries.len()))
        .rev()
        .find(|&len| previous[previous.len() - len..] == entries[..len])
        .unwrap_or(0)
}

/// Rejections first: a folder the file lists both ways was trusted.
fn import_trusted_folders(state: &StateTx, raw: &str) -> ImportResult {
    let document = parse_document(Path::new(DOCUMENT_FILE), raw)?;
    for path in &document.rejected {
        state.reject_folder(path)?;
    }
    for folder in &document.folders {
        state.trust_folder(&folder.path, &folder.files)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use makima_domain::{Effort, ModelId, StoredThinking};
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::input_history::InputHistory;
    use crate::model::{read_model, read_recents};
    use crate::sessions::read_prefs;
    use crate::store::contract::history_texts;
    use crate::store::{Store, uninstall};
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
    const NEWER_THEME: &str = "nord\n";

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

        fn archive(&self) -> PathBuf {
            self.dir
                .path()
                .join(SESSIONS_DIR)
                .join(ARCHIVE_DIR)
                .join(STATE_ARCHIVE_DIR)
        }

        fn archived(&self, name: &str) -> PathBuf {
            self.archive().join(name)
        }

        /// A file where the archive directory goes fails every move.
        fn block_archive(&self) {
            fs::create_dir_all(self.archive().parent().unwrap()).unwrap();
            fs::write(self.archive(), "").unwrap();
        }

        fn unblock_archive(&self) {
            fs::remove_file(self.archive()).unwrap();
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

    #[test_case(MODEL_FILE, LEGACY_MODEL, DEFAULTS_LOCK_FILE ; "model")]
    #[test_case(DOCUMENT_FILE, TRUSTED, TRUST_LOCK_FILE ; "trusted_folders")]
    fn a_state_file_an_older_makima_is_writing_waits_for_its_lock(
        file: &'static str,
        contents: &str,
        lock: &str,
    ) {
        let fixture = Fixture::new();
        fixture.plant(file, contents);
        let held = Lock::acquire(&fixture.dir.path().join(lock)).unwrap();

        let outcomes = fixture.import();

        assert!(
            matches!(outcomes.as_slice(), [StateImportOutcome::Failed { file: failed, .. }] if *failed == file),
            "{outcomes:?}"
        );
        assert!(!fixture.archived(file).exists());
        drop(held);
        assert_eq!(fixture.import(), [StateImportOutcome::Imported { file }]);
    }

    #[test]
    fn a_file_rewritten_while_it_moved_is_imported_from_the_archive() {
        let fixture = Fixture::new();
        fixture.plant(THEME_FILE, THEME);
        let archived = archive_state_file(&fixture.dir, THEME_FILE).unwrap();
        fs::write(&archived, NEWER_THEME).unwrap();

        import_if_moved_changed(&fixture.store, THEME_FILE, THEME, &archived, import_theme)
            .unwrap();

        assert_eq!(
            read_theme_name(&fixture.dir).as_deref(),
            Some(NEWER_THEME.trim())
        );
    }

    fn history(entries: &[&str]) -> String {
        serde_json::to_string(entries).unwrap()
    }

    #[test_case(&["a", "b"], &["a", "b", "c"], &["a", "b", "c"]; "appended_entries_only")]
    #[test_case(&["a", "b"], &["b", "c"], &["a", "b", "c"]; "front_trimmed_by_the_old_makima")]
    #[test_case(&["a", "b"], &["a", "b"], &["a", "b"]; "unchanged_file")]
    #[test_case(&["a", "b"], &["x"], &["a", "b", "x"]; "unrelated_file")]
    #[test_case(&["a", "b"], &["a", "b", "a", "b"], &["a", "b", "a", "b"]; "repeated_prompts")]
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

        assert_eq!(history_texts(&fixture.store, MAX_ENTRIES), expected);
    }

    /// The older makima still has the removed entry in memory, so it writes
    /// it back next to its own new one.
    #[test]
    fn input_history_entry_removed_after_its_import_stays_gone() {
        let fixture = Fixture::new();
        fixture.plant(HISTORY_FILE, &history(&["kept", "removed"]));
        fixture.import();
        let imported = fixture.store.input_history(MAX_ENTRIES).unwrap();
        fixture.store.remove_input_history(imported[1].id).unwrap();
        fixture.plant(HISTORY_FILE, &history(&["kept", "removed", "new"]));

        fixture.import();

        assert_eq!(history_texts(&fixture.store, MAX_ENTRIES), ["kept", "new"]);
    }

    #[test]
    fn imported_input_history_has_no_time() {
        let fixture = Fixture::new();
        fixture.plant(HISTORY_FILE, &history(&["only"]));

        fixture.import();

        let imported = fixture.store.input_history(MAX_ENTRIES).unwrap();
        assert_eq!(imported[0].sent_at_ms, None);
    }

    #[test_case(&["a", "b"], &["a", "b"] ; "whole_file")]
    #[test_case(&["a", "b"], &["a", "b", "c"] ; "interrupted_after_some_entries")]
    fn input_history_already_in_the_store_is_not_imported_twice(stored: &[&str], file: &[&str]) {
        let fixture = Fixture::new();
        for entry in stored {
            fixture
                .store
                .push_input_history(entry, MAX_ENTRIES)
                .unwrap();
        }
        fixture.plant(HISTORY_FILE, &history(file));

        fixture.import();

        assert_eq!(history_texts(&fixture.store, MAX_ENTRIES), file);
    }

    fn assert_not_archived(outcomes: &[StateImportOutcome], file: &str) {
        assert!(
            matches!(outcomes, [StateImportOutcome::NotArchived { file: kept, .. }] if *kept == file),
            "{outcomes:?}"
        );
    }

    fn reject_trusted(store: &SqliteStore) {
        store.reject_folder("/work/trusted").unwrap();
    }

    fn holds_rejected(dir: &StateDir) {
        assert_eq!(
            TrustedFolders::new(dir).list().unwrap(),
            [
                FolderTrustDecision {
                    path: "/work/rejected".into(),
                    status: TrustStatus::Rejected,
                },
                FolderTrustDecision {
                    path: "/work/trusted".into(),
                    status: TrustStatus::Rejected,
                },
            ]
        );
    }

    fn pick_sonnet(store: &SqliteStore) {
        settings::write_json(store, settings::MODEL, &sonnet()).unwrap();
    }

    #[test_case(DOCUMENT_FILE, TRUSTED, reject_trusted, holds_rejected ; "trust_revoked")]
    #[test_case(MODEL_FILE, LEGACY_MODEL, pick_sonnet, holds_structured_model ; "model_changed")]
    fn a_state_file_whose_move_failed_is_not_imported_again(
        file: &'static str,
        contents: &str,
        change: fn(&SqliteStore),
        check: fn(&StateDir),
    ) {
        let fixture = Fixture::new();
        fixture.plant(file, contents);
        fixture.block_archive();
        assert_not_archived(&fixture.import(), file);
        change(&fixture.store);

        assert_not_archived(&fixture.import(), file);
        fixture.unblock_archive();
        assert_eq!(fixture.import(), [StateImportOutcome::Imported { file }]);

        check(&fixture.dir);
        assert_eq!(
            fs::read_to_string(fixture.archived(file)).unwrap(),
            contents
        );
    }

    #[test]
    fn a_state_file_changed_after_a_failed_move_is_imported_again() {
        let fixture = Fixture::new();
        fixture.plant(MODEL_FILE, STRUCTURED_MODEL);
        fixture.block_archive();
        fixture.import();
        fixture.plant(MODEL_FILE, LEGACY_MODEL);

        assert_not_archived(&fixture.import(), MODEL_FILE);

        holds_legacy_model(&fixture.dir);
    }
}
