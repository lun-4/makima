use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::StateDir;
use crate::paths::{canonicalize_clean, normalize_path};
use crate::store::{FolderDecision, StoreError, TrustedFolder};

/// The file trust lived in before the store; only the import reads it.
pub const DOCUMENT_FILE: &str = "trusted-folders.json";
/// An unreadable legacy file is not imported and nothing reads its older
/// formats, so the way out is to start over.
const RESET_HINT: &str = "delete the file and makima asks about each folder again";
const DOCUMENT_VERSION: u32 = 2;
pub const LOCK_FILE: &str = "trusted-folders.lock";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CanonicalFolder {
    path: PathBuf,
    entry: String,
}

impl CanonicalFolder {
    pub fn resolve(path: &Path) -> Result<Self, TrustedFoldersError> {
        let metadata = fs::metadata(path).map_err(|source| {
            if source.kind() == std::io::ErrorKind::NotFound {
                TrustedFoldersError::Missing {
                    path: path.to_path_buf(),
                }
            } else {
                TrustedFoldersError::Io {
                    path: path.to_path_buf(),
                    source,
                }
            }
        })?;
        if !metadata.is_dir() {
            return Err(TrustedFoldersError::NotDirectory {
                path: path.to_path_buf(),
            });
        }

        let canonical = fs::canonicalize(path).map_err(|source| TrustedFoldersError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let canonical = canonicalize_clean(&canonical);
        let entry = path_entry(&canonical)?;
        Ok(Self {
            path: canonical,
            entry,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn as_str(&self) -> &str {
        &self.entry
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Change {
    Changed,
    Unchanged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TrustStatus {
    Trusted,
    Rejected,
    Unknown,
}

/// What the store says about a folder, read against the gated files that folder
/// ships right now.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TrustDecision {
    /// Trusted, and every kind of gated file present now was named in the
    /// question the user answered.
    Trusted,
    /// Trusted before, and now shipping kinds of gated file that answer never
    /// covered. `added` names them so the question can say what changed.
    Widened {
        added: Vec<String>,
    },
    Rejected,
    Unknown,
}

#[derive(Debug, Eq, PartialEq)]
pub struct FolderTrustDecision {
    pub path: PathBuf,
    pub status: TrustStatus,
}

#[derive(Debug, thiserror::Error)]
pub enum TrustedFoldersError {
    #[error("trusted folder does not exist: {path:?}")]
    Missing { path: PathBuf },
    #[error("trusted folder is not a directory: {path:?}")]
    NotDirectory { path: PathBuf },
    #[error("trusted folder path is not valid UTF-8: {path:?}")]
    NonUtf8 { path: PathBuf },
    #[error("trusted folder path contains a control character: {path:?}")]
    ControlCharacter { path: PathBuf },
    #[error("a missing folder must be removed by absolute path: {path:?}")]
    RelativeMissing { path: PathBuf },
    #[error("unsupported trusted folder store version {version} in {path:?}; {RESET_HINT}")]
    UnsupportedVersion { path: PathBuf, version: u32 },
    #[error("cannot access trusted folder state at {path:?}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot parse trusted folder state at {path:?}: {source}; {RESET_HINT}")]
    Json {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("cannot access trusted folder state: {0}")]
    Store(#[from] StoreError),
}

/// A recorded yes in the legacy file, together with the kinds of gated file
/// the user could see named in the question.
#[derive(Debug, Deserialize)]
pub(crate) struct FolderEntry {
    pub(crate) path: String,
    pub(crate) files: Vec<String>,
}

/// The legacy `trusted-folders.json`, version 2.
#[derive(Debug, Deserialize)]
pub(crate) struct Document {
    version: u32,
    pub(crate) folders: Vec<FolderEntry>,
    pub(crate) rejected: Vec<String>,
}

/// The legacy file `path` held `contents`.
pub(crate) fn parse_document(path: &Path, contents: &str) -> Result<Document, TrustedFoldersError> {
    let document: Document =
        serde_json::from_str(contents).map_err(|source| TrustedFoldersError::Json {
            path: path.to_path_buf(),
            source,
        })?;
    if document.version != DOCUMENT_VERSION {
        return Err(TrustedFoldersError::UnsupportedVersion {
            path: path.to_path_buf(),
            version: document.version,
        });
    }
    Ok(document)
}

/// Each folder's answer: a yes keeps the kinds of gated file the user saw
/// named in the question. Keeping the set means a yes about
/// `.makima/permissions.toml` never quietly covers an `.makima/init.lua` that
/// arrives in a later pull. It is a set of file names, never a hash of their
/// contents, so editing a file the user already trusted asks nothing.
///
/// A malformed entry cannot grant anything, because a folder matches only its
/// canonical absolute path, and `remove` still clears it.
#[derive(Debug)]
pub struct TrustedFolders {
    dir: StateDir,
}

impl TrustedFolders {
    pub fn new(state: &StateDir) -> Self {
        Self { dir: state.clone() }
    }

    pub fn contains(&self, folder: &CanonicalFolder) -> Result<bool, TrustedFoldersError> {
        Ok(self.status(folder)? == TrustStatus::Trusted)
    }

    pub fn status(&self, folder: &CanonicalFolder) -> Result<TrustStatus, TrustedFoldersError> {
        Ok(match self.entry(folder)? {
            Some(entry) if entry.decision == FolderDecision::Trusted => TrustStatus::Trusted,
            Some(_) => TrustStatus::Rejected,
            None => TrustStatus::Unknown,
        })
    }

    /// `present` is the gated file kinds the folder ships now. Passing them in
    /// keeps this crate out of the business of knowing which files are gated.
    pub fn decide(
        &self,
        folder: &CanonicalFolder,
        present: &[&str],
    ) -> Result<TrustDecision, TrustedFoldersError> {
        let Some(entry) = self.entry(folder)? else {
            return Ok(TrustDecision::Unknown);
        };
        if entry.decision == FolderDecision::Rejected {
            return Ok(TrustDecision::Rejected);
        }
        let added: Vec<String> = present
            .iter()
            .filter(|file| !entry.files.iter().any(|recorded| recorded == *file))
            .map(|file| (*file).to_owned())
            .collect();
        Ok(if added.is_empty() {
            TrustDecision::Trusted
        } else {
            TrustDecision::Widened { added }
        })
    }

    /// Records a yes for `folder` covering `files`. An existing yes keeps
    /// what it already covered, so a file that is temporarily absent, say
    /// because another branch is checked out, does not cost the folder its
    /// answer for that file.
    pub fn add(
        &self,
        folder: &CanonicalFolder,
        files: &[&str],
    ) -> Result<Change, TrustedFoldersError> {
        let files: Vec<String> = files.iter().map(|file| (*file).to_owned()).collect();
        Ok(change(
            self.dir.store()?.trust_folder(folder.as_str(), &files)?,
        ))
    }

    /// Adds a gated file Makima wrote itself to a folder that is already
    /// trusted, so the next start does not read Makima's own write as something
    /// the project added and ask about it.
    ///
    /// A folder with no answer keeps none: writing a file into a folder is not
    /// a reason to trust it.
    pub fn cover_written_file(
        &self,
        folder: &CanonicalFolder,
        file: &str,
    ) -> Result<Change, TrustedFoldersError> {
        Ok(change(
            self.dir
                .store()?
                .cover_trusted_file(folder.as_str(), file)?,
        ))
    }

    pub fn reject(&self, folder: &CanonicalFolder) -> Result<Change, TrustedFoldersError> {
        Ok(change(self.dir.store()?.reject_folder(folder.as_str())?))
    }

    /// Matching on the normalized path rather than the exact stored spelling is
    /// what makes this the way out of an entry somebody hand-edited. A stray
    /// trailing slash can never grant trust, because `status` compares exactly,
    /// but it must never be able to trap a decision in the store either.
    pub fn remove(&self, path: &Path) -> Result<Change, TrustedFoldersError> {
        let candidates = removal_entries(path)?;
        Ok(change(self.dir.store()?.forget_folder(&candidates)?))
    }

    pub fn list(&self) -> Result<Vec<FolderTrustDecision>, TrustedFoldersError> {
        Ok(self
            .dir
            .store()?
            .trusted_folders()?
            .into_iter()
            .map(|entry| FolderTrustDecision {
                path: PathBuf::from(entry.path),
                status: match entry.decision {
                    FolderDecision::Trusted => TrustStatus::Trusted,
                    FolderDecision::Rejected => TrustStatus::Rejected,
                },
            })
            .collect())
    }

    fn entry(
        &self,
        folder: &CanonicalFolder,
    ) -> Result<Option<TrustedFolder>, TrustedFoldersError> {
        Ok(self
            .dir
            .store()?
            .trusted_folders()?
            .into_iter()
            .find(|entry| entry.path == folder.as_str()))
    }
}

fn change(changed: bool) -> Change {
    if changed {
        Change::Changed
    } else {
        Change::Unchanged
    }
}

fn path_entry(path: &Path) -> Result<String, TrustedFoldersError> {
    let Some(value) = path.to_str() else {
        return Err(TrustedFoldersError::NonUtf8 {
            path: path.to_path_buf(),
        });
    };
    if value.chars().any(char::is_control) {
        return Err(TrustedFoldersError::ControlCharacter {
            path: path.to_path_buf(),
        });
    }
    Ok(value.to_owned())
}

fn removal_entries(path: &Path) -> Result<Vec<String>, TrustedFoldersError> {
    match fs::metadata(path) {
        Ok(metadata) => {
            let normalized = normalize_path(path);
            let mut entries = vec![path_entry(&normalized)?];
            if metadata.is_dir() {
                let canonical = CanonicalFolder::resolve(path)?;
                if !entries.iter().any(|entry| entry == canonical.as_str()) {
                    entries.push(canonical.as_str().to_owned());
                }
            }
            Ok(entries)
        }
        Err(source)
            if matches!(
                source.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            if !path.is_absolute() {
                return Err(TrustedFoldersError::RelativeMissing {
                    path: path.to_path_buf(),
                });
            }
            let normalized = normalize_path(path);
            Ok(vec![path_entry(&normalized)?])
        }
        Err(source) => Err(TrustedFoldersError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const INIT_LUA: &str = "init.lua";
    const MCP_TOML: &str = "mcp.toml";
    const ENV_FILE: &str = ".env";
    const NOTHING: &[&str] = &[];

    fn store(dir: &tempfile::TempDir) -> TrustedFolders {
        TrustedFolders::new(&StateDir::from_path(dir.path().to_path_buf()))
    }

    fn folder(dir: &tempfile::TempDir, name: &str) -> CanonicalFolder {
        let path = dir.path().join(name);
        fs::create_dir(&path).unwrap();
        CanonicalFolder::resolve(&path).unwrap()
    }

    #[test]
    fn an_empty_store_lists_nothing() {
        let dir = tempfile::tempdir().unwrap();
        assert!(store(&dir).list().unwrap().is_empty());
    }

    #[test]
    fn add_remove_and_duplicate_changes_are_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let folder = folder(&dir, "project");

        assert_eq!(store.add(&folder, &[INIT_LUA]).unwrap(), Change::Changed);
        assert_eq!(store.add(&folder, &[INIT_LUA]).unwrap(), Change::Unchanged);
        assert!(store.contains(&folder).unwrap());
        assert_eq!(store.remove(folder.path()).unwrap(), Change::Changed);
        assert!(!store.contains(&folder).unwrap());
        assert_eq!(store.remove(folder.path()).unwrap(), Change::Unchanged);
    }

    #[test]
    fn rejection_is_stored_and_later_trust_replaces_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let folder = folder(&dir, "project");

        assert_eq!(store.reject(&folder).unwrap(), Change::Changed);
        assert_eq!(store.reject(&folder).unwrap(), Change::Unchanged);
        assert_eq!(store.status(&folder).unwrap(), TrustStatus::Rejected);
        assert_eq!(
            store.list().unwrap(),
            vec![FolderTrustDecision {
                path: folder.path().to_path_buf(),
                status: TrustStatus::Rejected,
            }]
        );

        assert_eq!(store.add(&folder, NOTHING).unwrap(), Change::Changed);
        assert_eq!(store.status(&folder).unwrap(), TrustStatus::Trusted);
    }

    #[test]
    fn rejection_replaces_existing_trust() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let folder = folder(&dir, "project");
        store.add(&folder, &[INIT_LUA]).unwrap();

        assert_eq!(store.reject(&folder).unwrap(), Change::Changed);
        assert_eq!(store.status(&folder).unwrap(), TrustStatus::Rejected);
        assert_eq!(store.remove(folder.path()).unwrap(), Change::Changed);
        assert_eq!(store.status(&folder).unwrap(), TrustStatus::Unknown);
    }

    /// The recorded set is what a later start compares against, so an answer
    /// only ever covers the kinds of file the user was shown.
    #[test_case(&[INIT_LUA], &[INIT_LUA], TrustDecision::Trusted ; "same_file_is_covered")]
    #[test_case(&[INIT_LUA], NOTHING, TrustDecision::Trusted ; "a_removed_file_is_covered")]
    #[test_case(&[INIT_LUA, MCP_TOML], &[INIT_LUA], TrustDecision::Trusted ; "a_subset_is_covered")]
    fn a_recorded_answer_covers_what_it_named(
        recorded: &[&str],
        present: &[&str],
        expected: TrustDecision,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let folder = folder(&dir, "project");
        store.add(&folder, recorded).unwrap();

        assert_eq!(store.decide(&folder, present).unwrap(), expected);
    }

    /// The defect this field exists to prevent: a yes about one file must not
    /// carry over to a kind of file the project added afterwards.
    #[test]
    fn a_newly_shipped_kind_of_file_is_not_covered() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let folder = folder(&dir, "project");
        store.add(&folder, &[MCP_TOML]).unwrap();

        assert_eq!(
            store.decide(&folder, &[INIT_LUA, MCP_TOML]).unwrap(),
            TrustDecision::Widened {
                added: vec![INIT_LUA.to_owned()],
            }
        );

        store.add(&folder, &[INIT_LUA]).unwrap();
        assert_eq!(
            store.decide(&folder, &[INIT_LUA, MCP_TOML]).unwrap(),
            TrustDecision::Trusted
        );
    }

    /// A file that comes and goes with the checked out branch must not cost the
    /// folder the answer it already has for that file.
    #[test]
    fn a_file_that_disappears_keeps_its_place_in_the_recorded_set() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let folder = folder(&dir, "project");
        store.add(&folder, &[INIT_LUA, ENV_FILE]).unwrap();

        assert_eq!(store.add(&folder, &[ENV_FILE]).unwrap(), Change::Unchanged);
        assert_eq!(
            store.decide(&folder, &[INIT_LUA, ENV_FILE]).unwrap(),
            TrustDecision::Trusted
        );
    }

    #[test]
    fn list_is_sorted_by_path() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let second = folder(&dir, "z-project");
        let first = folder(&dir, "a-project");

        store.add(&second, NOTHING).unwrap();
        store.reject(&first).unwrap();

        assert_eq!(
            store.list().unwrap(),
            vec![
                FolderTrustDecision {
                    path: first.path,
                    status: TrustStatus::Rejected,
                },
                FolderTrustDecision {
                    path: second.path,
                    status: TrustStatus::Trusted,
                },
            ]
        );
    }

    #[test_case("not json" ; "malformed")]
    #[test_case(r#"{"version":3,"folders":[],"rejected":[]}"# ; "unsupported_version")]
    #[test_case(r#"{"version":2,"folders":["/old/project"],"rejected":[]}"# ; "version_1_bare_string_entry")]
    fn unreadable_legacy_documents_say_how_to_reset_them(contents: &str) {
        let error = parse_document(Path::new(DOCUMENT_FILE), contents).unwrap_err();
        assert!(
            matches!(
                error,
                TrustedFoldersError::Json { .. } | TrustedFoldersError::UnsupportedVersion { .. }
            ),
            "{error}"
        );
        assert!(error.to_string().ends_with(RESET_HINT), "{error}");
    }

    /// Writes an entry the way an imported hand-edited file would.
    fn plant(dir: &tempfile::TempDir, entry: &str) {
        StateDir::from_path(dir.path().to_path_buf())
            .store()
            .unwrap()
            .trust_folder(entry, &[])
            .unwrap();
    }

    /// A cosmetic defect somebody typed into the file must not brick the store.
    /// It grants nothing, because trust is an exact compare, and `remove` still
    /// clears it.
    #[test_case("relative" ; "not_absolute")]
    #[test_case("/a/../b" ; "not_normalized")]
    #[test_case("/a\nb" ; "control_character")]
    fn a_hand_edited_entry_loads_and_grants_nothing(entry: &str) {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let real = folder(&dir, "project");
        plant(&dir, entry);
        plant(&dir, real.as_str());

        assert_eq!(store.list().unwrap().len(), 2);
        assert!(store.contains(&real).unwrap());
        assert_eq!(store.remove(real.path()).unwrap(), Change::Changed);
        assert!(!store.contains(&real).unwrap());
    }

    /// The reported way to brick the store: one trailing slash typed by hand
    /// used to make every `makima trust` command fail.
    #[test]
    fn remove_clears_an_entry_spelled_with_a_trailing_slash() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let target = folder(&dir, "project");
        plant(&dir, &format!("{}/", target.as_str()));

        assert_eq!(
            store.status(&target).unwrap(),
            TrustStatus::Unknown,
            "a defective entry must never grant trust"
        );
        assert_eq!(store.remove(target.path()).unwrap(), Change::Changed);
        assert!(store.list().unwrap().is_empty());
    }

    #[test]
    fn add_rejects_missing_and_non_directory_paths() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        assert!(matches!(
            CanonicalFolder::resolve(&missing),
            Err(TrustedFoldersError::Missing { .. })
        ));

        let file = dir.path().join("file");
        fs::write(&file, "x").unwrap();
        assert!(matches!(
            CanonicalFolder::resolve(&file),
            Err(TrustedFoldersError::NotDirectory { .. })
        ));
    }

    #[test]
    fn remove_accepts_a_missing_absolute_path_but_not_a_relative_one() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        assert_eq!(
            store.remove(&dir.path().join("missing")).unwrap(),
            Change::Unchanged
        );
        assert!(matches!(
            store.remove(Path::new("missing")),
            Err(TrustedFoldersError::RelativeMissing { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn remove_uses_the_listed_identity_after_a_folder_is_replaced() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let original = folder(&dir, "original");
        let target = folder(&dir, "target");
        store.add(&original, NOTHING).unwrap();
        store.add(&target, NOTHING).unwrap();

        fs::remove_dir(original.path()).unwrap();
        symlink(target.path(), original.path()).unwrap();

        assert_eq!(store.remove(original.path()).unwrap(), Change::Changed);
        assert!(store.contains(&target).unwrap());
        assert_eq!(
            store.list().unwrap(),
            vec![FolderTrustDecision {
                path: target.path().to_path_buf(),
                status: TrustStatus::Trusted,
            }]
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_resolves_to_the_same_identity() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let target = folder(&dir, "target");
        let alias = dir.path().join("alias");
        symlink(target.path(), &alias).unwrap();

        assert_eq!(CanonicalFolder::resolve(&alias).unwrap(), target);
    }

    #[cfg(unix)]
    #[test]
    fn remove_accepts_a_symbolic_link_to_a_trusted_folder() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let target = folder(&dir, "target");
        let alias = dir.path().join("alias");
        symlink(target.path(), &alias).unwrap();
        store.add(&target, NOTHING).unwrap();

        assert_eq!(store.remove(&alias).unwrap(), Change::Changed);
        assert!(store.list().unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn remove_does_not_treat_other_metadata_errors_as_missing() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let dir = tempfile::tempdir().unwrap();
        let invalid = dir.path().join(OsString::from_vec(b"bad\0path".to_vec()));

        assert!(matches!(
            store(&dir).remove(&invalid),
            Err(TrustedFoldersError::Io { .. })
        ));
    }

    #[cfg(not(target_os = "macos"))]
    #[cfg(unix)]
    #[test]
    fn non_utf8_paths_are_refused() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let dir = tempfile::tempdir().unwrap();
        let non_utf8 = dir.path().join(OsString::from_vec(vec![b'x', 0xff]));
        // macOS 14+ (APFS) rejects non-UTF-8 names at the filesystem layer, so
        // the test only runs where the filesystem admits the name.
        fs::create_dir(&non_utf8).unwrap();
        assert!(matches!(
            CanonicalFolder::resolve(&non_utf8),
            Err(TrustedFoldersError::NonUtf8 { .. })
        ));
    }

    /// Windows rejects a control character while opening the path, before any
    /// check of ours runs, so only Unix can reach this one.
    #[cfg(unix)]
    #[test]
    fn control_character_paths_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let control = dir.path().join("line\nbreak");
        fs::create_dir(&control).unwrap();
        assert!(matches!(
            CanonicalFolder::resolve(&control),
            Err(TrustedFoldersError::ControlCharacter { .. })
        ));
    }
}
