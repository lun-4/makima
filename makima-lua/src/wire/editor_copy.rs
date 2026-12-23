//! The copy of a worker's file that the user edits. The text in it is nobody
//! else's until the worker saved it, and the worker may be far away or gone.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;
use std::{fs, io};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::ui::OpenEditor;
use tempfile::TempDir;

use crate::UiAction;
use crate::api::top::NoticeLevel;

const NOT_CONFIRMED: &str = "the session worker went away before it saved it";
const NOT_TAKEN: &str = "you closed the editor without saving it";
const FILE_CHANGED: &str = "the file has something else in it by now";

/// Every copy that nobody saved yet, for when the same file is opened again. The
/// worker that asks then may be a new one.
static UNSAVED: Mutex<Vec<Unsaved>> = Mutex::new(Vec::new());

/// The session tells which machine the path is on.
#[derive(Clone, PartialEq)]
struct FileOf {
    session: MakimaId,
    path: String,
}

struct Unsaved {
    file: Option<FileOf>,
    /// As the user knows the file.
    shown: String,
    original: String,
    path: PathBuf,
    /// Somebody still has the [`EditorCopy`].
    is_held: bool,
}

/// What the user wrote and nobody saved, for when this process ends. The copies
/// stay.
pub fn unsaved_edits() -> Vec<String> {
    let all = UNSAVED.lock_unpoisoned();
    let edited = all
        .iter()
        .filter(|copy| fs::read_to_string(&copy.path).is_ok_and(|text| text != copy.original));
    edited
        .map(|copy| not_saved(&copy.shown, NOT_CONFIRMED, &copy.path))
        .collect()
}

/// An earlier edit that is in the copy when the editor opens. The user takes it
/// by saving it there.
struct Offer {
    text: String,
    written: SystemTime,
}

/// Goes when it is dropped, unless it has something that was not saved. Then it
/// stays, and the user learns where it is.
pub struct EditorCopy {
    path: PathBuf,
    /// As the user knows the file.
    shown: String,
    file: Option<FileOf>,
    original: String,
    offer: Option<Offer>,
    dir: Option<TempDir>,
    refusal: Mutex<Option<String>>,
    ui: flume::Sender<UiAction>,
}

impl EditorCopy {
    pub(super) fn create(editor: OpenEditor, ui: flume::Sender<UiAction>) -> io::Result<Self> {
        let OpenEditor {
            edit: _,
            session_id,
            agent: _,
            path: file,
            file_name,
            content: original,
        } = editor;
        // The name comes from the worker: it must not lead out of the copy's
        // directory.
        let name = Path::new(&file_name).file_name().map(OsStr::to_owned);
        let name = name.ok_or(io::ErrorKind::InvalidFilename)?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(name);
        fs::write(&path, &original)?;
        let mut copy = Self {
            path,
            shown: file.clone().unwrap_or(file_name),
            file: session_id
                .zip(file)
                .map(|(session, path)| FileOf { session, path }),
            original,
            offer: None,
            dir: Some(dir),
            refusal: Mutex::default(),
            ui,
        };
        copy.offer_kept();
        UNSAVED.lock_unpoisoned().push(Unsaved {
            file: copy.file.clone(),
            shown: copy.shown.clone(),
            original: copy.original.clone(),
            path: copy.path.clone(),
            is_held: true,
        });
        Ok(copy)
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Goes on with what the user wrote into this very file before, if nobody
    /// saved it and the file is as it was. In any doubt the text stays where it
    /// is.
    fn offer_kept(&mut self) {
        if self.file.is_none() {
            return;
        }
        let kept = {
            let mut all = UNSAVED.lock_unpoisoned();
            let is_kept = |copy: &Unsaved| !copy.is_held && copy.file == self.file;
            let Some(at) = all.iter().rposition(is_kept) else {
                return;
            };
            all.remove(at)
        };
        let Ok(text) = fs::read_to_string(&kept.path) else {
            return;
        };
        // Else the worker had saved it, and only the answer got lost.
        if text != self.original {
            if kept.original != self.original {
                let level = NoticeLevel::Warn;
                return self.tell(level, not_saved(&self.shown, FILE_CHANGED, &kept.path));
            }
            match self.write_offer(text) {
                Ok(offer) => self.offer = Some(offer),
                Err(error) => {
                    let reason = error.to_string();
                    // It may be half written.
                    let _ = fs::write(&self.path, &self.original);
                    self.tell(
                        NoticeLevel::Warn,
                        not_saved(&self.shown, &reason, &kept.path),
                    );
                    return UNSAVED.lock_unpoisoned().push(kept);
                }
            }
            let text = format!(
                "The editor has what you wrote into {} before, which was not saved yet",
                self.shown
            );
            self.tell(NoticeLevel::Info, text);
        }
        if let Some(dir) = kept.path.parent() {
            let _ = fs::remove_dir_all(dir);
        }
    }

    fn write_offer(&self, text: String) -> io::Result<Offer> {
        fs::write(&self.path, &text)?;
        let file = fs::File::options().write(true).open(&self.path)?;
        // Old, so that the editor cannot write it again at the same time.
        file.set_modified(SystemTime::UNIX_EPOCH)?;
        let written = file.metadata()?.modified()?;
        Ok(Offer { text, written })
    }

    /// Whether this is an offer that the user did not take.
    fn is_untaken(&self, text: &str) -> bool {
        self.offer.as_ref().is_some_and(|offer| {
            let written = fs::metadata(&self.path).and_then(|file| file.modified());
            offer.text == text && written.is_ok_and(|written| written == offer.written)
        })
    }

    /// What the user made of it. Of a file that cannot be read any more nothing
    /// can be saved.
    pub(super) fn changed(&self) -> Option<String> {
        let text = fs::read_to_string(&self.path).ok()?;
        (text != self.original && !self.is_untaken(&text)).then_some(text)
    }

    pub(super) fn saved(&self) {
        self.forget();
    }

    pub(super) fn refused(&self, reason: String) {
        *self.refusal.lock_unpoisoned() = Some(reason);
    }

    fn forget(&self) {
        let mut all = UNSAVED.lock_unpoisoned();
        all.retain(|copy| copy.path != self.path);
    }

    fn tell(&self, level: NoticeLevel, text: String) {
        let _ = self.ui.send(UiAction::Notice { text, level });
    }
}

fn not_saved(file: &str, reason: &str, path: &Path) -> String {
    format!(
        "{file} was not saved: {reason}. Your text is in {}",
        path.display()
    )
}

impl Drop for EditorCopy {
    fn drop(&mut self) {
        let is_saved = {
            let all = UNSAVED.lock_unpoisoned();
            !all.iter().any(|copy| copy.path == self.path)
        };
        if is_saved {
            return;
        }
        let reason = match fs::read_to_string(&self.path) {
            Ok(text) if text == self.original => return self.forget(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return self.forget(),
            Ok(text) => self.is_untaken(&text).then(|| NOT_TAKEN.to_owned()),
            Err(error) => Some(error.to_string()),
        };
        if let Some(dir) = self.dir.take() {
            let _ = dir.keep();
        }
        let refusal = self
            .refusal
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let reason = reason.or_else(|| refusal.take());
        let reason = reason.unwrap_or_else(|| NOT_CONFIRMED.to_owned());
        let text = not_saved(&self.shown, &reason, &self.path);
        tracing::warn!(path = %self.path.display(), reason, "an edit was not saved");
        self.tell(NoticeLevel::Error, text);
        let mut all = UNSAVED.lock_unpoisoned();
        if let Some(copy) = all.iter_mut().find(|copy| copy.path == self.path) {
            copy.is_held = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const FILE: &str = "/work/a/notes.md";
    const NAMESAKE: &str = "/work/b/notes.md";
    const BEFORE: &str = "before";
    const AFTER: &str = "after";
    const OTHER: &str = "what somebody else wrote";

    /// Opens a file of a session, and edits it.
    fn open(
        session: MakimaId,
        file: Option<&str>,
        content: &str,
    ) -> (EditorCopy, flume::Receiver<UiAction>) {
        let (ui, told) = flume::unbounded();
        let editor = OpenEditor {
            edit: MakimaId::generate(),
            session_id: Some(session),
            agent: None,
            path: file.map(str::to_owned),
            file_name: "notes.md".to_owned(),
            content: content.to_owned(),
        };
        (EditorCopy::create(editor, ui).unwrap(), told)
    }

    /// Where the text is that the user wrote for nothing.
    fn edit_in_vain(session: MakimaId, file: Option<&str>) -> PathBuf {
        let (copy, told) = open(session, file, BEFORE);
        let path = copy.path().to_owned();
        fs::write(&path, AFTER).unwrap();
        copy.refused(FILE_CHANGED.to_owned());
        drop(copy);
        let notice = next_notice(&told).unwrap();
        assert!(notice.contains(FILE_CHANGED) && notice.contains(path.to_str().unwrap()));
        assert!(notice.starts_with(file.unwrap_or("notes.md")), "{notice}");
        assert_eq!(fs::read_to_string(&path).unwrap(), AFTER);
        path
    }

    fn next_notice(told: &flume::Receiver<UiAction>) -> Option<String> {
        match told.try_recv() {
            Ok(UiAction::Notice { text, .. }) => Some(text),
            _ => None,
        }
    }

    fn forget(kept: &Path) {
        fs::remove_dir_all(kept.parent().unwrap()).unwrap();
    }

    #[test]
    fn what_was_not_saved_is_offered_when_the_file_is_opened_again() {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session, Some(FILE));
        let (copy, told) = open(session, Some(FILE), BEFORE);
        assert!(!lost.exists());
        assert_eq!(fs::read_to_string(copy.path()).unwrap(), AFTER);
        assert!(next_notice(&told).unwrap().contains(FILE));
        // The user leaves the editor without saving: that is no yes.
        assert_eq!(copy.changed(), None);
        let path = copy.path().to_owned();
        drop(copy);
        assert!(next_notice(&told).unwrap().contains(NOT_TAKEN));
        assert_eq!(fs::read_to_string(&path).unwrap(), AFTER);

        // And saves it as it is the next time.
        let (copy, _told) = open(session, Some(FILE), BEFORE);
        fs::write(copy.path(), AFTER).unwrap();
        assert_eq!(copy.changed().as_deref(), Some(AFTER));
        copy.saved();
        let path = copy.path().to_owned();
        drop(copy);
        assert!(!path.exists());
        let (copy, _told) = open(session, Some(FILE), BEFORE);
        assert_eq!(fs::read_to_string(copy.path()).unwrap(), BEFORE);
    }

    /// They have the same name, and the same in them, or what the user wrote.
    #[test_case(Some(FILE), Some(NAMESAKE), true, BEFORE ; "another folder")]
    #[test_case(None, None, true, BEFORE ; "nobody knows which")]
    #[test_case(Some(FILE), Some(FILE), false, BEFORE ; "another session")]
    #[test_case(Some(FILE), Some(NAMESAKE), true, AFTER ; "another folder that has the text")]
    #[test_case(None, None, true, AFTER ; "nobody knows which has the text")]
    fn an_edit_does_not_go_to_another_file(
        first: Option<&str>,
        second: Option<&str>,
        same_session: bool,
        content: &str,
    ) {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session, first);
        let session = match same_session {
            true => session,
            false => MakimaId::generate(),
        };
        let (copy, told) = open(session, second, content);
        assert_eq!(fs::read_to_string(copy.path()).unwrap(), content);
        assert!(next_notice(&told).is_none());
        assert_eq!(fs::read_to_string(&lost).unwrap(), AFTER);
        forget(&lost);
    }

    #[test]
    fn it_does_not_replace_what_somebody_else_wrote() {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session, Some(FILE));
        let (copy, told) = open(session, Some(FILE), OTHER);
        assert_eq!(fs::read_to_string(copy.path()).unwrap(), OTHER);
        let notice = next_notice(&told).unwrap();
        assert!(notice.contains(lost.to_str().unwrap()), "{notice}");
        forget(&lost);
    }

    /// The process may end while the text is on its way to the worker.
    #[test]
    fn what_nobody_saved_is_known_when_the_process_ends() {
        let (copy, _told) = open(MakimaId::generate(), None, BEFORE);
        let path = copy.path().to_owned();
        let is_told = || {
            let shown = path.to_str().unwrap();
            unsaved_edits().iter().any(|told| told.contains(shown))
        };
        assert!(!is_told());
        fs::write(&path, AFTER).unwrap();
        assert!(is_told());
        copy.saved();
        assert!(!is_told());
        drop(copy);

        let lost = edit_in_vain(MakimaId::generate(), None);
        let told = unsaved_edits();
        assert!(
            told.iter()
                .any(|told| told.contains(lost.to_str().unwrap()))
        );
        forget(&lost);
    }

    /// Only the answer got lost.
    #[test]
    fn what_was_saved_after_all_is_no_question() {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session, Some(FILE));
        let (copy, told) = open(session, Some(FILE), AFTER);
        assert!(copy.changed().is_none() && !lost.exists());
        assert!(next_notice(&told).is_none());
    }
}
