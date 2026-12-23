//! The copy of a worker's file that the user edits. The text in it is nobody
//! else's until the worker saved it, and the worker may be far away or gone.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::{fs, io};

use makima_domain::LockExt;
use makima_domain::id::{AgentId, MakimaId};
use makima_protocol::ui::OpenEditor;
use tempfile::TempDir;

use crate::UiAction;
use crate::api::top::NoticeLevel;

const NOT_CONFIRMED: &str = "the session worker went away before it saved it";
const OFFERED: &str = "This is what you wrote before, which was not saved yet";
const FILE_CHANGED: &str = "the file is another one by now";

/// What the user edited in vain, for when the same file is opened again. The
/// worker that asks then may be a new one.
static KEPT: Mutex<Vec<Kept>> = Mutex::new(Vec::new());

/// A file as far as a client knows it. Only a session's files are told apart.
#[derive(Clone, PartialEq)]
struct FileOf {
    session: MakimaId,
    agent: Option<AgentId>,
    name: String,
}

struct Kept {
    file: FileOf,
    original: String,
    path: PathBuf,
}

/// Goes when it is dropped, unless it has something that was not saved. Then it
/// stays, and the user learns where it is.
pub struct EditorCopy {
    path: PathBuf,
    name: String,
    file: Option<FileOf>,
    original: String,
    dir: Option<TempDir>,
    is_saved: AtomicBool,
    refusal: Mutex<Option<String>>,
    ui: flume::Sender<UiAction>,
}

impl EditorCopy {
    pub(super) fn create(editor: OpenEditor, ui: flume::Sender<UiAction>) -> io::Result<Self> {
        let OpenEditor {
            edit: _,
            session_id,
            agent,
            file_name,
            content: original,
        } = editor;
        // The name comes from the worker: it must not lead out of the copy's
        // directory.
        let name = Path::new(&file_name).file_name().map(OsStr::to_owned);
        let name = name.ok_or(io::ErrorKind::InvalidFilename)?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(name);
        let file = session_id.map(|session| FileOf {
            session,
            agent,
            name: file_name.clone(),
        });
        let copy = Self {
            path,
            name: file_name,
            file,
            original,
            dir: Some(dir),
            is_saved: AtomicBool::new(false),
            refusal: Mutex::default(),
            ui,
        };
        let kept = copy.kept_before();
        fs::write(&copy.path, kept.as_deref().unwrap_or(&copy.original))?;
        Ok(copy)
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// What the user wrote into this file before and nobody saved.
    fn kept_before(&self) -> Option<String> {
        let file = self.file.as_ref()?;
        let kept = {
            let mut all = KEPT.lock_unpoisoned();
            let at = all.iter().position(|kept| kept.file == *file)?;
            all.swap_remove(at)
        };
        let text = fs::read_to_string(&kept.path).ok()?;
        if text != self.original && kept.original != self.original {
            self.tell(
                NoticeLevel::Warn,
                not_saved(&self.name, FILE_CHANGED, &kept.path),
            );
            return None;
        }
        if let Some(dir) = kept.path.parent() {
            // It goes on in this copy.
            let _ = fs::remove_dir_all(dir);
        }
        // Else the worker had saved it, and only the answer got lost.
        let is_news = text != self.original;
        if is_news {
            self.tell(NoticeLevel::Info, OFFERED.to_owned());
        }
        is_news.then_some(text)
    }

    /// What the user made of it. Of a file that cannot be read any more nothing
    /// can be saved.
    pub(super) fn changed(&self) -> Option<String> {
        let text = fs::read_to_string(&self.path);
        text.ok().filter(|text| *text != self.original)
    }

    pub(super) fn saved(&self) {
        self.is_saved.store(true, Ordering::Release);
    }

    pub(super) fn refused(&self, reason: String) {
        *self.refusal.lock_unpoisoned() = Some(reason);
    }

    fn tell(&self, level: NoticeLevel, text: String) {
        let _ = self.ui.send(UiAction::Notice { text, level });
    }
}

fn not_saved(name: &str, reason: &str, path: &Path) -> String {
    format!(
        "{name} was not saved: {reason}. Your text is in {}",
        path.display()
    )
}

impl Drop for EditorCopy {
    fn drop(&mut self) {
        if self.is_saved.load(Ordering::Acquire) {
            return;
        }
        let reason = match fs::read_to_string(&self.path) {
            Ok(text) if text == self.original => return,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return,
            Ok(_) => None,
            Err(error) => Some(error.to_string()),
        };
        let Some(dir) = self.dir.take() else {
            return;
        };
        let _ = dir.keep();
        let refusal = self
            .refusal
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let reason = reason.or_else(|| refusal.take());
        let reason = reason.unwrap_or_else(|| NOT_CONFIRMED.to_owned());
        let text = not_saved(&self.name, &reason, &self.path);
        tracing::warn!(path = %self.path.display(), reason, "an edit was not saved");
        self.tell(NoticeLevel::Error, text);
        if let Some(file) = self.file.take() {
            KEPT.lock_unpoisoned().push(Kept {
                file,
                original: std::mem::take(&mut self.original),
                path: self.path.clone(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "plan.md";
    const BEFORE: &str = "before";
    const AFTER: &str = "after";
    const OTHER: &str = "what somebody else wrote";

    /// Opens the file of a session, and edits it.
    fn open(session: MakimaId, content: &str) -> (EditorCopy, flume::Receiver<UiAction>) {
        let (ui, told) = flume::unbounded();
        let editor = OpenEditor {
            edit: MakimaId::generate(),
            session_id: Some(session),
            agent: None,
            file_name: FILE.to_owned(),
            content: content.to_owned(),
        };
        (EditorCopy::create(editor, ui).unwrap(), told)
    }

    /// Where the text is that the user wrote for nothing.
    fn edit_in_vain(session: MakimaId) -> PathBuf {
        let (copy, told) = open(session, BEFORE);
        let path = copy.path().to_owned();
        fs::write(&path, AFTER).unwrap();
        copy.refused(FILE_CHANGED.to_owned());
        drop(copy);
        let notice = next_notice(&told).unwrap();
        assert!(notice.contains(FILE_CHANGED) && notice.contains(path.to_str().unwrap()));
        assert_eq!(fs::read_to_string(&path).unwrap(), AFTER);
        path
    }

    fn next_notice(told: &flume::Receiver<UiAction>) -> Option<String> {
        match told.try_recv() {
            Ok(UiAction::Notice { text, .. }) => Some(text),
            _ => None,
        }
    }

    #[test]
    fn what_was_not_saved_is_there_when_the_file_is_opened_again() {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session);
        let (copy, told) = open(session, BEFORE);
        assert!(!lost.exists());
        assert_eq!(copy.changed().as_deref(), Some(AFTER));
        assert_eq!(next_notice(&told).as_deref(), Some(OFFERED));
        copy.saved();
        let path = copy.path().to_owned();
        drop(copy);
        assert!(!path.exists());
        assert!(open(session, BEFORE).0.changed().is_none());
    }

    #[test]
    fn it_does_not_replace_what_somebody_else_wrote() {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session);
        let (copy, told) = open(session, OTHER);
        assert_eq!(fs::read_to_string(copy.path()).unwrap(), OTHER);
        let notice = next_notice(&told).unwrap();
        assert!(notice.contains(lost.to_str().unwrap()), "{notice}");
        fs::remove_dir_all(lost.parent().unwrap()).unwrap();
    }

    /// Only the answer got lost.
    #[test]
    fn what_was_saved_after_all_is_no_question() {
        let session = MakimaId::generate();
        let lost = edit_in_vain(session);
        let (copy, told) = open(session, AFTER);
        assert!(copy.changed().is_none() && !lost.exists());
        assert!(next_notice(&told).is_none());
    }
}
