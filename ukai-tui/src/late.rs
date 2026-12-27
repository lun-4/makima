//! Copies of files that the user had in an editor. A text that nobody confirmed
//! to be in its file stays in its copy. If the editor returned at once, as `code`
//! does, what is written there later still goes into the file.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime};

use tempfile::TempPath;

/// A look costs one `stat` for each copy.
const LOOKS_EVERY: Duration = Duration::from_secs(2);
/// The editor may still be writing what is newer.
const SETTLES_IN: Duration = Duration::from_millis(200);
/// As many as the core knows.
const MOST: usize = 32;

pub(super) struct ReturnedCopy {
    pub(super) name: String,
    pub(super) path: TempPath,
    /// What the core or the user has of it already.
    pub(super) known: String,
    /// The user wrote something.
    pub(super) is_changed: bool,
    /// Nobody can have looked at it.
    pub(super) at_once: bool,
}

impl ReturnedCopy {
    pub(super) fn may_change(&self) -> String {
        format!(
            "{} did not change so far. If your editor goes on in a window of its own, what you save there still goes into the file while the thread is on screen.",
            self.name
        )
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Standing {
    /// It has nothing that the file has not.
    Same,
    /// The core has its text, which nobody confirmed to be in the file.
    Written,
    /// The same, and the core said that it saves it.
    Saving,
    /// The machine did not take it.
    Refused,
    /// It changed when its thread was not there to take that.
    Late,
}

struct Watched {
    thread: String,
    /// Of the core.
    editor: u64,
    copy: ReturnedCopy,
    seen: Option<SystemTime>,
    /// The core does not know the editor any more.
    is_orphan: bool,
    standing: Standing,
}

impl Watched {
    fn news(&mut self) -> Option<String> {
        let modified = fs::metadata(&self.copy.path).ok()?.modified().ok()?;
        let age = SystemTime::now().duration_since(modified).ok()?;
        if age < SETTLES_IN || self.seen.replace(modified) == Some(modified) {
            return None;
        }
        self.changed()
    }

    fn changed(&mut self) -> Option<String> {
        let ReturnedCopy { path, known, .. } = &mut self.copy;
        let text = fs::read_to_string(path).ok()?;
        (text != *known).then(|| {
            known.clone_from(&text);
            text
        })
    }

    /// While its text is on its way, the core would not take another one.
    fn is_on_its_way(&self) -> bool {
        matches!(self.standing, Standing::Written | Standing::Saving)
    }

    fn not_saved(&self) -> String {
        let why = match self.standing {
            Standing::Written | Standing::Saving => "may not be saved, since nobody confirmed it",
            Standing::Refused => "was not saved",
            Standing::Same | Standing::Late => "was not saved: its thread is not open any more",
        };
        format!(
            "{} {why}. Your text is in {}",
            self.copy.name,
            self.copy.path.display()
        )
    }
}

pub(super) enum LateNews {
    /// For this editor of the thread on screen.
    Save {
        editor: u64,
        text: String,
    },
    Unsaved(String),
}

#[derive(Default)]
pub(super) struct LateCopies {
    copies: Vec<Watched>,
    looked: Option<Instant>,
}

impl LateCopies {
    pub(super) fn watch(&mut self, thread: String, editor: u64, copy: ReturnedCopy) {
        if self.copies.len() == MOST
            && let Some(at) = self
                .copies
                .iter()
                .position(|it| it.standing == Standing::Same)
        {
            self.copies.remove(at);
        }
        let standing = match copy.is_changed {
            true => Standing::Written,
            false => Standing::Same,
        };
        self.copies.push(Watched {
            thread,
            editor,
            copy,
            seen: None,
            is_orphan: false,
            standing,
        });
    }

    fn of(&mut self, thread: &str, editor: u64) -> Option<&mut Watched> {
        let mut copies = self.copies.iter_mut();
        copies.find(|it| !it.is_orphan && it.thread == thread && it.editor == editor)
    }

    pub(super) fn saving(&mut self, thread: &str, editor: u64) {
        if let Some(copy) = self.of(thread, editor) {
            copy.standing = Standing::Saving;
        }
    }

    /// The core is done with the editor, and has the text in the file if it was saving it.
    pub(super) fn over(&mut self, thread: &str, editor: u64) {
        let copy = self.of(thread, editor);
        let Some(copy) = copy.filter(|it| it.standing == Standing::Saving) else {
            return;
        };
        copy.standing = Standing::Same;
        if !copy.copy.at_once {
            self.copies
                .retain(|it| it.is_orphan || it.thread != thread || it.editor != editor);
        }
    }

    /// Where its text stays.
    pub(super) fn refused(&mut self, thread: &str, editor: u64) -> Option<&Path> {
        let copy = self.of(thread, editor)?;
        copy.standing = Standing::Refused;
        Some(&copy.copy.path)
    }

    /// A thread that is opened anew has editors of its own.
    pub(super) fn opened(&mut self, thread: &str) {
        let of_thread = |copy: &&mut Watched| copy.thread == thread;
        for copy in self.copies.iter_mut().filter(of_thread) {
            copy.is_orphan = true;
        }
    }

    pub(super) fn look(&mut self, on_screen: Option<&str>) -> Vec<LateNews> {
        let is_early = self.looked.is_some_and(|at| at.elapsed() < LOOKS_EVERY);
        if self.copies.is_empty() || is_early {
            return Vec::new();
        }
        self.looked = Some(Instant::now());
        self.look_now(on_screen)
    }

    fn look_now(&mut self, on_screen: Option<&str>) -> Vec<LateNews> {
        let copies = self.copies.iter_mut().filter(|copy| !copy.is_on_its_way());
        let news = copies.filter_map(|copy| {
            let text = copy.news()?;
            let is_gone = copy.is_orphan || on_screen != Some(&copy.thread);
            if copy.standing == Standing::Same && is_gone {
                copy.standing = Standing::Late;
            }
            Some(match copy.standing {
                Standing::Same => LateNews::Save {
                    editor: copy.editor,
                    text,
                },
                _ => LateNews::Unsaved(copy.not_saved()),
            })
        });
        news.collect()
    }

    /// For the end of the program. What nobody saved stays, and is named.
    pub(super) fn end(self) -> Vec<String> {
        let mut unsaved = Vec::new();
        for mut copy in self.copies {
            let has_news = copy.changed().is_some();
            if has_news || copy.standing != Standing::Same {
                let notice = copy.not_saved();
                // A terminal that was closed shows nothing.
                tracing::warn!("{notice}");
                unsaved.push(notice);
                if let Err(error) = copy.copy.path.keep() {
                    tracing::error!(%error, "an edit was not kept");
                }
            }
        }
        unsaved
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::Write;
    use std::path::PathBuf;

    use test_case::test_case;

    use super::*;

    const THREAD: &str = "one";
    const EDITOR: u64 = 7;

    fn write(path: &PathBuf, text: &str) {
        let mut file = File::create(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
        let before = SystemTime::now() - SETTLES_IN * 2;
        file.set_modified(before).unwrap();
    }

    fn watching() -> (LateCopies, PathBuf) {
        let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
        let known = path.to_path_buf();
        write(&known, "before");
        let mut copies = LateCopies::default();
        let copy = ReturnedCopy {
            name: "plan.md".to_owned(),
            path,
            known: "before".to_owned(),
            is_changed: false,
            at_once: false,
        };
        copies.watch(THREAD.to_owned(), EDITOR, copy);
        assert!(copies.look_now(Some(THREAD)).is_empty());
        (copies, known)
    }

    #[test]
    fn what_comes_late_goes_to_the_thread_on_screen() {
        let (mut copies, path) = watching();
        write(&path, "after");
        let news = copies.look_now(Some(THREAD));
        assert!(matches!(&news[..], [LateNews::Save { editor: EDITOR, text }] if text == "after"));
        assert!(copies.look_now(Some(THREAD)).is_empty());
        assert!(copies.end().is_empty() && !path.exists());
    }

    #[test_case(None, false ; "that_was_left")]
    #[test_case(Some(THREAD), true ; "that_was_opened_anew")]
    fn what_comes_after_its_thread_stays_and_is_named(on_screen: Option<&str>, anew: bool) {
        let (mut copies, path) = watching();
        if anew {
            copies.opened(THREAD);
        }
        write(&path, "after");
        let news = copies.look_now(on_screen);
        let named = path.to_str().unwrap();
        assert!(matches!(&news[..], [LateNews::Unsaved(text)] if text.contains(named)));
        assert!(copies.end()[0].contains(named));
        assert_eq!(fs::read_to_string(&path).unwrap(), "after");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn what_came_right_before_the_end_is_named() {
        let (copies, path) = watching();
        fs::write(&path, "after").unwrap();
        assert!(copies.end()[0].contains(path.to_str().unwrap()));
        fs::remove_file(path).unwrap();
    }
}
