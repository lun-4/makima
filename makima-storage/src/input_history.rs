//! Submitted prompts, newest last. Each entry is stored once its save runs, so
//! two makimas sharing a state dir keep each other's entries.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use tracing::warn;

use crate::StateDir;

pub(crate) const HISTORY_FILE: &str = "input_history.json";
pub const MAX_ENTRIES: usize = 100;

#[derive(Debug)]
pub struct InputHistory {
    entries: VecDeque<String>,
    max_entries: usize,
    /// Where pushes are stored; `None` keeps the history in memory only.
    sink: Option<Arc<HistorySink>>,
}

#[derive(Debug)]
struct HistorySink {
    dir: StateDir,
    max_entries: usize,
    pending: Mutex<VecDeque<String>>,
    writing: Mutex<()>,
}

/// Entries pushed but not stored yet. Saves run one at a time and store
/// every pending entry oldest first, so the order survives racing saves.
#[must_use = "a pushed entry is stored only once its save runs"]
pub struct PendingSave(Arc<HistorySink>);

impl PendingSave {
    /// Blocking: stores every entry pushed so far.
    pub fn save(self) {
        let sink = &self.0;
        let _writing = sink.writing.lock_unpoisoned();
        loop {
            let next = sink.pending.lock_unpoisoned().pop_front();
            let Some(entry) = next else {
                return;
            };
            if let Err(error) = sink
                .dir
                .store()
                .and_then(|store| store.push_input_history(&entry, sink.max_entries))
            {
                warn!(%error, "input history entry not saved");
            }
        }
    }
}

impl Default for InputHistory {
    fn default() -> Self {
        Self {
            entries: VecDeque::new(),
            max_entries: MAX_ENTRIES,
            sink: None,
        }
    }
}

impl InputHistory {
    /// The newest `max_entries` stored in `dir`, which later pushes are
    /// stored in too.
    pub fn load(dir: &StateDir, max_entries: usize) -> Self {
        let entries = dir
            .store()
            .and_then(|store| store.input_history(max_entries))
            .unwrap_or_else(|error| {
                warn!(%error, "input history unreadable, starting empty");
                Vec::new()
            });
        Self {
            entries: entries.into(),
            max_entries,
            sink: Some(Arc::new(HistorySink {
                dir: dir.clone(),
                max_entries,
                pending: Mutex::default(),
                writing: Mutex::default(),
            })),
        }
    }

    /// Adds the entry in memory now. A loaded history hands back the save
    /// that stores it, which blocks on the store and so belongs off the UI
    /// thread.
    pub fn push(&mut self, entry: String) -> Option<PendingSave> {
        let trimmed = entry.trim();
        if trimmed.is_empty() || self.entries.back().is_some_and(|last| last == trimmed) {
            return None;
        }
        if self.entries.len() == self.max_entries {
            self.entries.pop_front();
        }
        self.entries.push_back(trimmed.to_owned());
        let sink = self.sink.as_ref()?;
        sink.pending.lock_unpoisoned().push_back(trimmed.to_owned());
        Some(PendingSave(Arc::clone(sink)))
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, index: usize) -> Option<&str> {
        self.entries.get(index).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OVERFLOW: usize = 50;

    fn tmp_dir() -> (tempfile::TempDir, StateDir) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        (tmp, dir)
    }

    fn push_saved(history: &mut InputHistory, entry: &str) {
        if let Some(save) = history.push(entry.into()) {
            save.save();
        }
    }

    fn entries(history: &InputHistory) -> Vec<&str> {
        (0..history.len()).filter_map(|i| history.get(i)).collect()
    }

    #[test]
    fn roundtrip() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        push_saved(&mut history, "a");
        push_saved(&mut history, "b");
        push_saved(&mut history, "c");
        let loaded = InputHistory::load(&dir, MAX_ENTRIES);
        assert_eq!(entries(&loaded), ["a", "b", "c"]);
    }

    #[test]
    fn truncates_to_max_entries() {
        let mut history = InputHistory::default();
        for i in 0..MAX_ENTRIES + OVERFLOW {
            push_saved(&mut history, &format!("entry{i}"));
        }
        assert_eq!(history.len(), MAX_ENTRIES);
        assert_eq!(history.get(0), Some("entry50"));
        assert_eq!(history.get(MAX_ENTRIES - 1), Some("entry149"));
    }

    #[test]
    fn input_history_trimmed_in_the_store() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        for i in 0..MAX_ENTRIES + OVERFLOW {
            push_saved(&mut history, &format!("entry{i}"));
        }
        let loaded = InputHistory::load(&dir, MAX_ENTRIES + OVERFLOW);
        assert_eq!(loaded.len(), MAX_ENTRIES);
        assert_eq!(loaded.get(0), Some("entry50"));
    }

    #[test]
    fn rejects_consecutive_duplicates() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        for entry in ["a", "a", "b", "b", "a"] {
            push_saved(&mut history, entry);
        }
        assert_eq!(entries(&history), ["a", "b", "a"]);
        assert_eq!(
            entries(&InputHistory::load(&dir, MAX_ENTRIES)),
            ["a", "b", "a"]
        );
    }

    #[test]
    fn push_trims_and_rejects_blank() {
        let mut history = InputHistory::default();
        push_saved(&mut history, "");
        push_saved(&mut history, "   ");
        push_saved(&mut history, "\n");
        assert!(history.is_empty());

        push_saved(&mut history, "  hello  ");
        assert_eq!(history.get(0), Some("hello"));
    }

    #[test]
    fn saves_store_entries_in_push_order_whichever_runs_first() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        let first = history.push("a".into()).unwrap();
        let second = history.push("b".into()).unwrap();
        second.save();
        first.save();
        assert_eq!(entries(&InputHistory::load(&dir, MAX_ENTRIES)), ["a", "b"]);
    }

    #[test]
    fn missing_history_loads_empty() {
        let (_tmp, dir) = tmp_dir();
        assert!(InputHistory::load(&dir, MAX_ENTRIES).is_empty());
    }

    #[test]
    fn two_histories_keep_each_others_entries() {
        let (_tmp, dir) = tmp_dir();
        let mut first = InputHistory::load(&dir, MAX_ENTRIES);
        let mut second = InputHistory::load(&dir, MAX_ENTRIES);
        push_saved(&mut first, "from first");
        push_saved(&mut second, "from second");
        assert_eq!(
            entries(&InputHistory::load(&dir, MAX_ENTRIES)),
            ["from first", "from second"]
        );
    }
}
