//! Submitted prompts, newest last. Each entry is stored as it is pushed, so
//! two makimas sharing a state dir keep each other's entries.

use std::collections::VecDeque;

use tracing::warn;

use crate::StateDir;

pub(crate) const HISTORY_FILE: &str = "input_history.json";
pub const MAX_ENTRIES: usize = 100;

#[derive(Debug)]
pub struct InputHistory {
    entries: VecDeque<String>,
    max_entries: usize,
    /// Where pushes are stored; `None` keeps the history in memory only.
    dir: Option<StateDir>,
}

impl Default for InputHistory {
    fn default() -> Self {
        Self {
            entries: VecDeque::new(),
            max_entries: MAX_ENTRIES,
            dir: None,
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
            dir: Some(dir.clone()),
        }
    }

    /// Blocking: a loaded history stores the entry before it returns.
    pub fn push(&mut self, entry: String) {
        let trimmed = entry.trim();
        if trimmed.is_empty() || self.entries.back().is_some_and(|last| last == trimmed) {
            return;
        }
        if let Some(dir) = &self.dir
            && let Err(error) = dir
                .store()
                .and_then(|store| store.push_input_history(trimmed, self.max_entries))
        {
            warn!(%error, "input history entry not saved");
        }
        if self.entries.len() == self.max_entries {
            self.entries.pop_front();
        }
        self.entries.push_back(trimmed.to_owned());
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

    fn entries(history: &InputHistory) -> Vec<&str> {
        (0..history.len()).filter_map(|i| history.get(i)).collect()
    }

    #[test]
    fn roundtrip() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        history.push("a".into());
        history.push("b".into());
        history.push("c".into());
        let loaded = InputHistory::load(&dir, MAX_ENTRIES);
        assert_eq!(entries(&loaded), ["a", "b", "c"]);
    }

    #[test]
    fn truncates_to_max_entries() {
        let mut history = InputHistory::default();
        for i in 0..MAX_ENTRIES + OVERFLOW {
            history.push(format!("entry{i}"));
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
            history.push(format!("entry{i}"));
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
            history.push(entry.into());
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
        history.push("".into());
        history.push("   ".into());
        history.push("\n".into());
        assert!(history.is_empty());

        history.push("  hello  ".into());
        assert_eq!(history.get(0), Some("hello"));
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
        first.push("from first".into());
        second.push("from second".into());
        assert_eq!(
            entries(&InputHistory::load(&dir, MAX_ENTRIES)),
            ["from first", "from second"]
        );
    }
}
