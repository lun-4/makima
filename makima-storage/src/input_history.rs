//! Submitted prompts, newest last. Each entry is stored on its own, so two
//! makimas sharing a state dir keep each other's entries.

use std::collections::VecDeque;

use tracing::warn;

use crate::{StateDir, StorageError};

pub(crate) const HISTORY_FILE: &str = "input_history.json";
pub const MAX_ENTRIES: usize = 100;

/// The newest `max_entries` stored in `dir`, oldest first. Blocking.
pub fn read(dir: &StateDir, max_entries: usize) -> Vec<String> {
    dir.store()
        .and_then(|store| store.input_history(max_entries))
        .unwrap_or_else(|error| {
            warn!(%error, "input history unreadable, starting empty");
            Vec::new()
        })
}

/// Stores `entry` as the newest one and keeps `max_entries`. Blocking.
pub fn store(dir: &StateDir, entry: &str, max_entries: usize) -> Result<(), StorageError> {
    Ok(dir.store()?.push_input_history(entry, max_entries)?)
}

/// The entries in memory, which whoever pushes one also has to store.
#[derive(Debug)]
pub struct InputHistory {
    entries: VecDeque<String>,
    max_entries: usize,
}

impl Default for InputHistory {
    fn default() -> Self {
        Self::new(Vec::new(), MAX_ENTRIES)
    }
}

impl InputHistory {
    pub fn new(entries: Vec<String>, max_entries: usize) -> Self {
        Self {
            entries: entries.into(),
            max_entries,
        }
    }

    pub fn max_entries(&self) -> usize {
        self.max_entries
    }

    /// Adds the entry and hands back what is to be stored, `None` when it is
    /// blank or repeats the last one.
    pub fn push(&mut self, entry: String) -> Option<String> {
        let trimmed = entry.trim();
        if trimmed.is_empty() || self.entries.back().is_some_and(|last| last == trimmed) {
            return None;
        }
        if self.entries.len() == self.max_entries {
            self.entries.pop_front();
        }
        self.entries.push_back(trimmed.to_owned());
        Some(trimmed.to_owned())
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

    fn load(dir: &StateDir, max_entries: usize) -> InputHistory {
        InputHistory::new(read(dir, max_entries), max_entries)
    }

    fn push_saved(dir: &StateDir, history: &mut InputHistory, entry: &str) {
        if let Some(entry) = history.push(entry.into()) {
            store(dir, &entry, history.max_entries()).unwrap();
        }
    }

    fn entries(history: &InputHistory) -> Vec<&str> {
        (0..history.len()).filter_map(|i| history.get(i)).collect()
    }

    #[test]
    fn roundtrip() {
        let (_tmp, dir) = tmp_dir();
        let mut history = load(&dir, MAX_ENTRIES);
        push_saved(&dir, &mut history, "a");
        push_saved(&dir, &mut history, "b");
        push_saved(&dir, &mut history, "c");
        let loaded = load(&dir, MAX_ENTRIES);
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
        let mut history = load(&dir, MAX_ENTRIES);
        for i in 0..MAX_ENTRIES + OVERFLOW {
            push_saved(&dir, &mut history, &format!("entry{i}"));
        }
        let loaded = load(&dir, MAX_ENTRIES + OVERFLOW);
        assert_eq!(loaded.len(), MAX_ENTRIES);
        assert_eq!(loaded.get(0), Some("entry50"));
    }

    #[test]
    fn rejects_consecutive_duplicates() {
        let (_tmp, dir) = tmp_dir();
        let mut history = load(&dir, MAX_ENTRIES);
        for entry in ["a", "a", "b", "b", "a"] {
            push_saved(&dir, &mut history, entry);
        }
        assert_eq!(entries(&history), ["a", "b", "a"]);
        assert_eq!(entries(&load(&dir, MAX_ENTRIES)), ["a", "b", "a"]);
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
    fn repeated_entry_is_stored_once_whoever_sends_it() {
        let (_tmp, dir) = tmp_dir();
        for entry in ["a", "a", "b"] {
            store(&dir, entry, MAX_ENTRIES).unwrap();
        }
        assert_eq!(read(&dir, MAX_ENTRIES), ["a", "b"]);
    }

    #[test]
    fn missing_history_loads_empty() {
        let (_tmp, dir) = tmp_dir();
        assert!(load(&dir, MAX_ENTRIES).is_empty());
    }

    #[test]
    fn two_histories_keep_each_others_entries() {
        let (_tmp, dir) = tmp_dir();
        let mut first = load(&dir, MAX_ENTRIES);
        let mut second = load(&dir, MAX_ENTRIES);
        push_saved(&dir, &mut first, "from first");
        push_saved(&dir, &mut second, "from second");
        assert_eq!(
            entries(&load(&dir, MAX_ENTRIES)),
            ["from first", "from second"]
        );
    }
}
