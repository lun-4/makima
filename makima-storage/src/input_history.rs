//! Submitted prompts, newest last. Each entry is stored on its own, so two
//! makimas sharing a state dir keep each other's entries.

use std::collections::VecDeque;
use std::ptr;
use std::sync::{Arc, OnceLock};

use tracing::warn;

use crate::store::HistoryEntry;
use crate::{StateDir, StorageError};

pub(crate) const HISTORY_FILE: &str = "input_history.json";
pub const MAX_ENTRIES: usize = 100;
/// Reads all that the store keeps, which the last push limited.
pub const EVERY_ENTRY: usize = u32::MAX as usize;

/// The newest `max_entries` stored in `dir`, oldest first. Blocking.
pub fn read(dir: &StateDir, max_entries: usize) -> Vec<HistoryEntry> {
    dir.store()
        .and_then(|store| store.input_history(max_entries))
        .unwrap_or_else(|error| {
            warn!(%error, "input history unreadable, starting empty");
            Vec::new()
        })
}

/// Stores `entry` as the newest one and keeps `max_entries`. Answers its id. Blocking.
pub fn store(dir: &StateDir, entry: &str, max_entries: usize) -> Result<u64, StorageError> {
    Ok(dir.store()?.push_input_history(entry, max_entries)?)
}

/// Deletes the entry `id`, and answers whether there was one. Blocking.
pub fn remove(dir: &StateDir, id: u64) -> Result<bool, StorageError> {
    Ok(dir.store()?.remove_input_history(id)?)
}

/// The entries in memory, which whoever pushes one also has to store.
#[derive(Debug)]
pub struct InputHistory {
    entries: VecDeque<Arc<Prompt>>,
    max_entries: usize,
}

/// A prompt of the history. `id` is the store's, once it is known.
#[derive(Debug)]
pub struct Prompt {
    text: String,
    id: OnceLock<u64>,
}

impl Prompt {
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The store keeps it as `id`.
    pub fn stored_as(&self, id: u64) {
        let _ = self.id.set(id);
    }
}

impl From<HistoryEntry> for Prompt {
    fn from(entry: HistoryEntry) -> Self {
        Self {
            text: entry.text,
            id: entry.id.into(),
        }
    }
}

impl Default for InputHistory {
    fn default() -> Self {
        Self::new(Vec::new(), MAX_ENTRIES)
    }
}

impl InputHistory {
    pub fn new(entries: Vec<HistoryEntry>, max_entries: usize) -> Self {
        Self {
            entries: entries
                .into_iter()
                .map(Prompt::from)
                .map(Arc::new)
                .collect(),
            max_entries,
        }
    }

    pub fn max_entries(&self) -> usize {
        self.max_entries
    }

    /// Adds the entry and hands back what is to be stored, `None` when it is
    /// blank or repeats the last one.
    pub fn push(&mut self, entry: String) -> Option<Arc<Prompt>> {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return None;
        }
        self.push_prompt(Arc::new(Prompt {
            text: trimmed.to_owned(),
            id: OnceLock::new(),
        }))
    }

    /// Puts what was pushed to `early` while this history loaded behind the
    /// loaded entries. It is stored, or on its way there, already.
    pub fn append(&mut self, early: Self) {
        for prompt in early.entries {
            self.push_prompt(prompt);
        }
    }

    fn push_prompt(&mut self, prompt: Arc<Prompt>) -> Option<Arc<Prompt>> {
        if self
            .entries
            .back()
            .is_some_and(|last| last.text == prompt.text)
        {
            return None;
        }
        self.entries.push_back(Arc::clone(&prompt));
        let excess = self.entries.len().saturating_sub(self.max_entries);
        self.entries.drain(..excess);
        Some(prompt)
    }

    /// Takes over `stored`, a newer reading of the store. Entries that reached
    /// the store after it, or have yet to, stay behind it.
    pub fn refresh(&mut self, stored: &[HistoryEntry]) {
        let newest = stored.last().map(|entry| entry.id);
        self.entries
            .retain(|prompt| prompt.id.get().is_none_or(|id| Some(*id) > newest));
        for entry in stored.iter().rev() {
            self.entries.push_front(Arc::new(entry.clone().into()));
        }
    }

    /// Drops the entry the store knows as `id`. It can be here twice: the
    /// store keeps one of two equal prompts when the one sent between them was
    /// not saved.
    pub fn remove(&mut self, id: u64) {
        self.entries.retain(|prompt| prompt.id.get() != Some(&id));
    }

    pub fn by_id(&self, id: u64) -> Option<Arc<Prompt>> {
        let mut entries = self.entries.iter();
        entries.find(|prompt| prompt.id.get() == Some(&id)).cloned()
    }

    /// The entry sent before `prompt`, or the newest one without a `prompt`.
    pub fn older(&self, prompt: Option<&Prompt>) -> Option<Arc<Prompt>> {
        let index = prompt.map_or(self.entries.len(), |prompt| {
            self.locate(prompt).unwrap_or_else(|gap| gap)
        });
        self.entries.get(index.checked_sub(1)?).cloned()
    }

    /// The entry sent after `prompt`.
    pub fn newer(&self, prompt: &Prompt) -> Option<Arc<Prompt>> {
        let index = self.locate(prompt).map_or_else(|gap| gap, |at| at + 1);
        self.entries.get(index).cloned()
    }

    /// The index of `prompt`, or as the error the index of the entry that
    /// follows it when it is no longer here. A refresh makes new entries of
    /// the same prompts, so those are found by id.
    fn locate(&self, prompt: &Prompt) -> Result<usize, usize> {
        let last = |matches: &dyn Fn(&Arc<Prompt>) -> bool| self.entries.iter().rposition(matches);
        if let Some(index) = last(&|entry| ptr::eq(&**entry, prompt)) {
            return Ok(index);
        }
        let Some(id) = prompt.id.get() else {
            return Err(self.entries.len());
        };
        last(&|entry| entry.id.get() == Some(id)).ok_or_else(|| {
            last(&|entry| entry.id.get().is_some_and(|other| other < id))
                .map_or(0, |older| older + 1)
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, index: usize) -> Option<&str> {
        self.entries.get(index).map(|prompt| prompt.text())
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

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
        if let Some(prompt) = history.push(entry.into()) {
            save(dir, &prompt, history.max_entries());
        }
    }

    fn save(dir: &StateDir, prompt: &Prompt, max_entries: usize) {
        prompt.stored_as(store(dir, prompt.text(), max_entries).unwrap());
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
        assert_eq!(entries(&load(&dir, MAX_ENTRIES)), ["a", "b"]);
    }

    #[test]
    fn missing_history_loads_empty() {
        let (_tmp, dir) = tmp_dir();
        assert!(load(&dir, MAX_ENTRIES).is_empty());
    }

    fn stored(dir: &StateDir) -> Vec<HistoryEntry> {
        dir.store().unwrap().input_history(MAX_ENTRIES).unwrap()
    }

    #[test]
    fn refresh_takes_the_entries_of_others_and_keeps_its_own_newer_ones() {
        let (_tmp, dir) = tmp_dir();
        let mut history = load(&dir, MAX_ENTRIES);
        let mut other = load(&dir, MAX_ENTRIES);
        push_saved(&dir, &mut history, "a");
        push_saved(&dir, &mut other, "from other");
        push_saved(&dir, &mut history, "b");
        let reading = stored(&dir);
        push_saved(&dir, &mut history, "saved after the reading");
        let unsaved = history.push("still unsaved".into()).unwrap();

        history.refresh(&reading);

        let expected = [
            "a",
            "from other",
            "b",
            "saved after the reading",
            "still unsaved",
        ];
        assert_eq!(entries(&history), expected);
        save(&dir, &unsaved, MAX_ENTRIES);
        history.refresh(&stored(&dir));
        assert_eq!(entries(&history), expected);
    }

    #[test]
    fn refresh_drops_an_entry_deleted_elsewhere() {
        let (_tmp, dir) = tmp_dir();
        let mut history = load(&dir, MAX_ENTRIES);
        for entry in ["a", "deleted", "b"] {
            push_saved(&dir, &mut history, entry);
        }
        let deleted = stored(&dir)[1].id;
        assert!(remove(&dir, deleted).unwrap());

        history.refresh(&stored(&dir));

        assert_eq!(entries(&history), ["a", "b"]);
    }

    #[test_case(0, &["b", "c"] ; "loaded")]
    #[test_case(2, &["a", "b"] ; "pushed_here")]
    fn remove_finds_an_entry_by_its_stored_id(index: usize, left: &[&str]) {
        let (_tmp, dir) = tmp_dir();
        let mut earlier = load(&dir, MAX_ENTRIES);
        push_saved(&dir, &mut earlier, "a");
        push_saved(&dir, &mut earlier, "b");
        let mut history = load(&dir, MAX_ENTRIES);
        push_saved(&dir, &mut history, "c");

        history.remove(stored(&dir)[index].id);

        assert_eq!(entries(&history), left);
    }

    /// The newer neighbour of "deleted" is unsaved, so it has no id to compare.
    #[test_case(|_, _, _| () ; "still_here")]
    #[test_case(|_, history, id| history.remove(id) ; "deleted")]
    #[test_case(|dir, history, id| {
        remove(dir, id).unwrap();
        history.refresh(&stored(dir));
    } ; "deleted_elsewhere")]
    #[test_case(|dir, history, _| history.refresh(&stored(dir)) ; "refreshed")]
    fn a_prompt_keeps_its_neighbours(change: fn(&StateDir, &mut InputHistory, u64)) {
        let (_tmp, dir) = tmp_dir();
        let mut history = load(&dir, MAX_ENTRIES);
        push_saved(&dir, &mut history, "older");
        push_saved(&dir, &mut history, "deleted");
        let shown = history.older(None).unwrap();
        let _unsaved = history.push("newer".into()).unwrap();

        change(&dir, &mut history, *shown.id.get().unwrap());

        let text = |prompt: Option<Arc<Prompt>>| prompt.map(|prompt| prompt.text.clone());
        assert_eq!(text(history.older(Some(&shown))).as_deref(), Some("older"));
        assert_eq!(text(history.newer(&shown)).as_deref(), Some("newer"));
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
