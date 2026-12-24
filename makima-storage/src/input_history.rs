//! Submitted prompts, newest last. Each entry is stored once its save runs, so
//! two makimas sharing a state dir keep each other's entries.

use std::collections::VecDeque;
use std::ptr;
use std::sync::{Arc, Mutex, OnceLock};

use makima_domain::LockExt;
use tracing::warn;

use crate::StateDir;
use crate::store::HistoryEntry;

pub(crate) const HISTORY_FILE: &str = "input_history.json";
pub const MAX_ENTRIES: usize = 100;

#[derive(Debug)]
pub struct InputHistory {
    entries: VecDeque<Arc<Prompt>>,
    max_entries: usize,
    /// Where pushes are stored; `None` keeps the history in memory only.
    sink: Option<Arc<HistorySink>>,
}

/// A prompt of the history. `id` is the store's, set once the save ran.
#[derive(Debug)]
pub struct Prompt {
    text: String,
    id: OnceLock<u64>,
}

impl Prompt {
    pub fn text(&self) -> &str {
        &self.text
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

#[derive(Debug)]
struct HistorySink {
    dir: StateDir,
    max_entries: usize,
    pending: Mutex<VecDeque<Arc<Prompt>>>,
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
            let Some(prompt) = next else {
                return;
            };
            match sink
                .dir
                .store()
                .and_then(|store| store.push_input_history(&prompt.text, sink.max_entries))
            {
                Ok(id) => _ = prompt.id.set(id),
                Err(error) => warn!(%error, "input history entry not saved"),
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
            entries: entries
                .into_iter()
                .map(Prompt::from)
                .map(Arc::new)
                .collect(),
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
        if trimmed.is_empty() {
            return None;
        }
        self.push_prompt(Arc::new(Prompt {
            text: trimmed.to_owned(),
            id: OnceLock::new(),
        }))
    }

    /// Puts what was pushed to `early` while this history loaded behind the
    /// loaded entries. The save covers all of it.
    pub fn append(&mut self, early: Self) -> Option<PendingSave> {
        early
            .entries
            .into_iter()
            .filter_map(|prompt| self.push_prompt(prompt))
            .last()
    }

    fn push_prompt(&mut self, prompt: Arc<Prompt>) -> Option<PendingSave> {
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
        let sink = self.sink.as_ref()?;
        sink.pending.lock_unpoisoned().push_back(prompt);
        Some(PendingSave(Arc::clone(sink)))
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

    fn stored(dir: &StateDir) -> Vec<HistoryEntry> {
        dir.store().unwrap().input_history(MAX_ENTRIES).unwrap()
    }

    #[test]
    fn refresh_takes_the_entries_of_others_and_keeps_its_own_newer_ones() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        let mut other = InputHistory::load(&dir, MAX_ENTRIES);
        push_saved(&mut history, "a");
        push_saved(&mut other, "from other");
        push_saved(&mut history, "b");
        let reading = stored(&dir);
        push_saved(&mut history, "saved after the reading");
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
        unsaved.save();
        history.refresh(&stored(&dir));
        assert_eq!(entries(&history), expected);
    }

    #[test]
    fn refresh_drops_an_entry_deleted_elsewhere() {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        for entry in ["a", "deleted", "b"] {
            push_saved(&mut history, entry);
        }
        let deleted = stored(&dir)[1].id;
        assert!(dir.store().unwrap().remove_input_history(deleted).unwrap());

        history.refresh(&stored(&dir));

        assert_eq!(entries(&history), ["a", "b"]);
    }

    #[test_case(0, &["b", "c"] ; "loaded")]
    #[test_case(2, &["a", "b"] ; "pushed_here")]
    fn remove_finds_an_entry_by_its_stored_id(index: usize, left: &[&str]) {
        let (_tmp, dir) = tmp_dir();
        let mut earlier = InputHistory::load(&dir, MAX_ENTRIES);
        push_saved(&mut earlier, "a");
        push_saved(&mut earlier, "b");
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        push_saved(&mut history, "c");

        history.remove(stored(&dir)[index].id);

        assert_eq!(entries(&history), left);
    }

    /// The newer neighbour of "deleted" is unsaved, so it has no id to compare.
    #[test_case(|_, _| () ; "still_here")]
    #[test_case(|history, id| history.remove(id) ; "deleted")]
    #[test_case(|history, id| {
        let dir = history.sink.as_ref().unwrap().dir.clone();
        dir.store().unwrap().remove_input_history(id).unwrap();
        history.refresh(&stored(&dir));
    } ; "deleted_elsewhere")]
    #[test_case(|history, _| {
        let dir = history.sink.as_ref().unwrap().dir.clone();
        history.refresh(&stored(&dir));
    } ; "refreshed")]
    fn a_prompt_keeps_its_neighbours(change: fn(&mut InputHistory, u64)) {
        let (_tmp, dir) = tmp_dir();
        let mut history = InputHistory::load(&dir, MAX_ENTRIES);
        push_saved(&mut history, "older");
        push_saved(&mut history, "deleted");
        let shown = history.older(None).unwrap();
        let _unsaved = history.push("newer".into()).unwrap();

        change(&mut history, *shown.id.get().unwrap());

        let text = |prompt: Option<Arc<Prompt>>| prompt.map(|prompt| prompt.text.clone());
        assert_eq!(text(history.older(Some(&shown))).as_deref(), Some("older"));
        assert_eq!(text(history.newer(&shown)).as_deref(), Some("newer"));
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
