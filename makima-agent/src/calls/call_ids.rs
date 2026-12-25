//! One id per tool call. Providers may give two calls the same id, or none.
//! Everything that names a call joins on its id, so a repeated one is changed
//! as it enters the session, before an event or the history carries it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_providers::Message;

use crate::journal::SessionJournal;

const FIRST_REPEAT: u32 = 2;

/// The ids handed out so far, each with the suffix its next repeat tries.
#[derive(Default)]
pub(crate) struct CallIds(Mutex<HashMap<String, u32>>);

impl CallIds {
    /// `id`, or `id-2` and so on when it is taken. `held` knows the ids that
    /// were in use before this set existed.
    pub(crate) fn claim(&self, id: &str, held: impl Fn(&str) -> bool) -> String {
        if id.is_empty() {
            return MakimaId::generate().to_string();
        }
        let mut taken = self.0.lock_unpoisoned();
        let mut candidate = id.to_owned();
        let mut repeat = taken.get(id).copied().unwrap_or(FIRST_REPEAT);
        while taken.contains_key(&candidate) || held(&candidate) {
            candidate = format!("{id}-{repeat}");
            repeat += 1;
        }
        taken.insert(id.to_owned(), repeat);
        taken.entry(candidate.clone()).or_insert(FIRST_REPEAT);
        candidate
    }
}

/// Where an agent draws the ids of its calls from.
#[derive(Clone)]
pub(crate) enum CallIdSource {
    Session(Arc<SessionJournal>),
    /// A temporary agent, whose calls no session records.
    Own {
        ids: Arc<CallIds>,
        history: Arc<Vec<Message>>,
    },
}

impl CallIdSource {
    pub(crate) fn claim(&self, id: &str) -> String {
        match self {
            Self::Session(journal) => journal.claim_call_id(id),
            Self::Own { ids, history } => ids.claim(id, |id| uses_call_id(history, id)),
        }
    }
}

pub(crate) fn uses_call_id(history: &[Message], id: &str) -> bool {
    history
        .iter()
        .flat_map(Message::tool_uses)
        .any(|(used, ..)| used == id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const ID: &str = "call_0";

    #[test_case(&[ID, ID, ID], &["call_0", "call_0-2", "call_0-3"] ; "repeats_count_up")]
    #[test_case(&[ID, "call_1"], &["call_0", "call_1"] ; "unique_ids_stay")]
    #[test_case(&["call_0-2", ID, ID], &["call_0-2", "call_0", "call_0-3"] ; "suffix_the_provider_used_itself")]
    fn each_id_is_handed_out_once(asked: &[&str], expected: &[&str]) {
        let ids = CallIds::default();
        let claimed: Vec<_> = asked.iter().map(|id| ids.claim(id, |_| false)).collect();
        assert_eq!(claimed, expected);
    }

    #[test]
    fn ids_from_before_are_not_handed_out() {
        let ids = CallIds::default();
        let held = |id: &str| [ID, "call_0-2"].contains(&id);
        assert_eq!(ids.claim(ID, held), "call_0-3");
        assert_eq!(ids.claim(ID, held), "call_0-4");
    }

    #[test]
    fn a_missing_id_is_made_up() {
        let ids = CallIds::default();
        let (first, second) = (ids.claim("", |_| false), ids.claim("", |_| false));
        assert!(!first.is_empty());
        assert_ne!(first, second);
    }
}
