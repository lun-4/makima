//! What the phone keeps: its key, the machines it knows, and the directory it carries along.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use makima_domain::LockExt;
use serde::{Deserialize, Serialize};
use ukai_protocol::NodeInfo;

use crate::{
    api::{Store, StoreError, Ticket},
    peer::SignedEntry,
};

const KEY_BYTES: usize = 32;

/// Never shown, also not in a log.
#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub(crate) struct Secret(pub(crate) [u8; KEY_BYTES]);

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
struct Saved {
    phone: Option<Kept>,
    /// The key that a ticket is being used with, until that is done.
    enrolling: Option<Enrolling>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Enrolling {
    ticket: String,
    key: Secret,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct Kept {
    pub(crate) key: Secret,
    /// What the machines call this phone.
    pub(crate) name: String,
    /// The relay of the machine that let the phone in, if it had one.
    pub(crate) relay: Option<String>,
    /// Where that machine was without a relay. Older apps did not keep it.
    #[serde(default)]
    pub(crate) direct: Vec<String>,
    /// The machine that let the phone in.
    pub(crate) first: String,
    /// The machines to try, the one that worked last first.
    pub(crate) machines: Vec<String>,
    /// The entries as the machines signed them, by what each is about and who wrote it.
    pub(crate) directory: BTreeMap<String, SignedEntry>,
}

impl Kept {
    pub(crate) fn new(key: Secret, name: String, ticket: &Ticket) -> Self {
        Self {
            key,
            name,
            relay: ticket.relay.clone(),
            direct: ticket.direct.clone(),
            first: ticket.node.clone(),
            machines: vec![ticket.node.clone()],
            directory: BTreeMap::new(),
        }
    }
}

pub(crate) struct Vault {
    store: Arc<dyn Store>,
    saved: Mutex<Saved>,
}

impl Vault {
    /// With an error when what is stored cannot be read. It is as if nothing was stored then.
    pub(crate) fn open(store: Arc<dyn Store>) -> (Self, Option<StoreError>) {
        let (saved, problem) = match load(store.as_ref()) {
            Ok(saved) => (saved, None),
            Err(error) => (Saved::default(), Some(error)),
        };
        let saved = Mutex::new(saved);
        (Self { store, saved }, problem)
    }

    pub(crate) fn kept(&self) -> Option<Kept> {
        self.saved.lock_unpoisoned().phone.clone()
    }

    /// The machine lets a key in with a ticket, and may do so without this phone hearing of it. So
    /// the same ticket goes with the same key again, also after a restart.
    pub(crate) fn enrolling_key(&self, ticket: &str) -> Result<Secret, StoreError> {
        let known = self.saved.lock_unpoisoned().enrolling.clone();
        if let Some(known) = known.filter(|known| known.ticket == ticket) {
            return Ok(known.key);
        }
        let mut key = [0; KEY_BYTES];
        getrandom::fill(&mut key).map_err(|error| StoreError::Failed {
            reason: error.to_string(),
        })?;
        let key = Secret(key);
        self.change(|saved| {
            saved.enrolling = Some(Enrolling {
                ticket: ticket.to_owned(),
                key,
            });
        })?;
        Ok(key)
    }

    pub(crate) fn enrolled(&self, phone: Kept) -> Result<(), StoreError> {
        self.change(|saved| {
            *saved = Saved {
                phone: Some(phone),
                enrolling: None,
            }
        })
    }

    pub(crate) fn forget(&self) -> Result<(), StoreError> {
        *self.saved.lock_unpoisoned() = Saved::default();
        self.store.save(Vec::new())
    }

    /// Changes what is kept of the phone with this key. Another one may have taken its place.
    pub(crate) fn update(&self, key: Secret, change: impl FnOnce(&mut Kept)) {
        let result = self.change(|saved| {
            if let Some(phone) = saved.phone.as_mut().filter(|phone| phone.key == key) {
                change(phone);
            }
        });
        if let Err(error) = result {
            tracing::warn!(%error, "what the phone knows was not stored");
        }
    }

    /// Nothing changes when it cannot be stored. Only the thread of the core changes something, so
    /// the store may be called without the lock.
    fn change(&self, change: impl FnOnce(&mut Saved)) -> Result<(), StoreError> {
        let before = self.saved.lock_unpoisoned().clone();
        let mut now = before.clone();
        change(&mut now);
        let encode = |saved: &Saved| {
            serde_json::to_vec(saved).map_err(|error| StoreError::Failed {
                reason: error.to_string(),
            })
        };
        let bytes = encode(&now)?;
        if bytes == encode(&before)? {
            return Ok(());
        }
        self.store.save(bytes)?;
        *self.saved.lock_unpoisoned() = now;
        Ok(())
    }
}

fn load(store: &dyn Store) -> Result<Saved, StoreError> {
    match store.load()? {
        Some(bytes) if !bytes.is_empty() => {
            serde_json::from_slice(&bytes).map_err(|error| StoreError::Failed {
                reason: error.to_string(),
            })
        }
        _ => Ok(Saved::default()),
    }
}

/// The machines to try from now on. The one that answers stays the first.
pub(crate) fn machines_to_try(known: &[String], nodes: &[NodeInfo]) -> Vec<String> {
    let machines = nodes.iter().filter(|node| !node.client_only);
    let mut machines: Vec<String> = machines.map(|node| node.id.clone()).collect();
    let place = |id: &String| known.iter().position(|other| other == id);
    machines.sort_by_key(|id| place(id).unwrap_or(usize::MAX));
    machines
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const TICKET: &str = "a ticket";

    #[derive(Default)]
    struct Memory {
        bytes: Mutex<Option<Vec<u8>>>,
        is_full: Mutex<bool>,
    }

    impl Store for Memory {
        fn load(&self) -> Result<Option<Vec<u8>>, StoreError> {
            Ok(self.bytes.lock_unpoisoned().clone())
        }

        fn save(&self, bytes: Vec<u8>) -> Result<(), StoreError> {
            if *self.is_full.lock_unpoisoned() {
                return Err(StoreError::Failed {
                    reason: String::new(),
                });
            }
            *self.bytes.lock_unpoisoned() = Some(bytes);
            Ok(())
        }
    }

    fn ticket() -> Ticket {
        Ticket {
            node: "desk".to_owned(),
            secret: TICKET.to_owned(),
            relay: None,
            direct: Vec::new(),
        }
    }

    #[test]
    fn a_phone_that_an_older_app_enrolled_stays_enrolled() {
        let stored = json!({
            "phone": {
                "key": vec![1; 32],
                "name": "phone",
                "relay": "https://relay.example/",
                "first": "desk",
                "machines": ["laptop", "desk"],
                "directory": { "about": { "payload": "{}", "signature": "00" } },
            },
            "enrolling": null,
        });
        let store = Arc::new(Memory::default());
        store.save(stored.to_string().into_bytes()).unwrap();
        let (vault, problem) = Vault::open(store);
        assert!(problem.is_none());
        let kept = vault.kept().unwrap();
        assert!(kept.key == Secret([1; 32]));
        assert_eq!(kept.relay.as_deref(), Some("https://relay.example/"));
        assert_eq!(kept.machines, ["laptop", "desk"]);
        assert_eq!(kept.directory.len(), 1);
    }

    #[test]
    fn a_ticket_keeps_its_key_over_a_restart_until_it_was_used() {
        let store = Arc::new(Memory::default());
        let open = || Vault::open(store.clone()).0;
        let key = open().enrolling_key(TICKET).unwrap();
        assert!(open().enrolling_key(TICKET).unwrap() == key);
        let vault = open();
        let kept = Kept::new(key, "phone".to_owned(), &ticket());
        vault.enrolled(kept).unwrap();
        assert!(open().kept().unwrap().key == key);
        assert!(open().enrolling_key("another ticket").unwrap() != key);
    }

    #[test]
    fn a_key_that_cannot_be_stored_is_not_used() {
        let store = Arc::new(Memory::default());
        *store.is_full.lock_unpoisoned() = true;
        let vault = Vault::open(store.clone()).0;
        assert!(vault.enrolling_key(TICKET).is_err());
        *store.is_full.lock_unpoisoned() = false;
        let key = vault.enrolling_key(TICKET).unwrap();
        assert!(Vault::open(store).0.enrolling_key(TICKET).unwrap() == key);
    }

    #[test]
    fn what_was_forgotten_or_cannot_be_read_is_no_phone() {
        let store = Arc::new(Memory::default());
        let (vault, _) = Vault::open(store.clone());
        let kept = Kept::new(Secret([1; 32]), "phone".to_owned(), &ticket());
        vault.enrolled(kept).unwrap();
        vault.forget().unwrap();
        let (vault, problem) = Vault::open(store.clone());
        assert!(vault.kept().is_none() && problem.is_none());
        store.save(b"{".to_vec()).unwrap();
        let (vault, problem) = Vault::open(store);
        assert!(vault.kept().is_none() && problem.is_some());
    }

    #[test]
    fn machines_that_worked_are_tried_first_and_phones_never() {
        let node = |id: &str, client_only| NodeInfo {
            id: id.to_owned(),
            name: id.to_owned(),
            online: true,
            this: false,
            client_only,
        };
        let known = ["laptop", "gone", "desk"].map(str::to_owned);
        let nodes = [
            node("new", false),
            node("desk", false),
            node("phone", true),
            node("laptop", false),
        ];
        assert_eq!(machines_to_try(&known, &nodes), ["laptop", "desk", "new"]);
    }
}
