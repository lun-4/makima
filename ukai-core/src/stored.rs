//! What outlives the app: what this device is in one slot, and [`Drafts`] in another. The first one's shape is that of the first phones with more fields, so
//! phones that were enrolled before read as they are. Browsers had a slot for each thing: those are
//! read once, and deleted when the new slot is safe.

use std::{collections::BTreeMap, mem, time::Duration};

use serde::{Deserialize, Serialize};
use ukai_json::record;

use crate::{
    out::Out,
    part::json,
    time::Time,
    values::{KEY_BYTES, Key},
};

pub(crate) const SLOT: &str = "ukai.core";
const DRAFTS_SLOT: &str = "ukai.drafts";
const DRAFTS_VERSION: u32 = 1;
/// So that not every letter is written to a disk.
const DRAFTS_PAUSE: Duration = Duration::from_secs(1);
/// The first phones wrote none, and count as 0.
const VERSION: u32 = 2;
const BROWSER_DEVICE: &str = "ukai.phone";
const BROWSER_ENROLLING: &str = "ukai.phone.enrolling";
const BROWSER_TOKEN: &str = "ukai.token";
const BROWSER_NAME: &str = "ukai.name";
const BROWSER_SLOTS: [&str; 4] = [
    BROWSER_DEVICE,
    BROWSER_ENROLLING,
    BROWSER_TOKEN,
    BROWSER_NAME,
];
const HEX: u32 = 16;
const NEWER: &str = "a newer version wrote it";

#[derive(Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub(crate) struct Stored {
    version: u32,
    /// What other devices call this one, once the user said it.
    pub(crate) name: Option<String>,
    /// Lets a browser in that a daemon served.
    pub(crate) token: Option<String>,
    #[serde(rename = "phone")]
    pub(crate) device: Option<Device>,
    pub(crate) enrolling: Option<Enrolling>,
}

/// This device as one of the user's.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Device {
    pub(crate) key: Key,
    pub(crate) name: String,
    /// The relay of the machine that let the device in, if it had one.
    pub(crate) relay: Option<String>,
    /// Where that machine was without a relay.
    #[serde(default)]
    pub(crate) direct: Vec<String>,
    /// The machine that let the device in. Empty for browsers from before, which did not keep it: a
    /// public relay is then nobody's, and machines are looked up.
    pub(crate) first: String,
    /// The machines to try, the one that worked last first.
    pub(crate) machines: Vec<String>,
    /// The entries as the machines signed them, by what each is about and who wrote it.
    pub(crate) directory: BTreeMap<String, SignedEntry>,
}

record! {
    /// Of `ukai_directory::SignedEntry`. Machines check the signature.
    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    pub(crate) struct SignedEntry {
        pub(crate) payload: String,
        pub(crate) signature: String,
    }
}

/// The machine lets a key in with a ticket, and may do so without this device hearing of it. So the
/// same ticket goes with the same key again.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Enrolling {
    /// Its secret.
    pub(crate) ticket: String,
    pub(crate) key: Key,
}

pub(crate) struct Loaded {
    pub(crate) stored: Stored,
    /// Whether it has to be saved in the new slot.
    pub(crate) is_moved: bool,
    /// To be deleted once that is safe.
    pub(crate) old_slots: Vec<String>,
    /// Why something could not be read. It is as if it was not there.
    pub(crate) problem: Option<String>,
}

impl Stored {
    pub(crate) fn load(slots: &BTreeMap<String, String>) -> Loaded {
        let old_slots = BROWSER_SLOTS.map(str::to_owned).into_iter();
        let old_slots: Vec<String> = old_slots.filter(|slot| slots.contains_key(slot)).collect();
        let new = slots.get(SLOT).filter(|text| !text.is_empty());
        let is_moved = new.is_none() && !old_slots.is_empty();
        let read = match new {
            Some(text) => Self::read(text),
            None => of_browser(slots),
        };
        let (stored, problem) = match read {
            Ok(stored) => (stored, None),
            Err(problem) => (Self::default(), Some(problem)),
        };
        Loaded {
            is_moved: is_moved && problem.is_none(),
            old_slots: if problem.is_none() {
                old_slots
            } else {
                Vec::new()
            },
            stored,
            problem,
        }
    }

    fn read(text: &str) -> Result<Self, String> {
        let mut stored: Self = serde_json::from_str(text).map_err(|error| error.to_string())?;
        if stored.version > VERSION {
            return Err(NEWER.to_owned());
        }
        if stored.name.is_none() {
            stored.name = stored.device.as_ref().map(|device| device.name.clone());
        }
        Ok(stored)
    }

    pub(crate) fn text(&self) -> String {
        json(&Self {
            version: VERSION,
            ..self.clone()
        })
    }
}

#[derive(Deserialize)]
struct BrowserDevice {
    key: String,
    relay: String,
    machines: Vec<String>,
    directory: BTreeMap<String, SignedEntry>,
}

#[derive(Deserialize)]
struct BrowserEnrolling {
    secret: String,
    key: String,
}

fn of_browser(slots: &BTreeMap<String, String>) -> Result<Stored, String> {
    const DEFAULT_NAME: &str = "phone";
    let name = slots.get(BROWSER_NAME).cloned();
    let device = slots.get(BROWSER_DEVICE).map(|text| {
        let kept: BrowserDevice = serde_json::from_str(text).map_err(|error| error.to_string())?;
        Ok::<_, String>(Device {
            key: unhex(&kept.key)?,
            name: name.clone().unwrap_or_else(|| DEFAULT_NAME.to_owned()),
            relay: Some(kept.relay),
            direct: Vec::new(),
            first: String::new(),
            machines: kept.machines,
            directory: kept.directory,
        })
    });
    let enrolling = slots.get(BROWSER_ENROLLING).map(|text| {
        let kept: BrowserEnrolling =
            serde_json::from_str(text).map_err(|error| error.to_string())?;
        Ok::<_, String>(Enrolling {
            ticket: kept.secret,
            key: unhex(&kept.key)?,
        })
    });
    Ok(Stored {
        version: VERSION,
        device: device.transpose()?,
        enrolling: enrolling.transpose()?,
        token: slots.get(BROWSER_TOKEN).cloned(),
        name,
    })
}

fn unhex(text: &str) -> Result<Key, String> {
    const NO_KEY: &str = "not a key";
    let mut key = [0; KEY_BYTES];
    if text.len() != 2 * KEY_BYTES || !text.is_ascii() {
        return Err(NO_KEY.to_owned());
    }
    for (index, byte) in key.iter_mut().enumerate() {
        let digits = &text[2 * index..2 * index + 2];
        *byte = u8::from_str_radix(digits, HEX).map_err(|_| NO_KEY.to_owned())?;
    }
    Ok(Key(key))
}

#[derive(Default, Deserialize, Serialize)]
struct StoredDrafts {
    version: u32,
    texts: BTreeMap<String, String>,
}

/// Text that was not sent, by the id of its thread. It is saved at once, and then at most once in
/// [`DRAFTS_PAUSE`].
#[derive(Default)]
pub(crate) struct Drafts {
    texts: BTreeMap<String, String>,
    is_changed: bool,
    save_after: Time,
}

impl Drafts {
    /// For the form for a new thread. No thread has an empty id.
    pub(crate) const NEW_THREAD: &str = "";

    /// With why they could not be read, if so.
    pub(crate) fn load(slots: &BTreeMap<String, String>) -> (Self, Option<String>) {
        let read = slots.get(DRAFTS_SLOT).map(|text| {
            let stored: StoredDrafts =
                serde_json::from_str(text).map_err(|error| error.to_string())?;
            if stored.version > DRAFTS_VERSION {
                return Err(NEWER.to_owned());
            }
            Ok(stored.texts)
        });
        let (texts, problem) = match read.transpose() {
            Ok(texts) => (texts.unwrap_or_default(), None),
            Err(problem) => (BTreeMap::new(), Some(problem)),
        };
        let drafts = Self {
            texts,
            ..Self::default()
        };
        (drafts, problem)
    }

    pub(crate) fn get(&self, thread: &str) -> &str {
        self.texts.get(thread).map_or("", String::as_str)
    }

    pub(crate) fn set(&mut self, thread: &str, text: &str) {
        if self.get(thread) == text {
            return;
        }
        self.is_changed = true;
        if text.is_empty() {
            self.texts.remove(thread);
        } else {
            self.texts.insert(thread.to_owned(), text.to_owned());
        }
    }

    pub(crate) fn forget(&mut self) {
        self.is_changed |= !self.texts.is_empty();
        self.texts.clear();
        self.hurry();
    }

    /// Does not wait with the next save.
    pub(crate) fn hurry(&mut self) {
        self.save_after = Time::default();
    }

    pub(crate) fn deadline(&self) -> Option<Time> {
        self.is_changed.then_some(self.save_after)
    }

    pub(crate) fn save(&mut self, now: Time, out: &mut Out) {
        if self.deadline().is_none_or(|at| at > now) {
            return;
        }
        self.is_changed = false;
        self.save_after = now.after(DRAFTS_PAUSE);
        let texts = mem::take(&mut self.texts);
        let stored = StoredDrafts {
            version: DRAFTS_VERSION,
            texts,
        };
        let has_any = !stored.texts.is_empty();
        out.save(DRAFTS_SLOT, has_any.then(|| json(&stored)));
        self.texts = stored.texts;
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const RELAY: &str = "https://relay.example/";
    const TICKET: &str = "a ticket";
    const TOKEN: &str = "a token";
    const NAME: &str = "my phone";

    fn slots(slots: &[(&str, String)]) -> BTreeMap<String, String> {
        let slots = slots.iter();
        slots
            .map(|(name, text)| ((*name).to_owned(), text.clone()))
            .collect()
    }

    fn directory() -> serde_json::Value {
        json!({ "about": { "payload": "{}", "signature": "00" } })
    }

    #[test]
    fn a_phone_that_an_older_app_enrolled_stays_enrolled() {
        let text = json!({
            "phone": {
                "key": vec![1; KEY_BYTES],
                "name": NAME,
                "relay": RELAY,
                "first": "desk",
                "machines": ["laptop", "desk"],
                "directory": directory(),
            },
            "enrolling": null,
        });
        let loaded = Stored::load(&slots(&[(SLOT, text.to_string())]));
        assert_eq!((loaded.problem, loaded.is_moved), (None, false));
        assert_eq!(loaded.stored.name.as_deref(), Some(NAME));
        let device = loaded.stored.device.unwrap();
        assert_eq!(device.key, Key([1; KEY_BYTES]));
        assert_eq!(device.machines, ["laptop", "desk"]);
        assert_eq!(device.directory.len(), 1);
    }

    #[test]
    fn a_browser_moves_to_the_new_slot_with_all_it_had() {
        let device = json!({
            "key": "01".repeat(KEY_BYTES),
            "relay": RELAY,
            "machines": ["laptop", "desk"],
            "directory": directory(),
        });
        let enrolling = json!({ "secret": TICKET, "key": "02".repeat(KEY_BYTES) });
        let old = [
            (BROWSER_DEVICE, device.to_string()),
            (BROWSER_ENROLLING, enrolling.to_string()),
            (BROWSER_TOKEN, TOKEN.to_owned()),
            (BROWSER_NAME, NAME.to_owned()),
        ];
        let loaded = Stored::load(&slots(&old));
        assert_eq!((loaded.problem, loaded.is_moved), (None, true));
        assert_eq!(loaded.old_slots, BROWSER_SLOTS);
        let stored = loaded.stored;
        let again = Stored::load(&slots(&[(SLOT, stored.text())]));
        assert!(again.stored == stored);
        assert_eq!(stored.token.as_deref(), Some(TOKEN));
        assert_eq!(stored.enrolling.unwrap().key, Key([2; KEY_BYTES]));
        let device = stored.device.unwrap();
        assert_eq!(device.key, Key([1; KEY_BYTES]));
        assert_eq!(device.machines, ["laptop", "desk"]);
        assert_eq!(device.relay.as_deref(), Some(RELAY));
    }

    #[test]
    fn drafts_that_cannot_be_read_are_told() {
        let newer = json!({ "version": DRAFTS_VERSION + 1, "texts": {} }).to_string();
        for text in ["{".to_owned(), newer] {
            let (drafts, problem) = Drafts::load(&slots(&[(DRAFTS_SLOT, text)]));
            assert!(problem.is_some() && drafts.deadline().is_none());
        }
    }

    #[test]
    fn what_cannot_be_read_is_told_and_left_alone() {
        let newer = json!({ "version": VERSION + 1 }).to_string();
        for (slot, text) in [
            (SLOT, "{".to_owned()),
            (SLOT, newer),
            (BROWSER_DEVICE, "{".to_owned()),
        ] {
            let loaded = Stored::load(&slots(&[(slot, text)]));
            assert!(loaded.problem.is_some() && loaded.stored == Stored::default());
            assert!(!loaded.is_moved && loaded.old_slots.is_empty());
        }
    }
}
