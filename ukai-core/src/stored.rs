//! What outlives the app: what this device is in one slot, and [`Drafts`] in another. The first one's shape is that of the first phones with more fields, so
//! phones that were enrolled before read as they are. Browsers had a slot for each thing: those are
//! read once, and deleted when the new slot is safe.
//!
//! Two tabs of a browser are two cores with the same slots. Each writes a whole slot at once, so it
//! takes in what the other one saved first: see [`Drafts::merge`] and [`Stored::follow`].

use std::{collections::BTreeMap, time::Duration};

use ed25519_dalek::SigningKey;
use makima_json::record;
use serde::{Deserialize, Serialize};
use ukai_directory::{Body, Entry, Key as EntryKey, NodeId, Stamp};
use ukai_protocol::NewThread;

use makima_client::{BETWEEN, MAIN, Time};

use crate::{
    out::Out,
    part::json,
    values::{KEY_BYTES, Key},
};

pub(crate) const SLOT: &str = "ukai.core";
pub(crate) const DRAFTS_SLOT: &str = "ukai.drafts";
const DRAFTS_VERSION: u32 = 2;
/// So that not every letter is written to a disk.
const DRAFTS_PAUSE: Duration = Duration::from_secs(1);
/// How long it is known that a draft was sent or deleted. A tab that slept for longer brings it back.
const EMPTY_KEPT: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// The same for what a core sent. Each core has a name of its own, so there are many of them.
const ARRIVED_KEPT: Duration = Duration::from_secs(24 * 60 * 60);
/// Between the id of a thread and that of a subagent. No id has it.
const AGENT: char = '#';
/// Behind the name of a draft, before that of the core which sends something there. No id has it.
const SENT_BY: char = '/';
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
    /// The thread that was started last, as long as nobody heard what came of it and its text is
    /// still in the form. It may be there, so the same one again goes with the same id.
    pub(crate) starting: Option<NewThread>,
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
    /// What it signed with the key that it is. Whoever lets it in keeps that.
    #[serde(default)]
    pub(crate) kind: Option<SignedEntry>,
}

/// What a device signs with a key when it makes it: that it is a phone or a browser, and so only
/// asks.
pub(crate) fn kind_of(key: &Key, now: Time) -> Option<SignedEntry> {
    let signing = SigningKey::from_bytes(&key.0);
    let entry = Entry {
        key: EntryKey::Kind,
        body: Body::Kind { client_only: true },
        stamp: Stamp {
            wall_ms: now.0,
            counter: 0,
        },
        author: NodeId::of(&signing),
    };
    let signed = ukai_directory::SignedEntry::sign(&entry, &signing).ok()?;
    serde_json::from_value(serde_json::to_value(signed).ok()?).ok()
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

    pub(crate) fn read(text: &str) -> Result<Self, String> {
        let mut stored: Self = serde_json::from_str(text).map_err(|error| error.to_string())?;
        if stored.version > VERSION {
            return Err(NEWER.to_owned());
        }
        if stored.name.is_none() {
            stored.name = stored.device.as_ref().map(|device| device.name.clone());
        }
        Ok(stored)
    }

    /// Whether both are the same device, or neither is one.
    pub(crate) fn is_same_device(&self, other: &Self) -> bool {
        let key = |stored: &Self| stored.device.as_ref().map(|device| device.key);
        key(self) == key(other)
    }

    /// What the user decided in another core of the same device. What machines told stays: each core
    /// hears that itself. So does the key of an enrollment that goes on here.
    pub(crate) fn follow(&mut self, theirs: Self) {
        if let (Some(ours), Some(theirs)) = (&mut self.device, theirs.device) {
            ours.name = theirs.name;
        }
        self.name = theirs.name;
        // One that was refused there may only have been too old a page.
        self.token = theirs.token.or(self.token.take());
        self.enrolling = self.enrolling.take().or(theirs.enrolling);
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
            kind: None,
        })
    });
    Ok(Stored {
        version: VERSION,
        device: device.transpose()?,
        enrolling: enrolling.transpose()?,
        token: slots.get(BROWSER_TOKEN).cloned(),
        name,
        starting: None,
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

/// What was sent and may not arrive.
#[derive(Clone, Default, Eq, PartialEq)]
pub(crate) struct Sent {
    pub(crate) text: String,
    /// They are too large to be kept, so the user has to hear that they are gone.
    pub(crate) has_pictures: bool,
}

/// The later one is the greater one.
#[derive(Clone, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Draft {
    written: Time,
    /// Empty once it was sent or deleted, so that nobody brings it back.
    text: String,
    /// As in [`Sent`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    has_pictures: bool,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default)]
struct StoredDrafts {
    version: u32,
    drafts: BTreeMap<String, Draft>,
    /// What version 1 had in their place.
    #[serde(skip_serializing)]
    texts: BTreeMap<String, String>,
}

fn read_drafts(text: &str) -> Result<BTreeMap<String, Draft>, String> {
    let stored: StoredDrafts = serde_json::from_str(text).map_err(|error| error.to_string())?;
    if stored.version > DRAFTS_VERSION {
        return Err(NEWER.to_owned());
    }
    let old = stored.texts.into_iter().map(|(thread, text)| {
        let draft = Draft {
            text,
            ..Draft::default()
        };
        (thread, draft)
    });
    Ok(old.chain(stored.drafts).collect())
}

/// Text that was not sent, by the id of its thread, or by its [name](Drafts::of_agent) if it is for a
/// subagent. It is saved at once, and then at most once in
/// [`DRAFTS_PAUSE`].
///
/// What a core sent and no worker confirmed is kept beside them, under a key that only this core
/// writes. So no other tab shows it. If the core ends before the confirmation, the next one that
/// begins makes a draft of it.
#[derive(Default)]
pub(crate) struct Drafts {
    /// [`Core`](crate::Core) sets it with every input.
    pub(crate) now: Time,
    /// Of this core, when it sends something.
    pub(crate) sender: String,
    drafts: BTreeMap<String, Draft>,
    /// The threads with a draft that an earlier core had sent, and whether it lacks its pictures.
    returned: BTreeMap<String, bool>,
    is_changed: bool,
    save_after: Time,
}

impl Drafts {
    /// For the form for a new thread. No thread has an empty id.
    pub(crate) const NEW_THREAD: &str = "";

    /// With why they could not be read, if so.
    pub(crate) fn load(slots: &BTreeMap<String, String>) -> (Self, Option<String>) {
        let read = slots.get(DRAFTS_SLOT).map(|text| read_drafts(text));
        let (drafts, problem) = match read.transpose() {
            Ok(drafts) => (drafts.unwrap_or_default(), None),
            Err(problem) => (BTreeMap::new(), Some(problem)),
        };
        let mut drafts = Self {
            drafts,
            ..Self::default()
        };
        drafts.take_back();
        (drafts, problem)
    }

    /// What the draft for this agent of a thread goes by. That of the main agent has the id of the
    /// thread alone, as when there was only one for each thread.
    pub(crate) fn of_agent(thread: &str, agent: &str) -> String {
        if agent == MAIN {
            thread.to_owned()
        } else {
            format!("{thread}{AGENT}{agent}")
        }
    }

    /// Those of a thread, by agent.
    pub(crate) fn of(&self, thread: &str) -> impl Iterator<Item = (&str, &str)> {
        self.drafts.iter().filter_map(move |(name, draft)| {
            let agent = agent_in(name, thread)?;
            (!agent.contains(SENT_BY)).then_some((agent, draft.text.as_str()))
        })
    }

    fn take_back(&mut self) {
        let sent = self.drafts.iter().filter_map(|(key, draft)| {
            let (thread, _) = key.split_once(SENT_BY)?;
            let has_any = !draft.text.is_empty() || draft.has_pictures;
            has_any.then(|| (key.clone(), thread.to_owned(), draft.clone()))
        });
        for (key, thread, draft) in sent.collect::<Vec<_>>() {
            let mut text = draft.text;
            let since = self.get(&thread);
            if text.is_empty() {
                since.clone_into(&mut text);
            } else if !since.is_empty() {
                text = text + BETWEEN + since;
            }
            self.set(&thread, &text);
            self.set(&key, "");
            *self.returned.entry(thread).or_default() |= draft.has_pictures;
        }
    }

    /// Something if a draft of the thread may have arrived already, which is said once: whether
    /// pictures were with it, which are gone.
    pub(crate) fn has_returned(&mut self, thread: &str) -> Option<bool> {
        let returned = self
            .returned
            .extract_if(.., |draft, _| agent_in(draft, thread).is_some());
        returned.map(|(_, lacks_pictures)| lacks_pictures).max()
    }

    fn key_of(&self, thread: &str) -> String {
        format!("{thread}{SENT_BY}{}", self.sender)
    }

    /// Keeps what this core sent to a thread and no worker confirmed yet.
    pub(crate) fn sends(&mut self, thread: &str, sent: &Sent) {
        self.put(&self.key_of(thread), &sent.text, sent.has_pictures);
    }

    /// A core that began meanwhile made a draft of what is still on its way here.
    pub(crate) fn claim(&mut self, thread: &str, sent: &Sent) {
        let Sent { text, has_pictures } = sent;
        let key = self.key_of(thread);
        let ours = self.drafts.get(&key);
        // Without any, the user forgot everything.
        if ours.is_none_or(|ours| ours.text == *text && ours.has_pictures == *has_pictures) {
            return;
        }
        let draft = self.get(thread);
        let since = if draft == text {
            Some("")
        } else {
            let since = draft.strip_prefix(text.as_str());
            since.and_then(|since| since.strip_prefix(BETWEEN))
        };
        if let Some(since) = since.map(str::to_owned) {
            self.set(thread, &since);
        }
        self.put(&key, text, *has_pictures);
    }

    pub(crate) fn get(&self, thread: &str) -> &str {
        let draft = self.drafts.get(thread);
        draft.map_or("", |draft| &draft.text)
    }

    pub(crate) fn set(&mut self, thread: &str, text: &str) {
        self.put(thread, text, false);
    }

    /// Behind what is in the form for a new thread.
    pub(crate) fn add_to_new_thread(&mut self, typed: &str) {
        let before = self.get(Self::NEW_THREAD).trim_end();
        let text = match before.is_empty() {
            true => typed.to_owned(),
            false => format!("{before}{BETWEEN}{typed}"),
        };
        self.set(Self::NEW_THREAD, &text);
    }

    fn put(&mut self, key: &str, text: &str, has_pictures: bool) {
        let had_pictures = self.drafts.get(key).is_some_and(|had| had.has_pictures);
        if self.get(key) == text && had_pictures == has_pictures {
            return;
        }
        self.is_changed = true;
        let draft = self.drafts.entry(key.to_owned()).or_default();
        draft.has_pictures = has_pictures;
        // It follows what is there, also if that was written by a clock that is ahead.
        draft.written = self.now.max(Time(draft.written.0 + 1));
        text.clone_into(&mut draft.text);
    }

    /// Takes in what another core of this device saved: of each draft, what was written last counts.
    /// What only this one has is saved again. Without a text, the user forgot everything there.
    pub(crate) fn merge(&mut self, text: Option<&str>) -> Result<(), String> {
        let Some(text) = text else {
            self.drafts.clear();
            self.is_changed = false;
            return Ok(());
        };
        let mut theirs = read_drafts(text)?;
        for drafts in [&mut theirs, &mut self.drafts] {
            drop_old(drafts, self.now);
        }
        for (thread, theirs) in &theirs {
            let ours = self.drafts.entry(thread.clone()).or_default();
            if *ours < *theirs {
                ours.clone_from(theirs);
            }
        }
        self.is_changed = self.drafts != theirs;
        Ok(())
    }

    pub(crate) fn forget(&mut self) {
        self.is_changed |= !self.drafts.is_empty();
        self.drafts.clear();
        self.hurry();
    }

    /// Does not wait with the next save.
    pub(crate) fn hurry(&mut self) {
        self.save_after = Time::default();
    }

    pub(crate) fn deadline(&self) -> Option<Time> {
        self.is_changed.then_some(self.save_after)
    }

    pub(crate) fn save(&mut self, out: &mut Out) {
        if self.deadline().is_none_or(|at| at > self.now) {
            return;
        }
        self.is_changed = false;
        self.save_after = self.now.after(DRAFTS_PAUSE);
        drop_old(&mut self.drafts, self.now);
        let has_any = !self.drafts.is_empty();
        let stored = has_any.then(|| {
            json(&StoredDrafts {
                version: DRAFTS_VERSION,
                drafts: self.drafts.clone(),
                texts: BTreeMap::new(),
            })
        });
        out.save(DRAFTS_SLOT, stored);
    }
}

/// The agent of a draft, if it is one of this thread.
fn agent_in<'a>(draft: &'a str, thread: &str) -> Option<&'a str> {
    let rest = draft.strip_prefix(thread)?;
    if rest.is_empty() {
        return Some(MAIN);
    }
    rest.strip_prefix(AGENT)
}

fn drop_old(drafts: &mut BTreeMap<String, Draft>, now: Time) {
    drafts.retain(|name, draft| {
        let kept = match name.contains(SENT_BY) {
            true => ARRIVED_KEPT,
            false => EMPTY_KEPT,
        };
        !draft.text.is_empty() || draft.written.after(kept) > now
    });
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::effect::Effect;

    const RELAY: &str = "https://relay.example/";
    const TICKET: &str = "a ticket";
    const TOKEN: &str = "a token";
    const NAME: &str = "my phone";
    const THREAD: &str = "a thread";
    const OTHER: &str = "another thread";
    const TEXT: &str = "half a thought";
    const LATER: &str = "a whole one";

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
        let newer = json!({ "version": DRAFTS_VERSION + 1, "drafts": {} }).to_string();
        for text in ["{".to_owned(), newer] {
            let (drafts, problem) = Drafts::load(&slots(&[(DRAFTS_SLOT, text)]));
            assert!(problem.is_some() && drafts.deadline().is_none());
        }
    }

    #[test]
    fn drafts_of_the_first_version_are_read() {
        let old = json!({ "version": 1, "texts": { THREAD: TEXT } }).to_string();
        let (drafts, problem) = Drafts::load(&slots(&[(DRAFTS_SLOT, old)]));
        assert_eq!((drafts.get(THREAD), problem), (TEXT, None));
    }

    fn at(now: u64) -> Drafts {
        Drafts {
            now: Time(now),
            ..Drafts::default()
        }
    }

    /// What is in the slot then, if it was written.
    fn saved(drafts: &mut Drafts) -> Option<String> {
        let mut out = Out::default();
        drafts.hurry();
        drafts.save(&mut out);
        out.take().into_iter().find_map(|effect| match effect {
            Effect::Save { text, .. } => text,
            _ => None,
        })
    }

    #[test]
    fn each_agent_has_a_draft_and_what_was_sent_to_it_comes_back_there() {
        const AGENT: &str = "an agent";
        let child = Drafts::of_agent(THREAD, AGENT);
        let mut drafts = begins(None, OTHER);
        drafts.set(&child, TEXT);
        drafts.sends(&child, &sent(LATER));
        drafts.set(&Drafts::of_agent(THREAD, MAIN), TEXT);
        let known: Vec<_> = drafts.of(THREAD).collect();
        assert_eq!(known, [(MAIN, TEXT), (AGENT, TEXT)]);
        let mut next = begins(saved(&mut drafts), "next");
        let back = format!("{LATER}{BETWEEN}{TEXT}");
        let known: Vec<_> = next.of(THREAD).collect();
        assert_eq!(known, [(MAIN, TEXT), (AGENT, back.as_str())]);
        assert_eq!(next.has_returned(THREAD), Some(false));
        assert_eq!(next.has_returned(THREAD), None, "it is said once");
    }

    /// All that it knows, also if it is saved already.
    fn saved_again(drafts: &mut Drafts) -> Option<String> {
        drafts.is_changed = true;
        saved(drafts)
    }

    /// Both hear of each save of the other, until nobody has more to say.
    fn talk(one: &mut Drafts, other: &mut Drafts) {
        const MOST_SAVES: usize = 4;
        for _ in 0..MOST_SAVES {
            let first = saved(one);
            if let Some(text) = &first {
                other.merge(Some(text)).unwrap();
            }
            let second = saved(other);
            if let Some(text) = &second {
                one.merge(Some(text)).unwrap();
            }
            if first.is_none() && second.is_none() {
                return;
            }
        }
        panic!("they never agree");
    }

    #[test_case(1, 2 ; "one_after_the_other")]
    #[test_case(2, 1 ; "the_other_way_around")]
    #[test_case(1, 1 ; "at_once")]
    fn two_tabs_keep_the_drafts_of_both(first: u64, second: u64) {
        let (mut one, mut other) = (at(first), at(second));
        one.set(THREAD, TEXT);
        other.set(OTHER, LATER);
        talk(&mut one, &mut other);
        for tab in [&one, &other] {
            assert_eq!((tab.get(THREAD), tab.get(OTHER)), (TEXT, LATER));
        }
    }

    #[test_case(LATER ; "an_edit")]
    #[test_case("" ; "a_draft_that_was_sent")]
    fn what_was_written_last_counts_in_both_tabs(later: &str) {
        let (mut one, mut other) = (at(1), at(0));
        one.set(THREAD, TEXT);
        talk(&mut one, &mut other);
        // Even by a clock that is behind.
        other.set(THREAD, later);
        talk(&mut one, &mut other);
        assert_eq!((one.get(THREAD), other.get(THREAD)), (later, later));
    }

    /// What a core has that begins with this in the slot.
    fn begins(stored: Option<String>, sender: &str) -> Drafts {
        let stored = stored.map(|text| (DRAFTS_SLOT, text));
        let (mut drafts, problem) = Drafts::load(&slots(stored.as_slice()));
        assert_eq!(problem, None);
        drafts.sender = sender.to_owned();
        drafts
    }

    fn sent(text: &str) -> Sent {
        Sent {
            text: text.to_owned(),
            has_pictures: false,
        }
    }

    #[test_case(TEXT, "" ; "with_a_text")]
    #[test_case("", "" ; "alone")]
    #[test_case("", LATER ; "and_more_is_written")]
    fn the_next_core_knows_that_pictures_are_gone(text: &str, since: &str) {
        let mut drafts = begins(None, OTHER);
        let has_pictures = true;
        drafts.sends(
            THREAD,
            &Sent {
                has_pictures,
                ..sent(text)
            },
        );
        drafts.set(THREAD, since);
        let mut next = begins(saved_again(&mut drafts), "next");
        assert_eq!(next.get(THREAD), format!("{text}{since}"));
        assert_eq!(next.has_returned(THREAD), Some(true));
        let mut after = begins(saved_again(&mut next), "after");
        assert_eq!(after.has_returned(THREAD), None);
        // It arrived after all, or is on its way again.
        drafts.sends(THREAD, &sent(""));
        let mut next = begins(saved_again(&mut drafts), "next");
        assert_eq!(next.has_returned(THREAD), None);
    }

    #[test_case("", TEXT ; "alone")]
    #[test_case(LATER, "half a thought\n\na whole one" ; "before_what_was_written_since")]
    fn what_was_not_confirmed_is_a_draft_of_the_next_core(since: &str, expected: &str) {
        let mut drafts = begins(None, OTHER);
        drafts.sends(THREAD, &sent(TEXT));
        drafts.set(THREAD, since);
        assert_eq!(drafts.get(THREAD), since);
        for is_new in [true, false] {
            drafts = begins(saved_again(&mut drafts), OTHER);
            assert_eq!(drafts.get(THREAD), expected);
            assert_eq!(drafts.has_returned(THREAD), is_new.then_some(false));
            assert_eq!(drafts.has_returned(THREAD), None, "it is said once");
        }
    }

    #[test]
    fn what_another_tab_sends_is_not_shown_and_not_lost() {
        let (mut one, mut other) = (begins(None, "one"), begins(None, "other"));
        one.sends(THREAD, &sent(TEXT));
        talk(&mut one, &mut other);
        assert_eq!(other.get(THREAD), "");
        other.set(THREAD, LATER);
        talk(&mut one, &mut other);
        let mut next = begins(saved_again(&mut other), "next");
        assert_eq!(next.get(THREAD), format!("{TEXT}{BETWEEN}{LATER}"));
        assert_eq!(next.has_returned(THREAD), Some(false));
        // It arrived, so nobody has it any more.
        one.sends(THREAD, &sent(""));
        talk(&mut one, &mut other);
        let next = begins(saved_again(&mut other), "next");
        assert_eq!(next.get(THREAD), LATER);
    }

    #[test_case("", false ; "with_nothing_behind_it")]
    #[test_case(LATER, false ; "with_more_behind_it")]
    #[test_case(LATER, true ; "and_more_is_written_meanwhile")]
    fn what_a_new_tab_took_for_lost_is_claimed_again(since: &str, is_late: bool) {
        let mut one = begins(None, "one");
        one.sends(THREAD, &sent(TEXT));
        if !is_late {
            one.set(THREAD, since);
        }
        let mut other = begins(saved(&mut one), "other");
        assert!(other.get(THREAD).starts_with(TEXT));
        one.now = Time(9);
        one.set(THREAD, since);
        one.merge(saved(&mut other).as_deref()).unwrap();
        one.claim(THREAD, &sent(TEXT));
        talk(&mut one, &mut other);
        assert_eq!((one.get(THREAD), other.get(THREAD)), (since, since));
        let next = begins(saved_again(&mut other), "next");
        assert!(next.get(THREAD).starts_with(TEXT));
        one.sends(THREAD, &sent(""));
        talk(&mut one, &mut other);
        let next = begins(saved_again(&mut other), "next");
        assert_eq!(next.get(THREAD), since);
    }

    #[test]
    fn what_the_user_forgot_is_not_claimed() {
        let mut drafts = begins(None, "one");
        drafts.sends(THREAD, &sent(TEXT));
        drafts.merge(None).unwrap();
        drafts.claim(THREAD, &sent(TEXT));
        assert_eq!(saved(&mut drafts), None);
    }

    #[test]
    fn that_a_draft_was_sent_is_forgotten_in_the_end() {
        let mut drafts = at(1);
        drafts.set(THREAD, TEXT);
        drafts.set(THREAD, "");
        assert!(saved(&mut drafts).unwrap().contains(THREAD));
        drafts.now = drafts.now.after(EMPTY_KEPT * 2);
        drafts.set(OTHER, TEXT);
        assert!(!saved(&mut drafts).unwrap().contains(THREAD));
    }

    #[test]
    fn a_tab_forgets_with_the_other() {
        let mut drafts = at(1);
        drafts.set(THREAD, TEXT);
        drafts.merge(None).unwrap();
        assert_eq!((drafts.get(THREAD), drafts.deadline()), ("", None));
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
