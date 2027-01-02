//! How this device meets a machine on the first stream of a link, and the directory that it carries
//! between machines that never met.
//!
//! ```text
//! say hello --> hear hello --> say welcome --> hear welcome --> say digest --> gossip until the end
//! ```
//!
//! `refused` instead of any answer ends it. With the reason `this node was revoked` that is for
//! good. Then every `digest` is answered with all entries, and `entries` are merged into
//! `Stored::device`: the newest entry of every author about everything stays, and of two with the
//! same stamp the one with the larger hash. Of what a node said it is, each stays. Machines check
//! the signatures, so this does not.
//!
//! With a machine of another version nothing but the directory is exchanged, once, and then the link
//! fails with the reason, unless it is too old to check the entries. This device may be the only way on which that machine hears of a revocation.
//!
//! ```text
//! hear welcome --> hear digest --> say entries and digest --> hear entries --> fail
//! ```

use std::{cmp::Ordering, collections::BTreeMap, mem};

use makima_json::{Read, from_slice, from_str};
use makima_protocol::rpc::LINE_END;
use ukai_directory::EntryHash;

use makima_client::Lines;

use crate::{
    effect::Via,
    part::{Turn, json},
    stored::SignedEntry,
    values::{LinkId, StreamId},
    wire::{EntryBody, EntryHead, EntryKey, PeerHeard, PeerSaid, Stamp},
};

/// Of `ukai-daemon/src/mesh.rs`, which says what stays the same between versions, as the next one.
pub(crate) const PEER_PROTOCOL_VERSION: u32 = 4;
/// Machines before cannot check what the others sign now.
const OLDEST_PEER_PROTOCOL_VERSION: u32 = 4;
/// `ukai_directory::Key::Kind`, as machines write it.
const KIND_KEY: &str = r#"{"kind":"kind"}"#;
const REVOKED: &str = "this node was revoked";
const UNREADABLE: &str = "The machine speaks another version of ukai: update makima or this app";

/// What comes of a greeting.
pub(crate) enum Met {
    /// Both welcomed each other.
    Greeted,
    /// Why not, for the user.
    Failed(String),
    /// The user shut this device out.
    Revoked(String),
}

enum Step {
    Hello,
    Welcome,
    Gossip,
    /// With a machine of another version. It has our entries once it answers our digest, which
    /// follows them.
    Swap {
        has_asked: bool,
    },
}

pub(crate) struct Peer {
    pub(crate) stream: StreamId,
    lines: Lines,
    step: Step,
    is_new: bool,
    /// Which side to update, if the versions differ.
    pub(crate) mismatch: Option<String>,
}

impl Peer {
    /// Says hello. A device that is new shows the secret of its ticket, and what it signed that it is.
    pub(crate) fn open(
        turn: &mut Turn<'_>,
        link: LinkId,
        secret: Option<&str>,
        kind: Option<&SignedEntry>,
    ) -> Self {
        let peer = Self {
            stream: turn.out.open(Via::Link(link)),
            lines: Lines::default(),
            step: Step::Hello,
            is_new: secret.is_some(),
            mismatch: None,
        };
        let name = turn.known.name().to_owned();
        let hello = PeerSaid::Hello {
            version: PEER_PROTOCOL_VERSION,
            name: &name,
            secret,
            contracts: BTreeMap::new(),
            kind,
        };
        peer.say(turn, &hello);
        peer
    }

    fn say(&self, turn: &mut Turn<'_>, message: &PeerSaid<'_>) {
        turn.out
            .write(self.stream, &format!("{}{LINE_END}", json(message)));
    }

    /// The lines to [hear](Self::hear), one after the other.
    pub(crate) fn received(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        self.lines.push(bytes)
    }

    pub(crate) fn hear(&mut self, turn: &mut Turn<'_>, line: &[u8]) -> Option<Met> {
        let heard = from_slice::<PeerHeard>(line);
        match self.step {
            Step::Hello => match heard {
                Ok(PeerHeard::Hello { version, name }) => {
                    self.mismatch = mismatch(version, &name);
                    let is_too_old = version < OLDEST_PEER_PROTOCOL_VERSION;
                    if (self.is_new || is_too_old) && self.mismatch.is_some() {
                        return self.mismatch.clone().map(Met::Failed);
                    }
                    self.step = Step::Welcome;
                    self.say(turn, &PeerSaid::Welcome {});
                    None
                }
                Ok(PeerHeard::Refused { reason }) => Some(refused(reason)),
                _ => Some(Met::Failed(UNREADABLE.to_owned())),
            },
            Step::Welcome => match heard {
                Ok(PeerHeard::Welcome) if self.mismatch.is_some() => {
                    self.step = Step::Swap { has_asked: false };
                    None
                }
                Ok(PeerHeard::Welcome) => {
                    self.step = Step::Gossip;
                    self.say(turn, &PeerSaid::Digest { digest: [] });
                    Some(Met::Greeted)
                }
                Ok(PeerHeard::Refused { reason }) => Some(refused(reason)),
                _ => Some(Met::Failed(UNREADABLE.to_owned())),
            },
            Step::Gossip => {
                self.gossip(turn, heard);
                None
            }
            Step::Swap { has_asked } => {
                let is_digest = matches!(heard, Ok(PeerHeard::Digest));
                let is_over = has_asked && matches!(heard, Ok(PeerHeard::Entries { .. }));
                self.gossip(turn, heard);
                if is_digest && !has_asked {
                    self.say(turn, &PeerSaid::Digest { digest: [] });
                    self.step = Step::Swap { has_asked: true };
                }
                self.mismatch.clone().filter(|_| is_over).map(Met::Failed)
            }
        }
    }

    fn gossip(&self, turn: &mut Turn<'_>, heard: Read<PeerHeard>) {
        let heard = match heard {
            Ok(heard) => heard,
            Err(error) => {
                let problem = format!("a machine is not understood: {error}");
                return turn.out.log(problem);
            }
        };
        let Some(device) = &mut turn.known.stored.device else {
            return;
        };
        match heard {
            PeerHeard::Digest => {
                let entries = device.directory.values().cloned().collect();
                self.say(turn, &PeerSaid::Entries { entries });
            }
            PeerHeard::Entries { entries } => merge(&mut device.directory, entries),
            PeerHeard::Hello { .. }
            | PeerHeard::Welcome
            | PeerHeard::Refused { .. }
            | PeerHeard::Unknown => {}
        }
    }
}

fn mismatch(version: u32, name: &str) -> Option<String> {
    match version.cmp(&PEER_PROTOCOL_VERSION) {
        _ if version < OLDEST_PEER_PROTOCOL_VERSION => Some(format!(
            "{name} has an older version of ukai: update makima there, then enroll this device again"
        )),
        Ordering::Less => Some(format!(
            "{name} has an older version of ukai: update makima there"
        )),
        Ordering::Equal => None,
        Ordering::Greater => Some(format!(
            "{name} has a newer version of ukai: update this app"
        )),
    }
}

fn refused(reason: String) -> Met {
    if reason == REVOKED {
        Met::Revoked(reason)
    } else {
        Met::Failed(reason)
    }
}

/// What an entry is about and who wrote it, and what decides between two of those.
fn head(entry: &SignedEntry) -> Option<(String, (Stamp, EntryHash))> {
    let EntryHead {
        key,
        author,
        stamp,
        body,
    } = from_str(&entry.payload).ok()?;
    // Machines read both, so JSON that is written in another way is the same to them.
    let about = match (from_str(key.text()), from_str(body.text())) {
        (Ok(EntryKey::Kind), Ok(EntryBody::Kind { client_only })) => {
            format!("[{KIND_KEY},{},{client_only}]", json(&author))
        }
        _ => format!("[{},{}]", key.text(), json(&author)),
    };
    Some((about, (stamp, EntryHash::of(&entry.payload))))
}

/// Keeps the entry of every author about everything that counts, as machines decide it. Those that
/// were known are sorted in anew, since older versions wrote the keys of the map in another way.
pub(crate) fn merge(known: &mut BTreeMap<String, SignedEntry>, news: Vec<SignedEntry>) {
    for entry in mem::take(known).into_values().chain(news) {
        let Some((about, rank)) = head(&entry) else {
            continue;
        };
        let before = known.get(&about).and_then(head);
        if before.is_none_or(|(_, before)| before < rank) {
            known.insert(about, entry);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    const OLD_KEY: &str = "as an older version wrote it";
    const SPACED_KIND_KEY: &str = r#"{ "kind" : "kind" }"#;

    fn signed(payload: &serde_json::Value) -> SignedEntry {
        SignedEntry {
            payload: payload.to_string(),
            signature: String::new(),
        }
    }

    fn entry(author: &str, wall_ms: u64, counter: u64, said: &str) -> SignedEntry {
        signed(&json!({
            "key": { "kind": "project", "project": "app" },
            "body": { "type": "from_the_future", "said": said },
            "stamp": { "wall_ms": wall_ms, "counter": counter },
            "author": author,
        }))
    }

    /// The later one says it is a machine.
    fn kind(key: &str, client_only: bool) -> SignedEntry {
        let body = format!(r#"{{ "client_only" : {client_only}, "type" : "kind" }}"#);
        let stamp = format!(r#"{{"wall_ms":{},"counter":0}}"#, u64::from(!client_only));
        SignedEntry {
            payload: format!(r#"{{"key":{key},"body":{body},"stamp":{stamp},"author":"a"}}"#),
            signature: String::new(),
        }
    }

    #[test]
    fn the_entry_that_counts_stays_in_whatever_order_they_come() {
        let twins = [
            entry("a", 10, 1, "zzz"),
            entry("a", 10, 1, "at the same time"),
        ];
        let twin = twins.iter().max_by_key(|twin| EntryHash::of(&twin.payload));
        let other = entry("b", 1, 0, "other");
        let old = entry("a", 9, 9, "old");
        let mut news = vec![old.clone(), entry("a", 10, 0, "later"), other.clone()];
        news.extend(twins.clone());
        for _ in 0..news.len() {
            news.rotate_left(1);
            let mut known = BTreeMap::from([(OLD_KEY.to_owned(), old.clone())]);
            merge(&mut known, news.clone());
            merge(&mut known, news.iter().rev().cloned().collect());
            let known: Vec<SignedEntry> = known.into_values().collect();
            assert_eq!(known, [twin.unwrap().clone(), other.clone()]);
        }
    }

    /// A phone carries both on to a machine that heard neither, also as a changed program spelled
    /// them.
    #[test_case(KIND_KEY ; "as_machines_write_it")]
    #[test_case(SPACED_KIND_KEY ; "spelled_otherwise")]
    fn both_that_a_node_said_it_is_are_carried_on(key: &str) {
        let said = [kind(key, true), kind(key, false)];
        let mut known = BTreeMap::new();
        merge(&mut known, said.to_vec());
        merge(&mut known, vec![said[0].clone()]);
        let carried: Vec<SignedEntry> = known.into_values().collect();
        assert_eq!(carried.len(), said.len());
        assert!(said.iter().all(|entry| carried.contains(entry)));
    }

    #[test]
    fn what_a_node_says_it_is_is_known_by_its_key() {
        let key = serde_json::to_string(&ukai_directory::Key::Kind).unwrap();
        assert_eq!(key, KIND_KEY);
    }
}
