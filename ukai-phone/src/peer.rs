//! How the phone meets a machine, as one node meets another, and the directory it carries between
//! machines that never met.

use std::{collections::BTreeMap, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use ukai_net::Link;

use crate::{failure::Failure, time::within};

const PEER_PROTOCOL_VERSION: u32 = 2;
const HANDSHAKE_LIMIT: Duration = Duration::from_secs(15);
const SILENT: &str = "the machine does not answer";
const HUNG_UP: &str = "the machine hung up";
const UNREADABLE: &str = "the machine speaks another version of ukai: update makima or this app";

/// Machines check the signature, so the phone does not.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct SignedEntry {
    payload: String,
    signature: String,
}

/// What decides between two entries. The rest may be newer than this app.
#[derive(Deserialize)]
struct Head {
    key: Value,
    author: String,
    stamp: Stamp,
}

#[derive(Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Stamp {
    wall_ms: u64,
    counter: u64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Heard {
    Hello {
        version: u32,
        name: String,
    },
    Welcome {},
    Refused {
        reason: String,
    },
    Digest {},
    Entries {
        entries: Vec<SignedEntry>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Said<'a> {
    Hello {
        version: u32,
        name: &'a str,
        secret: Option<&'a str>,
        contracts: BTreeMap<String, ()>,
        client_only: bool,
    },
    Welcome {},
    Digest {
        digest: [(); 0],
    },
    Entries {
        entries: Vec<&'a SignedEntry>,
    },
}

fn send(link: &Link, message: &Said<'_>) -> Result<(), Failure> {
    let line = serde_json::to_string(message).map_err(Failure::other)?;
    let sent = link.outgoing.try_send(line + "\n");
    sent.map_err(|_| Failure::Other(HUNG_UP.to_owned()))
}

async fn receive(link: &Link) -> Result<Heard, Failure> {
    let line = within(HANDSHAKE_LIMIT, link.incoming.recv_async()).await;
    let line = line.ok_or_else(|| Failure::Other(SILENT.to_owned()))?;
    let line = line.map_err(|_| Failure::Other(HUNG_UP.to_owned()))?;
    serde_json::from_str(&line).map_err(|_| Failure::Other(UNREADABLE.to_owned()))
}

/// Ends well once both welcomed each other. A phone that is new shows the secret of its ticket.
pub(crate) async fn greet(link: &Link, name: &str, secret: Option<&str>) -> Result<(), Failure> {
    let hello = Said::Hello {
        version: PEER_PROTOCOL_VERSION,
        name,
        secret,
        contracts: BTreeMap::new(),
        client_only: true,
    };
    send(link, &hello)?;
    match receive(link).await? {
        Heard::Hello { version, .. } if version == PEER_PROTOCOL_VERSION => {}
        Heard::Hello { version, name } => {
            return Err(Failure::Other(if version < PEER_PROTOCOL_VERSION {
                format!("{name} has an older version of ukai: update makima there")
            } else {
                format!("this app is older than ukai on {name}: update the app")
            }));
        }
        Heard::Refused { reason } => return Err(Failure::refusal(reason)),
        _ => return Err(Failure::Other(UNREADABLE.to_owned())),
    }
    send(link, &Said::Welcome {})?;
    match receive(link).await? {
        Heard::Welcome {} => Ok(()),
        Heard::Refused { reason } => Err(Failure::refusal(reason)),
        _ => Err(Failure::Other(UNREADABLE.to_owned())),
    }
}

/// Carries the directory between machines that never met, until the link is gone. `known` gives
/// what the phone has, and `learn` takes what a machine tells.
pub(crate) async fn gossip(
    link: Link,
    known: impl Fn() -> BTreeMap<String, SignedEntry>,
    learn: impl Fn(Vec<SignedEntry>),
) {
    if send(&link, &Said::Digest { digest: [] }).is_err() {
        return;
    }
    while let Ok(line) = link.incoming.recv_async().await {
        match serde_json::from_str(&line) {
            Ok(Heard::Digest {}) => {
                let known = known();
                let entries = known.values().collect();
                if send(&link, &Said::Entries { entries }).is_err() {
                    return;
                }
            }
            Ok(Heard::Entries { entries }) => learn(entries),
            Ok(_) => {}
            Err(error) => tracing::debug!(%error, "a machine said something unknown"),
        }
    }
}

/// Keeps the newest entry of every author about everything, as machines decide it.
pub(crate) fn merge(known: &mut BTreeMap<String, SignedEntry>, news: Vec<SignedEntry>) {
    let read = |entry: &SignedEntry| serde_json::from_str::<Head>(&entry.payload).ok();
    for entry in news {
        let Some(Head { key, author, stamp }) = read(&entry) else {
            continue;
        };
        let about = Value::from(vec![key, author.into()]).to_string();
        let before = known.get(&about).and_then(|before| {
            let head = read(before)?;
            Some((head.stamp, before.payload.as_str()))
        });
        if before.is_none_or(|before| before < (stamp, entry.payload.as_str())) {
            known.insert(about, entry);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn entry(author: &str, wall_ms: u64, counter: u64, said: &str) -> SignedEntry {
        let payload = json!({
            "key": { "kind": "project", "project": "app" },
            "body": { "type": "from_the_future", "said": said },
            "stamp": { "wall_ms": wall_ms, "counter": counter },
            "author": author,
        });
        SignedEntry {
            payload: payload.to_string(),
            signature: String::new(),
        }
    }

    #[test]
    fn the_newest_entry_of_each_author_stays_in_whatever_order_they_come() {
        let old = entry("a", 9, 0, "old");
        let later = entry("a", 10, 0, "later");
        let same_time = entry("a", 10, 1, "at the same time");
        let twin = entry("a", 10, 1, "zzz");
        let other = entry("b", 1, 0, "other");
        let mut news = vec![old, later, same_time, twin.clone(), other.clone()];
        for _ in 0..news.len() {
            news.rotate_left(1);
            let mut known = BTreeMap::new();
            merge(&mut known, news.clone());
            merge(&mut known, news.iter().rev().cloned().collect());
            assert_eq!(
                known.into_values().collect::<Vec<_>>(),
                [twin.clone(), other.clone()]
            );
        }
    }

    #[test]
    fn what_a_machine_says_is_read_as_it_writes_it() {
        let read = |text: &str| serde_json::from_str::<Heard>(text).unwrap();
        assert!(matches!(
            read(r#"{"type":"welcome","device_token":"x"}"#),
            Heard::Welcome {}
        ));
        assert!(matches!(
            read(r#"{"type":"digest","digest":[[{"kind":"node"},"a",{}]]}"#),
            Heard::Digest {}
        ));
        assert!(matches!(
            read(r#"{"type":"new","digest":[]}"#),
            Heard::Unknown
        ));
        let digest = serde_json::to_string(&Said::Digest { digest: [] }).unwrap();
        assert_eq!(digest, r#"{"type":"digest","digest":[]}"#);
    }
}
