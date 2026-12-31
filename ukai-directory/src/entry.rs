//! Entries and their signatures.

use std::{collections::BTreeSet, fmt};

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::clock::{LATEST_WALL_MS, Stamp};

const HEX_RADIX: u32 = 16;
const SHORT_ID_BYTES: usize = 5;
/// In front of what is signed. The key of a node also signs for its connections, and nothing that it
/// signed there may ever pass for an entry. Nor may an entry of another format: 1 was that of 0.8.0.
const SIGNED_PREFIX: &[u8] = b"ukai-entry-2\0";

/// A node's public key.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct NodeId([u8; 32]);

impl NodeId {
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    #[must_use]
    pub fn of(key: &SigningKey) -> Self {
        Self(key.verifying_key().to_bytes())
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&to_hex(&self.0))
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "NodeId({})", to_hex(&self.0[..SHORT_ID_BYTES]))
    }
}

impl From<NodeId> for String {
    fn from(id: NodeId) -> Self {
        id.to_string()
    }
}

impl TryFrom<String> for NodeId {
    type Error = EntryError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        from_hex(&text).map(Self).ok_or(EntryError::InvalidNodeId)
    }
}

/// SHA-256 of what was signed. Of two entries with the same key, author and stamp, the one with the
/// larger hash counts.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct EntryHash([u8; 32]);

impl EntryHash {
    /// Of the entry whose `payload` this is.
    #[must_use]
    pub fn of(payload: &str) -> Self {
        Self(Sha256::digest(signed_bytes(payload)).into())
    }
}

impl fmt::Debug for EntryHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "EntryHash({})",
            to_hex(&self.0[..SHORT_ID_BYTES])
        )
    }
}

impl From<EntryHash> for String {
    fn from(hash: EntryHash) -> Self {
        to_hex(&hash.0)
    }
}

impl TryFrom<String> for EntryHash {
    type Error = EntryError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        from_hex(&text).map(Self).ok_or(EntryError::InvalidHash)
    }
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn from_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != N * 2 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], HEX_RADIX).ok()?;
    }
    Some(bytes)
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Key {
    Node {
        node: NodeId,
    },
    Project {
        project: String,
    },
    Copy {
        project: String,
        machine: NodeId,
    },
    Revocation {
        node: NodeId,
    },
    /// The author came in with a ticket of `node`, or found back to the others through it.
    Anchor {
        node: NodeId,
    },
    /// What the author is. It signs this once, when it makes its key.
    Kind,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Node {
    pub name: String,
    pub introduced_by: NodeId,
    /// Who had the author let it in, if that was another node: it goes when that one goes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked_by: Option<NodeId>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Location {
    pub machine: NodeId,
    pub path: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Project {
    pub name: String,
    pub primary: Location,
    /// Whether ukai may delete the primary folder once it is a copy again.
    pub primary_created_by_ukai: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Copy {
    pub path: String,
    pub copied_at_ms: u64,
    pub from: NodeId,
    pub created_by_ukai: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Body {
    Node(Node),
    Project(Project),
    Copy(Copy),
    Revocation {
        /// Nodes the revoked one had revoked and that stay after all.
        #[serde(default)]
        declined: BTreeSet<NodeId>,
    },
    Anchor {
        /// As in [`Node::asked_by`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        asked_by: Option<NodeId>,
    },
    Kind {
        /// A phone or a browser: nobody can dial it, it runs no threads, and nothing counts that it
        /// writes.
        client_only: bool,
    },
    /// The key was removed.
    Tombstone,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Entry {
    pub key: Key,
    pub body: Body,
    pub stamp: Stamp,
    pub author: NodeId,
}

impl Entry {
    fn check(&self) -> Result<(), EntryError> {
        match (&self.key, &self.body) {
            (Key::Node { .. }, Body::Node(node)) if node.introduced_by != self.author => {
                Err(EntryError::ForgedIntroduction)
            }
            (Key::Revocation { node }, Body::Revocation { .. }) if *node == self.author => {
                Err(EntryError::SelfRevocation)
            }
            _ if self.stamp.wall_ms > LATEST_WALL_MS => Err(EntryError::FarFuture),
            (Key::Node { .. }, Body::Node(_))
            | (Key::Project { .. }, Body::Project(_) | Body::Tombstone)
            | (Key::Copy { .. }, Body::Copy(_) | Body::Tombstone)
            | (Key::Revocation { .. }, Body::Revocation { .. })
            | (Key::Anchor { .. }, Body::Anchor { .. })
            | (Key::Kind, Body::Kind { .. }) => Ok(()),
            _ => Err(EntryError::WrongBody),
        }
    }
}

/// An entry as it travels. The signature covers `payload` as written, so a node passes on entries
/// with fields it does not know without breaking them.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SignedEntry {
    payload: String,
    signature: String,
}

fn signed_bytes(payload: &str) -> Vec<u8> {
    [SIGNED_PREFIX, payload.as_bytes()].concat()
}

impl SignedEntry {
    pub fn sign(entry: &Entry, key: &SigningKey) -> Result<Self, EntryError> {
        let payload = serde_json::to_string(entry)?;
        let signature = to_hex(&key.sign(&signed_bytes(&payload)).to_bytes());
        Ok(Self { payload, signature })
    }

    #[must_use]
    pub fn hash(&self) -> EntryHash {
        EntryHash::of(&self.payload)
    }

    /// The entry, once its signature and its shape hold.
    pub fn verify(&self) -> Result<Entry, EntryError> {
        let entry: Entry = serde_json::from_str(&self.payload)?;
        let signature = from_hex(&self.signature)
            .map(|bytes| Signature::from_bytes(&bytes))
            .ok_or(EntryError::BadSignature)?;
        VerifyingKey::from_bytes(entry.author.as_bytes())
            .and_then(|key| key.verify_strict(&signed_bytes(&self.payload), &signature))
            .map_err(|_| EntryError::BadSignature)?;
        entry.check()?;
        Ok(entry)
    }
}

#[derive(Debug, Error)]
pub enum EntryError {
    #[error("the entry's signature does not match its author")]
    BadSignature,
    #[error("a node entry must be introduced by the node that signs it")]
    ForgedIntroduction,
    #[error("the entry was written thousands of years from now")]
    FarFuture,
    #[error(
        "nothing can replace what the machine {0} wrote here, its date is too far ahead: change it \
         there, or revoke that machine"
    )]
    OutOfReach(NodeId),
    #[error("a node cannot revoke itself")]
    SelfRevocation,
    #[error(
        "somebody who had revoked this machine would have a say again, and this machine would be out; \
         keep others, or revoke it from another machine"
    )]
    OwnerOut,
    #[error("the entry's body does not belong to its key")]
    WrongBody,
    #[error("a node id is 64 hexadecimal digits")]
    InvalidNodeId,
    #[error("the hash of an entry is 64 hexadecimal digits")]
    InvalidHash,
    #[error("the entry does not decode: {0}")]
    Malformed(#[from] serde_json::Error),
}
