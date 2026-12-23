//! Merging, reading and revoking.

use std::collections::{BTreeMap, BTreeSet};

use ed25519_dalek::SigningKey;

use crate::{
    clock::{Clock, Stamp},
    entry::{Body, Entry, EntryError, Key, Node, NodeId, SignedEntry},
    revocation::{Revocations, revoked},
};

fn rank(entry: &Entry) -> (bool, Stamp, NodeId) {
    let by_another = !matches!(entry.key, Key::Node { node } if node == entry.author);
    (by_another, entry.stamp, entry.author)
}

/// The newest stamp of every author for every key.
pub type Digest = Vec<(Key, NodeId, Stamp)>;

#[derive(Clone, Debug)]
struct Held {
    entry: Entry,
    signed: SignedEntry,
}

/// What revoking a node touches, for the user to decide on.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Impact {
    /// Nodes it introduced, directly or through one another. They are revoked with it unless kept.
    /// Whoever came in only through a kept one is not among them.
    pub introduced: Vec<NodeId>,
    /// Nodes that it or those that leave with it revoked. A stolen device may have revoked healthy
    /// ones.
    pub revoked: Vec<NodeId>,
}

/// The nodes that a revocation takes out, the one that was asked for first.
struct Departure {
    leaving: Vec<NodeId>,
    /// Who was revoked without them.
    before: BTreeSet<NodeId>,
}

/// The user's answers to an [`Impact`].
#[derive(Clone, Debug, Default)]
pub struct Choices {
    /// Whoever is kept is also not revoked by those that leave.
    pub keep_nodes: BTreeSet<NodeId>,
    /// Revocations by the nodes that leave that are dropped with them.
    pub decline_revocations: BTreeSet<NodeId>,
}

#[derive(Debug, Default)]
pub struct Directory {
    held: BTreeMap<(Key, NodeId), Held>,
    revoked: BTreeSet<NodeId>,
    clock: Clock,
}

impl Directory {
    /// Takes an entry from storage or a peer. Returns whether it was news.
    pub fn accept(&mut self, signed: SignedEntry) -> Result<bool, EntryError> {
        let entry = signed.verify()?;
        self.clock.observe(entry.stamp);
        let slot = (entry.key.clone(), entry.author);
        let newer = self.held.get(&slot).is_none_or(|held| {
            (held.entry.stamp, held.signed.payload()) < (entry.stamp, signed.payload())
        });
        if newer {
            let revocation = matches!(entry.key, Key::Revocation { .. });
            self.held.insert(slot, Held { entry, signed });
            if revocation {
                self.settle_revocations();
            }
        }
        Ok(newer)
    }

    fn settle_revocations(&mut self) {
        let revocations: Revocations<'_> = self
            .held
            .values()
            .filter_map(|held| match (&held.entry.key, &held.entry.body) {
                (Key::Revocation { node }, Body::Revocation { declined, .. }) => {
                    Some(((held.entry.author, *node), declined))
                }
                _ => None,
            })
            .collect();
        self.revoked = revoked(&revocations);
    }

    /// Writes an entry as the owner of `key`, newer than anything seen. The caller stores and
    /// spreads the result.
    pub fn write(
        &mut self,
        key: Key,
        body: Body,
        author: &SigningKey,
        now_ms: u64,
    ) -> Result<SignedEntry, EntryError> {
        let entry = Entry {
            key,
            body,
            stamp: self.clock.tick(now_ms),
            author: NodeId::of(author),
        };
        let signed = SignedEntry::sign(&entry, author)?;
        self.accept(signed.clone())?;
        Ok(signed)
    }

    /// The entries that count, one per key: the newest whose author is not in `revoked`. Every node
    /// also writes about itself, which only counts while nobody else introduced it: by its own
    /// word it would get away when its introducer is revoked.
    fn winners<'a>(
        &'a self,
        revoked: &'a BTreeSet<NodeId>,
    ) -> impl Iterator<Item = &'a Entry> + 'a {
        let mut winners: BTreeMap<&Key, &Entry> = BTreeMap::new();
        for ((key, author), held) in &self.held {
            if revoked.contains(author) {
                continue;
            }
            let winner = winners.entry(key).or_insert(&held.entry);
            if rank(winner) < rank(&held.entry) {
                *winner = &held.entry;
            }
        }
        winners.into_values().filter(|entry| match &entry.key {
            Key::Node { node } => !revoked.contains(node),
            Key::Revocation { .. } => false,
            Key::Project { .. } | Key::Copy { .. } => true,
        })
    }

    /// Everything that exists now: no tombstones, no revocations, and no revoked nodes.
    pub fn live(&self) -> impl Iterator<Item = (&Key, &Body)> {
        self.winners(&self.revoked)
            .filter(|entry| entry.body != Body::Tombstone)
            .map(|entry| (&entry.key, &entry.body))
    }

    #[must_use]
    pub fn get(&self, key: &Key) -> Option<&Body> {
        self.live()
            .find_map(|(live, body)| (live == key).then_some(body))
    }

    /// Whether a node may connect: it is in the directory and not revoked.
    #[must_use]
    pub fn trusts(&self, node: NodeId) -> bool {
        self.get(&Key::Node { node }).is_some()
    }

    #[must_use]
    pub fn is_revoked(&self, node: NodeId) -> bool {
        self.revoked.contains(&node)
    }

    pub fn revoked(&self) -> impl Iterator<Item = NodeId> {
        self.revoked.iter().copied()
    }

    #[must_use]
    pub fn digest(&self) -> Digest {
        self.held
            .iter()
            .map(|((key, author), held)| (key.clone(), *author, held.entry.stamp))
            .collect()
    }

    /// The entries a peer with this digest has not seen.
    #[must_use]
    pub fn newer_than(&self, digest: &Digest) -> Vec<SignedEntry> {
        let known: BTreeMap<(&Key, NodeId), Stamp> = digest
            .iter()
            .map(|(key, author, stamp)| ((key, *author), *stamp))
            .collect();
        self.held
            .iter()
            .filter(|((key, author), held)| {
                known
                    .get(&(key, *author))
                    .is_none_or(|stamp| *stamp < held.entry.stamp)
            })
            .map(|(_, held)| held.signed.clone())
            .collect()
    }

    /// Lists what revoking `node` would do while the user keeps `kept`. `keeper` is the node that
    /// would do it. [`Self::revoke`] does this and nothing else.
    #[must_use]
    pub fn impact(&self, node: NodeId, keeper: NodeId, kept: &BTreeSet<NodeId>) -> Impact {
        let Departure { leaving, before } = self.departure(node, keeper, kept);
        let introduced = self.introduced_by(node, keeper, &BTreeSet::new(), &before);
        Impact {
            introduced: introduced
                .into_iter()
                .filter(|member| leaving.contains(member) || kept.contains(member))
                .collect(),
            revoked: self
                .inherited(&leaving)
                .into_iter()
                .filter(|target| *target != keeper && !kept.contains(target))
                // Somebody who stays revoked it too, so nobody can bring it back here.
                .filter(|target| !before.contains(target))
                .collect(),
        }
    }

    /// The nodes that the leaving ones revoked and that do not leave themselves.
    fn inherited(&self, leaving: &[NodeId]) -> BTreeSet<NodeId> {
        leaving
            .iter()
            .flat_map(|member| self.revocations_by(*member))
            .filter(|target| !leaving.contains(target))
            .collect()
    }

    /// Who leaves together with `node`. A node that leaves may have revoked others that `node` had
    /// let in, so who counted before depends on who leaves.
    fn departure(&self, node: NodeId, keeper: NodeId, kept: &BTreeSet<NodeId>) -> Departure {
        let mut leaving = vec![node];
        loop {
            let before = self.revoked_before(&leaving);
            let members = self.introduced_by(node, keeper, kept, &before);
            let known = leaving.len();
            for member in members {
                if !leaving.contains(&member) {
                    leaving.push(member);
                }
            }
            if leaving.len() == known {
                return Departure { leaving, before };
            }
        }
    }

    /// Who would be revoked if the `leaving` had revoked nobody and were not revoked themselves.
    /// That is the directory the user means when revoking them, also after they threw the others
    /// out.
    fn revoked_before(&self, leaving: &[NodeId]) -> BTreeSet<NodeId> {
        let nothing = BTreeSet::new();
        let revocations: Revocations<'_> = self
            .held
            .keys()
            .filter_map(|(key, author)| match key {
                Key::Revocation { node: target } if !leaving.contains(author) => {
                    Some((*author, *target))
                }
                _ => None,
            })
            .map(|edge| (edge, &nothing))
            .collect();
        revoked(&revocations)
    }

    fn introduced_by(
        &self,
        node: NodeId,
        keeper: NodeId,
        kept: &BTreeSet<NodeId>,
        revoked: &BTreeSet<NodeId>,
    ) -> Vec<NodeId> {
        let members: Vec<(NodeId, NodeId)> = self
            .winners(revoked)
            .filter_map(|entry| match (&entry.key, &entry.body) {
                (Key::Node { node }, Body::Node(entry)) => Some((*node, entry.introduced_by)),
                _ => None,
            })
            .collect();
        let mut found = Vec::new();
        let mut pending = vec![node];
        while let Some(introducer) = pending.pop() {
            for (member, by) in &members {
                if *by == introducer
                    && ![node, keeper].contains(member)
                    && !kept.contains(member)
                    && !found.contains(member)
                {
                    found.push(*member);
                    pending.push(*member);
                }
            }
        }
        found
    }

    fn revocations_by(&self, node: NodeId) -> impl Iterator<Item = NodeId> {
        self.held
            .keys()
            .filter(move |(_, author)| *author == node)
            .filter_map(|(key, _)| match key {
                Key::Revocation { node } => Some(*node),
                _ => None,
            })
    }

    /// Revokes a node for good, together with the nodes it introduced that are not kept.
    ///
    /// Everything they wrote that still counts is written again by this node first, so nothing the
    /// user keeps depends on a revoked signature.
    pub fn revoke(
        &mut self,
        node: NodeId,
        choices: &Choices,
        author: &SigningKey,
        now_ms: u64,
    ) -> Result<Vec<SignedEntry>, EntryError> {
        let keeper = NodeId::of(author);
        if node == keeper {
            return Err(EntryError::SelfRevocation);
        }
        // Once the node is out, what it writes no longer counts and must not be taken over.
        let Departure { leaving, before } = self.departure(node, keeper, &choices.keep_nodes);
        let adopted: Vec<Entry> = self
            .winners(&before)
            .filter(|entry| leaving.contains(&entry.author))
            .filter(|entry| !matches!(&entry.key, Key::Node { node } if leaving.contains(node)))
            .cloned()
            .collect();
        let (declined, inherited): (BTreeSet<NodeId>, BTreeSet<NodeId>) =
            self.inherited(&leaving).into_iter().partition(|target| {
                *target == keeper
                    || choices.keep_nodes.contains(target)
                    || choices.decline_revocations.contains(target)
            });

        let mut written = Vec::new();
        let kept: Vec<Key> = adopted.iter().map(|entry| entry.key.clone()).collect();
        for Entry { key, body, .. } in adopted {
            let body = match body {
                Body::Node(entry) => Body::Node(Node {
                    introduced_by: keeper,
                    ..entry
                }),
                body => body,
            };
            written.push(self.write(key, body, author, now_ms)?);
        }
        for target in inherited {
            written.push(self.write(
                Key::Revocation { node: target },
                Body::Revocation {
                    kept: Vec::new(),
                    declined: BTreeSet::new(),
                },
                author,
                now_ms,
            )?);
        }
        for member in leaving {
            let kept = if member == node {
                kept.clone()
            } else {
                Vec::new()
            };
            written.push(self.write(
                Key::Revocation { node: member },
                Body::Revocation {
                    kept,
                    declined: declined.clone(),
                },
                author,
                now_ms,
            )?);
        }
        Ok(written)
    }
}
