//! Merging, reading and revoking.

use std::collections::{BTreeMap, BTreeSet};

use ed25519_dalek::SigningKey;

use crate::{
    clock::{Clock, Stamp},
    entry::{Body, Entry, EntryError, Key, Node, NodeId, SignedEntry},
    revocation::{Revocations, Ways, revoked},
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
    /// Nodes that only it leads to, directly or through one another. They are revoked with it unless
    /// kept. Whoever came in only through a kept one is not among them.
    pub introduced: Vec<NodeId>,
    /// Nodes that it or those that leave with it revoked. A stolen device may have revoked healthy
    /// ones.
    pub revoked: Vec<NodeId>,
}

/// What a revocation does, given the answers of the user.
struct Departure {
    /// The nodes that it takes out, the one that was asked for first.
    leaving: Vec<NodeId>,
    /// Who was revoked without them.
    before: BTreeSet<NodeId>,
    /// Whom they had revoked, and whether that is taken over.
    inherited: BTreeMap<NodeId, bool>,
    /// Where the owner holds on from now on.
    above: Option<NodeId>,
}

/// The user's answers to an [`Impact`].
#[derive(Clone, Debug, Default)]
pub struct Choices {
    /// Whoever is kept is also not revoked by those that leave.
    pub keep_nodes: BTreeSet<NodeId>,
    /// Revocations by the nodes that leave that are dropped with them.
    pub decline_revocations: BTreeSet<NodeId>,
}

/// Those of the `offered` that the user keeps. Whoever stays anyway needs no word of the owner.
fn kept_of(offered: &[NodeId], choices: &Choices) -> BTreeSet<NodeId> {
    let kept = offered.iter().copied();
    kept.filter(|node| choices.keep_nodes.contains(node))
        .collect()
}

/// What the node that it belongs to knows and whom that node trusts.
///
/// Trust is a way to a node from the owner. Whoever is trusted lets others in with a [`Node`] entry,
/// and says with [`Key::Anchor`] whose ticket it came in with, which leads the other way. What a node
/// writes about itself tells its name and is never a reason to trust it: a device that a stolen phone
/// let in could write that much.
#[derive(Clone, Debug)]
pub struct Directory {
    owner: NodeId,
    held: BTreeMap<(Key, NodeId), Held>,
    revoked: BTreeSet<NodeId>,
    members: BTreeSet<NodeId>,
    clock: Clock,
}

impl Directory {
    #[must_use]
    pub fn new(owner: NodeId) -> Self {
        Self {
            owner,
            held: BTreeMap::new(),
            revoked: BTreeSet::new(),
            members: [owner].into(),
            clock: Clock::default(),
        }
    }

    /// Takes an entry from storage or a peer. Returns whether it was news.
    pub fn accept(&mut self, signed: SignedEntry) -> Result<bool, EntryError> {
        let entry = signed.verify()?;
        self.clock.observe(entry.stamp);
        let slot = (entry.key.clone(), entry.author);
        let newer = self.held.get(&slot).is_none_or(|held| {
            (held.entry.stamp, held.signed.payload()) < (entry.stamp, signed.payload())
        });
        if newer {
            let moves_trust = matches!(
                entry.key,
                Key::Revocation { .. } | Key::Node { .. } | Key::Anchor { .. }
            );
            self.held.insert(slot, Held { entry, signed });
            if moves_trust {
                self.settle();
            }
        }
        Ok(newer)
    }

    fn settle(&mut self) {
        let ways = self.ways();
        self.revoked = revoked(self.owner, &ways, &self.revocations_without(&[]));
        self.members = ways.reach([self.owner], &self.revoked);
    }

    fn ways(&self) -> Ways {
        let mut ways = Ways::default();
        for ((key, author), held) in &self.held {
            let to = match (key, &held.entry.body) {
                (Key::Node { node }, Body::Node(_)) | (Key::Anchor { node }, Body::Anchor) => node,
                _ => continue,
            };
            if to != author {
                ways.add(*author, *to);
            }
        }
        ways
    }

    /// What everybody but the `leaving` revoked and declined.
    fn revocations_without(&self, leaving: &[NodeId]) -> Revocations<'_> {
        self.held
            .values()
            .filter(|held| !leaving.contains(&held.entry.author))
            .filter_map(|held| match (&held.entry.key, &held.entry.body) {
                (Key::Revocation { node }, Body::Revocation { declined, .. }) => {
                    Some(((held.entry.author, *node), declined))
                }
                _ => None,
            })
            .collect()
    }

    /// Whose tickets a node came in with.
    fn anchors(&self, author: NodeId) -> impl Iterator<Item = NodeId> + '_ {
        self.held
            .iter()
            .filter(move |((_, by), _)| *by == author)
            .filter_map(|((key, _), _)| match key {
                Key::Anchor { node } => Some(*node),
                _ => None,
            })
    }

    #[must_use]
    pub fn is_anchored_to(&self, node: NodeId) -> bool {
        self.anchors(self.owner).any(|anchor| anchor == node)
    }

    /// Who the owner is to trust from now on because everybody that it came in through was revoked
    /// since `before`. The one who did that may have kept the owner, and has no way to be reached.
    ///
    /// Only somebody that `before` trusted can be it: first whoever those had come in through, and
    /// without any, whoever threw them out and let the owner in again. When there are several, one
    /// may be a friend of the thief, and nobody can tell which. Then the user has to enroll again.
    #[must_use]
    pub fn way_back(&self, before: &Self) -> Option<NodeId> {
        let lost: BTreeSet<NodeId> = self.anchors(self.owner).collect();
        if lost.is_empty() || !lost.is_subset(&self.revoked) || self.revoked.contains(&self.owner) {
            return None;
        }
        let stands = |node: &NodeId| *node != self.owner && !self.revoked.contains(node);
        let let_us_in = |node: &NodeId| {
            let entry = (Key::Node { node: self.owner }, *node);
            self.held.contains_key(&entry)
        };
        let threw_out = |node: &NodeId| {
            let mut revoked = self.revocations_by(*node);
            revoked.any(|target| lost.contains(&target))
        };
        let mut above = BTreeSet::new();
        let mut pending: Vec<NodeId> = lost.iter().copied().collect();
        while let Some(node) = pending.pop() {
            for anchor in before.anchors(node) {
                // Past one that stands nobody has to look.
                if above.insert(anchor) && !stands(&anchor) {
                    pending.push(anchor);
                }
            }
        }
        above.retain(stands);
        if above.is_empty() {
            let known = before.members.iter().copied();
            above = known
                .filter(|node| stands(node) && threw_out(node) && let_us_in(node))
                .collect();
        }
        if above.len() > 1 {
            above.retain(|node| threw_out(node) || let_us_in(node));
        }
        above.pop_first().filter(|_| above.is_empty())
    }

    /// The nodes that a directory from before there were anchors has to be anchored to, so that it
    /// trusts whom it trusted: those that let the owner in, and those that nobody let in.
    #[must_use]
    pub fn missing_anchors(&self) -> Vec<NodeId> {
        let introduced: BTreeSet<NodeId> = self.ways().ends();
        let mut missing: BTreeSet<NodeId> = BTreeSet::new();
        for (key, author) in self.held.keys() {
            let Key::Node { node } = key else {
                continue;
            };
            let let_us_in = *node == self.owner;
            if let_us_in || (node == author && !introduced.contains(node)) {
                missing.insert(*author);
            }
        }
        missing.remove(&self.owner);
        missing.retain(|node| !self.revoked.contains(node));
        missing.into_iter().collect()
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

    /// The entries that count, one per key: the newest of somebody that the owner would trust if
    /// `revoked` were out. What a node wrote about itself only counts while nobody else did.
    fn winners<'a>(
        &'a self,
        revoked: &'a BTreeSet<NodeId>,
    ) -> impl Iterator<Item = &'a Entry> + 'a {
        let members = self.ways().reach([self.owner], revoked);
        self.winners_among(members, revoked)
    }

    fn winners_among<'a>(
        &'a self,
        members: BTreeSet<NodeId>,
        revoked: &'a BTreeSet<NodeId>,
    ) -> impl Iterator<Item = &'a Entry> + 'a {
        let mut winners: BTreeMap<&Key, &Entry> = BTreeMap::new();
        for ((key, author), held) in &self.held {
            if revoked.contains(author) || !members.contains(author) {
                continue;
            }
            let winner = winners.entry(key).or_insert(&held.entry);
            if rank(winner) < rank(&held.entry) {
                *winner = &held.entry;
            }
        }
        winners.into_values().filter(|entry| match &entry.key {
            Key::Node { node } => !revoked.contains(node),
            Key::Revocation { .. } | Key::Anchor { .. } => false,
            Key::Project { .. } | Key::Copy { .. } => true,
        })
    }

    /// Everything that exists now: no tombstones, no revocations, and no revoked nodes.
    pub fn live(&self) -> impl Iterator<Item = (&Key, &Body)> {
        self.winners_among(self.members.clone(), &self.revoked)
            .filter(|entry| entry.body != Body::Tombstone)
            .map(|entry| (&entry.key, &entry.body))
    }

    #[must_use]
    pub fn get(&self, key: &Key) -> Option<&Body> {
        self.live()
            .find_map(|(live, body)| (live == key).then_some(body))
    }

    /// Whether a node may connect: there is a way to it, and it is not revoked.
    #[must_use]
    pub fn trusts(&self, node: NodeId) -> bool {
        self.members.contains(&node) && !self.revoked.contains(&node)
    }

    /// Everybody that [`Self::trusts`] holds for.
    pub fn trusted(&self) -> impl Iterator<Item = NodeId> {
        self.members.difference(&self.revoked).copied()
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

    /// Lists what the owner would do by revoking `node` with these `choices`. [`Self::revoke`] does
    /// this and nothing else.
    #[must_use]
    pub fn impact(&self, node: NodeId, choices: &Choices) -> Impact {
        let offered = self.offered(node, choices);
        let kept = kept_of(&offered, choices);
        let Departure {
            leaving,
            before,
            inherited,
            ..
        } = self.departure(node, choices, &kept);
        let is_open = |member: &NodeId| {
            leaving.contains(member) || kept.contains(member) && !before.contains(member)
        };
        Impact {
            introduced: offered.into_iter().filter(is_open).collect(),
            revoked: inherited
                .into_keys()
                .filter(|target| *target != self.owner && !choices.keep_nodes.contains(target))
                // Somebody who stays revoked it too, so nobody can bring it back here.
                .filter(|target| !before.contains(target))
                .collect(),
        }
    }

    /// Who leaves with `node` if the user keeps nobody.
    fn offered(&self, node: NodeId, choices: &Choices) -> Vec<NodeId> {
        let all = self.departure(node, choices, &BTreeSet::new()).leaving;
        all.into_iter().skip(1).collect()
    }

    /// What happens when `node` leaves and the owner answers for the `kept`. Whoever nothing else
    /// leads to leaves as well. That one may have revoked others that lead somewhere, so who counted
    /// before depends on who leaves.
    fn departure(&self, node: NodeId, choices: &Choices, kept: &BTreeSet<NodeId>) -> Departure {
        let ways = self.ways();
        let mut leaving = vec![node];
        loop {
            // The directory the user means when revoking them, also after they threw the others out.
            let before = revoked(self.owner, &ways, &self.revocations_without(&leaving));
            let inherited: BTreeMap<NodeId, bool> = leaving
                .iter()
                .flat_map(|member| self.revocations_by(*member))
                .filter(|target| !leaving.contains(target) && self.revoked.contains(target))
                .map(|target| {
                    let is_declined = target == self.owner
                        || choices.keep_nodes.contains(&target)
                        || choices.decline_revocations.contains(&target);
                    (target, !is_declined)
                })
                .collect();
            let gone: BTreeSet<NodeId> = before.iter().chain(&leaving).copied().collect();
            let mut out = gone.clone();
            let taken_over = inherited.iter().filter(|(_, taken_over)| **taken_over);
            out.extend(taken_over.map(|(target, _)| *target));
            let staying = |out: &BTreeSet<NodeId>| {
                let kept = kept.iter().filter(|node| !before.contains(node));
                let starts = self
                    .above(&leaving, out, &before)
                    .into_iter()
                    .chain(kept.copied());
                ways.reach(starts.chain([self.owner]), out)
            };
            let (stay, stay_without) = (staying(&out), staying(&gone));
            let known: BTreeSet<NodeId> = before
                .iter()
                .filter(|node| !leaving.contains(node))
                .copied()
                .collect();
            // Whoever was let in by those that leave goes with them, also if they threw it out.
            let strays: Vec<NodeId> = ways
                .reach([self.owner], &known)
                .into_iter()
                .filter(|node| {
                    let is_lost = !gone.contains(node) && !stay_without.contains(node);
                    *node != self.owner && (is_lost || !out.contains(node) && !stay.contains(node))
                })
                .collect();
            if strays.is_empty() {
                let above = self.above(&leaving, &out, &before);
                return Departure {
                    leaving,
                    before,
                    inherited,
                    above,
                };
            }
            leaving.extend(strays);
        }
    }

    /// Where the owner has to hold on once everybody that it came in through leaves: one of those
    /// had come in somewhere too, and the rest is there. If there are several, one may be a friend
    /// of a thief and nobody can tell which, so they leave unless the user keeps them.
    ///
    /// The owner that had lost its hold `before` does not get another one by this.
    fn above(
        &self,
        leaving: &[NodeId],
        out: &BTreeSet<NodeId>,
        before: &BTreeSet<NodeId>,
    ) -> Option<NodeId> {
        let own: BTreeSet<NodeId> = self.anchors(self.owner).collect();
        if !own.is_subset(out) || own.is_subset(before) {
            return None;
        }
        let mut above: BTreeSet<NodeId> = leaving
            .iter()
            .flat_map(|node| self.anchors(*node))
            .filter(|anchor| *anchor != self.owner && !out.contains(anchor))
            .collect();
        above.pop_first().filter(|_| above.is_empty())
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

    /// Revokes a node for good, together with the nodes it introduced that are not kept. `author` is
    /// the key of the owner.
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
        let keeper = self.owner;
        if node == keeper {
            return Err(EntryError::SelfRevocation);
        }
        // Once the node is out, what it writes no longer counts and must not be taken over.
        let kept = kept_of(&self.offered(node, choices), choices);
        let Departure {
            leaving,
            before,
            inherited,
            above,
        } = self.departure(node, choices, &kept);
        let (inherited, declined): (Vec<_>, Vec<_>) = inherited
            .into_iter()
            .partition(|(_, taken_over)| *taken_over);
        let declined: BTreeSet<NodeId> = declined.into_iter().map(|(target, _)| target).collect();
        let mut taken_over = Vec::new();
        let mut written_again: BTreeMap<Key, Body> = BTreeMap::new();
        for entry in self.winners(&before) {
            let is_adopted = leaving.contains(&entry.author)
                && !matches!(&entry.key, Key::Node { node } if leaving.contains(node));
            if is_adopted {
                taken_over.push(entry.key.clone());
            }
            if is_adopted || matches!(&entry.key, Key::Node { node } if kept.contains(node)) {
                written_again.insert(entry.key.clone(), entry.body.clone());
            }
        }
        // The owner lets those in that it keeps, also if nobody ever described them.
        for node in kept.difference(&before) {
            let body = written_again
                .entry(Key::Node { node: *node })
                .or_insert(Body::Tombstone);
            if *body == Body::Tombstone {
                *body = Body::Node(Node {
                    name: node.to_string(),
                    introduced_by: keeper,
                    client_only: false,
                });
            }
        }

        let mut written = Vec::new();
        if let Some(node) = above {
            written.push(self.write(Key::Anchor { node }, Body::Anchor, author, now_ms)?);
        }
        for (key, body) in written_again {
            let body = match body {
                Body::Node(entry) => Body::Node(Node {
                    introduced_by: keeper,
                    ..entry
                }),
                body => body,
            };
            written.push(self.write(key, body, author, now_ms)?);
        }
        for (target, _) in inherited {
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
                taken_over.clone()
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
