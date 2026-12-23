//! Merging, reading and revoking.

use std::collections::{BTreeMap, BTreeSet};

use ed25519_dalek::SigningKey;

use crate::{
    clock::{Clock, Stamp},
    entry::{Body, Entry, EntryError, Key, Node, NodeId, SignedEntry},
    revocation::{Edge, Revocations, revoked},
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

/// The `gone` with everybody that only they had let in.
fn only_through(
    let_in_by: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    mut gone: BTreeSet<NodeId>,
    stays: impl Fn(&NodeId) -> bool,
) -> BTreeSet<NodeId> {
    while let Some((node, _)) = let_in_by
        .iter()
        .find(|(node, by)| !stays(node) && !gone.contains(node) && by.is_subset(&gone))
    {
        gone.insert(*node);
    }
    gone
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
        self.revoked = self.revoked_by(&[], true);
        self.members = self.reachable([self.owner], &self.revoked);
    }

    /// Who somebody let in, or came in through, by who says so.
    fn ways(&self) -> BTreeMap<NodeId, Vec<NodeId>> {
        let mut ways: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
        for ((key, author), held) in &self.held {
            let to = match (key, &held.entry.body) {
                (Key::Node { node }, Body::Node(_)) | (Key::Anchor { node }, Body::Anchor) => node,
                _ => continue,
            };
            if to != author {
                ways.entry(*author).or_default().push(*to);
            }
        }
        ways
    }

    /// Everybody that there is a way to from `starts` which leads past nobody who is `out`.
    fn reachable(
        &self,
        starts: impl IntoIterator<Item = NodeId>,
        out: &BTreeSet<NodeId>,
    ) -> BTreeSet<NodeId> {
        let ways = self.ways();
        let mut pending: Vec<NodeId> = starts.into_iter().collect();
        let mut found: BTreeSet<NodeId> = pending.iter().copied().collect();
        while let Some(node) = pending.pop() {
            for next in ways.get(&node).into_iter().flatten() {
                if !out.contains(next) && found.insert(*next) {
                    pending.push(*next);
                }
            }
        }
        found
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
        let introduced: BTreeSet<NodeId> = self.ways().into_values().flatten().collect();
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
        let members = self.reachable([self.owner], revoked);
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

    /// Lists what the owner would do by revoking `node` while the user keeps `kept`.
    /// [`Self::revoke`] does this and nothing else.
    #[must_use]
    pub fn impact(&self, node: NodeId, kept: &BTreeSet<NodeId>) -> Impact {
        let Departure { leaving, before } = self.departure(node, kept);
        let all = self.departure(node, &BTreeSet::new()).leaving;
        Impact {
            introduced: all
                .into_iter()
                .skip(1)
                .filter(|member| leaving.contains(member) || kept.contains(member))
                .collect(),
            revoked: self
                .inherited(&leaving)
                .into_iter()
                .filter(|target| *target != self.owner && !kept.contains(target))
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
    fn departure(&self, node: NodeId, kept: &BTreeSet<NodeId>) -> Departure {
        let let_in_by = self.let_in_by(&self.reachable([self.owner], &BTreeSet::new()));
        let mut leaving = vec![node];
        loop {
            let before = self.revoked_before(&leaving);
            let mut members = self.introduced_by(node, kept, &before);
            members.extend(self.stranded(&leaving, kept, &before));
            // Also while one of them has thrown the owner out, when nothing leads to it from here.
            let gone = only_through(&let_in_by, leaving.iter().copied().collect(), |node| {
                *node == self.owner || kept.contains(node)
            });
            members.extend(gone.difference(&before));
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

    /// Whoever nobody would lead to any more: a machine that a node which leaves had enrolled with,
    /// and what came in through that.
    fn stranded(
        &self,
        leaving: &[NodeId],
        kept: &BTreeSet<NodeId>,
        before: &BTreeSet<NodeId>,
    ) -> Vec<NodeId> {
        let out: BTreeSet<NodeId> = before.iter().chain(leaving).copied().collect();
        let starts = [self.owner]
            .into_iter()
            .chain(kept.iter().copied())
            .chain(self.above(leaving, &out));
        let stay = self.reachable(starts, &out);
        let all = self.reachable([self.owner], before);
        all.into_iter()
            .filter(|node| !stay.contains(node) && !out.contains(node))
            .collect()
    }

    /// Where the owner has to hold on once everybody that it came in through leaves: those had come
    /// in somewhere too, and the rest is there.
    fn above(&self, leaving: &[NodeId], out: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
        let mut own = self.anchors(self.owner).peekable();
        if own.peek().is_none() || own.any(|anchor| !out.contains(&anchor)) {
            return BTreeSet::new();
        }
        leaving
            .iter()
            .flat_map(|node| self.anchors(*node))
            .filter(|anchor| *anchor != self.owner && !out.contains(anchor))
            .collect()
    }

    /// Who would be revoked if the `leaving` had revoked nobody and were not revoked themselves.
    /// That is the directory the user means when revoking them, also after they threw the others
    /// out.
    fn revoked_before(&self, leaving: &[NodeId]) -> BTreeSet<NodeId> {
        self.revoked_by(leaving, false)
    }

    /// Who is revoked by anybody but the `leaving`.
    fn revoked_by(&self, leaving: &[NodeId], with_declined: bool) -> BTreeSet<NodeId> {
        let nothing = BTreeSet::new();
        // A stranger has no say in who is out.
        let heard = self.reachable([self.owner], &BTreeSet::new());
        let revocations: Revocations<'_> = self
            .held
            .values()
            .filter(|held| heard.contains(&held.entry.author))
            .filter(|held| !leaving.contains(&held.entry.author))
            .filter_map(|held| match (&held.entry.key, &held.entry.body) {
                (Key::Revocation { node }, Body::Revocation { declined, .. }) => {
                    let declined = if with_declined { declined } else { &nothing };
                    Some(((held.entry.author, *node), declined))
                }
                _ => None,
            })
            .collect();
        let implied = self.implied(&revocations, &heard);
        let mut out = revoked(&revocations, &implied);
        // Whoever only came in through somebody revoked is not out for good: a new ticket lets it in.
        out.retain(|node| revocations.keys().any(|(_, target)| target == node));
        out
    }

    /// What a revocation means for nodes that its author had not heard of: whoever only the revoked
    /// one had let in goes too, and so does its say in who is out. Else a stolen phone could let in
    /// a device that throws out whoever revokes the phone. By implied edge, the one that implies it.
    ///
    /// The owner keeps its say in its own directory until somebody revokes it by name.
    fn implied(
        &self,
        revocations: &Revocations<'_>,
        heard: &BTreeSet<NodeId>,
    ) -> BTreeMap<Edge, Edge> {
        let let_in_by = self.let_in_by(heard);
        let mut implied = BTreeMap::new();
        for edge @ (author, target) in revocations.keys() {
            let gone = only_through(&let_in_by, [*target].into(), |node| {
                [author, &self.owner].contains(&node)
            });
            for node in gone {
                if !revocations.contains_key(&(*author, node)) {
                    implied.insert((*author, node), *edge);
                }
            }
        }
        implied
    }

    /// Every node with those of the `heard` that let it in.
    fn let_in_by(&self, heard: &BTreeSet<NodeId>) -> BTreeMap<NodeId, BTreeSet<NodeId>> {
        let mut let_in_by: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        for ((key, author), held) in &self.held {
            if let (Key::Node { node }, Body::Node(_)) = (key, &held.entry.body)
                && node != author
                && heard.contains(author)
            {
                let_in_by.entry(*node).or_default().insert(*author);
            }
        }
        let_in_by
    }

    fn introduced_by(
        &self,
        node: NodeId,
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
                    && ![node, self.owner].contains(member)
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
        let Departure { leaving, before } = self.departure(node, &choices.keep_nodes);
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
        let mut out = before.clone();
        out.extend(&leaving);
        let above = self.above(&leaving, &out);
        // Those that are kept, and that only somebody who leaves led to.
        let spared: Vec<(Key, Body)> = self
            .winners(&before)
            .filter(|entry| !kept.contains(&entry.key))
            .filter(|entry| {
                matches!(entry.key, Key::Node { node }
                    if node != keeper && choices.keep_nodes.contains(&node))
            })
            .map(|entry| (entry.key.clone(), entry.body.clone()))
            .collect();
        for node in above {
            written.push(self.write(Key::Anchor { node }, Body::Anchor, author, now_ms)?);
        }
        let adopted = adopted.into_iter().map(|entry| (entry.key, entry.body));
        for (key, body) in adopted.chain(spared) {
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
