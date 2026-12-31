//! Merging, reading and revoking.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
};

use ed25519_dalek::SigningKey;

use crate::{
    clock::{Now, Stamp},
    entry::{Body, Entry, EntryError, EntryHash, Key, Node, NodeId, SignedEntry},
    revocation::{Edge, Revocations, Way, Ways, counting, revoked},
};

fn rank(entry: &Entry) -> (bool, Stamp, NodeId) {
    let by_another = !matches!(entry.key, Key::Node { node } if node == entry.author);
    (by_another, entry.stamp, entry.author)
}

/// The newest stamp of every author for every key, and the hash of that entry.
pub type Digest = Vec<(Key, NodeId, Stamp, EntryHash)>;

#[derive(Clone, Debug)]
struct Held {
    entry: Entry,
    signed: SignedEntry,
    hash: EntryHash,
}

impl Held {
    /// Of two, the larger one counts.
    fn rank(&self) -> (Stamp, EntryHash) {
        (self.entry.stamp, self.hash)
    }
}

/// Puts `held` in its `slot`, unless what is there counts. Returns whether it did.
fn replace<Slot: Ord>(map: &mut BTreeMap<Slot, Held>, slot: Slot, held: Held) -> bool {
    let is_newer = map.get(&slot).is_none_or(|old| old.rank() < held.rank());
    if is_newer {
        map.insert(slot, held);
    }
    is_newer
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
    /// Who was out already and stays out by the word of the owner.
    taken_over: BTreeSet<NodeId>,
    /// Who was out already, and is not to stay out by the word of those that leave.
    declined: BTreeSet<NodeId>,
    /// Who is out by the word of anybody else.
    before: BTreeSet<NodeId>,
    /// Whom the owner lets in from now on.
    lets_in: BTreeSet<NodeId>,
}

/// The user's answers to an [`Impact`].
#[derive(Clone, Debug, Default)]
pub struct Choices {
    /// Whoever is kept is also not revoked by those that leave.
    pub keep_nodes: BTreeSet<NodeId>,
    /// Revocations by the nodes that leave that are dropped with them.
    pub decline_revocations: BTreeSet<NodeId>,
}

impl Choices {
    fn spare(&self, node: &NodeId) -> bool {
        self.keep_nodes.contains(node) || self.decline_revocations.contains(node)
    }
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
///
/// What a phone writes counts for nobody, whoever passes it on, see [`Ways`]. Every node says itself
/// with [`Key::Kind`] whether it is one, once. One that said both, or nothing, is one.
#[derive(Clone, Debug)]
pub struct Directory {
    owner: NodeId,
    /// All but what nodes say they are.
    held: BTreeMap<(Key, NodeId), Held>,
    /// What nodes say they are, by node and as what. Nobody takes back what it said, so of two that
    /// differ both stay.
    kinds: BTreeMap<(NodeId, bool), Held>,
    revoked: BTreeSet<NodeId>,
    members: BTreeSet<NodeId>,
    /// Those of the `members` that are no phones, and so have something to say.
    machines: BTreeSet<NodeId>,
    /// Whether these three are what `held` makes them.
    is_settled: bool,
}

impl Directory {
    #[must_use]
    pub fn new(owner: NodeId) -> Self {
        Self {
            owner,
            held: BTreeMap::new(),
            kinds: BTreeMap::new(),
            revoked: BTreeSet::new(),
            members: [owner].into(),
            machines: [owner].into(),
            is_settled: true,
        }
    }

    /// Takes an entry from storage or a peer. Returns whether it was news.
    pub fn accept(&mut self, signed: SignedEntry) -> Result<bool, EntryError> {
        let entry = signed.verify()?;
        let is_news = self.hold(entry, signed);
        self.settle();
        Ok(is_news)
    }

    /// Takes entries as one by one, but works out only once whom the owner trusts then, as that
    /// looks at everything there is. Hands each one that it refuses to `refused`, and returns those
    /// that were news.
    pub fn accept_all(
        &mut self,
        entries: impl IntoIterator<Item = SignedEntry>,
        mut refused: impl FnMut(EntryError),
    ) -> Vec<SignedEntry> {
        let mut news = Vec::new();
        for signed in entries {
            match signed.verify() {
                Ok(entry) => {
                    if self.hold(entry, signed.clone()) {
                        news.push(signed);
                    }
                }
                Err(error) => refused(error),
            }
        }
        self.settle();
        news
    }

    /// Takes an entry that is what `signed` says. Whoever is done with that has to [`Self::settle`].
    fn hold(&mut self, entry: Entry, signed: SignedEntry) -> bool {
        let moves_trust = matches!(
            entry.key,
            Key::Revocation { .. } | Key::Node { .. } | Key::Anchor { .. } | Key::Kind
        );
        let held = Held {
            hash: signed.hash(),
            entry,
            signed,
        };
        let is_news = match held.entry.body {
            Body::Kind { client_only } => {
                replace(&mut self.kinds, (held.entry.author, client_only), held)
            }
            _ => replace(
                &mut self.held,
                (held.entry.key.clone(), held.entry.author),
                held,
            ),
        };
        self.is_settled &= !(is_news && moves_trust);
        is_news
    }

    /// Works out whom the owner trusts, if anything moved that since the last time.
    fn settle(&mut self) {
        if mem::replace(&mut self.is_settled, true) {
            return;
        }
        let ways = self.ways();
        self.revoked = revoked(
            self.owner,
            &ways,
            &self.revocations_without(&BTreeSet::new()),
        );
        let reached = ways.reach(self.owner, &self.revoked);
        self.members = reached.all;
        self.machines = reached.machines;
    }

    fn ways(&self) -> Ways {
        let mut ways = Ways::default();
        for ((key, author), held) in &self.held {
            let (to, asked_by) = match (key, &held.entry.body) {
                (Key::Node { node }, Body::Node(entry)) => (*node, entry.asked_by),
                (Key::Anchor { node }, Body::Anchor { asked_by }) => (*node, *asked_by),
                _ => continue,
            };
            if to != *author {
                ways.add(*author, self.way_to(to, asked_by));
            }
        }
        ways
    }

    fn way_to(&self, to: NodeId, asked_by: Option<NodeId>) -> Way {
        Way {
            to,
            asked_by,
            to_a_phone: !self.is_machine(to),
        }
    }

    /// Whether `node` said that it is a machine, and never that it is a phone.
    fn is_machine(&self, node: NodeId) -> bool {
        self.kinds.contains_key(&(node, false)) && !self.kinds.contains_key(&(node, true))
    }

    /// What `node` signed that it is, as it was signed. Of one that said both, one of them.
    #[must_use]
    pub fn kind_of(&self, node: NodeId) -> Option<&SignedEntry> {
        let said = self.kinds.range((node, false)..=(node, true));
        said.map(|(_, held)| &held.signed).next()
    }

    /// What everybody but the `silent` revoked and declined.
    fn revocations_without(&self, silent: &BTreeSet<NodeId>) -> Revocations<'_> {
        self.held
            .values()
            .filter(|held| !silent.contains(&held.entry.author))
            .filter_map(|held| match (&held.entry.key, &held.entry.body) {
                (Key::Revocation { node }, Body::Revocation { declined }) => {
                    Some(((held.entry.author, *node), declined))
                }
                _ => None,
            })
            .collect()
    }

    /// Whose tickets a node came in with, but for those that somebody who is `out` had it use: a
    /// stolen phone must not choose where a machine holds on.
    fn anchors<'a>(
        &'a self,
        author: NodeId,
        out: &'a BTreeSet<NodeId>,
    ) -> impl Iterator<Item = NodeId> + 'a {
        self.held
            .iter()
            .filter(move |((_, by), _)| *by == author)
            .filter_map(|((key, _), held)| match (key, &held.entry.body) {
                (Key::Anchor { node }, Body::Anchor { asked_by })
                    if asked_by.is_none_or(|asker| !out.contains(&asker)) =>
                {
                    Some(*node)
                }
                _ => None,
            })
    }

    /// Whether the owner trusts `node` for good already, by its own word or at the wish of the same
    /// node.
    #[must_use]
    pub fn is_anchored_to(&self, node: NodeId, asked_by: Option<NodeId>) -> bool {
        let anchor = self.held.get(&(Key::Anchor { node }, self.owner));
        anchor.is_some_and(|held| {
            [Body::Anchor { asked_by: None }, Body::Anchor { asked_by }].contains(&held.entry.body)
        })
    }

    /// Who the owner is to trust from now on because everybody that it came in through was revoked
    /// since `before`. The one who did that may have kept the owner, and has no way to be reached.
    ///
    /// Only somebody that `before` trusted can be it, who threw one of them out and let the owner in
    /// again: the user chose that there. Whom those had come in through may be a friend of the thief,
    /// and so may one of several. Then the user has to enroll again.
    #[must_use]
    pub fn way_back(&self, before: &Self) -> Option<NodeId> {
        let lost: BTreeSet<NodeId> = self.anchors(self.owner, &self.revoked).collect();
        if lost.is_empty() || !lost.is_subset(&self.revoked) || self.revoked.contains(&self.owner) {
            return None;
        }
        let stands = |node: &NodeId| {
            *node != self.owner && !self.revoked.contains(node) && self.is_machine(*node)
        };
        let let_us_in = |node: &NodeId| {
            let entry = (Key::Node { node: self.owner }, *node);
            self.held.contains_key(&entry)
        };
        let threw_out = |node: &NodeId| {
            let mut revoked = self.revocations_by(*node);
            revoked.any(|target| lost.contains(&target))
        };
        let mut found = before
            .machines
            .iter()
            .copied()
            .filter(|node| stands(node) && threw_out(node) && let_us_in(node));
        let first = found.next();
        first.filter(|_| found.next().is_none())
    }

    /// Writes an entry as the owner of `key`. The caller stores and spreads the result.
    ///
    /// Fails when somebody trusted wrote a project or a copy with a stamp that is out of reach, as
    /// the new entry would not count. Whom the owner lets in, came in through or revokes counts
    /// whatever others wrote, so that never fails for a stamp.
    pub fn write(
        &mut self,
        key: Key,
        body: Body,
        author: &SigningKey,
        now_ms: u64,
    ) -> Result<SignedEntry, EntryError> {
        if matches!(key, Key::Project { .. } | Key::Copy { .. })
            && let Some(by) = self.out_of_reach(&key, Now::new(now_ms))
        {
            return Err(EntryError::OutOfReach(by));
        }
        let signed = self.put(key, body, author, now_ms)?;
        self.settle();
        Ok(signed)
    }

    /// Who wrote about `key` with a stamp that the owner cannot go past.
    fn out_of_reach(&self, key: &Key, now: Now) -> Option<NodeId> {
        let own = self.held.get(&(key.clone(), self.owner));
        let own = own.map(|held| held.entry.stamp);
        let entries = self.held.values().map(|held| &held.entry);
        entries
            .filter(|entry| entry.key == *key && self.has_a_say(entry.author))
            .filter(|entry| !now.reaches(entry.stamp) && Some(entry.stamp) > own)
            .max_by_key(|entry| entry.stamp)
            .map(|entry| entry.author)
    }

    /// Writes an entry that is newer than what the owner wrote about `key`, and than anything seen
    /// that is in reach. Whoever is done with that has to [`Self::settle`].
    fn put(
        &mut self,
        key: Key,
        body: Body,
        author: &SigningKey,
        now_ms: u64,
    ) -> Result<SignedEntry, EntryError> {
        let now = Now::new(now_ms);
        let author_id = NodeId::of(author);
        let seen = self.held.values().map(|held| &held.entry);
        let seen = seen.filter(|entry| {
            let is_replaced = entry.author == author_id && entry.key == key;
            is_replaced || now.reaches(entry.stamp)
        });
        let stamp = now.after(seen.map(|entry| entry.stamp));
        let entry = Entry {
            key,
            body,
            stamp,
            author: author_id,
        };
        let signed = SignedEntry::sign(&entry, author)?;
        self.hold(signed.verify()?, signed.clone());
        Ok(signed)
    }

    /// The entries that count, one per key: the newest of one of the `machines` that is not `revoked`.
    /// What a node wrote about itself only counts while nobody else did.
    fn winners<'a>(
        &'a self,
        machines: BTreeSet<NodeId>,
        revoked: &'a BTreeSet<NodeId>,
    ) -> impl Iterator<Item = &'a Entry> + 'a {
        let mut winners: BTreeMap<&Key, &Entry> = BTreeMap::new();
        for ((key, author), held) in &self.held {
            if revoked.contains(author) || !machines.contains(author) {
                continue;
            }
            let winner = winners.entry(key).or_insert(&held.entry);
            if rank(winner) < rank(&held.entry) {
                *winner = &held.entry;
            }
        }
        winners.into_values().filter(|entry| match &entry.key {
            Key::Node { node } => !revoked.contains(node),
            Key::Revocation { .. } | Key::Anchor { .. } | Key::Kind => false,
            Key::Project { .. } | Key::Copy { .. } => true,
        })
    }

    /// What counts of everything, also that something was removed.
    fn counting(&self) -> impl Iterator<Item = &Entry> {
        self.winners(self.machines.clone(), &self.revoked)
    }

    /// Everything that exists now: no tombstones, no revocations, and no revoked nodes.
    pub fn live(&self) -> impl Iterator<Item = (&Key, &Body)> {
        self.counting()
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

    /// Whether what a node writes counts.
    #[must_use]
    pub fn has_a_say(&self, node: NodeId) -> bool {
        self.machines.contains(&node) && !self.revoked.contains(&node)
    }

    /// Whether a node that is trusted only shows what others have.
    #[must_use]
    pub fn is_phone(&self, node: NodeId) -> bool {
        self.trusts(node) && !self.machines.contains(&node)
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
        let all = self.held.values().chain(self.kinds.values());
        all.map(|held| {
            let Entry {
                key, author, stamp, ..
            } = &held.entry;
            (key.clone(), *author, *stamp, held.hash)
        })
        .collect()
    }

    /// The entries a peer with this digest has not seen: of a key and an author none, an older one,
    /// or another one with the same stamp. It hears of each that a node said it is.
    #[must_use]
    pub fn newer_than(&self, digest: &Digest) -> Vec<SignedEntry> {
        let seen: BTreeSet<EntryHash> = digest.iter().map(|(.., hash)| *hash).collect();
        let stamps: BTreeMap<(&Key, NodeId), Stamp> = digest
            .iter()
            .map(|(key, author, stamp, _)| ((key, *author), *stamp))
            .collect();
        let is_older = |held: &&Held| {
            let stamp = stamps.get(&(&held.entry.key, held.entry.author));
            stamp.is_none_or(|stamp| *stamp <= held.entry.stamp)
        };
        let rest = self.held.values().filter(is_older);
        rest.chain(self.kinds.values())
            .filter(|held| !seen.contains(&held.hash))
            .map(|held| held.signed.clone())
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
            taken_over,
            declined,
            before,
            ..
        } = self.departure(node, choices, &kept);
        let is_open = |member: &NodeId| {
            leaving.contains(member) || kept.contains(member) && !before.contains(member)
        };
        Impact {
            introduced: offered.into_iter().filter(is_open).collect(),
            revoked: (&taken_over | &declined)
                .into_iter()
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

    /// What happens when `node` leaves and the owner answers for the `kept`.
    ///
    /// Whoever is out stays out unless the user says otherwise. When those that leave are gone,
    /// somebody else may lose the say who had revoked a third one. So this looks at what would come
    /// of it, and holds everybody out who would be back. The same goes for whoever would throw the
    /// owner out now.
    fn departure(&self, node: NodeId, choices: &Choices, kept: &BTreeSet<NodeId>) -> Departure {
        let mut held_out = BTreeSet::new();
        loop {
            let departure = self.departure_with(node, choices, kept, &held_out);
            let after = self.revoked_after(&departure);
            let mut back = &self.revoked - &after;
            if after.contains(&self.owner) && !self.revoked.contains(&self.owner) {
                let authors = self.held.keys().map(|(_, author)| *author);
                back.extend(authors.filter(|node| self.has_revoked_owner(*node)));
            }
            back.retain(|node| *node != self.owner && !choices.spare(node));
            if back.is_subset(&held_out) {
                return departure;
            }
            held_out.extend(back);
        }
    }

    /// Whoever nothing else leads to leaves as well. That one may have revoked others that lead
    /// somewhere, so who counted before depends on who leaves.
    ///
    /// Whoever stays out by the word of the owner has nothing to say either. The one who leaves may
    /// have declined what that one had revoked, and that decline goes too.
    fn departure_with(
        &self,
        node: NodeId,
        choices: &Choices,
        kept: &BTreeSet<NodeId>,
        held_out: &BTreeSet<NodeId>,
    ) -> Departure {
        let ways = self.ways();
        let mut leaving = vec![node];
        loop {
            let thrown_out = leaving
                .iter()
                .flat_map(|member| self.revocations_by(*member))
                .filter(|target| self.revoked.contains(target));
            let (declined, taken_over): (BTreeSet<NodeId>, BTreeSet<NodeId>) = thrown_out
                .chain(held_out.iter().copied())
                .filter(|target| !leaving.contains(target))
                .partition(|target| *target == self.owner || choices.spare(target));
            let silent: BTreeSet<NodeId> = leaving.iter().chain(&taken_over).copied().collect();
            // The directory the user means when revoking them, also after they threw the others out.
            let kept_ways: BTreeSet<Way> =
                kept.iter().map(|node| self.way_to(*node, None)).collect();
            let before = self.revoked_by_others(&silent, &kept_ways);
            let gone: BTreeSet<NodeId> = before.iter().chain(&leaving).copied().collect();
            let out = &gone | &taken_over;
            let staying = |out: &BTreeSet<NodeId>| {
                let kept = kept_ways.iter().filter(|way| !before.contains(&way.to));
                let mut ways = self.ways();
                for way in kept {
                    ways.add(self.owner, *way);
                }
                ways.reach(self.owner, out).all
            };
            let (stay, stay_without) = (staying(&out), staying(&gone));
            let known: BTreeSet<NodeId> = before
                .iter()
                .filter(|node| !leaving.contains(node))
                .copied()
                .collect();
            // Whoever was let in by those that leave goes with them, also if they threw it out.
            let strays: Vec<NodeId> = ways
                .reach(self.owner, &known)
                .all
                .into_iter()
                .filter(|node| {
                    let is_lost = !gone.contains(node) && !stay_without.contains(node);
                    *node != self.owner && (is_lost || !out.contains(node) && !stay.contains(node))
                })
                .collect();
            if strays.is_empty() {
                return Departure {
                    lets_in: &self.let_in_by(&leaving, &(&before | &taken_over))
                        | &(kept - &before),
                    leaving,
                    taken_over,
                    declined,
                    before,
                };
            }
            leaving.extend(strays);
        }
    }

    /// Who is out by the word of anybody but the `silent`, once the owner has said that those are
    /// out and that the `kept` are not.
    fn revoked_by_others(
        &self,
        silent: &BTreeSet<NodeId>,
        kept: &BTreeSet<Way>,
    ) -> BTreeSet<NodeId> {
        let mut ways = self.ways();
        for way in kept {
            ways.add(self.owner, *way);
        }
        let mut revocations = self.revocations_without(silent);
        let nothing = BTreeSet::new();
        let mut new: BTreeSet<Edge> = silent.iter().map(|node| (self.owner, *node)).collect();
        new.retain(|edge| !revocations.contains_key(edge));
        revocations.extend(new.iter().map(|edge| (*edge, &nothing)));
        let counting = counting(self.owner, &ways, &revocations);
        let by_others = counting.difference(&new);
        by_others.map(|(_, target)| *target).collect()
    }

    /// Who is out once the owner has said what comes with a `departure`.
    fn revoked_after(&self, departure: &Departure) -> BTreeSet<NodeId> {
        let mut ways = self.ways();
        for node in &departure.lets_in {
            ways.add(self.owner, self.way_to(*node, None));
        }
        let said = self.says_out(departure);
        let mut revocations = self.revocations_without(&BTreeSet::new());
        let said = said.iter();
        revocations.extend(said.map(|(target, declined)| ((self.owner, *target), declined)));
        revoked(self.owner, &ways, &revocations)
    }

    /// Whom the owner revokes in a `departure`, and what it declines of theirs.
    fn says_out(&self, departure: &Departure) -> BTreeMap<NodeId, BTreeSet<NodeId>> {
        let nothing = BTreeSet::new();
        let taken_over = departure.taken_over.iter().map(|target| (target, &nothing));
        let leaving = departure.leaving.iter();
        let leaving = leaving.map(|member| (member, &departure.declined));
        taken_over
            .chain(leaving)
            .map(|(target, declined)| (*target, self.declined_with(*target, declined)))
            .collect()
    }

    /// Whom those of the `leaving` that are heard had let in, or had others let in, and who stays.
    /// The owner lets them in itself, whoever described them last, or they would leave with that one
    /// some day.
    fn let_in_by(&self, leaving: &[NodeId], out: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
        let reached = self.ways().reach(self.owner, out);
        let introductions = self.held.iter().filter_map(|((key, author), held)| {
            let (Key::Node { node }, Body::Node(entry)) = (key, &held.entry.body) else {
                return None;
            };
            let mut by = [Some(*author), entry.asked_by].into_iter().flatten();
            let is_heard = reached.machines.contains(author)
                && by.clone().all(|node| reached.all.contains(&node));
            (is_heard && by.any(|node| leaving.contains(&node))).then_some(*node)
        });
        let stays =
            |node: &NodeId| *node != self.owner && !leaving.contains(node) && !out.contains(node);
        introductions.filter(stays).collect()
    }

    fn has_revoked_owner(&self, node: NodeId) -> bool {
        self.revocations_by(node).any(|target| target == self.owner)
    }

    /// Also what does not count, as that of a phone: it may once others are out.
    fn revocations_by(&self, node: NodeId) -> impl Iterator<Item = NodeId> {
        self.held
            .keys()
            .filter(move |(_, author)| *author == node)
            .filter_map(|(key, _)| match key {
                Key::Revocation { node } => Some(*node),
                _ => None,
            })
    }

    /// Whose revocations the owner declines by revoking `target`, besides what it `declined` now:
    /// what it declined before, and that `target` threw the owner out. Without these, to revoke
    /// somebody twice would bring back what was declined the first time.
    fn declined_with(&self, target: NodeId, declined: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
        let mut all = declined.clone();
        let own = (Key::Revocation { node: target }, self.owner);
        if let Some(Body::Revocation { declined }) =
            self.held.get(&own).map(|held| &held.entry.body)
        {
            all.extend(declined);
        }
        if self.has_revoked_owner(target) {
            all.insert(self.owner);
        }
        all
    }

    /// The owner lets a node in, as it is `known` or without a name.
    fn introduction(&self, node: NodeId, known: Option<&Body>) -> Body {
        let name = match known {
            Some(Body::Node(entry)) => entry.name.clone(),
            _ => node.to_string(),
        };
        Body::Node(Node {
            name,
            introduced_by: self.owner,
            asked_by: None,
        })
    }

    /// Revokes a node for good, together with the nodes it introduced that are not kept. `author` is
    /// the key of the owner.
    ///
    /// Everything they wrote that still counts is written again by this node first, so nothing the
    /// user keeps depends on a revoked signature.
    ///
    /// Changes nothing and fails when the owner itself would be out: the `choices` bring somebody
    /// back who threw it out, or only one that leaves stood against somebody who declined the word of
    /// the owner too.
    pub fn revoke(
        &mut self,
        node: NodeId,
        choices: &Choices,
        author: &SigningKey,
        now_ms: u64,
    ) -> Result<Vec<SignedEntry>, EntryError> {
        if node == self.owner {
            return Err(EntryError::SelfRevocation);
        }
        // Once the node is out, what it writes no longer counts and must not be taken over.
        let kept = kept_of(&self.offered(node, choices), choices);
        let departure = self.departure(node, choices, &kept);
        let out = &departure.before | &departure.taken_over;
        let machines = self.ways().reach(self.owner, &out).machines;
        let counts = self.winners(machines, &out);
        let counts: BTreeMap<&Key, &Entry> = counts.map(|entry| (&entry.key, entry)).collect();
        let mut adopted: BTreeMap<Key, Body> = counts
            .values()
            .filter(|entry| !matches!(entry.key, Key::Node { .. }))
            .filter(|entry| departure.leaving.contains(&entry.author))
            .map(|entry| (entry.key.clone(), entry.body.clone()))
            .collect();
        for node in &departure.lets_in {
            let key = Key::Node { node: *node };
            let known = counts.get(&key).map(|entry| &entry.body);
            adopted.insert(key, self.introduction(*node, known));
        }

        let mut entries: Vec<(Key, Body)> = adopted.into_iter().collect();
        for (target, declined) in self.says_out(&departure) {
            entries.push((
                Key::Revocation { node: target },
                Body::Revocation { declined },
            ));
        }

        let mut next = self.clone();
        let written = entries
            .into_iter()
            .map(|(key, body)| next.put(key, body, author, now_ms))
            .collect::<Result<_, _>>()?;
        next.settle();
        if next.is_revoked(self.owner) && !self.is_revoked(self.owner) {
            return Err(EntryError::OwnerOut);
        }
        *self = next;
        Ok(written)
    }
}
