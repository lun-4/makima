//! Who leads to whom, and which revocations count, given that a revoked node may have written some
//! of them.

use std::collections::{BTreeMap, BTreeSet};

use crate::entry::NodeId;

/// The nodes each author declines to see revoked by the target, by author and target.
pub(crate) type Revocations<'a> = BTreeMap<Edge, &'a BTreeSet<NodeId>>;

/// Who revoked whom.
pub(crate) type Edge = (NodeId, NodeId);

/// Who somebody let in, or came in through, by who says so.
///
/// Some did so because another node asked them to. Such a way is open only while there is also a way
/// to whoever asked, so a stolen phone takes along whom it had others let in.
///
/// A way to a phone says that it is one, and there it ends. A phone is lost more easily than a
/// machine, so nobody is trusted or out because of what it writes. Who is a machine for one is a
/// machine for all: otherwise a stolen laptop could silence the others by calling them phones.
///
/// This alone tells whom the owner trusts, who has a say in who is out, and who goes along with a
/// revoked node, so that these cannot disagree.
#[derive(Debug, Default)]
pub(crate) struct Ways(BTreeMap<NodeId, BTreeSet<Way>>);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Way {
    pub(crate) to: NodeId,
    pub(crate) asked_by: Option<NodeId>,
    pub(crate) to_a_phone: bool,
}

/// Whom one gets to.
#[derive(Debug, Default)]
pub(crate) struct Reached {
    pub(crate) all: BTreeSet<NodeId>,
    /// Those that are no phones.
    pub(crate) machines: BTreeSet<NodeId>,
}

impl Ways {
    pub(crate) fn add(&mut self, from: NodeId, way: Way) {
        self.0.entry(from).or_default().insert(way);
    }

    /// Everybody that there is a way to from the machine `start` which leads past nobody who is
    /// `out`.
    pub(crate) fn reach(&self, start: NodeId, out: &BTreeSet<NodeId>) -> Reached {
        let mut found = Reached {
            all: [start].into(),
            machines: [start].into(),
        };
        let mut pending = vec![start];
        // Where it goes on once whoever asked for it is found.
        let mut waiting: BTreeMap<NodeId, Vec<Way>> = BTreeMap::new();
        while let Some(node) = pending.pop() {
            let mut open = Vec::new();
            for way in self.0.get(&node).into_iter().flatten() {
                match way.asked_by {
                    Some(asker) if !found.all.contains(&asker) => {
                        waiting.entry(asker).or_default().push(*way);
                    }
                    _ => open.push(*way),
                }
            }
            while let Some(way) = open.pop() {
                if out.contains(&way.to) {
                    continue;
                }
                if found.all.insert(way.to) {
                    open.extend(waiting.remove(&way.to).unwrap_or_default());
                }
                if !way.to_a_phone && found.machines.insert(way.to) {
                    pending.push(way.to);
                }
            }
        }
        found
    }

    /// What the machines among the `reached` say `node` is.
    pub(crate) fn says(&self, reached: &Reached, node: NodeId, to_a_phone: bool) -> bool {
        let said = reached.machines.iter().flat_map(|by| self.0.get(by));
        said.flatten().any(|way| {
            let is_open = way
                .asked_by
                .is_none_or(|asker| reached.all.contains(&asker));
            way.to == node && way.to_a_phone == to_a_phone && is_open
        })
    }

    /// Those of the `authors` that have a say if `counting` counts: nobody revoked them, and there
    /// is a way to them past everybody who was. Whom they revoked themselves is not in their way,
    /// because a machine may throw out the one that let it in.
    ///
    /// Fewer that are out only open more ways, so whoever is found past all of them has a say. Only
    /// one of the others whose own word is in its way needs a walk of its own.
    fn heard(
        &self,
        owner: NodeId,
        authors: &BTreeSet<NodeId>,
        counting: &BTreeSet<Edge>,
    ) -> BTreeSet<NodeId> {
        let mut revokers: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        for (by, target) in counting {
            revokers.entry(*target).or_default().insert(*by);
        }
        let past_all = self.reach(owner, &revokers.keys().copied().collect());
        let has_a_say = |author: &NodeId| {
            let by_others = |target: &NodeId| revokers[target].iter().any(|by| by != author);
            if revokers.contains_key(author) && by_others(author) {
                return false;
            }
            if past_all.machines.contains(author) {
                return true;
            }
            let out: BTreeSet<NodeId> = revokers.keys().copied().filter(by_others).collect();
            out.len() < revokers.len() && self.reach(owner, &out).machines.contains(author)
        };
        authors.iter().copied().filter(has_a_say).collect()
    }
}

/// That somebody who revoked the author of a revocation declines it.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Decline {
    by: NodeId,
    revocation: Edge,
}

impl Decline {
    /// The revocation that it came with, and falls with.
    fn part_of(&self) -> Edge {
        (self.by, self.revocation.0)
    }
}

/// The nodes that are revoked in the directory of `owner`.
pub(crate) fn revoked(
    owner: NodeId,
    ways: &Ways,
    revocations: &Revocations<'_>,
) -> BTreeSet<NodeId> {
    let counting = counting(owner, ways, revocations).into_iter();
    counting.map(|(_, target)| target).collect()
}

/// The revocations that count in the directory of `owner`.
///
/// A revocation counts if its author has a say, unless somebody who has one too declined it while
/// revoking that author. Nodes that revoke each other are all out if none or all of them declined:
/// any tie-break by stamp could be won by backdating.
///
/// Whoever is only reached through somebody revoked has no say, or a stolen phone could let in a
/// device that throws out whoever revokes the phone. The owner always reaches itself, so it keeps
/// its say in its own directory until somebody revokes it by name.
pub(crate) fn counting(
    owner: NodeId,
    ways: &Ways,
    revocations: &Revocations<'_>,
) -> BTreeSet<Edge> {
    // Anybody can make up authors, and nobody has to look at what they or phones say.
    let known = ways.reach(owner, &BTreeSet::new()).machines;
    let revocations: Revocations<'_> = revocations
        .iter()
        .filter(|((author, _), _)| known.contains(author))
        .map(|(edge, declined)| (*edge, *declined))
        .collect();
    let authors: BTreeSet<NodeId> = revocations.keys().map(|(author, _)| *author).collect();
    // Of what an author never revoked there is nothing to decline.
    let mut declines: BTreeSet<Decline> = revocations
        .iter()
        .flat_map(|((by, author), declined)| {
            declined.iter().map(|target| Decline {
                by: *by,
                revocation: (*author, *target),
            })
        })
        .filter(|decline| revocations.contains_key(&decline.revocation))
        .collect();
    loop {
        let standing = undisputed(&declines);
        let declined: BTreeSet<Edge> = standing.iter().map(|one| one.revocation).collect();
        let open = revocations.keys().copied().collect::<BTreeSet<Edge>>();
        let open = &open - &declined;
        let counting = settle(owner, ways, &authors, &open);
        let heard = ways.heard(owner, &authors, &counting);
        let known = declines.len();
        declines.retain(|one| !standing.contains(one) || heard.contains(&one.by));
        if declines.len() == known {
            return counting;
        }
    }
}

/// Those that nobody declined in turn, or only somebody whose own were declined. In a circle none
/// of them holds.
fn undisputed(declines: &BTreeSet<Decline>) -> BTreeSet<Decline> {
    let mut hold = BTreeSet::new();
    let mut fall = BTreeSet::new();
    let mut by_revocation: BTreeMap<Edge, Vec<&Decline>> = BTreeMap::new();
    for one in declines {
        by_revocation.entry(one.revocation).or_default().push(one);
    }
    loop {
        let mut is_news = false;
        for one in declines {
            let against = by_revocation.get(&one.part_of());
            let mut against = against.into_iter().flatten().copied();
            if against.clone().any(|other| hold.contains(other)) {
                is_news |= fall.insert(*one);
            } else if against.all(|other| fall.contains(other)) {
                is_news |= hold.insert(*one);
            }
        }
        if !is_news {
            return hold;
        }
    }
}

/// Those of the `open` revocations that count. Whether one does depends on others, also in a
/// circle, so this closes in from both sides: what counts for certain rules out authors, and only
/// what is left may count. Those that are left in a circle all do.
fn settle(
    owner: NodeId,
    ways: &Ways,
    authors: &BTreeSet<NodeId>,
    open: &BTreeSet<Edge>,
) -> BTreeSet<Edge> {
    let by_heard = |counting: &BTreeSet<Edge>| -> BTreeSet<Edge> {
        let heard = ways.heard(owner, authors, counting);
        let edges = open.iter().filter(|(author, _)| heard.contains(author));
        edges.copied().collect()
    };
    let mut certain = BTreeSet::new();
    loop {
        let possible = by_heard(&certain);
        let next = by_heard(&possible);
        if next == certain {
            return possible;
        }
        certain = next;
    }
}
