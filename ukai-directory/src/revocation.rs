//! Which revocations count, given that a revoked node may have written some of them.

use std::collections::{BTreeMap, BTreeSet};

use crate::entry::NodeId;

/// The nodes each author declines to see revoked by the target, by author and target.
pub(crate) type Revocations<'a> = BTreeMap<(NodeId, NodeId), &'a BTreeSet<NodeId>>;

/// Who revoked whom.
pub(crate) type Edge = (NodeId, NodeId);

/// The nodes that are revoked.
///
/// A revocation counts unless its author is revoked by one that counts, or whoever revoked its
/// author declined it. Two nodes that revoke each other are both out if neither or both declined:
/// any tie-break by stamp could be won by backdating.
///
/// An `implied` edge counts as long as the one that it follows from does.
pub(crate) fn revoked(
    revocations: &Revocations<'_>,
    implied: &BTreeMap<Edge, Edge>,
) -> BTreeSet<NodeId> {
    let mut declining: BTreeMap<Edge, NodeId> = BTreeMap::new();
    for ((author, target), declined) in revocations {
        for node in *declined {
            let answered = revocations
                .get(&(*target, *author))
                .is_some_and(|counter| *node == *author && counter.contains(target));
            if !answered {
                declining.insert((*target, *node), *author);
            }
        }
    }
    loop {
        let counts = |edge: &&Edge| !declining.contains_key(*edge);
        let following = implied.iter().filter(|(_, from)| counts(from));
        let counting = revocations
            .keys()
            .filter(counts)
            .chain(following.map(|(edge, _)| edge))
            .copied()
            .collect();
        let revoked = settle(counting);
        let before = declining.len();
        declining.retain(|_, author| !revoked.contains(author));
        if declining.len() == before {
            return revoked;
        }
    }
}

fn settle(mut open: Vec<Edge>) -> BTreeSet<NodeId> {
    let mut revoked = BTreeSet::new();
    loop {
        let contested: BTreeSet<NodeId> = open.iter().map(|(_, target)| *target).collect();
        let before = open.len();
        open.retain(|(author, target)| {
            let settled = !contested.contains(author);
            if settled {
                revoked.insert(*target);
            }
            !settled
        });
        open.retain(|(author, _)| !revoked.contains(author));
        if open.len() == before {
            revoked.extend(open.iter().map(|(_, target)| *target));
            return revoked;
        }
    }
}
