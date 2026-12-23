//! Random groups against what trust is supposed to mean. This looks for ways one step at a time and
//! at each revocation by itself, so it shares no mistake with the directory.
//!
//! The seeds are fixed, so a run that passes always passes. `UKAI_MODEL_SEEDS=5000..90000` tries
//! others.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ops::Range;

use ed25519_dalek::SigningKey;
use ukai_directory::{Body, Choices, Directory, Entry, Key, Node, NodeId, SignedEntry};

const SEEDS_ENV: &str = "UKAI_MODEL_SEEDS";
const SEEDS: Range<u64> = 0..1500;
const NOW: u64 = 1_000_000;

type Nodes = BTreeSet<usize>;

/// SplitMix64.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((mixed ^ (mixed >> 31)) % limit as u64).unwrap()
    }

    fn percent(&mut self, chance: usize) -> bool {
        self.below(100) < chance
    }

    fn some_of(&mut self, all: impl IntoIterator<Item = usize>, chance: usize) -> Nodes {
        all.into_iter().filter(|_| self.percent(chance)).collect()
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for last in (1..items.len()).rev() {
            items.swap(last, self.below(last + 1));
        }
    }
}

struct Group {
    keys: Vec<SigningKey>,
    ids: Vec<NodeId>,
    directories: Vec<Directory>,
    log: Vec<String>,
}

/// What the entries of one directory say, read without its help.
struct Said {
    ways: BTreeSet<(usize, usize)>,
    revocations: BTreeMap<(usize, usize), Nodes>,
}

impl Said {
    /// Everybody at the end of some path from `node` that meets nobody who is `out`.
    fn walk(&self, node: usize, out: &Nodes, path: &mut Vec<usize>, met: &mut Nodes) {
        met.insert(node);
        path.push(node);
        for (_, next) in self.ways.iter().filter(|(from, _)| *from == node) {
            if !path.contains(next) && !out.contains(next) {
                self.walk(*next, out, path, met);
            }
        }
        path.pop();
    }

    fn met(&self, owner: usize, out: &Nodes) -> Nodes {
        let mut met = Nodes::new();
        self.walk(owner, out, &mut Vec::new(), &mut met);
        met
    }
}

impl Group {
    fn new(size: usize) -> Self {
        let keys: Vec<SigningKey> = (1..=size)
            .map(|seed| SigningKey::from_bytes(&[u8::try_from(seed).unwrap(); 32]))
            .collect();
        let ids: Vec<NodeId> = keys.iter().map(NodeId::of).collect();
        let directories = ids.iter().map(|id| Directory::new(*id)).collect();
        let mut group = Self {
            keys,
            ids,
            directories,
            log: Vec::new(),
        };
        for node in 0..size {
            group.describe(node, node);
        }
        group
    }

    fn write(&mut self, by: usize, key: Key, body: Body) {
        let author = &self.keys[by];
        self.directories[by].write(key, body, author, NOW).unwrap();
    }

    /// A word about itself, or an introduction.
    fn describe(&mut self, by: usize, node: usize) {
        let body = Body::Node(Node {
            name: format!("node {node}"),
            introduced_by: self.ids[by],
            client_only: false,
        });
        let node = self.ids[node];
        self.write(by, Key::Node { node }, body);
    }

    fn anchor(&mut self, by: usize, node: usize) {
        let node = self.ids[node];
        self.write(by, Key::Anchor { node }, Body::Anchor);
    }

    fn pull(&mut self, to: usize, from: usize, lost: usize, random: &mut Random) {
        let digest = self.directories[to].digest();
        let mut entries = self.directories[from].newer_than(&digest);
        random.shuffle(&mut entries);
        let before = self.directories[to].clone();
        for entry in entries {
            if !random.percent(lost) {
                self.directories[to].accept(entry).unwrap();
            }
        }
        if let Some(node) = self.directories[to].way_back(&before) {
            self.write(to, Key::Anchor { node }, Body::Anchor);
        }
    }

    fn numbers(&self, ids: impl IntoIterator<Item = NodeId>) -> Nodes {
        let number = |id| self.ids.iter().position(|other| *other == id).unwrap();
        ids.into_iter().map(number).collect()
    }

    fn named(&self, nodes: &Nodes) -> BTreeSet<NodeId> {
        nodes.iter().map(|node| self.ids[*node]).collect()
    }

    fn trusted(&self, by: usize) -> Nodes {
        self.numbers(self.directories[by].trusted())
    }

    fn revoked(&self, by: usize) -> Nodes {
        self.numbers(self.directories[by].revoked())
    }

    fn said(&self, to: usize) -> Said {
        let entries = self.directories[to].newer_than(&Vec::new());
        let mut said = Said {
            ways: BTreeSet::new(),
            revocations: BTreeMap::new(),
        };
        let number = |id| self.numbers([id]).pop_first().unwrap();
        for entry in entries {
            let Entry {
                key, body, author, ..
            } = entry.verify().unwrap();
            let author = number(author);
            match (key, body) {
                // What somebody says about itself leads nowhere.
                (Key::Node { node } | Key::Anchor { node }, _) if number(node) != author => {
                    said.ways.insert((author, number(node)));
                }
                (Key::Revocation { node }, Body::Revocation { declined, .. }) => {
                    let declined = self.numbers(declined);
                    said.revocations.insert((author, number(node)), declined);
                }
                _ => {}
            }
        }
        said
    }

    fn revoke(&mut self, by: usize, node: usize, random: &mut Random) {
        let others = (0..self.ids.len()).filter(|other| ![by, node].contains(other));
        let mut choices = Choices {
            keep_nodes: self.named(&random.some_of(others, 25)),
            ..Choices::default()
        };
        let ask = |group: &Self, choices: &Choices| {
            let impact = group.directories[by].impact(group.ids[node], choices);
            (
                group.numbers(impact.introduced),
                group.numbers(impact.revoked),
            )
        };
        let (_, thrown_out) = ask(self, &choices);
        choices.decline_revocations = self.named(&random.some_of(thrown_out, 40));
        let (introduced, thrown_out) = ask(self, &choices);
        let kept = self.numbers(choices.keep_nodes.iter().copied());
        let declined = self.numbers(choices.decline_revocations.iter().copied());
        let (trusted_before, revoked_before) = (self.trusted(by), self.revoked(by));
        self.log.push(format!(
            "{by} revokes {node}, keeps {kept:?}, declines {declined:?}: {introduced:?} {thrown_out:?}"
        ));
        let id = self.ids[node];
        let author = &self.keys[by];
        self.directories[by]
            .revoke(id, &choices, author, NOW)
            .unwrap();

        let (trusted, revoked) = (self.trusted(by), self.revoked(by));
        if revoked.contains(&by) {
            // What a node decides that somebody threw out does not count.
            return;
        }
        let mut told: Nodes = [node].into();
        told.extend(introduced.difference(&kept));
        told.extend(thrown_out.difference(&declined));
        assert!(told.is_subset(&revoked), "not done: {:#?}", self.log);
        let offered: Nodes = introduced.intersection(&kept).copied().collect();
        let taken_back: Nodes = declined.intersection(&thrown_out).copied().collect();
        // Whoever has a say again, or keeps it by the word of the user, may have revoked others. So
        // may somebody who was out until now.
        let said = self.said(by);
        let mut speak: Nodes = trusted.difference(&trusted_before).copied().collect();
        for node in kept {
            speak.extend(said.met(node, &Nodes::new()));
        }
        speak.extend(revoked_before);
        speak.extend(thrown_out);
        let theirs = said.revocations.keys();
        let targets = theirs.filter(|(author, _)| speak.contains(author));
        let mut explained = Nodes::new();
        for (_, target) in targets {
            explained.extend(said.met(*target, &Nodes::new()));
        }
        let wanted: Nodes = offered.union(&taken_back).copied().collect();
        let missing: Nodes = &(&wanted - &trusted) - &explained;
        assert!(
            missing.is_disjoint(&offered) && missing.is_disjoint(&revoked),
            "not kept, {missing:?}: {:#?}",
            self.log
        );
        explained.extend(told);
        let lost: Nodes = trusted_before.difference(&trusted).copied().collect();
        assert!(
            lost.is_subset(&explained),
            "more than announced, {lost:?}: {:#?}",
            self.log
        );
    }

    fn check(&self, by: usize) {
        let said = self.said(by);
        let (trusted, revoked) = (self.trusted(by), self.revoked(by));
        let ways: Nodes = said
            .met(by, &revoked)
            .difference(&revoked)
            .copied()
            .collect();
        assert_eq!(trusted, ways, "trust of {by}: {:#?}", self.log);

        let may_be_declined = |author: usize, target: usize| {
            let answers = said.revocations.iter();
            answers
                .filter(|((_, revoker), _)| *revoker == author)
                .any(|(_, declined)| declined.contains(&target))
        };
        let certain: BTreeSet<(usize, usize)> = said
            .revocations
            .keys()
            .copied()
            .filter(|(author, target)| {
                trusted.contains(author) && !may_be_declined(*author, *target)
            })
            .collect();
        for (author, target) in &certain {
            assert!(
                revoked.contains(target),
                "{by} ignores that {author} revoked {target}: {:#?}",
                self.log
            );
        }
        for target in &revoked {
            let has_an_author = said.revocations.keys().any(|(author, other)| {
                let by_others = certain.iter().filter(|(certain, _)| certain != author);
                let out: Nodes = by_others.map(|(_, target)| *target).collect();
                other == target && !out.contains(author) && said.met(by, &out).contains(author)
            });
            assert!(
                has_an_author,
                "{by} believes somebody without a say about {target}: {:#?}",
                self.log
            );
        }
    }

    /// The same entries in another order, some of them late.
    fn check_order(&self, by: usize, random: &mut Random) {
        let mut entries: Vec<SignedEntry> = self.directories[by].newer_than(&Vec::new());
        random.shuffle(&mut entries);
        let mut other = Directory::new(self.ids[by]);
        for entry in entries {
            other.accept(entry).unwrap();
        }
        let same = &self.directories[by];
        assert!(other.trusted().eq(same.trusted()), "{:#?}", self.log);
        assert!(other.revoked().eq(same.revoked()), "{:#?}", self.log);
        assert!(other.live().eq(same.live()), "{:#?}", self.log);
    }
}

fn seeds() -> Range<u64> {
    let Ok(asked) = env::var(SEEDS_ENV) else {
        return SEEDS;
    };
    let (from, to) = asked.split_once("..").unwrap();
    from.parse().unwrap()..to.parse().unwrap()
}

#[test]
fn trust_means_the_same_in_any_group_and_order() {
    for seed in seeds() {
        let mut random = Random(seed);
        let size = 3 + random.below(4);
        let mut group = Group::new(size);
        group.log.push(format!("seed {seed}, {size} nodes"));
        for _ in 0..3 + random.below(14) {
            let one = random.below(size);
            let other = (one + 1 + random.below(size - 1)) % size;
            match random.below(10) {
                0..4 => {
                    group.log.push(format!("{one} lets {other} in"));
                    group.describe(one, other);
                    group.anchor(other, one);
                    group.pull(other, one, 0, &mut random);
                    group.pull(one, other, 0, &mut random);
                }
                4..6 => group.revoke(one, other, &mut random),
                _ => {
                    group.log.push(format!("{one} hears from {other}"));
                    let lost = 40 * random.below(2);
                    group.pull(one, other, lost, &mut random);
                }
            }
            for node in [one, other] {
                group.check(node);
            }
        }
        for node in 0..size {
            group.check_order(node, &mut random);
        }
    }
}
