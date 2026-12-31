//! Random groups against a second reading of the rules. Nothing here asks a directory what it
//! thinks: each node's facts come from the history of what it did and heard, and the answers from
//! the rules below. Only then are they compared.
//!
//! What a node can say is that it let somebody in, that it came in through somebody, that somebody
//! is out, and what it is itself. Whoever hears something keeps it, and the last word of a node
//! about another one replaces its earlier ones. "I" is the node whose directory it is.
//!
//! 1. *Trust.* A step leads from a node to whoever it let in or came in through. I trust whoever I
//!    can get to by steps that never touch somebody who is out. A node may take a step because
//!    another one asked it to, and I can go there only once I can get to whoever asked. Every node
//!    says itself whether it is a phone. A node that said both is a phone, and so is a node that said
//!    nothing. From a phone no step leads on.
//! 2. *Say.* "X is out" counts if its author has a say: nobody else's word that counts says the
//!    author is out, and I can get to the author, not only as a phone, without touching anybody who is out by the word of
//!    others than the author. What the author said itself is not in its own way. If somebody threw
//!    me out and that does not count any more, what I had said counts again.
//! 3. *Circles.* When words decide about each other in a circle, all of them count.
//! 4. *Declining.* Whoever says that X is out can decline what X said about others, which then does
//!    not count. A decline is part of the word it came with: it does not hold if somebody else
//!    declined that word. Of declines that are against each other in a circle none holds. One whose
//!    author turns out to have no say is struck, and everything is looked at again without it.
//! 5. *Leaving.* When I say that X is out, X and whoever leaves with it fall silent. Whoever they had
//!    thrown out stays out by my word and is silent too, unless I decline that or keep it, and I am
//!    never one of them. Whoever I could get to before and cannot any more leaves as well, also if
//!    it was thrown out. This goes on until nobody is left behind. "Before" means by the word of
//!    everybody who is not silent, with mine that those are out and that I let in whom I keep.
//! 6. *Staying out.* Whoever is out before I say something is out after it, unless I decline that or
//!    keep it: if somebody would be back because of what I say, it stays out by my word as in 5. The
//!    same goes for everybody who had thrown me out, if one of them would succeed now.
//! 7. *Keeping.* I let those in that would leave and that I keep, and whomever those that leave had
//!    let in, or had others let in, and who stays. Nobody asked me to.
//! 8. *Holding on.* I come in through nobody new by this. Whoever I get to only through those that
//!    leave leaves with them, also whom they had come in through, unless I keep it.
//! 9. *Memory.* What I declined about X once stays declined when I say again that X is out, and so
//!    does that X threw me out.
//! 10. *Refusal.* If what I say would put me out, nothing happens. That takes a choice of mine, or
//!     somebody who threw me out and declined what I had said about it: then we decline each other,
//!     and nobody else is left to say who of us is right.
//! 11. *Cut off.* What others say never has me come in through somebody new. If I came in through
//!     somebody and trust none of those any more, and did not throw all of them out myself, I am
//!     cut off: whoever threw them out and let me in may be a friend of the thief. Only the user
//!     lets me in again.
//! 12. *Ties.* Of two words with the same stamp that one node said about the same, the one whose
//!     hash is larger counts. What a node says it is stays, whatever it says after it.
//!
//! The seeds are fixed, so a run that passes always passes. `UKAI_MODEL_SEEDS=5000..90000` tries
//! others.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ops::Range;

use ed25519_dalek::SigningKey;
use ukai_directory::{
    Body, Choices, Directory, Entry, EntryError, EntryHash, Key, Node, NodeId, SignedEntry,
};

const SEEDS_ENV: &str = "UKAI_MODEL_SEEDS";
const SEEDS: Range<u64> = 0..2500;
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

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Verb {
    LetIn,
    CameThrough,
    ThrewOut,
    /// Of itself.
    IsAPhone,
    IsAMachine,
}

/// Who said it, what, and about whom.
type Saying = (usize, Verb, usize);

#[derive(Clone, Default)]
struct Said {
    time: u64,
    /// Whose words are declined, or for a step who asked for it, if anybody did.
    with: Nodes,
    /// Of a word that has a twin with the same time, as in rule 12.
    hash: Option<EntryHash>,
}

impl Said {
    fn rank(&self) -> (u64, Option<EntryHash>) {
        (self.time, self.hash)
    }
}

impl Said {
    fn with(nodes: Nodes) -> Self {
        Self {
            with: nodes,
            ..Self::default()
        }
    }
}

/// Everything that one node heard and said.
#[derive(Clone, Default)]
struct Facts(BTreeMap<Saying, Said>);

/// Whom I can get to.
#[derive(Clone, Default)]
struct Met {
    all: Nodes,
    /// Not only as a phone.
    machines: Nodes,
}

/// What is not decided yet, and how the rest was.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Verdict {
    Open,
    Holds,
    Falls,
}

/// Decides one after the other until nothing more can be decided.
fn decide<T: Copy + Ord>(
    cases: impl IntoIterator<Item = T>,
    look: impl Fn(T, &BTreeMap<T, Verdict>) -> Verdict,
) -> BTreeMap<T, Verdict> {
    let mut verdicts: BTreeMap<T, Verdict> = cases
        .into_iter()
        .map(|case| (case, Verdict::Open))
        .collect();
    loop {
        let mut open = verdicts.iter().filter(|(_, is)| **is == Verdict::Open);
        let decided = open.find_map(|(case, _)| {
            let verdict = look(*case, &verdicts);
            (verdict != Verdict::Open).then_some((*case, verdict))
        });
        match decided {
            Some((case, verdict)) => verdicts.insert(case, verdict),
            None => return verdicts,
        };
    }
}

impl Facts {
    /// Rule 12.
    fn hear(&mut self, saying: Saying, said: Said) {
        let known = self.0.get(&saying);
        if known.is_none_or(|known| known.rank() < said.rank()) {
            self.0.insert(saying, said);
        }
    }

    fn said(&self, verb: Verb) -> impl Iterator<Item = (usize, usize)> + '_ {
        let sayings = self.0.keys().filter(move |(_, said, _)| *said == verb);
        sayings.map(|(by, _, about)| (*by, *about))
    }

    fn by(&self, verb: Verb, author: usize) -> Nodes {
        let said = self.said(verb).filter(|(by, _)| *by == author);
        said.map(|(_, about)| about).collect()
    }

    fn has(&self, by: usize, verb: Verb, about: usize) -> bool {
        self.0.contains_key(&(by, verb, about))
    }

    /// Whom `node` came in through, unless somebody who is `out` asked for that.
    /// The steps that somebody whom I `met` took and that are open to me, and whether they lead to
    /// a phone.
    fn steps<'a>(&'a self, met: &'a Met) -> impl Iterator<Item = (usize, bool)> + 'a {
        let steps = self.0.iter().filter(|((from, verb, _), said)| {
            matches!(verb, Verb::LetIn | Verb::CameThrough)
                && met.machines.contains(from)
                && said.with.is_subset(&met.all)
        });
        steps.map(|((_, _, to), _)| (*to, self.is_phone(*to)))
    }

    fn is_phone(&self, node: usize) -> bool {
        self.has(node, Verb::IsAPhone, node) || !self.has(node, Verb::IsAMachine, node)
    }

    /// Rule 1: whoever I can get to without touching those who are `out`.
    fn reach(&self, me: usize, out: &Nodes) -> Met {
        let mut met = Met {
            all: Nodes::from([me]),
            machines: Nodes::from([me]),
        };
        loop {
            let mut next = met.clone();
            for (to, is_phone) in self.steps(&met).filter(|(to, _)| !out.contains(to)) {
                next.all.insert(to);
                if !is_phone {
                    next.machines.insert(to);
                }
            }
            if (next.all.len(), next.machines.len()) == (met.all.len(), met.machines.len()) {
                return met;
            }
            met = next;
        }
    }

    /// Rule 2, if the `words` are those that count.
    fn has_a_say(&self, me: usize, author: usize, words: &BTreeSet<(usize, usize)>) -> bool {
        let others = words.iter().filter(|(by, _)| *by != author);
        let out: Nodes = others.map(|(_, target)| *target).collect();
        !out.contains(&author) && self.reach(me, &out).machines.contains(&author)
    }

    /// Who is out.
    fn out(&self, me: usize) -> Nodes {
        let counts = self.counts(me).into_iter();
        counts.map(|(_, target)| target).collect()
    }

    /// Rules 2 to 4: the words that count.
    fn counts(&self, me: usize) -> BTreeSet<(usize, usize)> {
        let words: BTreeSet<(usize, usize)> = self.said(Verb::ThrewOut).collect();
        let mut declines: BTreeSet<(usize, usize, usize)> = BTreeSet::new();
        for (by, author) in &words {
            let about = self.0[&(*by, Verb::ThrewOut, *author)]
                .with
                .iter()
                .filter(|target| words.contains(&(*author, **target)));
            declines.extend(about.map(|target| (*by, *author, *target)));
        }
        loop {
            let held = decide(declines.iter().copied(), |(by, author, _), known| {
                let against = known
                    .iter()
                    .filter(|((_, other, word), _)| (*other, *word) == (by, author));
                let against: Vec<Verdict> = against.map(|(_, is)| *is).collect();
                if against.contains(&Verdict::Holds) {
                    Verdict::Falls
                } else if against.iter().all(|is| *is == Verdict::Falls) {
                    Verdict::Holds
                } else {
                    Verdict::Open
                }
            });
            let held: Vec<(usize, usize, usize)> = declines
                .iter()
                .copied()
                .filter(|decline| held[decline] == Verdict::Holds)
                .collect();
            let is_void =
                |word: &(usize, usize)| held.iter().any(|(_, by, about)| (*by, *about) == *word);
            let counts = decide(
                words.iter().copied().filter(|word| !is_void(word)),
                |(author, _), known| {
                    let that = |wanted: &dyn Fn(Verdict) -> bool| {
                        let words = known.iter().filter(|(_, is)| wanted(**is));
                        words
                            .map(|(word, _)| *word)
                            .collect::<BTreeSet<(usize, usize)>>()
                    };
                    let at_least = that(&|is| is == Verdict::Holds);
                    let at_most = that(&|is| is != Verdict::Falls);
                    if self.has_a_say(me, author, &at_most) {
                        Verdict::Holds
                    } else if !self.has_a_say(me, author, &at_least) {
                        Verdict::Falls
                    } else {
                        Verdict::Open
                    }
                },
            );
            let counts = counts.into_iter().filter(|(_, is)| *is != Verdict::Falls);
            let counts: BTreeSet<(usize, usize)> = counts.map(|(word, _)| word).collect();
            let struck = held
                .iter()
                .find(|(by, ..)| !self.has_a_say(me, *by, &counts));
            match struck {
                Some(decline) => declines.remove(decline),
                None => return counts,
            };
        }
    }

    fn trusted(&self, me: usize) -> Nodes {
        let out = self.out(me);
        &self.reach(me, &out).all - &out
    }

    fn without_words_of(&self, silent: &Nodes) -> Self {
        let mut rest = self.clone();
        rest.0
            .retain(|(by, verb, _), _| *verb != Verb::ThrewOut || !silent.contains(by));
        rest
    }

    /// Who is out by the word of others once I say that the `silent` are.
    fn with_words(&self, me: usize, silent: &Nodes) -> (Nodes, Self) {
        let mut then = self.clone();
        let mut mine = BTreeSet::new();
        for node in silent {
            if !self.has(me, Verb::ThrewOut, *node) {
                then.0.insert((me, Verb::ThrewOut, *node), Said::default());
                mine.insert((me, *node));
            }
        }
        let by_others = &then.counts(me) - &mine;
        (
            by_others.into_iter().map(|(_, target)| target).collect(),
            then,
        )
    }

    /// Rule 5, while the `held` stay out by my word anyway.
    fn leaving(
        &self,
        me: usize,
        node: usize,
        keep: &Nodes,
        spared: &Nodes,
        held: &Nodes,
    ) -> Leaving {
        let is_out = self.out(me);
        let mut leave = Nodes::from([node]);
        loop {
            let theirs = self.said(Verb::ThrewOut);
            let theirs = theirs.filter(|(by, about)| leave.contains(by) && is_out.contains(about));
            let theirs: Nodes = theirs.map(|(_, about)| about).collect();
            let thrown_out = &(&theirs | held) - &leave;
            let stay_out = &(&thrown_out - spared) - &Nodes::from([me]);
            let silent = &leave | &stay_out;

            let quiet = self.without_words_of(&silent);
            let mut then = quiet.clone();
            for node in keep {
                then.0.insert((me, Verb::LetIn, *node), Said::default());
            }
            let by_others = then.with_words(me, &silent).0;

            let lost = |out: &Nodes| -> Nodes {
                let mut had = self.reach(me, &(&by_others - &leave)).all;
                had.remove(&me);
                let mut then = self.clone();
                for node in keep.difference(&by_others) {
                    then.0.insert((me, Verb::LetIn, *node), Said::default());
                }
                &(&had - &then.reach(me, out).all) - out
            };
            let gone = &by_others | &leave;
            let all_out = &gone | &stay_out;
            let left_behind = &lost(&gone) | &lost(&all_out);
            if left_behind.is_empty() {
                return Leaving {
                    leave,
                    thrown_out,
                    stay_out,
                    by_others,
                };
            }
            leave.extend(left_behind);
        }
    }

    /// Rule 6: who leaves, and what I say then.
    fn saying(&self, me: usize, node: usize, keep: &Nodes, spared: &Nodes) -> (Leaving, Says) {
        let was_out = self.out(me);
        let mut held = Nodes::new();
        loop {
            let leaving = self.leaving(me, node, keep, spared, &held);
            let says = self.says(me, keep, &leaving);
            let mut then = self.clone();
            for ((verb, about), said) in &says {
                then.0.insert((me, *verb, *about), said.clone());
            }
            let is_out = then.out(me);
            let mut back = &was_out - &is_out;
            if is_out.contains(&me) && !was_out.contains(&me) {
                let words = self.said(Verb::ThrewOut);
                back.extend(words.filter(|(_, about)| *about == me).map(|(by, _)| by));
            }
            back = &(&back - spared) - &Nodes::from([me]);
            if back.is_subset(&held) {
                return (leaving, says);
            }
            held.extend(back);
        }
    }

    /// Rules 7 to 9.
    fn says(&self, me: usize, keep: &Nodes, leaving: &Leaving) -> Says {
        let Leaving {
            leave,
            thrown_out,
            stay_out,
            by_others,
        } = leaving;
        let mut says = Says::new();
        let out = by_others | stay_out;
        let heard = self.reach(me, &out);
        for (by, about) in self.said(Verb::LetIn) {
            let stays = about != me && !out.contains(&about) && !leave.contains(&about);
            let mut behind = self.0[&(by, Verb::LetIn, about)].with.clone();
            behind.insert(by);
            let is_heard = heard.machines.contains(&by) && behind.is_subset(&heard.all);
            if is_heard && !behind.is_disjoint(leave) && stays {
                says.insert((Verb::LetIn, about), Said::default());
            }
        }
        for node in keep - by_others {
            says.insert((Verb::LetIn, node), Said::default());
        }
        for target in leave | stay_out {
            let mut declined = match leave.contains(&target) {
                true => thrown_out - stay_out,
                false => Nodes::new(),
            };
            if let Some(before) = self.0.get(&(me, Verb::ThrewOut, target)) {
                declined.extend(&before.with);
            }
            if self.has(target, Verb::ThrewOut, me) {
                declined.insert(me);
            }
            says.insert((Verb::ThrewOut, target), Said::with(declined));
        }
        says
    }

    /// What the user is asked, and what is said once that is answered.
    fn revoking(&self, me: usize, node: usize, keep: &Nodes, decline: &Nodes) -> Revoking {
        let spared = decline | keep;
        let (all, _) = self.saying(me, node, &Nodes::new(), &spared);
        let would_leave = &all.leave - &Nodes::from([node]);
        let kept = keep & &would_leave;
        let (leaving, says) = self.saying(me, node, &kept, &spared);
        let Leaving {
            leave,
            thrown_out,
            by_others,
            ..
        } = leaving;
        let mut revoked = &(&thrown_out - keep) - &by_others;
        revoked.remove(&me);
        Revoking {
            introduced: &(&would_leave & &leave) | &(&kept - &by_others),
            revoked,
            says,
        }
    }

    /// Rule 11.
    fn is_cut_off(&self, me: usize) -> bool {
        let came = self.by(Verb::CameThrough, me);
        !came.is_empty()
            && !self.out(me).contains(&me)
            && came.is_disjoint(&self.trusted(me))
            && !came.is_subset(&self.by(Verb::ThrewOut, me))
    }
}

/// What I say of whom, and what I decline with it.
type Says = BTreeMap<(Verb, usize), Said>;

struct Leaving {
    leave: Nodes,
    thrown_out: Nodes,
    stay_out: Nodes,
    by_others: Nodes,
}

struct Revoking {
    introduced: Nodes,
    revoked: Nodes,
    says: Says,
}

/// A directory and what it should know.
struct Member {
    key: SigningKey,
    directory: Directory,
    facts: Facts,
}

struct Group {
    ids: Vec<NodeId>,
    members: Vec<Member>,
    time: u64,
    log: Vec<String>,
}

impl Group {
    fn new(size: usize, random: &mut Random) -> Self {
        let keys =
            (1..=size).map(|seed| SigningKey::from_bytes(&[u8::try_from(seed).unwrap(); 32]));
        let members: Vec<Member> = keys
            .map(|key| Member {
                directory: Directory::new(NodeId::of(&key)),
                facts: Facts::default(),
                key,
            })
            .collect();
        let mut group = Self {
            ids: members
                .iter()
                .map(|member| NodeId::of(&member.key))
                .collect(),
            members,
            time: 0,
            log: Vec::new(),
        };
        for node in 0..size {
            group.say(node, Verb::LetIn, node, None);
            if random.percent(80) {
                group.say_kind(node, false);
            }
        }
        group
    }

    /// What a node says it is. A changed program can say both.
    fn say_kind(&mut self, node: usize, is_phone: bool) {
        let Member { key, directory, .. } = &mut self.members[node];
        let body = Body::Kind {
            client_only: is_phone,
        };
        directory.write(Key::Kind, body, key, NOW).unwrap();
        let verb = if is_phone {
            Verb::IsAPhone
        } else {
            Verb::IsAMachine
        };
        self.note(node, verb, node, Said::default());
    }

    fn note(&mut self, by: usize, verb: Verb, about: usize, said: Said) {
        self.time += 1;
        let time = self.time;
        let facts = &mut self.members[by].facts;
        facts.0.insert((by, verb, about), Said { time, ..said });
    }

    /// Has a node say one thing, by itself or because another one asked.
    fn say(&mut self, by: usize, verb: Verb, about: usize, asker: Option<usize>) -> SignedEntry {
        let node = self.ids[about];
        let asked_by = asker.map(|asker| self.ids[asker]);
        let (key, body) = match verb {
            Verb::LetIn => {
                let body = Body::Node(Node {
                    name: format!("node {about}"),
                    introduced_by: self.ids[by],
                    asked_by,
                });
                (Key::Node { node }, body)
            }
            Verb::CameThrough => (Key::Anchor { node }, Body::Anchor { asked_by }),
            Verb::ThrewOut | Verb::IsAPhone | Verb::IsAMachine => {
                unreachable!("it says more than that")
            }
        };
        let Member {
            key: author,
            directory,
            ..
        } = &mut self.members[by];
        let signed = directory.write(key, body, author, NOW).unwrap();
        self.note(by, verb, about, Said::with(asker.into_iter().collect()));
        signed
    }

    /// A changed program lets `about` in twice with one stamp, and gives the second word to `to`
    /// alone.
    fn say_twice(&mut self, by: usize, about: usize, to: usize, random: &mut Random) {
        let size = self.ids.len();
        let [first, second] = [(); 2].map(|()| random.percent(50).then(|| random.below(size)));
        let mine = self.say(by, Verb::LetIn, about, first);
        let Entry {
            key, stamp, author, ..
        } = mine.verify().unwrap();
        let body = Body::Node(Node {
            name: format!("node {about}"),
            introduced_by: author,
            asked_by: second.map(|asker| self.ids[asker]),
        });
        let entry = Entry {
            key,
            body,
            stamp,
            author,
        };
        let theirs = SignedEntry::sign(&entry, &self.members[by].key).unwrap();
        let saying = (by, Verb::LetIn, about);
        let own = self.members[by].facts.0.get_mut(&saying).unwrap();
        own.hash = Some(mine.hash());
        let said = Said {
            time: own.time,
            with: second.into_iter().collect(),
            hash: Some(theirs.hash()),
        };
        let member = &mut self.members[to];
        member.directory.accept(theirs).unwrap();
        member.facts.hear(saying, said);
    }

    fn saying(&self, entry: &SignedEntry) -> Saying {
        let Entry {
            key, author, body, ..
        } = entry.verify().unwrap();
        let (verb, about) = match (key, body) {
            (Key::Node { node }, _) => (Verb::LetIn, node),
            (Key::Anchor { node }, _) => (Verb::CameThrough, node),
            (Key::Revocation { node }, _) => (Verb::ThrewOut, node),
            (Key::Kind, Body::Kind { client_only: true }) => (Verb::IsAPhone, author),
            (Key::Kind, _) => (Verb::IsAMachine, author),
            (Key::Project { .. } | Key::Copy { .. }, _) => unreachable!("nobody has one"),
        };
        (self.number(author), verb, self.number(about))
    }

    fn number(&self, id: NodeId) -> usize {
        self.ids.iter().position(|other| *other == id).unwrap()
    }

    fn numbers(&self, ids: impl IntoIterator<Item = NodeId>) -> Nodes {
        ids.into_iter().map(|id| self.number(id)).collect()
    }

    fn named(&self, nodes: &Nodes) -> BTreeSet<NodeId> {
        nodes.iter().map(|node| self.ids[*node]).collect()
    }

    fn pull(&mut self, to: usize, from: usize, lost: usize, random: &mut Random) {
        let digest = self.members[to].directory.digest();
        let entries = self.members[from].directory.newer_than(&digest);
        let mut entries: Vec<(Saying, SignedEntry)> = entries
            .into_iter()
            .map(|entry| (self.saying(&entry), entry))
            .collect();
        entries.sort_by_key(|(saying, _)| *saying);

        let (before, theirs) = (self.members[to].facts.clone(), &self.members[from].facts);
        let news = theirs.0.iter().filter(|(saying, said)| {
            let known = before.0.get(saying);
            known.is_none_or(|known| {
                known.time < said.time || known.time == said.time && known.hash != said.hash
            })
        });
        let news: Vec<(Saying, Said)> =
            news.map(|(saying, said)| (*saying, said.clone())).collect();
        let offered = entries.iter().map(|(saying, _)| saying);
        assert!(
            offered.eq(news.iter().map(|(saying, _)| saying)),
            "{:#?}",
            self.log
        );

        let mut heard: Vec<_> = entries.into_iter().zip(news).collect();
        random.shuffle(&mut heard);
        let member = &mut self.members[to];
        for ((_, entry), (saying, said)) in heard {
            if !random.percent(lost) {
                member.directory.accept(entry).unwrap();
                member.facts.hear(saying, said);
            }
        }
    }

    fn revoke(&mut self, by: usize, node: usize, random: &mut Random) {
        let others = (0..self.ids.len()).filter(|other| ![by, node].contains(other));
        let keep = random.some_of(others, 25);
        let facts = self.members[by].facts.clone();
        let asked = facts.revoking(by, node, &keep, &Nodes::new());
        let decline = random.some_of(asked.revoked, 40);
        let Revoking {
            introduced,
            revoked,
            says,
        } = facts.revoking(by, node, &keep, &decline);
        self.log.push(format!(
            "{by} revokes {node}, keeps {keep:?}, declines {decline:?}: {introduced:?} {revoked:?}"
        ));
        let choices = Choices {
            keep_nodes: self.named(&keep),
            decline_revocations: self.named(&decline),
        };
        let id = self.ids[node];
        let impact = self.members[by].directory.impact(id, &choices);
        assert_eq!(
            (
                self.numbers(impact.introduced),
                self.numbers(impact.revoked)
            ),
            (introduced.clone(), revoked.clone()),
            "the impact: {:#?}",
            self.log
        );
        let (trusted, was_out) = (facts.trusted(by), facts.out(by));
        for ((verb, about), said) in says {
            self.note(by, verb, about, said);
        }
        let Member {
            key,
            directory,
            facts: now,
        } = &mut self.members[by];
        let done = directory.revoke(id, &choices, key, NOW);
        let is_out = now.out(by);
        if is_out.contains(&by) && !was_out.contains(&by) {
            let declines_me = |(node, _): (usize, usize)| {
                let word = facts.0.get(&(node, Verb::ThrewOut, by));
                word.is_some_and(|word| word.with.contains(&node))
            };
            assert!(
                !keep.is_empty()
                    || !decline.is_empty()
                    || facts.said(Verb::ThrewOut).any(declines_me),
                "out by nobody's choice: {:#?}",
                self.log
            );
            assert!(matches!(done, Err(EntryError::OwnerOut)), "{:#?}", self.log);
            *now = facts;
            return;
        }
        done.unwrap();

        // The rules themselves have to do what the user is told, and no more than that.
        if is_out.contains(&by) {
            return;
        }
        let mut told = &(&introduced - &keep) | &(&revoked - &decline);
        told.insert(node);
        assert!(told.is_subset(&is_out), "not done: {:#?}", self.log);
        let back = &(&(&was_out - &is_out) - &(&keep | &decline)) - &Nodes::from([by]);
        assert!(
            back.is_empty() || was_out.contains(&by),
            "{back:?} are back: {:#?}",
            self.log
        );
        // What I had said before I was thrown out counts again, and nobody tells me that.
        if keep.is_empty() && decline.is_empty() && !was_out.contains(&by) {
            let lost = &trusted - &now.trusted(by);
            assert!(lost.is_subset(&told), "not told, {lost:?}: {:#?}", self.log);
        }
    }

    fn check(&self, by: usize) {
        let Member {
            directory, facts, ..
        } = &self.members[by];
        let (trusted, revoked) = (directory.trusted(), directory.revoked());
        assert_eq!(
            self.numbers(revoked),
            facts.out(by),
            "who is out for {by}: {:#?}",
            self.log
        );
        assert_eq!(
            self.numbers(trusted),
            facts.trusted(by),
            "whom {by} trusts: {:#?}",
            self.log
        );
        assert_eq!(
            directory.is_cut_off(),
            facts.is_cut_off(by),
            "whether {by} is cut off: {:#?}",
            self.log
        );
        let phones = directory.trusted().filter(|node| directory.is_phone(*node));
        let met = facts.reach(by, &facts.out(by));
        assert_eq!(
            self.numbers(phones),
            &met.all - &met.machines,
            "whom {by} takes for a phone: {:#?}",
            self.log
        );
    }

    /// The same entries in another order, some of them late.
    fn check_order(&self, by: usize, random: &mut Random) {
        let same = &self.members[by].directory;
        let mut entries: Vec<SignedEntry> = same.newer_than(&Vec::new());
        random.shuffle(&mut entries);
        let mut one_by_one = Directory::new(self.ids[by]);
        for entry in entries.clone() {
            one_by_one.accept(entry).unwrap();
        }
        let mut in_batches = Directory::new(self.ids[by]);
        let mut rest = entries.as_slice();
        while !rest.is_empty() {
            let (batch, later) = rest.split_at(1 + random.below(rest.len()));
            let news = in_batches.accept_all(batch.to_vec(), |error| panic!("{error}"));
            assert_eq!(news, batch, "{:#?}", self.log);
            rest = later;
        }
        for other in [one_by_one, in_batches] {
            assert!(other.trusted().eq(same.trusted()), "{:#?}", self.log);
            assert!(other.revoked().eq(same.revoked()), "{:#?}", self.log);
            assert!(other.live().eq(same.live()), "{:#?}", self.log);
            let phones = |of: &Directory| -> Vec<NodeId> {
                of.trusted().filter(|node| of.is_phone(*node)).collect()
            };
            assert_eq!(phones(&other), phones(same), "{:#?}", self.log);
        }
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
fn a_directory_follows_the_rules_in_any_group_and_order() {
    for seed in seeds() {
        let mut random = Random(seed);
        let size = 3 + random.below(4);
        let mut group = Group::new(size, &mut random);
        group.log.push(format!("seed {seed}, {size} nodes"));
        for _ in 0..3 + random.below(14) {
            let one = random.below(size);
            let other = (one + 1 + random.below(size - 1)) % size;
            match random.below(10) {
                0..4 => {
                    let [for_one, for_other] =
                        [(); 2].map(|()| random.percent(30).then(|| random.below(size)));
                    let is_phone = random.percent(25);
                    let facts = &group.members[other].facts;
                    let said = [Verb::IsAPhone, Verb::IsAMachine]
                        .map(|verb| facts.has(other, verb, other));
                    let is_new = !said[usize::from(!is_phone)];
                    if is_new && (said == [false; 2] || random.percent(10)) {
                        group
                            .log
                            .push(format!("{other} says it is a phone: {is_phone}"));
                        group.say_kind(other, is_phone);
                    }
                    group.log.push(format!(
                        "{one} lets {other} in, asked by {for_one:?} and {for_other:?}"
                    ));
                    group.say(one, Verb::LetIn, other, for_one);
                    group.say(other, Verb::CameThrough, one, for_other);
                    group.pull(other, one, 0, &mut random);
                    group.pull(one, other, 0, &mut random);
                }
                4..6 => group.revoke(one, other, &mut random),
                6 => {
                    let about = random.below(size);
                    group.log.push(format!(
                        "{one} lets {about} in twice at once, and tells {other} the second time"
                    ));
                    group.say_twice(one, about, other, &mut random);
                }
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
