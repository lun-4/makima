use std::collections::BTreeSet;

use ed25519_dalek::SigningKey;
use proptest::prelude::*;
use ukai_directory::{
    Body, Choices, Copy, Directory, Entry, EntryError, Key, Location, Node, NodeId, Project,
    SignedEntry, Stamp,
};

const NOW: u64 = 1_000_000;

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn id(seed: u8) -> NodeId {
    NodeId::of(&key(seed))
}

fn node(seed: u8) -> Key {
    Key::Node { node: id(seed) }
}

fn project(name: &str) -> Key {
    Key::Project {
        project: name.to_owned(),
    }
}

fn at(machine: u8, path: &str) -> Body {
    Body::Project(Project {
        name: path.to_owned(),
        primary: Location {
            machine: id(machine),
            path: path.to_owned(),
        },
        primary_created_by_ukai: false,
    })
}

/// A machine with its own directory. Device numbers are key seeds.
struct Device {
    seed: u8,
    directory: Directory,
}

impl Device {
    fn new(seed: u8) -> Self {
        Self {
            seed,
            directory: Directory::default(),
        }
    }

    fn founder(seed: u8) -> Self {
        let mut device = Self::new(seed);
        device.introduce(seed);
        device
    }

    fn write(&mut self, key_of: Key, body: Body, now: u64) {
        self.directory
            .write(key_of, body, &key(self.seed), now)
            .unwrap();
    }

    fn introduce(&mut self, seed: u8) {
        let entry = Body::Node(Node {
            name: format!("device {seed}"),
            introduced_by: id(self.seed),
            client_only: false,
        });
        self.write(node(seed), entry, NOW);
    }

    fn enroll(&mut self, seed: u8) -> Self {
        self.introduce(seed);
        let mut device = Self::new(seed);
        sync(self, &mut device);
        device
    }

    fn revoke(&mut self, seed: u8, choices: &Choices) {
        self.directory
            .revoke(id(seed), choices, &key(self.seed), NOW)
            .unwrap();
    }

    fn view(&self) -> Vec<(Key, Body)> {
        self.directory
            .live()
            .map(|(key, body)| (key.clone(), body.clone()))
            .collect()
    }
}

fn pull(to: &mut Device, from: &Device) {
    for entry in from.directory.newer_than(&to.directory.digest()) {
        to.directory.accept(entry).unwrap();
    }
}

fn sync(left: &mut Device, right: &mut Device) {
    pull(left, right);
    pull(right, left);
}

fn keeping(seeds: &[u8]) -> Choices {
    Choices {
        keep_nodes: seeds.iter().map(|seed| id(*seed)).collect(),
        ..Choices::default()
    }
}

#[test]
fn directory_merge() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    desk.write(project("p"), at(1, "/old"), NOW);
    laptop.write(project("p"), at(2, "/new"), NOW + 5);
    sync(&mut desk, &mut laptop);
    assert_eq!(desk.directory.get(&project("p")), Some(&at(2, "/new")));
    desk.write(project("p"), Body::Tombstone, NOW);
    sync(&mut desk, &mut laptop);
    assert_eq!(laptop.directory.get(&project("p")), None);
}

#[test]
fn copies_made_at_once_on_two_machines_both_survive() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    for device in [&mut desk, &mut laptop] {
        let machine = id(device.seed);
        let copy = Body::Copy(Copy {
            path: "/copy".to_owned(),
            copied_at_ms: NOW,
            from: id(1),
            created_by_ukai: true,
        });
        let project = "p".to_owned();
        device.write(Key::Copy { project, machine }, copy, NOW);
    }
    sync(&mut desk, &mut laptop);
    let copies = |device: &Device| {
        let view = device.view();
        view.iter()
            .filter(|(key, _)| matches!(key, Key::Copy { .. }))
            .count()
    };
    assert_eq!((copies(&desk), copies(&laptop)), (2, 2));
}

#[test]
fn nodes_enrolled_with_a_common_member_trust_each_other() {
    let mut phone = Device::founder(1);
    let mut first = phone.enroll(2);
    let second = phone.enroll(3);
    assert!(!first.directory.trusts(id(3)));
    pull(&mut first, &phone);
    assert!(first.directory.trusts(id(3)) && second.directory.trusts(id(2)));
}

#[test]
fn a_revoked_node_is_out_everywhere_and_cannot_come_back() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    desk.revoke(2, &Choices::default());
    phone.write(node(2), Body::Tombstone, NOW * 9);
    let comeback = Body::Node(Node {
        name: "me again".to_owned(),
        introduced_by: id(2),
        client_only: false,
    });
    phone.write(node(2), comeback, NOW * 9);
    phone.write(project("p"), at(2, "/evil"), NOW * 9);
    sync(&mut laptop, &mut phone);
    sync(&mut laptop, &mut desk);
    // As if it was written long before anybody revoked the phone.
    let backdated = Entry {
        key: project("backdated"),
        author: id(2),
        stamp: Stamp::default(),
        body: at(2, "/evil"),
    };
    let backdated = SignedEntry::sign(&backdated, &key(2)).unwrap();
    for device in [&mut laptop, &mut desk] {
        let _ = device.directory.accept(backdated.clone());
        assert!(!device.directory.trusts(id(2)));
        assert_eq!(device.directory.get(&project("p")), None);
        assert_eq!(device.directory.get(&project("backdated")), None);
    }
    desk.introduce(2);
    assert!(
        !desk.directory.trusts(id(2)),
        "a revoked id was enrolled again"
    );
}

#[test]
fn an_entry_a_revoked_node_overwrote_comes_back() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    desk.write(project("p"), at(1, "/good"), NOW);
    sync(&mut desk, &mut phone);
    laptop.revoke(2, &Choices::default());
    phone.write(project("p"), at(2, "/evil"), NOW + 9);
    sync(&mut desk, &mut phone);
    assert_eq!(desk.directory.get(&project("p")), Some(&at(2, "/evil")));
    sync(&mut desk, &mut laptop);
    assert_eq!(desk.directory.get(&project("p")), Some(&at(1, "/good")));
    assert_eq!(desk.view(), laptop.view());
}

#[test]
fn what_the_user_keeps_outlives_the_node_that_wrote_it() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut tablet = phone.enroll(3);
    let _watch = phone.enroll(4);
    phone.write(project("p"), at(2, "/kept"), NOW);
    phone.write(project("gone"), Body::Tombstone, NOW);
    sync(&mut desk, &mut phone);
    let mut introduced = desk
        .directory
        .impact(id(2), id(1), &BTreeSet::new())
        .introduced;
    introduced.sort();
    let mut expected = [id(3), id(4)];
    expected.sort();
    assert_eq!(introduced, expected);
    desk.revoke(2, &keeping(&[3]));
    assert!(desk.directory.trusts(id(3)) && desk.directory.is_revoked(id(4)));
    let newcomer = desk.enroll(5);
    assert!(newcomer.directory.is_revoked(id(2)));
    assert!(newcomer.directory.trusts(id(3)));
    assert_eq!(newcomer.directory.get(&project("p")), Some(&at(2, "/kept")));
    sync(&mut desk, &mut tablet);
    assert_eq!(tablet.view(), desk.view());
}

/// Its clock is ahead, or it writes its entry again later.
#[test]
fn a_node_cannot_claim_that_nobody_introduced_it() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut tablet = phone.enroll(3);
    let itself = Body::Node(Node {
        name: "tablet".to_owned(),
        introduced_by: id(3),
        client_only: false,
    });
    tablet.write(node(3), itself, NOW * 9);
    sync(&mut desk, &mut phone);
    sync(&mut desk, &mut tablet);
    assert_eq!(
        desk.directory
            .impact(id(2), id(1), &BTreeSet::new())
            .introduced,
        [id(3)]
    );
    desk.revoke(2, &Choices::default());
    assert!(desk.directory.is_revoked(id(3)));
}

#[test]
fn revoking_a_revoker_keeps_its_revocations_unless_declined() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    desk.introduce(3);
    desk.introduce(4);
    laptop.directory = Directory::default();
    pull(&mut laptop, &desk);
    laptop.write(project("old"), at(2, "/x"), NOW);
    sync(&mut desk, &mut laptop);
    // It is away from here on, and still has the project.
    let mut away = desk.enroll(6);
    assert_eq!(away.directory.get(&project("old")), Some(&at(2, "/x")));
    laptop.revoke(3, &Choices::default());
    laptop.revoke(4, &Choices::default());
    laptop.write(project("old"), Body::Tombstone, NOW);
    sync(&mut desk, &mut laptop);
    assert!(!desk.directory.trusts(id(3)) && !desk.directory.trusts(id(4)));
    let impact = desk.directory.impact(id(2), id(1), &BTreeSet::new());
    assert_eq!(BTreeSet::from_iter(impact.revoked), [id(3), id(4)].into());
    let choices = Choices {
        decline_revocations: [id(4)].into(),
        ..Choices::default()
    };
    desk.revoke(2, &choices);
    let newcomer = desk.enroll(5);
    sync(&mut desk, &mut away);
    for device in [&desk, &newcomer, &away] {
        assert!(device.directory.is_revoked(id(3)), "the phone came back");
        assert!(device.directory.trusts(id(4)), "a declined revocation held");
        assert_eq!(device.directory.get(&project("old")), None);
    }
}

/// The desk let the laptop in, and the phone the tablet, which threw the laptop and the camera out.
fn revoked_by_a_tablet_that_a_phone_let_in() -> Device {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    desk.introduce(4);
    sync(&mut desk, &mut phone);
    let mut tablet = phone.enroll(3);
    phone.introduce(5);
    sync(&mut phone, &mut tablet);
    tablet.write(project("p"), at(4, "/kept"), NOW);
    tablet.revoke(4, &Choices::default());
    tablet.revoke(5, &Choices::default());
    sync(&mut phone, &mut tablet);
    sync(&mut desk, &mut phone);
    assert!(desk.directory.is_revoked(id(4)) && desk.directory.is_revoked(id(5)));
    desk
}

#[test]
fn an_impact_names_what_everybody_who_leaves_had_revoked() {
    let mut desk = revoked_by_a_tablet_that_a_phone_let_in();
    let impact = desk.directory.impact(id(2), id(1), &BTreeSet::new());
    // The camera came in through the phone, so it goes with it like the tablet.
    assert_eq!(
        BTreeSet::from_iter(impact.introduced),
        [id(3), id(5)].into()
    );
    assert_eq!(impact.revoked, [id(4)]);

    let choices = Choices {
        decline_revocations: [id(4)].into(),
        ..Choices::default()
    };
    desk.revoke(2, &choices);
    let newcomer = desk.enroll(6);
    for device in [&desk, &newcomer] {
        assert!(device.directory.trusts(id(4)), "declined, and still out");
        for gone in [2, 3, 5] {
            assert!(device.directory.is_revoked(id(gone)));
        }
        assert_eq!(device.directory.get(&project("p")), Some(&at(4, "/kept")));
    }
}

#[test]
fn whoever_is_kept_changes_what_is_left_to_decide() {
    let mut desk = revoked_by_a_tablet_that_a_phone_let_in();
    // The tablet stays, and so does what it revoked.
    let impact = desk.directory.impact(id(2), id(1), &[id(3)].into());
    assert_eq!(impact.introduced, [id(3)]);
    assert!(impact.revoked.is_empty(), "{impact:?}");
    // The camera was let in by the phone and thrown out by the tablet. To keep it is enough.
    let kept = [id(5)];
    let impact = desk.directory.impact(id(2), id(1), &kept.into());
    assert_eq!(
        BTreeSet::from_iter(impact.introduced),
        [id(3), id(5)].into()
    );
    assert_eq!(impact.revoked, [id(4)]);
    desk.revoke(2, &keeping(&[5]));
    assert!(desk.directory.trusts(id(5)));
    assert!(desk.directory.is_revoked(id(3)) && desk.directory.is_revoked(id(4)));
}

#[test]
fn nodes_that_revoke_each_other_unaware_are_both_out() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut third = desk.enroll(3);
    let mut fourth = desk.enroll(4);
    desk.revoke(2, &Choices::default());
    phone.revoke(1, &keeping(&[3, 4]));
    pull(&mut third, &desk);
    pull(&mut third, &phone);
    pull(&mut fourth, &phone);
    pull(&mut fourth, &desk);
    for device in [&third, &fourth] {
        assert!(device.directory.is_revoked(id(1)) && device.directory.is_revoked(id(2)));
    }
    assert_eq!(third.view(), fourth.view());
}

#[test]
fn a_stolen_phone_that_threw_everyone_out_is_the_one_that_leaves() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    desk.write(project("p"), at(1, "/mine"), NOW);
    sync(&mut desk, &mut phone);
    phone.revoke(1, &Choices::default());
    phone.revoke(3, &Choices::default());
    sync(&mut laptop, &mut phone);
    sync(&mut desk, &mut phone);
    assert!(desk.directory.is_revoked(id(1)) && desk.directory.is_revoked(id(3)));

    assert_eq!(
        desk.directory
            .impact(id(2), id(1), &BTreeSet::new())
            .revoked,
        [id(3)]
    );
    let choices = Choices {
        decline_revocations: [id(3)].into(),
        ..Choices::default()
    };
    desk.revoke(2, &choices);
    phone.write(project("p"), at(2, "/evil"), NOW * 9);
    pull(&mut laptop, &phone);
    pull(&mut laptop, &desk);
    let newcomer = desk.enroll(4);
    pull(&mut laptop, &desk);
    for device in [&desk, &laptop, &newcomer] {
        assert!(device.directory.is_revoked(id(2)));
        assert!(device.directory.trusts(id(1)) && device.directory.trusts(id(3)));
        assert_eq!(device.directory.get(&project("p")), Some(&at(1, "/mine")));
    }
}

#[test]
fn a_revoked_node_cannot_decline_its_way_back() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    laptop.revoke(2, &Choices::default());
    desk.revoke(2, &Choices::default());
    pull(&mut phone, &desk);
    phone.revoke(1, &keeping(&[3]));
    pull(&mut laptop, &phone);
    pull(&mut laptop, &desk);
    assert!(laptop.directory.is_revoked(id(2)));
    assert!(laptop.directory.trusts(id(1)) && laptop.directory.trusts(id(3)));
}

#[test]
fn declining_each_other_leaves_both_out() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    phone.revoke(1, &keeping(&[3]));
    pull(&mut desk, &phone);
    desk.revoke(2, &Choices::default());
    pull(&mut phone, &desk);
    phone.revoke(1, &keeping(&[3]));
    pull(&mut laptop, &phone);
    pull(&mut laptop, &desk);
    assert!(laptop.directory.is_revoked(id(1)) && laptop.directory.is_revoked(id(2)));
}

#[test]
fn a_decline_falls_with_the_node_that_made_it() {
    let mut desk = Device::founder(1);
    let mut second = desk.enroll(2);
    let mut third = desk.enroll(3);
    desk.introduce(4);
    sync(&mut desk, &mut third);
    third.revoke(4, &Choices::default());
    sync(&mut second, &mut third);
    let declining = Choices {
        decline_revocations: [id(4)].into(),
        ..Choices::default()
    };
    second.revoke(3, &declining);
    assert!(second.directory.trusts(id(4)));
    pull(&mut desk, &second);
    let restoring = Choices {
        decline_revocations: [id(3)].into(),
        ..Choices::default()
    };
    desk.revoke(2, &restoring);
    assert!(desk.directory.trusts(id(3)));
    assert!(desk.directory.is_revoked(id(4)));
}

#[test]
fn revoking_twice_takes_over_nothing_written_in_between() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    laptop.revoke(2, &Choices::default());
    phone.write(project("p"), at(2, "/evil"), NOW * 9);
    pull(&mut desk, &phone);
    pull(&mut desk, &laptop);
    desk.revoke(2, &Choices::default());
    assert_eq!(desk.directory.get(&project("p")), None);
}

#[test]
fn forged_entries_are_refused() {
    let forged = |entry: &Entry, signer: u8| {
        let signed = SignedEntry::sign(entry, &key(signer)).unwrap();
        Directory::default().accept(signed).unwrap_err()
    };
    let mut entry = Entry {
        key: node(3),
        body: Body::Node(Node {
            name: "tablet".to_owned(),
            introduced_by: id(1),
            client_only: false,
        }),
        stamp: Stamp::default(),
        author: id(1),
    };
    assert!(matches!(forged(&entry, 2), EntryError::BadSignature));
    entry.author = id(2);
    assert!(matches!(forged(&entry, 2), EntryError::ForgedIntroduction));
    entry.body = at(1, "/x");
    assert!(matches!(forged(&entry, 2), EntryError::WrongBody));
}

#[derive(Clone, Debug)]
enum Op {
    Write {
        by: usize,
        project: u8,
        remove: bool,
        late: u64,
    },
    Introduce {
        by: usize,
        seed: u8,
    },
    Revoke {
        by: usize,
        target: usize,
        keep: Vec<u8>,
    },
    Pull {
        to: usize,
        from: usize,
    },
}

const DEVICES: usize = 5;

fn op() -> impl Strategy<Value = Op> {
    let device = 0..DEVICES;
    prop_oneof![
        4 => (device.clone(), 0u8..3, any::<bool>(), 0u64..50)
            .prop_map(|(by, project, remove, late)| Op::Write { by, project, remove, late }),
        1 => (device.clone(), 1u8..8).prop_map(|(by, seed)| Op::Introduce { by, seed }),
        2 => (device.clone(), device.clone(), prop::collection::vec(1u8..8, 0..3))
            .prop_map(|(by, target, keep)| Op::Revoke { by, target, keep }),
        5 => (device.clone(), device).prop_map(|(to, from)| Op::Pull { to, from }),
    ]
}

proptest! {
    /// Whatever happens and in whatever order it spreads, the same entries give the same view.
    #[test]
    fn directories_converge(ops in prop::collection::vec(op(), 0..40), order in any::<u64>()) {
        let mut founder = Device::founder(1);
        for seed in 2..=5 {
            founder.introduce(seed);
        }
        let mut devices: Vec<Device> = (1..=5).map(Device::new).collect();
        for device in &mut devices {
            pull(device, &founder);
        }
        for op in ops {
            match op {
                Op::Write { by, project: name, remove, late } => {
                    let body = if remove { Body::Tombstone } else { at(1, &late.to_string()) };
                    devices[by].write(project(&name.to_string()), body, NOW + late);
                }
                Op::Introduce { by, seed } => devices[by].introduce(seed),
                Op::Revoke { by, target, keep } if by != target => {
                    let seed = devices[target].seed;
                    let choices = Choices {
                        decline_revocations: keep.iter().map(|seed| id(*seed)).collect(),
                        ..keeping(&keep)
                    };
                    let before = devices[by].directory.impact(id(seed), id(devices[by].seed), &choices.keep_nodes);
                    devices[by].revoke(seed, &choices);
                    // What a revoked node decides does not count.
                    let counts = !devices[by].directory.is_revoked(id(devices[by].seed));
                    let decided = before.introduced.iter().chain(&before.revoked);
                    for node in decided {
                        let spared = choices.keep_nodes.contains(node)
                            || choices.decline_revocations.contains(node);
                        prop_assert!(!counts || spared || devices[by].directory.is_revoked(*node));
                    }
                }
                Op::Pull { to, from } if to != from => {
                    let entries = devices[from].directory.newer_than(&devices[to].directory.digest());
                    for entry in entries {
                        devices[to].directory.accept(entry).unwrap();
                    }
                }
                Op::Revoke { .. } | Op::Pull { .. } => {}
            }
        }
        let mut everything: Vec<SignedEntry> = devices
            .iter()
            .flat_map(|device| device.directory.newer_than(&Vec::new()))
            .collect();
        let mut forward = Device::new(9);
        for entry in everything.clone() {
            forward.directory.accept(entry).unwrap();
        }
        let length = everything.len().max(1);
        everything.rotate_left(usize::try_from(order % length as u64).unwrap());
        everything.reverse();
        let mut backward = Device::new(9);
        for entry in everything {
            backward.directory.accept(entry).unwrap();
        }
        prop_assert_eq!(forward.view(), backward.view());
        for device in &mut devices {
            pull(device, &forward);
            prop_assert_eq!(device.view(), forward.view());
        }
        for (key, _) in forward.directory.live() {
            if let Key::Node { node } = key {
                prop_assert!(!forward.directory.is_revoked(*node));
            }
        }
    }
}
