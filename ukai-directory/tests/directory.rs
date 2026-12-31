use std::collections::BTreeSet;

use ed25519_dalek::{Signer, SigningKey};
use proptest::prelude::*;
use test_case::test_case;
use ukai_directory::{
    Body, Choices, Copy, Digest, Directory, Entry, EntryError, Key, Location, Node, NodeId,
    Project, SignedEntry, Stamp,
};

const NOW: u64 = 1_000_000;
/// The last millisecond that an entry may name.
const LAST_MS: u64 = 253_402_300_799_999;
const YEAR_2099_MS: u64 = 4_070_908_800_000;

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

/// What a device says it is, as it signed that when it made its key.
fn kind(seed: u8, client_only: bool) -> SignedEntry {
    let entry = Entry {
        key: Key::Kind,
        body: Body::Kind { client_only },
        stamp: Stamp {
            wall_ms: NOW,
            counter: 0,
        },
        author: id(seed),
    };
    SignedEntry::sign(&entry, &key(seed)).unwrap()
}

/// A machine with its own directory. Device numbers are key seeds.
struct Device {
    seed: u8,
    directory: Directory,
}

impl Device {
    fn new(seed: u8) -> Self {
        Self::of_kind(seed, false)
    }

    fn phone(seed: u8) -> Self {
        Self::of_kind(seed, true)
    }

    fn of_kind(seed: u8, client_only: bool) -> Self {
        let mut directory = Directory::new(id(seed));
        directory.accept(kind(seed, client_only)).unwrap();
        Self { seed, directory }
    }

    fn founder(seed: u8) -> Self {
        let mut device = Self::new(seed);
        device.describe_itself();
        device
    }

    fn write(&mut self, key_of: Key, body: Body, now: u64) {
        self.directory
            .write(key_of, body, &key(self.seed), now)
            .unwrap();
    }

    fn introduce(&mut self, seed: u8) {
        self.introduce_for(seed, None);
    }

    /// With what the phone signed, as its hello brings that.
    fn introduce_phone(&mut self, seed: u8) {
        self.directory.accept(kind(seed, true)).unwrap();
        self.let_in(seed, None);
    }

    fn introduce_for(&mut self, seed: u8, asker: Option<u8>) {
        self.directory.accept(kind(seed, false)).unwrap();
        self.let_in(seed, asker);
    }

    /// Says no more than every node can: who that is, and not what.
    fn let_in(&mut self, seed: u8, asker: Option<u8>) {
        let entry = Body::Node(Node {
            name: format!("device {seed}"),
            introduced_by: id(self.seed),
            asked_by: asker.map(id),
        });
        self.write(node(seed), entry, NOW);
    }

    fn enroll(&mut self, seed: u8) -> Self {
        self.introduce(seed);
        let mut device = Self::new(seed);
        pull(&mut device, self);
        device.anchor(self.seed);
        pull(self, &device);
        device
    }

    /// Trusts whoever let it in.
    fn anchor(&mut self, seed: u8) {
        self.write(
            Key::Anchor { node: id(seed) },
            Body::Anchor { asked_by: None },
            NOW,
        );
    }

    fn describe_itself(&mut self) {
        self.let_in(self.seed, None);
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

/// As a daemon takes what a peer has.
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
fn what_a_node_says_about_itself_is_no_reason_to_trust_it() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let mut stranger = Device::founder(3);
    stranger.write(project("p"), at(3, "/evil"), NOW);
    // The laptop is trusted, and passes on whatever it was told.
    pull(&mut laptop, &stranger);
    pull(&mut desk, &laptop);
    for device in [&desk, &laptop] {
        assert!(!device.directory.trusts(id(3)));
        assert_eq!(device.directory.get(&node(3)), None);
        assert_eq!(device.directory.get(&project("p")), None);
    }
    stranger.anchor(1);
    pull(&mut desk, &stranger);
    assert!(
        !desk.directory.trusts(id(3)),
        "it chose whom to trust itself"
    );
}

/// The desk revokes the phone before it has heard of the tablet that the phone let in.
#[test]
fn whoever_a_revoked_node_let_in_unheard_is_not_trusted() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    let mut tablet = phone.enroll(4);
    tablet.describe_itself();
    desk.revoke(2, &Choices::default());
    sync(&mut laptop, &mut tablet);
    assert!(laptop.directory.trusts(id(4)), "nobody told it yet");
    sync(&mut laptop, &mut desk);
    for device in [&desk, &laptop] {
        assert!(!device.directory.trusts(id(2)) && !device.directory.trusts(id(4)));
        assert!(device.directory.trusts(id(1)) && device.directory.trusts(id(3)));
        assert_eq!(device.directory.get(&node(4)), None);
    }
    // Nobody revoked the tablet itself, so the user can let it in again.
    desk.introduce(4);
    assert!(desk.directory.trusts(id(4)));
}

/// As if the phone had done it: both are out, until the user revokes the phone again.
#[test]
fn a_device_of_a_stolen_phone_cannot_throw_out_whoever_revokes_the_phone() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    let mut tablet = phone.enroll(4);
    tablet.revoke(1, &keeping(&[2]));
    desk.revoke(2, &Choices::default());
    sync(&mut laptop, &mut tablet);
    sync(&mut laptop, &mut desk);
    for device in [&desk, &laptop] {
        assert!(!device.directory.trusts(id(4)), "{}", device.seed);
    }
    let impact = desk.directory.impact(id(2), &Choices::default());
    assert_eq!(impact.introduced, [id(4)]);
    desk.revoke(2, &Choices::default());
    sync(&mut laptop, &mut desk);
    for device in [&desk, &laptop] {
        assert!(device.directory.is_revoked(id(4)));
        assert!(device.directory.trusts(id(1)) && device.directory.trusts(id(3)));
    }
}

/// The laptop came in there with a ticket, so only its anchor leads to that group's founder.
#[test]
fn a_founder_that_only_a_revoked_node_leads_to_has_no_say() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let _healthy = desk.enroll(3);
    let mut peer = desk.enroll(5);
    pull(&mut laptop, &desk);
    let mut founder = Device::founder(4);
    founder.introduce(2);
    pull(&mut laptop, &founder);
    laptop.anchor(4);
    pull(&mut founder, &laptop);
    founder.revoke(3, &Choices::default());
    pull(&mut laptop, &founder);
    pull(&mut peer, &laptop);
    assert!(peer.directory.is_revoked(id(3)), "nobody told it yet");
    desk.revoke(2, &Choices::default());
    sync(&mut desk, &mut peer);
    for device in [&desk, &peer] {
        assert!(!device.directory.trusts(id(4)));
        assert!(device.directory.trusts(id(3)), "{}", device.seed);
    }
}

/// Declining what the phone did brings the laptop back, and with it whoever only that leads to.
#[test]
fn an_impact_follows_what_the_user_declines() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    let _camera = laptop.enroll(4);
    sync(&mut desk, &mut laptop);
    pull(&mut phone, &desk);
    phone.revoke(3, &keeping(&[4]));
    sync(&mut desk, &mut phone);
    let impact = desk.directory.impact(id(2), &Choices::default());
    assert_eq!(
        (impact.introduced, impact.revoked),
        (vec![id(4)], vec![id(3)])
    );
    let declining = Choices {
        decline_revocations: [id(3)].into(),
        ..Choices::default()
    };
    let impact = desk.directory.impact(id(2), &declining);
    assert_eq!((impact.introduced, impact.revoked), (vec![], vec![id(3)]));
    desk.revoke(2, &declining);
    assert!(desk.directory.trusts(id(3)) && desk.directory.trusts(id(4)));
}

#[test]
fn a_machine_keeps_its_say_when_whoever_let_it_in_is_revoked() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    desk.introduce(3);
    pull(&mut phone, &desk);
    let mut tablet = phone.enroll(4);
    desk.revoke(2, &Choices::default());
    pull(&mut tablet, &desk);
    assert!(tablet.directory.is_revoked(id(2)));
    tablet.revoke(3, &Choices::default());
    assert!(tablet.directory.is_revoked(id(3)));
}

/// The desk signed for the tablet, but it was the phone that asked for the ticket.
#[test]
fn whoever_a_revoked_node_had_another_let_in_goes_with_it() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(3);
    desk.enroll(2);
    desk.introduce_for(4, Some(2));
    pull(&mut laptop, &desk);
    assert!(laptop.directory.trusts(id(4)));

    let mut keeper = Device {
        seed: 1,
        directory: desk.directory.clone(),
    };
    for (device, choices) in [
        (&mut desk, Choices::default()),
        (&mut keeper, keeping(&[4])),
    ] {
        let impact = device.directory.impact(id(2), &choices);
        assert_eq!(impact.introduced, [id(4)]);
        device.revoke(2, &choices);
        let mut other = Device {
            seed: 3,
            directory: laptop.directory.clone(),
        };
        pull(&mut other, device);
        let kept = !choices.keep_nodes.is_empty();
        for directory in [&device.directory, &other.directory] {
            assert!(!directory.trusts(id(2)));
            assert_eq!(directory.trusts(id(4)), kept);
        }
    }
}

/// Otherwise the thief would choose where the desk holds on once both are gone.
#[test]
fn a_machine_does_not_hold_on_where_a_revoked_node_led_it() {
    let mut desk = Device::founder(1);
    desk.enroll(2);
    let mut friend = Device::founder(4);
    let accomplice = friend.enroll(3);
    pull(&mut desk, &accomplice);
    let asked_by = Some(id(2));
    desk.write(Key::Anchor { node: id(3) }, Body::Anchor { asked_by }, NOW);
    assert!(desk.directory.trusts(id(3)) && desk.directory.trusts(id(4)));

    let impact = desk.directory.impact(id(2), &Choices::default());
    let introduced: BTreeSet<NodeId> = impact.introduced.into_iter().collect();
    assert_eq!(introduced, [id(3), id(4)].into());
    desk.revoke(2, &Choices::default());
    assert!(desk.directory.trusted().eq([id(1)]));
}

/// The thief enrolled a machine of its own at the stolen laptop, and the laptop at that machine.
/// The desk came in through the laptop alone.
fn laptop_with_a_second_machine() -> (Device, Device, Device) {
    let mut laptop = Device::founder(2);
    let mut desk = laptop.enroll(1);
    let mut second = laptop.enroll(3);
    second.introduce(2);
    pull(&mut laptop, &second);
    laptop.anchor(3);
    pull(&mut second, &laptop);
    pull(&mut desk, &laptop);
    assert!(desk.directory.trusts(id(3)));
    (laptop, desk, second)
}

#[test_case(&[], &[1] ; "unless kept")]
#[test_case(&[3], &[1, 3] ; "kept")]
fn whom_a_revoked_node_came_in_through_leaves_with_it(kept: &[u8], trusted: &[u8]) {
    let (_, mut desk, _) = laptop_with_a_second_machine();

    let impact = desk.directory.impact(id(2), &keeping(kept));
    assert_eq!(impact.introduced, [id(3)]);
    desk.revoke(2, &keeping(kept));
    let trusted: BTreeSet<NodeId> = trusted.iter().map(|seed| id(*seed)).collect();
    assert_eq!(desk.directory.trusted().collect::<BTreeSet<_>>(), trusted);
}

#[test]
fn a_machine_does_not_find_back_to_whom_a_revoked_node_came_in_through() {
    let (mut laptop, mut desk, _) = laptop_with_a_second_machine();
    let mut tablet = laptop.enroll(4);
    pull(&mut desk, &laptop);
    desk.revoke(2, &Choices::default());
    pull(&mut tablet, &desk);
    assert!(tablet.directory.is_revoked(id(2)));
    assert!(!tablet.directory.is_anchored_to(id(3), None));
}

/// Nodes of older versions write and read these.
#[test]
fn an_entry_that_nobody_asked_for_is_written_as_it_always_was() {
    let anchor = r#"{"type":"anchor"}"#;
    let body: Body = serde_json::from_str(anchor).unwrap();
    assert_eq!(body, Body::Anchor { asked_by: None });
    assert_eq!(serde_json::to_string(&body).unwrap(), anchor);
}

#[test]
fn two_groups_become_one_when_one_member_enrolls() {
    let mut desk = Device::founder(1);
    let mut tablet = desk.enroll(2);
    let mut laptop = Device::founder(3);
    let mut camera = laptop.enroll(4);
    desk.introduce(3);
    pull(&mut laptop, &desk);
    laptop.anchor(1);
    pull(&mut desk, &laptop);
    pull(&mut tablet, &desk);
    pull(&mut camera, &laptop);
    for device in [&desk, &tablet, &laptop, &camera] {
        for seed in 1..=4 {
            assert!(device.directory.trusts(id(seed)), "{} {seed}", device.seed);
        }
        assert_eq!(device.view(), desk.view());
    }
}

/// The machine that revoked whom the tablet came in through keeps it, and the tablet cannot tell
/// that from a thief. It enrolls again, at a machine that knows it already.
#[test]
fn a_kept_machine_trusts_only_itself_until_it_enrolls_again() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut tablet = phone.enroll(3);
    pull(&mut desk, &phone);
    desk.revoke(2, &keeping(&[3]));
    pull(&mut tablet, &desk);
    assert!(desk.directory.trusts(id(3)));
    assert!(tablet.directory.is_revoked(id(2)));
    assert!(tablet.directory.trusted().eq([id(3)]));
    assert!(tablet.directory.is_cut_off());

    tablet.anchor(1);
    sync(&mut tablet, &mut desk);
    assert!(!tablet.directory.is_cut_off());
    for device in [&desk, &tablet] {
        let trusted: BTreeSet<NodeId> = device.directory.trusted().collect();
        assert_eq!(trusted, [id(1), id(3)].into());
    }
}

/// The thief's second machine lets the desk in and revokes the stolen laptop before the user can.
/// To the desk that looks the same as the user keeping it.
#[test]
fn a_machine_of_the_thief_that_keeps_the_desk_is_not_trusted() {
    let (_, mut desk, mut second) = laptop_with_a_second_machine();
    pull(&mut second, &desk);
    second.revoke(2, &keeping(&[1]));
    assert!(second.directory.trusts(id(1)));
    pull(&mut desk, &second);
    assert!(desk.directory.is_revoked(id(2)));
    assert!(desk.directory.trusted().eq([id(1)]));
    assert!(!desk.directory.is_anchored_to(id(3), None));
    assert!(desk.directory.is_cut_off());
}

/// Who revoked whom this one came in through on this one chose so here.
#[test]
fn a_machine_that_revoked_whom_it_came_in_through_is_not_cut_off() {
    let (_, mut desk, _) = laptop_with_a_second_machine();
    desk.revoke(2, &Choices::default());
    assert!(desk.directory.trusted().eq([id(1)]));
    assert!(!desk.directory.is_cut_off());
}

#[test]
fn an_entry_from_the_end_of_time_is_refused() {
    let entry = Entry {
        key: project("p"),
        body: at(1, "/x"),
        stamp: Stamp {
            wall_ms: u64::MAX,
            ..Stamp::default()
        },
        author: id(1),
    };
    let signed = SignedEntry::sign(&entry, &key(1)).unwrap();
    let refused = Directory::new(id(1)).accept(signed).unwrap_err();
    assert!(matches!(refused, EntryError::FarFuture));
}

/// A stolen phone chooses its stamps so that nothing can be newer.
#[test_case(LAST_MS, u32::MAX; "the last stamp")]
#[test_case(LAST_MS, u32::MAX - 1; "the last but one")]
#[test_case(LAST_MS, 0; "the last millisecond")]
#[test_case(LAST_MS - 1, u32::MAX; "just before the last millisecond")]
#[test_case(YEAR_2099_MS, 0; "a clock that is wrong")]
fn no_stamp_keeps_others_from_writing_and_revoking(wall_ms: u64, counter: u32) {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let mut phone = desk.enroll(3);
    desk.write(project("p"), at(1, "/old"), NOW);
    pull(&mut phone, &desk);
    for key_of in [project("p"), project("new")] {
        let entry = Entry {
            key: key_of,
            body: at(3, "/phone"),
            stamp: Stamp { wall_ms, counter },
            author: id(3),
        };
        let signed = SignedEntry::sign(&entry, &key(3)).unwrap();
        phone.directory.accept(signed).unwrap();
    }
    sync(&mut desk, &mut phone);
    pull(&mut laptop, &desk);

    laptop.write(project("q"), at(2, "/q"), NOW);
    let tablet = desk.enroll(4);
    assert!(tablet.directory.trusts(id(1)));
    desk.revoke(3, &Choices::default());
    sync(&mut laptop, &mut desk);
    for device in [&laptop, &desk] {
        assert!(!device.directory.trusts(id(3)));
        // What the phone wrote last was taken over, and can be changed again.
        assert_eq!(device.directory.get(&project("p")), Some(&at(3, "/phone")));
        assert!(device.directory.get(&project("q")).is_some());
    }
    laptop.write(project("p"), at(2, "/laptop"), NOW);
    pull(&mut desk, &laptop);
    assert_eq!(
        desk.directory.get(&project("p")),
        laptop.directory.get(&project("p"))
    );
    desk.write(project("p"), at(1, "/desk"), NOW);
    pull(&mut laptop, &desk);
    assert_eq!(laptop.directory.get(&project("p")), Some(&at(1, "/desk")));
}

/// Nobody is told that something was changed while the entry of another one still counts.
#[test]
fn a_change_that_would_not_count_is_refused() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    phone.write(project("p"), at(2, "/phone"), LAST_MS);
    pull(&mut desk, &phone);
    let change = |desk: &mut Device| {
        let body = at(1, "/desk");
        desk.directory.write(project("p"), body, &key(1), NOW)
    };
    let refused = change(&mut desk).unwrap_err();
    assert!(matches!(refused, EntryError::OutOfReach(by) if by == id(2)));
    phone.write(project("p"), at(2, "/again"), NOW);
    pull(&mut desk, &phone);
    assert_eq!(desk.directory.get(&project("p")), Some(&at(2, "/again")));

    desk.revoke(2, &Choices::default());
    change(&mut desk).unwrap();
    assert_eq!(desk.directory.get(&project("p")), Some(&at(1, "/desk")));
}

#[test]
fn a_machine_whose_own_clock_is_past_the_end_can_revoke() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    desk.enroll(3);
    desk.write(project("p"), at(1, "/p"), u64::MAX);
    desk.directory
        .revoke(id(3), &Choices::default(), &key(1), u64::MAX)
        .unwrap();
    desk.write(project("p"), at(1, "/later"), NOW);
    pull(&mut laptop, &desk);
    assert!(laptop.directory.is_revoked(id(3)));
    assert_eq!(laptop.directory.get(&project("p")), Some(&at(1, "/later")));
}

#[test]
fn a_revoked_node_is_out_everywhere_and_cannot_come_back() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    desk.revoke(2, &Choices::default());
    let comeback = Body::Node(Node {
        name: "me again".to_owned(),
        introduced_by: id(2),
        asked_by: None,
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
    let mut introduced = desk.directory.impact(id(2), &Choices::default()).introduced;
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
    assert!(tablet.directory.is_cut_off());
    tablet.anchor(1);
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
        asked_by: None,
    });
    tablet.write(node(3), itself, NOW * 9);
    sync(&mut desk, &mut phone);
    sync(&mut desk, &mut tablet);
    assert_eq!(
        desk.directory.impact(id(2), &Choices::default()).introduced,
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
    laptop.directory = Directory::new(id(2));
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
    let impact = desk.directory.impact(id(2), &Choices::default());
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
    let impact = desk.directory.impact(id(2), &Choices::default());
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
    let impact = desk.directory.impact(id(2), &keeping(&[3]));
    assert_eq!(impact.introduced, [id(3)]);
    assert!(impact.revoked.is_empty(), "{impact:?}");
    // The camera was let in by the phone and thrown out by the tablet. To keep it is enough.
    let impact = desk.directory.impact(id(2), &keeping(&[5]));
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
        desk.directory.impact(id(2), &Choices::default()).revoked,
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

/// Each of the three took back what the next one did.
#[test]
fn declining_in_a_circle_leaves_everybody_out() {
    let mut devices = [1, 2, 3].map(Device::founder);
    for seed in 1..=3 {
        for device in &mut devices {
            device.introduce(seed);
        }
    }
    for (one, two, three) in [(0, 1, 2), (1, 2, 0), (2, 0, 1)] {
        let revocation = Body::Revocation {
            declined: [id(three + 1)].into(),
        };
        let node = id(two + 1);
        devices[one].write(Key::Revocation { node }, revocation, NOW);
    }
    let [mut first, second, third] = devices;
    pull(&mut first, &second);
    pull(&mut first, &third);
    for seed in 1..=3 {
        assert!(first.directory.is_revoked(id(seed)));
    }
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

/// The phone threw out the desk and the laptop, and the desk took both back.
fn desk_that_revoked_a_thief() -> Device {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    desk.introduce(3);
    pull(&mut phone, &desk);
    phone.revoke(1, &Choices::default());
    phone.revoke(3, &Choices::default());
    pull(&mut desk, &phone);
    let declining = Choices {
        decline_revocations: [id(3)].into(),
        ..Choices::default()
    };
    desk.revoke(2, &declining);
    desk
}

#[test]
fn what_was_declined_stays_declined_when_the_thief_is_revoked_again() {
    let mut desk = desk_that_revoked_a_thief();
    let impact = desk.directory.impact(id(2), &Choices::default());
    assert_eq!((impact.introduced, impact.revoked), (vec![], vec![]));
    desk.revoke(2, &Choices::default());
    assert!(desk.directory.is_revoked(id(2)));
    assert!(desk.directory.trusts(id(1)) && desk.directory.trusts(id(3)));
}

/// It had revoked the thief too, before the desk did or alone.
#[test_case(true ; "after_the_desk")]
#[test_case(false ; "alone")]
fn a_thief_has_no_say_again_when_a_machine_that_revoked_it_leaves(desk_knows: bool) {
    let mut desk = desk_that_revoked_a_thief();
    let mut laptop = Device::new(3);
    pull(&mut laptop, &desk);
    laptop.anchor(1);
    laptop.revoke(2, &keeping(&[1]));
    let mut newcomer = laptop.enroll(4);
    if !desk_knows {
        // As if the desk had never heard of the thief before the laptop told it.
        desk.directory = Directory::new(id(1));
        for entry in laptop.directory.newer_than(&Vec::new()) {
            let read = entry.verify().unwrap();
            if !(read.author == id(1) && matches!(read.key, Key::Revocation { .. })) {
                desk.directory.accept(entry).unwrap();
            }
        }
    }
    pull(&mut desk, &laptop);
    desk.introduce(4);
    assert!(desk.directory.is_revoked(id(2)) && desk.directory.trusts(id(3)));

    desk.revoke(3, &Choices::default());
    pull(&mut newcomer, &desk);
    assert!(newcomer.directory.is_cut_off());
    newcomer.anchor(1);
    for device in [&desk, &newcomer] {
        assert!(device.directory.is_revoked(id(2)) && device.directory.is_revoked(id(3)));
        assert!(device.directory.trusts(id(1)) && device.directory.trusts(id(4)));
    }
}

/// The thief threw the tablet out, which had thrown out whoever let both of them in.
#[test]
fn whoever_stays_out_does_not_decide_about_others() {
    let mut camera = Device::founder(2);
    let mut thief = camera.enroll(4);
    let mut tablet = camera.enroll(5);
    pull(&mut thief, &camera);
    tablet.revoke(2, &Choices::default());
    thief.revoke(5, &Choices::default());
    let mut desk = Device::founder(1);
    desk.introduce(4);
    desk.introduce(5);
    pull(&mut desk, &tablet);
    pull(&mut desk, &thief);

    let impact = desk.directory.impact(id(4), &Choices::default());
    assert_eq!(
        (impact.introduced, impact.revoked),
        (vec![id(2)], vec![id(5)])
    );
    // It is back then, and what it says counts.
    let declining = Choices {
        decline_revocations: [id(5)].into(),
        ..Choices::default()
    };
    let impact = desk.directory.impact(id(4), &declining);
    assert_eq!((impact.introduced, impact.revoked), (vec![], vec![id(5)]));
    desk.revoke(4, &Choices::default());
    for gone in [2, 4, 5] {
        assert!(desk.directory.is_revoked(id(gone)));
    }
}

/// Only the camera had revoked the thief, and only the laptop leads to the camera. Without its word
/// the thief would be back, and would throw the desk out.
#[test]
fn whoever_is_out_stays_out_when_another_one_leaves() {
    let mut camera = Device::founder(2);
    let mut laptop = camera.enroll(3);
    let mut thief = laptop.enroll(4);
    pull(&mut camera, &laptop);
    camera.revoke(4, &Choices::default());
    let mut desk = Device::founder(1);
    desk.introduce(4);
    pull(&mut thief, &desk);
    thief.revoke(1, &Choices::default());
    for device in [&thief, &laptop, &camera] {
        pull(&mut desk, device);
    }
    assert!(desk.directory.trusts(id(1)) && desk.directory.is_revoked(id(4)));

    let impact = desk.directory.impact(id(3), &Choices::default());
    assert_eq!(
        (impact.introduced, impact.revoked),
        (vec![id(2)], vec![id(4)])
    );
    desk.revoke(3, &Choices::default());
    for gone in [2, 3, 4] {
        assert!(desk.directory.is_revoked(id(gone)), "{gone}");
    }
    assert!(desk.directory.trusts(id(1)));
}

#[test]
fn whoever_threw_this_machine_out_cannot_be_kept() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut tablet = phone.enroll(3);
    tablet.revoke(1, &keeping(&[2]));
    pull(&mut desk, &tablet);
    desk.revoke(3, &Choices::default());
    let mut laptop = desk.enroll(4);
    laptop.revoke(3, &Choices::default());
    // Only the laptop's word is left, and to drop it brings the tablet back.
    let mut other = Device::new(1);
    for entry in laptop.directory.newer_than(&Vec::new()) {
        let read = entry.verify().unwrap();
        if !(read.author == id(1) && matches!(read.key, Key::Revocation { .. })) {
            other.directory.accept(entry).unwrap();
        }
    }
    assert!(other.directory.trusts(id(1)) && other.directory.is_revoked(id(3)));
    let before = other.directory.digest();
    let refused = other
        .directory
        .revoke(id(4), &keeping(&[3]), &key(1), NOW)
        .unwrap_err();
    assert!(matches!(refused, EntryError::OwnerOut));
    assert_eq!(other.directory.digest(), before);
    other.revoke(4, &Choices::default());
    assert!(other.directory.trusts(id(1)) && other.directory.is_revoked(id(3)));
}

/// The thief wrote it last, but that is void since the laptop revoked it.
#[test]
fn what_a_thief_overwrote_is_still_taken_over_from_whoever_leaves() {
    let mut desk = Device::founder(1);
    let mut phone = desk.enroll(2);
    let mut laptop = desk.enroll(3);
    laptop.write(project("p"), at(3, "/good"), NOW);
    pull(&mut phone, &laptop);
    laptop.revoke(2, &Choices::default());
    phone.write(project("p"), at(2, "/evil"), NOW * 9);
    pull(&mut desk, &phone);
    pull(&mut desk, &laptop);
    assert_eq!(desk.directory.get(&project("p")), Some(&at(3, "/good")));
    desk.revoke(3, &Choices::default());
    assert_eq!(desk.directory.get(&project("p")), Some(&at(3, "/good")));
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

/// Whoever has the phone has its key too, and can sign what no phone writes.
#[test]
fn what_a_phone_writes_counts_for_nobody_whoever_passes_it_on() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    desk.introduce_phone(3);
    sync(&mut desk, &mut laptop);
    let mut phone = Device::phone(3);
    pull(&mut phone, &desk);
    phone.anchor(1);
    phone.describe_itself();
    phone.introduce(4);
    phone.write(project("p"), at(3, "/phone"), NOW);
    phone.revoke(2, &Choices::default());

    pull(&mut laptop, &phone);
    let mut tablet = Device::new(5);
    pull(&mut tablet, &laptop);
    tablet.anchor(2);
    pull(&mut desk, &tablet);

    for device in [&desk, &laptop, &tablet] {
        let directory = &device.directory;
        assert_eq!(directory.revoked().count(), 0, "{}", device.seed);
        assert!(directory.trusts(id(3)) && directory.is_phone(id(3)));
        assert!(!directory.trusts(id(4)));
        assert_eq!(directory.get(&project("p")), None);
    }
}

/// Or a stolen laptop could silence whoever would revoke it.
#[test]
fn nobody_loses_its_say_because_another_one_lets_it_in_again() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let mut thief = desk.enroll(3);
    for device in [&mut desk, &mut laptop] {
        pull(device, &thief);
    }
    thief.let_in(2, None);
    thief.let_in(1, None);
    pull(&mut desk, &thief);
    assert!(!desk.directory.is_phone(id(2)));
    laptop.revoke(3, &Choices::default());
    pull(&mut desk, &laptop);
    assert!(desk.directory.is_revoked(id(3)));
}

#[test]
fn a_phone_stays_one_whoever_lets_it_in() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let mut thief = desk.enroll(3);
    laptop.introduce_phone(4);
    pull(&mut desk, &laptop);
    pull(&mut thief, &desk);
    thief.let_in(4, None);
    pull(&mut desk, &thief);
    assert!(desk.directory.is_phone(id(4)));
    desk.revoke(3, &Choices::default());
    assert!(desk.directory.is_phone(id(4)));
    desk.revoke(2, &keeping(&[4]));
    assert!(desk.directory.is_phone(id(4)));
}

/// The laptop that let the computer in was stolen and changed, and wrote what it could about it.
#[test]
fn a_computer_that_is_kept_stays_one_with_its_projects() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let mut computer = laptop.enroll(3);
    computer.write(project("app"), at(3, "/app"), NOW);
    sync(&mut laptop, &mut computer);
    laptop.let_in(3, None);
    sync(&mut desk, &mut laptop);
    assert!(!desk.directory.is_phone(id(3)));

    desk.revoke(2, &keeping(&[3]));
    pull(&mut desk, &computer);
    assert!(desk.directory.trusts(id(3)) && !desk.directory.is_phone(id(3)));
    assert_eq!(desk.directory.get(&project("app")), Some(&at(3, "/app")));
}

/// Only whoever has its key can sign both, and a phone is lost more easily.
#[test]
fn a_node_that_said_both_is_a_phone_everywhere() {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    desk.introduce(4);
    assert!(!desk.directory.is_phone(id(4)));
    laptop.directory.accept(kind(4, true)).unwrap();
    sync(&mut desk, &mut laptop);
    for device in [&desk, &laptop] {
        assert!(device.directory.is_phone(id(4)), "{}", device.seed);
    }
}

/// The machine signed two of them, and gave one to each of the others.
#[test_case(0 ; "one way")]
#[test_case(1 ; "the other way")]
fn two_entries_with_one_stamp_become_one_after_a_sync(first: usize) {
    let mut desk = Device::founder(1);
    let mut laptop = desk.enroll(2);
    let thief = desk.enroll(3);
    pull(&mut laptop, &thief);
    let stamp = Stamp {
        wall_ms: NOW,
        counter: 0,
    };
    let signed = ["/one", "/two"].map(|path| {
        let entry = Entry {
            key: project("p"),
            body: at(3, path),
            stamp,
            author: id(3),
        };
        SignedEntry::sign(&entry, &key(3)).unwrap()
    });
    desk.directory.accept(signed[first].clone()).unwrap();
    laptop.directory.accept(signed[1 - first].clone()).unwrap();
    assert_ne!(
        desk.directory.get(&project("p")),
        laptop.directory.get(&project("p"))
    );
    sync(&mut desk, &mut laptop);
    assert_eq!(
        desk.directory.get(&project("p")),
        laptop.directory.get(&project("p"))
    );
    assert_eq!(desk.directory.digest(), laptop.directory.digest());
}

/// It can still choose its name before anybody let it in.
#[test]
fn what_a_machine_says_of_itself_counts_only_while_nobody_else_described_it() {
    let mut laptop = Device::new(2);
    laptop.describe_itself();
    let named = |device: &Device| match device.directory.get(&node(2)) {
        Some(Body::Node(entry)) => entry.name.clone(),
        other => panic!("{other:?}"),
    };
    assert_eq!(named(&laptop), "device 2");
    let mut desk = Device::founder(1);
    desk.write(
        node(2),
        Body::Node(Node {
            name: "laptop".to_owned(),
            introduced_by: id(1),
            asked_by: None,
        }),
        NOW,
    );
    pull(&mut laptop, &desk);
    laptop.anchor(1);
    laptop.describe_itself();
    sync(&mut desk, &mut laptop);
    for device in [&desk, &laptop] {
        assert_eq!(named(device), "laptop");
    }
}

/// Whoever has the phone can make all others wait until the end of time for a project.
#[test]
fn the_date_of_a_phone_blocks_no_project() {
    let mut desk = Device::founder(1);
    desk.introduce_phone(2);
    let mut phone = Device::phone(2);
    pull(&mut phone, &desk);
    phone.anchor(1);
    phone.write(project("p"), at(2, "/phone"), LAST_MS);
    pull(&mut desk, &phone);
    desk.write(project("p"), at(1, "/desk"), NOW);
    assert_eq!(desk.directory.get(&project("p")), Some(&at(1, "/desk")));
}

/// Somebody who has its key signs two of them, and gives each to another machine.
#[test]
fn of_two_entries_with_one_stamp_the_same_one_counts_everywhere() {
    let stamp = Stamp {
        wall_ms: NOW,
        counter: 0,
    };
    let signed: Vec<SignedEntry> = ["/one", "/two"]
        .into_iter()
        .map(|path| {
            let entry = Entry {
                key: project("p"),
                body: at(1, path),
                stamp,
                author: id(1),
            };
            SignedEntry::sign(&entry, &key(1)).unwrap()
        })
        .collect();
    let read = |order: &[usize]| {
        let mut desk = Device::founder(1);
        for index in order {
            desk.directory.accept(signed[*index].clone()).unwrap();
        }
        desk.directory.get(&project("p")).cloned()
    };
    assert_eq!(read(&[0, 1]), read(&[1, 0]));
}

/// The key of a node also signs for its connections.
#[test]
fn a_signature_without_the_prefix_is_none() {
    let mut desk = Device::founder(1);
    desk.write(project("p"), at(1, "/p"), NOW);
    let entries = desk.directory.newer_than(&Digest::new());
    for entry in without_prefix(&entries) {
        let refused = Directory::new(id(2)).accept(entry).unwrap_err();
        assert!(matches!(refused, EntryError::BadSignature));
    }
}

#[test]
fn a_forged_entry_leaves_the_others_of_its_batch_alone() {
    let mut desk = Device::founder(1);
    desk.introduce(2);
    desk.write(project("p"), at(1, "/p"), NOW);
    let signed = desk.directory.newer_than(&Digest::new());
    let mut batch = without_prefix(&signed);
    let forged = batch.len();
    batch.extend(signed.clone());
    let mut laptop = Directory::new(id(2));
    let mut refused = Vec::new();
    let news = laptop.accept_all(batch.clone(), |error| refused.push(error));
    assert_eq!(news, signed);
    assert_eq!(refused.len(), forged);
    assert!(laptop.accept_all(batch, drop).is_empty());
}

/// As they were signed before there was a prefix. Every key here is one of a device.
fn without_prefix(entries: &[SignedEntry]) -> Vec<SignedEntry> {
    let again = entries.iter().map(|entry| {
        let author = entry.verify().unwrap().author;
        let author = (0..u8::MAX).find(|seed| id(*seed) == author).unwrap();
        let mut signed = serde_json::to_value(entry).unwrap();
        let payload = signed["payload"].as_str().unwrap().as_bytes();
        let signature = key(author).sign(payload).to_bytes();
        let signature: String = signature.iter().map(|byte| format!("{byte:02x}")).collect();
        signed["signature"] = signature.into();
        serde_json::from_value(signed).unwrap()
    });
    again.collect()
}

#[test]
fn forged_entries_are_refused() {
    let forged = |entry: &Entry, signer: u8| {
        let signed = SignedEntry::sign(entry, &key(signer)).unwrap();
        Directory::new(id(9)).accept(signed).unwrap_err()
    };
    let mut entry = Entry {
        key: node(3),
        body: Body::Node(Node {
            name: "tablet".to_owned(),
            introduced_by: id(1),
            asked_by: None,
        }),
        stamp: Stamp::default(),
        author: id(1),
    };
    assert!(matches!(forged(&entry, 2), EntryError::BadSignature));
    entry.author = id(2);
    assert!(matches!(forged(&entry, 2), EntryError::ForgedIntroduction));
    // A node leaves by a revocation, and by nothing else.
    for body in [at(1, "/x"), Body::Tombstone] {
        entry.body = body;
        assert!(matches!(forged(&entry, 2), EntryError::WrongBody));
    }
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
    /// Whatever happens and in whatever order it spreads, the same entries give a machine the same
    /// view, and every machine the same one while nobody is revoked.
    #[test]
    fn directories_converge(ops in prop::collection::vec(op(), 0..40), order in any::<u64>()) {
        let mut founder = Device::founder(1);
        for seed in 2..=5 {
            founder.introduce(seed);
        }
        let mut devices: Vec<Device> = (1..=5).map(Device::new).collect();
        for device in &mut devices {
            pull(device, &founder);
            if device.seed != founder.seed {
                device.anchor(founder.seed);
            }
        }
        let is_calm = !ops.iter().any(|op| matches!(op, Op::Revoke { by, target, .. } if by != target));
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
                    let before = devices[by].directory.impact(id(seed), &choices);
                    let author = key(devices[by].seed);
                    let done = devices[by].directory.revoke(id(seed), &choices, &author, NOW);
                    if done.is_err() {
                        // When that may be is what the model is about.
                        prop_assert!(matches!(done, Err(EntryError::OwnerOut)));
                        continue;
                    }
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
        let everything: Vec<SignedEntry> = devices
            .iter()
            .flat_map(|device| device.directory.newer_than(&Vec::new()))
            .collect();
        let length = everything.len().max(1);
        let mut otherwise = everything.clone();
        otherwise.rotate_left(usize::try_from(order % length as u64).unwrap());
        otherwise.reverse();
        let mut calm = None;
        for device in &mut devices {
            let mut forward = Directory::new(id(device.seed));
            let mut backward = forward.clone();
            for (entry, other) in everything.iter().zip(&otherwise) {
                forward.accept(entry.clone()).unwrap();
                backward.accept(other.clone()).unwrap();
                device.directory.accept(entry.clone()).unwrap();
            }
            let view = |directory: &Directory| -> Vec<(Key, Body)> {
                let live = directory.live();
                live.map(|(key, body)| (key.clone(), body.clone())).collect()
            };
            prop_assert_eq!(view(&forward), view(&backward));
            prop_assert_eq!(view(&forward), device.view());
            for (key, _) in forward.live() {
                if let Key::Node { node } = key {
                    prop_assert!(forward.trusts(*node));
                }
            }
            if is_calm {
                prop_assert_eq!(calm.get_or_insert_with(|| device.view()), &device.view());
            }
        }
    }
}

/// A stolen device could keep everybody busy with it, also with its own revocation.
#[test]
fn a_revocation_with_many_declined_nodes_costs_no_more_than_reading_it() {
    const MANY: u32 = 100_000;
    let mut desk = Device::founder(1);
    desk.introduce(2);
    let declined = (0..MANY).map(|number| {
        let mut bytes = [0; 32];
        bytes[..4].copy_from_slice(&number.to_le_bytes());
        NodeId::from_bytes(bytes)
    });
    let entry = Body::Revocation {
        declined: declined.collect(),
    };
    let mut stolen = Device::new(2);
    stolen.write(Key::Revocation { node: id(3) }, entry, NOW);
    let entries = stolen.directory.newer_than(&Digest::default());
    for entry in entries {
        desk.directory.accept(entry).unwrap();
    }
    desk.revoke(2, &Choices::default());
    assert!(desk.directory.is_revoked(id(2)));
}
