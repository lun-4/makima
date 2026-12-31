//! This device as a node, and the one link that everything uses until it breaks.
//!
//! ```text
//! Out -- Enroll --> Saving the key -- Saved --> Dialing the machine of the ticket
//! Resting -- wanted --> Dialing -- greeted --> Up -- LinkLost, Awake without an answer --> Resting
//! ```
//!
//! - `Dialing` tries the machine that worked last. Each has a head start of 3 s, and then the next
//!   one is tried beside it. The first that [greets](crate::peer) wins, and all others are hung up.
//! - A link has 15 s to be up and greeted. `Awake` while dialing begins again, since a dial into a
//!   network that is gone only ends with its time.
//! - The key of an enrollment is in [`Stored::enrolling`](crate::stored::Stored) and
//!   [`Input::Saved`](crate::Input::Saved) before the first dial with it, and the same ticket goes
//!   with the same key again.
//! - The device is in `Stored::device` before any other message of the machine is handled.
//!
//! What comes of it is [`Known::way`](crate::known::Known::way), and this is the only part that
//! writes it. For a page that the daemon [served](crate::Start::is_served) it is there from the
//! beginning, and none of this happens.

use std::{
    collections::{BTreeMap, VecDeque},
    mem,
    time::Duration,
};

use makima_client::{NOT_CONNECTED, Time};

use crate::{
    effect::{Effect, Via},
    input::Start,
    known::Known,
    part::{Part, Turn},
    peer::{Met, Peer, merge},
    stored::{self, Device, Enrolling, Stored},
    ticket::Ticket,
    time::Pauses,
    values::{Key, LinkId, StreamId},
    view::{Contact, View},
};

/// For a link with its greeting.
const LINK_LIMIT: Duration = Duration::from_secs(15);
/// How long a machine may take to answer before the next one is tried as well.
const HEAD_START: Duration = Duration::from_secs(3);
/// How long a link may take to show that it is alive after the device woke up.
const ALIVE_LIMIT: Duration = Duration::from_secs(4);
/// Nodes behind n0's relays may each be behind another one, and n0's servers know which.
const PUBLIC_RELAYS: &str = ".iroh.link";
const SCHEME_END: &str = "://";
const NOBODY_ANSWERS: &str = "None of your machines answers";
const NO_MACHINE: &str = "No machine is known";

/// A try to reach a machine.
struct Dial {
    link: LinkId,
    machine: String,
    until: Time,
    is_direct: bool,
    /// Once the link is up.
    peer: Option<Peer>,
}

#[derive(Default)]
struct Dialing {
    dials: Vec<Dial>,
    waiting: VecDeque<String>,
    /// When the next one is tried beside the others.
    next_at: Option<Time>,
    /// Those that did not answer.
    silent: Vec<String>,
    /// What the last one said that did. It tells more than silence.
    said: Option<String>,
}

struct Up {
    link: LinkId,
    machine: String,
    peer: Peer,
    alive_by: Option<Time>,
}

enum State {
    /// Nothing is dialed until the user enrolls.
    Out,
    Saving,
    Dialing(Dialing),
    Up(Up),
    /// Until then, or until the device is awake.
    Resting(Option<Time>),
}

pub(crate) struct Network {
    is_awake: bool,
    needs_relay: bool,
    /// What the app was opened with, as long as the ticket in it was not used.
    text: String,
    /// The ticket that is being used.
    ticket: Option<Ticket>,
    state: State,
    is_joined: bool,
    pauses: Pauses,
    shown_name: Option<String>,
}

impl Network {
    pub(crate) fn new(start: &Start, known: &mut Known) -> Self {
        let mut network = Self {
            is_awake: false,
            needs_relay: start.screen.needs_relay,
            text: start.text.clone(),
            ticket: None,
            state: State::Out,
            is_joined: false,
            pauses: Pauses::default(),
            shown_name: None,
        };
        if known.is_served {
            return network;
        }
        if known.stored.device.is_some() {
            network.state = State::Resting(None);
        } else {
            known.standing = Some(network.out(None));
        }
        network
    }

    fn out(&self, problem: Option<String>) -> Contact {
        Contact::Out {
            has_ticket: Ticket::find(&self.text, self.needs_relay).is_ok(),
            problem,
        }
    }

    /// Whether this device begins anew with the ticket.
    pub(crate) fn enroll(&mut self, turn: &mut Turn<'_>, text: &str, name: &str, key: Key) -> bool {
        if turn.known.is_served {
            return false;
        }
        let is_empty = text.trim().is_empty();
        let text = if is_empty { &self.text } else { text };
        let ticket = match Ticket::find(text, self.needs_relay) {
            Ok(ticket) => ticket,
            Err(problem) if turn.known.standing.is_none() => {
                turn.out.notice(problem.to_string(), true);
                return false;
            }
            Err(problem) => {
                if !matches!(self.state, State::Out) {
                    return false;
                }
                turn.known.standing = Some(self.out(Some(problem.to_string())));
                return false;
            }
        };
        self.leave(turn, NOT_CONNECTED);
        rename(turn.known, name);
        let enrolling = &mut turn.known.stored.enrolling;
        if enrolling
            .as_ref()
            .is_none_or(|it| it.ticket != ticket.secret)
        {
            *enrolling = Some(Enrolling {
                ticket: ticket.secret.clone(),
                key,
                kind: stored::kind_of(&key, turn.now),
            });
        }
        turn.known.must_save = true;
        turn.known.standing = Some(Contact::Enrolling);
        self.ticket = Some(ticket);
        self.state = State::Saving;
        true
    }

    /// What came of [`Known::must_save`].
    pub(crate) fn saved(&mut self, turn: &mut Turn<'_>, problem: Option<&str>) {
        if !matches!(self.state, State::Saving) {
            return;
        }
        if let Some(problem) = problem {
            turn.known.stored.enrolling = None;
            self.give_up(turn, problem.to_owned());
        } else if self.is_awake {
            self.dial_all(turn);
        } else {
            self.state = State::Resting(None);
        }
    }

    pub(crate) fn rename(&mut self, turn: &mut Turn<'_>, name: &str) {
        rename(turn.known, name);
    }

    /// Goes on as the device that `stored` is, if it is one, and as none otherwise.
    pub(crate) fn begin_anew(&mut self, turn: &mut Turn<'_>, stored: Stored) {
        self.leave(turn, NOT_CONNECTED);
        self.text.clear();
        self.ticket = None;
        turn.known.code = None;
        let is_device = stored.device.is_some();
        turn.known.stored = stored;
        if !is_device {
            self.state = State::Out;
            turn.known.standing = Some(self.out(None));
            return;
        }
        turn.known.standing = None;
        if self.is_awake {
            self.dial_all(turn);
        } else {
            self.state = State::Resting(None);
        }
    }

    pub(crate) fn awake(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = true;
        match &mut self.state {
            State::Out | State::Saving => {}
            State::Up(up) => {
                up.alive_by.get_or_insert(turn.now.after(ALIVE_LIMIT));
            }
            State::Dialing(dialing) => {
                for dial in &dialing.dials {
                    turn.out.hang_up(dial.link);
                }
                self.dial_all(turn);
            }
            State::Resting(_) => self.dial_all(turn),
        }
    }

    pub(crate) fn asleep(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = false;
        if matches!(self.state, State::Out | State::Saving) {
            return;
        }
        self.leave(turn, NOT_CONNECTED);
        self.state = State::Resting(None);
    }

    /// Every link ends with it. Whoever calls this says what the state is then.
    fn leave(&mut self, turn: &mut Turn<'_>, reason: &str) {
        if mem::take(&mut self.is_joined) {
            turn.out.push(Effect::Leave);
        }
        self.pauses.worked();
        turn.known.node = None;
        turn.known.way = Err(reason.to_owned());
    }

    fn dial_all(&mut self, turn: &mut Turn<'_>) {
        let Stored {
            enrolling, device, ..
        } = &turn.known.stored;
        let (key, relay, machines) = match (&self.ticket, enrolling, device) {
            (Some(ticket), Some(Enrolling { key, .. }), _) => {
                (*key, ticket.relay.clone(), vec![ticket.node.clone()])
            }
            (None, _, Some(device)) => (device.key, device.relay.clone(), device.machines.clone()),
            _ => {
                self.state = State::Out;
                return;
            }
        };
        if !mem::replace(&mut self.is_joined, true) {
            let looks_up = relay.as_deref().is_some_and(is_public);
            turn.out.push(Effect::Join {
                key,
                relay,
                looks_up,
            });
        }
        self.state = State::Dialing(Dialing {
            waiting: machines.into(),
            ..Dialing::default()
        });
        self.dial_next(turn);
    }

    /// Tries one more machine, or gives up if none is left and nobody may answer any more.
    fn dial_next(&mut self, turn: &mut Turn<'_>) {
        let State::Dialing(dialing) = &mut self.state else {
            return;
        };
        if let Some(machine) = dialing.waiting.pop_front() {
            let places = places_of(self.ticket.as_ref(), turn.known, &machine);
            dialing.dials.push(Dial {
                link: turn.out.dial(&machine, places),
                machine,
                until: turn.now.after(LINK_LIMIT),
                is_direct: false,
                peer: None,
            });
            let is_last = dialing.waiting.is_empty();
            dialing.next_at = (!is_last).then(|| turn.now.after(HEAD_START));
        } else if dialing.dials.is_empty() {
            let silent = dialing.silent.as_slice();
            let reason = dialing.said.take().unwrap_or_else(|| match silent {
                [] => NO_MACHINE.to_owned(),
                [machine] => turn.known.silence_of(Some(machine)),
                _ => NOBODY_ANSWERS.to_owned(),
            });
            self.give_up(turn, reason);
        }
    }

    fn give_up(&mut self, turn: &mut Turn<'_>, reason: String) {
        if self.ticket.take().is_some() {
            self.leave(turn, NOT_CONNECTED);
            self.state = State::Out;
            turn.known.standing = Some(self.out(Some(reason)));
        } else {
            self.state = State::Resting(Some(turn.now.after(self.pauses.next())));
            turn.known.way = Err(reason);
        }
    }

    /// The link of a dial is gone. Without a reason the machine did not answer.
    fn failed(&mut self, turn: &mut Turn<'_>, link: LinkId, reason: Option<String>) {
        let State::Dialing(dialing) = &mut self.state else {
            return;
        };
        let Some(at) = dialing.dials.iter().position(|dial| dial.link == link) else {
            return;
        };
        let dial = dialing.dials.remove(at);
        let mismatch = dial.peer.and_then(|peer| peer.mismatch);
        match mismatch.or(reason) {
            Some(reason) => dialing.said = Some(reason),
            None => dialing.silent.push(dial.machine),
        }
        self.dial_next(turn);
    }

    fn revoked(&mut self, turn: &mut Turn<'_>, reason: String) {
        if self.ticket.is_some() {
            return self.give_up(turn, reason);
        }
        self.leave(turn, &reason);
        self.state = State::Out;
        turn.known.standing = Some(Contact::Refused { reason });
    }

    fn greeted(&mut self, turn: &mut Turn<'_>, link: LinkId) {
        let State::Dialing(dialing) = &mut self.state else {
            return;
        };
        let (won, others): (Vec<Dial>, Vec<Dial>) = mem::take(&mut dialing.dials)
            .into_iter()
            .partition(|dial| dial.link == link);
        for other in others {
            turn.out.hang_up(other.link);
        }
        let Some(Dial {
            machine,
            is_direct,
            peer: Some(peer),
            ..
        }) = won.into_iter().next()
        else {
            return;
        };
        self.pauses.worked();
        self.keep(turn.known, &machine);
        turn.known.is_direct = is_direct;
        turn.known.way = Ok(Via::Link(link));
        self.state = State::Up(Up {
            link,
            machine,
            peer,
            alive_by: None,
        });
    }

    /// A new device is one of the user's from here on, and the machine is the first to try.
    fn keep(&mut self, known: &mut Known, machine: &str) {
        let name = known.name().to_owned();
        let Stored {
            enrolling, device, ..
        } = &mut known.stored;
        if let Some(ticket) = self.ticket.take()
            && let Some(Enrolling { key, kind, .. }) = enrolling.take()
        {
            self.text.clear();
            known.standing = None;
            let mut directory = BTreeMap::new();
            merge(&mut directory, kind.into_iter().collect());
            *device = Some(Device {
                key,
                name,
                relay: ticket.relay,
                direct: ticket.direct,
                first: ticket.node.clone(),
                machines: vec![ticket.node],
                directory,
            });
        } else if let Some(device) = device {
            device.machines.retain(|other| other != machine);
            device.machines.insert(0, machine.to_owned());
        }
    }

    pub(crate) fn link_up(&mut self, turn: &mut Turn<'_>, link: LinkId) {
        let secret = self.ticket.as_ref().map(|ticket| ticket.secret.as_str());
        let enrolling = turn.known.stored.enrolling.as_ref();
        let kind = enrolling.and_then(|enrolling| enrolling.kind.clone());
        if let State::Dialing(dialing) = &mut self.state
            && let Some(dial) = dialing.dials.iter_mut().find(|dial| dial.link == link)
            && dial.peer.is_none()
        {
            dial.peer = Some(Peer::open(turn, link, secret, kind.as_ref()));
        }
    }

    pub(crate) fn link_path(&mut self, turn: &mut Turn<'_>, link: LinkId, is_direct: bool) {
        match &mut self.state {
            State::Dialing(dialing) => {
                let mut dials = dialing.dials.iter_mut();
                if let Some(dial) = dials.find(|dial| dial.link == link) {
                    dial.is_direct = is_direct;
                }
            }
            State::Up(up) if up.link == link => turn.known.is_direct = is_direct,
            State::Out | State::Saving | State::Up(_) | State::Resting(_) => {}
        }
    }

    pub(crate) fn link_lost(&mut self, turn: &mut Turn<'_>, link: LinkId, reason: Option<String>) {
        match &self.state {
            State::Up(up) if up.link == link => {
                let silence = || turn.known.silence_of(Some(&up.machine));
                let reason = reason.unwrap_or_else(silence);
                self.give_up(turn, reason);
            }
            _ => self.failed(turn, link, reason),
        }
    }

    fn peer_on(&mut self, stream: StreamId) -> Option<(LinkId, &mut Peer)> {
        let (link, peer) = match &mut self.state {
            State::Up(up) => (up.link, &mut up.peer),
            State::Dialing(dialing) => {
                let mut peers = dialing.dials.iter_mut().filter_map(|dial| {
                    let peer = dial.peer.as_mut()?;
                    Some((dial.link, peer))
                });
                peers.find(|(_, peer)| peer.stream == stream)?
            }
            State::Out | State::Saving | State::Resting(_) => return None,
        };
        (peer.stream == stream).then_some((link, peer))
    }
}

impl Part for Network {
    fn moved(&mut self, _turn: &mut Turn<'_>) {}

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        if let State::Up(up) = &mut self.state {
            up.alive_by = None;
        }
        let Some((_, peer)) = self.peer_on(stream) else {
            return false;
        };
        for line in peer.received(bytes) {
            // The line before may have ended the link.
            let Some((link, peer)) = self.peer_on(stream) else {
                break;
            };
            match peer.hear(turn, &line) {
                None => {}
                Some(Met::Greeted) => self.greeted(turn, link),
                Some(Met::Failed(reason)) => {
                    turn.out.hang_up(link);
                    self.failed(turn, link, Some(reason));
                }
                Some(Met::Revoked(reason)) => self.revoked(turn, reason),
            }
        }
        true
    }

    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool {
        let Some((link, _)) = self.peer_on(stream) else {
            return false;
        };
        // Nodes keep this stream for as long as the link.
        turn.out.hang_up(link);
        self.link_lost(turn, link, reason.map(str::to_owned));
        true
    }

    fn deadline(&self) -> Option<Time> {
        match &self.state {
            State::Out | State::Saving => None,
            State::Dialing(Dialing { dials, next_at, .. }) => {
                let limits = dials.iter().map(|dial| dial.until);
                limits.chain(*next_at).min()
            }
            State::Up(up) => up.alive_by,
            State::Resting(until) => *until,
        }
    }

    fn late(&mut self, turn: &mut Turn<'_>) {
        match &mut self.state {
            State::Out | State::Saving => {}
            State::Dialing(dialing) => {
                let is_late = |at: Time| at <= turn.now;
                let is_next = dialing.next_at.is_some_and(is_late);
                let late = dialing.dials.iter().filter(|dial| is_late(dial.until));
                let late: Vec<LinkId> = late.map(|dial| dial.link).collect();
                if is_next {
                    self.dial_next(turn);
                }
                for link in late {
                    turn.out.hang_up(link);
                    self.failed(turn, link, None);
                }
            }
            State::Up(up) => {
                let link = up.link;
                turn.out.hang_up(link);
                self.link_lost(turn, link, None);
            }
            State::Resting(_) => self.dial_all(turn),
        }
    }

    fn show(&mut self, known: &Known, views: &mut Vec<View>) {
        let name = known.name();
        if self.shown_name.as_deref() != Some(name) {
            self.shown_name = Some(name.to_owned());
            views.push(View::Name(name.to_owned()));
        }
    }
}

/// An empty name changes nothing.
fn rename(known: &mut Known, name: &str) {
    let name = name.trim();
    if name.is_empty() {
        return;
    }
    known.stored.name = Some(name.to_owned());
    if let Some(device) = &mut known.stored.device {
        name.clone_into(&mut device.name);
    }
}

/// What this device knows by itself of where a machine is.
fn places_of(ticket: Option<&Ticket>, known: &Known, machine: &str) -> Vec<String> {
    let device = known.stored.device.as_ref();
    let (first, relay, direct) = match (ticket, device) {
        (Some(ticket), _) => (&ticket.node, &ticket.relay, &ticket.direct),
        (None, Some(device)) => (&device.first, &device.relay, &device.direct),
        (None, None) => return Vec::new(),
    };
    let is_first = first == machine;
    // Whoever runs a relay has all machines on it.
    let relay = relay.iter().filter(|relay| is_first || !is_public(relay));
    let direct = direct.iter().filter(|_| is_first);
    relay.chain(direct).cloned().collect()
}

fn is_public(relay: &str) -> bool {
    let (_, host) = relay.split_once(SCHEME_END).unwrap_or_default();
    let host = host.split(['/', ':']).next().unwrap_or_default();
    host.trim_end_matches('.').ends_with(PUBLIC_RELAYS)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::{
        Raw, action::Action, input::Input, peer::PEER_PROTOCOL_VERSION, replay::Replay,
        stored::SLOT, values::SaveId,
    };

    const RELAY: &str = "https://relay.example/";
    const DESK: &str = "desk";
    const LAPTOP: &str = "laptop";
    const NAME: &str = "phone";
    const FULL: &str = "the disk is full";
    const FIRST: LinkId = LinkId(1);
    const SECOND: LinkId = LinkId(2);
    const GREETING: StreamId = StreamId(1);
    const KEY: Key = Key([7; 32]);

    fn enrolled() -> Replay {
        let device = json!({
            "key": KEY,
            "name": NAME,
            "relay": RELAY,
            "first": DESK,
            "machines": [DESK, LAPTOP],
            "directory": {},
        });
        let mut start = Replay::start("");
        let slot = json!({ "phone": device }).to_string();
        start.stored.insert(SLOT.to_owned(), slot);
        Replay::new(start)
    }

    fn after(replay: &mut Replay, pause: Duration) -> Vec<Effect> {
        replay.wait(u64::try_from(pause.as_millis()).unwrap());
        replay.give(Input::Tick)
    }

    fn dialed(effects: &[Effect]) -> Vec<(LinkId, &str)> {
        let dialed = effects.iter().filter_map(|effect| match effect {
            Effect::Dial { link, node, .. } => Some((*link, node.as_str())),
            _ => None,
        });
        dialed.collect()
    }

    fn hung_up(effects: &[Effect]) -> Vec<LinkId> {
        let hung_up = effects.iter().filter_map(|effect| match effect {
            Effect::HangUp { link } => Some(*link),
            _ => None,
        });
        hung_up.collect()
    }

    fn contact(effects: &[Effect]) -> Option<Contact> {
        let mut views = Replay::views(effects).into_iter();
        views.find_map(|view| match view {
            View::Contact(contact) => Some(contact),
            _ => None,
        })
    }

    fn lost_because(effects: &[Effect]) -> Option<String> {
        match contact(effects)? {
            Contact::Lost { reason, .. } => Some(reason),
            _ => None,
        }
    }

    fn greet(replay: &mut Replay, link: LinkId) -> Vec<Effect> {
        replay.give(Input::LinkUp { link });
        replay.says(
            GREETING,
            &json!({ "type": "hello", "version": PEER_PROTOCOL_VERSION, "name": LAPTOP }),
        );
        replay.says(GREETING, &json!({ "type": "welcome" }))
    }

    #[test]
    fn the_first_that_greets_wins_and_is_tried_first_from_then_on() {
        let mut replay = enrolled();
        assert_eq!(dialed(&replay.give(Input::Awake)), [(FIRST, DESK)]);
        let effects = after(&mut replay, HEAD_START);
        assert_eq!(dialed(&effects), [(SECOND, LAPTOP)]);
        let effects = greet(&mut replay, SECOND);
        assert_eq!(hung_up(&effects), [FIRST]);
        assert!(effects.contains(&Effect::Open {
            stream: StreamId(2),
            via: Via::Link(SECOND),
        }));
        let reason = None;
        let link = SECOND;
        replay.give(Input::LinkLost { link, reason });
        let effects = after(&mut replay, Duration::from_millis(250));
        assert_eq!(dialed(&effects), [(LinkId(3), LAPTOP)]);
        replay.assert_same_again();
    }

    #[test]
    fn a_link_without_a_greeting_has_an_end() {
        let mut replay = enrolled();
        replay.give(Input::Awake);
        replay.give(Input::Drawn);
        replay.give(Input::LinkUp { link: FIRST });
        after(&mut replay, HEAD_START);
        assert_eq!(
            hung_up(&after(&mut replay, LINK_LIMIT - HEAD_START)),
            [FIRST]
        );
        let effects = after(&mut replay, HEAD_START);
        assert_eq!(hung_up(&effects), [SECOND]);
        assert_eq!(lost_because(&effects).as_deref(), Some(NOBODY_ANSWERS));
        assert_eq!(replay.give(Input::LinkUp { link: SECOND }), []);
    }

    #[test]
    fn to_wake_up_while_dialing_begins_again() {
        let mut replay = enrolled();
        replay.give(Input::Awake);
        after(&mut replay, HEAD_START);
        let effects = replay.give(Input::Awake);
        assert_eq!(hung_up(&effects), [FIRST, SECOND]);
        assert_eq!(dialed(&effects), [(LinkId(3), DESK)]);
    }

    #[test]
    fn a_link_that_only_looks_alive_is_given_up() {
        let mut replay = enrolled();
        replay.give(Input::Awake);
        replay.give(Input::Drawn);
        greet(&mut replay, FIRST);
        replay.give(Input::Awake);
        let effects = after(&mut replay, ALIVE_LIMIT);
        assert_eq!(hung_up(&effects), [FIRST]);
        assert!(lost_because(&effects).is_some());
    }

    #[test]
    fn asleep_it_leaves_the_network() {
        let mut replay = enrolled();
        replay.give(Input::Awake);
        greet(&mut replay, FIRST);
        assert!(replay.give(Input::Asleep).contains(&Effect::Leave));
        assert_eq!(dialed(&after(&mut replay, LINK_LIMIT)), []);
        let effects = replay.give(Input::Awake);
        assert!(matches!(effects[0], Effect::Join { key: KEY, .. }));
        assert_eq!(dialed(&effects), [(SECOND, DESK)]);
    }

    /// A lost laptop is to be shut out, also if the phone goes into a pocket at once.
    #[test]
    fn what_the_user_wants_done_keeps_the_network() {
        let mut replay = enrolled();
        replay.give(Input::Awake);
        greet(&mut replay, FIRST);
        let effects = replay.give(Input::Act(Action::Ask {
            question: None,
            method: "_ukai/threads/delete".to_owned(),
            params: Raw::default(),
        }));
        let stream = *Replay::opened(&effects).last().unwrap();
        assert!(!replay.give(Input::Asleep).contains(&Effect::Leave));
        replay.says(stream, &json!({ "id": 1, "result": { "node": DESK } }));
        let effects = replay.says(stream, &json!({ "id": 2, "result": null }));
        assert!(effects.contains(&Effect::Leave));
    }

    #[test_case(None ; "it_is_safe")]
    #[test_case(Some(FULL) ; "it_is_not_stored")]
    fn a_new_key_is_dialed_with_only_once_it_is_safe(problem: Option<&str>) {
        let node = "ea".repeat(32);
        let mut replay = Replay::new(Replay::start(""));
        replay.give(Input::Awake);
        replay.give(Input::Drawn);
        let effects = replay.give(Input::Act(Action::Enroll {
            ticket: format!("ukai1{node}{}{RELAY}", "0f".repeat(16)),
            name: NAME.to_owned(),
            key: KEY,
        }));
        assert_eq!(contact(&effects), Some(Contact::Enrolling));
        assert_eq!(dialed(&effects), []);
        let saves = Replay::saves(&effects);
        let [(save, _, Some(_))] = saves.as_slice() else {
            panic!("{saves:?}");
        };
        let other = SaveId(save.0 + 1);
        for (save, is_dialed) in [(other, false), (*save, problem.is_none())] {
            replay.give(Input::Drawn);
            let problem = problem.map(str::to_owned);
            let effects = replay.give(Input::Saved { save, problem });
            assert_eq!(!dialed(&effects).is_empty(), is_dialed);
            if !is_dialed && save != other {
                assert_eq!(
                    contact(&effects),
                    Some(Contact::Out {
                        has_ticket: false,
                        problem: Some(FULL.to_owned()),
                    })
                );
            }
        }
    }

    #[test_case("https://euc1-1.relay.n0.iroh.link./", true ; "of_n0")]
    #[test_case("https://relay.example.org/", false ; "of_somebody_else")]
    #[test_case("https://relay.example.org/.iroh.link", false ; "only_in_the_path")]
    #[test_case("http://127.0.0.1:3340/", false ; "with_a_port")]
    fn only_machines_behind_public_relays_are_looked_up(relay: &str, expected: bool) {
        assert_eq!(is_public(relay), expected);
    }
}
