//! Messages that the agent does not have yet: those on their way, and those in the worker's queue.
//!
//! ```text
//! sent --> Sending -- SESSION_INPUT has it --> listed as queued, and not once more as sent
//!             +-- SESSION_ADMITTED, or SESSION_SYNC for a command --> Confirmed
//!             +-- an error, link lost --> back to the composer, with the reason
//! Confirmed -- answered: a stop or a rewind dropped it --> back to the composer
//!       +-- answered, link lost --> gone from here
//! queued -- edit, stop --> Removing -- removed --> back to the composer
//!                             +-- ran already --> a notice
//! ```
//!
//! `Stop` takes out what waits and then cancels the turn, without waiting for the answers: what stays
//! in the queue ends with it. A message whose references are still being replaced comes back too, as
//! it would begin a turn after the stop. What comes back keeps the order it waited in, whichever
//! answer comes first.

use std::{collections::BTreeMap, mem};

use makima_protocol::queue::{
    COMPACTION, GOES_IN_AFTER_TURN, GOES_IN_NEXT_STEP, GOES_IN_WITH_NEXT_MESSAGE,
};

use crate::{
    composer::{Message, Picture},
    drafts::Whereabouts,
    looks::Looks,
    session::{IDLE, RUNNING},
    time::Time,
    values::Raw,
    view::{MOMENT, Queued, SessionPart, Waiting},
    wire::{Queueing, Standing},
};

const NEXT_STEP: &str = "next_step";
const DORMANT: &str = "dormant";

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Way {
    /// Plugins replace its references first, or the agent is woken, so it cannot have it yet.
    Expanding,
    Sent,
    /// Only the answer tells whether the worker knows this command, so its text is kept until then.
    Doubtful,
}

struct Sent {
    agent: String,
    message: Message,
    /// What the worker's queue calls it.
    label: String,
    way: Way,
    /// What the worker's queue has it under, which it says just before it confirms it.
    queued_as: Option<Raw>,
    is_confirmed: bool,
    /// The request that takes it out of the worker's queue.
    taken_by: Option<i64>,
    /// The worker threw it away before it answered that.
    is_dropped: bool,
}

impl Sent {
    fn is(&self, agent: &str, waiting: &Waits) -> bool {
        self.is_confirmed
            && self.taken_by.is_none()
            && self.agent == agent
            && match &self.queued_as {
                Some(id) => waiting.id.as_ref() == Some(id),
                None => self.label == waiting.text,
            }
    }
}

/// What is known here of something in the worker's queue.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Waits {
    pub(crate) id: Option<Raw>,
    pub(crate) text: String,
    /// How many. Only the worker has them.
    pub(crate) pictures: u32,
    /// As in [`Message::number`], of whoever takes it back.
    pub(crate) number: u64,
}

/// Something that no worker confirmed yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Unsettled<'a> {
    /// As in [`Message::number`].
    pub number: u64,
    pub agent: &'a str,
    pub text: &'a str,
    pub has_pictures: bool,
    pub whereabouts: Whereabouts,
}

/// What a link that is gone gives back.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct Returned {
    /// The oldest first, each with the agent that it was for.
    pub(crate) messages: Vec<(String, Message)>,
    /// One of them was on its way to the worker, or is still in its queue as far as anybody knows.
    pub(crate) may_have_arrived: bool,
    /// One of them had pictures that only the worker has.
    pub(crate) lacks_pictures: bool,
}

/// What one edit or stop takes back from an agent, in the order it waited.
struct Taking {
    agent: String,
    all: Vec<Removing>,
}

impl Taking {
    fn is_open(&self) -> bool {
        let is_open = |it: &Removing| matches!(it, Removing::Asked { .. } | Removing::Undecided(_));
        self.all.iter().any(is_open)
    }
}

/// Something on its way out of the worker's queue.
enum Removing {
    Asked {
        request: i64,
        waiting: Waits,
    },
    Removed(Message),
    /// Nobody asked for it, and the worker says with the answer to this request whether it threw it
    /// away.
    Undecided(i64),
    /// The agent has it already.
    Gone,
}

#[derive(Default)]
pub(crate) struct Queue {
    /// By request.
    sent: BTreeMap<i64, Sent>,
    /// How each agent stands, as last heard.
    standings: BTreeMap<String, Standing>,
    removing: Vec<Taking>,
    told: Waiting,
    /// As they were after the last input.
    rows: Waiting,
    /// When a click on one of them is meant for it again.
    moves_until: Option<Time>,
}

impl Queueing {
    fn id(&self) -> Option<&Raw> {
        match self {
            Self::Message { id, .. } | Self::Compaction { id, .. } => Some(id),
            Self::Unknown => None,
        }
    }

    fn label(&self) -> String {
        match self {
            Self::Message { text, .. } => text.clone(),
            Self::Compaction {
                instructions: Some(instructions),
                ..
            } => format!("{COMPACTION} {instructions}"),
            Self::Compaction { .. } => COMPACTION.to_owned(),
            Self::Unknown => String::new(),
        }
    }

    fn waits(&self) -> Waits {
        let pictures = match self {
            Self::Message { images, .. } => *images,
            Self::Compaction { .. } | Self::Unknown => 0,
        };
        Waits {
            id: self.id().cloned(),
            text: self.label(),
            pictures,
            number: 0,
        }
    }

    /// Whoever sent one that is displayed drew it already.
    fn queued(&self, is_held: bool) -> Option<Queued> {
        let (id, pictures, goes_in) = match self {
            Self::Message {
                is_displayed: true, ..
            }
            | Self::Unknown => return None,
            Self::Message {
                id,
                images,
                goes_in,
                ..
            } => (id, *images, goes_in),
            Self::Compaction { id, goes_in, .. } => (id, 0, goes_in),
        };
        let goes_in = match goes_in.as_deref() {
            Some(NEXT_STEP) => Some(GOES_IN_NEXT_STEP),
            _ if is_held => Some(GOES_IN_WITH_NEXT_MESSAGE),
            Some(_) => Some(GOES_IN_AFTER_TURN),
            None => None,
        };
        Some(Queued {
            id: id.text().to_owned(),
            text: self.label(),
            pictures,
            goes_in: goes_in.map(str::to_owned),
        })
    }
}

impl Queue {
    pub(crate) fn sends(&mut self, request: i64, agent: String, message: Message, way: Way) {
        let sent = Sent {
            agent,
            label: message.text.clone(),
            message,
            way,
            queued_as: None,
            is_confirmed: false,
            taken_by: None,
            is_dropped: false,
        };
        self.sent.insert(request, sent);
    }

    /// Plugins made `text` of it.
    pub(crate) fn expanded(&mut self, request: i64, text: &str) {
        if let Some(sent) = self.sent.get_mut(&request) {
            text.clone_into(&mut sent.label);
        }
    }

    /// Who it is for, its [number](Message::number), and what the agent gets.
    pub(crate) fn sent(&self, request: i64) -> Option<(&str, u64, &str)> {
        let sent = self.sent.get(&request)?;
        Some((&sent.agent, sent.message.number, &sent.label))
    }

    /// The worker has it.
    pub(crate) fn confirmed(&mut self, request: i64) {
        if let Some(sent) = self.sent.get_mut(&request) {
            sent.is_confirmed = true;
        }
    }

    /// The request itself is answered. Gives the message if the worker may have refused it.
    pub(crate) fn answered(&mut self, request: i64) -> Option<Message> {
        let sent = self.sent.remove(&request)?;
        let is_taken = sent.is_confirmed && sent.way != Way::Doubtful;
        (!is_taken).then_some(sent.message)
    }

    /// The worker had it in its queue, and threw it away. While it is asked for it, that answer
    /// decides: a message comes back once.
    pub(crate) fn dropped(&mut self, request: i64) -> Option<Message> {
        if let Some(sent) = self.sent.get_mut(&request)
            && sent.taken_by.is_some()
        {
            sent.is_dropped = true;
            return None;
        }
        self.sent.remove(&request).map(|sent| sent.message)
    }

    /// `SESSION_INPUT`. A message that is listed twice, as queued and as sent, would move the others
    /// under the finger of a user who is about to delete one.
    pub(crate) fn stands(&mut self, standing: Standing) {
        let before = self.standings.get(&standing.agent);
        let before = before.map_or(&[][..], |it| &it.queue);
        let is_new = |entry: &&Queueing| before.iter().all(|it| it.id() != entry.id());
        let listed = standing.queue.iter().filter(is_new);
        for entry in listed.filter(|entry| entry.queued(standing.is_held).is_some()) {
            let label = entry.label();
            let mut sent = self.sent.values_mut();
            let is_it = |sent: &&mut Sent| {
                sent.way != Way::Expanding
                    && sent.queued_as.is_none()
                    && !sent.is_confirmed
                    && sent.agent == standing.agent
                    && sent.label == label
            };
            if let Some(sent) = sent.find(is_it) {
                sent.queued_as = entry.id().cloned();
            }
        }
        self.standings.insert(standing.agent.clone(), standing);
    }

    /// Whether a turn runs, and no compaction of its own, as far as is known.
    pub(crate) fn has_turn(&self, agent: &str) -> bool {
        let standing = self.standings.get(agent);
        standing.is_none_or(|it| it.status == RUNNING)
    }

    pub(crate) fn resting(&self) -> impl Iterator<Item = (&str, u64)> {
        let waits =
            |it: &Queueing| matches!(it, Queueing::Message { is_displayed, .. } if *is_displayed);
        let rests = move |it: &&Standing| it.status == IDLE && !it.queue.iter().any(waits);
        let standings = self.standings.values().filter(rests);
        standings.map(|it| (it.agent.as_str(), it.presentation))
    }

    /// Whether it takes nothing until it is woken.
    pub(crate) fn is_dormant(&self, agent: &str) -> bool {
        let standing = self.standings.get(agent);
        standing.is_some_and(|it| it.lifecycle.as_deref() == Some(DORMANT))
    }

    /// Whether something waits for plugins, or for this agent to be woken. What is sent after it must
    /// not overtake it.
    pub(crate) fn has_unsent(&self, agent: &str) -> bool {
        let mut sent = self.sent.values();
        sent.any(|sent| sent.way == Way::Expanding && sent.agent == agent)
    }

    /// Whether a command did not come to its end yet.
    pub(crate) fn has_commands(&self) -> bool {
        self.sent.values().any(|sent| sent.way == Way::Doubtful)
    }

    /// The last presentation that the agent gave out.
    pub(crate) fn presentation(&self, agent: &str) -> u64 {
        self.standings.get(agent).map_or(0, |it| it.presentation)
    }

    /// The entry with this id.
    pub(crate) fn entry(&self, agent: &str, id: &str) -> Option<(Raw, Waits)> {
        let mut entries = self.standings.get(agent)?.queue.iter();
        let is_it = |entry: &&Queueing| entry.id().is_some_and(|it| it.text() == id);
        let entry = entries.find(is_it)?;
        Some((entry.id()?.clone(), entry.waits()))
    }

    /// The id of what waits last, of all that is listed.
    pub(crate) fn newest(&self, agent: &str) -> Option<String> {
        let standing = self.standings.get(agent)?;
        let mut entries = standing.queue.iter().rev();
        let queued = entries.find_map(|entry| entry.queued(standing.is_held));
        queued.map(|queued| queued.id)
    }

    /// The messages of the user that a stop would throw away, in their order.
    pub(crate) fn messages(&self, agent: &str) -> Vec<(Raw, Waits)> {
        let entries = self.standings.get(agent).into_iter();
        let entries = entries.flat_map(|standing| &standing.queue);
        let messages = entries.filter_map(|entry| match entry {
            Queueing::Message {
                id,
                by_others: false,
                ..
            } => Some((id.clone(), entry.waits())),
            Queueing::Message { .. } | Queueing::Compaction { .. } | Queueing::Unknown => None,
        });
        messages.collect()
    }

    /// The user took it out of the worker's queue, so it does not come back once more when its
    /// request is answered.
    pub(crate) fn taken_out(&mut self, agent: &str, waiting: &Waits) {
        let known = self.sent.iter().find(|(_, sent)| sent.is(agent, waiting));
        if let Some(request) = known.map(|(request, _)| *request) {
            self.sent.remove(&request);
        }
    }

    /// The worker was asked to give back these, by request, in the order they waited.
    pub(crate) fn takes_back(&mut self, agent: &str, asked: Vec<(i64, Waits)>) {
        for (request, waiting) in &asked {
            let mut sent = self.sent.values_mut();
            if let Some(sent) = sent.find(|sent| sent.is(agent, waiting)) {
                sent.taken_by = Some(*request);
            }
        }
        let asked = asked.into_iter();
        let removing = asked.map(|(request, waiting)| Removing::Asked { request, waiting });
        self.removing.push(Taking {
            agent: agent.to_owned(),
            all: removing.collect(),
        });
    }

    /// As [`Self::takes_back`] for all that a stop takes back. What was not sent yet waited behind
    /// the others, and nobody has to be asked for it. Gives what comes back at once.
    pub(crate) fn stops(&mut self, agent: &str, asked: Vec<(i64, Waits)>) -> Vec<Message> {
        self.takes_back(agent, asked);
        self.takes_unsent(agent)
    }

    /// As [`Self::stops`], when the worker says by itself what it throws away of these. What was not
    /// sent yet comes back behind them.
    pub(crate) fn stops_unasked(&mut self, agent: &str) -> Vec<Message> {
        let waiting = self.messages(agent);
        let is_waiting = |sent: &Sent| waiting.iter().any(|(_, waits)| sent.is(agent, waits));
        let undecided = self.sent.iter().filter(|(_, sent)| is_waiting(sent));
        let undecided = undecided.map(|(request, _)| Removing::Undecided(*request));
        let taking = Taking {
            agent: agent.to_owned(),
            all: undecided.collect(),
        };
        self.removing.push(taking);
        self.takes_unsent(agent)
    }

    /// Adds what was not sent yet to what was taken back last.
    fn takes_unsent(&mut self, agent: &str) -> Vec<Message> {
        let place = self.removing.len() - 1;
        let is_it = |_: &i64, sent: &mut Sent| sent.way == Way::Expanding && sent.agent == agent;
        let unsent = self.sent.extract_if(.., is_it);
        let unsent = unsent.map(|(_, sent)| Removing::Removed(sent.message));
        self.removing[place].all.extend(unsent);
        self.settled(place).1
    }

    /// The worker is through with this request, and threw the message away if there is one. Gives what
    /// comes back now.
    pub(crate) fn decided(&mut self, request: i64, dropped: Option<Message>) -> Vec<Message> {
        let is_it = |it: &Removing| matches!(it, Removing::Undecided(of) if *of == request);
        // Whoever stopped twice waits for it twice, and it comes back once.
        let all = self.removing.iter_mut().flat_map(|taking| &mut taking.all);
        let mut undecided = all.filter(|it| is_it(it)).peekable();
        if undecided.peek().is_none() {
            return dropped.into_iter().collect();
        }
        let mut dropped = dropped;
        for undecided in undecided {
            *undecided = dropped.take().map_or(Removing::Gone, Removing::Removed);
        }
        let mut back = Vec::new();
        while let Some(place) = self.removing.iter().position(|taking| !taking.is_open()) {
            back.extend(self.settled(place).1);
        }
        back
    }

    /// The agent goes on, so nothing of it is thrown away.
    pub(crate) fn goes_on(&mut self, agent: &str) -> Vec<Message> {
        let is_undecided = |it: &Removing| matches!(it, Removing::Undecided(_));
        let is_it =
            |taking: &mut Taking| taking.agent == agent && taking.all.iter().any(is_undecided);
        let taken: Vec<Taking> = self.removing.extract_if(.., is_it).collect();
        taken
            .into_iter()
            .flat_map(|taking| back(taking.all))
            .collect()
    }

    /// The commands that run, with their agents.
    pub(crate) fn running_commands(&self) -> Vec<(String, u64)> {
        let running = self.sent.values();
        let running = running.filter(|sent| sent.way == Way::Doubtful && sent.is_confirmed);
        let running = running.map(|sent| (sent.agent.clone(), sent.message.number));
        running.collect()
    }

    /// The answer to one of them, with its pictures if it was still there. Gives what comes back once
    /// nothing before or behind it is on its way, and the agent that it was for.
    pub(crate) fn removed(
        &mut self,
        request: i64,
        pictures: Option<Vec<Picture>>,
    ) -> (String, Vec<Message>) {
        let is_it =
            |it: &Removing| matches!(it, Removing::Asked { request: of, .. } if *of == request);
        let mut taking = self.removing.iter();
        let Some(place) = taking.position(|taking| taking.all.iter().any(is_it)) else {
            return (String::new(), Vec::new());
        };
        let mut sent = self.sent.iter_mut();
        let sent = sent.find(|(_, sent)| sent.taken_by == Some(request));
        let over = sent.and_then(|(sent_as, sent)| {
            sent.taken_by = None;
            (pictures.is_some() || sent.is_dropped).then_some(*sent_as)
        });
        let mut dropped = over.and_then(|sent_as| self.sent.remove(&sent_as));
        let all = &mut self.removing[place].all;
        for removing in all.iter_mut().filter(|it| is_it(it)) {
            *removing = match (mem::replace(removing, Removing::Gone), &pictures) {
                (Removing::Asked { waiting, .. }, Some(pictures)) => Removing::Removed(Message {
                    number: waiting.number,
                    text: waiting.text,
                    pictures: pictures.clone(),
                }),
                _ => dropped
                    .take()
                    .map_or(Removing::Gone, |sent| Removing::Removed(sent.message)),
            };
        }
        self.settled(place)
    }

    fn settled(&mut self, place: usize) -> (String, Vec<Message>) {
        if self.removing[place].is_open() {
            return (String::new(), Vec::new());
        }
        let Taking { agent, all } = self.removing.remove(place);
        (agent, back(all).collect())
    }

    /// The link is gone. What was on its way out of the queue comes back in any case: twice is
    /// better than not at all.
    pub(crate) fn lost(&mut self) -> Returned {
        let has_more =
            |it: &Removing| matches!(it, Removing::Asked { waiting, .. } if waiting.pictures > 0);
        let removing = || self.removing.iter().flat_map(|taking| &taking.all);
        let lacks_pictures = removing().any(has_more);
        let is_asked = |it: &Removing| matches!(it, Removing::Asked { .. });
        let may_still_wait = removing().any(is_asked);
        let mut messages = Vec::new();
        for Taking { agent, all } in mem::take(&mut self.removing) {
            messages.extend(back(all).map(|message| (agent.clone(), message)));
        }
        let sent = mem::take(&mut self.sent).into_values();
        let unconfirmed: Vec<Sent> = sent.filter(|sent| !sent.is_confirmed).collect();
        let was_sent = |sent: &Sent| sent.way != Way::Expanding;
        let may_have_arrived = may_still_wait || unconfirmed.iter().any(was_sent);
        let unconfirmed = unconfirmed.into_iter();
        messages.extend(unconfirmed.map(|sent| (sent.agent, sent.message)));
        Returned {
            messages,
            may_have_arrived,
            lacks_pictures,
        }
    }

    /// What [`Self::lost`] would give back now.
    pub(crate) fn unsettled(&self) -> impl Iterator<Item = Unsettled<'_>> {
        fn of<'a>(agent: &'a str, message: &'a Message, whereabouts: Whereabouts) -> Unsettled<'a> {
            Unsettled {
                number: message.number,
                agent,
                text: &message.text,
                has_pictures: !message.pictures.is_empty(),
                whereabouts,
            }
        }
        let removing = self.removing.iter().flat_map(|taking| {
            let agent = taking.agent.as_str();
            taking
                .all
                .iter()
                .filter_map(move |removing| match removing {
                    Removing::Asked { waiting, .. } => Some(Unsettled {
                        number: waiting.number,
                        agent,
                        text: &waiting.text,
                        has_pictures: waiting.pictures > 0,
                        whereabouts: Whereabouts::ComesBack,
                    }),
                    Removing::Removed(message) => Some(of(agent, message, Whereabouts::Here)),
                    Removing::Undecided(_) | Removing::Gone => None,
                })
        });
        let sent = self.sent.values().filter(|sent| !sent.is_confirmed);
        let sent = sent.map(|sent| {
            let whereabouts = match sent.way {
                Way::Expanding => Whereabouts::Here,
                Way::Sent | Way::Doubtful => Whereabouts::WithWorker,
            };
            of(&sent.agent, &sent.message, whereabouts)
        });
        removing.chain(sent)
    }

    /// Whether nothing would be missed if the link ended now.
    pub(crate) fn is_settled(&self) -> bool {
        self.removing.is_empty() && self.sent.values().all(|sent| sent.is_confirmed)
    }

    /// There is no worker any more.
    pub(crate) fn rests(&mut self) {
        self.standings.clear();
    }

    /// On a new screen, which has nothing yet.
    pub(crate) fn opens(&mut self) {
        self.told = Waiting::default();
    }

    /// After everything that may have changed the rows of `agent`, which is on screen.
    pub(crate) fn look_up(&mut self, now: Time, agent: &str) {
        let rows = self.rows_of(agent);
        let ids = |rows: &Waiting| -> Vec<String> {
            let ids = rows.queued.iter().map(|queued| queued.id.clone());
            ids.collect()
        };
        let has_moved =
            ids(&rows) != ids(&self.rows) || rows.sending.len() != self.rows.sending.len();
        if has_moved {
            self.moves_until = Some(now.after(MOMENT));
        }
        self.rows = rows;
    }

    pub(crate) fn deadline(&self) -> Option<Time> {
        self.moves_until
    }

    pub(crate) fn late(&mut self, now: Time) {
        self.moves_until.take_if(|until| *until <= now);
    }

    /// The tokens in what waits, of every agent, are on screen.
    pub(crate) fn want_looks(&self, looks: &mut Looks) {
        for sent in self.sent.values() {
            looks.want(&sent.message.text);
        }
        for standing in self.standings.values() {
            for entry in &standing.queue {
                if let Queueing::Message { text, .. } = entry {
                    looks.want(text);
                }
            }
        }
    }

    /// What changed of `agent`, which is on screen.
    pub(crate) fn show(&mut self, agent: &str, looks: &mut Looks, parts: &mut Vec<SessionPart>) {
        let mut waiting = Waiting {
            is_moving: self.moves_until.is_some(),
            ..self.rows_of(agent)
        };
        let texts = waiting.sending.iter_mut();
        for text in texts.chain(waiting.queued.iter_mut().map(|queued| &mut queued.text)) {
            looks.want(text);
            *text = looks.plain(text).into_owned();
        }
        if waiting != self.told {
            self.told.clone_from(&waiting);
            parts.push(SessionPart::Waiting(waiting));
        }
    }

    fn rows_of(&self, agent: &str) -> Waiting {
        let sending = self.sent.values();
        let sending = sending
            .filter(|sent| sent.queued_as.is_none() && !sent.is_confirmed && sent.agent == agent);
        let standing = self.standings.get(agent).into_iter();
        let queued = standing.flat_map(|standing| {
            let entries = standing.queue.iter();
            entries.filter_map(|entry| entry.queued(standing.is_held))
        });
        Waiting {
            sending: sending.map(|sent| sent.message.text.clone()).collect(),
            queued: queued.collect(),
            is_moving: false,
        }
    }
}

fn back(removing: Vec<Removing>) -> impl Iterator<Item = Message> {
    removing.into_iter().filter_map(|removing| match removing {
        Removing::Asked { waiting, .. } => Some(Message {
            number: waiting.number,
            text: waiting.text,
            pictures: Vec::new(),
        }),
        Removing::Removed(message) => Some(message),
        Removing::Undecided(_) | Removing::Gone => None,
    })
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use makima_domain::id::TurnId;
    use makima_json::from_str;
    use makima_protocol::queue::QueueEntry;
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    const ROOT: &str = "root";
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    const TURN: &str = "CiM72dssrYGaSQSJso3ZU";

    fn message(text: &str) -> Message {
        Message {
            text: text.to_owned(),
            ..Message::default()
        }
    }

    /// The second one has a picture.
    fn removing() -> Queue {
        let waits = |text: &str, pictures| Waits {
            text: text.to_owned(),
            pictures,
            ..Waits::default()
        };
        let mut queue = Queue::default();
        queue.takes_back(ROOT, vec![(1, waits(FIRST, 0)), (2, waits(SECOND, 1))]);
        queue
    }

    #[test_case(&[1, 2] ; "in_their_order")]
    #[test_case(&[2, 1] ; "the_other_way_around")]
    fn what_comes_back_keeps_its_order(answers: &[i64]) {
        let mut queue = removing();
        assert_eq!(queue.removed(answers[0], Some(Vec::new())).1, []);
        let expected = vec![message(FIRST), message(SECOND)];
        let back = queue.removed(answers[1], Some(Vec::new()));
        assert_eq!(back, (ROOT.to_owned(), expected));
        assert!(queue.is_settled());
    }

    #[test]
    fn a_stop_takes_back_what_was_not_sent_yet_behind_what_waits() {
        const THIRD: &str = "third";
        let mut queue = Queue::default();
        for (request, agent, text, way) in [
            (1, ROOT, SECOND, Way::Expanding),
            (2, "child", THIRD, Way::Expanding),
            (3, ROOT, THIRD, Way::Sent),
        ] {
            queue.sends(request, agent.to_owned(), message(text), way);
        }
        let waits = Waits {
            text: FIRST.to_owned(),
            ..Waits::default()
        };
        assert_eq!(queue.stops(ROOT, vec![(4, waits)]), []);
        assert_eq!(queue.answered(1), None);
        let expected = [message(FIRST), message(SECOND)];
        assert_eq!(queue.removed(4, Some(Vec::new())).1, expected);
        assert!(queue.answered(2).is_some() && queue.answered(3).is_some());
        assert!(queue.stops(ROOT, Vec::new()).is_empty() && queue.is_settled());
    }

    /// It began a turn that did not start yet, or joined one.
    #[test_case(true ; "after_it_said_that")]
    #[test_case(false ; "before_it_said_that")]
    fn what_was_too_late_to_take_out_comes_back_once_it_is_thrown_away(is_late: bool) {
        let mut queue = Queue::default();
        for (request, agent) in [(1, "child"), (2, ROOT)] {
            queue.sends(request, agent.to_owned(), message(FIRST), Way::Sent);
            queue.confirmed(request);
        }
        let waits = Waits {
            text: FIRST.to_owned(),
            ..Waits::default()
        };
        assert_eq!(queue.stops(ROOT, vec![(3, waits)]), []);
        let mut back = Vec::new();
        if is_late {
            back.extend(queue.removed(3, None).1);
            back.extend(queue.dropped(2));
        } else {
            back.extend(queue.dropped(2));
            back.extend(queue.removed(3, None).1);
        }
        assert_eq!(back, [message(FIRST)]);
        assert_eq!(queue.dropped(1), Some(message(FIRST)), "of another agent");
    }

    #[test_case(1, SECOND, true ; "with_a_picture")]
    #[test_case(2, FIRST, false ; "without_one")]
    fn a_lost_link_gives_back_all_but_what_went_in(gone: i64, text: &str, lacks_pictures: bool) {
        let mut queue = removing();
        queue.removed(gone, None);
        let unsettled: Vec<_> = queue.unsettled().collect();
        let expected = Unsettled {
            number: 0,
            agent: ROOT,
            text,
            has_pictures: lacks_pictures,
            whereabouts: Whereabouts::ComesBack,
        };
        assert_eq!(unsettled, [expected]);
        let expected = Returned {
            messages: vec![(ROOT.to_owned(), message(text))],
            // The worker did not say whether the other one is out of the queue.
            may_have_arrived: true,
            lacks_pictures,
        };
        assert_eq!(queue.lost(), expected);
    }

    #[test_case(Way::Sent, false, &[FIRST], true ; "a_message_on_its_way")]
    #[test_case(Way::Expanding, false, &[FIRST], false ; "one_that_never_went_out")]
    #[test_case(Way::Sent, true, &[], false ; "one_that_arrived")]
    #[test_case(Way::Doubtful, true, &[], false ; "a_command_that_arrived")]
    fn a_lost_link_gives_back(
        way: Way,
        is_confirmed: bool,
        expected: &[&str],
        may_have_arrived: bool,
    ) {
        let mut queue = Queue::default();
        queue.sends(1, ROOT.to_owned(), message(FIRST), way);
        if is_confirmed {
            queue.confirmed(1);
        }
        assert_eq!(queue.is_settled(), is_confirmed);
        let unsettled: Vec<&str> = queue.unsettled().map(|it| it.text).collect();
        assert_eq!(unsettled, expected);
        let expected = Returned {
            messages: expected
                .iter()
                .map(|text| (ROOT.to_owned(), message(text)))
                .collect(),
            may_have_arrived,
            lacks_pictures: false,
        };
        assert_eq!(queue.lost(), expected);
    }

    #[test]
    fn a_command_that_may_be_unknown_can_come_back_until_it_is_answered() {
        let mut queue = Queue::default();
        for (request, way) in [(1, Way::Doubtful), (2, Way::Sent)] {
            queue.sends(request, ROOT.to_owned(), message(FIRST), way);
            queue.confirmed(request);
        }
        assert_eq!(queue.answered(1), Some(message(FIRST)));
        assert_eq!(queue.answered(2), None);
    }

    /// The worker has the first one of two that are the same, and did not confirm it yet.
    #[test]
    fn what_the_worker_has_is_not_listed_as_sent_too() {
        let entry = |id| json!({ "id": { "submission": id }, "type": "message", "text": FIRST });
        let stands = |queue: &mut Queue, entries: &[serde_json::Value]| {
            let standing =
                json!({ "agent": ROOT, "status": "running", "presentation": 3, "queue": entries });
            queue.stands(from_str(&standing.to_string()).unwrap());
            let mut parts = Vec::new();
            queue.show(ROOT, &mut Looks::default(), &mut parts);
            (queue.told.sending.len(), queue.told.queued.len())
        };
        let mut queue = Queue::default();
        assert_eq!(stands(&mut queue, &[entry(1)]), (0, 1));
        for request in [1, 2] {
            queue.sends(request, ROOT.to_owned(), message("@first"), Way::Sent);
            queue.expanded(request, FIRST);
        }
        assert_eq!(stands(&mut queue, &[entry(1)]), (2, 1));
        assert_eq!(stands(&mut queue, &[entry(1), entry(2)]), (1, 2));
        queue.confirmed(1);
        assert_eq!(stands(&mut queue, &[entry(1), entry(2)]), (1, 2));
        assert_eq!(stands(&mut queue, &[entry(2), entry(3)]), (0, 2));
        assert_eq!(
            queue.lost().messages,
            [(ROOT.to_owned(), message("@first"))]
        );
    }

    /// Else the one that still waits would not come back.
    #[test]
    fn of_two_that_are_the_same_the_right_one_is_taken_out() {
        let with_picture = |name: &str| Message {
            pictures: vec![Picture {
                name: name.to_owned(),
                media_type: String::new(),
                data: String::new(),
            }],
            ..message(FIRST)
        };
        let entry = |id| json!({ "id": { "submission": id }, "type": "message", "text": FIRST });
        let mut queue = Queue::default();
        for (request, entries) in [(1, vec![entry(7)]), (2, vec![entry(7), entry(8)])] {
            let sent = with_picture(&request.to_string());
            queue.sends(request, ROOT.to_owned(), sent, Way::Sent);
            let standing =
                json!({ "agent": ROOT, "status": "running", "presentation": 3, "queue": entries });
            queue.stands(from_str(&standing.to_string()).unwrap());
            queue.confirmed(request);
        }
        let newest = queue.newest(ROOT).unwrap();
        let (_, waits) = queue.entry(ROOT, &newest).unwrap();
        queue.taken_out(ROOT, &waits);
        assert_eq!(queue.dropped(2), None);
        assert_eq!(queue.dropped(1), Some(with_picture("1")));
    }

    #[test_case(Some(true), &[FIRST, SECOND] ; "it_was_thrown_away")]
    #[test_case(Some(false), &[SECOND] ; "the_agent_had_it")]
    #[test_case(None, &[SECOND] ; "the_agent_was_not_stopped")]
    fn what_was_not_sent_comes_back_behind_what_the_worker_throws_away(
        is_dropped: Option<bool>,
        expected: &[&str],
    ) {
        let entry = json!({ "id": { "submission": 7 }, "type": "message", "text": FIRST });
        let standing =
            json!({ "agent": ROOT, "status": "running", "presentation": 3, "queue": [entry] });
        let mut queue = Queue::default();
        queue.sends(1, ROOT.to_owned(), message(FIRST), Way::Sent);
        queue.stands(from_str(&standing.to_string()).unwrap());
        queue.confirmed(1);
        queue.sends(2, ROOT.to_owned(), message(SECOND), Way::Expanding);
        assert_eq!(queue.stops_unasked(ROOT), []);
        let on_its_way: Vec<&str> = queue.unsettled().map(|it| it.text).collect();
        assert_eq!(on_its_way, [SECOND], "it is kept until then");
        let back = match is_dropped {
            Some(is_dropped) => {
                let answered = match is_dropped {
                    true => queue.dropped(1),
                    false => queue.answered(1),
                };
                queue.decided(1, answered)
            }
            None => queue.goes_on(ROOT),
        };
        assert_eq!(
            back,
            expected.iter().copied().map(message).collect::<Vec<_>>()
        );
        assert_eq!(queue.unsettled().count(), 0);
    }

    /// The worker is slow, and the user sent something between two stops.
    #[test]
    fn one_answer_is_enough_for_two_stops() {
        let entry = json!({ "id": { "submission": 7 }, "type": "message", "text": FIRST });
        let standing =
            json!({ "agent": ROOT, "status": "running", "presentation": 3, "queue": [entry] });
        let mut queue = Queue::default();
        queue.sends(1, ROOT.to_owned(), message(FIRST), Way::Sent);
        queue.stands(from_str(&standing.to_string()).unwrap());
        queue.confirmed(1);
        assert_eq!(queue.stops_unasked(ROOT), []);
        queue.sends(2, ROOT.to_owned(), message(SECOND), Way::Expanding);
        assert_eq!(queue.stops_unasked(ROOT), []);
        let dropped = queue.dropped(1);
        assert_eq!(queue.decided(1, dropped), [FIRST, SECOND].map(message));
        assert!(queue.is_settled());
    }

    /// The second click of a double one would delete the message that took its place.
    #[test]
    fn rows_that_moved_take_no_click_for_a_moment() {
        let entry = |id| json!({ "id": { "submission": id }, "type": "message", "text": FIRST });
        let mut queue = Queue::default();
        let mut is_moving = |now: u64, entries: &[serde_json::Value]| {
            let standing =
                json!({ "agent": ROOT, "status": "running", "presentation": 3, "queue": entries });
            queue.stands(from_str(&standing.to_string()).unwrap());
            queue.late(Time(now));
            queue.look_up(Time(now), ROOT);
            queue.show(ROOT, &mut Looks::default(), &mut Vec::new());
            queue.told.is_moving
        };
        let both = [entry(1), entry(2)];
        assert!(is_moving(0, &both));
        assert!(!is_moving(450, &both));
        assert!(is_moving(500, &both[1..]), "one is gone");
        assert!(is_moving(949, &both[1..]));
        assert!(!is_moving(950, &both[1..]));
        assert!(is_moving(960, &both), "one came");
    }

    #[test]
    fn only_messages_of_the_agent_on_screen_are_listed() {
        let mut queue = Queue::default();
        let standing = json!({ "agent": ROOT, "status": "running", "presentation": 3, "queue": [
            { "id": { "submission": 4 }, "type": "message", "text": FIRST, "images": 1 },
            { "id": { "operation": 5 }, "type": "compact" },
            { "id": { "hologram": 6 }, "type": "hologram" },
        ] });
        queue.stands(from_str(&standing.to_string()).unwrap());
        queue.sends(1, "child".to_owned(), message(SECOND), Way::Sent);
        let mut parts = Vec::new();
        queue.show(ROOT, &mut Looks::default(), &mut parts);
        let Some(SessionPart::Waiting(waiting)) = parts.pop() else {
            panic!("nothing waits");
        };
        let texts: Vec<&str> = waiting.queued.iter().map(|it| it.text.as_str()).collect();
        assert_eq!(texts, [FIRST, COMPACTION]);
        assert!(waiting.sending.is_empty());
        let newest = queue.newest(ROOT).unwrap();
        let (id, Waits { text, .. }) = queue.entry(ROOT, &newest).unwrap();
        assert_eq!(
            (id.text(), text.as_str()),
            (r#"{"operation":5}"#, COMPACTION)
        );
        assert_eq!(queue.messages(ROOT).len(), 1);
        queue.show(ROOT, &mut Looks::default(), &mut parts);
        assert_eq!(parts, []);
    }

    /// makima lists what waits by the types of the protocol, and must not tell the user anything else.
    #[test]
    fn rows_say_what_the_protocol_says() {
        let message = |more: serde_json::Value| {
            let mut entry = json!({ "id": { "submission": 1 }, "type": "message", "text": FIRST,
                "turn_id": TurnId::from_str(TURN).unwrap() });
            let more = more.as_object().unwrap().clone();
            entry.as_object_mut().unwrap().extend(more);
            entry
        };
        let compact = json!({ "id": { "operation": 2 }, "type": "compact" });
        let entries = [
            message(json!({})),
            message(json!({ "goes_in": "next_step", "images": 2 })),
            message(json!({ "goes_in": "after_turn", "by_others": true })),
            message(json!({ "goes_in": "after_turn", "already_displayed": true })),
            compact,
            json!({ "id": { "operation": 2 }, "type": "compact", "instructions": SECOND,
                "goes_in": "after_turn" }),
        ];
        for (entry, is_held) in entries
            .iter()
            .flat_map(|entry| [(entry, false), (entry, true)])
        {
            let expected: QueueEntry = serde_json::from_value(entry.clone()).unwrap();
            let expected = expected.is_listed().then(|| {
                let waits = expected.waits(is_held).map(str::to_owned);
                (expected.label().into_owned(), waits)
            });
            let standing = json!({ "agent": ROOT, "status": "running", "presentation": 3,
                "held": is_held, "queue": [entry] });
            let mut queue = Queue::default();
            queue.stands(from_str(&standing.to_string()).unwrap());
            let row = queue.rows_of(ROOT).queued.pop();
            assert_eq!(row.map(|row| (row.text, row.goes_in)), expected, "{entry}");
        }
    }
}
