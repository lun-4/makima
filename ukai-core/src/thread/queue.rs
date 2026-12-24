//! Messages that the agent does not have yet: those on their way, and those in the worker's queue.
//!
//! ```text
//! sent --> Sending -- SESSION_ADMITTED, or SESSION_SYNC for a command --> gone from here
//!             +-- an error, link lost --> back to the composer, with the reason
//! queued -- edit, stop --> Removing -- removed --> back to the composer
//!                             +-- ran already --> a notice
//! ```
//!
//! `Stop` takes out what waits and then cancels the turn, without waiting for the answers: what stays
//! in the queue ends with it. What comes back keeps the order it waited in, whichever answer comes
//! first.

use std::{collections::BTreeMap, mem};

use makima_protocol::queue::{
    COMPACTION, GOES_IN_AFTER_TURN, GOES_IN_NEXT_STEP, GOES_IN_WITH_NEXT_MESSAGE,
};

use crate::{
    thread::composer::{Message, Picture},
    values::Raw,
    view::{Queued, ThreadPart, Waiting},
    wire::{Queueing, Standing},
};

const NEXT_STEP: &str = "next_step";

struct Sent {
    agent: String,
    message: Message,
    /// Only the answer tells whether the worker knows this command, so its text is kept until then.
    is_doubtful: bool,
    is_confirmed: bool,
}

/// Something on its way out of the worker's queue.
enum Removing {
    Asked {
        request: i64,
        text: String,
    },
    Removed(Message),
    /// The agent has it already.
    Gone,
}

#[derive(Default)]
pub(crate) struct Queue {
    /// By request.
    sent: BTreeMap<i64, Sent>,
    /// How each agent stands, as last heard.
    standings: BTreeMap<String, Standing>,
    /// What one edit or stop takes back, in the order it waited.
    removing: Vec<Vec<Removing>>,
    told: Waiting,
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
    pub(crate) fn sends(
        &mut self,
        request: i64,
        agent: String,
        message: Message,
        is_doubtful: bool,
    ) {
        let sent = Sent {
            agent,
            message,
            is_doubtful,
            is_confirmed: false,
        };
        self.sent.insert(request, sent);
    }

    /// The worker has it.
    pub(crate) fn confirmed(&mut self, request: i64) {
        if let Some(sent) = self.sent.get_mut(&request) {
            sent.is_confirmed = true;
            if !sent.is_doubtful {
                self.sent.remove(&request);
            }
        }
    }

    /// The request itself is answered. Gives the message if the worker may have refused it.
    pub(crate) fn answered(&mut self, request: i64) -> Option<Message> {
        self.sent.remove(&request).map(|sent| sent.message)
    }

    /// `SESSION_INPUT`.
    pub(crate) fn stands(&mut self, standing: Standing) {
        self.standings.insert(standing.agent.clone(), standing);
    }

    /// The last presentation that the agent gave out.
    pub(crate) fn presentation(&self, agent: &str) -> u64 {
        self.standings.get(agent).map_or(0, |it| it.presentation)
    }

    /// The entry with this id, and its text.
    pub(crate) fn entry(&self, agent: &str, id: &str) -> Option<(Raw, String)> {
        let mut entries = self.standings.get(agent)?.queue.iter();
        let is_it = |entry: &&Queueing| entry.id().is_some_and(|it| it.text() == id);
        let entry = entries.find(is_it)?;
        Some((entry.id()?.clone(), entry.label()))
    }

    /// The messages that a stop would throw away, in their order.
    pub(crate) fn messages(&self, agent: &str) -> Vec<(Raw, String)> {
        let entries = self.standings.get(agent).into_iter();
        let entries = entries.flat_map(|standing| &standing.queue);
        let messages = entries.filter_map(|entry| match entry {
            Queueing::Message { id, text, .. } => Some((id.clone(), text.clone())),
            Queueing::Compaction { .. } | Queueing::Unknown => None,
        });
        messages.collect()
    }

    /// The worker was asked to give back these, by request, in the order they waited.
    pub(crate) fn takes_back(&mut self, asked: Vec<(i64, String)>) {
        let asked = asked.into_iter();
        let removing = asked.map(|(request, text)| Removing::Asked { request, text });
        self.removing.push(removing.collect());
    }

    /// The answer to one of them, with its pictures if it was still there. Gives what comes back once
    /// nothing before or behind it is on its way.
    pub(crate) fn removed(&mut self, request: i64, pictures: Option<Vec<Picture>>) -> Vec<Message> {
        let is_it =
            |it: &Removing| matches!(it, Removing::Asked { request: of, .. } if *of == request);
        let place = self.removing.iter().position(|all| all.iter().any(is_it));
        let Some(place) = place else {
            return Vec::new();
        };
        let all = &mut self.removing[place];
        for removing in all.iter_mut().filter(|it| is_it(it)) {
            *removing = match (mem::replace(removing, Removing::Gone), &pictures) {
                (Removing::Asked { text, .. }, Some(pictures)) => Removing::Removed(Message {
                    text,
                    pictures: pictures.clone(),
                }),
                _ => Removing::Gone,
            };
        }
        if all.iter().any(|it| matches!(it, Removing::Asked { .. })) {
            return Vec::new();
        }
        back(self.removing.remove(place)).collect()
    }

    /// The link is gone. Gives what comes back, the oldest first, and whether any of it may have
    /// arrived. What was on its way out of the queue comes back in any case: twice is better than
    /// not at all.
    pub(crate) fn lost(&mut self) -> (Vec<Message>, bool) {
        let removing = mem::take(&mut self.removing).into_iter().flat_map(back);
        let mut messages: Vec<Message> = removing.collect();
        let sent = mem::take(&mut self.sent).into_values();
        let unconfirmed: Vec<Sent> = sent.filter(|sent| !sent.is_confirmed).collect();
        let is_doubtful = !unconfirmed.is_empty();
        messages.extend(unconfirmed.into_iter().map(|sent| sent.message));
        (messages, is_doubtful)
    }

    /// Whether nothing would be missed if the link ended now.
    pub(crate) fn is_settled(&self) -> bool {
        self.removing.is_empty() && self.sent.values().all(|sent| sent.is_confirmed)
    }

    /// There is no worker any more.
    pub(crate) fn rests(&mut self) {
        self.standings.clear();
    }

    /// What changed of `agent`, which is on screen.
    pub(crate) fn show(&mut self, agent: &str, parts: &mut Vec<ThreadPart>) {
        let sending = self.sent.values();
        let sending = sending.filter(|sent| !sent.is_confirmed && sent.agent == agent);
        let standing = self.standings.get(agent).into_iter();
        let queued = standing.flat_map(|standing| {
            let entries = standing.queue.iter();
            entries.filter_map(|entry| entry.queued(standing.is_held))
        });
        let waiting = Waiting {
            sending: sending.map(|sent| sent.message.text.clone()).collect(),
            queued: queued.collect(),
        };
        if waiting != self.told {
            self.told.clone_from(&waiting);
            parts.push(ThreadPart::Waiting(waiting));
        }
    }
}

fn back(removing: Vec<Removing>) -> impl Iterator<Item = Message> {
    removing.into_iter().filter_map(|removing| match removing {
        Removing::Asked { text, .. } => Some(Message {
            text,
            pictures: Vec::new(),
        }),
        Removing::Removed(message) => Some(message),
        Removing::Gone => None,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;
    use ukai_json::from_str;

    use super::*;

    const ROOT: &str = "root";
    const FIRST: &str = "first";
    const SECOND: &str = "second";

    fn message(text: &str) -> Message {
        Message {
            text: text.to_owned(),
            pictures: Vec::new(),
        }
    }

    fn removing() -> Queue {
        let mut queue = Queue::default();
        queue.takes_back(vec![(1, FIRST.to_owned()), (2, SECOND.to_owned())]);
        queue
    }

    #[test_case(&[1, 2] ; "in_their_order")]
    #[test_case(&[2, 1] ; "the_other_way_around")]
    fn what_comes_back_keeps_its_order(answers: &[i64]) {
        let mut queue = removing();
        assert_eq!(queue.removed(answers[0], Some(Vec::new())), []);
        let expected = [message(FIRST), message(SECOND)];
        assert_eq!(queue.removed(answers[1], Some(Vec::new())), expected);
        assert!(queue.is_settled());
    }

    #[test]
    fn what_went_in_already_does_not_come_back() {
        let mut queue = removing();
        queue.removed(1, None);
        assert_eq!(queue.lost(), (vec![message(SECOND)], false));
    }

    #[test_case(false, false, &[FIRST], true ; "a_message_on_its_way")]
    #[test_case(false, true, &[], false ; "one_that_arrived")]
    #[test_case(true, true, &[], false ; "a_command_that_arrived")]
    fn a_lost_link_gives_back(
        is_doubtful: bool,
        is_confirmed: bool,
        expected: &[&str],
        may_have_arrived: bool,
    ) {
        let mut queue = Queue::default();
        queue.sends(1, ROOT.to_owned(), message(FIRST), is_doubtful);
        if is_confirmed {
            queue.confirmed(1);
        }
        assert_eq!(queue.is_settled(), is_confirmed);
        let expected = expected.iter().map(|text| message(text)).collect();
        assert_eq!(queue.lost(), (expected, may_have_arrived));
    }

    #[test]
    fn a_command_that_may_be_unknown_can_come_back_until_it_is_answered() {
        let mut queue = Queue::default();
        for (request, is_doubtful) in [(1, true), (2, false)] {
            queue.sends(request, ROOT.to_owned(), message(FIRST), is_doubtful);
            queue.confirmed(request);
        }
        assert_eq!(queue.answered(1), Some(message(FIRST)));
        assert_eq!(queue.answered(2), None);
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
        queue.sends(1, "child".to_owned(), message(SECOND), false);
        let mut parts = Vec::new();
        queue.show(ROOT, &mut parts);
        let Some(ThreadPart::Waiting(waiting)) = parts.pop() else {
            panic!("nothing waits");
        };
        let texts: Vec<&str> = waiting.queued.iter().map(|it| it.text.as_str()).collect();
        assert_eq!(texts, [FIRST, COMPACTION]);
        assert!(waiting.sending.is_empty());
        let (id, text) = queue.entry(ROOT, &waiting.queued[1].id).unwrap();
        assert_eq!(
            (id.text(), text.as_str()),
            (r#"{"operation":5}"#, COMPACTION)
        );
        assert_eq!(queue.messages(ROOT).len(), 1);
        queue.show(ROOT, &mut parts);
        assert_eq!(parts, []);
    }
}
