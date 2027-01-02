//! What an agent does right now, and why its last turn came to nothing.
//!
//! In: session events, and from the journal that an answer has a record now. Out:
//! [`Live`](crate::view::Live) and [`Status`](crate::view::Status), and what was written for nothing,
//! as [`Unsaid`].
//!
//! - Whether an answer is complete and its record come in either order. It stays here until both are
//!   there, or the next one begins.
//! - That an agent rests may be told before its last events and records.
//! - Of one that broke off, the record may lack thoughts, text and calls, or none comes. So it stays
//!   here until its turn has a record, and then all of it goes to the journal, which knows what it lacks.
//! - A retry voids the text, thoughts and calls of that try.
//! - After a lost link the text goes on behind a mark for what was missed.
//! - After a stop, events up to the fence of `SESSION_CANCELLED` count for nothing.
//! - Why a turn failed is also in the journal, in the `state` record with the change `turn`, for
//!   whoever was away.
//! - The end of a turn is told up to three times: by that record, an event, and the answer to each
//!   message that was in it. The user may send something in between, so only the first one counts.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
};

use crate::{
    journal::{Change, Journal},
    out::Out,
    session::Word,
    view::{Live, SessionPart, Status},
    wire::{Happened, Happening, TurnOutcome},
    writers::Names,
};

/// Stands for what was written while the link was gone. No worker says it again.
const MISSED: &str = "…\n";
const BETWEEN_THOUGHTS: &str = "\n\n";
const FAILED: &str = "failed";
const NOBODY_KNOWS: &str = "nobody knows why";

#[derive(Default)]
struct Writing {
    text: String,
    thinking: String,
    /// More of it is another thought.
    has_thought: bool,
    /// The ids and names of calls that have no record yet, in the order they came.
    coming: Vec<(String, String)>,
    retry: Option<String>,
    /// All of the answer is here. Its record comes only after that, so it stays until then.
    is_complete: bool,
    /// Its agent rests or was stopped, and the record of the turn is still to come.
    is_left: bool,
    /// Of the work that it is of.
    presentation: Option<u64>,
}

/// What an agent wrote before its answer was over in another way than by a record of all that.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct Unsaid {
    pub(crate) text: String,
    pub(crate) thinking: String,
    /// The ids and names of calls.
    pub(crate) coming: Vec<(String, String)>,
    /// The newest answer in the journal has some of it.
    pub(crate) has_record: bool,
}

/// What the screen has.
#[derive(Default)]
pub(crate) struct Told {
    agent: String,
    /// So many bytes of the text and the thoughts.
    text: usize,
    thinking: usize,
    coming: Vec<String>,
    retry: Option<String>,
    writers: Names,
    status: Status,
}

const NOT_SAVED: &str = "This {it} is not saved";

/// All agents of a session.
#[derive(Default)]
pub(crate) struct Lives {
    word: Word,
    writing: BTreeMap<String, Writing>,
    /// What a screen has of them is of an answer that is over.
    voided: BTreeSet<String>,
    working: BTreeSet<String>,
    /// The answer that they still write has a record already, and this is what they wrote before that.
    recorded_early: BTreeMap<String, Writing>,
    unsaid: Vec<(String, Unsaid)>,
    /// The journal has the end of their turn, and no other one since.
    ended: BTreeSet<String>,
    /// They may have written something while the link was gone.
    missed: BTreeSet<String>,
    failures: BTreeMap<String, String>,
    /// Of the whole session, for as long as it is so.
    not_saved: Option<String>,
    /// How the last turn of each agent ended.
    outcomes: BTreeMap<String, TurnOutcome>,
    /// The last presentation that counts for nothing, of agents that were stopped.
    fences: BTreeMap<String, u64>,
    was_ready: bool,
    /// Agents beside which a command of the user runs. It can be stopped like a turn.
    shells: BTreeSet<String>,
    writers: Names,
    has_plan: bool,
    told: Told,
}

impl Lives {
    pub(crate) fn new(word: Word) -> Self {
        Self {
            word,
            ..Self::default()
        }
    }

    /// `SESSION_EVENT`, by `agent`.
    pub(crate) fn happened(
        &mut self,
        out: &mut Out,
        journal: &Journal,
        agent: &str,
        happened: &Happened,
    ) {
        if self.is_stopped(agent, happened) {
            return;
        }
        let work = happened.work.as_ref().filter(|work| work.agent == agent);
        let presentation = work.map(|work| work.presentation);
        match &happened.event {
            Happening::Text { text } => {
                let has_missed = self.missed.remove(agent);
                add(
                    &mut self.goes_on(agent, presentation).text,
                    text,
                    has_missed,
                );
            }
            Happening::Thinking { text } => {
                let has_missed = self.missed.remove(agent);
                let writing = self.goes_on(agent, presentation);
                if mem::take(&mut writing.has_thought) {
                    writing.thinking.push_str(BETWEEN_THOUGHTS);
                }
                add(&mut writing.thinking, text, has_missed);
            }
            Happening::Thought => {
                if let Some(writing) = self.writing.get_mut(agent) {
                    writing.has_thought = !writing.thinking.is_empty();
                }
            }
            // What a call makes is not what the model writes.
            Happening::CallComing {
                parent: Some(_), ..
            }
            | Happening::CallStarted {
                parent: Some(_), ..
            } => {}
            // It runs again after a restart, and is announced again.
            Happening::CallComing { id, .. } if journal.has_call(agent, id) => {}
            Happening::CallComing { id, name, .. } => {
                let call = (id.clone(), name.clone());
                self.goes_on(agent, presentation).coming.push(call);
            }
            Happening::Retry { attempt, message } => {
                self.over(agent);
                let retry = format!("{message}. Trying again ({attempt}).");
                self.goes_on(agent, presentation).retry = Some(retry);
            }
            Happening::CallStarted { .. } | Happening::Compacting { .. } => self.sent(agent),
            Happening::AnswerDone { .. } => {
                // An agent that rests has saved all that it wrote.
                if self.recorded_early.contains_key(agent) {
                    self.settle(agent, true);
                    self.recorded_early.remove(agent);
                } else if !self.is_working(agent) {
                    self.over(agent);
                } else if let Some(writing) = self.writing.get_mut(agent) {
                    writing.is_complete = true;
                }
            }
            Happening::TurnDone { outcome } => self.ended(agent, outcome),
            Happening::Compacted { status, error, .. } if status == FAILED => {
                let error = error.as_deref().unwrap_or(NOBODY_KNOWS);
                let failure = format!("The compaction failed: {error}");
                self.failures.insert(agent.to_owned(), failure);
            }
            Happening::Refused { message } => out.notice(message.clone(), true),
            _ => {}
        }
    }

    /// Work counts presentations for the agent that it is of. A subagent may outlive it.
    fn is_stopped(&self, agent: &str, happened: &Happened) -> bool {
        let work = happened.work.as_ref().filter(|work| work.agent == agent);
        let fence = self.fences.get(agent);
        work.zip(fence)
            .is_some_and(|(work, fence)| work.presentation <= *fence)
    }

    fn goes_on(&mut self, agent: &str, presentation: Option<u64>) -> &mut Writing {
        self.failures.remove(agent);
        let early = self.recorded_early.get(agent);
        let early = early.and_then(|it| it.presentation);
        if early.is_some_and(|early| Some(early) < presentation) {
            self.settle(agent, true);
            self.recorded_early.remove(agent);
        }
        let writing = self.writing.get(agent);
        // That its agent rests may be told before the last that it wrote.
        let is_same = writing.is_some_and(|it| it.presentation == presentation);
        if self.is_left(agent) && !(is_same && presentation.is_some()) {
            self.settle(agent, false);
        } else if self.is_complete(agent) {
            self.over(agent);
        }
        let writing = self.writing.entry(agent.to_owned()).or_default();
        writing.retry = None;
        writing.presentation = presentation;
        writing
    }

    fn is_complete(&self, agent: &str) -> bool {
        self.writing.get(agent).is_some_and(|it| it.is_complete)
    }

    fn is_left(&self, agent: &str) -> bool {
        self.writing.get(agent).is_some_and(|it| it.is_left)
    }

    /// What it wrote goes to the journal, which may have some of it.
    fn settle(&mut self, agent: &str, has_record: bool) {
        let early = self.recorded_early.get_mut(agent).map(|early| {
            let rest = Writing {
                presentation: early.presentation,
                ..Writing::default()
            };
            mem::replace(early, rest)
        });
        let has_record = has_record || early.is_some();
        let late = self.writing.get_mut(agent).map(mem::take);
        self.over(agent);
        let mut unsaid = Unsaid {
            has_record,
            ..Unsaid::default()
        };
        for written in early.into_iter().chain(late) {
            unsaid.text += &written.text;
            unsaid.thinking += &written.thinking;
            unsaid.coming.extend(written.coming);
        }
        let is_blank = unsaid.text.trim().is_empty() && unsaid.thinking.trim().is_empty();
        if !(is_blank && unsaid.coming.is_empty()) {
            self.unsaid.push((agent.to_owned(), unsaid));
        }
    }

    /// Nothing more comes of what it writes, unless a record did not come yet.
    fn leave(&mut self, agent: &str) {
        if self.recorded_early.contains_key(agent) || self.ended.contains(agent) {
            self.settle(agent, false);
        } else if let Some(writing) = self.writing.get_mut(agent) {
            writing.is_left = true;
        }
    }

    /// Since the last time, each with its agent.
    pub(crate) fn take_unsaid(&mut self) -> Vec<(String, Unsaid)> {
        mem::take(&mut self.unsaid)
    }

    /// What it wrote is in a record, or void.
    fn over(&mut self, agent: &str) {
        self.missed.remove(agent);
        if self.writing.remove(agent).is_some() {
            self.voided.insert(agent.to_owned());
        }
    }

    fn ended(&mut self, agent: &str, outcome: &TurnOutcome) {
        if outcome.never_ran() || self.outcomes.get(agent) == Some(outcome) {
            return;
        }
        self.outcomes.insert(agent.to_owned(), outcome.clone());
        match outcome.failure() {
            Some(reason) => self.failures.insert(agent.to_owned(), reason.to_owned()),
            None => self.failures.remove(agent),
        };
    }

    /// After every record.
    pub(crate) fn recorded(&mut self, change: &Change) {
        for agent in &change.spoke {
            if self.is_complete(agent) {
                self.settle(agent, true);
            } else if self.is_left(agent) {
                let presentation = self.writing.get(agent).and_then(|it| it.presentation);
                self.settle(agent, true);
                // The rest of its events may come behind it.
                let rest = Writing {
                    presentation,
                    ..Writing::default()
                };
                self.recorded_early.insert(agent.clone(), rest);
            } else {
                // Also when nothing of it is here yet: all of its events may come behind it.
                let early = self.writing.get_mut(agent).map(mem::take);
                let early = early.unwrap_or_default();
                self.recorded_early.insert(agent.clone(), early);
            }
        }
        for agent in change.spoke.iter().chain(&change.turned) {
            self.over(agent);
            self.failures.remove(agent);
        }
        for agent in &change.heard {
            self.missed.remove(agent);
        }
        for agent in &change.began {
            self.ended.remove(agent);
        }
        for (agent, outcome) in &change.turns {
            self.ended(agent, outcome);
            self.ended.insert(agent.clone());
            if !self.recorded_early.contains_key(agent) {
                self.settle(agent, false);
            }
        }
    }

    /// `SESSION_STATE`.
    pub(crate) fn saves(&mut self, error: Option<&str>) {
        self.not_saved = error.map(|error| format!("{}: {error}", self.word.within(NOT_SAVED)));
    }

    /// `SESSION_INPUT`.
    pub(crate) fn stands(&mut self, agent: &str, is_idle: bool) {
        if is_idle {
            self.working.remove(agent);
            self.leave(agent);
        } else {
            self.working.insert(agent.to_owned());
        }
    }

    /// `SESSION_CANCELLED`, unless it was refused.
    pub(crate) fn stopped(&mut self, agent: &str, fence: u64) {
        self.fences.insert(agent.to_owned(), fence);
        self.leave(agent);
        self.recorded_early.remove(agent);
    }

    /// The user sent something, so what failed before is past.
    pub(crate) fn sent(&mut self, agent: &str) {
        self.failures.remove(agent);
    }

    /// A request failed. What is known of the turn itself says more.
    pub(crate) fn failed(&mut self, agent: &str, reason: &str) {
        let outcome = self.outcomes.get(agent);
        if outcome.and_then(TurnOutcome::failure) != Some(reason) {
            let failure = self.failures.entry(agent.to_owned());
            failure.or_insert_with(|| reason.to_owned());
        }
    }

    /// A replay from the start is complete, and `journal` takes the place of the one before.
    pub(crate) fn replaced(&mut self, journal: &Journal) {
        self.voided.extend(mem::take(&mut self.writing).into_keys());
        let failures = journal.failures();
        let failures = failures.map(|(agent, reason)| (agent.to_owned(), reason.to_owned()));
        self.failures = failures.collect();
        let outcomes = journal.outcomes();
        let outcomes = outcomes.map(|(agent, outcome)| (agent.to_owned(), outcome.clone()));
        self.outcomes.extend(outcomes);
    }

    /// The subscription is answered. What agents write without a record in the replay may lack
    /// something now.
    pub(crate) fn ready(&mut self) {
        if mem::replace(&mut self.was_ready, true) {
            let agents = self.working.iter().chain(self.writing.keys());
            self.missed = agents.cloned().collect();
        }
    }

    /// The link is gone. The next worker may count presentations from the beginning.
    pub(crate) fn lost(&mut self) {
        self.recorded_early.clear();
        self.fences.clear();
    }

    /// On a new screen, which has nothing yet.
    pub(crate) fn opens(&mut self) {
        self.told = Told::default();
    }

    /// There is no worker any more, and `journal` is all there is.
    pub(crate) fn rests(&mut self, journal: &Journal) {
        self.working.clear();
        self.replaced(journal);
    }

    /// The agents that write now.
    pub(crate) fn writing(&self) -> impl Iterator<Item = &str> {
        self.writing.keys().map(String::as_str)
    }

    pub(crate) fn is_working(&self, agent: &str) -> bool {
        self.working.contains(agent)
    }

    pub(crate) fn has_shells(&mut self, agents: BTreeSet<String>) {
        self.shells = agents;
    }

    /// The user put a plan of the agent on screen away.
    pub(crate) fn has_plan(&mut self, has_plan: bool) {
        self.has_plan = has_plan;
    }

    /// What plugins call the agent on screen, as [`Items`](super::items::Items) knows it.
    pub(crate) fn written_by(&mut self, writers: Names) {
        self.writers = writers;
    }

    /// What changed of `agent`, which is on screen.
    pub(crate) fn show(&mut self, agent: &str, parts: &mut Vec<SessionPart>) {
        let mut told = mem::take(&mut self.told);
        let writers = self.writers.clone();
        self.tell(agent, writers, &mut told, parts);
        self.told = told;
    }

    /// As [`Self::show`], for a screen that has `told` and calls the agent as `writers` say.
    pub(crate) fn tell(
        &mut self,
        agent: &str,
        writers: Names,
        told: &mut Told,
        parts: &mut Vec<SessionPart>,
    ) {
        let nothing = Writing::default();
        let writing = self.writing.get(agent).unwrap_or(&nothing);
        let is_over = self.voided.remove(agent);
        let is_other_agent = told.agent != agent;
        if is_other_agent {
            agent.clone_into(&mut told.agent);
        }
        let has_text = told.text > 0 || told.thinking > 0;
        let has_any = has_text || !told.coming.is_empty() || told.retry.is_some();
        let is_anew = (is_over || is_other_agent) && has_any;
        if is_anew {
            (told.text, told.thinking) = (0, 0);
        }
        let coming = writing.coming.iter().map(|(_, name)| name.clone());
        let coming: Vec<String> = coming.collect();
        let is_longer = writing.text.len() > told.text || writing.thinking.len() > told.thinking;
        let is_written = !writing.text.is_empty() || !writing.thinking.is_empty();
        let writers = if is_written {
            writers
        } else {
            Names::default()
        };
        let is_other = coming != told.coming || writing.retry != told.retry;
        if is_anew || is_longer || is_other || writers != told.writers {
            parts.push(SessionPart::Live(Live {
                is_anew,
                text: writing.text[told.text..].to_owned(),
                thinking: writing.thinking[told.thinking..].to_owned(),
                writer: writers.text.clone(),
                thinker: writers.thinking.clone(),
                coming: coming.clone(),
                retry: writing.retry.clone(),
            }));
            (told.text, told.thinking) = (writing.text.len(), writing.thinking.len());
            (told.coming, told.writers) = (coming, writers);
            told.retry.clone_from(&writing.retry);
        }
        let failure = self.failures.get(agent);
        let failures: Vec<&str> = self
            .not_saved
            .iter()
            .chain(failure)
            .map(String::as_str)
            .collect();
        let status = Status {
            is_working: self.working.contains(agent) || self.shells.contains(agent),
            failure: (!failures.is_empty()).then(|| failures.join("\n")),
            has_plan: self.has_plan,
        };
        if status != told.status {
            told.status = status.clone();
            parts.push(SessionPart::Status(status));
        }
    }
}

fn add(text: &mut String, more: &str, has_missed: bool) {
    if has_missed {
        text.push_str(if text.is_empty() { "" } else { "\n" });
        text.push_str(MISSED);
    }
    text.push_str(more);
}

#[cfg(test)]
mod tests {
    use std::{iter, ptr};

    use makima_json::from_str;
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::{journal::Piece, view::Milestone};

    const ROOT: &str = "root";
    const CUT_OFF: &str = "\n\n[Response cut off by user cancel]";
    const CHILD: &str = "child";
    const REASON: &str = "on holiday";
    const TURN: &str = "a turn";
    const NEXT_TURN: &str = "the next turn";
    const RETRY: &str = "Busy. Trying again (1).";

    fn happened(event: &Value, presentation: u64) -> Happened {
        let work = json!({ "agent": ROOT, "presentation": presentation });
        from_str(&json!({ "event": event, "work": work }).to_string()).unwrap()
    }

    fn text(text: &str) -> Value {
        json!({ "type": "text_delta", "text": text })
    }

    fn call() -> Value {
        json!({ "type": "tool_pending", "id": "c1", "name": "bash" })
    }

    fn outcome(failure: Option<&str>) -> Value {
        json!({ "type": "turn_outcome", "outcome": ended(TURN, failure) })
    }

    fn deleted() -> Value {
        let outcome = json!({ "turn_id": NEXT_TURN, "num_turns": 0, "context_size": 0 });
        json!({ "type": "turn_outcome", "outcome": outcome })
    }

    fn ended(turn: &str, failure: Option<&str>) -> Value {
        let failure = failure.map(|reason| json!({ "user_message": reason }));
        json!({ "turn_id": turn, "failure": failure })
    }

    fn record(turn: &str) -> Value {
        json!({ "t": "state", "d": { "agent": ROOT,
            "change": { "kind": "turn", "result": { "outcome": ended(turn, Some(REASON)) } } } })
    }

    fn compacted(status: &str, error: Option<&str>) -> Value {
        json!({ "type": "compaction_done", "status": status, "error": error })
    }

    fn hear(lives: &mut Lives, events: &[Value]) {
        for event in events {
            lives.happened(
                &mut Out::default(),
                &Journal::new(true),
                ROOT,
                &happened(event, 1),
            );
        }
    }

    fn lives(events: &[Value]) -> Lives {
        let mut lives = Lives::default();
        lives.ready();
        lives.stands(ROOT, false);
        hear(&mut lives, events);
        lives
    }

    fn answer() -> Change {
        Change {
            spoke: vec![ROOT.to_owned()],
            ..Change::default()
        }
    }

    fn message() -> Change {
        Change {
            heard: vec![ROOT.to_owned()],
            ..Change::default()
        }
    }

    fn show(lives: &mut Lives, agent: &str) -> (Option<Live>, Option<Status>) {
        let mut parts = Vec::new();
        lives.show(agent, &mut parts);
        let mut shown = (None, None);
        for part in parts {
            match part {
                SessionPart::Live(live) => shown.0 = Some(live),
                SessionPart::Status(status) => shown.1 = Some(status),
                other => panic!("{other:?}"),
            }
        }
        shown
    }

    fn failure(lives: &mut Lives) -> Option<String> {
        show(lives, ROOT).1.and_then(|status| status.failure)
    }

    fn live(is_anew: bool, text: &str) -> Live {
        Live {
            is_anew,
            text: text.to_owned(),
            ..Live::default()
        }
    }

    #[test]
    fn only_what_is_new_is_told() {
        let mut lives = lives(&[text("é1"), text("2")]);
        assert_eq!(show(&mut lives, ROOT).0, Some(live(false, "é12")));
        hear(&mut lives, &[text("3")]);
        assert_eq!(show(&mut lives, ROOT), (Some(live(false, "3")), None));
        assert_eq!(show(&mut lives, ROOT), (None, None));
        hear(&mut lives, &[call()]);
        let coming = vec!["bash".to_owned()];
        let called = Live {
            coming,
            ..live(false, "")
        };
        assert_eq!(show(&mut lives, ROOT).0, Some(called));
        lives.recorded(&answer());
        hear(&mut lives, &[text("a longer one")]);
        let next = Some(live(true, "a longer one"));
        assert_eq!(show(&mut lives, ROOT).0, next);
        lives.stands(ROOT, true);
        let idle = (Some(live(true, "")), Some(Status::default()));
        assert_eq!(show(&mut lives, ROOT), idle);
    }

    enum Heard {
        Record(Value),
        /// With its presentation.
        Event(Value, u64),
        Stands(bool),
        /// With the last presentation that counts for nothing.
        Stopped(u64),
    }

    /// The journal, the events and how an agent stands come over ways of their own, each in its order.
    /// Gives how often they can meet.
    fn in_any_order(ways: [usize; 3]) -> impl Iterator<Item = Vec<usize>> {
        let count = ways.iter().sum::<usize>();
        let orders = 0..ways.len().pow(u32::try_from(count).unwrap());
        orders.filter_map(move |order| {
            let digit = |at: usize| order / 3_usize.pow(u32::try_from(at).unwrap()) % 3;
            let order: Vec<usize> = (0..count).map(digit).collect();
            let of = |way: usize| order.iter().filter(|it| **it == way).count();
            ([of(0), of(1), of(2)] == ways).then_some(order)
        })
    }

    /// What the user sees: the pieces of the conversation, and what is still written.
    type Seen = (Vec<String>, String);

    /// What the user sees after each step.
    fn hear_all<'a>(heard: impl Iterator<Item = &'a Heard>) -> Vec<Seen> {
        let mut lives = Lives::default();
        let mut journal = Journal::new(true);
        let mut written = String::new();
        let mut seen = Vec::new();
        lives.ready();
        for heard in heard {
            match heard {
                Heard::Record(record) => {
                    let change = journal.read(&mut Out::default(), &record.to_string());
                    lives.recorded(&change);
                }
                Heard::Event(event, presentation) => {
                    let event = happened(event, *presentation);
                    lives.happened(&mut Out::default(), &journal, ROOT, &event);
                }
                Heard::Stands(is_idle) => lives.stands(ROOT, *is_idle),
                Heard::Stopped(fence) => lives.stopped(ROOT, *fence),
            }
            for (agent, unsaid) in lives.take_unsaid() {
                journal.keep(&agent, unsaid);
            }
            if let Some(live) = show(&mut lives, ROOT).0 {
                if live.is_anew {
                    written.clear();
                }
                written += &live.thinking;
                written += &live.text;
                written += &live.coming.concat();
            }
            let shown = journal.pieces(ROOT, 0).map(|piece| match piece {
                Piece::User { .. } => "asked".to_owned(),
                Piece::Answer { text, .. } => text.clone(),
                Piece::Call(call) => call.name.clone(),
                Piece::Milestone(Milestone::Stopped) => "stopped".to_owned(),
                other => format!("{other:?}"),
            });
            seen.push((shown.collect(), written.clone()));
        }
        seen
    }

    fn state(change: &Value) -> Value {
        json!({ "t": "state", "d": { "agent": ROOT, "change": change } })
    }

    fn turn_input(turn: &str, input: &Value) -> Value {
        state(&json!({ "kind": "turn_input", "turn": turn, "input": input, "after_message": "1" }))
    }

    fn over(turn: &str, reason: &str) -> Value {
        let status = if reason == "user" {
            "cancelled"
        } else {
            "completed"
        };
        json!({ "turn_id": turn, "status": status, "num_turns": 1, "reason": reason })
    }

    fn turn_over(outcome: &Value) -> Value {
        state(&json!({ "kind": "turn", "result": { "outcome": outcome } }))
    }

    /// The first thing that a worker writes once the user stops a turn.
    fn stops(turn: &str) -> Value {
        let mut outcome = over(turn, "user");
        outcome["num_turns"] = json!(0);
        outcome["context_size"] = json!(0);
        turn_over(&outcome)
    }

    fn said_by_model(blocks: &[Value]) -> Value {
        json!({ "role": "assistant", "content": blocks })
    }

    fn message_of(id: &str, message: &Value) -> Value {
        json!({ "t": "msg", "id": id, "agent": ROOT, "d": message })
    }

    fn block(text: &str) -> Value {
        json!({ "type": "text", "text": text })
    }

    fn asks() -> Value {
        json!({ "role": "user", "content": [block("a")] })
    }

    fn was_cancelled() -> Value {
        json!({ "role": "user", "content": [block("[Cancelled by user]")], "display_text": "" })
    }

    fn cut_off(text: &str) -> Value {
        said_by_model(&[block(&format!("{text}{CUT_OFF}"))])
    }

    /// What the model wrote at first.
    #[derive(Clone, Copy, Eq, PartialEq)]
    enum First {
        Nothing,
        /// It failed before there was a message, so the next one is no replacement.
        Failed,
        /// It has no message.
        Thoughts,
        /// It is all there.
        Answer,
        /// The user stopped it in a call.
        TextAndCall,
    }

    impl First {
        /// The records of what comes in its place, given the ids and messages behind the prompt.
        fn is_followed_by(self, first: (&str, &Value), others: &[(&str, &Value)]) -> Vec<Value> {
            let (id, message) = first;
            let first = match self {
                Self::Nothing | Self::Failed => message_of(id, message),
                _ => json!({ "t": "group", "records": [
                    turn_input(NEXT_TURN, &Value::Null),
                    { "t": "compaction", "agent": ROOT, "ids": ["1", id], "messages": [asks(), message] },
                ] }),
            };
            let others = others.iter().map(|(id, message)| message_of(id, message));
            iter::once(first).chain(others).collect()
        }

        fn heard(self) -> Vec<Heard> {
            const OLD: &str = "nothing";
            let records = |records: Vec<Value>| records.into_iter().map(Heard::Record);
            if self == Self::Nothing {
                return records(vec![message_of("1", &asks())]).collect();
            }
            let thought = json!({ "type": "thinking_delta", "text": "old" });
            let mut heard = vec![Heard::Stands(false)];
            heard.extend(records(vec![
                turn_input(TURN, &json!({ "message": "a" })),
                turn_input(TURN, &Value::Null),
                message_of("1", &asks()),
            ]));
            heard.push(Heard::Event(thought, 1));
            if self == Self::Failed {
                let mut failed = over(TURN, "error");
                failed["failure"] = json!({ "user_message": REASON });
                heard.extend(records(vec![turn_over(&failed)]));
                heard.push(Heard::Stands(true));
                return heard;
            }
            if self != Self::Thoughts {
                heard.push(Heard::Event(text(OLD), 1));
            }
            if self == Self::Answer {
                heard.extend(records(vec![
                    message_of("2", &said_by_model(&[block(OLD)])),
                    turn_over(&over(TURN, "completed")),
                ]));
                let done = json!({ "type": "turn_complete" });
                heard.extend([Heard::Event(done, 1), Heard::Stands(true)]);
                return heard;
            }
            if self == Self::TextAndCall {
                heard.push(Heard::Event(call(), 1));
            }
            heard.extend(records(vec![stops(TURN)]));
            heard.extend([Heard::Stands(false), Heard::Stopped(2)]);
            if self == Self::TextAndCall {
                heard.extend(records(vec![message_of("2", &cut_off(OLD))]));
            }
            heard.extend(records(vec![
                message_of("2b", &was_cancelled()),
                turn_over(&over(TURN, "user")),
            ]));
            heard.push(Heard::Stands(true));
            heard
        }
    }

    #[test_case(First::Nothing ; "of_a_first_try")]
    #[test_case(First::Failed ; "in_place_of_one_that_failed")]
    #[test_case(First::Thoughts ; "in_place_of_one_that_was_stopped_in_its_thoughts")]
    #[test_case(First::Answer ; "in_place_of_one_that_has_a_message")]
    #[test_case(First::TextAndCall ; "in_place_of_one_that_was_stopped_in_a_call")]
    fn an_answer_is_there_once_in_whatever_order_it_comes(first: First) {
        const ALL: &str = "all of it";
        const THOUGHT: &str = "hm";
        let done = over(NEXT_TURN, "completed");
        let thought = json!({ "type": "thinking", "thinking": THOUGHT });
        let said = said_by_model(&[thought, block(ALL)]);
        let mut records = first.is_followed_by(("3", &said), &[]);
        records.push(turn_over(&done));
        let records: Vec<_> = records.into_iter().map(Heard::Record).collect();
        let events = [
            json!({ "type": "thinking_delta", "text": THOUGHT }),
            text("all "),
            text("of it"),
            json!({ "type": "turn_complete" }),
            json!({ "type": "turn_outcome", "outcome": done }),
        ];
        let events = events.map(|event| Heard::Event(event, 9));
        let stands = [false, true].map(Heard::Stands);
        comes_in_any_order(
            first,
            [&records, &events, &stands],
            &["asked", THOUGHT, ALL],
            false,
        );
    }

    /// Then the messages lack the thoughts, and the old answer is gone all the same.
    #[test_case(First::Answer, false ; "in_its_thoughts")]
    #[test_case(First::Answer, true ; "in_its_text")]
    #[test_case(First::TextAndCall, false ; "in_its_thoughts_behind_a_call")]
    #[test_case(First::TextAndCall, true ; "in_its_text_behind_a_call")]
    #[test_case(First::Thoughts, false ; "in_its_thoughts_behind_others")]
    #[test_case(First::Failed, false ; "in_its_thoughts_after_a_failure")]
    #[test_case(First::Failed, true ; "in_its_text_after_a_failure")]
    #[test_case(First::Nothing, false ; "in_its_thoughts_at_first")]
    #[test_case(First::Nothing, true ; "in_its_text_at_first")]
    fn a_new_answer_that_is_stopped_is_there_once(first: First, has_text: bool) {
        const HALF: &str = "half of it";
        const THOUGHT: &str = "hm";
        let (half, marker) = (cut_off(HALF), was_cancelled());
        let marker = ("3b", &marker);
        let outcome = over(NEXT_TURN, "user");
        let mut records = vec![stops(NEXT_TURN)];
        records.extend(match has_text {
            true => first.is_followed_by(("3", &half), &[marker]),
            false => first.is_followed_by(marker, &[]),
        });
        records.push(turn_over(&outcome));
        let records: Vec<_> = records.into_iter().map(Heard::Record).collect();
        let half = has_text.then(|| text(HALF));
        let next_call = json!({ "type": "tool_pending", "id": "c2", "name": "bash" });
        let mut events = vec![json!({ "type": "thinking_delta", "text": THOUGHT })];
        events.extend(half);
        events.extend([
            next_call,
            json!({ "type": "turn_outcome", "outcome": outcome }),
        ]);
        let events: Vec<_> = events.into_iter().map(|it| Heard::Event(it, 9)).collect();
        let stands = [
            Heard::Stands(false),
            Heard::Stopped(10),
            Heard::Stands(true),
        ];
        let shown = ["asked", THOUGHT, HALF, "bash", "stopped"];
        let shown = shown.into_iter().filter(|it| has_text || *it != HALF);
        let shown: Vec<_> = shown.collect();
        comes_in_any_order(first, [&records, &events, &stands], &shown, true);
    }

    /// It reached the limit of tokens, and one record has it with the prompt to go on. Then the user stops it.
    #[test_case(First::Answer ; "in_place_of_one_that_has_a_message")]
    #[test_case(First::Thoughts ; "in_place_of_one_that_was_stopped_in_its_thoughts")]
    #[test_case(First::TextAndCall ; "in_place_of_one_that_was_stopped_in_a_call")]
    fn a_new_answer_that_has_to_go_on_is_there_once(first: First) {
        const HALF: &str = "half of it";
        const THOUGHT: &str = "hm";
        let thought = json!({ "type": "thinking", "thinking": THOUGHT });
        let messages = [
            asks(),
            said_by_model(&[thought, block(HALF)]),
            was_cancelled(),
        ];
        let outcome = over(NEXT_TURN, "user");
        let records = [
            json!({ "t": "group", "records": [
                turn_input(NEXT_TURN, &Value::Null),
                { "t": "compaction", "agent": ROOT, "ids": ["1", "3", "4"], "messages": messages },
            ] }),
            stops(NEXT_TURN),
            turn_over(&outcome),
        ]
        .map(Heard::Record);
        let events = [
            json!({ "type": "thinking_delta", "text": THOUGHT }),
            text(HALF),
            json!({ "type": "turn_outcome", "outcome": outcome }),
        ]
        .map(|event| Heard::Event(event, 9));
        let stands = [
            Heard::Stands(false),
            Heard::Stopped(10),
            Heard::Stands(true),
        ];
        let shown = ["asked", THOUGHT, HALF, "stopped"];
        comes_in_any_order(first, [&records, &events, &stands], &shown, false);
    }

    /// The events of a whole message may come behind its record, and then it is there twice for a moment. One
    /// that `is_cut_off` never is.
    fn comes_in_any_order(first: First, ways: [&[Heard]; 3], expected: &[&str], is_cut_off: bool) {
        let mut before = first.heard();
        if first != First::Nothing {
            let resend = json!({ "message": "", "resend": "1" });
            before.push(Heard::Record(turn_input(NEXT_TURN, &resend)));
        }
        if first == First::Failed {
            before.push(Heard::Record(turn_input(NEXT_TURN, &Value::Null)));
        }
        let turn_end = ways[0].last().unwrap();
        let next_turn = [Heard::Stands(false), Heard::Event(text("next"), 11)];
        let mut wrong = Vec::new();
        for order in in_any_order(ways.map(<[Heard]>::len)) {
            let mut next = ways.map(<[Heard]>::iter);
            let heard: Vec<&Heard> = order.iter().filter_map(|way| next[*way].next()).collect();
            // What the model wrote up to the fence and comes behind it counts for nothing.
            let end = heard
                .iter()
                .position(|heard| matches!(heard, Heard::Stopped(_)));
            let is_written = |heard: &&Heard| matches!(heard, Heard::Event(event, _) if event["type"] != "turn_outcome");
            if end.is_some_and(|end| heard[end..].iter().any(is_written)) {
                continue;
            }
            let is_first = |heard: &&&Heard| matches!(heard, Heard::Event(..));
            let first_heard = heard.iter().take_while(|it| !is_first(it)).count();
            let seen = hear_all(before.iter().chain(heard.iter().copied()));
            let of_thought = |(shown, written): &Seen| {
                let parts = shown.iter().chain([written]);
                parts
                    .map(|it| it.matches(expected[1]).count())
                    .sum::<usize>()
            };
            // What a stopped one wrote is at no moment there twice. It is only gone between the message that has
            // the text without the thoughts and the news that the user stopped it.
            let steps = &seen[before.len()..];
            let mut steps = steps.iter().enumerate();
            let has_text = |it: &String| it.trim_end_matches(CUT_OFF) == expected[2];
            let bad = steps.find(|(step, seen)| match of_thought(seen) {
                0 => *step >= first_heard && !seen.0.iter().any(has_text),
                count => count > 1,
            });
            let bad = bad.filter(|_| is_cut_off);
            let (shown, written) = seen.last().unwrap();
            if shown != expected || !written.is_empty() || bad.is_some() {
                wrong.push(format!(
                    "{order:?}: {shown:?}, still written: {written:?}, at a step: {bad:?}"
                ));
            }
            // The end of its turn may never come. Then the next one tells that this one is over.
            let heard = heard.into_iter().filter(|heard| !ptr::eq(*heard, turn_end));
            let seen = hear_all(before.iter().chain(heard).chain(&next_turn));
            let (shown, written) = seen.last().unwrap();
            let expected = expected.iter().filter(|it| **it != "stopped").copied();
            // Only that end has it left out.
            let shown = shown.iter().map(|it| it.trim_end_matches(CUT_OFF));
            let shown: Vec<_> = shown.collect();
            if !shown.iter().copied().eq(expected) || written != "next" {
                wrong.push(format!(
                    "{order:?}, no end: {shown:?}, still written: {written:?}"
                ));
            }
        }
        let shown: Vec<_> = wrong.iter().take(12).collect();
        assert!(wrong.is_empty(), "{} {shown:#?}", wrong.len());
    }

    #[test]
    fn thoughts_that_come_in_parts_stay_apart() {
        let thought = |text: &str| json!({ "type": "thinking_delta", "text": text });
        let end = json!({ "type": "thinking_block_end" });
        let events = [
            &end,
            &thought("on"),
            &thought("e"),
            &end,
            &thought("two"),
            &end,
        ];
        let mut lives = lives(&events.map(Value::clone));
        let shown = show(&mut lives, ROOT).0.unwrap();
        assert_eq!(shown.thinking, "one\n\ntwo");
    }

    #[test_case(true ; "its_record_takes_its_place")]
    #[test_case(false ; "the_next_answer_takes_its_place")]
    fn an_answer_stays_until_its_record_is_there(has_record: bool) {
        let mut lives = lives(&[text("all of it")]);
        lives.stands(ROOT, false);
        show(&mut lives, ROOT);
        hear(&mut lives, &[json!({ "type": "turn_complete" })]);
        assert_eq!(show(&mut lives, ROOT), (None, None));
        let next = match has_record {
            true => {
                lives.recorded(&answer());
                live(true, "")
            }
            false => {
                hear(&mut lives, &[text("the next one")]);
                live(true, "the next one")
            }
        };
        assert_eq!(show(&mut lives, ROOT).0, Some(next));
    }

    #[test]
    fn a_compaction_does_not_take_the_next_answer_away() {
        let mut lives = lives(&[]);
        lives.recorded(&Change {
            turned: vec![ROOT.to_owned()],
            ..Change::default()
        });
        hear(
            &mut lives,
            &[text("all of it"), json!({ "type": "turn_complete" })],
        );
        assert_eq!(show(&mut lives, ROOT).0, Some(live(false, "all of it")));
    }

    /// Else its call stands there as one that is still coming.
    #[test]
    fn an_answer_whose_events_all_come_behind_its_record_leaves_nothing() {
        let mut lives = lives(&[]);
        show(&mut lives, ROOT);
        lives.recorded(&answer());
        hear(&mut lives, &[call(), json!({ "type": "turn_complete" })]);
        assert_eq!(show(&mut lives, ROOT).0, None);
    }

    /// The record may overtake the last events of its answer, and so may what the worker says of the
    /// agent.
    #[test_case(&[] ; "while_it_works")]
    #[test_case(&[true] ; "once_it_rests")]
    #[test_case(&[true, false] ; "once_it_works_on_something_else")]
    fn what_comes_behind_the_record_of_its_answer_goes_with_that(is_idle: &[bool]) {
        let mut lives = lives(&[text("all")]);
        lives.stands(ROOT, false);
        lives.recorded(&answer());
        for is_idle in is_idle {
            lives.stands(ROOT, *is_idle);
        }
        hear(
            &mut lives,
            &[text(" of it"), call(), json!({ "type": "turn_complete" })],
        );
        assert_eq!(show(&mut lives, ROOT).0, None);
    }

    #[test]
    fn a_retry_voids_what_was_tried() {
        let mut lives = lives(&[text("Hello wor"), call()]);
        show(&mut lives, ROOT);
        let retry = json!({ "type": "retry", "attempt": 1, "message": "Busy" });
        hear(&mut lives, &[retry]);
        let retried = Live {
            retry: Some(RETRY.to_owned()),
            ..live(true, "")
        };
        assert_eq!(show(&mut lives, ROOT).0, Some(retried));
        hear(&mut lives, &[text("Hello")]);
        assert_eq!(show(&mut lives, ROOT).0, Some(live(false, "Hello")));
    }

    #[test]
    fn another_agent_takes_the_place_of_the_one_before() {
        let mut lives = lives(&[text("mine")]);
        lives.happened(
            &mut Out::default(),
            &Journal::new(true),
            CHILD,
            &happened(&text("its"), 1),
        );
        show(&mut lives, ROOT);
        let its = (Some(live(true, "its")), Some(Status::default()));
        assert_eq!(show(&mut lives, CHILD), its);
    }

    #[test_case(&Change::default(), "Hello\n…\nagain" ; "is_marked")]
    #[test_case(&message(), "Helloagain" ; "is_nothing_behind_a_live_message")]
    #[test_case(&answer(), "again" ; "is_in_the_record")]
    fn what_was_missed(change: &Change, expected: &str) {
        let mut lives = lives(&[text("Hello")]);
        lives.lost();
        lives.ready();
        lives.recorded(change);
        hear(&mut lives, &[text("again")]);
        assert_eq!(show(&mut lives, ROOT).0.unwrap().text, expected);
    }

    #[test]
    fn an_answer_that_began_while_the_link_was_gone_lacks_its_beginning() {
        let mut lives = lives(&[]);
        lives.lost();
        lives.ready();
        hear(&mut lives, &[text("rld"), text("!")]);
        assert_eq!(show(&mut lives, ROOT).0.unwrap().text, "…\nrld!");
    }

    #[test_case(2, None ; "before_the_fence")]
    #[test_case(3, Some("late") ; "after_it")]
    fn what_was_stopped_shows_nowhere(presentation: u64, expected: Option<&str>) {
        let mut lives = lives(&[]);
        lives.stopped(ROOT, 2);
        let late = happened(&text("late"), presentation);
        lives.happened(&mut Out::default(), &Journal::new(true), ROOT, &late);
        let shown = show(&mut lives, ROOT).0;
        assert_eq!(shown.map(|live| live.text).as_deref(), expected);
    }

    #[test_case(&[outcome(Some(REASON))], Some(REASON) ; "a_turn")]
    #[test_case(&[outcome(Some(REASON)), json!({ "type": "background_done", "id": "c1", "is_error": false })], Some(REASON) ; "also_after_a_job")]
    #[test_case(&[outcome(Some(REASON)), text("x")], None ; "until_it_writes")]
    #[test_case(&[outcome(Some(REASON)), call()], None ; "until_it_calls")]
    #[test_case(&[outcome(Some(REASON)), json!({ "type": "compaction_started", "strategy": "summary", "context_size": 9 })], None ; "until_it_compacts")]
    #[test_case(&[outcome(Some(REASON)), outcome(None)], None ; "until_a_turn_works")]
    #[test_case(&[outcome(Some(REASON)), deleted()], Some(REASON) ; "also_after_a_message_was_deleted")]
    #[test_case(&[compacted(FAILED, Some("too long"))], Some("The compaction failed: too long") ; "a_compaction")]
    #[test_case(&[compacted("cancelled", None)], None ; "not_a_cancelled_one")]
    fn a_failure_is_told(events: &[Value], expected: Option<&str>) {
        assert_eq!(failure(&mut lives(events)).as_deref(), expected);
    }

    #[test]
    fn a_failure_goes_when_the_user_sends_something() {
        let mut lives = lives(&[outcome(Some(REASON))]);
        lives.failed(ROOT, FAILED);
        assert_eq!(failure(&mut lives).as_deref(), Some(REASON));
        lives.sent(ROOT);
        assert_eq!(failure(&mut lives), None);
    }

    #[test_case(false ; "in_a_record")]
    #[test_case(true ; "in_a_replay")]
    fn a_failure_that_is_told_again_does_not_come_back(is_replayed: bool) {
        let (mut lives, mut journal) = (lives(&[]), Journal::default());
        let mut read = |lives: &mut Lives, turn: &str| {
            let change = journal.read(&mut Out::default(), &record(turn).to_string());
            if is_replayed {
                lives.replaced(&journal);
            } else {
                lives.recorded(&change);
            }
        };
        read(&mut lives, TURN);
        assert_eq!(failure(&mut lives).as_deref(), Some(REASON));
        lives.sent(ROOT);
        hear(&mut lives, &[outcome(Some(REASON))]);
        lives.failed(ROOT, REASON);
        assert_eq!(failure(&mut lives), None);
        read(&mut lives, NEXT_TURN);
        assert_eq!(failure(&mut lives).as_deref(), Some(REASON));
    }

    #[test]
    fn a_name_that_comes_later_is_told() {
        let mut lives = lives(&[text("Hello")]);
        show(&mut lives, ROOT);
        let writers = Names {
            text: Some("slow".to_owned()),
            thinking: Some("slow thinks".to_owned()),
        };
        lives.written_by(writers.clone());
        let named = Live {
            writer: writers.text,
            thinker: writers.thinking,
            ..live(false, "")
        };
        assert_eq!(show(&mut lives, ROOT).0, Some(named));
    }

    /// After a restart, the calls that run again are announced again. The model does not write them.
    #[test]
    fn a_call_that_runs_again_is_not_written() {
        let mut journal = Journal::new(true);
        let made = json!({ "type": "tool_use", "id": "c1", "name": "bash", "input": {} });
        let record = message_of("1", &said_by_model(&[made]));
        journal.read(&mut Out::default(), &record.to_string());
        let mut lives = lives(&[]);
        lives.happened(&mut Out::default(), &journal, ROOT, &happened(&call(), 1));
        assert_eq!(show(&mut lives, ROOT).0, None);
    }

    #[test]
    fn a_refusal_is_a_notice() {
        let mut out = Out::default();
        let event = json!({ "type": "control_error", "message": REASON });
        Lives::default().happened(&mut out, &Journal::new(true), ROOT, &happened(&event, 1));
        let notices = out.take_notices();
        let told = (notices[0].text.as_str(), notices[0].is_error);
        assert_eq!(told, (REASON, true));
    }
}
