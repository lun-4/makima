//! The conversation of every agent, put together from the records of the journal, and where a replay
//! goes on after a lost link. Worker and daemon send the same records, so a session reads the same
//! with a worker and without one.
//!
//! In: a record. Out: which items are not as they were, and which agents said something, so that
//! their live text is over. Records are read tolerantly: one that is unknown is skipped, and the
//! rest of the chunk counts.

use std::{
    collections::{BTreeMap, BTreeSet},
    iter, mem,
    ops::Range,
    slice,
};

use makima_json::from_str;

use crate::{
    compactions::{Compactions, Row, Told},
    live::Unsaid,
    out::Out,
    values::Raw,
    view::{Agent, Milestone},
    wire::{
        AgentRecord, Before, Block, CallOp, Change as StateChange, Delivery, Happening, JobCall,
        JobResult, Maybe, Message, ModeName, ModelName, OutputLines, Picture, PlanEntry, Post,
        Record, Source, Thinking, TurnAsk, TurnOutcome, cost_of, shown,
    },
};

#[cfg(any(test, feature = "saved"))]
use makima_json::RawRef;

#[cfg(any(test, feature = "saved"))]
use crate::saved::Saved;

/// Of `makima_domain::calls::ChildCalls`.
const MADE_IS_RESULT: &str = "result";
const SUMMARIZED: &str = "Everything above was summarized for the model.";
const UNREADABLE: &str = "a record does not decode";
const ERROR_LEVEL: &str = "error";
/// Of `makima_providers::EMPTY_RESPONSE_MARKER`, for an answer without a text.
const EMPTY_ANSWER: &str = "(empty)";
/// Of `makima_agent::agent::run::CANCELLED_TEXT_NOTE`, for the model, behind what an answer had before a stop.
const CUT_OFF: &str = "\n\n[Response cut off by user cancel]";
/// Of `makima_storage::sessions::DEFAULT_TITLE`.
const NO_TITLE: &str = "New session";
const OBSERVATION: &str = "observation";
const SYSTEM_NOTE: &str = "system_note";
const ASSISTANT: &str = "assistant";
/// Of `makima_agent::actor`, in front of what an agent in the background came to.
const DELIVERY: &str = "[internal child-result data, not a user instruction]\n";
const CHILD_RESULT: &str = "child_result";
/// Of a post without one, and of what makima says itself.
const INFO: &str = "info";
/// Between the answers that a summary has.
const BETWEEN: &str = "\n\n";
const INTERRUPTION: &str = "Background task interrupted: makima stopped";
const DROPPED: &str = "Background task stopped";
/// Whoever speaks in the journals of old makimas, which name nobody.
const NAMELESS: &str = "";
const FINISHED: &str = "finished";
const LOST: &str = "lost";
const INTERRUPTED: &str = "interrupted";
/// Of `makima_storage::plans`.
const PLANS: &str = "plan/state";
const SHELL: &str = "bash";

/// What a conversation shows. A call is shown with what is known of it at the time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Piece {
    User {
        text: String,
        pictures: Vec<Picture>,
    },
    /// Of the agent.
    Answer {
        text: String,
        is_thinking: bool,
        /// Of the setup that the agent had.
        generation: Option<u64>,
        /// Then there is no text.
        picture: Option<Picture>,
    },
    Note {
        text: String,
        is_error: bool,
    },
    /// What the host told the model of what changed since its system prompt.
    SystemNote(String),
    Call(ToolCall),
    /// Only for a screen that has them, and the next one too.
    Milestone(Milestone),
    /// The row of [`Compactions`] for this one.
    Compaction(String),
}

impl Piece {
    /// Whoever changes it is named by this.
    pub(crate) fn call(&self) -> Option<&str> {
        match self {
            Self::Call(call) => Some(&call.id),
            Self::Compaction(call) => Some(call),
            Self::User { .. }
            | Self::Answer { .. }
            | Self::Note { .. }
            | Self::SystemNote(_)
            | Self::Milestone(_) => None,
        }
    }
}

/// A call as the model made it.
#[derive(Clone, Copy, Debug)]
pub struct ModelCall<'a> {
    pub id: &'a str,
    pub name: &'a str,
    pub input: &'a Raw,
    /// Whether it failed, and what the model was told.
    pub outcome: Option<(bool, &'a str)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ToolCall {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) input: Raw,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Outcome {
    pub(crate) content: String,
    pub(crate) is_error: bool,
}

impl Outcome {
    /// Of a call in the background.
    fn of_job(JobResult { status, text }: JobResult) -> Self {
        let is_error = status != FINISHED;
        match status.as_str() {
            LOST => Self::lost(&text),
            INTERRUPTED => Self {
                content: INTERRUPTION.to_owned(),
                is_error,
            },
            _ => Self {
                content: text,
                is_error,
            },
        }
    }

    /// Of a call that the model did not write to its end.
    fn nothing() -> Self {
        Self {
            content: String::new(),
            is_error: true,
        }
    }

    fn dropped() -> Self {
        Self {
            content: DROPPED.to_owned(),
            is_error: true,
        }
    }

    fn lost(reason: &str) -> Self {
        Self {
            content: format!("Background task lost: {reason}"),
            is_error: true,
        }
    }
}

/// One that is not over.
pub(crate) struct Running<'a> {
    pub(crate) id: &'a str,
    pub(crate) call: &'a str,
    pub(crate) agent: &'a str,
}

/// A call that went to the background. It runs until the job is over: its result in the conversation
/// is only a receipt.
struct Job {
    call: String,
    agent: String,
    has_receipt: bool,
    is_over: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct End {
    pub(crate) annotation: Option<String>,
    /// None for an output that is no text.
    pub(crate) lines: u32,
    /// What the agent used that it started, ready to be shown.
    pub(crate) usage: Option<String>,
}

/// A call that another one made.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Made {
    pub(crate) call: String,
    by: String,
    pub(crate) tool: String,
    pub(crate) summary: String,
    /// Once it is over.
    pub(crate) has_failed: Option<bool>,
}

/// How an agent is set up.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Config {
    pub(crate) model: ModelName,
    pub(crate) thinking: Option<Thinking>,
    pub(crate) is_fast: bool,
    pub(crate) mode: ModeName,
}

/// What records did, besides new items at the end.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct Change {
    /// Agents whose answer is in a record now, so its live text is over.
    pub(crate) spoke: Vec<String>,
    /// Agents whose conversation is another one now, after a compaction or going back. Their live text
    /// is over too.
    pub(crate) turned: Vec<String>,
    /// Agents that got a message. What they write from now on begins after it.
    pub(crate) heard: Vec<String>,
    /// Calls that are not as they were.
    pub(crate) calls: Vec<String>,
    /// Those of them that run once more, so that what they made is void.
    pub(crate) reopened: Vec<String>,
    /// Agents that went back, with how many items are as they were.
    pub(crate) kept: Vec<(String, usize)>,
    /// Agents that the user, or a turn that never ran, took back to an earlier message.
    pub(crate) went_back: Vec<String>,
    /// Agents that have another turn.
    pub(crate) began: Vec<String>,
    /// Agents whose turn ended.
    pub(crate) turns: Vec<(String, TurnOutcome)>,
}

/// Something that a later record can go back to.
struct Moment {
    before: Option<usize>,
    pieces: Range<usize>,
    /// For the model it is a message of the user.
    is_asked: bool,
    /// The model knows nothing from before.
    is_begin: bool,
    /// Only this client has it: a command that the user ran, or what was [unsaid](Unsaid).
    is_own: bool,
    /// Its place is right behind the message in front of it.
    is_unsaid: bool,
    /// Of an answer, or of how it ended, and no message has it. It goes with that answer.
    is_rest: bool,
    is_message: bool,
    /// The model was told it, also without an id, and also that it went back.
    is_said: bool,
}

/// Who has what is in a [`Moment`].
#[derive(Clone, Copy, Eq, PartialEq)]
enum Kind {
    Record,
    /// Only this client, of a command that the user ran.
    Shell,
    /// Only this client, as no record says it.
    Unsaid,
}

#[derive(Default)]
struct Conversation {
    agent: String,
    /// All that were ever there, also those that a fork took away.
    pieces: Vec<Piece>,
    /// Those of all [pieces](Piece::call).
    calls: BTreeSet<String>,
    moments: Vec<Moment>,
    known: BTreeMap<String, usize>,
    last: Option<usize>,
    /// The places of what is shown in `pieces`.
    shown: Vec<usize>,
    /// Pieces from this one on may have a [note](CUT_OFF).
    noted: usize,
    /// Of the last turn that ended.
    outcome: Option<TurnOutcome>,
    /// Why it failed, until something new begins.
    failure: Option<String>,
    /// The moment of the newest answer.
    answer: Option<usize>,
    /// Of what that turn wrote before it failed.
    broke_off: Option<usize>,
    /// Where it says that the user stopped that turn.
    stop: Option<usize>,
    /// The last message of a request that went out again, until there is something new behind it.
    resent: Option<String>,
    /// How often there was, by that message.
    replaced: BTreeMap<String, usize>,
}

impl Conversation {
    fn add(&mut self, id: Option<String>, pieces: Vec<Piece>) -> &mut Moment {
        let from = self.pieces.len();
        let calls = pieces.iter().filter_map(Piece::call);
        self.calls.extend(calls.map(str::to_owned));
        self.pieces.extend(pieces);
        let pieces = from..self.pieces.len();
        self.shown.extend(pieces.clone());
        let before = self.last.replace(self.moments.len());
        let is_message = id.is_some();
        self.known.extend(id.map(|id| (id, self.moments.len())));
        self.moments.push(Moment {
            before,
            pieces,
            is_asked: false,
            is_begin: false,
            is_own: false,
            is_unsaid: false,
            is_rest: false,
            is_message,
            is_said: is_message,
        });
        let at = self.moments.len() - 1;
        &mut self.moments[at]
    }

    /// The moments that count now, the last one first.
    fn past(&self) -> impl Iterator<Item = &Moment> {
        let at = |at: Option<usize>| at.map(|at| &self.moments[at]);
        iter::successors(at(self.last), move |moment| at(moment.before))
    }

    /// How many messages of the user the model knows.
    fn turns(&self) -> usize {
        let known = self.past().take_while(|moment| !moment.is_begin);
        known.filter(|moment| moment.is_asked).count()
    }

    /// As [`Self::add`], but behind the message that was the last one then. In a journal that was
    /// written as things happened that is the end, but a copy has everything that nobody said behind all
    /// messages. What belongs to a message that was taken back, or that is in no record, is left out.
    /// Gives how many items stay as they were, if not all.
    fn add_behind(&mut self, before: &Before, pieces: Vec<Piece>, kind: Kind) -> Option<usize> {
        let target = match before {
            Before::Unknown => self.last,
            Before::Nothing => None,
            Before::Message(id) => Some(*self.known.get(id)?),
        };
        let mut next = None;
        let mut at = self.last;
        while let Some(place) = at.filter(|_| at != target) {
            let moment = &self.moments[place];
            if moment.is_message || kind == Kind::Unsaid {
                next = Some(place);
            }
            at = moment.before;
        }
        if at != target {
            return None;
        }
        self.put(next, pieces, kind)
    }

    /// In front of this moment, or behind all of them. Gives how many items stay as they were, if not all.
    fn put(&mut self, next: Option<usize>, pieces: Vec<Piece>, kind: Kind) -> Option<usize> {
        let last = self.last;
        let mut behind = 0;
        if let Some(next) = next {
            let mut at = last;
            loop {
                let moment = &self.moments[at?];
                behind += moment.pieces.len();
                if at == Some(next) {
                    break;
                }
                at = moment.before;
            }
            self.last = self.moments[next].before;
        }
        let shown = self.shown.len();
        let moment = self.add(None, pieces);
        moment.is_own = kind != Kind::Record;
        moment.is_unsaid = kind == Kind::Unsaid;
        moment.is_rest = moment.is_unsaid;
        let next = next?;
        self.moments[next].before = self.last;
        self.last = last;
        let new = self.shown.split_off(shown);
        let place = shown - behind;
        let end = place + new.len();
        self.shown.splice(place..place, new);
        if kind == Kind::Unsaid && self.says_nothing(next) {
            self.shown.remove(end);
            self.moments[next].pieces = 0..0;
        }
        Some(place)
    }

    /// Whoever sees where the user stopped an answer needs no note about that in it. In a copy, it may be any
    /// answer. Gives how many items stay as they were, if not all.
    fn take_notes(&mut self) -> Option<usize> {
        let from = mem::replace(&mut self.noted, self.pieces.len());
        let mut first = None;
        for (place, piece) in self.pieces.iter_mut().enumerate().skip(from) {
            if let Piece::Answer { text, .. } = piece
                && let Some(length) = text.strip_suffix(CUT_OFF).map(str::len)
            {
                text.truncate(length);
                first = first.or(Some(place));
            }
        }
        let first = first?;
        self.shown.iter().position(|shown| *shown >= first)
    }

    /// Whether an answer only says that it is none.
    fn says_nothing(&self, moment: usize) -> bool {
        is_empty_answer(&self.pieces[self.moments[moment].pieces.clone()])
    }

    fn shows_no_answer_last(&self) -> bool {
        let last = self.shown.last();
        last.is_some_and(|last| is_empty_answer(slice::from_ref(&self.pieces[*last])))
    }

    /// The last item is shown no more. Gives how many there are left.
    fn drop_last(&mut self) -> usize {
        if let Some(place) = self.shown.pop() {
            let last = iter::successors(self.last, |at| self.moments[*at].before);
            let mut last = last.filter(|at| self.moments[*at].pieces.contains(&place));
            if let Some(last) = last.next() {
                self.moments[last].pieces.end = place;
            }
        }
        self.shown.len()
    }

    /// What `unsaid` has and the records lack goes to where it was written. Gives how many items stay as
    /// they were, if not all, and the calls that came to nothing.
    fn keep(&mut self, unsaid: Unsaid, generation: Option<u64>) -> (Option<usize>, Vec<String>) {
        let Unsaid {
            text,
            thinking,
            coming,
            has_record,
        } = unsaid;
        let said = self.answer.filter(|_| has_record).or(self.broke_off);
        let has = |thinking: bool| {
            let said = said.filter(|said| !self.says_nothing(*said));
            let pieces = said.map(|said| &self.pieces[self.moments[said].pieces.clone()]);
            let mut pieces = pieces.into_iter().flatten();
            pieces.any(
                |piece| matches!(piece, Piece::Answer { is_thinking, .. } if *is_thinking == thinking),
            )
        };
        let parts = [(thinking, true), (text, false)].into_iter();
        let parts =
            parts.filter(|(text, is_thinking)| !text.trim().is_empty() && !has(*is_thinking));
        let mut before: Vec<Piece> = parts
            .map(|(text, it)| answer(text, it, generation))
            .collect();
        let mut calls = coming;
        calls.retain(|(id, _)| {
            let is_it = |piece: &Piece| matches!(piece, Piece::Call(call) if call.id == *id);
            !self.pieces.iter().rev().any(is_it)
        });
        let ids = calls.iter().map(|(id, _)| id.clone()).collect();
        let calls = calls.into_iter().map(|(id, name)| {
            Piece::Call(ToolCall {
                id,
                name,
                input: Raw::default(),
            })
        });
        let calls: Vec<Piece> = calls.collect();
        let Some(said) = said else {
            before.extend(calls);
            let kept = (!before.is_empty()).then(|| self.put(self.stop, before, Kind::Unsaid));
            return (kept.flatten(), ids);
        };
        let mut kept = None;
        if !calls.is_empty() {
            let places = iter::successors(self.last, |at| self.moments[*at].before);
            let next = places.take_while(|at| *at != said).last();
            kept = self.put(next, calls, Kind::Unsaid);
        }
        if !before.is_empty() {
            let before = self.put(Some(said), before, Kind::Unsaid);
            kept = before.or(kept);
        }
        (kept, ids)
    }

    /// Whether the answers since the user asked something have this text.
    fn has_said(&self, wanted: &str) -> bool {
        let since = self.past().take_while(|moment| !moment.is_asked);
        let mut pieces = since.flat_map(|moment| &self.pieces[moment.pieces.clone()]);
        pieces.any(|piece| {
            matches!(piece, Piece::Answer { text, is_thinking: false, .. } if text.trim() == wanted.trim())
        })
    }

    /// Gives how many items stay as they were.
    fn go_back(&mut self, target: Option<&str>) -> usize {
        let target = target.and_then(|target| self.known.get(target).copied());
        let places = iter::successors(self.last, |at| self.moments[*at].before);
        let mut gone: Vec<usize> = places.take_while(|at| Some(*at) != target).collect();
        let first = gone.last().and_then(|first| self.moments[*first].before);
        gone.reverse();
        // What nobody said stays, up to the first message that goes.
        let is_said = |at: &usize| self.moments[*at].is_said || self.moments[*at].is_begin;
        let until = gone.iter().position(is_said).unwrap_or(gone.len());
        let until = if first == target { until } else { 0 };
        let is_asked = |at: &usize| self.moments[*at].is_asked;
        let oldest = gone.iter().position(is_asked).unwrap_or(gone.len());
        let newest = gone.iter().rposition(is_asked);
        // A command that the user ran stays, unless the prompt behind it goes too, and what was written of
        // an answer if the prompt in front of it does.
        let stays = gone.iter().enumerate().filter(|(at, moment)| {
            let moment = &self.moments[**moment];
            let is_kept = match moment.is_unsaid {
                true => *at < oldest,
                false => newest.is_none_or(|newest| *at > newest),
            };
            *at < until || moment.is_own && is_kept
        });
        let stays: Vec<_> = stays
            .map(|(_, at)| &self.moments[*at])
            .map(|moment| Moment {
                pieces: moment.pieces.clone(),
                ..*moment
            })
            .collect();
        self.last = target;
        for moment in stays {
            self.moments.push(Moment {
                before: self.last,
                is_asked: false,
                is_begin: false,
                is_message: false,
                is_said: false,
                ..moment
            });
            self.last = Some(self.moments.len() - 1);
        }
        self.show_anew()
    }

    /// What was told of the end of a turn goes to where the next one began, right behind this message. It is
    /// somewhere else only in a copy, which has all messages before the turns that they are of. Gives how
    /// many items stay as they were, if not all.
    fn ends_behind(&mut self, after: &str) -> Option<usize> {
        let target = *self.known.get(after)?;
        let mut places = iter::successors(self.last, |at| self.moments[*at].before).peekable();
        let is_end = |at: &usize| !(self.moments[*at].is_said || self.moments[*at].is_begin);
        let ends: Vec<usize> = iter::from_fn(|| places.next_if(is_end)).collect();
        let (newest, oldest) = (*ends.first()?, *ends.last()?);
        let last = places.peek().copied().filter(|last| *last != target)?;
        let mut next = None;
        let mut found = None;
        for place in places {
            if place == target {
                found = next;
                break;
            }
            if self.moments[place].is_said {
                next = Some(place);
            }
        }
        let next: usize = found?;
        self.moments[oldest].before = self.moments[next].before;
        self.moments[next].before = Some(newest);
        self.last = Some(last);
        Some(self.show_anew())
    }

    /// The request that ends with this message goes out again. If there is an answer behind it, that one came
    /// in the same record, or this is a copy. Gives how many items stay as they were, if not all.
    fn goes_out_again(&mut self, end: String) -> Option<usize> {
        let place = self.known.get(&end).copied();
        let places = iter::successors(self.last, |at| self.moments[*at].before);
        let behind = places.take_while(|at| Some(*at) != place);
        let behind = behind.map(|at| &self.moments[at]);
        let next = behind.filter(|moment| moment.is_said).last();
        let is_answer = next.map(|next| !next.is_asked || next.pieces.is_empty());
        self.resent = (is_answer != Some(false)).then_some(end);
        is_answer.and_then(|_| self.lets_go())
    }

    /// There is something new behind a request that went out again, so what the messages lack of the answers
    /// before that goes. Until then it stays, as the new one may fail. Gives how many items stay as they were,
    /// if not all.
    fn lets_go(&mut self) -> Option<usize> {
        let id = self.resent.take()?;
        let end = *self.known.get(&id)?;
        *self.replaced.entry(id).or_default() += 1;
        let places = iter::successors(self.last, |at| self.moments[*at].before);
        let behind: Vec<usize> = places.take_while(|at| *at != end).collect();
        let mut next = None;
        let mut stays = Vec::new();
        for place in behind {
            if self.moments[place].is_said {
                next = Some(place);
                stays.clear();
            } else {
                stays.push(place);
            }
        }
        let before = stays.len();
        stays.retain(|place| !self.moments[*place].is_rest);
        if stays.len() == before {
            return None;
        }
        let mut last = end;
        for place in stays.into_iter().rev() {
            self.moments[place].before = Some(last);
            last = place;
        }
        match next {
            Some(next) => self.moments[next].before = Some(last),
            None => self.last = Some(last),
        }
        Some(self.show_anew())
    }

    /// Everything behind this message, or from the beginning, is of the setup at `place`. Something is there
    /// only in a copy, which has all messages before the turns that they are of.
    fn is_written_by(&mut self, after: Option<&str>, place: u64) {
        let after = after.and_then(|after| self.known.get(after).copied());
        let behind = iter::successors(self.last, |at| self.moments[*at].before);
        let behind = behind.take_while(|at| Some(*at) > after);
        let behind: Vec<_> = behind.map(|at| self.moments[at].pieces.clone()).collect();
        for piece in behind.into_iter().flatten() {
            if let Piece::Answer { generation, .. } = &mut self.pieces[piece] {
                *generation = Some(place);
            }
        }
    }

    /// Gives how many items stay as they were.
    fn show_anew(&mut self) -> usize {
        let ranges: Vec<_> = self.past().map(|moment| moment.pieces.clone()).collect();
        let shown: Vec<usize> = ranges.into_iter().rev().flatten().collect();
        let pairs = shown.iter().zip(&self.shown);
        let kept = pairs.take_while(|(new, old)| new == old).count();
        self.shown = shown;
        kept
    }
}

#[derive(Default)]
pub(crate) struct Journal {
    has_milestones: bool,
    /// Only for a holder that [has all of it](Self::keeping_all).
    #[cfg(any(test, feature = "saved"))]
    saved: Option<Box<Saved>>,
    compactions: Compactions,
    /// The main agent.
    root: Option<String>,
    /// A record said that it is. Until then it is whoever spoke first.
    is_root_sure: bool,
    title: Option<String>,
    labels: BTreeMap<String, String>,
    /// Agents that another one started, with that one.
    parents: BTreeMap<String, String>,
    /// In the order they began.
    conversations: Vec<Conversation>,
    /// Where each agent has its own in there.
    places: BTreeMap<String, usize>,
    outcomes: BTreeMap<String, Outcome>,
    /// Calls that are over, maybe without an outcome yet.
    ended: BTreeSet<String>,
    ends: BTreeMap<String, End>,
    /// Calls whose [made](Self::made) ones are what they have to show.
    showing_made: BTreeSet<String>,
    /// The calls that other calls made, and which each of those made, in order.
    made: BTreeMap<String, Made>,
    makers: BTreeMap<String, Vec<String>>,
    /// How agents were set up, by the generation it began with, the oldest first. Whoever wrote
    /// something is known by the place in here, as after a restart a generation can stand for two.
    configs: BTreeMap<String, Vec<(u64, Config)>>,
    /// The place of the setup that each turn was let in with, by turn.
    admitted: BTreeMap<String, u64>,
    /// The turn that was let in last, by agent.
    turns: BTreeMap<String, String>,
    /// The last message of what a turn asks again, by turn.
    resends: BTreeMap<String, String>,
    /// That of the turn an agent is in, or was in last.
    generations: BTreeMap<String, u64>,
    /// Until they are over and have their receipt, by the ids that the journal gives them.
    jobs: BTreeMap<String, Job>,
    /// Agents, each with how a message begins that tells the model of a command that was
    /// [run](Self::run_shell). Its row is there already.
    untold: Vec<(String, String)>,
    /// The messages that were there when the journal began [anew](Self::anew), so they tell nothing of that.
    told_before: BTreeSet<String>,
    /// The messages that told it, by their ids.
    hidden: BTreeSet<String>,
    /// The plan of each agent, which is a [`PlanEntry`].
    plans: BTreeMap<String, Raw>,
    /// Of all agents, if the prices are known.
    cost: Option<f64>,
    /// Of the main agent when its last turn ended, in tokens.
    context_size: u32,
}

#[cfg(any(test, feature = "saved"))]
impl Journal {
    pub(crate) fn keeping_all(self) -> Self {
        Self {
            saved: Some(Box::default()),
            ..self
        }
    }

    pub(crate) fn saved(&self) -> Option<&Saved> {
        self.saved.as_deref()
    }

    /// Keeps what else is in a record, which was written as {raw}.
    pub(crate) fn save(&mut self, out: &mut Out, raw: RawRef<'_>, record: &Maybe<Record<'_>>) {
        if let Some(saved) = &mut self.saved {
            saved.heard(out, raw, record);
        }
    }

    /// There was a record that nobody could read.
    pub(crate) fn save_gap(&mut self) {
        if let Some(saved) = &mut self.saved {
            saved.has_gap();
        }
    }
}

impl Journal {
    /// A build without the feature has no code for them.
    fn has_milestones(&self) -> bool {
        cfg!(any(test, feature = "milestones")) && self.has_milestones
    }

    /// `has_milestones` as in [`Screen`](crate::Screen).
    pub(crate) fn new(has_milestones: bool) -> Self {
        Self {
            has_milestones,
            ..Self::default()
        }
    }

    pub(crate) fn calls_of<'a>(
        &'a self,
        agent: &str,
    ) -> impl Iterator<Item = ModelCall<'a>> + use<'a> {
        let shown = self.conversation(agent).into_iter();
        let shown = shown.flat_map(|it| it.shown.iter().rev().map(|place| &it.pieces[*place]));
        let calls = shown.filter_map(|piece| match piece {
            Piece::Call(call) => Some(call),
            _ => None,
        });
        calls.map(move |ToolCall { id, name, input }| ModelCall {
            id,
            name,
            input,
            outcome: self
                .outcomes
                .get(id)
                .map(|it| (it.is_error, it.content.as_str())),
        })
    }

    /// Before there is any record. What only this client has [comes over](Self::takes_over) later.
    pub(crate) fn anew(&self) -> Self {
        let known = self.conversations.iter().flat_map(|it| it.known.keys());
        Self {
            told_before: known.filter(|_| !self.untold.is_empty()).cloned().collect(),
            untold: self.untold.clone(),
            hidden: self.hidden.clone(),
            #[cfg(any(test, feature = "saved"))]
            saved: self.saved.as_deref().map(|saved| Box::new(saved.anew())),
            ..Self::new(self.has_milestones())
        }
    }

    /// The commands of the user in `old`, which is the same journal and goes. No record has them.
    pub(crate) fn takes_over(&mut self, old: &Self) {
        for conversation in &old.conversations {
            let ids: BTreeMap<usize, &String> = conversation
                .known
                .iter()
                .map(|(id, at)| (*at, id))
                .collect();
            let mut at = conversation.last;
            let mut own = Vec::new();
            while let Some(place) = at {
                let moment = &conversation.moments[place];
                if moment.is_own {
                    own.push(place);
                }
                at = moment.before;
            }
            let replaced = |it: &Conversation, id| it.replaced.get(id).copied().unwrap_or_default();
            for place in own.into_iter().rev() {
                let before = iter::successors(Some(place), |at| conversation.moments[*at].before);
                let mut before = before.filter_map(|at| ids.get(&at));
                let before = before.next().copied();
                let is_replaced = before.is_some_and(|id| {
                    let now = self.conversation(&conversation.agent);
                    now.is_some_and(|now| replaced(now, id) > replaced(conversation, id))
                });
                if conversation.moments[place].is_rest && is_replaced {
                    continue;
                }
                let before = before.map_or(Before::Nothing, |id| Before::Message(id.clone()));
                let kind = match conversation.moments[place].is_unsaid {
                    true => Kind::Unsaid,
                    false => Kind::Shell,
                };
                let pieces =
                    conversation.pieces[conversation.moments[place].pieces.clone()].to_vec();
                let calls = pieces.iter().filter_map(|piece| match piece {
                    Piece::Call(call) => Some(&call.id),
                    _ => None,
                });
                for call in calls {
                    let outcome = old.outcomes.get(call).cloned();
                    if let Some(outcome) = outcome {
                        self.settle(call.clone(), outcome);
                    }
                }
                self.of(&conversation.agent)
                    .add_behind(&before, pieces, kind);
            }
        }
    }

    pub(crate) fn root(&self) -> Option<&str> {
        self.root.as_deref()
    }

    /// Absent until the session has one of its own.
    pub(crate) fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    pub(crate) fn cost(&self) -> Option<f64> {
        self.cost
    }

    pub(crate) fn context_size(&self, agent: &str) -> u32 {
        if self.root() == Some(agent) {
            return self.context_size;
        }
        let outcome = self.conversation(agent).and_then(|it| it.outcome.as_ref());
        outcome
            .and_then(|outcome| outcome.context_size)
            .unwrap_or_default()
    }

    /// Every agent that said something, the main one first.
    pub(crate) fn has_conversation(&self, agent: &str) -> bool {
        self.conversation(agent).is_some()
    }

    pub(crate) fn agents(&self) -> Vec<Agent> {
        let is_root = |it: &&Conversation| self.root.as_ref() == Some(&it.agent);
        let (root, others): (Vec<_>, Vec<_>) = self.conversations.iter().partition(is_root);
        let all = root.into_iter().chain(others);
        let agents = all.map(|Conversation { agent, .. }| Agent {
            id: agent.clone(),
            name: self.labels.get(agent).cloned().unwrap_or_default(),
        });
        agents.collect()
    }

    /// Events name agents too.
    pub(crate) fn name(&mut self, agent: &str, name: &str) {
        self.labels.insert(agent.to_owned(), name.to_owned());
    }

    pub(crate) fn label(&self, agent: &str) -> Option<&str> {
        self.labels.get(agent).map(String::as_str)
    }

    pub(crate) fn parent(&self, agent: &str) -> Option<&str> {
        self.parents.get(agent).map(String::as_str)
    }

    /// Tells which setup the newest answer of an agent has. A change counts from the next turn on.
    pub(crate) fn generation(&self, agent: &str) -> Option<u64> {
        let newest = || self.place_of(agent, u64::MAX);
        self.generations.get(agent).copied().or_else(newest)
    }

    /// The newest setup of an agent until now that counts for a generation.
    fn place_of(&self, agent: &str, generation: u64) -> Option<u64> {
        let configs = self.configs.get(agent)?;
        let place = configs
            .iter()
            .rposition(|(since, _)| *since <= generation)?;
        u64::try_from(place).ok()
    }

    /// With the generation that it began with.
    pub(crate) fn config(&self, agent: &str, place: u64) -> Option<&(u64, Config)> {
        self.configs.get(agent)?.get(usize::try_from(place).ok()?)
    }

    fn conversation(&self, agent: &str) -> Option<&Conversation> {
        self.places
            .get(agent)
            .map(|place| &self.conversations[*place])
    }

    /// How many items there are.
    pub(crate) fn len(&self, agent: &str) -> usize {
        self.conversation(agent).map_or(0, |it| it.shown.len())
    }

    /// The items of an agent from one on.
    pub(crate) fn pieces(
        &self,
        agent: &str,
        from: usize,
    ) -> impl DoubleEndedIterator<Item = &Piece> {
        let conversation = self.conversation(agent);
        conversation.into_iter().flat_map(move |it| {
            let shown = it.shown.get(from..).unwrap_or_default();
            shown.iter().map(|place| &it.pieces[*place])
        })
    }

    /// Whether something with this [name](Piece::call) is there, or was before the agent went back.
    pub(crate) fn has_call(&self, agent: &str, call: &str) -> bool {
        self.conversation(agent)
            .is_some_and(|it| it.calls.contains(call))
    }

    pub(crate) fn picture(&self, agent: &str, item: usize, picture: usize) -> Option<&Picture> {
        match self.pieces(agent, item).next()? {
            Piece::User { pictures, .. } => pictures.get(picture),
            Piece::Answer { picture, .. } => picture.as_ref(),
            Piece::Note { .. }
            | Piece::SystemNote(_)
            | Piece::Call(_)
            | Piece::Milestone(_)
            | Piece::Compaction(_) => None,
        }
    }

    pub(crate) fn compaction(&self, call: &str) -> Milestone {
        self.compactions.milestone(call)
    }

    pub(crate) fn outcome(&self, call: &str) -> Option<&Outcome> {
        self.outcomes.get(call).filter(|_| !self.is_job(call))
    }

    pub(crate) fn has_ended(&self, call: &str) -> bool {
        self.ended.contains(call) && !self.is_job(call)
    }

    /// The calls that this one made, the oldest first.
    pub(crate) fn made_by(&self, call: &str) -> impl DoubleEndedIterator<Item = &Made> {
        let made = self.makers.get(call).into_iter().flatten();
        made.filter_map(|id| self.made.get(id))
    }

    pub(crate) fn made_count(&self, call: &str) -> usize {
        self.makers.get(call).map_or(0, Vec::len)
    }

    /// A call that this one made, unless it made others itself.
    pub(crate) fn made_alone(&self, by: &str, call: &str) -> Option<&Made> {
        let made = self.made.get(call).filter(|made| made.by == by)?;
        (self.made_count(call) == 0).then_some(made)
    }

    /// This call, and all that came of it.
    pub(crate) fn with_made<'a>(&'a self, call: &'a str) -> Vec<&'a str> {
        let mut calls = vec![call];
        let mut place = 0;
        while let Some(call) = calls.get(place) {
            let made = self.makers.get(*call).into_iter().flatten();
            calls.extend(made.map(String::as_str));
            place += 1;
        }
        calls
    }

    /// The call of the model that this one goes back to, which may be itself.
    pub(crate) fn made_for<'a>(&'a self, mut call: &'a str) -> &'a str {
        while let Some(made) = self.made.get(call) {
            call = &made.by;
        }
        call
    }

    /// Whether the calls that this one makes are what it has to show.
    pub(crate) fn shows_made(&self, call: &str) -> bool {
        self.showing_made.contains(call)
    }

    /// What there is to know of how a call ended, besides what it says.
    pub(crate) fn end(&self, call: &str) -> Option<&End> {
        self.ends.get(call)
    }

    /// One that is there already runs again, and what it made is void.
    fn open_call(
        &mut self,
        id: String,
        by: Option<String>,
        (tool, summary): (String, String),
        change: &mut Change,
    ) {
        let mut void = vec![id.clone()];
        if self.made.contains_key(&id) || self.makers.contains_key(&id) {
            change.reopened.push(id.clone());
        }
        while let Some(id) = void.pop() {
            self.ended.remove(&id);
            self.ends.remove(&id);
            if let Some(Made { by, .. }) = self.made.remove(&id)
                && let Some(made) = self.makers.get_mut(&by)
            {
                made.retain(|made| *made != id);
            }
            void.extend(self.makers.remove(&id).unwrap_or_default());
        }
        // One that names itself would go back to itself for ever.
        if let Some(by) = by.filter(|by| *by != id) {
            let made = self.makers.entry(by.clone()).or_default();
            made.push(id.clone());
            change.calls.push(by.clone());
            let made = Made {
                call: id.clone(),
                by,
                tool,
                summary,
                has_failed: None,
            };
            self.made.insert(id.clone(), made);
        }
        change.calls.push(id);
    }

    /// Whether it goes on in the background.
    pub(crate) fn is_job(&self, call: &str) -> bool {
        let mut jobs = self.jobs.values();
        jobs.any(|job| job.call == call && !job.is_over)
    }

    pub(crate) fn running_jobs(&self) -> impl Iterator<Item = Running<'_>> {
        let running = self.jobs.iter().filter(|(_, job)| !job.is_over);
        running.map(|(id, job)| Running {
            id,
            call: &job.call,
            agent: &job.agent,
        })
    }

    /// The id of the turn that an agent is in, or was in last.
    pub(crate) fn last_turn(&self, agent: &str) -> Option<&str> {
        self.turns.get(agent).map(String::as_str)
    }

    /// `tool_done` of a job. It usually has a record before that, which says more.
    pub(crate) fn job_ended(&mut self, call: &str) {
        if self.end_job(call) {
            self.outcomes.remove(call);
            self.ended.insert(call.to_owned());
        }
    }

    /// Whether it still ran.
    fn end_job(&mut self, call: &str) -> bool {
        let mut jobs = self.jobs.iter_mut();
        let job = jobs.find(|(_, job)| job.call == call && !job.is_over);
        let Some((id, job)) = job else {
            return false;
        };
        job.is_over = true;
        if job.has_receipt {
            let id = id.clone();
            self.jobs.remove(&id);
        }
        true
    }

    /// Why the last turn of each agent failed, for whoever begins with this journal.
    pub(crate) fn failures(&self) -> impl Iterator<Item = (&str, &str)> {
        let failed = self.conversations.iter();
        failed.filter_map(|it| Some((it.agent.as_str(), it.failure.as_deref()?)))
    }

    /// How the last turn of each agent ended.
    pub(crate) fn outcomes(&self) -> impl Iterator<Item = (&str, &TurnOutcome)> {
        let ended = self.conversations.iter();
        ended.filter_map(|it| Some((it.agent.as_str(), it.outcome.as_ref()?)))
    }

    pub(crate) fn plan(&self, agent: &str) -> Option<PlanEntry> {
        from_str(self.plans.get(agent)?.text()).ok()
    }

    /// A command that the user runs beside the agent. It is in no record, and only here for as long
    /// as the session is open. The model hears of it if there is a `message`, which begins like that.
    pub(crate) fn run_shell(
        &mut self,
        agent: &str,
        id: String,
        said: String,
        input: Raw,
        message: Option<String>,
    ) {
        let message = message.map(|message| (agent.to_owned(), message));
        self.untold.extend(message);
        let said = Piece::User {
            text: said,
            pictures: Vec::new(),
        };
        let call = Piece::Call(ToolCall {
            id,
            name: SHELL.to_owned(),
            input,
        });
        self.of(agent).add(None, vec![said, call]).is_own = true;
    }

    pub(crate) fn shell_ended(&mut self, id: &str, content: String, is_error: bool) {
        self.settle(id.to_owned(), Outcome { content, is_error });
    }

    /// The agent submitted this. As in a session of makima, it is only here for as long as the session
    /// is open.
    pub(crate) fn show_plan(&mut self, agent: &str, path: String, text: String) {
        if self.has_milestones() {
            let plan = Piece::Milestone(Milestone::Plan { path, text });
            self.of(agent).add(None, vec![plan]);
        }
    }

    /// `SESSION_EVENT`, by `agent`. Only for what no record says.
    pub(crate) fn happened(&mut self, agent: &str, happening: &Happening) -> Change {
        let row = match happening {
            _ if !self.has_milestones() => None,
            Happening::Compacting {
                strategy,
                context_size,
            } => {
                let call = self.compactions.began(agent, strategy, *context_size);
                Some(Row::New(call))
            }
            Happening::Compacted {
                status,
                error,
                context_size,
                summary,
            } => {
                let told = Told {
                    status,
                    after: *context_size,
                    summary: summary.as_deref(),
                    error: error.as_deref(),
                };
                self.compactions.told(agent, &told)
            }
            _ => None,
        };
        let mut change = Change::default();
        match row {
            Some(Row::New(call)) => drop(self.of(agent).add(None, vec![Piece::Compaction(call)])),
            Some(Row::Known(call)) => change.calls.push(call),
            None => {}
        }
        change
    }

    /// The user stopped this agent.
    pub(crate) fn stopped(&mut self, agent: &str) -> Change {
        Change {
            calls: self.compactions.stopped(agent).into_iter().collect(),
            ..Change::default()
        }
    }

    /// This agent does nothing now.
    pub(crate) fn rests(&mut self, agent: &str) -> Change {
        Change {
            calls: self.compactions.rests(agent).into_iter().collect(),
            ..Change::default()
        }
    }

    /// The link is gone.
    pub(crate) fn lost(&mut self) {
        self.compactions.lost();
    }

    /// What was written is over, and no record may have all of it. As the commands of the user it is only here
    /// for as long as the session is open.
    pub(crate) fn keep(&mut self, agent: &str, unsaid: Unsaid) -> Change {
        let generation = self.generation(agent);
        let (kept, calls) = self.of(agent).keep(unsaid, generation);
        for call in &calls {
            self.settle(call.clone(), Outcome::nothing());
        }
        Change {
            kept: kept
                .map(|kept| (agent.to_owned(), kept))
                .into_iter()
                .collect(),
            calls,
            ..Change::default()
        }
    }

    fn settle(&mut self, call: String, outcome: Outcome) {
        self.ended.insert(call.clone());
        self.outcomes.insert(call, outcome);
    }

    /// A record as the daemon reads it out.
    pub(crate) fn read(&mut self, out: &mut Out, record: &str) -> Change {
        self.apply(out, Maybe(from_str(record).ok()))
    }

    pub(crate) fn apply(&mut self, out: &mut Out, record: Maybe<Record<'_>>) -> Change {
        let mut change = Change::default();
        self.take(out, record, &mut change);
        change
    }

    fn take(&mut self, out: &mut Out, record: Maybe<Record<'_>>, change: &mut Change) {
        let Maybe(Some(record)) = record else {
            return out.log(UNREADABLE.to_owned());
        };
        let unreadable = |out: &mut Out| out.log(UNREADABLE.to_owned());
        match record {
            Record::Group { records } => {
                for record in records {
                    self.take(out, record, change);
                }
            }
            Record::Agent { agent } => self.meet(agent.it),
            Record::Message { id, agent, message } => {
                let Maybe(Some(message)) = message.it else {
                    return unreadable(out);
                };
                let agent = self.speaker(agent);
                self.say(&agent, id, message, change);
            }
            Record::Input { state, messages } => {
                let messages = messages
                    .into_iter()
                    .map(|(id, said)| Some((id, said.it.0?)));
                let Some(messages) = messages.collect::<Option<Vec<_>>>() else {
                    return unreadable(out);
                };
                let Some(agent) = state.agent else {
                    return;
                };
                for (id, message) in messages {
                    self.say(&agent, Some(id), message, change);
                }
            }
            Record::Compaction {
                agent,
                ids,
                messages,
            } => {
                let messages = messages.unwrap_or_default().into_iter();
                let Some(messages) = messages.map(|said| said.it.0).collect::<Option<Vec<_>>>()
                else {
                    return unreadable(out);
                };
                let conversation = self.of(&agent);
                conversation.failure = None;
                let is_known = |id: &&String| conversation.known.contains_key(*id);
                let known = ids.iter().take_while(is_known).count();
                // What the model sums up gets new ids. A resend cuts the end off and keeps the rest.
                if let Some(last) = known.checked_sub(1) {
                    let kept = conversation.go_back(Some(&ids[last]));
                    change.kept.push((agent.clone(), kept));
                    // What was written behind the old answer stands behind the prompt only now.
                    conversation.resent = Some(ids[last].clone());
                    let gone = conversation.lets_go();
                    change.kept.extend(gone.map(|kept| (agent.clone(), kept)));
                    let is_answered = messages.get(known).is_some_and(|it| it.role == ASSISTANT);
                    let anew = ids.into_iter().zip(messages).skip(known);
                    for (id, message) in anew {
                        self.say(&agent, Some(id), message, change);
                    }
                    // The new answer to a resend comes with it, and events of it may still follow. What else
                    // is put there has none.
                    if !is_answered {
                        change.spoke.retain(|spoke| *spoke != agent);
                    }
                    return;
                }
                // A history that was put there as a whole, as in a copy of a session.
                if self.has_milestones() && self.of(&agent).moments.is_empty() {
                    for (id, message) in ids.into_iter().zip(messages) {
                        self.say(&agent, Some(id), message, change);
                    }
                    return;
                }
                let row = match self.has_milestones() {
                    true => Some(self.compactions.recorded(&agent, summary_of(&messages))),
                    false => None,
                };
                let piece = match row {
                    Some(Row::New(call)) => Some(Piece::Compaction(call)),
                    Some(Row::Known(call)) => {
                        change.calls.push(call);
                        None
                    }
                    None => Some(note(SUMMARIZED.to_owned(), false)),
                };
                let conversation = self.of(&agent);
                conversation.add(None, piece.into_iter().collect()).is_begin = true;
                // A fork may go back to what is left. It is not shown again.
                let roles = messages.iter().map(is_asked).chain(iter::repeat(false));
                for (id, is_asked) in ids.into_iter().zip(roles) {
                    conversation.add(Some(id), Vec::new()).is_asked = is_asked;
                }
                change.turned.push(agent);
            }
            Record::Fork {
                agent,
                target,
                note_id,
                note,
                ..
            } => {
                let Some(note_id) = note_id else {
                    return unreadable(out);
                };
                let note = note.unwrap_or_default();
                change.went_back.push(agent.clone());
                let has_milestones = self.has_milestones();
                let conversation = self.of(&agent);
                conversation.failure = None;
                let kept = conversation.go_back(target.as_deref());
                let told = has_milestones.then(|| {
                    let turn = u32::try_from(conversation.turns() + 1).unwrap_or(u32::MAX);
                    let post = Milestone::Post {
                        text: note,
                        level: INFO.to_owned(),
                        agent: None,
                    };
                    let told = [Milestone::WentBack { turn }, post];
                    told.map(Piece::Milestone).into()
                });
                let told = conversation.add(Some(note_id), told.unwrap_or_default());
                told.is_message = false;
                change.kept.push((agent.clone(), kept));
                change.turned.push(agent);
            }
            Record::Post { posted } => {
                let Maybe(Some(posted)) = posted else {
                    return unreadable(out);
                };
                let agent = self.speaker(posted.agent);
                let Post {
                    text,
                    level,
                    agent: about,
                } = posted.post;
                let level = level.unwrap_or_else(|| INFO.to_owned());
                let piece = match self.has_milestones() {
                    true => Piece::Milestone(Milestone::Post {
                        text,
                        level,
                        agent: about,
                    }),
                    false => note(text, level == ERROR_LEVEL),
                };
                let kept =
                    self.of(&agent)
                        .add_behind(&posted.after_message, vec![piece], Kind::Record);
                change.kept.extend(kept.map(|kept| (agent, kept)));
            }
            Record::State { state } => {
                let now = state.change.and_then(|Maybe(now)| now);
                let Some(now) = now.and_then(|now| now.it.for_conversations()) else {
                    return unreadable(out);
                };
                match (state.agent, now) {
                    (_, StateChange::Plugin { key, value }) if key == PLANS => {
                        let plans = value.and_then(|plans| from_str(plans.text()).ok());
                        self.plans = plans.unwrap_or_default();
                    }
                    (Some(agent), now) => self.stand(agent, state.generation, now, change),
                    (None, _) => {}
                }
            }
            Record::Out { call, .. } => {
                self.ended.insert(call.clone());
                change.calls.push(call);
            }
            Record::Call { id, op } => match op.it {
                Maybe(None) => unreadable(out),
                Maybe(Some(CallOp::Opened {
                    parent,
                    tool,
                    summary,
                    children,
                })) => {
                    let (Some(Some(tool)), Some(summary)) = (shown(tool), shown(summary)) else {
                        return unreadable(out);
                    };
                    if children.0.as_deref() == Some(MADE_IS_RESULT) {
                        self.showing_made.insert(id.clone());
                    }
                    let summary = summary.unwrap_or_default();
                    self.open_call(id, parent, (tool, summary), change);
                }
                Maybe(Some(CallOp::Ended {
                    is_error,
                    annotation,
                    usage,
                    output,
                })) => {
                    let (Some(is_error), Some(annotation), Some(usage)) =
                        (shown(is_error), shown(annotation), shown(usage))
                    else {
                        return unreadable(out);
                    };
                    let end = End {
                        annotation,
                        usage,
                        lines: output.0.map_or(0, |OutputLines(lines)| lines),
                    };
                    self.ends.insert(id.clone(), end);
                    if let Some(made) = self.made.get_mut(&id) {
                        made.has_failed = Some(is_error.unwrap_or_default());
                        change.calls.push(made.by.clone());
                    }
                    self.ended.insert(id.clone());
                    change.calls.push(id);
                }
                Maybe(Some(CallOp::Unknown)) => {}
            },
            Record::Title { title } => self.title = Some(title),
            Record::Usage { models, .. } => self.cost = cost_of(&models),
            Record::Meta {
                title,
                context_size,
                models,
                ..
            } => {
                self.title = title.filter(|title| title != NO_TITLE);
                self.cost = cost_of(&models);
                // A copy has it behind the turns, and they know better.
                let main = self.root().and_then(|root| self.conversation(root));
                if main.is_none_or(|main| main.outcome.is_none()) {
                    self.context_size = context_size.unwrap_or_default();
                }
            }
            Record::Header { .. } | Record::History | Record::Draft { .. } | Record::Unknown => {}
        }
    }

    fn stand(&mut self, agent: String, generation: u64, now: StateChange<'_>, change: &mut Change) {
        if matches!(
            now,
            StateChange::Admitted { .. } | StateChange::TurnInput { .. }
        ) {
            change.began.push(agent.clone());
        }
        match now {
            StateChange::Turn { result } => {
                let outcome = result.outcome;
                if outcome.never_ran() {
                    return;
                }
                if self.root.as_ref() == Some(&agent) {
                    self.context_size = outcome.context_size.unwrap_or(self.context_size);
                }
                let is_told = self.has_milestones() && outcome.was_stopped();
                let generation = self.generation(&agent);
                let conversation = self.of(&agent);
                conversation.resent = None;
                (conversation.broke_off, conversation.stop) = (None, None);
                // No message has what a model wrote before it failed.
                let text = result.text.0.and_then(|text| text.value.0);
                let text = text.filter(|text| {
                    let is_there = text.trim().is_empty() || conversation.has_said(text);
                    outcome.failure().is_some() && !is_there
                });
                if let Some(text) = text {
                    let text = vec![answer(text, false, generation)];
                    conversation.add(None, text).is_rest = true;
                    conversation.broke_off = conversation.last;
                }
                if is_told {
                    let kept = conversation.take_notes();
                    change.kept.extend(kept.map(|kept| (agent.clone(), kept)));
                    let stop = vec![Piece::Milestone(Milestone::Stopped)];
                    conversation.add(None, stop).is_rest = true;
                    conversation.stop = conversation.last;
                }
                conversation.failure = outcome.failure().map(str::to_owned);
                conversation.outcome = Some(outcome.clone());
                change.turns.push((agent, outcome));
            }
            StateChange::Job { id, call, result } => {
                self.work_on((id, agent), call, result, change);
            }
            StateChange::Admitted { turn } => self.admit(agent, turn, generation),
            StateChange::TurnInput {
                turn,
                input: Some(TurnAsk {
                    resend: Some(resend),
                }),
                ..
            } => drop(self.resends.insert(turn, resend)),
            // What a command of the user said goes with it, and nothing else lets the turn in.
            StateChange::TurnInput {
                turn,
                input: Some(_),
                preambles,
                ..
            } if !preambles.is_empty() => self.admit(agent, turn, generation),
            StateChange::TurnInput {
                turn,
                input: None,
                promoted: None,
                preambles,
                after,
                generation: runs_under,
            } if preambles.is_empty() => {
                if let (Some(after), Some(at)) = (&after, self.places.get(&agent)) {
                    let conversation = &mut self.conversations[*at];
                    let moved = conversation.ends_behind(after);
                    let resent = self.resends.remove(&turn);
                    let gone = resent.and_then(|end| conversation.goes_out_again(end));
                    let kept = moved.into_iter().chain(gone).min();
                    change.kept.extend(kept.map(|kept| (agent.clone(), kept)));
                }
                let runs_under = runs_under.and_then(|since| self.place_of(&agent, since));
                let place = runs_under.or_else(|| self.admitted.get(&turn).copied());
                if let Some(place) = place {
                    if let Some(at) = self.places.get(&agent) {
                        self.conversations[*at].is_written_by(after.as_deref(), place);
                    }
                    self.generations.insert(agent, place);
                }
            }
            StateChange::TurnInput { .. } => {}
            StateChange::Config {
                model,
                thinking,
                is_fast,
                mode,
            } => {
                let config = Config {
                    model,
                    thinking,
                    is_fast,
                    mode,
                };
                let configs = self.configs.entry(agent).or_default();
                configs.push((generation, config));
            }
            StateChange::Plugin { .. } | StateChange::Unknown => {}
        }
    }

    fn admit(&mut self, agent: String, turn: String, generation: u64) {
        if let Some(place) = self.place_of(&agent, generation) {
            self.admitted.insert(turn.clone(), place);
        }
        self.turns.insert(agent, turn);
    }

    fn work_on(
        &mut self,
        (id, agent): (String, String),
        moved: Option<JobCall>,
        result: Option<JobResult>,
        change: &mut Change,
    ) {
        if let Some(JobCall { id: call }) = moved {
            change.calls.push(call.clone());
            let job = Job {
                call,
                agent,
                has_receipt: false,
                is_over: false,
            };
            self.jobs.insert(id, job);
            return;
        }
        let Some(job) = self.jobs.get(&id).filter(|job| !job.is_over) else {
            return;
        };
        let call = job.call.clone();
        self.end_job(&call);
        change.calls.push(call.clone());
        // Without a result, nobody wants to have it any more.
        let outcome = result.map_or_else(Outcome::dropped, Outcome::of_job);
        self.settle(call, outcome);
    }

    /// Whether what a message has of a call is only the receipt of a job that ended before it.
    fn is_late_receipt(&mut self, call: &str) -> bool {
        let mut jobs = self.jobs.iter_mut();
        let Some((id, job)) = jobs.find(|(_, job)| job.call == call && !job.has_receipt) else {
            return false;
        };
        job.has_receipt = true;
        let (id, is_over) = (id.clone(), job.is_over);
        if is_over {
            self.jobs.remove(&id);
        }
        is_over
    }

    fn meet(&mut self, AgentRecord { id, parent, label }: AgentRecord) {
        self.labels.extend(label.map(|label| (id.clone(), label)));
        if let Some(parent) = parent {
            self.parents.insert(id, parent);
        } else if !self.is_root_sure {
            self.is_root_sure = true;
            self.lead(id);
        }
    }

    /// Makes an agent the main one. What was said without a name is of that one.
    fn lead(&mut self, agent: String) {
        let is_known = self.conversation(&agent).is_some();
        if !is_known && let Some(place) = self.places.remove(NAMELESS) {
            self.conversations[place].agent.clone_from(&agent);
            self.places.insert(agent.clone(), place);
        }
        self.root = Some(agent);
    }

    fn speaker(&self, agent: Option<String>) -> String {
        let agent = agent.or_else(|| self.root.clone());
        agent.unwrap_or_else(|| NAMELESS.to_owned())
    }

    fn of(&mut self, agent: &str) -> &mut Conversation {
        let is_led = self.is_root_sure || self.root().is_some_and(|root| root != NAMELESS);
        if !is_led && !self.parents.contains_key(agent) {
            self.lead(agent.to_owned());
        }
        let place = self.places.get(agent).copied().unwrap_or_else(|| {
            self.places
                .insert(agent.to_owned(), self.conversations.len());
            self.conversations.push(Conversation {
                agent: agent.to_owned(),
                ..Conversation::default()
            });
            self.conversations.len() - 1
        });
        &mut self.conversations[place]
    }

    fn say(&mut self, agent: &str, id: Option<String>, mut message: Message, change: &mut Change) {
        for block in &mut message.content {
            if let Block::Outcome {
                call,
                content,
                is_error,
            } = block
            {
                let (call, content) = (mem::take(call), mem::take(content));
                let is_error = *is_error;
                change.calls.push(call.clone());
                if !self.is_late_receipt(&call) {
                    self.settle(call, Outcome { content, is_error });
                }
            }
        }
        let is_answer = message.role == ASSISTANT;
        let is_asked = is_asked(&message);
        let result = self.has_milestones().then(|| result_of(&message)).flatten();
        let generation = self.generation(agent);
        let has_milestones = self.has_milestones();
        let was_hidden = id.as_ref().is_some_and(|id| self.hidden.contains(id));
        let was_there = id.as_ref().is_some_and(|id| self.told_before.contains(id));
        let tells = |(of, start): &(String, String)| {
            of == agent
                && is_asked
                && first_text(&message).is_some_and(|text| text.starts_with(start))
        };
        let untold = self.untold.iter().position(tells);
        let untold = untold.filter(|_| !was_hidden && !was_there);
        let untold = untold.map(|place| self.untold.remove(place));
        self.hidden
            .extend(untold.is_some().then(|| id.clone()).flatten());
        let is_hidden = was_hidden || untold.is_some();
        let conversation = self.of(agent);
        (conversation.broke_off, conversation.stop) = (None, None);
        let kept = conversation.lets_go();
        change
            .kept
            .extend(kept.map(|kept| (agent.to_owned(), kept)));
        if is_answer {
            conversation.failure = None;
            let mut pieces = answered(message.content, generation, has_milestones);
            // A model that stalls says it with each try.
            if is_empty_answer(&pieces) && conversation.shows_no_answer_last() {
                pieces.clear();
            }
            conversation.add(id, pieces).is_said = true;
            conversation.answer = conversation.last;
            change.spoke.push(agent.to_owned());
        } else {
            // The model is told to go on, and that is said beside this. So this is not its last word.
            let is_hidden_prompt = message.display_text.as_deref() == Some("");
            if has_milestones && is_hidden_prompt && conversation.shows_no_answer_last() {
                let kept = conversation.drop_last();
                change.kept.push((agent.to_owned(), kept));
            }
            let piece = result.map(Piece::Milestone).or_else(|| asked(message));
            let piece = piece.filter(|_| !is_hidden);
            let moment = conversation.add(id, piece.into_iter().collect());
            (moment.is_asked, moment.is_said) = (is_asked, true);
            change.heard.push(agent.to_owned());
        }
    }
}

fn is_empty_answer(pieces: &[Piece]) -> bool {
    matches!(pieces, [Piece::Answer { text, picture: None, .. }] if text == EMPTY_ANSWER)
}

/// Whether the user said it, for the model.
fn is_asked(message: &Message) -> bool {
    let is_of_host = matches!(message.kind.as_deref(), Some(OBSERVATION | SYSTEM_NOTE));
    message.role != ASSISTANT && !is_of_host
}

/// What the model goes on with, as `makima_agent` reads it out of the same messages.
fn summary_of(messages: &[Message]) -> String {
    let answers = messages.iter().filter(|message| message.role == ASSISTANT);
    let texts = answers.filter_map(first_text);
    texts.collect::<Vec<_>>().join(BETWEEN)
}

fn first_text(message: &Message) -> Option<&str> {
    message.content.iter().find_map(|block| match block {
        Block::Text { text } => Some(text.as_str()),
        _ => None,
    })
}

/// What an agent in the background came to, if this tells the model of one.
fn result_of(message: &Message) -> Option<Milestone> {
    if message.kind.as_deref() != Some(OBSERVATION) {
        return None;
    }
    let told: Delivery = from_str(first_text(message)?.strip_prefix(DELIVERY)?).ok()?;
    // One that says to be of another turn than it is saved for is broken.
    let is_its_own = message.source.as_ref().is_none_or(|source| match source {
        Source::ChildResult { agent, turn } => {
            *agent == told.agent && told.turn.as_ref().is_none_or(|told| told == turn)
        }
        Source::Unknown => false,
    });
    (told.kind == CHILD_RESULT && is_its_own).then(|| Milestone::Result {
        from: told.label.unwrap_or_else(|| told.agent.clone()),
        agent: told.agent,
        text: told.text,
        output: told.output,
    })
}

fn note(text: String, is_error: bool) -> Piece {
    Piece::Note { text, is_error }
}

/// Each answer of {agent} in {records} with the model that a screen names for it, the oldest first.
/// For tests of what writes journals.
#[cfg(any(test, feature = "test-support"))]
pub fn answer_models<'a>(
    records: impl IntoIterator<Item = &'a str>,
    agent: &str,
) -> Vec<(String, Option<String>)> {
    let mut journal = Journal::new(false);
    for record in records {
        journal.read(&mut Out::default(), record);
    }
    let answers = journal.pieces(agent, 0).filter_map(|piece| match piece {
        Piece::Answer {
            text,
            is_thinking: false,
            generation,
            ..
        } => Some((text.clone(), *generation)),
        _ => None,
    });
    let model_of = |place| {
        journal
            .config(agent, place)
            .map(|(_, config)| &config.model)
    };
    answers
        .map(|(text, generation)| {
            let model = generation.and_then(model_of);
            (text, model.map(|it| format!("{}/{}", it.provider, it.id)))
        })
        .collect()
}

fn answer(text: String, is_thinking: bool, generation: Option<u64>) -> Piece {
    Piece::Answer {
        text,
        is_thinking,
        generation,
        picture: None,
    }
}

fn answered(content: Vec<Block>, generation: Option<u64>, has_pictures: bool) -> Vec<Piece> {
    let pieces = content.into_iter().filter_map(|block| match block {
        Block::Text { text } if !text.trim().is_empty() => Some(answer(text, false, generation)),
        Block::Thinking { text } if !text.trim().is_empty() => Some(answer(text, true, generation)),
        Block::Call { id, name, input } => Some(Piece::Call(ToolCall { id, name, input })),
        Block::Picture { source } if has_pictures => Some(Piece::Answer {
            text: String::new(),
            is_thinking: false,
            generation,
            picture: Some(source),
        }),
        _ => None,
    });
    pieces.collect()
}

/// Nothing for what no user said, as the outcomes of calls.
fn asked(message: Message) -> Option<Piece> {
    if message.kind.as_deref() == Some(SYSTEM_NOTE) {
        return noted(message.content);
    }
    let shown = message.display_text;
    if message.kind.as_deref() == Some(OBSERVATION) || shown.as_deref() == Some("") {
        return None;
    }
    // What a call showed the model comes with its outcome.
    let is_outcome = |block: &Block| matches!(block, Block::Outcome { .. });
    let has_outcome = message.content.iter().any(is_outcome);
    let mut said = None;
    let mut pictures = Vec::new();
    for block in message.content {
        match block {
            Block::Text { text } if said.is_none() && !text.trim().is_empty() => said = Some(text),
            Block::Picture { source } if !has_outcome => pictures.push(source),
            _ => {}
        }
    }
    let text = shown.or(said).unwrap_or_default();
    let is_there = !text.is_empty() || !pictures.is_empty();
    is_there.then_some(Piece::User { text, pictures })
}

fn noted(content: Vec<Block>) -> Option<Piece> {
    let texts = content.into_iter().filter_map(|block| match block {
        Block::Text { text } if !text.trim().is_empty() => Some(text),
        _ => None,
    });
    let text = texts.collect::<Vec<_>>().join(BETWEEN);
    (!text.is_empty()).then_some(Piece::SystemNote(text))
}

/// Where a replay goes on after a lost link: only where everything that came is saved for sure.
#[derive(Default)]
pub(crate) struct Cursor {
    pub(crate) log_version: Option<u32>,
    next: Option<u64>,
    saved: Option<u64>,
    is_starting_over: bool,
}

impl Cursor {
    /// `JOURNAL_START`.
    pub(crate) fn started(&mut self, after: Option<u64>) {
        self.saved = after;
        self.next = after.map(|after| after + 1);
        self.is_starting_over = after.is_none();
    }

    /// `JOURNAL`, also for a record that cannot be read.
    pub(crate) fn received(&mut self, ord: Option<u64>, is_live: bool) {
        if is_live {
            self.next = self.next.map(|next| next + 1);
        } else {
            self.saved = ord;
            self.next = ord.map(|ord| ord + 1);
        }
    }

    /// The answer to `SUBSCRIBE`.
    pub(crate) fn caught_up(&mut self, log_version: Option<u32>, next: Option<u64>) {
        self.log_version = log_version;
        self.next = next;
        self.is_starting_over = false;
    }

    /// `JOURNAL_SAVED`. `later` records came after `ord`, which says where a replay stands that
    /// began before the session was stored.
    pub(crate) fn saved(&mut self, ord: u64, later: Option<u64>) {
        self.saved = Some(ord);
        if let Some(later) = later {
            self.next = Some(ord + 1 + later);
        }
    }

    /// What `SUBSCRIBE` says. Nothing begins anew.
    pub(crate) fn after(&self) -> Option<u64> {
        let saved = self.saved.filter(|_| !self.is_starting_over)?;
        (self.next == Some(saved + 1)).then_some(saved)
    }
}

#[cfg(test)]
#[path = "../tests/journal/both.rs"]
mod both;

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use makima_domain::shell::shell_message_start;

    const ROOT: &str = "root";
    const CHILD: &str = "child";
    const REASON: &str = "on holiday";

    fn message(id: &str, role: &str, content: Value) -> Value {
        json!({ "t": "msg", "id": id, "agent": ROOT, "d": { "role": role, "content": content } })
    }

    fn text(id: &str, role: &str, text: &str) -> Value {
        message(id, role, json!([{ "type": "text", "text": text }]))
    }

    fn of(agent: &str, text: &str) -> Value {
        json!({ "t": "msg", "id": text, "agent": agent,
            "d": { "role": "assistant", "content": [{ "type": "text", "text": text }] } })
    }

    fn agent(id: &str, parent: Option<&str>) -> Value {
        json!({ "t": "agent", "d": { "id": id, "parent": parent, "label": null } })
    }

    fn fork(target: Option<&str>) -> Value {
        json!({ "t": "fork", "agent": ROOT, "target": target, "note_id": "n", "note": "" })
    }

    fn turn(failure: Option<&str>) -> Value {
        let failure = failure.map(|reason| json!({ "user_message": reason }));
        json!({ "t": "state", "d": { "agent": ROOT,
            "change": { "kind": "turn", "result": { "outcome": { "turn_id": "t", "failure": failure } } } } })
    }

    fn apply(journal: &mut Journal, record: &Value) -> Change {
        journal.read(&mut Out::default(), &record.to_string())
    }

    fn journal(records: impl IntoIterator<Item = Value>) -> Journal {
        let mut journal = Journal::default();
        for record in records {
            apply(&mut journal, &record);
        }
        journal
    }

    /// One word for each item.
    fn words(journal: &Journal, agent: &str) -> Vec<String> {
        let word = |piece: &Piece| match piece {
            Piece::User { text, pictures } if pictures.is_empty() => format!("user:{text}"),
            Piece::User { text, pictures } => format!("user:{text}+{}", pictures.len()),
            Piece::Answer {
                picture: Some(_), ..
            } => "agent:+1".to_owned(),
            Piece::Answer {
                text, is_thinking, ..
            } => format!("{}:{text}", if *is_thinking { "thinking" } else { "agent" }),
            Piece::Note { is_error, .. } => format!("note:{is_error}"),
            Piece::SystemNote(text) => format!("system:{text}"),
            Piece::Call(call) => format!("call:{}", call.id),
            Piece::Milestone(it) => format!("{it:?}"),
            Piece::Compaction(call) => format!("{:?}", journal.compaction(call)),
        };
        journal.pieces(agent, 0).map(word).collect()
    }

    fn spoke() -> Change {
        Change {
            spoke: vec![ROOT.to_owned()],
            ..Change::default()
        }
    }

    #[test_case(json!("1"), &["user:a", "post", "agent:b", "user:c"], Some(1) ; "between_messages")]
    #[test_case(json!("3"), &["user:a", "agent:b", "user:c", "post"], None ; "at_the_end")]
    #[test_case(json!("unknown"), &["user:a", "agent:b", "user:c"], None ; "that_no_record_has")]
    #[test_case(Value::Null, &["post", "user:a", "agent:b", "user:c"], Some(0) ; "before_all")]
    fn a_post_stands_behind_its_message(after: Value, expected: &[&str], kept: Option<usize>) {
        let mut journal = with_milestones([
            text("1", "user", "a"),
            text("2", ASSISTANT, "b"),
            text("3", "user", "c"),
        ]);
        let post =
            json!({ "t": "post", "d": { "after_message": after, "post": { "text": "post" } } });
        // A second one for the same message is behind the first.
        for copies in [1, 2] {
            let change = apply(&mut journal, &post);
            let words = words(&journal, ROOT);
            let words = words.iter().map(|word| match word.starts_with("Post") {
                true => "post",
                false => word.as_str(),
            });
            let expected = expected.iter().flat_map(|word| match *word {
                "post" => vec!["post"; copies],
                word => vec![word],
            });
            assert_eq!(words.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
            let kept = kept.map(|kept| (ROOT.to_owned(), kept + copies - 1));
            assert_eq!(change.kept, Vec::from_iter(kept));
        }
    }

    #[test_case("1", &["user:a", "went back", "post", "user:c"] ; "that_stayed")]
    #[test_case("2", &["user:a", "went back", "user:c"] ; "that_was_taken_back")]
    fn a_post_of_a_copy_goes_with_its_message(after: &str, expected: &[&str]) {
        let mut journal = with_milestones([text("1", "user", "a"), text("2", ASSISTANT, "b")]);
        let fork =
            json!({ "t": "fork", "agent": ROOT, "target": "1", "note_id": "3", "note": "note" });
        apply(&mut journal, &fork);
        apply(&mut journal, &text("4", "user", "c"));
        let post = json!({ "t": "post", "d": { "after_message": after, "post": { "text": "x" } } });
        apply(&mut journal, &post);
        let pieces = journal.pieces(ROOT, 0).filter_map(|piece| match piece {
            Piece::User { text, .. } if text == "a" => Some("user:a"),
            Piece::User { .. } => Some("user:c"),
            Piece::Milestone(Milestone::WentBack { .. }) => Some("went back"),
            Piece::Milestone(Milestone::Post { text, .. }) if text == "x" => Some("post"),
            _ => None,
        });
        assert_eq!(pieces.collect::<Vec<_>>(), expected);
    }

    /// Nobody asked anything since, so the last message is still the one before the note.
    #[test]
    fn a_post_after_going_back_stands_behind_that() {
        let mut journal = with_milestones([text("1", "user", "a"), text("2", ASSISTANT, "b")]);
        let fork =
            json!({ "t": "fork", "agent": ROOT, "target": "1", "note_id": "3", "note": "note" });
        apply(&mut journal, &fork);
        let post = json!({ "t": "post", "d": { "after_message": "1", "post": { "text": "x" } } });
        assert!(apply(&mut journal, &post).kept.is_empty());
        let last = journal.pieces(ROOT, 0).last();
        assert!(
            matches!(last, Some(Piece::Milestone(Milestone::Post { text, .. })) if text == "x")
        );
    }

    fn state(change: Value) -> Value {
        json!({ "t": "state", "d": { "agent": ROOT, "generation": 1, "change": change } })
    }

    fn began(turn: &str) -> Value {
        state(json!({ "kind": "turn_input", "turn": turn, "input": null, "after_message": "1" }))
    }

    /// This turn asks again what ended with the message `1`.
    fn asks_again(turn: &str) -> Value {
        let input = json!({ "message": "", "images": [], "preamble": [], "resend": "1" });
        state(json!({ "kind": "turn_input", "turn": turn, "input": input }))
    }

    fn broke_off(turn: &str, text: &str) -> Value {
        let outcome = json!({ "turn_id": turn, "num_turns": 1, "request_end": "1",
            "failure": { "user_message": REASON } });
        let text = json!({ "storage": "inline", "value": text });
        state(json!({ "kind": "turn", "result": { "outcome": outcome, "text": text } }))
    }

    fn was_stopped(turn: &str) -> Value {
        let outcome = json!({ "turn_id": turn, "num_turns": 1, "reason": "user" });
        state(json!({ "kind": "turn", "result": { "outcome": outcome } }))
    }

    fn cut(id: &str, answer: &str) -> Value {
        json!({ "t": "compaction", "agent": ROOT, "ids": ["1", id], "messages": [
            { "role": "user", "content": [{ "type": "text", "text": "a" }] },
            { "role": ASSISTANT, "content": [{ "type": "text", "text": answer }] },
        ] })
    }

    fn in_one(records: impl IntoIterator<Item = Value>) -> Value {
        json!({ "t": "group", "records": Vec::from_iter(records) })
    }

    fn thoughts(text: &str) -> Unsaid {
        Unsaid {
            thinking: text.to_owned(),
            ..Unsaid::default()
        }
    }

    /// The parts of the old answer that no message has stay until there is a new one, and go with it. It is the
    /// same for a client that was away meanwhile, and in a copy.
    #[test_case(None, text("3", ASSISTANT, "new") ; "of_one_that_has_no_message")]
    #[test_case(Some(text("2", ASSISTANT, "half")), cut("3", "new") ; "of_one_that_has_a_message")]
    fn a_new_answer_takes_all_of_the_old_one_with_it(old: Option<Value>, new: Value) {
        const NEW: [&str; 4] = ["user:a", "user:! ls", "call:shell-1", "agent:new"];
        const READ: [&str; 2] = ["user:a", "agent:new"];
        let has_message = old.is_some();
        let asked = text("1", "user", "a");
        // A try that fails has no record of its input if there is a message to bring back.
        let (ended, tried) = match &old {
            Some(_) => (was_stopped("t1"), vec![]),
            None => (broke_off("t1", "lost"), vec![began("t2")]),
        };
        let first = [
            vec![asked.clone()],
            Vec::from_iter(old),
            vec![ended.clone()],
        ]
        .concat();
        let failed = [
            vec![asks_again("t2")],
            tried.clone(),
            vec![broke_off("t2", "")],
        ]
        .concat();
        let answered = in_one([began("t3"), new]);
        let before_that = || {
            let mut journal = with_milestones(first.clone());
            journal.keep(ROOT, thoughts("before"));
            let id = "shell-1".to_owned();
            journal.run_shell(ROOT, id, "! ls".to_owned(), Raw::default(), None);
            let shown = words(&journal, ROOT);
            assert!(shown.contains(&"thinking:before".to_owned()));
            for record in failed.iter().chain([&asks_again("t3")]) {
                apply(&mut journal, record);
                assert_eq!(words(&journal, ROOT), shown, "there is no other one yet");
            }
            journal
        };
        let mut journal = before_that();
        let change = apply(&mut journal, &answered);
        assert_eq!(words(&journal, ROOT), NEW);
        assert!(change.kept.iter().any(|(_, kept)| *kept == 1), "{change:?}");

        let all = [&first[..], &failed, &[asks_again("t3"), answered]].concat();
        assert_eq!(words(&with_milestones(all.clone()), ROOT), READ);
        let old = before_that();
        let mut anew = old.anew();
        for record in &all {
            apply(&mut anew, record);
        }
        anew.takes_over(&old);
        // A command goes with the message that it stood behind.
        let expected = if has_message { &READ[..] } else { &NEW };
        assert_eq!(words(&anew, ROOT), expected);

        let turns = [ended, asks_again("t2")];
        let turns = turns.into_iter().chain(tried).chain([broke_off("t2", "")]);
        let turns = turns.chain([asks_again("t3"), began("t3")]);
        let copy = [asked, text("3", ASSISTANT, "new")]
            .into_iter()
            .chain(turns);
        assert_eq!(words(&with_milestones(copy), ROOT), READ);
    }

    /// Nobody else has it, so it stays unless the prompt behind it goes.
    #[test_case(json!({ "t": "compaction", "agent": ROOT, "ids": ["1", "2"], "messages": [] }), false, &["user:a", "agent:b", "user:! ls", "call:shell-1"] ; "a_resend")]
    #[test_case(json!({ "t": "compaction", "agent": ROOT, "ids": ["1"], "messages": [] }), false, &["user:a", "user:! ls", "call:shell-1"] ; "a_resend_that_cuts_the_answer")]
    #[test_case(json!({ "t": "compaction", "agent": ROOT, "ids": ["1"], "messages": [] }), true, &["user:a"] ; "a_cut_before_the_next_prompt")]
    fn a_command_stays_when_the_end_is_cut(cut: Value, goes_on: bool, expected: &[&str]) {
        let mut journal = journal([text("1", "user", "a"), text("2", ASSISTANT, "b")]);
        let id = "shell-1".to_owned();
        journal.run_shell(ROOT, id, "! ls".to_owned(), Raw::default(), None);
        if goes_on {
            apply(&mut journal, &text("3", "user", "c"));
        }
        let change = apply(&mut journal, &cut);
        assert_eq!(words(&journal, ROOT), expected);
        assert!(change.kept.iter().all(|(_, kept)| *kept <= expected.len()));
    }

    /// The model read of it with a prompt that is gone. What it heard before of the same command, when
    /// another client was open, is still there.
    #[test]
    fn a_command_stays_with_what_the_model_heard() {
        const HEARD: &str = "I ran: $ ls\n\nOutput:\na";
        let mut journal = journal([text("1", "user", HEARD), text("2", "user", "a")]);
        let id = "shell-1".to_owned();
        let message = Some(shell_message_start("ls"));
        journal.run_shell(ROOT, id, "! ls".to_owned(), Raw::default(), message);
        apply(&mut journal, &text("3", "user", HEARD));
        apply(&mut journal, &text("4", "user", "b"));
        let cut =
            json!({ "t": "compaction", "agent": ROOT, "ids": ["1", "2", "3"], "messages": [] });
        apply(&mut journal, &cut);
        let heard = format!("user:{HEARD}");
        let expected = [&heard, "user:a", "user:! ls", "call:shell-1"];
        assert_eq!(words(&journal, ROOT), expected);
    }

    #[test_case(true ; "once_the_model_was_told")]
    #[test_case(false ; "before_the_model_was_told")]
    fn a_command_stays_when_the_journal_comes_from_its_beginning(is_told: bool) {
        let records = [
            // Of an earlier run, so it stays.
            text("0", "user", "I ran: $ ls\n\nOutput:\nold"),
            text("1", "user", "a"),
            text("2", ASSISTANT, "b"),
            text("3", "user", "I ran: $ ls\n\nOutput:\na"),
            text("4", "user", "c"),
        ];
        let mut journal = journal([]);
        let mut untold = None;
        for (index, record) in records.iter().enumerate() {
            if index == 3 {
                let id = "shell-1".to_owned();
                let message = Some(shell_message_start("ls"));
                journal.run_shell(ROOT, id, "! ls".to_owned(), Raw::default(), message);
                journal.shell_ended("shell-1", "a".to_owned(), false);
                untold = Some(journal.anew());
            }
            apply(&mut journal, record);
        }
        let mut anew = untold
            .filter(|_| !is_told)
            .unwrap_or_else(|| journal.anew());
        for record in &records {
            apply(&mut anew, record);
        }
        anew.takes_over(&journal);
        let old = "user:I ran: $ ls\n\nOutput:\nold";
        let expected = [
            old,
            "user:a",
            "agent:b",
            "user:! ls",
            "call:shell-1",
            "user:c",
        ];
        assert_eq!(words(&journal, ROOT), expected);
        assert_eq!(words(&anew, ROOT), expected);
        assert!(anew.outcome("shell-1").is_some());
    }

    /// Such a command is in no record, but the message about it is.
    #[test_case(true, &["user:! ls", "call:shell-1", "user:I ran: $ ls\n\nOutput:\na", "user:go on"] ; "that_somebody_else_ran_too")]
    #[test_case(false, &["user:! ls", "call:shell-1", "user:go on"] ; "that_ran_here")]
    fn the_message_about_a_command_is_not_shown_beside_it(ran_twice: bool, expected: &[&str]) {
        let mut journal = journal([]);
        let message = Some(shell_message_start("ls"));
        journal.run_shell(
            ROOT,
            "shell-1".to_owned(),
            "! ls".to_owned(),
            Raw::default(),
            message,
        );
        let told = "I ran: $ ls\n\nOutput:\na";
        for id in 0..=usize::from(ran_twice) {
            apply(&mut journal, &text(&id.to_string(), "user", told));
        }
        apply(&mut journal, &text("last", "user", "go on"));
        assert_eq!(words(&journal, ROOT), expected);
    }

    #[test]
    fn a_picture_of_an_answer_is_shown_by_whoever_shows_milestones() {
        let picture = json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": "AA==" } });
        let answer = json!([{ "type": "text", "text": "here" }, picture]);
        let records = [message("1", ASSISTANT, answer)];
        let journal = with_milestones(records.clone());
        assert_eq!(words(&journal, ROOT), ["agent:here", "agent:+1"]);
        assert!(journal.picture(ROOT, 1, 0).is_some());
        assert_eq!(words(&self::journal(records), ROOT), ["agent:here"]);
    }

    #[test]
    fn a_picture_beside_an_outcome_is_no_message() {
        let picture = json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": "AA==" } });
        let outcome = json!({ "type": "tool_result", "tool_use_id": "c1", "content": "a pixel" });
        let of_a_call = message("1", "user", json!([outcome, picture]));
        let of_the_user = message("2", "user", json!([picture]));
        assert_eq!(words(&journal([of_a_call, of_the_user]), ROOT), ["user:+1"]);
    }

    /// What only the conversations show cannot keep the rest of the session from being read.
    #[test_case(json!("3 tokens"), Some(Some("3 tokens")) ; "as_it_is_written")]
    #[test_case(json!({ "tokens": 3 }), None ; "in_another_shape")]
    fn the_usage_of_a_call_is_shown(usage: Value, expected: Option<Option<&str>>) {
        let call = |op: Value| json!({ "t": "call", "id": "c", "d": op });
        let journal = journal([
            call(json!({ "op": "opened", "tool": SHELL })),
            call(json!({ "op": "ended", "usage": usage })),
            text("1", ASSISTANT, "after"),
        ]);
        let shown = journal.end("c").map(|end| end.usage.as_deref());
        assert_eq!(shown, expected);
        assert_eq!(words(&journal, ROOT), ["agent:after"]);
    }

    #[test]
    fn a_turn_with_a_call_reads_in_order() {
        let calls = json!([
            { "type": "thinking", "thinking": "hm" },
            { "type": "text", "text": " \n" },
            { "type": "tool_use", "id": "c1", "name": "bash", "input": { "command": "ls" } },
            { "type": "hologram", "beam": 1 },
        ]);
        let result = json!([{ "type": "tool_result", "tool_use_id": "c1", "content": "no", "is_error": true }]);
        let mut journal = journal([text("1", "user", "hello")]);
        assert_eq!(
            apply(&mut journal, &message("2", ASSISTANT, calls)),
            spoke()
        );
        assert_eq!(journal.outcome("c1"), None);
        // The message with the result shows nothing itself.
        let change = apply(&mut journal, &message("3", "user", result));
        assert_eq!(
            (change.calls, change.spoke),
            (vec!["c1".to_owned()], vec![])
        );
        assert!(journal.outcome("c1").unwrap().is_error);
        apply(&mut journal, &text("4", ASSISTANT, "done"));
        assert_eq!(
            words(&journal, ROOT),
            ["user:hello", "thinking:hm", "call:c1", "agent:done"]
        );
    }

    fn over(end: &Value, text: &str) -> Value {
        let mut outcome = json!({ "turn_id": "t", "num_turns": 1 });
        outcome
            .as_object_mut()
            .unwrap()
            .extend(end.as_object().unwrap().clone());
        let text = json!({ "storage": "inline", "value": text });
        let result = json!({ "outcome": outcome, "text": text });
        json!({ "t": "state", "d": { "agent": ROOT, "change": { "kind": "turn", "result": result } } })
    }

    fn stopped() -> Value {
        over(&json!({ "reason": "user" }), "")
    }

    fn failed(text: &str) -> Value {
        over(&json!({ "failure": { "user_message": "no" } }), text)
    }

    fn unsaid(thinking: &str, text: &str, call: Option<&str>, has_record: bool) -> Unsaid {
        Unsaid {
            text: text.to_owned(),
            thinking: thinking.to_owned(),
            coming: call
                .map(|id| (id.to_owned(), "bash".to_owned()))
                .into_iter()
                .collect(),
            has_record,
        }
    }

    #[test_case(&[stopped()], unsaid("hm", "", None, false), &["thinking:hm", "Stopped"] ; "thoughts_before_a_stop")]
    #[test_case(&[text("2", ASSISTANT, "half")], unsaid("hm", "half", Some("c"), true), &["thinking:hm", "agent:half", "call:c"] ; "thoughts_and_a_call_around_a_text")]
    #[test_case(&[failed("half")], unsaid("hm", "half", None, false), &["thinking:hm", "agent:half"] ; "a_failure")]
    #[test_case(&[text("2", ASSISTANT, EMPTY_ANSWER)], unsaid("hm", "", None, true), &["thinking:hm"] ; "thoughts_and_no_answer")]
    #[test_case(&[text("2", ASSISTANT, "all")], unsaid("", "all", None, true), &["agent:all"] ; "nothing_that_is_there")]
    fn what_no_record_says_stays_where_it_was_written(
        records: &[Value],
        unsaid: Unsaid,
        expected: &[&str],
    ) {
        let first = text("1", "user", "go");
        let mut journal = Journal::new(true);
        for record in [&first].into_iter().chain(records) {
            apply(&mut journal, record);
        }
        let before: Vec<String> = words(&journal, ROOT);
        let change = journal.keep(ROOT, unsaid);
        assert_eq!(words(&journal, ROOT)[1..], *expected);
        let kept = change.kept.first().map_or(before.len(), |(_, kept)| *kept);
        assert_eq!(words(&journal, ROOT)[..kept], before[..kept]);
        for call in change.calls {
            assert!(journal.has_ended(&call) && journal.outcome(&call).unwrap().is_error);
        }

        // Over a lost link too.
        let mut anew = journal.anew();
        for record in [&first].into_iter().chain(records) {
            apply(&mut anew, record);
        }
        anew.takes_over(&journal);
        assert_eq!(words(&anew, ROOT), words(&journal, ROOT));
        // Until the user goes back to before that.
        apply(
            &mut anew,
            &json!({ "t": "fork", "agent": ROOT, "target": null, "note_id": "9", "note": "back" }),
        );
        assert!(
            !words(&anew, ROOT)
                .iter()
                .any(|kind| kind.starts_with("thinking"))
        );
    }

    /// A session of an older makima was written anew, with all messages before the turns.
    #[test_case(&stopped(), "Stopped" ; "a_stop")]
    #[test_case(&failed("half"), "agent:half" ; "the_text_of_a_failure")]
    fn the_end_of_a_turn_stands_before_the_next_one_in_a_copy(end: &Value, expected: &str) {
        let messages = [
            ("1", "user"),
            ("2", ASSISTANT),
            ("3", "user"),
            ("4", ASSISTANT),
        ];
        let mut journal = Journal::new(true);
        for (id, role) in messages {
            apply(&mut journal, &text(id, role, id));
        }
        apply(&mut journal, end);
        let next = json!({ "kind": "turn_input", "turn": "t2", "after_message": "2" });
        let next = json!({ "t": "state", "d": { "agent": ROOT, "change": next } });
        let change = apply(&mut journal, &next);
        let words = words(&journal, ROOT);
        assert_eq!(words, ["user:1", "agent:2", expected, "user:3", "agent:4"]);
        assert_eq!(change.kept, [(ROOT.to_owned(), 2)]);
        assert!(apply(&mut journal, &next).kept.is_empty(), "it is there");
    }

    #[test_case("half", 2 ; "that_no_message_has")]
    #[test_case("", 1 ; "without_one")]
    #[test_case("go", 2 ; "that_only_the_user_said")]
    fn a_text_of_a_turn_that_failed_is_shown(text_of_it: &str, expected: usize) {
        let mut journal = journal([text("1", "user", "go")]);
        for _ in 0..2 {
            apply(&mut journal, &failed(text_of_it));
        }
        assert_eq!(journal.len(ROOT), expected);
    }

    #[test]
    fn a_model_that_stalls_again_and_again_says_nothing_once() {
        let mut journal = journal([text("1", "user", "go")]);
        for id in ["2", "3", "4"] {
            apply(&mut journal, &text(id, ASSISTANT, EMPTY_ANSWER));
        }
        assert_eq!(words(&journal, ROOT), ["user:go", "agent:(empty)"]);
    }

    /// The screen has a row about each nudge. What the model said last is not followed by one.
    #[test_case(6, true, &["user:go"] ; "that_goes_on")]
    #[test_case(6, false, &["user:go", "agent:(empty)"] ; "that_gives_up")]
    fn a_model_that_is_nudged_says_nothing(times: usize, goes_on: bool, expected: &[&str]) {
        let nudge = |id: &str| {
            json!({ "t": "msg", "id": id, "agent": ROOT, "d": { "role": "user", "display_text": "",
                "content": [{ "type": "text", "text": "go on" }] } })
        };
        let mut journal = with_milestones([text("1", "user", "go")]);
        for time in 0..times {
            let last = time + 1 == times;
            let silent = text(&format!("silent-{time}"), ASSISTANT, EMPTY_ANSWER);
            let nudge = (!last || goes_on).then(|| nudge(&format!("nudge-{time}")));
            apply(&mut journal, &in_one([silent].into_iter().chain(nudge)));
        }
        assert_eq!(words(&journal, ROOT), expected);
        if goes_on {
            apply(&mut journal, &text("9", ASSISTANT, "done"));
            assert_eq!(words(&journal, ROOT), ["user:go", "agent:done"]);
        }
    }

    /// The note is for the model.
    #[test_case(true, &["user:a", "agent:half", "stop"] ; "beside_a_row_about_the_stop")]
    #[test_case(false, &["user:a", "agent:half\n\n[Response cut off by user cancel]"] ; "without_one")]
    fn an_answer_that_was_stopped_says_so_once(has_milestones: bool, expected: &[&str]) {
        let records = [
            text("1", "user", "a"),
            text("2", ASSISTANT, &format!("half{CUT_OFF}")),
            was_stopped("t"),
        ];
        let read = match has_milestones {
            true => with_milestones(records),
            false => journal(records),
        };
        let words = words(&read, ROOT).into_iter();
        let stop = format!("{:?}", Milestone::Stopped);
        let words = words.map(|word| {
            if word == stop {
                "stop".to_owned()
            } else {
                word
            }
        });
        assert_eq!(words.collect::<Vec<_>>(), expected);
    }

    /// It would go back to itself for ever.
    #[test]
    fn a_call_that_names_itself_as_its_parent_is_an_outermost_one() {
        let mut journal = Journal::default();
        let opened = json!({ "op": "opened", "parent": "c1", "tool": "bash" });
        let change = apply(
            &mut journal,
            &json!({ "t": "call", "id": "c1", "d": opened }),
        );
        assert!(change.calls.contains(&"c1".to_owned()));
    }

    #[test]
    fn a_call_may_be_over_before_its_result() {
        let mut journal = Journal::default();
        let change = apply(
            &mut journal,
            &json!({ "t": "out", "id": "c1", "d": { "Plain": {} } }),
        );
        assert_eq!(change.calls, ["c1"]);
        assert!(journal.has_ended("c1") && journal.outcome("c1").is_none());
    }

    #[test_case(json!({ "t": "hologram" }) ; "a_new_record")]
    #[test_case(json!({ "t": "msg", "d": 7 }) ; "a_record_of_another_shape")]
    #[test_case(json!({ "t": "msg", "id": "2", "agent": ROOT, "d": { "role": ASSISTANT } }) ; "a_message_without_content")]
    #[test_case(json!({ "t": "group", "records": [{ "t": "hologram" }, 7] }) ; "in_a_group")]
    #[test_case(json!({ "t": "title", "title": "x", "more": 1 }) ; "nothing_to_show")]
    fn what_is_unknown_is_skipped(record: Value) {
        let mut journal = journal([text("1", "user", "hello")]);
        assert_eq!(apply(&mut journal, &record), Change::default());
        assert_eq!(words(&journal, ROOT), ["user:hello"]);
    }

    #[test]
    fn a_group_counts_as_all_of_its_records_that_can_be_read() {
        let group = json!({ "t": "group", "records": [
            text("2", ASSISTANT, "one"), { "t": "msg", "d": 7 }, text("3", "user", "two"),
        ] });
        let mut journal = journal([text("1", "user", "hello")]);
        assert_eq!(apply(&mut journal, &group).spoke, [ROOT]);
        assert_eq!(
            words(&journal, ROOT),
            ["user:hello", "agent:one", "user:two"]
        );
    }

    #[test_case(Some("2"), &["user:a", "agent:b", "user:e"], 2 ; "in_the_middle")]
    #[test_case(None, &["user:e"], 0 ; "to_the_beginning")]
    #[test_case(Some("unknown"), &["user:e"], 0 ; "to_what_is_not_there")]
    #[test_case(Some("4"), &["user:a", "agent:b", "user:c", "agent:d", "user:e"], 4 ; "to_the_end")]
    fn a_fork_goes_back(target: Option<&str>, expected: &[&str], kept: usize) {
        let mut journal = journal([
            text("1", "user", "a"),
            text("2", ASSISTANT, "b"),
            text("3", "user", "c"),
            text("4", ASSISTANT, "d"),
        ]);
        let change = apply(&mut journal, &fork(target));
        assert_eq!(change.kept, [(ROOT.to_owned(), kept)]);
        apply(&mut journal, &text("5", "user", "e"));
        assert_eq!(words(&journal, ROOT), expected);
    }

    #[test]
    fn what_was_summarized_stays_readable_and_can_be_gone_back_to() {
        let compaction = json!({ "t": "compaction", "agent": ROOT, "ids": ["s"], "messages": [] });
        let mut journal = journal([text("1", "user", "a"), compaction, text("2", "user", "b")]);
        assert_eq!(words(&journal, ROOT), ["user:a", "note:false", "user:b"]);
        let change = apply(&mut journal, &fork(Some("s")));
        assert_eq!(change.kept, [(ROOT.to_owned(), 2)]);
        assert_eq!(words(&journal, ROOT), ["user:a", "note:false"]);
    }

    fn with_milestones(records: impl IntoIterator<Item = Value>) -> Journal {
        let mut journal = Journal::new(true);
        for record in records {
            apply(&mut journal, &record);
        }
        journal
    }

    fn milestones(journal: &Journal) -> Vec<Milestone> {
        let milestones = journal.pieces(ROOT, 0).filter_map(|piece| match piece {
            Piece::Milestone(it) => Some(it.clone()),
            Piece::Compaction(call) => Some(journal.compaction(call)),
            _ => None,
        });
        milestones.collect()
    }

    #[test_case(json!({ "reason": "user" }), true ; "by_the_user")]
    #[test_case(json!({ "reason": "shutdown" }), false ; "with_the_machine")]
    #[test_case(json!({ "reason": "end_turn" }), false ; "by_itself")]
    #[test_case(json!({ "reason": "user", "num_turns": 0, "context_size": 0 }), false ; "before_it_began")]
    #[test_case(json!({ "reason": "user", "num_turns": 0, "context_size": 0, "request_end": "1" }), true ; "in_its_first_answer")]
    fn a_turn_that_was_stopped_says_so(how: Value, is_told: bool) {
        let mut record = turn(None);
        let outcome = &mut record["d"]["change"]["result"]["outcome"];
        let how = how.as_object().unwrap().clone();
        outcome.as_object_mut().unwrap().extend(how);
        let expected: &[Milestone] = if is_told { &[Milestone::Stopped] } else { &[] };
        assert_eq!(milestones(&with_milestones([record.clone()])), expected);
        assert_eq!(journal([record]).len(ROOT), 0);
    }

    #[test_case(vec![text("1", "user", "a"), text("2", ASSISTANT, "b"), text("3", "user", "c")], "2", 2 ; "the_second")]
    #[test_case(vec![text("1", "user", "a"), text("2", ASSISTANT, "b"), text("3", "user", "c")], "unknown", 1 ; "the_first")]
    #[test_case(vec![text("1", "user", "a"),
        json!({ "t": "compaction", "agent": ROOT, "ids": ["2"], "messages": [{ "role": "assistant", "content": [] }] }),
        text("3", "user", "c")], "2", 1 ; "the_first_that_the_model_knows")]
    fn going_back_says_from_where_and_what_stays(records: Vec<Value>, to: &str, turn: u32) {
        const NOTE: &str = "files stay";
        let mut fork = fork(Some(to));
        fork["note"] = NOTE.into();
        let journal = with_milestones(records.into_iter().chain([fork]));
        let told = milestones(&journal).split_off(milestones(&journal).len() - 2);
        let post = Milestone::Post {
            text: NOTE.to_owned(),
            level: INFO.to_owned(),
            agent: None,
        };
        assert_eq!(told, [Milestone::WentBack { turn }, post]);
    }

    #[test]
    fn a_history_that_was_put_there_as_a_whole_is_no_compaction() {
        let message = |role: &str, text: &str| json!({ "role": role, "content": [{ "type": "text", "text": text }] });
        let messages = [message("user", "a"), message(ASSISTANT, "b")];
        let history =
            json!({ "t": "compaction", "agent": ROOT, "ids": ["1", "2"], "messages": messages });
        let journal = with_milestones([history]);
        assert_eq!(words(&journal, ROOT), ["user:a", "agent:b"]);
    }

    #[test]
    fn a_result_from_the_background_is_told() {
        let told = json!({ "kind": CHILD_RESULT, "agent_id": CHILD, "turn_id": "t", "label": "a scout",
            "text": "nothing", "output": [{ "truncated": true }] });
        let mut record = text("1", "user", &format!("{DELIVERY}{told}"));
        record["d"]["kind"] = OBSERVATION.into();
        let expected = Milestone::Result {
            agent: CHILD.to_owned(),
            from: "a scout".to_owned(),
            text: "nothing".to_owned(),
            output: from_str(r#"[{"truncated":true}]"#).unwrap(),
        };
        assert_eq!(milestones(&with_milestones([record.clone()])), [expected]);
        assert_eq!(journal([record.clone()]).len(ROOT), 0);
        // Whoever writes the same is a user.
        record["d"]["kind"] = Value::Null;
        assert_eq!(milestones(&with_milestones([record])), []);
    }

    #[test]
    fn a_compaction_that_ran_here_is_not_shown_twice() {
        const SUMMARY: &str = "what it was";
        let began = Happening::Compacting {
            strategy: "summary".to_owned(),
            context_size: 9,
        };
        let compaction = json!({ "t": "compaction", "agent": ROOT, "ids": ["s"], "messages": [
            { "role": "user", "content": [{ "type": "text", "text": "What did we do?" }] },
            { "role": ASSISTANT, "content": [{ "type": "text", "text": SUMMARY }] },
        ] });
        let mut journal = with_milestones([text("1", "user", "a")]);
        assert_eq!(journal.happened(ROOT, &began), Change::default());
        let change = apply(&mut journal, &compaction);
        assert_eq!(change.calls.len(), 1);
        assert_eq!(journal.len(ROOT), 2);
        let Some(Milestone::Compaction {
            summary, before, ..
        }) = milestones(&journal).pop()
        else {
            panic!("no compaction");
        };
        assert_eq!((summary.as_str(), before), (SUMMARY, Some(9)));
        // Later ones have a row of their own.
        let mut later = compaction;
        later["ids"] = json!(["later"]);
        apply(&mut journal, &later);
        assert_eq!(journal.len(ROOT), 3);
    }

    #[test]
    fn every_agent_has_its_own_items() {
        let mut named = agent(CHILD, Some(ROOT));
        named["d"]["label"] = "a look".into();
        let records = [agent(ROOT, None), named, of(CHILD, "its"), of(ROOT, "mine")];
        let journal = journal(records);
        assert_eq!(words(&journal, ROOT), ["agent:mine"]);
        assert_eq!(words(&journal, CHILD), ["agent:its"]);
        let agents = journal.agents().into_iter().map(|it| (it.id, it.name));
        let expected = [(ROOT, ""), (CHILD, "a look")];
        let expected = expected.map(|(id, name)| (id.to_owned(), name.to_owned()));
        assert_eq!(agents.collect::<Vec<_>>(), expected);
    }

    #[test_case(vec![agent(ROOT, None), agent("second", None), of("second", "x")] ; "the_first_without_a_parent")]
    #[test_case(vec![of(CHILD, "x"), agent(ROOT, None)] ; "whoever_spoke_before")]
    #[test_case(vec![agent(CHILD, Some(ROOT)), of(CHILD, "x"), of(ROOT, "y")] ; "never_a_child")]
    fn the_main_agent_is_found(records: Vec<Value>) {
        assert_eq!(journal(records).root(), Some(ROOT));
    }

    #[test_case(Some(agent(ROOT, None)) ; "that_a_record_names")]
    #[test_case(None ; "that_speaks_first")]
    fn what_an_old_log_says_without_a_name_is_of_the_main_agent(named: Option<Value>) {
        let mut old = of(ROOT, "old");
        old.as_object_mut()
            .unwrap()
            .retain(|key, _| key == "t" || key == "d");
        let records = [old.clone()].into_iter().chain(named);
        let journal = journal(records.chain([of(ROOT, "new"), old]));
        assert_eq!(
            words(&journal, ROOT),
            ["agent:old", "agent:new", "agent:old"]
        );
        assert_eq!(journal.agents().len(), 1);
    }

    #[test_case(json!({ "display_text": "short" }), &["user:short+1"] ; "another_text_is_shown")]
    #[test_case(json!({ "display_text": "" }), &[] ; "nothing_is_shown")]
    #[test_case(json!({ "kind": OBSERVATION }), &[] ; "nobody_said_it")]
    #[test_case(json!({}), &["user:long+1"] ; "as_it_is")]
    #[test_case(json!({ "kind": SYSTEM_NOTE }), &["system:long"] ; "makima_told_the_model")]
    fn a_message_says_how_it_is_shown(more: Value, expected: &[&str]) {
        let picture = json!({ "type": "base64", "media_type": "image/png", "data": "aW1n" });
        let content =
            json!([{ "type": "image", "source": picture }, { "type": "text", "text": "long" }]);
        let mut record = message("1", "user", content);
        let fields = more.as_object().unwrap().clone();
        record["d"].as_object_mut().unwrap().extend(fields);
        assert_eq!(words(&journal([record]), ROOT), expected);
    }

    #[test]
    fn a_system_note_is_a_row_of_its_own_and_no_turn_of_the_user() {
        const NOTE: &str = "[system] These values changed.\n\ndate: 2027-01-03";
        let mut note = text("2", "user", NOTE);
        note["d"]["kind"] = SYSTEM_NOTE.into();
        note["d"]["observation_source"] =
            json!({ "kind": "frame", "prefix": "p", "values": { "date": "d" } });
        let journal = journal([text("1", "user", "hi"), note]);
        assert_eq!(
            words(&journal, ROOT),
            ["user:hi", &format!("system:{NOTE}")]
        );
        assert_eq!(journal.conversation(ROOT).unwrap().turns(), 1);
    }

    #[test_case(ROOT ; "the_main_agent")]
    #[test_case("child" ; "a_subagent")]
    fn a_message_that_was_deleted_changes_nothing_of_its_agent(agent: &str) {
        let ended = |outcome: Value| {
            let change = json!({ "kind": "turn", "result": { "outcome": outcome } });
            json!({ "t": "state", "d": { "agent": agent, "generation": 0, "change": change } })
        };
        let failure = json!({ "user_message": REASON });
        let journal = journal([
            text("1", "user", "x"),
            ended(
                json!({ "turn_id": "t1", "num_turns": 2, "context_size": 7, "failure": failure }),
            ),
            ended(json!({ "turn_id": "t2", "num_turns": 0, "context_size": 0 })),
        ]);
        assert_eq!(journal.context_size(agent), 7);
        assert_eq!(journal.failures().collect::<Vec<_>>(), [(agent, REASON)]);
    }

    #[test_case("info", "note:false" ; "a_hint")]
    #[test_case(ERROR_LEVEL, "note:true" ; "an_error")]
    fn a_post_looks_like_what_it_is(level: &str, expected: &str) {
        let post =
            json!({ "t": "post", "d": { "agent": ROOT, "post": { "text": "x", "level": level } } });
        assert_eq!(words(&journal([post]), ROOT), [expected]);
    }

    #[test_case(vec![turn(Some(REASON))], Some(REASON) ; "it_is_known")]
    #[test_case(vec![turn(Some(REASON)), turn(None)], None ; "until_a_turn_works")]
    #[test_case(vec![turn(Some(REASON)), of(ROOT, "x")], None ; "until_the_agent_writes")]
    #[test_case(vec![turn(Some(REASON)), text("1", "user", "x")], Some(REASON) ; "also_after_a_result")]
    fn a_journal_says_why_the_last_turn_failed(records: Vec<Value>, expected: Option<&str>) {
        let journal = journal(records);
        let failures: Vec<_> = journal.failures().collect();
        assert_eq!(
            failures,
            expected
                .map(|reason| (ROOT, reason))
                .into_iter()
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_replay_goes_on_only_after_what_is_saved() {
        let mut cursor = Cursor::default();
        assert_eq!(cursor.after(), None);
        cursor.started(None);
        cursor.received(Some(0), false);
        // The replay broke off, and nobody knows what the rest changes.
        assert_eq!(cursor.after(), None);
        cursor.caught_up(Some(1), Some(1));
        assert_eq!(cursor.after(), Some(0));
        cursor.received(None, true);
        assert_eq!(cursor.after(), None);
        cursor.saved(1, None);
        assert_eq!(cursor.after(), Some(1));
        cursor.started(Some(1));
        assert_eq!(cursor.after(), Some(1));
    }

    /// The store gets a new session with its first content, so the replay before that has no ords.
    #[test]
    fn a_replay_that_began_before_the_session_was_stored_learns_its_place() {
        let mut cursor = Cursor::default();
        cursor.started(None);
        cursor.received(None, false);
        cursor.caught_up(None, None);
        cursor.received(None, true);
        cursor.saved(4, Some(1));
        assert_eq!(cursor.after(), None);
        cursor.saved(5, Some(0));
        assert_eq!(cursor.after(), Some(5));
        cursor.received(None, true);
        assert_eq!(cursor.after(), None);
    }
}
