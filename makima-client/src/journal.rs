//! The conversation of every agent, put together from the records of the journal, and where a replay
//! goes on after a lost link. Worker and daemon send the same records, so a session reads the same
//! with a worker and without one.
//!
//! In: a record. Out: which items are not as they were, and which agents said something, so that
//! their live text is over. Records are read tolerantly: one that is unknown is skipped, and the
//! rest of the chunk counts.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

use makima_json::from_str;

use crate::{
    out::Out,
    values::Raw,
    view::Agent,
    wire::{
        AgentRecord, Block, CallOp, Change as StateChange, JobCall, JobResult, Maybe, Message,
        ModeName, ModelName, OutputLines, Picture, PlanEntry, Record, Thinking, TurnOutcome,
        cost_of,
    },
};

/// Of `makima_domain::calls::ChildCalls`.
const MADE_IS_RESULT: &str = "result";
const SUMMARIZED: &str = "Everything above was summarized for the model.";
const UNREADABLE: &str = "a record does not decode";
const ERROR_LEVEL: &str = "error";
const OBSERVATION: &str = "observation";
const ASSISTANT: &str = "assistant";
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
    },
    Note {
        text: String,
        is_error: bool,
    },
    Call(ToolCall),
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

/// A call that went to the background. It runs until the job is over: its result in the conversation
/// is only a receipt.
struct Job {
    call: String,
    has_receipt: bool,
    is_over: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct End {
    pub(crate) annotation: Option<String>,
    /// None for an output that is no text.
    pub(crate) lines: u32,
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
    /// Agents whose live text is over: it is in a record now, or was taken back.
    pub(crate) spoke: Vec<String>,
    /// Agents that got a message. What they write from now on begins after it.
    pub(crate) heard: Vec<String>,
    /// Calls that are not as they were.
    pub(crate) calls: Vec<String>,
    /// Agents that went back, with how many items are as they were.
    pub(crate) kept: Vec<(String, usize)>,
    /// Agents whose turn ended.
    pub(crate) turns: Vec<(String, TurnOutcome)>,
}

/// Something that a later record can go back to.
struct Moment {
    before: Option<usize>,
    pieces: Range<usize>,
}

#[derive(Default)]
struct Conversation {
    agent: String,
    /// All that were ever there, also those that a fork took away.
    pieces: Vec<Piece>,
    moments: Vec<Moment>,
    known: BTreeMap<String, usize>,
    last: Option<usize>,
    /// The places of what is shown in `pieces`.
    shown: Vec<usize>,
    /// Of the last turn that ended.
    outcome: Option<TurnOutcome>,
    /// Why it failed, until something new begins.
    failure: Option<String>,
}

impl Conversation {
    fn add(&mut self, id: Option<String>, pieces: Vec<Piece>) {
        let from = self.pieces.len();
        self.pieces.extend(pieces);
        let pieces = from..self.pieces.len();
        self.shown.extend(pieces.clone());
        let before = self.last.replace(self.moments.len());
        self.known.extend(id.map(|id| (id, self.moments.len())));
        self.moments.push(Moment { before, pieces });
    }

    /// Gives how many items stay as they were.
    fn go_back(&mut self, target: Option<&str>) -> usize {
        self.last = target.and_then(|target| self.known.get(target).copied());
        let mut ranges = Vec::new();
        let mut at = self.last;
        while let Some(moment) = at.map(|at| &self.moments[at]) {
            ranges.push(moment.pieces.clone());
            at = moment.before;
        }
        let shown: Vec<usize> = ranges.into_iter().rev().flatten().collect();
        let pairs = shown.iter().zip(&self.shown);
        let kept = pairs.take_while(|(new, old)| new == old).count();
        self.shown = shown;
        kept
    }
}

#[derive(Default)]
pub(crate) struct Journal {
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
    outcomes: BTreeMap<String, Outcome>,
    /// Calls that are over, maybe without an outcome yet.
    ended: BTreeSet<String>,
    ends: BTreeMap<String, End>,
    /// Calls whose [made](Self::made) ones are what they have to show.
    showing_made: BTreeSet<String>,
    /// The calls that other calls made, and which each of those made, in order.
    made: BTreeMap<String, Made>,
    makers: BTreeMap<String, Vec<String>>,
    /// How agents were set up, by the generation it began with, the oldest first.
    configs: BTreeMap<String, Vec<(u64, Config)>>,
    /// The generation that each turn was let in with, by turn.
    admitted: BTreeMap<String, u64>,
    /// That of the turn an agent is in, or was in last.
    generations: BTreeMap<String, u64>,
    /// Until they are over and have their receipt, by the ids that the journal gives them.
    jobs: BTreeMap<String, Job>,
    /// The plan of each agent, which is a [`PlanEntry`].
    plans: BTreeMap<String, Raw>,
    /// Of all agents, if the prices are known.
    cost: Option<f64>,
    /// Of the main agent when its last turn ended, in tokens.
    context_size: u32,
}

impl Journal {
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
        let newest = || self.configs.get(agent)?.last().map(|(since, _)| *since);
        self.generations.get(agent).copied().or_else(newest)
    }

    pub(crate) fn config(&self, agent: &str, generation: u64) -> Option<&Config> {
        let mut configs = self.configs.get(agent)?.iter();
        let config = configs.rfind(|(since, _)| *since <= generation)?;
        Some(&config.1)
    }

    fn conversation(&self, agent: &str) -> Option<&Conversation> {
        self.conversations.iter().find(|it| it.agent == agent)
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

    pub(crate) fn picture(&self, agent: &str, item: usize, picture: usize) -> Option<&Picture> {
        match self.pieces(agent, item).next()? {
            Piece::User { pictures, .. } => pictures.get(picture),
            Piece::Answer { .. } | Piece::Note { .. } | Piece::Call(_) => None,
        }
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
        if let Some(by) = by {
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
    /// as the session is open.
    pub(crate) fn run_shell(&mut self, agent: &str, id: String, said: String, input: Raw) {
        let said = Piece::User {
            text: said,
            pictures: Vec::new(),
        };
        let call = Piece::Call(ToolCall {
            id,
            name: SHELL.to_owned(),
            input,
        });
        self.of(agent).add(None, vec![said, call]);
    }

    pub(crate) fn shell_ended(&mut self, id: &str, content: String, is_error: bool) {
        self.settle(id.to_owned(), Outcome { content, is_error });
    }

    fn settle(&mut self, call: String, outcome: Outcome) {
        self.ended.insert(call.clone());
        self.outcomes.insert(call, outcome);
    }

    /// A record as the daemon reads it out.
    pub(crate) fn read(&mut self, out: &mut Out, record: &str) -> Change {
        self.apply(out, Maybe(from_str(record).ok()))
    }

    pub(crate) fn apply(&mut self, out: &mut Out, record: Maybe<Record>) -> Change {
        let mut change = Change::default();
        self.take(out, record, &mut change);
        change
    }

    fn take(&mut self, out: &mut Out, record: Maybe<Record>, change: &mut Change) {
        let Maybe(Some(record)) = record else {
            return out.log(UNREADABLE.to_owned());
        };
        match record {
            Record::Group { records } => {
                for record in records {
                    self.take(out, record, change);
                }
            }
            Record::Agent { agent } => self.meet(agent),
            Record::Message { id, agent, message } => {
                let agent = self.speaker(agent);
                self.say(&agent, id, message, change);
            }
            Record::Input { state, messages } => {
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
                let conversation = self.of(&agent);
                conversation.failure = None;
                let is_known = |id: &&String| conversation.known.contains_key(*id);
                let known = ids.iter().take_while(is_known).count();
                // What the model sums up gets new ids. A resend cuts the end off and keeps the rest.
                if let Some(last) = known.checked_sub(1) {
                    let kept = conversation.go_back(Some(&ids[last]));
                    change.kept.push((agent.clone(), kept));
                    let anew = ids.into_iter().zip(messages).skip(known);
                    for (id, message) in anew {
                        self.say(&agent, Some(id), message, change);
                    }
                    change.spoke.push(agent);
                    return;
                }
                conversation.add(None, vec![note(SUMMARIZED.to_owned(), false)]);
                // A fork may go back to what is left. It is not shown again.
                for id in ids {
                    conversation.add(Some(id), Vec::new());
                }
                change.spoke.push(agent);
            }
            Record::Fork {
                agent,
                target,
                note_id,
            } => {
                let conversation = self.of(&agent);
                conversation.failure = None;
                let kept = conversation.go_back(target.as_deref());
                conversation.add(Some(note_id), Vec::new());
                change.kept.push((agent.clone(), kept));
                change.spoke.push(agent);
            }
            Record::Post { posted } => {
                let agent = self.speaker(posted.agent);
                let is_error = posted.post.level.as_deref() == Some(ERROR_LEVEL);
                let note = note(posted.post.text, is_error);
                self.of(&agent).add(None, vec![note]);
            }
            Record::State { state } => match (state.agent, state.change) {
                (_, StateChange::Plugin { key, value }) if key == PLANS => {
                    let plans = value.and_then(|plans| from_str(plans.text()).ok());
                    self.plans = plans.unwrap_or_default();
                }
                (Some(agent), now) => self.stand(agent, state.generation, now, change),
                (None, _) => {}
            },
            Record::Out { call } => {
                self.ended.insert(call.clone());
                change.calls.push(call);
            }
            Record::Call { id, op } => match op {
                CallOp::Opened {
                    parent,
                    tool,
                    summary,
                    children,
                } => {
                    if children.as_deref() == Some(MADE_IS_RESULT) {
                        self.showing_made.insert(id.clone());
                    }
                    self.open_call(id, parent, (tool, summary), change);
                }
                CallOp::Ended {
                    is_error,
                    annotation,
                    output,
                } => {
                    let end = End {
                        annotation,
                        lines: output.0.map_or(0, |OutputLines(lines)| lines),
                    };
                    self.ends.insert(id.clone(), end);
                    if let Some(made) = self.made.get_mut(&id) {
                        made.has_failed = Some(is_error);
                        change.calls.push(made.by.clone());
                    }
                    self.ended.insert(id.clone());
                    change.calls.push(id);
                }
                CallOp::Unknown => {}
            },
            Record::Title { title } => self.title = Some(title),
            Record::Usage { models } => self.cost = cost_of(&models),
            Record::Meta {
                context_size,
                models,
            } => {
                self.cost = cost_of(&models);
                self.context_size = context_size.unwrap_or_default();
            }
            Record::Unknown => {}
        }
    }

    fn stand(&mut self, agent: String, generation: u64, now: StateChange, change: &mut Change) {
        match now {
            StateChange::Turn { result } => {
                let outcome = result.outcome;
                if outcome.never_ran() {
                    return;
                }
                if self.root.as_ref() == Some(&agent) {
                    self.context_size = outcome.context_size.unwrap_or(self.context_size);
                }
                let conversation = self.of(&agent);
                conversation.failure = outcome.reason().map(str::to_owned);
                conversation.outcome = Some(outcome.clone());
                change.turns.push((agent, outcome));
            }
            StateChange::Job { id, call, result } => self.work_on(id, call, result, change),
            StateChange::Admitted { turn } => {
                self.admitted.insert(turn, generation);
            }
            StateChange::TurnInput {
                turn,
                input,
                promoted,
                preambles,
            } => {
                let begins = input.is_none() && promoted.is_none() && preambles.is_empty();
                if let Some(since) = self.admitted.get(&turn).filter(|_| begins) {
                    self.generations.insert(agent, *since);
                }
            }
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

    fn work_on(
        &mut self,
        id: String,
        moved: Option<JobCall>,
        result: Option<JobResult>,
        change: &mut Change,
    ) {
        if let Some(JobCall { id: call }) = moved {
            change.calls.push(call.clone());
            let job = Job {
                call,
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
        let mut nameless = self.conversations.iter_mut();
        if let Some(nameless) = nameless.find(|it| it.agent == NAMELESS && !is_known) {
            nameless.agent.clone_from(&agent);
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
        let place = self.conversations.iter().position(|it| it.agent == agent);
        let place = place.unwrap_or_else(|| {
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
                let (call, content) = (std::mem::take(call), std::mem::take(content));
                let is_error = *is_error;
                change.calls.push(call.clone());
                if !self.is_late_receipt(&call) {
                    self.settle(call, Outcome { content, is_error });
                }
            }
        }
        let is_answer = message.role == ASSISTANT;
        let generation = self.generation(agent);
        let conversation = self.of(agent);
        if is_answer {
            conversation.failure = None;
            conversation.add(id, answered(message.content, generation));
            change.spoke.push(agent.to_owned());
        } else {
            conversation.add(id, asked(message).into_iter().collect());
            change.heard.push(agent.to_owned());
        }
    }
}

fn note(text: String, is_error: bool) -> Piece {
    Piece::Note { text, is_error }
}

fn answered(content: Vec<Block>, generation: Option<u64>) -> Vec<Piece> {
    let answer = |text, is_thinking| Piece::Answer {
        text,
        is_thinking,
        generation,
    };
    let pieces = content.into_iter().filter_map(|block| match block {
        Block::Text { text } if !text.trim().is_empty() => Some(answer(text, false)),
        Block::Thinking { text } if !text.trim().is_empty() => Some(answer(text, true)),
        Block::Call { id, name, input } => Some(Piece::Call(ToolCall { id, name, input })),
        _ => None,
    });
    pieces.collect()
}

/// Nothing for what no user said, as the outcomes of calls.
fn asked(message: Message) -> Option<Piece> {
    let shown = message.display_text;
    if message.kind.as_deref() == Some(OBSERVATION) || shown.as_deref() == Some("") {
        return None;
    }
    let mut said = None;
    let mut pictures = Vec::new();
    for block in message.content {
        match block {
            Block::Text { text } if said.is_none() && !text.trim().is_empty() => said = Some(text),
            Block::Picture { source } => pictures.push(source),
            _ => {}
        }
    }
    let text = shown.or(said).unwrap_or_default();
    let is_there = !text.is_empty() || !pictures.is_empty();
    is_there.then_some(Piece::User { text, pictures })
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
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;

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
                text, is_thinking, ..
            } => format!("{}:{text}", if *is_thinking { "thinking" } else { "agent" }),
            Piece::Note { is_error, .. } => format!("note:{is_error}"),
            Piece::Call(call) => format!("call:{}", call.id),
        };
        journal.pieces(agent, 0).map(word).collect()
    }

    fn spoke() -> Change {
        Change {
            spoke: vec![ROOT.to_owned()],
            ..Change::default()
        }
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
    fn a_message_says_how_it_is_shown(more: Value, expected: &[&str]) {
        let picture = json!({ "type": "base64", "media_type": "image/png", "data": "aW1n" });
        let content =
            json!([{ "type": "image", "source": picture }, { "type": "text", "text": "long" }]);
        let mut record = message("1", "user", content);
        let fields = more.as_object().unwrap().clone();
        record["d"].as_object_mut().unwrap().extend(fields);
        assert_eq!(words(&journal([record]), ROOT), expected);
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
