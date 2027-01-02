//! What is known of tool calls besides the journal: headers, output, bodies and the buffers of calls
//! that run.
//!
//! In: tool events, buffer updates, and which calls somebody looks at. Out: which calls look
//! different, and [`SessionPart::Body`](crate::view::SessionPart::Body). A diff that does not fit asks
//! for a snapshot. A body is asked for once somebody looks, and again after a lost link.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    ops::Not,
};

use makima_json::{FromJson, Read, Reader, from_str};
use makima_protocol::method::{TOOL_BODY, TOOL_BUF_RESYNC, TOOL_CLICK, TOOL_HEADERS};
use serde::Serialize;

use crate::{
    buffer::Followed,
    connection::Call,
    journal::{Change, Journal, Made, Piece, ToolCall},
    values::Raw,
    view::{Item, MadeCall, SessionPart, Spent, ToolState, Used},
    wire::{
        Body, Buffer, BufferNews, Happening, Headers, Maybe, ModelName, Subagent, TokensUsed,
        ToolRun,
    },
};

const SHOWN_LINES: usize = 5;
const SHOWN_CHARS: usize = 400;
const DESCRIPTION: &str = "description";
const ANNOTATION: &str = " · ";
const BODY: &str = "body";
const US_PER_MS: u64 = 1000;
/// Of `makima_protocol::event::CallAnswers`: the call had left its turn.
const BACKGROUND: &str = "background";
/// Of the calls that a call made, in its body.
const SHOWN_MADE: usize = 100;
/// The same, as rows of their own. All of them are told again when one changes, and a script may make
/// thousands.
pub(crate) const MADE_ROWS: usize = 300;
/// A plugin that is slow once may be quicker later.
const MOST_HEADER_ASKS: u8 = 2;

#[derive(Default)]
struct Seen {
    header: Option<String>,
    /// As a plugin drew it, for a rich screen.
    drawn_header: Option<Buffer>,
    /// What it noted when it started, and when it ended.
    annotation: Option<String>,
    noted: Option<String>,
    /// What it draws while it runs.
    buffer: Followed,
    /// What it prints, if it draws nothing.
    output: Option<String>,
    /// Once it is over.
    has_failed: Option<bool>,
    duration_ms: Option<u64>,
    /// How often the worker was asked for it.
    header_asked: u8,
    is_header_asked: bool,
    spent: Spent,
}

/// A call whose whole body is on screen.
#[derive(Default)]
struct Looked {
    agent: String,
    /// As the worker drew it once the call was over.
    body: Option<Buffer>,
    /// Since the call was over, the oldest first. They change what is drawn.
    clicks: Vec<Clicked>,
    is_changed: bool,
    refused: Refused,
}

/// A worker draws no body of a call that runs, and may say so for one that is over by now.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Refused {
    #[default]
    No,
    /// It is asked again once the call is over.
    Once,
    ForGood,
}

/// An agent that a call started.
struct Started {
    by: String,
    /// All that it cost since the session is open, as in [`Used`].
    cost: Option<u64>,
}

pub(crate) struct Calls {
    is_rich: bool,
    /// What was spent on calls is told.
    has_milestones: bool,
    /// By agent.
    started: BTreeMap<String, Started>,
    /// What the last answer of an agent used, until its calls are over.
    used: BTreeMap<String, Used>,
    seen: BTreeMap<String, Seen>,
    looked: BTreeMap<String, Looked>,
    /// Commands of the user, of which the worker draws nothing.
    shells: BTreeSet<String>,
    /// Since they were [taken](Self::take_changed).
    changed: BTreeSet<String>,
}

#[derive(Serialize)]
struct BodyParams<'a> {
    id: &'a str,
    agent: &'a str,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    clicks: &'a [Clicked],
}

#[derive(Serialize)]
struct HeadersParams<'a> {
    session_id: &'a str,
    ids: Vec<String>,
}

#[derive(Serialize)]
struct ResyncParams<'a> {
    session_id: &'a str,
    id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent: Option<&'a str>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Clicked {
    Header,
    /// Counts from 1.
    Body(u32),
}

#[derive(Serialize)]
struct ClickParams<'a> {
    id: &'a str,
    target: Clicked,
    agent: &'a str,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    clicks: &'a [Clicked],
    #[serde(skip_serializing_if = "Not::not")]
    detached: bool,
    /// Bodies come in names of colours, so there is only one.
    theme: u64,
}

impl Calls {
    /// A build without the feature has no code for them.
    fn has_milestones(&self) -> bool {
        cfg!(any(test, feature = "milestones")) && self.has_milestones
    }

    /// Both as in [`Screen`](crate::Screen).
    pub(crate) fn new(is_rich: bool, has_milestones: bool) -> Self {
        Self {
            is_rich,
            has_milestones,
            started: BTreeMap::new(),
            used: BTreeMap::new(),
            seen: BTreeMap::new(),
            looked: BTreeMap::new(),
            shells: BTreeSet::new(),
            changed: BTreeSet::new(),
        }
    }

    /// The user runs a command beside the agent.
    pub(crate) fn shell_started(&mut self, id: &str, command: &str) {
        self.shells.insert(id.to_owned());
        self.seen(id.to_owned()).header = Some(command.to_owned());
    }

    pub(crate) fn shell_printed(&mut self, id: String, content: String) {
        self.seen(id).output = Some(content);
    }

    /// All that a command of the user said so far, and whether it is over.
    pub(crate) fn shell_said<'a>(
        &'a self,
        journal: &'a Journal,
        call: &str,
    ) -> Option<(&'a str, bool)> {
        self.shells.get(call)?;
        if let Some(outcome) = journal.outcome(call) {
            return Some((&outcome.content, true));
        }
        let output = self.seen.get(call)?.output.as_deref()?;
        Some((output, false))
    }

    /// Its outcome is in the journal.
    pub(crate) fn shell_ended(&mut self, id: &str) {
        self.mark(id);
    }

    fn mark(&mut self, call: &str) {
        self.changed.insert(call.to_owned());
        if let Some(looked) = self.looked.get_mut(call) {
            looked.is_changed = true;
        }
    }

    fn seen(&mut self, call: String) -> &mut Seen {
        self.mark(&call);
        self.seen.entry(call).or_default()
    }

    /// An agent is described, and with it the call that started it.
    pub(crate) fn described(&mut self, subagent: &Subagent) {
        let is_new = !self.started.contains_key(&subagent.agent);
        if !self.has_milestones() || !is_new || subagent.call.is_empty() {
            return;
        }
        let started = Started {
            by: subagent.call.clone(),
            cost: None,
        };
        self.started.insert(subagent.agent.clone(), started);
        if let Some(ModelName { provider, id }) = &subagent.model {
            self.seen(subagent.call.clone()).spent.model = Some(format!("{provider}/{id}"));
        }
    }

    /// An answer is there. What it used is told with the last call of its agent, and all that an agent
    /// used with the call that started it.
    fn answered(&mut self, agent: &str, used: TokensUsed, cost: Option<u64>) {
        let input = used.input + used.cache_creation + used.cache_read;
        let count = |tokens| u32::try_from(tokens).unwrap_or(u32::MAX);
        let used = Used {
            input: count(input),
            output: count(used.output),
            cost,
            is_total: false,
        };
        self.used.insert(agent.to_owned(), used);
        if let Some(started) = self.started.get_mut(agent) {
            let costs = started.cost.into_iter().chain(cost);
            started.cost = costs.reduce(u64::saturating_add);
            let used = Used {
                cost: started.cost,
                is_total: true,
                ..used
            };
            let by = started.by.clone();
            self.seen(by).spent.used = Some(used);
        }
    }

    /// The calls of the last answer are over.
    fn are_over(&mut self, journal: &Journal, agent: &str) {
        let last = journal
            .pieces(agent, 0)
            .rev()
            .find_map(|piece| match piece {
                Piece::Call(call) => Some(call.id.clone()),
                _ => None,
            });
        if let Some((call, used)) = last.zip(self.used.remove(agent)) {
            self.seen(call).spent.used.get_or_insert(used);
        }
    }

    /// `SESSION_EVENT`, by `agent`.
    pub(crate) fn happened(&mut self, journal: &mut Journal, agent: &str, happening: Happening) {
        match happening {
            Happening::AnswerDone { usage, cost, .. } if self.has_milestones() => {
                let cost = cost.and_then(|cost| micros(cost.text()));
                self.answered(agent, usage, cost);
            }
            Happening::CallsDone if self.has_milestones() => self.are_over(journal, agent),
            Happening::CallStarted {
                id,
                summary,
                header,
                annotation,
                ..
            } => {
                let header = header.filter(|_| self.is_rich);
                let seen = self.seen(id);
                seen.header = Some(summary);
                seen.drawn_header = header;
                seen.annotation = annotation.or(seen.annotation.take());
            }
            Happening::CallHeaded { id, snapshot } => self.drew_header(id, snapshot),
            Happening::CallShows { id, buffer } => self.seen(id).buffer.draw(buffer),
            Happening::CallDrawn { id, snapshot } => {
                // Nobody looks yet, but what it drew last while it ran is not all of it.
                if !self.looked.contains_key(&id) && self.buffer(&id).is_some() {
                    return self.seen(id).buffer.draw(snapshot);
                }
                let body = Some(snapshot);
                self.drawn(&id, Body { body, header: None });
            }
            Happening::CallDone {
                id,
                is_error,
                annotation,
                run,
                answers,
            } => {
                if answers == BACKGROUND {
                    journal.job_ended(&id);
                }
                self.done(id, is_error, annotation, run);
            }
            Happening::CallUndrawn { id } => {
                self.seen(id.clone()).buffer = Followed::default();
                if let Some(looked) = self.looked.get_mut(&id) {
                    looked.body = None;
                }
            }
            _ => {}
        }
    }

    fn done(
        &mut self,
        id: String,
        is_error: bool,
        annotation: Option<String>,
        run: Option<ToolRun>,
    ) {
        let seen = self.seen(id);
        seen.has_failed = Some(is_error);
        seen.noted = annotation.or(seen.noted.take());
        seen.duration_ms = run.map(|ToolRun { duration_us }| duration_us / US_PER_MS);
    }

    /// `TOOL_BUF`. Gives a notice to the worker if only a snapshot helps.
    pub(crate) fn updated(&mut self, session: &str, news: BufferNews) -> Option<Call> {
        let BufferNews {
            id,
            agent,
            part,
            update,
        } = news;
        if part != BODY {
            return None;
        }
        let params = ResyncParams {
            session_id: session,
            id: &id,
            agent: agent.as_deref(),
        };
        let does_fit = !self.seen(id.clone()).buffer.update(update);
        (!does_fit).then(|| Call::new(TOOL_BUF_RESYNC, &params))
    }

    /// After every record.
    pub(crate) fn recorded(&mut self, change: &Change) {
        for call in &change.calls {
            self.mark(call);
        }
    }

    /// What a call drew while it ran is shown no more once its outcome is there. A job goes on after its
    /// receipt, and keeps it.
    pub(crate) fn forget_drawn(&mut self, journal: &Journal, change: &Change) {
        for call in &change.calls {
            if journal.outcome(call).is_some()
                && let Some(seen) = self.seen.get_mut(call)
            {
                seen.buffer = Followed::default();
            }
        }
    }

    /// Asks how calls are headed that nobody named yet.
    pub(crate) fn ask_headers(
        &mut self,
        session: &str,
        calls: impl Iterator<Item = String>,
    ) -> Option<(Vec<String>, Call)> {
        let mut is_new = |call: &String| {
            let seen = self.seen.entry(call.clone()).or_default();
            let is_new = seen.header.is_none() && !mem::replace(&mut seen.is_header_asked, true);
            seen.header_asked = seen.header_asked.saturating_add(u8::from(is_new));
            is_new
        };
        let ids: Vec<String> = calls.filter(|call| is_new(call)).collect();
        let params = HeadersParams {
            session_id: session,
            ids,
        };
        let call = (!params.ids.is_empty()).then(|| Call::new(TOOL_HEADERS, &params))?;
        Some((params.ids, call))
    }

    /// The answer to that. What a call said of itself when it started is at least as good. Gives those
    /// that are to be asked for once more: no plugin headed them in time.
    pub(crate) fn headed(
        &mut self,
        asked: Vec<String>,
        Headers { headers }: Headers,
    ) -> Vec<String> {
        for header in headers {
            let seen = self.seen(header.id);
            if seen.header.is_none() {
                seen.header = (!header.is_late).then_some(header.text);
                seen.annotation = seen.annotation.take().or(header.annotation);
            }
        }
        let mut late = asked;
        late.retain(|call| {
            let seen = self.seen.get_mut(call);
            let seen = seen.filter(|it| it.header.is_none() && it.header_asked < MOST_HEADER_ASKS);
            seen.map(|seen| seen.is_header_asked = false).is_some()
        });
        late
    }

    /// Whether the whole body is on screen. May ask the worker for it.
    pub(crate) fn look(
        &mut self,
        journal: &Journal,
        agent: &str,
        call: &str,
        is_seen: bool,
    ) -> Option<Call> {
        if !is_seen {
            self.looked.remove(call);
            return None;
        }
        let looked = self.looked.entry(call.to_owned()).or_default();
        agent.clone_into(&mut looked.agent);
        looked.is_changed = true;
        self.ask_body(journal, call)
    }

    /// On a new screen, which looks at nothing yet.
    pub(crate) fn opens(&mut self) {
        self.looked.clear();
    }

    fn ask_body(&self, journal: &Journal, call: &str) -> Option<Call> {
        let looked = self
            .looked
            .get(call)
            .filter(|_| !self.shells.contains(call))?;
        let is_drawn = !self.is_over(journal, call) && self.buffer(call).is_some();
        let params = BodyParams {
            id: call,
            agent: &looked.agent,
            clicks: &looked.clicks,
        };
        (!is_drawn).then(|| Call::new(TOOL_BODY, &params))
    }

    /// On the header of a call whose body is on screen, or on a line of that. What it did comes as a
    /// change of the buffer while the call runs, and as `TOOL_REDRAWN` after that.
    pub(crate) fn click(
        &mut self,
        journal: &Journal,
        call: &str,
        line: Option<u32>,
    ) -> Option<Call> {
        let is_over = self.is_over(journal, call);
        let is_shell = self.shells.contains(call);
        let looked = self.looked.get_mut(call).filter(|_| !is_shell)?;
        let target = line.map_or(Clicked::Header, Clicked::Body);
        if is_over {
            looked.clicks.push(target);
        }
        let params = ClickParams {
            id: call,
            target,
            agent: &looked.agent,
            clicks: &looked.clicks,
            detached: is_over,
            theme: 0,
        };
        Some(Call::new(TOOL_CLICK, &params))
    }

    /// The answer to that, by the call, or `TOOL_REDRAWN`.
    pub(crate) fn drawn(&mut self, call: &str, Body { body, header }: Body) {
        if let Some(header) = header {
            self.drew_header(call.to_owned(), header);
        }
        if let Some(looked) = self.looked.get_mut(call)
            && body.is_some()
        {
            looked.body = body;
            looked.is_changed = true;
        }
    }

    /// Plugins write more in a header than what a call says of itself when it starts.
    fn drew_header(&mut self, call: String, header: Buffer) {
        let text = header.plain().lines().next().map(str::to_owned);
        let drawn = self.is_rich.then_some(header);
        let seen = self.seen(call);
        (seen.header, seen.drawn_header) = (text, drawn);
    }

    /// Whether the worker drew it since it is over.
    pub(crate) fn has_body(&self, call: &str) -> bool {
        let looked = self.looked.get(call);
        looked.is_some_and(|looked| looked.body.is_some())
    }

    /// The worker has no body for it.
    pub(crate) fn refused(&mut self, call: &str) {
        if let Some(looked) = self.looked.get_mut(call) {
            looked.refused = match looked.refused {
                Refused::No => Refused::Once,
                Refused::Once | Refused::ForGood => Refused::ForGood,
            };
        }
    }

    /// Bodies that a worker did not have while their calls ran, each with its call.
    pub(crate) fn ask_refused(&mut self, journal: &Journal) -> Vec<(String, Call)> {
        let refused = self.looked.iter();
        let refused = refused.filter(|(call, looked)| {
            looked.refused == Refused::Once && looked.body.is_none() && self.is_over(journal, call)
        });
        let refused: Vec<String> = refused.map(|(call, _)| call.clone()).collect();
        let asked = refused.into_iter().filter_map(|call| {
            self.looked.get_mut(&call)?.refused = Refused::ForGood;
            let asked = self.ask_body(journal, &call)?;
            Some((call, asked))
        });
        asked.collect()
    }

    /// The link is gone, with everything that was asked.
    pub(crate) fn lost(&mut self) {
        for seen in self.seen.values_mut() {
            seen.buffer.lost();
            seen.is_header_asked = false;
        }
    }

    /// What to ask once a link is there again: bodies, each with its call.
    pub(crate) fn ask_again(&self, journal: &Journal) -> Vec<(String, Call)> {
        let calls = self.looked.keys();
        let asked = calls.filter_map(|call| Some((call.clone(), self.ask_body(journal, call)?)));
        asked.collect()
    }

    /// The calls that do not look as they did.
    pub(crate) fn take_changed(&mut self) -> BTreeSet<String> {
        mem::take(&mut self.changed)
    }

    /// The screen had no room for it yet.
    pub(crate) fn put_off(&mut self, call: &str) {
        self.changed.insert(call.to_owned());
    }

    fn buffer(&self, call: &str) -> Option<&Buffer> {
        self.seen.get(call)?.buffer.get()
    }

    fn is_over(&self, journal: &Journal, call: &str) -> bool {
        let seen = self.seen.get(call);
        let has_ended = journal.has_ended(call);
        has_ended || (!journal.is_job(call) && seen.is_some_and(|seen| seen.has_failed.is_some()))
    }

    pub(crate) fn item(&self, journal: &Journal, piece: &Piece) -> Item {
        match piece {
            Piece::User { text, pictures } => Item::User {
                text: text.clone(),
                pictures: u32::try_from(pictures.len()).unwrap_or(u32::MAX),
                references: Vec::new(),
            },
            Piece::Answer {
                text,
                is_thinking,
                picture,
                ..
            } => {
                let (text, writer) = (text.clone(), None);
                if *is_thinking {
                    Item::Thinking { text, writer }
                } else {
                    Item::Agent {
                        text,
                        writer,
                        pictures: picture.is_some().into(),
                    }
                }
            }
            Piece::Note { text, is_error } => Item::Note {
                text: text.clone(),
                is_error: *is_error,
            },
            Piece::SystemNote(text) => Item::SystemNote { text: text.clone() },
            Piece::Call(call) => self.call(journal, call, true),
            Piece::Milestone(milestone) => Item::Milestone(milestone.clone()),
            Piece::Compaction(call) => Item::Milestone(journal.compaction(call)),
        }
    }

    fn spent(&self, journal: &Journal, call: &str) -> Option<Spent> {
        let spent = self.seen.get(call).map(|seen| seen.spent.clone());
        let mut spent = spent.unwrap_or_default();
        if spent.used.is_none() {
            spent.noted = journal.end(call).and_then(|end| end.usage.clone());
        }
        (self.has_milestones() && spent != Spent::default()).then_some(spent)
    }

    /// Without what there is to know besides.
    fn header(&self, call: &ToolCall) -> String {
        let header = self.seen.get(&call.id).and_then(|seen| seen.header.clone());
        // A worker that does not have the tool, or not yet, only says its name.
        let header = header.filter(|header| *header != call.name);
        header.unwrap_or_else(|| summary(&call.input))
    }

    /// How a call of this agent is called in a list.
    pub(crate) fn title(&self, journal: &Journal, agent: &str, call: &str) -> String {
        let mut pieces = journal.pieces(agent, 0).rev();
        let found = pieces.find_map(|piece| match piece {
            Piece::Call(found) if found.id == call => Some(found),
            _ => None,
        });
        let Some(found) = found else {
            return call.to_owned();
        };
        let header = self.header(found);
        let first = header.lines().next().filter(|line| !line.is_empty());
        first.unwrap_or(&found.name).to_owned()
    }

    /// The beginning of what is last in the conversation of this agent.
    pub(crate) fn last_said(&self, journal: &Journal, agent: &str) -> Option<String> {
        let mut texts = journal
            .pieces(agent, 0)
            .rev()
            .filter_map(|piece| match piece {
                Piece::User { text, .. }
                | Piece::Answer { text, .. }
                | Piece::Note { text, .. } => {
                    Some(text.chars().take(SHOWN_CHARS).collect::<String>())
                }
                Piece::Call(call) => Some(self.header(call)),
                Piece::SystemNote(_) | Piece::Milestone(_) | Piece::Compaction(_) => None,
            });
        texts.find(|text| !text.trim().is_empty())
    }

    /// `has_made`: with a row for each of the newest calls that it made.
    pub(crate) fn call(&self, journal: &Journal, call: &ToolCall, has_made: bool) -> Item {
        let unseen = Seen::default();
        let seen = self.seen.get(&call.id).unwrap_or(&unseen);
        let outcome = journal.outcome(&call.id);
        let has_failed = outcome.map(|outcome| outcome.is_error);
        let has_failed = has_failed.or(seen.has_failed);
        let header = self.header(call);
        let annotation = annotation(journal, &call.id, seen);
        Item::Tool {
            call: call.id.clone(),
            name: call.name.clone(),
            header: annotated(header, annotation.as_deref()),
            annotation,
            output_lines: match self.shells.contains(&call.id) {
                true => journal.outcome(&call.id).map_or(0, |outcome| {
                    u32::try_from(outcome.content.lines().count()).unwrap_or(u32::MAX)
                }),
                false => output_lines(journal, &call.id),
            },
            // Hundreds of rows, for whoever draws them.
            made: match self.has_milestones() {
                true if has_made => self.made(journal, &call.id),
                _ => Vec::new(),
            },
            made_before: match self.has_milestones() {
                true => left_out(journal, &call.id, MADE_ROWS),
                false => 0,
            },
            shows_made: journal.shows_made(&call.id),
            state: match has_failed {
                _ if !self.is_over(journal, &call.id) => ToolState::Running,
                Some(true) => ToolState::Failed,
                _ => ToolState::Done,
            },
            lines: match outcome {
                Some(outcome) => outcome.content.lines().take(SHOWN_LINES).map(cut).collect(),
                None => last_lines(&printed(journal, &call.id, Some(seen), SHOWN_LINES)),
            },
            duration_ms: seen.duration_ms,
            spent: self.spent(journal, &call.id),
        }
    }

    /// The calls that this one made, with all that those made behind each.
    fn made(&self, journal: &Journal, call: &str) -> Vec<MadeCall> {
        let mut found = Vec::new();
        let newest = journal.made_by(call).rev().take(MADE_ROWS);
        // With each whether the one that made it is over. Then nobody waits for it any more, and its end
        // may never come.
        let is_over = self.is_over(journal, call);
        let mut left: Vec<(u32, &Made, bool)> = newest.map(|it| (0, it, is_over)).collect();
        while let Some((depth, made, is_left)) = left.pop() {
            let room = MADE_ROWS.saturating_sub(found.len() + 1 + left.len());
            let is_left = is_left && !journal.is_job(&made.call);
            found.push(self.made_call(journal, made, (depth, is_left, room)));
            let deeper = journal.made_by(&made.call).rev().take(room);
            let is_over = is_left || made.has_failed.is_some();
            left.extend(deeper.map(|it| (depth + 1, it, is_over)));
        }
        found
    }

    /// With `room` for so many that it made itself.
    pub(crate) fn made_call(
        &self,
        journal: &Journal,
        made: &Made,
        (depth, is_left, room): (u32, bool, usize),
    ) -> MadeCall {
        let unseen = Seen::default();
        let seen = self.seen.get(&made.call).unwrap_or(&unseen);
        let header = seen.header.as_ref().filter(|header| **header != made.tool);
        let header = header.unwrap_or(&made.summary).clone();
        let annotation = annotation(journal, &made.call, seen);
        MadeCall {
            call: made.call.clone(),
            depth,
            name: made.tool.clone(),
            header: annotated(header, annotation.as_deref()),
            state: match made.has_failed {
                None if is_left => ToolState::Failed,
                None => ToolState::Running,
                Some(true) => ToolState::Failed,
                Some(false) => ToolState::Done,
            },
            annotation,
            output_lines: output_lines(journal, &made.call),
            made_before: left_out(journal, &made.call, room),
            shows_made: journal.shows_made(&made.call),
            spent: self.spent(journal, &made.call),
        }
    }

    /// The bodies that changed and are on screen.
    pub(crate) fn show(&mut self, journal: &Journal, parts: &mut Vec<SessionPart>) {
        let mut looked = mem::take(&mut self.looked);
        for (call, looked) in &mut looked {
            if mem::take(&mut looked.is_changed) {
                parts.push(self.body(journal, call, looked));
            }
        }
        self.looked = looked;
    }

    fn body(&self, journal: &Journal, call: &str, looked: &Looked) -> SessionPart {
        let is_over = self.is_over(journal, call);
        // Of a job that began before the session was opened, the worker may have drawn only that.
        let is_drawn = !is_over && self.buffer(call).is_some();
        let buffer = looked.body.as_ref().filter(|_| !is_drawn);
        let outcome = journal.outcome(call).filter(|_| buffer.is_none());
        let buffer = buffer.or_else(|| self.buffer(call).filter(|_| outcome.is_none()));
        let buffer = buffer.filter(|buffer| !buffer.is_blank());
        let printed = || printed(journal, call, self.seen.get(call), SHOWN_MADE);
        let text = buffer.map(Buffer::plain);
        let text = text.or_else(|| journal.outcome(call).map(|outcome| outcome.content.clone()));
        SessionPart::Body {
            call: call.to_owned(),
            text: text.unwrap_or_else(printed),
            styled: buffer.filter(|_| self.is_rich).and_then(Buffer::styled),
            header: self
                .seen
                .get(call)
                .and_then(|seen| seen.drawn_header.as_ref()?.styled()),
        }
    }
}

impl Seen {
    fn printed(&self) -> String {
        let drawn = self.buffer.get().filter(|buffer| !buffer.is_blank());
        let drawn = drawn.map(Buffer::plain);
        drawn.or_else(|| self.output.clone()).unwrap_or_default()
    }
}

/// Dollars, in millionths.
fn micros(dollars: &str) -> Option<u64> {
    let dollars: f64 = dollars.parse().ok()?;
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "it ends at the largest one"
    )]
    Some((dollars * 1e6).round() as u64)
}

/// What a call said of itself when it started or was asked for, and when it ended.
fn annotation(journal: &Journal, call: &str, seen: &Seen) -> Option<String> {
    let of_end = || journal.end(call).and_then(|end| end.annotation.clone());
    let noted = seen.noted.clone().or_else(of_end);
    match (&seen.annotation, noted) {
        (Some(first), Some(noted)) => Some(annotated(first.clone(), Some(&noted))),
        (first, noted) => first.clone().or(noted),
    }
}

fn annotated(header: String, annotation: Option<&str>) -> String {
    match annotation {
        Some(annotation) => format!("{header}{ANNOTATION}{annotation}"),
        None => header,
    }
}

fn output_lines(journal: &Journal, call: &str) -> u32 {
    let end = journal.end(call).filter(|_| !journal.is_job(call));
    let end = end.filter(|end| end.annotation.is_none());
    end.map_or(0, |end| end.lines)
}

/// How many calls this one made besides the newest that there is room for.
fn left_out(journal: &Journal, call: &str, room: usize) -> u32 {
    let count = journal.made_count(call).saturating_sub(room);
    u32::try_from(count).unwrap_or(u32::MAX)
}

/// What a call that runs shows without a body: what it prints, or else the last `most` calls that it made.
fn printed(journal: &Journal, call: &str, seen: Option<&Seen>, most: usize) -> String {
    let printed = seen.map(Seen::printed).unwrap_or_default();
    if !printed.is_empty() {
        return printed;
    }
    let made: Vec<String> = journal
        .made_by(call)
        .rev()
        .take(most)
        .map(|made| {
            let state = match made.has_failed {
                None => " ...",
                Some(true) => ": failed",
                Some(false) => ": done",
            };
            format!(
                "{}{state}",
                format!("{} {}", made.tool, made.summary).trim_end()
            )
        })
        .collect();
    made.into_iter().rev().collect::<Vec<_>>().join("\n")
}

fn last_lines(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text.trim_end().lines().collect();
    let last = &lines[lines.len().saturating_sub(SHOWN_LINES)..];
    last.iter().copied().map(cut).collect()
}

fn cut(line: &str) -> String {
    line.chars().take(SHOWN_CHARS).collect()
}

/// What the input of a call says of it, without blank texts.
#[derive(Default)]
struct Summary {
    description: Option<String>,
    first: Option<String>,
}

impl<'json> FromJson<'json> for Summary {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let mut summary = Self::default();
        reader.object(&mut |reader, key| {
            let Maybe(text) = Maybe::<String>::read(reader)?;
            let text = text.filter(|text| !text.trim().is_empty());
            if key == DESCRIPTION {
                summary.description.clone_from(&text);
            }
            summary.first = summary.first.take().or(text);
            Ok(())
        })?;
        Ok(summary)
    }
}

/// For a call that no worker named: what the agent says of it, or else its first text.
fn summary(input: &Raw) -> String {
    let summary: Summary = from_str(input.text()).unwrap_or_default();
    let text = summary.description.or(summary.first).unwrap_or_default();
    let mut lines = text.lines().filter(|line| !line.trim().is_empty());
    cut(lines.next().unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use makima_protocol::tool::{
        ToolBodyParams, ToolBufResync, ToolClick, ToolClickTarget, ToolHeadersParams,
    };
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::out::Out;

    const CALL: &str = "c1";
    const SESSION: &str = "session";
    const AGENT: &str = "CiM7WjYTqWDzhkpJRaNin";
    const COMMAND: &str = "make";
    const NAME: &str = "bash";

    fn apply(journal: &mut Journal, record: &Value) -> Change {
        journal.read(&mut Out::default(), &record.to_string())
    }

    fn journal(input: &Value) -> Journal {
        let call = json!({ "type": "tool_use", "id": CALL, "name": NAME, "input": input });
        let mut journal = Journal::default();
        let message = json!({ "role": "assistant", "content": [call] });
        apply(
            &mut journal,
            &json!({ "t": "msg", "id": "1", "agent": AGENT, "d": message }),
        );
        journal
    }

    fn result(content: &str, is_error: bool) -> Value {
        let result = json!([{ "type": "tool_result", "tool_use_id": CALL, "content": content, "is_error": is_error }]);
        json!({ "t": "msg", "id": "2", "agent": AGENT, "d": { "role": "user", "content": result } })
    }

    fn lines(texts: &[&str]) -> Value {
        let line =
            |text: &&str| json!({ "spans": [{ "text": text, "style": { "named": "dim" } }] });
        texts.iter().map(line).collect()
    }

    fn hear(calls: &mut Calls, journal: &mut Journal, event: &Value) {
        calls.happened(journal, AGENT, from_str(&event.to_string()).unwrap());
    }

    fn shows(calls: &mut Calls, texts: &[&str]) {
        let buffer = json!({ "version": 1, "lines": lines(texts) });
        let event = json!({ "type": "live_tool_buf", "id": CALL, "buffer": buffer });
        hear(calls, &mut Journal::default(), &event);
    }

    fn update(calls: &mut Calls, update: &Value) -> Option<Call> {
        let news = json!({ "id": CALL, "agent": AGENT, "part": BODY, "update": update });
        calls.updated(SESSION, from_str(&news.to_string()).unwrap())
    }

    fn diff(base: u64, splices: &[(u32, u32, &[&str])]) -> Value {
        let splices = splices.iter().map(|(start, delete, insert)| {
            json!({ "start": start, "delete": delete, "insert": lines(insert) })
        });
        let splices: Value = splices.collect();
        json!({ "type": "diff", "base": base, "version": base + 1, "splices": splices })
    }

    fn only(calls: &Calls, journal: &Journal) -> (String, ToolState, Vec<String>, Option<u64>) {
        let piece = journal.pieces(AGENT, 0).next().unwrap();
        match calls.item(journal, piece) {
            Item::Tool {
                header,
                state,
                lines,
                duration_ms,
                ..
            } => (header, state, lines, duration_ms),
            other => panic!("{other:?}"),
        }
    }

    fn body(calls: &mut Calls, journal: &Journal) -> Option<(String, Option<Raw>)> {
        let mut parts = Vec::new();
        calls.show(journal, &mut parts);
        parts.pop().map(|part| match part {
            SessionPart::Body { text, styled, .. } => (text, styled),
            other => panic!("{other:?}"),
        })
    }

    #[test]
    fn a_call_is_shown_as_it_goes_on() {
        let mut calls = Calls::new(false, false);
        let mut journal = journal(&json!({ "timeout": 3, "command": "make\ntest" }));
        let expected = (COMMAND.to_owned(), ToolState::Running, vec![], None);
        assert_eq!(only(&calls, &journal), expected);

        let started = json!({ "type": "tool_start", "id": CALL, "summary": "Run tests" });
        hear(&mut calls, &mut journal, &started);
        shows(&mut calls, &["0", "1", "2", "3", "4", "5", "6"]);
        let (header, state, shown, _) = only(&calls, &journal);
        assert_eq!((header.as_str(), state), ("Run tests", ToolState::Running));
        assert_eq!(shown, ["2", "3", "4", "5", "6"]);

        let done = json!({ "type": "tool_done", "id": CALL, "is_error": true,
            "annotation": "exit 1", "run": { "duration_us": 1_500_000 } });
        hear(&mut calls, &mut journal, &done);
        assert_eq!(only(&calls, &journal).1, ToolState::Failed);
        assert_eq!(calls.take_changed(), BTreeSet::from([CALL.to_owned()]));
        apply(&mut journal, &result("a\nb", true));
        let (header, state, shown, duration) = only(&calls, &journal);
        assert_eq!(header, "Run tests · exit 1");
        assert_eq!((state, duration), (ToolState::Failed, Some(1500)));
        assert_eq!(shown, ["a", "b"]);
    }

    /// Such as how many edits it has, and then of how many lines.
    #[test_case(true ; "live")]
    #[test_case(false ; "opened_again")]
    fn a_call_has_its_notes_in_the_order_they_came(is_live: bool) {
        let (mut calls, mut journal) = (Calls::new(false, true), journal(&json!({})));
        let (first, last) = ("2 edits", "3 lines");
        if is_live {
            let started =
                json!({ "type": "tool_start", "id": CALL, "summary": "Edit", "annotation": first });
            hear(&mut calls, &mut journal, &started);
            let done =
                json!({ "type": "tool_done", "id": CALL, "is_error": false, "annotation": last });
            hear(&mut calls, &mut journal, &done);
        }
        let ended = json!({ "op": "ended", "annotation": last });
        apply(
            &mut journal,
            &json!({ "t": "call", "id": CALL, "d": ended }),
        );
        if !is_live {
            let header = json!({ "id": CALL, "text": "Edit", "annotation": first });
            let headers = json!({ "headers": [header] }).to_string();
            calls.headed(Vec::new(), from_str(&headers).unwrap());
        }
        assert_eq!(only(&calls, &journal).0, "Edit · 2 edits · 3 lines");
    }

    #[test_case(false ; "while_it_runs")]
    #[test_case(true ; "once_it_is_over")]
    fn a_click_goes_to_the_worker(is_over: bool) {
        let (mut calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        assert_eq!(calls.click(&journal, CALL, None), None);
        shows(&mut calls, &["a"]);
        calls.look(&journal, AGENT, CALL, true);
        if is_over {
            apply(&mut journal, &result("", false));
        }
        calls.click(&journal, CALL, None);
        let sent = calls.click(&journal, CALL, Some(2)).unwrap();
        let clicks = vec![ToolClickTarget::Header, ToolClickTarget::Body(2)];
        let clicks = if is_over { clicks } else { Vec::new() };
        let expected = ToolClick {
            id: CALL.to_owned(),
            target: ToolClickTarget::Body(2),
            agent: AGENT.parse().ok(),
            clicks: clicks.clone(),
            detached: is_over,
            theme: 0,
        };
        assert_eq!(sent, Call::new(TOOL_CLICK, &expected));
        // After a lost link they are done again.
        if let Some((_, asked)) = calls.ask_again(&journal).pop() {
            let params = ToolBodyParams {
                id: CALL.to_owned(),
                agent: AGENT.parse().ok(),
                clicks,
                header_only: false,
            };
            assert_eq!(asked, Call::new(TOOL_BODY, &params));
        }
    }

    #[test_case(&json!({ "t": "out", "id": CALL, "d": {} }), ToolState::Done ; "its_output")]
    #[test_case(&json!({ "t": "call", "id": CALL, "d": { "op": "ended" } }), ToolState::Done ; "its_record")]
    #[test_case(&result("", false), ToolState::Done ; "its_result")]
    #[test_case(&result("", true), ToolState::Failed ; "a_result_that_is_an_error")]
    fn a_call_is_over_with(record: &Value, expected: ToolState) {
        let mut journal = journal(&json!({}));
        apply(&mut journal, record);
        assert_eq!(only(&Calls::new(false, false), &journal).1, expected);
    }

    fn answered(input: u32, cost: f64) -> Value {
        json!({ "type": "turn_complete", "cost": cost, "context_window": 9,
            "usage": { "input_tokens": input, "output_tokens": 3, "cache_read_input_tokens": 1 } })
    }

    fn spent(calls: &Calls, journal: &Journal) -> Option<Spent> {
        let piece = journal.pieces(AGENT, 0).next().unwrap();
        match calls.item(journal, piece) {
            Item::Tool { spent, .. } => spent,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn what_an_answer_used_is_told_with_its_last_call() {
        let over = json!({ "type": "tool_results_submitted", "message": {} });
        for has_milestones in [true, false] {
            let (mut calls, mut journal) = (Calls::new(true, has_milestones), journal(&json!({})));
            hear(&mut calls, &mut journal, &answered(5, 0.25));
            assert_eq!(spent(&calls, &journal), None);
            hear(&mut calls, &mut journal, &over);
            // Of an answer without a call nothing is told.
            hear(&mut calls, &mut journal, &answered(9, 1.0));
            let used = has_milestones.then_some(Used {
                input: 6,
                output: 3,
                cost: Some(250_000),
                is_total: false,
            });
            let told = spent(&calls, &journal).and_then(|spent| spent.used);
            assert_eq!(told, used);
        }
    }

    #[test]
    fn a_call_tells_all_that_the_agent_cost_that_it_started() {
        const CHILD: &str = "child";
        let (mut calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        let described = json!({ "agent": CHILD, "tool_call": CALL, "name": "a scout",
            "model": { "provider": "mock", "id": "slow" } });
        let described = from_str(&described.to_string()).unwrap();
        const NOTED: &str = "1 in";
        let ended = json!({ "op": "ended", "usage": NOTED });
        apply(
            &mut journal,
            &json!({ "t": "call", "id": CALL, "d": ended }),
        );
        let expected = Spent {
            noted: Some(NOTED.to_owned()),
            ..Spent::default()
        };
        assert_eq!(spent(&calls, &journal), Some(expected));
        for _ in 0..2 {
            calls.described(&described);
            let event = from_str(&answered(5, 0.25).to_string()).unwrap();
            calls.happened(&mut journal, CHILD, event);
        }
        let expected = Spent {
            used: Some(Used {
                input: 6,
                output: 3,
                cost: Some(500_000),
                is_total: true,
            }),
            noted: None,
            model: Some("mock/slow".to_owned()),
        };
        assert_eq!(spent(&calls, &journal), Some(expected));
    }

    fn made(op: &Value) -> Value {
        json!({ "t": "call", "id": "nested", "d": op })
    }

    #[test]
    fn a_call_has_those_that_it_made_with_how_they_ended() {
        let (calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        let mut record = |id: &str, op: &Value| {
            let change = apply(&mut journal, &json!({ "t": "call", "id": id, "d": op }));
            let goes_back = change.calls.iter().map(|call| journal.made_for(call));
            assert!(goes_back.into_iter().all(|call| call == CALL));
        };
        let opened = |parent: Option<&str>, children: Option<&str>| {
            json!({ "op": "opened", "parent": parent, "tool": "read", "summary": "a",
                "children": children })
        };
        record(CALL, &opened(None, Some("result")));
        record("first", &opened(Some(CALL), None));
        record("deeper", &opened(Some("first"), None));
        record("deepest", &opened(Some("deeper"), None));
        record("second", &opened(Some(CALL), None));
        let output = json!({ "Plain": { "text": "one\ntwo", "extra": 1 } });
        record("first", &json!({ "op": "ended", "output": output }));
        let ended = json!({ "op": "ended", "is_error": true, "annotation": "3 matches",
            "output": output });
        record("second", &ended);
        let piece = journal.pieces(AGENT, 0).next().unwrap();
        let Item::Tool {
            made, shows_made, ..
        } = calls.item(&journal, piece)
        else {
            panic!("a call is no other item");
        };
        assert!(shows_made);
        let made: Vec<_> = made
            .iter()
            .map(|it| {
                (
                    it.call.as_str(),
                    it.depth,
                    it.state,
                    it.output_lines,
                    &*it.header,
                )
            })
            .collect();
        let expected = [
            ("first", 0, ToolState::Done, 2, "a"),
            ("deeper", 1, ToolState::Failed, 0, "a"),
            ("deepest", 2, ToolState::Failed, 0, "a"),
            ("second", 0, ToolState::Failed, 0, "a \u{b7} 3 matches"),
        ];
        assert_eq!(made, expected);
        apply(
            &mut journal,
            &json!({ "t": "call", "id": "deeper", "d": { "op": "ended" } }),
        );
        let late = calls.made(&journal, CALL);
        assert_eq!(late[1].state, ToolState::Done);
    }

    #[test]
    fn a_script_has_only_its_newest_calls_as_rows() {
        let (calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        for number in 0..=MADE_ROWS {
            let opened = json!({ "op": "opened", "parent": CALL, "tool": "read" });
            let record = json!({ "t": "call", "id": number.to_string(), "d": opened });
            apply(&mut journal, &record);
        }
        let made = calls.made(&journal, CALL);
        let ends = [made.first(), made.last()].map(|made| made.unwrap().call.clone());
        assert_eq!(made.len(), MADE_ROWS);
        assert_eq!(ends, ["1".to_owned(), MADE_ROWS.to_string()]);
        let piece = journal.pieces(AGENT, 0).next().unwrap();
        let Item::Tool { made_before, .. } = calls.item(&journal, piece) else {
            panic!("a call is no other item");
        };
        assert_eq!(made_before, 1);
    }

    #[test]
    fn a_body_that_was_refused_is_asked_for_again_once_the_call_is_over() {
        let (mut calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        assert!(calls.look(&journal, AGENT, CALL, true).is_some());
        calls.refused(CALL);
        assert!(calls.ask_refused(&journal).is_empty());
        apply(
            &mut journal,
            &json!({ "t": "call", "id": CALL, "d": { "op": "ended" } }),
        );
        assert_eq!(calls.ask_refused(&journal).len(), 1);
        calls.refused(CALL);
        assert!(calls.ask_refused(&journal).is_empty());
    }

    #[test_case("a_buffer" ; "unless_it_draws")]
    #[test_case("" ; "if_it_draws_nothing")]
    fn a_running_call_lists_those_that_it_made(drawn: &str) {
        let (mut calls, mut journal) = (Calls::new(false, false), journal(&json!({})));
        shows(&mut calls, &[drawn]);
        let opened =
            json!({ "op": "opened", "parent": CALL, "tool": "read", "summary": "notes.txt" });
        let steps = [
            (&opened, "read notes.txt ..."),
            (&json!({ "op": "ended" }), "read notes.txt: done"),
            // It runs again.
            (&opened, "read notes.txt ..."),
            (
                &json!({ "op": "ended", "is_error": true }),
                "read notes.txt: failed",
            ),
        ];
        for (op, expected) in steps {
            let change = apply(&mut journal, &made(op));
            assert!(change.calls.iter().any(|call| call == CALL));
            let expected = if drawn.is_empty() { expected } else { drawn };
            assert_eq!(only(&calls, &journal).2, [expected]);
        }
    }

    fn job(change: &Value) -> Value {
        let mut state = json!({ "kind": "background_call", "id": "job" });
        let fields = change.as_object().unwrap().clone();
        state.as_object_mut().unwrap().extend(fields);
        json!({ "t": "state", "d": { "agent": AGENT, "change": state } })
    }

    #[test_case("finished", "went", ToolState::Done, "went" ; "that_worked")]
    #[test_case("failed", "exit 1", ToolState::Failed, "exit 1" ; "that_failed")]
    #[test_case("lost", "panicked", ToolState::Failed, "Background task lost: panicked" ; "that_got_lost")]
    #[test_case("interrupted", "", ToolState::Failed, "Background task interrupted: makima stopped" ; "that_was_interrupted")]
    fn a_replay_shows_a_job_as_it_was_shown_live(
        status: &str,
        text: &str,
        expected: ToolState,
        line: &str,
    ) {
        let moved = job(&json!({ "op": "moved", "call": { "tool_use_id": CALL } }));
        let ended = json!({ "status": status, "text": text });
        let finished = job(&json!({ "op": "finished", "result": ended }));
        let receipt = result("Running in the background.", false);
        // It may end before its receipt is written.
        for records in [[&moved, &receipt, &finished], [&moved, &finished, &receipt]] {
            let (mut live, mut journal) = (Calls::new(false, false), journal(&json!({})));
            let mut replayed = self::journal(&json!({}));
            for record in records {
                let change = apply(&mut journal, record);
                live.recorded(&change);
                apply(&mut replayed, record);
                let shown = only(&live, &journal);
                assert_eq!(shown, only(&Calls::new(false, false), &replayed));
                // Its receipt is not its end.
                let is_over = journal.outcome(CALL).is_some();
                assert_eq!(shown.1 == ToolState::Running, !is_over);
            }
            let is_error = expected == ToolState::Failed;
            let event = json!({ "type": "tool_done", "id": CALL, "is_error": is_error, "answers": BACKGROUND });
            hear(&mut live, &mut journal, &event);
            let shown = only(&live, &journal);
            assert_eq!(shown, only(&Calls::new(false, false), &replayed));
            assert_eq!((shown.1, shown.2), (expected, vec![line.to_owned()]));
        }
    }

    #[test]
    fn a_job_runs_until_something_says_that_it_ended() {
        let moved = job(&json!({ "op": "moved", "call": { "tool_use_id": CALL } }));
        let receipt = result("Running in the background.", false);
        let begun = || {
            let mut journal = journal(&json!({}));
            apply(&mut journal, &moved);
            apply(&mut journal, &receipt);
            let mut calls = Calls::new(false, false);
            shows(&mut calls, &["line 1"]);
            let shown = only(&calls, &journal);
            assert_eq!(
                (shown.1, shown.2),
                (ToolState::Running, vec!["line 1".to_owned()])
            );
            (calls, journal)
        };
        // Its record could not be saved.
        let (mut calls, mut journal) = begun();
        let done =
            json!({ "type": "tool_done", "id": CALL, "is_error": false, "answers": BACKGROUND });
        hear(&mut calls, &mut journal, &done);
        let shown = only(&calls, &journal);
        assert_eq!(
            (shown.1, shown.2),
            (ToolState::Done, vec!["line 1".to_owned()])
        );
        // Its agent was closed.
        let (calls, mut journal) = begun();
        apply(&mut journal, &job(&json!({ "op": "dropped" })));
        assert_eq!(only(&calls, &journal).1, ToolState::Failed);
    }

    /// A plugin says more than the call says of itself, and later.
    #[test_case(true ; "with_its_body")]
    #[test_case(false ; "by_itself")]
    fn the_header_that_a_plugin_wrote_counts(comes_with_the_body: bool) {
        const HEADER: &str = "a.rs (3 lines)";
        let mut calls = Calls::new(true, false);
        let mut journal = journal(&json!({ "path": "a.rs" }));
        let started = json!({ "type": "tool_start", "id": CALL, "summary": "a.rs" });
        hear(&mut calls, &mut journal, &started);
        calls.look(&journal, AGENT, CALL, true);
        let written = json!({ "version": 0, "lines": lines(&[HEADER]) });
        if comes_with_the_body {
            let answer = json!({ "header": written }).to_string();
            calls.drawn(CALL, from_str(&answer).unwrap());
        } else {
            let event = json!({ "type": "tool_header_snapshot", "id": CALL, "snapshot": written });
            hear(&mut calls, &mut journal, &event);
        }
        assert_eq!(only(&calls, &journal).0, HEADER);
        let mut parts = Vec::new();
        calls.show(&journal, &mut parts);
        let Some(SessionPart::Body { header, .. }) = parts.pop() else {
            panic!("nobody looks");
        };
        assert!(header.unwrap().text().contains(HEADER));
    }

    #[test_case(json!({ "command": COMMAND, "description": "Build it" }), "Build it" ; "described")]
    #[test_case(json!({ "description": " ", "command": COMMAND }), COMMAND ; "not_described")]
    #[test_case(json!({ "ids": [1], "deep": { "a": "b" } }), "" ; "without_a_text")]
    #[test_case(json!(null), "" ; "without_an_input")]
    fn a_call_that_the_worker_only_names_speaks_for_itself(input: Value, expected: &str) {
        let mut calls = Calls::new(false, false);
        let headers = json!({ "headers": [{ "id": CALL, "text": NAME }] });
        calls.headed(Vec::new(), from_str(&headers.to_string()).unwrap());
        assert_eq!(only(&calls, &journal(&input)).0, expected);
    }

    #[test]
    fn headers_are_asked_for_once_on_each_link() {
        let mut calls = Calls::new(false, false);
        let mut ask = |is_lost: bool| {
            if is_lost {
                calls.lost();
            }
            calls.ask_headers(SESSION, [CALL.to_owned()].into_iter())
        };
        let params = ToolHeadersParams {
            session_id: SESSION.to_owned(),
            ids: Some(vec![CALL.to_owned()]),
        };
        let asked = Some((vec![CALL.to_owned()], Call::new(TOOL_HEADERS, &params)));
        assert_eq!(ask(false), asked);
        assert_eq!(ask(false), None);
        assert!(ask(true).is_some());
        let headers = json!({ "headers": [{ "id": CALL, "text": "Build it" }] });
        calls.headed(Vec::new(), from_str(&headers.to_string()).unwrap());
        calls.lost();
        assert_eq!(
            calls.ask_headers(SESSION, [CALL.to_owned()].into_iter()),
            None
        );
    }

    #[test_case(&[(0, 0, &["new"])], &["new", "a", "b", "c"] ; "at_the_beginning")]
    #[test_case(&[(0, 1, &["x", "y"]), (2, 1, &[])], &["x", "y", "b"] ; "in_two_places")]
    #[test_case(&[(3, 0, &["d"])], &["a", "b", "c", "d"] ; "at_the_end")]
    fn a_change_fits(splices: &[(u32, u32, &[&str])], expected: &[&str]) {
        let (mut calls, journal) = (Calls::new(false, false), journal(&json!({})));
        shows(&mut calls, &["a", "b", "c"]);
        assert_eq!(update(&mut calls, &diff(1, splices)), None);
        assert_eq!(only(&calls, &journal).2, expected);
    }

    #[test_case(7, &[] ; "another_version")]
    #[test_case(1, &[(3, 1, &[])] ; "past_the_end")]
    #[test_case(1, &[(1, 2, &[]), (2, 0, &[])] ; "overlapping")]
    fn a_change_that_does_not_fit_asks_for_everything_once(
        base: u64,
        splices: &[(u32, u32, &[&str])],
    ) {
        let (mut calls, journal) = (Calls::new(false, false), journal(&json!({})));
        shows(&mut calls, &["a", "b", "c"]);
        let params = ToolBufResync {
            session_id: SESSION.to_owned(),
            id: CALL.to_owned(),
            agent: AGENT.parse().ok(),
        };
        let expected = Call::new(TOOL_BUF_RESYNC, &params);
        assert_eq!(update(&mut calls, &diff(base, splices)), Some(expected));
        assert_eq!(update(&mut calls, &diff(base + 1, &[])), None);
        assert_eq!(only(&calls, &journal).2, ["a", "b", "c"]);
        let snapshot = json!({ "type": "snapshot", "version": 8, "lines": lines(&["all"]) });
        update(&mut calls, &snapshot);
        assert_eq!(update(&mut calls, &diff(8, &[(1, 0, &["more"])])), None);
        assert_eq!(only(&calls, &journal).2, ["all", "more"]);
    }

    #[test]
    fn a_body_follows_the_call_while_somebody_looks() {
        let (mut calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        shows(&mut calls, &["a"]);
        assert_eq!(body(&mut calls, &journal), None);
        // It draws itself, so there is nothing to ask for.
        assert_eq!(calls.look(&journal, AGENT, CALL, true), None);
        let (text, styled) = body(&mut calls, &journal).unwrap();
        let expected = json!({ "version": 1, "lines": lines(&["a"]) });
        let styled: Value = serde_json::from_str(styled.unwrap().text()).unwrap();
        assert_eq!((text.as_str(), styled), ("a", expected));
        assert_eq!(body(&mut calls, &journal), None);

        let change = apply(&mut journal, &result("the result", false));
        calls.recorded(&change);
        assert_eq!(body(&mut calls, &journal).unwrap().0, "the result");
        let (call, asked) = calls.ask_again(&journal).remove(0);
        assert_eq!(call, CALL);
        let params = ToolBodyParams {
            id: CALL.to_owned(),
            agent: AGENT.parse().ok(),
            clicks: Vec::new(),
            header_only: false,
        };
        assert_eq!(asked, Call::new(TOOL_BODY, &params));
        let answer = json!({ "body": { "version": 0, "lines": lines(&["drawn"]) } });
        let answer: Body = from_str(&answer.to_string()).unwrap();
        calls.drawn(CALL, answer);
        assert_eq!(body(&mut calls, &journal).unwrap().0, "drawn");

        calls.look(&journal, AGENT, CALL, false);
        calls.recorded(&change);
        assert_eq!(body(&mut calls, &journal), None);
    }

    #[test_case(true ; "of_a_call_that_somebody_looks_at")]
    #[test_case(false ; "of_a_call_that_nobody_looks_at")]
    fn what_was_drawn_goes_once_the_outcome_is_there(is_seen: bool) {
        let (mut calls, mut journal) = (Calls::new(true, true), journal(&json!({})));
        shows(&mut calls, &["a"]);
        calls.look(&journal, AGENT, CALL, is_seen);
        let mut change = Change::default();
        change.calls.push(CALL.to_owned());
        calls.forget_drawn(&journal, &change);
        assert!(calls.buffer(CALL).is_some());

        let change = apply(&mut journal, &result("the result", false));
        calls.forget_drawn(&journal, &change);
        assert!(calls.buffer(CALL).is_none());
        assert_eq!(only(&calls, &journal).2, ["the result"]);
        assert!(calls.look(&journal, AGENT, CALL, true).is_some());
        assert_eq!(body(&mut calls, &journal).unwrap().0, "the result");
    }

    /// Once more, as the plugin may have been slow only then.
    #[test]
    fn a_call_that_no_plugin_headed_in_time_is_asked_about_again_once() {
        const NOTE: &str = "3 matches";
        let mut calls = Calls::new(true, true);
        let late = json!({ "id": CALL, "text": "grep", "annotation": NOTE, "is_late": true });
        let late = json!({ "headers": [late] }).to_string();
        let none = || from_str(&late).unwrap();
        let mut asked = calls.ask_headers(SESSION, [CALL.to_owned()].into_iter());
        for _ in 1..MOST_HEADER_ASKS {
            let late = calls.headed(asked.unwrap().0, none());
            assert_eq!(late, [CALL]);
            asked = calls.ask_headers(SESSION, late.into_iter());
        }
        assert!(calls.headed(asked.unwrap().0, none()).is_empty());
        let seen = &calls.seen[CALL];
        assert_eq!(
            seen.header, None,
            "its row says more than the name of the tool"
        );
        assert_eq!(seen.annotation.as_deref(), Some(NOTE));
    }
}
