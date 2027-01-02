//! Which items of the agent on screen the screen has.
//!
//! In: which agent is on screen, which items are not as they were. Out:
//! [`SessionPart::Items`](crate::view::SessionPart::Items). The screen always has the items from
//! `first` to `told` without a gap. It gets the newest ones first, the ones before when the user
//! wants them, and what changed or is new in steps that it can draw.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem,
};

use makima_protocol::reference::{IntentToken, intent_tokens};

use crate::{
    calls::{Calls, MADE_ROWS},
    connection::Call,
    journal::{Change, Journal, Piece},
    looks::Looks,
    view::{Item, MadeCall, Milestone, SessionPart, ToolState},
    writers::{Names, Writer, Writers},
};

/// Of one step.
const MOST_ITEMS: usize = 200;
const MOST_BYTES: usize = 256 * 1024;

/// What is new of a call that runs, for a holder that has [all of a conversation](crate::Session::show_all).
/// It may have made hundreds of calls, so only those are here that are not as they were.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallNews {
    /// Its place in the conversation.
    pub at: u32,
    /// As it is now, but without the calls that it made.
    pub item: Item,
    /// Each takes the place of the one that is there, or comes behind all of them.
    pub made: Vec<MadeCall>,
    /// After that, so many of the oldest go.
    pub dropped: u32,
}

/// Calls that do not look as they did, by the call of the model that they go back to.
pub(crate) type Changed = BTreeMap<String, Vec<String>>;

pub(crate) struct Items {
    /// Absent for the main one.
    agent: Option<String>,
    first: usize,
    told: usize,
    /// What the screen has is of another conversation.
    is_anew: bool,
    /// The screen has items past `told`.
    is_cut: bool,
    wants_earlier: bool,
    /// Calls that came on screen, and that maybe nobody named.
    new_calls: Vec<String>,
    /// All on screen may lack their names.
    lacks_names: bool,
    /// For a holder of all, by the calls that run: which calls of those it was told, if these made none.
    told_made: BTreeMap<String, TellsOf>,
    writers: Writers,
    /// They have another name than the screen shows.
    renamed: BTreeSet<Writer>,
    /// Plugins draw them otherwise than the screen shows.
    relooked: BTreeSet<IntentToken>,
    /// Messages on screen with tokens that look otherwise, which one step had no room for.
    to_relook: BTreeSet<usize>,
}

/// What one step has room for. The first item always fits.
struct Room {
    items: usize,
    bytes: usize,
}

impl Room {
    fn of_a_step() -> Self {
        Self {
            items: MOST_ITEMS,
            bytes: MOST_BYTES,
        }
    }

    /// For a screen that takes a whole conversation at once.
    fn endless() -> Self {
        Self {
            items: usize::MAX,
            bytes: usize::MAX,
        }
    }

    fn takes(&mut self, item: &Item) -> bool {
        let bytes = size(item);
        let is_first = self.items == MOST_ITEMS;
        let fits = is_first || (self.items > 0 && bytes <= self.bytes);
        if fits {
            self.items -= 1;
            self.bytes = self.bytes.saturating_sub(bytes);
        }
        fits
    }
}

impl Default for Items {
    fn default() -> Self {
        Self {
            agent: None,
            first: 0,
            told: 0,
            is_anew: true,
            is_cut: false,
            wants_earlier: false,
            new_calls: Vec::new(),
            lacks_names: false,
            told_made: BTreeMap::new(),
            writers: Writers::default(),
            renamed: BTreeSet::new(),
            relooked: BTreeSet::new(),
            to_relook: BTreeSet::new(),
        }
    }
}

impl Items {
    pub(crate) fn of(agent: String) -> Self {
        Self {
            agent: Some(agent),
            ..Self::default()
        }
    }

    /// The agent on screen.
    pub(crate) fn agent<'a>(&'a self, journal: &'a Journal) -> &'a str {
        let agent = self.agent.as_deref().or(journal.root());
        agent.unwrap_or_default()
    }

    /// Without one, the main agent.
    pub(crate) fn turn_to(&mut self, agent: Option<String>) {
        self.agent = agent;
        self.replaced();
    }

    /// Another journal takes the place of the one before.
    pub(crate) fn replaced(&mut self) {
        self.is_anew = true;
        self.wants_earlier = false;
    }

    /// On a new screen, which has nothing yet, and begins with the main agent.
    pub(crate) fn opens(&mut self) {
        *self = Self {
            writers: mem::take(&mut self.writers),
            lacks_names: true,
            ..Self::default()
        };
    }

    /// After every record.
    pub(crate) fn recorded(&mut self, journal: &Journal, change: &Change) {
        for call in &change.reopened {
            self.told_made.remove(journal.made_for(call));
        }
        for (agent, kept) in &change.kept {
            if agent != self.agent(journal) || *kept >= self.told {
                continue;
            }
            self.told = *kept;
            self.is_cut = true;
            // Nothing that is on screen is left.
            self.is_anew |= *kept <= self.first;
        }
    }

    /// Show the items before the ones that are there.
    pub(crate) fn earlier(&mut self) {
        self.wants_earlier = true;
    }

    /// Everything that was asked is void.
    pub(crate) fn lost(&mut self) {
        self.lacks_names = true;
        self.writers.lost();
    }

    /// Asks the worker what plugins call those who wrote what is on screen, each with whom it is
    /// about. For when [`Self::ask_headers`] is.
    pub(crate) fn ask_writers(&mut self, journal: &Journal) -> Vec<(Writer, Call)> {
        self.writers.ask(journal)
    }

    /// The answer to one of them. Without a name nobody is named.
    pub(crate) fn named(&mut self, writer: Writer, name: Option<String>) {
        if self.writers.answered(&writer, name) {
            self.renamed.insert(writer);
        }
    }

    /// Plugins draw {tokens} otherwise now.
    pub(crate) fn relooked(&mut self, tokens: &BTreeSet<IntentToken>) {
        self.relooked.extend(tokens.iter().cloned());
    }

    /// Plugins name writers in another way now.
    pub(crate) fn names_changed(&mut self, is_thinking: bool) {
        self.writers.changed(is_thinking);
    }

    /// Who writes now, for [`Lives::written_by`](super::live::Lives::written_by).
    pub(crate) fn live_writers(&mut self, journal: &Journal) -> Names {
        let agent = self.agent(journal).to_owned();
        let Some(generation) = journal.generation(&agent) else {
            return Names::default();
        };
        self.writers.names(&agent, generation)
    }

    /// As it is shown now.
    fn item(&mut self, journal: &Journal, calls: &Calls, agent: &str, piece: &Piece) -> Item {
        let mut item = calls.item(journal, piece);
        if let Item::Agent { writer, .. } | Item::Thinking { writer, .. } = &mut item {
            *writer = writer_of(agent, piece).and_then(|it| self.writers.name(it));
        }
        item
    }

    /// Asks the worker for headers that it did not give yet. For after every step, and once a link
    /// is there.
    pub(crate) fn ask_headers(
        &mut self,
        session: &str,
        journal: &Journal,
        calls: &mut Calls,
    ) -> Option<(Vec<String>, Call)> {
        let new = mem::take(&mut self.new_calls);
        if !mem::take(&mut self.lacks_names) {
            return calls.ask_headers(session, new.into_iter());
        }
        let pieces = journal.pieces(self.agent(journal), self.first);
        let shown = pieces.take(self.told - self.first);
        let ids = shown.filter_map(|piece| match piece {
            Piece::Call(call) => Some(&call.id),
            _ => None,
        });
        let ids = ids.flat_map(|id| journal.with_made(id));
        calls.ask_headers(session, ids.map(str::to_owned))
    }

    /// One step. What does not fit comes with the next one.
    pub(crate) fn show(
        &mut self,
        journal: &Journal,
        calls: &mut Calls,
        looks: &mut Looks,
        parts: &mut Vec<SessionPart>,
    ) {
        let changed = changed(journal, calls);
        self.step(journal, (calls, looks), &changed, Room::of_a_step(), parts);
    }

    /// Everything at once. `changed` is from [`changed`].
    pub(crate) fn show_all(
        &mut self,
        journal: &Journal,
        (calls, looks): (&mut Calls, &mut Looks),
        changed: &Changed,
        parts: &mut Vec<SessionPart>,
    ) -> Vec<CallNews> {
        let mut news = Vec::new();
        let agent = self.agent(journal).to_owned();
        let running = changed
            .iter()
            .filter(|_| !self.is_anew)
            .filter_map(|(call, made)| {
                let known = self.told_made.get_mut(call)?;
                let place = place_of(journal, &agent, call).filter(|place| *place < self.told)?;
                let Some(Piece::Call(found)) = journal.pieces(&agent, place).next() else {
                    return None;
                };
                let item = calls.call(journal, found, false);
                let mut it = news_of(journal, calls, (call, made), known, item)?;
                it.at = number(place);
                Some((call, it))
            });
        let mut left = changed.clone();
        for (call, it) in running.collect::<Vec<_>>() {
            left.remove(call);
            self.new_calls
                .extend(it.made.iter().map(|made| made.call.clone()));
            news.push(it);
        }
        for call in left.keys() {
            self.told_made.remove(call);
        }
        if self.is_anew {
            self.told_made.clear();
        }
        let from = parts.len();
        self.step(journal, (calls, looks), &left, Room::endless(), parts);
        for part in &parts[from..] {
            let SessionPart::Items { items, .. } = part else {
                continue;
            };
            for item in items {
                if let Item::Tool {
                    call,
                    made,
                    state: ToolState::Running,
                    ..
                } = item
                    && made.iter().all(|made| made.depth == 0)
                {
                    let mut told = TellsOf::default();
                    told.extend(made.iter().map(|made| made.call.clone()));
                    self.told_made.insert(call.clone(), told);
                }
            }
        }
        news
    }

    fn step(
        &mut self,
        journal: &Journal,
        (calls, looks): (&mut Calls, &mut Looks),
        changed: &Changed,
        mut room: Room,
        parts: &mut Vec<SessionPart>,
    ) {
        let agent = self.agent(journal).to_owned();
        let total = journal.len(&agent);
        let from = parts.len();
        if mem::take(&mut self.is_anew) {
            if self.told > 0 || mem::take(&mut self.is_cut) {
                parts.push(part(0, 0, Vec::new()));
            }
            self.is_cut = false;
            self.renamed.clear();
            self.relooked.clear();
            self.to_relook.clear();
            self.told = total;
            self.first = total;
            self.show_before(journal, calls, &agent, &mut room, parts);
        } else {
            self.show_changed(journal, calls, &agent, changed, &mut room, parts);
            if mem::take(&mut self.wants_earlier) {
                self.show_before(journal, calls, &agent, &mut room, parts);
            }
            self.show_new(journal, calls, &agent, &mut room, parts);
        }
        for part in &mut parts[from..] {
            let SessionPart::Items { items, .. } = part else {
                continue;
            };
            for item in items {
                match item {
                    Item::Tool { call, made, .. } => {
                        self.new_calls.push(call.clone());
                        let made = made.iter().map(|made| made.call.clone());
                        self.new_calls.extend(made);
                    }
                    Item::User {
                        text, references, ..
                    } => *references = looks.of(text),
                    _ => {}
                }
            }
        }
    }

    fn show_before(
        &mut self,
        journal: &Journal,
        calls: &Calls,
        agent: &str,
        room: &mut Room,
        parts: &mut Vec<SessionPart>,
    ) {
        let after = journal.len(agent) - self.first;
        let before = journal.pieces(agent, 0).rev().skip(after);
        let before = before.map(|piece| self.item(journal, calls, agent, piece));
        let mut items: Vec<Item> = before.take_while(|item| room.takes(item)).collect();
        if !items.is_empty() {
            items.reverse();
            self.first -= items.len();
            parts.push(part(self.told, self.first, items));
        }
    }

    fn show_changed(
        &mut self,
        journal: &Journal,
        calls: &mut Calls,
        agent: &str,
        changed: &Changed,
        room: &mut Room,
        parts: &mut Vec<SessionPart>,
    ) {
        let renamed = mem::take(&mut self.renamed);
        let relooked = mem::take(&mut self.relooked);
        let mut relook = mem::take(&mut self.to_relook);
        if !relooked.is_empty() {
            let shown = (self.first..self.told).zip(journal.pieces(agent, self.first));
            let has = shown.filter(|(_, piece)| has_any(piece, &relooked));
            relook.extend(has.map(|(at, _)| at));
        }
        let is_here = |call: &&String| journal.has_call(agent, call);
        // They are usually among the last ones, so that is where this begins.
        let mut left = changed.keys().filter(is_here).count();
        let places = (self.first..journal.len(agent)).rev();
        let pieces = places.zip(journal.pieces(agent, self.first).rev());
        let mut found = Vec::new();
        for (at, piece) in pieces {
            if left == 0 && renamed.is_empty() && relook.first().is_none_or(|first| at < *first) {
                break;
            }
            let call = piece.call().filter(|call| changed.contains_key(*call));
            left = left.saturating_sub(usize::from(call.is_some()));
            let writer = writer_of(agent, piece).filter(|writer| renamed.contains(writer));
            let is_relooked = relook.contains(&at);
            if at < self.told && (call.is_some() || writer.is_some() || is_relooked) {
                found.push((at, piece, call, writer));
            }
        }
        let mut run: Option<(usize, Vec<Item>)> = None;
        for (at, piece, call, writer) in found.into_iter().rev() {
            let item = self.item(journal, calls, agent, piece);
            if !room.takes(&item) {
                self.renamed.extend(writer);
                if relook.contains(&at) {
                    self.to_relook.insert(at);
                }
                if let Some(call) = call {
                    calls.put_off(call);
                }
                continue;
            }
            match &mut run {
                Some((from, items)) if *from + items.len() == at => items.push(item),
                _ => {
                    let before = run.replace((at, vec![item]));
                    parts.extend(before.map(|(at, items)| part(self.told, at, items)));
                }
            }
        }
        parts.extend(run.map(|(at, items)| part(self.told, at, items)));
    }

    fn show_new(
        &mut self,
        journal: &Journal,
        calls: &Calls,
        agent: &str,
        room: &mut Room,
        parts: &mut Vec<SessionPart>,
    ) {
        let new = journal.pieces(agent, self.told);
        let new = new.map(|piece| self.item(journal, calls, agent, piece));
        let items: Vec<Item> = new.take_while(|item| room.takes(item)).collect();
        if mem::take(&mut self.is_cut) || !items.is_empty() {
            let at = self.told;
            self.told += items.len();
            parts.push(part(self.told, at, items));
        }
    }
}

pub(crate) fn changed(journal: &Journal, calls: &mut Calls) -> Changed {
    let mut changed = Changed::new();
    for call in calls.take_changed() {
        let by = journal.made_for(&call).to_owned();
        changed.entry(by).or_default().push(call);
    }
    changed
}

/// From the end on, as the calls that run are there.
fn place_of(journal: &Journal, agent: &str, call: &str) -> Option<usize> {
    if !journal.has_call(agent, call) {
        return None;
    }
    let behind = journal.pieces(agent, 0).rev();
    let behind = behind.take_while(|piece| piece.call() != Some(call));
    journal.len(agent).checked_sub(behind.count() + 1)
}

/// The calls that a holder was told of, in their order.
#[derive(Default)]
struct TellsOf {
    order: VecDeque<String>,
    ids: BTreeSet<String>,
}

impl TellsOf {
    /// All above [`MADE_ROWS`]. Gives how many went.
    fn forget_oldest(&mut self) -> usize {
        let dropped = self.order.len().saturating_sub(MADE_ROWS);
        for gone in self.order.drain(..dropped) {
            self.ids.remove(&gone);
        }
        dropped
    }
}

impl Extend<String> for TellsOf {
    fn extend<T: IntoIterator<Item = String>>(&mut self, calls: T) {
        for call in calls {
            self.ids.insert(call.clone());
            self.order.push_back(call);
        }
    }
}

/// What is new of the calls that `call` made, as long as it runs and they made none themselves. `known` are
/// those that the holder has, and will have after this.
fn news_of(
    journal: &Journal,
    calls: &Calls,
    (call, changed): (&str, &[String]),
    known: &mut TellsOf,
    item: Item,
) -> Option<CallNews> {
    let Item::Tool {
        state: ToolState::Running,
        ..
    } = item
    else {
        return None;
    };
    let new = journal.made_by(call).rev();
    let mut new: Vec<&str> = new
        .map(|made| made.call.as_str())
        .take_while(|made| !known.ids.contains(*made))
        .take(MADE_ROWS)
        .collect();
    new.reverse();
    let made = changed.iter().map(String::as_str);
    let made = made.filter(|id| *id != call && !new.contains(id));
    // One that is not shown any more is no news.
    let mut names: Vec<&str> = Vec::new();
    for id in made {
        journal.made_alone(call, id)?;
        if known.ids.contains(id) {
            names.push(id);
        }
    }
    names.extend(&new);
    let shown = names.iter().map(|id| {
        let made = journal.made_alone(call, id)?;
        Some(calls.made_call(journal, made, (0, false, 0)))
    });
    let made = shown.collect::<Option<Vec<_>>>()?;
    known.extend(new.into_iter().map(str::to_owned));
    let dropped = known.forget_oldest();
    Some(CallNews {
        at: 0,
        item,
        made,
        dropped: number(dropped),
    })
}

/// Whether {piece} is a message of the user with one of {tokens}.
fn has_any(piece: &Piece, tokens: &BTreeSet<IntentToken>) -> bool {
    let Piece::User { text, .. } = piece else {
        return false;
    };
    intent_tokens(text).any(|(_, token)| tokens.contains(&token))
}

fn writer_of(agent: &str, piece: &Piece) -> Option<Writer> {
    match piece {
        Piece::Answer {
            is_thinking,
            generation,
            ..
        } => Some(Writer {
            agent: agent.to_owned(),
            is_thinking: *is_thinking,
            generation: (*generation)?,
        }),
        _ => None,
    }
}

fn number(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}

fn part(total: usize, at: usize, items: Vec<Item>) -> SessionPart {
    SessionPart::Items {
        total: number(total),
        at: number(at),
        items,
    }
}

fn size(item: &Item) -> usize {
    match item {
        Item::User { text, .. }
        | Item::Agent { text, .. }
        | Item::Thinking { text, .. }
        | Item::Note { text, .. }
        | Item::SystemNote { text } => text.len(),
        Item::Tool {
            header,
            lines,
            made,
            ..
        } => {
            let lines = lines.iter().map(String::len).sum::<usize>();
            let made = made.iter().map(|made| made.call.len() + made.header.len());
            header.len() + lines + made.sum::<usize>()
        }
        Item::Milestone(milestone) => match milestone {
            Milestone::Stopped | Milestone::WentBack { .. } => 0,
            Milestone::Compaction { summary, .. } => summary.len(),
            Milestone::Result { text, output, .. } => text.len() + output.text().len(),
            Milestone::Post { text, .. } | Milestone::Plan { text, .. } => text.len(),
        },
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use makima_domain::{Effort, ModelId, ModelSelection, ModelSettings, ThinkingConfig};
    use makima_protocol::{
        frontend::{LabelAgent, LabelParams},
        method::MESSAGE_LABEL,
        ui::MessageLabel,
    };
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::{out::Out, values::Raw, wire::Rendering};

    const ROOT: &str = "root";
    const AGENT: &str = "CiM7WjYTqWDzhkpJRaNin";
    const CHILD: &str = "child";
    const GAP: &str = "?";

    /// A screen as `SessionPart::Items` says that one works.
    #[derive(Default)]
    pub(crate) struct Screen(pub(crate) Vec<Option<Item>>);

    impl Screen {
        /// Gives how many items came.
        pub(crate) fn draw(&mut self, parts: Vec<SessionPart>) -> usize {
            let mut came = 0;
            for part in parts {
                let SessionPart::Items { total, at, items } = part else {
                    panic!("{part:?}");
                };
                came += items.len();
                self.0.resize(total as usize, None);
                for (index, item) in items.into_iter().enumerate() {
                    self.0[at as usize + index] = Some(item);
                }
            }
            came
        }
    }

    struct Session {
        journal: Journal,
        calls: Calls,
        items: Items,
        looks: Looks,
        screen: Screen,
    }

    impl Session {
        fn new(records: impl IntoIterator<Item = Value>) -> Self {
            let mut session = Self {
                journal: Journal::default(),
                calls: Calls::new(false, false),
                items: Items::default(),
                looks: Looks::default(),
                screen: Screen::default(),
            };
            session.record(records);
            session
        }

        fn record(&mut self, records: impl IntoIterator<Item = Value>) {
            for record in records {
                let record = record.to_string();
                let change = self.journal.read(&mut Out::default(), &record);
                self.calls.recorded(&change);
                self.items.recorded(&self.journal, &change);
            }
        }

        fn step(&mut self) -> usize {
            let mut parts = Vec::new();
            self.items
                .show(&self.journal, &mut self.calls, &mut self.looks, &mut parts);
            self.screen.draw(parts)
        }

        /// The texts on screen, and nothing where the screen has a gap.
        fn texts(&self) -> Vec<&str> {
            let texts = self.screen.0.iter().map(|item| match item {
                Some(Item::Agent { text, .. }) => text.as_str(),
                Some(Item::Tool { lines, .. }) => lines.first().map_or("", String::as_str),
                _ => GAP,
            });
            texts.collect()
        }
    }

    fn of(agent: &str, text: &str) -> Value {
        json!({ "t": "msg", "id": text, "agent": agent,
            "d": { "role": "assistant", "content": [{ "type": "text", "text": text }] } })
    }

    fn many(range: std::ops::Range<usize>) -> impl Iterator<Item = Value> {
        range.map(|number| of(ROOT, &number.to_string()))
    }

    fn fork(target: Option<&str>) -> Value {
        json!({ "t": "fork", "agent": ROOT, "target": target, "note_id": "n" })
    }

    fn call(id: &str) -> Value {
        json!({ "t": "msg", "id": id, "agent": ROOT, "d": { "role": "assistant",
            "content": [{ "type": "tool_use", "id": id, "name": "bash", "input": {} }] } })
    }

    fn result(call: &str) -> Value {
        json!({ "t": "msg", "id": "r", "agent": ROOT, "d": { "role": "user",
            "content": [{ "type": "tool_result", "tool_use_id": call, "content": call }] } })
    }

    #[test]
    fn the_newest_items_come_first_and_the_others_when_they_are_wanted() {
        const BEFORE: usize = 30;
        let total = MOST_ITEMS + BEFORE;
        let mut session = Session::new(many(0..total));
        assert_eq!(session.step(), MOST_ITEMS);
        assert_eq!(session.texts()[BEFORE - 1..=BEFORE], [GAP, "30"]);
        assert_eq!(session.step(), 0);
        session.items.earlier();
        assert_eq!(session.step(), BEFORE);
        let all: Vec<String> = (0..total).map(|number| number.to_string()).collect();
        assert_eq!(session.texts(), all);
        session.items.earlier();
        assert_eq!(session.step(), 0);
    }

    #[test]
    fn what_is_new_comes_in_steps_without_a_gap() {
        let mut session = Session::new(many(0..1));
        session.step();
        session.record(many(1..MOST_ITEMS + 2));
        assert_eq!(session.step(), MOST_ITEMS);
        assert_eq!(session.texts().len(), MOST_ITEMS + 1);
        assert_eq!(session.step(), 1);
        assert!(!session.texts().contains(&GAP));
    }

    #[test]
    fn an_item_that_is_too_large_comes_alone() {
        let large = "x".repeat(MOST_BYTES + 1);
        let mut session = Session::new([of(ROOT, "a"), of(ROOT, &large), of(ROOT, "b")]);
        assert_eq!(session.step(), 1);
        for expected in [1, 1, 0] {
            session.items.earlier();
            assert_eq!(session.step(), expected);
        }
        assert_eq!(session.texts(), ["a", &large, "b"]);
    }

    #[test]
    fn only_the_calls_that_changed_come_again() {
        let mut session = Session::new([call("c1"), of(ROOT, "a"), call("c2"), call("c3")]);
        session.step();
        session.record([result("c1"), result("c3")]);
        assert_eq!(session.step(), 2);
        assert_eq!(session.texts(), ["c1", "a", "", "c3"]);
    }

    #[test_case(Some("1"), &["0", "1", "new"], 1 ; "keeps_what_is_before")]
    #[test_case(None, &["new"], 1 ; "leaves_nothing")]
    fn a_fork_takes_items_away(target: Option<&str>, expected: &[&str], came: usize) {
        let mut session = Session::new(many(0..5));
        session.step();
        session.record([fork(target)]);
        assert_eq!(session.step(), 0);
        assert_eq!(session.texts(), expected[..expected.len() - 1]);
        session.record([of(ROOT, "new")]);
        assert_eq!(session.step(), came);
        assert_eq!(session.texts(), expected);
    }

    #[test]
    fn a_fork_to_before_the_screen_shows_what_is_there() {
        let mut session = Session::new(many(0..MOST_ITEMS * 2));
        session.step();
        session.record([fork(Some("9"))]);
        assert_eq!(session.step(), 10);
        assert_eq!(session.texts().last(), Some(&"9"));
    }

    #[test]
    fn another_agent_takes_the_place_of_the_one_before() {
        let mut session = Session::new([of(ROOT, "a"), of(ROOT, "b"), of(CHILD, "c")]);
        session.step();
        session.items.turn_to(Some(CHILD.to_owned()));
        session.step();
        assert_eq!(session.texts(), ["c"]);
        session.items.turn_to(None);
        session.record([of(CHILD, "d")]);
        session.step();
        assert_eq!(session.texts(), ["a", "b"]);
    }

    #[test]
    fn whoever_wrote_is_named_once_the_name_is_there() {
        const NAME: &str = "slow";
        const THINKS: &str = "slow thinks";
        let config = json!({ "kind": "config", "model": { "provider": "mock", "id": NAME },
            "thinking": { "kind": "effort", "level": "high" }, "fast": false, "mode": { "id": "build" } });
        let config =
            json!({ "t": "state", "d": { "agent": AGENT, "generation": 1, "change": config } });
        let mut session = Session::new([config, of(AGENT, "a"), of(AGENT, "b")]);
        let writers = |session: &Session| {
            let writers = session.screen.0.iter().map(|item| match item {
                Some(Item::Agent { writer, .. }) => writer.clone(),
                other => panic!("{other:?}"),
            });
            writers.collect::<Vec<_>>()
        };
        assert!(session.items.ask_writers(&session.journal).is_empty());
        session.step();
        assert_eq!(writers(&session), [None, None]);
        let (writer, call) = session.items.ask_writers(&session.journal).remove(0);
        let params = LabelParams {
            label: MessageLabel::Assistant,
            agent: LabelAgent {
                id: AGENT.parse().unwrap(),
                name: None,
                parent: None,
            },
            model: ModelSelection::new(
                ModelId::new("mock", NAME),
                ModelSettings {
                    thinking: ThinkingConfig::Effort(Effort::High),
                    fast: false,
                },
            ),
            mode: "build".to_owned(),
            generation: 1,
        };
        assert_eq!(call, Call::new(MESSAGE_LABEL, &params));
        assert!(session.items.ask_writers(&session.journal).is_empty());
        session.items.named(writer, Some(NAME.to_owned()));
        assert_eq!(session.step(), 2);
        let name = Some(NAME.to_owned());
        assert_eq!(writers(&session), [name.clone(), name.clone()]);
        let live = session.items.live_writers(&session.journal);
        assert_eq!((live.text, live.thinking), (name.clone(), None));
        let (thinker, call) = session.items.ask_writers(&session.journal).remove(0);
        let params = LabelParams {
            label: MessageLabel::Thinking,
            ..params
        };
        assert_eq!(call, Call::new(MESSAGE_LABEL, &params));
        session.items.named(thinker, Some(THINKS.to_owned()));
        let live = session.items.live_writers(&session.journal);
        assert_eq!(live.thinking.as_deref(), Some(THINKS));
        session.items.names_changed(false);
        assert_eq!(session.items.ask_writers(&session.journal).len(), 1);
        session.items.lost();
        assert_eq!(session.items.ask_writers(&session.journal).len(), 1);
    }

    #[test]
    fn a_message_of_the_user_comes_again_once_its_tokens_are_drawn() {
        const SAID: &str = "<skill:rev> and <model:m>";
        const SKILL: &str = "skill rev";
        let said = json!({ "t": "msg", "id": "u", "agent": ROOT,
            "d": { "role": "user", "content": [{ "type": "text", "text": SAID }] } });
        let mut session = Session::new([said, of(ROOT, "a")]);
        let references = |session: &Session| match &session.screen.0[0] {
            Some(Item::User { references, .. }) => references.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!(session.step(), 2);
        assert!(references(&session).is_empty());
        let (asked, _) = session.looks.ask().unwrap();
        let tokens = asked.tokens.clone();
        assert_eq!(tokens.len(), 2);
        let drawn = Rendering {
            text: SKILL.to_owned(),
            look: Raw::default(),
        };
        let drawn = tokens
            .iter()
            .map(|token| (token.prefix == "skill").then(|| drawn.clone()));
        let drawn = drawn.collect();
        let changed = session.looks.answered(asked, Some(drawn));
        session.items.relooked(&changed);
        assert_eq!(session.step(), 1);
        let shown = references(&session);
        assert_eq!(
            shown
                .iter()
                .map(|it| (it.start, it.end, it.text.as_str()))
                .collect::<Vec<_>>(),
            [(0, 11, SKILL)]
        );
        assert_eq!(crate::plain(SAID, &shown), "skill rev and <model:m>");
        assert_eq!(session.step(), 0);
    }

    /// Each message with a token that looks otherwise comes again, also where one step has no room
    /// for all of them.
    #[test]
    fn messages_that_a_step_has_no_room_for_come_again_in_the_next() {
        const MESSAGES: usize = 4;
        let text = format!("<skill:rev> {}", "x".repeat(MOST_BYTES / 3));
        let said = (0..MESSAGES).map(|number| {
            json!({ "t": "msg", "id": number.to_string(), "agent": ROOT,
                "d": { "role": "user", "content": [{ "type": "text", "text": text }] } })
        });
        let mut session = Session::new(said);
        while {
            session.items.earlier();
            session.step() > 0
        } {}
        assert_eq!(session.screen.0.iter().flatten().count(), MESSAGES);
        let (asked, _) = session.looks.ask().unwrap();
        let drawn = Rendering {
            text: "@skill:rev".to_owned(),
            look: Raw::default(),
        };
        let changed = session.looks.answered(asked, Some(vec![Some(drawn)]));
        session.items.relooked(&changed);
        let mut told = Vec::new();
        loop {
            let came = session.step();
            if came == 0 {
                break;
            }
            told.push(came);
        }
        assert!(told.len() > 1, "{told:?}");
        assert_eq!(told.iter().sum::<usize>(), MESSAGES);
        let drawn =
            session.screen.0.iter().flatten().filter(
                |item| matches!(item, Item::User { references, .. } if !references.is_empty()),
            );
        assert_eq!(drawn.count(), MESSAGES);
    }

    /// What was written while the names were known keeps them once it is saved.
    #[test]
    fn what_was_written_keeps_its_names_once_it_is_saved() {
        const NAME: &str = "slow";
        const THOUGHTS: &str = "slow[thinking]";
        let config = json!({ "kind": "config", "model": { "provider": "mock", "id": NAME },
            "thinking": { "kind": "effort", "level": "high" }, "fast": false, "mode": { "id": "build" } });
        let config =
            json!({ "t": "state", "d": { "agent": AGENT, "generation": 1, "change": config } });
        let mut session = Session::new([config, of(AGENT, "a")]);
        session.step();
        session.items.live_writers(&session.journal);
        for (writer, _) in session.items.ask_writers(&session.journal) {
            let name = if writer.is_thinking { THOUGHTS } else { NAME };
            session.items.named(writer, Some(name.to_owned()));
        }
        let thought = json!({ "type": "thinking", "thinking": "hm" });
        let answer = json!({ "type": "text", "text": "b" });
        session.record([json!({ "t": "msg", "id": "m", "agent": AGENT,
            "d": { "role": "assistant", "content": [thought, answer] } })]);
        session.step();
        let writers = session.screen.0.iter().map(|item| match item {
            Some(Item::Thinking { writer, .. } | Item::Agent { writer, .. }) => writer.as_deref(),
            other => panic!("{other:?}"),
        });
        assert_eq!(
            writers.collect::<Vec<_>>(),
            [Some(NAME), Some(THOUGHTS), Some(NAME)]
        );
    }

    #[test]
    fn calls_that_come_on_screen_are_asked_for_their_headers() {
        let mut session = Session::new([call("c1")]);
        let ask = |session: &mut Session| {
            let Session {
                journal,
                calls,
                items,
                ..
            } = session;
            items.ask_headers("", journal, calls).is_some()
        };
        assert!(!ask(&mut session));
        session.step();
        assert!(ask(&mut session) && !ask(&mut session));
        session.calls.lost();
        session.items.lost();
        assert!(ask(&mut session));
    }
}
