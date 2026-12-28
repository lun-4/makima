//! Which items of the agent on screen the screen has.
//!
//! In: which agent is on screen, which items are not as they were. Out:
//! [`SessionPart::Items`](crate::view::SessionPart::Items). The screen always has the items from
//! `first` to `told` without a gap. It gets the newest ones first, the ones before when the user
//! wants them, and what changed or is new in steps that it can draw.

use std::{collections::BTreeSet, mem};

use crate::{
    calls::Calls,
    connection::Call,
    journal::{Change, Journal, Piece},
    view::{Item, Milestone, SessionPart},
    writers::{Writer, Writers},
};

/// Of one step.
const MOST_ITEMS: usize = 200;
const MOST_BYTES: usize = 256 * 1024;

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
    /// Calls came on screen that maybe nobody named.
    has_new_calls: bool,
    writers: Writers,
    /// They have another name than the screen shows.
    renamed: BTreeSet<Writer>,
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
            has_new_calls: false,
            writers: Writers::default(),
            renamed: BTreeSet::new(),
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
            has_new_calls: true,
            ..Self::default()
        };
    }

    /// After every record.
    pub(crate) fn recorded(&mut self, journal: &Journal, change: &Change) {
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
        self.has_new_calls = true;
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

    /// Plugins name writers in another way now.
    pub(crate) fn names_changed(&mut self, is_thinking: bool) {
        self.writers.changed(is_thinking);
    }

    /// Who writes now, for [`Lives::written_by`](super::live::Lives::written_by).
    pub(crate) fn live_writer(&mut self, journal: &Journal) -> Option<String> {
        let agent = self.agent(journal).to_owned();
        let generation = journal.generation(&agent)?;
        self.writers.name(Writer {
            agent,
            is_thinking: false,
            generation,
        })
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
        if !mem::take(&mut self.has_new_calls) {
            return None;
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
        parts: &mut Vec<SessionPart>,
    ) {
        let changed = changed(journal, calls);
        self.step(journal, calls, &changed, Room::of_a_step(), parts);
    }

    /// Everything at once. `changed` is from [`changed`].
    pub(crate) fn show_all(
        &mut self,
        journal: &Journal,
        calls: &mut Calls,
        changed: &BTreeSet<String>,
        parts: &mut Vec<SessionPart>,
    ) {
        self.step(journal, calls, changed, Room::endless(), parts);
    }

    fn step(
        &mut self,
        journal: &Journal,
        calls: &mut Calls,
        changed: &BTreeSet<String>,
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
        let is_call = |item: &Item| matches!(item, Item::Tool { .. });
        self.has_new_calls |= parts[from..].iter().any(|part| match part {
            SessionPart::Items { items, .. } => items.iter().any(is_call),
            _ => false,
        });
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
        changed: &BTreeSet<String>,
        room: &mut Room,
        parts: &mut Vec<SessionPart>,
    ) {
        let renamed = mem::take(&mut self.renamed);
        if changed.is_empty() && renamed.is_empty() {
            return;
        }
        let mut run: Option<(usize, Vec<Item>)> = None;
        let pieces = journal.pieces(agent, self.first);
        for (at, piece) in (self.first..self.told).zip(pieces) {
            let writer = writer_of(agent, piece).filter(|writer| renamed.contains(writer));
            let call = piece.call().filter(|call| changed.contains(*call));
            if call.is_none() && writer.is_none() {
                continue;
            }
            let item = self.item(journal, calls, agent, piece);
            if !room.takes(&item) {
                self.renamed.extend(writer);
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

/// The calls of models that do not look as they did.
pub(crate) fn changed(journal: &Journal, calls: &mut Calls) -> BTreeSet<String> {
    let changed = calls.take_changed().into_iter();
    let changed = changed.map(|call| journal.made_for(&call).to_owned());
    changed.collect()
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

fn part(total: usize, at: usize, items: Vec<Item>) -> SessionPart {
    let number = |count: usize| u32::try_from(count).unwrap_or(u32::MAX);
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
        | Item::Note { text, .. } => text.len(),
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
    use crate::out::Out;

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
        screen: Screen,
    }

    impl Session {
        fn new(records: impl IntoIterator<Item = Value>) -> Self {
            let mut session = Self {
                journal: Journal::default(),
                calls: Calls::new(false, false),
                items: Items::default(),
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
            self.items.show(&self.journal, &mut self.calls, &mut parts);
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
        assert_eq!(session.items.live_writer(&session.journal), name);
        session.items.names_changed(false);
        assert_eq!(session.items.ask_writers(&session.journal).len(), 1);
        session.items.lost();
        assert_eq!(session.items.ask_writers(&session.journal).len(), 1);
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
