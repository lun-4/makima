//! Which items of the agent on screen the screen has.
//!
//! In: which agent is on screen, which items are not as they were. Out:
//! [`ThreadPart::Items`](crate::view::ThreadPart::Items). The screen always has the items from
//! `first` to `told` without a gap. It gets the newest ones first, the ones before when the user
//! wants them, and what changed or is new in steps that it can draw.
#![allow(dead_code, reason = "`mod.rs` is not built yet")]

use std::{collections::BTreeSet, mem};

use crate::{
    connection::Call,
    thread::{
        calls::Calls,
        journal::{Change, Journal, Piece},
    },
    view::{Item, ThreadPart},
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
}

/// What one step has room for. The first item always fits.
struct Room {
    items: usize,
    bytes: usize,
}

impl Room {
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
        }
    }
}

impl Items {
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
    }

    /// Asks the worker for headers that it did not give yet. For after every step, and once a link
    /// is there.
    pub(crate) fn ask_headers(
        &mut self,
        session: &str,
        journal: &Journal,
        calls: &mut Calls,
    ) -> Option<Call> {
        if !mem::take(&mut self.has_new_calls) {
            return None;
        }
        let pieces = journal.pieces(self.agent(journal), self.first);
        let shown = pieces.take(self.told - self.first);
        let ids = shown.filter_map(|piece| match piece {
            Piece::Call(call) => Some(call.id.clone()),
            Piece::User { .. } | Piece::Said(_) => None,
        });
        calls.ask_headers(session, ids)
    }

    /// One step. What does not fit comes with the next one.
    pub(crate) fn show(
        &mut self,
        journal: &Journal,
        calls: &mut Calls,
        parts: &mut Vec<ThreadPart>,
    ) {
        let agent = self.agent(journal).to_owned();
        let total = journal.len(&agent);
        let changed = calls.take_changed();
        let mut room = Room {
            items: MOST_ITEMS,
            bytes: MOST_BYTES,
        };
        let from = parts.len();
        if mem::take(&mut self.is_anew) {
            if self.told > 0 || mem::take(&mut self.is_cut) {
                parts.push(part(0, 0, Vec::new()));
            }
            self.is_cut = false;
            self.told = total;
            self.first = total;
            self.show_before(journal, calls, &agent, &mut room, parts);
        } else {
            self.show_changed(journal, calls, &agent, &changed, &mut room, parts);
            if mem::take(&mut self.wants_earlier) {
                self.show_before(journal, calls, &agent, &mut room, parts);
            }
            self.show_new(journal, calls, &agent, &mut room, parts);
        }
        let is_call = |item: &Item| matches!(item, Item::Tool { .. });
        self.has_new_calls |= parts[from..].iter().any(|part| match part {
            ThreadPart::Items { items, .. } => items.iter().any(is_call),
            _ => false,
        });
    }

    fn show_before(
        &mut self,
        journal: &Journal,
        calls: &Calls,
        agent: &str,
        room: &mut Room,
        parts: &mut Vec<ThreadPart>,
    ) {
        let after = journal.len(agent) - self.first;
        let before = journal.pieces(agent, 0).rev().skip(after);
        let before = before.map(|piece| calls.item(journal, piece));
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
        parts: &mut Vec<ThreadPart>,
    ) {
        if changed.is_empty() {
            return;
        }
        let mut run: Option<(usize, Vec<Item>)> = None;
        let pieces = journal.pieces(agent, self.first);
        for (at, piece) in (self.first..self.told).zip(pieces) {
            let Piece::Call(call) = piece else { continue };
            if !changed.contains(&call.id) {
                continue;
            }
            let item = calls.item(journal, piece);
            if !room.takes(&item) {
                calls.put_off(&call.id);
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
        parts: &mut Vec<ThreadPart>,
    ) {
        let new = journal.pieces(agent, self.told);
        let new = new.map(|piece| calls.item(journal, piece));
        let items: Vec<Item> = new.take_while(|item| room.takes(item)).collect();
        if mem::take(&mut self.is_cut) || !items.is_empty() {
            let at = self.told;
            self.told += items.len();
            parts.push(part(self.told, at, items));
        }
    }
}

fn part(total: usize, at: usize, items: Vec<Item>) -> ThreadPart {
    let number = |count: usize| u32::try_from(count).unwrap_or(u32::MAX);
    ThreadPart::Items {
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
        Item::Tool { header, lines, .. } => {
            header.len() + lines.iter().map(String::len).sum::<usize>()
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::out::Out;

    const ROOT: &str = "root";
    const CHILD: &str = "child";
    const GAP: &str = "?";

    /// A screen as `ThreadPart::Items` says that one works.
    #[derive(Default)]
    pub(crate) struct Screen(pub(crate) Vec<Option<Item>>);

    impl Screen {
        /// Gives how many items came.
        pub(crate) fn draw(&mut self, parts: Vec<ThreadPart>) -> usize {
            let mut came = 0;
            for part in parts {
                let ThreadPart::Items { total, at, items } = part else {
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

    struct Thread {
        journal: Journal,
        calls: Calls,
        items: Items,
        screen: Screen,
    }

    impl Thread {
        fn new(records: impl IntoIterator<Item = Value>) -> Self {
            let mut thread = Self {
                journal: Journal::default(),
                calls: Calls::new(false),
                items: Items::default(),
                screen: Screen::default(),
            };
            thread.record(records);
            thread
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
        let mut thread = Thread::new(many(0..total));
        assert_eq!(thread.step(), MOST_ITEMS);
        assert_eq!(thread.texts()[BEFORE - 1..=BEFORE], [GAP, "30"]);
        assert_eq!(thread.step(), 0);
        thread.items.earlier();
        assert_eq!(thread.step(), BEFORE);
        let all: Vec<String> = (0..total).map(|number| number.to_string()).collect();
        assert_eq!(thread.texts(), all);
        thread.items.earlier();
        assert_eq!(thread.step(), 0);
    }

    #[test]
    fn what_is_new_comes_in_steps_without_a_gap() {
        let mut thread = Thread::new(many(0..1));
        thread.step();
        thread.record(many(1..MOST_ITEMS + 2));
        assert_eq!(thread.step(), MOST_ITEMS);
        assert_eq!(thread.texts().len(), MOST_ITEMS + 1);
        assert_eq!(thread.step(), 1);
        assert!(!thread.texts().contains(&GAP));
    }

    #[test]
    fn an_item_that_is_too_large_comes_alone() {
        let large = "x".repeat(MOST_BYTES + 1);
        let mut thread = Thread::new([of(ROOT, "a"), of(ROOT, &large), of(ROOT, "b")]);
        assert_eq!(thread.step(), 1);
        for expected in [1, 1, 0] {
            thread.items.earlier();
            assert_eq!(thread.step(), expected);
        }
        assert_eq!(thread.texts(), ["a", &large, "b"]);
    }

    #[test]
    fn only_the_calls_that_changed_come_again() {
        let mut thread = Thread::new([call("c1"), of(ROOT, "a"), call("c2"), call("c3")]);
        thread.step();
        thread.record([result("c1"), result("c3")]);
        assert_eq!(thread.step(), 2);
        assert_eq!(thread.texts(), ["c1", "a", "", "c3"]);
    }

    #[test_case(Some("1"), &["0", "1", "new"], 1 ; "keeps_what_is_before")]
    #[test_case(None, &["new"], 1 ; "leaves_nothing")]
    fn a_fork_takes_items_away(target: Option<&str>, expected: &[&str], came: usize) {
        let mut thread = Thread::new(many(0..5));
        thread.step();
        thread.record([fork(target)]);
        assert_eq!(thread.step(), 0);
        assert_eq!(thread.texts(), expected[..expected.len() - 1]);
        thread.record([of(ROOT, "new")]);
        assert_eq!(thread.step(), came);
        assert_eq!(thread.texts(), expected);
    }

    #[test]
    fn a_fork_to_before_the_screen_shows_what_is_there() {
        let mut thread = Thread::new(many(0..MOST_ITEMS * 2));
        thread.step();
        thread.record([fork(Some("9"))]);
        assert_eq!(thread.step(), 10);
        assert_eq!(thread.texts().last(), Some(&"9"));
    }

    #[test]
    fn another_agent_takes_the_place_of_the_one_before() {
        let mut thread = Thread::new([of(ROOT, "a"), of(ROOT, "b"), of(CHILD, "c")]);
        thread.step();
        thread.items.turn_to(Some(CHILD.to_owned()));
        thread.step();
        assert_eq!(thread.texts(), ["c"]);
        thread.items.turn_to(None);
        thread.record([of(CHILD, "d")]);
        thread.step();
        assert_eq!(thread.texts(), ["a", "b"]);
    }

    #[test]
    fn calls_that_come_on_screen_are_asked_for_their_headers() {
        let mut thread = Thread::new([call("c1")]);
        let ask = |thread: &mut Thread| {
            let Thread {
                journal,
                calls,
                items,
                ..
            } = thread;
            items.ask_headers("", journal, calls).is_some()
        };
        assert!(!ask(&mut thread));
        thread.step();
        assert!(ask(&mut thread) && !ask(&mut thread));
        thread.calls.lost();
        thread.items.lost();
        assert!(ask(&mut thread));
    }
}
