//! The conversations of all agents at once, for a holder that draws each of them whether or not the
//! user looks at it. Nothing comes in steps, and nothing is left for later.

use std::collections::{BTreeMap, BTreeSet};

use makima_protocol::reference::IntentToken;

use crate::{
    calls::Calls,
    connection::Call,
    items::{self, CallNews, Items},
    journal::{Change, Journal},
    live::{Lives, Told},
    looks::Looks,
    view::SessionPart,
    writers::Writer,
};

struct Conversation {
    items: Items,
    live: Told,
}

/// What a holder of all conversations hears of one.
#[derive(Clone, Debug, PartialEq)]
pub enum Shown {
    Part(SessionPart),
    Call(CallNews),
}

/// What the worker is asked a name for.
pub(crate) enum Named {
    Calls(Vec<String>),
    Writer(Writer),
}

/// By agent.
#[derive(Default)]
pub(crate) struct Conversations(BTreeMap<String, Conversation>);

impl Conversations {
    fn items(&mut self) -> impl Iterator<Item = &mut Items> {
        self.0.values_mut().map(|it| &mut it.items)
    }

    /// After every record.
    pub(crate) fn recorded(&mut self, journal: &Journal, change: &Change) {
        self.items().for_each(|it| it.recorded(journal, change));
    }

    /// Another journal takes the place of the one before.
    pub(crate) fn replaced(&mut self) {
        self.items().for_each(Items::replaced);
    }

    /// Everything that was asked is void.
    pub(crate) fn lost(&mut self) {
        self.items().for_each(Items::lost);
    }

    /// Plugins draw {tokens} otherwise now.
    pub(crate) fn relooked(&mut self, tokens: &BTreeSet<IntentToken>) {
        self.items().for_each(|it| it.relooked(tokens));
    }

    pub(crate) fn named(&mut self, writer: Writer, name: Option<String>) {
        if let Some(it) = self.0.get_mut(&writer.agent) {
            it.items.named(writer, name);
        }
    }

    /// Plugins name writers in another way now.
    pub(crate) fn names_changed(&mut self, is_thinking: bool) {
        self.items().for_each(|it| it.names_changed(is_thinking));
    }

    /// What is new of each agent, with its id.
    pub(crate) fn show(
        &mut self,
        journal: &Journal,
        calls: &mut Calls,
        lives: &mut Lives,
        looks: &mut Looks,
    ) -> Vec<(String, Shown)> {
        let changed = items::changed(journal, calls);
        let mut all = Vec::new();
        let agents = journal.agents().into_iter().map(|agent| agent.id);
        let mut agents: Vec<String> = agents.collect();
        // One of which nothing is saved yet.
        let writing = lives.writing().filter(|it| !journal.has_conversation(it));
        agents.extend(writing.map(str::to_owned));
        for agent in agents {
            let it = self.0.entry(agent).or_insert_with_key(|id| Conversation {
                items: Items::of(id.clone()),
                live: Told::default(),
            });
            let id = it.items.agent(journal).to_owned();
            let mut parts = Vec::new();
            let news = it
                .items
                .show_all(journal, (&mut *calls, &mut *looks), &changed, &mut parts);
            let writers = it.items.live_writers(journal);
            lives.tell(&id, writers, &mut it.live, &mut parts);
            let news = news.into_iter().map(Shown::Call);
            let shown = news.chain(parts.into_iter().map(Shown::Part));
            all.extend(shown.map(|shown| (id.clone(), shown)));
        }
        all
    }

    /// For what the screen lacks, each with what is to be named.
    pub(crate) fn ask(
        &mut self,
        session: &str,
        journal: &Journal,
        calls: &mut Calls,
    ) -> Vec<(Named, Call)> {
        let mut asked = Vec::new();
        for items in self.items() {
            let headers = items.ask_headers(session, journal, calls);
            asked.extend(headers.map(|(ids, call)| (Named::Calls(ids), call)));
            let names = items.ask_writers(journal).into_iter();
            asked.extend(names.map(|(writer, call)| (Named::Writer(writer), call)));
        }
        asked
    }
}

#[cfg(test)]
mod tests {
    use std::mem;

    use makima_json::from_str;
    use proptest::{collection::vec, prelude::*, sample::Index};
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::{calls::MADE_ROWS, out::Out, session::Word, view::Item, wire::Happened};

    const ROOT: &str = "root";
    const CHILD: &str = "child";
    /// More than a page gets in one step.
    const MANY: usize = 250;
    const STEPS: usize = 40;

    struct Session {
        journal: Journal,
        calls: Calls,
        lives: Lives,
        conversations: Conversations,
    }

    impl Session {
        fn new() -> Self {
            let mut session = Self {
                journal: Journal::new(true),
                calls: Calls::new(true, true),
                lives: Lives::new(Word::Session),
                conversations: Conversations::default(),
            };
            session.record(&json!({ "t": "agent", "d": { "id": ROOT } }));
            session.record(&json!({ "t": "agent", "d": { "id": CHILD, "parent": ROOT } }));
            session
        }

        fn record(&mut self, record: &Value) {
            let record = record.to_string();
            let change = self.journal.read(&mut Out::default(), &record);
            self.lives.recorded(&change);
            self.calls.recorded(&change);
            self.conversations.recorded(&self.journal, &change);
        }

        fn says(&mut self, agent: &str, id: &str, block: &Value) {
            let message = json!({ "role": "assistant", "content": [block] });
            self.record(&json!({ "t": "msg", "id": id, "agent": agent, "d": message }));
        }

        fn writes(&mut self, agent: &str, text: &str) {
            let event = json!({ "event": { "type": "text_delta", "text": text } });
            let happened: Happened = from_str(&event.to_string()).unwrap();
            self.lives
                .happened(&mut Out::default(), &self.journal, agent, &happened);
        }

        fn step(&mut self) -> Vec<(String, SessionPart)> {
            let Self {
                journal,
                calls,
                lives,
                conversations,
            } = self;
            let shown = conversations
                .show(journal, calls, lives, &mut Looks::default())
                .into_iter();
            let parts = shown.map(|(agent, shown)| match shown {
                Shown::Part(part) => (agent, part),
                Shown::Call(news) => panic!("{news:?}"),
            });
            parts.collect()
        }

        /// Of each agent that has new items: where they begin, and how many there are.
        fn places(&mut self) -> Vec<(String, u32, usize)> {
            let parts = self.step().into_iter();
            let places = parts.filter_map(|(agent, part)| match part {
                SessionPart::Items { at, items, .. } => Some((agent, at, items.len())),
                _ => None,
            });
            places.collect()
        }

        /// What each agent writes, and whether that is void which it wrote before.
        fn written(&mut self) -> Vec<(String, bool, String)> {
            let parts = self.step().into_iter();
            let written = parts.filter_map(|(agent, part)| match part {
                SessionPart::Live(live) => Some((agent, live.is_anew, live.text)),
                _ => None,
            });
            written.collect()
        }
    }

    fn text(text: &str) -> Value {
        json!({ "type": "text", "text": text })
    }

    fn at(agent: &str, first: u32, count: usize) -> (String, u32, usize) {
        (agent.to_owned(), first, count)
    }

    fn wrote(agent: &str, is_anew: bool, text: &str) -> (String, bool, String) {
        (agent.to_owned(), is_anew, text.to_owned())
    }

    #[test]
    fn every_agent_gets_all_of_its_items_once() {
        let mut session = Session::new();
        for index in 0..MANY {
            session.says(ROOT, &index.to_string(), &text("one"));
        }
        session.says(CHILD, "of the child", &text("two"));
        let all = [at(ROOT, 0, MANY), at(CHILD, 0, 1)];
        assert_eq!(session.places(), all);
        assert_eq!(session.places(), []);
        session.says(CHILD, "another", &text("three"));
        assert_eq!(session.places(), [at(CHILD, 1, 1)]);
    }

    #[test_case(ROOT ; "the main one")]
    #[test_case(CHILD ; "another one")]
    fn a_call_that_ends_changes_the_agent_that_made_it(agent: &str) {
        let mut session = Session::new();
        session.says(ROOT, "first", &text("one"));
        session.says(CHILD, "of the child", &text("two"));
        let call = json!({ "type": "tool_use", "id": "call", "name": "bash", "input": {} });
        session.says(agent, "calls", &call);
        session.step();
        let outcome = json!({ "type": "tool_result", "tool_use_id": "call", "content": "done" });
        let message = json!({ "role": "user", "content": [outcome] });
        session.record(&json!({ "t": "msg", "id": "over", "agent": agent, "d": message }));
        assert_eq!(session.places(), [at(agent, 1, 1)]);
    }

    #[test]
    fn agents_write_beside_each_other() {
        let mut session = Session::new();
        session.says(ROOT, "first", &text("one"));
        session.says(CHILD, "second", &text("two"));
        session.step();
        session.writes(ROOT, "Hel");
        session.writes(CHILD, "no");
        let begun = [wrote(ROOT, false, "Hel"), wrote(CHILD, false, "no")];
        assert_eq!(session.written(), begun);
        session.writes(ROOT, "lo");
        assert_eq!(session.written(), [wrote(ROOT, false, "lo")]);
        session.says(CHILD, "of the child", &text("no"));
        assert_eq!(session.written(), [wrote(CHILD, true, "")]);
    }

    /// One call of the model makes many. All of this is random but for `STEPS`.
    #[derive(Clone, Debug)]
    enum Step {
        /// This many calls, made by the script or by the last one of that.
        Make(usize, bool),
        /// One of those that were made says how it ended, or only what it is about, or is made once more.
        End(Index, bool),
        Head(Index),
        MakeAgain(Index),
        /// The script is over, and another one begins.
        Next,
        /// The model says something beside it.
        Say,
        Fork,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (1..4usize, prop::bool::weighted(0.1)).prop_map(|(count, is_deep)| Step::Make(count, is_deep)),
            1 => Just(Step::Make(MADE_ROWS - 2, false)),
            6 => any::<(Index, bool)>().prop_map(|(at, has_failed)| Step::End(at, has_failed)),
            4 => any::<Index>().prop_map(Step::Head),
            1 => any::<Index>().prop_map(Step::MakeAgain),
            1 => Just(Step::Next),
            1 => Just(Step::Say),
            1 => Just(Step::Fork),
        ]
    }

    /// The items of the main agent, as a holder has them that does what it is told.
    #[derive(Default)]
    struct Holder {
        items: Vec<Item>,
        /// How many calls it was told that another one made.
        told: usize,
    }

    impl Holder {
        fn take(&mut self, shown: Shown) {
            match shown {
                Shown::Part(SessionPart::Items { total, at, items }) => {
                    for (item, at) in items.into_iter().zip(at as usize..) {
                        if let Item::Tool { made, .. } = &item {
                            self.told += made.len();
                        }
                        match self.items.get_mut(at) {
                            Some(known) => *known = item,
                            None => self.items.push(item),
                        }
                    }
                    self.items.truncate(total as usize);
                }
                Shown::Part(_) => {}
                Shown::Call(news) => {
                    self.told += news.made.len();
                    let known = &mut self.items[news.at as usize];
                    let Item::Tool { made, .. } = known else {
                        panic!("{known:?}");
                    };
                    let mut all = mem::take(made);
                    for call in news.made {
                        match all.iter_mut().find(|it| it.call == call.call) {
                            Some(known) => *known = call,
                            None => all.push(call),
                        }
                    }
                    all.drain(..news.dropped as usize);
                    *known = news.item;
                    if let Item::Tool { made, .. } = known {
                        *made = all;
                    }
                }
            }
        }
    }

    impl Session {
        fn tell(&mut self, holder: &mut Holder) {
            let Self {
                journal,
                calls,
                lives,
                conversations,
            } = self;
            for (agent, shown) in conversations.show(journal, calls, lives, &mut Looks::default()) {
                if agent == ROOT {
                    holder.take(shown);
                }
            }
        }

        fn has_script(&mut self, id: &str) {
            let input = json!({ "code": "" });
            let call =
                json!({ "type": "tool_use", "id": id, "name": "code_execution", "input": input });
            self.says(ROOT, &format!("of {id}"), &call);
        }

        fn makes(&mut self, id: &str, by: &str) {
            let opened = json!({ "op": "opened", "parent": by, "tool": "read", "summary": id });
            self.record(&json!({ "t": "call", "id": id, "d": opened }));
        }

        fn ends(&mut self, id: &str, has_failed: bool) {
            let ended = json!({ "op": "ended", "is_error": has_failed, "output": { "lines": 3 } });
            self.record(&json!({ "t": "call", "id": id, "d": ended }));
        }
    }

    /// All of an item, with each call that it made for itself.
    fn rows(item: &Item) -> Vec<String> {
        let mut item = item.clone();
        let made = match &mut item {
            Item::Tool { made, .. } => mem::take(made),
            _ => Vec::new(),
        };
        let made = made.iter().map(|made| format!("{made:?}"));
        [format!("{item:?}")].into_iter().chain(made).collect()
    }

    fn play(steps: &[Step]) {
        let (mut session, mut holder) = (Session::new(), Holder::default());
        let (mut script, mut count) = (0, 0);
        // By this script.
        let mut made = Vec::<String>::new();
        session.has_script("script-0");
        for step in steps {
            let name = |at: &Index| (!made.is_empty()).then(|| at.get(&made).clone());
            let current = format!("script-{script}");
            match step {
                Step::Make(more, is_deep) => {
                    let by = made.last().filter(|_| *is_deep).cloned();
                    let by = by.unwrap_or(current);
                    for _ in 0..*more {
                        count += 1;
                        made.push(format!("made-{count}"));
                        session.makes(&made[made.len() - 1], &by);
                    }
                }
                Step::End(at, has_failed) => {
                    if let Some(id) = name(at) {
                        session.ends(&id, *has_failed);
                    }
                }
                Step::Head(at) => {
                    if let Some(id) = name(at) {
                        let event = json!({ "type": "tool_start", "id": id, "parent": "x", "summary": "file" });
                        let event = from_str(&event.to_string()).unwrap();
                        session.calls.happened(&mut session.journal, ROOT, event);
                    }
                }
                Step::MakeAgain(at) => {
                    if let Some(id) = name(at) {
                        session.makes(&id, &current);
                    }
                }
                Step::Next => {
                    session.ends(&current, false);
                    script += 1;
                    made.clear();
                    session.has_script(&format!("script-{script}"));
                }
                Step::Say => session.says(ROOT, "said", &text("one")),
                Step::Fork => {
                    let target = format!("of {current}");
                    let fork =
                        json!({ "t": "fork", "agent": ROOT, "target": target, "note_id": "n" });
                    session.record(&fork);
                }
            }
            session.tell(&mut holder);
            let pieces = session.journal.pieces(ROOT, 0);
            let all = pieces.map(|piece| session.calls.item(&session.journal, piece));
            let all: Vec<Item> = all.collect();
            assert_eq!(holder.items.len(), all.len(), "after {step:?}");
            for (told, item) in holder.items.iter().zip(&all) {
                let (told, item) = (rows(told), rows(item));
                let other = told.iter().zip(&item).find(|(told, item)| told != item);
                assert_eq!(other, None, "after {step:?}");
                assert_eq!(told.len(), item.len(), "after {step:?}");
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 300, ..ProptestConfig::default() })]
        #[test]
        fn a_holder_that_hears_only_what_is_new_of_a_call_has_all_of_it(steps in vec(step(), 1..STEPS)) {
            play(&steps);
        }
    }

    /// Each told all calls of the script again, for a screen that had them.
    #[test]
    fn a_line_about_a_call_tells_nothing_of_the_others() {
        const CALLS: usize = 1_000;
        let (mut session, mut holder) = (Session::new(), Holder::default());
        session.has_script("script");
        for index in 0..CALLS {
            let id = format!("made-{index}");
            session.makes(&id, "script");
            session.tell(&mut holder);
            session.ends(&id, false);
            session.tell(&mut holder);
        }
        assert_eq!(holder.told, 2 * CALLS);
        let Some(Item::Tool {
            made, made_before, ..
        }) = holder.items.last()
        else {
            panic!("{:?}", holder.items);
        };
        assert_eq!(
            (made.len(), *made_before as usize),
            (MADE_ROWS, CALLS - MADE_ROWS)
        );
    }

    #[test]
    fn another_journal_begins_anew() {
        let mut session = Session::new();
        session.says(ROOT, "first", &text("one"));
        session.step();
        session.conversations.replaced();
        let parts = session.step();
        let [(_, cleared), (_, SessionPart::Items { items, .. })] = &parts[..] else {
            panic!("{parts:?}");
        };
        assert!(matches!(cleared, SessionPart::Items { total: 0, .. }));
        assert!(matches!(&items[..], [Item::Agent { text, .. }] if text == "one"));
    }
}
