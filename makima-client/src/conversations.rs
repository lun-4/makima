//! The conversations of all agents at once, for a holder that draws each of them whether or not the
//! user looks at it. Nothing comes in steps, and nothing is left for later.

use std::collections::BTreeMap;

use crate::{
    calls::Calls,
    connection::Call,
    items::{self, Items},
    journal::{Change, Journal},
    live::{Lives, Told},
    view::SessionPart,
    writers::Writer,
};

struct Conversation {
    items: Items,
    live: Told,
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
    ) -> Vec<(String, SessionPart)> {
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
            it.items.show_all(journal, calls, &changed, &mut parts);
            let writer = it.items.live_writer(journal);
            lives.tell(&id, writer, &mut it.live, &mut parts);
            all.extend(parts.into_iter().map(|part| (id.clone(), part)));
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
    use makima_json::from_str;
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::{out::Out, session::Word, view::Item, wire::Happened};

    const ROOT: &str = "root";
    const CHILD: &str = "child";
    /// More than a page gets in one step.
    const MANY: usize = 250;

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
            self.lives.happened(&mut Out::default(), agent, &happened);
        }

        fn step(&mut self) -> Vec<(String, SessionPart)> {
            let Self {
                journal,
                calls,
                lives,
                conversations,
            } = self;
            conversations.show(journal, calls, lives)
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
