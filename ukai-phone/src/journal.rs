//! The main agent's conversation, put together from the records of a thread's journal. The records
//! are read tolerantly: what is unknown is skipped.

use std::{
    collections::{HashMap, HashSet},
    mem,
};

use serde::Deserialize;
use serde_json::Value;

use crate::api::Item;

const SUMMARIZED: &str = "Everything above was summarized for the model.";
const ERROR_LEVEL: &str = "error";

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum Record {
    Group {
        records: Vec<Value>,
    },
    Msg {
        id: Option<String>,
        agent: Option<String>,
        d: Message,
    },
    Input {
        d: State,
        messages: Vec<(String, Message)>,
    },
    Compaction {
        agent: String,
        #[serde(default)]
        ids: Vec<String>,
    },
    Fork {
        agent: String,
        target: Option<String>,
        note_id: String,
    },
    Agent {
        d: Agent,
    },
    Post {
        d: Posted,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct State {
    agent: Option<String>,
}

#[derive(Deserialize)]
struct Agent {
    id: String,
    parent: Option<String>,
}

#[derive(Deserialize)]
struct Posted {
    agent: Option<String>,
    post: Post,
}

#[derive(Deserialize)]
struct Post {
    text: String,
    #[serde(default)]
    level: String,
}

#[derive(Deserialize)]
struct Message {
    role: String,
    #[serde(default)]
    content: Vec<Block>,
    display_text: Option<String>,
    #[serde(default)]
    kind: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Block {
    Text {
        text: String,
    },
    Thinking {
        thinking: String,
    },
    ToolUse {
        id: String,
        name: String,
        #[serde(default)]
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        #[serde(default)]
        content: String,
        #[serde(default)]
        is_error: bool,
    },
    Image {},
    #[serde(other)]
    Unknown,
}

/// What a conversation shows. A call is shown with what is known of it at the time.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Piece {
    Said(Item),
    Call(Call),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Call {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) input: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Outcome {
    pub(crate) content: String,
    pub(crate) is_error: bool,
}

/// Something that a later record can go back to.
struct Entry {
    before: Option<usize>,
    pieces: Vec<Piece>,
}

#[derive(Default)]
pub(crate) struct Journal {
    root: Option<String>,
    /// Agents that the main one started. What they say is not shown.
    others: HashSet<String>,
    entries: Vec<Entry>,
    known: HashMap<String, usize>,
    last: Option<usize>,
    /// What the entries up to the last one show.
    shown: Vec<Piece>,
    outcomes: HashMap<String, Outcome>,
}

/// What a record did to the conversation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Change {
    /// The first piece that is not as it was.
    pub(crate) from: Option<usize>,
    /// The agent said something, so what was streamed is in a record now.
    pub(crate) answered: bool,
}

impl Change {
    fn from(index: usize) -> Self {
        Self {
            from: Some(index),
            answered: false,
        }
    }

    pub(crate) fn and(self, other: Self) -> Self {
        Self {
            from: self.from.into_iter().chain(other.from).min(),
            answered: self.answered || other.answered,
        }
    }
}

impl Journal {
    pub(crate) fn root(&self) -> Option<&str> {
        self.root.as_deref()
    }

    pub(crate) fn shown(&self) -> &[Piece] {
        &self.shown
    }

    pub(crate) fn outcome(&self, call: &str) -> Option<&Outcome> {
        self.outcomes.get(call)
    }

    /// Where a call is. Whatever is looked up is usually near the end.
    pub(crate) fn place(&self, call: &str) -> Option<usize> {
        let is_it = |piece: &Piece| matches!(piece, Piece::Call(other) if other.id == call);
        self.shown.iter().rposition(is_it)
    }

    pub(crate) fn settle(&mut self, call: String, outcome: Outcome) -> Change {
        let from = self.place(&call);
        self.outcomes.insert(call, outcome);
        Change {
            from,
            answered: false,
        }
    }

    pub(crate) fn apply(&mut self, record: Value) -> Change {
        match serde_json::from_value(record) {
            Ok(record) => self.take(record),
            Err(error) => {
                tracing::debug!(%error, "a record does not decode");
                Change::default()
            }
        }
    }

    fn take(&mut self, record: Record) -> Change {
        match record {
            Record::Group { records } => records
                .into_iter()
                .map(|record| self.apply(record))
                .fold(Change::default(), Change::and),
            Record::Msg { id, agent, d } => {
                // Only in the journals of old makimas one of them is missing.
                let agent = agent.or_else(|| self.root.clone()).unwrap_or_default();
                let id = id.unwrap_or_else(|| self.made_up_id("message"));
                self.say(&agent, id, d)
            }
            Record::Input { d, messages } => {
                let Some(agent) = d.agent else {
                    return Change::default();
                };
                messages
                    .into_iter()
                    .map(|(id, message)| self.say(&agent, id, message))
                    .fold(Change::default(), Change::and)
            }
            Record::Compaction { agent, ids } => {
                if !self.is_shown(&agent) {
                    return Change::default();
                }
                let note = Piece::Said(Item::Note {
                    text: SUMMARIZED.to_owned(),
                    is_error: false,
                });
                let change = self.add(self.made_up_id("compaction"), vec![note]);
                // A fork may go back to what is left. It is not shown again.
                for id in ids {
                    self.add(id, Vec::new());
                }
                change
            }
            Record::Fork {
                agent,
                target,
                note_id,
            } => {
                if !self.is_shown(&agent) {
                    return Change::default();
                }
                let change = self.go_back(target.as_deref());
                self.add(note_id, Vec::new());
                change
            }
            Record::Agent { d } => self.meet(d),
            Record::Post { d } => {
                if d.agent.is_some_and(|agent| !self.is_shown(&agent)) {
                    return Change::default();
                }
                let note = Piece::Said(Item::Note {
                    is_error: d.post.level == ERROR_LEVEL,
                    text: d.post.text,
                });
                self.add(self.made_up_id("post"), vec![note])
            }
            Record::Unknown => Change::default(),
        }
    }

    fn made_up_id(&self, kind: &str) -> String {
        format!("{kind} {}", self.entries.len())
    }

    fn meet(&mut self, agent: Agent) -> Change {
        if agent.parent.is_some() {
            self.others.insert(agent.id);
            return Change::default();
        }
        // Old records name no agent, and mean the main one.
        if self.root.as_deref().is_some_and(str::is_empty) {
            self.root = Some(agent.id);
            return Change::default();
        }
        if self.root.as_ref() == Some(&agent.id) {
            return Change::default();
        }
        // Whoever spoke before was somebody else.
        *self = Self {
            root: Some(agent.id),
            others: mem::take(&mut self.others),
            ..Self::default()
        };
        Change::from(0)
    }

    /// The first one that says something is the main one, unless a record says otherwise.
    fn is_shown(&mut self, agent: &str) -> bool {
        if self.others.contains(agent) {
            return false;
        }
        self.root.get_or_insert_with(|| agent.to_owned()) == agent
    }

    fn add(&mut self, id: String, pieces: Vec<Piece>) -> Change {
        let from = (!pieces.is_empty()).then_some(self.shown.len());
        self.shown.extend(pieces.iter().cloned());
        self.entries.push(Entry {
            before: self.last,
            pieces,
        });
        self.last = Some(self.entries.len() - 1);
        self.known.insert(id, self.entries.len() - 1);
        Change {
            from,
            answered: false,
        }
    }

    fn go_back(&mut self, target: Option<&str>) -> Change {
        self.last = target.and_then(|target| self.known.get(target).copied());
        let mut chain = Vec::new();
        let mut at = self.last;
        while let Some(index) = at {
            chain.push(index);
            at = self.entries[index].before;
        }
        let pieces = chain.iter().rev();
        let pieces = pieces.flat_map(|index| self.entries[*index].pieces.iter().cloned());
        let before = mem::replace(&mut self.shown, pieces.collect());
        let same = before.iter().zip(&self.shown);
        let same = same.take_while(|(old, new)| old == new).count();
        Change {
            from: (same < before.len() || same < self.shown.len()).then_some(same),
            answered: true,
        }
    }

    fn say(&mut self, agent: &str, id: String, message: Message) -> Change {
        if !self.is_shown(agent) {
            return Change::default();
        }
        let is_answer = message.role == "assistant";
        let (pieces, outcomes) = if is_answer {
            (answered(message.content), Vec::new())
        } else {
            asked(message)
        };
        let settled = outcomes
            .into_iter()
            .map(|(call, outcome)| self.settle(call, outcome))
            .fold(Change::default(), Change::and);
        let added = self.add(id, pieces);
        Change {
            answered: is_answer,
            ..settled.and(added)
        }
    }
}

fn answered(content: Vec<Block>) -> Vec<Piece> {
    let said = |text: String, item: fn(String) -> Item| {
        (!text.trim().is_empty()).then(|| Piece::Said(item(text)))
    };
    let pieces = content.into_iter().filter_map(|block| match block {
        Block::Text { text } => said(text, |text| Item::Agent { text }),
        Block::Thinking { thinking } => said(thinking, |text| Item::Thinking { text }),
        Block::ToolUse { id, name, input } => Some(Piece::Call(Call { id, name, input })),
        Block::ToolResult { .. } | Block::Image {} | Block::Unknown => None,
    });
    pieces.collect()
}

/// What the user said, and what came of calls, which are messages of the user too.
fn asked(message: Message) -> (Vec<Piece>, Vec<(String, Outcome)>) {
    let mut outcomes = Vec::new();
    let mut images = 0;
    let mut said = None;
    for block in message.content {
        match block {
            Block::Text { text } if said.is_none() && !text.trim().is_empty() => said = Some(text),
            Block::Image {} => images += 1,
            Block::ToolResult {
                tool_use_id,
                content,
                is_error,
            } => outcomes.push((tool_use_id, Outcome { content, is_error })),
            _ => {}
        }
    }
    let is_hidden = message.kind == "observation" || message.display_text.as_deref() == Some("");
    let text = message.display_text.or(said).unwrap_or_default();
    let pieces = if is_hidden || (text.is_empty() && images == 0) {
        Vec::new()
    } else {
        vec![Piece::Said(Item::User { text, images })]
    };
    (pieces, outcomes)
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
    pub(crate) fn started(&mut self, after: Option<u64>) {
        self.saved = after;
        self.next = after.map(|after| after + 1);
        self.is_starting_over = after.is_none();
    }

    pub(crate) fn received(&mut self, ord: Option<u64>, is_live: bool) {
        if is_live {
            self.next = self.next.map(|next| next + 1);
        } else {
            self.saved = ord;
            self.next = ord.map(|ord| ord + 1);
        }
    }

    pub(crate) fn caught_up(&mut self, log_version: Option<u32>, next: Option<u64>) {
        self.log_version = log_version;
        self.next = next;
        self.is_starting_over = false;
    }

    pub(crate) fn saved(&mut self, ord: u64) {
        self.saved = Some(ord);
    }

    pub(crate) fn after(&self) -> Option<u64> {
        let saved = self.saved.filter(|_| !self.is_starting_over)?;
        (self.next == Some(saved + 1)).then_some(saved)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    const ROOT: &str = "root";

    fn message(id: &str, role: &str, content: Value) -> Value {
        json!({ "t": "msg", "id": id, "agent": ROOT, "d": { "role": role, "content": content } })
    }

    fn text(id: &str, role: &str, text: &str) -> Value {
        message(id, role, json!([{ "type": "text", "text": text }]))
    }

    fn journal(records: impl IntoIterator<Item = Value>) -> Journal {
        let mut journal = Journal::default();
        for record in records {
            journal.apply(record);
        }
        journal
    }

    /// One word for each piece.
    fn words(journal: &Journal) -> Vec<String> {
        let word = |piece: &Piece| match piece {
            Piece::Said(Item::User { text, .. }) => format!("user:{text}"),
            Piece::Said(Item::Agent { text }) => format!("agent:{text}"),
            Piece::Said(Item::Thinking { text }) => format!("thinking:{text}"),
            Piece::Said(Item::Note { is_error, .. }) => format!("note:{is_error}"),
            Piece::Said(Item::Tool { .. }) => unreachable!("calls are pieces of their own"),
            Piece::Call(call) => format!("call:{}", call.id),
        };
        journal.shown().iter().map(word).collect()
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
        let change = journal.apply(message("2", "assistant", calls));
        assert_eq!((change.from, change.answered), (Some(1), true));
        assert_eq!(journal.outcome("c1"), None);
        // The call is not as it was, and the message with its result shows nothing itself.
        let change = journal.apply(message("3", "user", result));
        assert_eq!((change.from, change.answered), (Some(2), false));
        assert!(journal.outcome("c1").unwrap().is_error);
        journal.apply(text("4", "assistant", "done"));
        assert_eq!(
            words(&journal),
            ["user:hello", "thinking:hm", "call:c1", "agent:done"]
        );
    }

    #[test_case(json!({ "t": "hologram" }) ; "a_new_record")]
    #[test_case(json!({ "t": "msg", "d": 7 }) ; "a_record_of_another_shape")]
    #[test_case(json!({ "t": "group", "records": [{ "t": "hologram" }, 7] }) ; "in_a_group")]
    #[test_case(json!({ "t": "title", "title": "x", "more": 1 }) ; "nothing_to_show")]
    fn what_is_unknown_is_skipped(record: Value) {
        let mut journal = journal([text("1", "user", "hello")]);
        assert_eq!(journal.apply(record), Change::default());
        assert_eq!(words(&journal), ["user:hello"]);
    }

    #[test]
    fn a_group_counts_as_all_of_its_records() {
        let group = json!({ "t": "group", "records": [
            text("2", "assistant", "one"), { "t": "hologram" }, text("3", "user", "two"),
        ] });
        let mut journal = journal([text("1", "user", "hello")]);
        let change = journal.apply(group);
        assert_eq!((change.from, change.answered), (Some(1), true));
        assert_eq!(words(&journal), ["user:hello", "agent:one", "user:two"]);
    }

    #[test_case(Some("2"), &["user:a", "agent:b", "user:e"], Some(2) ; "in_the_middle")]
    #[test_case(None, &["user:e"], Some(0) ; "to_the_beginning")]
    #[test_case(Some("4"), &["user:a", "agent:b", "user:c", "agent:d", "user:e"], None ; "to_the_end")]
    fn a_fork_goes_back(target: Option<&str>, expected: &[&str], from: Option<usize>) {
        let mut journal = journal([
            text("1", "user", "a"),
            text("2", "assistant", "b"),
            text("3", "user", "c"),
            text("4", "assistant", "d"),
        ]);
        let fork =
            json!({ "t": "fork", "agent": ROOT, "target": target, "note_id": "n", "note": "" });
        assert_eq!(journal.apply(fork).from, from);
        journal.apply(text("5", "user", "e"));
        assert_eq!(words(&journal), expected);
    }

    #[test]
    fn what_was_summarized_stays_readable_and_can_be_gone_back_to() {
        let compaction = json!({ "t": "compaction", "agent": ROOT, "ids": ["s"],
            "messages": [{ "role": "user", "content": [{ "type": "text", "text": "summary" }] }] });
        let mut journal = journal([text("1", "user", "a"), compaction, text("2", "user", "b")]);
        assert_eq!(words(&journal), ["user:a", "note:false", "user:b"]);
        let fork = json!({ "t": "fork", "agent": ROOT, "target": "s", "note_id": "n", "note": "" });
        assert_eq!(journal.apply(fork).from, Some(2));
        assert_eq!(words(&journal), ["user:a", "note:false"]);
    }

    #[test]
    fn only_the_main_agent_is_shown() {
        let of = |agent: &str, text: &str| {
            json!({ "t": "msg", "id": text, "agent": agent,
                "d": { "role": "assistant", "content": [{ "type": "text", "text": text }] } })
        };
        let child = json!({ "t": "agent", "d": { "id": "child", "parent": ROOT } });
        let mut journal = journal([
            json!({ "t": "agent", "d": { "id": ROOT, "parent": null } }),
            child,
            of(ROOT, "mine"),
        ]);
        assert_eq!(journal.apply(of("child", "its")), Change::default());
        assert_eq!(words(&journal), ["agent:mine"]);
        assert_eq!(journal.root(), Some(ROOT));
    }

    #[test_case(json!({ "display_text": "short" }), &["user:short"] ; "another_text_is_shown")]
    #[test_case(json!({ "display_text": "" }), &[] ; "nothing_is_shown")]
    #[test_case(json!({ "kind": "observation" }), &[] ; "nobody_said_it")]
    fn a_message_says_how_it_is_shown(more: Value, expected: &[&str]) {
        let mut record = text("1", "user", "long");
        let fields = more.as_object().unwrap().clone();
        record["d"].as_object_mut().unwrap().extend(fields);
        assert_eq!(words(&journal([record])), expected);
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
        cursor.saved(1);
        assert_eq!(cursor.after(), Some(1));
        cursor.started(Some(1));
        assert_eq!(cursor.after(), Some(1));
    }
}
