//! Random journals: they read the same as in `page_journal.ts`, which the page had before it ran the
//! core, and a screen that is told of them in steps has all of them in the end.
//!
//! That one differs on purpose in what the generator leaves out: messages without an agent before
//! the main one is known, a second agent without a parent, pictures that a call showed the model, and
//! records that cannot be read.

use std::{
    collections::BTreeSet,
    fs,
    io::Write as _,
    process::{Command, Stdio},
};

use makima_json::from_str;
use makima_storage::sessions::SessionRecord;
use proptest::{
    collection::vec,
    prelude::*,
    sample::{Index, select},
    strategy::ValueTree as _,
    test_runner::TestRunner,
};
use serde_json::{Map, Value, json};

use super::{
    calls::Calls,
    items::{Items, tests::Screen},
    journal::{Journal, Piece},
    looks::Looks,
    transcript::Transcript,
};
use crate::{
    out::Out,
    wire::{Maybe, Record},
};

const JOURNALS: usize = 3_000;
const MOST_STEPS: usize = 40;
const MOST_CALLS: u8 = 6;
const SYSTEM_NOTE: &str = "system_note";
/// The first one is the main one.
const AGENTS: [&str; 3] = ["root", "child", "other"];
const TEXTS: [&str; 6] = ["", " \n", "one", "é 😀", "two\nlines", "\u{a0}"];
const LEVELS: [&str; 3] = ["info", "warn", "error"];
const UNKNOWN: &str = "from_the_future";
const NODE: &str = "node";
const SCENARIOS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../ukai-core/scenarios");
/// How many kinds of records the core reads.
const KINDS: usize = 15;
const ID: &str = "CiM7WjYTqWDzhkpJRaNin";
const SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/journal/journals.ts");
const NEEDS_NODE: &str = "this test reads journals with TypeScript, and needs node 22.18 or newer";

#[derive(Clone, Debug)]
enum Block {
    Text(&'static str),
    Thinking(&'static str),
    Call(u8),
    Outcome(u8, &'static str, Option<bool>),
    Picture,
    Unknown,
}

#[derive(Clone, Debug)]
struct Said {
    is_answer: bool,
    content: Vec<Block>,
    display_text: Option<&'static str>,
    kind: Option<&'static str>,
}

#[derive(Clone, Debug)]
enum Step {
    Say {
        agent: Option<usize>,
        has_id: bool,
        said: Said,
    },
    Input(Option<usize>, Vec<Said>),
    Compact {
        agent: usize,
        kept: Vec<Said>,
        has_ids: bool,
    },
    /// To one of the ids so far, whoever has it.
    Fork(usize, Option<Index>),
    Post(Option<usize>, &'static str, &'static str),
    Meet(usize, Option<&'static str>),
    Out(u8),
    Title(&'static str),
    /// So many tokens of the first model.
    Spend(u32),
    /// A change of the setup, with its generation.
    Configure(usize, u64),
    /// A turn of this number is let in, or begins if nothing is left of its input.
    Admit(usize, u8, u64),
    Begin(usize, u8, bool),
    Unknown,
    Group(Vec<Step>),
}

fn text() -> impl Strategy<Value = &'static str> {
    select(&TEXTS[..])
}

fn agent() -> impl Strategy<Value = usize> {
    prop_oneof![3 => Just(0), 1 => 1..AGENTS.len()]
}

fn block() -> impl Strategy<Value = Block> {
    prop_oneof![
        4 => text().prop_map(Block::Text),
        1 => text().prop_map(Block::Thinking),
        2 => (0..MOST_CALLS).prop_map(Block::Call),
        2 => (0..MOST_CALLS, text(), any::<Option<bool>>())
            .prop_map(|(call, content, is_error)| Block::Outcome(call, content, is_error)),
        1 => Just(Block::Picture),
        1 => Just(Block::Unknown),
    ]
}

fn said() -> impl Strategy<Value = Said> {
    let kind = select(vec![
        None,
        None,
        Some("turn"),
        Some("observation"),
        Some(SYSTEM_NOTE),
    ]);
    let display_text = prop_oneof![3 => Just(None), 1 => text().prop_map(Some)];
    let said = (any::<bool>(), vec(block(), 0..4), display_text, kind);
    said.prop_map(|(is_answer, content, display_text, kind)| Said {
        is_answer,
        content,
        display_text,
        kind,
    })
}

fn step() -> impl Strategy<Value = Step> {
    let maybe_agent = || prop_oneof![4 => agent().prop_map(Some), 1 => Just(None)];
    let say = (maybe_agent(), prop::bool::weighted(0.9), said());
    let single = prop_oneof![
        8 => say.prop_map(|(agent, has_id, said)| Step::Say { agent, has_id, said }),
        2 => (maybe_agent(), vec(said(), 0..3)).prop_map(|(agent, said)| Step::Input(agent, said)),
        1 => (agent(), vec(said(), 0..3), any::<bool>())
            .prop_map(|(agent, kept, has_ids)| Step::Compact { agent, kept, has_ids }),
        2 => (agent(), any::<Option<Index>>()).prop_map(|(agent, to)| Step::Fork(agent, to)),
        1 => (maybe_agent(), text(), select(&LEVELS[..]))
            .prop_map(|(agent, text, level)| Step::Post(agent, text, level)),
        1 => (0..AGENTS.len(), prop::option::of(select(vec!["a look", "a walk"])))
            .prop_map(|(agent, label)| Step::Meet(agent, label)),
        1 => (0..MOST_CALLS).prop_map(Step::Out),
        1 => text().prop_map(Step::Title),
        1 => (1..99_u32).prop_map(Step::Spend),
        2 => (agent(), 0..9_u64).prop_map(|(agent, since)| Step::Configure(agent, since)),
        2 => (agent(), 0..3_u8, 0..9_u64).prop_map(|(agent, turn, since)| Step::Admit(agent, turn, since)),
        2 => (agent(), 0..3_u8, any::<bool>()).prop_map(|(agent, turn, is_left)| Step::Begin(agent, turn, is_left)),
        1 => Just(Step::Unknown),
    ];
    single.prop_recursive(2, 8, 4, |step| vec(step, 0..4).prop_map(Step::Group))
}

fn call_id(call: u8) -> String {
    format!("call_{call}")
}

/// Turns steps into records.
struct Writer {
    /// A record names the main agent before anybody speaks.
    is_root_named: bool,
    ids: Vec<String>,
}

impl Writer {
    fn id(&mut self) -> String {
        let id = format!("id {}", self.ids.len());
        self.ids.push(id.clone());
        id
    }

    fn message(said: &Said) -> Value {
        let block = |block: &Block| match block {
            Block::Text(text) => json!({ "type": "text", "text": text }),
            Block::Thinking(text) => json!({ "type": "thinking", "thinking": text }),
            Block::Call(call) => {
                let input = json!({ "command": call });
                json!({ "type": "tool_use", "id": call_id(*call), "name": "bash", "input": input })
            }
            Block::Outcome(call, content, is_error) => {
                let mut result = json!({ "type": "tool_result", "tool_use_id": call_id(*call), "content": content });
                put(&mut result, "is_error", is_error.map(Value::from));
                result
            }
            Block::Picture => {
                let source = json!({ "type": "base64", "media_type": "image/png", "data": "aW1n" });
                json!({ "type": "image", "source": source })
            }
            Block::Unknown => json!({ "type": UNKNOWN }),
        };
        let role = if said.is_answer { "assistant" } else { "user" };
        let is_outcome = |it: &Block| matches!(it, Block::Outcome(..));
        let has_outcome = said.content.iter().any(is_outcome);
        let is_of_a_call = |it: &&Block| has_outcome && matches!(it, Block::Picture);
        let content = said.content.iter().filter(|it| !is_of_a_call(it));
        let content: Vec<Value> = content.map(block).collect();
        let mut message = json!({ "role": role, "content": content });
        put(
            &mut message,
            "display_text",
            said.display_text.map(Value::from),
        );
        put(&mut message, "kind", said.kind.map(Value::from));
        if said.kind == Some(SYSTEM_NOTE) {
            message["observation_source"] =
                json!({ "kind": "frame", "prefix": "p", "values": { "date": "d" } });
        }
        message
    }

    /// Whoever is not named is the main agent, once there is one.
    fn named(&self, agent: Option<usize>) -> Option<&'static str> {
        let agent = agent.or((!self.is_root_named).then_some(0));
        agent.map(|agent| AGENTS[agent])
    }

    fn record(&mut self, step: &Step) -> Value {
        match step {
            Step::Say {
                agent,
                has_id,
                said,
            } => {
                let mut record = json!({ "t": "msg", "d": Self::message(said) });
                put(&mut record, "agent", self.named(*agent).map(Value::from));
                let id = has_id.then(|| self.id());
                put(&mut record, "id", id.map(Value::from));
                record
            }
            Step::Input(agent, said) => {
                let messages = said
                    .iter()
                    .map(|said| json!([self.id(), Self::message(said)]));
                let messages: Vec<Value> = messages.collect();
                let agent = agent.map(|agent| AGENTS[agent]);
                let state = json!({ "agent": agent, "change": { "kind": UNKNOWN } });
                json!({ "t": "input", "d": state, "messages": messages })
            }
            Step::Compact {
                agent,
                kept,
                has_ids,
            } => {
                let messages: Vec<Value> = kept.iter().map(Self::message).collect();
                let mut record =
                    json!({ "t": "compaction", "agent": AGENTS[*agent], "messages": messages });
                let ids = has_ids.then(|| kept.iter().map(|_| self.id()).collect::<Vec<_>>());
                put(&mut record, "ids", ids.map(Value::from));
                record
            }
            Step::Fork(agent, target) => {
                let is_there = target.filter(|_| !self.ids.is_empty());
                let target = is_there.map(|target| target.get(&self.ids).clone());
                let note = self.id();
                json!({ "t": "fork", "agent": AGENTS[*agent], "target": target, "note_id": note, "note": "" })
            }
            Step::Post(agent, text, level) => {
                let mut posted = json!({ "post": { "text": text, "level": level } });
                put(&mut posted, "agent", self.named(*agent).map(Value::from));
                json!({ "t": "post", "d": posted })
            }
            Step::Meet(agent, label) if self.is_root_named => {
                let parent = (*agent > 0).then_some(AGENTS[0]);
                let agent = json!({ "id": AGENTS[*agent], "parent": parent, "label": label });
                json!({ "t": "agent", "seq": 0, "d": agent })
            }
            Step::Out(call) => json!({ "t": "out", "id": call_id(*call), "d": { "Plain": {} } }),
            Step::Title(title) => json!({ "t": "title", "title": title }),
            Step::Spend(tokens) => {
                let model = |id: &str, input: u32| {
                    json!({ "provider": "mock", "id": id, "input": input, "output": 1, "cache_creation": 0,
                        "cache_read": 0, "cost": 0.25 })
                };
                let total = json!({ "input_tokens": tokens, "output_tokens": 2 });
                let models = [model("small", *tokens), model("large", tokens + 1)];
                json!({ "t": "usage", "token_usage": total, "usage_by_model": models })
            }
            Step::Configure(agent, since) => {
                let model = json!({ "provider": "mock", "id": "slow" });
                let change = json!({ "kind": "config", "model": model, "thinking": null, "fast": false,
                    "mode": { "id": "build" } });
                state(*agent, *since, change)
            }
            Step::Admit(agent, turn, since) => {
                let change = json!({ "kind": "admitted", "turn": turn.to_string() });
                state(*agent, *since, change)
            }
            Step::Begin(agent, turn, is_left) => {
                let input = is_left.then(|| json!({}));
                let change =
                    json!({ "kind": "turn_input", "turn": turn.to_string(), "input": input });
                state(*agent, 0, change)
            }
            Step::Unknown | Step::Meet(..) => json!({ "t": UNKNOWN }),
            Step::Group(steps) => {
                let records: Vec<Value> = steps.iter().map(|step| self.record(step)).collect();
                json!({ "t": "group", "records": records })
            }
        }
    }
}

fn state(agent: usize, generation: u64, change: Value) -> Value {
    json!({ "t": "state", "d": { "agent": AGENTS[agent], "generation": generation, "change": change } })
}

fn put(object: &mut Value, key: &str, value: Option<Value>) {
    if let Some(value) = value {
        object[key] = value;
    }
}

/// The same ones each time.
fn journals() -> Vec<Vec<Value>> {
    let mut runner = TestRunner::deterministic();
    let steps = (prop::bool::weighted(0.8), vec(step(), 0..MOST_STEPS));
    let journals = (0..JOURNALS).map(|_| {
        let (is_root_named, mut steps) = steps.new_tree(&mut runner).unwrap().current();
        if is_root_named {
            steps.insert(0, Step::Meet(0, None));
        }
        let mut writer = Writer {
            is_root_named,
            ids: Vec::new(),
        };
        steps.iter().map(|step| writer.record(step)).collect()
    });
    journals.collect()
}

fn shown(piece: &Piece) -> Value {
    match piece {
        Piece::User { text, pictures } => {
            let pictures = pictures.iter().map(|it| json!([it.media_type, it.data]));
            json!(["user", text, pictures.collect::<Vec<_>>()])
        }
        Piece::Answer {
            text, is_thinking, ..
        } => {
            let kind = if *is_thinking { "thinking" } else { "agent" };
            json!([kind, text])
        }
        Piece::Note { text, .. } => json!(["note", text]),
        Piece::SystemNote(text) => json!(["system_note", text]),
        Piece::Call(call) => json!(["tool", call.id, call.name, call.input]),
        Piece::Milestone(_) | Piece::Compaction(_) => {
            unreachable!("only on a screen that has them")
        }
    }
}

fn read(records: &[Value]) -> Value {
    let mut journal = Journal::default();
    let mut transcript = Transcript::default();
    for record in records {
        journal.read(&mut Out::default(), &record.to_string());
        transcript.read(&mut Out::default(), &record.to_string());
    }
    let mut usage: Value = serde_json::from_str(&transcript.usage()).unwrap();
    // `page_journal.ts` leaves it out if there is none.
    usage["total"]
        .as_object_mut()
        .unwrap()
        .retain(|_, value| !value.is_null());
    let messages = |last| serde_json::from_str::<Value>(&transcript.messages(last)).unwrap();
    let agents = journal.agents().into_iter().map(|agent| {
        let items: Vec<Value> = journal.pieces(&agent.id, 0).map(shown).collect();
        json!({ "agent": agent.id, "name": agent.name, "items": items })
    });
    let results = (0..MOST_CALLS).map(call_id).filter_map(|call| {
        let outcome = journal.outcome(&call)?;
        let result = json!([outcome.content, outcome.is_error]);
        Some((call, result))
    });
    json!({
        "root": journal.root(),
        "title": journal.title().unwrap_or_default(),
        "agents": agents.collect::<Vec<_>>(),
        "messages": messages(None),
        "newest": messages(Some(2)),
        "usage": usage,
        "results": results.collect::<Map<_, _>>(),
    })
}

#[cfg_attr(not(feature = "comparisons"), ignore = "it needs node")]
#[test]
fn random_journals_read_as_in_typescript() {
    let journals = journals();
    let node = Command::new(NODE)
        .arg(SCRIPT)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn();
    let mut node = node.expect(NEEDS_NODE);
    let text = json!(journals).to_string();
    // It is closed at the end of this line, and node goes on.
    node.stdin
        .take()
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
    let output = node.wait_with_output().unwrap();
    assert!(output.status.success(), "{NEEDS_NODE}");
    let expected: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(expected.len(), journals.len());
    for (records, mut expected) in journals.iter().zip(expected) {
        // Which setup wrote it, it only knew by the generation that let the turn in.
        let agents = expected["agents"].as_array_mut().unwrap().iter_mut();
        for item in agents.flat_map(|agent| agent["items"].as_array_mut().unwrap()) {
            if ["agent", "thinking"].map(Value::from).contains(&item[0]) {
                item.as_array_mut().unwrap().truncate(2);
            }
        }
        assert_eq!(read(records), expected, "{}", json!(records));
    }
}

#[test]
fn a_screen_that_is_told_in_steps_has_everything() {
    for (number, records) in journals().iter().enumerate() {
        let (mut journal, mut calls) = (Journal::default(), Calls::new(false, false));
        let (mut items, mut screen) = (Items::default(), Screen::default());
        let mut step = |items: &mut Items, journal: &Journal, calls: &mut Calls| {
            let mut parts = Vec::new();
            items.show(journal, calls, &mut Looks::default(), &mut parts);
            let came = screen.draw(parts);
            (came, screen.0.clone())
        };
        for (at, record) in records.iter().enumerate() {
            let change = journal.read(&mut Out::default(), &record.to_string());
            calls.recorded(&change);
            items.recorded(&journal, &change);
            match (at + number) % 7 {
                0 => items.turn_to(Some(AGENTS[1].to_owned())),
                3 => items.turn_to(None),
                1 | 4 => {}
                _ => drop(step(&mut items, &journal, &mut calls)),
            }
        }
        let agent = items.agent(&journal).to_owned();
        let all = journal.pieces(&agent, 0);
        let expected: Vec<_> = all.map(|piece| Some(calls.item(&journal, piece))).collect();
        let (_, on_screen) = step(&mut items, &journal, &mut calls);
        assert_eq!(on_screen, expected, "{}", json!(records));
        assert_eq!(step(&mut items, &journal, &mut calls).0, 0);
    }
}

/// All records in what was recorded, also those in groups.
fn recorded(value: &Value, found: &mut Vec<Value>) {
    match value {
        Value::Object(fields) => {
            found.extend(fields.get("record").cloned());
            found.extend(
                fields
                    .get("records")
                    .into_iter()
                    .flat_map(|it| it.as_array().cloned())
                    .flatten(),
            );
            fields.values().for_each(|value| recorded(value, found));
        }
        Value::Array(items) => items.iter().for_each(|item| recorded(item, found)),
        _ => {}
    }
}

/// The type that writes journals has every field that the core reads.
#[cfg_attr(not(feature = "comparisons"), ignore = "it needs recordings")]
#[test]
fn records_are_read_as_written() {
    type Written = SessionRecord<Value, Value, Value>;
    // The only kind that no recording has.
    let state = json!({ "seq": 0, "agent": ID, "generation": 0, "change": { "kind": "input_hold", "held": true } });
    let messages = json!([[ID, { "role": "user", "content": [] }]]);
    let mut found = vec![json!({ "t": "input", "d": state, "messages": messages })];
    for entry in fs::read_dir(SCENARIOS).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let text = fs::read_to_string(path).unwrap();
            recorded(&serde_json::from_str(&text).unwrap(), &mut found);
        }
    }
    let mut kinds = BTreeSet::new();
    for record in &found {
        // The type makes up ids that old messages lack, and leaves out the usual level.
        let is_old = record["t"] == "msg" && record["agent"].is_null();
        if is_old || record["d"]["post"]["level"] == LEVELS[0] {
            continue;
        }
        let Ok(written) = serde_json::from_value::<Written>(record.clone()) else {
            continue;
        };
        let written = serde_json::to_string(&written).unwrap();
        let read: Maybe<Record> = from_str(&written).unwrap();
        assert_eq!(read, from_str(&record.to_string()).unwrap(), "{written}");
        let is_known = !matches!(read, Maybe(None | Some(Record::Unknown)));
        kinds.extend(is_known.then(|| record["t"].to_string()));
    }
    assert_eq!(kinds.len(), KINDS, "{kinds:?}");
}
