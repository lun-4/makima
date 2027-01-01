//! What plugins read of any session: the messages as the model gets them, and what all of it cost. It
//! is put together from the records that the daemon reads out, since the [`Journal`] of a session on
//! screen keeps only what is shown.
//!
//! [`Journal`]: super::journal::Journal

use std::{collections::BTreeMap, iter};

use makima_json::from_str;
use serde::Serialize;

use crate::{
    out::{Out, json},
    values::Raw,
    wire::{Maybe, ModelSpent, Record, TokensUsed, cost_of},
};

const UNREADABLE: &str = "a record does not decode";
const USER: &str = "user";
const OBSERVATION: &str = "observation";
const TEXT: &str = "text";

#[derive(Clone)]
struct Moment {
    before: Option<usize>,
    message: Raw,
}

pub(crate) fn unreadable(out: &mut Out) -> bool {
    out.log(UNREADABLE.to_owned());
    false
}

/// Of one agent.
#[derive(Clone, Default)]
struct Messages {
    moments: Vec<Moment>,
    known: BTreeMap<String, usize>,
    last: Option<usize>,
}

impl Messages {
    fn add(&mut self, id: Option<String>, message: Raw) {
        let before = self.last.replace(self.moments.len());
        self.known.extend(id.map(|id| (id, self.moments.len())));
        self.moments.push(Moment { before, message });
    }

    fn go_back(&mut self, target: Option<&str>) {
        self.last = target.and_then(|target| self.known.get(target).copied());
    }

    /// The model forgets everything before.
    fn begin_anew(&mut self) {
        self.last = None;
    }

    fn newest(&self, most: usize) -> Vec<&Raw> {
        let mut found = Vec::new();
        let mut at = self.last;
        while let Some(moment) = at
            .map(|at| &self.moments[at])
            .filter(|_| found.len() < most)
        {
            found.push(&moment.message);
            at = moment.before;
        }
        found.reverse();
        found
    }
}

#[derive(Clone, Default)]
pub struct Transcript {
    root: Option<String>,
    is_root_sure: bool,
    title: Option<String>,
    agents: BTreeMap<String, Messages>,
    total: TokensUsed,
    models: Vec<ModelSpent>,
}

/// What a rewind tells the model, in the shape of a message.
#[derive(Serialize)]
struct Note<'a> {
    role: &'a str,
    content: [NoteText<'a>; 1],
    kind: &'a str,
}

#[derive(Serialize)]
struct NoteText<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    text: &'a str,
}

#[derive(Serialize)]
struct Usage {
    total: Spent,
    models: Vec<ModelUsage>,
}

#[derive(Serialize)]
struct Spent {
    input: u64,
    output: u64,
    cache_creation: u64,
    cache_read: u64,
    cost: Option<f64>,
}

#[derive(Serialize)]
struct ModelUsage {
    provider: String,
    id: String,
    #[serde(flatten)]
    spent: Spent,
}

impl Spent {
    fn tokens(&self) -> u64 {
        self.input + self.output + self.cache_creation + self.cache_read
    }
}

impl Transcript {
    /// A record as the daemon reads it out, in their order. Tells whether it could be read.
    pub fn read(&mut self, out: &mut Out, record: &str) -> bool {
        match from_str(record) {
            Ok(Maybe(Some(record))) => self.take(out, &record),
            _ => unreadable(out),
        }
    }

    /// Absent until the session has one of its own.
    pub fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    /// The newest `last` messages of the main agent, or all, the oldest first. In JSON.
    pub fn messages(&self, last: Option<u64>) -> String {
        let most = last.map_or(usize::MAX, |last| {
            usize::try_from(last).unwrap_or(usize::MAX)
        });
        let messages = self.root.as_ref().and_then(|root| self.agents.get(root));
        json(&messages.map_or_else(Vec::new, |messages| messages.newest(most)))
    }

    /// All that the model of an agent gets, the oldest first.
    #[must_use]
    pub fn of_agent(&self, agent: &str) -> Vec<&Raw> {
        let messages = self.agents.get(agent);
        messages.map_or_else(Vec::new, |messages| messages.newest(usize::MAX))
    }

    #[must_use]
    pub fn has_messages(&self) -> bool {
        self.agents.values().any(|messages| messages.last.is_some())
    }

    /// The main agent, or whoever spoke first until a record names it.
    #[must_use]
    pub fn root(&self) -> Option<&str> {
        self.root.as_deref()
    }

    /// Of all agents, if the prices are known.
    #[must_use]
    pub fn cost(&self) -> Option<f64> {
        cost_of(&self.models)
    }

    /// Of all agents, in JSON, in the shape of `usage` in `makima.session.read`.
    pub fn usage(&self) -> String {
        let models = self.models.iter().map(|spent| ModelUsage {
            provider: spent.provider.clone(),
            id: spent.id.clone(),
            spent: Spent {
                input: spent.input,
                output: spent.output,
                cache_creation: spent.cache_creation,
                cache_read: spent.cache_read,
                cost: spent.cost(),
            },
        });
        let mut models: Vec<ModelUsage> = models.collect();
        models.sort_by(|one, other| {
            let most_first = other.spent.tokens().cmp(&one.spent.tokens());
            let by_name = || (&one.provider, &one.id).cmp(&(&other.provider, &other.id));
            most_first.then_with(by_name)
        });
        let cost = cost_of(&self.models);
        let TokensUsed {
            input,
            output,
            cache_creation,
            cache_read,
        } = self.total;
        let total = Spent {
            input,
            output,
            cache_creation,
            cache_read,
            cost,
        };
        json(&Usage { total, models })
    }

    /// Tells whether it could be read.
    pub(crate) fn take(&mut self, out: &mut Out, record: &Record<'_>) -> bool {
        match record {
            Record::Group { records } => {
                let mut are_read = true;
                for record in records {
                    are_read &= match record {
                        Maybe(Some(record)) => self.take(out, record),
                        Maybe(None) => unreadable(out),
                    };
                }
                return are_read;
            }
            Record::Agent { agent } => {
                let agent = &agent.it;
                if agent.parent.is_none() && !self.is_root_sure {
                    self.is_root_sure = true;
                    // Old journals name nobody before this.
                    if let Some(nameless) = self.agents.remove("") {
                        self.agents.insert(agent.id.clone(), nameless);
                    }
                    self.root = Some(agent.id.clone());
                }
            }
            Record::Message { id, agent, message } => {
                let agent = agent.clone().or_else(|| self.root.clone());
                self.of(agent.unwrap_or_default())
                    .add(id.clone(), message.raw.into());
            }
            Record::Input { state, messages } => {
                if let Some(agent) = &state.agent {
                    for (id, message) in messages {
                        self.of(agent.clone())
                            .add(Some(id.clone()), message.raw.into());
                    }
                }
            }
            Record::Compaction {
                agent,
                ids,
                messages,
            } => {
                let Some(messages) = messages else {
                    return unreadable(out);
                };
                let of = self.of(agent.clone());
                of.begin_anew();
                let ids = ids.iter().cloned().map(Some).chain(iter::repeat(None));
                for (id, message) in ids.zip(messages) {
                    of.add(id, message.raw.into());
                }
            }
            Record::Fork {
                agent,
                target,
                note_id,
                note,
                ..
            } => {
                let (Some(note_id), Some(note)) = (note_id, note) else {
                    return unreadable(out);
                };
                let note = Note {
                    role: USER,
                    content: [NoteText {
                        kind: TEXT,
                        text: note,
                    }],
                    kind: OBSERVATION,
                };
                let of = self.of(agent.clone());
                of.go_back(target.as_deref());
                of.add(
                    Some(note_id.clone()),
                    from_str(&json(&note)).unwrap_or_default(),
                );
            }
            // The model does not get it, but whoever it is of may be the first one.
            Record::Post { posted } => {
                let Maybe(Some(posted)) = posted else {
                    return unreadable(out);
                };
                if let Some(agent) = &posted.agent {
                    self.of(agent.clone());
                }
            }
            Record::Title { title } => self.title = Some(title.clone()),
            Record::Usage { total, models } | Record::Meta { total, models, .. } => {
                let Maybe(Some(total)) = total else {
                    return unreadable(out);
                };
                (self.total, self.models) = (*total, models.clone());
            }
            Record::Header { .. }
            | Record::History
            | Record::State { .. }
            | Record::Out { .. }
            | Record::Call { .. }
            | Record::Draft { .. }
            | Record::Unknown => {}
        }
        true
    }

    /// Until a record names the main agent, it is whoever spoke first.
    fn of(&mut self, agent: String) -> &mut Messages {
        self.root.get_or_insert_with(|| agent.clone());
        self.agents.entry(agent).or_default()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;

    const ROOT: &str = "root";

    fn text(text: &str) -> Value {
        json!({ "role": "user", "content": [{ "type": "text", "text": text, "signature": "kept" }] })
    }

    fn message(id: &str) -> Value {
        json!({ "t": "msg", "id": id, "agent": ROOT, "d": text(id) })
    }

    fn transcript(records: &[Value]) -> Transcript {
        let mut transcript = Transcript::default();
        for record in records {
            transcript.read(&mut Out::default(), &record.to_string());
        }
        transcript
    }

    fn messages(transcript: &Transcript, last: Option<u64>) -> Vec<Value> {
        serde_json::from_str(&transcript.messages(last)).unwrap()
    }

    #[test_case(None, &["1", "2"] ; "all")]
    #[test_case(Some(1), &["2"] ; "the_newest")]
    #[test_case(Some(0), &[] ; "none")]
    fn messages_are_as_they_were_written(last: Option<u64>, expected: &[&str]) {
        let expected: Vec<Value> = expected.iter().map(|it| text(it)).collect();
        let transcript = transcript(&[message("1"), message("2")]);
        assert_eq!(messages(&transcript, last), expected);
    }

    #[test]
    fn the_model_only_gets_what_a_compaction_and_a_rewind_left() {
        let compaction =
            json!({ "t": "compaction", "agent": ROOT, "ids": ["s"], "messages": [text("s")] });
        let fork =
            json!({ "t": "fork", "agent": ROOT, "target": "s", "note_id": "n", "note": "rewound" });
        let records = [message("1"), compaction, message("2"), fork, message("3")];
        let found = messages(&transcript(&records), None);
        let note = json!({ "role": USER, "content": [{ "type": TEXT, "text": "rewound" }], "kind": OBSERVATION });
        assert_eq!(found, [text("s"), note, text("3")]);
    }

    #[test]
    fn an_old_log_without_names_is_of_the_main_agent() {
        let old = json!({ "t": "msg", "d": text("old") });
        let agent = json!({ "t": "agent", "d": { "id": ROOT } });
        let transcript = transcript(&[old, agent, message("1")]);
        assert_eq!(messages(&transcript, None), [text("old"), text("1")]);
    }

    #[test]
    fn the_newest_usage_counts_and_the_largest_model_is_first() {
        let spent = |id: &str, input: u64, cost: Option<f64>| json!({ "provider": "mock", "id": id, "input": input, "cost": cost });
        let old = json!({ "t": "meta", "title": "", "token_usage": { "input_tokens": 1 } });
        let models = [
            spent("small", 1, Some(0.25)),
            spent("free", 5, None),
            spent("large", 9, Some(0.5)),
        ];
        let new = json!({ "t": "usage", "token_usage": { "input_tokens": 15, "output_tokens": 2 }, "usage_by_model": models });
        let usage: Value = serde_json::from_str(&transcript(&[old, new]).usage()).unwrap();
        let expected =
            json!({ "input": 15, "output": 2, "cache_creation": 0, "cache_read": 0, "cost": 0.75 });
        assert_eq!(usage["total"], expected);
        let models = usage["models"].as_array().unwrap().iter();
        let ids: Vec<&Value> = models.map(|model| &model["id"]).collect();
        assert_eq!(ids, ["large", "free", "small"]);
    }
}
