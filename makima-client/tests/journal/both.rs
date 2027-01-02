//! The same journals, read by this crate and by the typed reader of `makima-agent`, which the TUI has
//! beside it. Whatever both know has to be the same: each of them gives [`Facts`], and what differs is
//! named by the fact. [`KNOWN`] has the differences that there are, each with an example here. Whoever
//! mends one takes it out of there.
//!
//! The random journals are ones that a makima could write: ids that parse, sequence numbers that only
//! grow, agents that are recorded before they speak. Each is read at once, followed live, gone on with
//! after a lost link, begun anew, and as a copy, which has the same records in another order. With
//! [`JOURNALS_ENV`] the same comparison runs over recorded ones: a folder of files with one
//! `JournalMessage` in each line, in the form that [`read_news`] takes.

use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs, mem,
};

use makima_agent::{
    ToolOutput,
    journal::{
        Draft as TypedDraft, Head, JournalMessage, JournalPlace, JournalReplica,
        SessionJournalSnapshot,
    },
    message_labels::MessageConfigs,
};
use makima_domain::id::{AgentId, MakimaId, RANDOM_BYTES, TurnId};
use makima_json::{Spanned, from_str};
use makima_providers::{ContentBlock, Message as Typed, Role, TokenUsage};
use makima_storage::calls::{CallOp, SavedCall};
use makima_storage::plans::{PLAN_STATE_KEY, PlanSlot};
use makima_storage::session_state::{StateChange, StoredCallOp};
use makima_storage::sessions::{
    DEFAULT_TITLE, StoredPost, decode_log_record, full_records, load_values,
};
use proptest::{
    collection::vec,
    prelude::*,
    sample::{Index, select},
    strategy::ValueTree as _,
    test_runner::TestRunner,
};
use serde_json::{Value, json};
use test_case::test_case;

use super::{Config, Conversation, Cursor, Journal, Piece};
use crate::{out::Out, saved::Draft, values::Raw, wire::OutputLines};

const JOURNALS: usize = 1_000;
const MOST_STEPS: usize = 40;
const AGENTS: usize = 3;
const CALLS: usize = 5;
const JOBS: usize = 3;
const TURNS: usize = 4;
const TEXTS: [&str; 6] = ["", " \n", "one", "é 😀", "two\nlines", "\u{a0}"];
const JOURNALS_ENV: &str = "MAKIMA_TEST_JOURNALS";
const OBSERVATION: &str = "observation";
const SYSTEM_NOTE: &str = "system_note";
/// What differs, and what this crate does then.
const KNOWN: [(&str, &str); 4] = [
    (
        "writer",
        "what was said in no turn has the setup of the last one, and there none or the newest",
    ),
    ("last turn", "it does not hear that a rewind cleared a turn"),
    (
        "last end",
        "a turn that the user stopped before its first request never ran for it",
    ),
    (
        "posts",
        "in a copy those of the main agent go to whoever spoke first, as no record named it yet",
    ),
];
/// Those of them that a random journal has which is no copy.
const KNOWN_IN_ANY: [&str; 2] = ["writer", "last turn"];
const CENTS: f64 = 1e6;
const POSTS: &str = "posts of ";
const REFUSED: &str = "refused";
const NOTE: &str = "went back";

type News = JournalMessage<Value, Value>;
/// What a reader knows, each under the name of what it is about.
type Facts = BTreeMap<String, Value>;

/// Whoever reads what the worker sends.
#[derive(Default)]
struct Client {
    journal: Journal,
    coming: Option<Journal>,
    cursor: Cursor,
    /// The messages that came with a compaction. They are not shown again.
    kept: BTreeSet<String>,
    /// What the model is told of rewinds. Here these are posts, and there only messages.
    notes: BTreeSet<String>,
}

/// Whether every agent that spoke in these has a record, as the typed reader drops the messages of one
/// that has none yet when a replay ends there.
fn names_all(records: &[Value]) -> bool {
    fn look<'a>(record: &'a Value, named: &mut BTreeSet<&'a str>, spoke: &mut BTreeSet<&'a str>) {
        match record["t"].as_str() {
            Some("agent") => named.extend(record["d"]["id"].as_str()),
            Some("msg" | "compaction") => {
                spoke.insert(record["agent"].as_str().unwrap_or_default());
            }
            Some("input") => spoke.extend(record["d"]["agent"].as_str()),
            _ => {}
        }
        let records = record["records"].as_array().into_iter().flatten();
        records.for_each(|record| look(record, named, spoke));
    }
    let (mut named, mut spoke) = (BTreeSet::new(), BTreeSet::new());
    records
        .iter()
        .for_each(|record| look(record, &mut named, &mut spoke));
    !named.is_empty() && spoke.is_subset(&named)
}

impl Client {
    fn look(&mut self, record: &Value) {
        let text = |it: &Value| Some(it.as_str()?.to_owned());
        let ids = record["ids"]
            .as_array()
            .filter(|_| record["t"] == "compaction");
        self.kept.extend(ids.into_iter().flatten().filter_map(text));
        self.notes.extend(text(&record["note"]));
        let records = record["records"].as_array().into_iter().flatten();
        records.for_each(|record| self.look(record));
    }

    /// As `Session::hear_notice` does.
    fn hear(&mut self, news: &News) {
        match news {
            JournalMessage::Start { after_ord } => {
                self.cursor.started(*after_ord);
                self.coming = after_ord.is_none().then(|| self.journal.anew());
            }
            JournalMessage::Stored { record, .. } | JournalMessage::Live(record) => {
                let ord = match news {
                    JournalMessage::Stored { ord, .. } => *ord,
                    _ => None,
                };
                let is_live = matches!(news, JournalMessage::Live(_));
                self.cursor.received(ord, is_live);
                self.look(record);
                let text = record.to_string();
                let journal = self.coming.as_mut().unwrap_or(&mut self.journal);
                let Spanned { it, raw } = from_str(&text).unwrap();
                journal.save(&mut Out::default(), raw, &it);
                journal.apply(&mut Out::default(), it);
            }
            JournalMessage::CaughtUp(head) => {
                self.cursor.caught_up(head.log_version, head.next_ord);
                if let Some(mut journal) = self.coming.take() {
                    journal.takes_over(&self.journal);
                    self.journal = journal;
                }
            }
            JournalMessage::Saved { ord, later } => self.cursor.saved(*ord, Some(*later)),
        }
    }
}

#[derive(Default)]
struct TypedClient {
    replica: JournalReplica,
    place: JournalPlace,
    refused: Option<String>,
}

impl TypedClient {
    fn hear(&mut self, news: News) {
        self.place.follow(&news);
        if let Err(error) = self.replica.receive(news) {
            self.refused = Some(error.to_string());
        }
    }
}

fn named(agent: impl ToString, what: &str) -> String {
    format!("{what} of {}", agent.to_string())
}

fn cost(cost: Option<f64>) -> Value {
    json!(cost.map(|cost| (cost * CENTS).round()))
}

fn config(
    (provider, model): (&str, &str),
    thinking: Value,
    is_fast: bool,
    (mode, label): (&str, Option<&str>),
) -> Value {
    json!({ "model": [provider, model], "thinking": thinking, "fast": is_fast, "mode": [mode, label] })
}

fn own_config(it: &Config) -> Value {
    let thinking = json!(it.thinking);
    let mode = (it.mode.id.as_str(), it.mode.label.as_deref());
    config(
        (&it.model.provider, &it.model.id),
        thinking,
        it.is_fast,
        mode,
    )
}

fn shown(piece: &Piece) -> Option<Value> {
    match piece {
        Piece::User { text, pictures } => {
            let pictures = pictures.iter().map(|it| json!([it.media_type, it.data]));
            Some(json!(["user", text, pictures.collect::<Vec<_>>()]))
        }
        Piece::Answer {
            text,
            is_thinking,
            picture,
            ..
        } => {
            let picture = picture.as_ref().map(|it| json!([it.media_type, it.data]));
            Some(json!(["answer", text, is_thinking, picture]))
        }
        Piece::Call(call) => {
            let input: Value = serde_json::from_str(call.input.text()).unwrap();
            Some(json!(["call", call.id, call.name, input]))
        }
        Piece::SystemNote(text) => Some(json!(["system_note", text])),
        Piece::Milestone(super::Milestone::Result {
            agent, from, text, ..
        }) => Some(json!(["result", agent, from, text])),
        _ => None,
    }
}

/// The messages that the model has, each with what is shown of it, unless it came with a compaction.
fn own_messages(conversation: &Conversation) -> Vec<(String, Option<Value>, Option<u64>)> {
    let ids: BTreeMap<usize, &String> = conversation
        .known
        .iter()
        .map(|(id, at)| (*at, id))
        .collect();
    let mut found = Vec::new();
    let mut at = conversation.last;
    while let Some(place) = at {
        let moment = &conversation.moments[place];
        if moment.is_begin {
            break;
        }
        if let Some(id) = ids.get(&place) {
            let pieces = &conversation.pieces[moment.pieces.clone()];
            let generation = pieces.iter().find_map(|piece| match piece {
                Piece::Answer { generation, .. } => *generation,
                _ => None,
            });
            let shown: Vec<Value> = pieces.iter().filter_map(shown).collect();
            found.push(((*id).clone(), Some(json!(shown)), generation));
        }
        at = moment.before;
    }
    found.reverse();
    found
}

fn own_facts(client: &Client) -> Facts {
    let journal = &client.journal;
    let mut facts = Facts::new();
    let mut fact = |name: String, value: Value| {
        facts.insert(name, value);
    };
    fact("root".into(), json!(journal.root()));
    fact("title".into(), json!(journal.title()));
    fact("cost".into(), cost(journal.cost()));
    fact("cursor".into(), json!(client.cursor.after()));
    let saved = journal.saved().unwrap();
    let read = |raw: &Raw| serde_json::from_str::<Value>(raw.text()).unwrap();
    let transcript = saved.transcript();
    fact("saved title".into(), json!(saved.title()));
    fact("saved root".into(), json!(saved.root()));
    fact("saved folder".into(), json!(saved.cwd()));
    fact("saved cost".into(), cost(transcript.cost()));
    fact("content".into(), json!(saved.has_content(PLAN_STATE_KEY)));
    let plans = saved.plugin(PLAN_STATE_KEY);
    fact(
        "plans".into(),
        json!(plans.map(|it| read(it)["value"].take())),
    );
    fact("draft".into(), json!(saved.draft(None).map(draft_of)));
    let configs = saved.configs().map(|(id, raw)| (id.to_owned(), read(raw)));
    let configs: BTreeMap<String, Value> = configs.collect();
    for record in saved.agents() {
        let record = read(record);
        let agent = record["id"].as_str().unwrap().to_owned();
        let messages = transcript.of_agent(&agent).into_iter();
        let messages: Vec<Typed> = messages
            .map(|raw| serde_json::from_str(raw.text()).unwrap())
            .collect();
        fact(named(&agent, "saved messages"), json!(messages));
        let draft = saved.draft(Some(&agent)).map(draft_of);
        fact(named(&agent, "saved draft"), json!(draft));
        fact(
            named(&agent, "saved size"),
            json!(saved.context_size(&agent)),
        );
        fact(named(&agent, "saved turn"), json!(saved.last_turn(&agent)));
        let config = configs.get(&agent).cloned();
        let config = config.map(|it| serde_json::from_value::<StateChange>(it).unwrap());
        fact(named(&agent, "saved config"), json!(config));
        fact(named(&agent, "record"), record);
    }
    for id in saved.calls() {
        let call = saved.call(id).unwrap();
        let made: Vec<&str> = saved.made_by(id).collect();
        fact(named(id, "saved calls"), json!(made));
        let op = |raw: &Raw| serde_json::from_str::<CallOp<ToolOutput>>(raw.text()).unwrap();
        let ops = [&call.start, &call.end].map(|raw| raw.as_ref().map(op));
        let output = call.output.as_ref().map(read);
        fact(named(id, "saved ops"), json!([ops, output]));
    }
    let usage: Value = serde_json::from_str(&transcript.usage()).unwrap();
    fact("usage".into(), rounded(usage));
    let sent: Vec<Typed> = serde_json::from_str(&transcript.messages(None)).unwrap();
    fact("model messages".into(), json!(sent));
    for conversation in &journal.conversations {
        let agent = &conversation.agent;
        let messages = own_messages(conversation);
        let ids: Vec<&String> = messages.iter().map(|(id, ..)| id).collect();
        fact(named(agent, "messages"), json!(ids));
        for (id, shown, generation) in &messages {
            if *shown != Some(json!([])) || !client.kept.contains(id) {
                fact(named(id, "text"), json!(shown));
            }
            if let Some(generation) = generation {
                let of = journal
                    .config(agent, *generation)
                    .map(|it| own_config(&it.1));
                fact(named(id, "writer"), json!(of));
            }
        }
        let posts = conversation.past().flat_map(|it| it.pieces.clone());
        let posts = posts.filter_map(|at| match &conversation.pieces[at] {
            Piece::Milestone(super::Milestone::Post { text, level, agent })
                if !client.notes.contains(text) =>
            {
                Some(json!([text, level, agent]))
            }
            _ => None,
        });
        let mut posts: Vec<Value> = posts.collect();
        posts.reverse();
        fact(named(agent, "posts"), json!(posts));
        let size = journal.context_size(agent);
        fact(named(agent, "context"), json!(size));
        let ended = conversation
            .outcome
            .as_ref()
            .map(|it| json!([it.turn_id, it.reason, it.failure()]));
        fact(named(agent, "last end"), json!(ended));
    }
    let agents = journal.parents.keys().chain(&journal.root);
    for agent in agents {
        fact(named(agent, "label"), json!(journal.label(agent)));
        fact(named(agent, "parent"), json!(journal.parent(agent)));
        let latest = journal.configs.get(agent).and_then(|it| it.last());
        fact(
            named(agent, "config"),
            json!(latest.map(|it| own_config(&it.1))),
        );
        fact(named(agent, "last turn"), json!(journal.last_turn(agent)));
        let plan = journal.plan(agent);
        let staged = |raw: &crate::values::Raw| serde_json::from_str::<Value>(raw.text()).unwrap();
        let plan = plan.map(|it| {
            json!([
                it.is_written,
                it.staged.as_ref().map(staged),
                it.is_model_picked
            ])
        });
        fact(named(agent, "plan"), json!(plan));
    }
    let jobs = journal.running_jobs();
    let jobs: BTreeSet<_> = jobs.map(|it| (it.id, it.call, it.agent)).collect();
    fact("jobs".into(), json!(jobs));
    let calls = journal.ended.iter().chain(journal.ends.keys());
    let calls: BTreeSet<&String> = calls.chain(journal.makers.keys()).collect();
    for call in calls {
        let made: Vec<&str> = journal.made_by(call).map(|it| it.call.as_str()).collect();
        fact(named(call, "made calls"), json!(made));
        if let Some(end) = journal.end(call) {
            let end = json!([end.annotation, end.usage, end.lines]);
            fact(named(call, "end"), end);
        }
        let outcome = journal.outcome(call);
        let outcome = outcome.map(|it| json!([it.content, it.is_error]));
        fact(named(call, "outcome"), json!(outcome));
        fact(named(call, "over"), json!(journal.has_ended(call)));
    }
    facts
}

/// Prices add up in another order each time.
fn rounded(mut usage: Value) -> Value {
    let round = |spent: &mut Value| spent["cost"] = cost(spent["cost"].as_f64());
    round(&mut usage["total"]);
    let models = usage["models"].as_array_mut().unwrap();
    models.iter_mut().for_each(round);
    usage
}

fn typed_usage(snapshot: &SessionJournalSnapshot) -> Value {
    let usage = snapshot.usage();
    let mut models: Vec<Value> = usage
        .by_model
        .iter()
        .map(|(model, spent)| {
            json!({ "provider": model.provider, "id": model.id, "input": spent.input, "output": spent.output,
                "cache_creation": spent.cache_creation, "cache_read": spent.cache_read, "cost": spent.cost })
        })
        .collect();
    let tokens = |it: &Value| {
        let kinds = ["input", "output", "cache_creation", "cache_read"];
        kinds
            .iter()
            .map(|kind| it[kind].as_u64().unwrap())
            .sum::<u64>()
    };
    let name = |it: &Value| (it["provider"].to_string(), it["id"].to_string());
    models.sort_by(|one, other| {
        let most_first = tokens(other).cmp(&tokens(one));
        most_first.then_with(|| name(one).cmp(&name(other)))
    });
    let total = &usage.tokens;
    rounded(json!({
        "total": { "input": total.input, "output": total.output, "cache_creation": total.cache_creation,
            "cache_read": total.cache_read, "cost": usage.cost },
        "models": models,
    }))
}

/// Shows a message of the typed reader as this crate shows one, so that only what they read counts.
fn typed_text(message: &Typed) -> Value {
    let record = json!({ "t": "msg", "id": "id", "agent": "agent", "d": message });
    let mut journal = Journal::new(true);
    journal.read(&mut Out::default(), &record.to_string());
    let pieces = journal.pieces("agent", 0);
    json!(pieces.filter_map(shown).collect::<Vec<_>>())
}

fn typed_facts(client: &mut TypedClient) -> Result<Facts, String> {
    if let Some(refused) = &client.refused {
        return Err(refused.clone());
    }
    let snapshot = client.replica.projection().map_err(|it| it.to_string())?;
    let view = snapshot.fold().map_err(|it| it.to_string())?;
    let writers = MessageConfigs::project(&snapshot);
    let root = snapshot.root_agent_id();
    let mut facts = Facts::new();
    let mut fact = |name: String, value: Value| {
        facts.insert(name, value);
    };
    fact("root".into(), json!(root));
    let title = Some(snapshot.title()).filter(|it| *it != DEFAULT_TITLE);
    fact("title".into(), json!(title));
    fact("cost".into(), cost(snapshot.usage().cost));
    fact("usage".into(), typed_usage(&snapshot));
    fact("saved title".into(), json!(title));
    fact("saved root".into(), json!(root));
    fact("saved folder".into(), json!(snapshot.cwd()));
    fact("saved cost".into(), cost(snapshot.usage().cost));
    fact("content".into(), json!(snapshot.has_content()));
    fact("draft".into(), json!(snapshot.draft(None).map(typed_draft)));
    fact(
        "cursor".into(),
        json!(client.place.cursor().map(|it| it.after_ord)),
    );
    let sent = snapshot.root_history().map(|it| it.messages.to_vec());
    fact("model messages".into(), json!(sent.unwrap_or_default()));
    let plans = view
        .scopes
        .get(&None)
        .and_then(|it| it.plugins.get(PLAN_STATE_KEY));
    fact("plans".into(), json!(plans.and_then(|it| it.value.clone())));
    let plans = plans.and_then(|it| serde_json::from_value::<PlanSlot>(it.value.clone()?).ok());
    let plans = plans.unwrap_or_default();
    let mut outcomes = BTreeMap::new();
    let mut jobs = BTreeSet::new();
    let mut called = BTreeSet::new();
    for (agent, record) in &view.agents {
        let agent = *agent;
        let history = match root == Some(agent) {
            true => snapshot.root_history(),
            false => snapshot.histories.get(&agent),
        };
        let history = history.cloned().unwrap_or_default();
        fact(named(agent, "messages"), json!(*history.ids));
        for (id, message) in history.ids.iter().zip(history.messages.iter()) {
            fact(named(id, "text"), typed_text(message));
            let writes = |it: &ContentBlock| match it {
                ContentBlock::Text { text } | ContentBlock::Thinking { thinking: text, .. } => {
                    !text.trim().is_empty()
                }
                ContentBlock::Image { .. } => true,
                _ => false,
            };
            if message.role == Role::Assistant && message.content.iter().any(writes) {
                let config = writers
                    .message(agent, *id)
                    .and_then(|seq| writers.config(agent, seq))
                    .map(|it| &it.config);
                fact(named(id, "writer"), json!(config.map(typed_config)));
            }
            for block in &message.content {
                if let ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } = block
                {
                    outcomes.insert(tool_use_id.clone(), json!([content, is_error]));
                }
                if let ContentBlock::ToolUse { id, .. } = block {
                    called.insert(id.clone());
                }
            }
        }
        let is_here =
            |it: Option<AgentId>| it == Some(agent) || (it.is_none() && root == Some(agent));
        // A rewind takes those along that belong to what goes, and only the other reader does that.
        let is_there = |it: &&StoredPost| {
            let after = it.after_message;
            is_here(it.agent) && after.is_some_and(|after| history.ids.contains(&after))
        };
        let posts = snapshot.posts.iter().filter(is_there);
        let posts = posts.map(|it| json!([it.post.text, it.post.level, it.post.agent]));
        fact(named(agent, "posts"), json!(posts.collect::<Vec<_>>()));
        fact(named(agent, "label"), json!(record.label));
        fact(named(agent, "parent"), json!(record.parent));
        let scope = view.scopes.get(&Some(agent));
        let config = scope.and_then(|it| it.config.as_ref());
        fact(named(agent, "config"), json!(config.map(typed_config)));
        let whole = config.map(|it| StateChange::Config(it.clone()));
        fact(named(agent, "saved config"), json!(whole));
        fact(named(agent, "record"), json!(record));
        fact(named(agent, "saved messages"), json!(*history.messages));
        let draft = snapshot.draft(Some(agent)).map(typed_draft);
        fact(named(agent, "saved draft"), json!(draft));
        let last = scope.and_then(|it| it.last_run());
        let saved = snapshot.seed_meta().context_size;
        let without = if root == Some(agent) { saved } else { 0 };
        let size = last.map_or(without, |(_, it)| it.outcome.context_size);
        fact(named(agent, "context"), json!(size));
        fact(named(agent, "saved size"), json!(size));
        let ended = last.map(|(turn, it)| {
            let outcome = serde_json::to_value(&it.outcome).unwrap();
            json!([
                turn,
                outcome.get("reason"),
                outcome.pointer("/failure/user_message")
            ])
        });
        fact(named(agent, "last end"), json!(ended));
        let turns = scope.into_iter().flat_map(|scope| {
            let ended = scope.results.iter().map(|(turn, _)| turn);
            scope.admitted.keys().chain(ended)
        });
        let newest = turns.max();
        fact(named(agent, "last turn"), json!(newest));
        fact(named(agent, "saved turn"), json!(newest));
        let plan = plans.get(&agent);
        let plan = plan.map(|it| json!([it.written, it.staged_model, it.model_picked]));
        fact(named(agent, "plan"), json!(plan));
        for (id, job) in scope.into_iter().flat_map(|it| &it.background_calls) {
            if job.result.is_none() {
                jobs.insert((
                    id.to_string(),
                    job.call.tool_use_id.clone(),
                    agent.to_string(),
                ));
            }
        }
    }
    let is_job = |call: &str| jobs.iter().any(|(_, it, _)| it == call);
    let moved = snapshot.state.iter().filter_map(|it| match &it.change {
        StateChange::BackgroundCall {
            op: StoredCallOp::Moved { call },
            ..
        } => Some(call.tool_use_id.as_str()),
        _ => None,
    });
    let moved: BTreeSet<&str> = moved.collect();
    let mut all: BTreeSet<String> = snapshot.calls.iter().map(|(id, _)| id.to_owned()).collect();
    all.extend(outcomes.keys().cloned());
    for call in all {
        let saved = snapshot.calls.get(&call);
        let made: Vec<&str> = snapshot.calls.children(&call).map(|(id, _)| id).collect();
        fact(named(&call, "made calls"), json!(made));
        if let Some(saved) = saved {
            fact(named(&call, "saved calls"), json!(made));
            fact(named(&call, "saved ops"), typed_ops(saved));
        }
        let end = saved.and_then(|it| it.end.as_ref());
        if let Some(end) = end.filter(|_| saved.is_some_and(|it| it.start.is_some())) {
            let lines = end.output.as_deref().map_or(0, lines_of);
            fact(
                named(&call, "end"),
                json!([end.annotation, end.usage, lines]),
            );
        }
        let told = outcomes.get(&call).filter(|_| !is_job(&call));
        // What a compaction took away only the other reader still has.
        if told.is_none() && !called.contains(&call) {
            continue;
        }
        if !moved.contains(call.as_str()) {
            fact(named(&call, "outcome"), json!(told));
        }
        let is_over = !is_job(&call) && (end.is_some() || told.is_some());
        fact(named(&call, "over"), json!(is_over));
    }
    fact("jobs".into(), json!(jobs));
    Ok(facts)
}

fn draft_of(draft: &Draft) -> Value {
    let pictures = draft.pictures().iter();
    let pictures = pictures.map(|raw| serde_json::from_str(raw.text()).unwrap());
    json!([draft.text(), pictures.collect::<Vec<Value>>()])
}

fn typed_draft(draft: &TypedDraft) -> Value {
    json!([draft.text(), draft.images()])
}

fn typed_ops(call: &SavedCall<ToolOutput>) -> Value {
    let start = call.start.clone().map(CallOp::<ToolOutput>::Opened);
    let end = call.end.as_ref();
    let Some(start) = start else {
        return json!([[null, null], end.and_then(|end| end.output.clone())]);
    };
    let end = end.map(|end| {
        let mut op = json!(end);
        op["op"] = "ended".into();
        op
    });
    json!([[start, end], null])
}

fn typed_config(it: &makima_storage::session_state::StoredAgentConfig) -> Value {
    let mode = (it.mode.id.as_str(), Some(it.mode.label.as_str()));
    let model = (&*it.model.provider, &*it.model.id);
    config(model, json!(it.thinking), it.fast, mode)
}

fn lines_of(output: &ToolOutput) -> u32 {
    let OutputLines(lines) = makima_json::from_str(&json!(output).to_string()).unwrap();
    lines
}

/// What differs, by the kind of the fact, with what each of them says.
type Differences = BTreeMap<String, (String, Value, Value)>;

fn differences(own: &Facts, typed: &Facts) -> Differences {
    let mut found = Differences::new();
    let has_all = |own: &Value, posts: &Value| {
        let own = own.as_array().unwrap();
        posts
            .as_array()
            .unwrap()
            .iter()
            .all(|post| own.contains(post))
    };
    for (name, value) in own {
        let Some(other) = typed.get(name) else {
            continue;
        };
        let is_same = match name.starts_with(POSTS) {
            true => has_all(value, other),
            false => value == other,
        };
        if !is_same {
            let kind = name.split(" of ").next().unwrap().to_owned();
            found.insert(kind, (name.clone(), value.clone(), other.clone()));
        }
    }
    let agents = |facts: &Facts| -> BTreeSet<String> {
        let names = facts.keys().filter(|it| it.starts_with("messages of "));
        names.cloned().collect()
    };
    // What is saved of a call is there in both, or in none.
    for (kind, one, other) in [
        ("saved calls here", typed, own),
        ("saved calls there", own, typed),
    ] {
        let calls = one
            .iter()
            .filter(|(name, _)| name.starts_with("saved calls of "));
        let mut missing = calls.filter(|(name, _)| !other.contains_key(*name));
        if let Some((name, value)) = missing.next() {
            found.insert(kind.to_owned(), (name.clone(), value.clone(), json!(null)));
        }
    }
    // Who never said a thing is in none of the conversations of this crate.
    let spoke = |name: &String| typed[name] != json!([]);
    let missing: BTreeSet<String> = agents(typed).difference(&agents(own)).cloned().collect();
    let missing: Vec<String> = missing.into_iter().filter(spoke).collect();
    if !missing.is_empty() {
        let kind = "agents here".to_owned();
        found.insert(kind.clone(), (kind, json!(null), json!(missing)));
    }
    let more: Vec<_> = agents(own).difference(&agents(typed)).cloned().collect();
    if !more.is_empty() {
        let kind = "agents there".to_owned();
        found.insert(kind.clone(), (kind, json!(more), json!(null)));
    }
    found
}

/// Reads one journal with both. A reader that takes nothing differs in all.
fn compare(news: &[News]) -> Differences {
    let (mut own, mut typed) = (
        Client {
            journal: Journal::new(true).keeping_all(),
            ..Client::default()
        },
        TypedClient::default(),
    );
    for news in news {
        own.hear(news);
        typed.hear(news.clone());
    }
    match typed_facts(&mut typed) {
        Ok(facts) => differences(&own_facts(&own), &facts),
        Err(error) => {
            let kind = REFUSED.to_owned();
            [(kind.clone(), (kind, json!(null), json!(error)))].into()
        }
    }
}

// Journals that a makima could write

fn id(number: usize) -> MakimaId {
    MakimaId::from_parts(1_700_000_000_000 + number as u64, &[7; RANDOM_BYTES])
}

fn agent_id(agent: usize) -> AgentId {
    id(agent + 1).to_string().parse().unwrap()
}

fn turn_id(turn: usize) -> TurnId {
    id(500_000 + turn).to_string().parse().unwrap()
}

#[derive(Clone, Debug)]
enum Block {
    Text(&'static str),
    Thinking(&'static str),
    Call(usize),
    Outcome(usize, &'static str, bool),
    Picture,
}

#[derive(Clone, Debug)]
struct Said {
    is_answer: bool,
    content: Vec<Block>,
    display_text: Option<&'static str>,
    kind: Option<&'static str>,
}

#[derive(Clone, Copy, Debug)]
enum End {
    Done,
    Failed,
    Stopped,
    /// Taken out of the queue before it began.
    NeverRan,
}

#[derive(Clone, Debug)]
enum Step {
    Meet(usize, Option<&'static str>),
    Say(usize, Said),
    /// A turn begins with this.
    Begin(usize, usize, u64, Vec<Said>),
    End(usize, usize, End, u32),
    Configure(usize, u64, bool),
    Compact(usize, Vec<Said>),
    /// So many messages of the end go, and these come.
    Resend(usize, usize, Vec<Said>),
    Fork(usize, Option<Index>, bool),
    Post(usize, &'static str),
    Open(usize, Option<usize>),
    Close(usize, &'static str, bool),
    Out(usize, &'static str),
    Move(usize, usize, usize),
    Finish(usize, usize, &'static str),
    Deliver(usize, usize),
    Title(&'static str),
    Spend(u32),
    Plan(usize, bool, bool),
    Draft(usize, Option<&'static str>),
    Group(Vec<Step>),
}

fn text() -> impl Strategy<Value = &'static str> {
    select(&TEXTS[..])
}

fn agent() -> impl Strategy<Value = usize> {
    prop_oneof![3 => Just(0), 1 => 1..AGENTS]
}

fn said() -> impl Strategy<Value = Said> {
    let answer = prop_oneof![
        3 => text().prop_map(Block::Text),
        1 => text().prop_map(Block::Thinking),
        2 => (0..CALLS).prop_map(Block::Call),
        1 => Just(Block::Picture),
    ];
    let asked = prop_oneof![
        3 => text().prop_map(Block::Text),
        2 => (0..CALLS, text(), any::<bool>()).prop_map(|(call, text, failed)| Block::Outcome(call, text, failed)),
        1 => Just(Block::Picture),
    ];
    let display_text = prop_oneof![3 => Just(None), 1 => text().prop_map(Some)];
    let kind =
        prop_oneof![8 => Just(None), 1 => Just(Some(OBSERVATION)), 1 => Just(Some(SYSTEM_NOTE))];
    let asked = (vec(asked, 0..4), display_text, kind);
    prop_oneof![
        vec(answer, 0..4).prop_map(|content| Said {
            is_answer: true,
            content,
            display_text: None,
            kind: None,
        }),
        asked.prop_map(|(content, display_text, kind)| Said {
            is_answer: false,
            content,
            display_text,
            kind,
        }),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    let few = || vec(said(), 0..3);
    let end = select(vec![End::Done, End::Failed, End::Stopped, End::NeverRan]);
    let single = prop_oneof![
        2 => (1..AGENTS, prop::option::of(select(vec!["a look", "a walk"])))
            .prop_map(|(agent, label)| Step::Meet(agent, label)),
        8 => (agent(), said()).prop_map(|(agent, said)| Step::Say(agent, said)),
        3 => (agent(), 0..TURNS, 0..5_u64, few())
            .prop_map(|(agent, turn, since, said)| Step::Begin(agent, turn, since, said)),
        2 => (agent(), 0..TURNS, end, 1..99_u32)
            .prop_map(|(agent, turn, end, size)| Step::End(agent, turn, end, size)),
        2 => (agent(), 0..5_u64, any::<bool>())
            .prop_map(|(agent, since, fast)| Step::Configure(agent, since, fast)),
        1 => (agent(), few()).prop_map(|(agent, said)| Step::Compact(agent, said)),
        1 => (agent(), 1..3_usize, few()).prop_map(|(agent, gone, said)| Step::Resend(agent, gone, said)),
        2 => (agent(), any::<Option<Index>>(), any::<bool>())
            .prop_map(|(agent, to, clears)| Step::Fork(agent, to, clears)),
        1 => (agent(), text()).prop_map(|(agent, text)| Step::Post(agent, text)),
        2 => (0..CALLS, prop::option::of(0..CALLS)).prop_map(|(call, by)| Step::Open(call, by)),
        2 => (0..CALLS, text(), any::<bool>()).prop_map(|(call, text, failed)| Step::Close(call, text, failed)),
        1 => (0..CALLS, text()).prop_map(|(call, text)| Step::Out(call, text)),
        1 => (agent(), 0..JOBS, 0..CALLS).prop_map(|(agent, job, call)| Step::Move(agent, job, call)),
        1 => (agent(), 0..JOBS, text()).prop_map(|(agent, job, text)| Step::Finish(agent, job, text)),
        1 => (agent(), 0..JOBS).prop_map(|(agent, job)| Step::Deliver(agent, job)),
        1 => select(vec!["one", "two"]).prop_map(Step::Title),
        1 => (1..99_u32).prop_map(Step::Spend),
        1 => (agent(), any::<bool>(), any::<bool>())
            .prop_map(|(agent, written, picked)| Step::Plan(agent, written, picked)),
        1 => (agent(), prop::option::of(select(vec!["typed", "more"])))
            .prop_map(|(agent, text)| Step::Draft(agent, text)),
    ];
    single.prop_recursive(1, 4, 4, |step| vec(step, 1..4).prop_map(Step::Group))
}

/// A call of a model, or one that another call made. The model is told once how it ended.
#[derive(Clone, Default)]
struct Called {
    id: String,
    is_nested: bool,
    is_open: bool,
    is_over: bool,
    is_told: bool,
}

#[derive(Default)]
struct Writer {
    seq: u64,
    named: usize,
    met: BTreeSet<usize>,
    /// What each agent has now.
    now: [Vec<MakimaId>; AGENTS],
    /// What each message had before it, and itself.
    pasts: BTreeMap<MakimaId, Vec<MakimaId>>,
    /// By the numbers of the steps, those that are meant now. Makima gives each a new id.
    turns: BTreeMap<(usize, usize), TurnId>,
    /// Each with whether it is over.
    jobs: BTreeMap<(usize, usize), (MakimaId, bool)>,
    moved: BTreeSet<String>,
    labels: BTreeMap<usize, String>,
    calls: [Option<Called>; CALLS],
    bodies: BTreeMap<MakimaId, Value>,
    admitted: [BTreeSet<TurnId>; AGENTS],
}

impl Writer {
    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn state(&mut self, agent: Option<usize>, generation: u64, change: Value) -> Value {
        let seq = self.next_seq();
        json!({ "t": "state", "d": Self::changed(seq, agent, generation, change) })
    }

    fn changed(seq: u64, agent: Option<usize>, generation: u64, change: Value) -> Value {
        json!({ "seq": seq, "agent": agent.map(agent_id), "generation": generation, "change": change })
    }

    fn new_call(&mut self, call: usize, is_nested: bool) -> &mut Called {
        self.named += 1;
        self.calls[call].insert(Called {
            id: format!("call {}", self.named),
            is_nested,
            ..Called::default()
        })
    }

    /// Whether the call is of a message that {agent} has now.
    fn has_call(&self, agent: usize, call: &str) -> bool {
        let mut bodies = self.now[agent].iter().map(|id| &self.bodies[id]);
        bodies.any(|body| {
            body["content"]
                .as_array()
                .unwrap()
                .iter()
                .any(|block| block["id"] == call)
        })
    }

    /// Makima goes back to nothing else.
    fn has_all_results(&self, id: &MakimaId) -> bool {
        let past = self.pasts[id].iter().map(|id| &self.bodies[id]);
        let blocks = past.flat_map(|body| body["content"].as_array().unwrap());
        let (mut asked, mut told) = (BTreeSet::new(), BTreeSet::new());
        for block in blocks {
            asked.extend(block["id"].as_str());
            told.extend(block["tool_use_id"].as_str());
        }
        asked.is_subset(&told)
    }

    fn message(&mut self, agent: usize, said: &Said) -> Value {
        let mut block = |block: &Block| {
            Some(match block {
                Block::Text(text) => json!({ "type": "text", "text": text }),
                Block::Thinking(text) => json!({ "type": "thinking", "thinking": text }),
                Block::Call(call) => {
                    let id = &self.new_call(*call, false).id;
                    json!({ "type": "tool_use", "id": id, "name": "bash", "input": { "command": call } })
                }
                Block::Outcome(call, content, is_error) => {
                    let id = self.calls[*call].as_ref()?.id.clone();
                    let is_asked = self.has_call(agent, &id);
                    let called = self.calls[*call].as_mut()?;
                    if !is_asked || mem::replace(&mut called.is_told, true) {
                        return None;
                    }
                    json!({ "type": "tool_result", "tool_use_id": called.id, "content": content, "is_error": is_error })
                }
                Block::Picture => {
                    json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": "aW1n" } })
                }
            })
        };
        let content: Vec<Value> = said.content.iter().filter_map(&mut block).collect();
        let role = if said.is_answer { "assistant" } else { "user" };
        let mut message = json!({ "role": role, "content": content });
        if let Some(text) = said.display_text {
            message["display_text"] = json!(text);
        }
        if let Some(kind) = said.kind {
            message["kind"] = json!(kind);
        }
        if said.kind == Some(SYSTEM_NOTE) {
            message["observation_source"] =
                json!({ "kind": "frame", "prefix": "p", "values": { "date": "d" } });
        }
        message
    }

    fn add(&mut self, agent: usize, body: Value) -> MakimaId {
        self.named += 1;
        let id = id(1_000 + self.named);
        self.now[agent].push(id);
        self.pasts.insert(id, self.now[agent].clone());
        self.bodies.insert(id, body);
        id
    }

    fn messages(&mut self, agent: usize, said: &[Said]) -> Vec<Value> {
        let messages = said.iter().map(|said| {
            let message = self.message(agent, said);
            json!([self.add(agent, message.clone()), message])
        });
        messages.collect()
    }

    fn agent(&mut self, agent: usize, label: Option<&str>) -> Value {
        self.met.insert(agent);
        let label = label
            .map(str::to_owned)
            .or_else(|| self.labels.get(&agent).cloned());
        self.labels
            .extend(label.clone().map(|label| (agent, label)));
        let seq = self.next_seq();
        let id = agent_id(agent);
        let is_child = agent > 0;
        let key = if is_child {
            id.to_string()
        } else {
            String::new()
        };
        let spent = json!({ "input": 0, "output": 0, "cache_creation": 0, "cache_read": 0 });
        json!({ "t": "agent", "seq": seq, "d": {
            "id": id, "parent": is_child.then(|| agent_id(0)), "depth": u8::from(is_child), "transcript_key": key,
            "lifecycle": "open", "ancestry_unknown": false, "label": label, "spawned_by_tool_use_id": null,
            "spec": null, "restorable": { "Ok": null }, "usage": spent, "created_seq": seq, "updated_seq": seq,
            "legacy": false,
        } })
    }

    fn records(&mut self, step: &Step) -> Vec<Value> {
        let of = match step {
            Step::Say(agent, ..)
            | Step::Begin(agent, ..)
            | Step::End(agent, ..)
            | Step::Configure(agent, ..)
            | Step::Compact(agent, ..)
            | Step::Resend(agent, ..)
            | Step::Fork(agent, ..)
            | Step::Post(agent, ..)
            | Step::Move(agent, ..)
            | Step::Finish(agent, ..)
            | Step::Deliver(agent, ..)
            | Step::Plan(agent, ..)
            | Step::Draft(agent, ..) => *agent,
            _ => 0,
        };
        if !self.met.contains(&of) {
            return Vec::new();
        }
        let record = match step {
            Step::Meet(agent, label) => self.agent(*agent, *label),
            Step::Say(agent, said) => {
                let message = self.message(*agent, said);
                let id = self.add(*agent, message.clone());
                json!({ "t": "msg", "id": id, "agent": agent_id(*agent), "d": message })
            }
            Step::Begin(agent, turn, since, said) => {
                let after = self.now[*agent].last().copied();
                self.named += 1;
                let id = turn_id(self.named);
                self.turns.insert((*agent, *turn), id);
                let origin = json!({ "kind": "admitted", "turn": id, "origin": "user" });
                let admitted = self.state(Some(*agent), *since, origin);
                self.admitted[*agent].insert(id);
                let change = json!({ "kind": "turn_input", "turn": id, "input": null,
                    "after_message": after, "policy_generation": since });
                let seq = self.next_seq();
                let state = Self::changed(seq, Some(*agent), 0, change);
                let messages = self.messages(*agent, said);
                return vec![
                    admitted,
                    json!({ "t": "input", "d": state, "messages": messages }),
                ];
            }
            Step::End(agent, turn, end, size) => {
                let Some(turn) = self.turns.remove(&(*agent, *turn)) else {
                    return Vec::new();
                };
                self.admitted[*agent].remove(&turn);
                let spent =
                    json!({ "input": 0, "output": 0, "cache_creation": 0, "cache_read": 0 });
                let never = matches!(end, End::NeverRan);
                let mut outcome = json!({ "agent_id": agent_id(*agent), "turn_id": turn, "usage": spent,
                    "num_turns": u8::from(!never), "cost": null, "list_cost": null,
                    "context_size": if never { 0 } else { *size }, "context_window": 100 });
                let status = match end {
                    End::Done => json!({ "status": "completed", "reason": "end_turn" }),
                    End::Failed => {
                        json!({ "status": "failed", "failure": { "kind": "provider", "diagnostic": "d",
                        "user_message": "it failed", "retryable": false } })
                    }
                    End::Stopped | End::NeverRan => {
                        json!({ "status": "cancelled", "reason": "user" })
                    }
                };
                outcome
                    .as_object_mut()
                    .unwrap()
                    .extend(status.as_object().unwrap().clone());
                let provenance = json!({ "origin": "user", "plugin": null, "plugin_generation": null,
                    "source_agent": null, "source_turn": null });
                let result = json!({ "outcome": outcome, "text": { "storage": "inline", "value": "" },
                    "output": { "storage": "inline", "value": [] }, "provenance": provenance, "duration_ms": if never { 0 } else { 5 } });
                let change = json!({ "kind": "turn", "turn": turn, "result": result });
                self.state(Some(*agent), 0, change)
            }
            Step::Configure(agent, since, is_fast) => {
                let mode = json!({ "id": "build", "label": "[BUILD]", "system_prompt": null, "restrict_write_to": null,
                    "tools": null });
                let model = json!({ "provider": "mock", "id": format!("model {since}") });
                let change = json!({ "kind": "config", "cwd": "/tmp", "model": model, "thinking": { "kind": "off" },
                    "fast": is_fast, "workflow": false, "mode": mode, "options": {} });
                self.state(Some(*agent), *since, change)
            }
            Step::Compact(agent, said) => {
                self.now[*agent].clear();
                self.rewritten(*agent, said)
            }
            Step::Resend(agent, gone, said) => {
                let kept = self.now[*agent].len().saturating_sub(*gone);
                let last = kept.checked_sub(1).map(|at| self.now[*agent][at]);
                if last.is_none_or(|last| !self.has_all_results(&last)) {
                    return Vec::new();
                }
                self.now[*agent].truncate(kept);
                self.rewritten(*agent, said)
            }
            Step::Fork(agent, target, clears) => {
                let known = self.now[*agent]
                    .iter()
                    .filter(|id| self.has_all_results(id));
                let known: Vec<MakimaId> = known.copied().collect();
                let target = target.filter(|_| !known.is_empty());
                let at = target.map(|it| it.index(known.len()));
                let target = at.map(|at| known[at]);
                let cleared = if *clears {
                    mem::take(&mut self.admitted[*agent])
                } else {
                    BTreeSet::new()
                };
                let cleared: Vec<TurnId> = cleared.into_iter().collect();
                self.now[*agent] = target.map(|it| self.pasts[&it].clone()).unwrap_or_default();
                let text = json!([{ "type": "text", "text": NOTE }]);
                let note = self.add(
                    *agent,
                    json!({ "role": "user", "content": text, "kind": "observation" }),
                );
                json!({ "t": "fork", "agent": agent_id(*agent), "target": target, "note_id": note, "note": NOTE,
                    "conversation": { "id": "conversation" }, "input_draft": "again", "cleared_turns": cleared })
            }
            Step::Post(agent, text) => {
                let after = self.now[*agent].last();
                let to = (*agent > 0).then(|| agent_id(*agent));
                json!({ "t": "post", "d": { "agent": to, "after_message": after, "post": { "text": text, "level": "warn" } } })
            }
            Step::Open(call, by) => {
                let by = by
                    .filter(|by| by != call)
                    .and_then(|by| self.calls[by].as_ref());
                let by = by
                    .filter(|by| by.is_open && !by.is_over)
                    .map(|by| by.id.clone());
                let is_asked = |it: &Called| (0..AGENTS).any(|agent| self.has_call(agent, &it.id));
                if !self.calls[*call].as_ref().is_some_and(is_asked) && by.is_none() {
                    return Vec::new();
                }
                // One that is there runs again, unless it was told.
                let known = self.calls[*call]
                    .as_mut()
                    .filter(|it| by.is_none() && !it.is_nested && !it.is_told);
                let called = match (known, &by) {
                    (Some(known), _) => known,
                    (None, Some(_)) => self.new_call(*call, true),
                    (None, None) => return Vec::new(),
                };
                (called.is_open, called.is_over) = (true, false);
                json!({ "t": "call", "id": called.id, "d": { "op": "opened", "parent": by, "agent": agent_id(0),
                    "tool": "bash", "summary": "a command" } })
            }
            Step::Close(call, text, failed) => {
                let called = self.calls[*call]
                    .as_mut()
                    .filter(|it| it.is_open && !it.is_over);
                let Some(called) = called else {
                    return Vec::new();
                };
                called.is_over = true;
                json!({ "t": "call", "id": called.id, "d": { "op": "ended", "output": { "Plain": { "text": text } },
                    "is_error": failed, "annotation": "2s", "usage": "9 tokens" } })
            }
            Step::Out(call, text) => {
                let called = self.calls[*call]
                    .as_mut()
                    .filter(|it| !it.is_open && !it.is_over);
                let Some(called) = called else {
                    return Vec::new();
                };
                called.is_over = true;
                json!({ "t": "out", "id": called.id, "d": { "Plain": { "text": text } } })
            }
            Step::Move(agent, job, call) => {
                let running =
                    |it: &&Called| it.is_open && !it.is_over && !it.is_nested && !it.is_told;
                let is_job = |id: &str| self.moved.contains(id);
                let called = self.calls[*call]
                    .as_ref()
                    .filter(running)
                    .filter(|it| !is_job(&it.id));
                let Some(Called { id: call, .. }) = called.cloned() else {
                    return Vec::new();
                };
                self.moved.insert(call.clone());
                let call = json!({ "tool_use_id": call, "tool": "bash", "summary": "s" });
                self.named += 1;
                let moved = id(900_000 + self.named);
                self.jobs.insert((*agent, *job), (moved, false));
                let change =
                    json!({ "kind": "background_call", "id": moved, "op": "moved", "call": call });
                self.state(Some(*agent), 0, change)
            }
            Step::Finish(agent, job, text) => {
                let Some((job, is_over)) = self.jobs.get_mut(&(*agent, *job)) else {
                    return Vec::new();
                };
                *is_over = true;
                let result = json!({ "status": "finished", "text": text });
                let change = json!({ "kind": "background_call", "id": job, "op": "finished", "result": result });
                self.state(Some(*agent), 0, change)
            }
            Step::Deliver(agent, job) => {
                let Some((job, true)) = self.jobs.get(&(*agent, *job)).copied() else {
                    return Vec::new();
                };
                let change = json!({ "kind": "background_call", "id": job, "op": "delivered" });
                self.state(Some(*agent), 0, change)
            }
            Step::Title(title) => json!({ "t": "title", "title": title }),
            Step::Spend(tokens) => {
                let model = |id: &str, input: u32| {
                    json!({ "provider": "mock", "id": id, "input": input, "output": 1, "cache_creation": 0,
                        "cache_read": 0, "cost": 0.25 })
                };
                json!({ "t": "usage", "token_usage": { "input_tokens": tokens, "output_tokens": 2 },
                    "usage_by_model": [model("small", *tokens), model("large", tokens + 1)] })
            }
            Step::Plan(agent, written, picked) => {
                let entry =
                    json!({ "path": "/tmp/plan.md", "written": written, "model_picked": picked });
                let value = json!({ agent_id(*agent).to_string(): entry });
                self.state(
                    None,
                    0,
                    json!({ "kind": "plugin", "key": "plan/state", "version": 1, "value": value }),
                )
            }
            Step::Draft(agent, text) => {
                json!({ "t": "draft", "agent": agent_id(*agent), "text": text })
            }
            Step::Group(steps) => {
                let records: Vec<Value> =
                    steps.iter().flat_map(|step| self.records(step)).collect();
                return match records.len() {
                    0 | 1 => records,
                    _ => vec![json!({ "t": "group", "records": records })],
                };
            }
        };
        vec![record]
    }

    /// The history of an agent is what it has now, and these.
    fn rewritten(&mut self, agent: usize, said: &[Said]) -> Value {
        for said in said {
            let message = self.message(agent, said);
            self.add(agent, message);
        }
        let ids = &self.now[agent];
        let messages: Vec<&Value> = ids.iter().map(|id| &self.bodies[id]).collect();
        json!({ "t": "compaction", "agent": agent_id(agent), "messages": messages, "ids": ids })
    }
}

fn header() -> Value {
    json!({ "t": "header", "v": 4, "id": id(0), "model": { "provider": "mock", "id": "slow" }, "cwd": "/tmp",
        "created_at": 1 })
}

fn journals() -> Vec<Vec<Value>> {
    let mut runner = TestRunner::deterministic();
    let steps = vec(step(), 0..MOST_STEPS);
    let journals = (0..JOURNALS).map(|_| {
        let steps = steps.new_tree(&mut runner).unwrap().current();
        let mut writer = Writer::default();
        let mut records = vec![header(), writer.agent(0, None)];
        records.extend(steps.iter().flat_map(|step| writer.records(step)));
        records
    });
    journals.collect()
}

const HEAD: Head = Head {
    log_version: Some(1),
    next_ord: None,
};

fn stored(records: &[Value], from: usize) -> impl Iterator<Item = News> {
    let numbered = records.iter().enumerate().skip(from);
    numbered.map(|(ord, record)| JournalMessage::Stored {
        ord: Some(ord as u64),
        record: record.clone(),
    })
}

fn head(records: usize) -> News {
    JournalMessage::CaughtUp(Head {
        next_ord: Some(records as u64),
        ..HEAD
    })
}

/// The store has a record in another form than the one that is sent when it happens.
fn live(record: &Value) -> News {
    JournalMessage::Live(decode_log_record(record.clone()))
}

/// All at once, as after opening a session.
fn at_once(records: &[Value]) -> Vec<News> {
    let start = JournalMessage::Start { after_ord: None };
    [start]
        .into_iter()
        .chain(stored(records, 0))
        .chain([head(records.len())])
        .collect()
}

/// The end comes live, and is saved.
fn followed(records: &[Value], known: usize) -> Vec<News> {
    let mut news = at_once(&records[..known]);
    news.extend(records[known..].iter().map(live));
    if let Some(ord) = records
        .len()
        .checked_sub(1)
        .filter(|_| known < records.len())
    {
        news.push(JournalMessage::Saved {
            ord: ord as u64,
            later: 0,
        });
    }
    news
}

/// The link was lost, and the next replay begins where the client was.
fn went_on(records: &[Value], known: usize) -> Vec<News> {
    let mut news = at_once(&records[..known]);
    news.push(JournalMessage::Start {
        after_ord: Some(known as u64 - 1),
    });
    news.extend(stored(records, known));
    news.push(head(records.len()));
    news
}

/// The link was lost while the replay came, and with records on their way that were never saved.
fn began_anew(records: &[Value], known: usize) -> Vec<News> {
    let mut news = at_once(&records[..2]);
    news.extend(records[2..known.max(2)].iter().map(live));
    news.push(JournalMessage::Start { after_ord: None });
    news.extend(stored(records, 0).take(known / 2));
    news.extend(at_once(records));
    news
}

/// The smallest journal for each kind of difference that nobody knows of yet.
#[derive(Default)]
struct New(BTreeMap<String, (usize, String)>);

impl New {
    fn look(&mut self, name: &str, journal: &[News], known: &[&str]) {
        for (kind, (fact, own, typed)) in compare(journal) {
            let is_known = known.contains(&kind.as_str());
            let is_smaller = |(size, _): &(usize, String)| journal.len() < *size;
            if is_known || !self.0.get(&kind).is_none_or(is_smaller) {
                continue;
            }
            let lines = journal.iter().map(|it| match it {
                JournalMessage::Stored { record, .. } | JournalMessage::Live(record) => {
                    record.to_string()
                }
                other => format!("{other:?}"),
            });
            let lines: Vec<String> = lines.collect();
            let told = format!(
                "{name}\n{fact}\n  here  {own}\n  typed {typed}\n{}",
                lines.join("\n")
            );
            self.0.insert(kind, (journal.len(), told));
        }
    }

    fn assert_none(&self) {
        let told = self
            .0
            .iter()
            .map(|(kind, (_, told))| format!("== {kind}: {told}\n"));
        assert!(self.0.is_empty(), "{}", told.collect::<String>());
    }
}

/// As makima writes a session anew, also one of an old version. `None` for one that it does not load.
fn copy(records: &[Value]) -> Option<Vec<Value>> {
    let loaded = load_values::<Typed, TokenUsage, ToolOutput>(records.to_vec(), "a copy").ok()?;
    let copy = full_records(&loaded).unwrap();
    let records = copy
        .iter()
        .map(|it| serde_json::from_str(&it.payload).unwrap());
    Some(records.collect())
}

#[test]
fn random_journals_read_the_same_typed() {
    let mut new = New::default();
    for (number, records) in journals().iter().enumerate() {
        let known = 2 + number % (records.len() - 1);
        for (way, news) in [
            ("at once", at_once(records)),
            ("followed", followed(records, known)),
            ("went on", went_on(records, known)),
            ("began anew", began_anew(records, known)),
        ] {
            new.look(&format!("{way} {number}"), &news, &KNOWN_IN_ANY);
        }
        let copy = at_once(&copy(records).unwrap());
        new.look(
            &format!("a copy of {number}"),
            &copy,
            &KNOWN.map(|(kind, _)| kind),
        );
    }
    new.assert_none();
}

fn read_news(line: &str) -> News {
    let line: Value = serde_json::from_str(line).unwrap();
    let ord = line["ord"].as_u64();
    match line["kind"].as_str().unwrap() {
        "start" => JournalMessage::Start { after_ord: ord },
        "stored" => JournalMessage::Stored {
            ord,
            record: line["record"].clone(),
        },
        "live" => JournalMessage::Live(line["record"].clone()),
        "saved" => JournalMessage::Saved {
            ord: ord.unwrap(),
            later: line["later"].as_u64().unwrap_or_default(),
        },
        _ => JournalMessage::CaughtUp(Head {
            log_version: line["log_version"]
                .as_u64()
                .map(|it| u32::try_from(it).unwrap()),
            next_ord: ord,
        }),
    }
}

#[test]
fn recorded_journals_read_the_same_typed() {
    let Some(folder) = env::var_os(JOURNALS_ENV) else {
        return;
    };
    let known_kinds = KNOWN.map(|(kind, _)| kind);
    let mut new = New::default();
    for entry in fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let name = path.display().to_string();
        let text = fs::read_to_string(&path).unwrap();
        let news: Vec<News> = text.lines().map(read_news).collect();
        let records = news.iter().filter_map(|it| match it {
            JournalMessage::Stored { record, .. } => Some(record.clone()),
            _ => None,
        });
        let records: Vec<Value> = records.collect();
        // Tests write some that makima refuses.
        let Some(copy) = copy(&records).filter(|_| names_all(&records)) else {
            continue;
        };
        new.look(&name, &news, &known_kinds);
        new.look(&format!("a copy of {name}"), &at_once(&copy), &known_kinds);
        let written = records.iter().rposition(|it| it["t"] == "meta");
        let written = written.map_or(records.len(), |at| at + 1);
        for known in (written..=records.len()).filter(|known| names_all(&records[..*known])) {
            new.look(
                &format!("{name} followed from {known}"),
                &followed(&records, known),
                &known_kinds,
            );
            new.look(
                &format!("{name} went on from {known}"),
                &went_on(&records, known),
                &known_kinds,
            );
        }
    }
    new.assert_none();
}

// The differences that there are, each in a small journal

fn begun(turn: TurnId, after: Option<MakimaId>, since: u64, seq: u64) -> Value {
    let change = json!({ "kind": "turn_input", "turn": turn, "input": null, "after_message": after,
        "policy_generation": since });
    json!({ "t": "state", "d": Writer::changed(seq, Some(0), 0, change) })
}

fn admitted(turn: TurnId, since: u64, seq: u64) -> Value {
    let change = json!({ "kind": "admitted", "turn": turn, "origin": "user" });
    json!({ "t": "state", "d": Writer::changed(seq, Some(0), since, change) })
}

fn said_by(is_answer: bool, number: usize) -> Value {
    let role = if is_answer { "assistant" } else { "user" };
    let content = json!([{ "type": "text", "text": "text" }]);
    json!({ "t": "msg", "id": id(number), "agent": agent_id(0), "d": { "role": role, "content": content } })
}

fn setup(model: u64, since: u64, seq: u64) -> Value {
    let mut writer = Writer {
        seq: seq - 1,
        met: [0].into(),
        ..Writer::default()
    };
    let mut record = writer.records(&Step::Configure(0, model, false)).remove(0);
    record["d"]["generation"] = json!(since);
    record
}

/// `!command` leaves context for the next prompt, and that one is admitted by its input alone.
fn after_a_command() -> Vec<Value> {
    let context = json!({ "kind": "preamble", "id": id(90), "message": "I ran: $ ls" });
    let input = json!({ "kind": "turn_input", "turn": turn_id(2), "input": { "message": "text" },
        "preambles": [id(90)] });
    vec![
        setup(1, 1, 2),
        admitted(turn_id(1), 1, 3),
        begun(turn_id(1), None, 1, 4),
        said_by(false, 11),
        said_by(true, 12),
        setup(2, 2, 5),
        json!({ "t": "state", "d": Writer::changed(6, Some(0), 2, context) }),
        json!({ "t": "state", "d": Writer::changed(7, Some(0), 2, input) }),
        begun(turn_id(2), Some(id(12)), 2, 8),
        said_by(false, 13),
        said_by(true, 14),
    ]
}

/// The user chose another model while the prompt waited.
fn after_waiting() -> Vec<Value> {
    vec![
        setup(1, 1, 2),
        admitted(turn_id(1), 1, 3),
        setup(2, 2, 4),
        begun(turn_id(1), None, 2, 5),
        said_by(false, 11),
        said_by(true, 12),
    ]
}

/// A generation can stand for two setups, before and after a restart.
fn after_a_restart() -> Vec<Value> {
    vec![
        setup(1, 1, 2),
        admitted(turn_id(1), 1, 3),
        begun(turn_id(1), None, 1, 4),
        said_by(false, 11),
        said_by(true, 12),
        setup(2, 1, 5),
    ]
}

fn titled_in_a_copy() -> Vec<Value> {
    vec![json!({ "t": "meta", "title": "a title", "token_usage": {}, "updated_at": 1 })]
}

/// A plugin posted something, and the user went back to the prompt behind that.
fn rewound_to_behind_a_post() -> Vec<Value> {
    let post =
        json!({ "d": { "after_message": id(12), "post": { "text": "of a plugin" } }, "t": "post" });
    let fork = json!({ "t": "fork", "agent": agent_id(0), "target": id(12), "note_id": id(98), "note": NOTE,
        "conversation": { "id": "conversation" } });
    vec![
        said_by(false, 11),
        said_by(true, 12),
        post,
        said_by(false, 13),
        said_by(true, 14),
        fork,
    ]
}

/// In a copy the messages come first, and here a subagent spoke first.
fn post_in_a_copy() -> Vec<Value> {
    let mut writer = Writer {
        seq: 5,
        met: [0].into(),
        ..Writer::default()
    };
    let mut child = said_by(false, 11);
    child["agent"] = json!(agent_id(1));
    let post = json!({ "text": "of the main agent" });
    let post = json!({ "t": "post", "d": { "after_message": id(12), "post": post } });
    vec![
        header(),
        child,
        said_by(false, 12),
        post,
        writer.agent(0, None),
        writer.agent(1, None),
    ]
}

fn stopped_before_a_request() -> Vec<Value> {
    let mut writer = Writer {
        seq: 10,
        met: [0].into(),
        ..Writer::default()
    };
    writer.turns.insert((0, 0), turn_id(1));
    let mut ended = writer.records(&Step::End(0, 0, End::NeverRan, 0)).remove(0);
    ended["d"]["change"]["result"]["duration_ms"] = json!(5);
    vec![
        admitted(turn_id(1), 0, 2),
        begun(turn_id(1), None, 0, 3),
        said_by(false, 11),
        ended,
    ]
}

fn sized_in_a_copy() -> Vec<Value> {
    let mut writer = Writer {
        seq: 10,
        met: [0].into(),
        ..Writer::default()
    };
    writer.turns.insert((0, 0), turn_id(1));
    let ended = writer.records(&Step::End(0, 0, End::Done, 9)).remove(0);
    let meta = json!({ "t": "meta", "title": DEFAULT_TITLE, "token_usage": {}, "updated_at": 1 });
    vec![admitted(turn_id(1), 0, 2), said_by(false, 11), ended, meta]
}

fn of_the_main_agent(records: Vec<Value>) -> Vec<Value> {
    if records[0]["t"] == "header" {
        return records;
    }
    let begin = [header(), Writer::default().agent(0, None)];
    begin.into_iter().chain(records).collect()
}

/// What was wrong once.
#[test_case(after_a_command() ; "a prompt after a command and a switch of the model")]
#[test_case(after_waiting() ; "a switch of the model while a prompt waited")]
#[test_case(after_a_restart() ; "another model after a restart")]
#[test_case(titled_in_a_copy() ; "the title of a copy")]
#[test_case(sized_in_a_copy() ; "the size of the context in a copy")]
#[test_case(rewound_to_behind_a_post() ; "a rewind to the prompt behind a post")]
fn nothing_differs(records: Vec<Value>) {
    let found = compare(&at_once(&of_the_main_agent(records)));
    assert!(found.is_empty(), "{found:?}");
}

/// One that is mended does not belong in [`KNOWN`] any more.
#[test_case("posts", post_in_a_copy() ; "a post in a copy where a subagent spoke first")]
#[test_case("last end", stopped_before_a_request() ; "a stop before the first request")]
fn a_known_difference_is_still_there(kind: &str, records: Vec<Value>) {
    assert!(KNOWN.iter().any(|(known, _)| *known == kind));
    let found = compare(&at_once(&of_the_main_agent(records)));
    assert!(found.contains_key(kind), "{found:?}");
}

/// This crate goes on without what it cannot read, and the typed reader takes nothing of such a journal.
#[test_case(&json!({ "t": "from_the_future" }) ; "a kind that is unknown")]
#[test_case(&json!({ "t": "msg" }) ; "a record that is cut off")]
#[test_case(&json!({ "t": "msg", "agent": agent_id(0), "d": { "role": "assistant",
    "content": [{ "type": "from_the_future" }] } }) ; "a block that is unknown")]
#[test_case(&json!({ "t": "group", "records": [] }) ; "a group of nothing")]
#[test_case(&json!({ "t": "fork", "agent": agent_id(0), "target": id(99), "note_id": id(98), "note": NOTE,
    "conversation": { "id": "conversation" } }) ; "a rewind to nowhere")]
fn only_the_typed_reader_refuses(record: &Value) {
    let records = of_the_main_agent(vec![record.clone(), said_by(false, 11)]);
    let found = compare(&at_once(&records));
    assert!(found.contains_key(REFUSED), "{found:?}");
    let mut client = Client::default();
    at_once(&records).iter().for_each(|news| client.hear(news));
    assert_eq!(client.journal.len(&agent_id(0).to_string()), 1);
}
