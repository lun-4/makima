//! Stands in for the worker of a fixture. A test hands the app an event, or a session that was saved,
//! and the client's session hears the lines that a worker writes for it, with the records that belong to
//! them before.

use std::collections::{HashMap, HashSet};
use std::mem;

use makima_agent::{AgentEvent, AgentId, Envelope, SubagentInfo, ToolDoneEvent, ToolStartEvent};
use makima_domain::id::MakimaId;
use makima_lua::Passed;
use makima_lua::test_support::event_line;
use makima_protocol::method::{JOURNAL, JOURNAL_START};
use makima_providers::Message;
use makima_storage::sessions::full_records;
use serde::Serialize;
use serde_json::{Value, json};

use crate::app::App;

#[derive(Default)]
pub(crate) struct StandIn {
    /// Tests with a worker of their own have none.
    pub(crate) is_on: bool,
    /// What an agent said since its last record.
    said: HashMap<AgentId, Vec<Value>>,
    known: HashSet<AgentId>,
    /// By the call that started them.
    children: HashMap<String, AgentId>,
    /// Calls that left their turn.
    moved: Vec<(AgentId, String)>,
    /// All that it wrote itself, for when the session begins anew.
    records: Vec<Value>,
}

fn add_text(blocks: &mut Vec<Value>, kind: &str, key: &str, text: &str) {
    if let Some(block) = blocks.last_mut().filter(|block| block["type"] == kind) {
        let known = block[key].as_str().unwrap_or_default();
        block[key] = format!("{known}{text}").into();
    } else {
        blocks.push(json!({ "type": kind, key: text }));
    }
}

fn message(agent: AgentId, role: &str, content: impl Serialize) -> Value {
    json!({ "t": "msg", "id": MakimaId::generate(), "agent": agent, "d": { "role": role, "content": content } })
}

fn job(agent: AgentId, call: &str, mut change: Value) -> Value {
    change["kind"] = "background_call".into();
    change["id"] = call.into();
    json!({ "t": "state", "d": { "agent": agent, "change": change } })
}

impl StandIn {
    fn rewrite(&mut self, agent: AgentId, messages: &[Message]) {
        let id = json!(agent);
        self.records
            .retain(|it| it["agent"] != id || it["t"] != "msg");
        self.records.extend(messages.iter().map(|message| {
            json!({ "t": "msg", "id": MakimaId::generate(), "agent": agent, "d": message })
        }));
    }

    fn records_of(
        &mut self,
        root: Option<AgentId>,
        agent: AgentId,
        envelope: &Envelope,
    ) -> Vec<Value> {
        let mut records = Vec::new();
        if let Some(SubagentInfo {
            parent_agent_id,
            parent_tool_use_id,
            name,
            ..
        }) = &envelope.subagent
            && self.known.insert(agent)
        {
            let parent = parent_agent_id.or(root);
            self.children.insert(parent_tool_use_id.clone(), agent);
            records.push(
                json!({ "t": "agent", "d": { "id": agent, "parent": parent, "label": name } }),
            );
        }
        // An agent whose work is over has saved all that it said.
        if let AgentEvent::ToolDone(done) = &envelope.event
            && let Some(child) = self.children.get(&done.call.id)
            && let Some(said) = self.said.remove(child)
            && !said.is_empty()
        {
            records.push(message(*child, "assistant", said));
        }
        let said = self.said.entry(agent).or_default();
        match &envelope.event {
            AgentEvent::TextDelta { text } => add_text(said, "text", "text", text),
            AgentEvent::ThinkingDelta { text } => add_text(said, "thinking", "thinking", text),
            AgentEvent::ToolStart(start) => {
                let ToolStartEvent {
                    call,
                    tool,
                    summary,
                    raw_input,
                    children,
                    ..
                } = &**start;
                let input = raw_input.clone().unwrap_or_else(|| json!({}));
                let opened = json!({ "op": "opened", "parent": call.parent, "tool": tool,
                    "summary": summary, "input": input, "children": children });
                if call.parent.is_none() {
                    said.push(
                        json!({ "type": "tool_use", "id": call.id, "name": tool, "input": input }),
                    );
                    records.push(message(agent, "assistant", mem::take(said)));
                }
                records.push(json!({ "t": "call", "id": call.id, "d": opened }));
            }
            AgentEvent::ToolDone(done) => {
                let ToolDoneEvent {
                    call,
                    output,
                    is_error,
                    annotation,
                    ..
                } = &**done;
                let ended = json!({ "op": "ended", "is_error": is_error, "annotation": annotation, "output": output });
                records.push(json!({ "t": "call", "id": call.id, "d": ended }));
                if call.parent.is_none() {
                    let result = json!({ "type": "tool_result", "tool_use_id": call.id,
                        "content": output.as_text(), "is_error": is_error });
                    records.push(message(agent, "user", [result]));
                }
            }
            AgentEvent::TurnComplete(turn) => {
                said.clear();
                let content = turn.message.content.iter();
                // A call has its record since it began.
                let content = content.filter_map(|block| serde_json::to_value(block).ok());
                let content: Vec<Value> = content.filter(|it| it["type"] != "tool_use").collect();
                if !content.is_empty() {
                    records.push(message(agent, "assistant", content));
                }
            }
            AgentEvent::TurnOutcome(outcome) => {
                let said = mem::take(said);
                if !said.is_empty() {
                    records.push(message(agent, "assistant", said));
                }
                let change = json!({ "kind": "turn", "result": { "outcome": outcome } });
                records.push(json!({ "t": "state", "d": { "agent": agent, "change": change } }));
            }
            AgentEvent::QueueItemConsumed { text, images, .. } => {
                let text = json!({ "type": "text", "text": text });
                let images = images
                    .iter()
                    .map(|source| json!({ "type": "image", "source": source }));
                let content: Vec<Value> = [text].into_iter().chain(images).collect();
                records.push(message(agent, "user", content));
            }
            AgentEvent::ToolMoved { call, .. } => {
                self.moved.push((agent, call.id.clone()));
                let moved = json!({ "op": "moved", "call": { "tool_use_id": call.id } });
                records.push(job(agent, &call.id, moved));
            }
            AgentEvent::SubagentClosed => {
                let said = mem::take(said);
                if !said.is_empty() {
                    records.push(message(agent, "assistant", said));
                }
                let moved = mem::take(&mut self.moved);
                for (of, call) in moved {
                    if of == agent {
                        records.push(job(agent, &call, json!({ "op": "dropped" })));
                    } else {
                        self.moved.push((of, call));
                    }
                }
            }
            AgentEvent::HistoryRewound { history, .. } => {
                said.clear();
                self.rewrite(agent, &history.messages);
            }
            AgentEvent::Post(post) => {
                let agent = envelope.subagent.as_ref().map(|_| agent);
                records.push(json!({ "t": "post", "d": { "agent": agent, "post": post } }));
            }
            _ => {}
        }
        records
    }
}

impl App {
    fn hear_record(&mut self, record: &Value) {
        let params = json!({ "session_id": self.session_key, "live": true, "record": record });
        self.hear_from_stand_in(JOURNAL, &params);
    }

    fn hear_from_stand_in(&mut self, method: &str, params: &Value) {
        let line = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        if let Some(outbox) = self.queue.outbox.as_mut() {
            outbox.hear(Passed::Line(line.to_string()));
        }
    }

    /// The history of an agent is another one now.
    pub(crate) fn stand_in_rewrites(&mut self, agent: AgentId, messages: &[Message]) {
        if self.fixture.stand_in.is_on {
            self.fixture.stand_in.rewrite(agent, messages);
            self.stand_in_replays();
        }
    }

    pub(crate) fn stand_in_says(&mut self, envelope: &Envelope) {
        if !self.fixture.stand_in.is_on {
            return;
        }
        let subagent = envelope.subagent.as_ref().map(|it| it.agent_id);
        let root = self.chats[0].agent_id;
        let Some(agent) = subagent.or(root) else {
            return;
        };
        for record in self.fixture.stand_in.records_of(root, agent, envelope) {
            self.hear_record(&record);
            self.fixture.stand_in.records.push(record);
        }
        if matches!(envelope.event, AgentEvent::HistoryRewound { .. }) {
            self.stand_in_replays();
        }
        if let Some((line, outbox)) =
            event_line(&self.session_key, envelope).zip(self.queue.outbox.as_mut())
        {
            outbox.hear(Passed::Line(line));
        }
        self.follow_outbox();
    }

    /// The session of the fixture is another one now.
    pub(crate) fn stand_in_replays(&mut self) {
        if !self.fixture.stand_in.is_on || self.queue.outbox.is_none() {
            return;
        }
        let records = full_records(&self.session_fixture()).unwrap();
        let start = json!({ "session_id": self.session_key });
        self.hear_from_stand_in(JOURNAL_START, &start);
        for record in records {
            let record = serde_json::from_str(&record.payload).unwrap();
            self.hear_record(&record);
        }
        for record in self.fixture.stand_in.records.clone() {
            self.hear_record(&record);
        }
        if let Some(outbox) = self.queue.outbox.as_mut() {
            outbox.hear(Passed::CaughtUp);
        }
        self.follow_outbox();
    }
}
