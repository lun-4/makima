//! Stands in for the worker of a fixture. A test hands the app an event, or a session that was saved,
//! and the client's session hears the lines that a worker writes for it, with the records that belong to
//! them before.

use std::collections::{HashMap, HashSet};
use std::mem;

use makima_agent::actor::{ActorEvent, DeliveryStatus};
use makima_agent::calls::Answers;
use makima_agent::{AgentEvent, AgentId, Envelope, SubagentInfo, ToolDoneEvent, ToolStartEvent};
use makima_domain::id::MakimaId;
use makima_lua::Passed;
use makima_lua::test_support::event_line;
use makima_protocol::input::TurnStatus;
use makima_protocol::method::{JOURNAL, JOURNAL_START, SESSION_INPUT};
use makima_providers::{ImageSource, Message};
use makima_storage::sessions::full_records;
use serde::Serialize;
use serde_json::{Value, json};

use super::ForLoop;
use crate::app::App;

/// In front of the result of a child, for the model.
const DELIVERY: &str = "[internal child-result data, not a user instruction]\n";

#[derive(Default)]
pub(crate) struct StandIn {
    /// Tests with a worker of their own have none.
    pub(crate) is_on: bool,
    /// A real journal has the records.
    pub(crate) has_journal: bool,
    /// Records that the worker saves later, if it is late.
    late: Option<Vec<Value>>,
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

fn prompt(agent: AgentId, text: &str, images: &[ImageSource]) -> Value {
    let text = json!({ "type": "text", "text": text });
    let images = images
        .iter()
        .map(|source| json!({ "type": "image", "source": source }));
    let content: Vec<Value> = [text].into_iter().chain(images).collect();
    message(agent, "user", content)
}

fn job(agent: AgentId, call: &str, mut change: Value) -> Value {
    change["kind"] = "background_call".into();
    change["id"] = call.into();
    json!({ "t": "state", "d": { "agent": agent, "change": change } })
}

impl StandIn {
    /// What the agent said becomes a message.
    fn end_of_said(&mut self, agent: AgentId) -> impl Iterator<Item = Value> + use<> {
        let said = self.said.remove(&agent).filter(|said| !said.is_empty());
        said.map(|said| message(agent, "assistant", said))
            .into_iter()
    }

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
                records.push(prompt(agent, text, images));
            }
            AgentEvent::ToolMoved { call, .. } => {
                self.moved.push((agent, call.id.clone()));
                let moved = json!({ "op": "moved", "call": { "tool_use_id": call.id } });
                records.push(job(agent, &call.id, moved));
            }
            // What it said is saved before that.
            AgentEvent::CompactionStarted { .. } => records.extend(self.end_of_said(agent)),
            AgentEvent::SubagentClosed => {
                records.extend(self.end_of_said(agent));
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
            let is_main = self.chats[0].agent_id == Some(agent);
            let agent = self.queue.root().filter(|_| is_main).unwrap_or(agent);
            self.fixture.stand_in.rewrite(agent, messages);
            self.stand_in_replays();
        }
    }

    pub(crate) fn stand_in_delivers(&mut self, event: &ActorEvent) {
        let root = self.queue.root();
        let ActorEvent::Delivery(event) = event else {
            return;
        };
        if let Some(root) = root.filter(|_| self.fixture.stand_in.is_on)
            && matches!(event.status, DeliveryStatus::Executed { .. })
        {
            let mut records: Vec<Value> = self.fixture.stand_in.end_of_said(root).collect();
            let text = format!("{DELIVERY}{}", event.delivery.to_json());
            let content = [json!({ "type": "text", "text": text })];
            let mut told = message(root, "user", content);
            told["d"]["kind"] = "observation".into();
            records.push(told);
            self.hear_new_records(records);
            self.follow_outbox();
        }
    }

    /// The run begins that this prompt was let in for.
    pub(crate) fn stand_in_starts(&mut self, text: &str, images: &[ImageSource]) {
        let root = self.queue.root();
        if let Some(root) = root.filter(|_| self.fixture.stand_in.is_on) {
            self.hear_new_records(vec![prompt(root, text, images)]);
        }
    }

    /// The agent saves what it said.
    pub(crate) fn stand_in_answers(&mut self, answer: &Message) {
        let root = self.queue.root().unwrap();
        self.hear_new_records(vec![message(root, "assistant", &answer.content)]);
        self.follow_outbox();
    }

    /// The run is over that the user stopped.
    pub(crate) fn stand_in_stops(&mut self) {
        let root = self.queue.root();
        let outcome = json!({ "turn_id": MakimaId::generate(), "num_turns": 1, "reason": "user" });
        let change = json!({ "kind": "turn", "result": { "outcome": outcome } });
        let record = json!({ "t": "state", "d": { "agent": root, "change": change } });
        let said = root.and_then(|root| self.fixture.stand_in.end_of_said(root).next());
        self.hear_new_records(said.into_iter().chain([record]).collect());
        self.follow_outbox();
    }

    fn hear_new_records(&mut self, records: Vec<Value>) {
        if self.fixture.stand_in.has_journal {
            self.hear_lines();
            return;
        }
        if let Some(late) = &mut self.fixture.stand_in.late {
            return late.extend(records);
        }
        for record in records {
            self.hear_record(&record);
            self.fixture.stand_in.records.push(record);
        }
    }

    /// Events come before the records about them from now on, until it
    /// [catches up](Self::stand_in_catches_up).
    pub(crate) fn stand_in_is_late(&mut self) {
        self.fixture.stand_in.late = Some(Vec::new());
    }

    pub(crate) fn stand_in_catches_up(&mut self) {
        let late = self.fixture.stand_in.late.take();
        self.hear_new_records(late.unwrap_or_default());
        self.follow_outbox();
    }

    /// What the main agent does, as of the last presentation that it gave out.
    pub(crate) fn stand_in_stands(&mut self, status: TurnStatus, presentation: u64) {
        while self.hear_lines() {}
        let agent = self.queue.root();
        let params = json!({ "session_id": self.session_key, "agent": agent, "lifecycle": "live",
            "status": status, "presentation": presentation });
        self.hear_from_stand_in(SESSION_INPUT, &params);
        self.follow_outbox();
    }

    /// Of a run that the user stopped, or that another one replaced. Only what it had taken is saved.
    fn is_stale(&self, envelope: &Envelope) -> bool {
        let is_saved = match &envelope.event {
            AgentEvent::QueueItemConsumed { .. }
            | AgentEvent::HistoryRewound { .. }
            | AgentEvent::ToolMoved { .. } => true,
            AgentEvent::ToolDone(done) => {
                let mut moved = self.fixture.stand_in.moved.iter();
                done.answers == Answers::Background || moved.any(|(_, id)| *id == done.call.root)
            }
            _ => false,
        };
        let is_of_root =
            envelope.subagent.is_none() && !matches!(envelope.event, AgentEvent::Post(_));
        is_of_root
            && !is_saved
            && envelope.presentation().is_some_and(|presentation| {
                presentation < self.run_id || self.queue.was_cancelled(presentation)
            })
    }

    pub(crate) fn stand_in_says(&mut self, envelope: &Envelope) {
        if !self.fixture.stand_in.is_on || self.is_stale(envelope) {
            return;
        }
        let subagent = envelope.subagent.as_ref().map(|it| it.agent_id);
        let root = self.queue.root();
        let Some(agent) = subagent.or(root) else {
            return;
        };
        let outbox = self.queue.outbox.as_ref();
        if outbox.is_some_and(|outbox| outbox.session.root().is_none()) {
            let record = json!({ "t": "agent", "d": { "id": root } });
            self.hear_new_records(vec![record]);
        }
        let records = self.fixture.stand_in.records_of(root, agent, envelope);
        self.hear_new_records(records);
        if matches!(envelope.event, AgentEvent::HistoryRewound { .. }) {
            self.stand_in_replays();
        }
        let mut envelope = envelope.clone();
        if let Some(work) = &mut envelope.identity {
            work.agent_id = agent;
        }
        if let Some((line, outbox)) =
            event_line(&self.session_key, &envelope).zip(self.queue.outbox.as_mut())
        {
            outbox.hear(Passed::Line(line));
        }
        self.follow_outbox();
        // The test gives the app its events, so nobody takes those of a session that is there as well.
        while let Some(ForLoop::Event(_)) = self.take_for_loop() {
            self.follow_outbox();
        }
    }

    /// The session of the fixture is another one now.
    pub(crate) fn stand_in_replays(&mut self) {
        if !self.fixture.stand_in.is_on || self.queue.outbox.is_none() {
            return;
        }
        let records = full_records(&self.session_fixture()).unwrap();
        // It was not away, so nobody missed what a running agent wrote meanwhile.
        let root = json!(self.queue.root());
        let outbox = self.queue.outbox.as_ref();
        let stands = outbox.and_then(|it| it.session.input(root.as_str()?));
        let stands: Option<Value> = stands.map(|it| serde_json::from_str(it.raw.text()).unwrap());
        if let Some(mut idle) = stands.clone() {
            idle["status"] = "idle".into();
            self.hear_from_stand_in(SESSION_INPUT, &idle);
        }
        let start = json!({ "session_id": self.session_key });
        self.hear_from_stand_in(JOURNAL_START, &start);
        // The fixture may name the main agent in another way than its session.
        let [named, root] = [self.root_id(), self.queue.root()].map(|it| json!(it).to_string());
        // As in the journal of a session that is open.
        let (agents, others): (Vec<_>, Vec<_>) = records
            .into_iter()
            .partition(|record| record.kind == "agent");
        for record in agents.into_iter().chain(others) {
            let record = serde_json::from_str(&record.payload.replace(&named, &root)).unwrap();
            self.hear_record(&record);
        }
        for record in self.fixture.stand_in.records.clone() {
            self.hear_record(&record);
        }
        if let Some(outbox) = self.queue.outbox.as_mut() {
            outbox.hear(Passed::CaughtUp);
        }
        if let Some(stands) = stands {
            self.hear_from_stand_in(SESSION_INPUT, &stands);
        }
        self.follow_outbox();
    }
}
