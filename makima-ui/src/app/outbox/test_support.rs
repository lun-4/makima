use std::collections::VecDeque;
use std::iter;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use makima_client::Latest;
use makima_domain::LockExt;
use makima_domain::id::AgentId;
use makima_lua::Passed;
use makima_protocol::acp::SESSION_REQUEST_PERMISSION;
use makima_protocol::ask::AnswerKey;
use makima_protocol::method::{
    JOURNAL, MODELS_LIST, QUESTION, QUEUE_REMOVE, SESSION_ADMITTED, SESSION_CONFIG, SESSION_INPUT,
    SESSION_STATE, SHELL_NEWS,
};
use makima_providers::ImageSource;
use serde_json::{Value, json};

use super::{Lines, Outbox};
use crate::app::App;
use crate::components::input::Submission;

const REFUSED_CODE: i64 = -32_000;
const PRESENTATION: u64 = 1;

/// The worker's end of an outbox, played by a test. Nothing is answered before the test does it.
pub(crate) struct FarEnd {
    written: flume::Receiver<(String, u64)>,
    passed: flume::Sender<Passed>,
    meanwhile: Arc<Mutex<VecDeque<Passed>>>,
    link: u64,
}

struct NearEnd {
    written: flume::Sender<(String, u64)>,
    passed: flume::Receiver<Passed>,
    /// Comes only while the client waits for an answer.
    meanwhile: Arc<Mutex<VecDeque<Passed>>>,
    /// Of the session that is there as well. It goes on to say how its agents stand.
    session: Option<Box<dyn Lines>>,
}

impl NearEnd {
    fn state(&self) -> Option<Passed> {
        const STATES: [&str; 4] = [SESSION_INPUT, SESSION_CONFIG, SESSION_STATE, MODELS_LIST];
        let session = self.session.as_ref()?;
        let mut passed = iter::from_fn(|| session.try_next().ok());
        passed.find(|passed| {
            let Passed::Line(line) = passed else {
                return false;
            };
            let line: Value = serde_json::from_str(line).unwrap();
            line["method"]
                .as_str()
                .is_some_and(|it| STATES.contains(&it))
        })
    }
}

impl Lines for NearEnd {
    fn last_id(&self) -> i64 {
        0
    }

    fn write(&self, line: String, link: u64) {
        let _ = self.written.send((line, link));
    }

    fn try_next(&self) -> Result<Passed, flume::TryRecvError> {
        self.state().map_or_else(|| self.passed.try_recv(), Ok)
    }

    fn next_soon(&self, _: Instant) -> Option<Passed> {
        let passed = self.passed.try_recv().ok();
        passed.or_else(|| self.meanwhile.lock_unpoisoned().pop_front())
    }
}

fn blocks(images: &[ImageSource]) -> Vec<Value> {
    let blocks = images.iter().map(|image| {
        json!({ "type": "image", "data": &*image.data, "mimeType": image.media_type.mime() })
    });
    blocks.collect()
}

fn told(method: &str, params: &Value) -> Passed {
    let line = json!({ "jsonrpc": "2.0", "method": method, "params": params });
    Passed::Line(line.to_string())
}

/// What the worker would say again of these agents and the session.
fn states_of(outbox: &Outbox, agents: &[AgentId]) -> Vec<Passed> {
    let raw = |it: Latest<'_>| serde_json::from_str::<Value>(it.raw.text()).unwrap();
    let session = &outbox.session;
    let mut states = Vec::new();
    for agent in agents {
        let id = agent.to_string();
        if let Some(config) = session.config(&id).map(raw) {
            let config = json!({ "agent": agent, "config": config });
            states.push(told(SESSION_CONFIG, &config));
        }
        states.extend(session.input(&id).map(|it| told(SESSION_INPUT, &raw(it))));
    }
    states.extend(session.shared().map(|it| told(SESSION_STATE, &raw(it))));
    states.extend(session.models().map(|it| told(MODELS_LIST, &raw(it))));
    states
}

impl App {
    /// From now on a test answers what this client sends.
    pub(crate) fn far_end(&mut self) -> FarEnd {
        self.far_end_over(0)
    }

    /// Over the connection with this number.
    pub(crate) fn far_end_over(&mut self, link: u64) -> FarEnd {
        let (written, asked) = flume::unbounded();
        let (passed, heard) = flume::unbounded();
        let meanwhile = Arc::default();
        let before = self.queue.outbox.take();
        let agents = self.chats.iter().filter_map(|chat| chat.agent_id);
        let agents: Vec<AgentId> = agents.chain(self.queue.root()).collect();
        for state in before.iter().flat_map(|outbox| states_of(outbox, &agents)) {
            let _ = passed.send(state);
        }
        let near = NearEnd {
            session: before.map(|outbox| outbox.lines),
            written,
            passed: heard,
            meanwhile: Arc::clone(&meanwhile),
        };
        if link > 0 {
            let _ = passed.send(Passed::Back(link));
        }
        let id = self.state.id.to_string();
        self.queue.outbox = Some(Outbox::new(id, Box::new(near)));
        FarEnd {
            written: asked,
            passed,
            meanwhile,
            link,
        }
    }

    /// Hears what came. What happened is shown later, in its turn.
    pub(crate) fn hear_unshown(&mut self) {
        if let Some(outbox) = &mut self.queue.outbox {
            outbox.hear_all();
        }
    }

    /// Goes on with what was heard and at most one more line, and gives that back.
    pub(crate) fn hear_next(&mut self) -> Option<Value> {
        let outbox = self.queue.outbox.as_mut()?;
        let line = outbox.lines.try_next().ok().map(|passed| {
            let line = match &passed {
                Passed::Line(line) => serde_json::from_str(line).unwrap(),
                _ => Value::Null,
            };
            outbox.hear(passed);
            line
        });
        self.follow_outbox();
        self.show_asks();
        line
    }

    pub(crate) fn runs_command(&self) -> bool {
        let outbox = self.queue.outbox.as_ref();
        outbox.is_some_and(|outbox| outbox.session.has_commands())
    }

    /// Whether a stop of {agent} waits for its answer.
    pub(crate) fn is_stopping(&self, agent: AgentId) -> bool {
        let outbox = self.queue.outbox.as_ref();
        outbox.is_some_and(|outbox| outbox.session.is_stopping(&agent.to_string()))
    }

    /// The agent of a chat.
    pub(crate) fn agent_in(&self, chat: Option<AgentId>) -> AgentId {
        chat.or(self.chats[0].agent_id).expect("the root is known")
    }
}

impl FarEnd {
    /// The newest request of this kind, and nothing before it is looked at again.
    pub(crate) fn asked(&self, method: &str) -> Option<i64> {
        let lines = self
            .written
            .try_iter()
            .filter(|(_, link)| *link == self.link);
        let asked = lines.filter_map(|(line, _)| {
            let line: Value = serde_json::from_str(&line).unwrap();
            (line["method"] == method).then(|| line["id"].as_i64())?
        });
        asked.last()
    }

    /// The methods of what the client wrote, which is not looked at again.
    pub(crate) fn methods(&self) -> Vec<String> {
        let lines = self.written.try_iter();
        let methods = lines.filter_map(|(line, _)| {
            let line: Value = serde_json::from_str(&line).unwrap();
            line["method"].as_str().map(str::to_owned)
        });
        methods.collect()
    }

    fn says(&self, line: &Value) {
        let _ = self.passed.send(Passed::Line(line.to_string()));
    }

    pub(crate) fn answers(&self, request: i64, result: &Value) {
        self.says(&json!({ "jsonrpc": "2.0", "id": request, "result": result }));
    }

    pub(crate) fn refuses(&self, request: i64, reason: &str) {
        let error = json!({ "code": REFUSED_CODE, "message": reason });
        self.says(&json!({ "jsonrpc": "2.0", "id": request, "error": error }));
    }

    fn tells(&self, method: &str, params: &Value) {
        self.says(&json!({ "jsonrpc": "2.0", "method": method, "params": params }));
    }

    pub(crate) fn records(&self, record: &Value) {
        self.tells(JOURNAL, &json!({ "live": true, "record": record }));
    }

    pub(crate) fn admits(&self, request: i64, agent: AgentId) {
        let admission = json!({ "presentation": PRESENTATION, "starting": false });
        let outcome = json!({ "admitted": admission });
        let admitted = json!({ "request": request, "agent": agent, "outcome": outcome });
        self.tells(SESSION_ADMITTED, &admitted);
    }

    /// How the command {id} of the user ended, or what it says until then.
    pub(crate) fn tells_of_shell(&self, id: &str, news: &Value) {
        self.tells(
            SHELL_NEWS,
            &json!({ "session_id": "", "id": id, "news": news }),
        );
    }

    /// The agent was stopped before it took a message.
    pub(crate) fn drops(&self, request: i64) {
        let meta = json!({ "dropped": true });
        self.answers(
            request,
            &json!({ "stopReason": "cancelled", "_meta": meta }),
        );
    }

    /// Only {text} waits for {agent}, under this id.
    pub(crate) fn queues(&self, agent: AgentId, id: u64, text: &str) {
        let entry = json!({ "id": { "submission": id }, "type": "message", "text": text });
        self.tells(
            SESSION_INPUT,
            &json!({ "agent": agent, "status": "running", "presentation": PRESENTATION, "queue": [entry] }),
        );
    }

    /// The answer to whoever takes this out of the queue, if it was still there.
    pub(crate) fn gives_back(&self, request: i64, removed: Option<&Submission>) {
        let result = removed.map_or_else(
            || json!({}),
            |Submission { text, images }| {
                let entry = json!({ "id": { "submission": 1 }, "type": "message", "text": text });
                json!({ "removed": entry, "images": blocks(images) })
            },
        );
        self.answers(request, &result);
    }

    /// An agent asks the user something, with this request.
    pub(crate) fn asks(&self, session: &str, request: &str, ask: &AnswerKey) {
        let options = [json!({ "label": "yes" }), json!({ "label": "no" })];
        let question = json!({ "question": "Go on?", "header": "Go on", "options": options });
        let params =
            json!({ "session_id": session, "ask": ask, "id": "call", "questions": [question] });
        self.says(
            &json!({ "jsonrpc": "2.0", "id": request, "method": QUESTION, "params": params }),
        );
    }

    /// A permission is asked for, for a tool that has no readable name.
    pub(crate) fn asks_unreadably(&self, session: &str, request: &str, ask: &AnswerKey) {
        let meta = json!({ "ask": ask, "tool": "", "scopes": [] });
        let params = json!({ "sessionId": session, "_meta": meta });
        let method = SESSION_REQUEST_PERMISSION;
        self.says(&json!({ "jsonrpc": "2.0", "id": request, "method": method, "params": params }));
    }

    /// Whether the client refused {request}. What it wrote before is not looked at again.
    pub(crate) fn has_refusal(&self, request: &str) -> bool {
        self.written.try_iter().any(|(line, _)| {
            let line: Value = serde_json::from_str(&line).unwrap();
            line["id"] == request && line.get("error").is_some()
        })
    }

    /// Whether the client answered {request}. What it wrote before is not looked at again.
    pub(crate) fn has_answer(&self, request: &str) -> bool {
        self.written.try_iter().any(|(line, link)| {
            let line: Value = serde_json::from_str(&line).unwrap();
            link == self.link && line["id"] == request && line.get("result").is_some()
        })
    }

    pub(crate) fn asked_to_give_back(&self) -> Option<i64> {
        self.asked(QUEUE_REMOVE)
    }

    /// As [`Self::refuses`], while the client waits for the answer to what it sends next.
    pub(crate) fn refuses_meanwhile(&self, request: i64, reason: &str) {
        let error = json!({ "code": REFUSED_CODE, "message": reason });
        let line = json!({ "jsonrpc": "2.0", "id": request, "error": error });
        let mut meanwhile = self.meanwhile.lock_unpoisoned();
        meanwhile.push_back(Passed::Line(line.to_string()));
    }

    pub(crate) fn passes(&self, passed: Passed) {
        self.passed.send(passed).unwrap();
    }

    /// As [`Self::passes`], while the client waits for the answer to what it sends next.
    pub(crate) fn passes_meanwhile(&self, passed: Passed) {
        self.meanwhile.lock_unpoisoned().push_back(passed);
    }

    /// As [`Self::breaks`], while the client waits for the answer to what it sends next.
    pub(crate) fn breaks_meanwhile(&mut self) {
        self.link += 1;
        let mut meanwhile = self.meanwhile.lock_unpoisoned();
        meanwhile.extend([Passed::Lost, Passed::Back(self.link)]);
    }

    /// The link is gone, and nobody knows when it is back.
    pub(crate) fn loses(&self) {
        let _ = self.passed.send(Passed::Lost);
    }

    pub(crate) fn breaks(&mut self) {
        let _ = self.passed.send(Passed::Lost);
        self.link += 1;
        let _ = self.passed.send(Passed::Back(self.link));
    }
}
