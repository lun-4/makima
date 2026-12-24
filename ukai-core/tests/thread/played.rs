//! Plays what `scenarios/` say on the stream of a thread to the files of a thread, without a link.
//! `tests/scenarios.rs` plays all of it once `thread/mod.rs` is there, and this goes then.

use std::{collections::BTreeMap, fs, mem, path::Path};

use serde_json::{Value, json, to_value};
use test_case::test_case;
use ukai_json::{FromJson, from_str};

use super::{
    asks::{self, Asks, Reply},
    calls::Calls,
    items::{Items, tests::Screen},
    journal::{Cursor, Journal},
    live::Lives,
};
use crate::{
    action::PermissionChoice,
    out::Out,
    view::{Item, Live, Status, ThreadPart},
    wire::{AskOver, Body, BufferNews, Entry, Happened, Headers},
};

const FOLDER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scenarios");
const THREAD: &str = "thread";
const DESK: &str = "desk";

#[derive(Default)]
struct Seen {
    screen: Screen,
    live: Live,
    status: Status,
    asks: Vec<Value>,
    bodies: BTreeMap<String, String>,
}

struct Thread {
    out: Out,
    cursor: Cursor,
    journal: Journal,
    /// From a replay that started over.
    coming: Option<Journal>,
    lives: Lives,
    calls: Calls,
    items: Items,
    asks: Asks,
    replies: Vec<Reply>,
    has_resynced: bool,
    answers: BTreeMap<String, Value>,
    link: &'static str,
    seen: Seen,
}

fn known<T: for<'json> FromJson<'json>>(value: &Value) -> T {
    from_str(&value.to_string()).unwrap_or_else(|error| panic!("{error}: {value}"))
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn tagged(value: &Value) -> Value {
    let (kind, fields) = value.as_object().unwrap().iter().next().unwrap();
    let mut fields = fields.clone();
    fields["kind"] = json!(kind);
    fields
}

impl Thread {
    fn new() -> Self {
        Self {
            out: Out::default(),
            cursor: Cursor::default(),
            journal: Journal::default(),
            coming: None,
            lives: Lives::default(),
            calls: Calls::new(false),
            items: Items::default(),
            asks: Asks::default(),
            replies: Vec::new(),
            has_resynced: false,
            answers: BTreeMap::new(),
            link: "opening",
            seen: Seen::default(),
        }
    }

    fn agent(&self) -> String {
        self.items.agent(&self.journal).to_owned()
    }

    fn hear(&mut self, message: &Value) {
        let (method, params) = (text(&message["method"]), &message["params"]);
        if let Some(id) = message.get("id") {
            let ask = asks::ask(&mut self.out, method, &known(params), DESK);
            let ask = ask.unwrap_or_else(|| panic!("no ask: {message}"));
            self.replies.extend(self.asks.asked(known(id), ask));
            return;
        }
        match method {
            "_makima/journal/start" => {
                let after = params["after_ord"].as_u64();
                self.cursor.started(after);
                self.coming = after.is_none().then(Journal::default);
            }
            "_makima/journal" => {
                let entry: Entry = known(params);
                self.cursor.received(entry.ord, entry.is_live);
                if let Some(coming) = &mut self.coming {
                    coming.apply(&mut self.out, entry.record);
                    return;
                }
                let change = self.journal.apply(&mut self.out, entry.record);
                self.lives.recorded(&change);
                self.calls.recorded(&change);
                self.items.recorded(&self.journal, &change);
            }
            "_makima/journal/saved" => self.cursor.saved(params["ord"].as_u64().unwrap()),
            "_makima/session/event" => {
                let happened: Happened = known(params);
                let agent = happened.agent().map(str::to_owned);
                let agent = agent.unwrap_or_else(|| self.agent());
                self.lives.happened(&mut self.out, &agent, &happened);
                self.calls.happened(&mut self.journal, happened.event);
            }
            "_makima/session/input" => {
                let is_idle = params["status"] == "idle";
                self.lives.stands(text(&params["agent"]), is_idle);
            }
            "_makima/session/cancelled" => {
                let fence = params["outcome"]["fence"].as_u64().unwrap();
                self.lives.stopped(text(&params["agent"]), fence);
            }
            "_makima/tool/buf" => {
                let news: BufferNews = known(params);
                self.has_resynced |= self.calls.updated("", news).is_some();
            }
            "_makima/answered" => {
                let over: AskOver = known(params);
                self.asks.answered(&mut self.out, &over);
            }
            "_makima/ask/withdrawn" => self.asks.withdrawn(&known(params)),
            _ => {}
        }
    }

    fn answered(&mut self, method: &str, result: &Value) {
        match method {
            "_makima/subscribe" => {
                let version = result["log_version"].as_u64();
                let version = version.and_then(|version| u32::try_from(version).ok());
                self.cursor.caught_up(version, result["next_ord"].as_u64());
                if let Some(journal) = self.coming.take() {
                    self.journal = journal;
                    self.lives.replaced(&self.journal);
                    self.items.replaced();
                }
                self.lives.ready();
                self.link = "ready";
            }
            "_makima/session/sync" => self.asks.synced(),
            _ => {}
        }
    }

    fn lost(&mut self) {
        self.link = "lost";
        self.coming = None;
        self.lives.lost();
        self.calls.lost();
        self.items.lost();
        self.asks.lost();
    }

    fn act(&mut self, step: &Value) {
        let agent = self.agent();
        let first = self
            .seen
            .asks
            .first()
            .map(|ask| text(&ask["id"]).to_owned());
        let ask = first.unwrap_or_default();
        match text(&step["user"]) {
            "send" => self.lives.sent(&agent),
            "agent" => {
                let agent = step["agent"].as_str().map(str::to_owned);
                self.items.turn_to(agent);
            }
            "look" => {
                let call = text(&step["call"]);
                let asked = self.calls.look(&self.journal, &agent, call, true);
                if let Some(answer) = self
                    .answers
                    .get("_makima/tool/body")
                    .filter(|_| asked.is_some())
                {
                    self.calls.drawn(call, known::<Body>(answer));
                }
            }
            "answer" => {
                let reply = if let Some(choice) = step.get("permission") {
                    let choice = match step["guidance"].as_str() {
                        Some(guidance) => PermissionChoice::DenyWithGuidance {
                            guidance: guidance.to_owned(),
                        },
                        None => serde_json::from_value(choice.clone()).unwrap(),
                    };
                    self.asks.permit(&ask, choice)
                } else if let Some(answers) = step.get("answers") {
                    let answers = serde_json::from_value(answers.clone()).unwrap();
                    self.asks.answer(&ask, answers)
                } else {
                    self.asks.done(&ask)
                };
                self.replies.extend(reply);
            }
            "open" | "stop" => {}
            other => panic!("nobody can {other} here"),
        }
    }

    /// An item has only the first lines of a call. Whoever wants the text looks at the call.
    fn read_calls(&mut self, wanted: &Value) {
        let agent = self.agent();
        let items = wanted["items"].as_array().into_iter().flatten();
        for item in items.filter(|item| item.get("text").is_some()) {
            let call = text(&item["call"]);
            self.calls.look(&self.journal, &agent, call, true);
        }
    }

    /// What `tests/scenarios.rs` looks for among all that was sent.
    fn expect(&mut self, wanted: &Value) {
        if let Some(id) = wanted.get("id") {
            let place = self.replies.iter().position(|reply| {
                let result: Value = serde_json::from_str(&reply.result).unwrap();
                reply.request == known(id) && fits(&wanted["result"], &result)
            });
            self.replies
                .remove(place.unwrap_or_else(|| panic!("no reply {wanted}")));
        }
        match text(&wanted["method"]) {
            "_makima/subscribe" => {
                let after = wanted["params"]["after_ord"].as_u64();
                assert_eq!(self.cursor.after(), after);
            }
            "_makima/tool/buf/resync" => assert!(mem::take(&mut self.has_resynced)),
            _ => {}
        }
    }

    fn draw(&mut self) {
        let agent = self.agent();
        for _ in 0..2 {
            let mut parts = Vec::new();
            self.items.show(&self.journal, &mut self.calls, &mut parts);
            self.seen.screen.draw(mem::take(&mut parts));
            self.lives.show(&agent, &mut parts);
            self.calls.show(&self.journal, &mut parts);
            self.asks.show(&mut parts);
            for part in parts {
                self.seen.show(part);
            }
            let asked = self.items.ask_headers("", &self.journal, &mut self.calls);
            let answer = self.answers.get("_makima/tool/headers");
            if let Some(answer) = answer.filter(|_| asked.is_some()) {
                self.calls.headed(known::<Headers>(answer));
            }
        }
    }

    fn look(&mut self) -> Value {
        self.draw();
        let Seen { live, status, .. } = &self.seen;
        let mut shown = json!({ "text": live.text, "thinking": live.thinking,
            "coming": live.coming, "retry": live.retry });
        let fields = shown.as_object_mut().unwrap();
        fields.retain(|_, value| !value.is_null() && *value != "" && *value != json!([]));
        let live = if fields.is_empty() {
            Value::Null
        } else {
            shown
        };
        let items = self.seen.screen.0.iter();
        let items = items.map(|item| self.seen.item(item.as_ref().expect("there is no gap")));
        let agents = self.journal.agents().into_iter().map(|agent| agent.name);
        json!({
            "link": { "state": self.link, "reason": "" },
            "items": items.collect::<Vec<_>>(),
            "live": live,
            "is_working": status.is_working,
            "failure": status.failure,
            "asks": self.seen.asks,
            "agents": agents.collect::<Vec<_>>(),
        })
    }
}

impl Seen {
    fn show(&mut self, part: ThreadPart) {
        match part {
            ThreadPart::Live(live) => {
                let before = mem::take(&mut self.live);
                let before = if live.is_anew {
                    Live::default()
                } else {
                    before
                };
                self.live = Live {
                    text: before.text + &live.text,
                    thinking: before.thinking + &live.thinking,
                    ..live
                };
            }
            ThreadPart::Status(status) => self.status = status,
            ThreadPart::Body { call, text, .. } => drop(self.bodies.insert(call, text)),
            ThreadPart::Asks(asks) => {
                self.asks = asks
                    .iter()
                    .map(|ask| tagged(&to_value(ask).unwrap()))
                    .collect();
            }
            other => panic!("{other:?}"),
        }
    }

    fn item(&self, item: &Item) -> Value {
        match item {
            Item::User { text, pictures } => json!({ "user": text, "pictures": pictures }),
            Item::Agent { text, .. } => json!({ "agent": text }),
            Item::Thinking { text, .. } => json!({ "thinking": text }),
            Item::Note { text, is_error } => json!({ "note": text, "is_error": is_error }),
            Item::Tool { call, lines, .. } => {
                let mut fields = tagged(&to_value(item).unwrap());
                let body = self.bodies.get(call).cloned();
                fields["text"] = json!(body.unwrap_or_else(|| lines.join("\n")));
                fields["last_line"] = json!(lines.iter().rfind(|line| !line.trim().is_empty()));
                fields
            }
        }
    }
}

/// As in `tests/scenarios.rs`.
fn fits(wanted: &Value, value: &Value) -> bool {
    match (wanted, value) {
        (Value::Array(wanted), Value::Array(values)) => {
            let mut pairs = wanted.iter().zip(values);
            wanted.len() == values.len() && pairs.all(|(wanted, value)| fits(wanted, value))
        }
        (Value::Object(fields), Value::String(value)) => fields
            .get("has")
            .is_some_and(|part| value.contains(text(part))),
        (Value::Object(fields), Value::Object(values)) => fields
            .iter()
            .all(|(key, wanted)| fits(wanted, values.get(key).unwrap_or(&Value::Null))),
        _ => wanted == value,
    }
}

fn steps(name: &str) -> Vec<Value> {
    let text = fs::read_to_string(Path::new(FOLDER).join(name)).unwrap();
    let scenario: Value = serde_json::from_str(&text).unwrap();
    // A part of others is only its steps.
    let steps = scenario.get("steps").unwrap_or(&scenario);
    let steps = steps.as_array().unwrap().iter();
    let steps = steps.flat_map(|step| match step["include"].as_str() {
        Some(file) => self::steps(file),
        None => vec![step.clone()],
    });
    steps.collect()
}

#[test_case("answered-elsewhere")]
#[test_case("ask-answer-got-lost")]
#[test_case("ask-gone-meanwhile")]
#[test_case("ask-over-a-lost-link")]
#[test_case("ask-withdrawn")]
#[test_case("asks-in-order")]
#[test_case("buffer-does-not-fit")]
#[test_case("call-ended-while-away")]
#[test_case("call-without-buffer")]
#[test_case("calls")]
#[test_case("compaction")]
#[test_case("compaction-failed")]
#[test_case("control-error")]
#[test_case("failure-after-a-command")]
#[test_case("failure-outlives-a-job")]
#[test_case("failure-while-away")]
#[test_case("fork")]
#[test_case("fork-to-nothing")]
#[test_case("header-is-only-the-name")]
#[test_case("header-unknown")]
#[test_case("hidden-messages")]
#[test_case("job-lost")]
#[test_case("live-after-stop")]
#[test_case("live-idle")]
#[test_case("live-retry")]
#[test_case("live-text")]
#[test_case("login")]
#[test_case("lost-before-saved")]
#[test_case("lost-in-a-replay")]
#[test_case("lost-in-a-resume")]
#[test_case("lost-in-first-replay")]
#[test_case("lost-record-came")]
#[test_case("lost-while-writing")]
#[test_case("old-log")]
#[test_case("permission")]
#[test_case("posts")]
#[test_case("question")]
#[test_case("subagent-asks")]
#[test_case("subagents")]
#[test_case("unreadable-record")]
fn a_scenario_is_shown_as_it_says(name: &str) {
    let mut thread = Thread::new();
    let mut asked = BTreeMap::new();
    for step in steps(&format!("{name}.json")) {
        if step.get("user").is_some() {
            thread.act(&step);
        } else if let Some(wanted) = step.get("see") {
            if let Some(wanted) = wanted.get("thread") {
                thread.read_calls(wanted);
                let seen = thread.look();
                assert!(fits(wanted, &seen), "{wanted} is not in {seen}");
            }
            if let Some(wanted) = wanted.get("notices") {
                let notices = to_value(thread.out.take_notices()).unwrap();
                assert!(fits(wanted, &notices), "{wanted} is not in {notices}");
            }
        } else if let Some(path) = step.get("see_no") {
            let path = text(path).trim_start_matches("thread.").replace('.', "/");
            let seen = thread.look();
            let there = seen.pointer(&format!("/{path}"));
            assert!(there.is_none_or(Value::is_null), "{there:?}");
        } else if step["on"] == THREAD {
            if let Some(said) = step.get("say") {
                let one = std::slice::from_ref(said);
                for message in said.as_array().map_or(one, Vec::as_slice) {
                    thread.hear(message);
                }
            } else if let Some(wanted) = step.get("expect") {
                thread.expect(wanted);
                let method = text(&wanted["method"]).to_owned();
                asked.insert(text(&step["as"]).to_owned(), method);
            } else if let Some(whenever) = step.get("whenever") {
                let method = text(&whenever["method"]).to_owned();
                thread.answers.insert(method, step["result"].clone());
            } else if let Some(about) = step.get("answer") {
                thread.answered(&asked[text(about)], &step["result"]);
            } else if step.get("cut").is_some() {
                thread.lost();
            }
        }
        thread.draw();
    }
}
