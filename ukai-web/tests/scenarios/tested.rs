use std::{
    cell::RefCell,
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use ukai_core::{Effect, Input, Start, Time, replay::Play};

const PLAYER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/app/tests/play.ts");
const NO_NODE: &str = "node 24 or newer runs ukai-core.wasm as the page does";
const LEFT: &str = "node left, and above is why; `just web-core` builds ukai-core.wasm";

thread_local! {
    static NODE: RefCell<Node> = RefCell::new(Node::start());
}

/// Has one core at a time, in the page's own `core.ts`.
struct Node {
    _process: Child,
    asks: ChildStdin,
    answers: BufReader<ChildStdout>,
}

impl Node {
    fn start() -> Self {
        let node = Command::new("node")
            .arg(PLAYER)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn();
        let mut process = node.expect(NO_NODE);
        Self {
            asks: process.stdin.take().expect("it is piped"),
            answers: BufReader::new(process.stdout.take().expect("it is piped")),
            _process: process,
        }
    }

    fn ask(&mut self, what: &Value) -> Value {
        writeln!(self.asks, "{what}").expect(LEFT);
        let mut answer = String::new();
        self.answers.read_line(&mut answer).expect(LEFT);
        assert!(!answer.is_empty(), "{LEFT}");
        let mut answer: Value = serde_json::from_str(&answer).unwrap();
        assert!(answer["ended"].is_null(), "the core ended: {}", answer["ended"]);
        answer["is"].take()
    }
}

fn ask(what: &Value) -> Value {
    NODE.with_borrow_mut(|node| node.ask(what))
}

/// `ukai-core.wasm`, as the page runs it.
struct Tested;
/// The page has none, and its core is built without them.
const HAS_MILESTONES: bool = false;

impl Play for Tested {
    fn begin(start: &Start) -> Self {
        ask(&json!({ "start": start }));
        Self
    }

    fn handle(&mut self, now: Time, input: Input) -> Vec<Effect> {
        let mut told = ask(&match input {
            Input::Received { stream, bytes } => {
                json!({ "now": now, "stream": stream, "bytes": bytes })
            }
            input => json!({ "now": now, "input": input }),
        });
        let mut writes = list(&told["writes"].take()).to_vec().into_iter();
        let mut effects: Vec<Effect> = serde_json::from_value(told["effects"].take()).unwrap();
        for effect in &mut effects {
            if let Effect::Write { bytes, .. } = effect {
                *bytes = serde_json::from_value(writes.next().unwrap()).unwrap();
            }
        }
        effects
    }

    fn ticket_problem(&mut self, text: &str, needs_relay: bool) -> Option<String> {
        let problem = ask(&json!({ "ticket": text, "needs_relay": needs_relay }));
        problem.as_str().map(str::to_owned)
    }
}
