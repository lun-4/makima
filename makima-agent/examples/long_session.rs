//! Writes a long session into `<state>/makima.db`, the same one for the same arguments, to measure
//! how makima opens it: `long_session <state> <records> <cwd>`. Each turn is a prompt, a few tool
//! calls with their results and saved calls, and an answer. The last answer ends with
//! [`LAST_LINE`], so that a measurement knows when the whole chat is on screen.

use std::env;
use std::error::Error;
use std::path::PathBuf;

use makima_agent::session::writer::StoredSession;
use makima_agent::{TextOutput, ToolOutput};
use makima_domain::ModelId;
use makima_domain::id::AgentId;
use makima_providers::{ContentBlock, Message, Role};
use makima_storage::StateDir;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use serde_json::json;

const LAST_LINE: &str = "QZXJ-LAST-LINE-OF-THE-CHAT";
const USAGE: &str = "usage: long_session <state> <records> <cwd>";
const WORDS: [&str; 16] = [
    "the", "session", "journal", "record", "reads", "function", "returns", "error", "value",
    "before", "render", "chat", "struct", "field", "because", "test",
];
const MODEL: (&str, &str) = ("anthropic", "claude-opus-5-6");
const MAX_CALLS_PER_TURN: u64 = 4;
const PROMPT_WORDS: u64 = 40;
const ANSWER_WORDS: u64 = 160;
const OUTPUT_LINES: u64 = 60;
const LINE_WORDS: u64 = 10;
/// The two messages of a call and its two saved operations.
const RECORDS_PER_CALL: u64 = 4;
/// A prompt and its answer.
const RECORDS_PER_TURN: u64 = 2;

struct Words(u64);

impl Words {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        self.0 >> 33
    }

    fn text(&mut self, count: u64) -> String {
        let words: Vec<&str> = (0..count)
            .map(|_| WORDS[(self.next() % WORDS.len() as u64) as usize])
            .collect();
        words.join(" ")
    }
}

fn answer(text: String) -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text }],
        ..Default::default()
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let (Some(state), Some(records), Some(cwd)) = (args.next(), args.next(), args.next()) else {
        return Err(USAGE.into());
    };
    let target: u64 = records.parse()?;
    let mut words = Words(target);
    let mut session = StoredSession::new(ModelId::new(MODEL.0, MODEL.1), &cwd);
    session.bind_root_id(AgentId::generate())?;
    session.set_title("A long session".into());
    let mut written = 0;
    let mut call_number = 0;
    while written < target {
        session.push_message(Message::user(words.text(PROMPT_WORDS)));
        for _ in 0..1 + words.next() % MAX_CALLS_PER_TURN {
            call_number += 1;
            let id = format!("call_{call_number}");
            let path = format!("src/{}.rs", words.text(1));
            let (tool, input, summary) = match call_number % 3 {
                0 => ("read", json!({ "path": path }), path.clone()),
                1 => {
                    let command = format!("cargo test {}", words.text(1));
                    ("bash", json!({ "command": command }), command)
                }
                _ => {
                    let pattern = words.text(1);
                    (
                        "grep",
                        json!({ "pattern": pattern, "path": "src" }),
                        pattern,
                    )
                }
            };
            let mut content = vec![ContentBlock::Text {
                text: words.text(LINE_WORDS),
            }];
            content.push(ContentBlock::tool_use(&id, tool, input));
            session.push_message(Message {
                role: Role::Assistant,
                content,
                ..Default::default()
            });
            let lines: Vec<String> = (0..OUTPUT_LINES).map(|_| words.text(LINE_WORDS)).collect();
            session.push_message(Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: id.clone(),
                    content: lines.join("\n"),
                    is_error: false,
                }],
                ..Default::default()
            });
            let start = CallStart {
                tool: tool.into(),
                summary,
                ..Default::default()
            };
            let output = match tool {
                "read" => ToolOutput::ReadCode {
                    path,
                    start_line: 1,
                    total_lines: lines.len(),
                    lines,
                    instructions: None,
                },
                _ => ToolOutput::Plain(TextOutput {
                    text: lines.join("\n"),
                    instructions: None,
                    state: None,
                }),
            };
            session.apply_call(&id, CallOp::Opened(start));
            session.apply_call(&id, CallOp::Ended(CallEnd::of(output)));
            written += RECORDS_PER_CALL;
        }
        written += RECORDS_PER_TURN;
        let mut text = words.text(ANSWER_WORDS);
        if written >= target {
            text = format!("{text}\n\n{LAST_LINE}");
        }
        session.push_message(answer(text));
    }
    session.save(&StateDir::from_path(PathBuf::from(state)))?;
    println!("{} {written}", session.id());
    Ok(())
}
