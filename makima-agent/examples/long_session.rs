//! Writes a long session into `<state>/makima.db` to measure how makima opens it:
//! `long_session <state> <records> <cwd>`. The same arguments write the same records with the same
//! ids. Only the times of the header and of the meta record are those of the run.
//!
//! Each turn of the main agent is admitted, gets its prompt as an input, makes a few tool calls
//! with their results and saved calls, answers and ends. Now and then the user changes the setup
//! or leaves a draft. One call hands work to a subagent, which has a turn and a chat of its own,
//! and halfway the history of the main agent is compacted. The last answer ends with
//! [`LAST_LINE`], so that a measurement knows when the whole chat is on screen.
//!
//! Saving puts a meta record behind the journal, and that clears the drafts: the session opens
//! without any, although their records are read. Not every kind of record is there: the journal
//! has no groups, usage, posts, forks, titles, preambles or background calls.

use std::env;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;

use makima_agent::session::writer::StoredSession;
use makima_agent::{TextOutput, ToolOutput};
use makima_domain::ModelId;
use makima_domain::id::{AgentId, MakimaId, RANDOM_BYTES, TurnId};
use makima_providers::{ContentBlock, Message, Role, TokenUsage};
use makima_storage::StateDir;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use makima_storage::session_state::StoredStateRecord;
use makima_storage::sessions::{ContextEvents, SessionRecord};
use serde_json::{Value, json};

const LAST_LINE: &str = "QZXJ-LAST-LINE-OF-THE-CHAT";
const USAGE: &str = "usage: long_session <state> <records> <cwd>";
const WORDS: [&str; 16] = [
    "the", "session", "journal", "record", "reads", "function", "returns", "error", "value",
    "before", "render", "chat", "struct", "field", "because", "test",
];
const MODEL: (&str, &str) = ("anthropic", "claude-opus-5-6");
const OTHER_MODEL: (&str, &str) = ("anthropic", "claude-sonnet-5-6");
const TITLE: &str = "A long session";
/// The ids count up from here, a millisecond each.
const FIRST_ID_MS: u64 = 1_767_225_600_000;
const MAX_CALLS_PER_TURN: u64 = 4;
const PROMPT_WORDS: u64 = 40;
const ANSWER_WORDS: u64 = 160;
const OUTPUT_LINES: u64 = 60;
const LINE_WORDS: u64 = 10;
const CONFIG_EVERY: u64 = 25;
const DRAFT_EVERY: u64 = 10;
/// Of the main agent, in which a call hands work to the subagent.
const SUBAGENT_TURN: u64 = 3;
const SUBAGENT_TOOL: &str = "task";
const SUBAGENT_LABEL: &str = "explorer";
const CONTEXT_WINDOW: u32 = 200_000;
const TURN_MS: u64 = 5;
/// The main agent and the subagent.
const AGENTS: usize = 2;

type Record = SessionRecord<Message, TokenUsage, ToolOutput>;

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

/// The records in the order of the journal.
struct Journal {
    events: ContextEvents,
    words: Words,
    written: u64,
    last_id: u64,
    /// Of the next state or agent record.
    seq: u64,
    /// Of the setup that the turns run with.
    generation: u64,
    /// The last message of each agent.
    last_message: Vec<(AgentId, MakimaId)>,
    calls: u64,
    cwd: String,
}

impl Journal {
    fn id(&mut self) -> MakimaId {
        self.last_id += 1;
        let mut random = [0; RANDOM_BYTES];
        random[..8].copy_from_slice(&self.last_id.to_be_bytes());
        MakimaId::from_parts(FIRST_ID_MS + self.last_id, &random)
    }

    fn agent_id(&mut self) -> Result<AgentId, Box<dyn Error>> {
        Ok(self.id().to_string().parse()?)
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq - 1
    }

    /// Before anything of it.
    fn meet(
        &mut self,
        agent: AgentId,
        parent: Option<(AgentId, &str)>,
    ) -> Result<(), Box<dyn Error>> {
        let seq = self.next_seq();
        let spent = json!({ "input": 0, "output": 0, "cache_creation": 0, "cache_read": 0 });
        let key = parent.map(|_| agent.to_string()).unwrap_or_default();
        self.push_json(json!({ "t": "agent", "seq": seq, "d": {
            "id": agent, "parent": parent.map(|(parent, _)| parent), "depth": u8::from(parent.is_some()),
            "transcript_key": key, "lifecycle": "open", "ancestry_unknown": false,
            "label": parent.map(|_| SUBAGENT_LABEL), "spawned_by_tool_use_id": parent.map(|(_, call)| call),
            "spec": null, "restorable": { "Ok": null }, "usage": spent, "created_seq": seq,
            "updated_seq": seq, "legacy": false } }))
    }

    fn push(&mut self, record: &Record) -> Result<(), Box<dyn Error>> {
        self.events
            .push_back(Arc::new(serde_json::to_value(record)?));
        self.written += 1;
        Ok(())
    }

    /// Read with the type that makima reads it with, so that a wrong field fails here.
    fn push_json(&mut self, record: Value) -> Result<(), Box<dyn Error>> {
        self.push(&serde_json::from_value(record)?)
    }

    fn state(
        &mut self,
        agent: AgentId,
        generation: u64,
        change: Value,
    ) -> Result<StoredStateRecord, Box<dyn Error>> {
        Ok(StoredStateRecord {
            seq: self.next_seq(),
            agent: Some(agent),
            generation,
            change: serde_json::from_value(change)?,
        })
    }

    fn change(
        &mut self,
        agent: AgentId,
        generation: u64,
        change: Value,
    ) -> Result<(), Box<dyn Error>> {
        let d = self.state(agent, generation, change)?;
        self.push(&Record::State { d })
    }

    fn after(&self, agent: AgentId) -> Option<MakimaId> {
        let mut last = self.last_message.iter().rev();
        last.find(|(of, _)| *of == agent).map(|(_, id)| *id)
    }

    fn message(&mut self, agent: AgentId, d: Message) -> Result<(), Box<dyn Error>> {
        let id = self.id();
        self.last_message.push((agent, id));
        self.push(&Record::Msg { id, agent, d })
    }

    fn configure(
        &mut self,
        agent: AgentId,
        model: (&str, &str),
        fast: bool,
    ) -> Result<(), Box<dyn Error>> {
        self.generation += 1;
        let mode = json!({ "id": "build", "label": "[BUILD]", "system_prompt": null,
            "restrict_write_to": null, "tools": null });
        let model = json!({ "provider": model.0, "id": model.1 });
        let change = json!({ "kind": "config", "cwd": self.cwd, "model": model,
            "thinking": { "kind": "off" }, "fast": fast, "workflow": false, "mode": mode, "options": {} });
        self.change(agent, self.generation, change)
    }

    /// Its prompt, as the worker writes it.
    fn begin(&mut self, agent: AgentId) -> Result<TurnId, Box<dyn Error>> {
        let turn = TurnId::of_message(self.id());
        let admitted = json!({ "kind": "admitted", "turn": turn, "origin": "user" });
        self.change(agent, self.generation, admitted)?;
        let input = json!({ "kind": "turn_input", "turn": turn, "input": null,
            "after_message": self.after(agent), "policy_generation": self.generation });
        let d = self.state(agent, 0, input)?;
        let prompt = self.id();
        self.last_message.push((agent, prompt));
        let messages = vec![(prompt, Message::user(self.words.text(PROMPT_WORDS)))];
        self.push(&Record::Input { d, messages })?;
        Ok(turn)
    }

    /// Saves the answer {text} as the worker does.
    fn end(&mut self, agent: AgentId, turn: TurnId, text: &str) -> Result<(), Box<dyn Error>> {
        let spent = json!({ "input": 0, "output": 0, "cache_creation": 0, "cache_read": 0 });
        let outcome = json!({ "agent_id": agent, "turn_id": turn, "usage": spent, "num_turns": 1,
            "cost": null, "list_cost": null, "context_size": self.written, "context_window": CONTEXT_WINDOW,
            "status": "completed", "reason": "end_turn" });
        let provenance = json!({ "origin": "user", "plugin": null, "plugin_generation": null,
            "source_agent": null, "source_turn": null });
        let result = json!({ "outcome": outcome, "text": { "storage": "inline", "value": text },
            "output": { "storage": "inline", "value": [] }, "provenance": provenance, "duration_ms": TURN_MS });
        self.change(
            agent,
            0,
            json!({ "kind": "turn", "turn": turn, "result": result }),
        )
    }

    /// A call with its messages and its saved operations. Returns its id.
    fn call(
        &mut self,
        agent: AgentId,
        tool: &str,
        input: Value,
        summary: String,
    ) -> Result<String, Box<dyn Error>> {
        self.calls += 1;
        let id = format!("call_{}", self.calls);
        let content = vec![
            ContentBlock::Text {
                text: self.words.text(LINE_WORDS),
            },
            ContentBlock::tool_use(&id, tool, input),
        ];
        self.message(agent, assistant(content))?;
        let start = CallStart {
            tool: tool.into(),
            summary,
            ..Default::default()
        };
        self.push(&Record::Call {
            id: id.clone(),
            d: CallOp::Opened(start),
        })?;
        Ok(id)
    }

    fn call_ends(
        &mut self,
        agent: AgentId,
        id: &str,
        output: ToolOutput,
        text: String,
    ) -> Result<(), Box<dyn Error>> {
        let result = ContentBlock::ToolResult {
            tool_use_id: id.to_owned(),
            content: text,
            is_error: false,
        };
        self.message(
            agent,
            Message {
                role: Role::User,
                content: vec![result],
                ..Default::default()
            },
        )?;
        self.push(&Record::Call {
            id: id.to_owned(),
            d: CallOp::Ended(CallEnd::of(output)),
        })
    }

    fn tool_call(&mut self, agent: AgentId) -> Result<(), Box<dyn Error>> {
        let path = format!("src/{}.rs", self.words.text(1));
        let (tool, input, summary) = match self.calls % 3 {
            0 => ("read", json!({ "path": path }), path.clone()),
            1 => {
                let command = format!("cargo test {}", self.words.text(1));
                ("bash", json!({ "command": command }), command)
            }
            _ => {
                let pattern = self.words.text(1);
                (
                    "grep",
                    json!({ "pattern": pattern, "path": "src" }),
                    pattern,
                )
            }
        };
        let id = self.call(agent, tool, input, summary)?;
        let lines: Vec<String> = (0..OUTPUT_LINES)
            .map(|_| self.words.text(LINE_WORDS))
            .collect();
        let text = lines.join("\n");
        let output = match tool {
            "read" => ToolOutput::ReadCode {
                path,
                start_line: 1,
                total_lines: lines.len(),
                lines,
                instructions: None,
            },
            _ => ToolOutput::Plain(TextOutput {
                text: text.clone(),
                instructions: None,
                state: None,
            }),
        };
        self.call_ends(agent, &id, output, text)
    }

    /// A call of {root} that a subagent answers with a turn of its own.
    fn hand_over(&mut self, root: AgentId) -> Result<(), Box<dyn Error>> {
        let prompt = self.words.text(PROMPT_WORDS);
        let input = json!({ "prompt": prompt, "label": SUBAGENT_LABEL });
        let id = self.call(root, SUBAGENT_TOOL, input, SUBAGENT_LABEL.into())?;
        let child = self.agent_id()?;
        self.meet(child, Some((root, &id)))?;
        self.configure(child, OTHER_MODEL, false)?;
        self.turn(child)?;
        let draft = self.words.text(LINE_WORDS);
        self.draft(child, draft)?;
        let text = self.words.text(ANSWER_WORDS);
        let output = ToolOutput::Plain(TextOutput {
            text: text.clone(),
            instructions: None,
            state: None,
        });
        self.call_ends(root, &id, output, text)
    }

    fn turn(&mut self, agent: AgentId) -> Result<(), Box<dyn Error>> {
        let turn = self.begin(agent)?;
        for _ in 0..1 + self.words.next() % MAX_CALLS_PER_TURN {
            self.tool_call(agent)?;
        }
        let text = self.words.text(ANSWER_WORDS);
        self.message(agent, answer(text.clone()))?;
        self.end(agent, turn, &text)
    }

    /// What {agent} had is summarized in one message.
    fn compact(&mut self, agent: AgentId) -> Result<(), Box<dyn Error>> {
        let covered = self.after(agent);
        let id = self.id();
        self.last_message.push((agent, id));
        let summary = Message::user(self.words.text(ANSWER_WORDS));
        self.push(&Record::Compaction {
            agent,
            messages: vec![summary],
            ids: vec![id],
            covered,
            retained: Vec::new(),
        })
    }

    fn draft(&mut self, agent: AgentId, text: String) -> Result<(), Box<dyn Error>> {
        self.push_json(json!({ "t": "draft", "agent": agent, "text": text }))
    }
}

fn assistant(content: Vec<ContentBlock>) -> Message {
    Message {
        role: Role::Assistant,
        content,
        ..Default::default()
    }
}

fn answer(text: String) -> Message {
    assistant(vec![ContentBlock::Text { text }])
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let (Some(state), Some(records), Some(cwd)) = (args.next(), args.next(), args.next()) else {
        return Err(USAGE.into());
    };
    let target: u64 = records.parse()?;
    let mut session = StoredSession::new(ModelId::new(MODEL.0, MODEL.1), &cwd);
    let mut journal = Journal {
        events: ContextEvents::default(),
        words: Words(target),
        written: 0,
        last_id: 0,
        seq: 0,
        generation: 0,
        last_message: Vec::new(),
        calls: 0,
        cwd: cwd.clone(),
    };
    session.id = journal.id();
    // Whom the session names when it has no root.
    let root: AgentId = session.id.to_string().parse()?;
    session.set_title(TITLE.into());
    journal.meet(root, None)?;
    journal.configure(root, MODEL, false)?;
    let mut turns = 0;
    let mut is_compacted = false;
    loop {
        turns += 1;
        if turns % CONFIG_EVERY == 0 {
            journal.configure(root, MODEL, turns / CONFIG_EVERY % 2 == 1)?;
        }
        if !is_compacted && journal.written >= target / 2 {
            is_compacted = true;
            journal.compact(root)?;
        }
        let turn = journal.begin(root)?;
        if turns == SUBAGENT_TURN {
            journal.hand_over(root)?;
        }
        for _ in 0..1 + journal.words.next() % MAX_CALLS_PER_TURN {
            journal.tool_call(root)?;
        }
        let mut text = journal.words.text(ANSWER_WORDS);
        let is_last = journal.written >= target;
        if is_last {
            text = format!("{text}\n\n{LAST_LINE}");
        }
        journal.message(root, answer(text.clone()))?;
        journal.end(root, turn, &text)?;
        if turns % DRAFT_EVERY == 0 || is_last {
            let draft = journal.words.text(LINE_WORDS);
            journal.draft(root, draft)?;
        }
        if is_last {
            break;
        }
    }
    session.replace_context_events(journal.events);
    let state = StateDir::from_path(PathBuf::from(state));
    session.save(&state)?;
    let agents = StoredSession::load(session.id, &state)?.agents().len();
    if agents != AGENTS {
        return Err(format!("the session has {agents} agents, not {AGENTS}").into());
    }
    println!("{} {}", session.id, journal.written);
    Ok(())
}
