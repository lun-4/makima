//! What a streamed turn costs the event loop on a long restored session. It
//! knows wakes and the screen only, so the numbers stay comparable whatever
//! carries the events to the loop.

use std::cell::Cell;

use makima_agent::{TextOutput, ToolOutput};
use makima_providers::{ProviderEvent, StopReason};
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use ratatui::buffer::Buffer;
use test_case::test_case;

use super::bars::load_builtins;
use super::*;
use crate::components::buffer_text;

const WIDTH: u16 = 120;
const HEIGHT: u16 = 40;
const EXCHANGES: usize = 500;
const MIN_RECORDS: usize = 2000;
const RESULT_LINES: usize = 20;
const DELTAS: usize = 2000;
const CODE_DELTAS: std::ops::Range<usize> = 800..1200;
const PARAGRAPH_DELTAS: usize = 40;
const READ_TOOL: &str = "read";
const SOURCE_FILE: &str = "sample.rs";
const SESSION_TITLE: &str = "streaming perf";
const RESTORED_MARKER: &str = "restored-history-end";
const TURN_CALL: &str = "turn-call";
const TURN_MARKER: &str = "streamed-turn-end";
const PROMPT: &str = "stream the answer";
/// How long the loop must stay without a wake to count as settled. The wait
/// itself is not part of any number.
const QUIET: Duration = Duration::from_millis(250);
const PROCESS_STATUS: &str = "/proc/self/status";
const RESIDENT: &str = "VmRSS:";
const PEAK_RESIDENT: &str = "VmHWM:";

/// Streams {DELTAS} deltas and a tool call, then ends the turn once it has
/// the result.
struct StreamingProvider {
    deltas: Vec<String>,
    source: String,
    requests: flume::Sender<()>,
    /// Gets a token for each painted frame. Without it the deltas come at
    /// once.
    painted: Option<flume::Receiver<()>>,
}

impl Provider for StreamingProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.requests.send(()).unwrap();
            let result = messages
                .iter()
                .flat_map(|m| &m.content)
                .find_map(|block| match block {
                    ContentBlock::ToolResult {
                        tool_use_id,
                        content,
                        is_error,
                    } if tool_use_id == TURN_CALL => Some((content, *is_error)),
                    _ => None,
                });
            let (content, stop_reason) = if let Some((output, is_error)) = result {
                assert!(!is_error, "{output}");
                let text = TURN_MARKER.to_owned();
                event_tx
                    .send(ProviderEvent::TextDelta { text: text.clone() })
                    .unwrap();
                (vec![ContentBlock::Text { text }], StopReason::EndTurn)
            } else {
                for text in &self.deltas {
                    if let Some(painted) = &self.painted {
                        painted.recv_async().await.unwrap();
                    }
                    event_tx
                        .send(ProviderEvent::TextDelta { text: text.clone() })
                        .unwrap();
                }
                event_tx
                    .send(ProviderEvent::ToolUseStart {
                        id: TURN_CALL.into(),
                        name: READ_TOOL.into(),
                    })
                    .unwrap();
                let text = self.deltas.concat();
                (
                    vec![
                        ContentBlock::Text { text },
                        read_call(TURN_CALL, &self.source),
                    ],
                    StopReason::ToolUse,
                )
            };
            Ok(StreamResponse {
                message: assistant(content),
                usage: TokenUsage::default(),
                stop_reason: Some(stop_reason),
            })
        })
    }
}

fn assistant(content: Vec<ContentBlock>) -> Message {
    Message {
        role: Role::Assistant,
        content,
        ..Default::default()
    }
}

fn read_call(id: &str, path: &str) -> ContentBlock {
    ContentBlock::tool_use(
        id,
        READ_TOOL,
        json!({ "path": path, "offset": 1, "limit": RESULT_LINES }),
    )
}

fn streamed_deltas() -> Vec<String> {
    (0..DELTAS)
        .map(|index| {
            if index == CODE_DELTAS.start {
                "\n\n```rust\nfn main() {\n".into()
            } else if index == CODE_DELTAS.end {
                "}\n```\n\nAfter the code. ".into()
            } else if CODE_DELTAS.contains(&index) {
                format!("    let v{index:04} = {index};\n")
            } else if index % PARAGRAPH_DELTAS == 0 {
                format!("\n\nParagraph `{index:04}` ")
            } else {
                format!("streamed word {index:04}, ")
            }
        })
        .collect()
}

fn long_session(harness: &RuntimeHarness, source: &str, lines: &[String]) -> AppSession {
    let numbered = lines
        .iter()
        .enumerate()
        .map(|(index, line)| format!("{:>2}: {line}", index + 1))
        .collect::<Vec<_>>()
        .join("\n");
    let mut session = harness.session();
    session.set_title(SESSION_TITLE.into());
    for exchange in 0..EXCHANGES {
        let call = format!("restored-call-{exchange}");
        session.push_message(Message::user(format!(
            "Question {exchange}: what is in it?"
        )));
        session.push_message(assistant(vec![
            ContentBlock::Text {
                text: format!("Let me read the file for question {exchange}."),
            },
            read_call(&call, source),
        ]));
        session.push_message(Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: call.clone(),
                content: numbered.clone(),
                is_error: false,
            }],
            ..Default::default()
        });
        session.push_message(assistant(vec![ContentBlock::Text {
            text: format!(
                "It holds **{RESULT_LINES}** bindings, see `{SOURCE_FILE}`.\n\n- first\n- second"
            ),
        }]));
        let output = ToolOutput::Plain(TextOutput {
            text: numbered.clone(),
            instructions: None,
            state: Some(json!({
                "lines": lines,
                "start_line": 1,
                "total_lines": RESULT_LINES,
                "path": source,
            })),
        });
        session.apply_call(&call, CallOp::Opened(CallStart::default()));
        session.apply_call(&call, CallOp::Ended(CallEnd::of(output)));
    }
    session.push_message(Message::user("Anything else?".into()));
    session.push_message(assistant(vec![ContentBlock::Text {
        text: RESTORED_MARKER.into(),
    }]));
    session
}

struct Screen(Terminal<TestBackend>);

impl Screen {
    fn new() -> Self {
        Self(Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap())
    }

    fn draw(&mut self, event_loop: &mut EventLoop<'_>) {
        let app = &mut event_loop.sessions[0].app;
        self.0.draw(|frame| app.view(frame)).unwrap();
    }

    fn buffer(&self) -> &Buffer {
        self.0.backend().buffer()
    }

    /// Handles and paints every wake until {marker} is on the screen and the
    /// loop is quiet. Answers what each painting iteration took and when the
    /// last one ended.
    fn run_until_settled(
        &mut self,
        event_loop: &mut EventLoop<'_>,
        marker: &str,
        painted: &flume::Sender<()>,
    ) -> (Vec<Duration>, Instant) {
        let mut iterations = Vec::new();
        let mut last_paint = Instant::now();
        let deadline = last_paint + PUMP_TIMEOUT;
        loop {
            match event_loop.next_wake(QUIET) {
                Some(wake) => {
                    let started = Instant::now();
                    let _ = event_loop.handle_wake(wake).unwrap();
                    if event_loop.settle_frame(true, false) {
                        self.draw(event_loop);
                        last_paint = Instant::now();
                        iterations.push(last_paint - started);
                        let _ = painted.try_send(());
                    }
                }
                None if buffer_text(self.buffer()).contains(marker) => {
                    return (iterations, last_paint);
                }
                None => {}
            }
            assert!(
                Instant::now() < deadline,
                "{marker} did not settle:\n{:?}",
                self.buffer()
            );
        }
    }
}

fn stored_payloads(storage: &StateDir, id: &MakimaId) -> Vec<String> {
    storage
        .store()
        .unwrap()
        .load_all(&id.to_string())
        .unwrap()
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

fn resident_kb(field: &str) -> u64 {
    fs::read_to_string(PROCESS_STATUS)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|value| value.split_whitespace().next()?.parse().ok())
        .unwrap()
}

fn percentile_us(sorted: &[Duration], percent: usize) -> u128 {
    sorted[(sorted.len() * percent).div_ceil(100) - 1].as_micros()
}

#[test_case(false; "burst")]
#[test_case(true; "paced")]
#[ignore = "a measurement, run alone in an optimised build"]
fn streaming_perf(paced: bool) {
    let (requests_tx, requests) = flume::unbounded();
    let (painted, frames) = flume::bounded(1);
    painted.send(()).unwrap();
    let restore_started = Cell::new(None);
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[READ_TOOL]);
    let _loopback = harness.connect_loopback();
    run_event_loop(
        harness,
        |harness| {
            let lines: Vec<String> = (0..RESULT_LINES)
                .map(|index| format!("let binding_{index:02} = compute({index}, \"value\");"))
                .collect();
            let path = harness._temp_dir.path().join(SOURCE_FILE);
            fs::write(&path, lines.join("\n")).unwrap();
            let source = path.to_string_lossy().into_owned();
            let ctx = harness.ctx();
            let id = {
                let mut session = long_session(harness, &source, &lines);
                session.save(&ctx.storage).unwrap();
                session.id
            };
            assert!(stored_payloads(&ctx.storage, &id).len() >= MIN_RECORDS);
            let provider = PreparedProvider {
                model: crate::components::test_model(),
                provider: Arc::new(StreamingProvider {
                    deltas: streamed_deltas(),
                    source,
                    requests: requests_tx,
                    painted: paced.then_some(frames),
                }),
            };
            restore_started.set(Some(Instant::now()));
            let session = AppSession::load(id, &ctx.storage).unwrap();
            ctx.spawn_runtime_with_provider(session, Some(provider))
                .unwrap()
        },
        |event_loop| {
            let (_input_tx, input_rx) = flume::unbounded();
            event_loop.input = InputReader::from_receiver(input_rx);
            let mut screen = Screen::new();
            assert!(event_loop.settle_frame(true, false));
            screen.draw(event_loop);
            let restore = restore_started.get().unwrap().elapsed();
            screen.run_until_settled(event_loop, RESTORED_MARKER, &painted);
            let restored_rss = resident_kb(RESIDENT);
            let restored_peak = resident_kb(PEAK_RESIDENT);

            let submitted = Instant::now();
            event_loop.submit_text(0, PROMPT.into()).unwrap();
            let (mut iterations, settled) =
                screen.run_until_settled(event_loop, TURN_MARKER, &painted);
            let turn = settled - submitted;
            let turn_peak = resident_kb(PEAK_RESIDENT);

            assert_eq!(
                requests.len(),
                2,
                "the stream and the answer after the tool"
            );
            iterations.sort_unstable();
            println!(
                "PERF {}",
                json!({
                    "paced": paced,
                    "frames": iterations.len(),
                    "frame_median_us": percentile_us(&iterations, 50),
                    "frame_p95_us": percentile_us(&iterations, 95),
                    "frame_max_us": percentile_us(&iterations, 100),
                    "turn_wall_ms": turn.as_millis(),
                    "restore_first_frame_ms": restore.as_millis(),
                    "rss_restored_kb": restored_rss,
                    "peak_restored_kb": restored_peak,
                    "peak_turn_kb": turn_peak,
                })
            );
        },
    );
}
