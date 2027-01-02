//! The calls that a call made, from the plugin that makes them to the
//! transcript, while they run and after a restart.

use super::*;
use crate::chat::Chat;
use crate::components::{DisplayMessage, DisplayRole, ToolStatus};
use makima_agent::tools::ToolRegistry;
use makima_agent::{SnapshotSpan, SpanStyle};
use makima_lua::test_support::{InMemoryFs, PluginHostTestExt, run_command};
use makima_providers::StopReason;
use ratatui::layout::Rect;
use std::collections::VecDeque;
use test_case::test_case;

const PROMPT: &str = "go";
const ANSWER: &str = "all done";
const BATCH: &str = "batch";
const TASK: &str = "task_spawn";
const CHILD_PROMPT: &str = "look around";
const RELEASE: &str = "/release";

/// A call that succeeds, one that fails, and one that runs until [`RELEASE`].
const TOOLS: &str = r#"
    local release
    local function tool(name, handler)
        makima.api.register_tool({
            name = name,
            description = name,
            schema = { type = "object", properties = {} },
            audiences = { "main", "research_sub" },
            handler = handler,
        })
    end
    tool("pass", function() return "passed" end)
    tool("fail", function() return { llm_output = "no luck", is_error = true } end)
    tool("draw", function()
        local body = makima.ui.buf()
        body:line("drew hunter2")
        return {
            llm_output = "said hunter2",
            body = body,
            state = { lines = { "hunter2" } },
            instructions = { { path = "AGENTS.md", content = "be nice" } },
        }
    end)
    tool("park", function()
        makima.async.await(1, function(done) release = done end)
        return "let go"
    end)
    makima.api.register_command({
        name = "/release", tui_only = false,
        handler = function() release() end,
    })
"#;

/// Answers the model of each agent with the next reply of its own script, and
/// keeps what it was sent.
#[derive(Default)]
struct Scripted {
    root: Mutex<VecDeque<StreamResponse>>,
    child: Mutex<VecDeque<StreamResponse>>,
    requests: Mutex<Vec<String>>,
}

impl Scripted {
    fn new(
        root: impl IntoIterator<Item = StreamResponse>,
        child: impl IntoIterator<Item = StreamResponse>,
    ) -> Arc<Self> {
        Arc::new(Self {
            root: Mutex::new(root.into_iter().collect()),
            child: Mutex::new(child.into_iter().collect()),
            requests: Mutex::default(),
        })
    }
}

impl Provider for Scripted {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let sent = serde_json::to_string(messages).unwrap();
            self.requests.lock().unwrap().push(sent);
            let is_child = messages[0].user_text() == Some(CHILD_PROMPT);
            let script = if is_child { &self.child } else { &self.root };
            Ok(script.lock().unwrap().pop_front().expect("a reply is left"))
        })
    }
}

fn reply(content: ContentBlock, stop_reason: StopReason) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![content],
            ..Default::default()
        },
        usage: TokenUsage {
            input: 10,
            output: 5,
            ..Default::default()
        },
        stop_reason: Some(stop_reason),
    }
}

fn says(text: &str) -> StreamResponse {
    reply(
        ContentBlock::Text { text: text.into() },
        StopReason::EndTurn,
    )
}

/// A batch of {tools}, called {id}.
fn batches(id: &str, tools: &[&str]) -> StreamResponse {
    let calls = tools
        .iter()
        .map(|tool| {
            let parameters = match *tool {
                TASK => json!({ "description": "scout", "prompt": CHILD_PROMPT }),
                BATCH => json!({ "tool_calls": [] }),
                _ => json!({}),
            };
            json!({ "tool": tool, "parameters": parameters })
        })
        .collect();
    batch_of(id, calls)
}

fn batch_of(id: &str, calls: serde_json::Value) -> StreamResponse {
    let input = json!({ "tool_calls": calls });
    reply(
        ContentBlock::tool_use(id, BATCH, input),
        StopReason::ToolUse,
    )
}

/// The real plugins, for more than one run of a session.
struct Plugins {
    host: PluginHost,
    fs: Arc<InMemoryFs>,
    provider: Arc<Scripted>,
}

impl Plugins {
    fn load(provider: Arc<Scripted>) -> Self {
        let answers = Arc::clone(&provider) as Arc<dyn Provider>;
        let fs = Arc::new(InMemoryFs::new());
        let mut host = PluginHost::with_session_provider_preparer(
            BUNDLE,
            Arc::clone(ToolRegistry::global()),
            makima_commands::CommandRegistry::new(),
            false,
            Arc::clone(&fs) as Arc<_>,
            None,
            Some(Arc::new(move |model| Ok((model, Arc::clone(&answers))))),
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.load_builtins(&makima_config::PluginsConfig {
            enabled: true,
            names: [BATCH, "task", "read", "edit", "prompts"]
                .map(str::to_owned)
                .into(),
            opts: Default::default(),
        })
        .unwrap();
        host.load_source("calls_test", TOOLS).unwrap();
        Self { host, fs, provider }
    }

    /// Runs {test} on {session}, and returns what a restart finds on disk.
    fn run(
        &self,
        mut harness: RuntimeHarness,
        session: AppSession,
        test: impl FnOnce(&mut EventLoop<'_>),
    ) -> RuntimeHarness {
        harness.change_host(|ctx| ctx.events = self.host.event_handle());
        harness.set_startup_yolo();
        let prepared = PreparedProvider {
            model: crate::components::test_model(),
            provider: Arc::clone(&self.provider) as Arc<dyn Provider>,
        };
        let runtime = harness
            .ctx()
            .spawn_runtime_with_provider(session, Some(prepared))
            .unwrap();
        let mut terminal = test_tty();
        let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
        self.host
            .event_handle()
            .install_orchestration_services(event_loop.ctx.orchestration.clone());
        event_loop.sync_orchestration();
        test(&mut event_loop);
        let runtime = event_loop.sessions.pop().unwrap();
        harness.ctx = Some(event_loop.ctx);
        harness.restart(runtime)
    }

    /// Waits for the end of the turn, if there is one, and for what the plugins
    /// draw after it.
    fn settle(&self, event_loop: &mut EventLoop<'_>) {
        pump_until(event_loop, |event_loop| {
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let ticket = manager.actor(root).unwrap().latest_ticket();
            ticket.is_none_or(|ticket| ticket.peek_result().is_some())
                && event_loop.sessions[0].quiescent()
        });
        event_loop.settle_calls();
        self.host.drain_tasks_for_test();
        event_loop.settle_calls();
        pump_until(event_loop, |_| true);
    }

    fn prompt(&self, event_loop: &mut EventLoop<'_>) {
        event_loop.submit_text(0, PROMPT.into()).unwrap();
    }
}

/// The calls of {chat}, each with its status and what it says, indented under
/// the one that made it.
fn outline(chat: &Chat) -> String {
    fn add(msg: &DisplayMessage, depth: usize, out: &mut String) {
        let DisplayRole::Tool(tool) = &msg.role else {
            return;
        };
        let status = match tool.status {
            ToolStatus::InProgress => "runs",
            ToolStatus::Success => "ok",
            ToolStatus::Error => "failed",
        };
        let said = msg.tool_output.as_ref().map(|output| output.as_text());
        let said = said.as_deref().filter(|_| msg.calls.is_empty());
        let line = format!("{} {status} {}", tool.name, said.unwrap_or_default());
        out.push_str(&format!(
            "{:indent$}{}\n",
            "",
            line.trim_end(),
            indent = depth * 2
        ));
        for call in &msg.calls {
            add(call, depth + 1, out);
        }
    }
    let mut out = String::new();
    for msg in (0..chat.message_count()).filter_map(|index| chat.message_at(index)) {
        add(msg, 0, &mut out);
    }
    out
}

fn screen(event_loop: &mut EventLoop<'_>) -> String {
    let buffer = bars::draw(&mut event_loop.sessions[0].app, 100);
    let rows = (0..buffer.area.height).map(|y| bars::row(&buffer, y));
    rows.collect::<Vec<_>>().join("\n")
}

const MIXED: &str = "\
batch ok
  pass ok passed
  fail failed no luck
  batch failed cannot nest batch inside batch
batch failed provide at least one tool call
";

/// Also, no request to the provider holds an id that the provider did not give.
#[test]
fn nested_calls_show_the_same_live_and_after_a_restart() {
    let script = [
        batches("t1", &["pass", "fail", BATCH]),
        batches("t2", &[]),
        says(ANSWER),
        says(ANSWER),
    ];
    let provider = Scripted::new(script, []);
    let plugins = Plugins::load(Arc::clone(&provider));
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let mut nested = Vec::new();
    let mut live = String::new();
    let harness = plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        plugins.settle(event_loop);
        let app = &event_loop.sessions[0].app;
        assert_eq!(outline(&app.chats[0]), MIXED);
        let calls = &app.chats[0].message_at(1).unwrap().calls;
        nested.extend(
            calls
                .iter()
                .filter_map(|call| call.role.tool_id().map(str::to_owned)),
        );
        live = screen(event_loop);
    });
    assert_eq!(nested.len(), 3);

    let session = AppSession::load(id, &harness.ctx().storage).unwrap();
    plugins.run(harness, session, |event_loop| {
        plugins.settle(event_loop);
        assert_eq!(outline(&event_loop.sessions[0].app.chats[0]), MIXED);
        for shown in [&live, &screen(event_loop)] {
            for text in [
                "3 tools",
                "passed",
                "no luck",
                "cannot nest",
                "provide at least",
            ] {
                assert!(shown.contains(text), "no {text:?} in {shown}");
            }
            // The batch that was refused says as much as the empty one.
            assert_eq!(shown.matches("0 tools").count(), 2, "{shown}");
        }
        plugins.prompt(event_loop);
        plugins.settle(event_loop);
    });
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    for request in requests.iter() {
        assert!(nested.iter().all(|id| !request.contains(id)), "{request}");
    }
}

/// Its row leads to its transcript, counts its tokens, and shows the calls that
/// it made.
#[test]
fn an_agent_spawned_in_a_batch_opens_from_its_row() {
    const CHILD_CALLS: &str = "batch ok\n  pass ok passed\n  fail failed no luck\n";
    let provider = Scripted::new(
        [batches("t1", &["pass", TASK]), says(ANSWER), says(ANSWER)],
        [batches("c1", &["pass", "fail"]), says(ANSWER)],
    );
    let plugins = Plugins::load(Arc::clone(&provider));
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let row = |event_loop: &EventLoop<'_>| {
        let app = &event_loop.sessions[0].app;
        let row = &app.chats[0].message_at(1).unwrap().calls[1];
        assert_eq!(row.role.tool_name(), Some(TASK));
        (row.agent_link, row.turn_usage.clone())
    };
    let opens = |event_loop: &EventLoop<'_>| {
        let child = &event_loop.sessions[0].app.chats[1];
        assert!(child.agent_id.is_some());
        assert_eq!(row(event_loop).0, child.agent_id);
        assert_eq!(outline(child), CHILD_CALLS);
    };
    let harness = plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        pump_until(event_loop, |event_loop| {
            let mut chats = event_loop.sessions[0].app.chats.iter().skip(1);
            chats.any(|child| outline(child) == CHILD_CALLS)
        });
        plugins.settle(event_loop);
        opens(event_loop);
        assert!(row(event_loop).1.is_some());
    });
    let session = AppSession::load(id, &harness.ctx().storage).unwrap();
    plugins.run(harness, session, |event_loop| {
        plugins.settle(event_loop);
        pump_until(event_loop, |event_loop| row(event_loop).0.is_some());
        opens(event_loop);
    });
}

/// A transcript is built again on a rewind and when the history changes, also
/// while a call runs.
#[test]
fn a_transcript_built_again_keeps_the_calls_that_run() {
    let provider = Scripted::new([batches("t1", &["pass", "park"]), says(ANSWER)], []);
    let plugins = Plugins::load(Arc::clone(&provider));
    let harness = RuntimeHarness::new();
    let session = harness.session();
    plugins.run(harness, session, |event_loop| {
        const RUNNING: &str = "batch runs\n  pass ok passed\n  park runs\n";
        plugins.prompt(event_loop);
        pump_until(event_loop, |event_loop| {
            outline(&event_loop.sessions[0].app.chats[0]) == RUNNING
        });
        event_loop.sessions[0].app.restore_display();
        assert_eq!(outline(&event_loop.sessions[0].app.chats[0]), RUNNING);

        run_command(&plugins.host.command_registry(), RELEASE, 0, None)
            .recv_timeout(PUMP_TIMEOUT)
            .unwrap()
            .unwrap();
        plugins.settle(event_loop);
        assert_eq!(
            outline(&event_loop.sessions[0].app.chats[0]),
            "batch ok\n  pass ok passed\n  park ok let go\n"
        );
    });
}

/// A secret that a hook takes out of what the tools said is not in what the
/// model reads, what the session saves or what the transcript shows, whatever
/// shape it had there.
#[test]
fn what_an_output_hook_takes_out_is_gone_everywhere() {
    const SECRET: &str = "hunter2";
    const HOOKS: &str = r#"
        for _, name in ipairs({ "read", "edit", "draw", "batch" }) do
            makima.api.set_slot("tool." .. name .. ".output", function(prev, out, ctx)
                out.text = "[" .. name .. "] " .. out.text:gsub("hunter2", "[gone]")
                return prev(out, ctx)
            end)
        end
    "#;
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let path = std::path::Path::new(&session.cwd).join("notes.txt");
    let calls = json!([
        { "tool": "read", "parameters": { "path": path, "offset": 1, "limit": 0 } },
        { "tool": "edit", "parameters": { "path": path, "old_string": "old", "new_string": "new" } },
        { "tool": "draw", "parameters": {} },
    ]);
    let provider = Scripted::new([batch_of("t1", calls), says(ANSWER)], []);
    let plugins = Plugins::load(Arc::clone(&provider));
    let content = format!("password {SECRET}\nold\n");
    plugins.fs.seed(&path, content.into_bytes());
    plugins.host.load_source("redact", HOOKS).unwrap();
    let check = |event_loop: &mut EventLoop<'_>| {
        let shown = screen(event_loop);
        assert!(!shown.contains(SECRET), "{shown}");
        for text in ["password [gone]", "said [gone]"] {
            assert!(shown.contains(text), "no {text:?} in {shown}");
        }
        let saved = &event_loop.sessions[0].app.typed_journal().calls;
        assert_eq!(saved.len(), 4);
        for (id, call) in saved.iter() {
            let output = serde_json::to_string(call.output().unwrap()).unwrap();
            assert!(!output.contains(SECRET), "{id}: {output}");
        }
    };
    let harness = plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        plugins.settle(event_loop);
        event_loop.sessions[0].app.hear_saved();
        check(event_loop);
    });
    let session = AppSession::load(id, &harness.ctx().storage).unwrap();
    plugins.run(harness, session, |event_loop| {
        plugins.settle(event_loop);
        check(event_loop);
    });
    let requests = provider.requests.lock().unwrap();
    let told = requests.last().unwrap();
    assert!(!told.contains(SECRET), "{told}");
    assert!(told.contains("[batch]"), "{told}");
    assert!(told.contains("be nice"), "instructions stay: {told}");
}

/// The run is over for the TUI by the time that the worker tells what the hook
/// left of a call that Esc ended. A slow machine can give the hook no time, and
/// then the screen has to say that.
#[test]
fn what_an_output_hook_leaves_after_esc_is_on_the_screen() {
    const DOZE: &str = "doze";
    const HOOKED: &str = r#"
        makima.api.register_tool({
            name = "doze",
            description = "doze",
            schema = { type = "object", properties = {} },
            handler = function() makima.async.sleep(3600000) end,
        })
        makima.api.set_slot("tool.doze.output", function(prev, out, ctx)
            out.text = "left by the hook"
            return prev(out, ctx)
        end)
    "#;
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let call = ContentBlock::tool_use("t1", DOZE, json!({}));
    let provider = Scripted::new([reply(call, StopReason::ToolUse)], []);
    let plugins = Plugins::load(provider);
    plugins.host.load_source("redact", HOOKED).unwrap();
    plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        pump_until(event_loop, |event_loop| {
            outline(&event_loop.sessions[0].app.chats[0]) == "doze runs\n"
        });
        for _ in 0..2 {
            event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Esc)));
        }
        plugins.settle(event_loop);
        event_loop.sessions[0].app.hear_saved();
        let saved = &event_loop.sessions[0].app.typed_journal().calls;
        let (_, call) = saved.iter().next().unwrap();
        let left = format!("doze failed {}\n", call.output().unwrap().as_text());
        assert_eq!(outline(&event_loop.sessions[0].app.chats[0]), left);
        event_loop.sessions[0].app.restore_display();
        assert_eq!(outline(&event_loop.sessions[0].app.chats[0]), left);
    });
}

/// The list of the calls that a script made says what each one did, also in a
/// session that was opened again.
#[test]
fn listed_steps_have_their_headers_after_a_restart() {
    const SCRIPT: &str = "script";
    const TOOL: &str = r#"
        makima.api.register_tool({
            name = "script", description = "reads twice", children = "steps",
            schema = { type = "object", properties = { path = { type = "string" } } },
            handler = function(input, ctx)
                for offset = 1, 2 do
                    makima.agent.call_tool(ctx, "read", { path = input.path, offset = offset, limit = 0 })
                end
                return "done"
            end,
        })
    "#;
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let path = std::path::Path::new(&session.cwd).join("notes.txt");
    let call = ContentBlock::tool_use("t1", SCRIPT, json!({ "path": path }));
    let provider = Scripted::new([reply(call, StopReason::ToolUse), says(ANSWER)], []);
    let plugins = Plugins::load(Arc::clone(&provider));
    plugins.fs.seed(&path, b"one\ntwo\n".to_vec());
    plugins.host.load_source(SCRIPT, TOOL).unwrap();
    let harness = plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        plugins.settle(event_loop);
    });
    let session = AppSession::load(id, &harness.ctx().storage).unwrap();
    plugins.run(harness, session, |event_loop| {
        plugins.settle(event_loop);
        let folded = screen(event_loop);
        let row = folded.lines().position(|line| line.contains("2 calls"));
        let area = Rect::new(0, 0, 100, 24);
        event_loop.sessions[0].app.chats[0].handle_click(row.unwrap() as u16, area);
        plugins.settle(event_loop);
        let listed = screen(event_loop);
        for header in ["notes.txt:1", "notes.txt:2"] {
            assert!(listed.contains(header), "no {header} in {listed}");
        }
    });
}

/// A tool draws a saved call from the `state` that it returned, also when
/// another tool made the call.
#[test]
fn a_nested_call_is_restored_from_its_state() {
    const TOOL: &str = "recall";
    const KEPT: &str = "kept in the state";
    let source = format!(
        r#"makima.api.register_tool({{
            name = "{TOOL}", description = "returns a state",
            schema = {{ type = "object", properties = {{}} }},
            handler = function()
                return {{ llm_output = "done", state = {{ kept = "{KEPT}" }} }}
            end,
            restore = function(_, _, _, ctx)
                local body = makima.ui.buf()
                body:line(ctx:state().kept)
                return body
            end,
        }})"#
    );
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let plugins = Plugins::load(Scripted::new([batches("t1", &[TOOL]), says(ANSWER)], []));
    plugins.host.load_source(TOOL, &source).unwrap();
    let harness = plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        plugins.settle(event_loop);
    });
    let session = AppSession::load(id, &harness.ctx().storage).unwrap();
    plugins.run(harness, session, |event_loop| {
        plugins.settle(event_loop);
        let shown = screen(event_loop);
        assert!(shown.contains(KEPT), "{shown}");
    });
}

/// The coloring of a body often begins after the end of its call, and of the
/// batch around it.
#[test_case(false ; "of_the_model")]
#[test_case(true ; "in_a_batch")]
fn a_read_gets_its_colors(in_batch: bool) {
    const READ: &str = "read";
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let path = std::path::Path::new(&session.cwd).join("main.rs");
    let input = json!({ "path": path, "offset": 1, "limit": 0 });
    let call = if in_batch {
        batch_of("t1", json!([{ "tool": READ, "parameters": input }]))
    } else {
        reply(
            ContentBlock::tool_use("t1", READ, input),
            StopReason::ToolUse,
        )
    };
    let plugins = Plugins::load(Scripted::new([call, says(ANSWER)], []));
    plugins
        .fs
        .seed(&path, b"fn main() { let x = 1; }\n".to_vec());
    let colored = |event_loop: &EventLoop<'_>| {
        let call = event_loop.sessions[0].app.chats[0].message_at(1)?;
        let read = if in_batch { call.calls.first()? } else { call };
        let mut spans = read.render_snapshot.as_ref()?.lines.iter();
        spans.find_map(|line| {
            let colored = |span: &SnapshotSpan| matches!(&span.style, SpanStyle::Inline(style) if style.fg.is_some());
            line.spans.iter().any(colored).then_some(())
        })
    };
    plugins.run(harness, session, |event_loop| {
        plugins.prompt(event_loop);
        pump_until(event_loop, |event_loop| colored(event_loop).is_some());
    });
}
