//! Tests the task plugin's structured-output policy end-to-end: real plugin
//! source, real `makima.json` / `makima.async`, with model I/O replaced by
//! scriptable Lua stubs.

use crate::support::BUNDLE;
use makima_lua::test_support::EventHandleTestExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use makima_agent::cancel::CancelToken;
use makima_agent::context::RootContext;
use makima_agent::tools::test_support::{stub_ctx, stub_ctx_with};
use makima_agent::tools::{
    DescriptionContext, ToolAudience, ToolContext, ToolFilter, ToolRegistry, TurnToolBindings,
};
use makima_agent::{
    ActorError, AgentEvent, AgentLimits, AgentMode, BufferSnapshot, Envelope, EventSender,
    Instructions, ModeDef, ModeId, SpanStyle, ToolOutput,
};
use makima_domain::id::SessionRef;
use makima_lua::test_support::bounded;
use makima_lua::{PluginHost, RestoreItem, agent_errors::AgentApiError};
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, ContentBlock, Invocation, Message, Model, ModelSettings, ProviderEvent,
    RequestDelivery, Role, StopReason, StreamResponse, TokenUsage,
};
use makima_storage::session_state::{MAX_PLUGIN_VALUE_BYTES, StoredAgentLifecycle};
use serde_json::{Value, json};

use crate::support;

const TASK_PLUGIN_SRC: &str = include_str!("../../../plugins/task/init.lua");
const SCHEMA_MISSING_ERROR: &str = "agent finished without calling structured_output";

// Mirrors of the plugin's error contracts and policy numbers.
const STRUCTURED_OUTPUT_TOOL: &str = "structured_output";
const MAX_STRUCTURED_RETRIES: usize = 2;
const UNKNOWN_SUBAGENT_ERR: &str = "unknown subagent type: bogus";

const TASK_LIST_TOOL: &str = "task_list";
const NO_TASKS: &str = "No tasks.";
const TASK_SPAWN_TOOL: &str = "task_spawn";
const TASK_WAIT_TOOL: &str = "task_wait";
const TASK_SEND_TOOL: &str = "task_send";
const TASK_DESPAWN_TOOL: &str = "task_despawn";
const TASK_STOP_TOOL: &str = "task_stop";
const NESTED_TASK_TOOLS: [&str; 6] = [
    TASK_LIST_TOOL,
    TASK_SPAWN_TOOL,
    TASK_WAIT_TOOL,
    TASK_SEND_TOOL,
    TASK_DESPAWN_TOOL,
    TASK_STOP_TOOL,
];
const PROBE_TOOL: &str = "probe";
const TASK_PROMPT: &str = "do the thing";
const USER_INTERRUPT_PREFIX: &str = "<user-interrupt>\n";
const PLAIN_TEXT: &str = "plain text result";
const PROMPT_ERR_MSG: &str = "model exploded";
const RAISE_MSG: &str = "stub prompt kaboom";
const PARTIAL_TEXT: &str = "half a transcript";
const CANCELLED_ERR: &str = "cancelled";
const DUPLICATE_TASK_ID_ERR: &str = "duplicate task_id";
const RETENTION_CHILD_REPLIES: [&str; 3] = [
    "first task result",
    "second task result",
    "third task result",
];
const RETENTION_FOLLOWUP_REPLY: &str = "first task followup result";
const RETIRE_CYCLES: usize = 3;
const RETIRE_DESCRIPTION_BYTES: usize = MAX_PLUGIN_VALUE_BYTES / 2;
const ROLLBACK_RETAINED_LIMIT: usize = 2;
const ROOT_ONLY_RETAINED_LIMIT: usize = 1;
const RETENTION_LIMIT_ERR: &str =
    "retention_limit: agent graph has the configured maximum of 1 retained identities";
const RETENTION_LIMIT_HINT: &str = ". Ask the user to free finished tasks with /task-retire <task_id> (task_list shows the ids) or raise agent.max_retained_agents.";
const ROLLBACK_FAILED_ATTEMPTS: usize = 4;
const STATE_SIZE_ERROR: &str = "state value exceeds maximum encoded size";
const UNKNOWN_TASK_ERR: &str = "unknown task_id";
/// The fixture root holds one manager permit for the whole test.
const FIXTURE_ROOT_TURNS: usize = 1;
/// Exercises more turns than the removed private cache retained.
const RETAINED_TURN_LIMIT: usize = 64;
const TURN_UNAVAILABLE_ERR: &str = "turn_result_unavailable";
const TICKET_LIMIT_BUSY_ERR: &str = "stub admission busy";
const SCENARIO_UNRESOLVED: &str = "unresolved";
const JOIN_PENDING_MESSAGE: &str = "join pending";
const WAIT_TOOL_USE_ID: &str = "task_wait_presentation";
const UNKNOWN_TASK_ID: &str = "missing-task-id";
const UNAVAILABLE_TURN_ID: &str = "missing-turn";
const WAIT_PENDING: &str = "Waiting for the subagent…";
const WAIT_COMPLETED: &str = "Completed";
const WAIT_CANCELLED: &str = "Subagent cancelled: cancelled";
const WAIT_RUNNING: &str =
    "Still running when checked. The wait timed out; the task was not cancelled.";
const WAIT_UNAVAILABLE: &str =
    "Cannot retrieve this turn: its result is no longer retained. (turn_result_unavailable)";
const WAIT_UNKNOWN: &str =
    "Cannot retrieve this task: it is no longer available. (unknown task_id)";
const WAIT_CANCELLED_PENDING: &str = "Wait failed: cancelled";
const WAIT_DETAILS: &str = "Details (click to expand)";
const SEND_TOOL_USE_ID: &str = "task_send_presentation";
const SEND_MESSAGE: &str = "**Focus** on the parser";
const SEND_QUOTED_TEXT: &str = "│ Focus on the parser";
const SEND_UNKNOWN: &str = "Send failed: unknown task_id";
const LIFECYCLE_TOOL_USE_ID: &str = "task_lifecycle_presentation";
const SPAWN_QUOTED_PROMPT: &str = "│ do the thing";
const SPAWN_FAILED_UNKNOWN_TYPE: &str = "Spawn failed: unknown subagent type: bogus";
const DESPAWN_UNKNOWN: &str = "Despawn failed: unknown task_id";
const UNNAMED_TASK_LABEL: &str = "subagent";
const SEND_UNNAMED_LABEL: &str = "To subagent";

const NESTED_CHILD_PROMPT: &str = "child prompt";
const NESTED_CHILD_REPLY: &str = "child finished";
const LIST_TASKS_PROMPT: &str = "List my tasks";
const LISTING_TASK: &str = "List descendant tasks";
const RUNNING_SIBLING: &str = "Keep sibling running";
const TASK_IDLE: &str = "idle";
const TASK_RUNNING: &str = "running";
const TASK_DONE: &str = "done";
const TASK_LIST_TOOLS_PRELUDE: &str = r#"
makima.agent.tools = function(_, opts)
  if opts.audience == "general_sub" then
    return {
      { name = "task_list", description = "list", input_schema = { type = "object" } },
    }
  end
end
"#;

const SCENARIO_PLAIN: &str = "plain";
const SCENARIO_HAPPY: &str = "happy";
const SCENARIO_PROMPT_ERROR: &str = "prompt_error";
const SCENARIO_NESTED_FAILED: &str = "nested_failed";
const SCENARIO_PARTIAL_ERROR: &str = "partial_error";
const SCENARIO_RAISE: &str = "raise";

/// Stubs keyed by `opts.name` (the task's `description`). `makima.json` and
/// `makima.async` stays real; structured-output validation uses the real-driver tests.
const STUB_PRELUDE: &str = r#"
recorder = { prompts = {}, closed = 0, sessions = 0 }
local agents = {}
makima.state.register = function()
  local stored
  return {
    get = function() return stored and makima.json.decode(makima.json.encode(stored)), 0 end,
    update = function(_, ctx, fn)
      local value = fn(stored and makima.json.decode(makima.json.encode(stored)))
      stored = value
      return value, 1
    end,
  }
end
makima.agent.get = function(ctx, id)
  if recorder.can_control == false then return nil, "task is owned by another agent branch" end
  return agents[id]
end
local register_tool = makima.api.register_tool
makima.api.register_tool = function(spec)
  local original = spec.handler
  spec.handler = function(input, ctx)
    local proxy = setmetatable({}, { __index = function(_, key)
      if key == "agent" then return function() return { id = function() return "stub-owner" end } end end
      return function(_, ...) return ctx[key](ctx, ...) end
    end })
    return original(input, proxy)
  end
  if spec.name == "task_wait" or spec.name == "task_send" then
    local handler = spec.handler
    spec.handler = function(input, ctx)
      local reply = handler(input, ctx)
      recorder[spec.name .. "_state"] = reply.state
      return reply
    end
  end
  return register_tool(spec)
end

makima.agent.resolve_model = function(ctx, opts)
  recorder.resolve_opts = opts
  return { provider = "test", id = "model" }
end

makima.agent.system_prompt = function(ctx, opts)
  return "sys"
end

makima.agent.tools = function(ctx, opts)
  return {}
end

local behaviors = {}

behaviors.plain = function(agent, msg)
  return { text = "@PLAIN_TEXT@" }
end
behaviors.happy = behaviors.plain


behaviors.prompt_error = function(agent, msg)
  return nil, "@PROMPT_ERR@"
end

behaviors.nested_failed = function(agent, msg)
  if #recorder.prompts == 1 then
    return { text = "started" }
  end
  return nil, "@PROMPT_ERR@"
end

behaviors.partial_error = function(agent, msg)
  return { text = "@PARTIAL_TEXT@" }, "@CANCELLED_ERR@"
end

behaviors.raise = function(agent, msg)
  error("@RAISE_MSG@")
end

makima.agent.spawn = function(ctx, opts)
  recorder.sessions = recorder.sessions + 1
  recorder.has_local_tools = opts.local_tools ~= nil
  recorder.output_schema = opts.output_schema
  local agent = { opts = opts }
  local tickets = {}
  local latest
  function agent:id() return opts.name end
  agents[opts.name] = agents[opts.name] or agent
  function agent:turn(_, id) return tickets[id], tickets[id] == nil and "turn_result_unavailable" or nil end
  function agent:send(call_ctx, msg, submit_opts)
    assert(submit_opts.when == "join")
    if opts.name == "unresolved" then
      assert(submit_opts.existing_only == nil)
      local turn_id = tostring(#recorder.prompts)
      if #recorder.prompts >= @TURN_LIMIT@ then
        if msg ~= "@JOIN_PENDING_MESSAGE@" then return nil, "@TICKET_LIMIT_BUSY_ERR@" end
      else
        recorder.prompts[#recorder.prompts + 1] = msg
        turn_id = tostring(#recorder.prompts)
      end
      latest = {
        id = function() return turn_id end,
        result = function() return nil end,
        wait = function() return nil, "agent turn wait timed out" end,
      }
      tickets[turn_id] = latest
      return latest
    end
    recorder.prompts[#recorder.prompts + 1] = msg
    local res, err = behaviors[opts.name](self, msg)
    if not res then return nil, err end
    res.status = err and "cancelled" or "completed"
    res.error = err
    res.usage = { input_tokens = 0, output_tokens = 0 }
    local turn_id = tostring(#recorder.prompts)
    res.turn_id = turn_id
    res.agent_id = opts.name
    latest = {
      id = function() return turn_id end,
      result = function(_, ticket_ctx) return res end,
      wait = function(_, ticket_ctx, wait_opts) return res end,
    }
    tickets[turn_id] = latest
    return latest
  end
  function agent:status(call_ctx)
    return { status = "idle", queued = 0, input_tokens = 0, output_tokens = 0 }
  end
  function agent:latest_turn(call_ctx)
    return latest
  end
  function agent:close()
    recorder.closed = recorder.closed + 1
    return true
  end
  function agent:retire()
    return true
  end
  if opts.name == "runtime" then
    local serial = 0
    local latest
    local settled = {}
    local function admit(done)
      serial = serial + 1
      local id = "runtime-" .. tostring(serial)
      settled[id] = done
      local function result()
        if settled[id] then
          return { turn_id = id, text = id, status = "completed" }
        end
      end
      latest = {
        id = function() return id end,
        result = result,
        wait = function()
          local selected = result()
          if recorder.advance_during_wait then
            recorder.advance_during_wait = false
            admit(true)
          end
          if selected then return selected end
          return nil, "agent turn wait timed out"
        end,
      }
      tickets[id] = latest
      return latest
    end
    function agent:send(call_ctx, msg, submit_opts)
      assert(not submit_opts.existing_only)
      return admit(false)
    end
    function agent:latest_turn()
      return latest
    end
    recorder.advance = function(input)
      if input.settle then settled[input.settle] = true end
      if input.admit then admit(input.done == true) end
      recorder.advance_during_wait = input.advance_during_wait
      return latest:id()
    end
  end
  return agent
end

makima.api.register_tool({
  name = "advance_runtime_turn",
  description = "control runtime-created tickets",
  schema = {
    type = "object",
    properties = {
      admit = { type = "boolean" },
      done = { type = "boolean" },
      settle = { type = "string" },
      advance_during_wait = { type = "boolean" },
    },
  },
  handler = function(input)
    return recorder.advance(input)
  end,
})

makima.api.register_tool({
  name = "set_task_access",
  description = "set task access",
  schema = {
    type = "object",
    required = { "allowed" },
    properties = { allowed = { type = "boolean" } },
    additionalProperties = false,
  },
  audiences = { "main" },
  handler = function(input)
    recorder.can_control = input.allowed
    return "ok"
  end,
})

makima.api.register_tool({
  name = "probe",
  description = "recorder snapshot",
  schema = { type = "object", properties = {}, additionalProperties = false },
  audiences = { "main" },
  handler = function(input, ctx)
    local snap = {
      sessions = recorder.sessions,
      closed = recorder.closed,
      prompt_count = #recorder.prompts,
      has_local_tools = recorder.has_local_tools,
      output_schema = recorder.output_schema,
      wait_state = recorder.task_wait_state,
      send_state = recorder.task_send_state,
    }
    if recorder.resolve_opts then
      snap.resolve_opts = recorder.resolve_opts
    end
    if #recorder.prompts > 0 then
      snap.prompts = recorder.prompts
    end
    return (makima.json.encode(snap))
  end,
})
"#;

fn load_task_host() -> (Arc<ToolRegistry>, PluginHost) {
    load_task_host_with_opts(serde_json::Map::new())
}

fn load_task_host_with_opts(
    opts: serde_json::Map<String, serde_json::Value>,
) -> (Arc<ToolRegistry>, PluginHost) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let prelude = STUB_PRELUDE
        .replace("@PLAIN_TEXT@", PLAIN_TEXT)
        .replace("@PROMPT_ERR@", PROMPT_ERR_MSG)
        .replace("@RAISE_MSG@", RAISE_MSG)
        .replace("@PARTIAL_TEXT@", PARTIAL_TEXT)
        .replace("@CANCELLED_ERR@", CANCELLED_ERR)
        .replace("@TURN_LIMIT@", &RETAINED_TURN_LIMIT.to_string())
        .replace("@JOIN_PENDING_MESSAGE@", JOIN_PENDING_MESSAGE)
        .replace("@TICKET_LIMIT_BUSY_ERR@", TICKET_LIMIT_BUSY_ERR);
    host.load_source_with_opts(
        "task_policy",
        &format!("{prelude}\n{TASK_PLUGIN_SRC}"),
        opts,
    )
    .unwrap();
    (reg, host)
}

fn load_task_host_in_mode(mode: &str) -> (Arc<ToolRegistry>, PluginHost) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let prelude = STUB_PRELUDE
        .replace("@PLAIN_TEXT@", PLAIN_TEXT)
        .replace("@PROMPT_ERR@", PROMPT_ERR_MSG)
        .replace("@RAISE_MSG@", RAISE_MSG)
        .replace("@TURN_LIMIT@", &RETAINED_TURN_LIMIT.to_string())
        .replace("@JOIN_PENDING_MESSAGE@", JOIN_PENDING_MESSAGE)
        .replace("@TICKET_LIMIT_BUSY_ERR@", TICKET_LIMIT_BUSY_ERR);
    let mode_stub = format!(
        r#"
        local register_tool = makima.api.register_tool
        makima.api.register_tool = function(spec)
            local handler = spec.handler
            spec.handler = function(input, ctx)
                return handler(input, {{
                    agent = function() return {{ id = function() return "stub-owner" end }} end,
                    mode = function() return {mode:?} end,
                    tool_output_lines = function() return ctx:tool_output_lines() end,
                }})
            end
            return register_tool(spec)
        end
    "#
    );
    host.load_source_with_opts(
        "task_policy",
        &format!("{prelude}{mode_stub}\n{TASK_PLUGIN_SRC}"),
        serde_json::Map::new(),
    )
    .unwrap();
    (reg, host)
}

fn exec_tool(reg: &ToolRegistry, name: &str, input: Value) -> Result<String, String> {
    let entry = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"));
    let inv = entry.tool.parse(&input).expect("parse failed");
    let ctx = stub_ctx(&AgentMode::Build);
    smol::block_on(async { inv.execute(&ctx).await })
        .output
        .map(|out| match out {
            ToolOutput::Plain(s) | ToolOutput::Markdown(s) => s.text,
            other => panic!("unexpected output: {other:?}"),
        })
}

/// Runs a tool and parses its `llm_output` as JSON (the four-lifecycle tools
/// return JSON strings).
fn exec_tool_json(reg: &ToolRegistry, name: &str, input: Value) -> Value {
    let out = exec_tool(reg, name, input).expect("tool failed");
    serde_json::from_str(&out).expect("tool returned invalid json")
}

fn exec_tool_json_with_ctx(
    reg: &ToolRegistry,
    ctx: &ToolContext,
    name: &str,
    input: Value,
) -> Value {
    support::exec_tool(reg, ctx, name, input).expect("tool failed")
}

fn probe(reg: &ToolRegistry) -> Value {
    let out = exec_tool(reg, PROBE_TOOL, json!({})).expect("probe failed");
    serde_json::from_str(&out).expect("probe returned invalid json")
}

fn task_input(scenario: &str, output_schema: Option<Value>) -> Value {
    let mut input = json!({ "description": scenario, "prompt": TASK_PROMPT });
    if let Some(schema) = output_schema {
        input["output_schema"] = schema;
    }
    input
}

/// Spawns a task and blocks in `task_wait` on its first turn. A turn that
/// settles with an error comes back as `Err`, like a failed spawn.
fn spawn_and_wait(reg: &ToolRegistry, ctx: &ToolContext, input: Value) -> Result<Value, String> {
    let spawned = support::exec_tool(reg, ctx, TASK_SPAWN_TOOL, input)?;
    let waited = support::exec_tool(
        reg,
        ctx,
        TASK_WAIT_TOOL,
        json!({ "task_id": spawned["task_id"], "turn_id": spawned["turn_id"] }),
    )?;
    match waited["error"].as_str() {
        Some(error) => Err(error.to_owned()),
        None => Ok(waited["result"].clone()),
    }
}

fn spawn_and_wait_stub(reg: &ToolRegistry, input: Value) -> Result<Value, String> {
    spawn_and_wait(reg, &stub_ctx(&AgentMode::Build), input)
}

const FULL_MODEL_SPEC: &str = "gateway/ollama/glm-5.2";

#[test]
fn model_spec_forwards_full_spec_to_resolve_model() {
    let (reg, _host) = load_task_host();
    let mut input = task_input(SCENARIO_PLAIN, None);
    input["model"] = json!(FULL_MODEL_SPEC);
    let result = spawn_and_wait_stub(&reg, input).expect("task with model spec failed");
    assert_eq!(result["text"], PLAIN_TEXT);

    let snap = probe(&reg);
    let opts = snap["resolve_opts"]
        .as_object()
        .expect("resolve_opts missing");
    assert_eq!(opts["model"], json!(FULL_MODEL_SPEC));
    assert!(
        opts.get("tier").is_none_or(Value::is_null),
        "tier should be unset when only model spec is given"
    );
}

#[test]
fn model_spec_ignored_when_allow_model_off() {
    let mut opts = serde_json::Map::new();
    opts.insert("allow_model".into(), json!(false));
    let (reg, _host) = load_task_host_with_opts(opts);
    let mut input = task_input(SCENARIO_PLAIN, None);
    input["model"] = json!(FULL_MODEL_SPEC);
    let result = spawn_and_wait_stub(&reg, input).expect("task with model spec failed");
    assert_eq!(result["text"], PLAIN_TEXT);

    let snap = probe(&reg);
    let opts = snap["resolve_opts"]
        .as_object()
        .expect("resolve_opts missing");
    assert!(
        opts.get("model").is_none_or(Value::is_null),
        "model should not be forwarded when allow_model is off"
    );
}

fn answer_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "answer": { "type": "string" } },
        "required": ["answer"],
        "additionalProperties": false,
    })
}

#[test_case::test_case(json!({"subagent_type": "bogus"}), UNKNOWN_SUBAGENT_ERR ; "unknown_subagent_type")]
fn bad_input_errors_before_any_session(extra: Value, expected_prefix: &str) {
    let (reg, _host) = load_task_host();
    let mut input = task_input(SCENARIO_PLAIN, None);
    for (k, v) in extra.as_object().unwrap() {
        input[k.as_str()] = v.clone();
    }
    let err = exec_tool(&reg, TASK_SPAWN_TOOL, input).unwrap_err();
    assert!(err.starts_with(expected_prefix), "got: {err}");
    let snap = probe(&reg);
    assert_eq!(snap["sessions"], json!(0));
    assert_eq!(snap["prompt_count"], json!(0));
}

#[test]
fn general_task_blocked_in_plan_mode() {
    let (reg, _host) = load_task_host_in_mode("plan");
    let mut input = task_input(SCENARIO_PLAIN, None);
    input["subagent_type"] = json!("general");
    let err = exec_tool(&reg, TASK_SPAWN_TOOL, input)
        .expect_err("general subagents must be blocked while in plan mode");
    assert!(err.contains("blocked in plan mode"), "got: {err}");
    let snap = probe(&reg);
    assert_eq!(snap["sessions"], json!(0));
    assert_eq!(snap["prompt_count"], json!(0));
}

#[test]
fn research_and_reviewer_allowed_in_plan_mode() {
    let (reg, _host) = load_task_host_in_mode("plan");
    let mut research = task_input(SCENARIO_PLAIN, None);
    research["subagent_type"] = json!("research");
    exec_tool(&reg, TASK_SPAWN_TOOL, research).expect("research must be allowed in plan mode");

    let mut reviewer = task_input(SCENARIO_HAPPY, None);
    reviewer["subagent_type"] = json!("plan_reviewer");
    exec_tool(&reg, TASK_SPAWN_TOOL, reviewer).expect("plan_reviewer must be allowed in plan mode");

    let snap = probe(&reg);
    assert_eq!(snap["sessions"], json!(2));
}

/// Esc during a sub-agent run: the turn settles with both an error and
/// whatever the sub-agent managed to say, and half a transcript is worth
/// more to the model than a bare "cancelled".
#[test]
fn interrupted_turn_reports_the_partial_transcript() {
    let (reg, _host) = load_task_host();
    let spawned = exec_tool_json(
        &reg,
        TASK_SPAWN_TOOL,
        task_input(SCENARIO_PARTIAL_ERROR, None),
    );
    let waited = exec_tool_json(
        &reg,
        TASK_WAIT_TOOL,
        json!({ "task_id": spawned["task_id"] }),
    );
    assert_eq!(waited["error"], CANCELLED_ERR);
    assert_eq!(waited["result"]["text"], PARTIAL_TEXT);
}

#[test]
fn plain_path_returns_text_without_local_tools() {
    let (reg, _host) = load_task_host();
    let result = spawn_and_wait_stub(&reg, task_input(SCENARIO_PLAIN, None)).unwrap();
    assert_eq!(result["text"], PLAIN_TEXT);
    exec_tool_json(&reg, "task_despawn", json!({ "task_id": SCENARIO_PLAIN }));

    let snap = probe(&reg);
    assert_eq!(snap["has_local_tools"], json!(false));
    assert_eq!(snap["prompt_count"], json!(1));
    assert_eq!(snap["prompts"][0], json!(TASK_PROMPT));
    assert_eq!(snap["closed"], json!(1));
}

#[test]
fn raising_prompt_preserves_error_and_next_spawn() {
    let (reg, _host) = load_task_host();
    let err = exec_tool(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_RAISE, None)).unwrap_err();
    assert!(err.contains(RAISE_MSG), "got: {err}");

    let result = spawn_and_wait_stub(&reg, task_input(SCENARIO_PLAIN, None)).unwrap();
    assert_eq!(result["text"], PLAIN_TEXT);
}

// --- Four-tool async lifecycle (AC.1 - AC.5, AC.7) --------------------------

#[test]
fn managed_general_child_can_access_all_nested_lifecycle_tools() {
    let provider = Arc::new(support::CannedProvider::new(vec![support::canned_reply(
        "done",
    )]));
    let (ctx, _rx, _trigger) = support::ctx_with_provider(Arc::clone(&provider));
    let (reg, _host, ctx) = load_real_driver_host(&ctx);

    let mut input = task_input(SCENARIO_PLAIN, None);
    input["subagent_type"] = json!("general");
    let output = spawn_and_wait(&reg, &ctx, input)
        .expect("general child should complete after rejected mutation attempts");
    assert_eq!(output["text"], "done");

    let filter = ToolFilter::All;
    let description_ctx = DescriptionContext {
        filter: &filter,
        audience: ToolAudience::GENERAL_SUB,
        workflow: false,
        mcp: false,
    };
    for name in [TASK_SPAWN_TOOL, TASK_WAIT_TOOL, "task_send", "task_despawn"] {
        assert!(
            !reg.get(name)
                .expect("lifecycle tool is registered")
                .tool
                .description(&description_ctx)
                .is_empty(),
            "general child cannot invoke {name}"
        );
    }
}

/// What one task tool call showed: its body, header, and the agent the
/// header links to.
type ToolView = (BufferSnapshot, Option<BufferSnapshot>, Option<String>);

fn tool_snapshots(rx: &flume::Receiver<Envelope>, tool_use_id: &str) -> ToolView {
    let mut body = None;
    let mut live_body = None;
    let mut header = None;
    let mut link = None;
    for env in rx.drain() {
        match env.event {
            AgentEvent::ToolSnapshot { call, snapshot, .. } => {
                assert_eq!(call.id, tool_use_id);
                body = Some(snapshot);
            }
            AgentEvent::LiveToolBuf { call, body } => {
                assert_eq!(call.id, tool_use_id);
                live_body = Some(body);
            }
            AgentEvent::ToolHeaderSnapshot {
                call,
                snapshot,
                agent,
                ..
            } => {
                assert_eq!(call.id, tool_use_id);
                header = Some(snapshot);
                link = agent;
            }
            _ => {}
        }
    }
    // The UI keeps reading the returned body after the call, so a live run's
    // final view is that buf, including Markdown rendered in the background.
    let body = live_body.map(|live| live.take()).or(body);
    (body.expect("tool body"), header, link)
}

#[test_case::test_case(SCENARIO_PLAIN, None, WAIT_COMPLETED, Some(PLAIN_TEXT) ; "plain")]
#[test_case::test_case(SCENARIO_PARTIAL_ERROR, None, WAIT_CANCELLED, Some(PARTIAL_TEXT) ; "cancelled")]
#[test_case::test_case(SCENARIO_UNRESOLVED, None, WAIT_RUNNING, None ; "timeout")]
#[test_case::test_case(SCENARIO_PLAIN, Some(TURN_UNAVAILABLE_ERR), WAIT_UNAVAILABLE, None ; "unavailable_turn")]
#[test_case::test_case(UNKNOWN_TASK_ID, Some(UNKNOWN_TASK_ERR), WAIT_UNKNOWN, None ; "unknown_task")]
fn task_wait_presentation_matches_standalone_restore(
    scenario: &str,
    error: Option<&str>,
    status: &str,
    report: Option<&str>,
) {
    let (reg, host) = load_task_host();
    let mut input = if scenario == UNKNOWN_TASK_ID {
        json!({ "task_id": UNKNOWN_TASK_ID })
    } else {
        let spawned = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(scenario, None));
        json!({ "task_id": spawned["task_id"], "turn_id": spawned["turn_id"] })
    };
    if error == Some(TURN_UNAVAILABLE_ERR) {
        input["turn_id"] = json!(UNAVAILABLE_TURN_ID);
    }
    if scenario == SCENARIO_UNRESOLVED {
        input["timeout"] = json!(0);
    }
    let (tx, rx) = flume::unbounded();
    let event_tx = EventSender::new(tx);
    let ctx = stub_ctx_with(&AgentMode::Build, Some(&event_tx), Some(WAIT_TOOL_USE_ID));
    let invocation = reg.get(TASK_WAIT_TOOL).unwrap().tool.parse(&input).unwrap();
    let start_header = smol::block_on(invocation.start_header()).text();
    let result = smol::block_on(invocation.execute(&ctx));
    host.load_source("barrier", "").unwrap();
    let live = tool_snapshots(&rx, WAIT_TOOL_USE_ID);
    let state = probe(&reg).get("wait_state").cloned();
    let expected_state = (scenario != UNKNOWN_TASK_ID).then(|| json!({ "description": scenario }));
    assert_eq!(state, expected_state);
    let output = match error {
        Some(error) => {
            assert_eq!(result.output.unwrap_err(), error);
            error.to_owned()
        }
        None => {
            let ToolOutput::Plain(output) = result.output.unwrap() else {
                panic!("expected plain task_wait output");
            };
            assert_eq!(output.state, expected_state);
            let expected = if scenario == SCENARIO_UNRESOLVED {
                json!({ "status": "running" })
            } else {
                let mut result = json!({
                    "text": report.unwrap(),
                    "turn_id": input["turn_id"],
                    "status": "completed",
                    "error": false,
                });
                let mut expected = json!({ "status": "done", "error": false });
                if scenario == SCENARIO_PARTIAL_ERROR {
                    result["status"] = json!("cancelled");
                    result["error"] = json!(CANCELLED_ERR);
                    expected["error"] = json!(CANCELLED_ERR);
                }
                expected["result"] = result;
                expected
            };
            assert_eq!(
                serde_json::from_str::<Value>(&output.text).unwrap(),
                expected
            );
            output.text
        }
    };
    let known = scenario != UNKNOWN_TASK_ID;
    let expected_body = match report {
        Some(report) => format!("{status}\n\n{report}\n{WAIT_DETAILS}"),
        None if known => format!("{status}\n{WAIT_DETAILS}"),
        None => status.to_owned(),
    };
    assert_eq!(live.0.text(), expected_body);
    assert_eq!(
        live.0.lines[0].spans[0].style,
        SpanStyle::Named(if error.is_some() || scenario == SCENARIO_PARTIAL_ERROR {
            "error".to_owned()
        } else {
            "dim".to_owned()
        })
    );
    let expected_header = if known { scenario } else { UNNAMED_TASK_LABEL };
    assert_eq!(start_header, expected_header);
    assert_eq!(live.1.as_ref().unwrap().text(), expected_header);
    let task_id = input["task_id"].as_str().unwrap();
    assert_eq!(live.2.as_deref(), known.then_some(task_id));

    let (_restore_reg, restore_host) = load_task_host();
    let handle = restore_host.event_handle();
    let (tx, rx) = flume::unbounded();
    handle.request_restore(
        RestoreItem {
            state_target: None,
            header_only: false,
            tool: Arc::from(TASK_WAIT_TOOL),
            tool_use_id: WAIT_TOOL_USE_ID.to_owned(),
            input,
            output,
            is_error: error.is_some(),
            tool_output_lines: ctx.tool_output_lines,
            theme_gen: None,
            clicks: Vec::new(),
            state,
        },
        EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();
    restore_host.load_source("barrier", "").unwrap();
    assert_eq!(tool_snapshots(&rx, WAIT_TOOL_USE_ID), live);
}

#[test_case::test_case(SCENARIO_PLAIN, None ; "queued")]
#[test_case::test_case(UNKNOWN_TASK_ID, Some(SEND_UNKNOWN) ; "unknown_task")]
fn task_send_presentation_shows_message_and_matches_restore(scenario: &str, failure: Option<&str>) {
    let (reg, host) = load_task_host();
    let task_id = if scenario == UNKNOWN_TASK_ID {
        json!(UNKNOWN_TASK_ID)
    } else {
        exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(scenario, None))["task_id"].clone()
    };
    let input = json!({ "task_id": task_id, "message": SEND_MESSAGE });
    let (tx, rx) = flume::unbounded();
    let event_tx = EventSender::new(tx);
    let ctx = stub_ctx_with(&AgentMode::Build, Some(&event_tx), Some(SEND_TOOL_USE_ID));
    let invocation = reg.get(TASK_SEND_TOOL).unwrap().tool.parse(&input).unwrap();
    let start_header = smol::block_on(invocation.start_header()).text();
    let result = smol::block_on(invocation.execute(&ctx));
    host.load_source("barrier", "").unwrap();
    let live = tool_snapshots(&rx, SEND_TOOL_USE_ID);
    let state = probe(&reg).get("send_state").cloned();
    let known = scenario != UNKNOWN_TASK_ID;
    assert_eq!(state, known.then(|| json!({ "description": scenario })));
    let output = if known {
        let ToolOutput::Plain(output) = result.output.unwrap() else {
            panic!("expected plain task_send output");
        };
        assert_eq!(output.state, state);
        let queued = serde_json::from_str::<Value>(&output.text).unwrap();
        assert_eq!(queued["queued"], json!(true));
        output.text
    } else {
        let error = result.output.unwrap_err();
        assert_eq!(error, UNKNOWN_TASK_ERR);
        error
    };

    let expected_body = match failure {
        Some(failure) => format!("{SEND_QUOTED_TEXT}\n{failure}"),
        None => SEND_QUOTED_TEXT.to_owned(),
    };
    assert_eq!(live.0.text(), expected_body);
    assert_eq!(
        live.0.lines.last().unwrap().spans[0].style,
        SpanStyle::Named(if known { "dim" } else { "error" }.to_owned())
    );
    let expected_header = if known {
        format!("To \"{scenario}\"")
    } else {
        SEND_UNNAMED_LABEL.to_owned()
    };
    assert_eq!(start_header, expected_header);
    assert_eq!(live.1.as_ref().unwrap().text(), expected_header);
    let task_id = input["task_id"].as_str().unwrap();
    assert_eq!(live.2.as_deref(), known.then_some(task_id));

    let (_restore_reg, restore_host) = load_task_host();
    let handle = restore_host.event_handle();
    let (tx, rx) = flume::unbounded();
    handle.request_restore(
        RestoreItem {
            state_target: None,
            header_only: false,
            tool: Arc::from(TASK_SEND_TOOL),
            tool_use_id: SEND_TOOL_USE_ID.to_owned(),
            input,
            output,
            is_error: !known,
            tool_output_lines: ctx.tool_output_lines,
            theme_gen: None,
            clicks: Vec::new(),
            state,
        },
        EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();
    restore_host.load_source("barrier", "").unwrap();
    assert_eq!(tool_snapshots(&rx, SEND_TOOL_USE_ID), live);
}

#[derive(Clone, Copy, Debug)]
enum LifecycleCase {
    Spawn,
    SpawnRejected,
    Despawn,
    DespawnUnknown,
}

#[test_case::test_case(LifecycleCase::Spawn, SPAWN_QUOTED_PROMPT.to_owned(), Some(SCENARIO_PLAIN.to_owned()) ; "spawn_quotes_prompt")]
#[test_case::test_case(
    LifecycleCase::SpawnRejected,
    format!("{SPAWN_QUOTED_PROMPT}\n{SPAWN_FAILED_UNKNOWN_TYPE}"),
    Some(SCENARIO_PLAIN.to_owned()) ;
    "spawn_failure_follows_prompt"
)]
#[test_case::test_case(LifecycleCase::Despawn, String::new(), Some(SCENARIO_PLAIN.to_owned()) ; "despawn_header_only")]
#[test_case::test_case(
    LifecycleCase::DespawnUnknown,
    DESPAWN_UNKNOWN.to_owned(),
    Some(UNNAMED_TASK_LABEL.to_owned()) ;
    "despawn_failure_line"
)]
fn task_lifecycle_presentation_matches_restore(
    case: LifecycleCase,
    expected_body: String,
    expected_header: Option<String>,
) {
    let (reg, host) = load_task_host();
    let (tool, input) = match case {
        LifecycleCase::Spawn => (TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None)),
        LifecycleCase::SpawnRejected => {
            let mut input = task_input(SCENARIO_PLAIN, None);
            input["subagent_type"] = json!("bogus");
            (TASK_SPAWN_TOOL, input)
        }
        LifecycleCase::Despawn => {
            let spawned = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None));
            (TASK_DESPAWN_TOOL, json!({ "task_id": spawned["task_id"] }))
        }
        LifecycleCase::DespawnUnknown => (TASK_DESPAWN_TOOL, json!({ "task_id": UNKNOWN_TASK_ID })),
    };
    let (tx, rx) = flume::unbounded();
    let event_tx = EventSender::new(tx);
    let ctx = stub_ctx_with(
        &AgentMode::Build,
        Some(&event_tx),
        Some(LIFECYCLE_TOOL_USE_ID),
    );
    let invocation = reg.get(tool).unwrap().tool.parse(&input).unwrap();
    let result = smol::block_on(invocation.execute(&ctx));
    host.load_source("barrier", "").unwrap();
    let live = tool_snapshots(&rx, LIFECYCLE_TOOL_USE_ID);
    let failed = matches!(
        case,
        LifecycleCase::SpawnRejected | LifecycleCase::DespawnUnknown
    );
    let (output, state) = match result.output {
        Ok(ToolOutput::Plain(output)) if !failed => (output.text, output.state),
        Err(error) if failed => (error, None),
        other => panic!("unexpected {tool} output: {other:?}"),
    };
    let expected_state =
        matches!(case, LifecycleCase::Despawn).then(|| json!({ "description": SCENARIO_PLAIN }));
    assert_eq!(state, expected_state);

    assert_eq!(live.0.text(), expected_body);
    assert_eq!(live.1.as_ref().map(BufferSnapshot::text), expected_header);
    let expected_link = match case {
        LifecycleCase::Spawn => serde_json::from_str::<Value>(&output).unwrap()["task_id"]
            .as_str()
            .map(str::to_owned),
        LifecycleCase::Despawn => input["task_id"].as_str().map(str::to_owned),
        LifecycleCase::SpawnRejected | LifecycleCase::DespawnUnknown => None,
    };
    assert_eq!(live.2, expected_link);

    let (_restore_reg, restore_host) = load_task_host();
    let handle = restore_host.event_handle();
    let (tx, rx) = flume::unbounded();
    handle.request_restore(
        RestoreItem {
            state_target: None,
            header_only: false,
            tool: Arc::from(tool),
            tool_use_id: LIFECYCLE_TOOL_USE_ID.to_owned(),
            input,
            output,
            is_error: failed,
            tool_output_lines: ctx.tool_output_lines,
            theme_gen: None,
            clicks: Vec::new(),
            state,
        },
        EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();
    restore_host.load_source("barrier", "").unwrap();
    assert_eq!(tool_snapshots(&rx, LIFECYCLE_TOOL_USE_ID), live);
}

#[test_case::test_case(true ; "task_links")]
#[test_case::test_case(false ; "background_call_does_not_link")]
fn task_stop_links_only_a_resolved_task(known: bool) {
    let (reg, host) = load_task_host();
    let task_id = if known {
        exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None))["task_id"]
            .as_str()
            .unwrap()
            .to_owned()
    } else {
        UNKNOWN_TASK_ID.to_owned()
    };
    let input = json!({ "task_id": task_id });
    let (tx, rx) = flume::unbounded();
    let event_tx = EventSender::new(tx);
    let ctx = stub_ctx_with(
        &AgentMode::Build,
        Some(&event_tx),
        Some(LIFECYCLE_TOOL_USE_ID),
    );
    let invocation = reg.get(TASK_STOP_TOOL).unwrap().tool.parse(&input).unwrap();
    let result = smol::block_on(invocation.execute(&ctx));
    host.load_source("barrier", "").unwrap();
    let live = tool_snapshots(&rx, LIFECYCLE_TOOL_USE_ID);
    let (output, is_error, state) = match result.output {
        Ok(ToolOutput::Plain(output)) => (output.text, false, output.state),
        Ok(other) => panic!("unexpected task_stop output: {other:?}"),
        Err(error) => (error, true, None),
    };
    assert_eq!(state.is_some(), known);
    assert_eq!(live.2.as_deref(), known.then_some(task_id.as_str()));
    let expected_header = if known {
        SCENARIO_PLAIN
    } else {
        UNKNOWN_TASK_ID
    };
    assert_eq!(live.1.as_ref().unwrap().text(), expected_header);

    let (_restore_reg, restore_host) = load_task_host();
    let handle = restore_host.event_handle();
    let (tx, rx) = flume::unbounded();
    handle.request_restore(
        RestoreItem {
            state_target: None,
            header_only: false,
            tool: Arc::from(TASK_STOP_TOOL),
            tool_use_id: LIFECYCLE_TOOL_USE_ID.to_owned(),
            input,
            output,
            is_error,
            tool_output_lines: ctx.tool_output_lines,
            theme_gen: None,
            clicks: Vec::new(),
            state,
        },
        EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();
    restore_host.load_source("barrier", "").unwrap();
    assert_eq!(tool_snapshots(&rx, LIFECYCLE_TOOL_USE_ID), live);
}

#[test]
fn task_wait_uses_runtime_retention_beyond_the_old_ticket_cap() {
    let (reg, _host) = load_task_host();
    let first = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None));
    let task_id = first["task_id"].as_str().unwrap();
    let mut latest = first["turn_id"].clone();
    for _ in 0..RETAINED_TURN_LIMIT {
        latest = exec_tool_json(
            &reg,
            "task_send",
            json!({"task_id": task_id, "message": TASK_PROMPT}),
        )["turn_id"]
            .clone();
    }
    assert_eq!(
        exec_tool(
            &reg,
            TASK_WAIT_TOOL,
            json!({"task_id": task_id, "turn_id": first["turn_id"]})
        )
        .map(|output| serde_json::from_str::<Value>(&output).unwrap()["result"]["turn_id"].clone())
        .unwrap(),
        first["turn_id"]
    );
    let result = exec_tool_json(&reg, TASK_WAIT_TOOL, json!({"task_id": task_id}));
    assert_eq!(result["result"]["turn_id"], latest);
    assert_eq!(result["result"]["text"], PLAIN_TEXT);
    exec_tool_json(&reg, "task_despawn", json!({"task_id": task_id}));
    assert_eq!(probe(&reg)["closed"], json!(1));
}

#[test]
fn implicit_runtime_ticket_is_retained_without_following_successors() {
    let (reg, _host) = load_task_host();
    let spawned = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input("runtime", None));
    let task_id = &spawned["task_id"];
    let selected = exec_tool(
        &reg,
        "advance_runtime_turn",
        json!({"admit": true, "done": true, "advance_during_wait": true}),
    )
    .unwrap();
    let implicit = exec_tool_json(&reg, TASK_WAIT_TOOL, json!({"task_id": task_id}));
    assert_eq!(implicit["result"]["turn_id"], selected);
    let explicit = exec_tool_json(
        &reg,
        TASK_WAIT_TOOL,
        json!({"task_id": task_id, "turn_id": selected}),
    );
    assert_eq!(explicit, implicit);
    let successor = exec_tool_json(&reg, TASK_WAIT_TOOL, json!({"task_id": task_id}));
    assert_ne!(
        successor["result"]["turn_id"],
        implicit["result"]["turn_id"]
    );
}

#[test]
fn runtime_turns_remain_addressable_beyond_the_old_ticket_cap() {
    let (reg, _host) = load_task_host();
    let spawned = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input("runtime", None));
    let task_id = &spawned["task_id"];
    for _ in 0..=RETAINED_TURN_LIMIT {
        let id = exec_tool(&reg, "advance_runtime_turn", json!({"admit": true})).unwrap();
        let pending = exec_tool_json(
            &reg,
            TASK_WAIT_TOOL,
            json!({"task_id": task_id, "turn_id": id, "timeout": 0}),
        );
        assert_eq!(pending["status"], "running");
    }
    exec_tool(
        &reg,
        "advance_runtime_turn",
        json!({"settle": spawned["turn_id"]}),
    )
    .unwrap();
    let first = exec_tool_json(
        &reg,
        TASK_WAIT_TOOL,
        json!({"task_id": task_id, "turn_id": spawned["turn_id"]}),
    );
    assert_eq!(first["result"]["turn_id"], spawned["turn_id"]);
}

#[test]
fn task_ticket_limit_atomically_rejects_successors_but_joins_pending_work() {
    let (reg, _host) = load_task_host();
    let first = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_UNRESOLVED, None));
    let task_id = first["task_id"].as_str().unwrap();
    let mut latest = first["turn_id"].clone();
    for _ in 1..RETAINED_TURN_LIMIT {
        latest = exec_tool_json(
            &reg,
            "task_send",
            json!({"task_id": task_id, "message": TASK_PROMPT}),
        )["turn_id"]
            .clone();
    }
    assert_eq!(
        exec_tool(
            &reg,
            "task_send",
            json!({"task_id": task_id, "message": TASK_PROMPT}),
        )
        .unwrap_err(),
        TICKET_LIMIT_BUSY_ERR
    );
    let joined = exec_tool_json(
        &reg,
        "task_send",
        json!({"task_id": task_id, "message": JOIN_PENDING_MESSAGE}),
    );
    assert_eq!(joined["turn_id"], latest);
    assert_eq!(probe(&reg)["prompt_count"], RETAINED_TURN_LIMIT);
    assert_eq!(probe(&reg)["closed"], 0);
    let first_pending = exec_tool_json(
        &reg,
        TASK_WAIT_TOOL,
        json!({"task_id": task_id, "turn_id": first["turn_id"], "timeout": 0}),
    );
    assert_eq!(first_pending["status"], "running");
    exec_tool_json(&reg, "task_despawn", json!({"task_id": task_id}));
}

#[test]
fn general_subagent_nested_task_lifecycle() {
    let (reg, _host) = load_task_host();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.audience = ToolAudience::GENERAL_SUB;
    let spawned = exec_tool_json_with_ctx(
        &reg,
        &ctx,
        TASK_SPAWN_TOOL,
        task_input(SCENARIO_PLAIN, None),
    );
    let task_id = spawned["task_id"].as_str().unwrap();
    let status = exec_tool_json_with_ctx(&reg, &ctx, TASK_WAIT_TOOL, json!({ "task_id": task_id }));
    assert_eq!(status["status"], json!("done"));
    assert_eq!(status["result"]["text"], json!(PLAIN_TEXT));

    let queued = exec_tool_json_with_ctx(
        &reg,
        &ctx,
        "task_send",
        json!({ "task_id": task_id, "message": "follow up" }),
    );
    assert_eq!(queued["queued"], json!(true));

    let closed = exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": task_id }));
    assert_eq!(closed["ok"], json!(true));
}

#[test]
fn spawn_forwards_output_schema_without_lua_local_tools() {
    let (reg, _host) = load_task_host();
    let out = exec_tool_json(
        &reg,
        TASK_SPAWN_TOOL,
        task_input(SCENARIO_HAPPY, Some(answer_schema())),
    );
    assert!(
        out.get("task_id").and_then(Value::as_str).is_some(),
        "structured spawn must return a task_id: {out}"
    );
    let snap = probe(&reg);
    assert_eq!(snap["has_local_tools"], json!(false));
    assert_eq!(snap["output_schema"], answer_schema());
}

#[test]
fn duplicate_task_id_is_rejected_without_overwrite() {
    let (reg, _host) = load_task_host();
    let first = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None));
    let task_id = first["task_id"].as_str().unwrap();

    let error = exec_tool(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None)).unwrap_err();
    assert!(error.contains(DUPLICATE_TASK_ID_ERR), "{error}");

    let status = exec_tool_json(&reg, TASK_WAIT_TOOL, json!({ "task_id": task_id }));
    assert_eq!(status["status"], json!("done"));
    let snap = probe(&reg);
    assert_eq!(snap["sessions"], json!(2));
    assert_eq!(snap["closed"], json!(1));
}

#[test]
fn failed_initial_admission_closes_new_session() {
    let (reg, _host) = load_task_host();
    let error = exec_tool(
        &reg,
        TASK_SPAWN_TOOL,
        task_input(SCENARIO_PROMPT_ERROR, None),
    )
    .unwrap_err();
    assert_eq!(error, PROMPT_ERR_MSG);
    let snapshot = probe(&reg);
    assert_eq!(snapshot["sessions"], json!(1));
    assert_eq!(snapshot["closed"], json!(1));
    assert!(
        exec_tool(
            &reg,
            TASK_WAIT_TOOL,
            json!({ "task_id": SCENARIO_PROMPT_ERROR })
        )
        .unwrap_err()
        .contains(UNKNOWN_TASK_ERR)
    );
}

#[test]
fn failed_later_admission_preserves_existing_session() {
    let (reg, _host) = load_task_host();
    let spawned = exec_tool_json(
        &reg,
        TASK_SPAWN_TOOL,
        task_input(SCENARIO_NESTED_FAILED, None),
    );
    let task_id = spawned["task_id"].as_str().unwrap();
    assert_eq!(
        exec_tool(
            &reg,
            "task_send",
            json!({ "task_id": task_id, "message": "rejected" })
        )
        .unwrap_err(),
        PROMPT_ERR_MSG
    );
    assert_eq!(probe(&reg)["closed"], json!(0));
    let retained = exec_tool_json(
        &reg,
        TASK_WAIT_TOOL,
        json!({ "task_id": task_id, "turn_id": spawned["turn_id"] }),
    );
    assert_eq!(retained["status"], json!("done"));
    assert_eq!(retained["result"]["text"], json!("started"));
    let despawned = exec_tool_json(&reg, "task_despawn", json!({ "task_id": task_id }));
    assert_eq!(despawned["ok"], json!(true));
    assert_eq!(probe(&reg)["closed"], json!(1));
}

#[test]
fn lifecycle_tools_deny_cross_branch_access_without_mutating_task() {
    const ACCESS_ERR: &str = "task is owned by another agent branch";

    let (reg, _host) = load_task_host();
    let spawn = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None));
    let task_id = spawn["task_id"].as_str().unwrap();
    exec_tool(&reg, "set_task_access", json!({ "allowed": false })).unwrap();

    for tool in [TASK_WAIT_TOOL, "task_send", "task_despawn"] {
        let input = if tool == "task_send" {
            json!({ "task_id": task_id, "message": "forbidden" })
        } else {
            json!({ "task_id": task_id })
        };
        assert_eq!(exec_tool(&reg, tool, input).unwrap_err(), ACCESS_ERR);
    }

    exec_tool(&reg, "set_task_access", json!({ "allowed": true })).unwrap();
    let status = exec_tool_json(&reg, TASK_WAIT_TOOL, json!({ "task_id": task_id }));
    assert_eq!(status["status"], json!("done"));
    let closed = exec_tool_json(&reg, "task_despawn", json!({ "task_id": task_id }));
    assert_eq!(closed["ok"], json!(true));
}

#[test]
fn despawn_preserves_task_results() {
    let (reg, _host) = load_task_host();
    let spawn = exec_tool_json(&reg, TASK_SPAWN_TOOL, task_input(SCENARIO_PLAIN, None));
    let task_id = spawn["task_id"].as_str().unwrap();

    let ok = exec_tool_json(&reg, "task_despawn", json!({ "task_id": task_id }));
    assert_eq!(ok["ok"], json!(true));

    let retained = exec_tool_json(&reg, TASK_WAIT_TOOL, json!({ "task_id": task_id }));
    assert_eq!(retained["result"]["text"], PLAIN_TEXT);

    let snap = probe(&reg);
    assert_eq!(snap["closed"], json!(1));
}

#[test]
fn unknown_task_errors_across_lifecycle_tools() {
    let (reg, _host) = load_task_host();
    for tool in [TASK_WAIT_TOOL, "task_send", "task_despawn"] {
        let input = match tool {
            "task_send" => json!({ "task_id": "missing", "message": "x" }),
            _ => json!({ "task_id": "missing" }),
        };
        let err = exec_tool(&reg, tool, input).unwrap_err();
        assert!(err.contains(UNKNOWN_TASK_ERR), "{tool} got: {err}");
    }
}

/// The real agent reuses the canned provider; model lookup and tool discovery stay stubbed.
const REAL_DRIVER_PRELUDE: &str = r#"
recorder = { sessions = 0 }
local real_register_tool = makima.api.register_tool
makima.api.register_tool = function(spec)
  if spec.name == "task_wait" then
    local handler = spec.handler
    spec.handler = function(input, ctx)
      recorder.wait_entered = true
      return handler(input, ctx)
    end
  end
  return real_register_tool(spec)
end

local real_spawn = makima.agent.spawn
makima.agent.spawn = function(ctx, opts)
  recorder.sessions = recorder.sessions + 1
  opts.inherit_provider = true
  return real_spawn(ctx, opts)
end

makima.agent.resolve_model = function(ctx, opts)
  return { provider = "anthropic", id = "claude-sonnet-4-20250514" }
end

makima.agent.system_prompt = function(ctx, opts)
  return "sys"
end

makima.agent.tools = function(ctx, opts)
  return nil
end

makima.api.register_tool({
  name = "probe",
  description = "recorder snapshot",
  schema = { type = "object", properties = {}, additionalProperties = false },
  audiences = { "main" },
  handler = function()
    return makima.json.encode({ sessions = recorder.sessions, wait_entered = recorder.wait_entered })
  end,
})
"#;

fn load_real_driver_host(ctx: &ToolContext) -> (Arc<ToolRegistry>, PluginHost, ToolContext) {
    load_real_driver_host_with_capacity(ctx, AgentLimits::default().max_concurrent_agent_turns)
}

/// Builds a real-driver host whose manager admits `max_concurrent_agent_turns`
/// turns. The fixture root keeps one permit for the test's duration, so callers
/// pass `FIXTURE_ROOT_TURNS + n` to leave the task children `n` permits.
fn load_real_driver_host_with_capacity(
    ctx: &ToolContext,
    max_concurrent_agent_turns: usize,
) -> (Arc<ToolRegistry>, PluginHost, ToolContext) {
    load_real_driver_host_with_prelude(ctx, max_concurrent_agent_turns, "")
}

fn load_real_driver_host_with_prelude(
    ctx: &ToolContext,
    max_concurrent_agent_turns: usize,
    extra_prelude: &str,
) -> (Arc<ToolRegistry>, PluginHost, ToolContext) {
    load_real_driver_host_with_limits(
        ctx,
        AgentLimits {
            max_concurrent_agent_turns,
            ..AgentLimits::default()
        },
        extra_prelude,
    )
}

fn load_real_driver_host_with_limits(
    ctx: &ToolContext,
    limits: AgentLimits,
    extra_prelude: &str,
) -> (Arc<ToolRegistry>, PluginHost, ToolContext) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source_with_opts(
        "task_policy_real",
        &format!("{REAL_DRIVER_PRELUDE}\n{extra_prelude}\n{TASK_PLUGIN_SRC}"),
        serde_json::Map::new(),
    )
    .unwrap();
    let mut ctx = ctx.clone();
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &reg,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let config = support::effective_config(&ctx).with_mode_def(ctx.mode_def.as_deref().cloned());
    support::bind_parked_root(&host, &reg, &mut ctx, config, limits);
    (reg, host, ctx)
}

#[test_case::test_case("research"; "research")]
#[test_case::test_case("general"; "general")]
fn task_system_is_fixed_from_admitted_recorded_context(subagent_type: &str) {
    use makima_agent::agent::InstructionSource;
    use makima_agent::context::{ContextBinding, ContextPolicy, root_context};
    use makima_agent::journal::JournalCommit;

    const RECORDED: &str = "recorded root context before reload";
    const RELOADED: &str = "recorded root context after reload";
    const DISK: &str = "changed disk context must not leak";
    const RESTORE_SYSTEM_PROMPT: &str = r#"
        local real_system_prompt = makima.agent.system_prompt
    "#;
    struct PromptProvider(flume::Sender<String>);
    impl Provider for PromptProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            system: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            self.0.send(system.into()).unwrap();
            Box::pin(async { Ok(support::canned_reply(PLAIN_TEXT)) })
        }
    }
    let (systems, captured) = flume::unbounded();
    let provider = Arc::new(PromptProvider(systems));
    let (mut ctx, _events, _cancel) = support::ctx_with_provider(provider);
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("AGENTS.md"), DISK).unwrap();
    ctx.cwd = directory.path().to_path_buf();
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    support::load_prompts(&host);
    ctx.prompt_slots = Arc::new(host.event_handle().collect_prompt_slots());
    ctx.root_context = Some(Arc::new(RootContext {
        instructions: Instructions {
            text: RECORDED.into(),
            ..Default::default()
        },
        slots: Arc::clone(&ctx.prompt_slots),
    }));
    host.load_source_with_opts(
        "recorded_task",
        &format!(
            "{RESTORE_SYSTEM_PROMPT}\n{REAL_DRIVER_PRELUDE}\nmakima.agent.system_prompt = real_system_prompt\n{TASK_PLUGIN_SRC}"
        ),
        Default::default(),
    )
    .unwrap();
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &reg,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let config = support::effective_config(&ctx);
    support::bind_parked_root(&host, &reg, &mut ctx, config, AgentLimits::default());
    let manager = ctx.managed_turn.as_ref().unwrap().manager();
    let access = manager.root().unwrap().state_access();
    let (_, update) = ContextBinding::capture(access.clone())
        .unwrap()
        .prepare(
            &Instructions::from_sources(vec![InstructionSource {
                path: directory.path().join("AGENTS.md"),
                label: "reloaded project".into(),
                content: RELOADED.into(),
            }]),
            &ctx.prompt_slots,
            true,
            ContextPolicy::Reload,
        )
        .unwrap();
    manager
        .journal()
        .commit(JournalCommit {
            context_updates: vec![update],
            ..Default::default()
        })
        .unwrap();
    assert!(
        root_context(&access)
            .unwrap()
            .unwrap()
            .instructions
            .text
            .contains(RELOADED)
    );
    let mut input = task_input(SCENARIO_PLAIN, None);
    input["subagent_type"] = json!(subagent_type);
    let first = support::exec_tool(&reg, &ctx, TASK_SPAWN_TOOL, input.clone()).unwrap();
    support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, first.clone()).unwrap();
    let first_id = first["task_id"].as_str().unwrap().parse().unwrap();
    let saved = manager
        .journal()
        .agent(first_id)
        .unwrap()
        .spec
        .unwrap()
        .system;
    assert!(saved.contains(RECORDED));
    assert!(!saved.contains(RELOADED));
    assert!(!saved.contains(DISK));
    let initial_request = smol::block_on(bounded(captured.recv_async())).unwrap();
    assert!(initial_request.contains(&saved));
    ctx.root_context = Some(Arc::new(RootContext {
        instructions: Instructions {
            text: RELOADED.into(),
            ..Default::default()
        },
        slots: Arc::clone(&ctx.prompt_slots),
    }));
    let second = support::exec_tool(&reg, &ctx, TASK_SPAWN_TOOL, input).unwrap();
    support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, second.clone()).unwrap();
    let second_id = second["task_id"].as_str().unwrap().parse().unwrap();
    let second_system = manager
        .journal()
        .agent(second_id)
        .unwrap()
        .spec
        .unwrap()
        .system;
    assert!(second_system.contains(RELOADED));
    assert!(!second_system.contains(RECORDED));
    let second_request = smol::block_on(bounded(captured.recv_async())).unwrap();
    assert!(second_request.contains(&second_system));
    let sent = support::exec_tool(
        &reg,
        &ctx,
        TASK_SEND_TOOL,
        json!({
            "task_id": first["task_id"], "message": TASK_PROMPT,
        }),
    )
    .unwrap();
    support::exec_tool(
        &reg,
        &ctx,
        TASK_WAIT_TOOL,
        json!({
            "task_id": first["task_id"], "turn_id": sent["turn_id"],
        }),
    )
    .unwrap();
    let original_request = smol::block_on(bounded(captured.recv_async())).unwrap();
    assert!(original_request.contains(&saved));
    assert!(!original_request.contains(RELOADED));
    assert_eq!(
        manager
            .journal()
            .agent(first_id)
            .unwrap()
            .spec
            .unwrap()
            .system,
        saved
    );
}

#[test]
fn completed_unrelated_tasks_preserve_first_task_result_and_followup() {
    let provider = Arc::new(support::CannedProvider::new(
        RETENTION_CHILD_REPLIES
            .into_iter()
            .chain([RETENTION_FOLLOWUP_REPLY])
            .map(support::canned_reply)
            .collect(),
    ));
    let (ctx, _events, _cancel) = support::ctx_with_provider(provider);
    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let mut tasks: Vec<Value> = Vec::with_capacity(RETENTION_CHILD_REPLIES.len());
    for (index, expected) in RETENTION_CHILD_REPLIES.into_iter().enumerate() {
        let task = support::exec_tool(
            &reg,
            &ctx,
            TASK_SPAWN_TOOL,
            task_input(&format!("retained child {index}"), None),
        )
        .unwrap();
        assert!(
            tasks
                .iter()
                .all(|prior| prior["task_id"] != task["task_id"])
        );
        let result = support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, task.clone()).unwrap();
        assert_eq!(result["status"], "done");
        assert_eq!(result["result"]["turn_id"], task["turn_id"]);
        assert_eq!(result["result"]["text"], expected);
        tasks.push(task);
    }
    let manager = ctx.managed_turn.as_ref().unwrap().manager();
    for task in &tasks {
        let id = task["task_id"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            manager.journal().agent(id).unwrap().lifecycle,
            StoredAgentLifecycle::Open
        );
    }
    let first = &tasks[0];
    let retained = support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, first.clone()).unwrap();
    assert_eq!(retained["status"], "done");
    assert_eq!(retained["result"]["turn_id"], first["turn_id"]);
    assert_eq!(retained["result"]["text"], RETENTION_CHILD_REPLIES[0]);
    let sent = support::exec_tool(
        &reg,
        &ctx,
        TASK_SEND_TOOL,
        json!({ "task_id": first["task_id"], "message": TASK_PROMPT }),
    )
    .unwrap();
    assert_eq!(sent["queued"], true);
    assert_ne!(sent["turn_id"], first["turn_id"]);
    let result = support::exec_tool(
        &reg,
        &ctx,
        TASK_WAIT_TOOL,
        json!({ "task_id": first["task_id"], "turn_id": sent["turn_id"] }),
    )
    .unwrap();
    assert_eq!(result["status"], "done");
    assert_eq!(result["result"]["turn_id"], sent["turn_id"]);
    assert_eq!(result["result"]["text"], RETENTION_FOLLOWUP_REPLY);
    let original = support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, first.clone()).unwrap();
    assert_eq!(original["status"], "done");
    assert_eq!(original["result"]["turn_id"], first["turn_id"]);
    assert_eq!(original["result"]["text"], RETENTION_CHILD_REPLIES[0]);
}

#[test]
fn retention_limit_points_to_task_retire() {
    let provider = Arc::new(support::CannedProvider::new(Vec::new()));
    let (ctx, _events, _cancel) = support::ctx_with_provider(provider);
    let (reg, _host, ctx) = load_real_driver_host_with_limits(
        &ctx,
        AgentLimits {
            max_retained_agents: ROOT_ONLY_RETAINED_LIMIT,
            ..AgentLimits::default()
        },
        "",
    );
    let error =
        support::exec_tool(&reg, &ctx, TASK_SPAWN_TOOL, task_input(TASK_PROMPT, None)).unwrap_err();
    assert!(error.contains(&format!("{RETENTION_LIMIT_ERR}{RETENTION_LIMIT_HINT}")));
}

#[test]
fn retired_task_policy_releases_space_for_later_spawns() {
    let provider = Arc::new(support::CannedProvider::new(
        (0..RETIRE_CYCLES)
            .map(|_| support::canned_reply(PLAIN_TEXT))
            .collect(),
    ));
    let (ctx, _events, _cancel) = support::ctx_with_provider(provider);
    let (reg, host, ctx) = load_real_driver_host_with_limits(
        &ctx,
        AgentLimits {
            max_retained_agents: ROLLBACK_RETAINED_LIMIT,
            ..AgentLimits::default()
        },
        "",
    );
    let current = ctx.managed_turn.as_ref().unwrap();
    let manager = current.manager();
    let root = manager.reference(current.agent_id());
    for _ in 0..RETIRE_CYCLES {
        let task = support::exec_tool(
            &reg,
            &ctx,
            TASK_SPAWN_TOOL,
            task_input(&"x".repeat(RETIRE_DESCRIPTION_BYTES), None),
        )
        .unwrap();
        support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, task.clone()).unwrap();
        support::exec_tool(&reg, &ctx, TASK_DESPAWN_TOOL, task.clone()).unwrap();
        let id = task["task_id"].as_str().unwrap();
        assert_eq!(
            support::exec_tool_text(&reg, &ctx, TASK_LIST_TOOL, json!({})).unwrap(),
            format!("{id}: {} (done)", "x".repeat(RETIRE_DESCRIPTION_BYTES))
        );
        let done = makima_lua::test_support::run_command(
            &host.command_registry(),
            &format!("/task-retire {id}"),
            0,
            Some(makima_lua::orchestration::TrustedTarget {
                target: root.clone(),
                template: ctx.clone(),
            }),
        );
        smol::block_on(bounded(done.recv_async())).unwrap().unwrap();
        let snapshot = manager.journal().snapshot();
        let folded = snapshot.fold().unwrap();
        let stored = folded.scopes[&None].plugins["task_policy_real/policy"]
            .value
            .as_ref()
            .unwrap();
        assert!(stored.as_object().unwrap().is_empty());
        assert_eq!(
            support::exec_tool_text(&reg, &ctx, TASK_LIST_TOOL, json!({})).unwrap(),
            NO_TASKS
        );
        assert_eq!(
            manager
                .journal()
                .agent(id.parse().unwrap())
                .unwrap()
                .lifecycle,
            StoredAgentLifecycle::Retired
        );
    }
}

#[test_case::test_case(false; "initial_admission")]
#[test_case::test_case(true; "policy_commit")]
fn failed_task_creation_returns_retained_quota(policy_failure: bool) {
    let provider = Arc::new(support::CannedProvider::new(vec![support::canned_reply(
        PLAIN_TEXT,
    )]));
    let (ctx, _events, _cancel) = support::ctx_with_provider(Arc::clone(&provider));
    let (reg, _host, ctx) = load_real_driver_host_with_limits(
        &ctx,
        AgentLimits {
            max_retained_agents: ROLLBACK_RETAINED_LIMIT,
            ..AgentLimits::default()
        },
        "",
    );
    let manager = ctx.managed_turn.as_ref().unwrap().manager();
    for _ in 0..ROLLBACK_FAILED_ATTEMPTS {
        let mut input = task_input(SCENARIO_PLAIN, None);
        input[if policy_failure {
            "description"
        } else {
            "prompt"
        }] = json!("x".repeat(MAX_PLUGIN_VALUE_BYTES + 1));
        let error = support::exec_tool_text(&reg, &ctx, TASK_SPAWN_TOOL, input).unwrap_err();
        if policy_failure {
            assert!(error.contains(STATE_SIZE_ERROR), "{error}");
        } else {
            assert_eq!(error, ActorError::InstructionOverflow.to_string());
        }
        let snapshot = manager.journal().checkpoint_snapshot().unwrap();
        let folded = snapshot.fold().unwrap();
        assert!(
            folded
                .agents
                .values()
                .filter(|agent| agent.parent.is_some())
                .all(|agent| agent.lifecycle == StoredAgentLifecycle::Retired
                    && folded
                        .scopes
                        .get(&Some(agent.id))
                        .is_none_or(|scope| scope.admitted.is_empty()))
        );
        assert!(
            folded
                .scopes
                .get(&None)
                .and_then(|scope| scope.plugins.get("task_policy_real/policy"))
                .and_then(|slot| slot.value.as_ref())
                .is_none_or(|value| value.as_object().is_some_and(|map| map.is_empty()))
        );
    }
    assert!(provider.captured_tools().is_empty());
    let result = spawn_and_wait(&reg, &ctx, task_input(SCENARIO_PLAIN, None)).unwrap();
    assert_eq!(result["text"], PLAIN_TEXT);
}

struct GatedProvider {
    started_tx: flume::Sender<Message>,
    release_rx: flume::Receiver<()>,
}

impl Provider for GatedProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let message = messages.last().expect("provider request has input").clone();
            self.started_tx.send(message).unwrap();
            bounded(self.release_rx.recv_async()).await.unwrap();
            Ok(support::canned_reply("done"))
        })
    }
}

struct SteeringReportProvider {
    request: AtomicUsize,
    started: flume::Sender<()>,
    release: flume::Receiver<()>,
    fresh_report: bool,
}

impl Provider for SteeringReportProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            match self.request.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(support::canned_tool_use(
                    STRUCTURED_OUTPUT_TOOL,
                    json!({"answer": "old"}),
                )),
                1 => {
                    self.started.send(()).unwrap();
                    bounded(self.release.recv_async()).await.unwrap();
                    Ok(support::canned_reply(PLAIN_TEXT))
                }
                2 => {
                    assert!(
                        messages
                            .iter()
                            .any(|message| matches!(message.role, Role::User)
                                && message.content.iter().any(|block| matches!(block,
                            ContentBlock::Text { text } if text.contains(NESTED_CHILD_PROMPT))))
                    );
                    if self.fresh_report {
                        Ok(support::canned_tool_use(
                            STRUCTURED_OUTPUT_TOOL,
                            json!({"answer": "fresh"}),
                        ))
                    } else {
                        Ok(support::canned_reply(PLAIN_TEXT))
                    }
                }
                _ => Ok(support::canned_reply(PLAIN_TEXT)),
            }
        })
    }
}

#[test_case::test_case(true ; "fresh_report")]
#[test_case::test_case(false ; "stale_report_rejected")]
fn steering_requires_fresh_structured_report(fresh_report: bool) {
    smol::block_on(async {
        let (started, started_rx) = flume::unbounded();
        let (release_tx, release) = flume::unbounded();
        let provider = Arc::new(SteeringReportProvider {
            request: AtomicUsize::new(0),
            started,
            release,
            fresh_report,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, _host, ctx) = load_real_driver_host(&ctx);
        let spawned = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_SPAWN_TOOL,
            task_input(SCENARIO_HAPPY, Some(answer_schema())),
        );
        bounded(started_rx.recv_async()).await.unwrap();
        let sent = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            "task_send",
            json!({"task_id": spawned["task_id"], "message": NESTED_CHILD_PROMPT}),
        );
        assert_eq!(sent["turn_id"], spawned["turn_id"]);
        release_tx.send(()).unwrap();
        let settled = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({"task_id": spawned["task_id"], "turn_id": spawned["turn_id"]}),
        );
        if fresh_report {
            assert_eq!(settled["result"]["captured"], json!({"answer": "fresh"}));
            assert_eq!(settled["result"]["status"], "completed");
        } else {
            assert!(settled["result"]["captured"].is_null());
            assert_eq!(settled["result"]["status"], "failed");
        }
        exec_tool_json_with_ctx(
            &reg,
            &ctx,
            "task_despawn",
            json!({"task_id": spawned["task_id"]}),
        );
    });
}

fn probe_real(reg: &ToolRegistry, ctx: &ToolContext) -> Value {
    support::exec_tool(reg, ctx, "probe", json!({})).expect("probe failed")
}

#[test]
fn task_policy_spawn_honors_mode_gating_real() {
    let provider = Arc::new(support::CannedProvider::new(vec![
        support::canned_reply("ok"),
        support::canned_reply("ok"),
        support::canned_reply("ok"),
        support::canned_reply("ok"),
    ]));
    let (mut ctx, _rx, _trigger) = support::ctx_with_provider(Arc::clone(&provider));
    ctx.mode = AgentMode::Plan("/test/task-plan.md".into());
    ctx.mode_def = Some(Arc::new(ModeDef::default_for(ModeId::Plan)));

    // general in plan mode -> blocked before any session is spawned.
    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let mut general = task_input(SCENARIO_PLAIN, None);
    general["subagent_type"] = json!("general");
    let err =
        spawn_and_wait(&reg, &ctx, general).expect_err("general must be blocked in plan mode");
    assert!(err.contains("blocked in plan mode"), "got: {err}");
    assert_eq!(probe_real(&reg, &ctx)["sessions"], json!(0));

    // plan_reviewer in plan mode -> allowed; outside plan -> blocked.
    let mut reviewer = task_input(SCENARIO_PLAIN, None);
    reviewer["subagent_type"] = json!("plan_reviewer");
    spawn_and_wait(&reg, &ctx, reviewer).expect("plan_reviewer must run in plan mode");
    assert_eq!(probe_real(&reg, &ctx)["sessions"], json!(1));

    let mut build_ctx = ctx.clone();
    build_ctx.mode = AgentMode::Build;
    build_ctx.mode_def = Some(Arc::new(ModeDef::default_for(ModeId::Build)));
    let (reg_build, _host_build, build_ctx) = load_real_driver_host(&build_ctx);
    let mut reviewer_build = task_input(SCENARIO_PLAIN, None);
    reviewer_build["subagent_type"] = json!("plan_reviewer");
    let err = spawn_and_wait(&reg_build, &build_ctx, reviewer_build)
        .expect_err("plan_reviewer must be blocked outside plan mode");
    assert!(err.contains("only available in plan mode"), "got: {err}");
    assert_eq!(probe_real(&reg_build, &build_ctx)["sessions"], json!(0));

    // research is allowed in every mode.
    let mut research = task_input(SCENARIO_PLAIN, None);
    research["subagent_type"] = json!("research");
    spawn_and_wait(&reg, &ctx, research).expect("research must run in plan mode");

    let (reg_build2, _host_build2, build_ctx) = load_real_driver_host(&build_ctx);
    let mut research_build = task_input(SCENARIO_PLAIN, None);
    research_build["subagent_type"] = json!("research");
    spawn_and_wait(&reg_build2, &build_ctx, research_build)
        .expect("research must run in build mode");

    // The granted sessions were served by the canned provider (real driver),
    // not a Lua stub: the provider recorded the requests it received.
    assert!(
        !provider.captured_thinking().is_empty(),
        "the real driver must have called the canned provider"
    );
}

fn assert_task_input(message: &Message, original: &str, interrupted: bool) {
    let text = message.first_text_content().expect("task input has text");
    if interrupted {
        assert!(text.starts_with(USER_INTERRUPT_PREFIX), "{text}");
        assert!(
            text.ends_with(&format!("\n\n{original}\n</user-interrupt>")),
            "{text}"
        );
        assert_eq!(message.display_text.as_deref(), Some(original));
    } else {
        assert_eq!(text, original);
        assert_eq!(message.display_text, None);
    }
}

#[test]
fn repeated_busy_sends_retain_one_ticket() {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        let provider = Arc::new(GatedProvider {
            started_tx,
            release_rx,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, _host, ctx) = load_real_driver_host(&ctx);
        let spawned =
            exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("first", None));
        let task_id = spawned["task_id"].as_str().unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );
        for _ in 0..RETAINED_TURN_LIMIT {
            let admitted = exec_tool_json_with_ctx(
                &reg,
                &ctx,
                "task_send",
                json!({"task_id": task_id, "message": TASK_PROMPT}),
            );
            assert_eq!(admitted["turn_id"], spawned["turn_id"]);
        }
        let error = support::exec_tool_text(
            &reg,
            &ctx,
            "task_send",
            json!({"task_id": task_id, "message": TASK_PROMPT}),
        )
        .unwrap_err();
        assert!(!error.is_empty());
        release_tx.send(()).unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            true,
        );
        release_tx.send(()).unwrap();
        let settled = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({"task_id": task_id, "turn_id": spawned["turn_id"]}),
        );
        assert_eq!(settled["result"]["turn_id"], spawned["turn_id"]);
        assert_eq!(settled["result"]["status"], "completed");
        let successor = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            "task_send",
            json!({"task_id": task_id, "message": TASK_PROMPT}),
        );
        assert_ne!(successor["turn_id"], spawned["turn_id"]);
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );
        release_tx.send(()).unwrap();
        let settled = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({"task_id": task_id, "turn_id": successor["turn_id"]}),
        );
        assert_eq!(settled["result"]["status"], "completed");
        exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({"task_id": task_id}));
    });
}

#[test_case::test_case(0 ; "zero")]
#[test_case::test_case(1 ; "positive")]
fn timed_out_task_wait_reports_running_and_preserves_child(timeout: u64) {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        let provider = Arc::new(GatedProvider {
            started_tx,
            release_rx,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, _host, ctx) = load_real_driver_host(&ctx);
        let spawned =
            exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("first", None));
        let task_id = spawned["task_id"].as_str().unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );
        let pending = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({"task_id": task_id, "turn_id": spawned["turn_id"], "timeout": timeout}),
        );
        assert_eq!(pending["status"], "running");
        release_tx.send(()).unwrap();
        let settled = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({"task_id": task_id, "turn_id": spawned["turn_id"]}),
        );
        assert_eq!(settled["result"]["turn_id"], spawned["turn_id"]);
        assert_eq!(settled["result"]["text"], "done");
        exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({"task_id": task_id}));
    });
}

#[test_case::test_case(false, false ; "snapshots_latest_once")]
#[test_case::test_case(true, false ; "explicit_exact_ticket")]
#[test_case::test_case(true, true ; "cancelled_wait_preserves_child")]
fn task_wait_same_turn_includes_later_send(explicit_turn: bool, cancel_wait: bool) {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        let provider = Arc::new(GatedProvider {
            started_tx,
            release_rx,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, host, ctx) = load_real_driver_host(&ctx);
        let first = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("first", None));
        let task_id = first["task_id"].as_str().unwrap();
        assert!(first["turn_id"].is_string());
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );

        let mut wait_input = json!({ "task_id": task_id });
        if explicit_turn {
            wait_input["turn_id"] = first["turn_id"].clone();
        }
        let invocation = reg
            .get(TASK_WAIT_TOOL)
            .unwrap()
            .tool
            .parse(&wait_input)
            .unwrap();
        assert_eq!(invocation.start_header().await.text(), "first");
        let mut wait_ctx = support::with_request_tools(&reg, &ctx);
        let (wait_trigger, wait_cancel) = CancelToken::new();
        wait_ctx.cancel = wait_cancel;
        let (wait_tx, wait_rx) = flume::unbounded();
        wait_ctx.event_tx = EventSender::new(wait_tx);
        wait_ctx.call = Some(makima_agent::tools::test_support::stub_call(
            WAIT_TOOL_USE_ID,
            &wait_ctx.event_tx,
        ));
        let wait = invocation.execute(&wait_ctx);
        futures_lite::pin!(wait);
        assert!(futures_lite::future::poll_once(&mut wait).await.is_none());
        bounded(async {
            while probe_real(&reg, &ctx)["wait_entered"] != json!(true) {
                smol::future::yield_now().await;
            }
        })
        .await;
        let pending = bounded(async {
            loop {
                if let AgentEvent::LiveToolBuf { call, body } =
                    wait_rx.recv_async().await.unwrap().event
                {
                    assert_eq!(call.id, WAIT_TOOL_USE_ID);
                    break body;
                }
            }
        })
        .await;
        let snapshot = pending.take();
        assert_eq!(snapshot.text(), WAIT_PENDING);
        assert_eq!(snapshot.lines.len(), 1);
        for line in snapshot.lines.iter() {
            assert_eq!(line.spans.len(), 1);
            assert_eq!(line.spans[0].style, SpanStyle::Named("dim".to_owned()));
        }
        assert!(futures_lite::future::poll_once(&mut wait).await.is_none());
        if cancel_wait {
            wait_trigger.cancel();
            bounded(async {
                while pending.take().text() != WAIT_CANCELLED_PENDING {
                    smol::future::yield_now().await;
                }
            })
            .await;
            let snapshot = pending.take();
            assert_eq!(snapshot.text(), WAIT_CANCELLED_PENDING);
            assert_eq!(snapshot.lines.len(), 1);
            assert_eq!(snapshot.lines[0].spans.len(), 1);
            assert_eq!(
                snapshot.lines[0].spans[0].style,
                SpanStyle::Named("error".to_owned())
            );
            release_tx.send(()).unwrap();
            assert_eq!(
                bounded(wait).await.output.unwrap_err(),
                AgentApiError::InvocationExpired.message()
            );
            host.load_source("barrier", "").unwrap();
            let completed = exec_tool_json_with_ctx(&reg, &ctx, TASK_WAIT_TOOL, wait_input);
            assert_eq!(completed["result"]["status"], "completed");
            assert_eq!(completed["result"]["turn_id"], first["turn_id"]);
            exec_tool_json_with_ctx(&reg, &ctx, TASK_DESPAWN_TOOL, json!({ "task_id": task_id }));
            return;
        }

        let second = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            "task_send",
            json!({ "task_id": task_id, "message": "second turn" }),
        );
        assert_eq!(second["queued"], json!(true));
        assert!(second["turn_id"].is_string());
        assert_eq!(first["turn_id"], second["turn_id"]);
        release_tx.send(()).unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            "second turn",
            true,
        );

        assert!(futures_lite::future::poll_once(&mut wait).await.is_none());
        release_tx.send(()).unwrap();
        let completed = bounded(wait).await.output.unwrap();
        let (ToolOutput::Plain(completed) | ToolOutput::Markdown(completed)) = completed else {
            panic!("unexpected task_wait output");
        };
        let result: Value = serde_json::from_str(&completed.text).unwrap();
        assert_eq!(result["status"], json!("done"));
        assert_eq!(result["result"]["turn_id"], first["turn_id"]);
        assert_eq!(result["result"]["text"], json!("done"));
        let closed =
            exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": task_id }));
        assert_eq!(closed["ok"], json!(true));
    });
}

#[test]
fn async_turns_acquire_capacity_only_when_the_driver_runs_them() {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        let provider = Arc::new(GatedProvider {
            started_tx,
            release_rx,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, _host, ctx) = load_real_driver_host_with_capacity(&ctx, FIXTURE_ROOT_TURNS + 1);

        let first = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("first", None));
        let first_id = first["task_id"].as_str().unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );

        let queued = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            "task_send",
            json!({ "task_id": first_id, "message": "second turn" }),
        );
        assert_eq!(queued["queued"], json!(true));
        let status = exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({ "task_id": first_id, "timeout": 0 }),
        );
        assert_eq!(status["status"], json!("running"));

        let second =
            exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("second", None));
        let second_id = second["task_id"].as_str().unwrap();
        assert!(started_rx.try_recv().is_err());

        release_tx.send(()).unwrap();
        let next = bounded(started_rx.recv_async()).await.unwrap();
        let next_original = next
            .display_text
            .as_deref()
            .unwrap_or_else(|| next.first_text_content().unwrap());
        assert!(matches!(next_original, "second turn" | TASK_PROMPT));
        assert_task_input(&next, next_original, next_original == "second turn");
        assert!(started_rx.try_recv().is_err());

        release_tx.send(()).unwrap();
        let last = bounded(started_rx.recv_async()).await.unwrap();
        let last_original = last
            .display_text
            .as_deref()
            .unwrap_or_else(|| last.first_text_content().unwrap());
        assert_ne!(last_original, next_original);
        assert!(matches!(last_original, "second turn" | TASK_PROMPT));
        assert_task_input(&last, last_original, last_original == "second turn");
        release_tx.send(()).unwrap();

        for task_id in [first_id, second_id] {
            let out =
                exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": task_id }));
            assert_eq!(out["ok"], json!(true));
        }
    });
}

#[test]
fn despawn_cancels_a_turn_waiting_for_capacity() {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        let provider = Arc::new(GatedProvider {
            started_tx,
            release_rx,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, _host, ctx) = load_real_driver_host_with_capacity(&ctx, FIXTURE_ROOT_TURNS + 1);

        let first = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("first", None));
        let first_id = first["task_id"].as_str().unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );

        let mut waiting_input = task_input("waiting", None);
        waiting_input["prompt"] = json!("waiting prompt");
        let waiting = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, waiting_input);
        let waiting_id = waiting["task_id"].as_str().unwrap();
        let out =
            exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": waiting_id }));
        assert_eq!(out["ok"], json!(true));

        release_tx.send(()).unwrap();

        let mut third_input = task_input("third", None);
        third_input["prompt"] = json!("third prompt");
        let third = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, third_input);
        let third_id = third["task_id"].as_str().unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            "third prompt",
            false,
        );
        release_tx.send(()).unwrap();

        for task_id in [first_id, third_id] {
            let out =
                exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": task_id }));
            assert_eq!(out["ok"], json!(true));
        }
    });
}

#[test]
fn despawn_releases_capacity_from_an_active_turn() {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::unbounded();
        let (_release_tx, release_rx) = flume::unbounded();
        let provider = Arc::new(GatedProvider {
            started_tx,
            release_rx,
        });
        let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
        let (reg, _host, ctx) = load_real_driver_host_with_capacity(&ctx, FIXTURE_ROOT_TURNS + 1);

        let first = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("first", None));
        let first_id = first["task_id"].as_str().unwrap();
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );

        let second =
            exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, task_input("second", None));
        let second_id = second["task_id"].as_str().unwrap();
        assert!(started_rx.try_recv().is_err());

        let out =
            exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": first_id }));
        assert_eq!(out["ok"], json!(true));
        let retained =
            support::exec_tool(&reg, &ctx, TASK_WAIT_TOOL, json!({ "task_id": first_id })).unwrap();
        assert_eq!(retained["status"], "done");
        assert_eq!(retained["result"]["status"], "cancelled");
        assert_eq!(retained["result"]["turn_id"], first["turn_id"]);
        assert_eq!(retained["result"]["cancellation_reason"], "closed");
        assert_task_input(
            &bounded(started_rx.recv_async()).await.unwrap(),
            TASK_PROMPT,
            false,
        );

        let out =
            exec_tool_json_with_ctx(&reg, &ctx, "task_despawn", json!({ "task_id": second_id }));
        assert_eq!(out["ok"], json!(true));
    });
}

#[test]
fn task_policy_general_task_runs_in_custom_mode_real_driver() {
    let provider = Arc::new(support::CannedProvider::new(vec![support::canned_reply(
        "done",
    )]));
    let (mut ctx, _rx, _trigger) = support::ctx_with_provider(Arc::clone(&provider));
    ctx.mode = AgentMode::Custom(ModeId::parse("audit"));
    ctx.mode_def = Some(Arc::new(ModeDef::default_for(ctx.mode.id())));

    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let mut input = task_input(SCENARIO_PLAIN, None);
    input["subagent_type"] = json!("general");
    let out = spawn_and_wait(&reg, &ctx, input).expect("general task must run in custom mode");

    assert_eq!(out["text"], "done");
    assert_eq!(probe_real(&reg, &ctx)["sessions"], json!(1));
    let captured_tools = provider.captured_tools();
    assert_eq!(captured_tools.len(), 1);
    let mut child_tools = support::tool_names(&captured_tools[0]);
    child_tools.sort();
    let mut expected = NESTED_TASK_TOOLS.to_vec();
    expected.sort();
    assert_eq!(
        child_tools, expected,
        "the child inherits the parent's task tools"
    );
}

#[test]
fn plan_mode_task_supports_structured_output_real_driver() {
    let provider = Arc::new(support::CannedProvider::new(vec![
        support::canned_tool_use(STRUCTURED_OUTPUT_TOOL, json!({ "answer": "42" })),
        support::canned_reply("done"),
    ]));
    let (mut ctx, _rx, _trigger) = support::ctx_with_provider(Arc::clone(&provider));
    ctx.mode = AgentMode::Plan("/test/task-plan.md".into());
    ctx.mode_def = Some(Arc::new(ModeDef::default_for(ModeId::Plan)));

    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let mut input = task_input(SCENARIO_HAPPY, Some(answer_schema()));
    input["subagent_type"] = json!("plan_reviewer");
    let out = spawn_and_wait(&reg, &ctx, input).expect("structured plan-mode task failed");

    assert_eq!(out["captured"], json!({ "answer": "42" }));
    assert_eq!(probe_real(&reg, &ctx)["sessions"], json!(1));

    let tools = provider.captured_tools();
    let structured_output = tools[0]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == STRUCTURED_OUTPUT_TOOL)
        .expect("session tools must include structured_output");
    assert_eq!(structured_output["input_schema"], answer_schema());
}

#[test_case::test_case(json!({"type": "array"}), AgentApiError::OutputSchemaNotObject.message() ; "non_object")]
#[test_case::test_case(json!({"description": "missing type"}), AgentApiError::OutputSchemaNotObject.message() ; "missing_type")]
#[test_case::test_case(json!({"type": "object", "properties": {"x": {"type": 42}}}), "invalid output_schema" ; "invalid_schema")]
fn real_schema_validation_rejects_before_provider_request(schema: Value, expected: &str) {
    let provider = Arc::new(support::CannedProvider::new(vec![]));
    let (ctx, _rx, _trigger) = support::ctx_with_provider(Arc::clone(&provider));
    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let error = spawn_and_wait(&reg, &ctx, task_input(SCENARIO_HAPPY, Some(schema))).unwrap_err();
    assert!(error.contains(expected), "got: {error}");
    assert!(provider.captured_tools().is_empty());
}

#[test]
fn real_schema_invalid_report_recovers() {
    let provider = Arc::new(support::CannedProvider::new(vec![
        support::canned_tool_use(STRUCTURED_OUTPUT_TOOL, json!({ "answer": 42 })),
        support::canned_tool_use(STRUCTURED_OUTPUT_TOOL, json!({ "answer": "42" })),
        support::canned_reply("done"),
    ]));
    let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let out = spawn_and_wait(
        &reg,
        &ctx,
        task_input(SCENARIO_HAPPY, Some(answer_schema())),
    )
    .unwrap();
    assert_eq!(out["captured"], json!({ "answer": "42" }));
}

#[test]
fn real_schema_missing_report_fails_boundedly() {
    let provider = Arc::new(support::CannedProvider::new(vec![
        support::canned_reply("no report"),
        support::canned_reply("no report"),
        support::canned_reply("no report"),
    ]));
    let (ctx, _rx, _trigger) = support::ctx_with_provider(Arc::clone(&provider));
    let (reg, _host, ctx) = load_real_driver_host(&ctx);
    let error = spawn_and_wait(
        &reg,
        &ctx,
        task_input(SCENARIO_HAPPY, Some(answer_schema())),
    )
    .unwrap_err();
    assert!(error.contains(SCHEMA_MISSING_ERROR), "got: {error}");
    assert_eq!(provider.captured_tools().len(), 1 + MAX_STRUCTURED_RETRIES);
}

/// General subagents see the lifecycle tools, so a real child can spawn and
/// wait on a grandchild of its own.
const NESTED_LIFECYCLE_TOOLS_PRELUDE: &str = r#"
makima.agent.tools = function(ctx, opts)
  if opts.audience ~= "general_sub" then
    return nil
  end
  return {
    { name = "task_spawn", description = "spawn", input_schema = { type = "object" } },
    { name = "task_wait", description = "wait", input_schema = { type = "object" } },
  }
end
"#;

/// Drives a general subagent through `task_spawn`, then a blocking
/// `task_wait` on the returned id, then echoes the wait result as its reply.
/// The grandchild it spawned answers its prompt with a fixed reply.
struct NestedTaskProvider;

impl NestedTaskProvider {
    fn tool_use(id: &str, name: &str, input: Value) -> StreamResponse {
        StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(id, name, input)],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        }
    }

    fn reply(messages: &[Message]) -> StreamResponse {
        let first_text = messages.first().and_then(|message| {
            message.content.iter().find_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
        });
        if first_text == Some(NESTED_CHILD_PROMPT) {
            return support::canned_reply(NESTED_CHILD_REPLY);
        }
        let last_result = messages.last().and_then(|message| {
            message.content.iter().find_map(|block| match block {
                ContentBlock::ToolResult { content, .. } => Some(content.as_str()),
                _ => None,
            })
        });
        let Some(last_result) = last_result else {
            return Self::tool_use(
                "spawn",
                TASK_SPAWN_TOOL,
                json!({ "description": "grandchild", "prompt": NESTED_CHILD_PROMPT }),
            );
        };
        let parsed: Value = serde_json::from_str(last_result).unwrap_or_default();
        if parsed.get("status").is_none()
            && let Some(task_id) = parsed["task_id"].as_str()
        {
            return Self::tool_use("wait", TASK_WAIT_TOOL, json!({ "task_id": task_id }));
        }
        support::canned_reply(last_result)
    }
}

impl Provider for NestedTaskProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move { Ok(Self::reply(messages)) })
    }
}

#[test_case::test_case(false, false; "live_child")]
#[test_case::test_case(true, false; "restored_child")]
#[test_case::test_case(false, true; "live_child_after_reload")]
#[test_case::test_case(true, true; "restored_child_after_reload")]
fn nested_task_spawn_uses_recorded_root_context(restart: bool, reload: bool) {
    use crate::support::{RestartHost, TestSession};
    use makima_agent::AgentId;
    use makima_agent::agent::InstructionSource;
    use makima_agent::context::{ContextBinding, ContextPolicy};
    use makima_agent::journal::JournalCommit;
    use makima_lua::test_support::{InMemoryFs, run_command};
    use makima_storage::StateDir;

    const PLUGIN: &str = "nested_recorded";
    const COMMAND: &str = "/nested_recorded";
    const RECORDED: &str = "recorded nested root instructions";
    const RELOADED: &str = "reloaded nested root instructions";
    const DISK: &str = "changed nested disk instructions";
    const READY: &str = "nested child ready";
    const START: &str = "start nested task";
    const NESTED_REQUESTS: usize = 4;
    const TOTAL_REQUESTS: usize = 5;
    const GRAPH_NODES: usize = 3;
    const SOURCE: &str = r#"
local child
makima.api.register_command({
    name = "/nested_recorded", tui_only = false,
    arguments = { raw = true, required = true },
    handler = function(opts, ctx)
        if opts.args == "create" then
            child = assert(makima.agent.spawn(ctx, {
                system = "recorded nested root instructions",
                inherit_provider = true, audience = "general_sub", silent = true,
                tools = {
                    { name = "task_spawn", description = "spawn", input_schema = { type = "object" } },
                    { name = "task_wait", description = "wait", input_schema = { type = "object" } },
                },
            }))
            local result = assert(assert(child:send(ctx, "prepare nested child", { when = "idle" })):wait(ctx))
            assert(result.text == "nested child ready", result.error)
            assert(makima.fs.write(SAVED_PATH, child:id()))
        else
            local id = assert(makima.fs.read(SAVED_PATH))
            child = assert(makima.agent.get(ctx, id))
            local result = assert(assert(child:send(ctx, "start nested task", { when = "idle" })):wait(ctx))
            assert(result.status == "completed", result.error)
            local nested = makima.json.decode(result.text)
            assert(nested.status == "done" and nested.result.text == "child finished", result.text)
        end
    end,
})
local real_spawn = makima.agent.spawn
makima.agent.spawn = function(ctx, opts)
    opts.inherit_provider = true
    opts.auto_deliver = false
    return real_spawn(ctx, opts)
end
makima.agent.resolve_model = function() return { provider = "anthropic", id = "claude-sonnet-4-20250514" } end
"#;
    struct ContextProvider {
        requests: flume::Sender<(bool, String)>,
        step: AtomicUsize,
    }
    impl Provider for ContextProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            messages: &'a [Message],
            system: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            let first_text = messages.first().and_then(|message| {
                message.content.iter().find_map(|block| match block {
                    ContentBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
            });
            let is_grandchild = first_text == Some(NESTED_CHILD_PROMPT);
            self.requests.send((is_grandchild, system.into())).unwrap();
            let step = self.step.fetch_add(1, Ordering::SeqCst);
            let reply = if step == 0 {
                support::canned_reply(READY)
            } else {
                NestedTaskProvider::reply(messages)
            };
            Box::pin(async move { Ok(reply) })
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(directory.path().into());
    let mut session = TestSession::new(
        support::default_model().id,
        directory.path().to_str().unwrap(),
    );
    session.save(&state).unwrap();
    let saved = directory.path().join("nested-child-id");
    let source = format!(
        "local SAVED_PATH = {:?}\n{SOURCE}\n{TASK_PLUGIN_SRC}",
        saved.to_str().unwrap()
    );
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &directory
            .path()
            .join("plugins")
            .join(format!("{PLUGIN}.lua")),
        source.into_bytes(),
    );
    let (requests, captured) = flume::unbounded();
    let provider = Arc::new(ContextProvider {
        requests,
        step: AtomicUsize::new(0),
    });
    let mut host = RestartHost::open_with_provider(
        directory.path(),
        session.id,
        fs,
        vec![PLUGIN.into()],
        provider.clone(),
    );
    for (content, policy) in [(RECORDED, ContextPolicy::Admission)]
        .into_iter()
        .chain(reload.then_some((RELOADED, ContextPolicy::Reload)))
    {
        let instructions = Instructions::from_sources(vec![InstructionSource {
            path: directory.path().join("AGENTS.md"),
            label: "recorded project".into(),
            content: content.into(),
        }]);
        let (_, update) = ContextBinding::capture(host.root.target.state_access())
            .unwrap()
            .prepare(
                &instructions,
                &host.host.event_handle().collect_prompt_slots(),
                true,
                policy,
            )
            .unwrap();
        host.manager
            .journal()
            .commit(JournalCommit {
                context_updates: vec![update],
                ..Default::default()
            })
            .unwrap();
    }
    assert!(host.root.template.root_context.is_none());
    let command = |host: &RestartHost, action: &str| {
        let finished = run_command(
            &host.host.command_registry(),
            &format!("{COMMAND} {action}"),
            0,
            Some(host.root.clone()),
        );
        assert_eq!(
            smol::block_on(bounded(finished.recv_async())).unwrap(),
            Ok(())
        );
    };
    command(&host, "create");
    let (is_grandchild, first) = smol::block_on(bounded(captured.recv_async())).unwrap();
    assert!(!is_grandchild);
    assert!(first.contains(RECORDED));
    assert!(!first.contains(RELOADED));
    assert!(!first.contains(DISK));
    let id: AgentId = std::str::from_utf8(
        &host
            .fs
            .files()
            .into_iter()
            .find(|(path, _)| path == &saved)
            .unwrap()
            .1,
    )
    .unwrap()
    .parse()
    .unwrap();
    std::fs::write(directory.path().join("AGENTS.md"), DISK).unwrap();
    if restart {
        host = host.restart_host(directory.path());
        assert!(!host.manager.is_live(id));
        assert!(host.root.template.root_context.is_none());
    }
    command(&host, START);
    let mut grandchild_requests = 0;
    for _ in 0..NESTED_REQUESTS {
        let (is_grandchild, system) = smol::block_on(bounded(captured.recv_async())).unwrap();
        grandchild_requests += usize::from(is_grandchild);
        let (expected, excluded) = if is_grandchild && reload {
            (RELOADED, RECORDED)
        } else {
            (RECORDED, RELOADED)
        };
        assert!(system.contains(expected), "{system}");
        assert!(!system.contains(excluded), "{system}");
        assert!(!system.contains(DISK));
    }
    assert_eq!(grandchild_requests, 1);
    assert_eq!(provider.step.load(Ordering::SeqCst), TOTAL_REQUESTS);
    assert!(host.manager.is_live(id));
    assert_eq!(host.manager.snapshot().len(), GRAPH_NODES);
}

/// With one child permit, a general subagent blocked in `task_wait` must
/// yield to the grandchild it waits on so both turns can finish.
#[test]
fn managed_blocking_wait_yields_the_only_permit_to_its_child() {
    let (ctx, _rx, _trigger) = support::ctx_with_provider(Arc::new(NestedTaskProvider));
    let (reg, _host, ctx) = load_real_driver_host_with_prelude(
        &ctx,
        FIXTURE_ROOT_TURNS + 1,
        NESTED_LIFECYCLE_TOOLS_PRELUDE,
    );

    let mut input = task_input("parent", None);
    input["subagent_type"] = json!("general");
    let spawned = exec_tool_json_with_ctx(&reg, &ctx, TASK_SPAWN_TOOL, input);
    let waited = exec_tool_json_with_ctx(
        &reg,
        &ctx,
        TASK_WAIT_TOOL,
        json!({ "task_id": spawned["task_id"], "turn_id": spawned["turn_id"] }),
    );
    assert_eq!(waited["status"], "done");
    let result = &waited["result"];
    assert_eq!(result["turn_id"], spawned["turn_id"]);
    let repeated = exec_tool_json_with_ctx(
        &reg,
        &ctx,
        TASK_WAIT_TOOL,
        json!({ "task_id": spawned["task_id"], "turn_id": spawned["turn_id"] }),
    );
    assert_eq!(repeated["result"], *result);

    let echoed: Value = serde_json::from_str(result["text"].as_str().unwrap())
        .unwrap_or_else(|error| panic!("reply is not the task_wait result ({error}): {result}"));
    assert_eq!(echoed["status"], "done");
    assert_eq!(echoed["result"]["text"], NESTED_CHILD_REPLY);
    assert_ne!(echoed["result"]["turn_id"], result["turn_id"]);
    assert_eq!(probe_real(&reg, &ctx)["sessions"], json!(2));
}

struct TaskListProvider(GatedProvider);

impl Provider for TaskListProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        event_tx: &'a flume::Sender<ProviderEvent>,
        opts: ModelSettings,
        session_id: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        if messages.first().and_then(Message::first_text_content) != Some(LIST_TASKS_PROMPT) {
            return self.0.stream_message(
                model, messages, system, tools, event_tx, opts, session_id, invocation, delivery,
            );
        }
        Box::pin(async move {
            let last = messages.last().unwrap();
            if messages.len() == 1 {
                assert!(
                    support::tool_names(tools)
                        .iter()
                        .any(|name| name == TASK_LIST_TOOL)
                );
                return Ok(support::canned_tool_use(TASK_LIST_TOOL, json!({})));
            }
            for block in &last.content {
                if let ContentBlock::ToolResult {
                    content, is_error, ..
                } = block
                {
                    assert!(!is_error, "task_list failed: {content}");
                    return Ok(support::canned_reply(content));
                }
            }
            panic!("missing task_list result: {last:?}");
        })
    }
}

#[test]
fn delegated_task_list_omits_self_and_running_sibling() {
    let (started_tx, started_rx) = flume::unbounded();
    let (release_tx, release_rx) = flume::unbounded();
    let provider = Arc::new(TaskListProvider(GatedProvider {
        started_tx,
        release_rx,
    }));
    let (ctx, _rx, _trigger) = support::ctx_with_provider(provider);
    let (reg, _host, ctx) =
        load_real_driver_host_with_prelude(&ctx, FIXTURE_ROOT_TURNS + 2, TASK_LIST_TOOLS_PRELUDE);
    let sibling = exec_tool_json_with_ctx(
        &reg,
        &ctx,
        TASK_SPAWN_TOOL,
        task_input(RUNNING_SIBLING, None),
    );
    let started = smol::block_on(bounded(started_rx.recv_async())).unwrap();
    assert_task_input(&started, TASK_PROMPT, false);

    let listing = exec_tool_json_with_ctx(
        &reg,
        &ctx,
        TASK_SPAWN_TOOL,
        json!({
            "description": LISTING_TASK,
            "prompt": LIST_TASKS_PROMPT,
            "subagent_type": "general",
        }),
    );
    let wait = |task: &Value| {
        exec_tool_json_with_ctx(
            &reg,
            &ctx,
            TASK_WAIT_TOOL,
            json!({"task_id": task["task_id"], "turn_id": task["turn_id"]}),
        )
    };
    let delegated = wait(&listing);
    let root_list = support::exec_tool_text(&reg, &ctx, TASK_LIST_TOOL, json!({}));
    release_tx.send(()).unwrap();
    assert_eq!(wait(&sibling)["status"], TASK_DONE);

    assert_eq!(delegated["result"]["text"], NO_TASKS, "{delegated}");
    let sibling_id = sibling["task_id"].as_str().unwrap();
    let listing_id = listing["task_id"].as_str().unwrap();
    let mut expected = [
        format!("{listing_id}: {LISTING_TASK} ({TASK_IDLE})"),
        format!("{sibling_id}: {RUNNING_SIBLING} ({TASK_RUNNING})"),
    ];
    expected.sort_unstable();
    assert_eq!(root_list.unwrap(), expected.join("\n"));
}
