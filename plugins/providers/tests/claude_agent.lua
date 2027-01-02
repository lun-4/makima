local anthropic = require("providers.anthropic")
local anthropic_provider = require("providers.anthropic_provider")
local claude_agent = require("providers.claude_agent")
local claude_code = require("providers.claude_code")
local conversations = require("providers.claude_agent_conversations")
local convert = require("providers.claude_agent_convert")
local t = require("makima.test_helpers")

local VERSION = "2.1.345"
local SESSION = "11111111-1111-4111-8111-111111111111"
local FORKED_SESSION = "22222222-2222-4222-8222-222222222222"
local TOOL = { name = "read", description = "Read a file.", input_schema = { type = "object" } }
local CLAUDE_TOOL = claude_code.TOOL_PREFIX .. "read"
local ACCOUNT = { email = "a@example.com", subscriptionType = "max" }
local RESET = "2026-02-06T22:00:00+00:00"
local RESET_MS = 1770415200000
local WEEK_RESET = "2026-02-09T00:00:00+00:00"
local WEEK_RESET_MS = 1770595200000
local DENIED_EXIT = "Claude Code exited with code 1: boom"
local NO_SESSION = "No conversation found with session ID: " .. SESSION
local NULL = makima.state.null
local TOOL_CALL_PREFIX = "cli-"
local HANDSHAKE_PREFIX = "mcp-"

local function user(text)
  return { role = "user", content = { { type = "text", text = text } } }
end

local function assistant(text)
  return { role = "assistant", content = { { type = "text", text = text } } }
end

local function request(id, messages, extra)
  local req = {
    model = { id = "haiku" },
    system = "You are terse.",
    messages = messages,
    tools = { TOOL },
    thinking = { kind = "adaptive" },
    invocation = { conversation_id = id, operation_id = "o-" .. id, attempt = 0, purpose = "agent" },
  }
  for key, value in pairs(extra or {}) do
    req[key] = value
  end
  return req
end

-- A scripted Claude Code. Each user message it receives runs the next of
-- {turns}, a function of the fake and the message that queues output with
-- the helpers below. Control requests get Claude Code's usual answers.
local function fake_claude(turns, opts)
  opts = opts or {}
  local fake = { written = {}, out = {}, turns = turns, killed = false, stdin_closed = false, exit_code = nil }

  function fake:emit(message)
    self.out[#self.out + 1] = assert(makima.json.encode(message))
  end

  function fake:text_reply(id, text, stop_reason)
    self:emit({
      type = "system",
      subtype = "init",
      session_id = self.session,
      mcp_servers = opts.mcp_servers or {
        { name = "makima", status = "connected" },
      },
    })
    self:emit({
      type = "stream_event",
      parent_tool_use_id = NULL,
      session_id = self.session,
      event = {
        type = "message_start",
        message = { id = id, usage = { input_tokens = 10, output_tokens = 1, cache_read_input_tokens = 5 } },
      },
    })
    self:emit({
      type = "stream_event",
      parent_tool_use_id = NULL,
      session_id = self.session,
      event = {
        type = "content_block_delta",
        index = 0,
        delta = { type = "text_delta", text = text },
      },
    })
    self:emit({
      type = "assistant",
      parent_tool_use_id = NULL,
      session_id = self.session,
      uuid = "uuid-" .. id,
      message = {
        id = id,
        content = { { type = "text", text = text } },
        usage = { input_tokens = 10, output_tokens = 4, cache_read_input_tokens = 5 },
      },
    })
    self:emit({
      type = "stream_event",
      parent_tool_use_id = NULL,
      session_id = self.session,
      event = {
        type = "message_stop",
      },
    })
    self:emit({
      type = "result",
      subtype = "success",
      stop_reason = stop_reason or "end_turn",
      session_id = self.session,
    })
  end

  -- A response calling Makima's tool: the stream, then Claude Code's MCP call
  -- before the response ends, as Claude Code orders them.
  function fake:tool_reply(id, tool_ids)
    self:emit({
      type = "stream_event",
      parent_tool_use_id = NULL,
      session_id = self.session,
      event = {
        type = "message_start",
        message = { id = id, usage = { input_tokens = 7, output_tokens = 1 } },
      },
    })
    local content = {}
    for index, tool_id in ipairs(tool_ids) do
      self:emit({
        type = "stream_event",
        parent_tool_use_id = NULL,
        session_id = self.session,
        event = {
          type = "content_block_start",
          index = index - 1,
          content_block = { type = "tool_use", id = tool_id, name = CLAUDE_TOOL, input = {} },
        },
      })
      content[index] = { type = "tool_use", id = tool_id, name = CLAUDE_TOOL, input = { path = "a.txt" } }
    end
    self:emit({
      type = "assistant",
      parent_tool_use_id = NULL,
      session_id = self.session,
      uuid = "uuid-" .. id,
      message = {
        id = id,
        content = content,
        usage = { input_tokens = 7, output_tokens = 9 },
      },
    })
    self:tool_call(tool_ids[1])
    self:emit({
      type = "stream_event",
      parent_tool_use_id = NULL,
      session_id = self.session,
      event = {
        type = "message_stop",
      },
    })
  end

  function fake:tool_call(tool_id)
    self.calls = (self.calls or 0) + 1
    self:emit({
      type = "control_request",
      request_id = TOOL_CALL_PREFIX .. self.calls,
      request = {
        subtype = "mcp_message",
        server_name = "makima",
        message = {
          jsonrpc = "2.0",
          id = self.calls,
          method = "tools/call",
          params = { name = "read", arguments = { path = "a.txt" }, _meta = { ["claudecode/toolUseId"] = tool_id } },
        },
      },
    })
  end

  function fake:messages(kind)
    local found = {}
    for _, message in ipairs(self.written) do
      if message.type == kind then
        found[#found + 1] = message
      end
    end
    return found
  end

  function fake:requests(subtype)
    local found = {}
    for _, message in ipairs(self:messages("control_request")) do
      if message.request.subtype == subtype then
        found[#found + 1] = message.request
      end
    end
    return found
  end

  -- The MCP replies sent back for the requests whose id starts with {prefix}.
  function fake:mcp_answers(prefix)
    local found = {}
    for _, message in ipairs(self:messages("control_response")) do
      local response = message.response.response
      if message.response.request_id:sub(1, #prefix) == prefix and response and response.mcp_response then
        found[#found + 1] = response.mcp_response
      end
    end
    return found
  end

  -- The MCP results sent back for Claude Code's tool calls.
  function fake:tool_answers()
    local found = {}
    for _, answer in ipairs(self:mcp_answers(TOOL_CALL_PREFIX)) do
      if answer.result then
        found[#found + 1] = answer
      end
    end
    return found
  end

  -- Claude Code connects to an SDK MCP server from `--mcp-config` while it
  -- answers `initialize`.
  function fake:handshake()
    for index, method in ipairs({ "initialize", "notifications/initialized", "tools/list" }) do
      self:emit({
        type = "control_request",
        request_id = HANDSHAKE_PREFIX .. index,
        request = {
          subtype = "mcp_message",
          server_name = "makima",
          message = { jsonrpc = "2.0", id = not method:find("^notifications/") and index or nil, method = method },
        },
      })
    end
  end

  local process = {}
  function process:write(data)
    if fake.stdin_closed then
      return nil, "stdin is closed"
    end
    local message = makima.json.decode(data)
    if message.type == "control_request" and message.request.subtype == "apply_flag_settings" then
      fake.flag_settings = data
    elseif message.type == "user" then
      fake.user_line = data
    end
    fake.written[#fake.written + 1] = message
    if message.type == "control_request" then
      local subtype = message.request.subtype
      local response = {}
      if subtype == "initialize" and opts.fail_initialize then
        fake.exit_code, fake.stderr = 1, NO_SESSION
        return true
      elseif subtype == "initialize" then
        if fake.mcp_config then
          fake:handshake()
        end
        response = {
          claude_code_version = opts.version or VERSION,
          account = opts.account or ACCOUNT,
          models = opts.models or {},
        }
      elseif subtype == "interrupt" then
        fake.interrupted = true
      elseif subtype == "get_context_usage" then
        response = { rawMaxTokens = opts.context_window or 0 }
      elseif subtype == "get_usage" then
        response = opts.usage or {}
      end
      fake:emit({
        type = "control_response",
        response = { subtype = "success", request_id = message.request_id, response = response },
      })
      if subtype == "interrupt" and fake.running then
        fake.running = false
        fake:emit({ type = "result", subtype = "error_during_execution", session_id = fake.session, errors = {} })
      end
    elseif
      message.type == "control_response"
      and fake.on_answer
      and message.response.request_id:sub(1, #TOOL_CALL_PREFIX) == TOOL_CALL_PREFIX
    then
      fake.on_answer(fake, message)
    elseif message.type == "user" then
      local turn = table.remove(fake.turns, 1)
      assert(turn, "the fake got a user message it has no turn for")
      fake.running = true
      turn(fake, message)
    end
    return true
  end
  function process:read_line()
    fake.reads = (fake.reads or 0) + 1
    local line = table.remove(fake.out, 1)
    if line then
      local decoded = makima.json.decode(line)
      if decoded.type == "result" then
        fake.running = false
      end
      return line
    end
    if fake.exit_code or fake.stdin_closed then
      self.exit_code = fake.exit_code or 0
      return nil
    end
    error("the provider read from the fake with nothing queued")
  end
  function process:close_stdin()
    fake.stdin_closed = true
  end
  function process:kill()
    fake.killed = true
  end
  function process:stderr()
    return fake.stderr or ""
  end
  fake.process = process
  fake.session = opts.session or SESSION
  return fake
end

-- Installs {fakes} as the processes `claude_code.spawn` hands out, in order.
local function with_fakes(fakes, fn)
  local original = claude_code.spawn
  local original_clock = claude_code.clock
  local spawned = {}
  claude_code.spawn = function(argv, opts)
    local fake = table.remove(fakes, 1)
    assert(fake, "spawned more Claude Code processes than the test expected")
    fake.argv, fake.opts = argv, opts
    for index, value in ipairs(argv) do
      if value == "--mcp-config" then
        fake.mcp_config = makima.json.decode(argv[index + 1])
      end
    end
    spawned[#spawned + 1] = fake
    return fake.process
  end
  local ok, err = pcall(fn, spawned)
  claude_code.spawn = original
  claude_code.clock = original_clock
  if not ok then
    error(err, 0)
  end
end

local function has_arg(fake, arg)
  for _, value in ipairs(fake.argv) do
    if value == arg then
      return true
    end
  end
  return false
end

local tick
makima.timer.set = function(_, callback)
  tick = callback
  return 1
end
makima.timer.del = function()
  tick = nil
end

local function new_conversations(records, clock)
  return conversations.new({
    records = records or conversations.memory_records(),
    environ = function()
      return { PATH = "/bin" }
    end,
    now = function()
      return clock and clock.now or 0
    end,
  })
end

local function delivered()
  return true
end

-- A call whose delivery marker reports false once it is dropped, as the
-- host's does, and an `emit` that drops it.
local function droppable_call()
  local call = { dropped = false }
  function call.deliver()
    return not call.dropped
  end
  function call.drop()
    call.dropped = true
    error("the call was dropped")
  end
  return call
end

local function partial_turn(f)
  f:emit({
    type = "stream_event",
    parent_tool_use_id = NULL,
    session_id = f.session,
    event = { type = "content_block_delta", index = 0, delta = { type = "text_delta", text = "part" } },
  })
end

t.case("short_names_keep_simple_names_and_hash_the_rest", function()
  t.eq(claude_code.short_name("read"), "read")
  local long = claude_code.short_name(string.rep("x", 80) .. "/tool")
  t.eq(#(claude_code.TOOL_PREFIX .. long) <= 64, true)
  t.eq(long:match("^[%w_%-]+$") ~= nil, true)
  t.eq(
    claude_code.original_name(claude_code.TOOL_PREFIX .. long, { { name = string.rep("x", 80) .. "/tool" } }),
    string.rep("x", 80) .. "/tool"
  )
end)

t.case("the_child_environment_drops_a_parent_claude_session_and_api_keys", function()
  local env = claude_code.env({
    PATH = "/bin",
    ANTHROPIC_BASE_URL = "https://proxy",
    ANTHROPIC_API_KEY = "sk-ant",
    ANTHROPIC_AUTH_TOKEN = "token",
    CLAUDECODE = "1",
    CLAUDE_CODE_PLUGIN_DIRS = "/plugins",
    CLAUDE_CODE_SESSION_ID = "parent",
    CLAUDE_CODE_CHILD_SESSION = "1",
    CLAUDE_CODE_SIMPLE = "1",
    CLAUDE_CODE_EFFORT_LEVEL = "low",
    CLAUDE_CONFIG_DIR = "/config",
    CLAUDE_CODE_CLIENT_CERT = "/cert.pem",
    CLAUDE_CODE_SKIP_FOUNDRY_AUTH = "1",
    MCP_TOOL_TIMEOUT = "5",
  })
  t.eq(env.PATH, "/bin")
  t.eq(env.ANTHROPIC_BASE_URL, "https://proxy")
  t.eq(env.CLAUDE_CONFIG_DIR, "/config")
  t.eq(env.CLAUDE_CODE_CLIENT_CERT, "/cert.pem")
  t.eq(env.CLAUDE_CODE_SKIP_FOUNDRY_AUTH, "1")
  t.eq(env.ANTHROPIC_API_KEY, nil)
  t.eq(env.ANTHROPIC_AUTH_TOKEN, nil)
  t.eq(env.CLAUDECODE, nil)
  t.eq(env.CLAUDE_CODE_PLUGIN_DIRS, nil)
  t.eq(env.CLAUDE_CODE_SESSION_ID, nil)
  t.eq(env.CLAUDE_CODE_CHILD_SESSION, nil)
  t.eq(env.CLAUDE_CODE_SIMPLE, nil)
  t.eq(env.CLAUDE_CODE_EFFORT_LEVEL, nil)
  t.eq(env.MCP_TOOL_TIMEOUT, nil)
  t.eq(env.CLAUDE_CODE_DISABLE_CLAUDE_MDS, "1")
end)

t.case("args_name_the_session_and_thinking", function()
  local function args(launch)
    return table.concat(claude_code.args(launch), " ")
  end
  t.has(args({ model = "haiku", persist = true }), "--thinking=adaptive --thinking-display=summarized --model=haiku")
  t.has(args({ thinking = { kind = "off" } }), "--thinking=disabled --no-session-persistence")
  t.has(args({ thinking = { kind = "budget", tokens = 2048 } }), "--max-thinking-tokens=2048")
  t.has(args({ thinking = { kind = "budget", tokens = 1 } }), "--max-thinking-tokens=1024")
  t.has(args({ session = { resume = SESSION } }), "--resume=" .. SESSION)
  t.has(
    args({ session = { fork = SESSION, at = "u1" } }),
    "--resume=" .. SESSION .. " --resume-session-at=u1 --fork-session"
  )
  t.eq(claude_code.args({ command = "/opt/claude" })[1], "/opt/claude")
end)

t.case("versions_older_than_the_minimum_are_refused", function()
  t.eq(claude_code.version_error(VERSION), nil)
  t.eq(claude_code.version_error("2.2.0"), nil)
  t.eq(claude_code.version_error("3.0.0 (Claude Code)"), nil)
  t.has(claude_code.version_error("2.1.344"), "too old")
  t.has(claude_code.version_error("2.1"), "too old")
  t.has(claude_code.version_error(nil), "did not report")
end)

t.case("stream_deltas_require_nonempty_strings", function()
  local translator = convert.translator({})
  local function events(delta)
    return translator:stream_event({ type = "content_block_delta", delta = delta })
  end
  t.same(events(nil), {})
  t.same(events({ type = "text_delta" }), {})
  t.same(events({ type = "thinking_delta" }), {})
  t.same(events({ type = "text_delta", text = false }), {})
  t.same(events({ type = "thinking_delta", thinking = "" }), {})
  t.same(events({ type = "thinking_delta", thinking = "part" }), { { type = "thinking_delta", text = "part" } })
end)

-- A step of one streamed response with a thinking block {thought}, whose
-- deltas come at the times in {at}. {frame} is what the `assistant` frame adds
-- beside `message`, and it comes after the block's stop unless {frame_first}.
-- Returns the events, with STOP where the block stops, and the stored reply.
local STOP = { type = "block_stop" }
local function narrated(thought, at, frame, frame_first)
  local original = convert.clock
  local now = 0
  convert.clock = function()
    return now
  end
  local translator = convert.translator({})
  local events = {}
  local function feed(message)
    message.parent_tool_use_id = NULL
    for _, event in ipairs(translator:translate(message)) do
      events[#events + 1] = event
    end
  end
  local function stream(event)
    feed({ type = "stream_event", event = event })
  end
  local function stop()
    events[#events + 1] = STOP
    stream({ type = "content_block_stop", index = 0 })
  end
  local message = { id = "m1", content = { { type = "thinking", thinking = table.concat(thought), signature = "s" } } }
  frame = frame or {}
  frame.type, frame.message = "assistant", message
  stream({ type = "message_start", message = { id = "m1" } })
  stream({ type = "content_block_start", index = 0, content_block = { type = "thinking", thinking = "" } })
  for index, piece in ipairs(thought) do
    now = at[index]
    stream({ type = "content_block_delta", index = 0, delta = { type = "thinking_delta", thinking = piece } })
  end
  if frame_first then
    feed(frame)
    stop()
  else
    stop()
    feed(frame)
  end
  stream({ type = "message_stop" })
  convert.clock = original
  return events, translator:result("tool_use").message.content
end

local NARRATION = "Reading the file now."
local REASONING = { "First I weigh", " both options." }
local SLOW = convert.NARRATION_LIMIT_SECS * 2
local NARRATED = { narration_block_indexes = { 0 } }

t.case("narration_is_emitted_and_stored_as_text", function()
  local text = { type = "text_delta", text = NARRATION }
  local events, content = narrated({ NARRATION }, { 0 }, NARRATED)
  t.same(events, { STOP, text })
  t.same(content, { { type = "text", text = NARRATION } })
  t.same(narrated({ NARRATION }, { 0 }, NARRATED, true), { text, STOP })
end)

t.case("a_thinking_block_that_is_not_narration_stays_thinking", function()
  local thinking, block_end = { type = "thinking_delta", text = NARRATION }, { type = "thinking_block_end" }
  for _, frame in ipairs({ { narration_block_indexes = { 1 } }, {} }) do
    local events, content = narrated({ NARRATION }, { 0 }, frame)
    t.same(events, { STOP, thinking, block_end })
    t.same(content, { { type = "thinking", thinking = NARRATION, signature = "s" } })
    t.same(narrated({ NARRATION }, { 0 }, frame, true), { thinking, STOP, block_end })
  end
end)

t.case("reasoning_that_takes_long_streams_before_its_block_ends", function()
  local events = narrated(REASONING, { 0, SLOW })
  local reasoning = table.concat(REASONING)
  t.same(events, { { type = "thinking_delta", text = reasoning }, STOP, { type = "thinking_block_end" } })
end)

t.case("narration_that_took_long_is_written_again_as_text", function()
  local text = table.concat(REASONING)
  local events, content = narrated(REASONING, { 0, SLOW }, NARRATED)
  t.same(events, {
    { type = "thinking_delta", text = text },
    STOP,
    { type = "thinking_block_end" },
    { type = "text_delta", text = text },
  })
  t.same(content, { { type = "text", text = text } })
end)

t.case("a_turn_streams_text_and_returns_the_reply", function()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "hello")
    end,
  })
  with_fakes({ fake }, function()
    local emit, events = t.recorder()
    local result = assert(new_conversations():step(request("c1", { user("/help hi") }), emit, delivered))
    t.same(events, { { type = "text_delta", text = "hello" } })
    t.same(result.message, assistant("hello"))
    t.eq(result.stop_reason, "end_turn")
    t.same(
      result.usage,
      { input_tokens = 10, output_tokens = 4, cache_creation_input_tokens = 0, cache_read_input_tokens = 5 }
    )

    local init = fake:requests("initialize")[1]
    t.has(fake.user_line, '"parent_tool_use_id":null')
    t.same(init.systemPrompt, { "You are terse.\n\n" .. conversations.FINAL_REPLY_NOTE })
    t.eq(makima.json.encode(init.skills), "[]")
    t.eq(init.sdkMcpServers, nil)
    t.same(fake.mcp_config, { mcpServers = { makima = { type = "sdk", name = "makima" } } })
    local initialized, acknowledged, listed = table.unpack(fake:mcp_answers(HANDSHAKE_PREFIX))
    t.eq(initialized.result.serverInfo.name, "makima")
    t.same(acknowledged.result, {})
    t.eq(listed.result.tools[1].name, "read")
    local sent = fake:messages("user")[1]
    t.eq(sent.client_composed, true)
    t.same(sent.message.content, { { type = "text", text = "/help hi" } })
    t.eq(fake.opts.clear_env, true)
    t.eq(fake.opts.owner, "plugin")
  end)
end)

t.case("a_tool_call_ends_the_step_and_the_next_step_answers_it", function()
  local fake = fake_claude({
    function(f)
      f:tool_reply("m1", { "toolu_1" })
    end,
  })
  fake.on_answer = function(f)
    f:text_reply("m2", "done")
  end
  with_fakes({ fake }, function()
    local convs = new_conversations()
    local emit, events = t.recorder()
    local first = assert(convs:step(request("c1", { user("read it") }), emit, delivered))
    t.eq(first.stop_reason, "tool_use")
    t.same(first.message.content, { { type = "tool_use", id = "toolu_1", name = "read", input = { path = "a.txt" } } })
    t.same(events[1], { type = "tool_use_start", id = "toolu_1", name = "read" })
    t.eq(#fake:tool_answers(), 0)

    local messages = {
      user("read it"),
      first.message,
      { role = "user", content = { { type = "tool_result", tool_use_id = "toolu_1", content = "file body" } } },
    }
    local second = assert(convs:step(request("c1", messages), t.recorder(), delivered))
    t.same(second.message, assistant("done"))
    local answers = fake:tool_answers()
    t.eq(#answers, 1)
    t.eq(answers[1].id, 1)
    t.same(answers[1].result.content, { { type = "text", text = "file body" } })
    t.eq(answers[1].result.isError, false)
    t.eq(#fake:messages("user"), 1)
  end)
end)

t.case("tools_called_one_after_another_are_answered_as_claude_asks", function()
  local fake = fake_claude({
    function(f)
      f:tool_reply("m1", { "toolu_1", "toolu_2" })
    end,
  })
  fake.on_answer = function(f)
    if #f:tool_answers() == 1 then
      f:tool_call("toolu_2")
    else
      f:text_reply("m2", "both read")
    end
  end
  with_fakes({ fake }, function()
    local convs = new_conversations()
    local first = assert(convs:step(request("c1", { user("read both") }), t.recorder(), delivered))
    local messages = {
      user("read both"),
      first.message,
      {
        role = "user",
        content = {
          { type = "tool_result", tool_use_id = "toolu_1", content = "one" },
          { type = "tool_result", tool_use_id = "toolu_2", content = "two" },
        },
      },
    }
    local second = assert(convs:step(request("c1", messages), t.recorder(), delivered))
    t.same(second.message, assistant("both read"))
    local answers = fake:tool_answers()
    t.same({ answers[1].result.content[1].text, answers[2].result.content[1].text }, { "one", "two" })
  end)
end)

t.case("a_continuation_with_a_missing_result_fails_and_forks_next_time", function()
  local fake = fake_claude({
    function(f)
      f:tool_reply("m1", { "toolu_1" })
    end,
  })
  with_fakes({ fake }, function()
    local convs = new_conversations()
    local first = assert(convs:step(request("c1", { user("read") }), t.recorder(), delivered))
    local _, err =
      convs:step(request("c1", { user("read"), first.message, user("never mind") }), t.recorder(), delivered)
    t.has(err.message, "missing results for tool calls toolu_1")
    t.eq(fake.killed, true)
  end)
end)

t.case("a_finished_call_interrupts_claude_and_the_next_step_forks", function()
  local first = fake_claude({
    function(f)
      f:text_reply("m1", "first")
    end,
    function(f)
      f:emit({
        type = "stream_event",
        parent_tool_use_id = NULL,
        session_id = f.session,
        event = {
          type = "content_block_delta",
          index = 0,
          delta = { type = "text_delta", text = "partial" },
        },
      })
    end,
  })
  local second = fake_claude({
    function(f)
      f:text_reply("m3", "again")
    end,
  }, { session = FORKED_SESSION })
  with_fakes({ first, second }, function(spawned)
    local convs = new_conversations()
    local reply = assert(convs:step(request("c1", { user("one") }), t.recorder(), delivered))
    local history = { user("one"), reply.message, user("two") }
    local _, err = convs:step(request("c1", history), function()
      return false
    end, delivered)
    t.eq(err.message, conversations.CANCELLED)
    t.eq(first.interrupted, true)

    local again = assert(convs:step(request("c1", history), t.recorder(), delivered))
    t.same(again.message, assistant("again"))
    t.eq(#spawned, 2)
    t.eq(has_arg(spawned[2], "--resume=" .. SESSION), true)
    t.eq(has_arg(spawned[2], "--resume-session-at=uuid-m1"), true)
    t.eq(has_arg(spawned[2], "--fork-session"), true)
    t.same(second:messages("user")[1].message.content, { { type = "text", text = "two" } })
  end)
end)

t.case("a_step_abandoned_mid_way_is_repaired_by_the_next", function()
  local fake = fake_claude({
    function(f)
      f:emit({
        type = "stream_event",
        parent_tool_use_id = NULL,
        session_id = f.session,
        event = {
          type = "content_block_delta",
          index = 0,
          delta = { type = "text_delta", text = "part" },
        },
      })
    end,
  })
  local fresh = fake_claude({
    function(f)
      f:text_reply("m2", "recovered")
    end,
  })
  with_fakes({ fake, fresh }, function()
    local convs = new_conversations()
    local call = droppable_call()
    local ok = pcall(function()
      convs:step(request("c1", { user("one") }), call.drop, call.deliver)
    end)
    t.eq(ok, false)
    local result = assert(convs:step(request("c1", { user("one") }), t.recorder(), delivered))
    t.eq(fake.interrupted, true)
    t.same(result.message, assistant("recovered"))
  end)
end)

t.case("a_process_that_exits_mid_step_reports_its_stderr", function()
  local fake = fake_claude({
    function(f)
      f.exit_code = 1
      f.stderr = "boom"
    end,
  })
  with_fakes({ fake }, function()
    local _, err = new_conversations():step(request("c1", { user("hi") }), t.recorder(), delivered)
    t.eq(err.message, DENIED_EXIT)
    t.eq(err.retry, "none")
  end)
end)

t.case("an_error_in_the_initialize_callback_closes_the_process", function()
  local fake = fake_claude({})
  fake:emit({ type = "control_request", request_id = "bad" })
  with_fakes({ fake }, function()
    local convs = new_conversations()
    local ok = pcall(convs.step, convs, request("c1", { user("hi") }), t.recorder(), delivered)
    t.eq(ok, false)
    t.eq(fake.killed, true)
  end)
end)

t.case("an_error_while_querying_a_context_window_closes_its_probe", function()
  local listing = fake_claude({}, { models = { { value = "opus" }, { value = "haiku" } } })
  local broken, haiku = fake_claude({}), fake_claude({}, { context_window = 200000 })
  function broken.process:read_line()
    error("read failed", 0)
  end
  with_fakes({ listing, broken, haiku }, function()
    local models = claude_agent.provider().discover(t.provider_ctx({}), {})
    t.eq(broken.killed, true)
    t.eq(models[1].id, "opus")
    t.eq(models[1].context_window, anthropic.CONTEXT_WINDOW)
    t.eq(models[2].context_window, 200000)
  end)
end)

t.case("a_logged_out_or_old_claude_is_a_config_error", function()
  with_fakes({ fake_claude({}, { account = {} }), fake_claude({}, { version = "2.1.0" }) }, function()
    local _, logged_out = new_conversations():step(request("c1", { user("hi") }), t.recorder(), delivered)
    t.eq(logged_out.kind, "config")
    t.eq(logged_out.message, conversations.NOT_LOGGED_IN)
    local _, old = new_conversations():step(request("c2", { user("hi") }), t.recorder(), delivered)
    t.eq(old.kind, "config")
    t.has(old.message, "too old")
  end)
end)

t.case("a_retired_call_starts_no_process", function()
  with_fakes({}, function()
    local _, err = new_conversations():step(request("c1", { user("hi") }), t.recorder(), function()
      return false
    end)
    t.eq(err.message, conversations.CANCELLED)
  end)
end)

t.case("a_missing_tool_server_fails_the_step", function()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "hi")
    end,
  }, { mcp_servers = { { name = "makima", status = "failed" } } })
  with_fakes({ fake }, function()
    local _, err = new_conversations():step(request("c1", { user("hi") }), t.recorder(), delivered)
    t.eq(err.message, conversations.TOOL_SERVER_MISSING)
  end)
end)

t.case("a_conversation_resumes_its_session_after_a_restart", function()
  local records = conversations.memory_records()
  local before = fake_claude({
    function(f)
      f:text_reply("m1", "first")
    end,
  })
  local after = fake_claude({
    function(f)
      f:text_reply("m2", "second")
    end,
  })
  with_fakes({ before, after }, function()
    local reply = assert(new_conversations(records):step(request("c1", { user("one") }), t.recorder(), delivered))
    local history = { user("one"), reply.message, user("two") }
    assert(new_conversations(records):step(request("c1", history), t.recorder(), delivered))
    t.eq(has_arg(after, "--resume=" .. SESSION), true)
    t.same(after:messages("user")[1].message.content, { { type = "text", text = "two" } })
  end)
end)

t.case("a_successor_takes_over_its_predecessors_process", function()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "first")
    end,
    function(f)
      f:text_reply("m2", "second")
    end,
  })
  with_fakes({ fake }, function(spawned)
    local convs = new_conversations()
    local reply = assert(convs:step(request("c1", { user("one") }), t.recorder(), delivered))
    convs:finish("c1", "rewound")
    local history = { user("one"), reply.message, user("two") }
    local successor = request("c2", history)
    successor.invocation.previous = { id = "c1", relation = "continues", shared = 2 }
    assert(convs:step(successor, t.recorder(), delivered))
    t.eq(#spawned, 1)
    t.eq(convs.active.c1, nil)
  end)
end)

t.case("a_branch_forks_the_source_session_at_its_last_shared_reply", function()
  local source = fake_claude({
    function(f)
      f:text_reply("m1", "first")
    end,
  })
  local branch = fake_claude({
    function(f)
      f:text_reply("m2", "branched")
    end,
  }, { session = FORKED_SESSION })
  with_fakes({ source, branch }, function()
    local convs = new_conversations()
    local reply = assert(convs:step(request("c1", { user("one") }), t.recorder(), delivered))
    local forked = request("c2", { user("one"), reply.message, user("other") })
    forked.invocation.previous = { id = "c1", relation = "branches", shared = 2 }
    assert(convs:step(forked, t.recorder(), delivered))
    t.eq(has_arg(branch, "--resume-session-at=uuid-m1"), true)
    t.eq(has_arg(branch, "--fork-session"), true)
    t.eq(source.killed, false)
  end)
end)

t.case("closing_a_conversation_stops_its_process_and_forgets_it", function()
  local records = conversations.memory_records()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "hi")
    end,
  })
  with_fakes({ fake }, function()
    local convs = new_conversations(records)
    assert(convs:step(request("c1", { user("hi") }), t.recorder(), delivered))
    t.eq(records.saved.c1 ~= nil, true)
    convs:finish("c1", "closed")
    t.eq(fake.killed, true)
    t.eq(records.saved.c1, nil)
  end)
end)

-- The host tells a cancel and the close that follows apart in either order,
-- since neither waits for the other.
for _, reasons in ipairs({ { "cancelled", "closed" }, { "closed", "cancelled" } }) do
  t.case(table.concat(reasons, "_then_") .. "_stops_a_forks_process_but_not_its_sources", function()
    local records = conversations.memory_records()
    local source = fake_claude({
      function(f)
        f:text_reply("m1", "first")
      end,
    })
    local fork = fake_claude({ partial_turn }, { session = FORKED_SESSION })
    with_fakes({ source, fork }, function()
      local convs = new_conversations(records)
      local reply = assert(convs:step(request("c1", { user("one") }), t.recorder(), delivered))
      local question = request("c2", { user("one"), reply.message, user("why?") })
      question.invocation.previous = { id = "c1", relation = "branches", shared = 2 }
      question.invocation.purpose = "temporary"
      local call = droppable_call()
      pcall(function()
        convs:step(question, call.drop, call.deliver)
      end)
      for _, reason in ipairs(reasons) do
        convs:finish("c2", reason)
      end
      t.eq(fork.killed, true)
      t.eq(convs.active.c2, nil)
      t.eq(records.saved.c2, nil)
      t.eq(source.killed, false)
      t.eq(records.saved.c1 ~= nil, true)
    end)
  end)
end

t.case("idle_and_waiting_processes_expire_without_another_step", function()
  local clock = { now = 0 }
  local idle = fake_claude({
    function(f)
      f:text_reply("m1", "hi")
    end,
  })
  local waiting = fake_claude({
    function(f)
      f:tool_reply("m2", { "toolu_1" })
    end,
  })
  with_fakes({ idle, waiting }, function()
    local convs = new_conversations(nil, clock)
    assert(convs:step(request("c1", { user("hi") }), t.recorder(), delivered))
    assert(convs:step(request("c2", { user("read") }), t.recorder(), delivered))
    clock.now = conversations.LIMITS.idle_secs
    tick()
    t.eq(idle.killed, true)
    t.eq(waiting.killed, false)
    clock.now = conversations.LIMITS.orphan_secs
    tick()
    t.eq(waiting.killed, true)
  end)
end)

-- A tool may run past the limit, so its result must still reach Claude, and
-- Claude must not read the expiry as the user stopping the call.
t.case("a_result_after_the_waiting_process_expired_reaches_claude", function()
  local result = "finished late"
  local clock = { now = 0 }
  local expired = fake_claude({
    function(f)
      f:text_reply("m1", "ready")
    end,
    function(f)
      f:tool_reply("m2", { "toolu_1" })
    end,
  })
  local successor = fake_claude({
    function(f)
      f:text_reply("m3", "done")
    end,
  }, { session = FORKED_SESSION })
  with_fakes({ expired, successor }, function()
    local convs = new_conversations(nil, clock)
    local ready = assert(convs:step(request("c1", { user("hello") }), t.recorder(), delivered))
    local history = { user("hello"), ready.message, user("read") }
    local call = assert(convs:step(request("c1", history), t.recorder(), delivered))
    clock.now = conversations.LIMITS.orphan_secs
    tick()
    t.eq(expired.killed, true)
    t.eq(#expired:requests("interrupt"), 0)
    history[#history + 1] = call.message
    history[#history + 1] = {
      role = "user",
      content = { { type = "tool_result", tool_use_id = "toolu_1", content = result } },
    }
    assert(convs:step(request("c1", history), t.recorder(), delivered))
    t.eq(has_arg(successor, "--resume-session-at=uuid-m1"), true)
    t.has(assert(makima.json.encode(successor:messages("user"))), result)
  end)
end)

t.case("the_last_cancelled_conversation_expires_without_another_step", function()
  local clock = { now = 0 }
  local records = conversations.memory_records()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "hi")
    end,
  })
  with_fakes({ fake }, function()
    local convs = new_conversations(records, clock)
    assert(convs:step(request("c1", { user("hi") }), t.recorder(), delivered))
    convs:finish("c1", "cancelled")
    clock.now = conversations.LIMITS.grace_secs - 1
    tick()
    t.eq(records.saved.c1.session, SESSION)
    clock.now = conversations.LIMITS.grace_secs
    tick()
    t.eq(records.saved.c1, nil)
    t.eq(tick, nil)
  end)
end)

t.case("finishing_a_cancelled_step_stops_claude_without_reading", function()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "first")
    end,
    partial_turn,
    function(f)
      f:text_reply("m3", "second")
    end,
  })
  with_fakes({ fake }, function(spawned)
    local convs = new_conversations()
    local reply = assert(convs:step(request("c1", { user("one") }), t.recorder(), delivered))
    local call = droppable_call()
    pcall(function()
      convs:step(request("c1", { user("one"), reply.message, user("two") }), call.drop, call.deliver)
    end)
    local reads = fake.reads
    convs:finish("c1", "cancelled")
    t.eq(fake.interrupted, true)
    t.eq(fake.reads, reads)

    local history = { user("one"), reply.message, user("two"), assistant("part"), user("three") }
    local successor = request("c2", history)
    successor.invocation.previous = { id = "c1", relation = "continues", shared = 4, cancelled = true }
    local result = assert(convs:step(successor, t.recorder(), delivered))
    t.same(result.message, assistant("second"))
    t.eq(#spawned, 1)
    t.same(fake:messages("user")[3].message.content, { { type = "text", text = "three" } })
  end)
end)

t.case("an_abandoned_step_nobody_returns_to_is_stopped_by_the_sweep", function()
  local clock = { now = 0 }
  local abandoned = fake_claude({ partial_turn })
  local records = conversations.memory_records()
  with_fakes({ abandoned }, function()
    local convs = new_conversations(records, clock)
    local call = droppable_call()
    pcall(function()
      convs:step(request("c1", { user("one") }), call.drop, call.deliver)
    end)
    clock.now = conversations.LIMITS.idle_secs
    tick()
    t.eq(abandoned.killed, true)
    t.eq(records.saved.c1.in_flight, nil)
    t.eq(records.saved.c1.interrupted ~= nil, true)
  end)
end)

t.case("a_session_that_cannot_be_resumed_starts_over_from_the_history", function()
  local records = conversations.memory_records()
  records.save("c1", { session = SESSION, seen = 2, boundaries = {} })
  local gone = fake_claude({}, { fail_initialize = true })
  local fresh = fake_claude({
    function(f)
      f:text_reply("m3", "fresh")
    end,
  })
  with_fakes({ gone, fresh }, function()
    local history = { user("one"), assistant("first"), user("two") }
    local result = assert(new_conversations(records):step(request("c1", history), t.recorder(), delivered))
    t.same(result.message, assistant("fresh"))
    t.eq(has_arg(gone, "--resume=" .. SESSION), true)
    t.eq(has_arg(fresh, "--resume=" .. SESSION), false)
    t.has(fresh:messages("user")[1].message.content[1].text, "<conversation-checkpoint>")
  end)
end)

t.case("adaptive_thinking_clears_the_previous_effort_on_the_wire", function()
  local function reply(f)
    f:text_reply("m" .. #f.turns, "done")
  end
  local fake = fake_claude({ reply, reply })
  with_fakes({ fake }, function()
    local convs = new_conversations()
    local first = request("c1", { user("one") }, { thinking = { kind = "effort", level = "high" } })
    local result = assert(convs:step(first, t.recorder(), delivered))
    local history = { user("one"), result.message, user("two") }
    assert(convs:step(request("c1", history), t.recorder(), delivered))
    t.has(fake.flag_settings, '"effortLevel":null')
  end)
end)

t.case("switching_to_an_effort_level_keeps_a_waiting_turn", function()
  local fake = fake_claude({
    function(f)
      f:tool_reply("m1", { "toolu_1" })
    end,
  })
  fake.on_answer = function(f)
    f:text_reply("m2", "done")
  end
  with_fakes({ fake }, function(spawned)
    local convs = new_conversations()
    local first = assert(convs:step(request("c1", { user("read it") }), t.recorder(), delivered))
    local messages = {
      user("read it"),
      first.message,
      { role = "user", content = { { type = "tool_result", tool_use_id = "toolu_1", content = "body" } } },
    }
    local next = request("c1", messages, { thinking = { kind = "effort", level = "high" } })
    t.same(assert(convs:step(next, t.recorder(), delivered)).message, assistant("done"))
    t.eq(#spawned, 1)
    t.eq(fake:requests("apply_flag_settings")[1].settings.effortLevel, "high")
  end)
end)

t.case("claude_runs_in_the_agents_directory_and_moves_with_it", function()
  local fake = fake_claude({
    function(f)
      f:text_reply("m1", "first")
    end,
  })
  local moved = fake_claude({
    function(f)
      f:text_reply("m2", "second")
    end,
  })
  with_fakes({ fake, moved }, function()
    local convs = new_conversations()
    local first = request("c1", { user("one") })
    first.invocation.cwd = "/work/a"
    local reply = assert(convs:step(first, t.recorder(), delivered))
    local second = request("c1", { user("one"), reply.message, user("two") })
    second.invocation.cwd = "/work/b"
    assert(convs:step(second, t.recorder(), delivered))
    t.eq(fake.opts.cwd, "/work/a")
    t.eq(moved.opts.cwd, "/work/b")
    t.eq(has_arg(moved, "--resume=" .. SESSION), true)
  end)
end)

t.case("results_of_calls_claude_saw_cancelled_go_in_as_text", function()
  local record = { seen = 1, boundaries = {}, interrupted = { tools = { "toolu_1", "toolu_2" } } }
  local messages = {
    user("go"),
    { role = "assistant", content = { { type = "tool_use", id = "toolu_1", name = "bash", input = {} } } },
    { role = "user", content = { { type = "tool_result", tool_use_id = "toolu_1", content = "committed" } } },
    {
      role = "user",
      content = { { type = "tool_result", tool_use_id = "toolu_2", content = "interrupted", is_error = true } },
    },
  }
  local unseen = conversations.unseen(record, messages)
  local texts = {}
  for _, message in ipairs(unseen) do
    for _, block in ipairs(message.content) do
      t.eq(block.type == "tool_result", false)
      if message.role == "user" then
        texts[#texts + 1] = block.text
      end
    end
  end
  t.eq(texts[1], conversations.INTERRUPTED_RESULTS)
  t.has(texts[2], "committed")
  t.has(texts[3], "interrupted")
end)

t.case("a_step_with_nothing_new_asks_claude_to_continue", function()
  local convs = new_conversations()
  local conversation = { id = "c1", record = { seen = 1, boundaries = {} } }
  local plan = convs:plan(conversation, { user("one") })
  t.same(plan.content, { { type = "text", text = conversations.CONTINUE_TEXT } })
end)

t.case("a_failed_turn_maps_overflow_and_login_errors", function()
  local translator = convert.translator({})
  local _, overflow = translator:finish({ subtype = "success", is_error = true, result = "Prompt is too long" })
  t.eq(overflow.overflow, true)
  translator:translate({ type = "assistant", error = "authentication_failed", message = {} })
  local _, login = translator:finish({ subtype = "error_during_execution", errors = { "401" } })
  t.eq(login.kind, "config")
end)

t.case("catch_up_wraps_earlier_turns_in_a_checkpoint", function()
  local blocks = convert.catch_up({ user("one"), assistant("reply"), user("two") })
  t.has(blocks[1].text, "<conversation-checkpoint>")
  t.same(blocks[#blocks], { type = "text", text = "two" })
end)

t.case("aliases_are_named_by_the_model_they_resolve_to", function()
  t.eq(claude_agent.describe({ value = "default", resolvedModel = "claude-opus-5-5" }), nil)
  t.same(
    claude_agent.describe({ value = "opus", resolvedModel = "claude-opus-5-5", supportsAdaptiveThinking = true }),
    {
      id = "claude-opus-5-5",
      tier = "strong",
      context_window = anthropic.CONTEXT_WINDOW,
      supports_thinking = true,
      thinking_levels = claude_agent.MODELS[1].thinking_levels,
      supports_vision = true,
    }
  )
  local older = claude_agent.describe({ value = "claude-opus-4-8", resolvedModel = "claude-opus-4-8" })
  t.eq(older.tier, nil)
  t.eq(claude_agent.describe({ value = "sonnet" }).id, "sonnet")
  local long = claude_agent.describe({ value = "sonnet[1m]", resolvedModel = "claude-sonnet-5-5[1m]" })
  t.eq(long.context_window, anthropic.LONG_CONTEXT_WINDOW)
  t.eq(long.tier, nil)
  t.eq(claude_agent.describe({ value = "haiku", supportsAdaptiveThinking = false }).supports_thinking, false)
  t.eq(claude_agent.describe({ value = "opus" }, 1000000).context_window, 1000000)
end)

-- The names a frontend offers for {model}.
local function offered(model)
  local names = {}
  for i, level in ipairs(assert(makima.model.resolve_thinking(model)).levels) do
    names[i] = level.name
  end
  return table.concat(names, " ")
end

t.case("each_model_has_the_levels_claude_code_reports_and_is_sent_them", function()
  local all = { "low", "medium", "high", "xhigh", "max" }
  for label, case in pairs({
    without_xhigh = {
      {
        value = "claude-opus-4-6",
        supportedEffortLevels = { "low", "medium", "high", "max" },
        supportsThinkingOff = true,
      },
      "off adaptive low medium high max",
      { off = "--thinking=disabled", xhigh = "--effort=high", max = "--effort=max" },
    },
    always_thinks = {
      { value = "claude-opus-5-6", supportedEffortLevels = all, supportsThinkingOff = false },
      "adaptive low medium high xhigh max",
      { off = "--thinking=adaptive", xhigh = "--effort=xhigh" },
    },
    a_level_makima_does_not_know = {
      { value = "claude-next", supportedEffortLevels = { "low", "beyond" } },
      "off adaptive low",
      { max = "--effort=low" },
    },
    unreported = {
      { value = "claude-haiku-4-5" },
      "off adaptive low medium high xhigh max",
      { off = "--thinking=disabled", xhigh = "--effort=xhigh" },
    },
  }) do
    local model = claude_agent.describe(case[1])
    t.eq(offered(model), case[2], label)
    for name, arg in pairs(case[3]) do
      local fake = fake_claude({
        function(f)
          f:text_reply("m1", "done")
        end,
      })
      with_fakes({ fake }, function()
        local setting = name == "off" and { kind = "off" } or { kind = "effort", level = name }
        assert(new_conversations():step(
          request("c1", { user("one") }, {
            model = { id = model.id, provider_data = model.provider_data },
            thinking = setting,
          }),
          t.recorder(),
          delivered
        ))
      end)
      t.eq(has_arg(fake, arg), true, label .. " " .. name .. " " .. arg)
    end
  end
end)

t.case("a_model_without_effort_levels_offers_only_on_and_off", function()
  local haiku = { value = "claude-haiku-4-5-20251001", supportsThinkingOff = true }
  local opus = { value = "claude-opus-4-6", supportedEffortLevels = { "low", "high" }, supportsThinkingOff = true }
  local path = makima.fs.joinpath(t.mktmpdir("claude_agent"), claude_agent.CACHE_FILE)
  local function discovered(rows)
    local models
    with_fakes({ fake_claude({}, { models = rows }) }, function()
      models = assert(claude_agent.provider(path).discover(t.provider_ctx({}), {}))
    end)
    t.same(claude_agent.provider(path).models, models)
    return models
  end
  -- A release that reports no levels at all says nothing about this model.
  t.eq(offered(discovered({ haiku })[1]), "off adaptive low medium high xhigh max")

  local models = discovered({ haiku, opus })
  t.eq(offered(models[1]), "off adaptive")
  t.eq(offered(models[2]), "off adaptive low high")
  for arg, setting in pairs({
    ["--thinking=adaptive"] = { kind = "effort", level = "high" },
    ["--max-thinking-tokens=2048"] = { kind = "budget", tokens = 2048 },
  }) do
    local fake = fake_claude({
      function(f)
        f:text_reply("m1", "done")
      end,
    })
    with_fakes({ fake }, function()
      local model = { id = models[1].id, provider_data = models[1].provider_data }
      local sent = request("c1", { user("one") }, { model = model, thinking = setting })
      assert(new_conversations():step(sent, t.recorder(), delivered))
    end)
    t.eq(has_arg(fake, arg), true, arg)
    t.eq(table.concat(fake.argv, " "):find("--effort", 1, true), nil, arg)
  end
end)

-- The host refuses a provider whose descriptors lack a level, so a cache another
-- version wrote must not decide them.
t.case("cached_models_have_their_levels_worked_out_again", function()
  local path = makima.fs.joinpath(t.mktmpdir("claude_agent"), claude_agent.CACHE_FILE)
  local cached = {
    { id = "claude-opus-4-6", provider_data = { efforts = { "low", "beyond" } }, thinking_levels = { off = "off" } },
    { id = "claude-sonnet-5", thinking_levels = { beyond = "beyond" } },
  }
  assert(makima.fs.atomic_write(path, assert(makima.json.encode(cached))))
  local models = claude_agent.provider(path).models
  t.eq(offered(models[1]), "off adaptive low")
  t.same(models[2].thinking_levels, claude_agent.MODELS[1].thinking_levels)

  local row = { value = "claude-opus-4-6", supportedEffortLevels = { "low", "max" }, supportsThinkingOff = false }
  with_fakes({ fake_claude({}, { models = { row } }) }, function()
    local spec = claude_agent.provider(path)
    local discovered = assert(spec.discover(t.provider_ctx({}), {}))
    t.eq(offered(discovered[1]), "adaptive low max")
    t.same(claude_agent.provider(path).models, discovered)
  end)
  t.eq(assert(makima.fs.read(path)):find("thinking_levels", 1, true), nil)
end)

t.case("aliases_can_think_before_any_discovery", function()
  for _, model in ipairs(claude_agent.MODELS) do
    t.eq(model.supports_thinking, true)
  end
end)

t.case("discovery_shares_one_deadline_across_models_and_unrelated_output", function()
  local listing = fake_claude({}, { models = { { value = "opus" }, { value = "haiku" } } })
  local opus = fake_claude({}, { context_window = 1000000 })
  -- No process starts for `haiku`: the deadline has passed by then.
  with_fakes({ listing, opus }, function()
    local now = 0
    claude_code.clock = function()
      return now
    end
    local waits = {}
    for _, fake in ipairs({ listing, opus }) do
      local read = fake.process.read_line
      function fake.process:read_line(timeout)
        waits[#waits + 1] = timeout
        now = now + 6
        if #waits == 3 then
          return '{"type":"system"}'
        end
        return read(self)
      end
    end
    local models = claude_agent.provider().discover(t.provider_ctx({}), {})
    -- The second is the stop's own, shorter limit.
    t.same(waits, { 30, claude_code.STOP_TIMEOUT_SECS, 18, 12, 6 })
    t.same(models, claude_agent.MODELS)
    t.eq(listing.killed, true)
    t.eq(opus.killed, true)
  end)
end)

t.case("discovery_lists_each_model_once_with_its_context_window", function()
  local listing = fake_claude({}, {
    models = {
      { value = "default", resolvedModel = "claude-opus-5-5" },
      { value = "opus", resolvedModel = "claude-opus-5-5" },
      { value = "haiku", resolvedModel = "claude-haiku-5-5" },
    },
  })
  local opus, haiku = fake_claude({}, { context_window = 1000000 }), fake_claude({}, { context_window = 200000 })
  with_fakes({ listing, opus, haiku }, function(spawned)
    local models = claude_agent.provider().discover(t.provider_ctx({}), {})
    t.eq(#models, 2)
    t.eq(models[1].id, "claude-opus-5-5")
    t.eq(models[1].context_window, 1000000)
    t.eq(models[2].tier, "weak")
    t.eq(models[2].context_window, 200000)
    t.eq(has_arg(opus, "--model=opus"), true)
    t.eq(has_arg(haiku, "--model=haiku"), true)
    for _, fake in ipairs(spawned) do
      -- Claude Code answers a switch to a full model id with a real request.
      t.eq(#fake:requests("set_model"), 0)
      t.eq(has_arg(fake, "--no-session-persistence"), true)
      t.eq(fake.killed, true)
    end
  end)
end)

t.case("every_model_gets_its_window_with_more_models_than_workers", function()
  local rows, fakes = {}, {}
  for i = 1, claude_agent.WINDOW_WORKERS + 2 do
    rows[i] = { value = "model-" .. i }
    fakes[i] = fake_claude({}, { context_window = i * 1000 })
  end
  table.insert(fakes, 1, fake_claude({}, { models = rows }))
  with_fakes(fakes, function()
    local models = claude_agent.provider().discover(t.provider_ctx({}), {})
    t.eq(#models, #rows)
    for i, model in ipairs(models) do
      t.eq(model.id, "model-" .. i)
      t.eq(model.context_window, i * 1000)
    end
  end)
end)

t.case("saved_context_windows_are_reused_while_they_still_apply", function()
  local path = makima.fs.joinpath(t.mktmpdir("claude_agent"), claude_agent.WINDOWS_FILE)
  local OTHER_ACCOUNT = table.clone(ACCOUNT)
  OTHER_ACCOUNT.subscriptionType = "other"
  local rows = { { value = "opus", resolvedModel = "claude-opus-5-5" } }
  -- One window per process that was started to measure it, nil for a reuse.
  local function discover(opts, window, refresh)
    opts.models = opts.models or rows
    local fakes = { fake_claude({}, opts) }
    if window then
      fakes[2] = fake_claude({}, { context_window = window })
    end
    local models
    with_fakes(fakes, function()
      models = claude_agent.provider(nil, path).discover(t.provider_ctx({}), {}, refresh)
      t.eq(#fakes, 0)
    end)
    return models
  end

  t.eq(discover({}, 1000)[1].context_window, 1000)
  t.eq(discover({})[1].context_window, 1000)
  t.eq(makima.fs.read(path):find(ACCOUNT.email, 1, true), nil)
  t.eq(discover({ version = "2.9.0" }, 2000)[1].context_window, 2000)
  t.eq(discover({ version = "2.9.0", account = OTHER_ACCOUNT }, 3000)[1].context_window, 3000)
  t.eq(discover({ version = "2.9.0", account = OTHER_ACCOUNT }, 4000, true)[1].context_window, 4000)

  local added = { rows[1], { value = "claude-new" } }
  local models = discover({ version = "2.9.0", account = OTHER_ACCOUNT, models = added }, 5000)
  t.eq(models[1].context_window, 4000)
  t.eq(models[2].context_window, 5000)
end)

t.case("auth_status_follows_the_login", function()
  local failed = fake_claude({}, { fail_initialize = true })
  local missing = fake_claude({}, { account = {} })
  with_fakes({ failed, missing, fake_claude({}) }, function()
    local spec = claude_agent.provider()
    local ctx = t.provider_ctx({})
    t.eq(spec.auth_status(ctx, {}).state, "failed")
    t.eq(spec.auth_status(ctx, {}).state, "missing")
    assert(spec.auth[1].login(ctx, { run = delivered }, {}))
    t.same(spec.auth_status(ctx, {}), { state = "configured", detail = ACCOUNT.email })
    t.eq(spec.auth_status(ctx, {}).state, "configured")
  end)
end)

t.case("only_a_default_claude_that_is_not_installed_counts_as_missing", function()
  local spawn, executable = claude_code.spawn, makima.fn.executable
  local installed = 0
  claude_code.spawn = function()
    return nil, "no such file"
  end
  makima.fn.executable = function()
    return installed
  end
  local function status(config)
    return claude_agent.provider().auth_status(t.provider_ctx({}), config)
  end
  local failed = { state = "failed", detail = claude_code.START_FAILED .. "no such file" }
  t.same(status({}), { state = "missing", detail = claude_agent.NOT_INSTALLED })
  t.same(status({ command = "/opt/claude" }), failed)
  installed = 1
  t.same(status({}), failed)
  claude_code.spawn, makima.fn.executable = spawn, executable
end)

t.case("plan_usage_lists_plan_windows_then_model_windows_then_credits", function()
  local plan = convert.plan_usage({
    subscription_type = "pro",
    rate_limits_available = true,
    rate_limits = {
      five_hour = { utilization = 24.4, resets_at = RESET },
      seven_day = { utilization = 31, resets_at = WEEK_RESET },
      seven_day_opus = NULL,
      model_scoped = { { display_name = "Fable", utilization = 5, resets_at = WEEK_RESET }, { utilization = 9 } },
      extra_usage = { is_enabled = true, utilization = 12, used_credits = 25384, decimal_places = 2, currency = "BRL" },
      cinder_cove = { utilization = 1 },
    },
  })
  t.same(claude_agent.parse_usage(plan), {
    plan = "pro",
    limits = {
      { kind = { Hours = 5 }, percentage = 24, reset_at = RESET_MS },
      { kind = { Weekly = {} }, percentage = 31, reset_at = WEEK_RESET_MS },
      { kind = { Weekly = { model = "Fable" } }, percentage = 5, reset_at = WEEK_RESET_MS, ui_shortname_hint = "f" },
      { kind = "Credits", percentage = 12, detail = "253.84 BRL spent" },
    },
  })
end)

t.case("plan_usage_without_plan_limits_is_unsupported", function()
  t.eq(claude_agent.parse_usage(convert.plan_usage({ subscription_type = "pro", rate_limits_available = false })), nil)
end)

t.case("every_model_has_the_price_of_the_api", function()
  local spec = claude_agent.provider()
  local function price(id)
    local best
    for _, row in ipairs(spec.api_prices) do
      if id:sub(1, #row.id) == row.id and (not best or #row.id > #best.id) then
        best = row
      end
    end
    return best and best.pricing
  end
  local api, by_tier = {}, {}
  for _, row in ipairs(anthropic_provider.def.models) do
    api[row.id] = row.pricing
    by_tier[row.tier] = by_tier[row.tier] or row.pricing
  end
  t.same(price("claude-opus-4-6"), api["claude-opus-4-6"])
  t.same(price("claude-opus-5-5[1m]"), api["claude-opus-5-5"])
  t.same(price("claude-opus-4-1-20250805"), api["claude-opus-4-0"])
  t.same(price("opus"), by_tier.strong)
  t.same(price("haiku"), by_tier.weak)
  t.eq(price("gpt-5"), nil)
  for _, model in ipairs(spec.models) do
    t.eq(model.pricing, nil, "a plan is not billed per token: " .. model.id)
  end
end)

t.case("an_id_discovery_no_longer_lists_is_described_at_prepare", function()
  t.eq(claude_agent.undescribed({ id = "claude-opus-5-5", supports_thinking = true }), nil)
  t.same(claude_agent.undescribed({ id = "claude-opus-5-5" }), {
    id = "claude-opus-5-5",
    context_window = anthropic.CONTEXT_WINDOW,
    supports_thinking = true,
    thinking_levels = claude_agent.MODELS[1].thinking_levels,
    supports_vision = true,
  })
  t.eq(claude_agent.undescribed({ id = "claude-opus-5-5[1m]" }).context_window, anthropic.LONG_CONTEXT_WINDOW)
end)

t.report()
