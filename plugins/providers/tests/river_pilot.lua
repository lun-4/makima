local river_pilot = require("providers.river_pilot")
local t = require("makima.test_helpers")

local RETRY = makima.api.provider_contract().retry
local MODEL_BUSY = table.concat({
  "I/O error: The model service is busy for claude-opus-5-6; try again shortly.",
  "",
  'messages: HTTP 429 Too Many Requests: {"error":{"code":"model_busy","message":"The model service is busy for claude-opus-5-6; try again shortly.","retryable":true,"retry_after_seconds":1050}} (rate limited for 0m00s, 1 attempts; send the thread a message to retry)',
}, "\n")

local function user(text)
  return { role = "user", content = { { type = "text", text = text } } }
end

local function assistant(text)
  return { role = "assistant", content = { { type = "text", text = text } } }
end

local function request(id, messages, extra)
  local req = {
    model = { id = "river/m1", provider_data = { efforts = { "low", "high" } } },
    system = "You are terse.",
    messages = messages,
    tools = {},
    thinking = { kind = "effort", level = "high" },
    invocation = { conversation_id = id, operation_id = "op-" .. id, attempt = 0, purpose = "agent", cwd = "/work" },
  }
  for key, value in pairs(extra or {}) do
    req[key] = value
  end
  return req
end

local function with_spawn(handler, fn)
  local original = river_pilot.spawn
  local spawned = {}
  river_pilot.spawn = function(argv, opts)
    local response, err = handler(argv, opts)
    if not response then
      return nil, err
    end
    local process = {
      argv = argv,
      opts = opts,
      lines = {},
      stdin = "",
      stdin_closed = false,
      killed = false,
      stderr = response.stderr or "",
      pending_exit = response.exit_code or 0,
    }
    local stdout = response.stdout or {}
    if type(stdout) == "string" then
      for line in stdout:gmatch("[^\r\n]+") do
        process.lines[#process.lines + 1] = line
      end
    else
      for _, line in ipairs(stdout) do
        process.lines[#process.lines + 1] = line
      end
    end
    function process:write(data)
      self.stdin = self.stdin .. data
      return true
    end
    function process:close_stdin()
      self.stdin_closed = true
    end
    function process:read_line(timeout)
      self.timeout = timeout
      local line = table.remove(self.lines, 1)
      if line ~= nil then
        return line
      end
      self.exit_code = self.pending_exit
      return nil
    end
    function process:kill()
      self.killed = true
    end
    function process:stderr()
      return self.stderr
    end
    spawned[#spawned + 1] = process
    return process
  end
  local ok, err = pcall(fn, spawned)
  river_pilot.spawn = original
  if not ok then
    error(err, 0)
  end
end

local function command_at(spawned, index)
  return table.concat(spawned[index].argv, " ")
end

t.case("discover parses models and auth_status reports configured", function()
  local cache_dir = t.mktmpdir("river_pilot_cache")
  local cache = makima.fs.joinpath(cache_dir, "models.json")
  local rows = {
    {
      id = "river/m1",
      efforts = { "low", "high" },
      contextWindow = 200000,
      maxOutputTokens = 8192,
      offer = { isFree = true },
    },
    { id = "river/m2", efforts = {}, contextWindow = 100000 },
    { id = "" },
  }
  with_spawn(function(argv)
    if argv[3] == "thread" and argv[4] == "list" then
      return { stdout = { "[]" } }
    elseif argv[3] == "backend" and argv[4] == "models" then
      return { stdout = { makima.json.encode({ models = rows }) } }
    end
    error("unexpected argv: " .. table.concat(argv, " "))
  end, function()
    local spec = river_pilot.provider(cache, river_pilot.memory_records())
    local ctx = t.provider_ctx({})
    local config = { command = "/fake/river-pilot-discover" }
    t.same(spec.auth_status(ctx, config), { state = "configured", detail = "local River Pilot daemon" })
    local models = spec.discover(ctx, config, false)
    t.eq(#models, 2)
    t.eq(models[1].id, "river/m1")
    t.eq(models[1].context_window, 200000)
    t.eq(models[1].max_output_tokens, 8192)
    t.eq(models[1].supports_thinking, true)
    t.eq(models[1].thinking_levels.low, "low")
    t.eq(models[1].thinking_levels.high, "high")
    t.eq(models[1].thinking_levels.max_budget, nil)
    t.eq(models[1].free, true)
    t.same(models[1].provider_data, { efforts = { "low", "high" } })
    t.eq(models[2].supports_thinking, nil)
    t.eq(models[2].free, nil)
    local cached = river_pilot.cached_models(cache)
    t.eq(#cached, 2)
    t.eq(cached[1].thinking_levels.high, "high")
  end)
  t.rmtree(cache_dir)
end)

t.case("auth_status reports missing when the configured command cannot spawn", function()
  with_spawn(function()
    return nil, "no such file"
  end, function()
    local spec = river_pilot.provider(nil, river_pilot.memory_records())
    local status = spec.auth_status(t.provider_ctx({}), { command = "/fake/river-pilot-missing" })
    t.eq(status.state, "missing")
    t.has(status.detail, "could not start River Pilot")
  end)
end)

t.case("find_command prefers the Windows install location", function()
  local uname, getenv, executable, metadata =
    makima.uv.os_uname, makima.uv.os_getenv, makima.fn.executable, makima.fs.metadata
  local expected = makima.fs.joinpath("C:/Users/Test/AppData/Local", "River Pilot", "river-pilot.exe")
  makima.uv.os_uname = function()
    return { sysname = "Windows_NT" }
  end
  makima.uv.os_getenv = function(name)
    if name == "LOCALAPPDATA" then
      return "C:/Users/Test/AppData/Local"
    end
  end
  makima.fn.executable = function()
    return 1
  end
  makima.fs.metadata = function(path)
    return path == expected and {} or nil
  end
  local ok, err = pcall(function()
    t.eq(river_pilot.find_command({}), expected)
    t.eq(river_pilot.find_command({ command = "/custom/river-pilot" }), "/custom/river-pilot")
  end)
  makima.uv.os_uname, makima.uv.os_getenv, makima.fn.executable, makima.fs.metadata =
    uname, getenv, executable, metadata
  if not ok then
    error(err, 0)
  end
end)

t.case("stream creates a thread then reuses it with only unseen messages", function()
  local records = river_pilot.memory_records()
  local spec = river_pilot.provider(nil, records)
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-stream" }
  local sends = 0
  with_spawn(function(argv)
    if argv[3] == "workflow" and argv[4] == "create" then
      return { stdout = { '{"id":"thread"}' } }
    elseif argv[3] == "act" and argv[4] == "set_instructions" then
      return { stdout = { "{}" } }
    elseif argv[3] == "thread" and argv[4] == "send" then
      sends = sends + 1
      return {
        stdout = {
          makima.json.encode({ threadId = argv[5], requestId = "req-" .. tostring(sends) }),
        },
      }
    elseif argv[3] == "call" then
      local reply = sends == 1 and "hello" or "again"
      return {
        stdout = {
          makima.json.encode({
            state = "completed",
            outcome = "replied",
            reply = reply,
            thread = { status = "idle", queuePaused = false },
          }),
        },
      }
    end
    error("unexpected argv: " .. table.concat(argv, " "))
  end, function(spawned)
    local req = request("conv-1", { user("hi there") }, {
      invocation = { conversation_id = "conv-1", operation_id = "op-1", attempt = 0, purpose = "agent", cwd = "/work" },
    })
    local instance = assert(spec.prepare(ctx, req.model, config))
    t.eq(instance.request_delivery_marker, "manual")
    local emit, events = t.recorder()
    local result, err = instance.stream(ctx, req, emit)
    t.eq(err, nil)
    t.eq(result.message.content[1].text, "hello")
    t.eq(result.stop_reason, "end_turn")
    t.same(events, { { type = "text_delta", text = "hello" } })
    t.eq(#spawned, 4)
    local thread = river_pilot.uuid("conv-1\0op-1")
    t.eq(command_at(spawned, 1), table.concat({
      "/fake/river-pilot-stream",
      "cli",
      "workflow",
      "create",
      "--thread",
      thread,
      "title=hi there",
      "cwd=/work",
      "model=river/m1",
      "effort=high",
      "--json",
    }, " "))
    t.eq(command_at(spawned, 2), "/fake/river-pilot-stream cli act set_instructions id=" .. thread .. " instructions=@- --json")
    t.eq(spawned[2].stdin, "You are terse.")
    t.eq(command_at(spawned, 3), table.concat({
      "/fake/river-pilot-stream",
      "cli",
      "thread",
      "send",
      thread,
      "-",
      "--json",
      "--key",
      river_pilot.operation_key("op-1"),
    }, " "))
    t.eq(spawned[3].stdin, "hi there")
    t.same(makima.json.decode(spawned[4].argv[4]), {
      request = "backend",
      method = "request_status",
      params = { threadId = thread, requestId = "req-1" },
    })
    local rec = records.saved["conv-1"]
    t.eq(rec.thread, thread)
    t.eq(rec.seen, 1)
    t.eq(rec.model, "river/m1")
    t.eq(rec.effort, "high")

    local next_req = request("conv-1", { user("hi there"), assistant("hello"), user("again") }, {
      invocation = { conversation_id = "conv-1", operation_id = "op-2", attempt = 0, purpose = "agent", cwd = "/work" },
    })
    local emit2, events2 = t.recorder()
    local result2, err2 = instance.stream(ctx, next_req, emit2)
    t.eq(err2, nil)
    t.eq(result2.message.content[1].text, "again")
    t.same(events2, { { type = "text_delta", text = "again" } })
    t.eq(#spawned, 6)
    t.eq(command_at(spawned, 5), table.concat({
      "/fake/river-pilot-stream",
      "cli",
      "thread",
      "send",
      thread,
      "-",
      "--json",
      "--key",
      river_pilot.operation_key("op-2"),
    }, " "))
    t.eq(spawned[5].stdin, "again")
    t.same(makima.json.decode(spawned[6].argv[4]), {
      request = "backend",
      method = "request_status",
      params = { threadId = thread, requestId = "req-2" },
    })
    t.eq(records.saved["conv-1"].seen, 3)
  end)
end)

t.case("stream retry reuses the thread and key and maps exit 69 to connect", function()
  local records = river_pilot.memory_records()
  local spec = river_pilot.provider(nil, records)
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-retry" }
  local sends = 0
  with_spawn(function(argv)
    if argv[3] == "workflow" then
      return { stdout = { "{}" } }
    elseif argv[3] == "act" then
      return { stdout = { "{}" } }
    elseif argv[3] == "thread" and argv[4] == "send" then
      sends = sends + 1
      if sends == 1 then
        return { exit_code = 69, stdout = { '{"error":"daemon unreachable"}' } }
      end
      return { stdout = { '{"threadId":"t","requestId":"req-retry"}' } }
    elseif argv[3] == "call" then
      return { stdout = { '{"state":"completed","outcome":"replied","reply":"recovered","thread":{"status":"idle","queuePaused":false}}' } }
    end
    error("unexpected argv: " .. table.concat(argv, " "))
  end, function(spawned)
    local req = request("conv-retry", { user("try") }, {
      invocation = { conversation_id = "conv-retry", operation_id = "op-retry", attempt = 0, purpose = "agent", cwd = "/work" },
    })
    local instance = assert(spec.prepare(ctx, req.model, config))
    local emit, events = t.recorder()
    local result, err = instance.stream(ctx, req, emit)
    t.eq(result, nil)
    t.eq(err.retry, "connect")
    t.eq(err.message, "daemon unreachable")
    t.eq(#events, 0)
    t.eq(#spawned, 3)

    local result2, err2 = instance.stream(ctx, req, emit)
    t.eq(err2, nil)
    t.eq(result2.message.content[1].text, "recovered")
    t.eq(#spawned, 5)
    local thread = river_pilot.uuid("conv-retry\0op-retry")
    for _, index in ipairs({ 3, 4 }) do
      t.eq(command_at(spawned, index), table.concat({
        "/fake/river-pilot-retry",
        "cli",
        "thread",
        "send",
        thread,
        "-",
        "--json",
        "--key",
        river_pilot.operation_key("op-retry"),
      }, " "))
    end
  end)
end)

t.case("exit 2 includes question and approval and is not retried", function()
  local spec = river_pilot.provider(nil, river_pilot.memory_records())
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-question" }
  with_spawn(function(argv)
    if argv[3] == "workflow" or argv[3] == "act" then
      return { stdout = { "{}" } }
    elseif argv[3] == "thread" and argv[4] == "send" then
      return { stdout = { '{"threadId":"t","requestId":"req-q"}' } }
    elseif argv[3] == "call" then
      return {
        stdout = {
          makima.json.encode({
            state = "active",
            outcome = makima.state.null,
            reply = makima.state.null,
            question = { id = "q1", text = "Which file?" },
            approval = { id = "a1", request = "Allow write?" },
            thread = { status = "waiting", queuePaused = false },
          }),
        },
      }
    end
    error("unexpected argv: " .. table.concat(argv, " "))
  end, function()
    local req = request("conv-question", { user("do it") }, {
      invocation = { conversation_id = "conv-question", operation_id = "op-q", attempt = 0, purpose = "agent", cwd = "/work" },
    })
    local instance = assert(spec.prepare(ctx, req.model, config))
    local emit, events = t.recorder()
    local result, err = instance.stream(ctx, req, emit)
    t.eq(result, nil)
    t.eq(err.retry, "none")
    t.eq(err.kind, nil)
    t.has(err.message, "Which file?")
    t.has(err.message, "Allow write?")
    t.eq(#events, 0)
  end)
end)

t.case("end_conversation stops and retires the thread", function()
  local records = river_pilot.memory_records()
  records.save("conv-end", {
    thread = "thread-1",
    seen = 3,
    system_hash = "hash",
    model = "river/m1",
    effort = "high",
  })
  local spec = river_pilot.provider(nil, records)
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-end" }
  with_spawn(function()
    return { stdout = { "{}" } }
  end, function(spawned)
    local instance = assert(spec.prepare(ctx, {}, config))
    instance.end_conversation(ctx, "conv-end", "closed")
    t.eq(#spawned, 2)
    t.eq(command_at(spawned, 1), "/fake/river-pilot-end cli thread stop thread-1 --json")
    t.eq(command_at(spawned, 2), "/fake/river-pilot-end cli thread move thread-1 retired --json")
    t.eq(records.load("conv-end"), nil)
  end)
end)

t.case("prompt builds checkpoints and sends only unseen messages", function()
  local first = river_pilot.prompt({ user("hello") }, 0)
  t.eq(first, "hello")
  t.eq(first:find("<user>", 1, true), nil)
  t.eq(first:find("conversation-checkpoint", 1, true), nil)

  local history = river_pilot.prompt({ user("old"), assistant("answer"), user("new") }, 0)
  t.has(history, "<conversation-checkpoint>")
  t.has(history, "<assistant>\nanswer\n</assistant>")
  t.eq(history:match("([^\n]+)$"), "new")
  t.has(history, "old")

  local only_history = river_pilot.prompt({ user("old"), assistant("answer") }, 0)
  t.has(only_history, "Continue from where the checkpoint ends.")

  local mixed = river_pilot.prompt({
    { role = "user", content = { { type = "text", text = "look" }, { type = "image", media_type = "image/png" } } },
    { role = "assistant", content = { { type = "tool_use", id = "t1", name = "read", input = { path = "a" } } } },
    { role = "user", content = { { type = "tool_result", tool_use_id = "t1", content = "done" } } },
  }, 0)
  t.has(mixed, "[image: image/png]")
  t.has(mixed, "<tool-call>")
  t.has(mixed, "<tool-result>")
  t.has(mixed, "Continue from where the checkpoint ends.")

  local incremental = river_pilot.prompt({ user("old"), assistant("answer"), user("new") }, 2)
  t.eq(incremental, "new")
  t.eq(river_pilot.prompt({ user("old"), assistant("answer") }, 2), "Continue.")
end)

t.case("effort maps levels and snaps budgets", function()
  local model = { provider_data = { efforts = { "low", "high" } } }
  t.eq(river_pilot.effort({ thinking = { kind = "effort", level = "high" } }, model), "high")
  t.eq(river_pilot.effort({ thinking = { kind = "effort", level = "medium" } }, model), "low")
  t.eq(river_pilot.effort({ thinking = { kind = "budget", tokens = 100 } }, model), "low")
  t.eq(river_pilot.effort({ thinking = { kind = "budget", tokens = 32000 } }, model), "high")
  t.eq(river_pilot.effort({ thinking = { kind = "off" } }, model), nil)
  t.eq(river_pilot.effort({ thinking = { kind = "adaptive" } }, model), nil)
  t.eq(river_pilot.effort({ thinking = { kind = "effort", level = "high" } }, { provider_data = { efforts = {} } }), nil)
end)

t.case("undescribed fills missing thinking from provider_data", function()
  local model = river_pilot.undescribed({
    id = "river/m1",
    context_window = 200000,
    provider_data = { efforts = { "low", "high" } },
  })
  t.eq(model.id, "river/m1")
  t.eq(model.context_window, 200000)
  t.eq(model.supports_thinking, true)
  t.eq(model.thinking_levels.high, "high")
  t.eq(river_pilot.undescribed({ id = "river/m1", supports_thinking = true }), nil)
end)

t.case("oversized system prompt is truncated to the River Pilot limit", function()
  local limit = river_pilot.THREAD_INSTRUCTIONS_LIMIT
  local short = "Be terse."
  t.eq(river_pilot.instructions(short), short)
  local long = "a" .. string.rep("é", limit)
  local truncated = river_pilot.instructions(long)
  t.eq(#truncated <= limit, true)
  t.eq(#truncated > limit - 10, true)
  t.has(truncated, "truncated to fit")
  t.eq(truncated:sub(1, 1), "a")

  local records = river_pilot.memory_records()
  local spec = river_pilot.provider(nil, records)
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-instructions" }
  local system = string.rep("x", limit + 5000)
  with_spawn(function(argv)
    if argv[3] == "workflow" then
      return { stdout = { "{}" } }
    elseif argv[3] == "act" then
      return { stdout = { "{}" } }
    elseif argv[3] == "thread" and argv[4] == "send" then
      return { stdout = { '{"threadId":"t","requestId":"req-long"}' } }
    elseif argv[3] == "call" then
      return { stdout = { '{"state":"completed","outcome":"replied","reply":"ok","thread":{"status":"idle","queuePaused":false}}' } }
    end
    error("unexpected argv: " .. table.concat(argv, " "))
  end, function(spawned)
    local req = request("conv-long", { user("hi") }, {
      system = system,
      invocation = {
        conversation_id = "conv-long",
        operation_id = "op-long",
        attempt = 0,
        purpose = "agent",
        cwd = "/work",
      },
    })
    local instance = assert(spec.prepare(ctx, req.model, config))
    local result, err = instance.stream(ctx, req, t.recorder())
    t.eq(err, nil)
    t.eq(result.message.content[1].text, "ok")
    t.eq(#spawned, 4)
    t.eq(command_at(spawned, 2), "/fake/river-pilot-instructions cli act set_instructions id=" .. river_pilot.uuid("conv-long\0op-long") .. " instructions=@- --json")
    t.eq(#spawned[2].stdin, limit)
    t.has(spawned[2].stdin, "truncated to fit")
  end)
end)

t.case("busy retry shows a status bar item", function()
  local request_model = { id = "river-messages/claude-opus-5-6" }
  t.eq(
    river_pilot.retry_message({
      attempt = 2,
      reason = "rate limited, retrying in 4s: capacity",
      provider = "River",
      model = "claude-opus-5-6",
      busy_scope = "model",
    }, { model = request_model }),
    "claude opus 5.6 is busy on River, retrying..."
  )
  t.eq(
    river_pilot.retry_message({
      reason = "connection refused",
      provider = "River",
      model = "claude-opus-5-6",
      unreachable_since = "2027-01-02T00:00:00Z",
    }, { model = request_model }),
    "claude opus 5.6 is unreachable on River, retrying..."
  )

  local records = river_pilot.memory_records()
  local spec = river_pilot.provider(nil, records)
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-status" }
  local thread = river_pilot.uuid("conv-status\0op-status")
  local polls = 0
  local shown, cleared = {}, {}
  local original_set, original_clear, original_sleep = makima.ui.bar.set, makima.ui.bar.clear, river_pilot.sleep
  makima.ui.bar.set = function(id, item)
    shown[#shown + 1] = { id = id, item = item }
    return true
  end
  makima.ui.bar.clear = function(id)
    cleared[#cleared + 1] = id
    return true
  end
  river_pilot.sleep = function() end
  local ok, err = pcall(function()
    with_spawn(function(argv)
      if argv[3] == "workflow" or argv[3] == "act" then
        return { stdout = { "{}" } }
      elseif argv[3] == "thread" and argv[4] == "send" then
        return { stdout = { '{"threadId":"t","requestId":"req-status"}' } }
      elseif argv[3] == "call" then
        local call = makima.json.decode(argv[4])
        if call.request == "snapshot" then
          return {
            stdout = {
              makima.json.encode({
                threads = {
                  {
                    id = thread,
                    status = "running",
                    model = "river-messages/claude-opus-5-6",
                    retry = {
                      attempt = 2,
                      maxAttempts = 0,
                      retryAt = "2027-01-02T00:00:00Z",
                      reason = "rate limited, retrying in 4s: capacity",
                      provider = "River",
                      model = "claude-opus-5-6",
                      busyScope = "model",
                    },
                  },
                },
              }),
            },
          }
        end
        polls = polls + 1
        if polls == 1 then
          return { stdout = { '{"state":"active","thread":{"status":"running","queuePaused":false}}' } }
        end
        return { stdout = { '{"state":"completed","outcome":"replied","reply":"done","thread":{"status":"idle","queuePaused":false}}' } }
      end
      error("unexpected argv: " .. table.concat(argv, " "))
    end, function()
      local req = request("conv-status", { user("hi") }, {
        session_id = "session-1",
        invocation = {
          conversation_id = "conv-status",
          operation_id = "op-status",
          attempt = 0,
          purpose = "agent",
          cwd = "/work",
        },
      })
      local instance = assert(spec.prepare(ctx, req.model, config))
      local result, stream_err = instance.stream(ctx, req, t.recorder())
      t.eq(stream_err, nil)
      t.eq(result.message.content[1].text, "done")
    end)
    t.eq(#shown, 1)
    t.eq(shown[1].id, "river-pilot-retry:conv-status")
    t.eq(shown[1].item.scope.session, "session-1")
    local text = ""
    for _, span in ipairs(shown[1].item.content) do
      text = text .. (span.text or span[1] or "")
    end
    t.has(text, "claude opus 5.6 is busy on River, retrying...")
    t.has(text, "(#2)")
    t.eq(#cleared > 0, true)
    t.eq(cleared[#cleared], "river-pilot-retry:conv-status")
  end)
  makima.ui.bar.set, makima.ui.bar.clear, river_pilot.sleep = original_set, original_clear, original_sleep
  if not ok then
    error(err, 0)
  end
end)

t.case("retryable River Pilot failures are classified", function()
  local busy = river_pilot.retryable_error("model busy", MODEL_BUSY)
  t.eq(busy.status, 429)
  t.eq(busy.retry, RETRY.rate_limit)
  t.eq(busy.retry_after, 1050)

  local failure = river_pilot.failure({
    code = 1,
    json = { outcome = "failed", reply = MODEL_BUSY },
    stdout = "",
    stderr = "",
  })
  t.eq(failure.status, 429)
  t.eq(failure.retry, RETRY.rate_limit)
  t.eq(failure.retry_after, 1050)

  local refused = river_pilot.retryable_error(
    "rate limited",
    'HTTP 429 Too Many Requests: {"error":{"code":"rate_limit","retryable":false}}'
  )
  t.eq(refused, nil)

  local unavailable = river_pilot.retryable_error("down", "HTTP 503 Service Unavailable: {}")
  t.eq(unavailable.status, 503)
  t.eq(unavailable.retry, RETRY.transient)

  local timeout = river_pilot.retryable_error("request timed out", "request timed out")
  t.eq(timeout.retry, RETRY.timeout)

  local connect = river_pilot.retryable_error("connection refused", "could not connect: connection refused")
  t.eq(connect.retry, RETRY.connect)

  local explicit = river_pilot.retryable_error(
    "try later",
    'HTTP 500 Internal Server Error: {"error":{"message":"try later","retryable":true}}'
  )
  t.eq(explicit.status, 500)
  t.eq(explicit.retry, RETRY.transient)

  local invalid = river_pilot.retryable_error(
    "bad request",
    'HTTP 400 Bad Request: {"error":{"code":"invalid_request","message":"bad"}}'
  )
  t.eq(invalid, nil)
end)

t.case("retryable failed request retries with a new key", function()
  local records = river_pilot.memory_records()
  local spec = river_pilot.provider(nil, records)
  local ctx = t.provider_ctx({})
  local config = { command = "/fake/river-pilot-retryable" }
  local sends = 0
  local shown, cleared = {}, {}
  local original_set, original_clear = makima.ui.bar.set, makima.ui.bar.clear
  makima.ui.bar.set = function(id, item)
    shown[#shown + 1] = { id = id, item = item }
    return true
  end
  makima.ui.bar.clear = function(id)
    cleared[#cleared + 1] = id
    return true
  end
  local ok, err = pcall(function()
  with_spawn(function(argv)
    if argv[3] == "workflow" or argv[3] == "act" then
      return { stdout = { "{}" } }
    elseif argv[3] == "thread" and argv[4] == "send" then
      sends = sends + 1
      return { stdout = { makima.json.encode({ threadId = argv[5], requestId = "req-" .. sends }) } }
    elseif argv[3] == "call" then
      if sends == 1 then
        return {
          stdout = {
            makima.json.encode({
              state = "completed",
              outcome = "failed",
              reply = MODEL_BUSY,
              thread = { status = "failed", queuePaused = false },
            }),
          },
        }
      end
      return {
        stdout = {
          '{"state":"completed","outcome":"replied","reply":"after wait","thread":{"status":"idle","queuePaused":false}}',
        },
      }
    end
    error("unexpected argv: " .. table.concat(argv, " "))
  end, function(spawned)
    local thread = river_pilot.uuid("conv-retryable\0op-retryable")
    local req = request("conv-retryable", { user("hi") }, {
      invocation = {
        conversation_id = "conv-retryable",
        operation_id = "op-retryable",
        attempt = 0,
        purpose = "agent",
        cwd = "/work",
      },
    })
    local instance = assert(spec.prepare(ctx, req.model, config))
    local result, err = instance.stream(ctx, req, t.recorder())
    t.eq(result, nil)
    t.eq(err.status, 429)
    t.eq(err.retry, RETRY.rate_limit)
    t.eq(err.retry_after, 1050)
    local rec = records.load("conv-retryable")
    t.same(rec.retry, { operation_id = "op-retryable", key_attempt = 1 })
    t.eq(rec.seen, 0)
    t.eq(#shown, 1)
    t.eq(shown[1].id, "river-pilot-retry:conv-retryable")
    local shown_text = ""
    for _, span in ipairs(shown[1].item.content) do
      shown_text = shown_text .. (span.text or span[1] or "")
    end
    t.has(shown_text, "is busy on River, retrying...")
    t.has(shown_text, "(#1)")
    t.eq(#cleared, 1)

    local retry_req = request("conv-retryable", { user("hi") }, {
      invocation = {
        conversation_id = "conv-retryable",
        operation_id = "op-retryable",
        attempt = 1,
        purpose = "agent",
        cwd = "/work",
      },
    })
    local result2, err2 = instance.stream(ctx, retry_req, t.recorder())
    t.eq(err2, nil)
    t.eq(result2.message.content[1].text, "after wait")
    t.eq(#spawned, 6)
    t.eq(command_at(spawned, 3), table.concat({
      "/fake/river-pilot-retryable",
      "cli",
      "thread",
      "send",
      thread,
      "-",
      "--json",
      "--key",
      river_pilot.operation_key("op-retryable"),
    }, " "))
    t.eq(command_at(spawned, 5), table.concat({
      "/fake/river-pilot-retryable",
      "cli",
      "thread",
      "send",
      thread,
      "-",
      "--json",
      "--key",
      river_pilot.operation_key("op-retryable", 1),
    }, " "))
    t.eq(river_pilot.operation_key("op-retryable", 1) ~= river_pilot.operation_key("op-retryable"), true)
    t.eq(records.load("conv-retryable").retry, nil)
    t.eq(#cleared, 2)
    t.eq(cleared[2], "river-pilot-retry:conv-retryable")
  end)
  end)
  makima.ui.bar.set, makima.ui.bar.clear = original_set, original_clear
  if not ok then
    error(err, 0)
  end
end)

t.report()
