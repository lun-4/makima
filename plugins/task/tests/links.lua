local CALLER_ID = "caller-durable"
local AGENT_ID = "agent-linked-durable"
local BACKGROUND_CALL_ID = "toolu_background"
local DESCRIPTION = "Review the diff"
local TURN_ID = "turn-1"
local REPORT = "All good"
local WAITING_TEXT = "Waiting for the subagent…"
local OTHER_AGENT_ID = "agent-unwatched"
local ERROR_STYLE = "error"
local HEREDOC_COMMAND = "cat > notes.txt <<EOF\nfirst\nEOF"
local function tool_event(event, agent_id, data)
  data.agent_id = agent_id
  -- The host names the parent of the agent in each of its events.
  data.parent_id = CALLER_ID
  return { event = event, data = data }
end
local FEED_EVENTS = {
  tool_event("ToolStart", AGENT_ID, { tool_id = "t1", tool = "read", summary = "a.rs" }),
  tool_event("ToolStart", AGENT_ID, { tool_id = "t2", tool = "bash", summary = HEREDOC_COMMAND }),
  tool_event("ToolStart", AGENT_ID, { tool_id = "n1", tool = "glob", summary = "*", parent_tool_id = "t2" }),
  tool_event("ToolDone", AGENT_ID, { tool_id = "t2", tool = "bash", is_error = true }),
  tool_event("ToolStart", OTHER_AGENT_ID, { tool_id = "o1", tool = "bash", summary = "ls" }),
  tool_event("ToolStart", AGENT_ID, { tool_id = "t3", tool = "grep", summary = "" }),
}
local WAIT_RAISES = "raise"
local WAIT_CANCELLED = "cancel"
local WAIT_OVERLAPS = "overlap"
local WAIT_RAISED_ERR = "bad argument #2: timeout"
local CANCEL_REASON = "user interrupt"
local CANCELLED_LINE = { "Wait failed: " .. CANCEL_REASON, "error" }
local LATE_EVENT = tool_event("ToolStart", AGENT_ID, { tool_id = "t4", tool = "read" })
local EXPECTED_FEED = {
  { WAITING_TEXT, "dim" },
  { "· cat > notes.txt <<EOF", ERROR_STYLE },
  { "· grep" },
}
local EXPECTED_OUTER_FEED = {
  { WAITING_TEXT, "dim" },
  { "· grep" },
  { "· read" },
}

local originals = {
  command = makima.api.register_command,
  tool = makima.api.register_tool,
  spawn = makima.agent.spawn,
  get = makima.agent.get,
  register = makima.state.register,
  model = makima.agent.resolve_model,
  create_autocmd = makima.api.create_autocmd,
  set_autocmd_paused = makima.api.set_autocmd_paused,
  prompt = makima.agent.system_prompt,
  tools = makima.agent.tools,
  on_cancel = makima.async.on_cancel,
}

local function eq(actual, expected, label)
  assert(actual == expected, label .. ": expected " .. tostring(expected) .. ", got " .. tostring(actual))
end

local tools, stored = {}, nil
local linked, live, feed, feed_lines, wait_mode, cancel_hook, cancelled_lines, feed_paused, outer_lines
local assert_lines, nested_wait
local ticket = {
  id = function()
    return TURN_ID
  end,
  wait = function()
    eq(linked, AGENT_ID, "link set before the wait ends")
    eq(feed_paused, false, "listener runs while waiting")
    if wait_mode == WAIT_OVERLAPS then
      nested_wait()
      return {
        status = "completed",
        text = REPORT,
        turn_id = TURN_ID,
        background_calls = { { id = BACKGROUND_CALL_ID } },
      }
    end
    for _, ev in ipairs(FEED_EVENTS) do
      feed(ev)
    end
    feed_lines = live:get_lines()
    if wait_mode == WAIT_RAISES then
      error(WAIT_RAISED_ERR, 0)
    elseif wait_mode == WAIT_CANCELLED then
      cancel_hook(CANCEL_REASON)
      feed(LATE_EVENT)
      cancelled_lines = live:get_lines()
    end
    return {
      status = "completed",
      text = REPORT,
      turn_id = TURN_ID,
      background_calls = { { id = BACKGROUND_CALL_ID } },
    }
  end,
}
local agent = {
  id = function()
    return AGENT_ID
  end,
  send = function()
    return ticket
  end,
  turn = function()
    return ticket
  end,
  latest_turn = function()
    return ticket
  end,
  close = function()
    return true
  end,
}
local stopped_background
local context = {
  agent = function()
    return {
      id = function()
        return CALLER_ID
      end,
    }
  end,
  mode = function()
    return "build"
  end,
  tool_output_lines = function()
    return {}
  end,
  live_buf = function(_, buf)
    live = buf
  end,
  agent_link = function(_, id)
    linked = id
  end,
  stop_background = function(_, id)
    stopped_background = id
    return true
  end,
}

-- A restore sees only what the call persisted: its output, error flag and state.
local function restore(name, input, reply)
  local restore_ctx = setmetatable({
    state = function()
      return reply.state
    end,
  }, { __index = context })
  return tools[name].restore(input, reply.llm_output, reply.is_error == true, restore_ctx)
end

function assert_lines(lines, label, expected_feed)
  expected_feed = expected_feed or EXPECTED_FEED
  eq(#lines, #expected_feed, label .. " line count")
  for i, expected in ipairs(expected_feed) do
    local span = lines[i][1]
    eq(span[1], expected[1], label .. " line " .. i)
    eq(span[2], expected[2], label .. " style " .. i)
  end
end

-- A second wait on the same subagent starts and ends inside the first one.
function nested_wait()
  wait_mode = nil
  local outer = live
  tools.task_wait.handler({ task_id = AGENT_ID, turn_id = TURN_ID }, context)
  assert_lines(feed_lines, "inner feed")
  eq(feed_paused, false, "listener stays resumed while another wait watches")
  feed(LATE_EVENT)
  outer_lines = outer:get_lines()
end

local function assert_feed()
  assert_lines(feed_lines, "feed")
  eq(feed_paused, true, "listener paused once the wait ends")
  feed(LATE_EVENT)
  assert_lines(live:get_lines(), "feed after reply")
end

local function assert_link(name, input, expected)
  local reply = tools[name].handler(input, context)
  eq(reply.agent, expected, name .. " live")
  eq(restore(name, input, reply).agent, expected, name .. " restore")
  return reply
end

local ok, err = pcall(function()
  makima.state.register = function()
    return {
      get = function()
        return stored, 0
      end,
      update = function(_, _, fn)
        stored = fn(stored and makima.json.decode(makima.json.encode(stored)))
        return stored, 1
      end,
    }
  end
  makima.api.register_command = function() end
  makima.api.register_tool = function(spec)
    tools[spec.name] = spec
  end
  makima.agent.spawn = function()
    return agent
  end
  makima.agent.get = function()
    return agent
  end
  makima.agent.resolve_model = function()
    return { spec = "links/model" }
  end
  makima.agent.system_prompt = function()
    return "links prompt"
  end
  makima.agent.tools = function()
    return {}
  end
  makima.async.on_cancel = function(hook)
    cancel_hook = hook
  end
  makima.api.create_autocmd = function(_, opts)
    feed, feed_paused = opts.callback, opts.paused
    return 1
  end
  makima.api.set_autocmd_paused = function(_, paused)
    feed_paused = paused
  end
  load_plugin()
  eq(feed_paused, true, "listener paused at load")

  assert_link("task_spawn", { description = DESCRIPTION, prompt = "check it" }, AGENT_ID)
  eq(tools.task_wait.header({ task_id = AGENT_ID }), DESCRIPTION, "task_wait start header")
  local waited = assert_link("task_wait", { task_id = AGENT_ID, turn_id = TURN_ID }, AGENT_ID)
  eq(waited.header:get_lines()[1][1][1], DESCRIPTION, "task_wait header")
  local running = makima.json.decode(waited.llm_output).result.background_calls
  eq(running[1].id, BACKGROUND_CALL_ID, "task_wait running calls")
  assert_feed()
  assert_link("task_send", { task_id = AGENT_ID, message = "more" }, AGENT_ID)
  assert_link("task_stop", { task_id = AGENT_ID }, AGENT_ID)
  assert_link("task_despawn", { task_id = AGENT_ID }, AGENT_ID)
  assert_link("task_stop", { task_id = BACKGROUND_CALL_ID }, nil)
  eq(stopped_background, BACKGROUND_CALL_ID, "background stop")
  assert_link("task_wait", { task_id = BACKGROUND_CALL_ID }, nil)

  wait_mode = WAIT_RAISES
  local wait_ok, wait_err = pcall(tools.task_wait.handler, { task_id = AGENT_ID, turn_id = TURN_ID }, context)
  eq(wait_ok, false, "raising wait propagates")
  eq(wait_err, WAIT_RAISED_ERR, "raising wait error")
  assert_feed()

  wait_mode = WAIT_CANCELLED
  tools.task_wait.handler({ task_id = AGENT_ID, turn_id = TURN_ID }, context)
  eq(#cancelled_lines, 1, "cancelled feed line count")
  eq(cancelled_lines[1][1][1], CANCELLED_LINE[1], "cancelled feed line")
  eq(cancelled_lines[1][1][2], CANCELLED_LINE[2], "cancelled feed style")
  eq(feed_paused, true, "listener paused after a cancelled wait")

  wait_mode = WAIT_OVERLAPS
  tools.task_wait.handler({ task_id = AGENT_ID, turn_id = TURN_ID }, context)
  assert_lines(outer_lines, "outer feed after the inner wait ends", EXPECTED_OUTER_FEED)
  eq(feed_paused, true, "listener paused once the last wait ends")
end)

makima.api.register_command = originals.command
makima.api.register_tool = originals.tool
makima.agent.spawn = originals.spawn
makima.agent.get = originals.get
makima.state.register = originals.register
makima.agent.resolve_model = originals.model
makima.api.create_autocmd = originals.create_autocmd
makima.api.set_autocmd_paused = originals.set_autocmd_paused
makima.agent.system_prompt = originals.prompt
makima.agent.tools = originals.tools
makima.async.on_cancel = originals.on_cancel
assert(ok, tostring(err))
