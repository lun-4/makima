local CALLER_ID = "caller-durable"
local AGENT_ID = "agent-linked-durable"
local BACKGROUND_CALL_ID = "toolu_background"
local DESCRIPTION = "Review the diff"
local TURN_ID = "turn-1"
local REPORT = "All good"

local originals = {
  command = makima.api.register_command,
  tool = makima.api.register_tool,
  spawn = makima.agent.spawn,
  get = makima.agent.get,
  register = makima.state.register,
  model = makima.agent.resolve_model,
  prompt = makima.agent.system_prompt,
  tools = makima.agent.tools,
  on_cancel = makima.async.on_cancel,
}

local function eq(actual, expected, label)
  assert(actual == expected, label .. ": expected " .. tostring(expected) .. ", got " .. tostring(actual))
end

local tools, stored = {}, nil
local ticket = {
  id = function()
    return TURN_ID
  end,
  wait = function()
    return { status = "completed", text = REPORT, turn_id = TURN_ID, background_calls = { { id = BACKGROUND_CALL_ID } } }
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
  live_buf = function() end,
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
  makima.async.on_cancel = function() end
  load_plugin()

  assert_link("task_spawn", { description = DESCRIPTION, prompt = "check it" }, AGENT_ID)
  eq(tools.task_wait.header({ task_id = AGENT_ID }), DESCRIPTION, "task_wait start header")
  local waited = assert_link("task_wait", { task_id = AGENT_ID, turn_id = TURN_ID }, AGENT_ID)
  eq(waited.header:get_lines()[1][1][1], DESCRIPTION, "task_wait header")
  local running = makima.json.decode(waited.llm_output).result.background_calls
  eq(running[1].id, BACKGROUND_CALL_ID, "task_wait running calls")
  assert_link("task_send", { task_id = AGENT_ID, message = "more" }, AGENT_ID)
  assert_link("task_stop", { task_id = AGENT_ID }, AGENT_ID)
  assert_link("task_despawn", { task_id = AGENT_ID }, AGENT_ID)
  assert_link("task_stop", { task_id = BACKGROUND_CALL_ID }, nil)
  eq(stopped_background, BACKGROUND_CALL_ID, "background stop")
  assert_link("task_wait", { task_id = BACKGROUND_CALL_ID }, nil)
end)

makima.api.register_command = originals.command
makima.api.register_tool = originals.tool
makima.agent.spawn = originals.spawn
makima.agent.get = originals.get
makima.state.register = originals.register
makima.agent.resolve_model = originals.model
makima.agent.system_prompt = originals.prompt
makima.agent.tools = originals.tools
makima.async.on_cancel = originals.on_cancel
assert(ok, tostring(err))
