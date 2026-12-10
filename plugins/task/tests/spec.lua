local failures = {}

local function case(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    table.insert(failures, name .. ": " .. tostring(err))
  end
end

local function eq(actual, expected, msg)
  if actual ~= expected then
    error((msg or "") .. "\nexpected: " .. tostring(expected) .. "\n  actual: " .. tostring(actual))
  end
end

case("task_policy_uses_durable_ids_and_current_authority", function()
  local originals = {
    command = makima.api.register_command,
    tool = makima.api.register_tool,
    spawn = makima.agent.spawn,
    get = makima.agent.get,
    register = makima.state.register,
    model = makima.agent.resolve_model,
    prompt = makima.agent.system_prompt,
    tools = makima.agent.tools,
  }
  local tools, command, stored
  tools = {}
  local caller_id = "owner-durable"
  local root_id = "root-durable"
  local context = {
    agent = function()
      return {
        id = function()
          return caller_id
        end,
      }
    end,
    mode = function()
      return "build"
    end,
    tool_output_lines = function()
      return {}
    end,
  }
  local agent_id = "agent-retire-durable"
  local access_error = "retire target denied"
  local commit_error = "state_value_too_large"
  local accessible, reject_commit = true, false
  local retired, closed, admitted = 0, 0, 0
  local ticket = {
    id = function()
      return "retire-turn"
    end,
    wait = function()
      return { status = "completed", text = "retained" }
    end,
  }
  local agent = {
    id = function()
      return agent_id
    end,
    send = function()
      assert(stored[agent_id], "policy must precede admission")
      admitted = admitted + 1
      return ticket
    end,
    retire = function(_, ctx)
      eq(ctx, context)
      retired = retired + 1
      return true
    end,
    close = function()
      closed = closed + 1
      return true
    end,
    turn = function()
      return ticket
    end,
  }
  makima.state.register = function(name, spec)
    eq(name, "policy")
    eq(spec.scope, "session")
    eq(spec.version, 1)
    return {
      get = function()
        return stored, 0
      end,
      update = function(_, ctx, fn)
        eq(ctx, context)
        local next_value = fn(stored and makima.json.decode(makima.json.encode(stored)))
        if reject_commit then
          return nil, commit_error
        end
        stored = next_value
        return stored, 1
      end,
    }
  end
  makima.api.register_command = function(spec)
    command = spec
  end
  makima.api.register_tool = function(spec)
    tools[spec.name] = spec
  end
  makima.agent.spawn = function()
    return agent
  end
  makima.agent.get = function(ctx, id)
    eq(ctx, context)
    eq(id, agent_id)
    if not accessible then
      return nil, access_error
    end
    return agent
  end
  makima.agent.resolve_model = function()
    return { provider = "retire", id = "model" }
  end
  makima.agent.system_prompt = function()
    return "retire prompt"
  end
  makima.agent.tools = function()
    return {}
  end
  local ok, err = pcall(function()
    load_plugin()
    reject_commit = true
    local rejected = tools.task_spawn.handler({ description = "retirement", prompt = "" }, context)
    eq(rejected.is_error, true)
    eq(rejected.llm_output, commit_error)
    eq(closed, 1)
    eq(retired, 1)
    eq(admitted, 0)
    eq(stored, nil)
    reject_commit = false
    stored = { [caller_id] = { description = "Parent task", writes = false, ancestry = { root_id } } }
    local spawned = tools.task_spawn.handler({ description = "retirement", prompt = "" }, context)
    assert(not spawned.is_error, spawned.llm_output)
    eq(makima.json.decode(spawned.llm_output).task_id, agent_id)
    eq(stored[agent_id].owner, nil)
    eq(stored[agent_id].writes, false)
    eq(table.concat(stored[agent_id].ancestry, ","), root_id .. "," .. caller_id)
    eq(table.concat(stored[caller_id].ancestry, ","), root_id)
    accessible = false
    local denied = tools.task_stop.handler({ task_id = agent_id }, context)
    eq(denied.is_error, true)
    eq(denied.llm_output, access_error)
    eq(closed, 1)
    accessible = true
    local legacy = tools.task_despawn.handler({ task_id = "old-transcript-key" }, context)
    eq(legacy.llm_output, "unknown task_id")
    local despawned = tools.task_despawn.handler({ task_id = agent_id }, context)
    assert(not despawned.is_error, despawned.llm_output)
    eq(closed, 2)
    eq(retired, 1)
    command.handler({ values = { task_or_agent_id = agent_id } }, context)
    eq(retired, 2)
    eq(stored[agent_id], nil)
    eq(pcall(command.handler, { values = { task_or_agent_id = agent_id } }, nil), false)
    eq(tools.task_wait.header({ task_id = agent_id }), agent_id:sub(-8))
  end)
  makima.api.register_command = originals.command
  makima.api.register_tool = originals.tool
  makima.agent.spawn = originals.spawn
  makima.agent.get = originals.get
  makima.state.register = originals.register
  makima.agent.resolve_model = originals.model
  makima.agent.system_prompt = originals.prompt
  makima.agent.tools = originals.tools
  assert(ok, tostring(err))
end)

if #failures > 0 then
  error(#failures .. " case(s) failed:\n\n" .. table.concat(failures, "\n\n"))
end
