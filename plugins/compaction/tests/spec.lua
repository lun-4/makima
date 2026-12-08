local th = require("makima.test_helpers")
local prompts = require("compaction.prompts")

local case = th.case
local eq = th.eq
local same = th.same

local CTX = { name = "compaction ctx" }
local MODEL = { spec = "test/model", thinking = "high", fast = true }
local INSTRUCTIONS = "keep the decisions"
local SUMMARY = "the summary"
local OVERFLOW = "prompt is too long"
local PROVIDER_ERROR = "provider unavailable"
local SPAWN_ERROR = "spawn failed"
local FORK_ERROR = "fork failed"
local INCOMPLETE = "a reply without the sections"
local INCOMPLETE_HANDOFF = "the handoff note is missing required sections"
local NO_STRATEGY = "no compaction strategy is available"
local CHECKPOINT_QUESTION = "What did we do so far?"
local HANDOFF = table.concat(prompts.required_headings, "\n- x\n")

local strategies = {}
makima.compaction = {
  register = function(name, run)
    strategies[name] = run
  end,
  get = function(name)
    return strategies[name]
  end,
}
load_plugin()

local function text(role, value)
  return { role = role, content = { { type = "text", text = value } } }
end

local function completed(value)
  return { status = "completed", text = value }
end

local function failed(kind, message)
  return { status = "failed", error = { kind = kind, message = message } }
end

local function checkpoint(value)
  return { text("user", CHECKPOINT_QUESTION), text("assistant", value) }
end

--- An agent whose children answer each wait with the next of {replies}: a
--- turn result, or a function of the child that returns one.
local function world(history, replies)
  local log = { spawns = {}, sends = {}, lifetimes = {} }
  local function child(kind)
    local agent = { kind = kind }
    table.insert(log.lifetimes, "open:" .. kind)
    function agent:close(ctx)
      eq(ctx, CTX)
      table.insert(log.lifetimes, "close:" .. kind)
      return true
    end
    function agent:send(ctx, message, opts)
      eq(ctx, CTX)
      eq(opts.when, "idle")
      table.insert(log.sends, { kind = kind, message = message })
      return {
        wait = function(_, wait_ctx)
          eq(wait_ctx, CTX)
          local reply = assert(table.remove(replies, 1), "unexpected wait")
          if type(reply) == "function" then
            return reply(agent)
          end
          return reply
        end,
      }
    end
    function agent:set_pre_tool_call_hook(_, hook)
      agent.hook = hook
      return true
    end
    return agent
  end
  makima.agent.spawn = function(ctx, opts)
    eq(ctx, CTX)
    local recorded = table.clone(opts)
    recorded.messages = table.clone(opts.messages)
    table.insert(log.spawns, recorded)
    return child("summary")
  end
  local agent = {}
  function agent:config()
    return { model = MODEL }
  end
  function agent:history()
    return table.clone(history)
  end
  function agent:fork(_, opts)
    log.fork_opts = opts
    return child("fork")
  end
  function agent:replace_history(_, messages)
    assert(log.replaced == nil, "replaced twice")
    log.replaced = messages
    return true
  end
  return agent, log
end

local function run(name, agent, opts)
  return pcall(strategies[name], agent, CTX, opts or {})
end

local function texts(messages)
  local out = {}
  for _, message in ipairs(messages) do
    local parts = {}
    for _, block in ipairs(message.content) do
      table.insert(parts, block.type .. ":" .. tostring(block.text or block.content or block.id))
    end
    table.insert(out, message.role .. "[" .. table.concat(parts, ",") .. "]")
  end
  return table.concat(out, " ")
end

local function tool_round(id)
  return {
    {
      role = "assistant",
      content = {
        { type = "thinking", thinking = "hmm", signature = "sig" },
        { type = "tool_use", id = id, name = "read", input = {} },
      },
    },
    { role = "user", content = { { type = "tool_result", tool_use_id = id, content = "result " .. id } } },
  }
end

case("summary_sends_stripped_history_without_tools", function()
  local history = {
    { role = "user", content = { { type = "text", text = "look" }, { type = "image", source = { data = "x" } } } },
    { role = "user", content = { { type = "tool_result", tool_use_id = "orphan", content = "lost" } } },
  }
  for _, id in ipairs({ "t1", "t2", "t3", "t4" }) do
    for _, message in ipairs(tool_round(id)) do
      table.insert(history, message)
    end
  end
  local agent, log = world(history, { completed(SUMMARY) })
  assert(run("summary", agent, { instructions = INSTRUCTIONS }))
  eq(#log.spawns, 1)
  local spawned = log.spawns[1]
  same(spawned.system, { replace = prompts.summary_system })
  same(spawned.tools, {})
  eq(spawned.mcp, false)
  eq(spawned.temporary, true)
  same(spawned.model, { spec = MODEL.spec, thinking = "off", fast = false })
  eq(
    texts(spawned.messages),
    "user[text:look,text:[image]] "
      .. "assistant[tool_use:t1] user[tool_result:[tool result]] "
      .. "assistant[tool_use:t2] user[tool_result:result t2] "
      .. "assistant[tool_use:t3] user[tool_result:result t3] "
      .. "assistant[tool_use:t4] user[tool_result:result t4]"
  )
  eq(history[1].content[2].type, "image", "the agent's history is not changed")
  eq(#log.sends, 1)
  eq(log.sends[1].message, prompts.summary_user(INSTRUCTIONS))
  th.has(log.sends[1].message, "Additional instructions:\n" .. INSTRUCTIONS)
  same(log.replaced, checkpoint(SUMMARY))
end)

case("summary_drops_oldest_round_on_overflow", function()
  local history = { text("user", "u1"), text("assistant", "a1"), text("user", "u2"), text("assistant", "a2") }
  local agent, log = world(history, { failed("context_overflow", OVERFLOW), completed(SUMMARY) })
  assert(run("summary", agent))
  eq(#log.spawns, 2)
  eq(texts(log.spawns[1].messages), "user[text:u1] assistant[text:a1] user[text:u2] assistant[text:a2]")
  eq(texts(log.spawns[2].messages), "user[text:u2] assistant[text:a2]")
  same(log.replaced, checkpoint(SUMMARY))
  same(
    log.lifetimes,
    { "open:summary", "close:summary", "open:summary", "close:summary" },
    "each helper is closed before the next attempt"
  )
end)

case("summary_gives_up_after_three", function()
  local overflow = failed("context_overflow", OVERFLOW)
  local agent, log = world({ text("user", "u1") }, { overflow, overflow, overflow })
  local ok, err = run("summary", agent)
  eq(ok, false)
  eq(err, OVERFLOW)
  eq(#log.spawns, 3)
  eq(log.replaced, nil)
end)

case("setup_error_raises_failed_with_message", function()
  local agent, log = world({ text("user", "u1") }, {})
  makima.agent.spawn = function()
    return nil, SPAWN_ERROR
  end
  local ok, err = run("summary", agent)
  eq(ok, false)
  eq(err, SPAWN_ERROR)
  function agent:fork()
    return nil, FORK_ERROR
  end
  ok, err = run("instruct", agent)
  eq(ok, false)
  eq(err, FORK_ERROR)
  ok, err = run("auto", agent)
  eq(ok, false)
  eq(err, SPAWN_ERROR, "auto reports the summary failure after instruct failed")
  eq(log.replaced, nil)
end)

case("instruct_rejects_tool_calls_then_aborts", function()
  local answers = {}
  local agent, log = world({ text("user", "u1") }, {
    function(fork)
      for _ = 1, 3 do
        table.insert(answers, fork.hook({ tool = "read", tool_id = "t", input = {}, origin = "model" }, CTX))
      end
      return failed("aborted", answers[3].abort)
    end,
  })
  local ok, err = run("instruct", agent, { instructions = INSTRUCTIONS })
  eq(ok, false)
  eq(err, prompts.tool_abort)
  same(log.fork_opts, { temporary = true })
  same(answers, {
    { reject = prompts.tool_rejection },
    { reject = prompts.tool_rejection },
    { abort = prompts.tool_abort },
  })
  eq(#log.sends, 1)
  eq(log.sends[1].message, prompts.instruct(INSTRUCTIONS))
  eq(log.replaced, nil)
end)

case("instruct_nudges_at_most_twice", function()
  local agent, log = world({ text("user", "u1") }, { completed(INCOMPLETE), completed(INCOMPLETE), completed(HANDOFF) })
  assert(run("instruct", agent))
  eq(#log.sends, 3)
  eq(log.sends[2].message, prompts.nudge)
  eq(log.sends[3].message, prompts.nudge)
  same(log.replaced, checkpoint(HANDOFF))

  agent, log = world({ text("user", "u1") }, { completed(INCOMPLETE), completed(INCOMPLETE), completed(INCOMPLETE) })
  local ok, err = run("instruct", agent)
  eq(ok, false)
  eq(err, INCOMPLETE_HANDOFF)
  eq(#log.sends, 3)
  eq(log.replaced, nil)
end)

case("auto_falls_back_to_summary", function()
  local agent, log = world({ text("user", "u1") }, { failed("provider", PROVIDER_ERROR), completed(SUMMARY) })
  assert(run("auto", agent))
  eq(log.sends[1].kind, "fork")
  eq(log.sends[2].kind, "summary")
  same(log.replaced, checkpoint(SUMMARY))
  same(
    log.lifetimes,
    { "open:fork", "close:fork", "open:summary", "close:summary" },
    "the failed fork is closed before summary starts"
  )

  agent, log = world({ text("user", "u1") }, {
    function()
      error({ kind = "cancelled" }, 0)
    end,
  })
  local ok, err = run("auto", agent)
  eq(ok, false)
  same(err, { kind = "cancelled" }, "cancelling the compaction never starts summary")
  eq(#log.spawns, 0)
end)

case("auto_falls_back_when_child_cancelled_independently", function()
  local agent, log = world(
    { text("user", "u1") },
    { { status = "cancelled", error = { kind = "cancelled" } }, completed(SUMMARY) }
  )
  assert(run("auto", agent))
  eq(#log.spawns, 1)
  same(log.replaced, checkpoint(SUMMARY))
end)

case("auto_reports_no_strategy_when_strategies_are_missing", function()
  local auto = strategies.auto
  assert(auto ~= nil)
  local agent, log = world({ text("user", "u1") }, { completed(SUMMARY) })
  local registered = strategies
  strategies = {}
  local ok, err = pcall(auto, agent, CTX, {})
  strategies = registered
  eq(ok, false)
  eq(err, NO_STRATEGY)
  eq(#log.spawns, 0)
  eq(log.replaced, nil)
end)

th.report()
