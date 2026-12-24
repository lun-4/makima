local th = require("makima.test_helpers")
local prompts = require("compaction.prompts")

local case = th.case
local eq = th.eq
local same = th.same

local CTX = { name = "compaction ctx" }
local MODEL = { provider = "test", id = "model", thinking = "high", fast = true, context_window = 1000 }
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
-- The PR #369 session: a 45,056-token window whose fork request measured
-- 40,423 tokens. A typical round crossing the raised threshold grows the
-- context by about 6k and leaves about 10k free; a round over 8k leaves less
-- than the 8192 the handoff needs.
local SMALL_WINDOW = 45056
local FULL_REQUEST = 40423
local TYPICAL_REQUEST = 35056
local BIG_ROUND_REQUEST = 37500
local TOOL_ABORTED = "tool call aborted"
local TOOL_RESULT_BUDGET = 64 * 1024
local COLLAPSED = "[tool result]"
local RESULT = "what the tool call returned"
local SHORT_RESULT = "ok"
-- Bytes of a small result that is still longer than the placeholder.
local SMALL = 100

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
  return { status = "completed", text = value, reason = "end_turn" }
end

local function truncated(value)
  return { status = "completed", text = value, reason = "max_tokens" }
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
    -- A copy of every block: a retry edits these in place.
    recorded.messages = makima.json.decode(assert(makima.json.encode(opts.messages)))
    table.insert(log.spawns, recorded)
    return child("summary")
  end
  local agent = {}
  function agent:config()
    return { model = MODEL }
  end
  function agent:history(_, opts)
    log.history_opts = opts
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

local function tool_round(id, result)
  return {
    {
      role = "assistant",
      content = {
        { type = "thinking", thinking = "hmm", signature = "sig" },
        { type = "tool_use", id = id, name = "read", input = {} },
      },
    },
    { role = "user", content = { { type = "tool_result", tool_use_id = id, content = result or "result " .. id } } },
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
  same(spawned.model, { provider = MODEL.provider, id = MODEL.id, thinking = "off", fast = false })
  eq(
    texts(spawned.messages),
    "user[text:look,text:[image]] "
      .. "assistant[tool_use:t1] user[tool_result:result t1] "
      .. "assistant[tool_use:t2] user[tool_result:result t2] "
      .. "assistant[tool_use:t3] user[tool_result:result t3] "
      .. "assistant[tool_use:t4] user[tool_result:result t4]"
  )
  eq(history[1].content[2].type, "image", "the agent's history is not changed")
  -- Hundreds of megabytes of it would not fit in the memory of the VM.
  same(log.history_opts, { image_data = false })
  eq(#log.sends, 1)
  eq(log.sends[1].message, prompts.summary_user(INSTRUCTIONS))
  th.has(log.sends[1].message, "Additional instructions:\n" .. INSTRUCTIONS)
  same(log.replaced, checkpoint(SUMMARY))
end)

--- A history with one tool round per entry of {rounds}, oldest first: the
--- sizes in bytes of the results its parallel calls got.
local function sized_history(rounds)
  local history = { text("user", "u1") }
  for _, sizes in ipairs(rounds) do
    local calls, results = {}, {}
    for i, size in ipairs(sizes) do
      local id = #history .. "." .. i
      table.insert(calls, { type = "tool_use", id = id, name = "read", input = {} })
      table.insert(results, { type = "tool_result", tool_use_id = id, content = string.rep("x", size) })
    end
    table.insert(history, { role = "assistant", content = calls })
    table.insert(history, { role = "user", content = results })
  end
  return history
end

--- Whether each tool result of {messages} is still there, oldest first.
local function kept_results(messages)
  local kept = {}
  for _, message in ipairs(messages) do
    for _, block in ipairs(message.content) do
      if block.type == "tool_result" then
        table.insert(kept, block.content ~= COLLAPSED)
      end
    end
  end
  return kept
end

local BUDGET_CASES = {
  {
    name = "keeps_every_result_that_fits",
    rounds = { { SMALL }, { SMALL, SMALL }, { TOOL_RESULT_BUDGET - 3 * SMALL } },
    kept = { true, true, true, true },
  },
  {
    name = "collapses_the_oldest_past_it",
    rounds = { { SMALL, SMALL }, { TOOL_RESULT_BUDGET - SMALL } },
    kept = { false, true, true },
  },
  {
    name = "is_not_spent_on_an_oversized_result",
    rounds = { { SMALL }, { SMALL, TOOL_RESULT_BUDGET + 1 } },
    kept = { true, true, false },
  },
  {
    name = "spares_a_result_as_short_as_the_placeholder",
    rounds = { { #COLLAPSED }, { TOOL_RESULT_BUDGET } },
    kept = { true, true },
  },
}

for _, c in ipairs(BUDGET_CASES) do
  case("summary_tool_result_budget_" .. c.name, function()
    local agent, log = world(sized_history(c.rounds), { completed(SUMMARY) })
    assert(run("summary", agent))
    same(kept_results(log.spawns[1].messages), c.kept)
  end)
end

case("summary_collapses_tool_results_before_dropping_a_round", function()
  local last_round = "user[text:u2] assistant[text:a2]"
  local function whole(result)
    return "user[text:u1] assistant[tool_use:t1] user[tool_result:" .. result .. "] assistant[text:a1] " .. last_round
  end
  for _, c in ipairs({
    { result = RESULT, sent = { whole(RESULT), whole(COLLAPSED), last_round } },
    -- Collapsing this one frees nothing, so the round goes right away.
    { result = SHORT_RESULT, sent = { whole(SHORT_RESULT), last_round } },
  }) do
    local call, answer = table.unpack(tool_round("t1", c.result))
    local replies = table.create(#c.sent - 1, failed("context_overflow", OVERFLOW))
    table.insert(replies, completed(SUMMARY))
    local agent, log = world(
      { text("user", "u1"), call, answer, text("assistant", "a1"), text("user", "u2"), text("assistant", "a2") },
      replies
    )
    assert(run("summary", agent))
    local sent = {}
    for _, spawned in ipairs(log.spawns) do
      table.insert(sent, texts(spawned.messages))
    end
    same(sent, c.sent)
    same(log.replaced, checkpoint(SUMMARY))
  end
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

local function text_rounds(count)
  local history = {}
  for i = 1, count do
    table.insert(history, text("user", "u" .. i))
    table.insert(history, text("assistant", "a" .. i))
  end
  return history
end

case("summary_gives_up_after_three", function()
  local overflow = failed("context_overflow", OVERFLOW)
  local agent, log = world(text_rounds(4), { overflow, overflow, overflow })
  local ok, err = run("summary", agent)
  eq(ok, false)
  eq(err, OVERFLOW)
  eq(#log.spawns, 3)
  eq(log.replaced, nil)
end)

case("summary_fails_rather_than_drop_the_only_round", function()
  local overflow = failed("context_overflow", OVERFLOW)
  local call, answer = table.unpack(tool_round("t1", RESULT))
  for _, c in ipairs({
    { history = text_rounds(1), spawns = 1 },
    { history = { text("user", "u1"), call, answer, text("assistant", "a1") }, spawns = 2 },
  }) do
    local replies = table.create(c.spawns, overflow)
    table.insert(replies, completed(SUMMARY))
    local agent, log = world(c.history, replies)
    local ok, err = run("summary", agent)
    eq(ok, false)
    eq(err, OVERFLOW)
    eq(#log.spawns, c.spawns)
    eq(log.replaced, nil)
  end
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

case("truncated_handoff_is_not_nudged_and_summarizes", function()
  for _, name in ipairs({ "instruct", "auto" }) do
    local agent, log = world({ text("user", "u1") }, { truncated(INCOMPLETE), completed(SUMMARY) })
    assert(run(name, agent, { context_window = SMALL_WINDOW, request_tokens = TYPICAL_REQUEST }))
    eq(#log.sends, 2, name)
    eq(log.sends[1].kind, "fork")
    eq(log.sends[1].message, prompts.instruct(nil))
    eq(log.sends[2].kind, "summary", "no nudge follows a reply cut at the token limit")
    same(log.replaced, checkpoint(SUMMARY))
    same(log.lifetimes, { "open:fork", "close:fork", "open:summary", "close:summary" })
  end
end)

case("typical_crossing_round_forks_and_hands_off", function()
  local agent, log = world({ text("user", "u1") }, { completed(HANDOFF) })
  assert(run("instruct", agent, { context_window = SMALL_WINDOW, request_tokens = TYPICAL_REQUEST }))
  same(log.fork_opts, { temporary = true })
  eq(#log.spawns, 0)
  same(log.replaced, checkpoint(HANDOFF))
end)

case("round_over_handoff_room_summarizes_without_a_fork", function()
  local agent, log = world({ text("user", "u1") }, { completed(SUMMARY) })
  assert(run("instruct", agent, { context_window = SMALL_WINDOW, request_tokens = BIG_ROUND_REQUEST }))
  eq(log.fork_opts, nil)
  same(log.lifetimes, { "open:summary", "close:summary" })
  same(log.replaced, checkpoint(SUMMARY))
end)

case("no_room_before_forking_summarizes_without_a_fork", function()
  for _, name in ipairs({ "instruct", "auto" }) do
    local agent, log = world({ text("user", "u1") }, { completed(SUMMARY) })
    assert(run(name, agent, { context_window = SMALL_WINDOW, request_tokens = FULL_REQUEST }))
    eq(log.fork_opts, nil, name)
    same(log.lifetimes, { "open:summary", "close:summary" })
    same(log.replaced, checkpoint(SUMMARY))
  end
end)

case("fork_overflow_summarizes", function()
  local agent, log = world({ text("user", "u1") }, { failed("context_overflow", OVERFLOW), completed(SUMMARY) })
  assert(run("instruct", agent))
  eq(#log.sends, 2)
  eq(log.sends[2].kind, "summary")
  same(log.replaced, checkpoint(SUMMARY))
end)

case("auto_summarizes_once_after_the_instruct_fallback_failed", function()
  local overflow = failed("context_overflow", OVERFLOW)
  local agent, log = world(text_rounds(4), { truncated(INCOMPLETE), overflow, overflow, overflow })
  local ok, err = run("auto", agent, { context_window = SMALL_WINDOW, request_tokens = TYPICAL_REQUEST })
  eq(ok, false)
  eq(err, OVERFLOW)
  eq(#log.spawns, 3, "the summary instruct fell back to is not repeated")
  eq(log.replaced, nil)
end)

case("tool_abort_fails_instruct_and_auto_falls_back", function()
  local agent, log = world({ text("user", "u1") }, { failed("aborted", TOOL_ABORTED) })
  local ok, err = run("instruct", agent)
  eq(ok, false)
  eq(err, TOOL_ABORTED)
  eq(#log.spawns, 0)
  eq(log.replaced, nil)

  agent, log = world({ text("user", "u1") }, { failed("aborted", TOOL_ABORTED), completed(SUMMARY) })
  assert(run("auto", agent))
  eq(#log.spawns, 1)
  same(log.replaced, checkpoint(SUMMARY))
end)

th.report()
