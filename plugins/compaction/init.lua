-- The bundled compaction strategies: `summary` asks a fresh agent to
-- summarize the history, `instruct` asks the agent itself, on a fork that
-- shares its request, to write a handoff note, and `auto` tries `instruct`
-- and falls back to `summary`.

local prompts = require("compaction.prompts")
local strip = require("compaction.strip")

local SUMMARY_ATTEMPTS = 3
local MAX_TOOL_REJECTIONS = 2
local MAX_NUDGES = 2
local CHECKPOINT_QUESTION = "What did we do so far?"
local EMPTY_REPLY = "the compaction reply was empty"
local INCOMPLETE_HANDOFF = "the handoff note is missing required sections"
local NO_STRATEGY = "no compaction strategy is available"

local function fail(message)
  error({ kind = "failed", message = tostring(message) }, 0)
end

local function must(value, err)
  if value == nil then
    fail(err)
  end
  return value
end

local function checkpoint(text)
  return {
    { role = "user", content = { { type = "text", text = CHECKPOINT_QUESTION } } },
    { role = "assistant", content = { { type = "text", text = text } } },
  }
end

--- Closes a helper this strategy is done with, so its place under the
--- temporary-agent cap is free for the next attempt. Best effort: a helper
--- that is already gone needs nothing.
local function release(helper, ctx)
  pcall(helper.close, helper, ctx)
end

--- Sends {message} to {agent} and returns the reply text, or `nil` and the
--- error when the provider found the request too long.
local function ask(agent, ctx, message)
  local turn = must(agent:send(ctx, message, { when = "idle" }))
  local result = must(turn:wait(ctx))
  if result.error then
    if result.error.kind == "context_overflow" then
      return nil, result.error
    end
    fail(result.error.message or result.error.kind)
  end
  if result.text == nil or result.text:match("^%s*$") then
    fail(EMPTY_REPLY)
  end
  return result.text
end

local function summary(agent, ctx, opts)
  local config = must(agent:config(ctx))
  local messages = strip.for_summary(must(agent:history(ctx)))
  local overflow
  for _ = 1, SUMMARY_ATTEMPTS do
    local summarizer = must(makima.agent.spawn(ctx, {
      messages = messages,
      system = { replace = prompts.summary_system },
      tools = {},
      mcp = false,
      -- Standard options: fast mode bills at premium rates and the summary
      -- needs no thinking budget. The provider still clamps thinking on a
      -- model that requires it.
      model = { spec = config.model.spec, thinking = "off", fast = false },
      temporary = true,
    }))
    local ok, text, err = pcall(ask, summarizer, ctx, prompts.summary_user(opts.instructions))
    release(summarizer, ctx)
    if not ok then
      error(text, 0)
    end
    overflow = err
    if text then
      must(agent:replace_history(ctx, checkpoint(text)))
      return
    end
    strip.drop_oldest_round(messages)
  end
  fail(overflow.message or overflow.kind)
end

local function is_handoff(text)
  for _, heading in ipairs(prompts.required_headings) do
    if not text:find(heading, 1, true) then
      return false
    end
  end
  return true
end

local function instruct_on(fork, agent, ctx, opts)
  local rejected = 0
  must(fork:set_pre_tool_call_hook(ctx, function()
    if rejected < MAX_TOOL_REJECTIONS then
      rejected = rejected + 1
      return { reject = prompts.tool_rejection }
    end
    return { abort = prompts.tool_abort }
  end))
  local function handoff(message)
    local text, overflow = ask(fork, ctx, message)
    if text == nil then
      fail(overflow.message or overflow.kind)
    end
    return text
  end
  local text = handoff(prompts.instruct(opts.instructions))
  for _ = 1, MAX_NUDGES do
    if is_handoff(text) then
      break
    end
    text = handoff(prompts.nudge)
  end
  if not is_handoff(text) then
    fail(INCOMPLETE_HANDOFF)
  end
  must(agent:replace_history(ctx, checkpoint(text)))
end

local function instruct(agent, ctx, opts)
  local fork = must(agent:fork(ctx, { temporary = true }))
  local ok, err = pcall(instruct_on, fork, agent, ctx, opts)
  release(fork, ctx)
  if not ok then
    error(err, 0)
  end
end

local function auto(agent, ctx, opts)
  local instruct = makima.compaction.get("instruct")
  if instruct then
    local ok, err = pcall(instruct, agent, ctx, opts)
    if ok then
      return
    end
    if type(err) == "table" and err.kind == "cancelled" then
      error(err, 0)
    end
    makima.log.warn("instruct compaction failed, summarizing instead: " .. tostring(err))
  end
  local summary = makima.compaction.get("summary")
  if not summary then
    fail(NO_STRATEGY)
  end
  summary(agent, ctx, opts)
end

--- The host reports a raised string, so a failure leaves the strategy as
--- its message; a cancellation stays the `{ kind = "cancelled" }` table.
local function strategy(run)
  return function(agent, ctx, opts)
    local ok, err = pcall(run, agent, ctx, opts)
    if ok then
      return
    end
    if type(err) == "table" and err.kind == "failed" then
      error(err.message, 0)
    end
    error(err, 0)
  end
end

makima.compaction.register("summary", strategy(summary))
makima.compaction.register("instruct", strategy(instruct))
makima.compaction.register("auto", strategy(auto))
