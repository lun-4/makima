-- The bundled compaction strategies: `summary` asks a fresh agent to
-- summarize the history, `instruct` asks the agent itself, on a fork that
-- shares its request, to write a handoff note, and `auto` tries `instruct`
-- and falls back to `summary`. `instruct` steps aside to `summary` itself
-- when the window has no room left for the handoff.

local prompts = require("compaction.prompts")
local strip = require("compaction.strip")

local SUMMARY_ATTEMPTS = 3
local MAX_TOOL_REJECTIONS = 2
local MAX_NUDGES = 2
-- Room the handoff reply needs, thinking included, or `instruct` does not fork.
local HANDOFF_ROOM = 8192
-- The reserve `instruct` and `auto` declare: the handoff room plus the tool
-- round that crosses the threshold.
local HANDOFF_RESERVE = 16384
local CHARS_PER_TOKEN = 4
local MAX_TOKENS = "max_tokens"
local OUT_OF_ROOM = "out_of_room"
local CHECKPOINT_QUESTION = "What did we do so far?"
local EMPTY_REPLY = "the compaction reply was empty"
local INCOMPLETE_HANDOFF = "the handoff note is missing required sections"
local NO_STRATEGY = "no compaction strategy is available"
local NO_ROOM = "the context window has no room left for a handoff note"
local TRUNCATED_HANDOFF = "the handoff note was cut off at the token limit"
-- What the agent reads after a compaction inside a turn, before the user's
-- `post_compaction_instructions`.
local CONTINUE =
  "Continue with the next step; do not stop just because the turn ended, and only ask for clarification if you are genuinely blocked. If the summary contains a todo list, restore it with todo_write and keep it updated. If you learned important project context during this session, consider saving it to memory before it's lost."

-- Compactions whose `instruct` already fell back to `summary`, so `auto`
-- does not summarize a second time after that summary failed.
local summarized = setmetatable({}, { __mode = "k" })

local function fail(message)
  error({ kind = "failed", message = tostring(message) }, 0)
end

--- The window cannot fit the handoff: `instruct` summarizes instead.
local function out_of_room(message)
  error({ kind = OUT_OF_ROOM, message = tostring(message) }, 0)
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

--- Sends {message} to {agent} and returns the completed turn, or `nil` and
--- the error when the provider found the request too long.
local function ask(agent, ctx, message)
  local turn = must(agent:send(ctx, message, { when = "idle" }))
  local result = must(turn:wait(ctx))
  if result.error then
    if result.error.kind == "context_overflow" then
      return nil, result.error
    end
    fail(result.error.message or result.error.kind)
  end
  return result
end

local function reply_text(result)
  if result.text == nil or result.text:match("^%s*$") then
    fail(EMPTY_REPLY)
  end
  return result.text
end

local function summary(agent, ctx, opts)
  local config = must(agent:config(ctx))
  local messages = strip.for_summary(must(agent:history(ctx, { image_data = false })))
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
      model = { provider = config.model.provider, id = config.model.id, thinking = "off", fast = false },
      temporary = true,
    }))
    local ok, result, err = pcall(ask, summarizer, ctx, prompts.summary_user(opts.instructions))
    release(summarizer, ctx)
    if not ok then
      error(result, 0)
    end
    overflow = err
    if result then
      must(agent:replace_history(ctx, checkpoint(reply_text(result))))
      return
    end
    -- Rounds are dropped from the front, which never reaches a large result
    -- near the end, so the results go first.
    if not strip.collapse_tool_results(messages, 0) then
      strip.drop_oldest_round(messages)
      -- The reply to an empty history would still replace the session.
      if #messages == 0 then
        break
      end
    end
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

--- Whether the fork's request, {prompt} included, leaves the handoff its room.
local function has_room(opts, prompt)
  if opts.context_window == nil or opts.request_tokens == nil then
    return true
  end
  local request = opts.request_tokens + math.ceil(#prompt / CHARS_PER_TOKEN)
  return opts.context_window - request >= HANDOFF_ROOM
end

--- A truncated reply is never nudged: the fork has no room left to answer.
local function instruct_on(fork, agent, ctx, prompt)
  local rejected = 0
  must(fork:set_pre_tool_call_hook(ctx, function()
    if rejected < MAX_TOOL_REJECTIONS then
      rejected = rejected + 1
      return { reject = prompts.tool_rejection }
    end
    return { abort = prompts.tool_abort }
  end))
  local function handoff(message)
    local result, overflow = ask(fork, ctx, message)
    if result == nil then
      out_of_room(overflow.message or overflow.kind)
    end
    if result.reason == MAX_TOKENS then
      out_of_room(TRUNCATED_HANDOFF)
    end
    return reply_text(result)
  end
  local text = handoff(prompt)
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
  local prompt = prompts.instruct(opts.instructions)
  local reason = NO_ROOM
  if has_room(opts, prompt) then
    local fork = must(agent:fork(ctx, { temporary = true }))
    local ok, err = pcall(instruct_on, fork, agent, ctx, prompt)
    release(fork, ctx)
    if ok then
      return
    end
    if type(err) ~= "table" or err.kind ~= OUT_OF_ROOM then
      error(err, 0)
    end
    reason = err.message
  end
  makima.log.warn("instruct compaction is out of room, summarizing instead: " .. reason)
  summarized[ctx] = true
  summary(agent, ctx, opts)
end

local function auto(agent, ctx, opts)
  local instruct = makima.compaction.get("instruct")
  if instruct then
    summarized[ctx] = nil
    local ok, err = pcall(instruct, agent, ctx, opts)
    if ok then
      return
    end
    if summarized[ctx] or type(err) == "table" and err.kind == "cancelled" then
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
makima.compaction.register("instruct", strategy(instruct), { reserve = HANDOFF_RESERVE })
makima.compaction.register("auto", strategy(auto), { reserve = HANDOFF_RESERVE })
makima.api.register_prompt_text({ name = "compaction_continue", text = CONTINUE })
