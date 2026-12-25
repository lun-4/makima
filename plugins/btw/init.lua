-- /btw: a question about the conversation that leaves no trace in it. A
-- temporary fork of the agent answers. The fork's request starts with the
-- agent's own messages and tools, so the provider's prompt cache is used.

local AnswerWindow = require("btw_window")

local REMINDER = [[<system-reminder>
This is a side question. Answer it directly in a single response.
- Tools are listed but unavailable: any call is rejected, so do not call them.
- One-off response: there are no follow-up turns.
- Answer ONLY from the existing conversation context.
- Never say "Let me...", "I'll now...", or promise any action.
- If you don't know, say so; do not offer to look it up.
</system-reminder>

]]
local TOOLS_UNAVAILABLE = "Tools are unavailable for side questions. Answer directly."
local TOOLS_REJECTED = "the model kept calling tools, which side questions cannot use"
local NO_ANSWER = "the model gave no answer"
local NO_AGENT = "this chat has no agent to ask"
local MAX_TOOL_REJECTIONS = 2
local POLL_MS = 100

local function must(value, err)
  if value == nil then
    error(err, 0)
  end
  return value
end

-- The answer of {fork}, or nil once {settle}, which waits for a turn's
-- result, gives up on one. A tool call ends its turn, so one reply counts as
-- one rejection however many tools it calls.
local function ask(fork, ctx, opts, settle)
  must(fork:set_pre_tool_call_hook(ctx, function()
    return { abort = TOOLS_UNAVAILABLE }
  end))
  local message, images = REMINDER .. opts.args, opts.images
  for _ = 0, MAX_TOOL_REJECTIONS do
    local result = settle(must(fork:send(ctx, message, { when = "queue", images = images })))
    if not result then
      return nil
    end
    if not result.error then
      return result.text:match("%S") and result.text or error(NO_ANSWER, 0)
    end
    if result.error.kind ~= "aborted" then
      error(result.user_message or result.error.kind, 0)
    end
    message, images = TOOLS_UNAVAILABLE, nil
  end
  error(TOOLS_REJECTED, 0)
end

-- A copy of the agent that makes one request for each message.
local function fork_agent(ctx)
  local agent = must(must(ctx, NO_AGENT):agent())
  return must(agent:fork(ctx, { temporary = true, max_continuation_turns = 0 }))
end

-- Shows the answer as it streams, in a window that is there before the fork
-- and also shows a retry and what went wrong. Closing the window drops the
-- question, and the fork goes as soon as it is done, not with the window.
local function show_answer(ctx, opts)
  local window = AnswerWindow.open(opts.args)
  local fork
  local _, answer = pcall(function()
    fork = fork_agent(ctx)
    return ask(fork, ctx, opts, function(turn)
      repeat
        window:show(must(turn:text(ctx)), turn:retry(ctx))
        local result = turn:result(ctx)
        if result then
          return result
        end
      until not window:poll(POLL_MS)
    end)
  end)
  if fork then
    fork:close(ctx)
  end
  if answer then
    window:show(tostring(answer))
    while window:poll() do
    end
  end
end

makima.api.register_command({
  name = "/btw",
  description = "Ask a quick question (tools are never run, no history pollution)",
  tui_only = false,
  images = true,
  background = true,
  arguments = { raw = true, required = true, name = "question" },
  handler = function(opts, ctx)
    if makima.ui.session_views() then
      show_answer(ctx, opts)
      return
    end
    return ask(fork_agent(ctx), ctx, opts, function(turn)
      return must(turn:wait(ctx))
    end)
  end,
})
