-- What the Messages API does with thinking whose conversation changed before it:
-- https://platform.claude.com/docs/en/build-with-claude/preserved-thinking/fix-bound-to-a-different-conversation

local t = require("makima.test_helpers")

local M = {}

local REFUSAL =
  'messages.1.content.0: Invalid `signature` in `thinking` block. The block is bound to a different conversation. Remove the block, or set `thinking.block_binding.prefix_mismatch_behavior` to "drop_block".'
local TOOL_USE = { type = "tool_use", id = "t1", name = "read", input = { path = "a" } }

function M.refusal()
  local err = { type = "error", error = { type = "invalid_request_error", message = REFUSAL } }
  return t.response({ assert(makima.json.encode(err)) }, { status = 400 })
end

-- A conversation with thinking in it, in makima's form.
function M.messages()
  return {
    { role = "user", content = { { type = "text", text = "hi" } } },
    {
      role = "assistant",
      content = {
        { type = "thinking", thinking = "", signature = "sig" },
        { type = "redacted_thinking", data = "data" },
        TOOL_USE,
      },
    },
    { role = "user", content = { { type = "tool_result", tool_use_id = "t1", content = "ok" } } },
  }
end

-- Checks that {instance} answers a refusal of {request}'s thinking by sending
-- the request once more without it, and never asks for `block_binding`.
-- {ctx} has to answer the first message request with `M.refusal()` and the
-- second one with a reply.
function M.check_resend(ctx, instance, request)
  request.messages = M.messages()
  local result, err = instance.stream(ctx, request, t.recorder())
  assert(result, type(err) == "table" and err.message or err)
  local first = makima.json.decode(ctx.requests[#ctx.requests - 1].body)
  local second = makima.json.decode(ctx.requests[#ctx.requests].body)
  t.eq(#first.messages[2].content, 3)
  t.eq((first.thinking or {}).block_binding, nil)
  t.eq(#second.messages, 3)
  t.same(second.messages[2].content[1].type, "tool_use")
  t.eq(#second.messages[2].content, 1)
  first.messages, second.messages = nil, nil
  t.same(second, first)
end

return M
