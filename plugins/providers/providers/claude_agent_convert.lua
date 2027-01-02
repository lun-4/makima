-- Between Makima's provider requests and Claude Code's messages: the user
-- content a step sends, the events and reply it reads back, and the points of
-- a Claude session a later conversation can fork from.

local claude_code = require("providers.claude_code")

local M = {}

local CHECKPOINT_OPEN =
  "<conversation-checkpoint>\nThe following is conversation history from Makima that you have not seen. Treat it as prior conversation, not a new request. Continue with the user messages after this checkpoint."
local CHECKPOINT_CLOSE = "</conversation-checkpoint>"
local RESUME_TEXT = "Continue from where the checkpoint ends."
local EMPTY_RESPONSE_MARKER = "(empty)"
local STOP_REASONS = { end_turn = "end_turn", tool_use = "tool_use", max_tokens = "max_tokens" }
local OVERFLOW_PATTERNS =
  { "prompt is too long", "context window", "context length", "exceeds the maximum", "exceed the maximum" }
local CONFIG_ERRORS = {
  authentication_failed = true,
  oauth_org_not_allowed = true,
  account_on_hold = true,
  verification_required = true,
  billing_error = true,
  cloud_credential_error = true,
  model_not_found = true,
}
local LOGIN_HINT = " Run `makima auth login claude-agent`."
local RATE_LIMITED = 429
local REJECTED = "rejected"
local RETRY_NONE = "none"
local PLAN_WINDOWS = { "five_hour", "seven_day", "seven_day_opus", "seven_day_sonnet" }
local NULL = makima.state.null
-- Claude Code sends narration, the text Claude writes between tool calls, as a
-- thinking block, and names it only in the `assistant` frame after the block.
-- Until then a block is held back. One that is still written this long after
-- it began is reasoning, and streams (claude-agent-acp measured both kinds).
M.NARRATION_LIMIT_SECS = 0.25

-- Seconds of wall time, which tests replace.
function M.clock()
  local now = makima.time.now()
  return now.secs + now.nanosecs / 1e9
end

local function encode(value)
  return assert(makima.json.encode(value))
end

local function convert_block(block)
  local kind = block.type
  if kind == "text" then
    return block.text ~= "" and { type = "text", text = block.text } or nil
  elseif kind == "image" then
    return {
      type = "image",
      source = { type = "base64", media_type = block.source.media_type, data = block.source.data },
    }
  elseif kind == "tool_use" then
    local call = encode({ id = block.id, name = block.name, input = block.input or {} })
    return { type = "text", text = "<tool-call>\n" .. call .. "\n</tool-call>" }
  elseif kind == "tool_result" then
    local result = encode({ id = block.tool_use_id, is_error = block.is_error or nil, content = block.content or "" })
    return { type = "text", text = "<tool-result>\n" .. result .. "\n</tool-result>" }
  end
  -- Thinking is Claude's own and never replayed.
  return nil
end

-- A tool result as tagged text, for Claude to read in a user message.
function M.result_text(block)
  return convert_block(block)
end

local function append_converted(blocks, content)
  for _, block in ipairs(content) do
    blocks[#blocks + 1] = convert_block(block)
  end
end

local function is_history(message)
  if message.role == "assistant" then
    return true
  end
  for _, block in ipairs(message.content) do
    if block.type == "tool_result" then
      return true
    end
  end
  return false
end

-- Claude content for {messages} it has not seen. Claude cannot be handed
-- earlier turns, so everything up to the last reply or tool result goes in as
-- a tagged checkpoint, and the user messages after it as they are.
function M.catch_up(messages)
  local last = 0
  for index, message in ipairs(messages) do
    if is_history(message) then
      last = index
    end
  end
  local blocks = {}
  if last > 0 then
    blocks[#blocks + 1] = { type = "text", text = CHECKPOINT_OPEN }
    for index = 1, last do
      local message = messages[index]
      blocks[#blocks + 1] = { type = "text", text = "<" .. message.role .. ">" }
      append_converted(blocks, message.content)
      blocks[#blocks + 1] = { type = "text", text = "</" .. message.role .. ">" }
    end
    blocks[#blocks + 1] = { type = "text", text = CHECKPOINT_CLOSE }
  end
  for index = last + 1, #messages do
    append_converted(blocks, messages[index].content)
  end
  if last > 0 and last == #messages then
    blocks[#blocks + 1] = { type = "text", text = RESUME_TEXT }
  end
  return blocks
end

-- Matches the tool results in {message}, and the {later} messages, to the
-- calls Claude is waiting on: `{ results = { [id] = mcp_result }, extra }`,
-- where {extra} is content for Claude to read once the tools return. Images
-- that follow a result join it. A missing, duplicate or unknown result is an
-- error, before anything is answered.
function M.continuation(message, later, waiting)
  if not message or message.role ~= "user" then
    return nil, "Claude is waiting for tool results, but the next message is not from the user"
  end
  local expected = {}
  for _, id in ipairs(waiting) do
    expected[id] = true
  end
  local results, extra, current = {}, {}, nil
  for _, block in ipairs(message.content) do
    if block.type == "tool_result" then
      local id = block.tool_use_id
      if results[id] then
        return nil, "duplicate result for tool call " .. id
      elseif not expected[id] then
        return nil, "result for unknown tool call " .. id
      end
      current = { isError = block.is_error == true, content = { { type = "text", text = block.content or "" } } }
      results[id] = current
    elseif block.type == "image" and current then
      current.content[#current.content + 1] =
        { type = "image", mimeType = block.source.media_type, data = block.source.data }
    else
      current = nil
      extra[#extra + 1] = convert_block(block)
    end
  end
  local missing = {}
  for _, id in ipairs(waiting) do
    if not results[id] then
      missing[#missing + 1] = id
    end
  end
  if #missing > 0 then
    return nil, "missing results for tool calls " .. table.concat(missing, ", ")
  end
  local caught_up = M.catch_up(later)
  table.move(caught_up, 1, #caught_up, #extra + 1, extra)
  return { results = results, extra = extra }
end

local function hex_digest(text)
  return (makima.crypto.sha256(text):gsub(".", function(byte)
    return string.format("%02x", byte:byte())
  end))
end

-- A fingerprint of {message}'s reply, to tell whether Makima kept the reply
-- Claude gave: its text, else its tool calls. False for an empty reply.
function M.reply_hash(message)
  local text, tools, has_text = {}, {}, false
  for _, block in ipairs(message.content) do
    if block.type == "text" then
      text[#text + 1] = block.text
      has_text = has_text or block.text:match("%S") ~= nil
    elseif block.type == "tool_use" then
      tools[#tools + 1] = block.id
    end
  end
  if has_text then
    return hex_digest(encode(text))
  end
  return #tools > 0 and hex_digest(encode({ tools = tools })) or false
end

-- Whether {message} is the assistant reply a boundary with {hash} recorded.
-- {hash} false means the reply was empty, which Makima stores as a marker;
-- nil means nothing was recorded, so any assistant message matches.
function M.has_reply(message, hash)
  if not message or message.role ~= "assistant" then
    return false
  end
  if hash == false then
    local block = message.content[1]
    return #message.content == 1 and block.type == "text" and block.text == EMPTY_RESPONSE_MARKER
  end
  return hash == nil or M.reply_hash(message) == hash
end

-- The last boundary of {record} within the first {shared} of {messages}
-- whose reply Makima still holds, or nil.
function M.fork_point(record, messages, shared)
  shared = shared or #messages
  for index = #record.boundaries, 1, -1 do
    local boundary = record.boundaries[index]
    if boundary.count <= shared and M.has_reply(messages[boundary.count], boundary.reply_hash) then
      return boundary
    end
  end
  return nil
end

local Usage = {}
Usage.__index = Usage

-- Claude Code reports a response's usage several times while it streams, so
-- each count keeps its highest value per response. Context is the last
-- response's input; output adds up over the step's responses.
local function new_usage()
  return setmetatable({ responses = {}, order = {} }, Usage)
end

function Usage:update(id, usage)
  if type(usage) ~= "table" then
    return
  end
  local counts = self.responses[id]
  if not counts then
    counts = { input = 0, output = 0, write = 0, read = 0 }
    self.responses[id] = counts
    self.order[#self.order + 1] = id
  end
  counts.input = math.max(counts.input, tonumber(usage.input_tokens) or 0)
  counts.output = math.max(counts.output, tonumber(usage.output_tokens) or 0)
  counts.write = math.max(counts.write, tonumber(usage.cache_creation_input_tokens) or 0)
  counts.read = math.max(counts.read, tonumber(usage.cache_read_input_tokens) or 0)
end

function Usage:snapshot()
  local last = self.responses[self.order[#self.order]] or { input = 0, write = 0, read = 0 }
  local output = 0
  for _, id in ipairs(self.order) do
    output = output + self.responses[id].output
  end
  return {
    input_tokens = last.input,
    output_tokens = output,
    cache_creation_input_tokens = last.write,
    cache_read_input_tokens = last.read,
  }
end

local Translator = {}
Translator.__index = Translator

-- Turns one step's Claude Code messages into Makima events, the reply and its
-- usage, for a request offering {tools}.
function M.translator(tools)
  return setmetatable({
    tools = tools,
    usage = new_usage(),
    streamed = {},
    -- The thinking blocks that stream now, by index, and all of them in order
    -- until their frame says what they are.
    thinking_blocks = {},
    thoughts = {},
    content = {},
    response_id = "",
    tool_calls = {},
  }, Translator)
end

local function top_level(message)
  return message.parent_tool_use_id == nil or message.parent_tool_use_id == NULL
end

-- Lets {thought} stream as thinking, with what was held of it.
local function release(thought, events)
  if not thought.held then
    return
  end
  local text = table.concat(thought.held)
  thought.held = nil
  if text ~= "" then
    events[#events + 1] = { type = "thinking_delta", text = text }
  end
  if thought.stopped then
    events[#events + 1] = { type = "thinking_block_end" }
  end
end

-- Whatever comes next goes behind the held thoughts, so they stream first.
function Translator:release_all(events)
  for _, thought in ipairs(self.thoughts) do
    release(thought, events)
  end
  return events
end

function Translator:stream_event(event)
  local kind = event.type
  if kind == "message_start" then
    self.thoughts = {}
    self.response_id = event.message.id
    self.streamed[self.response_id] = true
    self.usage:update(self.response_id, event.message.usage)
  elseif kind == "message_delta" then
    self.usage:update(self.response_id, event.usage)
  elseif kind == "message_stop" then
    return self:release_all({})
  elseif kind == "content_block_start" then
    local events = self:release_all({})
    local block = event.content_block
    if block.type == "thinking" then
      local thought = { started = M.clock(), held = {} }
      self.thinking_blocks[event.index] = thought
      self.thoughts[#self.thoughts + 1] = thought
    elseif block.type == "tool_use" then
      local name = claude_code.original_name(block.name, self.tools)
      if name then
        events[#events + 1] = { type = "tool_use_start", id = block.id, name = name }
      end
    end
    return events
  elseif kind == "content_block_delta" then
    local delta = event.delta
    if type(delta) ~= "table" then
      return {}
    end
    if delta.type == "text_delta" and type(delta.text) == "string" and delta.text ~= "" then
      return { { type = "text_delta", text = delta.text } }
    elseif delta.type == "thinking_delta" and type(delta.thinking) == "string" and delta.thinking ~= "" then
      local thought = self.thinking_blocks[event.index]
      if not (thought and thought.held) then
        return { { type = "thinking_delta", text = delta.thinking } }
      end
      thought.held[#thought.held + 1] = delta.thinking
      local events = {}
      if M.clock() - thought.started >= M.NARRATION_LIMIT_SECS then
        release(thought, events)
      end
      return events
    end
  elseif kind == "content_block_stop" and self.thinking_blocks[event.index] then
    local thought = self.thinking_blocks[event.index]
    self.thinking_blocks[event.index] = nil
    thought.stopped = true
    return (thought.held or thought.is_text) and {} or { { type = "thinking_block_end" } }
  end
  return {}
end

-- The indexes into a frame's content that Claude Code calls narration.
local function narration_of(message)
  local listed = {}
  if type(message.narration_block_indexes) == "table" then
    for _, index in ipairs(message.narration_block_indexes) do
      listed[index] = true
    end
  end
  return listed
end

function Translator:assistant(message)
  if message.error then
    self.error_code = message.error
    return {}
  end
  self.last_assistant_uuid = message.uuid
  local reply = message.message
  self.usage:update(reply.id, reply.usage)
  -- Without stream events for this response, its full message is all there is.
  local unstreamed = not self.streamed[reply.id]
  local narration = narration_of(message)
  local events = {}
  for position, block in ipairs(reply.content) do
    if block.type == "text" then
      self.content[#self.content + 1] = { type = "text", text = block.text }
      if unstreamed and block.text ~= "" then
        events[#events + 1] = { type = "text_delta", text = block.text }
      end
    elseif block.type == "thinking" then
      local thought = not unstreamed and table.remove(self.thoughts, 1) or nil
      if narration[position - 1] then
        -- Also when it streamed as thinking already: this is what the user reads.
        -- The frame may come before the block's stop, which then ends nothing.
        if thought and thought.held then
          thought.held, thought.is_text = nil, true
        end
        self.content[#self.content + 1] = { type = "text", text = block.thinking }
        if block.thinking ~= "" then
          events[#events + 1] = { type = "text_delta", text = block.thinking }
        end
      else
        self.content[#self.content + 1] = { type = "thinking", thinking = block.thinking, signature = block.signature }
        if thought then
          release(thought, events)
        elseif unstreamed and block.thinking ~= "" then
          events[#events + 1] = { type = "thinking_delta", text = block.thinking }
          events[#events + 1] = { type = "thinking_block_end" }
        end
      end
    elseif block.type == "redacted_thinking" then
      self.content[#self.content + 1] = { type = "redacted_thinking", data = block.data }
    elseif block.type == "tool_use" then
      local name = claude_code.original_name(block.name, self.tools)
      if name then
        self.content[#self.content + 1] = { type = "tool_use", id = block.id, name = name, input = block.input }
        self.tool_calls[#self.tool_calls + 1] = block.id
        if unstreamed then
          events[#events + 1] = { type = "tool_use_start", id = block.id, name = name }
        end
      end
    end
  end
  return events
end

-- The Makima events for {message}. Messages from Claude Code's own subagents
-- (a parent tool-use id) are not part of the step.
function Translator:translate(message)
  if type(message.session_id) == "string" then
    self.session_id = message.session_id
  end
  local kind = message.type
  if kind == "rate_limit_event" then
    local info = message.rate_limit_info or {}
    self.rate_limit_resets_at = info.status == REJECTED and info.resetsAt or nil
  elseif kind == "stream_event" and top_level(message) then
    return self:stream_event(message.event)
  elseif kind == "assistant" and top_level(message) then
    return self:assistant(message)
  end
  return {}
end

-- Whether {message} ends a response that called a Makima tool, which ends the
-- Makima step while Claude's turn waits for the results.
function Translator:ends_tool_step(message)
  return #self.tool_calls > 0
    and message.type == "stream_event"
    and top_level(message)
    and message.event.type == "message_stop"
end

function Translator:result(stop_reason)
  return {
    message = { role = "assistant", content = self.content },
    usage = self.usage:snapshot(),
    stop_reason = stop_reason,
  }
end

local function overflow(detail)
  local lower = detail:lower()
  for _, pattern in ipairs(OVERFLOW_PATTERNS) do
    if lower:find(pattern, 1, true) then
      return true
    end
  end
  return false
end

-- Claude Code has already retried by the time a turn fails, and a second
-- attempt could repeat a step, so nothing here is retried.
function Translator:error(detail, status)
  local code = self.error_code
  if code and CONFIG_ERRORS[code] then
    local hint = code == "authentication_failed" and LOGIN_HINT or ""
    return { kind = "config", message = string.format("Claude Code: %s.%s", detail ~= "" and detail or code, hint) }
  end
  if overflow(detail) then
    return { status = status or 400, message = detail, overflow = true, retry = RETRY_NONE }
  end
  local message = detail
  if message == "" then
    message = status and string.format("Claude Code could not finish its reply (HTTP %d)", status)
      or "Claude Code could not finish its reply"
  end
  if code == "rate_limit" and self.rate_limit_resets_at then
    message = message .. " Resets at " .. os.date("!%Y-%m-%dT%H:%M:%SZ", self.rate_limit_resets_at) .. "."
  end
  return { status = status or (code == "rate_limit" and RATE_LIMITED or nil), message = message, retry = RETRY_NONE }
end

-- The step's result for the turn's final `result` {message}, or nil and the
-- Makima error it ends with.
function Translator:finish(message)
  local success = message.subtype == "success"
  local status = success and tonumber(message.api_error_status) or nil
  if success and not message.is_error and not (status and status >= 400) then
    return self:result(STOP_REASONS[message.stop_reason] or "end_turn")
  end
  local detail = success and tostring(message.result or "")
    or table.concat(type(message.errors) == "table" and message.errors or {}, "\n")
  return nil, self:error(detail, status)
end

local function plan_window(raw)
  if type(raw) ~= "table" then
    return nil
  end
  return {
    utilization = tonumber(raw.utilization),
    resets_at = type(raw.resets_at) == "string" and raw.resets_at or nil,
  }
end

-- The known fields of Claude Code's `get_usage` answer, in the shape of
-- claude.ai's usage endpoint, which the anthropic provider already parses.
function M.plan_usage(raw)
  local plan = type(raw.subscription_type) == "string" and raw.subscription_type or nil
  local limits = raw.rate_limits
  if raw.rate_limits_available ~= true or type(limits) ~= "table" then
    return { plan = plan, available = false }
  end
  local rate_limits = {}
  for _, name in ipairs(PLAN_WINDOWS) do
    rate_limits[name] = plan_window(limits[name])
  end
  if type(limits.model_scoped) == "table" then
    rate_limits.model_scoped = {}
    for _, row in ipairs(limits.model_scoped) do
      local window = plan_window(row) or {}
      window.display_name = row.display_name
      rate_limits.model_scoped[#rate_limits.model_scoped + 1] = window
    end
  end
  local extra = limits.extra_usage
  if type(extra) == "table" then
    rate_limits.extra_usage = {
      is_enabled = extra.is_enabled == true,
      utilization = tonumber(extra.utilization),
      used_credits = tonumber(extra.used_credits),
      decimal_places = tonumber(extra.decimal_places),
      currency = type(extra.currency) == "string" and extra.currency or nil,
    }
  end
  return { plan = plan, available = true, rate_limits = rate_limits }
end

return M
