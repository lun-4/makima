-- What the parts of a conversation take of the context window.
--
-- The provider counts a request as a whole, and nobody counts its parts. So the
-- parts of the conversation are estimated from their length, and what is left of
-- the count is what every request begins with: the system prompt, the
-- instruction files and the definitions of the tools.

local M = {}

local BYTES_PER_TOKEN = 4
-- What a screenshot takes with most providers. The history says nothing of its size.
local IMAGE_TOKENS = 1500
local LARGEST_COUNT = 5

M.FIXED = "System prompt, instructions, tools"
local MESSAGES = "Your messages"
local REPLIES = "Replies"
local THINKING = "Thinking"
local CALLS = "Tool calls"
local IMAGES = "Images"

-- The field of an input that tells calls of one tool apart, by what it is worth.
local TELLING_FIELDS = { "path", "file_path", "command", "pattern", "query", "url", "description", "prompt", "name" }

local function first_line(text)
  return text:match("[^\n]*")
end

local function summary(input)
  for _, field in ipairs(TELLING_FIELDS) do
    if type(input[field]) == "string" then
      return first_line(input[field])
    end
  end
  return ""
end

-- Returns `parts`, a list of { label, tokens } with the largest first, and
-- `largest`, the largest tool results as { tool, summary, tokens }. {size} is what
-- the provider counted for the last request, nil or 0 before the first one.
function M.of(messages, size)
  local bytes, calls, largest, images = {}, {}, {}, 0
  local function add(label, count)
    bytes[label] = (bytes[label] or 0) + count
  end
  for _, message in ipairs(messages) do
    for _, block in ipairs(message.content) do
      if block.type == "text" then
        add(message.role == "assistant" and REPLIES or MESSAGES, #block.text)
      elseif block.type == "thinking" then
        add(THINKING, #block.thinking)
      elseif block.type == "tool_use" then
        calls[block.id] = block
        add(CALLS, #makima.json.encode(block.input))
      elseif block.type == "tool_result" then
        local call = calls[block.tool_use_id]
        local tool = call and call.name or "tool"
        add("Results of " .. tool, #block.content)
        largest[#largest + 1] = {
          tool = tool,
          summary = call and type(call.input) == "table" and summary(call.input) or "",
          tokens = #block.content // BYTES_PER_TOKEN,
        }
      elseif block.type == "image" then
        images = images + 1
      end
    end
  end

  local parts, conversation = {}, 0
  for label, count in pairs(bytes) do
    parts[#parts + 1] = { label = label, tokens = count // BYTES_PER_TOKEN }
  end
  if images > 0 then
    parts[#parts + 1] = { label = IMAGES, tokens = images * IMAGE_TOKENS }
  end
  for _, part in ipairs(parts) do
    conversation = conversation + part.tokens
  end
  if size and size > conversation then
    parts[#parts + 1] = { label = M.FIXED, tokens = size - conversation }
  end
  table.sort(parts, function(a, b)
    if a.tokens ~= b.tokens then
      return a.tokens > b.tokens
    end
    return a.label < b.label
  end)
  table.sort(largest, function(a, b)
    return a.tokens > b.tokens
  end)
  return parts, table.move(largest, 1, math.min(#largest, LARGEST_COUNT), 1, {})
end

return M
