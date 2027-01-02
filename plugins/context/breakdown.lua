-- What the parts of a conversation take of the context window.
--
-- The total is the size of the context as the status bar shows it: a count of
-- the provider, an estimate, or a count with an estimate of what came after it.
-- Nobody counts the parts, so they are estimated from their length, and what is
-- left of the total is what every request begins with (the system prompt, the
-- instruction files and the definitions of the tools) and the error of the
-- estimates.

local M = {}

local BYTES_PER_TOKEN = 4
-- What a screenshot takes with most providers. The history says nothing of its size.
local IMAGE_TOKENS = 1500
local LARGEST_COUNT = 5

M.FIXED = "System prompt, tools, estimate error"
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

-- Without a telling field, the first plain value by name, such as the task
-- that `task_wait` waits for.
local function summary(input)
  for _, field in ipairs(TELLING_FIELDS) do
    if type(input[field]) == "string" then
      return first_line(input[field])
    end
  end
  local fields = {}
  for field, value in pairs(input) do
    if type(field) == "string" and (type(value) == "string" or type(value) == "number") then
      fields[#fields + 1] = field
    end
  end
  table.sort(fields)
  local field = fields[1]
  return field and field .. " " .. first_line(tostring(input[field])) or ""
end

-- Returns `parts`, a list of { label, tokens } with the largest first, and
-- `largest`, the largest tool results as { tool, summary, tokens }. {size} is the
-- size of the context that the status bar shows, nil or 0 before the first request.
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
