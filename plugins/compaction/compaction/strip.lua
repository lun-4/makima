-- Shrinks a history before it is summarized: images become a placeholder,
-- thinking goes, and tool results past a budget are collapsed.

local M = {}

local IMAGE_PLACEHOLDER = "[image]"
local TOOL_RESULT_PLACEHOLDER = "[tool result]"
-- Bytes of tool output the summarizer reads at most, newest first. A limit on
-- the count would keep three huge results and lose thirty small ones.
local TOOL_RESULT_BUDGET = 64 * 1024

local function is_thinking(block)
  return block.type == "thinking" or block.type == "redacted_thinking"
end

local function tool_use_ids(message)
  local ids = {}
  for _, block in ipairs(message.content) do
    if block.type == "tool_use" then
      ids[block.id] = true
    end
  end
  return ids
end

--- Drops tool results whose call is not in the assistant message before
--- them, and user messages left empty by that.
function M.remove_orphaned_tool_results(messages)
  local valid = {}
  local i = 1
  while i <= #messages do
    local message = messages[i]
    if message.role ~= "user" then
      valid = message.role == "assistant" and tool_use_ids(message) or {}
      i = i + 1
    else
      local had_results, kept_results = false, false
      local content = {}
      for _, block in ipairs(message.content) do
        if block.type == "tool_result" then
          had_results = true
          if valid[block.tool_use_id] then
            kept_results = true
            table.insert(content, block)
          end
        else
          table.insert(content, block)
        end
      end
      if had_results and not kept_results then
        local without_images = {}
        for _, block in ipairs(content) do
          if block.type ~= "image" then
            table.insert(without_images, block)
          end
        end
        content = without_images
      end
      message.content = content
      if #content == 0 then
        table.remove(messages, i)
      else
        if not kept_results then
          valid = {}
        end
        i = i + 1
      end
    end
  end
  return messages
end

--- Keeps the newest tool results of {messages} that fit in {budget} bytes and
--- replaces the others with a placeholder, in place. One that does not fit
--- takes nothing from the budget, so a huge result never costs the smaller
--- ones before it. One no longer than the placeholder always stays. Returns
--- whether {messages} got shorter.
function M.collapse_tool_results(messages, budget)
  local collapsed = false
  for i = #messages, 1, -1 do
    local content = messages[i].content
    for j = #content, 1, -1 do
      local block = content[j]
      if block.type == "tool_result" then
        local size = #block.content
        if size <= budget then
          budget = budget - size
        elseif size > #TOOL_RESULT_PLACEHOLDER then
          block.content = TOOL_RESULT_PLACEHOLDER
          collapsed = true
        end
      end
    end
  end
  return collapsed
end

--- A copy of {messages} ready to summarize.
function M.for_summary(messages)
  local stripped = {}
  for _, message in ipairs(messages) do
    local copy = table.clone(message)
    copy.content = {}
    for _, block in ipairs(message.content) do
      table.insert(copy.content, table.clone(block))
    end
    table.insert(stripped, copy)
  end
  M.remove_orphaned_tool_results(stripped)
  for _, message in ipairs(stripped) do
    local content = {}
    for _, block in ipairs(message.content) do
      if block.type == "image" then
        table.insert(content, { type = "text", text = IMAGE_PLACEHOLDER })
      elseif not is_thinking(block) then
        table.insert(content, block)
      end
    end
    message.content = content
  end
  M.collapse_tool_results(stripped, TOOL_RESULT_BUDGET)
  return stripped
end

local function starts_with_assistant(messages)
  return #messages > 0 and messages[1].role == "assistant"
end

--- Drops the oldest round of {messages} in place: the first user message
--- with the reply after it, then any assistant messages left at the start.
function M.drop_oldest_round(messages)
  if #messages == 0 then
    return messages
  end
  local removed = table.remove(messages, 1)
  if removed.role == "user" and starts_with_assistant(messages) then
    table.remove(messages, 1)
  end
  M.remove_orphaned_tool_results(messages)
  while starts_with_assistant(messages) do
    table.remove(messages, 1)
    M.remove_orphaned_tool_results(messages)
  end
  return messages
end

return M
