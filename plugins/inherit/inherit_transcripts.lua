-- Converts another harness's transcript into the messages that
-- `makima.session.import` takes, which are
-- `{ role = "user"|"assistant", content = [blocks] }` where a block is
-- `{type="text",text=...}`, `{type="thinking",thinking=...}`,
-- `{type="tool_use",id=...,name=...,input=...}` or
-- `{type="tool_result",tool_use_id=...,content=...,is_error=...}`.
--
-- The converters below produce exactly that shape. Anything a source cannot
-- express is dropped rather than guessed, because one malformed message makes
-- the import refuse the whole transcript.

local M = {}

local MAX_TEXT_BYTES = 200 * 1024
-- The result of a call the transcript never answered.
M.NO_RESULT = "(no result was recorded)"
-- What Codex puts in the user's turn besides what the user typed.
local CODEX_INJECTED = { "<environment_context>", "<user_instructions>", "# AGENTS.md instructions" }
local TITLE_BYTES = 60
-- Call ids every provider takes: Anthropic's pattern, and OpenAI's length.
local MAX_CALL_ID_BYTES = 64
local CALL_ID_FALLBACK = "call"
-- A number of seconds this large is a date thousands of years away, so a
-- source that writes one means milliseconds.
local MILLIS_FROM = 1e11
local DAY_SECS = 86400
-- Days from 0000-03-01 to 1970-01-01, and in one 400-year cycle.
local EPOCH_DAYS = 719468
local ERA_DAYS = 146097

-- {text} cut to at most {max_bytes} without splitting a character.
local function cut(text, max_bytes)
  if #text <= max_bytes then
    return text
  end
  while max_bytes > 0 do
    local next_byte = text:byte(max_bytes + 1)
    if next_byte < 0x80 or next_byte >= 0xC0 then
      break
    end
    max_bytes -= 1
  end
  return text:sub(1, max_bytes)
end

local function clip(text)
  if type(text) ~= "string" then
    return nil
  end
  if #text <= MAX_TEXT_BYTES then
    return text
  end
  return cut(text, MAX_TEXT_BYTES) .. "\n… (truncated)"
end

-- Every harness mostly stores content as a block array, but a few records
-- (oh-my-pi's older messages, Continue's assistant turns) keep a plain string.
-- Normalizing here keeps every converter from needing its own string branch.
local function content_list(content)
  if type(content) == "string" then
    return { { type = "text", text = content } }
  end
  if type(content) == "table" then
    return content
  end
  return {}
end

-- Unix seconds of an ISO 8601 time such as `2025-06-01T12:34:56.789Z`, or of
-- a number, which sources write in seconds or milliseconds.
function M.unix_seconds(value)
  if type(value) == "number" then
    return math.floor(value >= MILLIS_FROM and value / 1000 or value)
  end
  if type(value) ~= "string" then
    return nil
  end
  local year, month, day, hour, min, sec, zone =
    value:match("^(%d%d%d%d)-(%d%d)-(%d%d)[Tt ](%d%d):(%d%d):(%d%d)%.?%d*(.*)$")
  if not year then
    return nil
  end
  local offset = 0
  if zone ~= "" and zone ~= "Z" and zone ~= "z" then
    local sign, zone_hours, zone_mins = zone:match("^([+-])(%d%d):?(%d%d)$")
    if not sign then
      return nil
    end
    offset = (tonumber(zone_hours) * 3600 + tonumber(zone_mins) * 60) * (sign == "-" and -1 or 1)
  end
  -- Howard Hinnant's days_from_civil, with years that begin in March.
  local y, m = tonumber(year), tonumber(month)
  if m <= 2 then
    y -= 1
  end
  local era = y // 400
  local year_of_era = y - era * 400
  local day_of_year = (153 * ((m + 9) % 12) + 2) // 5 + tonumber(day) - 1
  local day_of_era = year_of_era * 365 + year_of_era // 4 - year_of_era // 100 + day_of_year
  local days = era * ERA_DAYS + day_of_era - EPOCH_DAYS
  return days * DAY_SECS + tonumber(hour) * 3600 + tonumber(min) * 60 + tonumber(sec) - offset
end

-- Widens {span} to the time {value} names, if it names one.
local function note_time(span, value)
  local secs = M.unix_seconds(value)
  if secs then
    span.started_at = math.min(span.started_at or secs, secs)
    span.ended_at = math.max(span.ended_at or secs, secs)
  end
end

local function decode_jsonl(text)
  local out = {}
  for line in text:gmatch("([^\n]*)\n?") do
    if line ~= "" then
      local ok, value = pcall(makima.json.decode, line)
      if ok and type(value) == "table" then
        out[#out + 1] = value
      end
    end
  end
  return out
end

local function text_block(text)
  local clipped = clip(text)
  return clipped and { type = "text", text = clipped } or nil
end

-- Appends one turn after dropping empty blocks. `answer_calls` puts the turns
-- that carry calls and results into the shape a model takes.
local function push_message(messages, role, blocks)
  local kept = {}
  for _, block in ipairs(blocks or {}) do
    if block then
      kept[#kept + 1] = block
    end
  end
  if #kept > 0 then
    messages[#messages + 1] = { role = role, content = kept }
  end
end

local function answers_all(assistant, answered)
  for _, block in ipairs(assistant.content) do
    if block.type == "tool_use" and not answered[block.id] then
      return false
    end
  end
  return true
end

-- Gives each call id in {messages} a form every provider takes, the same for a
-- call and its result: oh-my-pi writes `<call_id>|<item_id>`, which Anthropic
-- refuses. Different ids stay different.
local function provider_ids(messages)
  local mapped, taken = {}, {}
  local function map(id)
    id = tostring(id)
    if mapped[id] then
      return mapped[id]
    end
    local base = id:gsub("[^%w_%-]", "_"):sub(1, MAX_CALL_ID_BYTES)
    base = base ~= "" and base or CALL_ID_FALLBACK
    local candidate, n = base, 1
    while taken[candidate] do
      n += 1
      local suffix = "_" .. n
      candidate = base:sub(1, MAX_CALL_ID_BYTES - #suffix) .. suffix
    end
    mapped[id], taken[candidate] = candidate, true
    return candidate
  end
  for _, message in ipairs(messages) do
    for _, block in ipairs(message.content) do
      if block.type == "tool_use" then
        block.id = map(block.id)
      elseif block.type == "tool_result" then
        block.tool_use_id = map(block.tool_use_id)
      end
    end
  end
end

-- {messages} as a model takes them: each assistant message with calls is
-- followed by a user message with a result for every one of them, in their
-- order. Sources write parallel calls as a record each, with the results
-- before, between or after them, so assistant messages in a row become one,
-- until a user turn or the last missing result ends it. A result that answers
-- no call is dropped, and a call without one gets `NO_RESULT`.
function M.answer_calls(messages)
  provider_ids(messages)
  local results = {}
  for _, message in ipairs(messages) do
    for _, block in ipairs(message.content) do
      if block.type == "tool_result" and results[block.tool_use_id] == nil then
        results[block.tool_use_id] = block
      end
    end
  end
  local out, called, answered = {}, {}, {}
  local open
  local function close()
    local answers = {}
    for _, block in ipairs(open and open.content or {}) do
      if block.type == "tool_use" then
        answers[#answers + 1] = results[block.id]
          or { type = "tool_result", tool_use_id = block.id, content = M.NO_RESULT, is_error = true }
      end
    end
    push_message(out, "user", answers)
    open = nil
  end
  for _, message in ipairs(messages) do
    if message.role == "assistant" then
      local kept = {}
      for _, block in ipairs(message.content) do
        if block.type ~= "tool_use" or not called[block.id] then
          if block.type == "tool_use" then
            called[block.id] = true
          end
          kept[#kept + 1] = block
        end
      end
      if #kept > 0 and open then
        table.move(kept, 1, #kept, #open.content + 1, open.content)
      elseif #kept > 0 then
        open = { role = "assistant", content = kept }
        out[#out + 1] = open
      end
    else
      local said = {}
      for _, block in ipairs(message.content) do
        if block.type == "tool_result" then
          answered[block.tool_use_id] = true
        else
          said[#said + 1] = block
        end
      end
      if open and (#said > 0 or answers_all(open, answered)) then
        close()
      end
      push_message(out, message.role, said)
    end
  end
  close()
  return out
end

-- The records on the branch a Claude Code chat was on last, or nil for a
-- transcript without parent links. Going back to an earlier prompt leaves the
-- turns it replaced in the file, beside the new ones with the same parent, so
-- only the links from the last turn back say which still count. A compaction
-- begins a new chain, whose `logicalParentUuid` leads on to the old one.
local function claude_branch(records)
  local by_uuid, leaf = {}, nil
  for _, record in ipairs(records) do
    if type(record.uuid) == "string" then
      by_uuid[record.uuid] = record
      if (record.type == "user" or record.type == "assistant") and record.isSidechain ~= true then
        leaf = record
      end
    end
  end
  if not leaf then
    return nil
  end
  local branch, current = {}, leaf
  while current and not branch[current] do
    branch[current] = true
    local parent = current.parentUuid
    current = by_uuid[type(parent) == "string" and parent or current.logicalParentUuid]
  end
  return branch
end

-- Claude Code: records carry `message.content` arrays with Anthropic block
-- shapes, so most blocks pass through unchanged.
function M.claude(text)
  local messages = {}
  local title
  local cwd
  local span = {}
  local records = decode_jsonl(text)
  local branch = claude_branch(records)
  for _, record in ipairs(records) do
    note_time(span, record.timestamp)
    -- The first record that names the directory wins. Messages carry it too,
    -- so this is read before the type dispatch rather than as a branch of it.
    if not cwd and type(record.cwd) == "string" then
      cwd = record.cwd
    end
    if record.type == "custom-title" then
      title = record.customTitle
    elseif record.type == "ai-title" and not title then
      title = record.aiTitle
    elseif
      (record.type == "user" or record.type == "assistant")
      and record.isSidechain ~= true
      and record.isMeta ~= true
      and not (branch and record.uuid and not branch[record])
      and type(record.message) == "table"
    then
      local content = record.message.content
      local blocks = {}
      if type(content) == "string" then
        blocks[1] = text_block(content)
      elseif type(content) == "table" then
        for _, block in ipairs(content) do
          if type(block) == "table" then
            if block.type == "text" then
              blocks[#blocks + 1] = text_block(block.text)
            elseif block.type == "thinking" then
              blocks[#blocks + 1] = { type = "thinking", thinking = clip(block.thinking) or "" }
            elseif block.type == "tool_use" and block.id and block.name then
              blocks[#blocks + 1] = {
                type = "tool_use",
                id = block.id,
                name = block.name,
                input = block.input or {},
              }
            elseif block.type == "tool_result" and block.tool_use_id then
              local result = block.content
              if type(result) == "table" then
                local parts = {}
                for _, part in ipairs(result) do
                  if type(part) == "table" and part.type == "text" then
                    parts[#parts + 1] = part.text
                  end
                end
                result = table.concat(parts, "\n")
              end
              blocks[#blocks + 1] = {
                type = "tool_result",
                tool_use_id = block.tool_use_id,
                content = clip(result) or "",
                is_error = block.is_error == true,
              }
            end
          end
        end
      end
      push_message(messages, record.type, blocks)
    end
  end
  return { messages = messages, title = title, cwd = cwd, started_at = span.started_at, ended_at = span.ended_at }
end

local function codex_injected(text)
  for _, prefix in ipairs(CODEX_INJECTED) do
    if text:sub(1, #prefix) == prefix then
      return true
    end
  end
  return false
end

-- Codex rollouts interleave `response_item` and `event_msg` records. The
-- response items carry the canonical turns (user text, assistant text,
-- function calls and outputs). Older rollouts write each prompt as both, so a
-- prompt of an event counts only when no response item had one. Developer
-- messages and the context Codex adds to a user turn are Codex's own. A turn
-- begins with the `user_message` event, or with its prompt item just before,
-- and `thread_rolled_back` takes back the last `num_turns` of them.
function M.codex(text)
  local messages = {}
  local title
  local cwd
  local span = {}
  local item_prompts = false
  local event_prompts = {}
  local turn_starts = {}
  local prompt_item_at
  for _, record in ipairs(decode_jsonl(text)) do
    note_time(span, record.timestamp)
    local payload = record.payload
    if record.type == "session_meta" and type(payload) == "table" then
      title = title or payload.title
      cwd = cwd or payload.cwd
    elseif record.type == "response_item" and type(payload) == "table" then
      if payload.type == "message" and (payload.role == "user" or payload.role == "assistant") then
        local parts = {}
        for _, item in ipairs(payload.content or {}) do
          if
            type(item) == "table"
            and (item.type == "input_text" or item.type == "output_text" or item.type == "text")
            and type(item.text) == "string"
            and not (payload.role == "user" and codex_injected(item.text))
          then
            parts[#parts + 1] = item.text
          end
        end
        if #parts > 0 then
          item_prompts = item_prompts or payload.role == "user"
          push_message(messages, payload.role, { text_block(table.concat(parts, "\n")) })
          if payload.role == "user" then
            prompt_item_at = prompt_item_at or #messages
          else
            prompt_item_at = nil
          end
        end
      elseif payload.type == "function_call" or payload.type == "custom_tool_call" then
        prompt_item_at = nil
        local id = payload.call_id or payload.id
        if id and payload.name then
          local input = payload.arguments or payload.input
          if type(input) == "string" then
            local ok, decoded = pcall(makima.json.decode, input)
            input = ok and decoded or { input = input }
          end
          push_message(messages, "assistant", {
            { type = "tool_use", id = id, name = payload.name, input = type(input) == "table" and input or {} },
          })
        end
      elseif payload.type == "function_call_output" or payload.type == "custom_tool_call_output" then
        local id = payload.call_id or payload.id
        if id then
          push_message(messages, "user", {
            { type = "tool_result", tool_use_id = id, content = clip(payload.output) or "", is_error = false },
          })
        end
      end
    elseif record.type == "event_msg" and type(payload) == "table" and payload.type == "user_message" then
      turn_starts[#turn_starts + 1] = prompt_item_at or #messages + 1
      prompt_item_at = nil
      push_message(messages, "user", { text_block(payload.message) })
      event_prompts[messages[#messages]] = true
    elseif record.type == "event_msg" and type(payload) == "table" and payload.type == "thread_rolled_back" then
      local turns = tonumber(payload.num_turns) or 0
      if turns > 0 and #turn_starts > 0 then
        local first = math.max(1, #turn_starts - turns + 1)
        for i = #messages, turn_starts[first], -1 do
          messages[i] = nil
        end
        for i = #turn_starts, first, -1 do
          turn_starts[i] = nil
        end
      end
      prompt_item_at = nil
    end
  end
  if item_prompts then
    local kept = {}
    for _, message in ipairs(messages) do
      if not event_prompts[message] then
        kept[#kept + 1] = message
      end
    end
    messages = kept
  end
  return { messages = messages, title = title, cwd = cwd, started_at = span.started_at, ended_at = span.ended_at }
end

-- oh-my-pi rollouts already use the canonical block shape under `message`.
-- A tool result travels in a message whose `role` is `toolResult`, which
-- makima has no role for: it becomes a user turn holding a tool_result block,
-- the same shape Claude Code writes. Other roles, such as `developer`, are
-- oh-my-pi's own.
local OMP_ROLES = { user = "user", assistant = "assistant", toolResult = "user" }

function M.omp(text)
  local messages = {}
  local title
  local cwd
  local span = {}
  for _, record in ipairs(decode_jsonl(text)) do
    note_time(span, record.timestamp)
    if record.type == "session" then
      title = record.title
      cwd = record.cwd
    elseif record.type == "title" and not title then
      title = record.title
    elseif record.type == "message" and type(record.message) == "table" and OMP_ROLES[record.message.role] then
      local message = record.message
      local role = message.role
      local blocks = {}
      for _, block in ipairs(content_list(message.content)) do
        if type(block) == "table" then
          if block.type == "text" then
            blocks[#blocks + 1] = text_block(block.text)
          elseif block.type == "thinking" then
            blocks[#blocks + 1] = { type = "thinking", thinking = clip(block.thinking) or "" }
          elseif block.type == "toolCall" and block.id and block.name then
            blocks[#blocks + 1] = {
              type = "tool_use",
              id = block.id,
              name = block.name,
              input = block.arguments or {},
            }
          end
        end
      end
      if role == "toolResult" then
        local parts = {}
        for _, block in ipairs(blocks) do
          parts[#parts + 1] = block.text
        end
        blocks = {
          {
            type = "tool_result",
            tool_use_id = message.toolCallId or "",
            content = clip(table.concat(parts, "\n")),
            is_error = message.isError == true,
          },
        }
      end
      push_message(messages, OMP_ROLES[role], blocks)
    end
  end
  return { messages = messages, title = title, cwd = cwd, started_at = span.started_at, ended_at = span.ended_at }
end

-- What Gemini CLI wrote as text: a string, or since v0.28 a list of parts.
local function gemini_text(content)
  if type(content) ~= "table" then
    return content
  end
  local parts = {}
  for _, part in ipairs(content) do
    if type(part) == "table" and type(part.text) == "string" then
      parts[#parts + 1] = part.text
    end
  end
  return table.concat(parts)
end

-- The chat a Gemini CLI `.jsonl` log holds, as the CLI replays it: a first
-- record and `$set` with what the chat is, a record for each message that a
-- later one with its id replaces, `$patch` for changes to messages, and
-- `$rewindTo`, which drops a message and all after it.
local function gemini_log(text)
  local chat, order, by_id = {}, {}, {}
  local function put(message)
    if by_id[message.id] == nil then
      order[#order + 1] = message.id
    end
    by_id[message.id] = message
  end
  local function keep(ids)
    order = {}
    for _, id in ipairs(ids) do
      if by_id[id] ~= nil then
        order[#order + 1] = id
      end
    end
  end
  local function patch(change)
    local message = type(change) == "table" and by_id[change.id]
    if not message then
      return
    end
    if change.content ~= nil then
      message.content = change.content
    end
    for _, call_change in ipairs(type(change.toolCalls) == "table" and change.toolCalls or {}) do
      for _, call in ipairs(type(message.toolCalls) == "table" and message.toolCalls or {}) do
        if type(call_change) == "table" and call.id == call_change.id and call_change.result ~= nil then
          call.result = call_change.result
        end
      end
    end
  end
  for _, record in ipairs(decode_jsonl(text)) do
    local changes = record["$patch"]
    if type(record["$rewindTo"]) == "string" then
      local kept = {}
      for _, id in ipairs(order) do
        if id == record["$rewindTo"] then
          break
        end
        kept[#kept + 1] = id
      end
      keep(#kept < #order and kept or {})
    elseif type(changes) == "table" then
      patch(changes)
      for _, change in ipairs(type(changes.updates) == "table" and changes.updates or {}) do
        patch(change)
      end
      for _, id in ipairs(type(changes.removeIds) == "table" and changes.removeIds or {}) do
        by_id[id] = nil
      end
      if type(changes.orderIds) == "table" then
        local listed, rest = {}, {}
        for _, id in ipairs(changes.orderIds) do
          listed[id] = true
        end
        for _, id in ipairs(order) do
          if not listed[id] then
            rest[#rest + 1] = id
          end
        end
        table.move(changes.orderIds, 1, #changes.orderIds, #rest + 1, rest)
        keep(rest)
      else
        keep(order)
      end
    elseif type(record.id) == "string" then
      put(record)
    else
      local set = type(record["$set"]) == "table" and record["$set"] or record
      for key, value in pairs(set) do
        if key == "messages" and type(value) == "table" then
          order, by_id = {}, {}
          for _, message in ipairs(value) do
            if type(message) == "table" and type(message.id) == "string" then
              put(message)
            end
          end
        elseif key ~= "messages" then
          chat[key] = value
        end
      end
    end
  end
  chat.messages = {}
  for _, id in ipairs(order) do
    chat.messages[#chat.messages + 1] = by_id[id]
  end
  return chat
end

-- The text of a Gemini tool call's result: the `functionResponse` parts it
-- sent back to the model, else what the CLI showed.
local function gemini_result(call)
  local parts = {}
  for _, part in ipairs(type(call.result) == "table" and call.result or {}) do
    local response = type(part) == "table" and type(part.functionResponse) == "table" and part.functionResponse.response
    if type(response) == "table" then
      local value = response.output or response.error
      if type(value) == "string" then
        parts[#parts + 1] = value
      elseif value ~= nil then
        parts[#parts + 1] = makima.json.encode(value)
      end
    end
  end
  if #parts == 0 and type(call.resultDisplay) == "string" then
    parts[1] = call.resultDisplay
  end
  return #parts > 0 and table.concat(parts, "\n") or nil
end

-- Gemini CLI chats: a flat `messages` array, role in `type`, which older
-- versions wrote as one JSON document and v0.39 on as a `.jsonl` log. A reply
-- holds its tool calls with their results. `info`, `warning` and `error`
-- messages are the CLI's own.
function M.gemini(text)
  local ok, data = pcall(makima.json.decode, text)
  if not ok or type(data) ~= "table" or type(data.messages) ~= "table" then
    data = gemini_log(text)
  end
  local messages = {}
  local span = {}
  note_time(span, data.startTime)
  note_time(span, data.lastUpdated)
  for _, message in ipairs(data.messages) do
    if type(message) == "table" and (message.type == "user" or message.type == "gemini") then
      note_time(span, message.timestamp)
      local blocks, results = {}, {}
      if message.type == "gemini" then
        for _, thought in ipairs(message.thoughts or {}) do
          if type(thought) == "table" then
            blocks[#blocks + 1] = { type = "thinking", thinking = clip(thought.description) or "" }
          end
        end
        blocks[#blocks + 1] = text_block(gemini_text(message.content))
        for _, call in ipairs(message.toolCalls or {}) do
          if type(call) == "table" and call.id and call.name then
            blocks[#blocks + 1] = { type = "tool_use", id = call.id, name = call.name, input = call.args or {} }
            local result = gemini_result(call)
            results[#results + 1] = result
              and {
                type = "tool_result",
                tool_use_id = call.id,
                content = clip(result),
                is_error = call.status == "error" or call.status == "cancelled",
              }
          end
        end
      else
        blocks[1] = text_block(gemini_text(message.content))
      end
      push_message(messages, message.type == "gemini" and "assistant" or "user", blocks)
      push_message(messages, "user", results)
    end
  end
  return { messages = messages, started_at = span.started_at, ended_at = span.ended_at }
end

-- Continue's session files keep a `history` array of `{ message = ... }`.
function M.continue(text)
  local ok, data = pcall(makima.json.decode, text)
  if not ok or type(data) ~= "table" or type(data.history) ~= "table" then
    return { messages = {}, title = type(data) == "table" and data.title or nil }
  end
  local messages = {}
  for _, entry in ipairs(data.history) do
    local message = type(entry) == "table" and entry.message or nil
    if type(message) == "table" then
      local blocks = {}
      if type(message.content) == "string" then
        blocks[1] = text_block(message.content)
      else
        for _, block in ipairs(message.content or {}) do
          if type(block) == "table" and block.type == "text" then
            blocks[#blocks + 1] = text_block(block.text)
          end
        end
      end
      push_message(messages, message.role == "assistant" and "assistant" or "user", blocks)
    end
  end
  return { messages = messages, title = data.title, cwd = data.workspaceDirectory }
end

-- Cline keeps a UI event log; user turns and assistant text are enough for a
-- readable transcript, tool chatter is left out on purpose.
function M.cline(text)
  local ok, data = pcall(makima.json.decode, text)
  if not ok or type(data) ~= "table" then
    return { messages = {} }
  end
  local messages = {}
  local title
  local cwd
  local span = {}
  for _, event in ipairs(data) do
    if type(event) == "table" then
      note_time(span, event.ts)
    end
    if type(event) == "table" and type(event.text) == "string" then
      if event.type == "say" and event.say == "task" then
        title = title or event.text
        push_message(messages, "user", { text_block(event.text) })
      elseif event.type == "say" and event.say == "text" then
        push_message(messages, "assistant", { text_block(event.text) })
      elseif event.type == "say" and event.say == "user_feedback" then
        push_message(messages, "user", { text_block(event.text) })
      elseif event.type == "say" and event.say == "api_req_started" and not cwd then
        -- The environment block is embedded in the request text, not a field.
        cwd = event.text:match("Current Working Directory %(([^%)]+)%)")
      end
    end
  end
  return { messages = messages, title = title, cwd = cwd, started_at = span.started_at, ended_at = span.ended_at }
end

-- Copilot Chat sessions are an operation log: kind 0 is the base state, kind 1
-- sets a key at a path, kind 2 appends a value at a path. Replaying them
-- rebuilds each request's `message` and `response` array. JSON numbers arrive
-- as floats, and Lua treats `t[0]` and `t[1]` as different keys, so a path
-- segment is only used as an index when it is a whole number.
-- Copilot's path indexes are 0-based (requests[0] is the first request) and
-- Lua's are 1-based, so a whole-number segment is shifted by one.
local function array_index(key)
  local n = tonumber(key)
  if n and n >= 0 and n == math.floor(n) then
    return n + 1
  end
  return nil
end

local function key_of(table_value, key)
  local index = type(table_value) == "table" and array_index(key)
  return index or key
end

local function walk(root, path)
  local current = root
  for i = 1, #path do
    current = current[key_of(current, path[i])]
    if type(current) ~= "table" then
      return nil
    end
  end
  return current
end

local function set_at(root, path, value)
  local parent = walk(root, { table.unpack(path, 1, #path - 1) })
  if parent then
    parent[key_of(parent, path[#path])] = value
  end
end

-- A kind-2 write appends its value at the path. When the value is itself an
-- array (Copilot writes `k:["requests"], v:[...request...]`), each element is
-- appended, which is how a new request enters the log. A missing slot becomes
-- a fresh array rather than being dropped, since the first write to a path can
-- arrive before anything has created it.
local function append_at(root, path, value)
  local parent = walk(root, { table.unpack(path, 1, #path - 1) })
  if not parent then
    return
  end
  local key = key_of(parent, path[#path])
  local list = parent[key]
  if type(list) ~= "table" then
    list = {}
    parent[key] = list
  end
  if type(value) == "table" then
    for _, item in ipairs(value) do
      list[#list + 1] = item
    end
  else
    list[#list + 1] = value
  end
end

function M.copilot(text)
  local state
  for _, record in ipairs(decode_jsonl(text)) do
    local kind = record.kind
    if kind == 0 then
      state = record.v
    elseif type(record.k) == "table" and state then
      if kind == 2 then
        append_at(state, record.k, record.v)
      else
        set_at(state, record.k, record.v)
      end
    end
  end
  if type(state) ~= "table" then
    return { messages = {} }
  end
  local messages = {}
  local title = state.customTitle
  local span = {}
  note_time(span, state.creationDate)
  for _, request in ipairs(state.requests or {}) do
    if type(request) == "table" then
      note_time(span, request.timestamp)
      local prompt = type(request.message) == "table" and request.message.text
      push_message(messages, "user", { text_block(prompt) })
      -- What the model says after a call is a reply of its own, after the
      -- results.
      local blocks, results = {}, {}
      local function said()
        if #results > 0 then
          push_message(messages, "assistant", blocks)
          push_message(messages, "user", results)
          blocks, results = {}, {}
        end
      end
      for _, item in ipairs(request.response or {}) do
        if type(item) == "table" then
          if item.kind == "thinking" then
            said()
            blocks[#blocks + 1] = { type = "thinking", thinking = clip(item.value) or "" }
          elseif item.kind == "toolInvocationSerialized" and item.toolCallId then
            local label = item.invocationMessage
            if type(label) == "table" then
              label = label.value
            end
            blocks[#blocks + 1] = {
              type = "tool_use",
              id = item.toolCallId,
              name = item.toolId or "tool",
              input = { description = clip(label) or "" },
            }
            -- Copilot keeps what a call did only as the line it shows.
            local done = item.pastTenseMessage
            if type(done) == "table" then
              done = done.value
            end
            results[#results + 1] = {
              type = "tool_result",
              tool_use_id = item.toolCallId,
              content = clip(done) or M.NO_RESULT,
              is_error = false,
            }
          elseif item.kind == nil and type(item.value) == "string" then
            said()
            blocks[#blocks + 1] = text_block(item.value)
          end
        end
      end
      push_message(messages, "assistant", blocks)
      push_message(messages, "user", results)
    end
  end
  return { messages = messages, title = title, started_at = span.started_at, ended_at = span.ended_at }
end

M.CONVERTERS = {
  claude = M.claude,
  codex = M.codex,
  omp = M.omp,
  gemini = M.gemini,
  continue = M.continue,
  cline = M.cline,
  copilot = M.copilot,
}
for source, convert in pairs(M.CONVERTERS) do
  local function answered(text)
    local converted = convert(text)
    converted.messages = M.answer_calls(converted.messages)
    return converted
  end
  M.CONVERTERS[source] = answered
  M[source] = answered
end

-- The name a session list shows: the transcript's own title, else the first
-- user text, collapsed onto one line. Nil when the transcript has neither.
function M.title(converted)
  local title = converted.title
  if type(title) ~= "string" or title:match("^%s*$") then
    title = nil
    for _, message in ipairs(converted.messages or {}) do
      if message.role == "user" then
        for _, block in ipairs(message.content or {}) do
          if block.type == "text" and block.text ~= "" then
            title = block.text
            break
          end
        end
      end
      if title then
        break
      end
    end
  end
  if type(title) ~= "string" then
    return nil
  end
  local one_line = title:gsub("%s+", " "):match("^%s*(.-)%s*$")
  return one_line ~= "" and cut(one_line, TITLE_BYTES) or nil
end

-- The title an import would give a transcript, from a prefix of its text. A
-- line-oriented source loses only the last line, which may be incomplete; a
-- JSON source longer than the prefix does not parse and has no title.
function M.preview_title(source, head)
  local convert = M.CONVERTERS[source]
  if not convert then
    return nil
  end
  local ok, converted = pcall(convert, head)
  if not ok or type(converted) ~= "table" then
    return nil
  end
  return M.title(converted)
end

-- The directory a transcript names, from a prefix of its text.
function M.recorded_cwd(source, head)
  if source == "cline" then
    -- One JSON array, so a prefix does not parse. The path sits in JSON inside
    -- JSON, which leaves runs of backslashes on Windows.
    local dir = head:match("Current Working Directory %(([^%)]+)%)")
    return dir and (dir:gsub("\\+", "/"))
  end
  for line in head:gmatch("[^\n]+") do
    local ok, record = pcall(makima.json.decode, line)
    if ok and type(record) == "table" then
      local dir = record.cwd or (type(record.payload) == "table" and record.payload.cwd)
      if type(dir) == "string" then
        return dir
      end
    end
  end
  return nil
end

return M
