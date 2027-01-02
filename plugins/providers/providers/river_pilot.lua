-- River Pilot: delegates each Makima conversation step to one local River
-- Pilot thread through the `river-pilot cli` interface. River Pilot runs its
-- own agent loop and tools; Makima keeps the conversation mapping and prompt.

local thinking = require("providers.thinking")

local M = {}

local CONTRACT = makima.api.provider_contract()
local MANUAL_DELIVERY = CONTRACT.delivery.manual
local RETRY = CONTRACT.retry

M.ID = "river-pilot"
M.STATE_DIR = "river-pilot"
M.CACHE_FILE = "river-pilot-models.json"
M.RECORDS_DIR = "conversations"
M.DEFAULT_COMMAND = "river-pilot"
M.DAEMON_COMMAND = "river-pilot-daemon"
M.DEFAULT_TIMEOUT = 1800
M.PROBE_TIMEOUT = 30
M.PROBE_TTL_SECS = 60
M.TITLE_LIMIT = 80
M.THREAD_INSTRUCTIONS_LIMIT = 32768
M.POLL_INTERVAL_MS = 1000
M.NOT_INSTALLED = "River Pilot is not installed"

local SETUP_TIMEOUT = 60
local RESUME_TEXT = "Continue from where the checkpoint ends."
local CONTINUE_TEXT = "Continue."
local TITLE_DEFAULT = "Makima thread"
local RATE_LIMIT_STATUS = 429
local OVERLOADED_STATUS = 529
local TRANSIENT_STATUS = 503
local CHECKPOINT_OPEN = "<conversation-checkpoint>\n"
  .. "The following is conversation history from Makima that you have not seen. "
  .. "Treat it as prior conversation, not a new request. "
  .. "Continue with the user messages after this checkpoint.\n"
local CHECKPOINT_CLOSE = "\n</conversation-checkpoint>"
local RATE_LIMIT_WORDS = {
  "too many requests",
  "rate limit",
  "rate-limit",
  "model service is busy",
  "is busy for",
  "try again shortly",
}
local OVERLOADED_WORDS = { "overloaded" }
local TRANSIENT_WORDS = {
  "temporarily unavailable",
  "service unavailable",
  "internal server error",
  "bad gateway",
  "gateway timeout",
}
local TIMEOUT_WORDS = { "timed out", "timeout" }
local CONNECT_WORDS = {
  "connection refused",
  "could not connect",
  "failed to connect",
  "unreachable",
  "no route to host",
  "name or service not known",
}

function M.spawn(argv, opts)
  return makima.process.spawn(argv, opts)
end

function M.sleep(ms)
  return makima.async.sleep(ms)
end

local function hex_digest(text)
  return (makima.crypto.sha256(text):gsub(".", function(byte)
    return string.format("%02x", byte:byte())
  end))
end

function M.uuid(seed)
  local digest = hex_digest(seed)
  local variant = string.format("%x", 8 + tonumber(digest:sub(17, 17), 16) % 4)
  return string.format(
    "%s-%s-4%s-%s%s-%s",
    digest:sub(1, 8),
    digest:sub(9, 12),
    digest:sub(14, 16),
    variant,
    digest:sub(18, 20),
    digest:sub(21, 32)
  )
end

function M.operation_key(operation_id, attempt)
  local seed = tostring(operation_id)
  attempt = tonumber(attempt) or 0
  if attempt > 0 then
    seed = seed .. "\0" .. tostring(attempt)
  end
  return "makima-" .. hex_digest(seed)
end

function M.cache_path(file)
  local dir = makima.env.cache_dir()
  return dir and makima.fs.joinpath(dir, file)
end

local function state_path(...)
  local dir = makima.env.state_dir()
  return dir and makima.fs.joinpath(dir, M.STATE_DIR, ...)
end

local function dialect_for(efforts)
  return { supported = #efforts > 0 and efforts or nil }
end

function M.find_command(config)
  local configured = type(config) == "table"
    and type(config.command) == "string"
    and config.command ~= ""
    and config.command
  if configured then
    return configured
  end
  local candidates = {}
  local uname = makima.uv.os_uname()
  if type(uname) == "table" and uname.sysname == "Windows_NT" then
    local localappdata = makima.uv.os_getenv("LOCALAPPDATA")
    if localappdata and localappdata ~= "" then
      candidates[#candidates + 1] = { makima.fs.joinpath(localappdata, "River Pilot", "river-pilot.exe"), false }
      candidates[#candidates + 1] = {
        makima.fs.joinpath(localappdata, "River Pilot", "river-pilot-daemon.exe"),
        false,
      }
    end
    candidates[#candidates + 1] = { M.DEFAULT_COMMAND, true }
    candidates[#candidates + 1] = { M.DAEMON_COMMAND, true }
  else
    candidates[#candidates + 1] = { M.DEFAULT_COMMAND, true }
    candidates[#candidates + 1] = { M.DAEMON_COMMAND, true }
    local home = makima.uv.os_getenv("HOME")
    if home and home ~= "" then
      candidates[#candidates + 1] = { makima.fs.joinpath(home, ".local", "bin", "river-pilot"), false }
      candidates[#candidates + 1] = {
        makima.fs.joinpath(home, ".local", "share", "river-pilot", "daemon", "current", "river-pilot-daemon"),
        false,
      }
    end
    candidates[#candidates + 1] = { "/Applications/River Pilot.app/Contents/MacOS/river-pilot", false }
  end
  for _, candidate in ipairs(candidates) do
    local path, on_path = candidate[1], candidate[2]
    if on_path then
      if makima.fn.executable(path) == 0 then
        return path
      end
    elseif makima.fs.metadata(path) ~= nil then
      return path
    end
  end
  return nil, M.NOT_INSTALLED
end

local function last_nonempty_line(text)
  local found
  for line in (text or ""):gmatch("[^\r\n]+") do
    if line:match("%S") then
      found = line
    end
  end
  return found
end

local function parse_output(lines)
  for i = #lines, 1, -1 do
    local line = lines[i]:match("^%s*(.-)%s*$")
    if line ~= "" then
      local ok, value = pcall(makima.json.decode, line)
      return ok and value or nil
    end
  end
  return nil
end

function M.run(ctx, command, args, stdin, timeout)
  local argv = { command, "cli" }
  for i, arg in ipairs(args) do
    argv[#argv + 1] = arg
  end
  local proc, spawn_err = M.spawn(argv, { owner = "task" })
  if not proc then
    return nil, { kind = "spawn", message = "could not start River Pilot: " .. tostring(spawn_err), retry = RETRY.none }
  end
  if stdin ~= nil then
    local ok, write_err = proc:write(stdin)
    if not ok then
      proc:kill()
      return nil, { message = "could not write to River Pilot: " .. tostring(write_err), retry = RETRY.none }
    end
  end
  proc:close_stdin()
  local lines = {}
  while true do
    local line, read_err = proc:read_line(timeout)
    if read_err then
      proc:kill()
      return nil, { kind = "timeout", message = "River Pilot timed out", retry = RETRY.timeout }
    end
    if not line then
      break
    end
    lines[#lines + 1] = line
  end
  return {
    code = proc.exit_code or 0,
    json = parse_output(lines),
    stdout = table.concat(lines, "\n"),
    stderr = proc:stderr(),
  }
end

local function has_any(text, words)
  for _, word in ipairs(words) do
    if text:find(word, 1, true) then
      return true
    end
  end
  return false
end

local function embedded_json(text)
  local pos = 1
  while true do
    local start = text:find("{", pos, true)
    if not start then
      return nil
    end
    local depth, in_string, escaped, i = 0, false, false, start
    while i <= #text do
      local char = text:sub(i, i)
      if in_string then
        if escaped then
          escaped = false
        elseif char == "\\" then
          escaped = true
        elseif char == "\"" then
          in_string = false
        end
      elseif char == "\"" then
        in_string = true
      elseif char == "{" then
        depth = depth + 1
      elseif char == "}" then
        depth = depth - 1
        if depth == 0 then
          local ok, value = pcall(makima.json.decode, text:sub(start, i))
          if ok and type(value) == "table" then
            if type(value.error) == "table"
              or type(value.error) == "string"
              or value.retryable ~= nil
              or value.code ~= nil
            then
              return value
            end
          end
          break
        end
      end
      i = i + 1
    end
    pos = start + 1
  end
end

local function retry_info(text)
  local raw = type(text) == "string" and text or ""
  local info = { text = raw, lower = raw:lower() }
  local json = embedded_json(raw)
  local detail = nil
  if type(json) == "table" then
    if type(json.error) == "table" then
      detail = json.error
    elseif json.retryable ~= nil or json.code ~= nil or type(json.message) == "string" then
      detail = json
    end
    info.status = tonumber(json.status) or tonumber(json.httpStatus) or tonumber(json.status_code)
  end
  if detail then
    if type(detail.retryable) == "boolean" then
      info.retryable = detail.retryable
    end
    if type(detail.code) == "string" then
      info.code = detail.code:lower()
    end
    if type(detail.message) == "string" then
      info.lower = info.lower .. "\n" .. detail.message:lower()
    end
    local retry_after = tonumber(detail.retry_after_seconds)
      or tonumber(detail.retry_after)
      or tonumber(detail.retryAfterSeconds)
      or tonumber(detail.retryAfter)
    if retry_after and retry_after >= 0 then
      info.retry_after = retry_after
    end
  end
  info.status = info.status or tonumber(raw:match("HTTP%s+(%d%d%d)")) or tonumber(raw:match("status%s+(%d%d%d)"))
  return info
end

-- Whether a River Pilot failure carries criteria Makima should retry: an
-- explicit `retryable` flag, a rate limit or busy model, an overloaded or
-- unavailable service, a timeout, or a connection failure. `retryable = false`
-- wins over every other clue.
function M.retryable_error(message, text)
  local info = retry_info(text or message)
  if info.retryable == false then
    return nil
  end
  local status = info.status
  local code = info.code or ""
  local rate_limit = status == RATE_LIMIT_STATUS
    or code == "model_busy"
    or code == "rate_limit"
    or code == "rate_limit_exceeded"
    or code == "too_many_requests"
    or has_any(info.lower, RATE_LIMIT_WORDS)
  local overloaded = status == OVERLOADED_STATUS
    or code == "overloaded"
    or code == "overloaded_error"
    or has_any(info.lower, OVERLOADED_WORDS)
  local timeout = code == "timeout" or code == "timed_out" or has_any(info.lower, TIMEOUT_WORDS)
  local server = (status and status >= 500 and status < 600)
    or code == "server_error"
    or code == "internal_error"
    or code == "service_unavailable"
    or has_any(info.lower, TRANSIENT_WORDS)
  local connect = not rate_limit
    and not overloaded
    and not timeout
    and not server
    and has_any(info.lower, CONNECT_WORDS)
  local retryable = info.retryable == true
    or rate_limit
    or overloaded
    or timeout
    or server
    or connect
  if not retryable then
    return nil
  end
  local error = { message = message }
  if rate_limit then
    error.status = RATE_LIMIT_STATUS
    error.retry = RETRY.rate_limit
  elseif overloaded then
    error.status = OVERLOADED_STATUS
    error.retry = RETRY.transient
  elseif server then
    error.status = (status and status >= 500 and status < 600) and status or TRANSIENT_STATUS
    error.retry = RETRY.transient
  elseif timeout then
    error.retry = RETRY.timeout
  elseif connect then
    error.retry = RETRY.connect
  else
    error.status = (status and status >= 400 and status < 600) and status or TRANSIENT_STATUS
    error.retry = RETRY.transient
  end
  if info.retry_after and error.status then
    error.retry_after = info.retry_after
  end
  return error
end

local function failure_detail(result)
  local json = result.json
  if type(json) == "table" then
    if type(json.error) == "string" and json.error ~= "" then
      return json.error
    end
    if result.code == 2 then
      local parts = {}
      if json.question ~= nil and json.question ~= makima.state.null then
        local question = type(json.question) == "string" and json.question or assert(makima.json.encode(json.question))
        parts[#parts + 1] = "question: " .. question
      end
      if json.approval ~= nil and json.approval ~= makima.state.null then
        local approval = type(json.approval) == "string" and json.approval or assert(makima.json.encode(json.approval))
        parts[#parts + 1] = "approval: " .. approval
      end
      if #parts > 0 then
        return table.concat(parts, "\n")
      end
    end
    if type(json.reply) == "string" and json.reply ~= "" then
      return json.reply
    end
  end
  local line = last_nonempty_line(result.stderr)
  if line then
    return line
  end
  return string.format("river-pilot exited with code %d", result.code)
end

function M.failure(result)
  if result.code == 0 then
    return nil
  end
  local detail = failure_detail(result)
  if result.code == 69 then
    return { message = detail, retry = RETRY.connect }
  elseif result.code == 3 then
    return { message = detail, retry = RETRY.timeout }
  elseif result.code == 70 or result.code == 64 then
    return { kind = CONTRACT.config_kind, message = detail }
  elseif result.code == 2 then
    return { message = detail, retry = RETRY.none }
  end
  local combined = table.concat({
    detail,
    type(result.stdout) == "string" and result.stdout or "",
    type(result.stderr) == "string" and result.stderr or "",
    type(result.json) == "table" and type(result.json.reply) == "string" and result.json.reply or "",
  }, "\n")
  local retryable = M.retryable_error(detail, combined)
  if retryable then
    return retryable
  end
  return { message = detail, retry = RETRY.none }
end

local probes = {}

function M.probe(ctx, config)
  local command, find_err = M.find_command(config)
  if not command then
    return { state = "missing", detail = find_err }
  end
  local now = makima.time.now().secs
  local entry = probes[command]
  if entry and entry.expires > now then
    return entry.status
  end
  local result, run_err = M.run(ctx, command, { "thread", "list", "--json" }, nil, M.PROBE_TIMEOUT)
  local status
  if run_err then
    if run_err.kind == "spawn" then
      status = { state = "missing", detail = run_err.message }
    else
      status = { state = "failed", detail = run_err.message }
    end
  elseif result.code == 0 then
    status = { state = "configured", detail = "local River Pilot daemon" }
  else
    status = { state = "failed", detail = M.failure(result).message }
  end
  probes[command] = { expires = now + M.PROBE_TTL_SECS, status = status }
  return status
end

local function read_cache(path)
  local text = path and makima.fs.metadata(path) and makima.fs.read(path)
  if not text then
    return nil
  end
  local ok, value = pcall(makima.json.decode, text)
  return ok and type(value) == "table" and value or nil
end

local function write_cache(path, value)
  if not path then
    return
  end
  local _, err = makima.fs.atomic_write(path, assert(makima.json.encode(value)))
  if err then
    makima.log.warn("river-pilot: model cache not saved: " .. tostring(err))
  end
end

function M.describe(row)
  if type(row) ~= "table" or type(row.id) ~= "string" or row.id == "" then
    return nil
  end
  local efforts = thinking.parse_levels(type(row.efforts) == "table" and row.efforts or {})
  local levels = thinking.levels(dialect_for(efforts))
  levels.max_budget = nil
  local data = { efforts = efforts }
  if type(row.model) == "string" and row.model ~= "" then
    data.name = row.model
  end
  if type(row.providerName) == "string" and row.providerName ~= "" then
    data.provider = row.providerName
  end
  return {
    id = row.id,
    context_window = tonumber(row.contextWindow) or nil,
    max_output_tokens = tonumber(row.maxOutputTokens) or nil,
    supports_thinking = #efforts > 0 or nil,
    thinking_levels = levels,
    free = type(row.offer) == "table" and row.offer.isFree == true or nil,
    provider_data = data,
  }
end

function M.cached_models(path)
  local saved = read_cache(path)
  local rows = type(saved) == "table" and type(saved.models) == "table" and saved.models or {}
  local models = {}
  for _, row in ipairs(rows) do
    local model = M.describe(row)
    if model then
      models[#models + 1] = model
    end
  end
  return models
end

function M.undescribed(info)
  if info.supports_thinking ~= nil then
    return nil
  end
  local data = type(info.provider_data) == "table" and info.provider_data or {}
  local efforts = type(data.efforts) == "table" and data.efforts or {}
  local levels = thinking.levels(dialect_for(efforts))
  levels.max_budget = nil
  local provider_data = { efforts = efforts }
  if type(data.name) == "string" then
    provider_data.name = data.name
  end
  if type(data.provider) == "string" then
    provider_data.provider = data.provider
  end
  return {
    id = info.id,
    context_window = info.context_window,
    max_output_tokens = info.max_output_tokens,
    supports_thinking = #efforts > 0 or nil,
    thinking_levels = levels,
    provider_data = provider_data,
  }
end

function M.effort(request, model)
  local data = type(model) == "table" and type(model.provider_data) == "table" and model.provider_data or {}
  local efforts = type(data.efforts) == "table" and data.efforts or {}
  if #efforts == 0 then
    return nil
  end
  return thinking.effort(request.thinking or { kind = "adaptive" }, dialect_for(efforts))
end

function M.file_records(dir)
  local function path(id)
    return makima.fs.joinpath(dir, (id:gsub("[^%w_%-]", function(char)
      return string.format("%%%02X", char:byte())
    end)) .. ".json")
  end
  return {
    load = function(id)
      local file = path(id)
      local text = makima.fs.metadata(file) and makima.fs.read(file)
      if not text then
        return nil
      end
      local ok, record = pcall(makima.json.decode, text)
      return ok and type(record) == "table" and record or nil
    end,
    save = function(id, record)
      makima.fs.mkdir(dir, { parents = true })
      local _, err = makima.fs.atomic_write(path(id), assert(makima.json.encode(record)))
      if err then
        makima.log.warn("river-pilot: conversation record not saved: " .. tostring(err))
      end
    end,
    remove = function(id)
      makima.fs.rm(path(id), { force = true })
    end,
  }
end

function M.memory_records()
  local saved = {}
  local function copy(record)
    return record and makima.json.decode(assert(makima.json.encode(record)))
  end
  return {
    saved = saved,
    load = function(id)
      return copy(saved[id])
    end,
    save = function(id, record)
      saved[id] = copy(record)
    end,
    remove = function(id)
      saved[id] = nil
    end,
  }
end

local function encode(value)
  local ok, text = pcall(makima.json.encode, value)
  return ok and text or tostring(value)
end

local function block_text(block)
  if type(block) == "string" then
    return block
  end
  if type(block) ~= "table" then
    return nil
  end
  if block.type == "text" then
    return type(block.text) == "string" and block.text or ""
  elseif block.type == "tool_use" then
    return "<tool-call>\n" .. encode(block) .. "\n</tool-call>"
  elseif block.type == "tool_result" then
    return "<tool-result>\n" .. encode(block) .. "\n</tool-result>"
  elseif block.type == "image" then
    local media = block.media_type or (type(block.source) == "table" and block.source.media_type) or "image"
    return "[image: " .. tostring(media) .. "]"
  end
  return nil
end

local function message_text(message)
  local content = message.content
  local parts = {}
  if type(content) == "string" then
    parts[1] = content
  elseif type(content) == "table" then
    for _, block in ipairs(content) do
      local text = block_text(block)
      if text and text ~= "" then
        parts[#parts + 1] = text
      end
    end
  end
  return table.concat(parts, "\n")
end

local function convert_messages(messages, first, last, wrap_role)
  local out = {}
  for i = first, last do
    local message = messages[i]
    if type(message) == "table" then
      local text = message_text(message)
      if text ~= "" then
        if wrap_role then
          local role = tostring(message.role or "user")
          out[#out + 1] = "<" .. role .. ">\n" .. text .. "\n</" .. role .. ">"
        else
          out[#out + 1] = text
        end
      end
    end
  end
  return table.concat(out, "\n\n")
end

local function has_tool_result(message)
  if type(message) ~= "table" or type(message.content) ~= "table" then
    return false
  end
  for _, block in ipairs(message.content) do
    if type(block) == "table" and block.type == "tool_result" then
      return true
    end
  end
  return false
end

local function is_history(message)
  return type(message) == "table" and (message.role == "assistant" or has_tool_result(message))
end

function M.prompt(messages, seen)
  messages = messages or {}
  if seen > 0 then
    local first = seen + 1
    while first <= #messages and type(messages[first]) == "table" and messages[first].role == "assistant" do
      first = first + 1
    end
    local text = convert_messages(messages, first, #messages, false)
    return text ~= "" and text or CONTINUE_TEXT
  end
  local last = 0
  for i, message in ipairs(messages) do
    if is_history(message) then
      last = i
    end
  end
  if last == 0 then
    local text = convert_messages(messages, 1, #messages, false)
    return text ~= "" and text or CONTINUE_TEXT
  end
  local checkpoint = CHECKPOINT_OPEN .. convert_messages(messages, 1, last, true) .. CHECKPOINT_CLOSE
  local tail = convert_messages(messages, last + 1, #messages, false)
  if tail == "" then
    return checkpoint .. "\n\n" .. RESUME_TEXT
  end
  return checkpoint .. "\n\n" .. tail
end

function M.title(text)
  if type(text) == "string" then
    for line in text:gmatch("[^\r\n]+") do
      local trimmed = line:match("^%s*(.-)%s*$")
      if trimmed ~= "" then
        if #trimmed > M.TITLE_LIMIT then
          trimmed = trimmed:sub(1, M.TITLE_LIMIT)
        end
        return trimmed
      end
    end
  end
  return TITLE_DEFAULT
end

local function utf8_prefix(text, limit)
  if #text <= limit then
    return text
  end
  local cut = text:sub(1, limit)
  while #cut > 0 do
    local last = cut:byte(#cut)
    if last < 0x80 then
      return cut
    end
    local start = #cut
    while start > 1 and cut:byte(start) >= 0x80 and cut:byte(start) < 0xC0 do
      start = start - 1
    end
    local lead = cut:byte(start)
    local size = lead >= 0xF0 and 4 or lead >= 0xE0 and 3 or lead >= 0xC0 and 2 or 1
    if start + size - 1 <= #cut then
      return cut
    end
    cut = cut:sub(1, start - 1)
  end
  return cut
end

function M.instructions(system)
  if #system <= M.THREAD_INSTRUCTIONS_LIMIT then
    return system
  end
  local suffix = string.format(
    "\n\n[River Pilot thread instructions truncated to fit %d bytes]",
    M.THREAD_INSTRUCTIONS_LIMIT
  )
  return utf8_prefix(system, M.THREAD_INSTRUCTIONS_LIMIT - #suffix) .. suffix
end

local function warn_truncated(system)
  makima.log.warn(string.format(
    "river-pilot: system prompt is %d bytes; truncating thread instructions to %d bytes",
    #system,
    M.THREAD_INSTRUCTIONS_LIMIT
  ))
end

local function clean_model_name(name)
  local text = tostring(name):match("([^/]+)$") or tostring(name)
  text = text:gsub("%-", " ")
  local head, major, minor = text:match("^(.-)%s+(%d+)%s+(%d+)$")
  if head and #major <= 2 and #minor <= 2 then
    text = head .. " " .. major .. "." .. minor
  end
  return text
end

function M.model_label(model, request)
  local data = type(request) == "table"
    and type(request.model) == "table"
    and type(request.model.provider_data) == "table"
    and request.model.provider_data
    or nil
  local id = type(model) == "string" and model ~= "" and model or nil
  if id and data and type(data.name) == "string" and data.name ~= "" then
    local suffix = id:match("([^/]+)$") or id
    if suffix == data.name or (type(request.model.id) == "string" and id == request.model.id) then
      return clean_model_name(data.name)
    end
  end
  if id then
    return clean_model_name(id)
  end
  if data and type(data.name) == "string" and data.name ~= "" then
    return clean_model_name(data.name)
  end
  if type(request) == "table" and type(request.model) == "table" and type(request.model.id) == "string" then
    return clean_model_name(request.model.id)
  end
  return "model"
end

local function retry_where(retry)
  local provider = type(retry.provider) == "string" and retry.provider:match("^%s*(.-)%s*$") or ""
  if provider == "" or provider:lower():find("river", 1, true) then
    return "River"
  end
  return provider
end

function M.retry_message(retry, request)
  local model = M.model_label(retry.model, request)
  local where = retry_where(retry)
  local reason = type(retry.reason) == "string" and retry.reason or ""
  local lower = reason:lower()
  local busy_scope = retry.busy_scope or retry.busyScope
  local rate_limited_since = retry.rate_limited_since or retry.rateLimitedSince
  if (busy_scope ~= nil and busy_scope ~= makima.state.null)
    or (rate_limited_since ~= nil and rate_limited_since ~= makima.state.null)
    or lower:find("rate limited", 1, true)
    or lower:find("busy", 1, true)
    or lower:find("overload", 1, true)
    or lower:find("429", 1, true)
  then
    return string.format("%s is busy on %s, retrying...", model, where)
  end
  local unreachable_since = retry.unreachable_since or retry.unreachableSince
  if (unreachable_since ~= nil and unreachable_since ~= makima.state.null)
    or lower:find("unreachable", 1, true)
    or lower:find("connect", 1, true)
    or lower:find("outage", 1, true)
  then
    return string.format("%s is unreachable on %s, retrying...", model, where)
  end
  if lower:find("timed out", 1, true) or lower:find("timeout", 1, true) then
    return string.format("%s timed out on %s, retrying...", model, where)
  end
  if reason ~= "" then
    return string.format("%s on %s: %s, retrying...", model, where, reason)
  end
  return string.format("%s is retrying on %s...", model, where)
end

function M.status_item(retry, request)
  if type(retry) ~= "table" then
    return nil
  end
  local spans = {
    { spinner = true, style = "status_retry_info" },
    { " " .. M.retry_message(retry, request), style = "status_retry_error" },
  }
  local attempt = tonumber(retry.attempt)
  if attempt and attempt > 0 then
    spans[#spans + 1] = { " (#" .. tostring(attempt) .. ")", style = "status_retry_info" }
  end
  local session = type(request) == "table" and request.session_id or nil
  local scope = type(session) == "string" and session ~= "" and { session = session } or "global"
  return {
    bar = "bottom",
    side = "left",
    order = 71,
    priority = 30,
    truncate = "end",
    min_width = 20,
    scope = scope,
    content = spans,
  }
end

local function status_item_id(request)
  local conversation = type(request) == "table"
    and type(request.invocation) == "table"
    and request.invocation.conversation_id
    or nil
  if type(conversation) ~= "string" or conversation == "" then
    conversation = type(request) == "table" and request.session_id or "global"
  end
  return "river-pilot-retry:" .. tostring(conversation)
end

local function retry_reason(error)
  if error.retry == RETRY.rate_limit then
    return "rate limited"
  elseif error.retry == RETRY.timeout then
    return "timed out"
  elseif error.retry == RETRY.connect then
    return "unreachable"
  end
  return "service unavailable"
end

local function show_retry_status(id, request, retry)
  if type(makima.ui) ~= "table" or type(makima.ui.bar) ~= "table" then
    return
  end
  local item = M.status_item(retry, request)
  if not item then
    return
  end
  local ok, result, err = pcall(makima.ui.bar.set, id, item)
  if not ok then
    makima.log.warn("river-pilot: retry status not shown: " .. tostring(result))
  elseif not result and err then
    makima.log.warn("river-pilot: retry status not shown: " .. tostring(err))
  end
end

local function show_error_status(request, error)
  if type(error) ~= "table" or not error.retry or error.retry == RETRY.none then
    return
  end
  local model = type(request) == "table" and type(request.model) == "table" and request.model.id or nil
  local attempt = type(request.invocation) == "table"
    and (tonumber(request.invocation.attempt) or 0) + 1
    or 1
  show_retry_status(status_item_id(request), request, {
    attempt = attempt,
    model = model,
    provider = "River",
    reason = retry_reason(error),
  })
end

local function clear_retry_status(id)
  if type(makima.ui) ~= "table" or type(makima.ui.bar) ~= "table" then
    return
  end
  local ok, result, err = pcall(makima.ui.bar.clear, id)
  if not ok then
    makima.log.debug("river-pilot: retry status not cleared: " .. tostring(result))
  elseif not result and err then
    makima.log.debug("river-pilot: retry status not cleared: " .. tostring(err))
  end
end

local function first_user_text(messages)
  for i = #messages, 1, -1 do
    local message = messages[i]
    if type(message) == "table" and message.role == "user" then
      local text = message_text(message)
      if text ~= "" then
        return text
      end
    end
  end
  return nil
end

local function cli(ctx, config, args, stdin, timeout)
  local command, find_err = M.find_command(config)
  if not command then
    return nil, { kind = CONTRACT.config_kind, message = find_err }
  end
  local result, run_err = M.run(ctx, command, args, stdin, timeout)
  if run_err then
    if run_err.kind == "spawn" then
      return nil, { kind = CONTRACT.config_kind, message = run_err.message }
    end
    return nil, run_err
  end
  if result.code ~= 0 then
    return nil, M.failure(result)
  end
  return result
end

local function request_status(ctx, config, thread, request_id)
  local call = assert(makima.json.encode({
    request = "backend",
    method = "request_status",
    params = { threadId = thread, requestId = request_id },
  }))
  local result, err = cli(ctx, config, { "call", call, "--json" }, nil, SETUP_TIMEOUT)
  if err then
    return nil, err
  end
  if type(result.json) ~= "table" then
    return nil, { message = "River Pilot returned no request status", retry = RETRY.none }
  end
  return result.json
end

-- `thread show` reads the sidebar entry, which omits `retry`; the snapshot's
-- thread rows keep it.
local function thread_info(ctx, config, thread)
  local call = assert(makima.json.encode({ request = "snapshot" }))
  local result, err = cli(ctx, config, { "call", call, "--json" }, nil, SETUP_TIMEOUT)
  if err then
    return nil, err
  end
  local threads = type(result.json) == "table" and result.json.threads or nil
  if type(threads) ~= "table" then
    return nil
  end
  for _, row in ipairs(threads) do
    if type(row) == "table" and row.id == thread then
      return row
    end
  end
  return nil
end

local function wait_for(ctx, config, thread, request_id, timeout, request)
  local started = makima.time.now()
  local deadline = started.secs + started.nanosecs / 1e9 + timeout
  local item_id = status_item_id(request)
  local shown = false
  local function stop_status()
    if shown then
      clear_retry_status(item_id)
      shown = false
    end
  end
  while true do
    local status, status_err = request_status(ctx, config, thread, request_id)
    if status_err then
      stop_status()
      return nil, status_err
    end
    if status.state == "completed" then
      if status.outcome == "replied" then
        stop_status()
        return status
      end
      local reply = status.reply
      local detail = type(reply) == "string" and reply ~= "" and reply
        or string.format("River Pilot request %s", tostring(status.outcome or "failed"))
      if status.outcome == "failed" then
        local retryable = M.retryable_error(detail, detail)
        if retryable then
          return nil, retryable, true
        end
      end
      stop_status()
      return nil, { message = detail, retry = RETRY.none }, false
    end
    local question = status.question
    local approval = status.approval
    if (question ~= nil and question ~= makima.state.null)
      or (approval ~= nil and approval ~= makima.state.null)
    then
      stop_status()
      return nil, M.failure({ code = 2, json = status, stderr = "" })
    end
    local thread_meta = type(status.thread) == "table" and status.thread or {}
    if thread_meta.queuePaused == true and status.state == "queued" then
      stop_status()
      return nil, { message = "River Pilot thread queue is paused; resume it in River Pilot", retry = RETRY.none }
    end
    local info, info_err = thread_info(ctx, config, thread)
    if info_err then
      stop_status()
      return nil, info_err
    end
    local retry = info and info.retry
    if type(retry) == "table" and retry ~= makima.state.null then
      show_retry_status(item_id, request, retry)
      shown = true
    else
      stop_status()
    end
    local now = makima.time.now()
    if now.secs + now.nanosecs / 1e9 >= deadline then
      stop_status()
      return nil, { kind = "timeout", message = "River Pilot timed out", retry = RETRY.timeout }
    end
    M.sleep(M.POLL_INTERVAL_MS)
  end
end

function M.provider(cache, records)
  if not records then
    local dir = state_path(M.RECORDS_DIR)
    records = dir and M.file_records(dir) or M.memory_records()
  end
  local spec = {
    id = M.ID,
    display_name = "River Pilot",
    models = M.cached_models(cache),
    docs = {
      endpoint = "local river-pilot CLI",
      notes = "Runs the local `river-pilot` CLI against your installed River Pilot daemon and maps each Makima conversation to one River Pilot thread. Local only: no SSH targets, pairing or remote hosts. River Pilot uses its own configured model, tools and permissions; Makima's tools are not bridged. River Pilot limits thread instructions to 32768 bytes; longer Makima system prompts are truncated with a notice. While River Pilot or Makima retries a busy or unreachable model, the retry state appears in Makima's status bar. When River Pilot reports a retryable model failure (busy model, rate limit, overloaded or unavailable service, timeout or connection error), Makima retries it with River Pilot's retry delay. `[river-pilot] command` in `providers.toml` names a different executable and `timeout` sets the wait limit in seconds (default 1800).",
    },
  }

  function spec.auth_status(ctx, config)
    return M.probe(ctx, config)
  end

  function spec.discover(ctx, config, _refresh)
    local command, find_err = M.find_command(config)
    if not command then
      makima.log.debug("river-pilot: model discovery skipped: " .. tostring(find_err))
      return M.cached_models(cache)
    end
    local result, run_err = M.run(ctx, command, { "backend", "models", "--json" }, nil, M.PROBE_TIMEOUT)
    if run_err then
      makima.log.debug("river-pilot: model discovery failed: " .. tostring(run_err.message))
      return M.cached_models(cache)
    end
    if result.code ~= 0 then
      makima.log.debug("river-pilot: model discovery failed: " .. tostring(M.failure(result).message))
      return M.cached_models(cache)
    end
    local rows = type(result.json) == "table" and type(result.json.models) == "table" and result.json.models or nil
    if not rows or #rows == 0 then
      return M.cached_models(cache)
    end
    write_cache(cache, { models = rows })
    local models = {}
    for _, row in ipairs(rows) do
      local model = M.describe(row)
      if model then
        models[#models + 1] = model
      end
    end
    return models
  end

  function spec.prepare(_, info, config)
    local timeout = tonumber(type(config) == "table" and config.timeout) or M.DEFAULT_TIMEOUT
    local instance = { request_delivery_marker = MANUAL_DELIVERY }

    function instance.stream(ctx, request, emit)
      local invocation = request.invocation or {}
      local conversation = invocation.conversation_id
      local operation_id = invocation.operation_id
      local purpose = invocation.purpose
      local ephemeral = purpose == "compaction" or purpose == "temporary"
      local rec = ephemeral and nil or records.load(conversation)
      if rec and (type(rec.thread) ~= "string" or rec.thread == "") then
        rec = nil
      end
      local thread = rec and rec.thread or M.uuid(tostring(conversation) .. "\0" .. tostring(operation_id))
      local key_attempt = 0
      if ephemeral then
        key_attempt = tonumber(invocation.attempt) or 0
      elseif rec and type(rec.retry) == "table" and rec.retry.operation_id == operation_id then
        key_attempt = tonumber(rec.retry.key_attempt) or 0
      end
      local model_id = type(request.model) == "table" and type(request.model.id) == "string" and request.model.id or ""
      local effort = M.effort(request, request.model)
      local system = type(request.system) == "string" and request.system or ""
      local instructions = M.instructions(system)
      local system_hash = hex_digest(instructions)
      local truncated = #system > M.THREAD_INSTRUCTIONS_LIMIT

      if rec == nil then
        local args = { "workflow", "create", "--thread", thread, "title=" .. M.title(first_user_text(request.messages or {})) }
        local cwd = type(invocation.cwd) == "string" and invocation.cwd or ""
        if cwd ~= "" then
          args[#args + 1] = "cwd=" .. cwd
        end
        if model_id ~= "" then
          args[#args + 1] = "model=" .. model_id
        end
        if effort then
          args[#args + 1] = "effort=" .. effort
        end
        args[#args + 1] = "--json"
        local _, err = cli(ctx, config, args, nil, SETUP_TIMEOUT)
        if err then
          return nil, err
        end
        if instructions ~= "" then
          if truncated then
            warn_truncated(system)
          end
          local _, instructions_err = cli(
            ctx,
            config,
            { "act", "set_instructions", "id=" .. thread, "instructions=@-", "--json" },
            instructions,
            SETUP_TIMEOUT
          )
          if instructions_err then
            return nil, instructions_err
          end
        end
        if not ephemeral then
          rec = {
            thread = thread,
            seen = 0,
            system_hash = system_hash,
            model = model_id,
            effort = effort or "",
          }
          records.save(conversation, rec)
        end
      else
        local current_effort = effort or ""
        local stored_effort = type(rec.effort) == "string" and rec.effort or ""
        if rec.model ~= model_id or stored_effort ~= current_effort then
          local _, model_err = cli(
            ctx,
            config,
            { "act", "set_model", "id=" .. thread, "model=" .. model_id, "effort=" .. current_effort, "--json" },
            nil,
            SETUP_TIMEOUT
          )
          if model_err then
            return nil, model_err
          end
          rec.model = model_id
          rec.effort = current_effort
        end
        if rec.system_hash ~= system_hash then
          if truncated then
            warn_truncated(system)
          end
          local _, instructions_err = cli(
            ctx,
            config,
            { "act", "set_instructions", "id=" .. thread, "instructions=@-", "--json" },
            instructions,
            SETUP_TIMEOUT
          )
          if instructions_err then
            return nil, instructions_err
          end
          rec.system_hash = system_hash
        end
      end

      local text = M.prompt(request.messages or {}, rec and tonumber(rec.seen) or 0)
      if not ctx.mark_request_delivery() then
        return nil, { message = "request ended before River Pilot was sent", retry = RETRY.none }
      end
      clear_retry_status(status_item_id(request))
      local result, send_err = cli(
        ctx,
        config,
        {
          "thread",
          "send",
          thread,
          "-",
          "--json",
          "--key",
          M.operation_key(tostring(operation_id), key_attempt),
        },
        text,
        SETUP_TIMEOUT
      )
      if send_err then
        show_error_status(request, send_err)
        return nil, send_err
      end
      local request_id = type(result.json) == "table"
        and (result.json.requestId or result.json.request_id)
        or nil
      if type(request_id) ~= "string" or request_id == "" then
        return nil, { message = "River Pilot did not return a request id", retry = RETRY.none }
      end
      local status, wait_err, failed_retryably = wait_for(ctx, config, thread, request_id, timeout, request)
      if wait_err then
        if failed_retryably and not ephemeral and rec then
          rec.retry = { operation_id = operation_id, key_attempt = key_attempt + 1 }
          records.save(conversation, rec)
        end
        show_error_status(request, wait_err)
        return nil, wait_err
      end

      local reply = status.reply
      if type(reply) ~= "string" then
        if reply == nil or reply == makima.state.null then
          reply = ""
        else
          reply = encode(reply)
        end
      end
      if reply ~= "" then
        emit({ type = "text_delta", text = reply })
      end

      if ephemeral then
        local _, stop_err = cli(ctx, config, { "thread", "stop", thread, "--json" }, nil, SETUP_TIMEOUT)
        if stop_err then
          makima.log.debug("river-pilot: temporary thread stop failed: " .. tostring(stop_err.message))
        end
        local _, retire_err = cli(ctx, config, { "thread", "move", thread, "retired", "--json" }, nil, SETUP_TIMEOUT)
        if retire_err then
          makima.log.debug("river-pilot: temporary thread retire failed: " .. tostring(retire_err.message))
        end
      else
        records.save(conversation, {
          thread = thread,
          seen = #(request.messages or {}),
          system_hash = system_hash,
          model = model_id,
          effort = effort or "",
        })
      end

      return {
        message = { role = "assistant", content = { { type = "text", text = reply } } },
        stop_reason = "end_turn",
      }
    end

    function instance.end_conversation(ctx, conversation_id, _reason)
      clear_retry_status("river-pilot-retry:" .. tostring(conversation_id))
      local rec = records.load(conversation_id)
      if rec and type(rec.thread) == "string" and rec.thread ~= "" then
        local _, stop_err = cli(ctx, config, { "thread", "stop", rec.thread, "--json" }, nil, SETUP_TIMEOUT)
        if stop_err then
          makima.log.debug("river-pilot: thread stop failed: " .. tostring(stop_err.message))
        end
        local _, retire_err = cli(ctx, config, { "thread", "move", rec.thread, "retired", "--json" }, nil, SETUP_TIMEOUT)
        if retire_err then
          makima.log.debug("river-pilot: thread retire failed: " .. tostring(retire_err.message))
        end
      end
      records.remove(conversation_id)
    end

    return instance, M.undescribed(info)
  end

  return spec
end

return M
