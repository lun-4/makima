-- One Claude Code process, driven over its stream-json protocol. User
-- messages and control requests go to stdin; stdout carries the turn's
-- messages and Claude Code's own control requests. This is the protocol the
-- Claude Agent SDK speaks, without the SDK; the Python SDK
-- (anthropics/claude-agent-sdk-python) is the reference for it.

local levels = require("providers.thinking")

local M = {}

M.SERVER_NAME = "makima"
M.TOOL_PREFIX = "mcp__" .. M.SERVER_NAME .. "__"
M.MINIMUM_VERSION = { 2, 1, 345 }
M.clock = os.clock
M.PROBE_TIMEOUT = "Claude Code probe timed out"
M.START_FAILED = "could not start Claude Code: "
M.READY_TIMEOUT_SECS = 30
M.CONTROL_TIMEOUT_SECS = 60
M.STOP_TIMEOUT_SECS = 5

local MCP_PROTOCOL_VERSION = "2025-11-25"
local JSONRPC = "2.0"
local TOOLS_CALL = "tools/call"
local MCP_INITIALIZE = "initialize"
local TOOLS_LIST = "tools/list"
local MCP_METHOD_NOT_FOUND = -32601
local EXITED = "Claude Code exited"
-- Claude Code cuts each MCP tool description at this many characters.
local DESCRIPTION_LIMIT = 2048
local MAX_RESULT_CHARS = 500000
local NAME_LIMIT = 64
local HASH_LENGTH = 10
M.COMMAND = "claude"

-- Claude Code features Makima has its own version of, or that would let the
-- user's Claude configuration leak into Makima's requests.
local ISOLATION_ENV = {
  CLAUDE_CODE_DISABLE_CLAUDE_MDS = "1",
  CLAUDE_CODE_DISABLE_AUTO_MEMORY = "1",
  DISABLE_AUTO_COMPACT = "1",
  CLAUDE_CODE_ENABLE_AWAY_SUMMARY = "0",
  ENABLE_TOOL_SEARCH = "false",
  CLAUDE_CODE_DISABLE_ADVISOR_TOOL = "1",
  -- Raised so Makima's own output limits apply instead.
  MAX_MCP_OUTPUT_TOKENS = "200000",
  CLAUDE_CODE_ENTRYPOINT = "sdk-py",
}
local DROPPED_ENV = {
  -- A Claude Code session sets these for the processes it starts. Inherited,
  -- they would point this process at its parent's session, plugins and sockets.
  CLAUDECODE = true,
  CLAUDE_PID = true,
  CLAUDE_EFFORT = true,
  CLAUDE_AGENT_SDK_VERSION = true,
  CLAUDE_CODE_ENTRYPOINT = true,
  CLAUDE_CODE_EXECPATH = true,
  CLAUDE_CODE_PLUGIN_DIRS = true,
  CLAUDE_CODE_SSE_PORT = true,
  CLAUDE_CODE_STARTER_READS_FOLDER_SETTINGS = true,
  CLAUDE_CODE_SUPPRESS_SESSION_ATTRIBUTION = true,
  -- Makima's anthropic provider reads these. Claude Code would bill them
  -- instead of the user's Claude login.
  ANTHROPIC_API_KEY = true,
  ANTHROPIC_AUTH_TOKEN = true,
  CLAUDE_CODE_SIMPLE = true,
  CLAUDE_CODE_EFFORT_LEVEL = true,
  -- Would cut off Makima tools that wait on the user, such as a permission prompt.
  MCP_TOOL_TIMEOUT = true,
}
local DROPPED_ENV_PREFIXES = { "CLAUDE_CODE_CHILD_", "CLAUDE_CODE_SESSION_", "CLAUDE_CODE_MESSAGING_" }

-- Replaced in tests by a scripted process.
M.spawn = function(argv, opts)
  return makima.process.spawn(argv, opts)
end

-- JSON values a plain Lua table cannot spell: an empty table encodes as `{}`.
local function empty_list()
  return makima.json.decode("[]")
end
local NULL = makima.state.null

function M.hex(bytes)
  return (bytes:gsub(".", function(byte)
    return string.format("%02x", byte:byte())
  end))
end

-- The MCP name Claude sees for {name}. Names that do not fit MCP's limits are
-- cut and get a hash, so two long names never collide.
function M.short_name(name)
  local limit = NAME_LIMIT - #M.TOOL_PREFIX
  if #name <= limit and name:match("^[%w_%-]+$") then
    return name
  end
  local hash = M.hex(makima.crypto.sha256(name)):sub(1, HASH_LENGTH)
  return name:gsub("[^%w_%-]", "_"):sub(1, limit - HASH_LENGTH - 1) .. "_" .. hash
end

-- The Makima name of the tool {claude_name}, or nil for one Makima did not offer.
function M.original_name(claude_name, tools)
  for _, tool in ipairs(tools) do
    if M.TOOL_PREFIX .. M.short_name(tool.name) == claude_name then
      return tool.name
    end
  end
  return nil
end

local function dropped(name)
  if DROPPED_ENV[name] then
    return true
  end
  for _, prefix in ipairs(DROPPED_ENV_PREFIXES) do
    if name:sub(1, #prefix) == prefix then
      return true
    end
  end
  return false
end

-- The child's environment: {environ} without a parent Claude Code session's
-- variables and API keys, plus the isolation settings.
function M.env(environ)
  local env = {}
  for name, value in pairs(environ) do
    if not dropped(name) then
      env[name] = value
    end
  end
  for name, value in pairs(ISOLATION_ENV) do
    env[name] = value
  end
  return env
end

local function thinking_args(thinking, args)
  local kind = thinking and thinking.kind or "adaptive"
  if kind == "off" then
    args[#args + 1] = "--thinking=disabled"
    return
  end
  if kind == "budget" then
    args[#args + 1] = "--max-thinking-tokens=" .. levels.budget(thinking)
  else
    args[#args + 1] = "--thinking=adaptive"
  end
  -- Without summaries Makima would have no reasoning to show.
  args[#args + 1] = "--thinking-display=summarized"
end

-- The argv for {launch}: `command` (the executable, `claude` by default),
-- `model`, `thinking` (Makima's), `effort`, `persist`, `tools` (Makima's,
-- served to Claude Code as an SDK MCP server) and `session`, which is
-- `{ resume }` to resume a session, `{ fork, at }` to branch one at an
-- assistant message, or empty for a new one.
function M.args(launch)
  local args = {
    launch.command or M.COMMAND,
    "--output-format",
    "stream-json",
    "--verbose",
    "--input-format",
    "stream-json",
    "--allowedTools=" .. M.TOOL_PREFIX .. "*",
    "--tools=",
    "--setting-sources=",
    "--strict-mcp-config",
    "--permission-mode=dontAsk",
    "--include-partial-messages",
    "--settings",
    '{"disableAllHooks":true}',
  }
  if launch.tools and #launch.tools > 0 then
    args[#args + 1] = "--mcp-config"
    args[#args + 1] = makima.json.encode({ mcpServers = { [M.SERVER_NAME] = { type = "sdk", name = M.SERVER_NAME } } })
  end
  thinking_args(launch.thinking, args)
  if launch.model then
    args[#args + 1] = "--model=" .. launch.model
  end
  if launch.effort then
    args[#args + 1] = "--effort=" .. launch.effort
  end
  local session = launch.session or {}
  if session.resume then
    args[#args + 1] = "--resume=" .. session.resume
  elseif session.fork then
    args[#args + 1] = "--resume=" .. session.fork
    args[#args + 1] = "--resume-session-at=" .. session.at
    args[#args + 1] = "--fork-session"
  end
  if not launch.persist then
    args[#args + 1] = "--no-session-persistence"
  end
  return args
end

-- The MCP tool list Claude Code is handed for Makima's {tools}.
function M.tool_definitions(tools)
  local definitions = empty_list()
  for _, tool in ipairs(tools) do
    definitions[#definitions + 1] = {
      name = M.short_name(tool.name),
      description = (tool.description or ""):sub(1, DESCRIPTION_LIMIT),
      inputSchema = tool.input_schema or { type = "object" },
      -- Not read-only, so Claude Code runs Makima's tools one at a time.
      annotations = { readOnlyHint = false },
      _meta = { ["anthropic/alwaysLoad"] = true, ["anthropic/maxResultSizeChars"] = MAX_RESULT_CHARS },
    }
  end
  return definitions
end

-- Why Claude Code {version} cannot be used, or nil when it is recent enough.
function M.version_error(version)
  if type(version) ~= "string" then
    return "Claude Code did not report its version. Run `claude update`."
  end
  local have = {}
  for part in (version:match("^[^-+]+") or ""):gmatch("%d+") do
    have[#have + 1] = tonumber(part)
  end
  for index, need in ipairs(M.MINIMUM_VERSION) do
    local part = have[index] or 0
    if part ~= need then
      if part > need then
        return nil
      end
      break
    end
    if index == #M.MINIMUM_VERSION then
      return nil
    end
  end
  return string.format(
    "Claude Code %s is too old; %s or later is required. Run `claude update`.",
    version,
    table.concat(M.MINIMUM_VERSION, ".")
  )
end

local Session = {}
Session.__index = Session

-- Starts Claude Code for {launch} (see `M.args`) with {environ}, in
-- `launch.cwd` (Makima's working directory when nil), which Claude Code
-- reports to the model as its own.
-- The process belongs to the plugin, so it outlives the call that started it.
function M.start(launch, environ)
  local tools = M.tool_definitions(launch.tools or {})
  local process, err = M.spawn(M.args(launch), {
    cwd = launch.cwd,
    env = M.env(environ),
    clear_env = true,
    owner = "plugin",
  })
  if not process then
    return nil, M.START_FAILED .. tostring(err)
  end
  return setmetatable({
    process = process,
    deadline = launch.deadline,
    tools = tools,
    backlog = {},
    next_request = 0,
    ended = false,
  }, Session)
end

function Session:close_on_error(fn, ...)
  local ok, value, err = pcall(fn, self, ...)
  if not ok then
    self:close()
    error(value, 0)
  end
  return value, err
end

function Session:send(message)
  local ok, err = self.process:write(assert(makima.json.encode(message)) .. "\n")
  if not ok then
    self.ended = true
    return nil, err
  end
  return true
end

-- Why the process is gone: its exit code and the end of its stderr.
function Session:failure()
  local detail = self.process:stderr()
  local code = self.process.exit_code
  local message = code and string.format("%s with code %d", EXITED, code) or EXITED
  return detail ~= "" and (message .. ": " .. detail) or message
end

-- The next message from stdout, or nil and an error once the process has
-- exited or {timeout} seconds pass.
function Session:next(timeout)
  local message = table.remove(self.backlog, 1)
  if message then
    return message
  end
  return self:read(timeout)
end

function Session:expired()
  return self.deadline and M.clock() >= self.deadline
end

-- Like `next`, but past the backlog.
function Session:read(timeout)
  while true do
    if self.deadline then
      timeout = math.min(timeout or math.huge, self.deadline - M.clock())
      if timeout <= 0 then
        return nil, M.PROBE_TIMEOUT
      end
    end
    local line, err = self.process:read_line(timeout)
    if not line then
      if err then
        return nil, err
      end
      self.ended = true
      return nil, self:failure()
    end
    local decoded = makima.json.decode(line)
    if type(decoded) == "table" then
      return decoded
    end
    makima.log.debug("claude-agent: ignored a line that is not JSON: " .. line:sub(1, 200))
  end
end

function Session:respond(request_id, response, err)
  local body = err and { subtype = "error", request_id = request_id, error = err }
    or { subtype = "success", request_id = request_id, response = response or {} }
  return self:send({ type = "control_response", response = body })
end

-- Sends a control request without reading its response, which a later read
-- passes over. Returns the request id.
function Session:send_request(subtype, fields)
  self.next_request = self.next_request + 1
  local request_id = "req_" .. self.next_request
  local request = { subtype = subtype }
  for key, value in pairs(fields or {}) do
    request[key] = value
  end
  local sent, err = self:send({ type = "control_request", request_id = request_id, request = request })
  if not sent then
    return nil, err
  end
  return request_id
end

-- Sends a control request and reads until its response. Other messages read
-- meanwhile join the backlog for `next` at once, so none is lost if the
-- caller is abandoned, except Claude Code's own control requests, which
-- {on_request} answers.
function Session:request(subtype, fields, on_request, timeout)
  if self:expired() then
    return nil, M.PROBE_TIMEOUT
  end
  local request_id, send_err = self:send_request(subtype, fields)
  if not request_id then
    return nil, send_err
  end
  while true do
    local message, err = self:read(timeout or M.CONTROL_TIMEOUT_SECS)
    if not message then
      return nil, string.format("%s: %s", subtype, err)
    end
    local response = message.type == "control_response" and message.response
    if response and response.request_id == request_id then
      if response.subtype == "error" then
        return nil, string.format("%s: %s", subtype, tostring(response.error))
      end
      return response.response or {}
    elseif message.type == "control_request" and on_request then
      on_request(message)
    else
      self.backlog[#self.backlog + 1] = message
    end
  end
end

-- Declares Makima's {system} prompt, and returns Claude Code's answer: its
-- version, account and models.
function Session:initialize(system, on_request)
  local fields = { systemPrompt = { system or "" }, skills = empty_list() }
  local init, err = self:request("initialize", fields, on_request, M.READY_TIMEOUT_SECS)
  if not init then
    return nil, err
  end
  local version_err = M.version_error(init.claude_code_version)
  if version_err then
    return nil, version_err
  end
  return init
end

-- Sends a user message with {content} blocks. `client_composed` keeps Claude
-- Code from reading the text as its own slash commands. With {priority}
-- `next`, Claude reads it once its waiting tools return, within the turn.
function Session:user(content, uuid, priority)
  return self:send({
    type = "user",
    message = { role = "user", content = content },
    parent_tool_use_id = NULL,
    client_composed = true,
    uuid = uuid,
    priority = priority,
  })
end

-- Answers an MCP `tools/call` {request} with {result}.
function Session:answer_tool(request, result)
  local message = request.request.message
  return self:respond(request.request_id, { mcp_response = { jsonrpc = JSONRPC, id = message.id, result = result } })
end

-- Answers an MCP message that is not a `tools/call`: Claude Code's
-- `initialize` and `tools/list` for the SDK server, an acknowledgement for a
-- notification, and an error for anything else.
function Session:answer_mcp(request)
  local message = request.request.message
  local reply = { jsonrpc = JSONRPC, id = message.id }
  if message.method == MCP_INITIALIZE then
    reply.result = {
      protocolVersion = MCP_PROTOCOL_VERSION,
      capabilities = { tools = {} },
      serverInfo = { name = M.SERVER_NAME, version = "1.0.0" },
    }
  elseif message.method == TOOLS_LIST then
    reply.result = { tools = self.tools }
  elseif message.id == nil then
    reply.result = {}
  else
    reply.error = { code = MCP_METHOD_NOT_FOUND, message = "unsupported method " .. tostring(message.method) }
  end
  return self:respond(request.request_id, { mcp_response = reply })
end

-- The Claude tool-use id of a `tools/call` control request, or nil for any
-- other request.
function M.tool_call_id(request)
  local inner = request.request
  if inner.subtype ~= "mcp_message" or type(inner.message) ~= "table" or inner.message.method ~= TOOLS_CALL then
    return nil
  end
  local meta = type(inner.message.params) == "table" and inner.message.params._meta
  return type(meta) == "table" and meta["claudecode/toolUseId"] or nil
end

-- Closes stdin so Claude Code finishes writing its transcript and exits,
-- which a later resume or fork reads, and kills it if it has not exited
-- within `STOP_TIMEOUT_SECS`.
function Session:stop()
  if not self.ended then
    self.ended = true
    self.process:close_stdin()
    local deadline = math.min(self.deadline or math.huge, M.clock() + M.STOP_TIMEOUT_SECS)
    local remaining = deadline - M.clock()
    while remaining > 0 and self.process:read_line(remaining) do
      remaining = deadline - M.clock()
    end
  end
  self.process:kill()
end

-- Ends the process at once, without reading anything more from it.
function Session:close()
  self.ended = true
  self.process:close_stdin()
  self.process:kill()
end

return M
