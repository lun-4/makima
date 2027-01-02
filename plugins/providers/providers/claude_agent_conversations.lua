-- Makima conversations on Claude Code processes. A conversation keeps one
-- Claude Code process between its steps. A step that ends in calls to
-- Makima's tools leaves Claude's turn open, waiting on those calls, and the
-- next step answers them. A record of how far Claude's session got lets a
-- conversation resume after a restart, take over its predecessor's session,
-- or fork another conversation's session at a finished reply.
--
-- Only a step reads a conversation's process, and one step at a time: a
-- step owns its conversation until it returns. A step whose call Makima
-- abandons runs no more Lua, so its ownership lapses once its call is over,
-- and the record's `in_flight`, which every step leaves set until it
-- finishes, tells whoever touches the conversation next to repair it.
-- `finish` and the idle sweep never wait on a process.

local claude_code = require("providers.claude_code")
local convert = require("providers.claude_agent_convert")
local levels = require("providers.thinking")

local M = {}

M.LIMITS = {
  -- A process stops after this long without a step, unless tools are waiting.
  idle_secs = 5 * 60,
  -- A conversation whose tools nobody answers is stopped after this long.
  orphan_secs = 60 * 60,
  -- How long a cancelled or rewound conversation waits for a successor.
  grace_secs = 10 * 60,
}
M.CANCELLED = "cancelled"
M.NOT_LOGGED_IN = "Claude Code is not logged in; run `makima auth login claude-agent`"
M.TOOL_SERVER_MISSING = "the Makima tool server did not connect to Claude Code"
M.BUSY = "another step is still running in this conversation"
M.CONTINUE_TEXT = "Continue."
M.INTERRUPTED_RESULTS =
  "An interruption cut these tool calls off for you, but Makima had already run them. Their results:"

local SWEEP_SECS = 10
local NULL = makima.state.null
local RETRY_NONE = "none"
-- Claude Code may show what Claude writes between tool calls only as a summary
-- (see NARRATION_LIMIT_SECS in claude_agent_convert), which can leave out code.
M.FINAL_REPLY_NOTE = "Text you write between tool calls may reach the user only as a short summary. "
  .. "Put everything the user needs to read, such as answers to messages they send while you work, "
  .. "in your final reply, with no tool call after it."
-- What a model takes that Claude Code says nothing about.
local EFFORTS = { "low", "medium", "high", "xhigh", "max" }
local NEXT = "next"
local AGENT = "agent"
local CONTINUES = "continues"
local DENIED = "Makima offers Claude only its own tools."
local ENDS_FOR_GOOD = { compacted = true, closed = true }
local API_RETRY = "api_retry"
local RETRY_LOG = "Claude Code is retrying a failed request: attempt %s of %s in %sms after %s %s"
local FRESH_SESSION_LOG = "claude-agent: Claude's session could not be resumed, starting a new one: %s"

local function failure(message)
  return { message = message, retry = RETRY_NONE }
end

local function config_error(message)
  return { kind = "config", message = message }
end

local function hex_digest(text)
  return (makima.crypto.sha256(text):gsub(".", function(byte)
    return string.format("%02x", byte:byte())
  end))
end

-- A version 4 UUID derived from {seed}, for the ids Claude Code wants on the
-- user messages it is sent.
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

-- How Claude Code takes thinking for {model}, whose `provider_data` keeps what
-- it reported: the `efforts` the model has, or that it takes `no_effort`, and
-- whether it `always_thinks`.
function M.dialect(model)
  local reported = type(model.provider_data) == "table" and model.provider_data or {}
  local efforts = levels.parse_levels(type(reported.efforts) == "table" and reported.efforts or {})
  local dialect = {}
  if not reported.no_effort then
    dialect.supported = #efforts > 0 and efforts or EFFORTS
  end
  if reported.always_thinks then
    dialect.off = false
  end
  return dialect
end

function M.effort(request)
  local thinking = request.thinking
  return thinking and thinking.kind == "effort" and levels.effort(thinking, M.dialect(request.model)) or nil
end

-- {request}'s thinking, which stays adaptive where it cannot be turned off.
function M.thinking(request)
  local thinking = request.thinking or { kind = "adaptive" }
  if thinking.kind == "off" and M.dialect(request.model).off == false then
    return { kind = "adaptive" }
  end
  return thinking
end

local function system_prompt(request)
  local system = request.system or ""
  return system == "" and M.FINAL_REPLY_NOTE or system .. "\n\n" .. M.FINAL_REPLY_NOTE
end

-- What a running process cannot change: the system prompt, the tools and the
-- kind of thinking. Model and effort change on the running process, and an
-- effort level launches as adaptive thinking.
local function launch_key(request)
  local thinking = M.thinking(request)
  local kind = thinking.kind == "effort" and "adaptive" or thinking.kind
  local budget = kind == "budget" and thinking.tokens or nil
  local tools = {}
  for index, tool in ipairs(request.tools or {}) do
    tools[index] = { tool.name, tool.description or "", tool.input_schema or {} }
  end
  return hex_digest(assert(makima.json.encode({ request.system or "", tools, kind or "adaptive", budget or false })))
end

-- Claude Code reports a token source only in some releases; an account email
-- means a login, and a cloud provider brings its own credentials.
function M.logged_in(account)
  if type(account) ~= "table" then
    return false
  end
  if account.tokenSource ~= nil and account.tokenSource ~= "none" then
    return true
  end
  if account.apiProvider ~= nil and account.apiProvider ~= "firstParty" then
    return true
  end
  return account.apiKeySource ~= nil or account.email ~= nil
end

local function fresh_record()
  return { seen = 0, boundaries = {} }
end

local function forked_record(record, point)
  if not point then
    return fresh_record()
  end
  local boundaries = {}
  for _, boundary in ipairs(record.boundaries) do
    if boundary.count <= point.count then
      boundaries[#boundaries + 1] = boundary
    end
  end
  return { fork = { session = point.session, at = point.uuid }, seen = point.count, boundaries = boundaries }
end

local function last(list)
  return list[#list]
end

-- The messages after {record}'s `seen` that Claude has not seen. After an
-- interrupt Claude's transcript already holds its partial reply, so Makima's
-- copy is left out, and calls it was waiting on, as cancelled. A result
-- Makima has for one of those goes in as text: the call may have run, and
-- Claude must not think it did not.
function M.unseen(record, messages)
  local rest = table.move(messages, record.seen + 1, #messages, 1, {})
  local interrupted = record.interrupted
  if not interrupted then
    return rest
  end
  local partial = rest[1]
  if partial and partial.role == "assistant" then
    local called = false
    for _, block in ipairs(partial.content) do
      called = called or block.type == "tool_use"
    end
    if not called then
      table.remove(rest, 1)
    end
  end
  local cancelled = {}
  for _, id in ipairs(interrupted.tools) do
    cancelled[id] = true
  end
  local kept, noted = {}, false
  for _, message in ipairs(rest) do
    local content = {}
    for _, block in ipairs(message.content) do
      if block.type == "tool_result" and cancelled[block.tool_use_id] then
        if not noted then
          content[#content + 1] = { type = "text", text = M.INTERRUPTED_RESULTS }
          noted = true
        end
        content[#content + 1] = convert.result_text(block)
      else
        content[#content + 1] = block
      end
    end
    if #content > 0 then
      kept[#kept + 1] = { role = message.role, content = content }
    end
  end
  return kept
end

-- Records kept as one JSON file per conversation under {dir}, so a session can
-- be resumed after a restart.
function M.file_records(dir)
  local function path(id)
    return makima.fs.joinpath(dir, (id:gsub("[^%w_%-]", function(char)
      return string.format("%%%02X", char:byte())
    end)) .. ".json")
  end
  return {
    load = function(id)
      local text = makima.fs.metadata(path(id)) and makima.fs.read(path(id))
      local record = text and makima.json.decode(text)
      return type(record) == "table" and record or nil
    end,
    save = function(id, record)
      makima.fs.mkdir(dir, { parents = true })
      local _, err = makima.fs.atomic_write(path(id), assert(makima.json.encode(record)))
      if err then
        makima.log.warn("claude-agent: conversation record not saved: " .. err)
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

local Conversations = {}
Conversations.__index = Conversations

-- {opts}: `records` (a store from `file_records` or `memory_records`),
-- `environ` (a function giving the process environment), `now` (seconds),
-- and optional `command` (the `claude` executable) and `limits`.
function M.new(opts)
  return setmetatable({
    records = opts.records,
    command = opts.command,
    environ = opts.environ,
    now = opts.now,
    limits = opts.limits or M.LIMITS,
    active = {},
    counter = 0,
  }, Conversations)
end

function Conversations:save(conversation)
  if conversation.persist then
    self.records.save(conversation.id, conversation.record)
  end
end

function Conversations:next_uuid(conversation)
  self.counter = self.counter + 1
  local time = makima.time.now()
  return M.uuid(string.format("%s:%d:%d:%d", conversation.id, self.counter, time.secs, time.nanosecs))
end

function Conversations:stop_live(conversation)
  local live = conversation.live
  if live then
    conversation.live = nil
    live.session:stop()
  end
end

-- Ends {conversation}'s process at once, for callers that must not wait.
function Conversations:close_live(conversation)
  local live = conversation.live
  if live then
    conversation.live = nil
    live.session:close()
  end
end

function Conversations:discard(conversation)
  if self.active[conversation.id] == conversation then
    self.active[conversation.id] = nil
  end
  self:close_live(conversation)
  self.records.remove(conversation.id)
end

-- Whether a step other than {owner} still runs in {conversation}.
local function held(conversation, owner)
  local holder = conversation.owner
  return holder ~= nil and holder ~= owner and holder.alive()
end

-- Answers Claude Code's own control requests. A `tools/call` waits in
-- `live.pending` until Makima's result for it is known.
local function handle_request(live, message)
  local session = live.session
  local tool_id = claude_code.tool_call_id(message)
  if tool_id then
    live.pending[tool_id] = message
    local result = live.answers[tool_id]
    if result then
      live.pending[tool_id], live.answers[tool_id] = nil, nil
      session:answer_tool(message, result)
    end
    return
  end
  local subtype = message.request.subtype
  if subtype == "mcp_message" then
    session:answer_mcp(message)
  elseif subtype == "can_use_tool" then
    session:respond(message.request_id, { behavior = "deny", message = DENIED })
  elseif subtype == "hook_callback" then
    session:respond(message.request_id, {})
  else
    session:respond(message.request_id, nil, "unsupported control request " .. tostring(subtype))
  end
end

local function answer(live, results)
  for id, result in pairs(results) do
    live.answers[id] = result
    local request = live.pending[id]
    if request then
      live.pending[id], live.answers[id] = nil, nil
      live.session:answer_tool(request, result)
    end
  end
end

-- Interrupts {live}'s turn and reads until Claude Code has finished it, so
-- its transcript holds what the turn wrote. False when the process failed.
local function interrupt(live)
  local on_request = function(message)
    handle_request(live, message)
  end
  live.pending, live.answers = {}, {}
  if not live.session:request("interrupt", {}, on_request) then
    return false
  end
  while live.running do
    local message = live.session:next(claude_code.CONTROL_TIMEOUT_SECS)
    if not message then
      return false
    end
    if message.type == "control_request" then
      on_request(message)
    elseif message.type == "result" then
      live.running = false
    end
  end
  live.pending, live.answers = {}, {}
  return true
end

-- Ends {conversation}'s running turn, including one waiting for tool results.
function Conversations:settle(conversation)
  local live = conversation.live
  local record = conversation.record
  if live and live.running then
    if not interrupt(live) then
      self:stop_live(conversation)
    end
    record.interrupted = { tools = record.waiting or {}, cancelled = conversation.cancelled }
    record.waiting = nil
  elseif record.waiting then
    conversation.record = forked_record(record, last(record.boundaries))
  end
end

-- Repairs a conversation whose last step was abandoned mid-way: Claude
-- consumed its input, but Makima never received the reply.
function Conversations:recover(conversation)
  local record = conversation.record
  local in_flight = record.in_flight
  if not in_flight then
    return
  end
  record.in_flight = nil
  record.seen = in_flight.messages
  for index = #record.boundaries, in_flight.boundaries + 1, -1 do
    record.boundaries[index] = nil
  end
  local live = conversation.live
  local clean = live ~= nil and (not live.running or interrupt(live))
  if live and not clean then
    self:stop_live(conversation)
  end
  -- Only a turn Claude Code ended itself leaves a transcript to carry on from.
  record.interrupted = { tools = record.waiting or {}, cancelled = clean and conversation.cancelled or nil }
  record.waiting = nil
  self:save(conversation)
end

-- Stops idle processes, repairs steps abandoned with nobody coming back, and
-- drops conversations whose grace has run out. It never waits on a process.
function Conversations:sweep()
  local now = self.now()
  local ids = {}
  for id in pairs(self.active) do
    ids[#ids + 1] = id
  end
  for _, id in ipairs(ids) do
    local conversation = self.active[id]
    if conversation and not held(conversation) then
      local idle = now - conversation.last_used
      if conversation.grace_until and now >= conversation.grace_until then
        self:discard(conversation)
      elseif conversation.record.in_flight then
        if idle >= self.limits.idle_secs then
          conversation.owner = nil
          self:close_live(conversation)
          self:recover(conversation)
        end
      elseif conversation.live then
        local limit = conversation.record.waiting and self.limits.orphan_secs or self.limits.idle_secs
        if idle >= limit then
          self:close_live(conversation)
        end
      end
    end
  end
end

-- Sets up a conversation not seen before: one saved before a restart, one
-- that takes over its predecessor's session, one forked from its source, or
-- a fresh one.
-- A source a live step still runs in is only forked from, never touched.
function Conversations:adopt(conversation, request, owner)
  local saved = self.records.load(conversation.id)
  if saved then
    conversation.record = saved
    return
  end
  local previous = request.invocation.previous
  if not previous then
    return
  end
  local source = self.active[previous.id]
  local busy = source ~= nil and held(source, owner)
  if source and not busy then
    source.owner = owner
    self:recover(source)
    source.owner = nil
  end
  local record = source and source.record or self.records.load(previous.id)
  if not record then
    return
  end
  if not busy and previous.relation == CONTINUES and previous.shared >= record.seen then
    if source then
      source.owner = owner
      self:settle(source)
      conversation.live = source.live
      source.live = nil
      self.active[previous.id] = nil
      record = source.record
    end
    conversation.record = record
    if previous.cancelled and record.interrupted then
      record.interrupted.cancelled = true
    end
    self.records.remove(previous.id)
    return
  end
  local point = convert.fork_point(record, request.messages, previous.shared)
  -- A different tool set needs a new process, and a forked transcript would
  -- hold calls to tools the new one does not offer.
  if point and record.launch == launch_key(request) then
    conversation.record = forked_record(record, point)
  end
end

local function session_for(record)
  if record.session then
    return { resume = record.session }
  elseif record.fork then
    return { fork = record.fork.session, at = record.fork.at }
  end
  return {}
end

local function tool_server_connected(init)
  for _, server in ipairs(type(init.mcp_servers) == "table" and init.mcp_servers or {}) do
    if server.name == claude_code.SERVER_NAME and server.status == "connected" then
      return true
    end
  end
  return false
end

-- The live process for {request}: the running one when it still fits, else a
-- new one, with the request's model and effort applied.
-- The third result is true when Claude Code exited before it answered, as it
-- does when the session it was asked to resume is gone.
function Conversations:open(conversation, request, key)
  local live = conversation.live
  local cwd = request.invocation.cwd
  if live and (live.session.ended or live.launch ~= key or live.cwd ~= cwd) then
    self:stop_live(conversation)
    live = nil
  end
  if not live then
    local effort = M.effort(request)
    local session, err = claude_code.start({
      command = self.command,
      cwd = cwd,
      model = request.model.id,
      thinking = M.thinking(request),
      effort = effort,
      persist = conversation.persist,
      tools = request.tools,
      session = session_for(conversation.record),
    }, self.environ())
    if not session then
      return nil, config_error(err)
    end
    live = {
      session = session,
      launch = key,
      cwd = cwd,
      model = request.model.id,
      effort = effort,
      pending = {},
      answers = {},
    }
    local init, init_err = session:close_on_error(session.initialize, system_prompt(request), function(message)
      handle_request(live, message)
    end)
    if not init then
      local exited = session.ended
      session:stop()
      return nil, config_error("Claude Code could not start: " .. init_err), exited
    end
    if not M.logged_in(init.account) then
      session:stop()
      return nil, config_error(M.NOT_LOGGED_IN)
    end
    conversation.live = live
  end
  local on_request = function(message)
    handle_request(live, message)
  end
  if live.model ~= request.model.id then
    local _, err = live.session:request("set_model", { model = request.model.id }, on_request)
    if err then
      return nil, failure(err)
    end
    live.model = request.model.id
  end
  local effort = M.effort(request)
  if live.effort ~= effort then
    local _, err =
      live.session:request("apply_flag_settings", { settings = { effortLevel = effort or NULL } }, on_request)
    if err then
      return nil, failure(err)
    end
    live.effort = effort
  end
  return live
end

-- What the step sends: `content` for a new turn, or a `continuation` with
-- the results of the calls Claude is waiting on.
function Conversations:plan(conversation, messages)
  local record = conversation.record
  if not record.waiting then
    local content = convert.catch_up(M.unseen(record, messages))
    if #content == 0 then
      content = { { type = "text", text = M.CONTINUE_TEXT } }
    end
    return { content = content }
  end
  local continuation, err = convert.continuation(
    messages[record.seen + 1],
    table.move(messages, record.seen + 2, #messages, 1, {}),
    record.waiting
  )
  if not continuation then
    -- This step fails; the next one starts again from Claude's last finished reply.
    self:stop_live(conversation)
    conversation.record = forked_record(record, convert.fork_point(record, messages))
    self:save(conversation)
    return nil, failure(err)
  end
  return { continuation = continuation }
end

-- Runs one Makima step of {request}, sending events to {emit}. {deliver} is
-- `ctx.mark_request_delivery`. The step marks delivery first, since taking a
-- predecessor over changes its state, and holds the conversation while that
-- call is live.
function Conversations:step(request, emit, deliver)
  if not deliver() then
    return nil, failure(M.CANCELLED)
  end
  if not self.timer then
    self.timer = assert(makima.timer.set(SWEEP_SECS, function(timer)
      self:sweep()
      if not next(self.active) then
        makima.timer.del(timer)
        self.timer = nil
      end
    end))
  end
  local owner = { alive = deliver }
  local invocation = request.invocation
  local id = invocation.conversation_id
  local conversation = self.active[id]
  if conversation and held(conversation, owner) then
    return nil, failure(M.BUSY)
  end
  if conversation then
    conversation.owner = owner
  else
    conversation = { id = id, persist = invocation.purpose == AGENT, record = fresh_record(), owner = owner }
    conversation.last_used = self.now()
    self.active[id] = conversation
    self:adopt(conversation, request, owner)
  end
  self:recover(conversation)
  conversation.grace_until = nil
  conversation.last_used = self.now()
  local result, err = self:run(conversation, request, emit)
  conversation.last_used = self.now()
  if conversation.owner == owner then
    conversation.owner = nil
  end
  local finished = conversation.finished
  if finished then
    conversation.finished = nil
    self:end_now(conversation, finished)
  end
  return result, err
end

-- Fails the open step: Claude's turn is interrupted and its record marks it.
function Conversations:abort(conversation, err)
  local record = conversation.record
  record.in_flight = nil
  record.interrupted = { tools = record.waiting or {} }
  record.waiting = nil
  local live = conversation.live
  if live and live.running and not interrupt(live) then
    self:stop_live(conversation)
  end
  self:save(conversation)
  return nil, err
end

function Conversations:run(conversation, request, emit)
  local messages = request.messages
  local key = launch_key(request)
  local saved = conversation.record
  local live = conversation.live
  local boundary = last(saved.boundaries)
  -- Saving Claude's cursor does not mean Makima received or kept its reply.
  local expected
  if boundary and boundary.count == saved.seen then
    expected = boundary.reply_hash
  end
  local missing_reply = not saved.interrupted
    and saved.seen > 0
    and not convert.has_reply(messages[saved.seen], expected)
  local interrupted = saved.interrupted and not saved.interrupted.cancelled
  local lost_tools = saved.waiting and (not live or live.session.ended or live.launch ~= key)
  if interrupted or missing_reply or lost_tools or #messages < saved.seen then
    self:stop_live(conversation)
    conversation.record = forked_record(saved, convert.fork_point(saved, messages))
  end
  local plan, plan_err = self:plan(conversation, messages)
  if not plan then
    return nil, plan_err
  end
  local opened, open_err, exited = self:open(conversation, request, key)
  local resumed = conversation.record.session or conversation.record.fork
  if not opened and exited and resumed then
    makima.log.warn(string.format(FRESH_SESSION_LOG, open_err.message))
    conversation.record = fresh_record()
    plan, plan_err = self:plan(conversation, messages)
    if not plan then
      return nil, plan_err
    end
    opened, open_err = self:open(conversation, request, key)
  end
  if not opened then
    return nil, open_err
  end
  live = opened
  local session = live.session
  local record = conversation.record
  local translator = convert.translator(request.tools or {})
  if plan.continuation then
    local continuation = plan.continuation
    if #continuation.extra > 0 then
      session:user(continuation.extra, self:next_uuid(conversation), NEXT)
    end
    answer(live, continuation.results)
    record.waiting = nil
  else
    session:user(plan.content, self:next_uuid(conversation))
    live.running = true
  end
  record.seen = #messages
  record.interrupted = nil
  record.launch = key
  record.in_flight = { messages = #messages, boundaries = #record.boundaries }
  self:save(conversation)
  local tool_server_checked = #(request.tools or {}) == 0
  while true do
    local message, read_err = session:next()
    if not message then
      self:stop_live(conversation)
      return self:abort(conversation, failure(read_err))
    end
    if message.type == "control_request" then
      handle_request(live, message)
    else
      if not tool_server_checked and message.type == "system" and message.subtype == "init" then
        if not tool_server_connected(message) then
          return self:abort(conversation, failure(M.TOOL_SERVER_MISSING))
        end
        tool_server_checked = true
      end
      if message.type == "system" and message.subtype == API_RETRY then
        makima.log.warn(
          string.format(
            RETRY_LOG,
            tostring(message.attempt),
            tostring(message.max_retries),
            tostring(message.retry_delay_ms),
            tostring(message.error_status),
            tostring(message.error)
          )
        )
      end
      for _, event in ipairs(translator:translate(message)) do
        if not emit(event) then
          return self:abort(conversation, failure(M.CANCELLED))
        end
      end
      if translator.session_id and record.session ~= translator.session_id then
        record.session = translator.session_id
        record.fork = nil
      end
      if translator:ends_tool_step(message) then
        record.waiting = translator.tool_calls
        record.seen = record.seen + 1
        record.in_flight = nil
        self:save(conversation)
        return translator:result("tool_use")
      end
      if message.type == "result" then
        live.running = false
        local result, finish_err = translator:finish(message)
        if not result then
          return self:abort(conversation, finish_err)
        end
        record.seen = record.seen + 1
        if conversation.persist and record.session and translator.last_assistant_uuid then
          record.boundaries[#record.boundaries + 1] = {
            count = record.seen,
            session = record.session,
            uuid = translator.last_assistant_uuid,
            reply_hash = convert.reply_hash(result.message),
          }
        end
        record.in_flight = nil
        self:save(conversation)
        return result
      end
    end
  end
end

-- Ends conversation {id} for {reason}: `compacted` and `closed` end it for
-- good; `cancelled` and `rewound` keep it a while for a successor. It never
-- waits on Claude Code: an open turn is told to stop, and the next step to
-- touch the conversation reads the rest. One that a live step holds ends
-- when that step returns.
function Conversations:finish(id, reason)
  local conversation = self.active[id]
  if not conversation then
    if ENDS_FOR_GOOD[reason] then
      self.records.remove(id)
    end
    return
  end
  if held(conversation) then
    conversation.finished = reason
    return
  end
  self:end_now(conversation, reason)
end

function Conversations:end_now(conversation, reason)
  if ENDS_FOR_GOOD[reason] then
    self:discard(conversation)
    return
  end
  local live = conversation.live
  if live and live.running then
    live.session:send_request("interrupt")
  end
  conversation.cancelled = reason == M.CANCELLED or nil
  conversation.grace_until = self.now() + self.limits.grace_secs
end

return M
