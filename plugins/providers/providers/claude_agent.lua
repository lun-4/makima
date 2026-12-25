-- Claude Agent: Claude through the user's own Claude Code login. Each Makima
-- conversation runs the user's installed `claude` with its own tools,
-- settings, hooks, MCP servers and CLAUDE.md files turned off, and offers
-- Claude Makima's tools instead. Makima keeps the agent loop, tools and
-- permissions: a step ends when Claude calls one of Makima's tools, and
-- Claude's turn waits for the result the next step brings.

local anthropic = require("providers.anthropic_provider")
local claude_code = require("providers.claude_code")
local codec = require("providers.anthropic")
local compat = require("providers.openai_compat")
local conversations = require("providers.claude_agent_conversations")
local convert = require("providers.claude_agent_convert")
local thinking = require("providers.thinking")
local usage = require("providers.usage")

local M = {}

local CONTRACT = makima.api.provider_contract()
local MANUAL_DELIVERY = CONTRACT.delivery.manual

M.ID = "claude-agent"
M.STATE_DIR = "claude-agent"
M.NOT_INSTALLED = "Claude Code is not installed"
M.CACHE_FILE = "claude-agent-models.json"
M.WINDOWS_FILE = "claude-agent-windows.json"
M.RECORDS_DIR = "conversations"
M.PROBE_TTL_SECS = 60
M.USAGE_TTL_SECS = 40
-- How many Claude Code processes report context windows at the same time.
M.WINDOW_WORKERS = 4

local LONG_CONTEXT_SUFFIX = "[1m]"
-- Claude Code's own pick, which changes under the user; Makima names a model.
local CLAUDE_DEFAULT = "default"
local TIERS = { { "opus", "strong" }, { "sonnet", "medium" }, { "haiku", "weak" } }
local LOGIN_COMMAND = { "claude", "auth", "login" }

-- {model} with the levels its requests are sent as.
local function with_levels(model)
  local out = table.clone(model)
  out.thinking_levels = thinking.levels(conversations.dialect(model))
  -- A typed budget goes out as a token count, which nothing caps.
  out.thinking_levels.max_budget = nil
  return out
end

-- Copies of {models} for the cache, whose readers work the levels out again.
local function without_levels(models)
  local out = {}
  for i, model in ipairs(models) do
    out[i] = table.clone(model)
    out[i].thinking_levels = nil
  end
  return out
end

local function alias(id, tier)
  return with_levels({
    id = id,
    tier = tier,
    context_window = codec.CONTEXT_WINDOW,
    supports_thinking = true,
    supports_vision = true,
  })
end

-- Claude Code's aliases, for when no discovery was ever cached.
M.MODELS = { alias("opus", "strong"), alias("sonnet", "medium"), alias("haiku", "weak") }

-- What the Messages API charges for the models a Claude Code login gets. An
-- alias costs what the default model of its tier does.
function M.api_prices()
  local prices = {}
  for _, row in ipairs(compat.descriptors(anthropic.def)) do
    prices[#prices + 1] = { id = row.id, pricing = row.pricing }
  end
  for _, entry in ipairs(TIERS) do
    for _, row in ipairs(anthropic.def.models) do
      if row.tier == entry[2] then
        prices[#prices + 1] = { id = entry[1], pricing = row.pricing }
        break
      end
    end
  end
  return prices
end

-- Where {file} is cached, or nil where the host has no cache directory.
function M.cache_path(file)
  local dir = makima.env.cache_dir()
  return dir and makima.fs.joinpath(dir, file)
end

local function read_cache(path)
  local text = path and makima.fs.metadata(path) and makima.fs.read(path)
  local value = text and makima.json.decode(text)
  return type(value) == "table" and value or nil
end

local function write_cache(path, value)
  if not path then
    return
  end
  local _, err = makima.fs.atomic_write(path, assert(makima.json.encode(value)))
  if err then
    makima.log.warn("claude-agent: cache not written: " .. err)
  end
end

-- The models the last discovery cached at {path}, else `M.MODELS`. The host
-- resolves a saved model, and checks its `/thinking` level, against these
-- before discovery answers. The levels are worked out again, since another
-- version may have written the file.
function M.cached_models(path)
  local models = read_cache(path)
  if not models or #models == 0 then
    return M.MODELS
  end
  for i, model in ipairs(models) do
    models[i] = with_levels(model)
  end
  return models
end

local function efforts_of(row)
  return (thinking.parse_levels(type(row.supportedEffortLevels) == "table" and row.supportedEffortLevels or {}))
end

-- What {row} says about the model's thinking, for `conversations.dialect`, or
-- nil when it says nothing. Claude Code leaves the effort levels out for a model
-- without any, which counts only when {reports_effort}: other rows have them.
local function reported_thinking(row, reports_effort)
  local efforts = efforts_of(row)
  local reported = {
    efforts = #efforts > 0 and efforts or nil,
    no_effort = #efforts == 0 and reports_effort or nil,
    always_thinks = row.supportsThinkingOff == false or nil,
  }
  return next(reported) and reported or nil
end

-- A descriptor for a model {row} of Claude Code's `initialize` answer, with
-- the {context_window} Claude Code reported for it, or nil for its default.
-- Claude Code lists the newest model of each family only as an alias
-- (`opus`), so the model is named by the id the alias resolves to and keeps
-- it until the user picks another. Only aliases get a tier, so each tier's
-- default is the newest model of its family. Without a reported window, the
-- `[1m]` suffix decides.
-- {reports_effort} says whether any row of the answer has effort levels.
function M.describe(row, context_window, reports_effort)
  local value = row.value
  if type(value) ~= "string" or value == CLAUDE_DEFAULT then
    return nil
  end
  local resolved = type(row.resolvedModel) == "string" and row.resolvedModel ~= "" and row.resolvedModel or nil
  local id = resolved or value
  local tier
  if resolved and resolved ~= value then
    for _, entry in ipairs(TIERS) do
      if value:find(entry[1], 1, true) then
        tier = entry[2]
        break
      end
    end
  end
  local long = id:sub(-#LONG_CONTEXT_SUFFIX) == LONG_CONTEXT_SUFFIX
  local reported = type(context_window) == "number" and context_window > 0 and context_window or nil
  return with_levels({
    id = id,
    tier = not long and tier or nil,
    context_window = reported or (long and codec.LONG_CONTEXT_WINDOW or codec.CONTEXT_WINDOW),
    supports_thinking = row.supportsAdaptiveThinking ~= false,
    supports_vision = true,
    provider_data = reported_thinking(row, reports_effort),
  })
end

-- A descriptor for {info} when it reaches prepare undescribed, else nil.
-- Discovery lists only each family's newest model, so an older id the user
-- picked falls out of the cache and would stay unknown, and every request
-- would drop its thinking. Every Claude model thinks and sees.
function M.undescribed(info)
  if info.supports_thinking ~= nil then
    return nil
  end
  return M.describe({ value = info.id }, info.context_window)
end

-- The login's plan usage from {plan} (`claude_agent_convert.plan_usage`), or
-- nil where plan limits do not apply. Claude Code reports the windows of
-- claude.ai's usage endpoint, which the anthropic provider already reads,
-- plus per-model weekly windows, listed here before the extra-usage credits.
function M.parse_usage(plan)
  if type(plan) ~= "table" or plan.available ~= true or type(plan.rate_limits) ~= "table" then
    return nil
  end
  local rate_limits = plan.rate_limits
  local limits = anthropic.parse_usage(rate_limits).limits
  local credits = #limits > 0 and limits[#limits].kind == usage.CREDITS and table.remove(limits) or nil
  for _, row in ipairs(type(rate_limits.model_scoped) == "table" and rate_limits.model_scoped or {}) do
    if type(row) == "table" and type(row.display_name) == "string" then
      limits[#limits + 1] = anthropic.window_limit(usage.weekly(row.display_name), row)
    end
  end
  limits[#limits + 1] = credits
  return { plan = plan.plan, limits = limits }
end

-- {load}'s last result for {ttl} seconds, unless the call asks to {refresh}.
local function cached(ttl, load)
  local value, expires
  return function(refresh)
    local now = makima.time.now().secs
    if value and not refresh and now < expires then
      return value
    end
    local result, err = load(refresh)
    if result then
      value, expires = result, now + ttl
    end
    return result, err
  end
end

local function state_path(...)
  local dir = makima.env.state_dir()
  return dir and makima.fs.joinpath(dir, M.STATE_DIR, ...)
end

local function probe_deadline()
  return claude_code.clock() + claude_code.READY_TIMEOUT_SECS
end

-- Starts Claude Code for {launch} (`command`, and optionally `model` and
-- `deadline`) without a prompt, makes no model call, and runs {use} on its
-- session and `initialize` answer.
local function probe(launch, use)
  local deadline = launch.deadline or probe_deadline()
  if claude_code.clock() >= deadline then
    return nil, claude_code.PROBE_TIMEOUT
  end
  local session, err = claude_code.start(
    { command = launch.command, model = launch.model, persist = false, deadline = deadline },
    makima.uv.os_environ()
  )
  if not session then
    return nil, err
  end
  local value, probe_err = session:close_on_error(function(s)
    local init, init_err = s:initialize("")
    if not init then
      return nil, init_err
    end
    return use(s, init)
  end)
  if session:expired() then
    value, probe_err = nil, claude_code.PROBE_TIMEOUT
  end
  session:stop()
  return value, probe_err
end

local function context_window(session)
  local context = session:request("get_context_usage", { detail = "summary" })
  local tokens = type(context) == "table" and tonumber(context.rawMaxTokens)
  return tokens and tokens > 0 and tokens or nil
end

-- Adds the context window of each of {models} (`id` and `value`) to
-- {windows} by id, from Claude Code's own accounting; a model it cannot
-- answer for is left out. A session only reports the window of the model it
-- runs on, and it sends a real request to check a full model id it is
-- switched to. A process started on the model sends none.
local function measure_windows(command, deadline, models, windows)
  local taken = 0
  local function worker()
    while taken < #models do
      taken = taken + 1
      local model = models[taken]
      windows[model.id] = probe({ command = command, model = model.value, deadline = deadline }, context_window)
    end
  end
  local workers = {}
  for i = 1, math.min(M.WINDOW_WORKERS, #models) do
    workers[i] = worker
  end
  for _, result in ipairs(makima.async.gather(workers)) do
    if not result.ok then
      makima.log.warn("claude-agent: context window probe failed: " .. result.err)
    end
  end
end

-- What a model's window depends on besides the model: Claude Code's version
-- and what the account may use. Hashed, so the cache holds no address.
local function windows_owner(init)
  local account = type(init.account) == "table" and init.account or {}
  local parts = {
    init.claude_code_version,
    account.email or "",
    account.organization or "",
    account.subscriptionType or "",
  }
  return claude_code.hex(makima.crypto.sha256(makima.json.encode(parts)))
end

local function saved_windows(path, owner)
  local saved = read_cache(path)
  return saved and saved.owner == owner and type(saved.windows) == "table" and saved.windows or {}
end

-- Descriptors of the models Claude Code offers. Their context windows come
-- from {path} where an earlier discovery saved them, unless the call asks to
-- {refresh}. Everything is read before one deadline.
local function offered_models(command, path, refresh)
  local deadline = probe_deadline()
  local init, err = probe({ command = command, deadline = deadline }, function(_, init)
    return init
  end)
  if not init then
    return nil, err
  end
  local owner = windows_owner(init)
  local windows = refresh and {} or saved_windows(path, owner)
  local offered, unmeasured, seen, reports_effort = {}, {}, {}, false
  for _, row in ipairs(type(init.models) == "table" and init.models or {}) do
    reports_effort = reports_effort or #efforts_of(row) > 0
    local model = M.describe(row)
    if model and not seen[model.id] then
      seen[model.id] = true
      offered[#offered + 1] = { id = model.id, row = row }
      if not windows[model.id] then
        unmeasured[#unmeasured + 1] = { id = model.id, value = row.value }
      end
    end
  end
  if #unmeasured > 0 then
    measure_windows(command, deadline, unmeasured, windows)
    write_cache(path, { owner = owner, windows = windows })
    if claude_code.clock() >= deadline then
      return nil, claude_code.PROBE_TIMEOUT
    end
  end
  local models = {}
  for i, model in ipairs(offered) do
    models[i] = M.describe(model.row, windows[model.id], reports_effort)
  end
  return models
end

-- {cache} is where discovery is kept between runs, and {windows_cache} the
-- context windows it measured; nil keeps none.
function M.provider(cache, windows_cache)
  local spec = {
    id = M.ID,
    display_name = "Claude Agent",
    models = M.cached_models(cache),
    api_prices = M.api_prices(),
    auth = {
      {
        id = "claude",
        label = "Claude Code login",
        login = function(_, ui)
          return ui:run(LOGIN_COMMAND)
        end,
      },
    },
    docs = {
      endpoint = "local claude executable",
      notes = "Uses your Claude Code login: Makima runs your installed `claude` (2.1.345 or later) with its own tools, settings, hooks, MCP servers and CLAUDE.md files turned off, and offers Claude Makima's tools instead, so Makima's permissions apply to every call. `ANTHROPIC_API_KEY` and `ANTHROPIC_AUTH_TOKEN` are not passed on, so Claude Code bills your login rather than a key you set for the `anthropic` provider. `command` in the `[claude-agent]` section of `providers.toml` names a different `claude` executable. Claude Code retries failed requests itself, so Makima does not. With a Claude subscription login, the usage view shows your plan's 5-hour and weekly limits; a Claude Console login has none.",
    },
  }

  local function command(config)
    return type(config.command) == "string" and config.command ~= "" and config.command or nil
  end

  local state = {}
  local function shared(config)
    local key = command(config) or claude_code.COMMAND
    local entry = state[key]
    if entry then
      return entry
    end
    local records_dir = state_path(M.RECORDS_DIR)
    entry = {
      conversations = conversations.new({
        records = records_dir and conversations.file_records(records_dir) or conversations.memory_records(),
        command = command(config),
        environ = makima.uv.os_environ,
        now = function()
          return makima.time.now().secs
        end,
      }),
      status = cached(M.PROBE_TTL_SECS, function()
        return probe({ command = command(config) }, function(_, init)
          if conversations.logged_in(init.account) then
            return init.account
          end
        end)
      end),
      models = cached(M.PROBE_TTL_SECS, function(refresh)
        return offered_models(command(config), windows_cache, refresh)
      end),
      usage = cached(M.USAGE_TTL_SECS, function()
        return probe({ command = command(config) }, function(session)
          return session:request("get_usage", { skip_behaviors = true })
        end)
      end),
    }
    state[key] = entry
    return entry
  end

  -- Whether {err} only says that this machine has no Claude Code.
  local function not_installed(config, err)
    return command(config) == nil
      and err:sub(1, #claude_code.START_FAILED) == claude_code.START_FAILED
      and makima.fn.executable(claude_code.COMMAND) == 0
  end

  function spec.auth_status(_, config)
    local account, err = shared(config).status()
    if err and not_installed(config, err) then
      return { state = "missing", detail = M.NOT_INSTALLED }
    elseif err then
      return { state = "failed", detail = err }
    elseif not account then
      return { state = "missing", detail = conversations.NOT_LOGGED_IN }
    end
    return { state = "configured", detail = account.email or account.subscriptionType }
  end

  function spec.discover(_, config, refresh)
    local models, err = shared(config).models(refresh)
    if not models then
      -- Discovery is best effort: a missing or logged out Claude Code only
      -- matters to a step, and `prepare` reports it then. The cached models
      -- still describe a model already in use; `auth_status` decides whether
      -- they are listed.
      makima.log.debug("claude-agent: model discovery failed: " .. tostring(err))
      return M.cached_models(cache)
    end
    if #models == 0 then
      return M.cached_models(cache)
    end
    write_cache(cache, without_levels(models))
    return models
  end

  function spec.prepare(_, info, config)
    local entry = shared(config)
    -- Claude's session takes the conversation over as soon as the step
    -- reaches Claude Code, so delivery is marked just before.
    local instance = { request_delivery_marker = MANUAL_DELIVERY }

    function instance.stream(ctx, request, emit)
      return entry.conversations:step(request, emit, ctx.mark_request_delivery)
    end

    function instance.fetch_usage()
      local raw, err = entry.usage()
      if not raw then
        return nil, { message = tostring(err), retry = CONTRACT.retry.none }
      end
      return M.parse_usage(convert.plan_usage(raw))
    end

    function instance.end_conversation(_, conversation_id, reason)
      entry.conversations:finish(conversation_id, reason)
    end

    return instance, M.undescribed(info)
  end

  return spec
end

return M
