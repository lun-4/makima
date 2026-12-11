-- Claude Agent: Claude through the user's own Claude Code login. Each Makima
-- conversation runs the user's installed `claude` with its own tools,
-- settings, hooks, MCP servers and CLAUDE.md files turned off, and offers
-- Claude Makima's tools instead. Makima keeps the agent loop, tools and
-- permissions: a step ends when Claude calls one of Makima's tools, and
-- Claude's turn waits for the result the next step brings.

local anthropic = require("providers.anthropic_provider")
local claude_code = require("providers.claude_code")
local codec = require("providers.anthropic")
local conversations = require("providers.claude_agent_conversations")
local convert = require("providers.claude_agent_convert")
local usage = require("providers.usage")

local M = {}

local CONTRACT = makima.api.provider_contract()
local MANUAL_DELIVERY = CONTRACT.delivery.manual

M.ID = "claude-agent"
M.STATE_DIR = "claude-agent"
M.CACHE_FILE = "claude-agent-models.json"
-- Claude Code keeps a session's transcript per working directory, so every
-- process runs in this one under the state directory, which lets a session
-- resume wherever Makima runs. Claude has no tools that touch it.
M.WORKDIR = "workdir"
M.RECORDS_DIR = "conversations"
M.PROBE_TTL_SECS = 60
M.USAGE_TTL_SECS = 40

local LONG_CONTEXT_SUFFIX = "[1m]"
-- Claude Code's own pick, which changes under the user; Makima names a model.
local CLAUDE_DEFAULT = "default"
local TIERS = { { "opus", "strong" }, { "sonnet", "medium" }, { "haiku", "weak" } }
local LOGIN_COMMAND = { "claude", "auth", "login" }

local function alias(id, tier)
  return {
    id = id,
    tier = tier,
    context_window = codec.CONTEXT_WINDOW,
    supports_thinking = true,
    supports_vision = true,
  }
end

-- Claude Code's aliases, for when no discovery was ever cached.
M.MODELS = { alias("opus", "strong"), alias("sonnet", "medium"), alias("haiku", "weak") }

-- Where discovery is cached, or nil where the host has no cache directory.
function M.cache_path()
  local dir = makima.env.cache_dir()
  return dir and makima.fs.joinpath(dir, M.CACHE_FILE)
end

-- The models the last discovery cached at {path}, else `M.MODELS`. The host
-- resolves a saved model, and checks its `/thinking` level, against these
-- before discovery answers.
function M.cached_models(path)
  local text = path and makima.fs.metadata(path) and makima.fs.read(path)
  local models = text and makima.json.decode(text)
  if type(models) == "table" and #models > 0 then
    return models
  end
  return M.MODELS
end

-- A descriptor for a model {row} of Claude Code's `initialize` answer, with
-- the {context_window} Claude Code reported for it, or nil for its default.
-- Claude Code lists the newest model of each family only as an alias
-- (`opus`), so the model is named by the id the alias resolves to and keeps
-- it until the user picks another. Only aliases get a tier, so each tier's
-- default is the newest model of its family. Without a reported window, the
-- `[1m]` suffix decides.
function M.describe(row, context_window)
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
  return {
    id = id,
    tier = not long and tier or nil,
    context_window = reported or (long and codec.LONG_CONTEXT_WINDOW or codec.CONTEXT_WINDOW),
    supports_thinking = row.supportsAdaptiveThinking ~= false,
    supports_vision = true,
  }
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

-- {load} with its answer kept for {ttl} seconds, failures included.
local function cached(ttl, load)
  local entry
  return function()
    local now = makima.time.now().secs
    if not entry or now >= entry.expires then
      local value, err = load()
      entry = { value = value, err = err, expires = now + ttl }
    end
    return entry.value, entry.err
  end
end

local function state_path(...)
  local dir = makima.env.state_dir()
  return dir and makima.fs.joinpath(dir, M.STATE_DIR, ...)
end

-- The directory every Claude Code process runs in, created on first use, or
-- nil to run in Makima's own where the host has no state directory.
local function workdir()
  local dir = state_path(M.WORKDIR)
  if dir then
    makima.fs.mkdir(dir, { parents = true })
  end
  return dir
end

-- Starts Claude Code without a prompt, makes no model call, and runs {use}
-- on its session and `initialize` answer.
local function probe(command, use)
  local session, err = claude_code.start({ command = command, persist = false }, workdir(), makima.uv.os_environ())
  if not session then
    return nil, err
  end
  local init, init_err = session:initialize("")
  local value, use_err
  if init then
    value, use_err = use(session, init)
  end
  session:stop()
  return value, init_err or use_err
end

-- Each model's context window from Claude Code's own accounting; a model it
-- cannot answer for is left out.
local function context_windows(session, models)
  local windows = {}
  for _, row in ipairs(models) do
    if session:request("set_model", { model = row.value }) then
      local context = session:request("get_context_usage", { detail = "summary" })
      local tokens = type(context) == "table" and tonumber(context.rawMaxTokens)
      if tokens and tokens > 0 then
        windows[row.value] = tokens
      end
    end
  end
  return windows
end

-- {cache} is where discovery is kept between runs, nil to keep none.
function M.provider(cache)
  local spec = {
    id = M.ID,
    display_name = "Claude Agent",
    models = M.cached_models(cache),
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
      endpoint = "your installed `claude`",
      notes = "Uses your Claude Code login: Makima runs your installed `claude` (2.1.345 or later) with its own tools, settings, hooks, MCP servers and CLAUDE.md files turned off, and offers Claude Makima's tools instead, so Makima's permissions apply to every call. `command` in the `[claude-agent]` section of `providers.toml` names a different `claude` executable. Claude Code retries failed requests itself, so Makima does not. With a Claude subscription login, the usage view shows your plan's 5-hour and weekly limits; an API key login has none.",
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
        cwd = workdir,
        now = function()
          return makima.time.now().secs
        end,
      }),
      status = cached(M.PROBE_TTL_SECS, function()
        return probe(command(config), function(_, init)
          return { version = init.claude_code_version, account = init.account or {} }
        end)
      end),
      models = cached(M.PROBE_TTL_SECS, function()
        return probe(command(config), function(session, init)
          local models = type(init.models) == "table" and init.models or {}
          return { models = models, windows = context_windows(session, models) }
        end)
      end),
      usage = cached(M.USAGE_TTL_SECS, function()
        return probe(command(config), function(session)
          return session:request("get_usage", { skip_behaviors = true })
        end)
      end),
    }
    state[key] = entry
    return entry
  end

  function spec.auth_status(_, config)
    local status, err = shared(config).status()
    if not status then
      return { state = "failed", detail = err }
    elseif not conversations.logged_in(status.account) then
      return { state = "missing", detail = conversations.NOT_LOGGED_IN }
    end
    return { state = "configured", detail = status.account.email or status.account.subscriptionType }
  end

  function spec.discover(_, config)
    local found, err = shared(config).models()
    if not found then
      -- Discovery is best effort: a missing or logged out Claude Code only
      -- matters to a step. `prepare` reports it then, and `auth_status`
      -- from the login picker, so the cached models stay listed.
      makima.log.debug("claude-agent: model discovery failed: " .. tostring(err))
      return M.cached_models(cache)
    end
    local models, seen = {}, {}
    for _, row in ipairs(found.models) do
      local model = M.describe(row, found.windows[row.value])
      if model and not seen[model.id] then
        seen[model.id] = true
        models[#models + 1] = model
      end
    end
    if cache and #models > 0 then
      local _, write_err = makima.fs.atomic_write(cache, assert(makima.json.encode(models)))
      if write_err then
        makima.log.warn("claude-agent: model cache not written: " .. write_err)
      end
    end
    return #models > 0 and models or M.cached_models(cache)
  end

  function spec.prepare(_, _, config)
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

    return instance
  end

  return spec
end

return M
