local anthropic = require("providers.anthropic")
local anthropic_provider = require("providers.anthropic_provider")
local compat = require("providers.openai_compat")
local http = require("providers.http")
local thinking = require("providers.thinking")
local usage = require("providers.usage")

local M = {}

M.SESSION_HEADER = "CommandCode-Session-Id"
M.SESSION_FALLBACK = "makima"
M.EMPTY_USAGE_ERROR =
  "Command Code usage response contained no credits or window limits; the endpoint schema likely changed"
M.ENVS = { "COMMANDCODE_API_KEY", "COMMAND_CODE_API_KEY", "CMD_API_KEY" }

local MODELS_PATH = "/models?view=client"
local WHOAMI_PATH = "/alpha/whoami"
local CREDITS_PATH = "/alpha/billing/credits"
local CLAUDE_PREFIX = "claude-"
local VERSION_SUFFIX = "/v1"
local MESSAGES_SUFFIX = "/v1/messages"
local OFF_EFFORT = "off"
local IMAGE = "image"
local FIVE_HOURS = 5
local MILLIS = 1000000000000
-- https://commandcode.ai/docs/provider: a body over 32 MiB is refused, so the
-- images leave room for the text.
local MAX_REQUEST_IMAGE_BYTES = 28000000

local function pricing(input, output, cache_write, cache_read)
  return { input = input, output = output, cache_write = cache_write, cache_read = cache_read }
end

local function has(list, value)
  return type(list) == "table" and table.find(list, value) ~= nil
end

local function number(value)
  return type(value) == "number" and value == value and math.abs(value) ~= math.huge and value or nil
end

function M.is_anthropic(id)
  return type(id) == "string" and id:sub(1, #CLAUDE_PREFIX) == CLAUDE_PREFIX
end

local function efforts(row)
  local levels, off = {}, false
  local declared = {}
  for _, effort in ipairs(type(row.reasoningEfforts) == "table" and row.reasoningEfforts or {}) do
    if effort == OFF_EFFORT then
      off = true
    else
      declared[effort] = true
    end
  end
  for _, level in ipairs(thinking.LEVELS) do
    if declared[level] then
      levels[#levels + 1] = level
    end
  end
  return levels, off
end

local function data_of(model)
  return type(model.provider_data) == "table" and model.provider_data or {}
end

-- The id the catalog lists {model} under, which an alias may name an older
-- release than.
local function canonical(model)
  local id = data_of(model).canonical
  return type(id) == "string" and id or model.id
end

function M.dialect(model)
  local id = canonical(model)
  if M.is_anthropic(id) then
    return anthropic.dialect({ id = id })
  end
  local data = data_of(model)
  local supported = type(data.efforts) == "table" and data.efforts or {}
  if #supported == 0 then
    return nil
  end
  return {
    supported = supported,
    adaptive = "high",
    off = data.off and OFF_EFFORT or false,
  }
end

function M.parse_model(row)
  if type(row.id) ~= "string" or row.hidden == true then
    return nil
  end
  local levels, off = efforts(row)
  local model = {
    id = row.id,
    context_window = compat.limit(row.context_length),
    max_output_tokens = compat.limit(row.maxOutputTokens)
      or (M.is_anthropic(row.id) and compat.describe(anthropic_provider.def, { id = row.id }).max_output_tokens or nil),
    supports_thinking = #levels > 0 or M.is_anthropic(row.id),
    supports_vision = has(row.inputModalities, IMAGE),
  }
  local p = type(row.pricing) == "table" and row.pricing or {}
  local input, output = number(p.inputCost), number(p.outputCost)
  if input and output then
    model.pricing = pricing(input, output, number(p.cacheWriteCost) or 0, number(p.cacheReadCost) or 0)
    model.free = input == 0 and output == 0
  end
  if #levels > 0 or off then
    model.provider_data = { efforts = levels, off = off }
  end
  return model
end

function M.list_models(ctx, client)
  local body, err = client.get_json(ctx, client.base .. MODELS_PATH)
  if err then
    return nil, err
  end
  local models, seen, aliased = {}, {}, {}
  for _, row in ipairs(type(body) == "table" and type(body.data) == "table" and body.data or {}) do
    local model = type(row) == "table" and M.parse_model(row)
    if model and not seen[model.id] then
      seen[model.id] = true
      models[#models + 1] = model
      aliased[#aliased + 1] = { model = model, aliases = row.aliases }
    end
  end
  -- After every row, so that an alias never hides a model of its own.
  for _, entry in ipairs(aliased) do
    for _, alias in ipairs(type(entry.aliases) == "table" and entry.aliases or {}) do
      if type(alias) == "string" and alias ~= "" and not seen[alias] then
        seen[alias] = true
        local copy = table.clone(entry.model)
        copy.id = alias
        copy.provider_data = table.clone(entry.model.provider_data or {})
        copy.provider_data.canonical = entry.model.id
        models[#models + 1] = copy
      end
    end
  end
  table.sort(models, function(a, b)
    return a.id < b.id
  end)
  return models
end

-- The efforts come from discovery, which may land after the model was
-- prepared, so they decide and not `supports_thinking`.
function M.encode(body, request, model)
  local d = M.dialect(model)
  if d then
    body.reasoning_effort = thinking.effort(request.thinking, d, thinking.max_budget(request.model))
  end
  return { [M.SESSION_HEADER] = M.session(request) }
end

-- The API wants one id per conversation and a new one for the next.
function M.session(request)
  local invocation = type(request.invocation) == "table" and request.invocation or {}
  return request.session_id or invocation.conversation_id or M.SESSION_FALLBACK
end

local function messages_base(base)
  local trimmed = base:gsub("/+$", "")
  if trimmed:sub(-#MESSAGES_SUFFIX) == MESSAGES_SUFFIX then
    trimmed = trimmed:sub(1, -#MESSAGES_SUFFIX - 1)
  end
  if trimmed:sub(-#VERSION_SUFFIX) == VERSION_SUFFIX then
    trimmed = trimmed:sub(1, -#VERSION_SUFFIX - 1)
  end
  return trimmed
end

function M.stream_anthropic(client, model, ctx, request, emit)
  local api = {
    base = messages_base(client.base),
    headers = function(extra)
      local headers = table.clone(extra or {})
      headers[M.SESSION_HEADER] = M.session(request)
      return client.headers(headers)
    end,
  }
  local id = canonical(model)
  if id ~= request.model.id then
    request.model = table.clone(request.model)
    request.model.id = id
  end
  return anthropic_provider.stream(api, model, ctx, request, emit)
end

function M.stream(client, model, ctx, request, emit)
  if M.is_anthropic(canonical(model)) then
    return M.stream_anthropic(client, model, ctx, request, emit)
  end
  return compat.stream(M.def, client, model, ctx, request, emit)
end

local function reset_ms(value)
  value = number(value)
  if not value or value <= 0 then
    return nil
  end
  return value < MILLIS and math.floor(value * 1000) or math.floor(value)
end

local function window_limit(raw, kind)
  if type(raw) ~= "table" then
    return nil
  end
  local used, cap = number(raw.used), number(raw.cap)
  if not used or not cap or cap <= 0 then
    return nil
  end
  return {
    kind = kind,
    percentage = usage.percent(100 * used / cap),
    reset_at = reset_ms(raw.resetAt),
  }
end

function M.parse_usage(credits)
  if type(credits) ~= "table" then
    return nil, http.config_error(M.EMPTY_USAGE_ERROR)
  end
  local limits = {}
  local windows = type(credits.windowLimits) == "table" and credits.windowLimits or {}
  local five = window_limit(windows.fiveHour, usage.hours(FIVE_HOURS))
  if five then
    limits[#limits + 1] = five
  end
  local weekly = window_limit(windows.weekly, usage.weekly())
  if weekly then
    limits[#limits + 1] = weekly
  end
  local balance = type(credits.credits) == "table" and credits.credits or {}
  local monthly = number(balance.monthlyCredits)
  local purchased = number(balance.purchasedCredits)
  local free = number(balance.freeCredits)
  if monthly or purchased or free then
    local total = (monthly or 0) + (purchased or 0) + (free or 0)
    limits[#limits + 1] = { kind = usage.CREDITS, detail = string.format("$%.2f remaining", total) }
  end
  if #limits == 0 then
    return nil, http.config_error(M.EMPTY_USAGE_ERROR)
  end
  return { limits = limits }
end

local function root(client)
  return client.base:match("^https?://[^/]+") or client.base
end

function M.fetch_usage(ctx, client)
  local base = root(client)
  local whoami, whoami_err = client.get_json(ctx, base .. WHOAMI_PATH)
  if whoami_err then
    return nil, whoami_err
  end
  local org = type(whoami) == "table" and type(whoami.org) == "table" and whoami.org or nil
  local org_id = org and type(org.id) == "string" and org.id ~= "" and org.id or nil
  local url = base .. CREDITS_PATH .. (org_id and ("?orgId=" .. http.urlencode(org_id)) or "")
  local credits, credits_err = client.get_json(ctx, url)
  if credits_err then
    return nil, credits_err
  end
  return M.parse_usage(credits)
end

M.def = {
  id = "commandcode",
  display_name = "Command Code",
  env = M.ENVS,
  base_url = "https://api.commandcode.ai/provider/v1",
  login_url = "https://commandcode.ai/settings/keys",
  model = "claude-sonnet-5-6",
  notes = "Command Code serves Anthropic models over the Messages API and other models over Chat Completions from one key. Create a Provider API key at [commandcode.ai/settings/keys](https://commandcode.ai/settings/keys) and set `COMMANDCODE_API_KEY` (or `COMMAND_CODE_API_KEY` or `CMD_API_KEY`). Models and prices come from the live `/provider/v1/models?view=client` catalog; the table above lists a few defaults. Requests carry a stable `CommandCode-Session-Id` header per conversation, as the API requires.",
  defaults = {
    context_window = 1000000,
    max_output_tokens = 65536,
    max_request_image_bytes = MAX_REQUEST_IMAGE_BYTES,
    supports_thinking = false,
    supports_vision = false,
  },
  models = {
    {
      id = "claude-sonnet-5-6",
      tier = "strong",
      pricing = pricing(2.00, 10.00, 2.50, 0.10),
      supports_thinking = true,
      supports_vision = true,
    },
    {
      id = "deepseek/deepseek-v4.1-flash",
      tier = "medium",
      pricing = pricing(0.15, 0.60, 0, 0.003),
      supports_thinking = true,
      supports_vision = true,
      provider_data = { efforts = { "low", "high", "max" }, off = true },
    },
    {
      id = "gpt-6.1-sol",
      tier = "strong",
      context_window = 1050000,
      pricing = pricing(2.00, 10.00, 2.50, 0.10),
      supports_thinking = true,
      supports_vision = true,
      provider_data = { efforts = { "low", "medium", "high", "xhigh", "max" }, off = false },
    },
    {
      id = "claude-haiku-5-5",
      tier = "weak",
      pricing = pricing(0.10, 0.50, 0.125, 0.01),
      supports_thinking = true,
      supports_vision = true,
    },
  },
  thinking = M.dialect,
  encode = M.encode,
  list_models = M.list_models,
  fetch_usage = M.fetch_usage,
}

function M.provider()
  local spec = compat.provider(M.def)
  function spec.prepare(ctx, info, config)
    local client, err = compat.client(ctx, M.def, config)
    if not client then
      return nil, err
    end
    local model = compat.describe(M.def, info)
    local instance = {
      stream = function(call_ctx, request, emit)
        return M.stream(client, compat.current(model, request), call_ctx, request, emit)
      end,
    }
    http.use_pool(instance, client.pool, function(call_ctx)
      return http.api_keys(call_ctx, config, M.def.env)
    end)
    function instance.fetch_usage(call_ctx)
      return M.fetch_usage(call_ctx, client)
    end
    return instance, model
  end
  return spec
end

M.ROUTE = {
  def = M.def,
  stream = M.stream,
  list_models = M.list_models,
}

return M
