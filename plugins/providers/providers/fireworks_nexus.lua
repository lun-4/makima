local clock = require("providers.clock")
local compat = require("providers.openai_compat")
local http = require("providers.http")
local thinking = require("providers.thinking")
local usage = require("providers.usage")

local M = {}

M.SERVERLESS_PATH = "/v1/serverless/models"
M.VERIFY_PATH = "/verifyApiKey"
M.EMPTY_USAGE_ERROR = "Fireworks Nexus usage response contained no usage windows; the endpoint schema likely changed"

local INFERENCE_SUFFIX = "/inference/v1"
local VERSION_SUFFIX = "/v1"
local IMAGE = "image"
local TEXT = "text"
local AUTO = "auto"
local FIVE_HOURS = 5
-- Fireworks sends 2048 tokens when a request names no limit, and lowers a
-- larger one to what the context window leaves.
local MAX_OUTPUT_TOKENS = 131072
-- https://docs.fireworks.ai/guides/querying-vision-language-models: base64
-- images total under 10 MB per request.
local MAX_REQUEST_IMAGE_BYTES = 9500000
local DIALECT = { supported = { "low", "medium", "high", "xhigh", "max" }, adaptive = "high", off = "none" }
-- https://docs.fireworks.ai/api-reference/post-chatcompletions: these take
-- three levels and refuse `none`.
local THREE_LEVELS = { supported = { "low", "medium", "high" }, adaptive = "high", off = false }
local THREE_LEVEL_PREFIXES = { "gpt-oss", "minimax-m2" }

local function pricing(input, output, cache_read)
  return { input = input, output = output, cache_write = 0, cache_read = cache_read }
end

local function last_segment(id)
  return id:match("([^/]+)$") or id
end

local function has(list, value)
  return type(list) == "table" and table.find(list, value) ~= nil
end

local function origin(base)
  local trimmed = base:gsub("/+$", "")
  if trimmed:sub(-#INFERENCE_SUFFIX) == INFERENCE_SUFFIX then
    return trimmed:sub(1, -#INFERENCE_SUFFIX - 1)
  end
  if trimmed:sub(-#VERSION_SUFFIX) == VERSION_SUFFIX then
    return trimmed:sub(1, -#VERSION_SUFFIX - 1)
  end
  return trimmed
end

local function row_pricing(row)
  local input, output, cache_read
  for _, item in ipairs(type(row.pricing) == "table" and row.pricing or {}) do
    local sku = type(item.sku) == "string" and item.sku or ""
    local amount = type(item.amount) == "string" and tonumber(item.amount) or nil
    if amount then
      if sku:find("output", 1, true) then
        output = amount
      elseif sku:find("input", 1, true) then
        if sku:find("uncached", 1, true) then
          input = amount
        else
          cache_read = amount
        end
      end
    end
  end
  if input and output then
    return pricing(input, output, cache_read or 0)
  end
end

local function chat_row(row)
  if type(row.id) ~= "string" then
    return false
  end
  local outputs = row.output_modalities
  return type(outputs) ~= "table" or has(outputs, TEXT)
end

local function row_score(row)
  local mode, geo = row.serverless_mode, row.inference_geo
  local global = geo == nil or geo == "global"
  if mode == "standard" and global and not row.usage_identifier then
    return 0
  elseif mode == "standard" and global then
    return 1
  elseif mode == "standard" then
    return 2
  elseif mode == "priority" then
    return 3
  end
  return 4
end

local function candidate_ids(row)
  local base = last_segment(row.id)
  local ids = { base }
  local seen = { [base] = true }
  local function add(id)
    if type(id) == "string" and id ~= "" and not seen[id] then
      seen[id] = true
      ids[#ids + 1] = id
    end
  end
  if type(row.usage_identifier) == "string" then
    add(last_segment(row.usage_identifier))
  end
  for _, alias in ipairs(type(row.aliases) == "table" and row.aliases or {}) do
    add(last_segment(alias))
  end
  return ids
end

local function descriptor(id, row)
  return {
    id = id,
    context_window = compat.limit(row.context_length),
    pricing = row_pricing(row),
    supports_thinking = true,
    supports_vision = has(row.input_modalities, IMAGE),
  }
end

function M.parse_models(body)
  local rows = type(body) == "table" and type(body.data) == "table" and body.data or {}
  local best = {}
  for _, row in ipairs(rows) do
    if type(row) == "table" and chat_row(row) then
      local score = row_score(row)
      for _, id in ipairs(candidate_ids(row)) do
        local chosen = best[id]
        if not chosen or score < chosen.score then
          best[id] = { row = row, score = score }
        end
      end
    end
  end
  local models = {}
  for id, chosen in pairs(best) do
    models[#models + 1] = descriptor(id, chosen.row)
  end
  table.sort(models, function(a, b)
    return a.id < b.id
  end)
  return models
end

function M.list_models(ctx, client)
  local body, err = client.get_json(ctx, origin(client.base) .. M.SERVERLESS_PATH)
  if err then
    return nil, err
  end
  return M.parse_models(body)
end

function M.dialect(model)
  for _, prefix in ipairs(THREE_LEVEL_PREFIXES) do
    if model.id and model.id:sub(1, #prefix) == prefix then
      return THREE_LEVELS
    end
  end
  return DIALECT
end

function M.encode(body, request, model)
  if model.supports_thinking then
    body.reasoning_effort = thinking.effort(request.thinking, M.dialect(model), thinking.max_budget(request.model))
  end
  body.prompt_cache_key = request.session_id
end

local function header(headers, name)
  if not headers then
    return nil
  end
  local direct = headers[name]
  if direct then
    return direct
  end
  for key, value in pairs(headers) do
    if key:lower() == name then
      return value
    end
  end
end

local function parse_window(raw, kind)
  if type(raw) ~= "table" or type(raw.usedPercent) ~= "number" then
    return nil
  end
  return {
    kind = kind,
    percentage = usage.percent(raw.usedPercent),
    reset_at = clock.parse_rfc3339(raw.endTime),
  }
end

local function plan_label(plans)
  local list = type(plans) == "table" and type(plans.nexusPlans) == "table" and plans.nexusPlans or {}
  for _, plan in ipairs(list) do
    if type(plan) == "table" and (plan.state == "ACTIVE" or plan.state == "CANCELING") then
      local level = plan.level or plan.tier
      if type(level) == "string" and level ~= "" then
        return level:sub(1, 1):upper() .. level:sub(2):lower()
      end
    end
  end
end

function M.parse_usage(usage_body, plans)
  if type(usage_body) ~= "table" then
    return nil, http.config_error(M.EMPTY_USAGE_ERROR)
  end
  local limits = {}
  local rolling = parse_window(usage_body.rollingWindow, usage.hours(FIVE_HOURS))
  if rolling then
    limits[#limits + 1] = rolling
  end
  local monthly = parse_window(usage_body.monthly, "Monthly")
  if monthly then
    limits[#limits + 1] = monthly
  end
  if #limits == 0 then
    return nil, http.config_error(M.EMPTY_USAGE_ERROR)
  end
  return { limits = limits, plan = plan_label(plans) }
end

function M.fetch_usage(ctx, client)
  local base = origin(client.base)
  local response, err = http.send(ctx, { url = base .. M.VERIFY_PATH, headers = client.headers() })
  if not response then
    return nil, err
  end
  local headers = response.headers
  response:close()
  local account = header(headers, "x-fireworks-account-id")
  local email = header(headers, "x-fireworks-developer-email")
  if not account or not email then
    return nil
  end
  account = account:gsub("^accounts/", "")
  local filter = http.urlencode(string.format('email="%s"', email))
  local users, users_err =
    client.get_json(ctx, string.format("%s/v1/accounts/%s/users?filter=%s&pageSize=2", base, account, filter))
  if users_err then
    return nil, users_err
  end
  local rows = type(users) == "table" and type(users.users) == "table" and users.users or {}
  if #rows ~= 1 or type(rows[1].name) ~= "string" then
    return nil
  end
  local resource = rows[1].name
  local usage_body, usage_err = client.get_json(ctx, base .. "/v1/" .. resource .. "/nexusPlanUsage")
  if usage_err then
    return nil, usage_err
  end
  local plan_resource = resource:match("^(accounts/[^/]+)") or ("accounts/" .. account)
  local plans = client.get_json(ctx, base .. "/v1/" .. plan_resource .. "/nexusPlans")
  return M.parse_usage(usage_body, type(plans) == "table" and plans or nil)
end

M.def = {
  id = "fireworks-nexus",
  display_name = "Fireworks Nexus",
  env = "FIREWORKS_NEXUS_API_KEY",
  base_url = "https://api.fireworks.ai/inference/v1",
  login_url = "https://nexus.fireworks.ai/settings/api-keys",
  model = AUTO,
  notes = "Fireworks Nexus serves open models and Nexus Auto (`auto`) through the Fireworks gateway. Create a key in [Nexus settings](https://nexus.fireworks.ai/settings/api-keys) and set `FIREWORKS_NEXUS_API_KEY`. Use short model ids such as `auto`, `glm-5p3`, `kimi-k3p1-pro`, or `deepseek-v4p1-flash-1214-ultrafast`; the live serverless listing supplies the plan's models and prices. Requires a Nexus plan (Pro, Max, Ultra, or Enterprise).",
  defaults = {
    context_window = 1048576,
    max_output_tokens = MAX_OUTPUT_TOKENS,
    max_request_image_bytes = MAX_REQUEST_IMAGE_BYTES,
    supports_thinking = true,
    supports_vision = false,
  },
  models = {
    {
      id = AUTO,
      tier = "medium",
      context_window = 1048575,
      max_output_tokens = 131072,
      supports_vision = true,
    },
    {
      id = "deepseek-v4p1-flash-1214",
      tier = "medium",
      pricing = pricing(0.15, 0.60, 0.003),
      supports_vision = true,
    },
    {
      id = "glm-5p3",
      tier = "medium",
      pricing = pricing(1.40, 4.40, 0.26),
    },
    {
      id = "kimi-k3p1-pro",
      tier = "strong",
      pricing = pricing(2.00, 10.00, 0.20),
      supports_vision = true,
    },
    {
      id = "minimax-m4",
      tier = "medium",
      pricing = pricing(0.80, 3.10, 0.05),
      supports_vision = true,
    },
  },
  thinking = M.dialect,
  encode = M.encode,
  list_models = M.list_models,
  fetch_usage = M.fetch_usage,
}

return M
