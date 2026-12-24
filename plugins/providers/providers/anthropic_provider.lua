-- The Anthropic provider: the Messages API with API keys, or Bedrock when
-- `CLAUDE_CODE_USE_BEDROCK=1`. Bedrock is a mode of this provider, not a
-- provider of its own.

local bedrock = require("providers.bedrock")
local clock = require("providers.clock")
local codec = require("providers.anthropic")
local compat = require("providers.openai_compat")
local http = require("providers.http")
local usage = require("providers.usage")
local util = require("providers.util")

local M = {}

local MESSAGES_PATH = "/v1/messages"
local MODELS_PATH = "/v1/models?limit=1000"
local USAGE_PATH = "/api/oauth/usage"
local BETA_HEADER = "anthropic-beta"
local OAUTH_BETA = "oauth-2025-04-20"
local AUTHORIZATION = "authorization"
local LONG_CONTEXT_SUFFIX = "-1m"
-- https://platform.claude.com/docs/en/build-with-claude/vision gives a size in
-- base64, 10 MB for the API and 5 MB for Bedrock, which is 4/3 of the bytes.
local MAX_IMAGE_BYTES = 7500000
local BEDROCK_MAX_IMAGE_BYTES = 3750000
-- https://platform.claude.com/docs/en/api/overview gives Bedrock 20 MB for a
-- whole request (AWS itself 25). The rest is for the text: a million tokens of
-- it take about 4 MB.
local BEDROCK_MAX_REQUEST_IMAGE_BYTES = 15000000
local NO_LONG_CONTEXT = '%s has no 1M context window, use it without "-1m"'
-- For a release without a row.
local FAMILY_TIERS = { haiku = "weak", sonnet = "medium", opus = "strong", fable = "strong", mythos = "strong" }
local FIVE_HOURS = 5
local MONEY_EXPONENT = 2
local USD = "USD"

local function pricing(input, output, cache_write, cache_read, fast)
  return { input = input, output = output, cache_write = cache_write, cache_read = cache_read, fast = fast }
end

local SONNET = pricing(3.00, 15.00, 3.75, 0.30)
local OPUS = pricing(5.00, 25.00, 6.25, 0.50)
local FAST_OPUS = pricing(5.00, 25.00, 6.25, 0.50, { input = 10.00, output = 50.00 })

-- The config error for a `-1m` {id} whose model has a 200k window, or nil.
local function refuse(id)
  local bare, long = codec.strip_long_context(id)
  if long and codec.context_window(id) < codec.LONG_CONTEXT_WINDOW then
    return http.config_error(NO_LONG_CONTEXT:format(bare))
  end
end

local NOTES = [[
Claude models from 4.6 on have a 1M token context window, and Makima uses all of it. You no longer need the `-1m` suffix: `claude-opus-4-8-1m` still works and means `claude-opus-4-8`. Models before 4.6 have a 200K window and refuse the suffix.

`claude-opus-5-6` and the Fable and Mythos models need an organization that lets Anthropic keep prompts and replies for 30 days, or one that may use the model with zero data retention. Without either, Anthropic answers with an error and you have to pick another model. `claude-sonnet-5-6` has no such rule.

Anthropic's API has no fast mode for `claude-opus-5-6`. To use `/fast`, pick `claude-opus-5-5`.

An `anthropic-beta` header that you set under `headers` is sent together with the beta names Makima needs.

#### Amazon Bedrock

If you already use Claude through AWS Bedrock, set `CLAUDE_CODE_USE_BEDROCK=1` and every Anthropic request goes through Bedrock instead, with the same models and features except fast mode. A Bedrock id such as `us.anthropic.claude-opus-4-8` works as a model too.

You need `AWS_REGION` and one of these for auth:

| Method | Env vars |
|--------|----------|
| IAM credentials | `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` (and optionally `AWS_SESSION_TOKEN`) |
| Credentials file | `AWS_PROFILE` (defaults to `default`), reads `~/.aws/credentials` |
| Bearer token | `AWS_BEARER_TOKEN_BEDROCK` |
| Container credentials | `AWS_CONTAINER_CREDENTIALS_FULL_URI` |
| Gateway proxy | `CLAUDE_CODE_SKIP_BEDROCK_AUTH=1` + `ANTHROPIC_BEDROCK_BASE_URL` (skips signing, for a proxy that handles auth) |

`ANTHROPIC_MODEL` overrides the model and `ANTHROPIC_BEDROCK_BASE_URL` the endpoint. Makima still shows the model you picked, with the limits and the price of the one it calls. These names match Claude Code, so a Bedrock setup from there works here as is.]]

-- The id in the model table that names the same release as {id}, or a text that
-- no row starts. A newer release has a price of its own and may have no fast
-- mode, so it never takes the row of an older one.
local function row_id(id)
  local release = codec.release(id)
  for _, row in ipairs(release and M.def.models or {}) do
    for _, known in ipairs({ row.id, table.unpack(row.aliases or {}) }) do
      if codec.release(known) == release then
        return known
      end
    end
  end
  return release
end

-- The first row of a tier is its default.
-- https://platform.claude.com/docs/en/build-with-claude/fast-mode
M.def = {
  id = "anthropic",
  display_name = "Anthropic",
  env = "ANTHROPIC_API_KEY",
  base_url = "https://api.anthropic.com",
  login_url = "https://console.anthropic.com/settings/keys",
  model = "claude-sonnet-5-6",
  notes = NOTES,
  defaults = {
    max_output_tokens = codec.MAX_OUTPUT_TOKENS,
    supports_thinking = true,
    supports_vision = true,
    -- For models since 4.7. An older one reads no more than its row says.
    max_image_edge = 2576,
    max_image_bytes = MAX_IMAGE_BYTES,
    supports_tool_examples = true,
    supports_fast = false,
  },
  models = {
    -- A prompt over 100,000 tokens costs five times as much. A price here cannot
    -- depend on the prompt, so makima shows too little for those.
    { id = "claude-haiku-5-5", tier = "weak", pricing = pricing(0.10, 0.50, 0.125, 0.01) },
    {
      id = "claude-haiku-4-5",
      tier = "weak",
      max_output_tokens = 64000,
      max_image_edge = 1568,
      pricing = pricing(1.00, 5.00, 1.25, 0.10),
    },
    {
      id = "claude-sonnet-5-6",
      aliases = { "claude-sonnet-5-5" },
      tier = "medium",
      pricing = pricing(2.00, 10.00, 2.50, 0.10),
    },
    { id = "claude-sonnet-5", tier = "medium", pricing = pricing(2.00, 10.00, 2.50, 0.20) },
    { id = "claude-sonnet-4-6", tier = "medium", max_image_edge = 1568, pricing = SONNET },
    { id = "claude-sonnet-4-5", tier = "medium", max_output_tokens = 64000, max_image_edge = 1568, pricing = SONNET },
    { id = "claude-sonnet-4", tier = "medium", max_output_tokens = 64000, max_image_edge = 1568, pricing = SONNET },
    -- Fast mode on Google Cloud only.
    { id = "claude-opus-5-6", tier = "strong", pricing = pricing(4.00, 20.00, 5.00, 0.20) },
    { id = "claude-opus-5", tier = "strong", supports_fast = true, pricing = FAST_OPUS },
    {
      id = "claude-opus-5-5",
      tier = "strong",
      supports_fast = true,
      pricing = pricing(4.00, 20.00, 5.00, 0.20, { input = 8.00, output = 40.00 }),
    },
    -- Fast mode withdrawn on 2026-11-30.
    { id = "claude-opus-4-8", tier = "strong", pricing = OPUS },
    -- Fast mode withdrawn on 2026-07-24.
    { id = "claude-opus-4-7", tier = "strong", pricing = OPUS },
    -- Fast mode withdrawn on 2026-06-29.
    { id = "claude-opus-4-6", tier = "strong", max_image_edge = 1568, pricing = OPUS },
    { id = "claude-opus-4-5", tier = "strong", max_output_tokens = 64000, max_image_edge = 1568, pricing = OPUS },
    {
      id = "claude-fable-5",
      aliases = { "claude-mythos-5" },
      tier = "strong",
      pricing = pricing(10.00, 50.00, 12.50, 1.00),
    },
    {
      id = "claude-fable-5-1",
      aliases = { "claude-mythos-5-1" },
      tier = "strong",
      pricing = pricing(10.00, 50.00, 12.50, 0.25),
    },
    {
      id = "claude-fable-5-2",
      aliases = { "claude-mythos-5-2" },
      tier = "strong",
      supports_fast = true,
      pricing = pricing(8.00, 40.00, 10.00, 0.20, { input = 16.00, output = 80.00 }),
    },
    {
      id = "claude-opus-4-0",
      aliases = { "claude-opus-4-1", "claude-opus-4-20250514" },
      tier = "strong",
      max_output_tokens = 32000,
      max_image_edge = 1568,
      pricing = pricing(15.00, 75.00, 18.75, 1.50),
    },
  },
  thinking = codec.dialect,
  row_id = row_id,
  adjust = function(model)
    model.tier = model.tier or FAMILY_TIERS[select(2, codec.release(model.id))]
    model.context_window, model.max_images, model.max_request_image_bytes = codec.limits(model)
    if bedrock.enabled() then
      model.supports_fast = false
      model.max_image_bytes = BEDROCK_MAX_IMAGE_BYTES
      model.max_request_image_bytes = BEDROCK_MAX_REQUEST_IMAGE_BYTES
    end
    return model
  end,
}

-- The origin of a base URL, which may still carry `/v1/messages` or a query.
function M.origin(base_url)
  local origin = util.strip_slash(base_url:match("^[^?#]*"))
  if origin:sub(-#MESSAGES_PATH) == MESSAGES_PATH then
    return origin:sub(1, -#MESSAGES_PATH - 1)
  end
  return origin
end

-- Keys, origin and headers from `providers.toml` {config}, or nil plus an
-- error.
local function client(ctx, config)
  local keys, err = http.api_keys(ctx, config, M.def.env)
  if not keys then
    return nil, err
  end
  local configured, header_err = http.headers(M.def.id, {}, config.headers)
  if not configured then
    return nil, header_err
  end
  local api = { base = M.origin(compat.base_url(M.def, config)), pool = http.key_pool(keys) }
  -- {extra} plus the key, with configured headers replacing any of them.
  function api.headers(extra)
    local headers = table.clone(extra or {})
    headers["x-api-key"] = api.pool.current()
    for name, value in pairs(configured) do
      http.set_header(headers, name, value)
    end
    return headers
  end
  function api.get_json(call_ctx, url, extra)
    local response, send_err = http.send(call_ctx, { url = url, headers = api.headers(codec.headers(extra)) })
    if not response then
      return nil, send_err
    end
    return http.read_json(response)
  end
  return api
end

-- {rows} with the `-1m` id that a user may still name a model with a 1M window
-- by.
local function with_unlisted_ids(rows)
  for _, row in ipairs(rows) do
    local long = codec.limits(row) >= codec.LONG_CONTEXT_WINDOW
    row.unlisted_ids = long and { row.id .. LONG_CONTEXT_SUFFIX } or nil
  end
  return rows
end

-- Every listed model with the context window the API reports for it. {api} has
-- `base` and `get_json(ctx, url, extra)`.
function M.list_models(ctx, api)
  local rows, after = {}, nil
  repeat
    local url = api.base .. MODELS_PATH .. (after and "&after_id=" .. after or "")
    local page, err = api.get_json(ctx, url)
    if err then
      return nil, err
    end
    page = type(page) == "table" and page or {}
    for _, model in ipairs(type(page.data) == "table" and page.data or {}) do
      if type(model) == "table" and type(model.id) == "string" then
        local reported = compat.limit(model.max_input_tokens)
        rows[#rows + 1] = { id = model.id, context_window = reported ~= 0 and reported or nil }
      end
    end
    after = type(page.last_id) == "string" and page.last_id or nil
  until not page.has_more or not after
  table.sort(rows, function(a, b)
    return a.id < b.id
  end)
  return with_unlisted_ids(rows)
end

-- Overage reads above 100, so unlike `usage.percent` there is no upper bound.
local function percent(value)
  return type(value) == "number" and math.max(0, math.floor(value + 0.5)) or nil
end

local function spent(minor_units, exponent, currency)
  local amount = minor_units / 10 ^ (type(exponent) == "number" and exponent or MONEY_EXPONENT)
  if currency == nil or currency == USD then
    return string.format("$%.2f spent", amount)
  end
  return string.format("%.2f %s spent", amount, currency)
end

local function object(value)
  return type(value) == "table" and value or nil
end

local function window(limit)
  if limit.kind == "session" then
    return usage.hours(FIVE_HOURS)
  elseif limit.kind == "weekly_all" then
    return usage.weekly()
  elseif limit.kind == "weekly_scoped" then
    local model = object(object(limit.scope) and limit.scope.model)
    local name = model and model.display_name
    return usage.weekly(type(name) == "string" and name or nil)
  end
  return usage.other(limit.kind)
end

local function credits(body)
  local spend, extra = object(body.spend), object(body.extra_usage)
  local percentage, detail
  if spend and spend.enabled == true then
    local used = object(spend.used)
    percentage = percent(spend.percent) or 0
    detail = used and type(used.amount_minor) == "number" and spent(used.amount_minor, used.exponent, used.currency)
  elseif not spend and extra and extra.is_enabled == true and percent(extra.utilization) then
    percentage = percent(extra.utilization)
    detail = type(extra.used_credits) == "number" and spent(extra.used_credits, extra.decimal_places, extra.currency)
  else
    return nil
  end
  return { kind = usage.CREDITS, percentage = percentage, detail = detail or nil }
end

-- A weekly window scoped to a model reads as the model's initial in compact
-- views (`ws` for Sonnet, `wf` for Fable).
local function limit_row(kind, percentage, resets_at)
  local model = object(kind.Weekly) and kind.Weekly.model
  return {
    kind = kind,
    percentage = percentage,
    reset_at = clock.parse_rfc3339(resets_at),
    ui_shortname_hint = type(model) == "string" and model:match("^%a") and model:sub(1, 1):lower() or nil,
  }
end

-- A usage window `{ utilization, resets_at }` as a limit of {kind}, or nil
-- when it has no utilization.
function M.window_limit(kind, window_usage)
  window_usage = object(window_usage)
  local percentage = window_usage and percent(window_usage.utilization)
  return percentage and limit_row(kind, percentage, window_usage.resets_at) or nil
end

-- The OAuth usage response: its `limits` rows, or the older per-window
-- fields without them, then the extra-usage credits.
function M.parse_usage(body)
  body = object(body) or {}
  local limits = {}
  for _, limit in ipairs(object(body.limits) or {}) do
    if object(limit) and type(limit.kind) == "string" and percent(limit.percent) then
      limits[#limits + 1] = limit_row(window(limit), percent(limit.percent), limit.resets_at)
    end
  end
  if #limits == 0 then
    for _, lane in ipairs({
      { usage.hours(FIVE_HOURS), body.five_hour },
      { usage.weekly(), body.seven_day },
      { usage.weekly("Sonnet"), body.seven_day_sonnet },
      { usage.weekly("Opus"), body.seven_day_opus },
    }) do
      limits[#limits + 1] = M.window_limit(lane[1], lane[2])
    end
  end
  limits[#limits + 1] = credits(body)
  return { limits = limits }
end

local function authorized(headers)
  for name in pairs(headers) do
    if name:lower() == AUTHORIZATION then
      return true
    end
  end
  return false
end

-- Subscription quota for {api}. It exists only for OAuth tokens, which
-- arrive as an `Authorization` header; API keys have none.
function M.fetch_usage(ctx, api)
  if not authorized(api.headers()) then
    return nil
  end
  local body, err = api.get_json(ctx, api.base .. USAGE_PATH, { [BETA_HEADER] = OAUTH_BETA })
  if err then
    return nil, err
  end
  return M.parse_usage(body)
end

-- Adds the names in {betas} to the `anthropic-beta` header that {headers} may
-- have from the user's configuration, each name once.
local function join_betas(headers, betas)
  local names = {}
  local function add(value)
    for part in value:gmatch("[^,]+") do
      local name = util.trim(part)
      if name ~= "" and not table.find(names, name) then
        names[#names + 1] = name
      end
    end
  end
  for name, value in pairs(headers) do
    if name:lower() == BETA_HEADER then
      add(value)
    end
  end
  add(betas or "")
  if #names > 0 then
    http.set_header(headers, BETA_HEADER, table.concat(names, ","))
  end
end

-- Streams {request} to the Messages API at {api} (`base` origin and
-- `headers(extra)`) for descriptor {model}.
function M.stream(api, model, ctx, request, emit)
  -- A stale fast flag must never bill an ineligible model at the fast rate.
  request.fast = request.fast and model.supports_fast == true
  -- A gateway may refuse a beta it does not know.
  local binding = api.base == M.def.base_url and codec.binds_thinking(request.model.id)
  local headers = api.headers(codec.headers())
  join_betas(headers, codec.beta_header(request, binding))
  local body = codec.build_request(request)
  if binding then
    codec.drop_stale_thinking(body)
  end
  return codec.post(ctx, api.base .. MESSAGES_PATH, headers, body, emit)
end

-- The Messages API over a gateway or custom {client}, which wants the bare
-- origin.
local function messages_api(client)
  return {
    base = M.origin(client.base),
    headers = client.headers,
    get_json = function(ctx, url, extra)
      return client.get_json(ctx, url, codec.headers(extra))
    end,
  }
end

-- How a gateway or custom section reaches this provider (see `routes.lua`).
M.ROUTE = {
  def = M.def,
  refuse = refuse,
  stream = function(client, model, ctx, request, emit)
    return M.stream(messages_api(client), model, ctx, request, emit)
  end,
  list_models = function(ctx, client)
    return M.list_models(ctx, messages_api(client))
  end,
}

local function api_instance(ctx, model, config)
  local api, err = client(ctx, config)
  if not api then
    return nil, err
  end
  return {
    key_count = function()
      return api.pool.count
    end,
    rotate_key = function()
      return api.pool.rotate()
    end,
    reload_auth = function(call_ctx)
      local keys, key_err = http.api_keys(call_ctx, config, M.def.env)
      if not keys then
        return nil, key_err
      end
      api.pool = http.key_pool(keys)
    end,
    stream = function(call_ctx, request, emit)
      return M.stream(api, model, call_ctx, request, emit)
    end,
    fetch_usage = function(call_ctx)
      return M.fetch_usage(call_ctx, api)
    end,
  }
end

function M.provider()
  local spec = compat.provider(M.def)
  local key_status = spec.auth_status
  local listed = {}

  local function list(rows)
    for _, row in ipairs(rows) do
      listed[row.id] = true
    end
    return with_unlisted_ids(rows)
  end
  list(spec.models)

  function spec.auth_status(ctx, config)
    if bedrock.enabled() then
      return bedrock.auth_status(ctx)
    end
    return key_status(ctx, config)
  end

  function spec.discover(ctx, config)
    local api = not bedrock.enabled() and client(ctx, config)
    if not api then
      return list(compat.descriptors(M.def))
    end
    local rows, err = M.list_models(ctx, api)
    if not rows then
      return nil, err
    end
    return list(compat.merge(M.def, rows))
  end

  -- The descriptor keeps the id the user chose, with the limits and the price of
  -- the model that Bedrock is told to call instead. For an id that was not
  -- listed, the host copies the fields of the listed one it starts with, which
  -- may be an older release, so only the id counts then.
  function spec.prepare(ctx, info, config)
    local named = info.id
    if bedrock.enabled() then
      named = select(2, bedrock.called(info.id))
    end
    local known = named == info.id and listed[(codec.strip_long_context(named))]
    local called = known and info or { id = named }
    local refused = refuse(called.id)
    if refused then
      return nil, refused
    end
    local model = compat.describe(M.def, called)
    model.id = info.id
    local instance, err
    if bedrock.enabled() then
      instance, err = bedrock.instance(ctx)
    else
      instance, err = api_instance(ctx, model, config)
    end
    if not instance then
      return nil, err
    end
    return instance, model
  end

  return spec
end

return M
