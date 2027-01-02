local compat = require("providers.openai_compat")
local fireworks_nexus = require("providers.fireworks_nexus")
local t = require("makima.test_helpers")

local KEY_ENV = "FIREWORKS_NEXUS_API_KEY"
local SERVERLESS_URL = "https://api.fireworks.ai/v1/serverless/models"
local VERIFY_URL = "https://api.fireworks.ai/verifyApiKey"
local USAGE_URL = "https://api.fireworks.ai/v1/accounts/acct/users/u1/nexusPlanUsage"
local PLANS_URL = "https://api.fireworks.ai/v1/accounts/acct/nexusPlans"

local function listing()
  return {
    data = {
      {
        id = "accounts/fireworks/models/deepseek-v4p1-flash-1214",
        serverless_mode = "standard",
        inference_geo = "global",
        context_length = 1048576,
        input_modalities = { "text", "image" },
        output_modalities = { "text" },
        aliases = { "accounts/fireworks/routers/deepseek-flash-latest" },
        pricing = {
          { sku = "LLM input tokens (cached)", amount = "0.003", unit = "1M tokens" },
          { sku = "LLM input tokens (uncached)", amount = "0.15", unit = "1M tokens" },
          { sku = "LLM output tokens", amount = "0.6", unit = "1M tokens" },
        },
      },
      {
        id = "accounts/fireworks/models/deepseek-v4p1-flash-1214",
        serverless_mode = "priority",
        inference_geo = "global",
        context_length = 1048576,
        input_modalities = { "text", "image" },
        output_modalities = { "text" },
        pricing = {
          { sku = "LLM input tokens (cached)", amount = "0.0075" },
          { sku = "LLM input tokens (uncached)", amount = "0.375" },
          { sku = "LLM output tokens", amount = "1.5" },
        },
      },
      {
        id = "accounts/fireworks/models/deepseek-v4p1-flash-1214",
        serverless_mode = "ultrafast",
        inference_geo = "global",
        usage_identifier = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-ultrafast",
        context_length = 1048576,
        input_modalities = { "text", "image" },
        output_modalities = { "text" },
        pricing = {
          { sku = "LLM input tokens (cached)", amount = "0.0075" },
          { sku = "LLM input tokens (uncached)", amount = "0.375" },
          { sku = "LLM output tokens", amount = "1.5" },
        },
      },
      {
        id = "firerouter/auto",
        usage_identifier = "auto",
        context_length = 1048575,
        input_modalities = { "text", "image" },
        output_modalities = { "text" },
      },
      {
        id = "accounts/fireworks/models/qwen3-embedding-8b",
        input_modalities = { "text" },
        output_modalities = { "embeddings" },
      },
    },
  }
end

local function by_id(models)
  local out = {}
  for _, model in ipairs(models) do
    out[model.id] = model
  end
  return out
end

t.case("parse_models_exposes_short_ids_aliases_and_lanes", function()
  local models = fireworks_nexus.parse_models(listing())
  local ids = {}
  for _, model in ipairs(models) do
    ids[#ids + 1] = model.id
  end
  t.same(ids, {
    "auto",
    "deepseek-flash-latest",
    "deepseek-v4p1-flash-1214",
    "deepseek-v4p1-flash-1214-ultrafast",
  })
  local map = by_id(models)
  t.eq(map["deepseek-v4p1-flash-1214"].pricing.input, 0.15)
  t.eq(map["deepseek-v4p1-flash-1214"].pricing.cache_read, 0.003)
  t.eq(map["deepseek-v4p1-flash-1214-ultrafast"].pricing.output, 1.5)
  t.eq(map["deepseek-v4p1-flash-1214"].supports_vision, true)
  t.eq(map.auto.context_window, 1048575)
  t.eq(map.auto.supports_vision, true)
end)

t.case("discovery_reads_serverless_models", function()
  t.with_env({ [KEY_ENV] = "k" }, function()
    local ctx = t.provider_ctx({ t.response({ assert(makima.json.encode(listing())) }) })
    local models = compat.provider(fireworks_nexus.def).discover(ctx, {})
    t.eq(ctx.requests[1].url, SERVERLESS_URL)
    t.eq(ctx.requests[1].headers.Authorization, "Bearer k")
    t.eq(by_id(models)["glm"], nil)
    t.eq(by_id(models).auto.id, "auto")
    t.eq(by_id(models)["deepseek-flash-latest"].max_output_tokens, 131072)
  end)
end)

t.case("encode_sets_effort_and_prompt_cache_key", function()
  local body = {}
  fireworks_nexus.encode(
    body,
    { thinking = { kind = "off" }, model = {}, session_id = "s1" },
    { supports_thinking = true }
  )
  t.same(body, { reasoning_effort = "none", prompt_cache_key = "s1" })
  body = {}
  fireworks_nexus.encode(
    body,
    { thinking = { kind = "adaptive" }, model = {}, session_id = "s1" },
    { supports_thinking = true }
  )
  t.eq(body.reasoning_effort, "high")
  body = {}
  fireworks_nexus.encode(
    body,
    { thinking = { kind = "effort", level = "max" }, model = {} },
    { supports_thinking = true }
  )
  t.eq(body.reasoning_effort, "max")
  local gpt_oss = { id = "gpt-oss-120b", supports_thinking = true }
  body = {}
  fireworks_nexus.encode(body, { thinking = { kind = "effort", level = "max" }, model = {} }, gpt_oss)
  t.eq(body.reasoning_effort, "high")
  body = {}
  fireworks_nexus.encode(body, { thinking = { kind = "off" }, model = {} }, gpt_oss)
  t.eq(body.reasoning_effort, nil)
  body = {}
  fireworks_nexus.encode(body, { thinking = { kind = "off" }, model = {} }, { supports_thinking = false })
  t.eq(body.reasoning_effort, nil)
end)

t.case("parse_usage_reads_windows_and_plan", function()
  local report = fireworks_nexus.parse_usage({
    rollingWindow = { usedPercent = 51.4, endTime = "2030-01-01T00:00:00Z" },
    monthly = { usedPercent = 38.6, endTime = "2030-02-01T00:00:00Z" },
  }, { nexusPlans = { { state = "ACTIVE", level = "MAX" } } })
  t.eq(report.plan, "Max")
  t.same(report.limits[1].kind, { Hours = 5 })
  t.eq(report.limits[1].percentage, 51)
  t.eq(report.limits[2].kind, "Monthly")
  t.eq(report.limits[2].percentage, 39)
  local empty, err = fireworks_nexus.parse_usage({})
  t.eq(empty, nil)
  t.same(err.kind, "config")
end)

t.case("fetch_usage_resolves_account_and_reads_plan", function()
  t.with_env({ [KEY_ENV] = "k" }, function()
    local ctx = t.provider_ctx({
      t.response({}, {
        headers = {
          ["x-fireworks-account-id"] = "acct",
          ["x-fireworks-developer-email"] = "a@b.c",
        },
      }),
      t.response({ '{"users":[{"name":"accounts/acct/users/u1"}]}' }),
      t.response({
        '{"rollingWindow":{"usedPercent":10,"endTime":"2030-01-01T00:00:00Z"},'
          .. '"monthly":{"usedPercent":20,"endTime":"2030-02-01T00:00:00Z"}}',
      }),
      t.response({ '{"nexusPlans":[{"state":"ACTIVE","level":"PRO"}]}' }),
    })
    local instance = assert(compat.provider(fireworks_nexus.def).prepare(ctx, { id = "auto" }, {}))
    local report = assert(instance.fetch_usage(ctx))
    t.eq(ctx.requests[1].url, VERIFY_URL)
    t.has(ctx.requests[2].url, "https://api.fireworks.ai/v1/accounts/acct/users?filter=")
    t.eq(ctx.requests[3].url, USAGE_URL)
    t.eq(ctx.requests[4].url, PLANS_URL)
    t.eq(report.plan, "Pro")
    t.eq(report.limits[1].percentage, 10)
  end)
end)

t.report()
