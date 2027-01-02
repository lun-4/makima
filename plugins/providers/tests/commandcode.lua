local commandcode = require("providers.commandcode")
local t = require("makima.test_helpers")

local KEY_ENV = "COMMANDCODE_API_KEY"
local BASE = "https://api.commandcode.ai/provider/v1"
local MODELS_URL = BASE .. "/models?view=client"
local CHAT_URL = BASE .. "/chat/completions"
local MESSAGES_URL = BASE .. "/messages"
local WHOAMI_URL = "https://api.commandcode.ai/alpha/whoami"
local CREDITS_URL = "https://api.commandcode.ai/alpha/billing/credits"
local SESSION = "session-1"
local DONE = "data: [DONE]\n\n"

local function catalog()
  return {
    data = {
      {
        id = "deepseek/deepseek-v4.1-flash",
        context_length = 1000000,
        inputModalities = { "text", "image" },
        pricing = { inputCost = 0.15, outputCost = 0.6, cacheReadCost = 0.003 },
        reasoningEfforts = { "off", "low", "high", "max" },
      },
      {
        id = "claude-sonnet-5-6",
        context_length = 1000000,
        inputModalities = { "text", "image" },
        pricing = { inputCost = 2, outputCost = 10, cacheWriteCost = 2.5, cacheReadCost = 0.1 },
        reasoningEfforts = { "low", "medium", "high", "xhigh", "max" },
        aliases = { "claude-sonnet-5-6-alias", "deepseek/deepseek-v4.1-flash-alias" },
      },
      {
        id = "deepseek/deepseek-v4.1-flash-alias",
        context_length = 1000000,
        pricing = { inputCost = 0.15, outputCost = 0.6 },
      },
      {
        id = "hidden/model",
        hidden = true,
        context_length = 1000,
        pricing = { inputCost = 0, outputCost = 0 },
      },
    },
  }
end

local function header(headers, name)
  for key, value in pairs(headers) do
    if key:lower() == name:lower() then
      return value
    end
  end
end

local function sse_text(text)
  return t.response({ 'data: {"choices":[{"delta":{"content":"' .. text .. '"},"finish_reason":"stop"}]}\n\n' .. DONE })
end

local function messages_sse(text)
  local events = {
    { type = "message_start", message = { usage = { input_tokens = 3 } } },
    { type = "content_block_start", index = 0, content_block = { type = "text", text = "" } },
    { type = "content_block_delta", index = 0, delta = { type = "text_delta", text = text } },
    { type = "message_delta", delta = { stop_reason = "end_turn" }, usage = { output_tokens = 1 } },
    { type = "message_stop" },
  }
  local frames = {}
  for _, event in ipairs(events) do
    frames[#frames + 1] = "event: " .. event.type .. "\ndata: " .. assert(makima.json.encode(event)) .. "\n\n"
  end
  return t.response({ table.concat(frames) })
end

local function request(id, extra)
  local result = {
    model = { id = id, max_output_tokens = 65536, context_window = 1000000 },
    system = "sys",
    messages = { { role = "user", content = { { type = "text", text = "hi" } } } },
    tools = {},
    thinking = { kind = "off" },
    session_id = SESSION,
  }
  for key, value in pairs(extra or {}) do
    result[key] = value
  end
  return result
end

local function prepared(env, id, responses, config)
  local ctx = t.provider_ctx(responses)
  local instance, model
  t.with_env(env, function()
    instance, model = commandcode.provider().prepare(ctx, { id = id }, config or {})
  end)
  return ctx, assert(instance, model), model
end

t.case("parse_model_reads_pricing_efforts_and_vision", function()
  local row = catalog().data[1]
  local model = commandcode.parse_model(row)
  t.eq(model.id, row.id)
  t.eq(model.context_window, 1000000)
  t.eq(model.supports_thinking, true)
  t.eq(model.supports_vision, true)
  t.eq(model.pricing.input, 0.15)
  t.eq(model.pricing.output, 0.6)
  t.eq(model.pricing.cache_read, 0.003)
  t.eq(model.pricing.cache_write, 0)
  t.same(model.provider_data, { efforts = { "low", "high", "max" }, off = true })
  t.eq(commandcode.parse_model(catalog().data[4]), nil)
  local haiku = commandcode.parse_model({ id = "claude-haiku-4-5-20251001", context_length = 1000000 })
  t.eq(haiku.supports_thinking, true)
  t.eq(haiku.max_output_tokens, 64000)
end)

t.case("claude_alias_of_a_newer_release_thinks_and_is_sent_as_it", function()
  local ctx = t.provider_ctx({ messages_sse("ok") })
  local alias = {
    id = "claude-opus-4-6",
    max_output_tokens = 64000,
    provider_data = { canonical = "claude-opus-4-7" },
  }
  local instance = assert(commandcode.provider().prepare(ctx, alias, { api_key = "k" }))
  local sent_request = request("claude-opus-4-6", { thinking = { kind = "effort", level = "high" } })
  sent_request.model.provider_data = alias.provider_data
  assert(instance.stream(ctx, sent_request, t.recorder()))
  local body = makima.json.decode(ctx.requests[1].body)
  t.eq(body.model, "claude-opus-4-7")
  t.eq(body.thinking.type, "adaptive")
  t.eq(body.output_config.effort, "high")
end)

t.case("session_header_falls_back_to_the_conversation", function()
  local headers = commandcode.encode(
    {},
    { thinking = { kind = "off" }, model = {}, invocation = { conversation_id = "c1" } },
    {}
  )
  t.same(headers, { ["CommandCode-Session-Id"] = "c1" })
end)

t.case("models_without_an_off_effort_think_always", function()
  local model = commandcode.parse_model({ id = "gpt-6.1-sol", reasoningEfforts = { "low", "high" } })
  t.eq(commandcode.dialect(model).off, false)
  local body = {}
  commandcode.encode(body, { thinking = { kind = "off" }, model = {} }, model)
  t.eq(body.reasoning_effort, nil)
end)

t.case("list_models_adds_aliases_and_reads_client_catalog", function()
  t.with_env({ CMD_API_KEY = "k" }, function()
    local ctx = t.provider_ctx({ t.response({ assert(makima.json.encode(catalog())) }) })
    local spec = commandcode.provider()
    local models = spec.discover(ctx, {})
    t.eq(ctx.requests[1].url, MODELS_URL)
    t.eq(ctx.requests[1].headers.Authorization, "Bearer k")
    local ids = {}
    for _, model in ipairs(models) do
      ids[#ids + 1] = model.id
    end
    t.eq(table.find(ids, "claude-sonnet-5-6-alias") ~= nil, true)
    t.eq(table.find(ids, "hidden/model"), nil)
    t.eq(models[table.find(ids, "claude-sonnet-5-6-alias")].provider_data.canonical, "claude-sonnet-5-6")
    local own = models[table.find(ids, "deepseek/deepseek-v4.1-flash-alias")]
    t.eq(own.provider_data.canonical, nil)
  end)
end)

t.case("chat_models_send_session_and_reasoning_effort", function()
  local ctx, instance = prepared({ [KEY_ENV] = "k" }, "deepseek/deepseek-v4.1-flash", { sse_text("ok") })
  local result = assert(instance.stream(ctx, request("deepseek/deepseek-v4.1-flash"), t.recorder()))
  t.eq(result.message.content[1].text, "ok")
  local sent = ctx.requests[1]
  t.eq(sent.url, CHAT_URL)
  t.eq(header(sent.headers, "CommandCode-Session-Id"), SESSION)
  t.eq(header(sent.headers, "Authorization"), "Bearer k")
  local body = makima.json.decode(sent.body)
  t.eq(body.reasoning_effort, "off")
  t.eq(body.max_tokens, 65536)
end)

t.case("claude_models_use_messages_api", function()
  local ctx, instance = prepared({ [KEY_ENV] = "k" }, "claude-sonnet-5-6", { messages_sse("ok") })
  local result = assert(instance.stream(ctx, request("claude-sonnet-5-6"), t.recorder()))
  t.eq(result.message.content[1].text, "ok")
  local sent = ctx.requests[1]
  t.eq(sent.url, MESSAGES_URL)
  t.eq(header(sent.headers, "CommandCode-Session-Id"), SESSION)
  t.eq(header(sent.headers, "anthropic-version"), "2023-06-01")
  t.eq(header(sent.headers, "Authorization"), "Bearer k")
  local body = makima.json.decode(sent.body)
  t.eq(body.model, "claude-sonnet-5-6")
  t.eq(body.stream, true)
end)

t.case("encode_maps_effort_and_skips_models_without_levels", function()
  local model = commandcode.parse_model(catalog().data[1])
  local body = {}
  local headers = commandcode.encode(body, { thinking = { kind = "off" }, model = {}, session_id = SESSION }, model)
  t.same(headers, { ["CommandCode-Session-Id"] = SESSION })
  t.eq(body.reasoning_effort, "off")
  body = {}
  commandcode.encode(body, { thinking = { kind = "adaptive" }, model = {} }, model)
  t.eq(body.reasoning_effort, "high")
  body = {}
  commandcode.encode(body, { thinking = { kind = "effort", level = "max" }, model = {} }, model)
  t.eq(body.reasoning_effort, "max")
  body = {}
  commandcode.encode(body, { thinking = { kind = "adaptive" }, model = {} }, { id = "plain", provider_data = nil })
  t.eq(body.reasoning_effort, nil)
end)

t.case("parse_usage_reads_windows_and_balance", function()
  local report = commandcode.parse_usage({
    credits = { monthlyCredits = 70, purchasedCredits = 5, freeCredits = 0 },
    windowLimits = {
      fiveHour = { used = 3.5, cap = 14, resetAt = 1800000000000 },
      weekly = { used = 7, cap = 35, resetAt = 0 },
    },
  })
  t.same(report.limits[1].kind, { Hours = 5 })
  t.eq(report.limits[1].percentage, 25)
  t.eq(report.limits[1].reset_at, 1800000000000)
  t.eq(report.limits[2].kind.Weekly ~= nil, true)
  t.eq(report.limits[2].reset_at, nil)
  t.eq(report.limits[3].kind, "Credits")
  t.has(report.limits[3].detail, "75.00")
  local empty, err = commandcode.parse_usage({})
  t.eq(empty, nil)
  t.same(err.kind, "config")
end)

t.case("fetch_usage_reads_whoami_and_credits", function()
  local ctx = t.provider_ctx({
    t.response({ '{"user":{"id":"u1"},"org":{"id":"o1"}}' }),
    t.response({
      '{"credits":{"monthlyCredits":70,"purchasedCredits":0,"freeCredits":0},'
        .. '"windowLimits":{"fiveHour":{"used":1,"cap":14},"weekly":{"used":2,"cap":35}}}',
    }),
  })
  local instance =
    assert(commandcode.provider().prepare(ctx, { id = "deepseek/deepseek-v4.1-flash" }, { api_key = "k" }))
  local report = assert(instance.fetch_usage(ctx))
  t.eq(ctx.requests[1].url, WHOAMI_URL)
  t.eq(ctx.requests[2].url, CREDITS_URL .. "?orgId=o1")
  t.eq(report.limits[1].percentage, 7)
  t.eq(report.limits[2].percentage, 6)
  t.eq(report.limits[3].kind, "Credits")
end)

t.report()
