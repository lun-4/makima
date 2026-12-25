local custom = require("providers.custom")
local http = require("providers.http")
local t = require("makima.test_helpers")
local thinking = require("providers.thinking")

local ID = "my-proxy"
local KEY_ENV = "MY_PROXY_API_KEY"
local BASE = "https://llm.example.invalid/v1"
local DONE = "data: [DONE]\n\n"
local OPENAI_DIALECT = { supported = { "minimal", "low", "medium", "high" }, adaptive = "medium", off = thinking.OFF }
local OPENAI_MAX_BUDGET = 50000
local CREATED_NOTE =
  "Added my-proxy. Restart makima, then set MY_PROXY_API_KEY or run `makima auth login my-proxy`; use it as my-proxy/<model>."

local function section(overrides)
  local result = {
    protocol = "openai",
    base_url = BASE,
    models = {
      {
        id = "fast-v1",
        tier = "weak",
        context_window = 64000,
        pricing_input = 0.5,
        pricing_output = 1.5,
        pricing_fast_input = 1,
      },
      { id = "smart-v1", tier = "strong", supports_thinking = false },
    },
  }
  for key, value in pairs(overrides or {}) do
    result[key] = value
  end
  return result
end

local function request(model, thinking)
  return {
    model = {
      id = model.id,
      max_output_tokens = 16384,
      context_window = 128000,
      provider_data = model.provider_data,
    },
    system = "sys",
    messages = { { role = "user", content = { { type = "text", text = "hi" } } } },
    tools = {},
    thinking = thinking or { kind = "off" },
  }
end

local function chat_sse()
  return t.response({ 'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}\n\n' .. DONE })
end

-- The request one stream of {id} sends through a provider for {config}.
local function sent(config, id, response, env, thinking)
  local ctx = t.provider_ctx({ response or chat_sse() })
  t.with_env(env or { [KEY_ENV] = "k" }, function()
    local spec = custom.provider(ID, config)
    local instance, model = spec.prepare(ctx, { id = id }, config)
    assert(instance, http.message(model))
    assert(instance.stream(ctx, request(model, thinking), t.recorder()))
  end)
  return ctx.requests[1]
end

t.case("declared_models_register_with_tiers_and_pricing", function()
  local models = custom.provider(ID, section()).models
  t.same(models[1], {
    id = "fast-v1",
    tier = "weak",
    context_window = 64000,
    pricing = { input = 0.5, output = 1.5, cache_write = 0, cache_read = 0, fast = { input = 1, output = 0 } },
    thinking_levels = thinking.levels(OPENAI_DIALECT, OPENAI_MAX_BUDGET),
  })
  t.eq(models[2].tier, "strong")
  t.eq(models[2].pricing, nil)
  t.eq(custom.declared({ id = "x" }).tier, "medium")
end)

t.case("declared_fields_win_over_discovered_and_defaults", function()
  local protocol = custom.PROTOCOLS.openai
  local model = custom.describe(protocol, section(), { id = "fast-v1", context_window = 1, max_output_tokens = 2048 })
  t.eq(model.context_window, 64000)
  t.eq(model.max_output_tokens, 2048)
  t.eq(model.supports_thinking, true)
  t.eq(custom.describe(protocol, section(), { id = "smart-v1" }).supports_thinking, false)
  local unknown = custom.describe(protocol, section(), { id = "fast-v1-preview" })
  t.eq(unknown.context_window, 200000)
  t.eq(unknown.max_output_tokens, 100000)
  t.eq(unknown.tier, nil)
end)

t.case("anthropic_protocol_knows_the_limits_of_claude", function()
  local declared = section({
    models = { { id = "claude-opus-4-8", context_window = 200000 }, { id = "glm-5.2", context_window = 1000000 } },
  })
  for id, expected in pairs({
    ["claude-opus-5"] = { 1000000, 128000, 600, 110000000 },
    ["claude-opus-5-1m"] = { 1000000, 128000, 600, 110000000 },
    ["claude-haiku-4-5"] = { 200000, 64000, 100, 110000000 },
    ["claude-haiku-4-5-20251001"] = { 200000, 64000, 100, 110000000 },
    ["claude-opus-4-8"] = { 200000, 128000, 100, 110000000 },
    ["glm-5.2"] = { 1000000, 128000, 100 },
    ["unlisted"] = { 200000, 128000, 100 },
  }) do
    local model = custom.describe(custom.PROTOCOLS.anthropic, declared, { id = id })
    local limits = { model.context_window, model.max_output_tokens, model.max_images, model.max_request_image_bytes }
    t.same(limits, expected, id)
  end
  local reported = { id = "claude-opus-5", context_window = 500000 }
  t.eq(custom.describe(custom.PROTOCOLS.anthropic, declared, reported).context_window, 500000)
end)

t.case("openai_protocol_streams_chat_with_a_bearer_key", function()
  local req = sent(section(), "fast-v1")
  t.eq(req.url, BASE .. "/chat/completions")
  t.eq(req.headers.Authorization, "Bearer k")
  local body = makima.json.decode(req.body)
  t.eq(body.max_tokens, 16384)
  t.eq(body.thinking.type, "disabled")
  t.eq(body.reasoning_effort, "none")
  body = makima.json.decode(sent(section(), "fast-v1", nil, nil, { kind = "effort", level = "high" }).body)
  t.eq(body.reasoning_effort, "high")
  t.eq(body.thinking, nil)
end)

t.case("thinking_fields_replace_the_standard_thinking_controls", function()
  local off = { chat_template_kwargs = { enable_thinking = false } }
  local on = { chat_template_kwargs = { enable_thinking = true, effort = "xhigh" } }
  for _, case in ipairs({
    { { off = off, high = on }, { kind = "off" }, off },
    { { off = off, high = on }, { kind = "effort", level = "max" }, on },
    { { off = off, high = on }, { kind = "effort", level = "minimal" }, on },
    { { off = off, high = on }, { kind = "budget", tokens = 8192 }, on },
    { { off = off, high = on }, { kind = "adaptive" }, {} },
    { { adaptive = on }, { kind = "adaptive" }, on },
    { { adaptive = on }, { kind = "effort", level = "low" }, on },
    { { adaptive = on }, { kind = "budget", tokens = 8192 }, on },
    { { adaptive = on }, { kind = "off" }, {} },
  }) do
    local config = section({ models = { { id = "qwen", thinking_fields = case[1] } } })
    local body = makima.json.decode(sent(config, "qwen", nil, nil, case[2]).body)
    t.same({
      chat_template_kwargs = body.chat_template_kwargs,
      reasoning_effort = body.reasoning_effort,
      thinking = body.thinking,
      thinking_budget_tokens = body.thinking_budget_tokens,
    }, case[3], case[2].kind)
  end
end)

-- Prepares the only model of a provider for {protocol}.
local function prepare_with_fields(protocol, fields)
  local config = section({ protocol = protocol, models = { { id = "qwen", thinking_fields = fields } } })
  local instance, err
  t.with_env({ [KEY_ENV] = "k" }, function()
    instance, err = custom.provider(ID, config).prepare(t.provider_ctx({}), { id = "qwen" }, config)
  end)
  return instance, err
end

-- The host prepares a model again when `providers.toml` changes, and hands the
-- new descriptor's data to the instance it already has.
t.case("requests_use_the_thinking_fields_edited_after_prepare", function()
  local function config(fields)
    return section({ models = { { id = "m", thinking_fields = fields } } })
  end
  local before = config({ high = { knob = "old" } })
  for label, case in pairs({
    edited = { { high = { knob = "new" } }, "new", nil },
    removed = { nil, nil, "high" },
  }) do
    local fields, knob, effort = table.unpack(case, 1, 3)
    local ctx = t.provider_ctx({ chat_sse() })
    t.with_env({ [KEY_ENV] = "k" }, function()
      local spec = custom.provider(ID, before)
      local instance = assert(spec.prepare(ctx, { id = "m" }, before))
      local _, model = spec.prepare(ctx, { id = "m" }, config(fields))
      assert(instance.stream(ctx, request(model, { kind = "effort", level = "high" }), t.recorder()))
    end)
    local body = makima.json.decode(ctx.requests[1].body)
    t.eq(body.knob, knob, label)
    t.eq(body.reasoning_effort, effort, label)
  end
end)

t.case("listed_models_carry_the_levels_prepare_reports", function()
  for _, discover_models in ipairs({ false, true }) do
    local config = section({
      discover_models = discover_models,
      models = {
        { id = "declared", thinking_fields = { high = { knob = "high" } } },
        { id = "plain", supports_thinking = false },
      },
    })
    local ctx = t.provider_ctx({ t.response({ '{"data":[{"id":"declared"},{"id":"listed"}]}' }) })
    t.with_env({ [KEY_ENV] = "k" }, function()
      local spec = custom.provider(ID, config)
      local discovered = assert(spec.discover(ctx, config))
      t.eq(#discovered, discover_models and 3 or 2)
      for _, rows in ipairs({ spec.models, discovered }) do
        for _, row in ipairs(rows) do
          local _, model = spec.prepare(ctx, { id = row.id }, config)
          t.same(row.thinking_levels, model.thinking_levels, row.id)
          t.eq(row.thinking_levels ~= nil, row.id ~= "plain", row.id)
        end
      end
    end)
  end
end)

t.case("malformed_thinking_fields_are_a_config_error", function()
  for _, fields in ipairs({ { hight = { think = true } }, { high = "xhigh" }, "high" }) do
    local instance, err = prepare_with_fields("openai", fields)
    t.eq(instance, nil)
    t.eq(err.kind, http.CONFIG_KIND)
    t.has(err.message, "my-proxy/qwen: thinking_fields")
  end
end)

t.case("thinking_fields_warn_outside_the_openai_protocol", function()
  local warn, warnings = makima.log.warn, {}
  makima.log.warn = function(message)
    warnings[#warnings + 1] = message
  end
  local ok, err = pcall(function()
    for protocol in pairs(custom.PROTOCOLS) do
      assert(prepare_with_fields(protocol, { high = { think = true } }))
      local ignored = protocol ~= "openai" and custom.THINKING_FIELDS_IGNORED:format(ID, "qwen") or nil
      t.eq(table.remove(warnings), ignored, protocol)
    end
  end)
  makima.log.warn = warn
  assert(ok, err)
end)

t.case("key_env_base_url_override_and_headers", function()
  local config = section({ api_key_env = "OTHER_KEY", headers = { ["X-Gateway"] = "${GATEWAY}" } })
  local req = sent(config, "fast-v1", nil, {
    OTHER_KEY = "other",
    GATEWAY = "gw",
    MY_PROXY_BASE_URL = "https://env.example.invalid/v1",
  })
  t.eq(req.url, "https://env.example.invalid/v1/chat/completions")
  t.eq(req.headers.Authorization, "Bearer other")
  t.eq(req.headers["X-Gateway"], "gw")
end)

t.case("missing_key_is_a_config_error", function()
  t.with_env({}, function()
    local instance, err = custom.provider(ID, section()).prepare(t.provider_ctx({}), { id = "fast-v1" }, section())
    t.eq(instance, nil)
    t.eq(err.kind, http.CONFIG_KIND)
    t.has(err.message, KEY_ENV)
  end)
end)

t.case("responses_protocol_streams_responses", function()
  local response = t.response({
    'data: {"type":"response.output_text.delta","delta":"ok"}\n\n',
    'data: {"type":"response.completed","response":{"usage":{"input_tokens":1,"output_tokens":1}}}\n\n',
  })
  local req = sent(section({ protocol = "openai-responses" }), "fast-v1", response)
  t.eq(req.url, BASE .. "/responses")
end)

t.case("anthropic_protocol_streams_messages_from_the_origin", function()
  local response = t.response({
    'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}\n\n',
  })
  local req =
    sent(section({ protocol = "anthropic", base_url = "https://gw.example.invalid/v1/messages" }), "c", response)
  t.eq(req.url, "https://gw.example.invalid/v1/messages")
  t.eq(req.headers.Authorization, "Bearer k")
  t.eq(req.headers["anthropic-version"], "2023-06-01")
  t.eq(req.headers["x-api-key"], nil)
end)

t.case("google_protocol_streams_generate_content", function()
  local response =
    t.response({ 'data: {"candidates":[{"content":{"parts":[{"text":"ok"}]},"finishReason":"STOP"}]}\n\n' })
  local req = sent(section({ protocol = "google", base_url = "https://gw.example.invalid/v1beta" }), "g-1", response)
  t.eq(req.url, "https://gw.example.invalid/v1beta/models/g-1:streamGenerateContent?alt=sse")
  t.eq(req.headers.Authorization, "Bearer k")
end)

t.case("discovery_off_never_sends", function()
  local ctx = t.provider_ctx({})
  t.with_env({ [KEY_ENV] = "k" }, function()
    local models = custom.provider(ID, section()).discover(ctx, section())
    t.eq(#models, 2)
  end)
  t.eq(#ctx.requests, 0)
end)

t.case("discovery_merges_declared_over_listed", function()
  local config = section({ discover_models = true })
  local listing =
    '{"data":[{"id":"extra","context_length":32000},{"id":"fast-v1","context_length":1,"max_tokens":4096}]}'
  local ctx = t.provider_ctx({ t.response({ listing }) })
  local models
  t.with_env({ [KEY_ENV] = "k" }, function()
    models = assert(custom.provider(ID, config).discover(ctx, config))
  end)
  t.eq(ctx.requests[1].url, BASE .. "/models")
  t.eq(models[1].id, "fast-v1")
  t.eq(models[1].tier, "weak")
  t.eq(models[1].context_window, 64000)
  t.eq(models[1].max_output_tokens, 4096)
  t.eq(models[2].id, "smart-v1")
  t.eq(models[3].id, "extra")
  t.eq(models[3].tier, nil)
  t.eq(models[3].context_window, 32000)
end)

t.case("creator_saves_a_section", function()
  local saved = {}
  local save = makima.api.save_provider_config
  makima.api.save_provider_config = function(id, value)
    saved[id] = value
    return true
  end
  local answers = { "My Proxy!", "anthropic", " https://gw.example.invalid " }
  local notes = {}
  local ui = {
    input = function()
      return table.remove(answers, 1)
    end,
    choice = function(_, _, options)
      t.eq(#options, 3)
      return table.remove(answers, 1)
    end,
    instructions = function(_, text)
      notes[#notes + 1] = text
      return true
    end,
  }
  local creator = custom.creator("")
  t.eq(creator.auth_status().state, "missing")
  local ok = creator.auth[1].login(t.provider_ctx({}), ui)
  makima.api.save_provider_config = save
  t.eq(ok, true)
  t.same(saved[ID], {
    display_name = "Custom (my-proxy)",
    protocol = "anthropic",
    base_url = "https://gw.example.invalid",
    api_key_env = KEY_ENV,
    discover_models = true,
  })
  t.same(notes, { CREATED_NOTE })
  t.eq(creator.auth_status().state, "configured")
end)

t.case("creator_rejects_an_empty_name", function()
  local ui = {
    input = function()
      return " ... "
    end,
  }
  local ok, err = custom.creator("").auth[1].login(t.provider_ctx({}), ui)
  t.eq(ok, nil)
  t.eq(err.message, custom.EMPTY_NAME)
end)

t.case("slugify", function()
  t.eq(custom.slugify("My Cool Provider"), "my-cool-provider")
  t.eq(custom.slugify("  My__Provider--"), "my-provider")
  t.eq(custom.slugify("My.Cool@Provider!"), "my-cool-provider")
end)

t.report()
