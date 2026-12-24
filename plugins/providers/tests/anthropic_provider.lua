local anthropic = require("providers.anthropic_provider")
local codec = require("providers.anthropic")
local http = require("providers.http")
local stale = require("tests.support.stale_thinking")
local t = require("makima.test_helpers")
local thinking = require("providers.thinking")

local KEY_ENV = "ANTHROPIC_API_KEY"
local ORIGIN = "https://api.anthropic.com"
local PROXY = "https://proxy.example.invalid"
local FAST_BETA = "fast-mode-2026-02-01"
local BINDING_BETA = "thinking-binding-controls-2026-08-01"
local DROP_BLOCK = { prefix_mismatch_behavior = "drop_block" }
local OAUTH_BETA = "oauth-2025-04-20"
local RESET_MS = 1770415200000
local WEEK_RESET_MS = 1770595200000
local BEDROCK_ENV = { CLAUDE_CODE_USE_BEDROCK = "1", AWS_REGION = "us-east-1", AWS_BEARER_TOKEN_BEDROCK = "token" }

local spec = anthropic.provider()

local function sse_text(text)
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

local function json(value)
  return t.response({ assert(makima.json.encode(value)) })
end

local function request(id, extra)
  local result = {
    model = {
      id = id,
      output_tokens = 8000,
      max_output_tokens = 64000,
      context_window = 200000,
    },
    system = "sys",
    messages = { { role = "user", content = { { type = "text", text = "hi" } } } },
    tools = {},
    thinking = { kind = "off" },
    fast = false,
  }
  for key, value in pairs(extra or {}) do
    result[key] = value
  end
  return result
end

local function header(headers, name)
  for key, value in pairs(headers) do
    if key:lower() == name:lower() then
      return value
    end
  end
end

local function prepared(env, id, config, responses, saved)
  local ctx = t.provider_ctx(responses or {}, saved)
  local instance, model
  t.with_env(env, function()
    instance, model = spec.prepare(ctx, { id = id }, config or {})
  end)
  return ctx, assert(instance, model), model
end

local function stream(env, id, extra, config)
  local ctx, instance = prepared(env, id, config, { sse_text("ok") })
  local emit = t.recorder()
  local result
  t.with_env(env, function()
    result = assert(instance.stream(ctx, request(id, extra), emit))
  end)
  t.eq(result.message.content[1].text, "ok")
  return ctx.requests[1], instance
end

t.case("origin_normalizes_base_urls", function()
  for input, expected in pairs({
    ["https://api.anthropic.com/v1/messages"] = ORIGIN,
    ["https://proxy.example.com/v1/messages/"] = "https://proxy.example.com",
    [ORIGIN] = ORIGIN,
    ["http://localhost:8080/"] = "http://localhost:8080",
    ["https://api.anthropic.com/v1/messages?beta=true"] = ORIGIN,
  }) do
    t.eq(anthropic.origin(input), expected, input)
  end
end)

t.case("stream_sends_key_version_and_body", function()
  local sent = stream({ [KEY_ENV] = "sk-1" }, "claude-sonnet-4-5")
  t.eq(sent.url, ORIGIN .. "/v1/messages")
  t.eq(sent.method, "POST")
  t.eq(header(sent.headers, "x-api-key"), "sk-1")
  t.eq(header(sent.headers, "anthropic-version"), "2023-06-01")
  t.eq(header(sent.headers, "anthropic-beta"), nil)
  local body = makima.json.decode(sent.body)
  t.eq(body.model, "claude-sonnet-4-5")
  t.eq(body.stream, true)
  t.eq(body.speed, nil)
  t.eq(body.max_tokens, 64000)
end)

t.case("base_url_override_keeps_the_messages_path_once", function()
  local sent = stream({ [KEY_ENV] = "k", ANTHROPIC_BASE_URL = PROXY .. "/v1/messages" }, "claude-sonnet-4-5")
  t.eq(sent.url, PROXY .. "/v1/messages")
  sent = stream({ [KEY_ENV] = "k" }, "claude-sonnet-4-5", nil, { base_url = PROXY })
  t.eq(sent.url, PROXY .. "/v1/messages")
end)

t.case("saved_key_and_configured_headers", function()
  local ctx, instance = prepared({ TOKEN = "oauth" }, "claude-sonnet-4-5", {
    headers = { Authorization = "Bearer ${TOKEN}", ["X-Api-Key"] = "gateway" },
  }, { sse_text("ok") }, { api_key = "saved" })
  t.with_env({ TOKEN = "oauth" }, function()
    assert(instance.stream(ctx, request("claude-sonnet-4-5"), t.recorder()))
  end)
  local headers = ctx.requests[1].headers
  t.eq(header(headers, "x-api-key"), "gateway")
  t.eq(header(headers, "authorization"), "Bearer oauth")
end)

t.case("missing_key_fails_prepare_with_a_config_error", function()
  t.with_env({}, function()
    local instance, err = spec.prepare(t.provider_ctx({}), { id = "claude-sonnet-4-5" }, {})
    t.eq(instance, nil)
    t.eq(err.kind, http.CONFIG_KIND)
    t.has(err.message, KEY_ENV .. " not set")
  end)
end)

t.case("unset_header_variable_fails_prepare", function()
  t.with_env({ [KEY_ENV] = "k" }, function()
    local instance, err = spec.prepare(t.provider_ctx({}), { id = "claude-sonnet-4-5" }, {
      headers = { Authorization = "Bearer ${MISSING}" },
    })
    t.eq(instance, nil)
    t.eq(err.kind, http.CONFIG_KIND)
    t.has(err.message, "'MISSING'")
  end)
end)

t.case("keys_rotate_and_reload", function()
  local env = { [KEY_ENV] = "a, b" }
  local ctx, instance = prepared(env, "claude-sonnet-4-5", {}, { sse_text("1"), sse_text("2"), sse_text("3") })
  t.eq(instance.key_count(), 2)
  t.with_env(env, function()
    assert(instance.rotate_key())
    assert(instance.stream(ctx, request("claude-sonnet-4-5"), t.recorder()))
  end)
  t.eq(ctx.requests[1].headers["x-api-key"], "b")
  t.with_env({ [KEY_ENV] = "c" }, function()
    t.eq(instance.reload_auth(ctx), nil)
    t.eq(instance.key_count(), 1)
    assert(instance.stream(ctx, request("claude-sonnet-4-5"), t.recorder()))
  end)
  t.eq(ctx.requests[2].headers["x-api-key"], "c")
end)

t.case("fast_mode_only_on_capable_models", function()
  for id, beta in pairs({
    ["claude-opus-5"] = FAST_BETA,
    ["claude-opus-5-5"] = BINDING_BETA,
    ["claude-fable-5-2"] = BINDING_BETA,
    ["claude-mythos-5-2"] = BINDING_BETA,
  }) do
    local sent = stream({ [KEY_ENV] = "k" }, id, { fast = true })
    t.eq(makima.json.decode(sent.body).speed, "fast", id)
    t.eq(header(sent.headers, "anthropic-beta") or false, beta, id)
  end
  for _, id in ipairs({
    "claude-opus-5-6",
    "claude-opus-4-8",
    "claude-opus-4-7",
    "claude-fable-5",
    "claude-fable-5-1",
    "claude-sonnet-4-5",
  }) do
    local sent = stream({ [KEY_ENV] = "k" }, id, { fast = true })
    t.eq(makima.json.decode(sent.body).speed, nil, id)
    t.eq((header(sent.headers, "anthropic-beta") or ""):find(FAST_BETA, 1, true), nil, id)
  end
end)

t.case("the_api_drops_thinking_that_a_changed_prefix_outdated", function()
  local dropping = { type = "adaptive", display = "summarized", block_binding = DROP_BLOCK }
  local disabled = { type = "disabled" }
  for id, off in pairs({
    ["claude-opus-5-6"] = dropping,
    ["claude-sonnet-5-6-1m"] = dropping,
    ["claude-haiku-5-5"] = disabled,
    ["claude-opus-7"] = dropping,
  }) do
    local sent = stream({ [KEY_ENV] = "k" }, id)
    t.eq(header(sent.headers, "anthropic-beta"), BINDING_BETA, id)
    t.same(makima.json.decode(sent.body).thinking, off, id)
    sent = stream({ [KEY_ENV] = "k" }, id, { thinking = { kind = "effort", level = "low" } })
    local body = makima.json.decode(sent.body)
    t.same(body.thinking, dropping, id)
    t.same(body.output_config, { effort = "low" }, id)
  end
  for id, off in pairs({
    ["claude-opus-5"] = disabled,
    ["claude-opus-4-8"] = false,
    ["claude-haiku-4-5"] = false,
  }) do
    local sent = stream({ [KEY_ENV] = "k" }, id)
    t.eq(header(sent.headers, "anthropic-beta"), nil, id)
    t.same(makima.json.decode(sent.body).thinking or false, off, id)
  end
end)

-- The API refuses `block_binding` beside `disabled`, and stale thinking without
-- it, so none may go back.
t.case("thinking_turned_off_sends_no_earlier_thinking_back", function()
  local function sent(setting)
    local extra = { messages = stale.messages(), thinking = setting }
    return makima.json.decode(stream({ [KEY_ENV] = "k" }, "claude-haiku-5-5", extra).body)
  end
  local off = sent({ kind = "off" })
  t.same(off.thinking, { type = "disabled" })
  t.eq(#off.messages[2].content, 1)
  t.eq(off.messages[2].content[1].type, "tool_use")
  t.eq(#sent({ kind = "effort", level = "low" }).messages[2].content, 3)
end)

t.case("a_level_change_keeps_what_the_api_checks_thinking_against", function()
  local function checked(level)
    local extra = { messages = stale.messages(), thinking = { kind = "effort", level = level } }
    local body = makima.json.decode(stream({ [KEY_ENV] = "k" }, "claude-opus-5-6", extra).body)
    t.same(body.output_config, { effort = level })
    return { body.system, body.tools, body.messages }
  end
  t.same(checked("low"), checked("max"))
end)

t.case("stale_thinking_is_resent_without_it_where_the_beta_is_not_sent", function()
  local config = { base_url = PROXY }
  local ctx, instance = prepared({ [KEY_ENV] = "k" }, "claude-opus-5-6", config, { stale.refusal(), sse_text("ok") })
  stale.check_resend(ctx, instance, request("claude-opus-5-6"))
  t.eq(header(ctx.requests[1].headers, "anthropic-beta"), nil)
end)

t.case("configured_betas_are_joined_with_ours", function()
  local both = OAUTH_BETA .. "," .. BINDING_BETA
  for configured, expected in pairs({
    [OAUTH_BETA] = both,
    [OAUTH_BETA .. ", " .. BINDING_BETA] = both,
    [""] = BINDING_BETA,
  }) do
    for _, name in ipairs({ "anthropic-beta", "Anthropic-Beta" }) do
      local config = { headers = { [name] = configured } }
      local sent = stream({ [KEY_ENV] = "k" }, "claude-opus-5-6", nil, config)
      t.eq(header(sent.headers, "anthropic-beta"), expected, configured)
      t.same(makima.json.decode(sent.body).thinking.block_binding, DROP_BLOCK)
    end
  end
  local config = { base_url = PROXY, headers = { ["anthropic-beta"] = OAUTH_BETA } }
  local sent = stream({ [KEY_ENV] = "k" }, "claude-opus-4-8", nil, config)
  t.eq(header(sent.headers, "anthropic-beta"), OAUTH_BETA)
end)

t.case("models_around_fast_mode_have_their_own_price", function()
  for id, expected in pairs({
    ["claude-opus-5"] = { 5.00, 25.00, 6.25, 0.50, 10.00, 50.00 },
    ["claude-opus-5-5"] = { 4.00, 20.00, 5.00, 0.20, 8.00, 40.00 },
    ["claude-opus-5-6"] = { 4.00, 20.00, 5.00, 0.20 },
    ["claude-opus-4-8"] = { 5.00, 25.00, 6.25, 0.50 },
    ["claude-fable-5-2"] = { 8.00, 40.00, 10.00, 0.20, 16.00, 80.00 },
    ["claude-mythos-5-2"] = { 8.00, 40.00, 10.00, 0.20, 16.00, 80.00 },
  }) do
    local _, _, model = prepared({ [KEY_ENV] = "k" }, id)
    local price = model.pricing
    local fast = price.fast or {}
    t.same({ price.input, price.output, price.cache_write, price.cache_read, fast.input, fast.output }, expected, id)
  end
end)

-- The host hands `prepare` the fields of the listed model that an unlisted id
-- starts with.
t.case("a_new_release_takes_nothing_from_an_older_one", function()
  local older
  for _, model in ipairs(spec.models) do
    older = model.id == "claude-opus-5" and model or older
  end
  local inherited = table.clone(older)
  inherited.id = "claude-opus-5-7"
  t.with_env({ [KEY_ENV] = "k" }, function()
    local ctx = t.provider_ctx({ sse_text("ok") })
    local instance, model = spec.prepare(ctx, inherited, {})
    t.eq(model.pricing, nil)
    t.eq(model.supports_fast, false)
    t.eq(model.tier, "strong")
    assert(instance.stream(ctx, request(model.id, { model = model, fast = true }), t.recorder()))
    t.eq(makima.json.decode(ctx.requests[1].body).speed, nil)
    t.eq(header(ctx.requests[1].headers, "anthropic-beta"), BINDING_BETA)
  end)
  for id, tier in pairs({
    ["claude-sonnet-5-10"] = "medium",
    ["claude-fable-5-3"] = "strong",
    ["claude-haiku-6"] = "weak",
    ["claude-opus-6"] = "strong",
    ["claude-nova-7"] = false,
  }) do
    local _, _, model = prepared({ [KEY_ENV] = "k" }, id)
    t.eq(model.pricing, nil, id)
    t.eq(model.supports_fast, false, id)
    t.eq(model.tier or false, tier, id)
    t.eq(model.context_window, codec.LONG_CONTEXT_WINDOW, id)
  end
end)

t.case("every_id_of_a_release_takes_its_row", function()
  for id, plain in pairs({
    ["claude-haiku-4-5-20251001"] = "claude-haiku-4-5",
    ["claude-sonnet-4-20250514"] = "claude-sonnet-4",
    ["claude-opus-4"] = "claude-opus-4-0",
    ["claude-opus-5-5-1m"] = "claude-opus-5-5",
    ["claude-mythos-5-1"] = "claude-fable-5-1",
  }) do
    local _, _, model = prepared({ [KEY_ENV] = "k" }, id)
    local _, _, expected = prepared({ [KEY_ENV] = "k" }, plain)
    model.id, expected.id = nil, nil
    t.same(model, expected, id)
  end
end)

t.case("rows_have_the_output_limit_and_price_of_their_model", function()
  for id, expected in pairs({
    ["claude-haiku-5-5"] = { 128000, 0.10, 0.50, 0.125, 0.01 },
    ["claude-haiku-4-5"] = { 64000, 1.00, 5.00, 1.25, 0.10 },
    ["claude-sonnet-5"] = { 128000, 2.00, 10.00, 2.50, 0.20 },
    ["claude-sonnet-5-5"] = { 128000, 2.00, 10.00, 2.50, 0.10 },
    ["claude-sonnet-5-6"] = { 128000, 2.00, 10.00, 2.50, 0.10 },
    ["claude-sonnet-4-6"] = { 128000, 3.00, 15.00, 3.75, 0.30 },
    ["claude-fable-5"] = { 128000, 10.00, 50.00, 12.50, 1.00 },
    ["claude-mythos-5"] = { 128000, 10.00, 50.00, 12.50, 1.00 },
    ["claude-fable-5-1"] = { 128000, 10.00, 50.00, 12.50, 0.25 },
    ["claude-mythos-5-1"] = { 128000, 10.00, 50.00, 12.50, 0.25 },
    ["claude-opus-4-20250514"] = { 32000, 15.00, 75.00, 18.75, 1.50 },
    ["claude-opus-4-1-20250805"] = { 32000, 15.00, 75.00, 18.75, 1.50 },
  }) do
    local _, _, model = prepared({ [KEY_ENV] = "k" }, id)
    local price = model.pricing or {}
    t.same({ model.max_output_tokens, price.input, price.output, price.cache_write, price.cache_read }, expected, id)
  end
end)

t.case("the_long_context_suffix_is_not_sent", function()
  for id, beta in pairs({ ["claude-opus-5"] = FAST_BETA, ["claude-sonnet-4-6"] = false }) do
    local sent = stream({ [KEY_ENV] = "k" }, id .. "-1m", { fast = true })
    t.eq(makima.json.decode(sent.body).model, id)
    t.eq(header(sent.headers, "anthropic-beta") or false, beta, id)
  end
end)

t.case("long_context_is_refused_on_a_model_with_a_200k_window", function()
  local function refused(env, id)
    t.with_env(env, function()
      local instance, err = spec.prepare(t.provider_ctx({}), { id = id .. "-1m" }, {})
      t.eq(instance, nil, id)
      t.eq(err.kind, http.CONFIG_KIND, id)
      t.eq(err.message, id .. ' has no 1M context window, use it without "-1m"')
    end)
  end
  for _, id in ipairs({
    "claude-3-5-sonnet-20241022",
    "claude-opus-4",
    "claude-opus-4-0",
    "claude-opus-4-20250514",
    "claude-opus-4-1",
    "claude-opus-4-1-20250805",
    "claude-opus-4-5",
    "claude-opus-4-5-20251101",
    "claude-sonnet-4",
    "claude-sonnet-4-0",
    "claude-sonnet-4-20250514",
    "claude-sonnet-4-5",
    "claude-sonnet-4-5-20250929",
    "claude-haiku-4-5",
    "claude-haiku-4-5-20251001",
  }) do
    refused({ [KEY_ENV] = "k" }, id)
  end
  refused(BEDROCK_ENV, "us.anthropic.claude-haiku-4-5-20251001-v1:0")
end)

t.case("the_version_decides_the_window_until_discovery_answers", function()
  local function window(id, env)
    local _, _, model = prepared(env or { [KEY_ENV] = "k" }, id)
    return { model.context_window, model.max_images }
  end
  local short, long = { codec.CONTEXT_WINDOW, 100 }, { codec.LONG_CONTEXT_WINDOW, 600 }
  for id, expected in pairs({
    ["claude-haiku-4-5"] = short,
    ["claude-opus-4-5-20251101"] = short,
    ["claude-opus-4-20250514"] = short,
    ["claude-3-haiku-20240307"] = short,
    ["claude-opus-4-6"] = long,
    ["claude-sonnet-4-6"] = long,
    ["claude-haiku-5-5"] = long,
    ["claude-fable-5"] = long,
    ["claude-opus-5-6"] = long,
    ["claude-haiku-6"] = long,
    ["claude-novel-7-20270101"] = long,
    ["claude-unlisted"] = short,
    ["claude-unlisted-1m"] = long,
  }) do
    t.same(window(id), expected, id)
  end
  t.same(window("us.anthropic.claude-opus-4-8", BEDROCK_ENV), long)
  t.same(window("us.anthropic.claude-haiku-4-5-20251001-v1:0", BEDROCK_ENV), short)
end)

t.case("a_saved_long_context_id_is_the_plain_model", function()
  for _, id in ipairs({ "claude-opus-4-6", "claude-sonnet-5-6", "claude-opus-5", "claude-fable-5-2" }) do
    local _, _, plain = prepared({ [KEY_ENV] = "k" }, id)
    local _, _, saved = prepared({ [KEY_ENV] = "k" }, id .. "-1m")
    t.eq(saved.id, id .. "-1m")
    saved.id = id
    t.same(saved, plain, id)
  end
end)

t.case("a_reported_window_wins_over_the_version", function()
  t.with_env({ [KEY_ENV] = "k" }, function()
    for window, images in pairs({ [codec.CONTEXT_WINDOW] = 100, [500000] = 600 }) do
      for _, id in ipairs({ "claude-opus-5", "claude-opus-5-1m" }) do
        local _, model = spec.prepare(t.provider_ctx({}), { id = id, context_window = window }, {})
        t.eq(model.context_window, window, id)
        t.eq(model.max_images, images, id)
      end
    end
  end)
end)

t.case("prepare_describes_snapshots_and_unknown_models", function()
  local _, _, snapshot = prepared({ [KEY_ENV] = "k" }, "claude-sonnet-4-5-20250929")
  t.eq(snapshot.max_output_tokens, 64000)
  t.eq(snapshot.pricing.input, 3.00)
  t.eq(snapshot.tier, "medium")
  local _, _, unknown = prepared({ [KEY_ENV] = "k" }, "claude-99-turbo")
  t.same(unknown, {
    id = "claude-99-turbo",
    context_window = 1000000,
    max_output_tokens = 128000,
    supports_thinking = true,
    thinking_levels = thinking.levels(thinking.dialects.tokens, 64000),
    supports_vision = true,
    max_image_edge = 2576,
    max_image_bytes = 7500000,
    max_images = 600,
    max_request_image_bytes = 110000000,
    supports_tool_examples = true,
    supports_fast = false,
  })
end)

t.case("image_limits_follow_the_model_and_the_endpoint", function()
  local api = { [KEY_ENV] = "k" }
  local function limits(env, id)
    local _, _, model = prepared(env, id)
    return { model.max_image_edge, model.max_image_bytes, model.max_images, model.max_request_image_bytes }
  end
  t.same(limits(api, "claude-sonnet-4-5-20250929"), { 1568, 7500000, 100, 110000000 })
  t.same(limits(api, "claude-opus-4-8"), { 2576, 7500000, 600, 110000000 })
  t.same(limits(BEDROCK_ENV, "claude-opus-4-8"), { 2576, 3750000, 600, 15000000 })
  t.same(limits(BEDROCK_ENV, "us.anthropic.claude-opus-4-8"), { 2576, 3750000, 600, 15000000 })
  t.same(limits(BEDROCK_ENV, "anthropic.claude-opus-4-6-v1"), { 1568, 3750000, 600, 15000000 })
end)

t.case("a_bedrock_id_is_described_as_the_model_it_names", function()
  for id, name in pairs({
    ["us.anthropic.claude-sonnet-4-5-20250929-v1:0"] = "claude-sonnet-4-5",
    ["anthropic.claude-haiku-4-5-20251001-v1:0"] = "claude-haiku-4-5",
    ["global.anthropic.claude-opus-4-8"] = "claude-opus-4-8",
    ["anthropic.claude-opus-4-6-v1-1m"] = "claude-opus-4-6-1m",
  }) do
    local _, _, model = prepared(BEDROCK_ENV, id)
    local _, _, named = prepared(BEDROCK_ENV, name)
    t.eq(model.id, id)
    named.id = id
    t.same(model, named, id)
  end
  local _, _, sonnet = prepared(BEDROCK_ENV, "us.anthropic.claude-sonnet-4-5-20250929-v1:0")
  t.eq(sonnet.max_output_tokens, 64000)
  t.eq(sonnet.pricing.input, 3.00)
  t.eq(sonnet.max_image_edge, 1568)
end)

t.case("a_bedrock_request_names_the_full_id", function()
  local id = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"
  local ctx, instance, model = prepared(BEDROCK_ENV, id)
  t.with_env(BEDROCK_ENV, function()
    instance.stream(ctx, request(id, { model = model }), t.recorder())
  end)
  t.has(ctx.requests[1].url, "/model/us.anthropic.claude-sonnet-4-5-20250929-v1%3A0/")
  t.eq(makima.json.decode(ctx.requests[1].body).max_tokens, 64000)
end)

t.case("bedrock_has_no_fast_mode", function()
  local _, _, direct = prepared({ [KEY_ENV] = "k" }, "claude-opus-5")
  t.eq(direct.supports_fast, true)
  for _, id in ipairs({ "claude-opus-5", "us.anthropic.claude-opus-5" }) do
    local _, _, model = prepared(BEDROCK_ENV, id)
    t.eq(model.supports_fast, false, id)
  end
end)

t.case("bedrock_describes_the_model_anthropic_model_names", function()
  local function described(id, override, env)
    env = table.clone(env or BEDROCK_ENV)
    env.ANTHROPIC_MODEL = override
    return env, prepared(env, id)
  end
  local env, ctx, instance, haiku = described("claude-opus-4-8-1m", "us.anthropic.claude-haiku-4-5-20251001-v1:0")
  t.eq(haiku.id, "claude-opus-4-8-1m")
  t.eq(haiku.max_output_tokens, 64000)
  t.eq(haiku.context_window, codec.CONTEXT_WINDOW)
  t.eq(haiku.max_image_edge, 1568)
  t.eq(haiku.max_images, 100)
  t.eq(haiku.max_image_bytes, 3750000)
  t.eq(haiku.pricing.input, 1.00)
  t.with_env(env, function()
    instance.stream(ctx, request(haiku.id, { model = haiku }), t.recorder())
  end)
  t.has(ctx.requests[1].url, "/model/us.anthropic.claude-haiku-4-5-20251001-v1%3A0/")
  local body = makima.json.decode(ctx.requests[1].body)
  t.eq(body.max_tokens, 64000)
  t.eq(body.anthropic_beta, nil)

  local _, _, _, opus = described("claude-haiku-4-5", "global.anthropic.claude-opus-4-8-1m")
  t.eq(opus.max_output_tokens, 128000)
  t.eq(opus.context_window, codec.LONG_CONTEXT_WINDOW)
  t.eq(opus.max_images, 600)

  local arn = "arn:aws:bedrock:us-east-1:123456789012:application-inference-profile/abc123"
  local _, _, _, unnamed = described("claude-haiku-4-5", arn)
  t.eq(unnamed.max_output_tokens, 64000)

  local _, _, _, direct = described("claude-haiku-4-5", "claude-opus-4-8", { [KEY_ENV] = "k" })
  t.eq(direct.max_output_tokens, 64000)
  t.eq(direct.pricing.input, 1.00)
end)

t.case("bedrock_refuses_long_context_by_the_model_called", function()
  local env = table.clone(BEDROCK_ENV)
  env.ANTHROPIC_MODEL = "us.anthropic.claude-haiku-4-5-20251001-v1:0-1m"
  t.with_env(env, function()
    local instance, err = spec.prepare(t.provider_ctx({}), { id = "claude-opus-4-8" }, {})
    t.eq(instance, nil)
    t.has(err.message, "claude-haiku-4-5-20251001-v1:0 has no 1M context window")
  end)
  env.ANTHROPIC_MODEL = "us.anthropic.claude-opus-4-8"
  t.with_env(env, function()
    assert(spec.prepare(t.provider_ctx({}), { id = "claude-haiku-4-5-1m" }, {}))
  end)
end)

t.case("the_first_model_of_a_tier_is_its_default", function()
  local defaults = {}
  for _, model in ipairs(spec.models) do
    defaults[model.tier] = defaults[model.tier] or model.id
  end
  t.same(defaults, { weak = "claude-haiku-5-5", medium = "claude-sonnet-5-6", strong = "claude-opus-5-6" })
  t.eq(anthropic.def.model, defaults.medium, "the model a login saves")
end)

t.case("discover_pages_reads_windows_and_keeps_curated", function()
  local ctx = t.provider_ctx({
    json({
      data = {
        { id = "claude-opus-4-8", max_input_tokens = 1000000 },
        { id = "claude-opus-4-7", max_input_tokens = 300000 },
        { id = "claude-new-9" },
        { id = "claude-newer-9", max_input_tokens = 0 },
      },
      has_more = true,
      last_id = "claude-new-9",
    }),
    json({ data = { { id = "claude-opus-4-5-20251101", max_input_tokens = 200000 } }, has_more = false }),
  })
  local models
  t.with_env({ [KEY_ENV] = "k" }, function()
    models = assert(spec.discover(ctx, {}))
  end)
  t.eq(ctx.requests[1].url, ORIGIN .. "/v1/models?limit=1000")
  t.eq(ctx.requests[2].url, ORIGIN .. "/v1/models?limit=1000&after_id=claude-new-9")
  t.eq(ctx.requests[2].headers["x-api-key"], "k")
  local ids, windows, unlisted = {}, {}, {}
  for index, model in ipairs(models) do
    ids[model.id] = index
    windows[model.id] = model.context_window
    unlisted[model.id] = model.unlisted_ids
    t.eq(select(2, codec.strip_long_context(model.id)), false, model.id)
  end
  t.eq(ids[spec.models[1].id], 1)
  t.eq(#models, #spec.models + 3)
  t.eq(models[ids["claude-opus-4-5-20251101"]].max_output_tokens, 64000)
  t.eq(windows["claude-opus-4-5-20251101"], codec.CONTEXT_WINDOW)
  t.eq(windows["claude-opus-4-8"], codec.LONG_CONTEXT_WINDOW)
  t.eq(windows["claude-opus-4-7"], 300000)
  t.eq(windows["claude-new-9"], codec.LONG_CONTEXT_WINDOW)
  t.eq(windows["claude-newer-9"], codec.LONG_CONTEXT_WINDOW)
  t.same(unlisted["claude-opus-4-8"], { "claude-opus-4-8-1m" })
  t.eq(unlisted["claude-opus-4-7"], nil)
  t.eq(unlisted["claude-opus-4-5-20251101"], nil)
  t.same(unlisted["claude-new-9"], { "claude-new-9-1m" })
  t.same(unlisted["claude-newer-9"], { "claude-newer-9-1m" })
end)

t.case("the_long_context_id_is_known_without_a_listing", function()
  local lists = { at_start = spec.models }
  t.with_env(BEDROCK_ENV, function()
    lists.on_bedrock = spec.discover(t.provider_ctx({}), {})
  end)
  for where, models in pairs(lists) do
    local unlisted = {}
    for _, model in ipairs(models) do
      unlisted[model.id] = model.unlisted_ids
    end
    t.same(unlisted["claude-opus-4-8"], { "claude-opus-4-8-1m" }, where)
    t.same(unlisted["claude-sonnet-5-5"], { "claude-sonnet-5-5-1m" }, where)
    t.eq(unlisted["claude-haiku-4-5"], nil, where)
  end
end)

t.case("discover_without_api_access_lists_curated", function()
  for _, env in ipairs({ {}, { CLAUDE_CODE_USE_BEDROCK = "1", [KEY_ENV] = "k" } }) do
    local ctx = t.provider_ctx({})
    t.with_env(env, function()
      t.eq(#assert(spec.discover(ctx, {})), #spec.models)
    end)
    t.eq(#ctx.requests, 0)
  end
end)

t.case("usage_needs_an_authorization_header", function()
  local ctx, instance = prepared({ [KEY_ENV] = "k" }, "claude-sonnet-4-5")
  t.with_env({}, function()
    local usage, err = instance.fetch_usage(ctx)
    t.eq(usage, nil)
    t.eq(err, nil)
  end)
  t.eq(#ctx.requests, 0)

  local env = { [KEY_ENV] = "k", TOKEN = "t" }
  local body = { five_hour = { utilization = 14.0, resets_at = "2026-02-06T22:00:00+00:00" } }
  ctx, instance = prepared(env, "claude-sonnet-4-5", { headers = { authorization = "Bearer ${TOKEN}" } }, {
    json(body),
  })
  local usage
  t.with_env(env, function()
    usage = assert(instance.fetch_usage(ctx))
  end)
  t.eq(ctx.requests[1].url, ORIGIN .. "/api/oauth/usage")
  t.eq(header(ctx.requests[1].headers, "anthropic-beta"), OAUTH_BETA)
  t.same(usage, { limits = { { kind = { Hours = 5 }, percentage = 14, reset_at = RESET_MS } } })
end)

t.case("parse_usage_reads_limits_then_credits", function()
  local usage = anthropic.parse_usage({
    five_hour = { utilization = 14.0, resets_at = "2026-02-06T22:00:00+00:00" },
    limits = {
      { kind = "session", percent = 14, resets_at = "2026-02-06T22:00:00+00:00" },
      { kind = "weekly_all", percent = 2, resets_at = "2026-02-09T00:00:00+00:00" },
      {
        kind = "weekly_scoped",
        percent = 3,
        resets_at = "2026-02-09T00:00:00+00:00",
        scope = { model = { display_name = "Fable" } },
      },
    },
    extra_usage = { is_enabled = true, used_credits = 233.0, utilization = 1.55 },
    spend = { used = { amount_minor = 233, currency = "USD", exponent = 2 }, percent = 2, enabled = true },
  })
  t.same(usage, {
    limits = {
      { kind = { Hours = 5 }, percentage = 14, reset_at = RESET_MS },
      { kind = { Weekly = {} }, percentage = 2, reset_at = WEEK_RESET_MS },
      { kind = { Weekly = { model = "Fable" } }, percentage = 3, reset_at = WEEK_RESET_MS, ui_shortname_hint = "f" },
      { kind = "Credits", percentage = 2, detail = "$2.33 spent" },
    },
  })
end)

t.case("parse_usage_falls_back_to_windows", function()
  local usage = anthropic.parse_usage({
    five_hour = { utilization = 35.4, resets_at = "2026-02-06T22:00:00+00:00" },
    seven_day = { utilization = 14.0 },
    seven_day_sonnet = { utilization = 39.0 },
    seven_day_opus = { utilization = 2.6 },
    extra_usage = { is_enabled = true, used_credits = 233.0, utilization = 2.0, currency = "EUR" },
  })
  t.same(usage, {
    limits = {
      { kind = { Hours = 5 }, percentage = 35, reset_at = RESET_MS },
      { kind = { Weekly = {} }, percentage = 14 },
      { kind = { Weekly = { model = "Sonnet" } }, percentage = 39, ui_shortname_hint = "s" },
      { kind = { Weekly = { model = "Opus" } }, percentage = 3, ui_shortname_hint = "o" },
      { kind = "Credits", percentage = 2, detail = "2.33 EUR spent" },
    },
  })
end)

t.case("parse_usage_skips_unknown_values", function()
  local usage = anthropic.parse_usage({
    five_hour = { utilization = 5.0, resets_at = "not a timestamp" },
    extra_usage = { is_enabled = true },
  })
  t.same(usage, { limits = { { kind = { Hours = 5 }, percentage = 5 } } })
end)

t.case("bedrock_mode_owns_auth_status", function()
  local status
  t.with_env({ [KEY_ENV] = "k", CLAUDE_CODE_USE_BEDROCK = "1" }, function()
    status = spec.auth_status(t.provider_ctx({}), {})
  end)
  t.eq(status.state, "missing")
  t.with_env({ [KEY_ENV] = "k" }, function()
    status = spec.auth_status(t.provider_ctx({}), {})
  end)
  t.eq(status.state, "env")
end)

t.report()
