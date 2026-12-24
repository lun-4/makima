local http = require("providers.http")
local stencil = require("providers.stencil")
local stale = require("tests.support.stale_thinking")
local t = require("makima.test_helpers")

local CLOUD = "https://cloud.stencil.so"
local TOKEN_URL = "https://auth.stencil.so/oauth/token"
local SESSION = "session-1"
local HOUR_MS = 3600000
local CHAT_DONE = 'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'

local spec = stencil.provider()

local function now_ms()
  local now = makima.time.now()
  return now.secs * 1000 + math.floor(now.nanosecs / 1000000)
end

local function base64url(bytes)
  return (makima.base64.encode(bytes):gsub("%+", "-"):gsub("/", "_"):gsub("=", ""))
end

local function tokens(overrides)
  local result = { access = "access-1", refresh = "refresh-1", expires = now_ms() + HOUR_MS }
  for key, value in pairs(overrides or {}) do
    result[key] = value
  end
  return result
end

local function json(value, status)
  return t.response({ assert(makima.json.encode(value)) }, { status = status })
end

local function chat_sse()
  return t.response({ CHAT_DONE })
end

local function responses_sse()
  return t.response({
    'data: {"type":"response.output_text.delta","delta":"ok"}\n\n',
    'data: {"type":"response.completed","response":{"status":"completed"}}\n\n',
  })
end

local function messages_sse()
  local events = {
    { type = "message_start", message = { usage = { input_tokens = 3 } } },
    { type = "content_block_start", index = 0, content_block = { type = "text", text = "" } },
    { type = "content_block_delta", index = 0, delta = { type = "text_delta", text = "ok" } },
    { type = "message_delta", delta = { stop_reason = "end_turn" }, usage = { output_tokens = 1 } },
    { type = "message_stop" },
  }
  local frames = {}
  for _, event in ipairs(events) do
    frames[#frames + 1] = "event: " .. event.type .. "\ndata: " .. assert(makima.json.encode(event)) .. "\n\n"
  end
  return t.response({ table.concat(frames) })
end

local function request(id)
  return {
    model = { id = id, max_output_tokens = 128000, context_window = 1000000 },
    system = "sys",
    messages = { { role = "user", content = { { type = "text", text = "hi" } } } },
    tools = {},
    thinking = { kind = "off" },
    fast = false,
    session_id = SESSION,
  }
end

local function query(url)
  local params = {}
  for key, value in (url:match("%?(.*)$") or url):gmatch("([^&=]+)=([^&]*)") do
    params[key] = value:gsub("%%(%x%x)", function(hex)
      return string.char(tonumber(hex, 16))
    end)
  end
  return params
end

local function stream(id, saved, responses)
  local ctx = t.provider_ctx(responses, saved)
  local instance = assert(spec.prepare(ctx, { id = id }, {}))
  local result, err = instance.stream(ctx, request(id), t.recorder())
  return ctx, result, err
end

local function login_ui(redirect)
  local ui = { shown = {} }
  function ui:open_browser(url)
    self.authorize = url
    return true
  end
  function ui:instructions(text)
    self.shown[#self.shown + 1] = text
    return true
  end
  function ui:input()
    return redirect(query(self.authorize))
  end
  return ui
end

t.case("login_exchanges_the_pasted_redirect_with_pkce", function()
  local ctx = t.provider_ctx({ json({ access_token = "access-1", refresh_token = "refresh-1", expires_in = 600 }) })
  local ui = login_ui(function(params)
    return stencil.REDIRECT_URI .. "?code=code%2F1&state=" .. params.state
  end)
  local result = assert(spec.auth[1].login(ctx, ui, {}))
  t.same(result, { model = stencil.DEFAULT_MODEL })
  local authorize = query(ui.authorize)
  t.eq(authorize.client_id, stencil.CLIENT_ID)
  t.eq(authorize.redirect_uri, stencil.REDIRECT_URI)
  t.eq(authorize.scope, stencil.SCOPES)
  t.eq(authorize.code_challenge_method, "S256")
  local exchange = query(ctx.requests[1].body)
  t.eq(ctx.requests[1].url, TOKEN_URL)
  t.eq(exchange.grant_type, "authorization_code")
  t.eq(exchange.code, "code/1")
  t.eq(exchange.client_id, stencil.CLIENT_ID)
  t.eq(exchange.redirect_uri, stencil.REDIRECT_URI)
  t.eq(base64url(makima.crypto.sha256(exchange.code_verifier)), authorize.code_challenge)
  t.eq(ctx.saved.access, "access-1")
  t.eq(ctx.saved.refresh, "refresh-1")
  assert(ctx.saved.expires > now_ms())
end)

t.case("login_with_another_attempts_state_saves_nothing", function()
  local ctx = t.provider_ctx({})
  local ui = login_ui(function()
    return stencil.REDIRECT_URI .. "?code=c&state=other"
  end)
  local ok, err = spec.auth[1].login(ctx, ui, {})
  t.eq(ok, nil)
  t.same(err, http.config_error(stencil.STATE_MISMATCH))
  t.eq(#ctx.requests, 0)
  t.eq(ctx.saved, nil)
end)

t.case("parse_redirect_accepts_what_users_paste", function()
  local cases = {
    { "http://127.0.0.1:54547/callback?code=abc&state=xyz", "abc", nil, "xyz" },
    { "  code=a%2Bb&state=s  ", "a+b", nil, "s" },
    { "abc#xyz", "abc", nil, "xyz" },
    { "abc", "abc", nil, nil },
    { "http://127.0.0.1:54547/callback?error=access_denied&error_description=no+thanks", nil, "no thanks", nil },
    { "http://127.0.0.1:54547/callback?state=s", nil, nil, "s" },
  }
  for _, case in ipairs(cases) do
    local code, err, state = stencil.parse_redirect(case[1])
    t.eq(code, case[2], case[1])
    t.eq(err, case[3], case[1])
    t.eq(state, case[4], case[1])
  end
end)

t.case("stream_routes_each_vendor_to_its_wire", function()
  local cases = {
    { "anthropic/claude-opus-5-5", messages_sse, "/v1/messages" },
    { "openai/gpt-6.2-sol", responses_sse, "/v1/responses" },
    { "deepseek/deepseek-v4.1-flash", chat_sse, "/v1/chat/completions" },
  }
  for _, case in ipairs(cases) do
    local ctx, result, err = stream(case[1], tokens(), { case[2]() })
    assert(result, case[1] .. ": " .. http.message(err))
    local sent = ctx.requests[1]
    t.eq(sent.url, CLOUD .. case[3])
    t.eq(sent.headers.Authorization, "Bearer access-1")
    t.eq(sent.headers[stencil.CLIENT_HEADER], stencil.CLIENT_IDENTITY)
    t.eq(sent.headers[stencil.SESSION_HEADER], SESSION)
    t.eq(makima.json.decode(sent.body).model, case[1])
  end
end)

t.case("stale_thinking_is_resent_without_it", function()
  local id = "anthropic/claude-opus-5-6"
  local ctx = t.provider_ctx({ stale.refusal(), messages_sse() }, tokens())
  stale.check_resend(ctx, assert(spec.prepare(ctx, { id = id }, {})), request(id))
end)

t.case("client_identity_uses_omps_platform_names", function()
  local cases = {
    { { sysname = "Linux", machine = "x86_64" }, "linux-x64" },
    { { sysname = "Darwin", machine = "aarch64" }, "darwin-arm64" },
    { { sysname = "Windows_NT", machine = "x86_64" }, "windows-x64" },
    { { sysname = "FreeBSD", machine = "riscv64" }, "freebsd-riscv64" },
  }
  for _, case in ipairs(cases) do
    t.eq(stencil.client_identity(case[1]), "omp/" .. stencil.OMP_VERSION .. " (" .. case[2] .. ")")
  end
end)

t.case("expired_tokens_refresh_before_the_request_and_keep_the_refresh_token", function()
  local ctx, result = stream(stencil.DEFAULT_MODEL, tokens({ expires = 0 }), {
    json({ access_token = "access-2", expires_in = 600 }),
    chat_sse(),
  })
  assert(result)
  local refresh = query(ctx.requests[1].body)
  t.eq(ctx.requests[1].url, TOKEN_URL)
  t.eq(refresh.grant_type, "refresh_token")
  t.eq(refresh.refresh_token, "refresh-1")
  t.eq(ctx.requests[2].headers.Authorization, "Bearer access-2")
  t.eq(ctx.saved.access, "access-2")
  t.eq(ctx.saved.refresh, "refresh-1")
end)

t.case("unauthorized_request_refreshes_and_retries_once", function()
  local ctx, result = stream(stencil.DEFAULT_MODEL, tokens(), {
    t.response({ "expired" }, { status = 401 }),
    json({ access_token = "access-2", refresh_token = "refresh-2" }),
    chat_sse(),
  })
  assert(result)
  t.eq(#ctx.requests, 3)
  t.eq(ctx.requests[3].headers.Authorization, "Bearer access-2")
  t.eq(ctx.saved.refresh, "refresh-2")
end)

t.case("rejected_refresh_ends_the_login", function()
  local ctx, result, err = stream(stencil.DEFAULT_MODEL, tokens({ expires = 0 }), {
    json({ error = "invalid_grant" }, 400),
  })
  t.eq(result, nil)
  t.same(err, http.config_error(stencil.LOGIN_EXPIRED))
  t.eq(ctx.saved, nil)
end)

t.case("failed_refresh_after_unauthorized_reports_the_refresh_error", function()
  local ctx, result, err = stream(stencil.DEFAULT_MODEL, tokens(), {
    t.response({ "expired" }, { status = 401 }),
    json({ error = "invalid_grant" }, 400),
  })
  t.eq(result, nil)
  t.same(err, http.config_error(stencil.LOGIN_EXPIRED))
  t.eq(ctx.saved, nil)

  local saved = tokens()
  ctx, result, err = stream(stencil.DEFAULT_MODEL, saved, {
    t.response({ "expired" }, { status = 401 }),
    t.response({ "down" }, { status = 503 }),
  })
  t.eq(result, nil)
  t.eq(err.status, 503)
  t.eq(ctx.saved, saved)
end)

t.case("chat_models_ask_for_the_least_reasoning_when_thinking_is_off", function()
  local ctx = stream(stencil.DEFAULT_MODEL, tokens(), { chat_sse() })
  t.eq(makima.json.decode(ctx.requests[1].body).reasoning_effort, "low")
end)

t.case("prepare_without_a_login_says_how_to_log_in", function()
  local instance, err = spec.prepare(t.provider_ctx({}), { id = stencil.DEFAULT_MODEL }, {})
  t.eq(instance, nil)
  t.same(err, http.config_error(stencil.NOT_LOGGED_IN))
end)

t.case("discovery_keeps_streamable_rows_with_curated_tiers", function()
  local ctx = t.provider_ctx({
    json({
      data = {
        {
          id = "anthropic/claude-opus-5-5",
          contextWindow = 900000,
          capabilities = { "streaming", "tools", "reasoning", "vision" },
          listPrice = { input = 5, output = 25, cacheRead = 0.5, cacheWrite = 6 },
        },
        { id = "meta/muse-glimmer-1.5", poolTier = "free", capabilities = { "streaming", "tools" } },
        { id = "vendor/gone", available = false, capabilities = { "streaming" } },
        { id = "stencil/ranker", capabilities = { "rank" } },
      },
    }),
  }, tokens())
  local models = assert(spec.discover(ctx, {}))
  t.eq(ctx.requests[1].url, CLOUD .. "/v1/models")
  t.eq(#models, 2)
  local opus, muse = models[1], models[2]
  t.eq(opus.id, "anthropic/claude-opus-5-5")
  t.eq(opus.tier, "strong")
  t.eq(opus.context_window, 900000)
  t.eq(opus.max_output_tokens, 128000)
  t.same(opus.pricing, { input = 5, output = 25, cache_write = 6, cache_read = 0.5 })
  t.eq(muse.free, true)
  t.eq(muse.supports_thinking, false)
  t.same(muse.pricing, { input = 0, output = 0, cache_write = 0, cache_read = 0 })
end)

t.case("usage_reports_both_windows_and_the_plan", function()
  local report = assert(stencil.parse_usage({
    plan = { name = "Pro", status = "active" },
    windows = {
      rolling5h = { usedFraction = 0.426, resetsAt = 1770415200 },
      weekly7d = { usedFraction = 1.2, resetsAt = 1770595200000 },
    },
  }))
  t.same(report, {
    plan = "Pro",
    limits = {
      { kind = { Hours = 5 }, percentage = 43, reset_at = 1770415200000 },
      { kind = { Weekly = {} }, percentage = 100, reset_at = 1770595200000 },
    },
  })
  local empty, err = stencil.parse_usage({ plan = { name = "Free", status = "none" } })
  t.eq(empty, nil)
  t.same(err, http.config_error(stencil.EMPTY_USAGE_ERROR))
end)
