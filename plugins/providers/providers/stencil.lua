-- Stencil Cloud, the omp pass. A stencil.so account logs in with OAuth
-- (authorization code plus PKCE, as omp's public `omp` client). The browser
-- redirects to a loopback URL that nothing serves, so the user pastes the
-- final URL back. Model ids keep their vendor prefix on the wire, and the
-- prefix picks the wire: Messages for `anthropic/`, Responses for `openai/`,
-- Chat Completions for the rest.

local anthropic = require("providers.anthropic")
local chat = require("providers.chat_completions")
local compat = require("providers.openai_compat")
local http = require("providers.http")
local responses = require("providers.responses")
local thinking = require("providers.thinking")
local usage = require("providers.usage")
local util = require("providers.util")

local M = {}

M.ID = "stencil"
M.AUTH_URL = "https://auth.stencil.so"
M.CLOUD_URL = "https://cloud.stencil.so"
M.AUTH_URL_ENV = "STENCIL_AUTH_URL"
M.CLOUD_URL_ENV = "STENCIL_CLOUD_URL"
M.CLIENT_ID = "omp"
M.REDIRECT_URI = "http://127.0.0.1:54547/callback"
M.SCOPES = "openid profile email offline_access"
M.CLIENT_HEADER = "X-Stencil-Client"
M.OMP_VERSION = "19.8.4"
M.SESSION_HEADER = "x-session-id"
M.DEFAULT_MODEL = "deepseek/deepseek-v4.1-flash"
M.NOT_LOGGED_IN = "provider 'stencil' is not logged in; run `makima auth login stencil`"
M.LOGIN_EXPIRED = "the stencil login expired; run `makima auth login stencil` again"
M.MISSING_CODE = "the pasted text has no authorization code; paste the whole URL the browser landed on"
M.STATE_MISMATCH = "the pasted URL belongs to another login attempt; start the login again"
M.INVALID_TOKEN_RESPONSE = "stencil token response is missing access_token"
M.EMPTY_USAGE_ERROR = "stencil usage response contained no windows; the endpoint schema likely changed"

local AUTHORIZE_PATH = "/oauth/authorize"
local TOKEN_PATH = "/oauth/token"
local MODELS_PATH = "/v1/models"
local USAGE_PATH = "/v1/usage"
local MESSAGES_PATH = "/v1/messages"
local RESPONSES_PATH = "/v1/responses"
local CHAT_PATH = "/v1/chat/completions"
local ANTHROPIC_PREFIX = "anthropic/"
local OPENAI_PREFIX = "openai/"
local FORM_TYPE = "application/x-www-form-urlencoded"
local VERIFIER_BYTES = 32
local STATE_BYTES = 16
local MILLIS = 1000
local MAX_SECONDS_TIMESTAMP = 1000000000000
local DEFAULT_EXPIRES_IN = 3600
local REFRESH_MARGIN_MS = 300000
local UNAUTHORIZED = 401
local REFRESH_REJECTED = { [400] = true, [401] = true }
local STREAMING = "streaming"
local FREE_TIER = "free"
local PLAN_NONE = "none"
local OAUTH_DETAIL = "stencil.so login"
local METHOD = { id = "oauth", label = "stencil.so account (omp pass)" }
local PASTE_INSTRUCTIONS = "Sign in to your stencil.so account in the browser. It then lands on a 127.0.0.1 page "
  .. "that does not load. Copy that page's full URL from the address bar and paste it below."
local PASTE_PROMPT = "Paste the redirect URL (http://127.0.0.1:54547/callback?code=...) and press Enter"
-- Node's `process.platform` and `process.arch` names, which omp reports;
-- omp spells `win32` as `windows`.
local PLATFORMS = { Linux = "linux", Darwin = "darwin", Windows_NT = "windows" }
local ARCHES = { x86_64 = "x64", aarch64 = "arm64", x86 = "ia32" }
-- Cloud's chat models cannot turn reasoning off, and leaving the effort out
-- picks their highest; off asks for the least instead.
local CHAT_DIALECT = { supported = { "low", "medium", "high", "xhigh" }, adaptive = "high", off = "low" }
local OPENAI_DIALECT = { supported = { "low", "medium", "high", "xhigh" }, adaptive = "medium", off = thinking.OFF }
local WINDOWS = {
  { field = "rolling5h", kind = usage.hours(5) },
  { field = "weekly7d", kind = usage.weekly() },
}

local function price(input, output, cache_write, cache_read)
  return { input = input, output = output, cache_write = cache_write, cache_read = cache_read }
end

local function row(id, tier, pricing, context_window, max_output_tokens, free)
  return {
    free = free,
    id = id,
    tier = tier,
    pricing = pricing,
    context_window = context_window,
    max_output_tokens = max_output_tokens,
    supports_thinking = true,
    supports_vision = true,
  }
end

local function has_prefix(id, prefix)
  return id:sub(1, #prefix) == prefix
end

-- The public fallback roster, until `/v1/models` answers.
M.def = {
  id = M.ID,
  thinking = function(model)
    if has_prefix(model.id, ANTHROPIC_PREFIX) then
      return anthropic.dialect(model)
    end
    return has_prefix(model.id, OPENAI_PREFIX) and OPENAI_DIALECT or CHAT_DIALECT
  end,
  models = {
    row("anthropic/claude-opus-5-5", "strong", price(4, 20, 5, 0.2), 1000000, 128000),
    row("openai/gpt-6.2-sol", "medium", price(2, 10, 2.5, 0.1), 1050000, 128000),
    row(M.DEFAULT_MODEL, "weak", price(0.15, 0.6, 0, 0.003), 1048576, 384000),
    row("anthropic/claude-sonnet-5-5", nil, price(2, 10, 2.5, 0.1), 1000000, 128000),
    row("anthropic/claude-haiku-5-5", nil, price(0.1, 0.5, 0.125, 0.01), 1000000, 128000),
    row("openai/gpt-6.3-astra", nil, price(8, 40, 10, 0.4), 1050000, 128000),
    row("openai/gpt-6.1-terra", nil, price(1, 5, 1.25, 0.05), 1050000, 128000),
    row("openai/gpt-6-luna", nil, price(0.1, 0.5, 0.125, 0.01), 1050000, 128000),
    row("google/gemini-4-neon", nil, price(3, 15, 3.75, 0.15), 1048576, 262144),
    row("google/gemini-4-hydrogen", nil, price(1.5, 7.5, 1.875, 0.075), 1048576, 262144),
    row("meta/muse-glimmer-1.5", nil, price(0, 0, 0, 0), 1048576, nil, true),
  },
}

-- omp's client identity, `omp/<version> (<platform>-<arch>)`, which Cloud
-- attributes usage to.
function M.client_identity(uname)
  local platform = PLATFORMS[uname.sysname] or uname.sysname:lower()
  local arch = ARCHES[uname.machine] or uname.machine
  return string.format("omp/%s (%s-%s)", M.OMP_VERSION, platform, arch)
end

M.CLIENT_IDENTITY = M.client_identity(makima.uv.os_uname())

local function now_ms()
  local now = makima.time.now()
  return now.secs * MILLIS + math.floor(now.nanosecs / 1000000)
end

local function origin(env_name, default)
  return (util.strip_slash(util.env(env_name) or default):gsub("/v1$", ""))
end

local function auth_url()
  return origin(M.AUTH_URL_ENV, M.AUTH_URL)
end

local function cloud_url()
  return origin(M.CLOUD_URL_ENV, M.CLOUD_URL)
end

local function base64url(bytes)
  return (makima.base64.encode(bytes):gsub("%+", "-"):gsub("/", "_"):gsub("=", ""))
end

local function urldecode(text)
  return (text:gsub("%+", " "):gsub("%%(%x%x)", function(hex)
    return string.char(tonumber(hex, 16))
  end))
end

-- The `email` claim of an OIDC id token, if it has one.
local function email(id_token)
  local payload = type(id_token) == "string" and id_token:match("^[^.]+%.([^.]+)%.[^.]*$")
  if not payload then
    return nil
  end
  payload = payload:gsub("%-", "+"):gsub("_", "/")
  local decoded = makima.base64.decode(payload .. string.rep("=", -#payload % 4))
  local claims = decoded and makima.json.decode(decoded)
  return type(claims) == "table" and type(claims.email) == "string" and claims.email or nil
end

-- The `code` and `state` from what the user pasted: the redirect URL, its
-- query string, `code#state`, or a bare code. An `error` in the URL comes
-- back as the error.
function M.parse_redirect(text)
  text = util.trim(text or "")
  local query = text:match("%?([^#]*)") or (text:find("=", 1, true) and text) or nil
  if not query then
    local code, state = text:match("^([^#]+)#?(.*)$")
    return code, nil, util.nonempty(state)
  end
  local params = {}
  for key, value in query:gmatch("([^&=]+)=([^&]*)") do
    params[urldecode(key)] = urldecode(value)
  end
  if params.error then
    return nil, params.error_description or params.error
  end
  return util.nonempty(params.code), nil, util.nonempty(params.state)
end

function M.authorize_url(challenge, state)
  return auth_url()
    .. AUTHORIZE_PATH
    .. "?"
    .. http.form({
      { "client_id", M.CLIENT_ID },
      { "response_type", "code" },
      { "redirect_uri", M.REDIRECT_URI },
      { "scope", M.SCOPES },
      { "code_challenge", challenge },
      { "code_challenge_method", "S256" },
      { "state", state },
    })
end

-- Tokens from a grant; {previous} fills what a refresh response leaves out.
local function token_grant(ctx, fields, previous)
  local response, err = http.send(ctx, {
    url = auth_url() .. TOKEN_PATH,
    method = "POST",
    headers = { ["Content-Type"] = FORM_TYPE },
    body = http.form(fields),
  })
  if not response then
    return nil, err
  end
  local value, read_err = http.read_json(response)
  if read_err then
    return nil, read_err
  end
  if type(value) ~= "table" or type(value.access_token) ~= "string" then
    return nil, M.INVALID_TOKEN_RESPONSE
  end
  previous = previous or {}
  local expires_in = type(value.expires_in) == "number" and value.expires_in or DEFAULT_EXPIRES_IN
  return {
    access = value.access_token,
    refresh = type(value.refresh_token) == "string" and value.refresh_token or previous.refresh,
    expires = now_ms() + expires_in * MILLIS,
    email = email(value.id_token) or previous.email,
  }
end

local function random_token(count)
  local bytes, err = makima.crypto.random_bytes(count)
  if not bytes then
    return nil, err
  end
  return base64url(bytes)
end

-- Opens the authorize page and exchanges the pasted redirect for tokens.
-- Nothing is stored until the tokens arrive.
local function login(ctx, ui)
  local verifier, verifier_err = random_token(VERIFIER_BYTES)
  if not verifier then
    return nil, verifier_err
  end
  local state, state_err = random_token(STATE_BYTES)
  if not state then
    return nil, state_err
  end
  local opened, open_err = ui:open_browser(M.authorize_url(base64url(makima.crypto.sha256(verifier)), state))
  if not opened then
    return nil, open_err
  end
  local shown, show_err = ui:instructions(PASTE_INSTRUCTIONS)
  if not shown then
    return nil, show_err
  end
  local pasted, input_err = ui:input(PASTE_PROMPT)
  if not pasted then
    return nil, input_err
  end
  local code, redirect_err, returned_state = M.parse_redirect(pasted)
  if not code then
    return nil, http.config_error(redirect_err or M.MISSING_CODE)
  end
  if returned_state and returned_state ~= state then
    return nil, http.config_error(M.STATE_MISMATCH)
  end
  local tokens, err = token_grant(ctx, {
    { "grant_type", "authorization_code" },
    { "client_id", M.CLIENT_ID },
    { "code", code },
    { "redirect_uri", M.REDIRECT_URI },
    { "code_verifier", verifier },
  })
  if not tokens then
    return nil, err
  end
  local _, write_err = ctx.credentials:write(tokens)
  if write_err then
    return nil, write_err
  end
  return { model = M.DEFAULT_MODEL }
end

local function saved_tokens(saved)
  if type(saved) == "table" and type(saved.access) == "string" then
    return saved
  end
end

local function expired(tokens)
  return type(tokens.expires) == "number" and now_ms() + REFRESH_MARGIN_MS >= tokens.expires
end

local function load_auth(ctx, state)
  local saved, err = ctx.credentials:read()
  if err then
    return nil, err
  end
  state.tokens = saved_tokens(saved)
  if not state.tokens then
    return nil, http.config_error(M.NOT_LOGGED_IN)
  end
  return state
end

-- Swaps expired (or, with {force}, rejected) tokens for fresh ones under the
-- credential lock, taking tokens another process already replaced as they
-- are. A refresh token the server rejects ends the login.
local function fresh(ctx, state, force)
  if not (force or expired(state.tokens)) then
    return true
  end
  local stale = state.tokens.access
  local tokens, err = ctx.credentials:refresh(function(current)
    current = saved_tokens(current)
    if not current or (current.access ~= stale and not expired(current)) then
      return nil
    end
    if type(current.refresh) ~= "string" then
      return nil, { status = UNAUTHORIZED }
    end
    return token_grant(ctx, {
      { "grant_type", "refresh_token" },
      { "refresh_token", current.refresh },
      { "client_id", M.CLIENT_ID },
    }, current)
  end)
  if saved_tokens(tokens) then
    state.tokens = tokens
    return true
  end
  if type(err) == "table" and REFRESH_REJECTED[err.status] then
    ctx.credentials:delete()
    return nil, http.config_error(M.LOGIN_EXPIRED)
  end
  if err then
    return nil, err
  end
  return load_auth(ctx, state)
end

-- Runs {call} with fresh tokens, and once more after a refresh when Cloud
-- rejects them.
local function authorized(ctx, state, call)
  local ok, err = fresh(ctx, state)
  if not ok then
    return nil, err
  end
  local result, call_err = call()
  if type(call_err) ~= "table" or call_err.status ~= UNAUTHORIZED then
    return result, call_err
  end
  local refreshed, refresh_err = fresh(ctx, state, true)
  if not refreshed then
    return nil, refresh_err
  end
  return call()
end

local function headers(state, extra)
  local out = table.clone(extra or {})
  out.Authorization = "Bearer " .. state.tokens.access
  out[M.CLIENT_HEADER] = M.CLIENT_IDENTITY
  for name, value in pairs(state.configured) do
    http.set_header(out, name, value)
  end
  return out
end

local function get_json(ctx, state, path)
  local response, err = http.send(ctx, { url = state.base .. path, headers = headers(state) })
  if not response then
    return nil, err
  end
  return http.read_json(response)
end

local function new_state(ctx, config)
  local configured, err = http.headers(M.ID, {}, config.headers)
  if not configured then
    return nil, err
  end
  return load_auth(ctx, { configured = configured, base = cloud_url() })
end

-- One `/v1/models` row as a descriptor, or nil for a row Cloud cannot stream.
function M.parse_model(entry)
  local capabilities = type(entry.capabilities) == "table" and entry.capabilities or {}
  if type(entry.id) ~= "string" or entry.available == false or not table.find(capabilities, STREAMING) then
    return nil
  end
  local free = entry.poolTier == FREE_TIER
  local list = type(entry.listPrice) == "table" and entry.listPrice or {}
  local pricing
  if free then
    pricing = price(0, 0, 0, 0)
  elseif type(list.input) == "number" and type(list.output) == "number" then
    pricing = price(list.input, list.output, tonumber(list.cacheWrite) or 0, tonumber(list.cacheRead) or 0)
  end
  return {
    id = entry.id,
    context_window = compat.limit(entry.contextWindow),
    pricing = pricing,
    free = free or nil,
    supports_thinking = table.find(capabilities, "reasoning") ~= nil,
    supports_vision = table.find(capabilities, "vision") ~= nil,
  }
end

local function reset_at(value)
  value = tonumber(value)
  if not value or value <= 0 then
    return nil
  end
  return value < MAX_SECONDS_TIMESTAMP and value * MILLIS or value
end

-- The `/v1/usage` windows as usage limits.
function M.parse_usage(body)
  body = type(body) == "table" and body or {}
  local windows = type(body.windows) == "table" and body.windows or {}
  local limits = {}
  for _, window in ipairs(WINDOWS) do
    local value = windows[window.field]
    if type(value) == "table" and type(value.usedFraction) == "number" then
      limits[#limits + 1] = {
        kind = window.kind,
        percentage = usage.percent(value.usedFraction * 100),
        reset_at = reset_at(value.resetsAt),
      }
    end
  end
  local plan = type(body.plan) == "table" and body.plan or {}
  local plan_name = plan.status ~= PLAN_NONE and type(plan.name) == "string" and plan.name or nil
  if not plan_name and #limits == 0 then
    return nil, http.config_error(M.EMPTY_USAGE_ERROR)
  end
  return { plan = plan_name, limits = limits }
end

local function stream(state, ctx, request, emit)
  local id = request.model.id
  local extra = request.session_id and { [M.SESSION_HEADER] = request.session_id } or nil
  local dialect, max = M.def.thinking(request.model), thinking.max_budget(request.model)
  if has_prefix(id, ANTHROPIC_PREFIX) then
    local body = anthropic.build_request(request)
    return authorized(ctx, state, function()
      local out = headers(state, anthropic.headers(extra))
      out["x-api-key"] = state.tokens.access
      return http.post_stream(ctx, state.base .. MESSAGES_PATH, out, body, anthropic.stream, emit)
    end)
  end
  if has_prefix(id, OPENAI_PREFIX) then
    local body = responses.build_request(request, responses.reasoning(request.thinking, dialect, max))
    return authorized(ctx, state, function()
      return responses.post_stream(ctx, state.base .. RESPONSES_PATH, headers(state, extra), body, emit)
    end)
  end
  local body = chat.build_request(request, { max_tokens_field = "max_tokens", include_stream_usage = true })
  body.reasoning_effort = thinking.effort(request.thinking, dialect, max)
  return authorized(ctx, state, function()
    return http.post_stream(ctx, state.base .. CHAT_PATH, headers(state, extra), body, chat.stream, emit)
  end)
end

function M.provider()
  return {
    id = M.ID,
    display_name = "Stencil (omp pass)",
    models = compat.descriptors(M.def),
    auth = { { id = METHOD.id, label = METHOD.label, login = login } },
    docs = {
      env = { M.CLOUD_URL_ENV, M.AUTH_URL_ENV },
      endpoint = M.CLOUD_URL,
      notes = "Stencil Cloud serves the omp pass models. Run `makima auth login stencil` and sign in to your stencil.so account. The browser then lands on a `127.0.0.1` page that does not load: paste its URL back into makima. Any stencil.so account can use `meta/muse-glimmer-1.5` for free; the other models need an omp pass. Claude models use the Anthropic Messages API, OpenAI models use Responses, and the rest use Chat Completions. `STENCIL_CLOUD_URL` and `STENCIL_AUTH_URL` point at another deployment.",
    },
    auth_status = function(ctx)
      local tokens = saved_tokens(ctx.credentials:read())
      if not tokens then
        return { state = "missing" }
      end
      return { state = "saved", detail = tokens.email or OAUTH_DETAIL }
    end,
    discover = function(ctx, config)
      local state = new_state(ctx, config)
      if not state then
        return compat.descriptors(M.def)
      end
      local body, err = authorized(ctx, state, function()
        return get_json(ctx, state, MODELS_PATH)
      end)
      if err then
        return nil, err
      end
      local out = {}
      for _, model in ipairs(compat.parse_listing(body, M.parse_model)) do
        out[#out + 1] = compat.describe(M.def, model)
      end
      return out
    end,
    prepare = function(ctx, info, config)
      local state, err = new_state(ctx, config)
      if not state then
        return nil, err
      end
      local instance = {
        reload_auth = function(call_ctx)
          local loaded, load_err = load_auth(call_ctx, state)
          if not loaded then
            return nil, load_err
          end
        end,
        refresh_auth = function(call_ctx)
          local ok, refresh_err = fresh(call_ctx, state, true)
          if not ok then
            return nil, refresh_err
          end
        end,
        stream = function(call_ctx, request, emit)
          return stream(state, call_ctx, request, emit)
        end,
        fetch_usage = function(call_ctx)
          local body, usage_err = authorized(call_ctx, state, function()
            return get_json(call_ctx, state, USAGE_PATH)
          end)
          if usage_err then
            return nil, usage_err
          end
          return M.parse_usage(body)
        end,
      }
      return instance, compat.describe(M.def, info)
    end,
  }
end

return M
