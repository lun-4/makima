-- Providers that `providers.toml` defines: a section with a `protocol`
-- (`openai`, `openai-responses`, `anthropic` or `google`) and a `base_url`
-- (or `<ID>_BASE_URL`). The key comes from `api_key_env` (default
-- `<ID>_API_KEY`), the saved key or `api_key`, and is always sent as a bearer
-- token. Declared `models` win over discovered metadata field by field;
-- `discover_models = true` also lists the server's models.
-- `M.provider(id, section)` returns a `register_provider` spec, and
-- `M.creator(notes)` the spec whose login adds a section, with {notes}
-- after its own on the providers reference page.

local anthropic = require("providers.anthropic")
local chat = require("providers.chat_completions")
local compat = require("providers.openai_compat")
local http = require("providers.http")
local openai = require("providers.openai")
local responses = require("providers.responses")
local routes = require("providers.routes")
local thinking = require("providers.thinking")
local util = require("providers.util")

local M = {}

M.CREATOR_ID = "custom"
M.EMPTY_NAME = "provider name cannot be empty"
M.EMPTY_URL = "base URL cannot be empty"

local CHAT_PATH = "/chat/completions"
local RESPONSES_PATH = "/responses"
local KEY_SUFFIX = "_API_KEY"
local DEFAULT_TIER = "medium"
local MODEL_FIELDS = {
  "context_window",
  "max_output_tokens",
  "supports_tool_examples",
  "supports_thinking",
  "requires_thinking",
  "supports_vision",
  "max_image_edge",
  "max_image_bytes",
  "max_images",
  "max_request_image_bytes",
}
local PRICING_FIELDS = { "input", "output", "cache_write", "cache_read" }
local CHAT_DIALECT = { supported = { "minimal", "low", "medium", "high" }, adaptive = "medium", off = thinking.OFF }
local RESPONSES_DIALECT = thinking.dialects.standard
local THINKING_MODES = { "off", "adaptive", table.unpack(thinking.LEVELS) }
local BAD_THINKING_FIELDS = "%s/%s: thinking_fields must be a table, with a table under each key and only these keys: "
  .. table.concat(THINKING_MODES, ", ")
M.THINKING_FIELDS_IGNORED = "%s/%s: thinking_fields only applies to the openai protocol, ignoring"
local NOTES = [==[
Run `makima auth login custom` to add a provider of your own, or write its section in `providers.toml` (`~/.config/makima/providers.toml` on Linux and macOS, `%APPDATA%\makima\providers.toml` on Windows). A section with a `protocol` is a provider named after the section, used as the `provider/` part of its model specs:

```toml
[my-proxy]
display_name = "My Proxy"
protocol = "openai"            # openai | openai-responses | anthropic | google
base_url = "https://llm.example.com/v1"
api_key_env = "MY_PROXY_API_KEY"
discover_models = true         # also list the server's models

[[my-proxy.models]]
id = "fast-v1"
tier = "weak"
context_window = 128000
max_output_tokens = 16384
pricing_input = 0.5
pricing_output = 1.5
```

| Field | Notes |
|-------|-------|
| `display_name` | Shown in pickers and auth status |
| `protocol` | `openai`, `openai-responses`, `anthropic` or `google` |
| `base_url` | Origin of the API. `<ID>_BASE_URL` wins over it |
| `api_key_env` | Env var that holds the key, by default `<ID>_API_KEY` |
| `api_key` | Inline key (prefer the env var or `makima auth login <id>`) |
| `headers` | Extra headers sent with every request; values expand `${VAR}` |
| `discover_models` | Also list the server's models (default false) |
| `models` | Declared models, which win over discovered metadata field by field |

Model fields: `id` (required), `tier` (`weak`, `medium`, `strong` or `compaction`, default `medium`), `context_window`, `max_output_tokens`, `supports_tool_examples`, `supports_thinking`, `requires_thinking` (for APIs that refuse thinking off; raises it to minimal effort, compaction included), `thinking_fields` (how the model spells each thinking mode, see below), `supports_vision` (false turns off image input and `view_image`), `max_image_edge`, `max_image_bytes`, `max_images` and `max_request_image_bytes` (the images one request may carry, see below), and `pricing_input`, `pricing_output`, `pricing_cache_write`, `pricing_cache_read`, `pricing_fast_input`, `pricing_fast_output` in USD per 1M tokens.

`max_image_edge` is the longest side of an image in pixels (1568 when you leave it out), `max_image_bytes` its size in bytes before base64 (3145728, or 3 MiB) and `max_images` the number of images in one request (100). `max_request_image_bytes` is the size of all images in one request together, counted in base64 as they are sent (no limit). Set it when a server limits the size of the whole request, and leave room for the text. With the `anthropic` protocol, a Claude model you do not describe gets the context window, the number of images (600 with a 1M window) and the size of all images (110 MB) that Anthropic's API allows. Makima scales a larger image down and leaves out the oldest images when there are too many. Only the request changes: the session keeps every image as it came, so a switch to another model starts from the original again. A local server that takes one small image at a time looks like this:

```toml
[[my-proxy.models]]
id = "qwen-3-vl"
max_image_edge = 1024
max_images = 1
```

An `openai` model is sent `reasoning_effort`, plus `thinking = { type = "disabled" }` when thinking is off. When an endpoint wants something else, `thinking_fields` replaces both. Each key is a thinking mode, and its table is merged into the request body:

```toml
[[my-proxy.models]]
id = "qwen-3.8"

[my-proxy.models.thinking_fields]
off = { chat_template_kwargs = { enable_thinking = false } }
adaptive = { chat_template_kwargs = { enable_thinking = true } }
low = { reasoning_effort = "low" }
high = { reasoning_effort = "xhigh" }
```

`off` is used when thinking is off and `adaptive` when it is on without a chosen level. The other keys are effort levels: `minimal`, `low`, `medium`, `high`, `xhigh` and `max`. A level you did not declare becomes the closest declared one below it, or the lowest one, and a token budget picks the level it corresponds to. Without any levels, effort and budgets use `adaptive`. `/thinking` offers `off`, `adaptive` and the levels you declared. A mode with no table to use sends no thinking fields at all, so declare `off` if the model thinks by default. An unknown key, or a value that is not a table, is an error when the model is used. The other protocols ignore `thinking_fields` and log a warning.

A section never takes over a built-in provider's id. A section that fails to register is logged and left out, and a file that does not parse stops Makima at startup with exit code 2.]==]

local CHOICES = {
  { id = "openai", label = "OpenAI-compatible chat completions" },
  { id = "anthropic", label = "Anthropic messages API" },
  { id = "google", label = "Google Gemini API" },
}

local function thinking_fields(model)
  return model.provider_data and model.provider_data.thinking_fields
end

local function chat_dialect(model)
  local fields = thinking_fields(model)
  return type(fields) == "table" and thinking.fields_dialect(fields) or CHAT_DIALECT
end

local function chat_stream(client, model, ctx, request, emit)
  local body = chat.build_request(request, { max_tokens_field = "max_tokens", include_stream_usage = true })
  local max = thinking.max_budget(request.model)
  local fields = thinking_fields(model)
  if fields then
    thinking.merge(body, thinking.fragment(request.thinking, fields, max) or {})
  else
    body.thinking = request.thinking.kind == "off" and { type = "disabled" } or nil
    body.reasoning_effort = thinking.effort(request.thinking, CHAT_DIALECT, max)
  end
  return http.post_stream(ctx, client.base .. CHAT_PATH, client.headers(), body, chat.stream, emit)
end

local function responses_stream(client, _, ctx, request, emit)
  local reasoning = responses.reasoning(request.thinking, RESPONSES_DIALECT, thinking.max_budget(request.model))
  local body = responses.build_request(request, reasoning)
  return responses.post_stream(ctx, client.base .. RESPONSES_PATH, client.headers(), body, emit)
end

local OPENAI_DEFAULTS = { context_window = 200000, max_output_tokens = 100000 }
local OPENAI_LIST_MODELS = compat.list_models({})

local function openai_protocol(stream, dialect)
  return {
    base_url = openai.def.base_url,
    defaults = OPENAI_DEFAULTS,
    thinking = dialect,
    stream = stream,
    list_models = OPENAI_LIST_MODELS,
  }
end

-- A protocol served by the route to built-in provider {id}.
local function routed_protocol(id, defaults)
  local route = routes.ROUTES[id]
  return {
    base_url = route.def.base_url,
    defaults = defaults,
    thinking = route.def.thinking,
    stream = route.stream,
    list_models = route.list_models,
  }
end

-- The limits of descriptor {model} on the Anthropic protocol, where they depend
-- on the model.
local function claude_defaults(model)
  local window, images, image_bytes = anthropic.limits(model)
  local known = compat.describe(routes.ROUTES.anthropic.def, { id = model.id })
  return {
    context_window = window,
    max_images = images,
    max_request_image_bytes = image_bytes,
    max_output_tokens = known.max_output_tokens,
  }
end

-- Each protocol's default base URL, limits for models nothing describes,
-- thinking dialect (see `openai_compat.lua`), stream and listing.
M.PROTOCOLS = {
  openai = openai_protocol(chat_stream, chat_dialect),
  ["openai-responses"] = openai_protocol(responses_stream, RESPONSES_DIALECT),
  anthropic = routed_protocol("anthropic", claude_defaults),
  google = routed_protocol("google", { context_window = 1000000, max_output_tokens = 65536 }),
}

-- "My Cool Provider" -> "my-cool-provider".
function M.slugify(name)
  local words = {}
  for word in name:lower():gmatch("%w+") do
    words[#words + 1] = word
  end
  return table.concat(words, "-")
end

-- `<ID>_API_KEY`.
function M.key_env(id)
  return (id:upper():gsub("-", "_")) .. KEY_SUFFIX
end

-- A declared `[[<id>.models]]` entry as a descriptor.
function M.declared(entry)
  local model = { id = entry.id, tier = entry.tier or DEFAULT_TIER }
  for _, key in ipairs(MODEL_FIELDS) do
    model[key] = entry[key]
  end
  if entry.thinking_fields then
    model.provider_data = { thinking_fields = entry.thinking_fields }
  end
  local priced = false
  for _, key in ipairs(PRICING_FIELDS) do
    priced = priced or entry["pricing_" .. key] ~= nil
  end
  if priced then
    model.pricing = {
      input = entry.pricing_input or 0,
      output = entry.pricing_output or 0,
      cache_write = entry.pricing_cache_write or 0,
      cache_read = entry.pricing_cache_read or 0,
    }
    if entry.pricing_fast_input ~= nil or entry.pricing_fast_output ~= nil then
      model.pricing.fast = { input = entry.pricing_fast_input or 0, output = entry.pricing_fast_output or 0 }
    end
  end
  return model
end

local function declared_models(section)
  local out = {}
  for _, entry in ipairs(section.models or {}) do
    out[#out + 1] = M.declared(entry)
  end
  return out
end

-- {row} with the declared descriptor of the same id over it.
local function over(row, declared)
  local out = table.clone(row)
  for _, model in ipairs(declared) do
    if model.id == row.id then
      for key, value in pairs(model) do
        out[key] = value
      end
    end
  end
  return out
end

-- The declared models with discovered {rows} under them, then the rows
-- nothing declares.
function M.merge(declared, rows)
  local out, seen = {}, {}
  for _, model in ipairs(declared) do
    local discovered
    for _, row in ipairs(rows) do
      discovered = discovered or (row.id == model.id and row)
    end
    out[#out + 1] = over(discovered or model, declared)
    seen[model.id] = true
  end
  for _, row in ipairs(rows) do
    if not seen[row.id] then
      out[#out + 1] = row
      seen[row.id] = true
    end
  end
  return out
end

-- {info} with the declared fields over it and the protocol's limits under
-- it, plus its thinking levels. Thinking counts as supported unless something
-- says otherwise.
function M.describe(protocol, section, info)
  local given, defaults = over(info, declared_models(section)), protocol.defaults
  local out = type(defaults) == "function" and defaults(given) or table.clone(defaults)
  out.supports_thinking = true
  for key, value in pairs(given) do
    out[key] = value
  end
  out.thinking_levels = compat.thinking_levels(protocol, out)
  return out
end

-- Gives each of {rows} the levels `prepare` reports for it.
local function with_levels(protocol, section, rows)
  for _, row in ipairs(rows) do
    row.thinking_levels = M.describe(protocol, section, row).thinking_levels
  end
  return rows
end

local function client(ctx, id, protocol, section)
  return compat.client(ctx, { id = id, env = M.key_env(id), base_url = protocol.base_url }, section)
end

local function valid_thinking_fields(fields)
  if type(fields) ~= "table" then
    return false
  end
  for mode, fragment in pairs(fields) do
    if type(fragment) ~= "table" or not table.find(THINKING_MODES, mode) then
      return false
    end
  end
  return true
end

function M.provider(id, section)
  local protocol = assert(M.PROTOCOLS[section.protocol], "unknown protocol")
  local display_name = section.display_name or id
  local def = { id = id, display_name = display_name, env = M.key_env(id) }
  local spec = {
    id = id,
    display_name = display_name,
    models = with_levels(protocol, section, declared_models(section)),
    auth = compat.api_key_auth(def),
    auth_status = compat.auth_status(def),
  }

  function spec.discover(ctx, config)
    local declared = declared_models(config)
    local api = config.discover_models and client(ctx, id, protocol, config)
    if not api then
      return with_levels(protocol, config, declared)
    end
    local rows, err = protocol.list_models(ctx, api)
    if not rows then
      return nil, err
    end
    return with_levels(protocol, config, M.merge(declared, rows))
  end

  function spec.prepare(ctx, info, config)
    local api, err = client(ctx, id, protocol, config)
    if not api then
      return nil, err
    end
    local model = M.describe(protocol, config, info)
    local fields = thinking_fields(model)
    if fields and protocol ~= M.PROTOCOLS.openai then
      makima.log.warn(M.THINKING_FIELDS_IGNORED:format(id, model.id))
    elseif fields and not valid_thinking_fields(fields) then
      return nil, http.config_error(BAD_THINKING_FIELDS:format(id, model.id))
    end
    return {
      stream = function(call_ctx, request, emit)
        -- `providers.toml` may have changed since: the request has the model's
        -- current `thinking_fields`, or none.
        local current = table.clone(model)
        current.provider_data = request.model.provider_data
        return protocol.stream(api, current, call_ctx, request, emit)
      end,
    },
      model
  end

  return spec
end

-- Asks for a name, protocol and base URL and saves them as a new section.
-- The provider is registered at the next start, so its key is set then.
local function create(ui)
  local name, err = ui:input("Provider name")
  if not name then
    return nil, err
  end
  local id = M.slugify(name)
  if id == "" then
    return nil, http.config_error(M.EMPTY_NAME)
  end
  local protocol, choice_err = ui:choice("Protocol", CHOICES)
  if not protocol then
    return nil, choice_err
  end
  local base_url, url_err = ui:input("Base URL")
  if not base_url then
    return nil, url_err
  end
  base_url = util.trim(base_url)
  if base_url == "" then
    return nil, http.config_error(M.EMPTY_URL)
  end
  local env = M.key_env(id)
  local _, save_err = makima.api.save_provider_config(id, {
    display_name = "Custom (" .. id .. ")",
    protocol = protocol,
    base_url = base_url,
    api_key_env = env,
    discover_models = true,
  })
  if save_err then
    return nil, save_err
  end
  ui:instructions(
    string.format(
      "Added %s. Restart makima, then set %s or run `makima auth login %s`; use it as %s/<model>.",
      id,
      env,
      id,
      id
    )
  )
  return id
end

function M.creator(notes)
  local created = false
  return {
    id = M.CREATOR_ID,
    display_name = "Custom provider...",
    docs = { notes = NOTES .. "\n\n" .. notes },
    auth = {
      {
        id = "create",
        label = "Create",
        login = function(_, ui)
          local id, err = create(ui)
          if not id then
            return nil, err
          end
          created = true
          return true
        end,
      },
    },
    auth_status = function()
      return { state = created and "configured" or "missing" }
    end,
    prepare = function()
      return nil, http.config_error("`custom` only adds providers; run `makima auth login custom`")
    end,
  }
end

return M
