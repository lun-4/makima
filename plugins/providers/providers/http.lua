-- HTTP plumbing every provider shares: API key lookup, configured headers,
-- error responses and buffered bodies.

local codec = require("providers.codec")
local util = require("providers.util")

local M = {}

local MAX_ERROR_BYTES = 64 * 1024
local MAX_JSON_BYTES = 16 * 1024 * 1024
local ERROR_BODY_TRUNCATED = "\n[response body truncated]"
local RETRY_AFTER_HEADER = "retry-after"
local CONTENT_TYPE = "Content-Type"
local JSON_TYPE = "application/json"
local CONTRACT = makima.api.provider_contract()
local RETRY = CONTRACT.retry

M.CONFIG_KIND = CONTRACT.config_kind

-- A failure the host does not retry, for missing keys, settings or
-- credentials that only the user can fix.
function M.config_error(message)
  return { kind = M.CONFIG_KIND, message = message }
end

-- The text of an error, whether a string, a table, or a host value such as
-- an mlua error userdata.
function M.message(err)
  return tostring(type(err) == "table" and err.message or err)
end

-- {err} with the retry class the host reads. A table that names one, and a
-- config error, stay as they are. A status names it through
-- `codec.status_retry`; anything else is a transport failure, classed by
-- the `makima.net.send` text it carries, even inside a provider's own words:
-- a connection never made, a stalled read, or else a transient failure.
function M.classify(err)
  if type(err) ~= "table" then
    err = { message = tostring(err) }
  end
  if err.retry or err.kind == M.CONFIG_KIND then
    return err
  end
  local classified = table.clone(err)
  if err.status then
    classified.retry = codec.status_retry(err.status)
  else
    local message = err.message or ""
    if message:find(CONTRACT.send_errors.connect, 1, true) then
      classified.retry = RETRY.connect
    elseif message:find(CONTRACT.send_errors.idle_timeout, 1, true) then
      classified.retry = RETRY.timeout
    else
      classified.retry = RETRY.transient
    end
  end
  return classified
end

-- Passes every `stream` failure of {instance} through `M.classify`, in
-- place, so a provider retries like the native ones did without classing
-- each error itself.
function M.classify_stream(instance)
  local stream = instance.stream
  instance.stream = function(ctx, request, emit)
    local result, err = stream(ctx, request, emit)
    if result == nil and err ~= nil then
      return nil, M.classify(err)
    end
    return result, err
  end
end

local function env_names(env_var)
  if type(env_var) == "table" then
    return env_var
  end
  return { env_var }
end

local function env_keys(names)
  for _, name in ipairs(names) do
    if name then
      local keys = {}
      for part in (makima.uv.os_getenv(name) or ""):gmatch("[^,]+") do
        local key = util.trim(part)
        if key ~= "" then
          keys[#keys + 1] = key
        end
      end
      if #keys > 0 then
        return keys, name
      end
    end
  end
end

-- Read a comma-separated key pool from {env_var} (a name or a list of names),
-- with no credential fallback.
function M.env_api_keys(ctx, env_var)
  local names = env_names(env_var)
  local keys = env_keys(names)
  if keys then
    return keys, "env"
  end
  local missing = env_var and table.concat(names, ", ") .. " not set" or "no API key environment variable"
  return nil, M.config_error(string.format("%s for '%s'", missing, ctx.id))
end

-- Keys in precedence order: {env_var} (a name or a list of names, or
-- `config.api_key_env`) as a comma-separated pool, then the saved `api_key`,
-- then `config.api_key`. An empty variable counts as unset. Returns the keys
-- and their source (`env`, `saved` or `configured`, which are also
-- `auth_status` states) plus the env name that supplied them, or nil plus a
-- config error that says how to log in.
function M.api_keys(ctx, config, env_var)
  local names = env_names(config.api_key_env or env_var)
  local keys, env_name = env_keys(names)
  if keys then
    return keys, "env", env_name
  end
  local saved, err = ctx.credentials:read()
  if saved and type(saved.api_key) == "string" and saved.api_key ~= "" then
    return { saved.api_key }, "saved"
  end
  if type(config.api_key) == "string" and config.api_key ~= "" then
    return { config.api_key }, "configured"
  end
  if err then
    return nil, err
  end
  local missing = #names > 0 and table.concat(names, ", ") .. " not set and no saved credentials"
    or "no saved credentials"
  return nil, M.config_error(string.format("%s for '%s'; run `makima auth login %s`", missing, ctx.id, ctx.id))
end

-- Round-robin over {keys}, for an instance's `key_count` and `rotate_key`.
-- `replace` puts other keys in their place.
function M.key_pool(keys)
  local index = 1
  local pool = { count = #keys }
  function pool.current()
    return keys[index]
  end
  function pool.rotate()
    if #keys < 2 then
      return false
    end
    index = index % #keys + 1
    return true
  end
  function pool.replace(others)
    keys, index, pool.count = others, 1, #others
  end
  return pool
end

-- Gives {instance} what the host asks of one that sends the keys of {pool}.
-- {read} reads the keys again, for a user who logged in anew.
function M.use_pool(instance, pool, read)
  function instance.key_count()
    return pool.count
  end
  function instance.rotate_key()
    return pool.rotate()
  end
  function instance.reload_auth(ctx)
    local keys, err = read(ctx)
    if not keys then
      return nil, err
    end
    pool.replace(keys)
  end
end

-- Expands `${VAR}` from the environment, like `makima_config::expand_env`. An
-- unset or empty variable returns nil plus its name. An unterminated `${`
-- stays literal.
function M.expand_env(value)
  local parts, pos = {}, 1
  while true do
    local start = value:find("${", pos, true)
    local finish = start and value:find("}", start + 2, true)
    if not finish then
      break
    end
    local name = value:sub(start + 2, finish - 1)
    local replacement = makima.uv.os_getenv(name)
    if not replacement or replacement == "" then
      return nil, name
    end
    parts[#parts + 1] = value:sub(pos, start - 1)
    parts[#parts + 1] = replacement
    pos = finish + 1
  end
  parts[#parts + 1] = value:sub(pos)
  return table.concat(parts)
end

-- Sets {name}, replacing any header that differs only in case.
function M.set_header(headers, name, value)
  local lower = name:lower()
  for existing in pairs(headers) do
    if existing:lower() == lower then
      headers[existing] = nil
    end
  end
  headers[name] = value
end

-- A copy of {base} with the `providers.toml` headers of provider {id}
-- expanded and set over it, or nil plus a config error naming the missing
-- variable.
function M.headers(id, base, configured)
  local result = table.clone(base)
  for name, value in pairs(configured or {}) do
    local expanded, missing = M.expand_env(value)
    if not expanded then
      return nil,
        M.config_error(
          string.format("provider '%s' header '%s': environment variable '%s' is unset or empty", id, name, missing)
        )
    end
    M.set_header(result, name, expanded)
  end
  return result
end

-- Percent-encodes everything but RFC 3986 unreserved characters.
function M.urlencode(text)
  return (text:gsub("[^%w%-._~]", function(char)
    return string.format("%%%02X", char:byte())
  end))
end

-- An `application/x-www-form-urlencoded` body from ordered `{ name, value }`
-- pairs.
function M.form(fields)
  local parts = {}
  for _, field in ipairs(fields) do
    parts[#parts + 1] = field[1] .. "=" .. M.urlencode(field[2])
  end
  return table.concat(parts, "&")
end

-- Seconds from a `Retry-After` header in delay-seconds form, if positive.
function M.retry_after(response)
  local value = response.headers[RETRY_AFTER_HEADER]
  local secs = value and tonumber(value:match("^%s*(%d+)%s*$"))
  if secs and secs > 0 then
    return secs
  end
end

-- Closes a failed {response} and returns the stream error for it: the status,
-- the start of the body as the message, and `retry_after`.
function M.error(response)
  local chunks, size, truncated = {}, 0, false
  while true do
    local chunk = response:read()
    if not chunk then
      break
    end
    local remaining = MAX_ERROR_BYTES - size
    if #chunk > remaining then
      chunks[#chunks + 1] = chunk:sub(1, remaining)
      truncated = true
      break
    end
    chunks[#chunks + 1] = chunk
    size = size + #chunk
  end
  if not truncated and response:read() then
    truncated = true
  end
  response:close()
  local message = table.concat(chunks)
  if truncated then
    message = message:sub(1, MAX_ERROR_BYTES - #ERROR_BODY_TRUNCATED) .. ERROR_BODY_TRUNCATED
  end
  if util.trim(message) == "" then
    message = "HTTP " .. response.status
  end
  return codec.api_error(response.status, message, M.retry_after(response))
end

-- `ctx.send(request)`, with a non-2xx response turned into nil plus `M.error`.
-- A transport failure is nil plus its message, which the host retries.
function M.send(ctx, request)
  local response, err = ctx.send(request)
  if not response then
    return nil, err
  end
  if response.status < 200 or response.status >= 300 then
    return nil, M.error(response)
  end
  return response
end

-- POSTs {body} as JSON to {url} and decodes the reply with the codec
-- {stream}`(response, emit)`, closing the response either way.
function M.post_stream(ctx, url, headers, body, stream, emit)
  headers = table.clone(headers)
  M.set_header(headers, CONTENT_TYPE, JSON_TYPE)
  local response, err =
    M.send(ctx, { url = url, method = "POST", headers = headers, body = assert(makima.json.encode(body)) })
  if not response then
    return nil, err
  end
  local result, stream_err = stream(response, emit)
  response:close()
  return result, stream_err
end

-- Reads the rest of the body, or nil plus an error once it passes {max_bytes}.
function M.read_body(response, max_bytes)
  local chunks, size = {}, 0
  while true do
    local chunk, err = response:read()
    if err then
      return nil, err
    end
    if not chunk then
      return table.concat(chunks)
    end
    size = size + #chunk
    if size > max_bytes then
      return nil, "response body exceeds " .. max_bytes .. " bytes"
    end
    chunks[#chunks + 1] = chunk
  end
end

-- Reads, closes and decodes a JSON {response}. A JSON null is nil without an
-- error.
function M.read_json(response, max_bytes)
  local body, err = M.read_body(response, max_bytes or MAX_JSON_BYTES)
  response:close()
  if not body then
    return nil, err
  end
  local value, decode_err = makima.json.decode(body)
  if decode_err then
    return nil, "invalid JSON response: " .. decode_err
  end
  return value
end

return M
