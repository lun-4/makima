-- Shared test helpers for Lua plugin specs.
--
-- Provides a lightweight test harness: `case` wraps each block in pcall so a
-- single failure does not abort the rest of the suite. Failures are collected
-- and surfaced by `report()` at the end.

local M = {}

local failures = {}

function M.case(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    table.insert(failures, name .. ": " .. tostring(err))
  end
end

function M.eq(actual, expected, msg)
  if actual ~= expected then
    error((msg or "") .. "\nexpected: " .. tostring(expected) .. "\n  actual: " .. tostring(actual))
  end
end

function M.has(s, substr, msg)
  if not s:find(substr, 1, true) then
    error((msg or "") .. "\nexpected to contain: " .. tostring(substr) .. "\n  actual: " .. tostring(s))
  end
end

local _tmpdir_counter = 0
local MKTMPDIR_ATTEMPTS = 100

-- Absolute so a caller that resolves it again (a tool's ctx:resolve_path)
-- gets the same spelling: a rooted path without a drive is not absolute on
-- Windows and resolves against the cwd's drive. `mkdir` fails on a name that
-- exists, so a parallel run or a leftover dir never hands out a shared one.
function M.mktmpdir(prefix)
  for _ = 1, MKTMPDIR_ATTEMPTS do
    _tmpdir_counter = _tmpdir_counter + 1
    local name = makima.fs.abspath(
      "/tmp/makima_" .. (prefix or "test") .. "_" .. tostring(os.clock()):gsub("%.", "") .. "_" .. _tmpdir_counter
    )
    if makima.fs.mkdir(name) then
      return name
    end
  end
  error("mktmpdir: no free name under /tmp after " .. MKTMPDIR_ATTEMPTS .. " attempts")
end

function M.rmtree(dir)
  makima.fs.rm(dir, { recursive = true })
end

-- A scripted `makima.net.send` response that yields {chunks} in order. A
-- `read_error` is returned once the chunks run out instead of the end.
function M.response(chunks, opts)
  opts = opts or {}
  local index = 0
  local response = { status = opts.status or 200, headers = opts.headers or {}, closed = false }
  function response:read()
    index += 1
    if chunks[index] then
      return chunks[index]
    end
    return nil, opts.read_error
  end
  function response:close()
    self.closed = true
  end
  return response
end

-- A provider `ctx` whose `send` records each request and returns the next of
-- {responses}, and whose credentials live in memory. `refresh` and `lock`
-- run their function at once, without a lock.
function M.provider_ctx(responses, saved)
  local ctx = { id = "test", requests = {}, saved = saved }
  ctx.send = function(request)
    ctx.requests[#ctx.requests + 1] = request
    return table.remove(responses, 1)
  end
  ctx.credentials = {
    read = function()
      return ctx.saved
    end,
    write = function(_, value)
      ctx.saved = value
      return true
    end,
    delete = function()
      local existed = ctx.saved ~= nil
      ctx.saved = nil
      return existed
    end,
    refresh = function(_, fn)
      local value, err = fn(ctx.saved)
      if value == nil and err ~= nil then
        return nil, err
      end
      if value ~= nil then
        ctx.saved = value
      end
      return ctx.saved
    end,
    lock = function(_, fn)
      return fn()
    end,
  }
  -- `delivered_after` is how many requests went out before the first
  -- `ctx.mark_request_delivery()`; set `retired` to make it return false.
  ctx.mark_request_delivery = function()
    if ctx.retired then
      return false
    end
    ctx.delivered_after = ctx.delivered_after or #ctx.requests
    return true
  end
  return ctx
end

-- An `emit` for provider streams, plus the list it records into.
function M.recorder()
  local events = {}
  return function(event)
    events[#events + 1] = event
    return true
  end, events
end

-- Runs {fn} with `makima.uv.os_getenv` reading from {env} instead.
function M.with_env(env, fn)
  local getenv = makima.uv.os_getenv
  makima.uv.os_getenv = function(name)
    return env[name]
  end
  local ok, err = pcall(fn)
  makima.uv.os_getenv = getenv
  if not ok then
    error(err, 0)
  end
end

-- Compares JSON-like values structurally.
function M.same(actual, expected, path)
  path = path or "value"
  if type(expected) ~= "table" or type(actual) ~= "table" then
    M.eq(actual, expected, path)
    return
  end
  for key, value in pairs(expected) do
    M.same(actual[key], value, path .. "." .. tostring(key))
  end
  for key in pairs(actual) do
    if expected[key] == nil then
      error(path .. ": unexpected key " .. tostring(key))
    end
  end
end

function M.report()
  if #failures > 0 then
    error(#failures .. " case(s) failed:\n\n" .. table.concat(failures, "\n\n"))
  end
end

return M
