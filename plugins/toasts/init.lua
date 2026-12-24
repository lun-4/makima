-- Shows every `makima.notify` notice, the host's included, as a toast.
--
-- A notice replaces the open toast with the same key in the same session (and
-- for the same agent), so plain notices in one session replace one another.
-- A run error stays until its agent starts its next turn. The start of the
-- failed turn itself can arrive after the error, so it does not count. Without
-- a toast renderer, as in `makima --print`, the handler declines and the
-- default path prints the notice.

local DEFAULT_KEY = "notice"
local RUN_ERROR_KEY = "run_error"
local ERROR_LEVEL = "error"
local GLOBAL_SCOPE = "global"
local KEY_SEPARATOR = "\0"
local NO_TIMEOUT = 0

local options = makima.api.register_options({
  timeout_ms = {
    default = 4000,
    min = 0,
    desc = "How long an info or warn notice that sets no timeout_ms stays open, in milliseconds. 0 keeps it open.",
  },
})

-- Open toasts by effective key: { toast, title, agent_id, turn_id }.
local open = {}

local function effective_key(opts)
  return table.concat({ opts.key or DEFAULT_KEY, opts.session_id or "", opts.agent_id or "" }, KEY_SEPARATOR)
end

local function timeout_for(level, opts)
  if opts.timeout_ms then
    return opts.timeout_ms
  end
  return level == ERROR_LEVEL and NO_TIMEOUT or options.timeout_ms
end

-- Updates {entry} in place with {spec}. False when it can't: the toast closed
-- while its on_close is pending, or the update would keep a stale title.
local function update(entry, spec, turn_id)
  if entry.title and not spec.title then
    entry.toast:close()
    return false
  end
  if not entry.toast:update(spec) then
    return false
  end
  entry.title = spec.title
  entry.turn_id = turn_id
  return true
end

makima.set_notify_handler(function(msg, level, opts)
  opts = opts or {}
  local key = effective_key(opts)
  local spec = {
    level = level,
    title = opts.title,
    body = msg,
    timeout_ms = timeout_for(level, opts),
  }
  local entry = open[key]
  if entry and update(entry, spec, opts.turn_id) then
    return
  end
  spec.scope = opts.session_id and { session = opts.session_id } or GLOBAL_SCOPE
  entry = {
    title = opts.title,
    agent_id = opts.key == RUN_ERROR_KEY and opts.agent_id or nil,
    turn_id = opts.turn_id,
  }
  spec.on_close = function()
    if open[key] == entry then
      open[key] = nil
    end
  end
  local toast = makima.ui.toast(spec)
  if not toast then
    return false
  end
  entry.toast = toast
  open[key] = entry
end)

makima.api.create_autocmd("TurnStart", {
  callback = function(ev)
    local agent_id = ev.agent and ev.agent:id()
    if not agent_id then
      return
    end
    local turn_id = ev.data and ev.data.turn_id
    for key, entry in pairs(open) do
      if entry.agent_id == agent_id and not (turn_id and entry.turn_id == turn_id) then
        open[key] = nil
        entry.toast:close()
      end
    end
  end,
})
