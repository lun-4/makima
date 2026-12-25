local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local DEFAULT_TIMEOUT_MS = 4000
local NO_TIMEOUT = 0
local NO_UI = "no UI"
local TOAST_CLOSED = "toast closed"
local RUN_ERROR_KEY = "run_error"
local SESSION = "s1"
local OTHER_SESSION = "s2"
local AGENT = "a1"
local OTHER_AGENT = "a2"

local handler, on_turn_start, toasts, ui_available

local function fake_toast(spec)
  local toast = { spec = spec, updates = 0, closed = false }
  function toast:update(fields)
    if self.closed then
      return nil, TOAST_CLOSED
    end
    self.updates = self.updates + 1
    for field, value in pairs(fields) do
      self.spec[field] = value
    end
    return true
  end
  function toast:close()
    if self.closed then
      return nil, TOAST_CLOSED
    end
    self.closed = true
    return true
  end
  return toast
end

makima.set_notify_handler = function(fn)
  handler = fn
end
makima.api.register_options = function(spec)
  local merged = {}
  for name, option in pairs(spec) do
    merged[name] = option.default
  end
  return merged
end
makima.api.create_autocmd = function(event, spec)
  eq(event, "TurnStart")
  on_turn_start = spec.callback
end
makima.ui.toast = function(spec)
  if not ui_available then
    return nil, NO_UI
  end
  local toast = fake_toast(spec)
  toasts[#toasts + 1] = toast
  return toast
end

-- A fresh copy of the plugin with no toasts open.
local function setup()
  toasts, ui_available = {}, true
  load_plugin()
end

local function turn_start(agent_id, turn_id)
  on_turn_start({
    agent = {
      id = function()
        return agent_id
      end,
    },
    data = { turn_id = turn_id },
  })
end

case("replaces_plain_notices_per_session", function()
  setup()
  handler("one", "info", { session_id = SESSION })
  handler("two", "info", { session_id = SESSION })
  eq(#toasts, 1)
  local toast = toasts[1]
  eq(toast.spec.body, "two")
  eq(toast.spec.scope.session, SESSION)
  eq(toast.spec.timeout_ms, DEFAULT_TIMEOUT_MS)
  eq(toast.updates, 1)
end)

case("plain_notice_drops_previous_title", function()
  setup()
  handler("one", "info", { title = "build" })
  handler("two", "info")
  eq(#toasts, 2)
  eq(toasts[1].closed, true)
  eq(toasts[2].spec.title, nil)
end)

case("sessions_do_not_overwrite", function()
  setup()
  handler("one", "info", { session_id = SESSION })
  handler("two", "info", { session_id = OTHER_SESSION })
  handler("three", "info")
  eq(#toasts, 3)
  eq(toasts[1].spec.body, "one")
  eq(toasts[2].spec.scope.session, OTHER_SESSION)
  eq(toasts[3].spec.scope, "global")
end)

case("updates_keyed_notice", function()
  setup()
  local opts = { key = "build", session_id = SESSION, timeout_ms = 1000 }
  handler("building", "info", opts)
  handler("built", "info", opts)
  handler("plain", "info", { session_id = SESSION })
  eq(#toasts, 2)
  eq(toasts[1].spec.body, "built")
  eq(toasts[1].updates, 1, "the update restarts the toast's timer")
  eq(toasts[1].spec.timeout_ms, 1000)
end)

case("error_has_no_timeout", function()
  setup()
  handler("broke", "error", { key = "a" })
  handler("careful", "warn", { key = "b" })
  handler("brief", "error", { key = "c", timeout_ms = 1000 })
  eq(toasts[1].spec.timeout_ms, NO_TIMEOUT)
  eq(toasts[2].spec.timeout_ms, DEFAULT_TIMEOUT_MS)
  eq(toasts[3].spec.timeout_ms, 1000)
end)

case("run_error_closes_only_on_own_agent_turn", function()
  setup()
  handler("a failed", "error", { key = RUN_ERROR_KEY, session_id = SESSION, agent_id = AGENT })
  handler("b failed", "error", { key = RUN_ERROR_KEY, session_id = SESSION, agent_id = OTHER_AGENT })
  eq(#toasts, 2, "one agent's run error never replaces another's")
  turn_start(OTHER_AGENT)
  eq(toasts[1].closed, false)
  eq(toasts[2].closed, true)
  turn_start(AGENT)
  eq(toasts[1].closed, true)
end)

case("run_error_outlives_the_late_start_of_its_own_turn", function()
  setup()
  local function failed(turn_id)
    handler("failed", "error", { key = RUN_ERROR_KEY, session_id = SESSION, agent_id = AGENT, turn_id = turn_id })
  end
  failed("t1")
  failed("t2")
  turn_start(AGENT, "t2")
  eq(toasts[1].closed, false)
  turn_start(AGENT, "t3")
  eq(toasts[1].closed, true)
end)

case("declines_without_ui", function()
  setup()
  ui_available = false
  eq(handler("hello", "info"), false)
end)

case("reopens_when_update_finds_closed", function()
  setup()
  handler("one", "info", { session_id = SESSION })
  local first = toasts[1]
  first.closed = true
  handler("two", "info", { session_id = SESSION })
  eq(#toasts, 2)
  eq(toasts[2].spec.body, "two")
  first.spec.on_close("dismissed")
  handler("three", "info", { session_id = SESSION })
  eq(#toasts, 2, "a stale on_close must not forget the new toast")
  eq(toasts[2].spec.body, "three")
end)

th.report()
