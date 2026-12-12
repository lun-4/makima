local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local REGISTRY = "perf"
local FPS_KEY = "fps_overlay"
local READOUT = "splash 60 fps · 2.5 ms"
local TIMER_ID = 7

local enabled = false
local hint, on_store_changed, tick
local deleted = {}

makima.store.collect = function(registry)
  eq(registry, REGISTRY)
  return { [FPS_KEY] = enabled }
end
makima.perf.timings = function()
  return { fps = 60, render_ms = 2.5 }
end
makima.timer.set = function(_, fn)
  tick = fn
  return TIMER_ID
end
makima.timer.del = function(id)
  deleted[#deleted + 1] = id
end
makima.ui.set_status_hint = function(spans)
  hint = spans
end
makima.api.register_command = function() end
makima.api.create_autocmd = function(event, spec)
  eq(event, "StoreChanged")
  on_store_changed = spec.callback
end
load_plugin()

local function set_enabled(value)
  enabled = value
  on_store_changed({ data = { registry = REGISTRY } })
end

case("enabling_paints_the_readout_and_each_tick_repaints_it", function()
  set_enabled(true)
  eq(hint[1][1], READOUT)
  hint = nil
  tick()
  eq(hint[1][1], READOUT)
end)

case("disabling_stops_the_timer_and_a_queued_fire_paints_nothing", function()
  set_enabled(true)
  set_enabled(false)
  eq(deleted[#deleted], TIMER_ID)
  eq(hint, nil)
  tick()
  eq(hint, nil, "a fire queued before the disable must not repaint")
end)

case("other_registries_are_ignored", function()
  set_enabled(false)
  enabled = true
  on_store_changed({ data = { registry = "splash" } })
  eq(hint, nil)
end)

th.report()
