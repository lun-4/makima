local h = require("usage_helpers")
local th = require("makima.test_helpers")

local case = th.case
local eq = th.eq
local has = th.has

local function text(line)
  local parts = {}
  for _, span in ipairs(line) do
    parts[#parts + 1] = span[1]
  end
  return table.concat(parts)
end

local function ready(limits)
  return { state = "ready", usage = { plan = "pro", limits = limits } }
end

case("format_tokens_is_compact", function()
  eq(h.format_tokens(999), "999")
  eq(h.format_tokens(1250), "1.2k")
  eq(h.format_tokens(12500), "12k")
  eq(h.format_tokens(1250000), "1.2m")
end)

case("kind_normalizes_serde_enum_shapes", function()
  local label, short = h.kind({ Hours = 5 })
  eq(label, "5-hour usage")
  eq(short, "5h")
  label, short = h.kind({ Weekly = { model = "Sonnet" } })
  eq(label, "Current week (Sonnet)")
  eq(short, "w")
  label, short = h.kind("Credits")
  eq(label, "Usage credits")
  eq(short, "cr")
end)

case("normalize_accepts_snapshot_tagged_and_direct_ready_states", function()
  local tag, value = h.normalize({ status = "ready", limits = {} })
  eq(tag, "ready")
  eq(type(value), "table")
  tag, value = h.normalize({ Ready = { limits = {} } })
  eq(tag, "ready")
  eq(type(value), "table")
  tag, value = h.normalize({ limits = { { kind = "Credits" } } })
  eq(tag, "ready")
  eq(#value.limits, 1)
end)

case("compact_status_skips_non_ready_and_percentless_lanes", function()
  eq(#h.bar_spans({ state = "loading" }), 0)
  local spans = h.bar_spans({
    provider = "Anthropic",
    status = "ready",
    limits = {
      { window = { kind = "hours", value = 5 }, percentage = 30 },
      { window = { kind = "credits" }, detail = "$2 spent" },
      { window = { kind = "weekly", model = nil }, percentage = 90 },
    },
  })
  eq(#spans, 3)
  eq(spans[1][1], "5h30%")
  eq(spans[1][2], "#8a84ce")
  eq(spans[3][1], "w90%")
  eq(spans[3][2], "#ee616c")
end)

case("compact_status_appends_the_provider_shortname_hint", function()
  local spans = h.bar_spans(ready({
    { window = { kind = "weekly" }, percentage = 5 },
    { window = { kind = "weekly", model = "Fable" }, percentage = 0, ui_shortname_hint = "f" },
    { window = { kind = "hours", value = 5 }, percentage = 12, ui_shortname_hint = "o" },
  }))
  eq(text(spans), "w5% wf0% 5ho12%")
end)

case("status_gradient_has_exact_low_mid_high_colors", function()
  local spans = h.bar_spans(ready({
    { window = { kind = "hours", value = 1 }, percentage = 0 },
    { window = { kind = "hours", value = 1 }, percentage = 50 },
    { window = { kind = "hours", value = 1 }, percentage = 100 },
  }))
  eq(spans[1][2], "#5896ff")
  eq(spans[3][2], "#ab79ad")
  eq(spans[5][2], "#ff5c5c")
end)

case("bar_item_is_a_provider_scoped_item_the_host_accepts", function()
  local item = h.bar_item(h.bar_spans(ready({ { window = { kind = "hours", value = 5 }, percentage = 30 } })))
  eq(item.provider_scoped, true)
  eq(item.truncate, "end")
  eq(text(item.content), "5h30%")
  local ok, err = makima.ui.bar.set("usage", item)
  eq(err, nil)
  eq(ok, true)
  eq(makima.ui.bar.clear("usage"), true)
end)

local FIGURES = "5h30%"
local FIGURES_STYLE = "#8a84ce"
local FIRST = "provider:1:0"
local NEW_INSTANCE = "provider:2:0"
local NEW_LOGIN = "provider:1:1"
local NEW_INSTANCE_THEN_LOGIN = "provider:2:1"
local OTHER_PROVIDER = "other:2:0"

local function snapshot(status, provider_id)
  return {
    provider_id = provider_id or FIRST,
    status = status,
    limits = status == "ready" and { { window = { kind = "hours", value = 5 }, percentage = 30 } } or nil,
  }
end

local function status_after(snapshots)
  local shown = { spans = {} }
  for _, state in ipairs(snapshots) do
    shown = h.next_status(shown, state)
  end
  local first = shown.spans[1]
  return text(shown.spans), first and first[2]
end

case("status_keeps_the_last_figures_through_a_refresh", function()
  local shown, style = status_after({ snapshot("ready"), snapshot("loading") })
  eq(shown, FIGURES)
  eq(style, FIGURES_STYLE)
end)

case("status_keeps_the_figures_for_a_new_instance_of_the_provider", function()
  local history = { snapshot("ready"), snapshot("loading", NEW_INSTANCE) }
  local shown, style = status_after(history)
  eq(shown, FIGURES)
  eq(style, FIGURES_STYLE)
  history[#history + 1] = snapshot("error", NEW_INSTANCE)
  shown, style = status_after(history)
  eq(shown, FIGURES)
  eq(style, "status_dim")
end)

case("status_dims_the_figures_from_a_failed_refresh_until_one_succeeds", function()
  local history = { snapshot("loading"), snapshot("ready"), snapshot("loading"), snapshot("error") }
  for _, status in ipairs({ "error", "loading" }) do
    history[#history + 1] = snapshot(status)
    local shown, style = status_after(history)
    eq(shown, FIGURES)
    eq(style, "status_dim", status)
  end
  history[#history + 1] = snapshot("ready")
  local _, style = status_after(history)
  eq(style, FIGURES_STYLE)
end)

case("status_is_empty_without_figures_for_the_current_provider", function()
  for name, snapshots in pairs({
    first_load = { snapshot("loading") },
    first_load_failed = { snapshot("loading"), snapshot("error") },
    unsupported = { snapshot("ready"), snapshot("unsupported") },
    other_provider_loading = { snapshot("ready"), snapshot("loading", OTHER_PROVIDER) },
    other_provider_failed = { snapshot("ready"), snapshot("error", OTHER_PROVIDER) },
    back_to_the_first_provider = { snapshot("ready"), snapshot("loading", OTHER_PROVIDER), snapshot("loading") },
    new_login = { snapshot("ready"), snapshot("loading", NEW_LOGIN) },
    new_login_on_a_new_instance = {
      snapshot("ready"),
      snapshot("loading", NEW_INSTANCE),
      snapshot("loading", NEW_INSTANCE_THEN_LOGIN),
    },
  }) do
    eq(status_after(snapshots), "", name)
  end
end)

case("reset_text_routes_absolute_dates_by_style", function()
  local original = makima.ui.format_time
  local calls = {}
  makima.ui.format_time = function(epoch_ms, style)
    calls[#calls + 1] = { epoch_ms, style }
    return style
  end
  local ok, result = pcall(function()
    local weekday = h.reset_text(2 * 24 * 60 * 60 * 1000, 0)
    local date = h.reset_text(8 * 24 * 60 * 60 * 1000, 0)
    return { weekday, date }
  end)
  makima.ui.format_time = original
  if not ok then
    error(result)
  end
  eq(result[1], "Resets weekday")
  eq(result[2], "Resets date")
  eq(calls[1][2], "weekday")
  eq(calls[2][2], "date")
end)

case("reset_text_falls_back_to_raw_epoch_for_invalid_timestamp", function()
  local original = makima.ui.format_time
  makima.ui.format_time = function()
    error("timestamp out of range")
  end
  local ok, result = pcall(function()
    return h.reset_text(9223372036854775807, 0)
  end)
  makima.ui.format_time = original
  if not ok then
    error(result)
  end
  eq(result, "Resets 9223372036854776000")
end)

case("close_keys_are_pure", function()
  eq(h.is_close_key("q"), true)
  eq(h.is_close_key("esc"), true)
  eq(h.is_close_key("ctrl+c"), true)
  eq(h.is_close_key("ctrl+r"), false)
end)

case("modal_lines_include_quota_session_and_recorded_costs", function()
  local lines = h.lines({
    provider = "Anthropic",
    status = "ready",
    limits = {
      { window = { kind = "hours", value = 5 }, percentage = 30, reset_at_ms = 1060000 },
    },
  }, {
    total = {
      input = 1000,
      output = 200,
      cache_read = 300,
      cache_creation = 400,
      cost = 1.23456,
    },
    models = {
      {
        provider = "provider",
        id = "model",
        input = 10,
        output = 20,
        cache_read = 30,
        cache_creation = 40,
        cost = 0.25,
      },
      { provider = "provider", id = "unpriced", input = 1, output = 2, cache_read = 3, cache_creation = 4 },
    },
  }, 1000)
  local all = {}
  for _, line in ipairs(lines) do
    all[#all + 1] = text(line)
  end
  local rendered = table.concat(all, "\n")
  has(rendered, "Anthropic quota")
  has(rendered, "5-hour usage  30% used  Resets in 0 hr 1 min")
  has(rendered, "all models")
  has(rendered, "cache-read     300")
  has(rendered, "cache-create     400")
  has(rendered, "$1.235")
  has(rendered, "—")
  has(rendered, "provider/model")
  has(rendered, "$0.250")
end)

case("quota_states_render_plain_feedback", function()
  has(text(h.lines({ state = "unsupported" }, {})[2]), "no usage endpoint")
  has(text(h.lines({ state = "error", value = "boom" }, {})[2]), "boom")
  has(text(h.lines({ status = "error", error = "failed" }, {})[2]), "failed")
end)

case("scroll_and_viewport_clamp_after_resize", function()
  eq(h.scroll(0, "down", 10, 4), 1)
  eq(h.scroll(1, "pagedown", 10, 4), 4)
  eq(h.scroll(4, "end", 10, 4), 6)
  eq(h.clamp_scroll(6, 10, 8), 2)
  local visible, scroll = h.viewport({ "a", "b", "c", "d" }, 3, 3)
  eq(scroll, 1)
  eq(#visible, 3)
  eq(visible[1], "b")
end)

local QUOTA = ready({ { window = { kind = "hours", value = 5 }, percentage = 30 } })
local FRESH = { total = { input = 1, output = 2 } }
local USED = {
  total = { input = 1, output = 2 },
  models = {
    { provider = "provider", id = "one", input = 1, output = 2 },
    { provider = "provider", id = "two", input = 1, output = 2 },
  },
}
local TIMEOUT = { type = "timeout" }

-- Runs /usage on {sessions}, one for each time it reads the session, and feeds
-- it {events}. An event can be a function of the window and of a function that
-- runs /usage in another session. Returns the rows asked for when it opened, the
-- rows asked for last and the number of lines shown.
local function dialog(sessions, events)
  local originals = {
    buf = makima.ui.buf,
    open_win = makima.ui.open_win,
    command = makima.api.register_command,
    autocmd = makima.api.create_autocmd,
    run = makima.async.run,
    read = makima.session.read,
    get = makima.usage.get,
    fetch = makima.usage.fetch,
  }
  local handler, opened, asked, shown
  local function usage_in(session)
    handler(nil, {
      session_id = function()
        return session
      end,
    })
  end
  makima.api.register_command = function(spec)
    handler = spec.handler
  end
  makima.api.create_autocmd = function() end
  makima.async.run = function(fn)
    fn()
  end
  makima.usage.get = function()
    return QUOTA
  end
  makima.usage.fetch = function() end
  local reads, step = 0, 0
  makima.session.read = function()
    reads = math.min(reads + 1, #sessions)
    return { usage = sessions[reads] }
  end
  makima.ui.buf = function()
    return {
      set_lines = function(_, lines)
        shown = #lines
      end,
    }
  end
  makima.ui.open_win = function(_, opts)
    opened = opts.content_rows
    local win = { height = 20, close = function() end }
    function win:set_config(config)
      asked = config.content_rows
    end
    function win:recv()
      step = step + 1
      local event = events[step] or { type = "close" }
      return type(event) == "function" and event(win, usage_in) or event
    end
    return win
  end
  local ok, err = pcall(function()
    load_plugin()
    usage_in("session")
  end)
  makima.ui.buf, makima.ui.open_win = originals.buf, originals.open_win
  makima.api.register_command, makima.api.create_autocmd = originals.command, originals.autocmd
  makima.async.run, makima.session.read = originals.run, originals.read
  makima.usage.get, makima.usage.fetch = originals.get, originals.fetch
  assert(ok, tostring(err))
  return opened, asked, shown
end

case("the_dialog_opens_with_room_for_the_session_rows", function()
  local rows = #h.lines(QUOTA, USED)
  local opened, asked, shown = dialog({ USED }, {})
  eq(opened, rows)
  eq(asked, rows)
  eq(shown, rows)
end)

case("the_dialog_asks_for_more_rows_when_the_session_has_more", function()
  local opened, asked = dialog({ FRESH, USED }, { TIMEOUT })
  eq(opened, #h.lines(QUOTA, FRESH))
  eq(asked, #h.lines(QUOTA, USED))
end)

case("the_dialog_fills_its_new_size_after_a_resize", function()
  local function resize_to(height)
    return function(win)
      win.height = height
      return { type = "resize" }
    end
  end
  local _, _, shown = dialog({ USED }, { resize_to(4) })
  eq(shown, 4)
  _, _, shown = dialog({ USED }, { resize_to(4), resize_to(20) })
  eq(shown, #h.lines(QUOTA, USED))
end)

case("a_dialog_that_waits_in_another_session_blocks_none", function()
  local waits
  dialog({ USED }, {
    function(_, usage_in)
      usage_in("other")
      return TIMEOUT
    end,
    function()
      waits = true
      return { type = "close" }
    end,
  })
  eq(waits, true)
end)

th.report()
