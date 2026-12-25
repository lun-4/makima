local th = require("makima.test_helpers")
local case, eq, same = th.case, th.eq, th.same

local ROOT_ID = "root-agent"
local CHILD_ID = "child-agent"
local SAVE_FAILED = "disk full"
local PRINT_SAVES_NOTHING = "print saves no preferences"
local SAVE_PENDING = "another process is saving; the default stays pending and is retried"
local UNVERIFIED = "default saved, could not verify: another process is using it"
local CLICK_HIGH = { { type = "click", row = 1, col = 12 } }
local ENTER = { { type = "key", key = "enter" } }
local STANDARD = {
  off = "off",
  adaptive = "high",
  minimal = "low",
  low = "low",
  medium = "low",
  high = "high",
  xhigh = "high",
  max = "high",
}
local ADAPTIVE = table.clone(STANDARD)
ADAPTIVE.adaptive = "adaptive"
local TOKENS = {
  off = "off",
  adaptive = "adaptive",
  minimal = 3200,
  low = 6400,
  medium = 12800,
  high = 19200,
  xhigh = 25600,
  max = 32000,
}

-- The text of {lines}, with the selected span in brackets.
local function text_of(lines)
  local out = {}
  for i, line in ipairs(lines) do
    out[i] = ""
    for _, span in ipairs(line) do
      out[i] ..= span[2] == "selected" and "[" .. span[1] .. "]" or span[1]
    end
  end
  return out
end

-- Runs the selector against an agent: the root unless `target.child`, whose
-- default save answers `target.save_err` and whose set_model commits
-- `target.commits` when given. The agent holds `target.thinking` (`low` by
-- default) on a model with `target.levels` (`STANDARD` by default, false when
-- its provider declares none). `target.shown` gets the lines last drawn, and
-- `target.window` the options the window opened with.
local function selector(events, target)
  target = target or {}
  local originals = {
    root = makima.agent.root,
    buf = makima.ui.buf,
    open_win = makima.ui.open_win,
    register_command = makima.api.register_command,
    keymap = makima.keymap.set,
    default = makima.session.confirm_default_thinking,
    saves = makima.session.saves_defaults,
  }
  local command, committed, saved, flashed, closed, save_default
  local log = {}
  makima.api.register_command = function(spec)
    command = spec.handler
  end
  makima.keymap.set = function() end
  makima.session.saves_defaults = function()
    return target.save_err ~= PRINT_SAVES_NOTHING
  end
  makima.session.confirm_default_thinking = function(settings)
    if target.save_err then
      return nil, target.save_err
    end
    saved = settings.thinking
    return { thinking = saved }
  end
  makima.agent.root = function()
    return {
      id = function()
        return ROOT_ID
      end,
    }
  end
  makima.set_notify_handler(function(text)
    flashed = text
    log[#log + 1] = text
  end)
  makima.ui.buf = function()
    return {
      set_lines = function(_, lines)
        target.shown = text_of(lines)
      end,
    }
  end
  local step = 0
  makima.ui.open_win = function(_, opts)
    target.window = opts
    return {
      width = 50,
      close = function()
        closed = true
      end,
      recv = function()
        step = step + 1
        return events[step] or { type = "close" }
      end,
    }
  end
  local agent = {
    id = function()
      return target.child and CHILD_ID or ROOT_ID
    end,
    config = function()
      return {
        model = {
          provider = "fixture",
          id = "model",
          thinking = target.thinking or "low",
          thinking_support = "yes",
          thinking_levels = target.levels == nil and STANDARD or target.levels or nil,
        },
      }
    end,
    set_model = function(_, _, patch, opts)
      committed = patch.thinking
      save_default = opts and opts.save_default
      return { thinking = target.commits or patch.thinking }
    end,
  }
  local ok, err = pcall(function()
    load_plugin()
    command({ values = {} }, {
      agent = function()
        return agent
      end,
    })
  end)
  makima.ui.buf, makima.ui.open_win = originals.buf, originals.open_win
  makima.set_notify_handler(nil)
  makima.api.register_command, makima.keymap.set = originals.register_command, originals.keymap
  makima.session.confirm_default_thinking = originals.default
  makima.session.saves_defaults = originals.saves
  makima.agent.root = originals.root
  assert(ok, tostring(err))
  return committed, saved, closed, flashed, log, save_default
end

case("click_on_the_root_saves_the_rendered_level_as_the_default", function()
  local committed, saved, closed, flashed, _, save_default = selector(CLICK_HIGH)
  eq(committed, "high")
  eq(save_default, true)
  eq(saved, "high")
  eq(closed, true)
  eq(flashed, "Thinking: high (default for new sessions)")
end)

case("the_flash_says_saving_until_the_save_settles", function()
  local _, _, _, _, log = selector(CLICK_HIGH)
  eq(table.concat(log, "|"), "Thinking: high (saving default…)|Thinking: high (default for new sessions)")
end)

case("a_save_held_by_another_process_is_pending_not_failed", function()
  local _, saved, _, flashed = selector(CLICK_HIGH, { save_err = SAVE_PENDING })
  eq(saved, nil)
  eq(flashed, "Thinking: high (default pending: another process is saving, will retry)")
end)

case("a_save_that_landed_but_could_not_be_verified_does_not_promise_a_retry", function()
  local _, _, _, flashed = selector(CLICK_HIGH, { save_err = UNVERIFIED })
  eq(flashed, "Thinking: high (" .. UNVERIFIED .. ")")
end)

case("a_child_level_is_applied_but_never_saved", function()
  local committed, saved, _, flashed, log = selector(CLICK_HIGH, { child = true })
  eq(committed, "high")
  eq(saved, nil)
  eq(flashed, "Thinking: high")
  eq(table.concat(log, "|"), "Thinking: high")
end)

case("a_failed_save_is_reported_not_claimed", function()
  local _, saved, _, flashed = selector(CLICK_HIGH, { save_err = SAVE_FAILED })
  eq(saved, nil)
  eq(flashed, "Thinking: high (default not saved: " .. SAVE_FAILED .. ")")
end)

case("print_reports_only_the_applied_level", function()
  local _, saved, _, flashed, log = selector(CLICK_HIGH, { save_err = PRINT_SAVES_NOTHING })
  eq(saved, nil)
  eq(table.concat(log, "|"), "Thinking: high")
end)

case("chrome_spacing_and_empty_content_are_not_levels", function()
  local committed, saved, closed = selector({
    { type = "click", row = 0, col = 12 },
    { type = "click", row = 1, col = 4 },
    { type = "click", row = 1, col = 40 },
    { type = "key", key = "esc" },
  })
  eq(committed, nil)
  eq(saved, nil)
  eq(closed, true)
end)

case("keyboard_and_footer_submit_keep_current_selection", function()
  local committed = selector({ { type = "key", key = "right" }, { type = "key", key = "enter" } })
  eq(committed, "high")
end)

case("only_the_levels_of_the_model_are_offered", function()
  for _, model in ipairs({
    { levels = STANDARD, shown = { "off  [low]  high", "sent as low" } },
    { levels = ADAPTIVE, shown = { "off  adaptive  [low]  high", "sent as low" } },
    { levels = false, shown = { "off  adaptive  minimal  [low]  medium  high  xhigh  max" } },
  }) do
    local target = { levels = model.levels }
    selector({}, target)
    same(target.shown, model.shown)
    eq(target.window.content_rows, #model.shown, "room for every line from the first frame")
  end
end)

case("each_level_says_what_requests_carry", function()
  local target = { levels = TOKENS }
  selector({ { type = "key", key = "right" } }, target)
  same(target.shown, { "off  adaptive  minimal  low  [medium]  high  xhigh  max", "sent as 12800 tokens" })
end)

case("a_level_the_model_lacks_shows_what_it_is_sent_as_and_is_kept", function()
  local target = { thinking = "max" }
  local committed, saved = selector(ENTER, target)
  same(target.shown, { "off  low  [high]", "max is sent as high" })
  eq(committed, "max")
  eq(saved, "max")
end)

case("a_token_budget_is_on_no_level_and_is_kept", function()
  local target = { thinking = 8192, levels = TOKENS }
  eq(selector(ENTER, target), 8192)
  same(target.shown, { "off  adaptive  minimal  low  medium  high  xhigh  max", "sent as 8192 tokens" })
  eq(selector({ { type = "key", key = "right" }, ENTER[1] }, target), "off")
  eq(selector({ { type = "key", key = "left" }, ENTER[1] }, target), "max")
end)

-- The names `/thinking` completes for a focused agent on a {model} that
-- `makima.model.info` reports, or without a focused agent.
local function completed(model)
  local originals = {
    focused = makima.ui.focused_agent,
    view = makima.ui.agent_view,
    info = makima.model.info,
    register_command = makima.api.register_command,
    keymap = makima.keymap.set,
  }
  local get_items
  makima.ui.focused_agent = function()
    return model and "ref", "no agent"
  end
  makima.ui.agent_view = function()
    return { view = { model = { id = "fixture/model" } } }
  end
  makima.model.info = function(id)
    eq(id, "fixture/model")
    return model
  end
  makima.api.register_command = function(spec)
    get_items = spec.arguments[1].completion.get_items
  end
  makima.keymap.set = function() end
  local ok, items = pcall(function()
    load_plugin()
    return get_items()
  end)
  makima.ui.focused_agent, makima.ui.agent_view = originals.focused, originals.view
  makima.model.info = originals.info
  makima.api.register_command, makima.keymap.set = originals.register_command, originals.keymap
  assert(ok, tostring(items))
  local names = {}
  for i, item in ipairs(items) do
    names[i] = item.insertion
  end
  return names
end

case("completion_lists_the_levels_of_the_focused_model", function()
  same(completed({ thinking_levels = STANDARD }), { "off", "low", "high" })
  same(completed({ thinking_levels = ADAPTIVE }), { "off", "adaptive", "low", "high" })
  same(completed({}), makima.model.thinking_levels())
  same(completed(nil), makima.model.thinking_levels())
end)

case("the_default_saved_is_the_level_the_agent_committed", function()
  local _, saved, _, flashed = selector(CLICK_HIGH, { commits = "low" })
  eq(saved, "low")
  eq(flashed, "Thinking: low (default for new sessions)")
end)

th.report()
