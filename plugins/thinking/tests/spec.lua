local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local ROOT_ID = "root-agent"
local CHILD_ID = "child-agent"
local SAVE_FAILED = "disk full"
local PRINT_SAVES_NOTHING = "print saves no preferences"
local SAVE_PENDING = "another process is saving; the default stays pending and is retried"
local UNVERIFIED = "default saved, could not verify: another process is using it"
local CLICK_HIGH = { { type = "click", row = 1, col = 12 } }

-- Runs the selector against an agent: the root unless `target.child`, whose
-- default save answers `target.save_err`.
local function selector(events, target)
  target = target or {}
  local originals = {
    root = makima.agent.root,
    buf = makima.ui.buf,
    open_win = makima.ui.open_win,
    flash = makima.ui.flash,
    register_command = makima.api.register_command,
    keymap = makima.keymap.set,
    info = makima.model.info,
    levels = makima.model.thinking_levels,
    default = makima.session.set_default_thinking,
    confirm = makima.session.confirm_default_thinking,
    saves = makima.session.saves_defaults,
  }
  local command, committed, saved, flashed, closed, replayed
  local log = {}
  makima.api.register_command = function(spec)
    command = spec.handler
  end
  makima.keymap.set = function() end
  makima.model.info = function()
    return { supports_thinking = true }
  end
  makima.model.thinking_levels = function()
    return { "off", "low", "high" }
  end
  makima.session.saves_defaults = function()
    return target.save_err ~= PRINT_SAVES_NOTHING
  end
  makima.session.set_default_thinking = function()
    replayed = true
    return { mode = "replayed" }
  end
  makima.session.confirm_default_thinking = function(level)
    if target.save_err then
      return nil, target.save_err
    end
    saved = level
    return { mode = level }
  end
  makima.agent.root = function()
    return {
      id = function()
        return ROOT_ID
      end,
    }
  end
  makima.ui.flash = function(text)
    flashed = text
    log[#log + 1] = text
  end
  makima.ui.buf = function()
    return {
      set_lines = function() end,
    }
  end
  local step = 0
  makima.ui.open_win = function()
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
      return { model = { spec = "fixture", thinking = "low" } }
    end,
    set_model = function(_, _, patch)
      committed = patch.thinking
      return patch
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
  makima.ui.buf, makima.ui.open_win, makima.ui.flash = originals.buf, originals.open_win, originals.flash
  makima.api.register_command, makima.keymap.set = originals.register_command, originals.keymap
  makima.model.info, makima.model.thinking_levels = originals.info, originals.levels
  makima.session.set_default_thinking = originals.default
  makima.session.confirm_default_thinking = originals.confirm
  makima.session.saves_defaults = originals.saves
  makima.agent.root = originals.root
  assert(ok, tostring(err))
  return committed, saved, closed, flashed, replayed, log
end

case("click_on_the_root_saves_the_rendered_level_as_the_default", function()
  local committed, saved, closed, flashed = selector(CLICK_HIGH)
  eq(committed, "high")
  eq(saved, "high")
  eq(closed, true)
  eq(flashed, "Thinking: high (default for new sessions)")
end)

case("the_flash_says_saving_until_the_save_settles", function()
  local _, _, _, _, _, log = selector(CLICK_HIGH)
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
  local committed, saved, _, flashed = selector(CLICK_HIGH, { child = true })
  eq(committed, "high")
  eq(saved, nil)
  eq(flashed, "Thinking: high")
end)

case("a_failed_save_is_reported_not_claimed", function()
  local _, saved, _, flashed = selector(CLICK_HIGH, { save_err = SAVE_FAILED })
  eq(saved, nil)
  eq(flashed, "Thinking: high (default not saved: " .. SAVE_FAILED .. ")")
end)

case("print_reports_only_the_applied_level", function()
  local _, saved, _, flashed, _, log = selector(CLICK_HIGH, { save_err = PRINT_SAVES_NOTHING })
  eq(saved, nil)
  eq(table.concat(log, "|"), "Thinking: high")
end)

case("a_child_never_announces_a_save", function()
  local _, _, _, _, _, log = selector(CLICK_HIGH, { child = true })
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

case("the_save_is_awaited_from_the_commit_never_replayed", function()
  local _, _, _, _, replayed = selector(CLICK_HIGH)
  eq(replayed, nil)
end)

th.report()
