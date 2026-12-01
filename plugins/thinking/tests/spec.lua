local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local ROOT_ID = "root-agent"
local CHILD_ID = "child-agent"
local SAVE_FAILED = "disk full"
local PRINT_SAVES_NOTHING = "print saves no preferences"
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
  }
  local command, committed, saved, flashed, closed, explicit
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
  local function save(level)
    if target.save_err then
      return nil, target.save_err
    end
    saved = level
    return { mode = level }
  end
  makima.session.set_default_thinking = function(level)
    explicit = true
    return save(level)
  end
  makima.session.confirm_default_thinking = save
  makima.agent.root = function()
    return {
      id = function()
        return ROOT_ID
      end,
    }
  end
  makima.ui.flash = function(text)
    flashed = text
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
      return { model = { spec = "fixture", thinking = target.previous or "low" } }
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
  makima.agent.root = originals.root
  assert(ok, tostring(err))
  return committed, saved, closed, flashed, explicit
end

case("click_on_the_root_saves_the_rendered_level_as_the_default", function()
  local committed, saved, closed, flashed = selector(CLICK_HIGH)
  eq(committed, "high")
  eq(saved, "high")
  eq(closed, true)
  eq(flashed, "Thinking: high (default for new sessions)")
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
  local _, saved, _, flashed = selector(CLICK_HIGH, { save_err = PRINT_SAVES_NOTHING })
  eq(saved, nil)
  eq(flashed, "Thinking: high")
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

th.report()

case("a_changed_level_is_saved_by_the_commit_not_replayed", function()
  local _, _, _, _, explicit = selector(CLICK_HIGH)
  eq(explicit, nil)
end)

case("reselecting_the_current_level_saves_it_explicitly", function()
  local _, saved, _, flashed, explicit = selector(CLICK_HIGH, { previous = "high" })
  eq(saved, "high")
  eq(explicit, true)
  eq(flashed, "Thinking: high (default for new sessions)")
end)
