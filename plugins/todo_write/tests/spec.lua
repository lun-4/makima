local th = require("makima.test_helpers")
local case, eq, same = th.case, th.eq, th.same

local SESSION = "s1"
local CLEARED = "Todos cleared"
local TODOS = {
  { content = "plan", status = "completed" },
  { content = "build", status = "in_progress" },
  { content = "ship", status = "pending" },
}
local UPDATED = {
  { content = "plan", status = "completed" },
  { content = "build", status = "completed" },
  { content = "ship", status = "cancelled" },
}
local TOOL_CTX = {
  session_id = function()
    return SESSION
  end,
}

local TOGGLE_NAME = "todo_toggle"
local MOVED_KEY = "Alt+T"

local panel = {}
local hint, tool, toggle
local keys = { [TOGGLE_NAME] = MOVED_KEY }
local autocmds = {}

makima.ui.buf = function()
  return {
    set_lines = function(_, lines)
      panel.lines = lines
    end,
  }
end
makima.ui.open_win = function(_, opts)
  panel.open, panel.visible = true, opts.visible
  return {
    is_open = function()
      return panel.open
    end,
    is_visible = function()
      return panel.visible
    end,
    hide = function()
      panel.visible = false
    end,
    show = function()
      panel.visible = true
    end,
    set_config = function(_, config)
      panel.height = config.height
      panel.footer = config.footer
    end,
  }
end
makima.ui.set_status_hint = function(spans)
  hint = spans
end
makima.api.register_tool = function(spec)
  tool = spec
end
makima.keymap.set = function(_, _, fn)
  toggle = fn
end
makima.keymap.chord = function(name)
  return keys[name]
end
makima.api.create_autocmd = function(events, spec)
  for _, event in ipairs(type(events) == "table" and events or { events }) do
    autocmds[event] = spec.callback
  end
end
load_plugin()
autocmds.SessionFocusChanged({ data = { session_id = SESSION } })

local function write(todos)
  return tool.handler({ todos = todos }, TOOL_CTX)
end

local function end_turn()
  autocmds.TurnEnd({ data = { session_id = SESSION, started = true } })
end

case("first_write_pops_the_panel_and_later_writes_update_it_in_place", function()
  end_turn()
  eq(write(TODOS), "")
  same(panel.lines, {
    { { "[✓] plan", "todo_completed" } },
    { { "[•] build", "todo_in_progress" } },
    { { "[ ] ship", "todo_pending" } },
  })
  eq(panel.visible, true)
  eq(panel.height, #TODOS + 2)
  eq(hint, nil)

  toggle()
  eq(panel.visible, false)
  eq(hint[1][1], " 1/3 ", "a hidden panel shows the progress in the status bar")

  write(UPDATED)
  eq(panel.visible, false, "only the first write of a turn pops the panel")
  same(panel.lines[3], { { "[x] ship", "todo_cancelled" } })
  eq(hint[1][1], " 2/3 ")
end)

case("the_hint_names_the_key_of_the_toggle_or_none", function()
  end_turn()
  write(TODOS)
  toggle()
  eq(hint[2][1], MOVED_KEY)
  keys[TOGGLE_NAME] = nil
  toggle()
  toggle()
  eq(#hint, 1, "a toggle without a key shows only the progress")
  keys[TOGGLE_NAME] = MOVED_KEY
end)

case("an_open_panel_follows_a_moved_toggle", function()
  end_turn()
  write(TODOS)
  eq(panel.footer[1][1], MOVED_KEY)
  keys[TOGGLE_NAME] = "Ctrl+G"
  write(UPDATED)
  eq(panel.footer[1][1], "Ctrl+G")
  keys[TOGGLE_NAME] = MOVED_KEY
end)

case("an_empty_list_clears_and_hides_the_panel", function()
  end_turn()
  write(TODOS)
  eq(write({}), CLEARED)
  eq(panel.visible, false)
  eq(hint, nil)
end)

case("turn_end_hides_the_panel_and_clears_the_hint", function()
  end_turn()
  write(TODOS)
  end_turn()
  eq(panel.visible, false)
  eq(hint, nil)
end)

case("a_queued_message_deleted_before_it_ran_keeps_the_panel", function()
  end_turn()
  write(TODOS)
  autocmds.TurnEnd({ data = { session_id = SESSION, num_turns = 0, started = false } })
  eq(panel.visible, true)
  write(UPDATED)
  same(panel.lines[3], { { "[x] ship", "todo_cancelled" } })
end)

case("a_turn_that_ended_before_its_first_answer_hides_the_panel", function()
  end_turn()
  write(TODOS)
  autocmds.TurnEnd({ data = { session_id = SESSION, num_turns = 0, started = true } })
  eq(panel.visible, false)
end)

case("first_write_of_a_new_turn_reshows_the_hidden_panel", function()
  end_turn()
  write(TODOS)
  toggle()
  eq(panel.visible, false)
  end_turn()
  write(UPDATED)
  eq(panel.visible, true)
  eq(hint, nil)
end)

th.report()
