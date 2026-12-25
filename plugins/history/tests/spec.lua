local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local NOW = os.time()
local function in_session(id)
  return {
    session_id = function()
      return id
    end,
  }
end
local CTX = in_session("one")
local STORE_ERR = "the store is away"
local ENTER = { type = "key", key = "enter" }
local ESC = { type = "key", key = "esc" }
local CTRL_D = { type = "key", key = "ctrl+d" }
local CTRL_R = { type = "key", key = "ctrl+r" }

local command
local keymaps = {}
local actions = {}

makima.time.now = function()
  return { secs = NOW, nanosecs = 0 }
end
makima.api.register_command = function(spec)
  command = spec
end
makima.keymap.set = function(_, lhs, rhs)
  keymaps[lhs] = rhs
end
makima.ui.action = function(name)
  actions[#actions + 1] = name
end
load_plugin()

local function prompt(id, text, age)
  return { id = id, text = text, time = age and makima.time.at(NOW - age) or nil }
end

-- Opens the list on {prompts} and feeds it {events}. `open` runs the command
-- unless given.
local function browse(prompts, events, stubs)
  stubs = stubs or {}
  local seen = { removed = {}, notices = {}, windows = 0 }
  local function press_again(moment)
    if stubs.press_again == moment then
      stubs.press_again = nil
      keymaps["<C-r>"](nil, stubs.press_again_in or CTX)
    end
  end
  local waiting
  local function moment_passes()
    if waiting then
      waiting()
    end
  end
  makima.defer_fn = function(callback)
    waiting = callback
    return {
      stop = function()
        waiting = nil
      end,
    }
  end
  makima.input_history.list = function()
    press_again("list")
    if stubs.slow then
      moment_passes()
    end
    return prompts, stubs.list_err
  end
  makima.input_history.recall = function(ctx, id)
    seen.recalled_in, seen.recalled = ctx, id
    return not stubs.recall_err or nil, stubs.recall_err
  end
  makima.input_history.remove = function(id)
    seen.removed[#seen.removed + 1] = id
    return not stubs.remove_err or nil, stubs.remove_err
  end
  makima.ui.buf = function()
    return {
      set_lines = function(_, lines)
        seen.rows = {}
        for i, line in ipairs(lines) do
          local text = ""
          for _, span in ipairs(line) do
            text = text .. span[1]
          end
          seen.rows[i] = text:match("^%s*(.-)%s*$"):gsub("%s%s+", " | ")
        end
      end,
    }
  end
  local step = 0
  makima.ui.open_win = function()
    if stubs.open_err then
      error(stubs.open_err)
    end
    seen.windows = seen.windows + 1
    press_again("open_win")
    return {
      width = 60,
      height = 20,
      set_config = function() end,
      set_cursor = function() end,
      close = function() end,
      recv = function()
        step = step + 1
        return events[step] or { type = "close" }
      end,
    }
  end
  makima.set_notify_handler(function(msg)
    seen.notices[#seen.notices + 1] = msg
  end);
  (stubs.open or command.handler)(nil, CTX)
  moment_passes()
  makima.set_notify_handler(nil)
  return seen
end

case("rows_show_the_first_line_the_further_lines_and_the_age", function()
  local seen = browse({
    prompt(4, "newest", 5),
    prompt(3, "two\nlines", 90),
    prompt(2, "tab\there\n\nthree lines"),
    prompt(1, "oldest"),
  }, {})
  eq(
    table.concat(seen.rows, "\n"),
    table.concat({
      "newest | " .. makima.time.ago(makima.time.at(NOW - 5), makima.time.at(NOW)),
      "two | +1 line " .. makima.time.ago(makima.time.at(NOW - 90), makima.time.at(NOW)),
      "tab here | +2 lines",
      "oldest",
      "❯",
    }, "\n")
  )
end)

case("enter_recalls_the_prompt_for_the_agent_in_front", function()
  local seen = browse({ prompt(9, "b"), prompt(5, "a") }, { CTRL_R, ENTER })
  eq(seen.recalled, 5, "Ctrl+R in the list goes to the next older prompt")
  eq(seen.recalled_in, CTX)
end)

case("the_filter_searches_the_whole_prompt_newest_first", function()
  local seen = browse({
    prompt(4, "fix login\nin auth.rs"),
    prompt(3, "unrelated"),
    prompt(2, "read AUTH.RS"),
  }, { { type = "paste", text = "auth.rs" }, CTRL_R, ENTER })
  eq(table.concat(seen.rows, "\n"), "fix login | +1 line\nread AUTH.RS\n❯ auth.rs")
  eq(seen.recalled, 2)
end)

case("esc_recalls_nothing", function()
  eq(browse({ prompt(1, "a") }, { ESC }).recalled, nil)
end)

case("ctrl_d_twice_deletes_a_prompt_and_the_list_stays", function()
  local seen = browse({ prompt(3, "c"), prompt(2, "b"), prompt(1, "a") }, { CTRL_R, CTRL_D, CTRL_D, ENTER })
  eq(table.concat(seen.removed, ","), "2")
  eq(table.concat(seen.rows, "\n"), "c\na\n❯")
  eq(seen.recalled, 1)
end)

case("a_failed_delete_keeps_the_row_and_says_why", function()
  local seen = browse({ prompt(2, "b"), prompt(1, "a") }, { CTRL_D, CTRL_D }, { remove_err = STORE_ERR })
  eq(table.concat(seen.rows, "\n"), "b\na\n❯")
  eq(seen.notices[#seen.notices], STORE_ERR)
end)

case("the_command_itself_is_not_listed", function()
  local seen = browse({ prompt(3, "/history"), prompt(2, "/model x"), prompt(1, "about /history") }, {})
  eq(table.concat(seen.rows, "\n"), "/model x\nabout /history\n❯")
end)

case("an_empty_history_opens_no_window", function()
  for _, prompts in ipairs({ {}, { prompt(1, "/history") } }) do
    local seen = browse(prompts, {})
    eq(seen.windows, 0)
    eq(table.concat(seen.notices, "\n"), "No prompts yet")
  end
end)

case("a_slow_list_is_announced", function()
  local slow = browse({ prompt(1, "a") }, {}, { slow = true })
  eq(table.concat(slow.notices, "\n"), "Loading prompts…")
  eq(slow.windows, 1, "the list still opens")
  eq(#browse({ prompt(1, "a") }, {}).notices, 0, "a quick list needs no notice")
  local failed = browse(nil, {}, { slow = true, list_err = STORE_ERR })
  eq(table.concat(failed.notices, "\n"), "Loading prompts…\n" .. STORE_ERR)
end)

case("a_press_before_the_window_is_up_opens_no_second_one", function()
  for _, moment in ipairs({ "list", "open_win" }) do
    eq(browse({ prompt(1, "a") }, {}, { press_again = moment }).windows, 1, moment)
  end
end)

case("a_list_that_waits_in_another_session_blocks_none", function()
  local stubs = { press_again = "open_win", press_again_in = in_session("two") }
  eq(browse({ prompt(1, "a") }, {}, stubs).windows, 2)
end)

case("an_error_does_not_block_the_next_press", function()
  local ok = pcall(browse, { prompt(1, "a") }, {}, { open_err = "no window" })
  eq(ok, false)
  eq(browse({ prompt(1, "a") }, { ENTER }).recalled, 1)
end)

case("errors_are_shown", function()
  eq(browse(nil, {}, { list_err = STORE_ERR }).notices[1], STORE_ERR)
  eq(browse({ prompt(1, "a") }, { ENTER }, { recall_err = STORE_ERR }).notices[1], STORE_ERR)
end)

case("keys_open_the_list_and_step_through_prompts", function()
  eq(browse({ prompt(1, "a") }, { ENTER }, { open = keymaps["<C-r>"] }).recalled, 1)
  keymaps["<M-p>"]()
  keymaps["<M-n>"]()
  eq(table.concat(actions, ","), "history_prev,history_next")
end)

th.report()
