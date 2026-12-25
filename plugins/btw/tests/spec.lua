local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local WIDTH = 20
local HEIGHT = 5
local QUESTION = "why?"
local FAILURE = "the provider is down"
local NOW_SECS = 1000
local RETRY = { message = "Connection error", attempt = 2, deadline_ms = 1004900 }

-- Runs {fn} on a terminal whose windows play {events} in order. The screen it
-- gets holds the rows of the window and, as the host does, scrolls just far
-- enough to keep the cursor in view and puts a space after a spinner.
local function on_screen(events, fn)
  local originals = {
    buf = makima.ui.buf,
    open_win = makima.ui.open_win,
    session_views = makima.ui.session_views,
  }
  local time_now = makima.time.now
  local screen = { rows = {}, offset = 0, now_secs = NOW_SECS }
  makima.time.now = function()
    return { secs = screen.now_secs, nanosecs = 0 }
  end
  function screen.shown()
    local texts = {}
    for row = screen.offset + 1, math.min(screen.offset + HEIGHT, #screen.rows) do
      local text = ""
      for _, span in ipairs(screen.rows[row]) do
        text = text .. (span[2] == "spinner" and "* " or span[1])
      end
      texts[#texts + 1] = text:match("^(.-)%s*$")
    end
    return table.concat(texts, "\n")
  end
  makima.ui.session_views = function()
    return {}
  end
  makima.ui.buf = function()
    return {
      set_lines = function(_, rows)
        screen.rows = rows
      end,
    }
  end
  makima.ui.open_win = function(_, opts)
    screen.opened = opts
    return {
      width = WIDTH,
      height = HEIGHT,
      set_cursor = function(_, row)
        screen.offset = math.max(math.min(screen.offset, row - 1), row - HEIGHT)
      end,
      recv = function()
        local event = table.remove(events, 1) or { type = "timeout" }
        if event.type == "scroll" then
          screen.offset = event.top - 1
        end
        return event
      end,
      close = function()
        screen.closed = true
      end,
    }
  end
  local ok, err = pcall(fn, screen)
  for name, original in pairs(originals) do
    makima.ui[name] = original
  end
  makima.time.now = time_now
  assert(ok, tostring(err))
end

local function key(name)
  return { type = "key", key = name }
end

local function numbered(count)
  local items = {}
  for i = 1, count do
    items[i] = "- item " .. i
  end
  return table.concat(items, "\n")
end

local AnswerWindow = require("btw_window")

case("the_window_shows_the_question_over_a_spinner_then_the_answer", function()
  on_screen({}, function(screen)
    local window = AnswerWindow.open(QUESTION)
    eq(screen.shown(), "  Q: why?\n\n  *")
    eq(screen.opened.kind, "dialog", "the host sizes it")
    eq(screen.opened.content_rows, #screen.rows, "no other height shows first")
    window:show("because")
    eq(screen.shown(), "  Q: why?\n\n  because")
  end)
end)

case("a_retry_shows_in_the_words_of_the_bar_until_the_answer_starts", function()
  on_screen({}, function(screen)
    local window = AnswerWindow.open(QUESTION)
    local function shows(row, msg)
      eq(screen.shown(), "  Q: why?\n\n  " .. row, msg)
    end
    window:show("", RETRY)
    shows("* Connection error · retrying in 4s (#2)")
    screen.now_secs = NOW_SECS + 1
    window:show("", RETRY)
    shows("* Connection error · retrying in 3s (#2)", "counts down")
    screen.now_secs = NOW_SECS + 60
    window:show("", RETRY)
    shows("* Connection error · retrying in 0s (#2)", "while the next request runs")
    window:show("", nil)
    shows("*", "the model thinks")
    window:show("", RETRY)
    window:show("because", nil)
    shows("because")
  end)
end)

case("a_long_question_wraps_between_words", function()
  on_screen({}, function(screen)
    AnswerWindow.open("one two threes")
    eq(screen.shown(), "  Q: one two\n  threes\n\n  *")
    AnswerWindow.open("one two three abcdefghijklmnopqr")
    eq(screen.shown(), "  Q: one two three\n  abcdefghijklmnop\n  qr\n\n  *")
  end)
end)

case("the_view_follows_the_end_until_the_user_scrolls_up", function()
  on_screen({ key("up"), key("ctrl+alt+g"), key("ctrl+g") }, function(screen)
    local window = AnswerWindow.open(QUESTION)
    local function ends_with(item, msg)
      eq(screen.shown():match("item (%d+)$"), tostring(item), msg)
    end
    window:show(numbered(10))
    ends_with(10, "follows")
    window:poll()
    ends_with(9, "one row up")
    window:show(numbered(20))
    ends_with(9, "stays where the user scrolled")
    window:poll()
    ends_with(20, "back at the end")
    window:show(numbered(21))
    ends_with(21, "follows again")
    window:poll()
    eq(screen.offset, 0, "at the top")
  end)
end)

case("arrow_keys_scroll_with_any_modifier", function()
  on_screen({ key("shift+up"), key("alt+up"), key("shift+down") }, function(screen)
    local window = AnswerWindow.open(QUESTION)
    window:show(numbered(10))
    local offsets = { screen.offset }
    for _ = 1, 3 do
      window:poll()
      offsets[#offsets + 1] = screen.offset - offsets[1]
    end
    eq(table.concat(offsets, " ", 2), "-1 -2 -1")
  end)
end)

case("the_view_stays_where_the_mouse_left_it", function()
  local events = {
    { type = "scroll", top = 4 },
    key("down"),
    { type = "scroll", top = 18 },
  }
  on_screen(events, function(screen)
    local window = AnswerWindow.open(QUESTION)
    window:show(numbered(10))
    window:poll()
    window:show(numbered(20))
    eq(screen.offset, 3, "stays")
    window:poll()
    eq(screen.offset, 4, "a key goes on from there")
    window:poll()
    window:show(numbered(30))
    eq(screen.shown():match("item (%d+)$"), "30", "follows once it is at the end")
  end)
end)

case("a_resize_wraps_the_answer_again", function()
  on_screen({ { type = "resize", width = 12, height = HEIGHT } }, function(screen)
    local window = AnswerWindow.open(QUESTION)
    window:show("one two three")
    eq(screen.shown(), "  Q: why?\n\n  one two three")
    eq(window:poll(), true)
    eq(screen.shown(), "  Q: why?\n\n  one two\n  three")
  end)
end)

case("only_the_close_keys_close_the_window", function()
  local keys = { esc = false, enter = false, space = false, x = true, down = true, ["+"] = true, ["ctrl+u"] = true }
  keys["shift+enter"], keys["alt+esc"] = false, false
  for name, open in pairs(keys) do
    on_screen({ key(name) }, function(screen)
      eq(AnswerWindow.open(QUESTION):poll(), open, name)
      eq(screen.closed, not open or nil, name)
    end)
  end
end)

local register = makima.api.register_command
local command
makima.api.register_command = function(spec)
  command = spec
end
load_plugin()
makima.api.register_command = register

case("the_window_opens_before_the_fork_and_shows_why_there_is_none", function()
  on_screen({ key("esc") }, function(screen)
    local shown_at_fork
    local agent = {
      fork = function()
        shown_at_fork = screen.shown()
        return nil, FAILURE
      end,
    }
    local ctx = {
      agent = function()
        return agent
      end,
    }
    eq(command.handler({ args = QUESTION, images = {} }, ctx), nil)
    eq(shown_at_fork, "  Q: why?\n\n  *")
    eq(screen.shown(), "  Q: why?\n\n  the provider is\n  down")
    eq(screen.closed, true)
  end)
end)

case("a_failed_question_shows_its_error", function()
  local turn = {
    text = function()
      return "half an ans"
    end,
    retry = function() end,
    result = function()
      return { error = { kind = "provider" }, user_message = FAILURE }
    end,
  }
  local forks_closed = 0
  local fork = {
    set_pre_tool_call_hook = function()
      return true
    end,
    send = function()
      return turn
    end,
    close = function()
      forks_closed = forks_closed + 1
    end,
  }
  local agent = {
    fork = function()
      return fork
    end,
  }
  local ctx = {
    agent = function()
      return agent
    end,
  }
  on_screen({ key("x"), key("esc") }, function(screen)
    eq(command.handler({ args = QUESTION, images = {} }, ctx), nil)
    eq(screen.shown(), "  Q: why?\n\n  the provider is\n  down")
    eq(screen.closed, true)
    eq(forks_closed, 1)
  end)
end)

th.report()
