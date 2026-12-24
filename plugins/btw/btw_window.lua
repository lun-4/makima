-- The window that shows a /btw answer. It follows the end of the answer until
-- the user scrolls up with a key or the mouse, and again once they are back at
-- the end.

local text_lines = require("makima.lines")
local tool_text = require("makima.tool_text")

local TITLE = " /btw "
local WIDTH = "65%"
local MAX_HEIGHT_RATIO = 0.8
local BORDER_ROWS = 2
-- A question of one row, an empty row and the spinner.
local FIRST_ROWS = 3
local PADDING = "  "
local CLOSE_KEYS = { esc = true, enter = true, space = true }

local AnswerWindow = {}
AnswerWindow.__index = AnswerWindow

-- {text} in rows of at most {width} cells, cut between words where it can be.
local function wrap(text, width)
  local rows = {}
  for _, line in ipairs(text_lines.split(text)) do
    local cut = makima.ui.truncate_text(line, width)
    while cut.head ~= "" and cut.tail ~= "" do
      local row = cut.tail:match("^%s") and cut.head or cut.head:match("^.*%s") or cut.head
      rows[#rows + 1] = row
      line = text_lines.trim(line:sub(#row + 1))
      cut = makima.ui.truncate_text(line, width)
    end
    rows[#rows + 1] = line
  end
  return rows
end

function AnswerWindow.open(question)
  local buf = makima.ui.buf()
  local win = makima.ui.open_win(buf, {
    title = TITLE,
    width = WIDTH,
    height = FIRST_ROWS + BORDER_ROWS,
    footer = { { "Esc", "close" } },
    close_on_click_outside = true,
  })
  local self = setmetatable({
    question = question,
    answer = "",
    buf = buf,
    win = win,
    width = win.width,
    height = win.height,
  }, AnswerWindow)
  self:draw()
  return self
end

function AnswerWindow:close()
  self.win:close()
end

function AnswerWindow:draw()
  local width = math.max(self.width - 2 * #PADDING, 1)
  local rows = {}
  local function add(spans)
    table.insert(spans, 1, { PADDING })
    rows[#rows + 1] = spans
  end
  for _, row in ipairs(wrap("Q: " .. self.question, width)) do
    add({ { row, "dim" } })
  end
  add({})
  if self.answer == "" then
    add({ { "", "spinner" } })
  else
    for _, spans in ipairs(tool_text.markdown_or_plain(self.answer, width)) do
      add(spans)
    end
  end
  local max_height = math.floor(makima.ui.terminal_size().rows * MAX_HEIGHT_RATIO)
  self.win:set_config({ height = math.min(#rows + BORDER_ROWS, max_height) })
  self.buf:set_lines(rows)
  self.end_top = math.max(#rows - self.height + 1, 1)
  self:scroll_to(self.top or self.end_top)
end

-- Shows {answer} in place of what the window holds; "" is still to come.
function AnswerWindow:show(answer)
  if answer ~= self.answer then
    self.answer = answer
    self:draw()
  end
end

-- Keeps row {top} first from now on, or the end if that is where it is.
function AnswerWindow:stay_at(top)
  self.top = top < self.end_top and top or nil
end

-- Puts row {top} first. The host scrolls just far enough to show the cursor,
-- so the cursor visits both ends of the view.
function AnswerWindow:scroll_to(top)
  top = math.max(math.min(top, self.end_top), 1)
  self:stay_at(top)
  self.win:set_cursor(top)
  self.win:set_cursor(top + self.height - 1)
end

-- {key} without its modifiers.
local function bare(key)
  return key:match("[^+]+$") or key
end

function AnswerWindow:handle_key(key)
  local half = math.max(math.floor(self.height / 2), 1)
  local steps = {
    up = -1,
    down = 1,
    ["ctrl+y"] = -1,
    ["ctrl+e"] = 1,
    ["ctrl+u"] = -half,
    ["ctrl+d"] = half,
    ["ctrl+g"] = -self.end_top,
    ["ctrl+alt+g"] = self.end_top,
  }
  local step = steps[key] or steps[bare(key)]
  if step then
    self:scroll_to((self.top or self.end_top) + step)
  end
end

-- Handles what the user does next, for {timeout_ms} at most when given.
-- False once the window is closed.
function AnswerWindow:poll(timeout_ms)
  local event = self.win:recv(timeout_ms)
  if not event or event.type == "close" then
    return false
  end
  if event.type == "resize" then
    self.width, self.height = event.width, event.height
    self:draw()
  elseif event.type == "scroll" then
    self:stay_at(event.top)
  elseif event.type == "key" then
    if CLOSE_KEYS[bare(event.key)] then
      self:close()
      return false
    end
    self:handle_key(event.key)
  end
  return true
end

return AnswerWindow
