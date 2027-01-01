-- A grid of terminal cells to draw lines, boxes and text on.
--
-- A line cell keeps the directions it leaves in, not a character. Lines that
-- meet or cross therefore join by themselves: right and down make a corner, and
-- one more line through it makes a tee.

local M = {}

local UP, DOWN, LEFT, RIGHT = 1, 2, 4, 8
local LINES = {
  [UP] = "│",
  [DOWN] = "│",
  [UP + DOWN] = "│",
  [LEFT] = "─",
  [RIGHT] = "─",
  [LEFT + RIGHT] = "─",
  [DOWN + RIGHT] = "┌",
  [DOWN + LEFT] = "┐",
  [UP + RIGHT] = "└",
  [UP + LEFT] = "┘",
  [UP + DOWN + RIGHT] = "├",
  [UP + DOWN + LEFT] = "┤",
  [DOWN + LEFT + RIGHT] = "┬",
  [UP + LEFT + RIGHT] = "┴",
  [UP + DOWN + LEFT + RIGHT] = "┼",
}
-- Where dotted lines run straight.
local DOTTED = { ["│"] = "┊", ["─"] = "┈" }
local LINE_STYLE = "dim"
-- What the second cell of a wide character holds.
local COVERED = ""
-- Past these a chart is of no use in a terminal, and the tables of its cells
-- would fill the memory of the plugins.
local MAX_WIDTH = 1000
local MAX_HEIGHT = 2000
local MAX_CELLS = 400000

local Canvas = {}
Canvas.__index = Canvas

function M.new()
  return setmetatable({ rows = {}, height = 0 }, Canvas)
end

-- Whether a canvas of {width} by {height} cells may be drawn.
function M.fits(width, height)
  return width <= MAX_WIDTH and height <= MAX_HEIGHT and width * height <= MAX_CELLS
end

function Canvas:cell(x, y)
  for row = self.height + 1, y do
    self.rows[row] = { width = 0 }
  end
  self.height = math.max(self.height, y)
  local row = self.rows[y]
  row.width = math.max(row.width, x)
  local cell = row[x]
  if not cell then
    cell = { lines = 0 }
    row[x] = cell
  end
  return cell
end

-- A straight line from one cell to another, both included.
function Canvas:line(x1, y1, x2, y2, dotted)
  local back, ahead = LEFT, RIGHT
  if x1 == x2 then
    back, ahead = UP, DOWN
  end
  if x2 < x1 or y2 < y1 then
    x1, y1, x2, y2 = x2, y2, x1, y1
  end
  for x = x1, x2 do
    for y = y1, y2 do
      local cell = self:cell(x, y)
      local directions = 0
      if x > x1 or y > y1 then
        directions = back
      end
      if x < x2 or y < y2 then
        directions = directions + ahead
      end
      cell.lines = bit32.bor(cell.lines, directions)
      cell.dotted = dotted and cell.dotted ~= false
    end
  end
end

-- Puts {text} over what is there. Returns the cell after it.
function Canvas:text(x, y, text, style)
  for _, code in utf8.codes(text) do
    local char = utf8.char(code)
    local width = makima.ui.display_width(char)
    if width == 0 then
      -- It belongs to the character before it.
      local before = self:cell(math.max(x - 1, 1), y)
      before.char = (before.char or "") .. char
    else
      local cell = self:cell(x, y)
      cell.char, cell.style = char, style
      if width == 2 then
        self:cell(x + 1, y).char = COVERED
      end
      x = x + width
    end
  end
  return x
end

-- Clears a rectangle, so that no line shows through it.
function Canvas:clear(x, y, width, height)
  for row = y, y + height - 1 do
    for column = x, x + width - 1 do
      local cell = self:cell(column, row)
      cell.char, cell.style, cell.lines = " ", nil, 0
    end
  end
end

local function glyph(cell)
  if not cell then
    return " "
  elseif cell.char then
    return cell.char, cell.style
  end
  local char = LINES[cell.lines] or " "
  return cell.dotted and DOTTED[char] or char, LINE_STYLE
end

-- The rows as spans for a buffer, from the cell after {offset} on.
function Canvas:spans(offset)
  local rows = {}
  for y = 1, self.height do
    local spans, text, style = {}, {}, nil
    local function flush()
      if #text > 0 then
        spans[#spans + 1] = { table.concat(text), style }
        text = {}
      end
    end
    for x = (offset or 0) + 1, self.rows[y].width do
      local char, char_style = glyph(self.rows[y][x])
      if char == COVERED and x == (offset or 0) + 1 then
        char = " "
      end
      if char_style ~= style then
        flush()
        style = char_style
      end
      text[#text + 1] = char
    end
    flush()
    rows[y] = spans
  end
  return rows
end

function Canvas:width()
  local width = 0
  for _, row in ipairs(self.rows) do
    width = math.max(width, row.width)
  end
  return width
end

return M
