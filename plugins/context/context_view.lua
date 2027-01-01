-- The rows of the `/context` window.

local M = {}

local PADDING = "  "
local COLORS = { "#5896ff", "#4ec9a5", "#e5b567", "#d081e0", "#ff7b72", "#7fc8f8" }
-- What comes after the largest parts shares one color.
local OTHER_COLOR = "#8a8f98"
local USED, FREE, MARK = "█", "░", "■"
local NO_REQUEST = "Nothing was sent yet, so what every request begins with is not in the list."

function M.tokens(count)
  if count < 1000 then
    return tostring(count)
  elseif count < 1000000 then
    return string.format(count < 10000 and "%.1fk" or "%.0fk", count / 1000)
  end
  return string.format("%.1fm", count / 1000000)
end

-- Rounded down, as the status bar does, so both say the same.
local function percent(part, whole)
  local share = part / whole * 100
  return share > 0 and share < 1 and "<1%" or string.format("%d%%", math.floor(share))
end

-- {text} in exactly {width} cells.
local function fit(text, width)
  local cut = makima.ui.truncate_text(text, width)
  if cut.tail ~= "" then
    cut = makima.ui.truncate_text(text, width - 1)
    return cut.head .. "…" .. string.rep(" ", width - 1 - makima.ui.display_width(cut.head))
  end
  return text .. string.rep(" ", width - makima.ui.display_width(text))
end

local function color(index)
  return COLORS[index] or OTHER_COLOR
end

-- The window as one bar, filled as far as the header says. The estimates of the
-- parts need not add up to the total, so each gets its share of what is filled.
-- The ends of the parts are rounded and not their lengths, so the bar is as long
-- as the sum of them.
local function bar(parts, filled, width)
  local spans, whole, sum, drawn = { { PADDING } }, 0, 0, 0
  for _, part in ipairs(parts) do
    whole = whole + part.tokens
  end
  for index, part in ipairs(parts) do
    sum = sum + part.tokens
    local stop = math.min(math.floor(sum / whole * filled * width + 0.5), width)
    if stop > drawn then
      spans[#spans + 1] = { string.rep(USED, stop - drawn), { fg = color(index) } }
      drawn = stop
    end
  end
  spans[#spans + 1] = { string.rep(FREE, width - drawn), "dim" }
  return spans
end

-- {context} is the `{ size, window }` of the agent's view, and {width} the cells
-- of a row.
function M.rows(context, parts, largest, width)
  local rows = { {} }
  local function add(...)
    rows[#rows + 1] = { { PADDING }, ... }
  end
  local sum = 0
  for _, part in ipairs(parts) do
    sum = sum + part.tokens
  end
  local was_sent = context.size > 0
  local size = was_sent and context.size or sum
  local head = "~" .. M.tokens(size)
  local filled = 1
  if context.window > 0 then
    head = head .. " of " .. M.tokens(context.window) .. " tokens, " .. percent(size, context.window)
    filled = math.min(size / context.window, 1)
  else
    head = head .. " tokens"
  end
  add({ head, "bold" })
  rows[#rows + 1] = {}
  rows[#rows + 1] = bar(parts, filled, math.max(width - 2 * #PADDING, 1))
  rows[#rows + 1] = {}

  local label_width = 0
  for _, part in ipairs(parts) do
    label_width = math.max(label_width, makima.ui.display_width(part.label))
  end
  label_width = math.max(math.min(label_width, width - 24), 8)
  for index, part in ipairs(parts) do
    add(
      { MARK .. " ", { fg = color(index) } },
      { fit(part.label, label_width) },
      { string.format("  %7s", "~" .. M.tokens(part.tokens)) },
      { string.format("  %4s", percent(part.tokens, math.max(sum, 1))), "dim" }
    )
  end
  if not was_sent then
    rows[#rows + 1] = {}
    add({ NO_REQUEST, "dim" })
  end

  if #largest > 0 then
    rows[#rows + 1] = {}
    add({ "Largest tool results", "bold" })
    for _, result in ipairs(largest) do
      add(
        { string.format("%7s  ", "~" .. M.tokens(result.tokens)) },
        { result.tool .. " " },
        { fit(result.summary, math.max(width - #result.tool - 15, 1)), "dim" }
      )
    end
  end
  return rows
end

return M
