-- Draws a Mermaid sequence diagram: one column for each participant, and one
-- arrow below the other.

local canvas = require("diagram_canvas")
local flowchart_parser = require("flowchart_parser")
local text_lines = require("makima.lines")

local M = {}

local plain, unreadable = flowchart_parser.plain, flowchart_parser.unreadable

local MIN_GAP = 4
local MAX_STEPS = 300
local MAX_ACTORS = 30
local TOO_LARGE = "it is too large to draw"
local LABEL_STYLE = "foreground"
local TEXT_STYLE = "italic"
local FRAME_STYLE = "dim"
-- How far an arrow from a participant to itself goes out.
local SELF_WIDTH = 4
local FRAME_TEXT_AT = 3
local SEMICOLON, HASH, AT = string.byte(";"), string.byte("#"), string.byte("@")
local CONFIG_OPENING = "@{"

local IGNORED = {
  autonumber = true,
  activate = true,
  deactivate = true,
  title = true,
  links = true,
  link = true,
  accTitle = true,
  accDescr = true,
}
local FRAMES = {
  loop = true,
  alt = true,
  ["else"] = true,
  opt = true,
  par = true,
  ["and"] = true,
  critical = true,
  option = true,
  ["break"] = true,
  rect = true,
}
-- Longer ones first. A dash more than needed is a dotted line.
local ARROWS = {
  { "<<-->>", dotted = true, tail = true },
  { "<<->>", tail = true },
  { "-->>", dotted = true },
  { "->>" },
  { "-->", dotted = true, open = true },
  { "->", open = true },
  { "--x", dotted = true, lost = true },
  { "-x", lost = true },
  { "--)", dotted = true },
  { "-)" },
}

local function find_arrow(line)
  local best, at
  for _, arrow in ipairs(ARROWS) do
    local start = line:find(arrow[1], 1, true)
    if start and (not at or start < at) then
      best, at = arrow, start
    end
  end
  return best, at
end

-- The statements of {line}. As in Mermaid, a `;` ends one even in a text, but
-- not as the end of an entity such as `#59;`, nor in the `@{ … }` of a participant.
local function statements(line)
  local found, start, at = {}, 1, 1
  while at <= #line do
    local byte = string.byte(line, at)
    if byte == HASH then
      at = line:match("^#%w+;()", at) or at + 1
    elseif byte == AT and line:sub(at, at + 1) == CONFIG_OPENING then
      at = (line:find("}", at, true) or #line) + 1
    else
      if byte == SEMICOLON then
        found[#found + 1] = line:sub(start, at - 1)
        start = at + 1
      end
      at = at + 1
    end
  end
  found[#found + 1] = line:sub(start)
  return found
end

-- `DB@{ "type": "database" } as Label` without its data, and the `alias` that the
-- data can give in place of the label. Nil when the data has no end.
local function without_data(rest)
  local opening = rest:find(CONFIG_OPENING, 1, true)
  if not opening then
    return rest
  end
  local closing = rest:find("}", opening, true)
  if not closing then
    return
  end
  local data = rest:sub(opening + #CONFIG_OPENING, closing - 1)
  local alias = data:match('alias["\']?%s*:%s*"([^"]*)"') or data:match("alias%s*:%s*([^,;\n]+)")
  return rest:sub(1, opening - 1) .. rest:sub(closing + 1), alias
end

-- `A as Label` as the id and the label, word by word: a pattern with spaces
-- around `as` tries each way to share a run of spaces between them.
local function read_alias(rest)
  local id_stop, label_start
  for start, word, stop in rest:gmatch("()(%S+)()") do
    if id_stop and not label_start then
      label_start = start
    elseif word == "as" and start > 1 and not id_stop then
      id_stop = start
    end
  end
  if label_start then
    return rest:sub(1, id_stop - 1), rest:sub(label_start)
  end
  return rest
end

-- `over A,B: text` and `right of A: text` as the side, the ids and the text.
local function read_note(rest)
  local colon = rest:find(":", 1, true)
  local side, after = rest:match("^%s+(%a+)()")
  if not colon or not side or after > colon then
    return
  end
  if side ~= "over" then
    after = rest:match("^%s+of()", after) or after
  end
  local ids = text_lines.trim(rest:sub(after, colon - 1))
  if ids ~= "" then
    return side, ids, rest:sub(colon + 1)
  end
end

-- Returns the participants and the steps in order, or nil and an error.
local function parse(lines)
  local actors, by_id, steps = {}, {}, {}
  local function actor(id)
    id = text_lines.trim(id):gsub("^[%+%-]", "")
    if not by_id[id] then
      by_id[id] = { label = id, index = #actors + 1 }
      actors[#actors + 1] = by_id[id]
    end
    return by_id[id]
  end
  local found = {}
  for _, line in ipairs(lines) do
    for _, statement in ipairs(statements(line)) do
      statement = text_lines.trim(statement)
      if statement ~= "" then
        found[#found + 1] = statement
      end
    end
  end
  for _, line in ipairs(found) do
    local keyword = line:match("^%a+") or ""
    local rest = line:sub(#keyword + 1)
    local arrow, at = find_arrow(line)
    if (keyword == "participant" or keyword == "actor") and rest:match("^%s") then
      local declared, alias = without_data(rest)
      if not declared then
        return nil, unreadable(line)
      end
      local id, label = read_alias(text_lines.trim(declared))
      local named = actor(id)
      named.label = plain(label or alias or named.label)
    elseif (keyword == "Note" or keyword == "note") and rest:match("^%s") then
      local side, ids, text = read_note(rest)
      if not ids then
        return nil, unreadable(line)
      end
      local first, last = ids:match("^(.-),(.*)$")
      local from = actor(first or ids)
      steps[#steps + 1] = {
        note = plain(text),
        side = side,
        from = from,
        to = last and actor(last) or from,
      }
    elseif FRAMES[keyword] and (rest == "" or rest:match("^%s")) then
      steps[#steps + 1] = { frame = keyword == "rect" and "" or keyword .. rest }
    elseif line == "end" then
      steps[#steps + 1] = { frame = "end" }
    elseif arrow and not (IGNORED[keyword] and rest:match("^%s")) then
      local from, target = line:sub(1, at - 1), line:sub(at + #arrow[1])
      local to, text = target:match("^(.-):(.*)$")
      steps[#steps + 1] = { arrow = arrow, from = actor(from), to = actor(to or target), text = plain(text or "") }
    elseif not IGNORED[keyword] then
      return nil, unreadable(line)
    end
    if #steps > MAX_STEPS or #actors > MAX_ACTORS then
      return nil, TOO_LARGE
    end
  end
  if #actors == 0 then
    return nil, "it has no participants"
  end
  return actors, steps
end

local function size_of(text)
  local rows, width = text_lines.split(text), 0
  for _, row in ipairs(rows) do
    width = math.max(width, makima.ui.display_width(row))
  end
  return rows, width
end

-- Gives each actor its column, with room for every text between two of them.
local function place(actors, steps)
  local wishes = {}
  local function wish(first, last, width)
    wishes[#wishes + 1] = { first = first, last = last, width = width }
  end
  for index, actor in ipairs(actors) do
    actor.rows, actor.width = size_of(actor.label)
    actor.width = actor.width + 4
    local before = actors[index - 1]
    if before then
      wish(index - 1, index, (before.width + 1) // 2 + actor.width // 2 + MIN_GAP)
    end
  end
  for _, step in ipairs(steps) do
    local from, to = step.from, step.to
    if step.arrow then
      local _, width = size_of(step.text)
      if from == to then
        if actors[from.index + 1] then
          wish(from.index, from.index + 1, width + SELF_WIDTH + 3)
        end
      else
        wish(math.min(from.index, to.index), math.max(from.index, to.index), width + 4)
      end
    end
  end
  table.sort(wishes, function(a, b)
    return a.last < b.last
  end)
  local at = {}
  for index in ipairs(actors) do
    at[index] = 0
  end
  for index = 2, #actors do
    at[index] = at[index - 1] + 1
    for _, w in ipairs(wishes) do
      if w.last == index then
        at[index] = math.max(at[index], at[w.first] + w.width)
      end
    end
  end
  -- A note can stick out to the left of the first actor.
  local left = 1 - (actors[1].width - 1) // 2 - 1
  for _, step in ipairs(steps) do
    if step.note then
      local _, width = size_of(step.note)
      step.width = width + 4
      local from, to = at[step.from.index], at[step.to.index]
      if from > to then
        from, to = to, from
      end
      if step.side == "right" then
        step.x = from + 2
      elseif step.side == "left" then
        step.x = from - step.width - 1
      else
        step.width = math.max(step.width, to - from + 5)
        step.x = (from + to) // 2 - (step.width - 1) // 2
      end
      left = math.min(left, step.x)
    end
  end
  for index, actor in ipairs(actors) do
    actor.x = at[index] - left + 1
  end
  for _, step in ipairs(steps) do
    if step.x then
      step.x = step.x - left + 1
    end
  end
end

local function draw_box(out, x, y, width, rows, style)
  out:clear(x, y, width, #rows + 2)
  out:line(x, y, x + width - 1, y)
  out:line(x, y + #rows + 1, x + width - 1, y + #rows + 1)
  out:line(x, y, x, y + #rows + 1)
  out:line(x + width - 1, y, x + width - 1, y + #rows + 1)
  for column = x, x + width - 1 do
    for _, row in ipairs({ y, y + #rows + 1 }) do
      out:cell(column, row).char = nil
    end
  end
  for index, row in ipairs(rows) do
    out:cell(x, y + index).char = nil
    out:cell(x + width - 1, y + index).char = nil
    out:text(x + (width - makima.ui.display_width(row)) // 2, y + index, row, style)
  end
end

function M.draw(_, lines)
  local actors, steps = parse(lines)
  if not actors then
    return nil, steps
  end
  place(actors, steps)
  local out = canvas.new()

  local head = 1
  for _, actor in ipairs(actors) do
    head = math.max(head, #actor.rows)
  end
  -- The rows that each step takes, before anything is drawn, for the life lines.
  local y = head + 3
  local right = 0
  for _, step in ipairs(steps) do
    step.y = y
    if step.arrow then
      local width
      step.rows, width = size_of(step.text)
      local text_rows = step.text == "" and 0 or #step.rows
      if step.from == step.to then
        y = y + math.max(text_rows, 1) + 2
        right = math.max(right, step.from.x + SELF_WIDTH + 1 + width)
      else
        y = y + text_rows + 1
      end
    elseif step.note then
      step.rows = size_of(step.note)
      y = y + #step.rows + 2
      right = math.max(right, step.x + step.width - 1)
    else
      y = y + 1
      right = math.max(right, FRAME_TEXT_AT + makima.ui.display_width(step.frame) + 1)
    end
  end
  for _, actor in ipairs(actors) do
    right = math.max(right, actor.x + actor.width // 2)
  end
  if not canvas.fits(right, y) then
    return nil, TOO_LARGE
  end
  for _, actor in ipairs(actors) do
    out:line(actor.x, head + 2, actor.x, y, true)
  end

  for _, step in ipairs(steps) do
    local at = step.y
    if step.note then
      draw_box(out, step.x, at, step.width, step.rows, TEXT_STYLE)
    elseif step.frame then
      out:clear(1, at, right, 1)
      for x = 1, right do
        out:text(x, at, "╌", FRAME_STYLE)
      end
      if step.frame ~= "" then
        out:text(FRAME_TEXT_AT, at, " " .. step.frame .. " ", FRAME_STYLE)
      end
    elseif step.from == step.to then
      local x = step.from.x
      local bottom = at + math.max(#step.rows, 1) + 1
      out:line(x, at, x + SELF_WIDTH, at, step.arrow.dotted)
      out:line(x + SELF_WIDTH, at, x + SELF_WIDTH, bottom, step.arrow.dotted)
      out:line(x + 1, bottom, x + SELF_WIDTH, bottom, step.arrow.dotted)
      out:text(x + 1, bottom, "◀", FRAME_STYLE)
      for index, row in ipairs(step.rows) do
        out:text(x + SELF_WIDTH + 2, at + index, row, TEXT_STYLE)
      end
    else
      local from, to = step.from.x, step.to.x
      local ahead = from < to and 1 or -1
      if step.text ~= "" then
        for index, row in ipairs(step.rows) do
          local width = makima.ui.display_width(row)
          out:text(math.min(from, to) + (math.abs(to - from) + 1 - width) // 2, at + index - 1, row, TEXT_STYLE)
        end
        at = at + #step.rows
      end
      out:line(from, at, to - ahead, at, step.arrow.dotted)
      local head_char = ahead > 0 and "▶" or "◀"
      if step.arrow.lost then
        head_char = "x"
      end
      if not step.arrow.open then
        out:text(to - ahead, at, head_char, FRAME_STYLE)
      end
      if step.arrow.tail then
        out:text(from + ahead, at, ahead > 0 and "◀" or "▶", FRAME_STYLE)
      end
    end
  end
  for _, actor in ipairs(actors) do
    draw_box(out, actor.x - (actor.width - 1) // 2, 1 + head - #actor.rows, actor.width, actor.rows, LABEL_STYLE)
  end
  return out
end

return M
