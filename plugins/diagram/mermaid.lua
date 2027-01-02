-- Finds Mermaid diagrams in Markdown and draws them.

local flowchart = require("flowchart")
local sequence = require("sequence")
local text_lines = require("makima.lines")

local M = {}

-- What Mermaid itself draws at most.
local MAX_SOURCE = 50000

local KINDS = {
  flowchart = flowchart.draw,
  graph = flowchart.draw,
  sequenceDiagram = sequence.draw,
}

-- The source of each closed ```mermaid block in {text}.
function M.find(text)
  local sources, fence, rows = {}, nil, nil
  for _, line in ipairs(text_lines.of(text, { strip_cr = true })) do
    if fence then
      local closing = line:match("^%s*([`~]+)%s*$")
      if closing and #closing >= #fence and closing:sub(1, 1) == fence:sub(1, 1) then
        sources[#sources + 1] = table.concat(rows, "\n")
        fence = nil
      else
        rows[#rows + 1] = line
      end
    else
      local opening, language = line:match("^%s*([`~][`~][`~]+)%s*([%w_%-]*)")
      if language and language:lower() == "mermaid" then
        fence, rows = opening, {}
      end
    end
  end
  return sources
end

-- The canvas with the diagram of {source}, which should fit in {width} cells, or
-- nil and why there is none.
function M.draw(source, width)
  if #source > MAX_SOURCE then
    return nil, "it is too large to draw"
  end
  local lines, in_front_matter = {}, false
  for _, line in ipairs(text_lines.of(source)) do
    line = text_lines.trim(line)
    if line == "---" and #lines == 0 then
      in_front_matter = not in_front_matter
    elseif not in_front_matter and line ~= "" and line:sub(1, 2) ~= "%%" then
      lines[#lines + 1] = line
    end
  end
  -- The first line can go on with statements after a `;`: `graph LR; A --> B`.
  local kind, direction, rest = (table.remove(lines, 1) or ""):match("^([%w%-]*)%s*(%a*)%s*(.*)$")
  local draw = KINDS[kind]
  if not draw then
    return nil, "only flowcharts and sequence diagrams can be drawn"
  elseif rest ~= "" and rest:sub(1, 1) ~= ";" or draw == sequence.draw and direction ~= "" then
    return nil, "its first line says more than what it is"
  end
  local statements = text_lines.trim(rest:sub(2))
  if statements ~= "" then
    table.insert(lines, 1, statements)
  end
  return draw(kind .. " " .. direction, lines, width)
end

return M
