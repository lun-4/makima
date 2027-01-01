-- Reads the source of a Mermaid flowchart into nodes and edges.

local trim = require("makima.lines").trim

local M = {}

-- The outlines of a node, the longer openings first. In a terminal all that is
-- left of them is whether a box is round, or asks something.
local SHAPES = {
  { "(((", ")))", "round" },
  { "((", "))", "round" },
  { "([", "])", "round" },
  { "[[", "]]", "box" },
  { "[(", ")]", "round" },
  { "[/", "/]", "box" },
  { "[/", "\\]", "box" },
  { "[\\", "\\]", "box" },
  { "[\\", "/]", "box" },
  { "{{", "}}", "round" },
  { "(", ")", "round" },
  { "[", "]", "box" },
  { "{", "}", "question" },
  { ">", "]", "box" },
}
-- Statements about looks, about how nodes belong together, or for screen readers.
local IGNORED = {
  classDef = true,
  class = true,
  style = true,
  linkStyle = true,
  click = true,
  direction = true,
  accTitle = true,
  accDescr = true,
}
local ENTITIES = { quot = '"', amp = "&", lt = "<", gt = ">", nbsp = " " }
-- `#59;` is a `;` in a sequence diagram, where that would end the statement.
local MAX_CHARACTER = 0x10FFFF
local SURROGATES_FROM, SURROGATES_TO = 0xD800, 0xDFFF
local MAX_NODES = 100
local MAX_EDGES = 150
local TOO_LARGE = "it is too large to draw"
local UNREADABLE = "it has a statement that cannot be drawn: "
-- How much of such a statement the error shows.
local MAX_QUOTED = 60
-- Where a `;` is part of a text and ends no statement.
local OPENINGS = { [string.byte("[")] = 1, [string.byte("(")] = 1, [string.byte("{")] = 1 }
local CLOSINGS = { [string.byte("]")] = 1, [string.byte(")")] = 1, [string.byte("}")] = 1 }
local QUOTE, PIPE, SEMICOLON = string.byte('"'), string.byte("|"), string.byte(";")

local function entity(name)
  local code = tonumber(name:match("^%d+$") or "")
  if code and code <= MAX_CHARACTER and (code < SURROGATES_FROM or code > SURROGATES_TO) then
    return utf8.char(code)
  end
  return ENTITIES[name]
end

local function plain(label)
  label = trim(label)
  label = label:match('^"(.*)"$') or label
  label = label:match("^`(.*)`$") or label
  label = label:gsub("<%s*[bB][rR]%s*/?>", "\n"):gsub("\\n", "\n")
  label = label:gsub("</?%a[^<>]*>", ""):gsub("[&#](%w+);", entity)
  return trim(label)
end
M.plain = plain

-- Why a chart with {statement} is not drawn: without it, it would be incomplete.
function M.unreadable(statement)
  local cut = makima.ui.truncate_text(statement, MAX_QUOTED)
  return UNREADABLE .. cut.head .. (cut.tail == "" and "" or "…")
end

-- An id at {at}. It may have a dash or a dot in it, but one that is followed by
-- another begins an arrow.
local function read_id(text, at)
  local stop = at
  while true do
    local _, word = text:find("^[%w_\128-\255]+", stop)
    if not word then
      break
    end
    stop = word + 1
    if not text:find("^[%-%.][%w_\128-\255]", stop) then
      break
    end
    stop = stop + 1
  end
  if stop > at then
    return text:sub(at, stop - 1), stop
  end
end

local function read_shape(text, at)
  for _, shape in ipairs(SHAPES) do
    local open, close = shape[1], shape[2]
    if text:sub(at, at + #open - 1) == open then
      local inside = at + #open
      local from = inside
      if text:sub(from, from) == '"' then
        from = text:find('"', from + 1, true) or from
      end
      local stop = text:find(close, from, true)
      if stop then
        return shape[3], plain(text:sub(inside, stop - 1)), stop + #close
      end
    end
  end
end

-- An arrow at {at}: `-->`, `---`, `-.->`, `==>`, `<-->`, `--x`, `--o`, longer ones,
-- and with a text as `-->|text|` or `-- text -->`.
local function read_link(text, at)
  at = text:find("%S", at) or at
  local tail, body, head, stop = text:match("^([<xo]?)([%-=~][%-=~%.]+)([>xo]?)()", at)
  if not body then
    return
  end
  -- `A --o B` ends in a circle, and `A --only` is no arrow with one.
  if head ~= ">" and head ~= "" and text:find("^[%w_]", stop) then
    head, stop = "", stop - 1
  end
  local label
  if head == "" and (body == "--" or body == "==" or body == "-.") then
    -- Found apart from the text, since `(.-)%s*` tries each space of a run again.
    local rest_at, rest_stop = text:find("[%-=%.][%-=%.]+", stop)
    if not rest_at then
      return
    end
    local words = trim(text:sub(stop, rest_at - 1))
    if words == "" then
      return
    end
    head = text:match("^[>xo]?", rest_stop + 1)
    label, stop = plain(words), rest_stop + 1 + #head
    body = body .. text:sub(rest_at, rest_stop)
  end
  local piped, after = text:match("^%s*|(.-)|()", stop)
  if piped then
    label, stop = plain(piped), after
  end
  if label == "" then
    label = nil
  end
  return {
    label = label,
    head = head ~= "",
    tail = tail ~= "",
    dotted = body:find(".", 1, true) ~= nil,
    hidden = body:find("~", 1, true) ~= nil,
  },
    stop
end

local Reader = {}
Reader.__index = Reader

function Reader:node(id)
  local node = self.by_id[id]
  if not node then
    if #self.nodes == MAX_NODES then
      return nil
    end
    node = { id = id, label = self.titles[id] or id, shape = "box" }
    self.by_id[id] = node
    self.nodes[#self.nodes + 1] = node
  end
  return node
end

-- One or more nodes: `A[Start] & B`.
function Reader:group(text, at)
  local group = {}
  while true do
    at = text:find("%S", at) or at
    local id, stop = read_id(text, at)
    if not id then
      return #group > 0 and group or nil, at
    end
    local node = self:node(id)
    -- More of them than edges can be drawn can only lead to too many edges.
    if not node or #group == MAX_EDGES then
      self.full = true
      return nil, at
    end
    local shape, label, after = read_shape(text, stop)
    if shape then
      node.shape, stop = shape, after
      node.label = label ~= "" and label or id
    end
    stop = text:match("^:::[%w_%-]+()", stop) or stop
    group[#group + 1] = node
    local next_node = text:match("^%s*&()", stop)
    if not next_node then
      return group, stop
    end
    at = next_node
  end
end

-- Whether all of {text} was read.
function Reader:statement(text)
  local from, at = self:group(text, 1)
  while from do
    local link, stop = read_link(text, at)
    if not link then
      break
    end
    local to
    to, at = self:group(text, stop)
    if not to then
      return false
    elseif #self.edges + #from * #to > MAX_EDGES then
      self.full = true
      return false
    end
    for _, source in ipairs(from) do
      for _, target in ipairs(to) do
        local edge = table.clone(link)
        edge.from, edge.to = source, target
        self.edges[#self.edges + 1] = edge
      end
    end
    from = to
  end
  return not text:find("%S", at)
end

-- The statements of {line}, which a `;` ends outside of texts and shapes.
local function statements(line)
  local found, start, depth, quoted, piped = {}, 1, 0, false, false
  for at = 1, #line do
    local byte = string.byte(line, at)
    if byte == QUOTE then
      quoted = not quoted
    elseif not quoted and byte == PIPE and depth == 0 then
      piped = not piped
    elseif not quoted and not piped then
      if OPENINGS[byte] then
        depth = depth + 1
      elseif CLOSINGS[byte] then
        depth = math.max(depth - 1, 0)
      elseif byte == SEMICOLON and depth == 0 then
        found[#found + 1] = line:sub(start, at - 1)
        start = at + 1
      end
    end
  end
  found[#found + 1] = line:sub(start)
  return found
end

-- {lines} without the one that says it is a flowchart. Returns
-- { nodes, edges }, or nil and an error.
function M.parse(lines)
  local reader = setmetatable({ nodes = {}, edges = {}, by_id = {}, titles = {} }, Reader)
  local found = {}
  for _, line in ipairs(lines) do
    for _, statement in ipairs(statements(line)) do
      found[#found + 1] = trim(statement)
    end
  end
  -- An arrow can lead to a subgraph, by its id. That gets a box with its title.
  for _, statement in ipairs(found) do
    local id, rest = statement:match("^subgraph%s+([%w_%-]+)%s*(.*)$")
    local _, title = read_shape(rest or "", 1)
    if title then
      reader.titles[id] = title
    end
  end
  for _, statement in ipairs(found) do
    local keyword = statement:match("^[%w_]+")
    if not IGNORED[keyword] and keyword ~= "subgraph" and statement ~= "end" then
      local read = reader:statement(statement)
      if reader.full then
        return nil, TOO_LARGE
      elseif not read then
        return nil, M.unreadable(statement)
      end
    end
  end
  if #reader.nodes == 0 then
    return nil, "it has no nodes"
  end
  return { nodes = reader.nodes, edges = reader.edges }
end

return M
