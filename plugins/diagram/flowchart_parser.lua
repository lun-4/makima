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
-- Statements about looks, or about how nodes belong together.
local IGNORED = { classDef = true, class = true, style = true, linkStyle = true, click = true, direction = true }
local ENTITIES = { quot = '"', amp = "&", lt = "<", gt = ">", nbsp = " " }
local MAX_NODES = 100
local MAX_EDGES = 150
local TOO_LARGE = "it is too large to draw"
-- Where a `;` is part of a text and ends no statement.
local OPENINGS = { [string.byte("[")] = 1, [string.byte("(")] = 1, [string.byte("{")] = 1 }
local CLOSINGS = { [string.byte("]")] = 1, [string.byte(")")] = 1, [string.byte("}")] = 1 }
local QUOTE, PIPE, SEMICOLON = string.byte('"'), string.byte("|"), string.byte(";")

local function plain(label)
  label = trim(label)
  label = label:match('^"(.*)"$') or label
  label = label:match("^`(.*)`$") or label
  label = label:gsub("<%s*[bB][rR]%s*/?>", "\n"):gsub("\\n", "\n")
  label = label:gsub("</?%a[^<>]*>", ""):gsub("[&#](%w+);", ENTITIES)
  return trim(label)
end
M.plain = plain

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

function Reader:statement(text)
  local from, at = self:group(text, 1)
  while from do
    local link, stop = read_link(text, at)
    if not link then
      return
    end
    local to
    to, at = self:group(text, stop)
    if self.full or #self.edges + #from * #(to or {}) > MAX_EDGES then
      self.full = true
      return
    end
    for _, source in ipairs(from) do
      for _, target in ipairs(to or {}) do
        local edge = table.clone(link)
        edge.from, edge.to = source, target
        self.edges[#self.edges + 1] = edge
      end
    end
    from = to
  end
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
  -- An arrow can lead to a subgraph, by its id. That gets a box with its title.
  for _, line in ipairs(lines) do
    local id, rest = line:match("^subgraph%s+([%w_%-]+)%s*(.*)$")
    local _, title = read_shape(rest or "", 1)
    if title then
      reader.titles[id] = title
    end
  end
  for _, line in ipairs(lines) do
    local keyword = line:match("^%a+")
    if not IGNORED[keyword] and keyword ~= "subgraph" and line ~= "end" then
      -- An entity like `&amp;` ends in a semicolon too.
      line = line:gsub("([&#]%w+);", "%1\0")
      for _, statement in ipairs(statements(line)) do
        reader:statement((statement:gsub("%z", ";")))
        if reader.full then
          return nil, TOO_LARGE
        end
      end
    end
  end
  if #reader.nodes == 0 then
    return nil, "it has no nodes"
  end
  return { nodes = reader.nodes, edges = reader.edges }
end

return M
