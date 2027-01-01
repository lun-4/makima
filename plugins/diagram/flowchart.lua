-- Draws a Mermaid flowchart in layers.
--
-- Everything is laid out along two axes: `along` the arrows, and `across` them.
-- Only the last step says which one is the row. So a chart that runs to the right
-- is one that runs down, with the axes swapped.
--
-- 1. Each node gets a layer behind all that lead to it. An arrow that closes a
--    loop is turned around for that, and drawn with its head at the other end.
-- 2. An arrow that passes layers gets a point in each, so it never runs through a
--    box. Its text is such a point too, and has a place of its own.
-- 3. The nodes of a layer are sorted by where their neighbors are.
-- 4. Between two layers, each arrow that has to go sideways gets a track.

local canvas = require("diagram_canvas")
local parser = require("flowchart_parser")
local text_lines = require("makima.lines")

local M = {}

local ORDER_SWEEPS = 8
local PLACE_SWEEPS = 6
local LABEL_WIDTH = 28
local LABEL_STYLE = "foreground"
local EDGE_LABEL_STYLE = "italic"
local TOO_LARGE = "it is too large to draw"

local DIRECTIONS = {
  TB = { head = "▼", tail = "▲", box_gap = 3, line_gap = 2, space = 0 },
  BT = { head = "▲", tail = "▼", box_gap = 3, line_gap = 2, space = 0, flipped = true },
  LR = { head = "▶", tail = "◀", box_gap = 1, line_gap = 1, space = 2, sideways = true },
  RL = { head = "◀", tail = "▶", box_gap = 1, line_gap = 1, space = 2, sideways = true, flipped = true },
}
DIRECTIONS.TD = DIRECTIONS.TB
local DOWN_INSTEAD = { LR = "TB", RL = "TB" }

local CORNERS = {
  round = { "╭", "╮", "╰", "╯" },
  question = { "╱", "╲", "╲", "╱" },
}

local function wrap(label, width)
  local rows = {}
  for _, line in ipairs(text_lines.split(label)) do
    local row = ""
    for word in line:gmatch("%S+") do
      if row ~= "" and makima.ui.display_width(row .. " " .. word) > width then
        rows[#rows + 1] = row
        row = word
      else
        row = row == "" and word or row .. " " .. word
      end
    end
    rows[#rows + 1] = row
  end
  return rows
end

local function text_width(rows)
  local width = 0
  for _, row in ipairs(rows) do
    width = math.max(width, makima.ui.display_width(row))
  end
  return width
end

-- Turns around every edge that closes a loop. A node that leads to itself has no
-- place in layers at all, and says so in its box.
local function cut_loops(chart)
  local edges, leaving, state = {}, {}, {}
  for _, node in ipairs(chart.nodes) do
    leaving[node] = {}
  end
  for _, edge in ipairs(chart.edges) do
    if edge.from == edge.to then
      edge.from.label = edge.from.label .. "\n↻" .. (edge.label and " " .. edge.label or "")
    else
      edges[#edges + 1] = edge
      table.insert(leaving[edge.from], edge)
    end
  end
  for _, start in ipairs(chart.nodes) do
    local stack = state[start] and {} or { { node = start, next = 1 } }
    state[start] = state[start] or "open"
    while #stack > 0 do
      local top = stack[#stack]
      local edge = leaving[top.node][top.next]
      top.next = top.next + 1
      if not edge then
        state[top.node] = "done"
        stack[#stack] = nil
      elseif state[edge.to] == "open" then
        edge.turned = true
      elseif not state[edge.to] then
        state[edge.to] = "open"
        stack[#stack + 1] = { node = edge.to, next = 1 }
      end
    end
  end
  for _, edge in ipairs(edges) do
    if edge.turned then
      edge.from, edge.to = edge.to, edge.from
      edge.head, edge.tail = edge.tail, edge.head
    end
  end
  return edges
end

local function find_layers(nodes, edges)
  local layer, leads_in = {}, {}
  for _, node in ipairs(nodes) do
    layer[node] = 1
  end
  for _ = 1, #nodes do
    local moved = false
    for _, edge in ipairs(edges) do
      if layer[edge.to] <= layer[edge.from] then
        layer[edge.to] = layer[edge.from] + 1
        moved = true
      end
    end
    if not moved then
      break
    end
  end
  -- A node that nothing leads to can stand right before the first one it leads to.
  local first = {}
  for _, edge in ipairs(edges) do
    leads_in[edge.to] = true
    first[edge.from] = math.min(first[edge.from] or math.huge, layer[edge.to])
  end
  for _, node in ipairs(nodes) do
    if not leads_in[node] and first[node] then
      layer[node] = first[node] - 1
    end
  end
  return layer
end

-- An item is what takes a place in a layer: a node, or a point of an edge. It has
-- a size on both axes, and the items before and after it.
--
-- An edge that was turned around has a port of its own at a box, `shift` cells
-- from the middle. Its head would otherwise sit on the line of those that leave.
local function port(item, edge)
  return item.at + (item.node and edge.turned and item.shift or 0)
end

local function make_items(chart, edges, direction)
  local layer = find_layers(chart.nodes, edges)
  local step = 1
  for _, edge in ipairs(edges) do
    if edge.label then
      -- Room for a layer of texts between any two layers of nodes.
      step = 2
    end
  end
  local layers, items = {}, {}
  local function add(at, item)
    for index = #layers + 1, at do
      layers[index] = {}
    end
    item.layer, item.before, item.after = at, {}, {}
    table.insert(layers[at], item)
    return item
  end
  local function size(item, width, height)
    item.along, item.across = height, width
    if direction.sideways then
      item.along, item.across = width, height
    end
  end
  for _, node in ipairs(chart.nodes) do
    local rows = wrap(node.label, LABEL_WIDTH)
    local item = add((layer[node] - 1) * step + 1, { node = node, rows = rows })
    size(item, text_width(rows) + 4, #rows + 2)
    items[node] = item
  end
  local links = {}
  for _, edge in ipairs(edges) do
    local from, to = items[edge.from], items[edge.to]
    if edge.turned and direction.sideways then
      from.across, to.across = math.max(from.across, 4), math.max(to.across, 4)
    end
    local before = from
    -- The text stands next to the node that the arrow comes from, since that is
    -- where a decision is made.
    local label_at = edge.turned and to.layer - 1 or from.layer + 1
    for at = from.layer + 1, to.layer do
      local item = to
      if at < to.layer then
        item = add(at, { edge = edge })
        size(item, 1, 1)
        if edge.label and at == label_at then
          item.rows = wrap(edge.label, LABEL_WIDTH)
          size(item, text_width(item.rows) + (direction.sideways and 4 or 0), #item.rows)
        end
      end
      local link = { from = before, to = item, edge = edge }
      table.insert(before.after, link)
      table.insert(item.before, link)
      links[#links + 1] = link
      before = item
    end
  end
  for _, item in pairs(items) do
    -- Off the middle, and off the corner if the box is wide enough.
    item.shift = direction.sideways and 1 or math.max(math.min((item.across - 1) // 2 - 1, 4), 1)
  end
  return layers, links
end

-- The mean of what {value} gives for the items at the {side} end of {links}.
local function mean_of(links, side, value)
  local sum = 0
  for _, link in ipairs(links) do
    sum = sum + value(link[side], link.edge)
  end
  return sum / #links
end

local function order_of(item)
  return item.order
end

local function sort_layers(layers)
  local function number(layer)
    for index, item in ipairs(layer) do
      item.order = index
    end
  end
  for _, layer in ipairs(layers) do
    number(layer)
  end
  for sweep = 1, ORDER_SWEEPS do
    local down = sweep % 2 == 1
    for index = 1, #layers do
      local layer = layers[down and index or #layers + 1 - index]
      for _, item in ipairs(layer) do
        local neighbors = down and item.before or item.after
        item.wish = #neighbors > 0 and mean_of(neighbors, down and "from" or "to", order_of) or item.order
      end
      table.sort(layer, function(a, b)
        if a.wish ~= b.wish then
          return a.wish < b.wish
        end
        return a.order < b.order
      end)
      number(layer)
    end
  end
end

-- Puts each item of {layer} as close to its `wish` as the ones beside it allow.
-- Items that would overlap are moved as one block, to the mean of their wishes.
local function place(layer, direction)
  local blocks, offset = {}, 0
  for index, item in ipairs(layer) do
    local left = layer[index - 1]
    if left then
      local gap = left.node and item.node and direction.box_gap or direction.line_gap
      offset = offset + left.across - (left.across - 1) // 2 + gap + (item.across - 1) // 2
    end
    item.offset = offset
    blocks[#blocks + 1] = { sum = item.wish - offset, count = 1 }
    while #blocks > 1 do
      local last, previous = blocks[#blocks], blocks[#blocks - 1]
      if previous.sum / previous.count <= last.sum / last.count then
        break
      end
      previous.sum, previous.count = previous.sum + last.sum, previous.count + last.count
      blocks[#blocks] = nil
    end
  end
  local index = 0
  for _, block in ipairs(blocks) do
    for _ = 1, block.count do
      index = index + 1
      layer[index].at = math.floor(block.sum / block.count + 0.5) + layer[index].offset
    end
  end
end

local function place_across(layers, direction)
  for _, layer in ipairs(layers) do
    for _, item in ipairs(layer) do
      item.wish = 0
    end
    place(layer, direction)
  end
  for sweep = 1, PLACE_SWEEPS do
    local down = sweep % 2 == 0
    for index = 1, #layers do
      local layer = layers[down and index or #layers + 1 - index]
      for _, item in ipairs(layer) do
        local neighbors = down and item.before or item.after
        item.wish = #neighbors > 0 and mean_of(neighbors, down and "from" or "to", port) or item.at
      end
      place(layer, direction)
    end
  end
  local least = math.huge
  for _, layer in ipairs(layers) do
    for _, item in ipairs(layer) do
      least = math.min(least, item.at - (item.across - 1) // 2)
    end
  end
  for _, layer in ipairs(layers) do
    for _, item in ipairs(layer) do
      item.at = item.at - least + 1
      item.first = item.at - (item.across - 1) // 2
    end
  end
end

-- Gives the {links} between two layers their tracks, and returns how many it
-- takes. Links that leave one item share a track, and so do those that only meet
-- at one, which makes them a fork or a join.
local function find_tracks(links)
  local straight, turned, order = {}, {}, {}
  for _, link in ipairs(links) do
    local start, stop = port(link.from, link.edge), port(link.to, link.edge)
    link.start, link.stop = start, stop
    if start ~= stop then
      local nets = link.edge.turned and turned or straight
      local key = #link.from.after > 1 and link.from or link.to
      local net = nets[key]
      if not net then
        net = { first = math.huge, last = 0, starts = {}, ends = {} }
        nets[key] = net
        order[#order + 1] = net
      end
      net.first = math.min(net.first, start, stop)
      net.last = math.max(net.last, start, stop)
      net.starts[start], net.ends[stop] = true, true
      link.net = net
    end
  end
  -- Where one net comes in and another one goes out in the same line, the one
  -- that comes in has to turn off first, or the two would run into each other.
  local function comes_first(a, b)
    for at in pairs(a.starts) do
      if b.ends[at] then
        return true
      end
    end
    return false
  end
  local tracks, left = {}, table.clone(order)
  while #left > 0 do
    local pick = 1
    for index, net in ipairs(left) do
      local is_free = true
      for _, other in ipairs(left) do
        if other ~= net and comes_first(other, net) then
          is_free = false
          break
        end
      end
      if is_free then
        pick = index
        break
      end
    end
    local net = table.remove(left, pick)
    local track = 1
    for _, other in ipairs(order) do
      if other.track and other ~= net and comes_first(other, net) then
        track = math.max(track, other.track + 1)
      end
    end
    local function is_taken(at)
      for _, other in ipairs(tracks[at] or {}) do
        if net.first <= other.last + 1 and other.first <= net.last + 1 then
          return true
        end
      end
      return false
    end
    while is_taken(track) do
      track = track + 1
    end
    net.track = track
    for index = #tracks + 1, track do
      tracks[index] = {}
    end
    table.insert(tracks[track], net)
  end
  return #tracks
end

-- Gives each layer its `first` and `last` place along the arrows, and each link
-- the place of its track.
local function place_along(layers, links, direction)
  local between = {}
  for index = 1, #layers do
    between[index] = {}
  end
  for _, link in ipairs(links) do
    table.insert(between[link.from.layer], link)
  end
  local spans, at = {}, 1
  for index, layer in ipairs(layers) do
    local size = 1
    for _, item in ipairs(layer) do
      size = math.max(size, item.along)
    end
    spans[index] = { first = at, last = at + size - 1 }
    local heads, tails = 0, 0
    for _, link in ipairs(between[index]) do
      if link.edge.head and link.to.node then
        heads = 1
      end
      if link.edge.tail and link.from.node then
        tails = 1
      end
    end
    local tracks = find_tracks(between[index])
    for _, link in ipairs(between[index]) do
      link.track = link.net and spans[index].last + tails + direction.space // 2 + link.net.track
    end
    at = at + size + math.max(heads + tails + tracks, 1) + direction.space
  end
  return spans
end

local function draw(layers, links, spans, direction)
  local out = canvas.new()
  local length = spans[#spans].last
  -- The cell at a place {along} and {across} the arrows.
  local function cell(along, across)
    if direction.flipped then
      along = length + 1 - along
    end
    if direction.sideways then
      return along, across
    end
    return across, along
  end
  local function line(edge, along1, across1, along2, across2)
    local x1, y1 = cell(along1, across1)
    local x2, y2 = cell(along2, across2)
    out:line(x1, y1, x2, y2, edge.dotted)
  end
  -- The upper left cell and the size of {item}, in cells.
  local function rectangle(item, first)
    local x1, y1 = cell(first, item.first)
    local x2, y2 = cell(first + item.along - 1, item.first + item.across - 1)
    return math.min(x1, x2), math.min(y1, y2), math.abs(x2 - x1) + 1, math.abs(y2 - y1) + 1
  end
  local function centered(rows, x, y, width, style)
    for index, row in ipairs(rows) do
      out:text(x + (width - makima.ui.display_width(row)) // 2, y + index - 1, row, style)
    end
  end

  -- A box that is less high than its layer stands in the middle of it.
  local function first_of(item)
    local span = spans[item.layer]
    return span.first + (span.last - span.first + 1 - item.along) // 2
  end

  for _, layer in ipairs(layers) do
    for _, item in ipairs(layer) do
      if item.node then
        local x, y, width, height = rectangle(item, first_of(item))
        local right, bottom = x + width - 1, y + height - 1
        out:line(x, y, right, y)
        out:line(x, bottom, right, bottom)
        out:line(x, y, x, bottom)
        out:line(right, y, right, bottom)
        local corners = CORNERS[item.node.shape]
        if corners then
          out:text(x, y, corners[1], "dim")
          out:text(right, y, corners[2], "dim")
          out:text(x, bottom, corners[3], "dim")
          out:text(right, bottom, corners[4], "dim")
        end
        centered(item.rows, x, y + 1, width, LABEL_STYLE)
      end
    end
  end

  local arrows = {}
  for _, link in ipairs(links) do
    local edge, from, to = link.edge, link.from, link.to
    if not edge.hidden then
      local start = from.node and first_of(from) + from.along - 1 or spans[from.layer].last
      local stop = to.node and first_of(to) or spans[to.layer].first
      if edge.tail and from.node then
        start = start + 1
        arrows[#arrows + 1] = { start, link.start, direction.tail }
      end
      if edge.head and to.node then
        stop = stop - 1
        arrows[#arrows + 1] = { stop, link.stop, direction.head }
      end
      if link.track then
        line(edge, start, link.start, link.track, link.start)
        line(edge, link.track, link.start, link.track, link.stop)
        line(edge, link.track, link.stop, stop, link.stop)
      else
        line(edge, start, link.start, stop, link.stop)
      end
      if not to.node then
        line(edge, spans[to.layer].first, to.at, spans[to.layer].last, to.at)
      end
    end
  end
  for _, arrow in ipairs(arrows) do
    local x, y = cell(arrow[1], arrow[2])
    out:text(x, y, arrow[3], "dim")
  end

  for _, layer in ipairs(layers) do
    for _, item in ipairs(layer) do
      if item.edge and item.rows and not item.edge.hidden then
        local x, y, width, height = rectangle(item, first_of(item))
        if direction.sideways then
          x, width = x + 1, width - 2
        end
        out:clear(x, y, width, height)
        centered(item.rows, x, y, width, EDGE_LABEL_STYLE)
      end
    end
  end
  return out
end

local function render(name, lines)
  local direction = DIRECTIONS[name]
  local chart, err = parser.parse(lines)
  if not chart then
    return nil, err
  end
  local layers, links = make_items(chart, cut_loops(chart), direction)
  sort_layers(layers)
  place_across(layers, direction)
  local spans = place_along(layers, links, direction)
  local across = 0
  for _, layer in ipairs(layers) do
    for _, item in ipairs(layer) do
      across = math.max(across, item.first + item.across - 1)
    end
  end
  local along = spans[#spans].last
  local fits = direction.sideways and canvas.fits(along, across) or canvas.fits(across, along)
  if not fits then
    return nil, TOO_LARGE
  end
  return draw(layers, links, spans, direction)
end

-- Draws the chart that {header}, its first line, begins and {lines} go on with.
-- One that runs sideways and is wider than {width} runs down instead.
function M.draw(header, lines, width)
  local name = header:match("^%a+%s+(%a+)")
  if not DIRECTIONS[name] then
    name = "TB"
  end
  local drawn, err = render(name, lines)
  if drawn and DOWN_INSTEAD[name] and drawn:width() > width then
    return render(DOWN_INSTEAD[name], lines)
  end
  return drawn, err
end

return M
