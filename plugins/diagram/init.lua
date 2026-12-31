-- /diagram: draws the Mermaid diagrams of the latest reply that has some. The chat
-- shows their source, which is hard to read once a chart has more than a few arrows.

local mermaid = require("mermaid")
local text_lines = require("makima.lines")

local TITLE = " Diagram "
local PADDING = 2
local PAN_CELLS = 8
local CLOSE_KEYS = { q = true, esc = true, enter = true }
local NO_AGENT = "this chat has no agent"
local NO_DIAGRAM = "No reply in this chat has a Mermaid diagram."

local function latest_sources(messages)
  for index = #messages, 1, -1 do
    local message, sources = messages[index], {}
    if message.role == "assistant" then
      for _, block in ipairs(message.content) do
        if block.type == "text" then
          for _, source in ipairs(mermaid.find(block.text)) do
            sources[#sources + 1] = source
          end
        end
      end
    end
    if #sources > 0 then
      return sources
    end
  end
end

-- The rows of all {sources} in a window of {width} cells, moved {pan} cells to the
-- left, and how far they can be moved.
local function render(sources, width, pan)
  local rows, room, max_pan = {}, width - 2 * PADDING, 0
  local function add(spans)
    table.insert(spans, 1, { string.rep(" ", PADDING) })
    rows[#rows + 1] = spans
  end
  for index, source in ipairs(sources) do
    add({})
    if #sources > 1 then
      add({ { index .. " of " .. #sources, "bold" } })
      add({})
    end
    -- A chart that breaks the layout is no reason to show nothing.
    local ok, drawn, err = pcall(mermaid.draw, source, room)
    if ok and drawn then
      max_pan = math.max(max_pan, drawn:width() - room)
      for _, spans in ipairs(drawn:spans(pan)) do
        add(spans)
      end
    else
      if not ok then
        makima.log.warn("could not draw a diagram: " .. tostring(drawn))
      end
      add({ { "This is its source: " .. (ok and err or "it could not be drawn") .. ".", "dim" } })
      add({})
      for _, line in ipairs(text_lines.of(source)) do
        add({ { line:sub(#makima.ui.truncate_text(line, pan).head + 1) } })
        max_pan = math.max(max_pan, makima.ui.display_width(line) - room)
      end
    end
  end
  return rows, max_pan
end

local function show(sources)
  local buf = makima.ui.buf()
  local win = makima.ui.open_win(buf, {
    kind = "dialog",
    title = TITLE,
    footer = { { "arrows", "move" }, { "Esc", "close" } },
    close_on_click_outside = true,
  })
  local width, height, top, pan, max_pan = win.width, win.height, 1, 0, 0
  local function draw()
    local rows
    rows, max_pan = render(sources, width, pan)
    buf:set_lines(rows)
  end
  local function move_down(count)
    local last_top = math.max(buf:len() - height + 1, 1)
    top = math.max(math.min(top + count, last_top), 1)
    -- The host scrolls just far enough to show the cursor.
    win:set_cursor(count < 0 and top or math.min(top + height - 1, buf:len()))
  end
  local function move_right(count)
    pan = math.max(math.min(pan + count, max_pan), 0)
    draw()
  end
  draw()

  local keys = {
    up = function()
      move_down(-1)
    end,
    down = function()
      move_down(1)
    end,
    pageup = function()
      move_down(-height)
    end,
    pagedown = function()
      move_down(height)
    end,
    left = function()
      move_right(-PAN_CELLS)
    end,
    right = function()
      move_right(PAN_CELLS)
    end,
  }
  keys.k, keys.j, keys.h, keys.l = keys.up, keys.down, keys.left, keys.right

  while true do
    local event = win:recv()
    if not event or event.type == "close" then
      return
    elseif event.type == "resize" then
      width, height = event.width, event.height
      move_right(0)
    elseif event.type == "scroll" then
      top = event.top
    elseif event.type == "key" then
      if CLOSE_KEYS[event.key] then
        win:close()
        return
      elseif keys[event.key] then
        keys[event.key]()
      end
    end
  end
end

makima.api.register_command({
  name = "/diagram",
  description = "Draw the Mermaid diagrams of the latest reply that has some",
  tui_only = true,
  handler = function(_, ctx)
    local agent, err
    if ctx then
      agent, err = ctx:agent()
    end
    local messages
    if agent then
      messages, err = agent:history(ctx, { image_data = false })
    end
    if not messages then
      makima.notify("Diagram: " .. tostring(err or NO_AGENT))
      return
    end
    local sources = latest_sources(messages)
    if sources then
      show(sources)
    else
      makima.notify(NO_DIAGRAM)
    end
  end,
})
