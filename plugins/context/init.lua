-- /context: what fills the context window of the agent on screen.

local breakdown = require("breakdown")
local context_view = require("context_view")

local TITLE = " Context "
local CLOSE_KEYS = { q = true, esc = true, enter = true }
local REFRESH_KEY = "ctrl+r"
local NO_AGENT = "this chat has no agent"

-- What to show of {agent}: its context, the parts and the largest results.
local function read(agent, ctx)
  local entry, view_err = makima.ui.agent_view(agent:ref())
  if not entry then
    return nil, view_err
  end
  local messages, history_err = agent:history(ctx, { image_data = false })
  if not messages then
    return nil, history_err
  end
  local context = entry.view.context
  local parts, largest = breakdown.of(messages, context.size)
  return { context = context, parts = parts, largest = largest }
end

makima.api.register_command({
  name = "/context",
  description = "Show what fills the context window",
  tui_only = true,
  handler = function(_, ctx)
    local agent, agent_err
    if ctx then
      agent, agent_err = ctx:agent()
    end
    if not agent then
      makima.notify("Context: " .. tostring(agent_err or NO_AGENT))
      return
    end
    local shown, err = read(agent, ctx)
    if not shown then
      makima.notify("Context: " .. tostring(err))
      return
    end

    local buf = makima.ui.buf()
    local win = makima.ui.open_win(buf, {
      kind = "dialog",
      title = TITLE,
      footer = { { "Ctrl+R", "refresh" }, { "Esc", "close" } },
      close_on_click_outside = true,
    })
    local width, height = win.width, win.height
    local cursor = 1
    local function draw()
      buf:set_lines(context_view.rows(shown.context, shown.parts, shown.largest, width))
    end
    draw()

    local function scroll(rows)
      -- The host scrolls just far enough to show the cursor, so it goes to the
      -- end of the view that the user moves to.
      local top = math.max(math.min(cursor + rows, buf:len() - height + 1), 1)
      win:set_cursor(rows < 0 and top or math.min(top + height - 1, buf:len()))
      cursor = top
    end
    local steps = { up = -1, k = -1, down = 1, j = 1, pageup = -10, pagedown = 10 }

    while true do
      local event = win:recv()
      if not event or event.type == "close" then
        return
      elseif event.type == "resize" then
        width, height = event.width, event.height
        draw()
      elseif event.type == "scroll" then
        cursor = event.top
      elseif event.type == "key" then
        if CLOSE_KEYS[event.key] then
          win:close()
          return
        elseif event.key == REFRESH_KEY then
          shown = read(agent, ctx) or shown
          draw()
        elseif steps[event.key] then
          scroll(steps[event.key])
        end
      end
    end
  end,
})
