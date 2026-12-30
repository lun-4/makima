local helpers = require("usage_helpers")

local BAR_ID = "usage"
local REFRESH_SECONDS = 30
local MODAL_TICK_MS = 500

local active = false
local refreshed_at = 0
local modal = nil
local generation = 0
local shown = { spans = {} }

local function quota_state()
  return makima.usage.get()
end

local function repaint_status(state)
  shown = helpers.next_status(shown, state)
  local ok, err
  if #shown.spans == 0 then
    ok, err = makima.ui.bar.clear(BAR_ID)
  else
    ok, err = makima.ui.bar.set(BAR_ID, helpers.bar_item(shown.spans))
  end
  if not ok then
    makima.log.warn("usage bar item: " .. tostring(err))
  end
end

local function fetch(force)
  local _, err = makima.usage.fetch({ force = force })
  if err then
    makima.log.warn("usage refresh failed: " .. err)
  end
end

-- The session on screen may run in another process, which asks for itself.
local function is_in_front()
  local session = makima.ui.session_view()
  return session ~= nil and #(makima.ui.agent_views(session.session_id) or {}) > 0
end

local function refresh()
  if is_in_front() and os.time() - refreshed_at >= REFRESH_SECONDS then
    refreshed_at = os.time()
    fetch(false)
  end
end

local function activate()
  if active then
    makima.async.run(refresh)
    return
  end
  active = true
  makima.usage.on_change(function(state)
    repaint_status(state)
    if modal then
      modal.dirty = true
    end
  end)
  local state = quota_state()
  if state then
    repaint_status(state)
  end
  refreshed_at = os.time()
  makima.async.run(function()
    fetch(false)
  end)
  makima.timer.set(REFRESH_SECONDS, refresh)
end

local function close_modal(expected_generation)
  if not modal or modal.generation ~= expected_generation then
    return
  end
  local win = modal.win
  modal = nil
  generation = generation + 1
  if win then
    win:close()
  end
end

local function render(current)
  if modal ~= current then
    return
  end
  local lines = helpers.lines(quota_state(), current.session)
  current.win:set_config({ content_rows = #lines })
  local visible, scroll = helpers.viewport(lines, current.scroll, current.win.height)
  current.scroll = scroll
  current.line_count = #lines
  current.buf:set_lines(visible)
end

local function refresh_modal(current, force)
  local expected_generation = current.generation
  makima.async.run(function()
    fetch(force)
    if modal and modal.generation == expected_generation then
      modal.dirty = true
    end
  end)
end

local function update_session(current)
  local snapshot, err = makima.session.read({ session = current.session_id })
  if modal ~= current then
    return false
  end
  if snapshot then
    current.session = snapshot.usage
  elseif err then
    makima.log.warn("session usage refresh failed: " .. err)
  end
  return true
end

local function open(_, ctx)
  local session_id, session_err = ctx and ctx:session_id()
  if modal then
    local here = modal.session_id == session_id
    close_modal(modal.generation)
    if here then
      return
    end
  end
  if not session_id then
    makima.notify("Usage: " .. tostring(session_err or "no session"))
    return
  end

  generation = generation + 1
  local current = {
    session_id = session_id,
    generation = generation,
    buf = makima.ui.buf(),
    scroll = 0,
    line_count = 0,
    dirty = true,
  }
  modal = current
  -- Read first, so the window opens with room for the rows of the session.
  if not update_session(current) then
    return
  end
  local win = makima.ui.open_win(current.buf, {
    kind = "dialog",
    content_rows = #helpers.lines(quota_state(), current.session),
    title = " Usage ",
    focus = true,
    footer = { { "Ctrl+R", "refresh" }, { "q", "close" } },
  })
  current.win = win
  render(current)
  refresh_modal(current, true)

  while modal == current do
    local ev = win:recv(MODAL_TICK_MS)
    if not ev or ev.type == "close" then
      close_modal(current.generation)
    elseif ev.type == "resize" then
      current.dirty = true
    elseif ev.type == "key" then
      if helpers.is_close_key(ev.key) then
        close_modal(current.generation)
      elseif ev.key == "ctrl+r" then
        refresh_modal(current, true)
      else
        local scroll = helpers.scroll(current.scroll, ev.key, current.line_count, current.win.height)
        current.dirty = current.dirty or scroll ~= current.scroll
        current.scroll = scroll
      end
    elseif ev.type == "timeout" then
      update_session(current)
      current.dirty = true
    end
    if modal == current and current.dirty then
      current.dirty = false
      render(current)
    end
  end
end

makima.api.register_command({
  name = "/usage",
  description = "Show provider quota and focused-session token usage",
  tui_only = true,
  handler = open,
})

makima.api.create_autocmd("SessionFocusChanged", {
  callback = activate,
})

makima.api.create_autocmd("ProviderChanged", {
  callback = function()
    if active then
      makima.async.run(function()
        fetch(false)
      end)
    end
  end,
})
