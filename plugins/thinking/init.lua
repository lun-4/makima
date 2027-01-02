-- /thinking selector: pick an effort level by navigating left/right and
-- confirm with Enter. Any argument passes straight through to the target
-- agent's set_model, which on the main agent also saves the committed level
-- as the default for new sessions, even when it was already set. The flash
-- says the default is saving, then claims it only once the save succeeded, or says it is
-- pending when another process holds the save; a subagent's level is never saved. Without an
-- interactive UI the selector has nowhere to open, so only the argument form
-- works there. A level that cannot be set fails the command; the M-t keymap
-- flashes the reason instead.
-- The selector offers the levels the model has. A held setting it lacks shows
-- as the level requests go out at, and Enter keeps it for the next model.

local NO_SELECTOR = "the selector needs the TUI; pass a level, e.g. /thinking high"
-- makima.session.confirm_default_thinking's refusal in print, which saves nothing.
local PRINT_SAVES_NOTHING = "print saves no preferences"
-- makima.session.confirm_default_thinking's answer while another process holds the lock.
local SAVE_PENDING = "another process is saving; the default stays pending and is retried"
-- The save landed, but another process kept it from being read back.
local UNVERIFIED = "default saved, could not verify: another process is using it"
local KEY_DELTA = { left = -1, h = -1, right = 1, l = 1 }

local function index_of(levels, name)
  for i, level in ipairs(levels) do
    if level.name == name then
      return i
    end
  end
  return nil
end

-- A {cursor} of nil is on no level: right enters at the first, left at the last.
local function wrap_index(cursor, delta, levels)
  if not cursor then
    return delta > 0 and 1 or #levels
  end
  return (cursor - 1 + delta) % #levels + 1
end

local function render_ladder(active, levels)
  local spans, ranges = {}, {}
  local col = 1
  for i, level in ipairs(levels) do
    if i > 1 then
      spans[#spans + 1] = { "  ", "dim" }
      col = col + 2
    end
    local cells = makima.ui.display_width(level.name)
    ranges[#ranges + 1] = { first = col, last = col + cells - 1, index = i }
    col = col + cells
    spans[#spans + 1] = { level.name, (i == active) and "selected" or "item" }
  end
  return spans, ranges
end

-- What requests carry for {choice}, named when they change it and it is not the
-- {active} level.
local function render_sent(choice, sends, active)
  local sent = "sent as " .. (type(sends) == "number" and sends .. " tokens" or sends)
  if sends ~= choice and (not active or active.name ~= choice) then
    sent = choice .. " is " .. sent
  end
  return { { sent, "dim" } }
end

local function fail(err)
  error("Thinking: " .. tostring(err), 0)
end

-- Resolves the agent this invocation targets: the command's pinned target or
-- the agent selected when the key was pressed.
local function target(ctx)
  if not ctx then
    return nil, nil, "no agent target"
  end
  local agent, err = ctx:agent()
  if not agent then
    return nil, nil, err
  end
  local config, config_err = agent:config(ctx)
  if not config then
    return nil, nil, config_err
  end
  return agent, config.model
end

local function is_root(ctx, agent)
  local root = makima.agent.root(ctx)
  return root ~= nil and root:id() == agent:id()
end

local function set_thinking(ctx, agent, mode)
  local committed, err = agent:set_model(ctx, { thinking = mode }, { save_default = true })
  if not committed then
    fail(err)
  end
  local applied = "Thinking: " .. committed.thinking
  if not is_root(ctx, agent) then
    makima.notify(applied)
    return
  end
  if makima.session.saves_defaults() then
    makima.notify(applied .. " (saving default…)")
  end
  local _, default_err = makima.session.confirm_default_thinking(committed)
  if not default_err then
    makima.notify(applied .. " (default for new sessions)")
  elseif default_err == PRINT_SAVES_NOTHING then
    makima.notify(applied)
  elseif default_err == UNVERIFIED then
    makima.notify(applied .. " (" .. UNVERIFIED .. ")")
  elseif default_err == SAVE_PENDING then
    makima.notify(applied .. " (default pending: another process is saving, will retry)")
  else
    makima.notify(applied .. " (default not saved: " .. default_err .. ")")
  end
end

local function open_selector(ctx)
  local agent, selection, err = target(ctx)
  if not agent then
    fail(err)
  end
  local support = selection.thinking_support
  if support == nil or support == "no" then
    fail("requires a model that supports it")
  end

  local thinking, resolve_err = makima.model.resolve_thinking(selection)
  if not thinking then
    fail(resolve_err)
  end
  local levels = thinking.levels
  local choice, sends = selection.thinking, thinking.sends
  local cursor = index_of(levels, thinking.level)
  local buf = makima.ui.buf()

  local win = makima.ui.open_win(buf, {
    kind = "dialog",
    title = "Thinking",
    content_rows = sends and 2 or 1,
    footer = {
      { "left", "less" },
      { "right", "more" },
      { "enter", "set" },
      { "esc", "cancel" },
    },
  })

  local opened = false
  while true do
    local ladder, ranges = render_ladder(cursor, levels)
    buf:set_lines({ ladder, sends and render_sent(choice, sends, levels[cursor]) })
    local ev = win:recv()
    if not ev and not opened then
      error(NO_SELECTOR)
    end
    opened = true
    if not ev or ev.type == "close" then
      break
    end
    if ev.type == "click" and ev.row == 1 and ev.col then
      for _, range in ipairs(ranges) do
        if ev.col >= range.first and ev.col <= range.last then
          win:close()
          set_thinking(ctx, agent, levels[range.index].name)
          return
        end
      end
    end
    if ev.type == "key" then
      local delta = KEY_DELTA[ev.key]
      if delta then
        cursor = wrap_index(cursor, delta, levels)
        choice, sends = levels[cursor].name, levels[cursor].sends
      elseif ev.key == "enter" then
        win:close()
        set_thinking(ctx, agent, choice)
        return
      elseif ev.key == "esc" or ev.key == "ctrl+c" then
        win:close()
        return
      end
    end
  end
end

-- The levels of the focused agent's model, or every level without one.
local function focused_levels()
  local ref = makima.ui.focused_agent()
  local entry = ref and makima.ui.agent_view(ref)
  local model = entry and makima.model.info(entry.view.model.id)
  return assert(makima.model.resolve_thinking(model or {})).levels
end

makima.api.register_command({
  name = "/thinking",
  description = "Set thinking effort (bare opens a selector)",
  tui_only = false,
  arguments = {
    {
      name = "effort",
      type = "string",
      optional = true,
      completion = {
        get_items = function()
          local items = {}
          for _, level in ipairs(focused_levels()) do
            items[#items + 1] = { label = level.name, insertion = level.name }
          end
          return items
        end,
      },
    },
  },
  handler = function(opts, ctx)
    local effort = opts.values.effort
    if not effort then
      open_selector(ctx)
      return
    end
    local agent, _, err = target(ctx)
    if not agent then
      fail(err)
    end
    set_thinking(ctx, agent, effort)
  end,
})

makima.keymap.set("n", "<M-t>", function(_, ctx)
  local ok, err = pcall(open_selector, ctx)
  if not ok then
    makima.notify(tostring(err))
  end
end, { desc = "Thinking effort", name = "thinking_effort" })
