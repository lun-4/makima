-- /thinking selector: pick an effort level by navigating left/right and
-- confirm with Enter. Any argument passes straight through to the target
-- agent's set_model. On the main agent the level is also saved as the default
-- for new sessions, even when it was already set. The flash says the default
-- is saving, then claims it only once the save succeeded, or says it is
-- pending when another process holds the save; a subagent's level is never saved. Without an
-- interactive UI the selector has nowhere to open, so only the argument form
-- works there. A level that cannot be set fails the command; the M-t keymap
-- flashes the reason instead.

local NO_SELECTOR = "the selector needs the TUI; pass a level, e.g. /thinking high"
-- makima.session.confirm_default_thinking's refusal in print, which saves nothing.
local PRINT_SAVES_NOTHING = "print saves no preferences"
-- makima.session.confirm_default_thinking's answer while another process holds the lock.
local SAVE_PENDING = "another process is saving; the default stays pending and is retried"
-- The save landed, but another process kept it from being read back.
local UNVERIFIED = "default saved, could not verify: another process is using it"

local function index_of(list, value)
  for i, v in ipairs(list) do
    if v == value then
      return i
    end
  end
  return nil
end

local function wrap_index(cursor, delta, levels)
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
    local cells = makima.ui.display_width(level)
    ranges[#ranges + 1] = { first = col, last = col + cells - 1, index = i }
    col = col + cells
    spans[#spans + 1] = { level, (i == active) and "selected" or "item" }
  end
  return spans, ranges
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
  local committed, err = agent:set_model(ctx, { thinking = mode })
  if not committed then
    fail(err)
  end
  local applied = "Thinking: " .. committed.thinking
  if not is_root(ctx, agent) then
    makima.ui.flash(applied)
    return
  end
  if makima.session.saves_defaults() then
    makima.ui.flash(applied .. " (saving default…)")
  end
  local _, default_err = makima.session.confirm_default_thinking(committed.thinking)
  if not default_err then
    makima.ui.flash(applied .. " (default for new sessions)")
  elseif default_err == PRINT_SAVES_NOTHING then
    makima.ui.flash(applied)
  elseif default_err == UNVERIFIED then
    makima.ui.flash(applied .. " (" .. UNVERIFIED .. ")")
  elseif default_err == SAVE_PENDING then
    makima.ui.flash(applied .. " (default pending: another process is saving, will retry)")
  else
    makima.ui.flash(applied .. " (default not saved: " .. default_err .. ")")
  end
end

local function open_selector(ctx)
  local agent, selection, err = target(ctx)
  if not agent then
    fail(err)
  end
  local info, info_err = makima.model.info(selection.spec)
  if not info then
    fail(info_err)
  end
  if not info.supports_thinking then
    fail("requires a model that supports it")
  end

  local levels = makima.model.thinking_levels()
  local cursor = index_of(levels, selection.thinking) or 1
  local buf = makima.ui.buf()

  local win = makima.ui.open_win(buf, {
    title = "Thinking",
    height = 3,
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
    buf:set_lines({ ladder })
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
          set_thinking(ctx, agent, levels[range.index])
          return
        end
      end
    end
    if ev.type == "key" then
      if ev.key == "left" or ev.key == "h" then
        cursor = wrap_index(cursor, -1, levels)
      elseif ev.key == "right" or ev.key == "l" then
        cursor = wrap_index(cursor, 1, levels)
      elseif ev.key == "enter" then
        win:close()
        set_thinking(ctx, agent, levels[cursor])
        return
      elseif ev.key == "esc" or ev.key == "ctrl+c" then
        win:close()
        return
      end
    end
  end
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
          for _, level in ipairs(makima.model.thinking_levels()) do
            items[#items + 1] = { label = level, insertion = level }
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
    makima.ui.flash(tostring(err))
  end
end, { desc = "Thinking effort" })
