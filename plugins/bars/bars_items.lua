-- The items of makima's bars, built from the frontend's agent and session
-- views. Pure, so the spec checks every item without a UI.
--
-- What concerns the running model sits on the left of the bottom bar, the
-- agent's state on its right, and the session's state on top. Steady items
-- (model, mode, permission, cwd) take the outer edges, and items that change
-- sit inward.

local M = {}

local TOP, BOTTOM = "top", "bottom"
local LEFT, RIGHT = "left", "right"
local CUT_START, CUT_END = "start", "end"

local DIM = "status_dim"
local FOREGROUND = "foreground"
local NOTICE = "status_notice"
local ERROR = "error"
local RETRY_ERROR = "status_retry_error"
local RETRY_INFO = "status_retry_info"
local ACCENT = "accent"
local SPINNER_STYLE = "spinner"
local TASKS_STYLE = "item_desc"

local BASH_PREFIX = "bash"
local BASH_LABEL = "[BASH]"
local BASH_STYLE = "mode_bash"
-- The theme style of each built-in mode's label; any other mode is custom.
local MODE_STYLES = { build = "mode_build", plan = "mode_plan" }
local CUSTOM_MODE_STYLE = "mode_custom"
local STREAMING = "streaming"
local AUTO_SCROLL_PAUSED = "auto-scroll paused"
local RETRYING_IN = " · retrying in "
local STORAGE_DISCONNECTED = "storage disconnected "
local DAEMON = "[daemon]"
local DAEMON_NEXT = "[to daemon]"
local DAEMON_WAITS = "[to daemon, after %s]"
local DAEMON_WAITS_MORE = "[to daemon, after %s and %d more]"
local ATTACHED = "attached"
local SWITCH_QUEUED = " [switch queued]"
local THINKING_PENDING = "?"
local THINKING_OFF = "[thinking: off]"
local SESSION_TOTAL = "Σ"
local SUBAGENT_MARK = "↳ "
local FAST = "[fast]"
local WORKFLOW = "[workflow]"
local RESTRICTED = "[restricted]"
local NORMAL = "[normal]"
local YOLO = "[yolo]"
local YOLO_STYLE = "status_yolo"
local HOME_MARK = "~"
local BRANCH_SEPARATOR = ":"
local THINKING = "thinking"
local THINKING_LEVEL = "thinking: "
-- The thinking chip's text for each kind of thinking config.
local THINKING_LABELS = {
  adaptive = function()
    return THINKING
  end,
  effort = function(thinking)
    return THINKING_LEVEL .. thinking.level
  end,
  budget = function(thinking)
    return THINKING_LEVEL .. tostring(thinking.tokens)
  end,
}

local THOUSAND = 1000
local MILLION = 1000000
local PERCENT = 100

-- Where each item sits, and how it gives way: lower priority shrinks or
-- hides first. Other plugins' items rank at 20 or below (usage and goal use
-- 20, the default is 0), so they give way before every item here. On the
-- bottom right they sit between auto-scroll (order 40) and workflow (70).
local LAYOUT = {
  model = { bar = BOTTOM, side = LEFT, order = 10, priority = 70, truncate = CUT_START, min_width = 8 },
  thinking = { bar = BOTTOM, side = LEFT, order = 20, priority = 60 },
  fast = { bar = BOTTOM, side = LEFT, order = 30, priority = 60 },
  context = { bar = BOTTOM, side = LEFT, order = 40, priority = 40 },
  cost = { bar = BOTTOM, side = LEFT, order = 50, priority = 35 },
  spinner = { bar = BOTTOM, side = LEFT, order = 60, priority = 65 },
  retry = { bar = BOTTOM, side = LEFT, order = 70, priority = 30, truncate = CUT_END },
  auto_scroll = { bar = BOTTOM, side = RIGHT, order = 40, priority = 50 },
  workflow = { bar = BOTTOM, side = RIGHT, order = 70, priority = 60 },
  mode = { bar = BOTTOM, side = RIGHT, order = 80, priority = 80 },
  badge = { bar = TOP, side = LEFT, order = 10, priority = 70 },
  tasks = { bar = TOP, side = LEFT, order = 20, priority = 30 },
  storage = { bar = TOP, side = RIGHT, order = 10, priority = 50, truncate = CUT_END },
  save_error = { bar = TOP, side = RIGHT, order = 20, priority = 50, truncate = CUT_END },
  daemon = { bar = TOP, side = RIGHT, order = 25, priority = 55, truncate = CUT_END, min_width = 8 },
  total_cost = { bar = TOP, side = RIGHT, order = 30, priority = 40 },
  restricted = { bar = TOP, side = RIGHT, order = 40, priority = 80, pinned = true },
  permission = { bar = TOP, side = RIGHT, order = 50, priority = 80, pinned = true },
  cwd = { bar = TOP, side = RIGHT, order = 60, priority = 60, truncate = CUT_START, min_width = 8 },
}

-- The action a click on each item runs.
M.ACTIONS = {
  mode = "mode_menu",
  auto_scroll = "resume_auto_scroll",
  model = "model_picker",
  thinking = "thinking_menu",
  permission = "permission_menu",
  badge = "tasks",
  tasks = "tasks",
}

local function item(name, content, style)
  local spec = { content = content, style = style }
  for key, value in pairs(LAYOUT[name]) do
    spec[key] = value
  end
  return spec
end

-- `12.0k`, as the context figures count tokens.
function M.format_tokens(tokens)
  if tokens < THOUSAND then
    return tostring(tokens)
  end
  if tokens < MILLION then
    return string.format("%.1fk", tokens / THOUSAND)
  end
  return string.format("%.1fm", tokens / MILLION)
end

local function format_cost(cost)
  return string.format("$%.3f", cost)
end

-- The thinking chip: the level, marked pending while discovery has not said
-- whether the model thinks ({supported} nil), or off when the model could.
function M.thinking_label(thinking, supported)
  local label = THINKING_LABELS[thinking.kind]
  if label then
    return "[" .. label(thinking) .. (supported == nil and THINKING_PENDING or "") .. "]"
  end
  if supported == true then
    return THINKING_OFF
  end
  return nil
end

-- `[name]`, or `[↳ name]` in the accent for a subagent.
function M.badge(agent)
  if agent.subagent then
    return "[" .. SUBAGENT_MARK .. agent.name .. "]", ACCENT
  end
  return "[" .. agent.name .. "]", DIM
end

-- {cwd}, with {home} as `~`, and `:branch` when there is one.
function M.cwd_label(cwd, branch, home)
  if home and home ~= "" and cwd:sub(1, #home) == home then
    cwd = HOME_MARK .. cwd:sub(#home + 1)
  end
  return branch and cwd .. BRANCH_SEPARATOR .. branch or cwd
end

-- The mode label, in its theme style, which the host draws bold.
local function mode(agent, session)
  if session and session.input_prefix == BASH_PREFIX then
    return item("mode", BASH_LABEL, BASH_STYLE)
  end
  return item("mode", agent.mode.label, MODE_STYLES[agent.mode.id] or CUSTOM_MODE_STYLE)
end

-- Only while a turn or a restore runs.
local function spinner(agent, session)
  if agent.status == STREAMING then
    return item("spinner", { { spinner = true, style = SPINNER_STYLE } })
  end
  if session and session.restoring then
    return item("spinner", { { spinner = true, style = NOTICE } })
  end
end

local function retry(info)
  return item("retry", {
    { info.message, RETRY_ERROR },
    { RETRYING_IN, RETRY_INFO },
    { countdown_to = info.deadline_ms, style = RETRY_INFO },
    { " (#" .. tostring(info.attempt) .. ")", RETRY_INFO },
  })
end

local function context(figures)
  local percent = figures.window > 0 and math.floor(figures.size / figures.window * PERCENT) or 0
  local text = string.format("%s/%s (%d%%)", M.format_tokens(figures.size), M.format_tokens(figures.window), percent)
  return item("context", text, FOREGROUND)
end

-- The items of {agent}'s chat in {session}, by name.
function M.agent_items(agent, session)
  local items = {
    mode = mode(agent, session),
    spinner = spinner(agent, session),
    context = context(agent.context),
    model = item("model", agent.model.id .. (agent.model.switch_queued and SWITCH_QUEUED or ""), DIM),
  }
  if not agent.auto_scroll then
    items.auto_scroll = item("auto_scroll", AUTO_SCROLL_PAUSED, DIM)
  end
  if agent.retry then
    items.retry = retry(agent.retry)
  end
  if agent.cost then
    items.cost = item("cost", format_cost(agent.cost), FOREGROUND)
  end
  local thinking = M.thinking_label(agent.thinking, agent.thinking_supported)
  if thinking then
    items.thinking = item("thinking", thinking, DIM)
  end
  if agent.fast then
    items.fast = item("fast", FAST, DIM)
  end
  if agent.workflow then
    items.workflow = item("workflow", WORKFLOW, DIM)
  end
  return items
end

local function storage(view)
  local spans = { { STORAGE_DISCONNECTED } }
  if view.since_ms then
    spans[#spans + 1] = { elapsed_since = view.since_ms }
  end
  if view.refusal then
    spans[#spans + 1] = { ": " .. view.refusal }
  end
  return item("storage", spans, ERROR)
end

-- Whether the ukai daemon runs the session, or what `/rc` still waits for.
local function daemon(view)
  if view.status == ATTACHED then
    return item("daemon", DAEMON, ACCENT)
  end
  local first = view.waiting_for[1]
  if not first then
    return item("daemon", DAEMON_NEXT, NOTICE)
  end
  local more = #view.waiting_for - 1
  if more == 0 then
    return item("daemon", string.format(DAEMON_WAITS, first), NOTICE)
  end
  return item("daemon", string.format(DAEMON_WAITS_MORE, first, more), NOTICE)
end

local function tasks_hint(session)
  if session.running_tasks > 0 then
    return string.format("(%s to see %d tasks)", session.tasks_key, session.running_tasks)
  end
  return string.format("(%s to see tasks)", session.tasks_key)
end

-- The items of {session}, by name. {active} is the view of the chat the
-- session has open, and {home} the directory shown as `~`.
function M.session_items(session, active, home)
  local items = {
    permission = item("permission", session.yolo and YOLO or NORMAL, session.yolo and YOLO_STYLE or DIM),
    tasks = item("tasks", tasks_hint(session), TASKS_STYLE),
    cwd = item("cwd", M.cwd_label(session.cwd, session.branch, home), DIM),
  }
  if not session.storage.connected then
    items.storage = storage(session.storage)
  end
  if session.daemon then
    items.daemon = daemon(session.daemon)
  end
  if session.save_error then
    items.save_error = item("save_error", session.save_error, NOTICE)
  end
  if session.total_cost and session.chat_count > 1 then
    items.total_cost = item("total_cost", SESSION_TOTAL .. format_cost(session.total_cost), FOREGROUND)
  end
  if session.restricted then
    items.restricted = item("restricted", RESTRICTED, DIM)
  end
  if active then
    items.badge = item("badge", M.badge(active))
  end
  return items
end

return M
