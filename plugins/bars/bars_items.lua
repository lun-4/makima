-- The items of makima's bars, built from the frontend's agent and session
-- views. Pure, so the spec checks every item without a UI.
--
-- Bottom bar, left: mode, spinner, auto-scroll, retry, then the notices.
-- Bottom bar, right: context, chat cost, the session total, plugin items
-- (usage at order 50, goal at 55), model, thinking, fast, workflow,
-- restricted and permission. Top bar: the chat badge and the tasks hint on
-- the left, cwd:branch on the right.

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

local BASH_PREFIX = "bash"
local BASH_LABEL = "[BASH]"
local BASH_STYLE = "mode_bash"
-- The theme style of each built-in mode's label; any other mode is custom.
local MODE_STYLES = { build = "mode_build", plan = "mode_plan" }
local CUSTOM_MODE_STYLE = "mode_custom"
local STREAMING = "streaming"
local IDLE_SPINNER = " "
local AUTO_SCROLL_PAUSED = "auto-scroll paused"
local RETRYING_IN = " · retrying in "
local STORAGE_DISCONNECTED = "storage disconnected "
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

local THOUSAND = 1000
local MILLION = 1000000
local PERCENT = 100

-- Where each item sits, and how it gives way: lower priority shrinks or
-- hides first.
local LAYOUT = {
  mode = { bar = BOTTOM, side = LEFT, order = 10, priority = 50 },
  spinner = { bar = BOTTOM, side = LEFT, order = 20, priority = 50 },
  auto_scroll = { bar = BOTTOM, side = LEFT, order = 30, priority = 40 },
  retry = { bar = BOTTOM, side = LEFT, order = 40, priority = 35, truncate = CUT_END },
  storage = { bar = BOTTOM, side = LEFT, order = 50, priority = 5, truncate = CUT_END },
  save_error = { bar = BOTTOM, side = LEFT, order = 60, priority = 5, truncate = CUT_END },
  context = { bar = BOTTOM, side = RIGHT, order = 10, priority = 30 },
  cost = { bar = BOTTOM, side = RIGHT, order = 20, priority = 25 },
  total_cost = { bar = BOTTOM, side = RIGHT, order = 30, priority = 22 },
  model = { bar = BOTTOM, side = RIGHT, order = 60, priority = 10, truncate = CUT_START, min_width = 8 },
  thinking = { bar = BOTTOM, side = RIGHT, order = 70, priority = 40 },
  fast = { bar = BOTTOM, side = RIGHT, order = 75, priority = 40 },
  workflow = { bar = BOTTOM, side = RIGHT, order = 80, priority = 40 },
  restricted = { bar = BOTTOM, side = RIGHT, order = 85, priority = 40 },
  permission = { bar = BOTTOM, side = RIGHT, order = 90, priority = 60, pinned = true },
  badge = { bar = TOP, side = LEFT, order = 10, priority = 50 },
  tasks = { bar = TOP, side = LEFT, order = 20, priority = 50 },
  cwd = { bar = TOP, side = RIGHT, order = 10, priority = 10, truncate = CUT_START, min_width = 0 },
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

local THINKING_LABELS = {
  adaptive = function()
    return "thinking"
  end,
  effort = function(thinking)
    return "thinking: " .. thinking.level
  end,
  budget = function(thinking)
    return "thinking: " .. tostring(thinking.tokens)
  end,
}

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
    return "[" .. SUBAGENT_MARK .. agent.name .. "]", "accent"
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

-- One cell, so nothing after it moves when a turn or a restore starts.
local function spinner(agent, session)
  if agent.status == STREAMING then
    return item("spinner", { { spinner = true, style = "spinner" } })
  end
  if session and session.restoring then
    return item("spinner", { { spinner = true, style = NOTICE } })
  end
  return item("spinner", IDLE_SPINNER)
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
    tasks = item("tasks", tasks_hint(session), "item_desc"),
    cwd = item("cwd", M.cwd_label(session.cwd, session.branch, home), DIM),
  }
  if not session.storage.connected then
    items.storage = storage(session.storage)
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
