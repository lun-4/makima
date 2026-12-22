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
local SWITCH_QUEUED = " [switch queued]"
local THINKING_PENDING = "?"
local THINKING_OFF = "[thinking: off]"
local SESSION_TOTAL = "Σ"
local PATH_SEPARATOR = " › "
local ELLIPSIS = "…"
-- The columns of an agent's name in the breadcrumb: at most, which is wider
-- than most bars, where the longest names stop shortening together, and at
-- least for an ancestor and for the chat at its end.
local MAX_NAME = 300
local LONG_NAME = 40
local MIN_ANCESTOR = 4
local MIN_CURRENT = 16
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
  breadcrumb = { bar = TOP, side = LEFT, order = 10, priority = 70, shrink_priority = 45, over_tasks = true },
  active = { bar = TOP, side = LEFT, order = 20, priority = 65 },
  storage = { bar = TOP, side = RIGHT, order = 10, priority = 50, truncate = CUT_END },
  save_error = { bar = TOP, side = RIGHT, order = 20, priority = 50, truncate = CUT_END },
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
  active = "tasks",
}
-- Its clicks name a segment, so `init.lua` runs them itself.
M.BREADCRUMB = "breadcrumb"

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

-- {name} in at most {width} columns.
local function cut(name, width)
  if makima.ui.display_width(name) <= width then
    return name
  end
  return makima.ui.truncate_text(name, width - 1).head:gsub("%s+$", "") .. ELLIPSIS
end

-- The agents from the main chat down to {id}, whose views {agents} holds by
-- id.
local function path_to(id, agents)
  local path = {}
  local agent = agents[id]
  while agent do
    table.insert(path, 1, { agent = agent.agent, name = cut(agent.name, MAX_NAME) })
    agent = agent.parent and agents[agent.parent]
  end
  return path
end

-- {path} as spans, one clickable segment per agent and the one on screen
-- ({shown}) lit. Ancestors' names take {ancestor} columns and the last one
-- {current}. The segments {from} to {to} collapse into a mark that stands
-- for the last of them.
local function path_spans(path, shown, ancestor, current, from, to)
  local spans = {}
  local lit = false
  for index, agent in ipairs(path) do
    lit = lit or (#path > 1 and agent.agent == shown)
    local collapsed = from and index >= from and index <= to
    if not collapsed or index == to then
      if #spans > 0 then
        spans[#spans + 1] = { text = PATH_SEPARATOR, style = DIM, dim = true }
      end
      spans[#spans + 1] = {
        text = collapsed and ELLIPSIS or cut(agent.name, index == #path and current or ancestor),
        id = agent.agent,
        style = lit and ACCENT or DIM,
        bold = lit,
      }
      lit = false
    end
  end
  return spans
end

-- The path to the chat {session} has open. Previewing in the task switcher
-- lights another segment and leaves the path alone, so no segment moves under
-- the pointer. In a narrow bar names over {LONG_NAME} columns shorten first,
-- the longest ones together. Then the longest ancestors shorten, then they
-- collapse from the second one on, and the open chat's name is cut last.
function M.breadcrumb(session, agents)
  local path = path_to(session.active_agent, agents)
  if #path == 0 then
    return nil
  end
  local shown = session.displayed_agent
  local last = #path
  local ancestor = 0
  for index = 1, last - 1 do
    ancestor = math.max(ancestor, makima.ui.display_width(path[index].name))
  end
  local current = makima.ui.display_width(path[last].name)
  local shorter = {}
  local function add(...)
    shorter[#shorter + 1] = path_spans(path, shown, ...)
  end
  for width = math.max(ancestor, current) - 1, LONG_NAME, -1 do
    add(width, width)
  end
  for width = math.min(ancestor, LONG_NAME) - 1, MIN_ANCESTOR, -1 do
    add(width, LONG_NAME)
  end
  for to = 2, last - 1 do
    add(MIN_ANCESTOR, LONG_NAME, 2, to)
  end
  local from = last > 1 and 1 or nil
  if from then
    add(MIN_ANCESTOR, LONG_NAME, from, last - 1)
  end
  for width = math.min(current, LONG_NAME) - 1, MIN_CURRENT, -1 do
    add(MIN_ANCESTOR, width, from, last - 1)
  end
  local spec = item(M.BREADCRUMB, path_spans(path, shown, MAX_NAME, MAX_NAME))
  spec.shorter = #shorter > 0 and shorter or nil
  return spec
end

-- `N` and a spinner while {session} has agents with a turn running, the main
-- one and the one on screen included.
local function active_agents(session, agents)
  local count = 0
  for _, agent in pairs(agents) do
    if agent.session_id == session.session_id and agent.status == STREAMING then
      count += 1
    end
  end
  if count > 0 then
    return item("active", { { tostring(count) }, { spinner = true } }, SPINNER_STYLE)
  end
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

-- The items of {session}, by name. {agents} holds the agents' views by id,
-- and {home} is the directory shown as `~`.
function M.session_items(session, agents, home)
  local items = {
    breadcrumb = M.breadcrumb(session, agents),
    active = active_agents(session, agents),
    permission = item("permission", session.yolo and YOLO or NORMAL, session.yolo and YOLO_STYLE or DIM),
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
  return items
end

return M
