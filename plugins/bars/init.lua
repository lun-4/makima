-- Fills makima's top and bottom bars from the frontend's views: the model,
-- settings, figures and mode of the chat on screen at the bottom, and the
-- agent breadcrumb, active agents, notices, permission and working directory
-- of its session on top.
--
-- It keeps items for every chat and session, scoped to them, so the bars
-- follow focus without a round trip. Each view event publishes its changes
-- as one `makima.ui.bar.update` batch. Disable it to replace the bars.

local items = require("bars_items")

local ID_SEPARATOR = "/"
local CHAT_GONE = "Agent chat is unavailable"

local home = makima.uv.os_homedir()
-- Views by session id and by agent id, and each agent's `AgentRef`.
local sessions = {}
local agents = {}
local refs = {}
-- The item ids shown for each session and each agent. An old session can have
-- the id of its main agent, so the two are apart.
local shown_sessions = {}
local shown_agents = {}
local clicks = {}

local function click(id, action)
  clicks[id] = clicks[id] or function()
    makima.ui.action(action, { anchor = id })
  end
  return clicks[id]
end

-- A click on a breadcrumb segment switches to its {agent}'s chat, as a click
-- on a row of the task switcher does. The chat already open has nowhere to
-- go, so its segment toggles the switcher. The agent or the session can have
-- closed since the frame that was clicked.
local function click_segment(id, session_id)
  clicks[id] = clicks[id]
    or function(agent)
      local session, ref = sessions[session_id], refs[agent]
      if not session or not ref then
        makima.notify(CHAT_GONE, "warn")
      elseif agent == session.active_agent then
        makima.ui.action("tasks", { anchor = id })
      else
        makima.ui.focus_agent(ref)
      end
    end
  return clicks[id]
end

-- Puts {owner}'s {built} items into {batch}, scoped to {scope}, and clears
-- the ones it showed before, by {shown}, but no longer does.
local function stage(batch, shown, owner, built, scope)
  local now = {}
  for name, item in pairs(built) do
    local id = owner .. ID_SEPARATOR .. name
    item.scope = scope
    local action = items.ACTIONS[name]
    if action then
      item.on_click = click(id, action)
    elseif items.BREADCRUMB[name] then
      item.on_click = click_segment(id, owner)
    end
    batch[id] = item
    now[id] = true
  end
  for id in pairs(shown[owner] or {}) do
    if not now[id] then
      batch[id] = false
      clicks[id] = nil
    end
  end
  shown[owner] = next(now) and now or nil
end

local function stage_agent(batch, view)
  local ref = refs[view.agent]
  if ref then
    stage(batch, shown_agents, view.agent, items.agent_items(view, sessions[view.session_id]), { agent = ref })
  end
end

local function stage_session(batch, session)
  local id = session.session_id
  stage(batch, shown_sessions, id, items.session_items(session, agents, home), { session = id })
end

local function publish(batch)
  if next(batch) == nil then
    return
  end
  local ok, err = makima.ui.bar.update(batch)
  if not ok then
    makima.log.warn("bars: " .. tostring(err))
  end
end

local function on_session(view)
  local id = view.session_id
  local batch = {}
  if view.closed then
    sessions[id] = nil
    stage(batch, shown_sessions, id, {})
    for agent_id, agent in pairs(agents) do
      if agent.session_id == id then
        agents[agent_id] = nil
        refs[agent_id] = nil
        stage(batch, shown_agents, agent_id, {})
      end
    end
    return publish(batch)
  end
  local old = sessions[id]
  sessions[id] = view
  stage_session(batch, view)
  if not old or old.input_prefix ~= view.input_prefix or old.restoring ~= view.restoring then
    for _, agent in pairs(agents) do
      if agent.session_id == id then
        stage_agent(batch, agent)
      end
    end
  end
  publish(batch)
end

local function on_agent(view, handle)
  local id = view.agent
  local batch = {}
  local old = agents[id]
  if view.closed then
    agents[id] = nil
    refs[id] = nil
    stage(batch, shown_agents, id, {})
  else
    agents[id] = view
    refs[id] = handle and handle:ref() or refs[id]
    stage_agent(batch, view)
  end
  local session = sessions[view.session_id]
  -- What the breadcrumb and the count read of an agent.
  local seen = old
    and not view.closed
    and old.name == view.name
    and old.status == view.status
    and old.parent == view.parent
  if session and not seen then
    stage_session(batch, session)
  end
  publish(batch)
end

for _, view in ipairs(makima.ui.session_views() or {}) do
  sessions[view.session_id] = view
end
for _, entry in ipairs(makima.ui.agent_views() or {}) do
  agents[entry.view.agent] = entry.view
  refs[entry.view.agent] = entry.agent
end
local seed = {}
for _, agent in pairs(agents) do
  stage_agent(seed, agent)
end
for _, session in pairs(sessions) do
  stage_session(seed, session)
end
publish(seed)

makima.api.create_autocmd("SessionViewChanged", {
  callback = function(ev)
    on_session(ev.data)
  end,
})
makima.api.create_autocmd("AgentViewChanged", {
  callback = function(ev)
    on_agent(ev.data, ev.agent)
  end,
})
