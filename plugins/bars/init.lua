-- Fills makima's top and bottom bars from the frontend's views: the model,
-- settings, figures and mode of the chat on screen at the bottom, and the
-- badge, tasks hint, notices, permission and working directory of its
-- session on top.
--
-- It keeps items for every chat and session, scoped to them, so the bars
-- follow focus without a round trip. Each view event publishes its changes
-- as one `makima.ui.bar.update` batch. Disable it to replace the bars.

local items = require("bars_items")

local ID_SEPARATOR = "/"

local home = makima.uv.os_homedir()
-- Views by session id, and `{ view, ref }` by agent id.
local sessions = {}
local agents = {}
-- The item ids shown for each session or agent id.
local shown = {}
local clicks = {}

local function click(id, action)
  clicks[id] = clicks[id] or function()
    makima.ui.action(action, { anchor = id })
  end
  return clicks[id]
end

-- Puts {owner}'s {built} items into {batch}, scoped to {scope}, and clears
-- the ones it showed before but no longer does.
local function stage(batch, owner, built, scope)
  local now = {}
  for name, item in pairs(built) do
    local id = owner .. ID_SEPARATOR .. name
    item.scope = scope
    local action = items.ACTIONS[name]
    if action then
      item.on_click = click(id, action)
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

local function stage_agent(batch, agent)
  if agent.ref then
    local view = agent.view
    stage(batch, view.agent, items.agent_items(view, sessions[view.session_id]), { agent = agent.ref })
  end
end

local function stage_session(batch, session)
  local active = agents[session.active_agent]
  local built = items.session_items(session, active and active.view, home)
  stage(batch, session.session_id, built, { session = session.session_id })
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
    stage(batch, id, {})
    for agent_id, agent in pairs(agents) do
      if agent.view.session_id == id then
        agents[agent_id] = nil
        stage(batch, agent_id, {})
      end
    end
    return publish(batch)
  end
  local old = sessions[id]
  sessions[id] = view
  stage_session(batch, view)
  if not old or old.input_prefix ~= view.input_prefix or old.restoring ~= view.restoring then
    for _, agent in pairs(agents) do
      if agent.view.session_id == id then
        stage_agent(batch, agent)
      end
    end
  end
  publish(batch)
end

local function on_agent(view, handle)
  local id = view.agent
  local batch = {}
  if view.closed then
    agents[id] = nil
    stage(batch, id, {})
    return publish(batch)
  end
  local agent = agents[id] or {}
  agent.view = view
  agent.ref = handle and handle:ref() or agent.ref
  agents[id] = agent
  stage_agent(batch, agent)
  local session = sessions[view.session_id]
  if session and session.active_agent == id then
    stage_session(batch, session)
  end
  publish(batch)
end

for _, view in ipairs(makima.ui.session_views() or {}) do
  sessions[view.session_id] = view
end
for _, entry in ipairs(makima.ui.agent_views() or {}) do
  agents[entry.view.agent] = { view = entry.view, ref = entry.agent }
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
