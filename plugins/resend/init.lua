-- /resend and Alt+R send the last model request again as it was, to the model
-- and with the settings the agent has now. The answer it got leaves the
-- context. When the model of the agent on screen changes, a notice points
-- here, but only while there is a request to send again.

local HINT_KEY = "resend"
local NO_AGENT = "no agent target"
local BUSY = "the agent is busy or has queued messages"
local NO_REQUEST = "there is no request to send again"

-- The model each chat shows, by agent id.
local models = {}

local function resend(ctx)
  if not ctx then
    return nil, NO_AGENT
  end
  local agent, err = ctx:agent()
  if not agent then
    return nil, err
  end
  local status, status_err = agent:status(ctx)
  if not status then
    return nil, status_err
  end
  if not status.resend_turn then
    return nil, (status.status == "working" or status.queued > 0) and BUSY or NO_REQUEST
  end
  return agent:resend(ctx, status.resend_turn)
end

local function handler(_, ctx)
  local turn, err = resend(ctx)
  if not turn then
    makima.notify("Resend: " .. tostring(err))
  end
end

makima.api.register_command({
  name = "/resend",
  description = "Send the last request again with the current model and options",
  tui_only = true,
  handler = handler,
})

makima.keymap.set("n", "<M-r>", handler, { desc = "Send the last request again" })

for _, entry in ipairs(makima.ui.agent_views() or {}) do
  models[entry.view.agent] = entry.view.model.id
end

makima.api.create_autocmd("AgentViewChanged", {
  callback = function(ev, ctx)
    local view = ev.data
    local id, model = view.agent, view.model.id
    if view.closed then
      models[id] = nil
      return
    end
    -- Until a queued switch lands, the view names the model that still runs.
    if view.model.switch_queued or models[id] == model then
      return
    end
    local changed = models[id] ~= nil
    models[id] = model
    local focused = makima.ui.focused_agent()
    if not changed or not ev.agent or not focused or focused:id() ~= id then
      return
    end
    local status = ev.agent:status(ctx)
    if status and status.resend_turn then
      makima.notify("/resend (Alt+R) sends the last request to " .. model, "info", {
        key = HINT_KEY,
        session_id = view.session_id,
      })
    end
  end,
})
