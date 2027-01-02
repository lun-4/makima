-- /resend and Alt+R send the last model request again as it was, to the model
-- and with the settings the agent has now. The answer it got leaves the
-- context. When the model of the agent on screen changes, a notice points
-- here, but only while there is a request to send again.

local HINT_KEY = "resend"
local KEYMAP_NAME = "resend"
local NO_AGENT = "no agent target"
local BUSY = "the agent is busy or has queued messages"
local NO_REQUEST = "there is no request to send again"

-- What each chat shows and ran, by agent id: `model` is the one on screen,
-- `ran` the one its last turn started with, and `changed` stays set until the
-- user knows that the last request can go to another model.
local chats = {}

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
  wakes_agent = true,
  handler = handler,
})

makima.keymap.set(
  "n",
  "<M-r>",
  handler,
  { desc = "Send the last request again", wakes_agent = true, name = KEYMAP_NAME }
)

-- Shows the hint for a change of the model once the agent offers its last
-- request, and only if that one went to another model. An agent that was just
-- cancelled still settles, so AgentIdle asks again.
local function hint(agent, ctx)
  local id = agent:id()
  local chat = chats[id]
  if not chat or not chat.changed then
    return
  end
  local focused = makima.ui.focused_agent()
  if chat.model == chat.ran or not focused or focused:id() ~= id then
    chat.changed = false
    return
  end
  local status = agent:status(ctx)
  if status and status.resend_turn then
    chat.changed = false
    local key = makima.keymap.chord(KEYMAP_NAME)
    local command = key and string.format("/resend (%s)", key) or "/resend"
    makima.notify(command .. " sends the last request to " .. chat.model, "info", {
      key = HINT_KEY,
      session_id = chat.session,
    })
  end
end

for _, entry in ipairs(makima.ui.agent_views() or {}) do
  local view = entry.view
  chats[view.agent] = { model = view.model.id, session = view.session_id }
end

makima.api.create_autocmd("AgentViewChanged", {
  callback = function(ev, ctx)
    local view = ev.data
    local id, model = view.agent, view.model.id
    if view.closed then
      chats[id] = nil
      return
    end
    local chat = chats[id]
    if not chat then
      chats[id] = { model = model, session = view.session_id }
      return
    end
    -- Until a queued switch lands, the view names the model that still runs.
    if view.model.switch_queued or chat.model == model then
      return
    end
    chat.model, chat.changed = model, true
    if ev.agent then
      hint(ev.agent, ctx)
    end
  end,
})

makima.api.create_autocmd("TurnStart", {
  callback = function(ev)
    local chat = chats[ev.data.agent_id]
    if chat then
      chat.ran, chat.changed = (ev.data.selection or {}).model, false
    end
  end,
})

makima.api.create_autocmd("AgentIdle", {
  callback = function(ev, ctx)
    if ev.agent then
      hint(ev.agent, ctx)
    end
  end,
})
