local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has

local AGENT, OTHER = "agent", "other-agent"
local TURN = "turn"
local OLD, NEW = "fixture/old", "fixture/new"
local GONE = "the request is gone"

-- Loads the plugin next to an agent with `status`, runs {body} with what the
-- plugin registered, and returns the turns it sent again and its notices.
-- `views` are open when the plugin loads.
local function with_plugin(status, views, body)
  local api, keymap, ui = makima.api, makima.keymap, makima.ui
  local register_command, set, create_autocmd = api.register_command, keymap.set, api.create_autocmd
  local agent_views, focused_agent = ui.agent_views, ui.focused_agent
  local plugin, resent, notices = {}, {}, {}
  local agent = {
    id = function()
      return AGENT
    end,
    status = function()
      return status
    end,
    resend = function(_, _, turn)
      if turn ~= TURN then
        return nil, GONE
      end
      resent[#resent + 1] = turn
      return {}
    end,
  }
  local ctx = {
    agent = function()
      return agent
    end,
  }
  api.register_command = function(spec)
    plugin.command = function()
      spec.handler({}, ctx)
    end
  end
  keymap.set = function(_, _, handler)
    plugin.key = function()
      handler(nil, ctx)
    end
  end
  local on = {}
  api.create_autocmd = function(event, opts)
    on[event] = opts.callback
  end
  local function fire(event, data)
    if on[event] then
      on[event]({ data = data, agent = agent }, ctx)
    end
  end
  function plugin.show(view)
    fire("AgentViewChanged", view)
  end
  function plugin.start(model)
    fire("TurnStart", { agent_id = AGENT, selection = { model = model } })
  end
  function plugin.idle()
    fire("AgentIdle", { agent_id = AGENT })
  end
  ui.agent_views = function()
    return views
  end
  ui.focused_agent = function()
    return agent
  end
  makima.set_notify_handler(function(text)
    notices[#notices + 1] = text
  end)
  local ok, err = pcall(function()
    load_plugin()
    body(plugin)
  end)
  makima.set_notify_handler(nil)
  api.register_command, keymap.set, api.create_autocmd = register_command, set, create_autocmd
  ui.agent_views, ui.focused_agent = agent_views, focused_agent
  assert(ok, tostring(err))
  return resent, notices
end

local function idle(turn)
  return { status = "idle", queued = 0, resend_turn = turn }
end

local function view(model, fields)
  local shown = { agent = AGENT, session_id = "session", model = { id = model, switch_queued = false } }
  for key, value in pairs(fields or {}) do
    shown[key] = value
  end
  return shown
end

case("the_command_and_the_key_send_the_turn_the_agent_offers", function()
  local resent, notices = with_plugin(idle(TURN), nil, function(plugin)
    plugin.command()
    plugin.key()
  end)
  eq(#resent, 2)
  eq(#notices, 0)
end)

case("a_refusal_is_a_notice_that_says_why", function()
  local refusals = {
    { { status = "working", queued = 0 }, "busy" },
    { { status = "idle", queued = 1 }, "queued" },
    { idle(nil), "no request" },
    { idle("another turn"), GONE },
  }
  for _, refusal in ipairs(refusals) do
    local status, reason = refusal[1], refusal[2]
    local resent, notices = with_plugin(status, nil, function(plugin)
      plugin.command()
    end)
    eq(#resent, 0)
    eq(#notices, 1)
    has(notices[1], reason)
  end
end)

case("a_model_change_points_to_the_command_once", function()
  local _, notices = with_plugin(idle(TURN), nil, function(plugin)
    plugin.show(view(OLD))
    plugin.show(view(NEW))
    plugin.show(view(NEW))
  end)
  eq(#notices, 1)
  has(notices[1], "/resend")
  has(notices[1], NEW)
end)

case("the_hint_names_the_key_of_the_command_or_none", function()
  local chord = makima.keymap.chord
  local moved = "Alt+S"
  local shown = {}
  for _, key in ipairs({ moved, false }) do
    makima.keymap.chord = function(name)
      return name == "resend" and key or nil
    end
    local _, notices = with_plugin(idle(TURN), nil, function(plugin)
      plugin.show(view(OLD))
      plugin.show(view(NEW))
    end)
    shown[#shown + 1] = notices[1]
  end
  makima.keymap.chord = chord
  has(shown[1], "/resend (" .. moved .. ")")
  eq(string.find(shown[2], "(", 1, true), nil, "a command without a key names none")
end)

case("a_reload_keeps_the_models_on_screen", function()
  local _, notices = with_plugin(idle(TURN), { { view = view(OLD) } }, function(plugin)
    plugin.show(view(OLD))
    plugin.show(view(NEW))
  end)
  eq(#notices, 1)
end)

case("a_queued_switch_points_to_the_command_when_it_lands", function()
  local _, notices = with_plugin(idle(TURN), { { view = view(OLD) } }, function(plugin)
    plugin.show(view(OLD, { model = { id = OLD, switch_queued = true } }))
    plugin.show(view(NEW))
  end)
  eq(#notices, 1)
end)

case("a_change_during_a_cancelled_turn_points_to_the_command_once_it_settled", function()
  local status = { status = "idle", queued = 0 }
  local _, notices = with_plugin(status, { { view = view(OLD) } }, function(plugin)
    plugin.start(OLD)
    plugin.show(view(OLD, { model = { id = OLD, switch_queued = true } }))
    plugin.show(view(NEW))
    status.resend_turn = TURN
    plugin.idle()
    plugin.show(view(NEW))
    plugin.idle()
  end)
  eq(#notices, 1)
  has(notices[1], NEW)
end)

-- The view of a new model can come before or after the turn it starts.
case("no_hint_after_a_turn_that_ran_on_the_new_model", function()
  for _, view_first in ipairs({ true, false }) do
    local status = idle(nil)
    local _, notices = with_plugin(status, { { view = view(OLD) } }, function(plugin)
      if view_first then
        plugin.show(view(NEW))
      end
      plugin.start(NEW)
      if not view_first then
        plugin.show(view(NEW))
      end
      status.resend_turn = TURN
      plugin.idle()
    end)
    eq(#notices, 0)
  end
end)

case("no_hint_without_a_request_to_send_or_for_another_chat", function()
  local _, without_request = with_plugin(idle(nil), { { view = view(OLD) } }, function(plugin)
    plugin.show(view(NEW))
  end)
  eq(#without_request, 0)
  local other = { { view = view(OLD, { agent = OTHER }) } }
  local _, another_chat = with_plugin(idle(TURN), other, function(plugin)
    plugin.show(view(NEW, { agent = OTHER }))
  end)
  eq(#another_chat, 0)
end)

case("a_closed_chat_is_forgotten", function()
  local _, notices = with_plugin(idle(TURN), { { view = view(OLD) } }, function(plugin)
    plugin.show(view(OLD, { closed = true }))
    plugin.show(view(NEW))
  end)
  eq(#notices, 0)
end)

th.report()
