local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local AGENT, CHILD = "a1", "a2"
local SESSION, OTHER_SESSION = "s1", "s2"
local START_DELAY_MS = 30000

local sysname, options, handlers, now, timer, jobs, stopped, warnings

makima.uv.os_uname = function()
  return { sysname = sysname }
end
makima.api.register_options = function()
  return options
end
makima.api.create_autocmd = function(events, spec)
  for _, event in ipairs(type(events) == "table" and events or { events }) do
    handlers[event] = spec.callback
  end
end
makima.defer_fn = function(callback, ms)
  timer = { callback = callback, due = now + ms }
  function timer:stop()
    timer = nil
  end
  return timer
end
makima.fn.jobstart = function(command, opts)
  jobs[#jobs + 1] = { command = command, on_exit = opts.on_exit, owner = opts.owner }
  return #jobs
end
makima.fn.jobstop = function(id)
  stopped[#stopped + 1] = id
end
makima.log.warn = function(message)
  warnings[#warnings + 1] = message
end

local function setup(system, display)
  sysname, options = system or "Linux", { display = display or false }
  handlers, now, timer, jobs, stopped, warnings = {}, 0, nil, {}, {}, {}
  load_plugin()
end

local function start(agent, session)
  handlers.TurnStart({ data = { agent_id = agent, session_id = session or SESSION } })
end

local function idle(agent)
  handlers.AgentIdle({ data = { agent_id = agent, session_id = SESSION } })
end

local function tool(agent)
  handlers.ToolStart({ data = { agent_id = agent, session_id = SESSION } })
end

local function status(session, value)
  handlers.SessionStatusChanged({ data = { session_id = session, status = value } })
end

local function advance(ms)
  now = now + ms
  if timer and timer.due <= now then
    local callback = timer.callback
    timer = nil
    callback()
  end
end

local function wait_out_delay()
  advance(START_DELAY_MS)
end

case("a_short_turn_starts_no_process", function()
  setup()
  start(AGENT)
  idle(AGENT)
  eq(timer, nil)
  eq(#jobs, 0)
end)

case("the_process_starts_thirty_seconds_into_a_turn", function()
  setup()
  start(AGENT)
  advance(START_DELAY_MS - 1)
  eq(#jobs, 0)
  advance(1)
  eq(#jobs, 1)
end)

case("held_until_the_last_agent_is_idle", function()
  setup()
  start(AGENT)
  wait_out_delay()
  start(CHILD)
  eq(#jobs, 1)
  eq(jobs[1].owner, "plugin")
  idle(CHILD)
  eq(#stopped, 0)
  idle(AGENT)
  eq(table.concat(stopped, ","), "1")
end)

case("a_closed_agent_does_not_hold_on", function()
  setup()
  start(AGENT)
  wait_out_delay()
  handlers.AgentClosed({ data = { agent_id = AGENT, session_id = SESSION } })
  eq(table.concat(stopped, ","), "1")
end)

case("waiting_for_the_user_lets_the_machine_sleep", function()
  setup()
  start(AGENT)
  wait_out_delay()
  status(SESSION, "needs_input")
  eq(table.concat(stopped, ","), "1")
  status(SESSION, "working")
  wait_out_delay()
  eq(#jobs, 2)
  start(CHILD, OTHER_SESSION)
  status(SESSION, "needs_input")
  eq(#stopped, 1, "the other session still works")
end)

case("a_turn_ends_the_wait_without_a_status", function()
  setup()
  start(AGENT)
  wait_out_delay()
  status(SESSION, "needs_input")
  start(AGENT)
  wait_out_delay()
  eq(#jobs, 2)
end)

case("another_agent_does_not_end_the_wait", function()
  setup()
  start(AGENT)
  status(SESSION, "needs_input")
  start(CHILD)
  tool(CHILD)
  idle(CHILD)
  wait_out_delay()
  eq(#jobs, 0)
end)

case("a_tool_ends_the_wait_without_a_status", function()
  setup()
  start(AGENT)
  wait_out_delay()
  status(SESSION, "needs_input")
  tool(AGENT)
  wait_out_delay()
  eq(#jobs, 2)
end)

case("resting_ends_the_wait", function()
  setup()
  start(AGENT)
  wait_out_delay()
  status(SESSION, "needs_input")
  idle(AGENT)
  start(AGENT)
  wait_out_delay()
  eq(#jobs, 2)
end)

case("the_wait_lasts_while_an_agent_of_the_session_works", function()
  setup()
  start(AGENT)
  start(CHILD)
  status(SESSION, "needs_input")
  idle(CHILD)
  wait_out_delay()
  eq(#jobs, 0)
end)

case("a_refusal_is_logged_once", function()
  setup()
  start(AGENT)
  wait_out_delay()
  jobs[1].on_exit(1, 127)
  eq(#warnings, 1)
  idle(AGENT)
  start(AGENT)
  eq(timer, nil)
end)

case("the_exit_of_a_stopped_process_is_no_refusal", function()
  setup()
  start(AGENT)
  wait_out_delay()
  idle(AGENT)
  jobs[1].on_exit(1, 1)
  eq(#warnings, 0)
  start(AGENT)
  eq(timer ~= nil, true)
end)

case("display_is_asked_for_only_when_configured", function()
  for system, texts in pairs({
    Linux = { "--what=sleep ", "--what=idle:sleep " },
    Darwin = { "caffeinate -i ", "caffeinate -di " },
    Windows_NT = { "'0x80000001'", "'0x80000003'" },
  }) do
    for index, display in ipairs({ false, true }) do
      setup(system, display)
      start(AGENT)
      wait_out_delay()
      local command = jobs[1].command
      eq(command[#command]:find(texts[index], 1, true) ~= nil, true, system)
    end
  end
end)

case("the_process_ends_with_makima", function()
  for system, text in pairs({
    Linux = ' tail --pid="$PPID" ',
    Darwin = ' -w "$PPID"',
    Windows_NT = "Wait-Process -Id $makima",
  }) do
    setup(system)
    start(AGENT)
    wait_out_delay()
    local command = jobs[1].command
    eq(command[#command]:find(text, 1, true) ~= nil, true, system)
  end
end)

case("an_unknown_system_is_left_alone", function()
  setup("FreeBSD")
  eq(next(handlers), nil)
end)

th.report()
