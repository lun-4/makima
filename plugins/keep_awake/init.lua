-- Keeps the machine awake while agents work. A long turn looks like an idle
-- machine: nobody types, so the system suspends and the running request dies.
--
-- The system is asked by a small process of its own that lives as long as the
-- work does. It also ends when makima does, however makima ends. It starts
-- only after a while, so short turns never start one. A session that waits for
-- the user does not count as work, or a question asked at night would keep a
-- laptop on until the battery is empty.
--
-- Only makima's TUI says that a session waits for the user
-- (`SessionStatusChanged`): a worker keeps that to itself, and no other event
-- or call of the Lua API tells it. So a ukai thread that asks while no makima
-- has it open keeps the machine awake until its agents rest. See
-- https://github.com/lun-4/makima/issues/623.

-- Shorter than the shortest sleep timer the systems offer, one minute.
local START_DELAY_MS = 30000
local NEEDS_INPUT = "needs_input"

local options = makima.api.register_options({
  display = {
    default = false,
    desc = "Keep the screen on too while agents work. A Linux desktop may blank it all the same.",
  },
})

-- The flags are ES_CONTINUOUS | ES_SYSTEM_REQUIRED, and ES_DISPLAY_REQUIRED for
-- the screen. They hold for as long as the thread that set them lives.
local WINDOWS_SCRIPT = [[
$ErrorActionPreference = 'Stop'
$power = Add-Type -PassThru -Namespace Makima -Name Power -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
if ($power::SetThreadExecutionState([uint32]'%s') -eq 0) { exit 1 }
$makima = (Get-CimInstance Win32_Process -Filter ('ProcessId=' + $PID)).ParentProcessId
Wait-Process -Id $makima
]]

-- `$PPID` is makima, which starts the shell itself.
local COMMANDS = {
  Windows_NT = function(display)
    local script = WINDOWS_SCRIPT:format(display and "0x80000003" or "0x80000001")
    return { "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script }
  end,
  Darwin = function(display)
    return { "sh", "-c", "exec caffeinate " .. (display and "-di" or "-i") .. ' -w "$PPID"' }
  end,
  Linux = function(display)
    local what = display and "idle:sleep" or "sleep"
    return {
      "sh",
      "-c",
      "exec systemd-inhibit --what="
        .. what
        .. " --who=makima --why='An agent is working' --mode=block tail --pid=\"$PPID\" -f /dev/null",
    }
  end,
}

local command = COMMANDS[makima.uv.os_uname().sysname]
if not command then
  return
end

-- The session of each agent at work, by agent id.
local working = {}
-- The sessions that wait for the user, until they work again or rest.
local waiting = {}
local timer, job
-- Set once the system refused, so that not every turn tries again.
local unavailable = false

local function give_up(reason)
  unavailable = true
  makima.log.warn("cannot keep the machine awake: " .. reason)
end

local function hold()
  timer = nil
  local id, err = makima.fn.jobstart(command(options.display), {
    owner = "plugin",
    on_exit = function(id, code)
      if id == job then
        job = nil
        give_up("the process ended with code " .. tostring(code))
      end
    end,
  })
  if id then
    job = id
  else
    give_up(err)
  end
end

local function release()
  if timer then
    timer:stop()
    timer = nil
  end
  if job then
    local id = job
    job = nil
    makima.fn.jobstop(id)
  end
end

local function is_busy()
  for _, session in pairs(working) do
    if not waiting[session] then
      return true
    end
  end
  return false
end

local function update()
  if not is_busy() then
    release()
  elseif not (timer or job or unavailable) then
    timer = makima.defer_fn(hold, START_DELAY_MS)
  end
end

local function works(session, except)
  for agent, other in pairs(working) do
    if other == session and agent ~= except then
      return true
    end
  end
  return false
end

-- A session that works again no longer waits, even when no
-- `SessionStatusChanged` says so: the question may have been answered
-- elsewhere, or in a tab that lost focus. Only an agent that works alone shows
-- it: beside others, any of them may be the one that asks.
local function resume(ev)
  if not works(ev.data.session_id, ev.data.agent_id) then
    waiting[ev.data.session_id] = nil
  end
  update()
end

makima.api.create_autocmd("TurnStart", {
  callback = function(ev)
    working[ev.data.agent_id] = ev.data.session_id
    resume(ev)
  end,
})

makima.api.create_autocmd({ "ToolStart", "CompactionStarted" }, { callback = resume })

makima.api.create_autocmd({ "AgentIdle", "AgentClosed" }, {
  callback = function(ev)
    working[ev.data.agent_id] = nil
    if not works(ev.data.session_id) then
      waiting[ev.data.session_id] = nil
    end
    update()
  end,
})

makima.api.create_autocmd("SessionStatusChanged", {
  callback = function(ev)
    waiting[ev.data.session_id] = ev.data.status == NEEDS_INPUT or nil
    update()
  end,
})
