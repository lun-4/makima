local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has

local CWD = "/work"
local SERVER_CWD = "/server"
local SESSION_CWD = "/session"
local AGENT, SESSION = "a1", "s1"
local TURN, LATER_TURN = "t1", "t2"
local FAILED = "error[E0308]"
local CANCELLED = "cancelled"
local PAST_A_MINUTE_MS = 61000

local options, handlers, jobs, stopped, joined, notified, sleeps, waits, timers, busy, turn, timed_out, now

makima.api.register_options = function()
  return options
end
makima.api.create_autocmd = function(event, spec)
  handlers[event] = spec.callback
end
-- Like ACP: no interactive view, and a server that runs somewhere else.
makima.ui.session_view = function() end
makima.uv.cwd = function()
  return SERVER_CWD
end
makima.async.sleep = function(ms)
  sleeps = sleeps + 1
  local during = handlers["sleep" .. sleeps]
  if during then
    during()
  end
  return ms
end
-- What the {nth} wait does runs in handlers["wait" .. nth]. A wait that nothing resumes ends by its timer.
makima.async.await = function(_, fn)
  waits = waits + 1
  local resumed = false
  fn(function()
    resumed = true
  end)
  local during = handlers["wait" .. waits]
  if during then
    during()
  end
  if not resumed then
    timed_out = true
    timers[#timers].fire()
  end
  eq(resumed, true)
end
makima.defer_fn = function(callback, ms)
  local timer = { fire = callback, due = now + ms }
  function timer:stop()
    self.due = nil
  end
  timers[#timers + 1] = timer
  return timer
end

-- Lets {ms} pass, and fires the timers that are due by then.
local function elapse(ms)
  now = now + ms
  for _, timer in ipairs(timers) do
    if timer.due and timer.due <= now then
      timer.due = nil
      timer.fire()
    end
  end
end
makima.fn.jobstart = function(command, opts)
  jobs[#jobs + 1] = { command = command, opts = opts }
  return #jobs
end
makima.fn.jobstop = function(id)
  stopped[#stopped + 1] = id
end
makima.session.notify = function(text, opts)
  notified[#notified + 1] = { text = text, opts = opts }
  return true
end

local agent = {
  status = function()
    return { active_turn = turn }
  end,
  send = function(_, _, text, opts)
    eq(opts.when, "join")
    eq(opts.existing_only, true)
    if not busy then
      return nil, "busy"
    end
    joined[#joined + 1] = text
    return {}
  end,
}

local function setup(extensions)
  options = { command = "cargo check -q", extensions = extensions or "", timeout_secs = 300 }
  handlers, jobs, stopped, joined, notified, timers = {}, {}, {}, {}, {}, {}
  sleeps, waits, busy, turn, timed_out, now = 0, 0, true, TURN, false, 0
  load_plugin()
end

local function done(path, overrides)
  local data =
    { tool = "edit", agent_id = AGENT, session_id = SESSION, cwd = CWD, input = { path = path or "/work/src/main.rs" } }
  for key, value in pairs(overrides or {}) do
    data[key] = value
  end
  handlers.ToolDone({ data = data, agent = agent }, {})
end

local function turn_end(turn_id, status)
  handlers.TurnEnd({ data = { agent_id = AGENT, turn_id = turn_id, status = status } })
end

-- Ends job {id} with {code} during the {nth} wait for a check.
local function exit_at(nth, id, code, line)
  handlers["wait" .. nth] = function()
    if line then
      jobs[id].opts.on_stderr(id, line)
    end
    jobs[id].opts.on_exit(id, code)
  end
end

case("a_check_that_passes_says_nothing", function()
  setup()
  exit_at(1, 1, 0, "warning: unused")
  done()
  eq(jobs[1].opts.cwd, CWD)
  eq(#joined + #notified, 0)
end)

case("a_failure_joins_the_running_turn", function()
  setup()
  exit_at(1, 1, 101, FAILED)
  done()
  eq(#joined, 1)
  eq(#notified, 0)
  has(joined[1], "cargo check -q")
  has(joined[1], "exit code 101")
  has(joined[1], FAILED)
end)

case("a_failure_after_the_turn_wakes_the_session", function()
  setup()
  busy = false
  exit_at(1, 1, 1, FAILED)
  done()
  eq(#notified, 1)
  eq(notified[1].opts.session, SESSION)
  eq(notified[1].opts.wake, true)
end)

-- A subagent has no mailbox of its own, so what goes to the session never reaches it.
case("a_check_that_takes_over_a_minute_still_joins_the_turn_of_its_agent", function()
  setup()
  handlers.wait1 = function()
    elapse(PAST_A_MINUTE_MS)
    jobs[1].opts.on_stderr(1, FAILED)
    jobs[1].opts.on_exit(1, 1)
  end
  done()
  eq(#notified, 0)
  eq(#joined, 1)
  has(joined[1], FAILED)
end)

case("edits_that_arrive_together_share_one_check", function()
  setup()
  handlers.sleep1 = function()
    exit_at(1, 1, 1, FAILED)
    done("/work/src/lib.rs")
  end
  done()
  eq(#jobs, 1)
  eq(#joined, 1)
end)

case("a_newer_edit_starts_the_check_over", function()
  setup()
  handlers.wait1 = function()
    exit_at(2, 2, 0)
    done("/work/src/lib.rs")
    jobs[1].opts.on_exit(1, 137)
  end
  done()
  eq(#jobs, 2)
  eq(stopped[1], 1)
  eq(#joined + #notified, 0, "the check that was stopped did not fail")
end)

case("a_cancelled_turn_stops_its_check", function()
  setup()
  handlers.wait1 = function()
    turn_end(TURN, "completed")
    turn_end("t0", CANCELLED)
    eq(#stopped, 0)
    turn_end(TURN, CANCELLED)
    jobs[1].opts.on_exit(1, 137)
  end
  done()
  eq(stopped[1], 1)
  eq(#joined + #notified, 0)
end)

case("cancelling_the_next_turn_leaves_the_check_of_the_one_before", function()
  setup()
  handlers.wait1 = function()
    turn_end(TURN, "completed")
    busy, turn = false, LATER_TURN
    turn_end(LATER_TURN, CANCELLED)
    eq(#stopped, 0)
    jobs[1].opts.on_exit(1, 1)
  end
  done()
  eq(#notified, 1)
end)

case("the_exit_resumes_the_wait_at_once", function()
  setup()
  exit_at(1, 1, 1, FAILED)
  done()
  eq(timed_out, false)
  eq(#joined, 1)
end)

case("only_files_that_the_check_is_about_start_it", function()
  setup("rs, toml")
  handlers.sleep1 = function()
    error("no check")
  end
  done("/work/README.md")
  done("/elsewhere/main.rs")
  done("/work-other/main.rs")
  done(nil, { is_error = true })
  done(nil, { tool = "read" })
  eq(#jobs, 0)
  handlers.sleep1, sleeps = nil, 0
  exit_at(1, 1, 0)
  done("src/main.rs")
  eq(#jobs, 1)
end)

case("relative_paths_count_from_the_working_directory", function()
  setup("rs")
  handlers.sleep1 = function()
    error("no check")
  end
  done("../sibling/lib.rs")
  done("src/../../sibling/lib.rs")
  done("/work/src/../../sibling/lib.rs")
  eq(#jobs, 0)
  handlers.sleep1, sleeps = nil, 0
  exit_at(1, 1, 0)
  done("src/../lib.rs")
  eq(#jobs, 1)
end)

case("an_edit_that_names_its_file_file_path_is_checked", function()
  setup("rs")
  exit_at(1, 1, 0)
  done(nil, { input = { file_path = "src/main.rs" } })
  eq(#jobs, 1)
end)

case("the_check_runs_in_the_directory_of_the_agent_and_not_of_the_process", function()
  setup()
  exit_at(1, 1, 0)
  exit_at(2, 2, 0)
  done("src/main.rs", { cwd = SESSION_CWD })
  done("/session/src/main.rs", { cwd = SESSION_CWD })
  eq(#jobs, 2)
  eq(jobs[1].opts.cwd, SESSION_CWD)
  eq(jobs[2].opts.cwd, SESSION_CWD)
end)

case("a_long_output_is_cut", function()
  setup()
  handlers.wait1 = function()
    for i = 1, 100 do
      jobs[1].opts.on_stdout(1, "line " .. i)
    end
    jobs[1].opts.on_exit(1, 1)
  end
  done()
  has(joined[1], "line 60\n[40 more lines]")
end)

case("without_a_command_nothing_is_watched", function()
  setup()
  options, handlers = { extensions = "" }, {}
  load_plugin()
  eq(next(handlers), nil)
end)
