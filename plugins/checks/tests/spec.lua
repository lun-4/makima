local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has

local CWD = "/work"
local AGENT, SESSION = "a1", "s1"
local FAILED = "error[E0308]"

local options, handlers, jobs, stopped, joined, notified, sleeps, busy

makima.api.register_options = function()
  return options
end
makima.api.create_autocmd = function(event, spec)
  handlers[event] = spec.callback
end
makima.ui.session_view = function()
  return { cwd = CWD }
end
makima.async.sleep = function(ms)
  sleeps = sleeps + 1
  local during = handlers["sleep" .. sleeps]
  if during then
    during()
  end
  return ms
end
makima.defer_fn = function(callback)
  local timer = { fire = callback }
  function timer:stop() end
  return timer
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
  handlers, jobs, stopped, joined, notified, sleeps, busy = {}, {}, {}, {}, {}, 0, true
  load_plugin()
end

local function done(path, overrides)
  local data = { tool = "edit", agent_id = AGENT, session_id = SESSION, input = { path = path or "/work/src/main.rs" } }
  for key, value in pairs(overrides or {}) do
    data[key] = value
  end
  handlers.ToolDone({ data = data, agent = agent }, {})
end

-- Ends job {id} with {code} at the {nth} sleep of the callback.
local function exit_at(nth, id, code, line)
  handlers["sleep" .. nth] = function()
    if line then
      jobs[id].opts.on_stderr(id, line)
    end
    jobs[id].opts.on_exit(id, code)
  end
end

case("a_check_that_passes_says_nothing", function()
  setup()
  exit_at(2, 1, 0, "warning: unused")
  done()
  eq(jobs[1].opts.cwd, CWD)
  eq(#joined + #notified, 0)
end)

case("a_failure_joins_the_running_turn", function()
  setup()
  exit_at(2, 1, 101, FAILED)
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
  exit_at(2, 1, 1, FAILED)
  done()
  eq(#notified, 1)
  eq(notified[1].opts.session, SESSION)
  eq(notified[1].opts.wake, true)
end)

case("a_check_that_outlasts_the_callback_reports_to_the_session", function()
  setup()
  done()
  eq(#joined + #notified, 0)
  jobs[1].opts.on_exit(1, 1)
  eq(#notified, 1)
end)

case("edits_that_arrive_together_share_one_check", function()
  setup()
  handlers.sleep1 = function()
    exit_at(3, 1, 1, FAILED)
    done("/work/src/lib.rs")
  end
  done()
  eq(#jobs, 1)
  eq(#joined, 1)
end)

case("a_newer_edit_starts_the_check_over", function()
  setup()
  handlers.sleep2 = function()
    exit_at(4, 2, 0)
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
  handlers.sleep2 = function()
    handlers.TurnEnd({ data = { agent_id = "other", status = "cancelled" } })
    eq(#stopped, 0)
    handlers.TurnEnd({ data = { agent_id = AGENT, status = "cancelled" } })
    jobs[1].opts.on_exit(1, 137)
  end
  done()
  eq(stopped[1], 1)
  eq(#joined + #notified, 0)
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
  exit_at(2, 1, 0)
  done("src/main.rs")
  eq(#jobs, 1)
end)

case("a_long_output_is_cut", function()
  setup()
  handlers.sleep2 = function()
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
