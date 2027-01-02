-- Runs the user's check, like `cargo check -q`, after the agent changed a file,
-- and shows the model what it says only when it fails.
--
-- The edit does not wait for the check: a build can take minutes, and the edit
-- is done anyway. Every edit starts the check over, so what the model reads
-- is about the files as they are now and not about a change it was halfway
-- through. The failure joins the running turn. When there is none any more, it
-- starts one.

local FILE_TOOLS = { write = true, edit = true, multiedit = true, edit_lines = true, insert_lines = true }
-- Edits of one step arrive together, and need one check.
local SETTLE_MS = 500
local MAX_LINES = 60
local MAX_BYTES = 6000
local MAX_LINE_BYTES = 1000
local CANCELLED = "cancelled"
local CHECK_DONE = "CheckDone"

local options = makima.api.register_options({
  command = {
    type = "string",
    desc = "Shell command to run in the working directory after the agent changes a file there. A nonzero exit code is a failure. Unset: no checks.",
  },
  extensions = {
    default = "",
    desc = "Run it only after changes to files with one of these extensions, separated by commas, like `rs,toml`. Empty: any file.",
  },
  timeout_secs = {
    default = 300,
    min = 1,
    desc = "Stop the command after this many seconds. A check that was stopped says nothing.",
  },
})

if not options.command then
  return
end

local extensions = {}
for extension in options.extensions:gmatch("[^%s,.]+") do
  extensions[extension] = true
end

-- The latest check of each working directory, by path.
local checks = {}

-- Resumes the callback that waits for the check, if one still does.
local function wake(check)
  local resume = check.resume
  check.resume = nil
  if resume then
    resume()
  end
  return resume ~= nil
end

local function stop(check)
  check.stale = true
  wake(check)
  if check.timer then
    check.timer:stop()
  end
  if check.job then
    makima.fn.jobstop(check.job)
  end
end

local function keep_line(check, line)
  check.line_count = check.line_count + 1
  check.bytes = check.bytes + #line + 1
  if check.line_count <= MAX_LINES and check.bytes <= MAX_BYTES then
    check.lines[check.line_count] = line
  end
end

local function report(check, code)
  local text = "[check] `"
    .. options.command
    .. "`, which the user set up to run after file changes, failed with exit code "
    .. code
    .. ":\n"
    .. table.concat(check.lines, "\n")
  local left_out = check.line_count - #check.lines
  if left_out > 0 then
    text = text .. "\n[" .. left_out .. " more lines]"
  end
  return text
end

-- Reports to the session, for its next turn.
local function notify(check)
  local ok, err = makima.session.notify(check.failure, { session = check.session, wake = true })
  if not ok then
    makima.log.warn("could not report a failed check: " .. tostring(err))
  end
end

local function start(check)
  local function keep(_, line)
    keep_line(check, line)
  end
  local job, err = makima.fn.jobstart(options.command, {
    owner = "plugin",
    cwd = check.cwd,
    max_line_bytes = MAX_LINE_BYTES,
    on_stdout = keep,
    on_stderr = keep,
    on_exit = function(_, code)
      check.job = nil
      check.done = true
      check.timer:stop()
      if check.stale then
        return
      end
      if code ~= 0 then
        check.failure = report(check, code)
      end
      if not wake(check) and check.failure then
        notify(check)
      end
      makima.api.exec_autocmds(CHECK_DONE, { data = { session_id = check.session, cwd = check.cwd, code = code } })
    end,
  })
  if not job then
    check.done = true
    makima.log.warn("could not start the check: " .. err)
    return
  end
  check.job = job
  check.timer = makima.defer_fn(function()
    makima.log.warn("the check took longer than " .. options.timeout_secs .. "s: " .. options.command)
    stop(check)
  end, options.timeout_secs * 1000)
end

local function is_absolute(path)
  return path:match("^[/\\~]") ~= nil or path:match("^%a:") ~= nil
end

local function is_checked(path, cwd)
  local full = makima.fs.normalize(is_absolute(path) and path or makima.fs.joinpath(cwd, path))
  local relative = makima.fs.relpath(cwd, full)
  -- Windows has no way from one drive to another, and the path stays as it is.
  if relative == ".." or relative:match("^%.%.[/\\]") or is_absolute(relative) then
    return false
  end
  return next(extensions) == nil or extensions[makima.fs.ext(path) or ""] ~= nil
end

makima.api.create_autocmd("ToolDone", {
  callback = function(ev, ctx)
    local data = ev.data
    if data.is_error or not FILE_TOOLS[data.tool] or not data.input then
      return
    end
    -- The agent's own directory, which its tools resolved the path against. An
    -- ACP session has one of its own, whatever directory the server runs in.
    local cwd = data.cwd
    -- The input as the model wrote it, before the tool resolved its aliases.
    local path = data.input.path or data.input.file_path
    if not cwd or not path or not is_checked(path, cwd) then
      return
    end
    if checks[cwd] then
      stop(checks[cwd])
    end
    local status = ev.agent and ev.agent:status(ctx)
    local check = {
      cwd = cwd,
      session = data.session_id,
      turn = status and status.active_turn,
      lines = {},
      line_count = 0,
      bytes = 0,
    }
    checks[cwd] = check

    makima.async.sleep(SETTLE_MS)
    if check.stale then
      return
    end
    start(check)
    -- An event callback has no deadline, so the wait holds the ctx of the agent
    -- that edited until the check ends, however long it takes, and its timeout
    -- bounds the wait. The exit resumes it at once, so the failure reaches the
    -- turn before its next request.
    makima.async.await(1, function(resume)
      check.resume = resume
      if check.done or check.stale then
        wake(check)
      end
    end)
    if not check.failure or check.stale then
      return
    end
    local joined = ev.agent and ev.agent:send(ctx, check.failure, { when = "join", existing_only = true })
    if not joined then
      notify(check)
    end
  end,
})

-- Whoever pressed Esc does not want to be told, and least of all a new turn.
-- A check that an earlier turn started is not about what the Esc stopped.
makima.api.create_autocmd("TurnEnd", {
  callback = function(ev)
    if ev.data.status ~= CANCELLED then
      return
    end
    for _, check in pairs(checks) do
      if check.turn == ev.data.turn_id then
        stop(check)
      end
    end
  end,
})
