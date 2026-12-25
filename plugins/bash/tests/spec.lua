local bh = require("bash_helpers")
local th = require("makima.test_helpers")

local case = th.case
local eq = th.eq

local CLASSIFIER_SYSTEM = require("auto_classifier_prompt")
local SPAWN_ERROR = "stub spawn failed"
local PROMPT_ERROR = "prompt boom"
local TIMEOUT_ERROR = "agent turn wait timed out"
local NO_VERDICT_ERROR = "classifier returned no verdict"
local VERDICT_INPUT_ERROR = "classifier_verdict input must be { approved: boolean }"

local function fake_agent(spawn_log, result, prompt_err, throws)
  return {
    send = function(_self, ctx, message, opts)
      spawn_log.prompt_ctx = ctx
      spawn_log.message = message
      spawn_log.send_opts = opts
      return {
        wait = function(_turn, _wait_ctx, wait_opts)
          spawn_log.prompt_opts = wait_opts
          spawn_log.live_ticket = true
          if throws then
            error(prompt_err, 0)
          end
          if prompt_err then
            return nil, prompt_err
          end
          return result
        end,
      }
    end,
    close = function(_self, ctx)
      spawn_log.close_ctx = ctx
      spawn_log.close_calls = spawn_log.close_calls + 1
      spawn_log.live_ticket = false
      return true
    end,
    cancel = function()
      spawn_log.cancel_calls = spawn_log.cancel_calls + 1
      spawn_log.live_ticket = false
      return true
    end,
  }
end

local function fake_spawn(spawn_log, result, prompt_err, throws)
  return function(ctx, opts)
    spawn_log.called = (spawn_log.called or 0) + 1
    spawn_log.ctx = ctx
    spawn_log.opts = opts
    spawn_log.close_calls = 0
    spawn_log.cancel_calls = 0
    if result == "error" then
      return nil, SPAWN_ERROR
    end
    return fake_agent(spawn_log, result, prompt_err, throws), nil
  end
end

local OPT = { auto_model = "test/model", auto_mode = true, auto_timeout_secs = 17 }

case("windows_permission_scopes_recognize_literal_commands", function()
  for _, entry in ipairs({
    { "cmd", "echo hello" },
    { "cmd", "DIR /b C:\\work" },
    { "cmd", "ver" },
    { "powershell", "Write-Output hello" },
    { "powershell", "Get-ChildItem -Name C:\\work" },
    { "powershell", "Get-Location" },
  }) do
    assert(bh.is_simple_windows_command(entry[1], entry[2]), entry[2])
  end
end)

case("windows_permission_scopes_leave_uncertain_syntax_to_approval", function()
  for _, entry in ipairs({
    { "cmd", "echo hello && echo world" },
    { "cmd", "echo %TEMP%" },
    { "cmd", "echo hello > file.txt" },
    { "cmd", "echo hello\necho world" },
    { "cmd", "if 1==1 echo hello" },
    { "cmd", 'type "file name.txt"' },
    { "cmd", " echo hello" },
    { "cmd", "echo  hello" },
    { "cmd", "echo hello " },
    { "powershell", "Write-Output hello; Write-Output world" },
    { "powershell", "Write-Output hello | Out-String" },
    { "powershell", "Write-Output $HOME" },
    { "powershell", "Get-ChildItem @(.)" },
    { "powershell", "Invoke-Expression hello" },
    { "bash", "echo hello" },
  }) do
    assert(not bh.is_simple_windows_command(entry[1], entry[2]), entry[2])
  end
end)

case("powershell_qualifies_only_recognized_literal_commands", function()
  eq(
    bh.qualify_powershell_command("wRiTe-OuTpUt CaseSensitive"),
    "Microsoft.PowerShell.Utility\\Write-Output CaseSensitive"
  )
  eq(bh.qualify_powershell_command("echo hello"), "Microsoft.PowerShell.Utility\\Write-Output hello")
  eq(
    bh.qualify_powershell_command("Get-ChildItem -Name C:\\work"),
    "Microsoft.PowerShell.Management\\Get-ChildItem -Name C:\\work"
  )
  local compound = "Write-Output first; Write-Output second"
  eq(bh.qualify_powershell_command(compound), compound)
  local qualified = "Microsoft.PowerShell.Utility\\Write-Output hello"
  eq(bh.qualify_powershell_command(qualified), qualified)
end)

local bash
local register_tool, register_session_option = makima.api.register_tool, makima.api.register_session_option
makima.api.register_tool = function(spec)
  bash = spec
end
-- An option belongs to the plugin its id names, and the spec is not `bash`.
makima.api.register_session_option = function() end
load_plugin()
makima.api.register_tool, makima.api.register_session_option = register_tool, register_session_option

-- `dir` is set when the leading `cd` becomes the working directory, and `rest`
-- is what the shell runs then.
local CD_CASES = {
  { "bash", "cd src && ls", dir = "src", rest = "ls" },
  { "bash", "cd  src  &&\nls; pwd && id", dir = "src", rest = "ls; pwd && id" },
  { "bash", "cd ../a-b_c.d/ && ls", dir = "../a-b_c.d/", rest = "ls" },
  { "bash", "cd /tmp/größe && ls", dir = "/tmp/größe", rest = "ls" },
  { "bash", "cd ~ && ls", dir = "~", rest = "ls" },
  { "bash", "cd ~/src && ls", dir = "~/src", rest = "ls" },
  { "bash", 'cd "my dir" && ls', dir = "my dir", rest = "ls" },
  { "bash", "cd 'my dir' && ls", dir = "my dir", rest = "ls" },
  { "bash", 'cd "a && b" && ls', dir = "a && b", rest = "ls" },
  { "bash", "cd '$HOME' && ls", dir = "$HOME", rest = "ls" },
  { "bash", "cd src; make && ls" },
  { "bash", "cd src\nmake && ls" },
  { "bash", "cd\nmake && ls" },
  { "bash", "cd src | cat && ls" },
  { "bash", "cd src || exit && ls" },
  { "bash", "cd src 2>/dev/null && ls" },
  { "bash", 'cd "$(pwd)" && ls' },
  { "bash", "cd $(pwd) && ls" },
  { "bash", "cd `pwd` && ls" },
  { "bash", 'cd "`pwd`" && ls' },
  { "bash", "cd $HOME && ls" },
  { "bash", 'cd "$HOME/src" && ls' },
  { "bash", "cd s* && ls" },
  { "bash", "cd {src,lib} && ls" },
  { "bash", "cd my\\ dir && ls" },
  { "bash", 'cd "a\\"b" && ls' },
  { "bash", 'cd "my "dir && ls' },
  { "bash", 'cd "a" "b" && ls' },
  { "bash", 'cd "~/src" && ls' },
  { "bash", "cd ~root && ls" },
  { "bash", "cd ~- && ls" },
  { "bash", "cd ~+/src && ls" },
  { "bash", "cd '~' && ls" },
  { "bash", "cd - && ls" },
  { "bash", 'cd "-" && ls' },
  { "bash", "cd -P && ls" },
  { "bash", "cd -- src && ls" },
  { "bash", 'cd "" && ls' },
  { "bash", "cd && ls" },
  { "bash", "cd C:\\work && ls", dir = "C:\\work", rest = "ls" },
  { "bash", "cd d:\\my-work\\src\\ && ls", dir = "d:\\my-work\\src\\", rest = "ls" },
  { "bash", "cd C:\\my\\ dir && ls" },
  { "bash", 'cd C:\\"my dir" && ls' },
  { "bash", "cd C:\\$USER && ls" },
  { "bash", 'cd "C:\\work" && ls' },
  { "bash", "cd src\\lib && ls" },
  { "bash", "cd \\\\server\\share && ls" },
  { "cmd", "cd C:\\work\\ && dir", dir = "C:\\work\\", rest = "dir" },
  { "cmd", 'cd "C:\\Program Files (x86)" && dir', dir = "C:\\Program Files (x86)", rest = "dir" },
  { "cmd", 'cd "~\\src" && dir' },
  { "cmd", "cd /d C:\\work && dir" },
  { "cmd", "cd %TEMP% && dir" },
  { "cmd", 'cd "%TEMP%" && dir' },
  { "cmd", "cd 'src' && dir" },
  { "cmd", "cd src & echo hello && dir" },
  { "powershell", "cd C:\\work && dir", dir = "C:\\work", rest = "dir" },
  { "powershell", "cd ~\\src && dir", dir = "~\\src", rest = "dir" },
  { "powershell", "cd 'C:\\my dir' && dir", dir = "C:\\my dir", rest = "dir" },
  { "powershell", 'cd "$HOME\\src" && dir' },
  { "powershell", "cd (pwd) && dir" },
  { "powershell", "cd src; echo hello && dir" },
}

for _, c in ipairs(CD_CASES) do
  local shell, command = c[1], c[2]
  case("split_cd_" .. shell .. "_" .. command, function()
    local rest, dir = bh.split_cd(shell, command)
    eq(dir, c.dir)
    eq(rest, c.rest or command)
  end)
end

if makima.env.shell() == "bash" then
  for _, c in ipairs(CD_CASES) do
    local shell, command = c[1], c[2]
    if shell == "bash" then
      case("header_" .. command, function()
        eq(bash.header({ command = command }), c.dir and c.rest .. " in " .. c.dir or command)
      end)
    end
  end

  case("permission_scopes_keep_the_cd", function()
    for command, expected in pairs({
      ["cd src && ls"] = { "cd src", "ls" },
      ["cd src; make && ls"] = { "cd src", "make", "ls" },
      ["cd src\nmake && ls"] = { "cd src", "make", "ls" },
      ['cd "$HOME/src" && ls'] = { 'cd "$HOME/src"', "ls" },
      ["cd my\\ dir && ls"] = { "cd my\\ dir", "ls" },
      ["cd -- src && ls"] = { "cd -- src", "ls" },
      ["cd C:\\work && ls"] = { "cd C:\\work", "ls" },
      ["cd - && ls"] = { "cd -", "ls" },
    }) do
      local scopes = bash.permission_scopes({ command = command })
      eq(scopes.force_prompt, false, command)
      th.same(scopes.scopes, expected, command)
    end
    local substitution = 'cd "$(pwd)" && ls'
    local scopes = bash.permission_scopes({ command = substitution })
    eq(scopes.force_prompt, true)
    th.same(scopes.scopes, { substitution })
  end)
end

local PARSE_VERDICT_CASES = {
  { name = "approve", raw = '{"approved": true}', verdict = "approve" },
  { name = "deny_with_reason", raw = '{"approved": false, "reason": "sus"}', verdict = "deny", reason = "sus" },
  { name = "deny_without_reason", raw = '{"approved": false}', verdict = "deny" },
  { name = "string_approved_is_error", raw = '{"approved": "yes"}', verdict = "error", fails = true },
  { name = "non_json_is_error", raw = "not json", verdict = "error", fails = true },
  { name = "missing_approved_is_error", raw = '{"reason": "x"}', verdict = "error", fails = true },
}

for _, c in ipairs(PARSE_VERDICT_CASES) do
  case("parse_verdict_" .. c.name, function()
    local verdict, reason, err = bh.parse_verdict(c.raw)
    eq(verdict, c.verdict)
    eq(reason, c.reason)
    eq(err ~= nil, c.fails == true, "an error verdict must carry an error")
  end)
end

case("build_classifier_message_contains_command_and_cwd", function()
  local msg = bh.build_classifier_message("echo hi", "/work/dir")
  assert(msg:find("echo hi"), "message embeds the command")
  assert(msg:find("/work/dir"), "message embeds the working directory")
  assert(msg:find("classifier_verdict"), "message points at the verdict tool")
end)

case("classify_verdict_approve_runs_spawn", function()
  local log, ctx = {}, {}
  local spawn = fake_spawn(log, { status = "completed", captured = { approved = true, reason = "ok" } })
  local verdict, reason, err = bh.classify_verdict("echo hi", "/tmp", OPT, ctx, spawn)
  eq(verdict, "approve")
  eq(reason, "ok")
  eq(err, nil)
  eq(log.called, 1, "trivial command is still gated: spawn must be called")
  eq(log.ctx, ctx)
  eq(log.prompt_ctx, ctx)
  eq(log.close_ctx, ctx)
  eq(log.opts, OPT)
  eq(log.send_opts.when, "idle")
  eq(log.prompt_opts.timeout, OPT.auto_timeout_secs)
  eq(log.close_calls, 1)
  eq(log.cancel_calls, 0)
end)

case("classify_verdict_prompt_error_falls_back", function()
  for _, row in ipairs({
    { name = "returned", error = PROMPT_ERROR },
    { name = "thrown", error = PROMPT_ERROR, throws = true },
    { name = "timeout", error = TIMEOUT_ERROR },
    { name = "failed_result", status = "failed", result_error = PROMPT_ERROR },
    { name = "cancelled_result", status = "cancelled", cancellation_reason = "cancelled" },
  }) do
    local log, ctx = {}, {}
    local result = {
      status = row.status or "completed",
      captured = { approved = true, reason = "stale" },
      error = row.result_error and { kind = "provider", message = row.result_error },
      cancellation_reason = row.cancellation_reason,
    }
    local spawn = fake_spawn(log, result, row.error, row.throws)
    local verdict, reason, err = bh.classify_verdict("echo hi", "/tmp", OPT, ctx, spawn)
    eq(verdict, "error", row.name)
    eq(reason, nil, row.name .. " must not use a stale verdict")
    eq(err, row.error or row.result_error or row.cancellation_reason, row.name)
    eq(log.close_calls, 1, row.name)
    eq(log.cancel_calls, 0, row.name)
    eq(log.close_ctx, ctx, row.name)
    eq(log.live_ticket, false, row.name .. " must leave no live ticket")
  end
end)

local CLASSIFY_OUTCOME_CASES = {
  {
    name = "deny",
    result = { status = "completed", captured = { approved = false, reason = "nope" } },
    verdict = "deny",
    reason = "nope",
    closes = 1,
  },
  { name = "spawn_error_falls_back", result = "error", verdict = "error", err = SPAWN_ERROR, closes = 0 },
  {
    name = "no_verdict_falls_back",
    result = { status = "completed" },
    verdict = "error",
    err = NO_VERDICT_ERROR,
    closes = 1,
  },
}

for _, c in ipairs(CLASSIFY_OUTCOME_CASES) do
  case("classify_verdict_" .. c.name, function()
    local log = {}
    local verdict, reason, err = bh.classify_verdict("echo hi", "/tmp", OPT, {}, fake_spawn(log, c.result))
    eq(verdict, c.verdict)
    eq(reason, c.reason)
    eq(err, c.err)
    eq(log.close_calls, c.closes)
    eq(log.cancel_calls, 0)
  end)
end

case("spawn_opts_wires_model_system_isolation_and_silence", function()
  local o = bh.spawn_opts({ auto_model = "openrouter/x" })
  eq(o.model, "openrouter/x")
  eq(o.system, CLASSIFIER_SYSTEM)
  eq(type(o.tools), "table")
  eq(next(o.tools), nil, "classifier must not inherit request tools")
  eq(o.audience, "general_sub")
  eq(o.mcp, false)
  eq(o.silent, true, "classifier must not relay its turn into the main session")
  eq(o.name, "bash-guardian")
  local tool = o.local_tools.classifier_verdict
  eq(tool.capture_input, true)
  for _, input in ipairs({ {}, { approved = "yes" }, false }) do
    local ack, err = tool.handler(input)
    eq(ack, nil, "invalid verdict must not be captured")
    eq(err, VERDICT_INPUT_ERROR)
  end
  for _, approved in ipairs({ true, false }) do
    local ack, err = tool.handler({ approved = approved })
    assert(type(ack) == "string", "valid verdict must be acknowledged")
    eq(err, nil)
  end
end)

case("spawn_opts_inherits_session_model_when_unset", function()
  local o = bh.spawn_opts({})
  eq(o.model, nil, "an omitted model makes makima.agent.spawn inherit the parent model")
  eq(o.system, CLASSIFIER_SYSTEM)
  eq(o.silent, true)
end)

th.report()
