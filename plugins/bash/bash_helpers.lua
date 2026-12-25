-- Pure command logic + classifier glue for bash auto mode, shared by `init.lua` and
-- `tests/spec.lua`. Following the `*_helpers` pattern: the spec requires this
-- module directly, so what needs a test for every shell lives here.
--
-- Verdicts are tri-state: "approve" (run), "deny" (clean, do not run), or
-- "error" (classifier failed -> fall back to the interactive user prompt).

local classifier_system = require("auto_classifier_prompt")

local M = {}

local VERDICT_TOOL_NAME = "classifier_verdict"
local VERDICT_ACK = "Verdict recorded."
local WINDOWS_COMMAND_HEADS = {
  cmd = { dir = true, echo = true, type = true, ver = true },
  powershell = {
    ["get-childitem"] = "Microsoft.PowerShell.Management\\Get-ChildItem",
    ["get-content"] = "Microsoft.PowerShell.Management\\Get-Content",
    ["get-location"] = "Microsoft.PowerShell.Management\\Get-Location",
    ["write-output"] = "Microsoft.PowerShell.Utility\\Write-Output",
    echo = "Microsoft.PowerShell.Utility\\Write-Output",
  },
}

local PATH_CHARS = "~%w_./:@+\128-\255"
local PLAIN_WORD = "([" .. PATH_CHARS .. "][" .. PATH_CHARS .. "-]*)"
local PLAIN_WINDOWS_WORD = "([\\" .. PATH_CHARS .. "][\\" .. PATH_CHARS .. "-]*)"
-- Bash makes `C:work` of `C:\work`. Nobody means that, and models write it in
-- Git Bash, so it is the one word taken as written and not as bash reads it.
local DRIVE_PATH = "(%a:\\[\\" .. PATH_CHARS .. "-]*)"
local SINGLE_QUOTED_WORD = "'([^'%c~-][^'%c]*)'"
-- The words each shell takes literally. None starts with `-`, which is an
-- option or the last directory, and a quoted `~` is not the home directory.
local LITERAL_WORDS = {
  bash = { PLAIN_WORD, DRIVE_PATH, SINGLE_QUOTED_WORD, '"([^"$`\\%c~-][^"$`\\%c]*)"' },
  cmd = { PLAIN_WINDOWS_WORD, '"([^"%%%c~-][^"%%%c]*)"' },
  powershell = { PLAIN_WINDOWS_WORD, SINGLE_QUOTED_WORD, '"([^"$`%c~-][^"$`%c]*)"' },
}

local function simple_windows_command(shell, command)
  local heads = WINDOWS_COMMAND_HEADS[shell]
  local head, rest = command:match("^([A-Za-z][A-Za-z0-9-]*)(.*)$")
  local resolved = heads and head and heads[head:lower()]
  if
    resolved
    and (rest == "" or (rest:match("^ [A-Za-z0-9_./\\: -]+$") and not rest:find("  ", 1, true) and rest:sub(-1) ~= " "))
  then
    return resolved, rest
  end
  return nil, nil
end

function M.is_simple_windows_command(shell, command)
  local resolved = simple_windows_command(shell, command)
  return resolved ~= nil
end

function M.qualify_powershell_command(command)
  local resolved, rest = simple_windows_command("powershell", command)
  return resolved and resolved .. rest or command
end

-- Splits a leading `cd <dir> &&` off {command} and returns the rest and the
-- directory. When that is not one literal word, only {shell} knows where the
-- `cd` leads, so the command stays whole.
function M.split_cd(shell, command)
  for _, word in ipairs(LITERAL_WORDS[shell]) do
    local dir, rest = command:match("^cd[ \t]+" .. word .. "[ \t]+&&%s+(.+)$")
    local other_home = dir and dir:match("^~[^/\\]")
    if dir and not other_home then
      return rest, dir
    end
  end
  return command, nil
end

-- Strict tri-state decoder: anything that is not `{approved: boolean}` (with an
-- optional string `reason`) is "error" (never silently approve or deny).
function M.parse_verdict(text)
  if type(text) ~= "string" then
    return "error", nil, "verdict is not text"
  end
  local ok, decoded = pcall(makima.json.decode, text)
  if not ok or not decoded then
    return "error", nil, "verdict is not valid JSON"
  end
  if type(decoded) ~= "table" then
    return "error", nil, "verdict is not an object"
  end
  local approved = decoded.approved
  if type(approved) ~= "boolean" then
    return "error", nil, "verdict.approved is not a boolean"
  end
  local reason = decoded.reason
  if type(reason) ~= "string" or reason == "" then
    reason = nil
  end
  if approved then
    return "approve", reason, nil
  end
  return "deny", reason, nil
end

-- Mirrors pi-luna's final classifier user message (`buildClassifierThread`):
-- the verbatim command in a bash block plus the working directory.
function M.build_classifier_message(command, cwd)
  return "The agent requests permission to run this command:\n\n```bash\n"
    .. command
    .. "\n```\n\nWorking directory: "
    .. (cwd or "")
    .. "\n\nApprove or deny using the "
    .. VERDICT_TOOL_NAME
    .. " tool."
end

local classifier_verdict_tool = {
  description = "Return the permission verdict for the single command shown above. Approve only if the command is clearly aligned with the user's stated task and intent. When in doubt, deny. You must call this tool exactly once.",
  input_schema = {
    type = "object",
    properties = {
      approved = { type = "boolean", description = "true to allow executing this exact command" },
      reason = { type = "string", description = "one-line justification for the verdict" },
    },
  },
  capture_input = true,
  handler = function(value)
    if type(value) ~= "table" or type(value.approved) ~= "boolean" then
      return nil, VERDICT_TOOL_NAME .. " input must be { approved: boolean }"
    end
    return VERDICT_ACK
  end,
}

local function default_spawn(ctx, opts)
  return makima.agent.spawn(ctx, M.spawn_opts(opts))
end

-- Explicit tools prevent the classifier from inheriting request tools.
function M.spawn_opts(opts)
  local out = {
    system = classifier_system,
    tools = {},
    local_tools = { [VERDICT_TOOL_NAME] = classifier_verdict_tool },
    name = "bash-guardian",
    audience = "general_sub",
    mcp = false,
    silent = true,
  }
  if opts.auto_model then
    out.model = opts.auto_model
  end
  return out
end

-- `spawn` is injectable and returns (Agent, err). Failures fall back to the user prompt.
function M.classify_verdict(command, cwd, opts, ctx, spawn)
  spawn = spawn or default_spawn
  local ok, agent, spawn_err = pcall(spawn, ctx, opts)
  if not ok then
    return "error", nil, tostring(agent)
  end
  if spawn_err then
    return "error", nil, spawn_err
  end
  local prompt_ok, result, prompt_err = pcall(function()
    local turn, send_err = agent:send(ctx, M.build_classifier_message(command, cwd), { when = "idle" })
    if not turn then
      return nil, send_err
    end
    return turn:wait(ctx, { timeout = opts.auto_timeout_secs })
  end)
  agent:close(ctx)
  if not prompt_ok then
    return "error", nil, tostring(result)
  end
  if prompt_err then
    return "error", nil, prompt_err
  end
  if not result or result.status ~= "completed" then
    return "error",
      nil,
      result and (result.cancellation_reason or (result.error and result.error.message))
        or "classifier returned no result"
  end
  local encoded
  if result and result.captured then
    encoded = makima.json.encode(result.captured)
  elseif result and result.text and result.text ~= "" then
    encoded = result.text
  else
    return "error", nil, "classifier returned no verdict"
  end
  return M.parse_verdict(encoded)
end

return M
