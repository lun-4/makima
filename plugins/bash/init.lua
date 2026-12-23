local ToolView = require("makima.tool_view")
local output_limits = require("makima.output_limits")
local bh = require("bash_helpers")
local partial = require("makima.partial")
local tool_text = require("makima.tool_text")
local trim = require("makima.lines").trim

local RTK_REWRITE_TIMEOUT_MS = 2000
local RTK_UNSUPPORTED_FLAGS = {
  " -o ",
  " -not ",
  " ! ",
  " -exec ",
  " -execdir ",
  " -print0",
  " -delete",
  " -ok ",
  " -okdir ",
  " -fprint",
  " -fls ",
  " -fprintf ",
}
-- Lines up to this size reach bash whole, so the offload log keeps long JSON
-- or minified code intact. A line that never ends still stays out of the
-- shared heap.
local LOG_LINE_BYTES = 1024 * 1024
local SHELL = makima.env.shell()
local IS_BASH = SHELL == "bash"

local rtk_available

local function unquote(s)
  local q = s:sub(1, 1)
  if (q == '"' or q == "'") and s:sub(-1) == q then
    return s:sub(2, -2)
  end
  return s
end

local function parse_cd_hint(input)
  if input.workdir then
    return input.command, input.workdir
  end
  local rest = input.command:match("^cd%s+(.+)$")
  if rest then
    local dir, tail = rest:match("^(.-)%s+&&%s+(.+)$")
    if dir and dir ~= "" then
      return tail, unquote(dir)
    end
  end
  return input.command, nil
end

local function normalize_sep(s)
  return s:gsub("\\", "/")
end

local function relative_path(p)
  local np = normalize_sep(p)
  local cwd = makima.uv.cwd()
  if cwd then
    cwd = normalize_sep(cwd)
    if np:sub(1, #cwd + 1) == cwd .. "/" then
      local rel = np:sub(#cwd + 2)
      return rel == "" and "." or rel
    end
    if np == cwd then
      return "."
    end
  end
  local home = makima.uv.os_homedir()
  if home then
    home = normalize_sep(home)
    if np:sub(1, #home + 1) == home .. "/" then
      local rel = np:sub(#home + 2)
      return rel == "" and "~" or "~/" .. rel
    end
  end
  return p
end

local function build_header_lines(command, annotation)
  local header = {}
  local highlighted = makima.ui.highlight(command, "bash")
  if highlighted then
    for _, line in ipairs(highlighted) do
      header[#header + 1] = line
    end
  else
    header[#header + 1] = command
  end
  header[#header + 1] = { { tool_text.SEPARATOR, "dim" } }
  if annotation then
    header[#header + 1] = annotation
  end
  return header
end

local function rtk_find_unsupported(cmd)
  if not cmd:match("^rtk find ") then
    return false
  end
  for _, flag in ipairs(RTK_UNSUPPORTED_FLAGS) do
    if cmd:find(flag, 1, true) then
      return true
    end
  end
  return false
end

local function rtk_rewrite(command, ctx, rtk)
  if ctx:output_mode() == "full" then
    return nil
  end
  local config = ctx:config()
  if not IS_BASH or (config and not config.rtk) then
    return nil
  end

  if rtk_available == nil then
    local ok, id = pcall(makima.fn.jobstart, { rtk, "--version" })
    if not ok then
      rtk_available = false
      return nil
    end
    local result = makima.fn.jobwait(id, RTK_REWRITE_TIMEOUT_MS)
    if result then
      rtk_available = (result.exit_code == 0)
    else
      makima.fn.jobstop(id)
      rtk_available = false
    end
  end

  if not rtk_available then
    return nil
  end

  local cmd = trim(command)
  if cmd:match("^cargo ") and cmd:find(" -- ", 1, true) then
    return nil
  end

  local id = makima.fn.jobstart({ rtk, "rewrite", command })
  local result = makima.fn.jobwait(id, RTK_REWRITE_TIMEOUT_MS)
  if not result then
    makima.fn.jobstop(id)
    return nil
  end

  if result.exit_code ~= 0 and result.exit_code ~= 3 then
    return nil
  end

  local rewritten = trim(result.stdout or "")
  if rewritten == "" or rewritten == trim(command) then
    return nil
  end
  if rtk_find_unsupported(rewritten) then
    return nil
  end
  return rewritten
end

local function create_bash_view(command, ctx, annotation)
  local buf = makima.ui.buf()
  local view = ToolView.new(
    buf,
    ToolView.tool_opts(ctx, "bash", { keep = "tail", max_line_bytes = output_limits.DEFAULT_MAX_LINE_BYTES })
  )
  view:set_header(build_header_lines(command, annotation))
  return buf, view
end

local cwd = makima.uv.cwd() or "."

local COMPLEX_TYPES = {
  command_substitution = true,
  process_substitution = true,
  subshell = true,
  arithmetic_expansion = true,
}

local function is_complex(node)
  if COMPLEX_TYPES[node:type()] then
    return true
  end
  for child in node:iter_children() do
    if is_complex(child) then
      return true
    end
  end
  return false
end

local REDIRECT_TYPES = {
  file_redirect = true,
  heredoc_redirect = true,
  herestring_redirect = true,
}

-- Nodes we walk through instead of turning into a scope. `redirected_statement`
-- has to be one of them: tree-sitter hangs a trailing `2>&1` off the entire
-- `cd x && cargo test` chain rather than off `cargo test`, so treating it as a
-- leaf turns the whole chain into a single scope starting with `cd `, and a
-- `cd *` allow rule then quietly covers whatever runs after the `&&`.
local WALK_THROUGH_TYPES = {
  program = true,
  list = true,
  pipeline = true,
  redirected_statement = true,
}

local function node_text(node, source)
  return trim(makima.treesitter.get_node_text(node, source))
end

-- Anything we don't walk through becomes one scope, its own text. That covers
-- plain commands and the block forms (`if`, `while`, subshells) we deliberately
-- keep whole, plus any node type we never thought of, which is what we want:
-- an unknown node has to end up in front of the user, not get dropped.
local function collect_commands(node, source)
  if not WALK_THROUGH_TYPES[node:type()] then
    local text = node_text(node, source)
    return text ~= "" and { text } or {}
  end

  local out, redirects = {}, {}
  for child in node:iter_children() do
    local kind = child:type()
    if child:named() and kind ~= "comment" then
      if REDIRECT_TYPES[kind] then
        redirects[#redirects + 1] = node_text(child, source)
      else
        for _, cmd in ipairs(collect_commands(child, source)) do
          out[#out + 1] = cmd
        end
      end
    end
  end

  -- The redirect belongs to the last command of the chain, the one bash would
  -- actually apply it to. A bodiless `> log` has no such command and still
  -- truncates the file, so it becomes a scope of its own instead of vanishing.
  if #redirects > 0 then
    local text = table.concat(redirects, " ")
    if #out > 0 then
      out[#out] = out[#out] .. " " .. text
    else
      out[1] = text
    end
  end
  return out
end

local description = [[Execute a ]]
  .. SHELL
  .. [[ command.
Commands run in ]]
  .. cwd
  .. [[ by default.

- Use `workdir` param instead of `cd <dir> && <cmd>` patterns.
- Do NOT use to communicate text to the user.
- Chain dependent commands with `&&`. Use batch for independent ones.
- Provide a short `description` (3-5 words).
- Output sent to the model beyond 2000 lines or 50KB is saved to a file; the result shows its start and end and gives the path.
- Use `background = true` for long builds, tests, or servers; the call returns at once and the result arrives as a message.
- Interactive commands (sudo, ssh prompts) fail immediately.]]

local opts = makima.api.register_options(output_limits.extend({
  timeout_secs = {
    default = 120,
    min = 5,
    desc = "Kill the command after this many seconds of execution. Approval time is excluded. A call's `timeout` param overrides it.",
  },
  auto_mode = {
    default = false,
    type = "boolean",
    desc = "Classify every bash command before executing it (accept/deny with reason).",
  },
  auto_model = {
    type = "string",
    desc = "Model for the bash auto-mode classifier, as `provider/model-id`. Unset: inherits the current session model.",
  },
  auto_timeout_secs = {
    default = 30,
    min = 5,
    desc = "Stop the auto-mode classifier after this many seconds and fall back to normal permission handling.",
  },
  background_on_timeout = {
    default = false,
    type = "boolean",
    desc = "Move a command that hits its timeout to the background instead of killing it.",
  },
  rtk_path = {
    default = "rtk",
    type = "string",
    desc = "Executable used for `agent.rtk` command rewrites.",
  },
}))

local AUTO_MODE = "bash.auto_mode"

makima.api.register_session_option({
  id = AUTO_MODE,
  name = "Bash auto mode",
  description = "Classify every bash command before executing it",
  category = "mode",
  values = {
    { value = "enabled", name = "Enabled" },
    { value = "disabled", name = "Disabled" },
  },
  initial_value = opts.auto_mode and "enabled" or "disabled",
  persistent = true,
})

-- Sessionless contexts (`makima index`, an embedding host with no coordinator)
-- have no session options. They still run bash, so fall back to the
-- configured default rather than refusing to execute.
local function auto_mode_enabled(options)
  local value = options and options[AUTO_MODE]
  if value == nil then
    return opts.auto_mode and true or false
  end
  return value == "enabled"
end

-- The session options of the agent {ctx} runs for; nil without an error when
-- there is no agent.
local function session_options(ctx)
  local agent = ctx:agent()
  if not agent then
    return nil, nil
  end
  local config, err = agent:config(ctx)
  if not config then
    return nil, err
  end
  return config.options, nil
end

makima.api.register_command({
  name = "/automode",
  description = "Toggle bash auto mode (classifier gates every bash command)",
  tui_only = false,
  handler = function(_, ctx)
    local agent, err = ctx and ctx:agent()
    if not agent then
      makima.notify(err or "no agent")
      return
    end
    local config
    config, err = agent:config(ctx)
    if not config then
      makima.notify(err)
      return
    end
    local value = auto_mode_enabled(config.options) and "disabled" or "enabled"
    local ok
    ok, err = agent:set_option(ctx, AUTO_MODE, value)
    if not ok then
      makima.notify(err)
      return
    end
    makima.notify("auto mode: " .. (value == "enabled" and "on" or "off"))
  end,
})

local function command_scopes(command)
  if not command or command:match("^%s*$") then
    return nil
  end

  if not IS_BASH then
    local scopes = { scopes = { command }, force_prompt = not bh.is_simple_windows_command(SHELL, command) }
    if SHELL == "powershell" and not scopes.force_prompt then
      local target = bh.qualify_powershell_command(command)
      scopes.deny_scopes = { target, target:match("^[^\\]+\\(.+)$") }
    end
    return scopes
  end

  local parser = makima.treesitter.get_parser(command, "bash")
  if not parser then
    return { scopes = { command }, force_prompt = true }
  end

  local root = parser:parse()[1]:root()
  if root:has_error() or is_complex(root) then
    return { scopes = { command }, force_prompt = true }
  end

  local segments = collect_commands(root, command)
  if #segments == 0 then
    segments = { command }
  end
  return { scopes = segments, force_prompt = false }
end

makima.api.register_tool({
  name = "bash",
  kind = "execute",
  description = description,
  permission = "run",
  schema = {
    type = "object",
    properties = {
      command = { type = "string", description = "The bash command to execute", required = true },
      timeout = { type = "integer", description = "Execution timeout in seconds (default 120)" },
      workdir = { type = "string", description = "Working directory (default: cwd)" },
      description = { type = "string", description = "Short description (3-5 words) of what the command does" },
      background = {
        type = "boolean",
        description = "Run in the background and return at once; the result arrives as a message when it ends.",
      },
    },
  },
  permission_scopes = function(input, ctx)
    if ctx and ctx.session_id and auto_mode_enabled(ctx.options) then
      if SHELL == "powershell" then
        local scopes = command_scopes(input.command)
        if scopes and scopes.deny_scopes then
          table.insert(scopes.deny_scopes, 1, input.command)
          return { scopes = {}, deny_scopes = scopes.deny_scopes }
        end
      end
      return nil
    end
    return command_scopes(input.command)
  end,

  header = function(input)
    local command, workdir = parse_cd_hint(input)
    local s = input.description or command
    if workdir then
      s = s .. " in " .. relative_path(workdir)
    end
    if input.timeout then
      local buf = makima.ui.buf()
      buf:line({ { s }, { " (" .. makima.ui.humantime(input.timeout) .. " timeout)", "dim" } })
      return buf
    end
    return s
  end,

  restore = function(input, output, is_error, ctx)
    local command = input.command
    local buf, view = create_bash_view(command, ctx)
    local timeout_secs = output:match("^tool bash timed out after (%d+)s$")
    if timeout_secs then
      view:append({ { "Timed out after " .. timeout_secs .. "s", "dim" } })
    elseif is_error then
      local body, code = output:match("^(.-)\nExit code: (%d+)$")
      if body then
        view:append_text(body)
        view:append({ { "Exit code: " .. code, "dim" } })
      else
        view:append_text(output)
      end
    else
      if output == "Exit code: 0" or output == "" then
        view:clear()
        view:append({ { "No output", "dim" } })
      else
        view:append_text(output)
      end
    end
    view:finish()
    return buf
  end,

  handler = function(input, ctx)
    if not input.command then
      return { llm_output = "error: command is required", is_error = true }
    end

    local started_at = os.time()
    local command, workdir = parse_cd_hint(input)
    local resolved_workdir, workdir_err = ctx:resolve_path(workdir or ".")
    if not resolved_workdir then
      return { llm_output = workdir_err, is_error = true }
    end
    workdir = resolved_workdir
    local timeout_secs = input.timeout or opts.timeout_secs
    local max_lines, max_bytes = output_limits.resolve(opts, ctx)

    local options, options_err = session_options(ctx)
    if options_err then
      return { llm_output = options_err, is_error = true }
    end
    local enabled = auto_mode_enabled(options)

    local auto_annotation
    if enabled then
      local verdict, reason, err = bh.classify_verdict(command, workdir, opts, ctx)
      if verdict == "approve" then
        auto_annotation = { { "auto-mode: allowed", "dim" } }
        -- fall through to the jobstart path unchanged
      else
        local failure = reason or err or "no classifier verdict"
        if options and options.yolo == "enabled" then
          return {
            llm_output = "command denied by auto-mode: " .. failure,
            is_error = true,
          }
        end
        local scopes = command_scopes(input.command)
        if not scopes then
          return {
            llm_output = "command denied by auto-mode: " .. failure,
            is_error = true,
          }
        end
        -- Escalate to the normal permission prompt on the raw input text,
        -- so allow rules and prompt text match the automode-off path.
        local ok, perr = makima.agent.permission_prompt(ctx, {
          tool = "bash",
          scopes = scopes.scopes,
          deny_scopes = scopes.deny_scopes,
          force_prompt = scopes.force_prompt,
        })
        if ok then
          local outcome = verdict == "deny" and "denied" or "error"
          auto_annotation = { { "auto-mode: " .. outcome .. ", allowed by user", "dim" } }
          -- fall through to the jobstart path unchanged
        else
          return {
            llm_output = perr or "command denied by auto-mode",
            is_error = true,
          }
        end
      end
    end

    local rewritten = rtk_rewrite(command, ctx, opts.rtk_path)
    if rewritten then
      command = rewritten
    end

    local buf, view = create_bash_view(command, ctx, auto_annotation)
    view:stream()

    if input.background then
      local ok, err = ctx:background()
      if not ok then
        view:append({ { "background unavailable: " .. tostring(err), "dim" } })
      end
    end

    local collected = output_limits.collector(max_lines, max_bytes, ctx)
    local has_output = false
    local finished = false

    -- Presentation limits for a reply the collector kept whole. A cut reply
    -- is already within them, and limiting it again would save the cut
    -- text instead of the full log.
    local function limits_for(output, trailer)
      if output == "" or collected:truncated() then
        return nil
      end
      return { preview = "head_tail", trailer = trailer, max_lines = max_lines, max_bytes = max_bytes }
    end

    local function finish(exit_code)
      if finished then
        return
      end
      finished = true
      collected:close()
      local output = collected:result()
      -- Full mode promises the whole output, so a cut there is an error.
      local over_full_limit = not max_bytes and collected:truncated()
      local is_error = exit_code ~= 0 or over_full_limit
      local trailer = exit_code ~= 0 and "Exit code: " .. exit_code or nil
      local limits = limits_for(output, trailer)
      local llm_output = output ~= "" and output or "Exit code: " .. exit_code
      if not limits and output ~= "" then
        if trailer then
          llm_output = llm_output .. "\n" .. trailer
        end
        if over_full_limit then
          llm_output = llm_output .. "\n" .. output_limits.FULL_LIMIT_NOTE
        end
      end

      if output == "" then
        view:clear()
        view:append({ { "No output", "dim" } })
      end

      if exit_code ~= 0 then
        view:append({ { "Exit code: " .. exit_code, "dim" } })
      end
      if over_full_limit then
        view:append({ { output_limits.FULL_LIMIT_NOTE, "dim" } })
      end
      view:finish()

      ctx:finish({ llm_output = llm_output, output_limits = limits, is_error = is_error, body = buf })
    end

    local function capture(line, bytes)
      if not has_output then
        has_output = true
        view:clear()
      end
      collected:append(line, bytes)
      view:append(line)
    end

    view:append({ { "Waiting for output...", "dim" } })

    ctx:set_deadline(timeout_secs, {
      expire = opts.background_on_timeout and "background" or "timeout",
    })
    local script = SHELL == "powershell" and command == input.command and bh.qualify_powershell_command(command)
      or command
    makima.fn.jobstart(script, {
      cwd = workdir,
      env = { GIT_TERMINAL_PROMPT = "0" },
      max_line_bytes = max_bytes and math.max(max_bytes, LOG_LINE_BYTES),
      on_stdout = function(_, line, _, bytes)
        capture(line, bytes)
      end,
      on_stderr = function(_, line, _, bytes)
        capture(line, bytes)
      end,
      on_exit = function(_, code)
        finish(code)
      end,
    })

    -- Esc or deadline: hand back the lines streamed so far, so the model
    -- keeps what the user just watched instead of a bare error.
    makima.async.on_cancel(function(reason)
      if finished then
        return
      end
      finished = true
      collected:close()
      local output = collected:result()
      ctx:finish(partial.cut(view, output, reason, timeout_secs, started_at, limits_for(output)))
    end)

    return nil
  end,
})
