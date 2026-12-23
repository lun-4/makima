-- Policy for the Python interpreter: which tools it may call, what the model
-- sees (via the `describe(dctx)` callback), and the preamble. The sandbox and
-- dispatch live in Rust, which exposes primitives only (`makima.api.get_tools`,
-- `makima.agent.call_tool`); orchestration policy is here.

local ToolView = require("makima.tool_view")
local output_limits = require("makima.output_limits")
local partial = require("makima.partial")
local tool_text = require("makima.tool_text")

local MAX_SCRIPT_LINES = 2000
local NO_OUTPUT = "(no output)"
local TIME_LIMIT_SUBSTR = "time limit exceeded"
local ASYNCIO_GATHER = "asyncio.gather"
local GATHER_HINT = "\n\nHint: `gather(...)` keeps the other results, returning `"
  .. tool_text.ERROR_PREFIX
  .. "...` for the failed call."
-- `asyncio.gather` cancels its siblings the moment one call raises, throwing away
-- results the model already paid for, so `gather` awaits each call in its own
-- `try` instead. Awaiting one at a time is still concurrent: every call was made
-- before the first await, so they all sit pending and the host dispatches them in
-- one batch. Tasks look like the obvious fix, but monty fails the whole
-- gather on an external call error rather than raising inside the awaiting task,
-- and a coroutine wrapper is lazy, so a call handed over that way would run alone.
-- Only `RuntimeError` is caught, the shape a failed tool call arrives in; a
-- TypeError from the script itself must still stop the run.
local PREAMBLE = ([[
import re
import asyncio
import sys
import os
import json
async def gather(*calls):
    if len(calls) == 1 and isinstance(calls[0], list):
        calls = calls[0]
    results = []
    for c in calls:
        try:
            results.append(await c)
        except RuntimeError as e:
            results.append('%s' + str(e))
    return results
]]):format(tool_text.ERROR_PREFIX)
local TOOLS_HEADER = "\n\nAvailable tools (async Python functions, keyword args only):\n"
local WORKFLOW_TOOLS_NOTE =
  "\nWorkflow mode: orchestrate subagents from this script. `task_spawn(...)` returns a JSON string with `task_id`; `task_wait(task_id=...)` returns the result as JSON (parse with `json.loads`). Spawn several, then `gather(task_wait(...), task_wait(...))` to wait on them together. Pass `output_schema` to task_spawn for a machine-readable `result.captured`.\n"
-- MCP names and schemas already sit in the tool array (or the tool_search
-- catalog), so point at those instead of repeating them here.
local MCP_NOTE =
  "\nMCP tools are callable too, with the arguments their definitions declare. Hyphens become underscores (`srv__get-docs` is `srv__get_docs`).\n"
local CALLABLE_TOOLS_ERR = "cannot list callable tools: "
-- `alias` covers hyphens; what is left is a name no substitution can fix, like
-- a leading digit. Binding it would raise a SyntaxError the model cannot act on.
local PY_IDENTIFIER = "^[%a_][%w_]*$"
local PY_TYPES = { string = "str", integer = "int", boolean = "bool", array = "list" }

local opts = makima.api.register_options(output_limits.extend({
  timeout_secs = {
    default = 30,
    min = 5,
    desc = "Script execution time budget in seconds; waiting on tool calls does not count. A call's `timeout` param overrides it.",
  },
  max_memory_mb = { default = 50, min = 10, desc = "Memory limit for the Python sandbox (MB)." },
}))

local function new_view(ctx, buf)
  return ToolView.new(buf, ToolView.tool_opts(ctx, "code_execution", { keep = "tail" }))
end

-- One body builder for every path (start preview, handler, restore), so the
-- script renders the same no matter which lifecycle callbacks ran. The
-- header is always rebuilt from scratch; nothing mutates existing lines.
local function build_body(ctx, code)
  local lines = makima.split(code:gsub("\n+$", ""), "\n")
  local hl
  local buf = makima.ui.buf()
  local view = new_view(ctx, buf)

  local function header()
    local total = #lines
    local shown = view.expanded and total or math.min(total, MAX_SCRIPT_LINES)
    local fmt = ToolView.line_nr_fmt(shown) .. " "
    local out = {}
    for i = 1, shown do
      local spans = { { string.format(fmt, i), "line_nr" } }
      for _, seg in ipairs(hl and hl[i] or { { lines[i] } }) do
        spans[#spans + 1] = seg
      end
      out[#out + 1] = spans
    end
    if shown < total then
      out[#out + 1] = { { "... (" .. (total - shown) .. " lines) (click to expand)", "dim" } }
    end
    out[#out + 1] = { { tool_text.SEPARATOR, "dim" } }
    return out
  end

  view:set_header(header())
  buf:on("click", function()
    view:toggle()
    view:set_header(header())
  end)

  local function highlight()
    local highlighted = makima.ui.highlight(table.concat(lines, "\n"), "py")
    if highlighted then
      hl = highlighted
      view:set_header(header())
    end
  end
  return buf, view, highlight
end

local description = [[Execute Python in a sandbox where every tool is an async function.

Use for chained/dependent tool calls and filtering/processing results, e.g. filtering web tool output. **DRAMATICALLY** cheaper than sequential tool calls!

- All tools are async and return strings: `result = await read(path='file.txt', offset=1, limit=0)`. Tool results are complete; only what you print or return is capped. Parse output yourself.
- Concurrency: `a, b = await gather(read(path='a.py', offset=1, limit=0), grep(pattern='x'))`. Pass calls directly, never wrapped in `async def`.
- Available libs: re, asyncio, sys, os, json. No other imports, no classes, no filesystem/network access.
- Fresh sandbox each run: no state persists between executions.
- 30s script timeout (`timeout` param); time awaiting tool calls doesn't count.
- Skip it when a single tool call needs no transformation.
- NOT a thinking scratchpad. Reason in your response text.
]]

local schema = {
  type = "object",
  required = { "code" },
  additionalProperties = false,
  properties = {
    code = {
      type = "string",
      description = "Python code. Tools return strings, not objects, and you MUST await every call: `result = await read(path='/file', offset=1, limit=0)`.",
    },
    timeout = {
      type = "integer",
      description = "Script execution timeout in seconds (default 30)",
    },
  },
}

local examples = {
  {
    code = [[files = (await glob(pattern='**/*.rs')).strip().split('\n')
results = await gather(*[read(path=f, offset=1, limit=0) for f in files if f.strip()])
for f, c in zip(files, results):
    if 'fn main' in c: print(f)]],
  },
  {
    code = [[result = await grep(pattern='TODO', include='*.rs')
print(f"{len(result.strip().splitlines())} TODOs found")]],
  },
  {
    code = [[content = await webfetch(url='https://example.com/docs')
for line in content.splitlines():
    if 'auth' in line.lower(): print(line)]],
  },
}

-- Shared predicate for describe and handler so advertised == callable.
-- The interpreter is a calling convention, not a capability grant: a read-only
-- subagent must not reach edit/write through Python.
local function interpreter_tools(tools, audience, workflow)
  local out = {}
  for _, t in ipairs(tools) do
    local aud = {}
    for _, a in ipairs(t.audiences) do
      aud[a] = true
    end
    if aud[audience] and (aud.interpreter or (workflow and aud.workflow)) then
      t.workflow_only = not aud.interpreter
      out[#out + 1] = t
    end
  end
  return out
end

local function matches_filter(name, dctx)
  if dctx.only then
    for _, n in ipairs(dctx.only) do
      if n == name then
        return true
      end
    end
    return false
  end
  if dctx.except then
    for _, n in ipairs(dctx.except) do
      if n == name then
        return false
      end
    end
  end
  return true
end

local function signature(t)
  local schema_props = (t.schema and t.schema.properties) or {}
  local required = {}
  for _, r in ipairs((t.schema and t.schema.required) or {}) do
    required[r] = true
  end
  local names = {}
  for pname in pairs(schema_props) do
    names[#names + 1] = pname
  end
  table.sort(names, function(a, b)
    local ra, rb = required[a] or false, required[b] or false
    if ra ~= rb then
      return ra
    end
    return a < b
  end)
  local params = {}
  for _, pname in ipairs(names) do
    local ptype = PY_TYPES[schema_props[pname].type] or "any"
    params[#params + 1] = required[pname] and (pname .. ": " .. ptype) or (pname .. ": " .. ptype .. " = None")
  end
  return "- " .. t.name .. "(" .. table.concat(params, ", ") .. ") -> str"
end

-- Keep cheap: runs on every request build. get_tools skips descriptions
-- to avoid recursion from describe callbacks.
local function describe(dctx)
  local parts = { description, TOOLS_HEADER }
  local has_workflow_only = false
  for _, t in ipairs(interpreter_tools(makima.api.get_tools(), dctx.audience, dctx.workflow)) do
    if t.enabled_by_default ~= false and matches_filter(t.name, dctx) then
      has_workflow_only = has_workflow_only or t.workflow_only
      parts[#parts + 1] = signature(t) .. "\n"
    end
  end
  if has_workflow_only then
    parts[#parts + 1] = WORKFLOW_TOOLS_NOTE
  end
  if dctx.mcp then
    parts[#parts + 1] = MCP_NOTE
  end
  return table.concat(parts)
end

-- Publishes the script before the permission prompt paints. Highlight is
-- awaited inline: an async task from here could outlive ToolDone on fast
-- auto-allowed runs and bake a stale script-only snapshot.
local function start(input, ctx)
  local buf, _, highlight = build_body(ctx, input.code)
  ctx:live_buf(buf)
  highlight()
end

local function handler(input, ctx)
  local started_at = os.time()
  local timeout = input.timeout or opts.timeout_secs

  local buf, view, highlight = build_body(ctx, input.code)
  ctx:live_buf(buf)
  view:stream()
  makima.async.run(highlight)

  view:append({ { "Waiting for output...", "dim" } })

  local max_lines, max_bytes = output_limits.resolve(opts, ctx)

  local waiting = true
  local collected = output_limits.collector(max_lines, max_bytes, ctx)
  local function show(line)
    if waiting then
      waiting = false
      view:clear()
    end
    collected:append(line)
    view:append(line)
  end

  -- A cut reply is already within the limits; limiting it again would save
  -- the cut text instead of the full log.
  local function limits()
    if collected:truncated() then
      return nil
    end
    return { preview = "head_tail", max_lines = max_lines, max_bytes = max_bytes }
  end

  local function cut(reason)
    collected:close()
    return partial.cut(view, collected:result(), reason, timeout, started_at, limits())
  end

  -- Only for a handler still parked when the host gives up on it: normally
  -- the interpreter sees the cancel and we return the partial reply below.
  makima.async.on_cancel(function(reason)
    ctx:finish(cut(reason))
  end)

  -- Registry, MCP and host tools in one list, already filtered by
  -- `disabled_tools`, each entry carrying the audience of the tool a call to
  -- that name would really reach.
  local callable, callable_err = makima.agent.callable_tools(ctx)
  if callable_err then
    return { llm_output = CALLABLE_TOOLS_ERR .. callable_err, is_error = true }
  end

  local tools = {}
  for _, t in ipairs(interpreter_tools(callable, ctx:audience(), ctx:workflow())) do
    local bind, name = t.alias or t.name, t.name
    if bind:match(PY_IDENTIFIER) then
      local call_opts = t.workflow_only and {} or { timeout = timeout }
      tools[bind] = function(tool_input)
        return makima.agent.call_tool(ctx, name, tool_input, call_opts)
      end
    end
  end

  local result, err = makima.interpreter.run(input.code, {
    timeout = timeout,
    max_memory_mb = opts.max_memory_mb,
    preamble = PREAMBLE,
    on_output = show,
    tools = tools,
  })

  if err then
    collected:close()
    if err == tool_text.CANCELLED then
      return cut("cancelled")
    end
    if err:find(TIME_LIMIT_SUBSTR, 1, true) then
      return cut("timeout")
    end
    if waiting then
      view:clear()
    end
    view:append_text(err)
    view:finish()
    -- The run is already paid for, so point a script that reached for
    -- `asyncio.gather` at the wrapper that would have kept its other results.
    local hint = input.code:find(ASYNCIO_GATHER, 1, true) and GATHER_HINT or ""
    return { llm_output = err .. hint, is_error = true, body = buf }
  end

  if result.output then
    show("return: " .. result.output)
  end
  collected:close()

  -- Every line already went through `show`, so the collector holds the
  -- reply. Full mode promises the whole output, so a cut there is an error.
  local over_full_limit = not max_bytes and collected:truncated()
  local output = collected:result()
  if output == "" then
    output = NO_OUTPUT
    view:clear()
    view:append({ { "No output", "dim" } })
  elseif over_full_limit then
    output = output .. "\n" .. output_limits.FULL_LIMIT_NOTE
  end

  view:finish()

  return { llm_output = output, output_limits = limits(), is_error = over_full_limit, body = buf }
end

local function header(input)
  local lines = select(2, input.code:gsub("\n", "\n")) + 1
  return lines .. " lines"
end

local function restore(input, output, is_error, ctx)
  local buf, view, highlight = build_body(ctx, input.code)
  if is_error then
    view:append(output)
  elseif output == NO_OUTPUT then
    view:append({ { "No output", "dim" } })
  else
    view:append_text(output)
  end
  view:finish()
  highlight()
  return buf
end

makima.api.register_tool({
  name = "code_execution",
  description = description,
  describe = describe,
  schema = schema,
  examples = examples,
  kind = "execute",
  audiences = { "main", "research_sub", "general_sub" },
  start_annotation = { field = "timeout", kind = "timeout" },
  start = start,
  handler = handler,
  header = header,
  restore = restore,
})

makima.api.register_prompt_hint({
  slot = "efficient_tools",
  content = "code_execution",
})
