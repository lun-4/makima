-- Concurrent tool dispatch. The host draws, saves and restores the calls a
-- batch makes, like those of any other tool. What is left to decide here is
-- which calls to make, and what the model reads of them:
--
--   1. `children` is the single source of truth for the model's text.
--   2. Every child ends through one door, `Batch:settle`, which refuses to run
--      twice.

local tool_text = require("makima.tool_text")

local NAME = "batch"
local MAX_BATCH_SIZE = 25
local EMPTY_ERROR = "provide at least one tool call"
local NESTED_ERROR = "cannot nest batch inside batch"
local DISCARDED_ERROR = string.format("maximum of %d tools per batch", MAX_BATCH_SIZE)
local SECTION_FMT = "## %s\n"
local SUMMARY_MIXED_FMT = "Executed %d/%d successfully. %d failed."
local SUMMARY_ALL_OK_FMT = "All %d tools executed successfully."
local SUMMARY_CUT_FMT = "[batch %s, %d of %d calls had finished]"
local CUT_BY_USER = "cancelled by user"
local CUT_BY = { timeout = "timed out" }
local RESETTLE_FMT = "batch: child %s settled twice (%s -> %s)"

local STATUS = { PENDING = "pending", RUNNING = "running", SUCCESS = "success", ERROR = "error" }
local TERMINAL = { [STATUS.SUCCESS] = true, [STATUS.ERROR] = true }

local description = string.format(
  [[Executes multiple independent tool calls concurrently to reduce round-trips.

Use batch when you have two or more independent tool calls in one step.

Rules:
- 1-%d tool calls per batch
- All calls run in parallel; order is not guaranteed
- Partial failures do not stop other calls
- Do not nest batch inside batch
- Do not use for dependent operations or when filtering results]],
  MAX_BATCH_SIZE
)

local schema = {
  type = "object",
  properties = {
    tool_calls = {
      type = "array",
      description = "Array of tool calls to execute in parallel",
      required = true,
      items = {
        description = "Tool invocation: { tool: string, parameters: object } or flat { tool: string, ...params }",
      },
    },
  },
}

local examples = {
  {
    tool_calls = {
      { tool = "glob", parameters = { pattern = "src/**/*.ts" } },
      { tool = "grep", parameters = { pattern = "import", include = "*.ts" } },
      { tool = "index", parameters = { path = "/project/index.ts" } },
    },
  },
}

--- Input normalization (pure) ---------------------------------------------

-- Models send entries in two shapes, { tool, parameters } and flat
-- { tool, ...params }, so accept either, or even both merged, as long
-- as no key appears twice.
local function normalize_entry(entry)
  if type(entry) ~= "table" then
    return nil, "batch entry must be an object"
  end
  local tool = entry.tool
  if type(tool) ~= "string" then
    return nil, "batch entry missing 'tool'"
  end
  -- Lua twin of `canonical_tool_name` (streaming.rs): strip GPT's
  -- `functions.` prefix so that the nested-batch guard matches.
  tool = tool:match("^functions%.(.+)") or tool
  local rest = {}
  local has_rest = false
  for k, v in pairs(entry) do
    if k ~= "tool" and k ~= "parameters" then
      rest[k] = v
      has_rest = true
    end
  end
  local nested = entry.parameters
  local params
  if nested == nil then
    if not has_rest then
      return nil, "batch entry missing 'parameters'"
    end
    params = rest
  elseif not has_rest then
    params = nested
  elseif type(nested) ~= "table" then
    return nil, "'parameters' must be an object when flat fields are also present"
  else
    params = rest
    for k, v in pairs(nested) do
      if params[k] ~= nil then
        return nil, "duplicate parameter '" .. k .. "' in both 'parameters' and flat fields"
      end
      params[k] = v
    end
  end
  return { tool = tool, params = params }
end

-- Entries past MAX_BATCH_SIZE and nested batches are refused, so they show up
-- but never run. Only a malformed entry fails the batch as a whole, and that
-- happens before anything runs.
local function prepare_children(tool_calls)
  if type(tool_calls) ~= "table" then
    return nil, "tool_calls must be an array"
  end
  local children = {}
  for i, entry in ipairs(tool_calls) do
    local c, err = normalize_entry(entry)
    if not c then
      return nil, err
    end
    c.status = STATUS.PENDING
    if i > MAX_BATCH_SIZE then
      c.refused = DISCARDED_ERROR
    elseif c.tool == NAME then
      c.refused = NESTED_ERROR
    end
    children[i] = c
  end
  return children
end

-- A batch that was cut short says so, even when every call ended well.
local function cut_summary(children, reason)
  local finished = 0
  for _, c in ipairs(children) do
    if not c.cut and not c.refused then
      finished = finished + 1
    end
  end
  return string.format(SUMMARY_CUT_FMT, CUT_BY[reason] or CUT_BY_USER, finished, #children)
end

-- batch_policy.rs pins this exact llm format; keep it byte-identical.
local function render_llm(children, cut_reason)
  local out = {}
  local total = #children
  local failed = 0
  for _, c in ipairs(children) do
    out[#out + 1] = string.format(SECTION_FMT, c.tool)
    if c.status == STATUS.SUCCESS then
      out[#out + 1] = c.output or ""
    else
      failed = failed + 1
      out[#out + 1] = tool_text.ERROR_PREFIX .. (c.output or "")
    end
    out[#out + 1] = "\n\n"
  end
  if cut_reason then
    out[#out + 1] = cut_summary(children, cut_reason)
  elseif failed > 0 then
    out[#out + 1] = string.format(SUMMARY_MIXED_FMT, total - failed, total, failed)
  else
    out[#out + 1] = string.format(SUMMARY_ALL_OK_FMT, total)
  end
  return table.concat(out)
end

local Batch = {}
Batch.__index = Batch

-- A child the sweep settled may be settled once more, when its own call
-- comes back and says how it really ended.
function Batch:settle(c, status, output)
  if TERMINAL[c.status] and not c.swept then
    error(string.format(RESETTLE_FMT, c.tool, c.status, status))
  end
  -- After the sweep a call that failed on its own looks like one that was cut
  -- short, so an error counts as cut.
  c.cut = c.swept and status == STATUS.ERROR
  c.swept = nil
  c.status = status
  c.output = output
end

function Batch:run_child(c, ctx)
  -- `gather` runs every fun it was handed, cancel or not, so a child the
  -- sweep already settled would go back to running and dispatch anyway.
  if TERMINAL[c.status] then
    return
  end
  if c.refused then
    makima.agent.refuse_call(ctx, c.tool, c.params, c.refused)
    self:settle(c, STATUS.ERROR, c.refused)
    return
  end
  c.status = STATUS.RUNNING
  local text, err = makima.agent.call_tool(ctx, c.tool, c.params, {
    -- A model batch keeps the child output compact; a batch a script asked
    -- for hands its own full mode down.
    output_mode = ctx:output_mode(),
  })
  -- The sweep may have settled this child mid-call. How the call ended is
  -- worth more than the sweep's bare reason: it brings the partial output, or
  -- a success that must not read as work that was never done.
  local swept = c.swept
  if err then
    self:settle(c, STATUS.ERROR, err)
  else
    self:settle(c, STATUS.SUCCESS, text)
  end
  if swept then
    ctx:finish(self:reply())
  end
end

function Batch:reply()
  return { llm_output = render_llm(self.children, self.cut_reason), is_error = self.cut_reason ~= nil }
end

-- Whatever is still non-terminal becomes a {reason} child, so the output
-- accounts for all of them.
function Batch:sweep_cancelled(reason)
  for _, c in ipairs(self.children) do
    if not TERMINAL[c.status] then
      self:settle(c, STATUS.ERROR, c.refused or reason)
      c.swept, c.cut = true, true
    end
  end
end

function Batch:run(ctx)
  local funs = {}
  for i, c in ipairs(self.children) do
    funs[i] = function()
      self:run_child(c, ctx)
    end
  end
  -- The finish covers the case where the host gives up on the whole handler:
  -- the model still gets per-child results rather than a bare "cancelled".
  -- Each child that comes back later replaces it with a fuller one.
  -- The reason is the model's only clue why the children stopped: a
  -- deadline must not read as an Esc it can never retry its way out of.
  makima.async.on_cancel(function(reason)
    self.cut_reason = reason
    self:sweep_cancelled(reason)
    ctx:finish(self:reply())
  end)
  makima.async.gather(funs)
  -- A child that never yields is shot inside this slice, so `gather` can
  -- return before the hook ever ran: the token still knows.
  self.cut_reason = self.cut_reason or ctx:cancelled() and tool_text.CANCELLED or nil
  self:sweep_cancelled(self.cut_reason or tool_text.CANCELLED)
end

local function handler(input, ctx)
  local children, err = prepare_children(input.tool_calls)
  if not children then
    return { llm_output = err, is_error = true }
  end
  if #children == 0 then
    return { llm_output = EMPTY_ERROR, is_error = true }
  end

  local batch = setmetatable({ children = children }, Batch)
  batch:run(ctx)

  return batch:reply()
end

makima.api.register_tool({
  name = NAME,
  description = description,
  kind = "execute",
  children = "result",
  audiences = { "main", "research_sub", "general_sub" },
  schema = schema,
  examples = examples,
  header = function(input)
    return #(input.tool_calls or {}) .. " tools"
  end,
  handler = handler,
})

makima.api.register_prompt_hint({
  slot = "efficient_tools",
  content = "batch",
})
