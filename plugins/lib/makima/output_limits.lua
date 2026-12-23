-- Shared per-tool output limit options, so the tools that support them
-- cannot drift apart.

local DEFAULT_MAX_OUTPUT_LINES = 2000
local DEFAULT_MAX_OUTPUT_BYTES = 50 * 1024
local DEFAULT_MAX_LINE_BYTES = 1000
-- Full mode promises the whole output, but the shared heap still needs a
-- ceiling. A line also costs a table slot and a string header, hence the
-- line count cap.
local FULL_OUTPUT_MAX_BYTES = 64 * 1024 * 1024
local FULL_OUTPUT_MAX_LINES = 1024 * 1024
-- Lines up to this size reach the collector whole, so the offload log keeps
-- long JSON or minified code intact. A line that never ends still stays out
-- of the shared heap.
local LOG_LINE_BYTES = 1024 * 1024
local UTF8_CONTINUATION = "^[\128-\191]"
-- `format_line_cut` in makima-agent/src/tools/truncation.rs, so mutation
-- guards reject a cut head line pasted back as file content.
local LINE_CUT_FMT = "[line cut: first %d of %d bytes]"

local M = {}

M.DEFAULT_MAX_LINE_BYTES = DEFAULT_MAX_LINE_BYTES
M.FULL_OUTPUT_MAX_BYTES = FULL_OUTPUT_MAX_BYTES
M.FULL_OUTPUT_MAX_LINES = FULL_OUTPUT_MAX_LINES
--- Appended where full-mode output passed the ceilings, which callers that
--- promised the whole output report as an error.
M.FULL_LIMIT_NOTE = "[output passed the full-mode limit of "
  .. FULL_OUTPUT_MAX_BYTES
  .. " bytes or "
  .. FULL_OUTPUT_MAX_LINES
  .. " lines; redirect it to a file to keep all of it]"
M.specs = {
  max_output_lines = { type = "integer", desc = "Override `agent.max_output_lines` for this tool's model output." },
  max_output_bytes = { type = "integer", desc = "Override `agent.max_output_bytes` for this tool's model output." },
}

--- Per-line cap, or nil for full output.
function M.line_bytes(ctx)
  if ctx:output_mode() ~= "full" then
    return ctx:config("max_line_bytes", DEFAULT_MAX_LINE_BYTES)
  end
end

function M.extend(spec)
  for name, s in pairs(M.specs) do
    spec[name] = s
  end
  return spec
end

--- Returns max_lines, max_bytes: tool override when set, agent-wide otherwise.
--- Full output returns nil, nil.
function M.resolve(opts, ctx)
  if ctx:output_mode() == "full" then
    return nil, nil
  end
  return opts.max_output_lines or ctx:config("max_output_lines", DEFAULT_MAX_OUTPUT_LINES),
    opts.max_output_bytes or ctx:config("max_output_bytes", DEFAULT_MAX_OUTPUT_BYTES)
end

local function utf8_prefix(line, max_bytes)
  local cut = max_bytes
  while cut > 0 and line:find(UTF8_CONTINUATION, cut + 1) do
    cut = cut - 1
  end
  return line:sub(1, cut)
end

-- Each end gets half of every limit, the head taking the odd one.
local function budgets(max_lines, max_bytes)
  local head_lines, head_bytes = math.ceil(max_lines / 2), math.ceil(max_bytes / 2)
  return head_lines, head_bytes, max_lines - head_lines, max_bytes - head_bytes
end

-- How many of {lines} the head keeps, its text, and how many bytes of the
-- output that text holds. A first line too long for the head still opens it,
-- cut to a UTF-8 prefix that names its cut, unless not even the cut marker
-- fits. {first_bytes} is that line's uncut length.
local function take_head(lines, head_lines, head_bytes, first_bytes)
  local head_end, bytes = 0, 0
  while head_end < head_lines and head_end < #lines and bytes + #lines[head_end + 1] + 1 <= head_bytes do
    head_end = head_end + 1
    bytes = bytes + #lines[head_end] + 1
  end
  if head_end > 0 then
    local head = table.concat(lines, "\n", 1, head_end)
    return head_end, head, #head
  end
  local room = head_bytes - #LINE_CUT_FMT:format(first_bytes, first_bytes)
  if head_lines == 0 or room <= 0 then
    return 0, "", 0
  end
  local kept = utf8_prefix(lines[1], room)
  return 1, kept .. LINE_CUT_FMT:format(#kept, first_bytes), #kept
end

local Collector = {}
Collector.__index = Collector

--- Collects streamed lines within the model limits, holding no more than
--- they allow while the lines arrive: every line while the output fits,
--- then a fixed head and a sliding tail window. nil limits (full mode) fall
--- back to the full-mode ceilings. With {ctx}, the collector opens
--- `ctx:offload_log()` right before it drops its first line, writes every
--- line to it from the start, and the cut reply names it. When an output hook
--- filters {ctx}'s call, the collector keeps the whole output up to the
--- full-mode ceilings, and the host limits what the hook returns.
---
--- Its `max_line_bytes` is the option of that name for `jobstart`.
function M.collector(max_lines, max_bytes, ctx)
  local hooked = ctx ~= nil and ctx:output_hooked()
  return setmetatable({
    max_lines = not hooked and max_lines or FULL_OUTPUT_MAX_LINES,
    max_bytes = not hooked and max_bytes or FULL_OUTPUT_MAX_BYTES,
    max_line_bytes = not hooked and max_bytes and math.max(max_bytes, LOG_LINE_BYTES) or nil,
    host_limits = { preview = "head_tail", max_lines = max_lines, max_bytes = max_bytes },
    hooked = hooked,
    ctx = ctx,
    lines = {},
    line_count = 0,
    byte_count = 0,
  }, Collector)
end

local function push_tail(self, line)
  local tail = self.tail
  self.tail_last = self.tail_last + 1
  tail[self.tail_last] = line
  self.tail_used = self.tail_used + #line + 1
  -- The tail is the longest suffix within both tail budgets, so the oldest
  -- lines leave until the rest fits.
  while
    self.tail_first <= self.tail_last
    and (self.tail_last - self.tail_first + 1 > self.tail_lines or self.tail_used > self.tail_bytes)
  do
    self.tail_used = self.tail_used - #tail[self.tail_first] - 1
    tail[self.tail_first] = nil
    self.tail_first = self.tail_first + 1
  end
end

local function log_write(self, text)
  if not self.log or self.log_err then
    return
  end
  local ok, err = self.log:write(text)
  if not ok then
    self.log_err = err
  end
end

-- Opens the log with everything collected so far, so it misses no line.
local function open_log(self)
  if not self.ctx then
    return
  end
  local log, err = self.ctx:offload_log()
  if not log then
    self.log_err = err
    return
  end
  self.log = log
  log_write(self, table.concat(self.lines, "\n") .. "\n")
end

local function start_cut(self)
  local lines = self.lines
  open_log(self)
  local head_lines, head_bytes, tail_lines, tail_bytes = budgets(self.max_lines, self.max_bytes)
  self.head_end, self.head, self.head_kept = take_head(lines, head_lines, head_bytes, self.first_bytes)
  self.tail_lines, self.tail_bytes = tail_lines, tail_bytes
  self.tail, self.tail_first, self.tail_last, self.tail_used = {}, 1, 0, 0
  self.lines = nil
  for i = self.head_end + 1, #lines do
    push_tail(self, lines[i])
  end
end

-- What one more line of {bytes} adds to the output, its newline included.
local function added_bytes(self, bytes)
  return bytes + (self.line_count > 0 and 1 or 0)
end

--- Adds {line}. {bytes} is its length before a reader cut it, the fourth
--- argument of a `jobstart` line callback, so the marker counts what the cut
--- dropped too. Defaults to `#line`.
function Collector:append(line, bytes)
  bytes = bytes or #line
  if self.line_count == 0 then
    self.first_bytes = bytes
  end
  local fits = not self.head
    and self.line_count < self.max_lines
    and self.byte_count + added_bytes(self, bytes) <= self.max_bytes
  self.byte_count = self.byte_count + added_bytes(self, bytes)
  self.line_count = self.line_count + 1
  if self.head then
    push_tail(self, line)
    log_write(self, line .. "\n")
    return
  end
  self.lines[#self.lines + 1] = line
  if not fits then
    start_cut(self)
  end
end

--- Whether nothing was printed.
function Collector:empty()
  return self.byte_count == 0
end

--- Whether the collector has dropped anything.
function Collector:truncated()
  return self.head ~= nil
end

--- Writes out and closes the offload log, if one opened.
function Collector:close()
  if not self.log then
    return
  end
  local ok, err = self.log:close()
  if not ok and not self.log_err then
    self.log_err = err
  end
end

-- Where the dropped lines can be read, for the marker.
local function log_note(self)
  if self.log and not self.log_err then
    return "; full output in " .. self.log.path .. ", read it with read or grep"
  end
  if self.log then
    return "; output log " .. self.log.path .. " is incomplete: " .. tostring(self.log_err)
  end
  if self.log_err then
    return "; full output not saved: " .. tostring(self.log_err)
  end
  return ""
end

--- The collected text: every line while it fit, else the head, a marker
--- naming what was dropped and where to find it, and the tail.
function Collector:result()
  if not self.head then
    return table.concat(self.lines, "\n")
  end
  local kept = self.tail_last - self.tail_first + 1
  local tail = table.concat(self.tail, "\n", self.tail_first, self.tail_last)
  local dropped_lines = self.line_count - self.head_end - kept
  local dropped_bytes = self.byte_count - self.head_kept - #tail
  local parts = {}
  if self.head ~= "" then
    parts[#parts + 1] = self.head
  end
  parts[#parts + 1] = "[truncated " .. dropped_lines .. " lines, " .. dropped_bytes .. " bytes" .. log_note(self) .. "]"
  if kept > 0 then
    parts[#parts + 1] = tail
  end
  return table.concat(parts, "\n\n")
end

--- Closes the log and returns the reply's text, with {trailer} as its last
--- line, and the `output_limits` to return with it. The limits are nil once
--- the collector has cut the text: the host would save the cut text instead of
--- the full log.
function Collector:reply(trailer)
  self:close()
  local output = self:result()
  if self.head and not self.hooked then
    return trailer and output .. "\n" .. trailer or output, nil
  end
  self.host_limits.trailer = trailer
  return output, self.host_limits
end

return M
