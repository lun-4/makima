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
-- guards reject a cut line pasted back as file content.
local LINE_CUT_FMT = "[line cut: %s %d of %d bytes]"
local SEPARATOR = "\n\n"
-- The words of `INSPECTION_ADVICE` in makima-agent/src/tools/offload.rs.
local INSPECTION_ADVICE = "; inspect with read or grep; use bash for long lines"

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

local function utf8_suffix(line, max_bytes)
  local start = math.max(#line - max_bytes + 1, 1)
  while line:find(UTF8_CONTINUATION, start) do
    start = start + 1
  end
  return line:sub(start)
end

-- Each end gets half of every limit, the head taking the odd one.
local function budgets(max_lines, max_bytes)
  local head_lines, head_bytes = math.ceil(max_lines / 2), math.ceil(max_bytes / 2)
  return head_lines, head_bytes, max_lines - head_lines, max_bytes - head_bytes
end

-- How many lines from index {from} on, walking by {step}, fit the budget,
-- and how many bytes they take joined.
local function fit(lines, from, step, max_lines, max_bytes)
  local count, bytes = 0, 0
  while count < max_lines and lines[from + count * step] do
    local cost = #lines[from + count * step] + (count > 0 and 1 or 0)
    if bytes + cost > max_bytes then
      break
    end
    count, bytes = count + 1, bytes + cost
  end
  return count, bytes
end

-- One end of a cut reply: the lines that fit from its {outer} index inwards,
-- how many, and how many bytes of the output they hold. When not even the
-- outer line fits, it is cut instead. That line was {uncut} bytes long, and
-- {side} ("first" | "last") is the part of it to keep.
local function take_end(lines, outer, step, max_lines, max_bytes, uncut, side)
  if not lines[outer] or max_lines < 1 then
    return nil, 0, 0
  end
  if #lines[outer] == uncut then
    local count, bytes = fit(lines, outer, step, max_lines, max_bytes)
    if count > 0 then
      local inner = outer + (count - 1) * step
      return table.concat(lines, "\n", math.min(outer, inner), math.max(outer, inner)), count, bytes
    end
  end
  local room = max_bytes - #LINE_CUT_FMT:format(side, uncut, uncut)
  local kept = room > 0 and (side == "first" and utf8_prefix or utf8_suffix)(lines[outer], room) or ""
  if kept == "" then
    return nil, 0, 0
  end
  return kept .. LINE_CUT_FMT:format(side, #kept, uncut), 1, #kept
end

local function truncation_marker(lines, bytes, note)
  local dropped = lines > 0 and lines .. " lines, " or ""
  return "[truncated " .. dropped .. bytes .. " bytes" .. note .. "]"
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
    blank = true,
    -- Bytes given to the log, and bytes a reader skipped before that.
    logged = 0,
    skipped = 0,
  }, Collector)
end

-- The tail is the longest run of last lines within its budget. A last line
-- over the budget is the whole tail, cut to the part a reply can show, until
-- the next line replaces it. The lines sit in a ring with room for one more
-- than the budget: a window that slides on through a table makes Luau rebuild
-- the table over and over.
local function push_tail(self, line, bytes)
  if bytes > self.tail_bytes or self.tail_cut then
    self.tail, self.tail_first, self.tail_last, self.tail_used = {}, 0, -1, 0
  end
  self.tail_cut = bytes > self.tail_bytes
  if self.tail_cut then
    line = (self.last_side == "first" and utf8_prefix or utf8_suffix)(line, self.tail_bytes)
  end
  local tail, size = self.tail, self.tail_lines + 1
  self.tail_last = self.tail_last + 1
  tail[self.tail_last % size + 1] = line
  self.tail_used = self.tail_used + #line + 1
  while
    self.tail_first <= self.tail_last
    and (self.tail_last - self.tail_first + 1 > self.tail_lines or self.tail_used > self.tail_bytes + 1)
  do
    local slot = self.tail_first % size + 1
    self.tail_used = self.tail_used - #tail[slot] - 1
    tail[slot] = nil
    self.tail_first = self.tail_first + 1
  end
end

-- The lines of the tail in order.
local function tail_window(self)
  local lines, size = {}, self.tail_lines + 1
  for i = self.tail_first, self.tail_last do
    lines[#lines + 1] = self.tail[i % size + 1]
  end
  return lines
end

local function log_write(self, text)
  if not self.log then
    return
  end
  self.logged = self.logged + #text
  if self.log_err then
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
  local head_end = fit(lines, 1, 1, head_lines, head_bytes)
  self.head = table.move(lines, 1, head_end, 1, {})
  if head_end == 0 and head_lines > 0 then
    -- Alone, a long line may fill the whole reply.
    self.head[1] = utf8_prefix(lines[1], #lines == 1 and self.max_bytes or head_bytes)
    head_end = 1
  end
  -- A limit below zero keeps no line, and the ring needs a slot.
  self.head_bytes, self.tail_lines, self.tail_bytes = head_bytes, math.max(tail_lines, 0), tail_bytes
  self.tail, self.tail_first, self.tail_last, self.tail_used = {}, 0, -1, 0
  self.lines = nil
  for i = head_end + 1, #lines do
    push_tail(self, lines[i], i == #lines and self.last_bytes or #lines[i])
  end
end

-- What one more line of {bytes} adds to the output, its newline included.
local function added_bytes(self, bytes)
  return bytes + (self.line_count > 0 and 1 or 0)
end

--- Adds {line}. {bytes} is its length before a reader cut it, the fourth
--- argument of a `jobstart` line callback, so the marker counts what the cut
--- dropped too. It counts only when it is over `max_line_bytes`.
function Collector:append(line, bytes)
  -- The reader skipped the end of a line it cut, so only its start is left.
  local reader_cap = self.max_line_bytes or FULL_OUTPUT_MAX_BYTES
  local cut_by_reader = bytes ~= nil and bytes > reader_cap
  bytes = cut_by_reader and bytes or #line
  if self.line_count == 0 then
    self.first_bytes = bytes
  end
  self.last_bytes, self.last_side = bytes, cut_by_reader and "first" or "last"
  self.blank = self.blank and not line:find("%S")
  self.skipped = self.skipped + (cut_by_reader and bytes - reader_cap or 0)
  local fits = not self.head
    and self.line_count < self.max_lines
    and self.byte_count + added_bytes(self, bytes) <= self.max_bytes
  self.byte_count = self.byte_count + added_bytes(self, bytes)
  self.line_count = self.line_count + 1
  if self.head then
    if self.line_count == 2 and self.head[1] then
      self.head[1] = utf8_prefix(self.head[1], self.head_bytes)
    end
    push_tail(self, line, bytes)
    log_write(self, line .. "\n")
    return
  end
  self.lines[#self.lines + 1] = line
  if not fits then
    start_cut(self)
  end
end

--- Whether nothing visible was printed: no line, or a few blank ones.
function Collector:empty()
  return self.blank and not self.head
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

-- Where the dropped lines can be read, for the marker, and how much of the
-- output is not there either.
local function log_note(self)
  local saved = self.log and self.log.saved_bytes or 0
  if saved == 0 then
    return self.log_err and "; full output not saved: " .. tostring(self.log_err) or ""
  end
  local missing = self.logged - saved + self.skipped
  if missing == 0 then
    return "; full output in " .. self.log.path .. INSPECTION_ADVICE
  end
  return ("; %d bytes of the output saved to %s, %d bytes not saved%s%s"):format(
    saved,
    self.log.path,
    missing,
    self.log_err and " (" .. tostring(self.log_err) .. ")" or "",
    INSPECTION_ADVICE
  )
end

--- The collected text: every line while it fit, else the head, a marker
--- naming what was dropped and where to find it, and the tail, with {trailer}
--- as the last line. A cut text stays within the limits, marker and {trailer}
--- included. Those two are never cut, so when they alone pass the limits they
--- are all there is.
function Collector:result(trailer)
  local ending = trailer and "\n" .. trailer or ""
  if not self.head then
    return table.concat(self.lines, "\n") .. ending
  end
  local note = log_note(self)
  -- No count can get wider than the whole output's.
  local widest = truncation_marker(self.line_count, self.byte_count, note) .. ending
  local head_lines = self.max_lines - select(2, (widest .. SEPARATOR):gsub("\n", ""))
  local head_bytes = self.max_bytes - #widest - #SEPARATOR
  local tail_lines, tail_bytes = 0, 0
  -- A single line gets all the room, and so does the head when a tail with
  -- its own blank line would not fit.
  if self.line_count > 1 and head_lines > 2 then
    head_lines, head_bytes, tail_lines, tail_bytes = budgets(head_lines - 1, head_bytes - #SEPARATOR)
  end
  local head, head_count, head_kept = take_end(self.head, 1, 1, head_lines, head_bytes, self.first_bytes, "first")
  local window = tail_window(self)
  local tail, tail_count, tail_kept =
    take_end(window, #window, -1, tail_lines, tail_bytes, self.last_bytes, self.last_side)
  local parts = {}
  parts[#parts + 1] = head
  parts[#parts + 1] =
    truncation_marker(self.line_count - head_count - tail_count, self.byte_count - head_kept - tail_kept, note)
  parts[#parts + 1] = tail
  return table.concat(parts, SEPARATOR) .. ending
end

--- Closes the log and returns the reply's text, with {trailer} as its last
--- line, and the `output_limits` to return with it. The limits are nil once
--- the collector has cut the text: the host would save the cut text instead of
--- the full log.
function Collector:reply(trailer)
  self:close()
  if self.head and not self.hooked then
    return self:result(trailer), nil
  end
  self.host_limits.trailer = trailer
  return self:result(), self.host_limits
end

return M
