-- The shared truncate/expand body that tool plugins render through.
--
-- A view that can collapse wires its buf's click to `toggle`; a caller with
-- its own click targets registers its handler after `new`, which replaces
-- it. Click handlers get `ev.row`, a 1-based line in this buf; 0 means the
-- click landed outside it (the header). Expansion is never stored: the UI
-- records clicked rows and replays them through `restore` in order, so
-- `toggle` stays a pure flag flip + re-render, deterministic across replays.
-- Async highlighting goes through `makima.async.run`; during restore the
-- runtime runs those tasks inline before snapshotting.
local tool_text = require("makima.tool_text")

local ToolView = {}
ToolView.__index = ToolView

-- How often a streaming view redraws, in seconds: often enough to look live.
local STREAM_FLUSH_INTERVAL = 0.05
-- Sized for the narrowest body, that of a call two calls deep: the gutter (1),
-- two indents (2 + 2) and the column the transcript keeps for its scrollbar.
ToolView.BODY_CHROME_COLS = 6
-- The narrowest a body is drawn, however small the terminal.
ToolView.MIN_BODY_COLS = 20
local MARKDOWN_EXTENSIONS = { md = true, markdown = true }
-- What a file without an extension is taken for.
local DEFAULT_EXTENSION = "md"

local function format_line_nr(fmt, idx)
  return { string.format(fmt, idx), "line_nr" }
end

-- Right aligned, so the content column stays put when a number gains a digit.
-- Formats the number alone, callers add their own separator.
function ToolView.line_nr_fmt(max_line_nr)
  return "%" .. #tostring(max_line_nr) .. "d"
end

-- Truncate a UTF-8 string at a byte boundary that is also a codepoint
-- boundary, appending an ellipsis if truncation happened.
local function utf8_truncate_bytes(s, max_bytes)
  if #s <= max_bytes then
    return s
  end
  if max_bytes <= 0 then
    return ""
  end
  local i = max_bytes
  while i > 0 do
    local next_b = s:byte(i + 1)
    if not next_b or next_b < 0x80 or next_b >= 0xC0 then
      break
    end
    i = i - 1
  end
  if i <= 0 then
    return "…"
  end
  return s:sub(1, i) .. "[line truncated]"
end

local function line_text_bytes(line)
  if type(line) == "string" then
    return #line
  end
  local n = 0
  for _, span in ipairs(line) do
    if type(span) == "string" then
      n = n + #span
    else
      n = n + #(span[1] or "")
    end
  end
  return n
end

local function truncate_line(line, max_bytes)
  if not max_bytes or max_bytes <= 0 then
    return line
  end
  if type(line) == "string" then
    return utf8_truncate_bytes(line, max_bytes)
  end
  if line_text_bytes(line) <= max_bytes then
    return line
  end
  local out = {}
  local used = 0
  for _, span in ipairs(line) do
    if used >= max_bytes then
      break
    end
    local text, style
    if type(span) == "string" then
      text = span
    else
      text = span[1] or ""
      style = span[2]
    end
    local remaining = max_bytes - used
    if #text > remaining then
      out[#out + 1] = { utf8_truncate_bytes(text, remaining), style }
      break
    end
    out[#out + 1] = { text, style }
    used = used + #text
  end
  return out
end

-- opts: max_lines (default 80) shown while collapsed, keep "head"|"tail"
-- (default "tail"), max_expand_lines (default 2000) kept for expansion,
-- max_line_bytes (optional) per-line byte cap. Lines are cut before they are
-- stored, so a view holds no more of them than it can show.
function ToolView.new(buf, opts)
  local self = setmetatable({}, ToolView)
  self.buf = buf
  self.max = (opts and opts.max_lines) or 80
  self.keep = (opts and opts.keep) or "tail"
  self.max_expand_lines = (opts and opts.max_expand_lines) or 2000
  self.max_line_bytes = (opts and opts.max_line_bytes) or nil
  self.header = {}
  self.ring = {}
  self.ring_start = 1
  self.ring_count = 0
  self.skipped = 0
  self.all_lines = {}
  self.all_skipped = 0
  self.expanded = false
  self.ring_map = {}
  if self.max ~= math.huge then
    buf:on("click", function()
      self:toggle()
    end)
  end
  return self
end

-- Options for a view sized by the `[tool_output_lines]` setting {key} of
-- {ctx}, kept from the head. Fields of {extra} win.
function ToolView.tool_opts(ctx, key, extra)
  local tol = ctx and ctx:tool_output_lines()
  local opts = { max_lines = tol and tol[key], keep = "head" }
  for name, value in pairs(extra or {}) do
    opts[name] = value
  end
  return opts
end

function ToolView:set_header(lines)
  self.header = lines
  self:flush()
end

function ToolView:clear()
  self.ring = {}
  self.ring_start = 1
  self.ring_count = 0
  self.skipped = 0
  self.all_lines = {}
  self.all_skipped = 0
  self.ring_map = {}
  self:flush()
end

function ToolView:append(line)
  line = truncate_line(line, self.max_line_bytes)
  local all_idx
  if #self.all_lines < self.max_expand_lines then
    self.all_lines[#self.all_lines + 1] = line
    all_idx = #self.all_lines
  else
    self.all_skipped = self.all_skipped + 1
  end

  if self.keep == "head" then
    if self.ring_count < self.max then
      self.ring_count = self.ring_count + 1
      self.ring[self.ring_count] = line
      if all_idx then
        self.ring_map[self.ring_count] = all_idx
      end
      self:changed()
    else
      self.skipped = self.skipped + 1
    end
  else
    if self.ring_count < self.max then
      self.ring_count = self.ring_count + 1
      self.ring[self.ring_count] = line
      if all_idx then
        self.ring_map[self.ring_count] = all_idx
      end
    else
      self.ring[self.ring_start] = line
      if all_idx then
        self.ring_map[self.ring_start] = all_idx
      end
      self.ring_start = (self.ring_start % self.max) + 1
      self.skipped = self.skipped + 1
    end
    self:changed()
  end
end

-- A redraw costs every visible line, so a view fed by a running command
-- redraws at most once per STREAM_FLUSH_INTERVAL instead of on every append,
-- and one trailing redraw shows the lines that came after the last. Call it
-- from a handler, not from restore, which redraws once at `finish`.
function ToolView:stream()
  self.flush_interval = STREAM_FLUSH_INTERVAL
end

function ToolView:changed()
  if not self.flush_interval then
    return self:flush()
  end
  self.dirty = true
  if os.clock() - (self.flushed_at or -math.huge) >= self.flush_interval then
    return self:flush()
  end
  if self.redraw_scheduled then
    return
  end
  -- A wait that fails clears the flag too, so later appends schedule again.
  self.redraw_scheduled = true
  local started = pcall(makima.async.run, function()
    local slept = pcall(makima.async.sleep, math.ceil(self.flush_interval * 1000))
    self.redraw_scheduled = false
    if slept and self.dirty then
      self:flush()
    end
  end)
  if not started then
    self.redraw_scheduled = false
  end
end

function ToolView:append_text(text)
  for _, line in ipairs(makima.split(text, "\n")) do
    self:append(line)
  end
end

-- Append {content} with line numbers, then syntax-highlight it for {ext}
-- asynchronously. Returns false when {content} is empty.
function ToolView:set_highlight(content, ext)
  ext = ext or "md"
  if content:sub(-1) == "\n" then
    content = content:sub(1, -2)
  end
  if content == "" then
    return false
  end
  local lines = makima.split(content, "\n")

  local fmt = ToolView.line_nr_fmt(#lines) .. " "
  for idx, line in ipairs(lines) do
    self:append({ format_line_nr(fmt, idx), { line } })
  end

  makima.async.run(function()
    self:highlight(content, ext, function(idx, hl_line)
      return idx, { format_line_nr(fmt, idx), table.unpack(hl_line) }
    end)
  end)

  return true
end

-- The first {max} lines of {text} and how many lines follow them, found
-- without splitting the rest, which can hold millions of lines.
local function head_lines(text, max)
  local cut = 0
  for _ = 1, max do
    cut = string.find(text, "\n", cut + 1, true)
    if not cut then
      return text, 0
    end
  end
  local _, newlines = string.gsub(text, "\n", "\n")
  return string.sub(text, 1, cut - 1), newlines - max + 1
end

-- Shows {text} as plain lines at once and swaps in its Markdown rendering
-- from a background task, then calls {opts.on_rendered} so a caller that
-- draws the view into a buf of its own redraws. Rendering hops to the
-- highlight thread, which a busy machine can make slow, so a tool call must
-- never wait on it. An {opts.prefix} span starts every line, narrowing the
-- wrap width to fit it. Only the source lines the view keeps are rendered,
-- and the rest count as omitted. A rendering that shows no text keeps the
-- plain lines. Returns false when {text} is empty.
function ToolView:set_markdown(text, opts)
  opts = opts or {}
  if type(text) ~= "string" then
    return false
  end
  if text:sub(-1) == "\n" then
    text = text:sub(1, -2)
  end
  if text == "" then
    return false
  end
  local prefix = opts.prefix
  local function append_lines(lines)
    for _, line in ipairs(lines) do
      if prefix then
        table.insert(line, 1, { prefix, "dim" })
      end
      self:append(line)
    end
  end
  local omitted = 0
  if self.keep == "head" then
    text, omitted = head_lines(text, self.max_expand_lines)
  end
  local function count_omitted()
    self.skipped = self.skipped + omitted
    self.all_skipped = self.all_skipped + omitted
  end
  local plain = {}
  for _, line in ipairs(makima.split(text, "\n")) do
    plain[#plain + 1] = { { line } }
  end
  append_lines(plain)
  count_omitted()
  local prefix_cols = prefix and utf8.len(prefix) or 0
  local width =
    math.max(makima.ui.terminal_size().cols - ToolView.BODY_CHROME_COLS - prefix_cols, ToolView.MIN_BODY_COLS)
  makima.async.run(function()
    local lines = tool_text.markdown(text, width)
    if not lines or not tool_text.shows_text(lines) then
      return
    end
    self:clear()
    append_lines(lines)
    count_omitted()
    self:finish()
    if opts.on_rendered then
      opts.on_rendered()
    end
  end)
  return true
end

-- Shows {content} of the file at {path}: Markdown rendered, anything else
-- highlighted with line numbers. Returns false when {content} is empty.
function ToolView:set_document(content, path)
  local ext = path:match("%.([^%.]+)$") or DEFAULT_EXTENSION
  if MARKDOWN_EXTENSIONS[ext:lower()] then
    return self:set_markdown(content)
  end
  return self:set_highlight(content, ext)
end

-- Syntax-highlights {text} as {ext} (with `makima.ui.highlight` {hl_opts})
-- and redraws. {line_for}`(i, spans)` returns the index into `all_lines`
-- that highlighted row {i} replaces and the new line, or nil to leave it;
-- lines past the expansion cap are not kept, so they stay as they are.
function ToolView:highlight(text, ext, line_for, hl_opts)
  for i, spans in ipairs(makima.ui.highlight(text, ext, hl_opts) or {}) do
    local idx, line = line_for(i, spans)
    if idx and self.all_lines[idx] then
      self:update_line(idx, line)
    end
  end
  self:flush()
end

-- Content rows on screen, for callers with their own per-row click targets. A
-- single hidden line is drawn as itself instead of a notice, so it counts as
-- content too. Rows line up with `all_lines` under keep = "head"; keep = "tail"
-- prints its notice first and shifts them.
function ToolView:visible_count()
  if self.expanded then
    return #self.all_lines
  end
  return self.ring_count + (self:single_hidden_line() and 1 or 0)
end

-- The one hidden line, if the view kept it. Lines past the expansion cap, or
-- omitted from the source, are not kept, and a notice tells of them instead.
function ToolView:single_hidden_line()
  if self.skipped ~= 1 then
    return nil
  end
  return self.all_lines[self.keep == "tail" and 1 or self.ring_count + 1]
end

function ToolView:toggle()
  self.expanded = not self.expanded
  self:flush()
end

function ToolView:flush()
  local lines = {}

  for _, h in ipairs(self.header) do
    lines[#lines + 1] = truncate_line(h, self.max_line_bytes)
  end

  if self.expanded then
    for _, line in ipairs(self.all_lines) do
      lines[#lines + 1] = line
    end
    if self.all_skipped > 0 then
      lines[#lines + 1] = { { self.all_skipped .. " lines omitted", "dim" } }
    end
  else
    local hidden = self.skipped
    local notice = hidden > 0
        and (hidden == 1 and self:single_hidden_line() or { { "... (" .. hidden .. " lines) (click to expand)", "dim" } })
      or nil

    if self.keep == "tail" and notice then
      lines[#lines + 1] = notice
    end

    for i = 0, self.ring_count - 1 do
      -- Modulo only after the ring wrapped: `x % math.huge` is NaN in Luau,
      -- and uncapped views (max_lines = math.huge) never wrap.
      local idx = self.ring_start == 1 and (i + 1) or (((self.ring_start - 1 + i) % self.max) + 1)
      lines[#lines + 1] = self.ring[idx]
    end

    if self.keep == "head" and notice then
      lines[#lines + 1] = notice
    end
  end

  self.buf:set_lines(lines)
  self.dirty = false
  self.flushed_at = os.clock()
end

function ToolView:update_line(all_idx, line)
  line = truncate_line(line, self.max_line_bytes)
  self.all_lines[all_idx] = line
  for ri = 1, self.ring_count do
    if self.ring_map[ri] == all_idx then
      self.ring[ri] = line
      return
    end
  end
end

-- Call once after the last append so the collapsed notice renders.
function ToolView:finish()
  self.redraw_scheduled = false
  if self.dirty or (self.keep == "head" and self.skipped > 0) then
    self:flush()
  end
end

function ToolView.restore_lines(lines, opts)
  local buf = makima.ui.buf()
  local view = ToolView.new(buf, opts)
  for _, line in ipairs(lines) do
    view:append(line)
  end
  view:finish()
  return buf
end

-- Rebuild a collapsed view from a tool's saved llm_output, click-to-toggle
-- wired. For `restore` hooks.
function ToolView.restore(output, opts)
  return ToolView.restore_lines(makima.split(output, "\n"), opts)
end

-- Same, for tools whose live output goes through markdown (`format =
-- "markdown"`); {opts.width} is the wrap width. Errors stay plain, as they do
-- live.
function ToolView.restore_markdown(output, is_error, opts)
  if not is_error then
    local md_lines = tool_text.markdown(output, opts.width)
    if md_lines and tool_text.shows_text(md_lines) then
      return ToolView.restore_lines(md_lines, opts)
    end
  end
  return ToolView.restore(output, opts)
end

return ToolView
