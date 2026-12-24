local ToolView = require("makima.tool_view")
local shorten_path = require("makima.shorten_path")
local output_limits = require("makima.output_limits")
local text_lines = require("makima.lines")
local regular_file = require("makima.regular_file")

local DESCRIPTION = [[Read a file. Returns contents with line numbers (1-indexed).

- Supports absolute, relative, and ~/ paths.
- **offset** and **limit** are required. Use offset=1 to read from the first line.
- Use limit=0 to read until the end of file (capped at 2000 lines in compact mode).
- Use the **index** tool or **grep** tool first to find the offset and limit.
- Only read the sections you actually need.
- Use `wc -l` to check total number of lines before reading to decide a reasonable limit.
- When output ends with `[file truncated, N lines remaining]`, continue from the next offset.
- Do not reread the same range (same file and same offset).
- Prefer grep to locate content instead of scanning full files.
- Call in parallel when reading multiple files.
- Avoid tiny repeated slices - read a larger window if you need more context.]]

-- Kept small, because it is saved with the read and parsed again on restore.
local MAX_TEXT_ABOVE_BYTES = 4096

local opts = makima.api.register_options(output_limits.extend({}))

-- The text above the window, which tells the highlighter whether the window
-- opens inside a string or a comment. When it does not all fit, it must not
-- start inside one itself, because strings and code would then swap. So it
-- starts at the least indented line, which is rarely inside one, and is left
-- out when that line is no less indented than the window.
local function text_above(all_lines, start, lines)
  local least
  for _, line in ipairs(lines) do
    least = least or line:find("%S")
  end
  if not least then
    return nil
  end

  local first, bytes = start, 0
  for i = start - 1, 1, -1 do
    bytes = bytes + #all_lines[i] + 1
    if bytes > MAX_TEXT_ABOVE_BYTES then
      break
    end
    local indent = all_lines[i]:find("%S")
    if i == 1 or (indent and indent < least) then
      first, least = i, indent
    end
  end
  return first < start and table.concat(all_lines, "\n", first, start - 1) .. "\n" or nil
end

local function build_file_view(lines, start_line, total_lines, path, above, ctx)
  local buf = makima.ui.buf()
  local view = ToolView.new(buf, ToolView.tool_opts(ctx, "read"))
  local nr_fmt = ToolView.line_nr_fmt(start_line + #lines - 1) .. " "

  for i, line in ipairs(lines) do
    view:append({ { string.format(nr_fmt, start_line + i - 1), "line_nr" }, { line } })
  end

  local trunc_start = start_line + #lines
  if trunc_start <= total_lines then
    view:append({
      {
        string.format(
          "... Truncated %d lines. Use offset=%d to read further.",
          total_lines - trunc_start + 1,
          trunc_start
        ),
        "dim",
      },
    })
  end

  view:finish()

  local ext = path:match("%.([^%.]+)$") or ""
  makima.async.run(function()
    view:highlight(table.concat(lines, "\n"), ext, function(i, spans)
      local plain = view.all_lines[i]
      return i, plain and { plain[1], table.unpack(spans) }
    end, { prefix = above })
  end)
  return buf
end

local function read_file(path, offset, limit, ctx)
  local commit_read = ctx:capture_read(path)
  local content, err = makima.fs.read(path)
  if not content then
    return { llm_output = "read error: " .. tostring(err), is_error = true }
  end
  commit_read()

  local all_lines = text_lines.of(content, { strip_cr = true })
  local total_lines = #all_lines

  local start = math.max(math.floor(offset), 1)
  local max_output_lines, max_bytes = output_limits.resolve(opts, ctx)
  local max_lines = limit == 0 and total_lines or limit
  if max_output_lines then
    max_lines = math.min(max_lines, max_output_lines)
  end
  local max_line_bytes = output_limits.line_bytes(ctx)

  local lines = {}
  for i = start, math.min(start + max_lines - 1, total_lines) do
    lines[#lines + 1] = max_line_bytes and makima.text.truncate_line(all_lines[i], max_line_bytes) or all_lines[i]
  end

  local parts = {}
  local nr_fmt = ToolView.line_nr_fmt(start + #lines - 1) .. ": %s"
  for i, line in ipairs(lines) do
    parts[#parts + 1] = string.format(nr_fmt, start + i - 1, line)
  end
  local trunc_start = start + #lines
  local remaining_lines = trunc_start <= total_lines and total_lines - trunc_start + 1 or 0
  local text = table.concat(parts, "\n")
  local llm_output = text == "" and text
    or makima.text.truncate_file(text, max_lines, max_bytes or #text, remaining_lines)

  local shown = #lines
  local annotation = shown < total_lines and string.format("%d of %d lines", shown, total_lines)
    or string.format("%d lines", shown)

  local basename = path:match("([^/]+)$")
  if not ctx:is_instruction_file(basename) then
    local parent = makima.fs.dirname(path)
    if parent then
      local instructions = ctx:find_instructions(parent)
      if #instructions > 0 then
        return {
          llm_output = llm_output,
          body = ToolView.restore(llm_output, ToolView.tool_opts(ctx, "read")),
          annotation = annotation,
          instructions = instructions,
        }
      end
    end
  end

  local above = text_above(all_lines, start, lines)
  return {
    llm_output = llm_output,
    body = build_file_view(lines, start, total_lines, path, above, ctx),
    annotation = annotation,
    -- What the view was built from, kept so restore can build it again.
    state = { lines = lines, start_line = start, total_lines = total_lines, path = path, above = above },
  }
end

makima.api.register_prompt_hint({
  slot = "tool_usage",
  content = [[
- When using the **read** tool, only read the sections you actually need.
- Use `wc -l` to check total number of lines before reading to decide a reasonable **read** tool limit.]],
})

makima.api.register_tool({
  name = "read",
  kind = "read",
  description = DESCRIPTION,

  schema = {
    type = "object",
    properties = {
      path = {
        type = "string",
        description = "Absolute path to the file",
        required = true,
        alias = "file_path",
      },
      offset = {
        type = "integer",
        description = "Line number to start from (1-indexed). Use 1 for the first line.",
        required = true,
      },
      limit = {
        type = "integer",
        description = "Max number of lines to read. Use 0 to read until end of file (capped at 2000 lines in compact mode).",
        required = true,
      },
    },
  },

  header = function(input)
    local buf = makima.ui.buf()
    local s = shorten_path(input.path or "")
    local start = input.offset or 1
    if input.limit and input.limit > 0 then
      s = s .. ":" .. start .. "-" .. (start + input.limit - 1)
    else
      s = s .. ":" .. start
    end
    buf:line({ { s, "path" } })
    return buf
  end,

  -- Same view as the live handler, so an expand that goes through restore
  -- keeps its highlighting. Sessions saved without state get the plain view.
  restore = function(_input, output, _is_error, ctx)
    local st = ctx:state()
    if not (st and type(st.lines) == "table" and st.start_line and st.total_lines and st.path) then
      return ToolView.restore(output, ToolView.tool_opts(ctx, "read"))
    end
    return build_file_view(st.lines, st.start_line, st.total_lines, st.path, st.above, ctx)
  end,

  handler = function(input, ctx)
    local raw = input.path
    if not raw then
      return { llm_output = "error: path is required", is_error = true }
    end
    local path, path_err = ctx:resolve_path(raw)
    if not path then
      return { llm_output = "error: " .. tostring(path_err), is_error = true }
    end
    local meta = makima.fs.metadata(path)
    if not meta then
      return { llm_output = "error: path not found: " .. path, is_error = true }
    end
    if meta.is_dir then
      return { llm_output = "error: path is a directory, use the list tool instead", is_error = true }
    end
    local kind_err = regular_file.check(path, meta)
    if kind_err then
      return { llm_output = "error: " .. kind_err, is_error = true }
    end
    return read_file(path, input.offset, input.limit, ctx)
  end,
})
