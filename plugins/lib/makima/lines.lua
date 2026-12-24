-- Line and whitespace helpers the plugins share. Lines split on "\n" only, so
-- `read`, `edit` and the matchers number line N the same way.

local M = {}

local LF = "\n"
local CR = "\r"

-- {text} cut at every "\n": n newlines give n + 1 pieces, so "a\n" is
-- { "a", "" } and "" is { "" }.
function M.split(text)
  local pieces = {}
  local pos = 1
  while true do
    local nl = text:find(LF, pos, true)
    if not nl then
      pieces[#pieces + 1] = text:sub(pos)
      return pieces
    end
    pieces[#pieces + 1] = text:sub(pos, nl - 1)
    pos = nl + 1
  end
end

-- The lines of file {content}: a final "\n" ends the last line instead of
-- starting an empty one, so "a\n" is { "a" } and "" is {}.
-- Options:
-- - `strip_cr`: drop one "\r" at the end of each line, for CRLF files.
-- - `empty_line`: "" is { "" }, one empty line an edit can replace or
--   insert, as a text without a final newline would be.
function M.of(content, opts)
  opts = opts or {}
  if content == "" then
    return opts.empty_line and { "" } or {}
  end
  local lines = M.split(content)
  if lines[#lines] == "" then
    lines[#lines] = nil
  end
  if opts.strip_cr then
    for i, line in ipairs(lines) do
      if line:sub(-1) == CR then
        lines[i] = line:sub(1, -2)
      end
    end
  end
  return lines
end

-- {text} without surrounding whitespace.
function M.trim(text)
  -- `^%s*(.-)%s*$` would scan a run of spaces inside {text} again from each
  -- space in it.
  local first = text:find("%S")
  return first and text:match(".*%S", first) or ""
end

return M
