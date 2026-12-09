-- Text the tool plugins share with each other and with the model.

local M = {}

-- Marks a failed tool result wherever the model meets one: a batch child or
-- a call `code_execution`'s `gather` kept going past.
M.ERROR_PREFIX = "[ERROR] "
M.CANCELLED = "cancelled"
-- The rule under a tool's header.
M.SEPARATOR = "──────"

-- {text} rendered as Markdown wrapped at {width}, or nil when rendering fails.
function M.markdown(text, width)
  local ok, lines = pcall(makima.ui.markdown, text, width)
  return ok and type(lines) == "table" and lines or nil
end

-- The Markdown lines of {text}, else {text} as one plain line.
function M.markdown_or_plain(text, width)
  local lines = M.markdown(text, width)
  if not lines or #lines == 0 then
    return { { { text, "" } } }
  end
  return lines
end

return M
