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

-- Whether any of the Markdown {lines} shows some text. A note of only
-- reference definitions renders as one blank line.
function M.shows_text(lines)
  for _, line in ipairs(lines) do
    for _, span in ipairs(line) do
      if span[1] ~= "" then
        return true
      end
    end
  end
  return false
end

-- The Markdown lines of {text}, else {text} as one plain line.
function M.markdown_or_plain(text, width)
  local lines = M.markdown(text, width)
  if not lines or not M.shows_text(lines) then
    return { { { text, "" } } }
  end
  return lines
end

return M
