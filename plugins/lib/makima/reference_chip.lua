-- ReferenceChip: draws an intent token such as `<skill:rev>` as a chip of two
-- parts, its prefix in the color that the completion popup gives its kind and
-- its value beside it. The text that stands in for it is what the user types.

local ReferenceChip = {}

local VALUE_STYLE = "item_desc"

-- As the popup writes a value: in quotes when it has blanks, quotes or a
-- backslash.
local function typed(value)
  if not value:find('[%s"\\]') then
    return value
  end
  return '"' .. value:gsub('[\\"]', "\\%0") .. '"'
end

-- A renderer for `makima.api.register_reference_renderer` that colors the
-- prefix as completion items of `kind`.
function ReferenceChip.renderer(kind)
  local prefix_style = "completion." .. kind
  return function(ref)
    return {
      text = "@" .. ref.prefix .. ":" .. typed(ref.value),
      spans = { { ref.prefix, prefix_style }, { ref.value, VALUE_STYLE } },
      chip = true,
    }
  end
end

return ReferenceChip
