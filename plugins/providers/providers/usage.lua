-- Quota rows for the host's provider usage: `{ kind, percentage, reset_at,
-- detail, ui_shortname_hint }`. A `kind` is a window built here, `CREDITS`
-- or `SUBSCRIPTION`.

local M = {}

M.CREDITS = "Credits"
M.SUBSCRIPTION = "Subscription"

local MAX_PERCENT = 100

function M.hours(count)
  return { Hours = count }
end

function M.days(count)
  return { Days = count }
end

-- A weekly window, scoped to {model} when given.
function M.weekly(model)
  return { Weekly = { model = model } }
end

function M.other(label)
  return { Other = label }
end

-- {value} rounded to a whole percent within 0-100, or nil for a non-number.
function M.percent(value)
  return type(value) == "number" and math.clamp(math.floor(value + 0.5), 0, MAX_PERCENT) or nil
end

return M
