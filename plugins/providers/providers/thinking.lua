-- Maps the requested thinking setting (`request.thinking`: `{ kind = "off" }`,
-- `{ kind = "adaptive" }`, `{ kind = "effort", level }` or
-- `{ kind = "budget", tokens }`) onto what one API can express. Providers
-- encode the result as returned.

local M = {}

M.MIN_BUDGET = 1024
M.FALLBACK_MAX_BUDGET = 32768
M.LEVELS = { "minimal", "low", "medium", "high", "xhigh", "max" }
M.OFF = "none"

-- What Claude takes from 4.7, the first that only thinks adaptively.
local CLAUDE_LEVELS = { "low", "medium", "high", "xhigh", "max" }
local BUDGET_FIELD = "thinking_budget_tokens"
local PERCENT = { minimal = 10, low = 20, medium = 40, high = 60, xhigh = 80, max = 100 }
local RANK = {}
local SETTINGS = { off = { kind = "off" }, adaptive = { kind = "adaptive" } }
for rank, level in ipairs(M.LEVELS) do
  RANK[level] = rank
  SETTINGS[level] = { kind = "effort", level = level }
end

-- How an API spells thinking: the levels it accepts (ascending; nil when it
-- names none), what adaptive maps to (nil sends nothing and lets the API
-- decide), and an explicit off (nil sends nothing, false when the model thinks
-- whatever a request says). With `budget` every level is sent as a token count.
M.dialects = {
  standard = { supported = { "minimal", "low", "medium", "high" }, adaptive = "medium" },
  prefer_high = { supported = { "low", "medium", "high" }, adaptive = "high" },
  high_only = { supported = { "high" }, adaptive = "high" },
  glm = { supported = { "high", "xhigh" }, adaptive = "high", off = "none" },
  deepseek = { supported = { "max" } },
  anthropic_adaptive = { supported = CLAUDE_LEVELS },
  anthropic_default_on = { supported = CLAUDE_LEVELS, off = "none" },
  anthropic_always_on = { supported = CLAUDE_LEVELS, off = false },
  anthropic_budget = { budget = true, adaptive = "high" },
  gemini = { supported = { "low", "medium", "high" }, off = false },
  tensorx = { supported = { "low", "medium", "high" }, adaptive = "high", off = "none" },
  tokens = { budget = true },
  tokens_default_on = { budget = true, off = "none" },
  tokens_always_on = { budget = true, off = false },
  toggle = {},
}

-- The most thinking one request may spend: half the model's declared output
-- window, at least `MIN_BUDGET`. Nil when the window is unknown.
function M.max_budget(model)
  local window = model.max_output_tokens
  return window and math.max(math.floor(window / 2), M.MIN_BUDGET)
end

function M.level_budget(level, max)
  max = math.max(max, M.MIN_BUDGET)
  return math.clamp(math.floor(max * PERCENT[level] / 100), M.MIN_BUDGET, max)
end

function M.budget_level(tokens, max)
  local percent = math.floor(tokens * 100 / math.max(max, 1))
  for _, level in ipairs(M.LEVELS) do
    if PERCENT[level] >= percent then
      return level
    end
  end
  return "max"
end

-- The effort levels among {values}, ascending and without repeats, and
-- whether {values} also names `none`, an explicit off.
function M.parse_levels(values)
  local levels = {}
  for _, level in ipairs(M.LEVELS) do
    if table.find(values, level) then
      levels[#levels + 1] = level
    end
  end
  return levels, table.find(values, M.OFF) ~= nil
end

-- The closest of {supported} at or below {level}, else the lowest supported.
function M.snap(level, supported)
  if #supported == 0 or table.find(supported, level) then
    return level
  end
  for i = #supported, 1, -1 do
    if RANK[supported[i]] < RANK[level] then
      return supported[i]
    end
  end
  return supported[1]
end

-- For token-budget APIs: "off", "adaptive" or a token count clamped to
-- `[MIN_BUDGET, max]`. An unknown {max} never caps a requested budget.
function M.budget(thinking, max)
  if thinking.kind == "off" or thinking.kind == "adaptive" then
    return thinking.kind
  elseif thinking.kind == "effort" then
    return M.level_budget(thinking.level, max or M.FALLBACK_MAX_BUDGET)
  elseif max then
    return math.clamp(thinking.tokens, M.MIN_BUDGET, math.max(max, M.MIN_BUDGET))
  end
  return math.max(thinking.tokens, M.MIN_BUDGET)
end

-- For effort APIs: the level to send for {dialect}, or nil to send nothing.
function M.effort(thinking, dialect, max)
  local level
  if thinking.kind == "off" then
    return dialect.off or nil
  elseif not dialect.supported then
    return nil
  elseif thinking.kind == "adaptive" then
    level = dialect.adaptive
    if not level then
      return nil
    end
  elseif thinking.kind == "effort" then
    level = thinking.level
  else
    level = M.budget_level(thinking.tokens, max or M.FALLBACK_MAX_BUDGET)
  end
  return M.snap(level, dialect.supported)
end

-- What a request for {thinking} says in {dialect}: "off", "adaptive" when it
-- leaves the level to the API, a level, or a token count.
function M.sends(thinking, dialect, max)
  if dialect.budget then
    if thinking.kind == "off" and dialect.off == false then
      return "adaptive"
    elseif thinking.kind == "adaptive" and dialect.adaptive then
      thinking = SETTINGS[dialect.adaptive]
    end
    return M.budget(thinking, max)
  end
  local level = M.effort(thinking, dialect, max)
  if level == M.OFF or (thinking.kind == "off" and dialect.off == nil) then
    return "off"
  end
  return level or "adaptive"
end

-- A descriptor's `thinking_levels`: what {dialect} sends for each setting. It
-- runs the resolver requests are built with, so it cannot promise a level they
-- do not send.
function M.levels(dialect, max)
  local out = { max_budget = max or not dialect.budget and M.FALLBACK_MAX_BUDGET or nil }
  for name, thinking in pairs(SETTINGS) do
    out[name] = M.sends(thinking, dialect, max)
  end
  return out
end

-- Merges {fragment} into {body}, recursing into tables both sides hold.
function M.merge(body, fragment)
  for key, value in pairs(fragment) do
    if type(body[key]) == "table" and type(value) == "table" then
      M.merge(body[key], value)
    else
      body[key] = value
    end
  end
end

-- The dialect of a model's `thinking_fields`: the levels they declare, or only
-- on and off without any.
function M.fields_dialect(fields)
  local declared = {}
  for _, level in ipairs(M.LEVELS) do
    if fields[level] then
      declared[#declared + 1] = level
    end
  end
  return #declared > 0 and { supported = declared } or M.dialects.toggle
end

-- The body fragment a model's `thinking_fields` declare for {thinking}, or
-- nil. {fields} hold one for `off`, `adaptive` and each effort level the
-- model accepts. Effort and budgets snap to the declared levels, or take
-- `adaptive` when there are none; the second result says a budget did.
function M.fragment(thinking, fields, max)
  local dialect = M.fields_dialect(fields)
  return fields[M.sends(thinking, dialect, max)], thinking.kind == "budget" and not dialect.supported
end

-- Merges a local model's fragment for {thinking} into {body}. Without one,
-- `thinking_budget_tokens` carries the setting (0 off, -1 adaptive), so a
-- request never says nothing.
function M.apply_local(body, thinking, fields, max)
  local fragment, keep_budget = M.fragment(thinking, fields or {}, max)
  local budget = M.budget(thinking, max)
  if fragment then
    M.merge(body, fragment)
    if keep_budget then
      body[BUDGET_FIELD] = budget
    end
    return
  end
  body[BUDGET_FIELD] = budget == "off" and 0 or budget == "adaptive" and -1 or budget
end

return M
