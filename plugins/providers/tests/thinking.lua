local t = require("makima.test_helpers")
local thinking = require("providers.thinking")

local OFF = { kind = "off" }
local ADAPTIVE = { kind = "adaptive" }

local function effort(level)
  return { kind = "effort", level = level }
end

local function budget(tokens)
  return { kind = "budget", tokens = tokens }
end

t.case("max_budget_is_half_the_declared_window_at_least_the_minimum", function()
  t.eq(thinking.max_budget({ max_output_tokens = 1000 }), thinking.MIN_BUDGET)
  t.eq(thinking.max_budget({ max_output_tokens = 8193, output_tokens = 2000 }), 4096)
  t.eq(thinking.max_budget({ output_tokens = 8192 }), nil)
end)

t.case("budget", function()
  for _, case in ipairs({
    { OFF, 10000, "off" },
    { ADAPTIVE, 10000, "adaptive" },
    { effort("high"), nil, 19660 },
    { effort("minimal"), 5000, thinking.MIN_BUDGET },
    { budget(500), 10000, thinking.MIN_BUDGET },
    { budget(50000), 10000, 10000 },
    { budget(50000), nil, 50000 },
  }) do
    t.eq(thinking.budget(case[1], case[2]), case[3], case[1].kind)
  end
end)

t.case("effort_snaps_to_dialect", function()
  local dialects = thinking.dialects
  for _, case in ipairs({
    { ADAPTIVE, dialects.standard, "medium" },
    { OFF, dialects.standard, nil },
    { OFF, dialects.glm, "none" },
    { effort("xhigh"), dialects.standard, "high" },
    { effort("low"), dialects.glm, "high" },
    { budget(3000), dialects.standard, "medium" },
    { ADAPTIVE, dialects.deepseek, nil },
  }) do
    t.eq(thinking.effort(case[1], case[2], 10000), case[3], case[1].kind)
  end
end)

local TOKENS = { minimal = 1024, low = 2000, medium = 4000, high = 6000, xhigh = 8000, max = 10000 }

-- {levels} for the six efforts, with what off and adaptive are sent as.
local function levels(off, adaptive, efforts, max_budget)
  local out = table.clone(efforts)
  out.off, out.adaptive, out.max_budget = off, adaptive, max_budget
  return out
end

local function every(sent)
  local out = {}
  for _, level in ipairs(thinking.LEVELS) do
    out[level] = sent
  end
  return out
end

t.case("levels_say_what_each_setting_is_sent_as", function()
  local to_high = { minimal = "minimal", low = "low", medium = "medium", high = "high", xhigh = "high", max = "high" }
  for name, case in pairs({
    standard = { thinking.dialects.standard, levels("off", "medium", to_high, 10000) },
    explicit_off = {
      thinking.dialects.glm,
      levels("off", "high", {
        minimal = "high",
        low = "high",
        medium = "high",
        high = "high",
        xhigh = "xhigh",
        max = "xhigh",
      }, 10000),
    },
    level_left_to_the_api = { thinking.dialects.deepseek, levels("off", "adaptive", every("max"), 10000) },
    off_asks_for_the_least = {
      { supported = { "low" }, adaptive = "low", off = "low" },
      levels("low", "low", every("low"), 10000),
    },
    never_off = { { supported = { "high" }, off = false }, levels("adaptive", "adaptive", every("high"), 10000) },
    only_on_or_off = { {}, levels("off", "adaptive", every("adaptive"), 10000) },
    tokens = { thinking.dialects.tokens, levels("off", "adaptive", TOKENS, 10000) },
    tokens_without_adaptive = {
      { budget = true, adaptive = "high" },
      levels("off", TOKENS.high, TOKENS, 10000),
    },
  }) do
    t.same(thinking.levels(case[1], 10000), case[2], name)
  end
end)

t.case("levels_of_an_unknown_window_cap_no_token_budget", function()
  t.eq(thinking.levels(thinking.dialects.tokens).max_budget, nil)
  t.eq(thinking.levels(thinking.dialects.standard).max_budget, thinking.FALLBACK_MAX_BUDGET)
end)

t.case("apply_local_picks_declared_fragment", function()
  local fields = {
    off = { think = false },
    adaptive = { think = true },
    low = { options = { effort = "low" } },
    high = { options = { effort = "high" } },
  }
  local body = { options = { temperature = 1 } }
  thinking.apply_local(body, effort("medium"), fields, 10000)
  t.same(body, { options = { temperature = 1, effort = "low" } })
  body = {}
  thinking.apply_local(body, OFF, fields, 10000)
  t.same(body, { think = false })
end)

t.case("apply_local_falls_back_to_budget_field", function()
  local body = {}
  thinking.apply_local(body, budget(2000), { adaptive = { think = true } }, 10000)
  t.same(body, { think = true, thinking_budget_tokens = 2000 })
  for _, case in ipairs({ { OFF, 0 }, { ADAPTIVE, -1 }, { effort("low"), 2000 } }) do
    body = {}
    thinking.apply_local(body, case[1], nil, 10000)
    t.same(body, { thinking_budget_tokens = case[2] })
  end
end)

t.report()
