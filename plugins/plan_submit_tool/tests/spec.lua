local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local SUBMITTED = "Plan submitted for review."
local UI_GONE = "no interactive UI"

local tool
makima.api.register_tool = function(spec)
  tool = spec
end
load_plugin()

local function submit(mode, action_ok, action_err)
  local actions = {}
  makima.ui.action = function(name)
    actions[#actions + 1] = name
    return action_ok, action_err
  end
  local result = tool.handler({}, {
    mode = function()
      return mode
    end,
  })
  return result, actions
end

case("plan_mode_submit_opens_the_review_form", function()
  local result, actions = submit("plan", true)
  eq(result.is_error, nil)
  eq(result.llm_output, SUBMITTED)
  eq(table.concat(actions, ","), "plan_submit")
end)

case("a_failed_ui_action_is_an_error", function()
  local result = submit("plan", nil, UI_GONE)
  eq(result.is_error, true)
  eq(result.llm_output, "error: " .. UI_GONE)
end)

case("outside_plan_mode_nothing_is_shown", function()
  local result, actions = submit("build", true)
  eq(result.is_error, true)
  eq(#actions, 0)
end)

th.report()
