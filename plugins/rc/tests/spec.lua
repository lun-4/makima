local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local REFUSAL = "the ukai daemon runs this session already"

local command
local answer = {}
makima.api.register_command = function(spec)
  command = spec
end
makima.session.hand_over = function()
  return answer[1], answer[2]
end
load_plugin()

case("rc_runs_only_where_a_session_can_be_handed_over", function()
  eq(command.name, "/rc")
  eq(command.tui_only, true)
end)

case("rc_fails_with_the_reason_of_the_host", function()
  answer = { true, nil }
  command.handler()
  answer = { nil, REFUSAL }
  local ok, err = pcall(command.handler)
  eq(ok, false)
  eq(err, REFUSAL)
end)

th.report()
