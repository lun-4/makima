-- `/rc` closes this session and has the ukai daemon of this machine open it, so
-- that it goes on after makima exits. The host waits until nothing runs in it
-- and says how it went in a notice; the bars show it meanwhile.

local STOP = "stop"
local USAGE = "usage: /rc, or /rc " .. STOP .. " to end what runs in the background"

makima.api.register_command({
  name = "/rc",
  description = "Hand this session to the ukai daemon, or call that off while it waits",
  tui_only = true,
  arguments = { raw = true, required = false, name = "stop" },
  handler = function(opts)
    local given = opts.args or ""
    if given ~= "" and given ~= STOP then
      error(USAGE, 0)
    end
    local ok, err = makima.session.hand_over({ stops_jobs = given == STOP })
    if not ok then
      error(err, 0)
    end
  end,
})
