-- `/rc` hands the session to the ukai daemon of this machine, where it goes on
-- after makima exits. The host waits for the tool calls under way and says how
-- it went in a notice; the bars show it meanwhile.

makima.api.register_command({
  name = "/rc",
  description = "Hand this session to the ukai daemon, or call that off while it waits",
  tui_only = true,
  handler = function()
    local ok, err = makima.session.hand_over()
    if not ok then
      error(err, 0)
    end
  end,
})
