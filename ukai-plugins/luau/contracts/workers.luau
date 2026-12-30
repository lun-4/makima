--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- The worker processes of this machine. Starting a thread starts one.

local plugin = require '@ukai-plugin'

export type Worker = {
  read thread: string,
  read pid: number,
  -- Whether an agent runs a turn, or waits for the user in one. Without that a call may still
  -- run in the background.
  read working: boolean,
}

export type Service = {
  read list: (Service) -> { Worker },
  -- Ends the worker of a thread. The next message starts another one.
  read stop: (Service, thread: string) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/workers', version = 1 }
