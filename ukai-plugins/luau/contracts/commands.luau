--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- Commands that clients show and run.

local plugin = require '@ukai-plugin'

-- A command that clients show.
export type Command = {
  read name: string,
  read description: string,
  -- Gets what the user typed after the name, and returns what to show.
  read run: (Command, arguments: string, call: plugin.Call) -> string?,
}

export type Service = {
  read register: (Service, owner: plugin.Owner, command: Command) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/commands', version = 1 }
