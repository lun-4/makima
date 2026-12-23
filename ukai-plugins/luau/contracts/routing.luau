--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- Decides what a client suggests for a new thread. Replace the entry `routing` to provide it.

local plugin = require '@ukai-plugin'

export type Where = {
  read project: string?,
}

export type Defaults = {
  -- Where a new thread runs unless the user picks another machine.
  read machine: string,
  -- Shown beside the machine.
  read warning: string?,
}

export type Service = {
  read defaults: (Service, place: Where, call: plugin.Call?) -> Defaults,
}

return plugin.contract<<Service>> { name = 'ukai/routing', version = 1 }
