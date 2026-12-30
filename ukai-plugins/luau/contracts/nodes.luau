--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- The machines that can be reached right now.

local plugin = require '@ukai-plugin'

export type Node = {
  read id: string,
  read name: string,
  read online: boolean,
  -- Whether it is the machine of this daemon.
  read this: boolean,
}

export type NodeEvent = {
  read node: Node,
}

export type Service = {
  read list: (Service) -> { Node },
  -- Calls `handler` when a machine comes or goes.
  read subscribe: (Service, owner: plugin.Owner, handler: (NodeEvent, call: plugin.Call) -> ()) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/nodes', version = 1 }
