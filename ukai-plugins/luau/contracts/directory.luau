--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- The machines and projects that all your machines know.

local plugin = require '@ukai-plugin'

export type Node = {
  read id: string,
  read name: string,
  read online: boolean,
  -- Whether it is the machine of this daemon.
  read this: boolean,
}

export type Place = {
  read machine: string,
  read path: string,
}

export type Copy = {
  read place: Place,
  read copied_at_ms: number,
  -- The machine it was copied from.
  read from: string,
}

export type Project = {
  read id: string,
  read name: string,
  read primary: Place,
  read copies: { Copy },
}

export type DirectoryEvent = {
  read projects: { Project },
}

export type Service = {
  read nodes: (Service) -> { Node },
  read projects: (Service) -> { Project },
  -- Calls `handler` with every project after something changed.
  read subscribe: (Service, owner: plugin.Owner, handler: (DirectoryEvent) -> ()) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/directory', version = 1 }
