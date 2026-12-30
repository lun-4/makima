--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- The models that a machine's providers offer.

local plugin = require '@ukai-plugin'

export type ModelsQuery = {
  -- This machine when absent.
  read machine: string?,
  -- Asks the providers again instead of using a list that is up to an hour old.
  read refresh: boolean?,
}

export type Model = {
  read id: string,
  read name: string,
}

export type Service = {
  read list: (Service, query: ModelsQuery) -> { Model },
}

return plugin.contract<<Service>> { name = 'ukai/models', version = 1 }
