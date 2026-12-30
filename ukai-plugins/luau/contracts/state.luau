--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- What a plugin keeps over restarts of the daemon, on this machine. Every entry has its own.

local plugin = require '@ukai-plugin'

export type Service = {
  -- `nil` for a key that was never set.
  read get: (Service, key: string) -> unknown,
  -- Returns once it is on the disk. A value is plain data of 256 KiB at most, and `nil` forgets the key.
  read set: (Service, key: string, value: unknown) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/state', version = 1 }
