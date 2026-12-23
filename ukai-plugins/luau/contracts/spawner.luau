--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- Decides how a worker is started, for example in a sandbox. Replace the entry `spawner` to provide it.

local plugin = require '@ukai-plugin'

-- What a worker needs to run.
export type Request = {
  -- Runs the worker without a sandbox. The program comes first.
  read argv: { string },
  -- On top of the daemon's own environment.
  read env: { [string]: string },
  read cwd: string,
  -- Everything the worker reads or writes, apart from the store, which it reaches over loopback.
  read paths: { string },
  -- The project's id. A scratch thread has none.
  read project: string?,
}

-- `none` is refused: a worker needs the daemon and the model.
export type Network = 'host' | 'none'

-- How to start a worker. The daemon checks it: the launcher has to be allowed, and `mounts` has to
-- cover every path of the request.
export type Spec = {
  read argv: { string },
  read env: { [string]: string }?,
  read cwd: string,
  read mounts: { string },
  read network: Network,
}

export type Service = {
  -- Called for every worker, so for every new thread and every thread that continues.
  read spec: (Service, request: Request, call: plugin.Call?) -> Spec,
}

return plugin.contract<<Service>> { name = 'ukai/spawner', version = 1 }
