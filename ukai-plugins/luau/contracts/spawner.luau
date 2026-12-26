--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- Decides how a worker is started, for example in a sandbox. Replace the entry `spawner` to provide it.

local plugin = require '@ukai-plugin'

-- What a worker may do with a folder or file. With `none` it does not see what is in it.
export type Access = 'write' | 'read' | 'none'

export type Mount = {
  read path: string,
  read access: Access,
}

-- What a worker needs to run.
export type Request = {
  -- Runs the worker without a sandbox. The program comes first.
  read argv: { string },
  -- The file of the program. The one in `argv` is the very program that the daemon runs, also
  -- after an update, but a sandbox may not reach that.
  read program: string,
  -- On top of the daemon's own environment.
  read env: { [string]: string },
  read cwd: string,
  -- What the worker needs, and what has to be kept from it. A folder comes before what is in
  -- it, and what is said of the innermost one counts. It reaches the store over loopback.
  read mounts: { Mount },
  -- The project's id. A scratch thread has none.
  read project: string?,
}

-- `none` is refused: a worker needs the daemon and the model.
export type Network = 'host' | 'none'

-- How to start a worker. The daemon checks it: the launcher has to be allowed, and `mounts` has to
-- give the worker every path of the request as it says there, no less and no more. Others may be
-- added.
export type Spec = {
  read argv: { string },
  read env: { [string]: string }?,
  read cwd: string,
  read mounts: { Mount },
  read network: Network,
}

export type Service = {
  -- Called for every worker, so for every new thread and every thread that continues.
  read spec: (Service, request: Request, call: plugin.Call?) -> Spec,
}

return plugin.contract<<Service>> { name = 'ukai/spawner', version = 1 }
