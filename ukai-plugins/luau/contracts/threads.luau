--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- The threads of your machines.

local plugin = require '@ukai-plugin'

-- `copying` waits for the project. `failed` rests, but not as it should.
export type ThreadState = 'copying' | 'resting' | 'idle' | 'working' | 'failed'

export type Thread = {
  read id: string,
  read machine: string,
  read project: string?,
  read cwd: string,
  read state: ThreadState,
  -- Why it failed.
  read reason: string?,
  -- How many clients follow it.
  read attached: number,
}

-- A machine whose threads are not in a list, and why.
export type Missing = {
  read machine: string,
  read reason: string,
}

export type ThreadList = {
  read threads: { Thread },
  read missing: { Missing },
}

export type NewThread = {
  -- This machine when absent.
  read machine: string?,
  read project: string?,
  -- The project's folder on that machine when absent.
  read cwd: string?,
  -- As in `provider/model`. The saved default when absent.
  read model: string?,
}

-- `permission` and `question` wait for the user. `finished` ends a turn. `failed` comes when a
-- crash cut a turn off and no other worker went on with it. `state` comes whenever the thread's
-- `state` is another one, also beside the others.
export type Happening = 'permission' | 'question' | 'finished' | 'failed' | 'state'

export type ThreadEvent = {
  read thread: Thread,
  read kind: Happening,
}

export type Service = {
  -- Threads of machines that are offline are not in it.
  read list: (Service) -> ThreadList,
  -- Returns the thread's id.
  read start: (Service, thread: NewThread) -> string,
  -- Returns once the message is with the agent.
  read prompt: (Service, thread: string, text: string) -> (),
  -- Calls `handler` until the owner's activation ends.
  read subscribe: (Service, owner: plugin.Owner, handler: (ThreadEvent, call: plugin.Call) -> ()) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/threads', version = 1 }
