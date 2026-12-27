+++
title = "ukai Contracts"
weight = 14
[extra]
group = "Reference"
+++

# ukai Contracts

What [ukai plugins](/docs/ukai-plugins/) can use, and the entries that run unless
`ukai.luau` changes them.

## Default entries

| Entry | What it is |
|-------|------------|
| `workers` | Built in. The worker processes of this machine. Starting a thread starts one. |
| `directory` | Built in. The machines and projects that all your machines know. |
| `nodes` | Built in. The machines that can be reached right now. |
| `threads` | Built in. The threads of your machines. |
| `transfer` | Built in. Copies of projects between machines. |
| `commands` | Built in. Commands that clients show and run. |
| `notify` | Built in. Tells the user something, also on a phone. |
| `models` | Built in. The models that a machine's providers offer. |
| `state` | Built in. What a plugin keeps over restarts of the daemon, on this machine. Every entry has its own. |
| `spawner` | Built in. Decides how a worker is started, for example in a sandbox. Replace the entry `spawner` to provide it. |
| `routing` | What clients suggest for a new thread: the machine with the project's primary, or this one. |
| `transfer-policy` | What may be copied between machines, what a copy is called, and when to ask first. |
| `notifications` | Tells the user when a thread waits for them, is done or failed, and what the daemon warns about. |

`workers` has one setting, `allowed_launchers`: the programs that a spawner may start workers with. `makima` stands for this very makima, and is all that is allowed by default. A path allows that one program, and a name like `bwrap` allows a program of that name wherever it is.

The built-in entries other than `spawner` can be configured, not replaced or disabled.

### Settings of `transfer-policy`

```luau
local settings = schema.object {
  -- Clients ask before they start a bigger copy.
  confirm_above_bytes = schema.default(schema.number, GIB),
  -- A copy of a worktree has no history.
  allow_worktrees = schema.default(schema.boolean, false),
}
```

### Settings of `notifications`

```luau
local settings = schema.object {
  permission = schema.default(schema.boolean, true),
  question = schema.default(schema.boolean, true),
  finished = schema.default(schema.boolean, true),
  failed = schema.default(schema.boolean, true),
}
```

## Contracts

Require one with `require '@ukai-contracts/<name>'`. The module has its types too.

### `ukai/spawner`

Decides how a worker is started, for example in a sandbox. Replace the entry `spawner` to provide it.

`narrow` can limit: `methods`.

```luau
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
```

### `ukai/workers`

The worker processes of this machine. Starting a thread starts one.

`narrow` can limit: `methods`, `projects`.

```luau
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
```

### `ukai/threads`

The threads of your machines.

`narrow` can limit: `methods`, `projects`, `machines`.

```luau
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
```

### `ukai/directory`

The machines and projects that all your machines know.

`narrow` can limit: `methods`, `projects`.

```luau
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

export type Service = {
  read nodes: (Service) -> { Node },
  read projects: (Service) -> { Project },
  -- Calls `handler` after something changed.
  read subscribe: (Service, owner: plugin.Owner, handler: () -> ()) -> (),
}
```

### `ukai/nodes`

The machines that can be reached right now.

`narrow` can limit: `methods`, `machines`.

```luau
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
```

### `ukai/transfer`

Copies of projects between machines.

`narrow` can limit: `methods`, `projects`.

```luau
export type NewCopy = {
  read project: string,
  -- The machine that gets the copy.
  read to: string,
  -- The primary when absent.
  read from: string?,
}

-- A folder that another machine wants a copy of, asked on the machine that has it.
export type Sending = {
  read project: string,
  read path: string,
  -- Its history is somewhere else, so a copy would have none.
  read worktree: boolean,
}

export type Verdict = {
  -- Why this must not happen.
  read reject: string?,
}

-- A copy to be made, asked on the machine that gets it.
export type Receiving = {
  read project: string,
  read name: string,
  read from: string,
  -- Known when the user is told about the copy, and not any more when it starts.
  read files: number?,
  read bytes: number?,
}

export type Decision = {
  -- Why this must not happen.
  read reject: string?,
  -- What the folder is called. The daemon makes it a plain and unique name.
  read folder: string?,
  -- Clients show this and ask before they start the copy.
  read confirm: string?,
}

-- Asked about every copy. The first refusal counts.
export type Policy = {
  read send: ((Policy, Sending, call: plugin.Call) -> Verdict)?,
  read receive: ((Policy, Receiving, call: plugin.Call) -> Decision)?,
}

export type Service = {
  -- Returns the id of the copy, which goes on by itself.
  read start: (Service, copy: NewCopy) -> string,
  -- Asks `policy` about every copy until the owner's activation ends. Call it in `init`: until
  -- then nobody knows that there is a policy.
  read govern: (Service, owner: plugin.Owner, policy: Policy) -> (),
}
```

### `ukai/commands`

Commands that clients show and run.

`narrow` can limit: `methods`.

```luau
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
```

### `ukai/notify`

Tells the user something, also on a phone.

`narrow` can limit: `methods`.

```luau
export type Push = {
  read title: string,
  read body: string?,
  -- Opened by a tap.
  read thread: string?,
}

-- Something the user should hear about from the daemon itself.
export type Warning = {
  read text: string,
}

export type Service = {
  -- Without a client that shows it, the newest one per thread waits for the next.
  read push: (Service, push: Push) -> (),
  -- Calls `handler` with warnings of the daemon, such as that it has to be restarted.
  read subscribe: (Service, owner: plugin.Owner, handler: (Warning, call: plugin.Call) -> ()) -> (),
}
```

### `ukai/state`

What a plugin keeps over restarts of the daemon, on this machine. Every entry has its own.

`narrow` can limit: `methods`.

```luau
export type Service = {
  -- `nil` for a key that was never set.
  read get: (Service, key: string) -> unknown,
  -- Returns once it is on the disk. A value is plain data of 256 KiB at most, and `nil` forgets the key.
  read set: (Service, key: string, value: unknown) -> (),
}
```

### `ukai/models`

The models that a machine's providers offer.

`narrow` can limit: `methods`, `machines`.

```luau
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
```

### `ukai/routing`

Decides what a client suggests for a new thread. Replace the entry `routing` to provide it.

`narrow` can limit: `methods`.

```luau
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
```
