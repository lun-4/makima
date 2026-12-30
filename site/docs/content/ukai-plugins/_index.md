+++
title = "ukai Plugins"
weight = 25
[extra]
group = "Guides"
+++

# Writing ukai plugins

ukai is [experimental](/docs/ukai/), and so is the API of its plugins: it can change between versions.

The [ukai daemon](/docs/cli/#makima-ukai) makes a few decisions that you may see differently: how a worker is started, what may be copied between your machines, when you hear about a finished turn. Each decision is a small plugin, and you can replace it.

These are not [makima plugins](/docs/plugins/). They run in the daemon, in a Luau VM of their own, and have another API. Your makima plugins keep running in the workers.

## Put workers in a sandbox

Say you want every worker of the daemon in [bubblewrap](https://github.com/containers/bubblewrap). Write a plugin that provides the contract `ukai/spawner`, and save it as `~/.config/ukai/plugins/bwrap-spawner.luau`:

```luau
--!strict
local plugin = require '@ukai-plugin'
local spawner = require '@ukai-contracts/spawner'

return plugin.provider<<unknown, spawner.Service>> {
  name = 'bwrap-spawner',
  contract = spawner,
  build = function(_context, _settings)
    return {
      spec = function(_self: spawner.Service, request: spawner.Request): spawner.Spec
        local argv = { 'bwrap', '--unshare-pid', '--unshare-ipc' }
        -- No `--die-with-parent`: it ends the worker when a thread of the daemon ends.
        local function add(...: string)
          for _, argument in { ... } do
            table.insert(argv, argument)
          end
        end
        add('--ro-bind', '/', '/', '--dev', '/dev', '--proc', '/proc')
        add('--tmpfs', '/tmp', '--tmpfs', '/run/user')
        for _, mount in request.mounts do
          if mount.access == 'none' then
            add('--tmpfs', mount.path)
          elseif mount.access == 'write' then
            add('--bind', mount.path, mount.path)
          else
            add('--ro-bind', mount.path, mount.path)
          end
        end
        -- What is written into a hidden folder would be lost without a word.
        for _, mount in request.mounts do
          if mount.access == 'none' then
            add('--remount-ro', mount.path)
          end
        end
        add('--', request.program, table.unpack(request.argv, 2))
        return { argv = argv, env = request.env, cwd = request.cwd, mounts = request.mounts, network = 'host' }
      end,
    }
  end,
}
```

Then tell the daemon to use it, in `~/.config/ukai/ukai.luau`:

```luau
--!strict
local plugin = require '@ukai-plugin'

return plugin.compose {
  replace = { spawner = 'bwrap-spawner' },
  configure = { workers = { allowed_launchers = { 'bwrap', 'makima' } } },
}
```

Check both, and look at the result:

```bash
makima ukai check      # types and composition, without a daemon
makima ukai plugins    # what runs in the daemon, and what is wrong with it
```

The next worker starts in the sandbox. Workers that run already stay as they are.

The request lists every folder with what a worker may do there:

| `access` | Folders |
|----------|---------|
| `write` | The folder of the thread, the output of its tools, logins, plans, notes, the cache and the logs |
| `read` | Your makima config with `ukai.luau` and the plugins, and the makima program |
| `none` | The state of makima and of ukai: every session, and the tokens of the daemon and the store |

So the agent cannot take its own sandbox away. The daemon checks that before it starts anything: `mounts` has to say the same about each of these folders, the launcher has to be in `allowed_launchers`, and `network` has to be `host`. You can add mounts, for example `{ path = '/home/me/.ssh', access = 'none' }` together with a `--tmpfs` for it. A thread that works in your config folder, or in a folder far above it like your home, is refused, because it could put another config in its place. All this catches a mistake in what your plugin says. It cannot see what `bwrap` really does.

### What this sandbox does not hold back

- **Reading.** The agent can read what you can read, apart from the folders with `none` and your logins of running services in `/run/user`. That includes your SSH keys, unless you hide them.
- **The network.** It is that of your machine, and a worker needs it. A command can talk to everything that listens there, also to the daemon and the store. Both answer only to whoever has their token, which is not in the sandbox. Other programs may be less strict: a database without a password, `sshd` with a key that the agent can read, an X server, or Docker if you may use its socket.
- **Your logins.** The worker sends requests to the model, so it has the logins of makima, and may write them.
- **The environment.** It comes along, with every key that is in it. When you hand a session over with `/rc`, its first worker gets the environment of your shell.
- **What it leaves behind.** Scripts, git hooks and the `.makima` folder in the project run outside once you run them there. The notes of `memory` reach later threads.
- **You.** A client that shows the thread does what the worker asks about other threads, like renaming one.

In the sandbox, "always allow" for all projects, `/theme` and other choices that go into your config are not saved.

## What `ukai.luau` can say

ukai starts with a default composition, a list of entries. `ukai.luau` returns changes to it:

| Field | What it does |
|-------|--------------|
| `add` | Adds entries: a plugin, a group, or an include |
| `enable`, `disable` | Switches entries on and off by path |
| `configure` | Gives an entry other settings |
| `replace` | Runs another package for an entry, and keeps the old one as the fallback, except for [a spawner and a transfer policy](#your-sandbox-has-no-stand-in) |
| `narrow` | Limits what an entry may do with a contract |
| `grants` | Lets an entry of yours use `ukai/` contracts |

A package is a file in `~/.config/ukai/plugins/` without its ending. What ukai brings has a name that begins with `@ukai/`, such as `@ukai/routing` or `@ukai/spawner`. So if a file of yours is missing, you get an error, and never the plugin of ukai with the same name. Entries in a group are named by path, as in `work/audit`. The [reference](/docs/ukai-contracts/) lists the bundled entries, their settings, and every contract.

The daemon looks at `ukai.luau` and its includes every second and applies what changed. It only touches entries that differ. A file that does not parse, or a composition that cannot run, changes nothing: `makima ukai plugins` shows the problem, and the entries go on as before.

One thing does stop. While `ukai.luau`, or a plugin file that it uses, has such a problem, ukai cannot know whether you want a sandbox. So the spawner and the transfer policy that came with ukai do nothing until you fix it: no worker starts, and copies wait. Workers that run already go on. A spawner of your own that runs already keeps starting workers, as it was before the change.

### Grants

Your plugins get nothing from ukai unless you say so. A plugin that requires `ukai/threads` stays off, with a diagnostic, until you grant it:

```luau
--!strict
local plugin = require '@ukai-plugin'

return plugin.compose {
  add = { { id = 'audit', package = 'audit' } },
  grants = { audit = { 'ukai/threads' } },
  narrow = { audit = { ['ukai/threads'] = { methods = { 'list', 'subscribe' } } } },
}
```

Only `~/.config/ukai/ukai.luau` can grant. An included file cannot, and the daemon never reads a composition from a project. `narrow` goes one step further: here `audit` can watch threads, but not start or prompt one. It comes on top of the limits that the entry was added with. A misspelled contract or dimension in `narrow` is an error, because it would limit nothing.

A grant that you take away is gone at once. An entry that had it stops and starts again without it, and if it cannot, it stays off.

A child that a plugin starts with `context:child` or `plugin.connectOptional` gets what its entry has, and no more. If it needs `ukai/spawner` or `ukai/transfer`, or serves a `ukai/` contract, the entry has to declare that itself, so that you see in the composition who decides.

**Grants limit mistakes, not malicious code.** All plugins share one VM in the daemon, and the daemon runs as you. A spawner decides which program runs. Read a plugin before you put it in the folder, as you would with a shell script.

### Groups, includes and projects

A group switches several entries at once. An include is a group from another file, which returns a list of entries. Its path is relative to the file that names it.

A group can also `isolate` a contract: its entries get a provider of their own. With `projects`, the threads of those projects use it. This puts one project in the sandbox and leaves the others alone:

```luau
--!strict
local plugin = require '@ukai-plugin'

return plugin.compose {
  add = {
    {
      id = 'infra',
      projects = { 'prj_7f3a0c12de45' },
      isolate = { 'ukai/spawner' },
      entries = { { id = 'sandbox', package = 'bwrap-spawner' } },
    },
  },
  configure = { workers = { allowed_launchers = { 'bwrap', 'makima' } } },
}
```

`makima ukai project list` shows the ids. A name in place of an id is an error. An id that no project has is not: a project that you removed and added again has a new id, and its threads use the spawner outside until you write the new one here. If `infra/sandbox` does not run, new threads of that project fail and say why. They never fall back to the spawner outside, because isolation means isolation.

Two groups can name the same project only if one is inside the other, and then the inner one counts. Anywhere else it is an error that names both, whatever they isolate, because one of them could be the sandbox. The same goes for a group that an include brings.

## Writing a plugin

A module returns `plugin.provider`, which serves a contract, or `plugin.consumer`, which only uses some. `requires` lists what it needs, and ukai starts it once all of that is there.

Every side effect goes through the context, so that ukai can undo it when the plugin is replaced, disabled or reloaded:

- `context:effect(acquire)` runs `acquire` and keeps the function it returns. That one runs at the end, newest first.
- `context:resource(owner, acquire)` does the same for something you use meanwhile: `acquire` returns it together with its inverse. With the `context.owner` of another plugin, it ends when that one does. That may be after your plugin was replaced, and the services of your old source are gone then. So neither that inverse nor a handler that you register for another owner may use them.
- `context:drain(finish)` waits for `finish` before anything is undone.
- `context:spawn(task)` runs something beside the rest. It may wait, and it is cancelled at the end.
- Methods that register a handler take `context.owner`, and forget the handler with it.

`init` and `build` cannot wait. Methods that ask the machine for something, such as `threads:start`, do wait: call them from a handler or a task. Lists answer at once.

Handlers and tasks get a `call` as their last argument, which you may leave out. `call.task` tells runs apart in a log. `call:cancelled()` says whether your plugin was stopped while the handler waited. `call:permits(contract, dimension, value)` says what `narrow` left you, for example before you offer something that would be refused:

```luau
run = function(_self: commands.Command, arguments: string, call: plugin.Call): string?
  if not call:permits(threads, 'projects', arguments) then
    return 'not for this project'
  end
  return known:start { project = arguments }
end
```

To remember something over a restart of the daemon, use `ukai/state`. Every entry has its own keys on this machine, and shares them with its children. A value is plain data:

```luau
local kept = context:require(state)
context:spawn(function()
  local before = kept:get 'runs' :: number?
  kept:set('runs', (before or 0) + 1)
end)
```

Both wait for the disk, so call them from a handler or a task.

Describe settings with `@ukai-schema`. It fills in defaults, refuses a misspelled setting, and tells the type checker what you get:

```luau
--!strict
local plugin = require '@ukai-plugin'
local schema = require '@ukai-schema'
local commands = require '@ukai-contracts/commands'
local threads = require '@ukai-contracts/threads'

local settings = schema.object {
  name = schema.default(schema.string, 'busy'),
}

return plugin.consumer<<schema.Output<typeof(settings)>>> {
  name = 'busy',
  requires = { commands, threads },
  schema = settings,
  init = function(context, config)
    local known = context:require(threads)
    context:require(commands):register(context.owner, {
      name = config.name,
      description = 'Counts the threads that work',
      run = function(_self: commands.Command, _arguments: string): string
        local count = 0
        for _, thread in known:list().threads do
          if thread.state == 'working' then
            count += 1
          end
        end
        return `{count} working`
      end,
    })
  end,
}
```

`ukai.luau` can have the same check. `plugin.configure` takes the plugin and then its settings, and `makima ukai check` reports a wrong name or type where you wrote it:

```luau
--!strict
local plugin = require '@ukai-plugin'

return plugin.compose {
  add = { { id = 'busy', package = 'busy', config = plugin.configure(require '@user/busy') { name = 'load' } } },
  grants = { busy = { 'ukai/commands', 'ukai/threads' } },
}
```

`schema.Input<typeof(settings)>` is the type of what may be written there, and `schema.Output<typeof(settings)>` of what the plugin gets, with the defaults filled in.

### While you work on it

```bash
makima ukai reload-plugins --watch
```

This reloads whenever a file in the plugin folder changes. ukai knows which module requires which, and restarts only the entries that a change reaches. The new source starts before the old one stops. If the new one fails in `init`, the old one goes on, and `makima ukai plugins` says that the previous source still runs, unless you took one of its grants away meanwhile. The same goes while the source before that could not clean up and still holds a contract: the new one starts after `force-release`.

A plugin that failed is tried again with the next change, with each `makima ukai reload-plugins`, and once a name that another plugin had is free.

## When something goes wrong

A plugin that never returns is interrupted after a second. One that waits is given up after ten seconds if a new thread or a copy needs its answer, and after two and a half minutes if it runs a command or handles an event. Running threads do not notice. Only what needs the plugin's answer fails, for example a new thread when the spawner hangs.

If a plugin fails while it cleans up, ukai cannot know what is left of it. The entry is `quarantined`: it keeps what it provides, and nothing takes its place. Have a look, then let go of it:

```bash
makima ukai force-release spawner
```

Your plugin then stays off until you change its source or its entry. If it replaced a bundled entry such as `routing`, that one serves again. A spawner or a transfer policy of yours gets no such replacement.

### Your sandbox has no stand-in

Once `ukai.luau` names a spawner of yours, no worker starts without it. It may fail to load, lack a grant, raise an error, answer too late, or be force-released. Each time the start fails, and the error names the entry and the reason. That goes for new threads, for threads that need a new worker, for threads that the daemon continues when it starts, and for the worker that lists models. Workers that run already go on.

Only an older source of the same plugin may go on in its place, after a reload that failed.

To go back to workers without a sandbox, take the replacement out of `ukai.luau`. That edit is all it takes.

If the whole file is gone, no worker starts, because a file can also go missing by accident, or its folder may not be mounted yet. This also holds for a daemon that starts without the file, since it remembers that you had a spawner. A reload does not change that, and neither does `--watch`. If you meant to delete the file, say so:

```bash
makima ukai reload-plugins --use-defaults
```

A transfer policy works the same way. Copies wait while an entry that requires `ukai/transfer` does not run, since nobody knows what it would have refused. Disable the entry to copy without it.

Call `transfer:govern` in `init`, not in a task or in a child: until it is called, nobody knows that there is a policy, and copies go on without it. A policy has `send`, `receive` or both, and no other functions, so a misspelled one is an error. Copies also wait while the entry `transfer-policy` runs a plugin that requires `ukai/transfer` and registered no policy, and while any other entry like that has a child or a task that failed.

## Other machines

`threads` and `models` reach every machine you enrolled. Three things to plan for:

- `threads:list` answers with what this daemon last heard. It leaves out the threads of machines that are offline, and names those machines under `missing`.
- Starting a thread on a machine that is offline, or listing its models, raises an error.
- When a link comes back, you hear of each thread that now waits for something else than before, and of each one that worked or waited before and is done or failed now. What began and ended during the outage is lost: a second approval right after the first, or a whole turn of a thread that was idle.

`notify:push` goes to every client of this daemon that shows it: the ukai screens, a browser, a phone. A CLI command does not. If there is none, the newest push of each thread waits for the next one, up to 50 in all, and a daemon that stops forgets them.
