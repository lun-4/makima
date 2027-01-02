+++
title = "Checks"
weight = 19
[extra]
group = "Guides"
+++

# Checks after edits

The compiler finds a broken edit faster than the model does, and for free. Give makima a command, and it runs after the agent changes a file. The model hears of it only when it fails:

```lua
makima.setup({
  plugins = {
    checks = {
      command = "cargo check -q",
      extensions = "rs,toml",
    },
  },
})
```

Each project has its own check, so this fits best in the `.makima/init.lua` of the project. The command runs in the session's working directory, in the same shell as `bash`. Without a `command` the plugin does nothing.

## What happens

```
edit src/a.rs   -> done, the agent goes on      check starts
edit src/b.rs   -> done, the agent goes on      check starts over
                                                exit 0:   nobody is told
                                                exit 101: the model reads the output
```

- **An edit never waits for the check.** The agent goes on, and a failure joins its turn before its next request. If the turn is already over, the failure starts a new one in the TUI. In other frontends it waits for the next turn.
- **Each edit starts the check over,** so a failure is about the files as they are, and edits made together cost one check.
- **Esc stops the check** of the turn that you cancelled.
- The changes that count are those of `write`, `edit` and the other edit tools, to files in the working directory, with relative paths taken from there. What a `bash` command changes starts no check.

The model reads the first 60 lines, or 6000 bytes, and a line is cut after 1000 bytes. Pick a quiet command, because every line that is not an error takes the place of one that is: `cargo check -q`, `tsc --noEmit --pretty false`, `ruff check -q`.

`timeout_secs` stops a check that takes too long, by default after 5 minutes. That is only written to the log.

Other plugins hear of each check that ran to its end through the `CheckDone` event, with `session_id`, `cwd` and the exit `code` in `ev.data`:

```lua
makima.api.create_autocmd("CheckDone", {
  callback = function(ev)
    makima.log.info("check in " .. ev.data.cwd .. " ended with " .. ev.data.code)
  end,
})
```

## When not to use it

A check that already fails before the agent starts will tell the model about errors that are not its own. Fix those first, or narrow the command down.

With `makima --print`, a run does not wait for a check that is still going when the agent has its answer. Ask for the check in the prompt instead.
