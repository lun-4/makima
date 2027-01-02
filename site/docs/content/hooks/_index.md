+++
title = "Hooks"
weight = 13
[extra]
group = "Reference"
+++

# Hooks

Makima has a few ways for Lua to react to what the agent does.

| You want to | Use |
| --- | --- |
| Know that something happened | [Autocmds](/docs/lua-api/#makima-api-create_autocmd) |
| Change what happens, or stop it | Slots |
| Guard the tool calls of one agent | [A per-agent hook](#per-agent-pre-tool-call-hook) |

Autocmds are notifications. Many plugins can listen to one event, each callback
runs as its own task in no particular order, and what it returns is ignored. An
agent event reaches its callback with the agent's handle and a ctx, so the
callback can act on that agent. Slots are a chain: each layer
gets the value, decides, and passes it down by calling `prev`. The last layer
registered runs first.

Both come from Neovim. An autocmd matches `nvim_create_autocmd`, and a slot
plays the role `vim.ui.select` plays there, with the wrapping made explicit so
two plugins can layer the same point without capturing each other's function.

## Tool slots

Every tool has two slots that makima fires itself, so the tool's author does not
have to add a hook point. Both fire from the single function every tool call
passes through, so builtins, MCP tools, and ACP client tools behave alike:

| Slot | Fires | Gets |
| --- | --- | --- |
| `tool.<name>.input` | before the input is parsed or checked against your permission rules | the call the model wrote |
| `tool.<name>.output` | on the result of a call that ran, including a failure or a permission refusal | `{ text, is_error, trailer?, output?, state? }` |

A call an input layer stopped never reaches the output slot: the reason came
from a layer, so there is nothing left to filter. A name that resolves to no
tool fires neither slot.

An MCP tool has the name that the model sees: `tool.github__search.output` for the
tool `search` of the server `github`. The slot fires for every call of the tool,
also for one that says `github.search`. Your layer reads `github__search` in
`ctx.tool` either way, so a comparison with `github.search` never matches.
`tool.github.search.output` is another spelling of the same slot. Set only one of
the two, or both layers run for each call.

Layers take `function(prev, value, ctx)` and answer in one of three ways:

- return a table: it replaces the value for the rest of the call
- return nothing: the value stays as the other layers have it. If the layer
  called `prev`, that is what `prev` returned
- return `nil, reason`: the call is stopped and the model reads `reason`

So a layer that only looks on, to log or to count, needs no `return`, and it
cannot undo what another layer did.

Stopping means something different per stage. On `input` the tool never runs and
`reason` becomes the tool result, marked as an error. On `output` the work is
already done, so `reason` only replaces the text the model reads.

`ctx` carries `tool`, `tool_id`, `session_id`, `origin`, and `output_mode`.
Origin is `"model"` for a call the model made and `"nested"` for one made on its
behalf by `batch`, `code_execution`, or a tool calling
`makima.agent.call_tool`. It is `"plugin"` when a plugin calls that with no tool
call around it, as a compaction strategy does. Every call has a `tool_id` of its own, unique in the
session. A subagent runs its own model, so its calls arrive as `"model"` under
the subagent's `session_id`.

A layer sees the calls of its own tool, whoever made them. A `read` inside a
`batch` passes the slots of `read`, and the text of the whole batch then passes
those of `batch`.

`output_mode` is `"compact"` for text the model reads and `"full"` for a nested
call that processes the complete result. Output layers run in both modes. Check
`ctx.output_mode` before shortening text so a script receives everything it
asked for, and apply redaction in both modes.

### Rewriting a command

The model reaches for `grep -r` even when `rg` is installed. Denying costs a
model round trip every time it happens. A rewrite fixes the command in place:

```lua
makima.api.set_slot("tool.bash.input", function(prev, input, ctx)
  local rewritten = input.command:gsub("^grep %-r ", "rg ")
  if rewritten == input.command then
    return
  end
  input.command = rewritten
  return prev(input, ctx)
end)
```

`rg` and `grep -r` do not search the same files: `rg` skips what `.gitignore`
lists, hidden files, and binaries. That is why makima does not do this for you.

### Blocking a command

When there is no good rewrite, stop the call and say why. The reason reaches
the model as the tool result:

```lua
makima.api.set_slot("tool.bash.input", function(prev, input, ctx)
  if input.command:find("git push %-%-force") then
    return nil, "Force pushing is not allowed here. Open a PR instead."
  end
  return prev(input, ctx)
end)
```

### Trimming output

An output layer runs before the output becomes part of the conversation, so what
it drops is never paid for again:

```lua
local MAX = 200

makima.api.set_slot("tool.bash.output", function(prev, out, ctx)
  local lines = {}
  for line in out.text:gmatch("[^\n]+") do
    if not line:match("^%s*Compiling ") then
      table.insert(lines, line)
    end
  end
  out.text = table.concat(lines, "\n", 1, math.min(#lines, MAX))
  return prev(out, ctx)
end)
```

A replacement table has to carry `text`. One without it [holds the output back](#broken-output-layers). Set `is_error` to turn a success into a failure, or a failure into a success.

### Redacting output

What a layer returns is the whole result. Some tools have more to say than text,
and it comes in two more fields:

| Field | Holds |
| --- | --- |
| `output` | the parts of a result that has fields of its own. For now that is a diff: `{ type = "diff", path, before, after }` |
| `state` | what the tool saves with the session, to draw its output again later |

Both can hold what you just took out of `text`. So a field that a layer leaves as
it was, next to a `text` it changed, is dropped, and so is one that it leaves
out. This is enough to keep a key out of the conversation and the session file,
and off the screen once the tool has ended. While the tool runs, the user sees
what it prints as it is:

```lua
makima.api.set_slot("tool.read.output", function(prev, out, ctx)
  out.text = out.text:gsub("sk%-%w+", "[redacted]")
  return prev(out, ctx)
end)
```

The call is then shown from its `text`, without the view that its tool drew. To
keep the diff of an `edit`, redact its sides as well. The `text` of a diff is only
its summary, so a layer that changes nothing but `text` never sees the key:

```lua
local function clean(text)
  return (text:gsub("sk%-%w+", "[redacted]"))
end

makima.api.set_slot("tool.edit.output", function(prev, out, ctx)
  if out.output then
    out.output.before = clean(out.output.before)
    out.output.after = clean(out.output.after)
  end
  return prev(out, ctx)
end)
```

An `output` that is no longer a valid diff
[holds the result back](#broken-output-layers). Two things are not a layer's to change: the instruction files
that a `read` loads, which are not part of `text`, and the pixels of an image.

To hold back the whole result, pixels included, return `nil` and a reason, as an
input layer does to [block a command](#blocking-a-command). The reason takes the
place of the result, and the call fails.

An output slot sees neither the input nor a tool at work. What the model wrote
into a call stays in the conversation, and what a tool draws while it runs is on
the screen until it ends. `edit` and `write` draw their diff from the input when a
session is opened again, so a diff that a layer took out is back on the screen
then.

### Outputs with limits

Tools with staged output limits pass the full body and trailer in `text`, and the original trailer separately in the optional string field `trailer`. An unchanged verdict preserves the trailer. A replacement protects a trailer only if it includes a matching `trailer` string and the same separate terminal suffix in `text`. If the field is absent, null, or mismatched, the whole replacement becomes the saved body. Metadata cannot add or restore text. Generated notices use the trusted label `output`.

For `bash` and `code_execution`, the full body ends at 64 MiB or 1,048,576 lines. Past that, `text` holds the start and the end with a marker between them. The [output limits](/docs/token-economy/) apply to what your layer returns, and only that text is saved to a file.

A redactor that changes trailer text must update both fields:

```lua
out.text = out.text:gsub("sk%-%w+", "[redacted]")
if out.trailer then
  out.trailer = out.trailer:gsub("sk%-%w+", "[redacted]")
end
```

Body-only redaction can retain the original `trailer` field unchanged when the original terminal suffix remains intact.

MCP output slots receive the complete text before output limiting or saving. A successful replacement is the text saved when it exceeds the limits. A denial or a replacement marked `is_error` creates no artifact. Changing a permission or transport error into success does not make that result eligible for saving. Builtin tools retain their own output-limiting behavior.

Limits apply to `text`, after the layers ran. A diff is not limited.

### Broken output layers

The layer that broke may be the one that takes a key out, and makima cannot tell
it from one that counts lines. So when an output layer throws, returns something
that is no answer, or lacks the permission to run, the call fails and nobody gets
its output, whatever the other layers say. You and the model read which plugin it
was, and where:

```
output held back: the layer of plugin 'makima_init.global' on tool.bash.output (~/.config/makima/init.lua:3) raised an error on line 5: attempt to index nil. This can happen to every output of the tool until the layer is fixed or removed and makima is reloaded with /reload. The call may have run all the same.
```

The first place is where the layer begins, and the line is where it broke. If that
is in a file you `require`, the message names the file too. The text of the error
is missing, also in the log, since it can quote the output. What a layer leaves to
[`makima.defer_fn`](/docs/lua-api/#makima-defer_fn) or an async task is not part of
its answer, so an error there goes to the log as it is.

Three cases read differently:

- A layer can run out of memory although nothing is wrong with it. All plugins share
  512 MiB, and a layer that copies an output of some 60 MB can need more. The message
  names the limit, and a shorter output may pass.
- After a cancel there is [little time to filter](#rules). When it runs out, nothing
  is wrong with the layer either: "the call was cancelled, and the output hook of
  plugin 'redact' did not finish within 2 seconds". With layers of several plugins,
  the message names them all.
- A call that was refused did not run, so its refusal stands: "Permission denied for
  `bash`", with what you typed for the model, but without the command. An input layer
  can have put a value into the command that only your output layer takes out.

A layer that stops an output with `nil, reason` is not broken, and its reason stands
also when a layer around it breaks. The reason goes to the model as you wrote it. So
do not hand on the error of a `pcall` there, because that is the text that can quote
the output.

If a layer only looks on, its mistakes need not cost you the output. Let it catch
them:

```lua
makima.api.set_slot("tool.bash.output", function(prev, out, ctx)
  pcall(count_lines, out.text)
end)
```

Do not do this around a layer that takes something out.

## Rules

**Permissions judge what runs.** An input layer runs before the schema check and
before rules are resolved, so a layer cannot turn `allow bash: git status` into
something else. The prompt you see names the rewritten call.

**A layer borrows the tool's capability.** Wrapping `tool.bash.input` decides
what bash runs, so the plugin holding that layer needs `run`, the capability the
bash tool declares. An input layer from a plugin without it is skipped and the
rest of the chain still runs. The check happens per call, so a missing grant shows
up in debug logs rather than as a warning at load. An output layer without it
cannot do its work, so it [holds the output back](#broken-output-layers), and the
message says which permission is missing.

| Tool | A layer needs |
| --- | --- |
| declares a permission, like `bash` | that permission |
| declares none: `read`, `batch`, MCP tools, ACP client tools, `tool_search` | every permission |

Declaring no capability does not mean a tool uses none. `batch`,
`code_execution` and `task_spawn` declare nothing while invoking any other tool, so
reading undeclared as free would hand a plugin everything. Undeclared costs the
maximum instead. See [plugin permissions](/docs/lua-api/#plugin-permissions).

A layer may wait within a window. Chains are async, so a layer can read a file or run a job before returning a verdict. Each stage gets the call's remaining deadline, capped at 60 seconds. A layer still running when the window closes is dropped and the result becomes a deadline error.

**After a cancel, no call waits for its input layers, and output layers get 2 seconds.**
When you press Esc, a call whose input layers still run never starts. A call that ran has
a partial output, and its output layers get to filter that, whether they had begun
or not. What they leave is what the model reads and the session saves. What a layer
waits for in that time, such as a job, goes on too.

The 2 seconds count from the cancel, for all calls that it ended together. A `batch`
and the calls in it share them. If a layer needs longer, the output is
[held back](#broken-output-layers). You can type and send your next message right
away. Its request waits for the layers, since it holds the results of the calls. To
not wait, press Esc twice again. That holds the output back at once, and so does
closing the session. In SDK mode and ACP, a second cancel does not shorten the time.

A layer that waits for a job when its time is over may go on for up to 5 seconds, for
example to reset a flag. What it returns no longer counts, and a loop without a pause
is ended. `makima.async.sleep` and `semaphore:acquire` throw instead of waiting then.
The safe place to clean up is `makima.async.on_cancel`.

**A broken input layer is skipped.** If it throws, or returns something that is no
answer, the chain continues as if it had passed the value along, and the mistake
is logged with the plugin name. A broken output layer
[holds the output back](#broken-output-layers).

**Order is registration order.** The last layer registered is the outermost one
and sees the value first. Package load order decides this, so avoid writing two
layers that only work in one order.

**`prev` is single use.** Calling it twice throws. Everything below a layer runs
once per call.

**The layers below always get a value.** `prev()` without one passes on the value
the layer got, with what it changed in it. A value that nobody can read stops the
call instead, with a reason that names the plugin: one that is no table, an
output without `text`, or a text that is not valid UTF-8, as `text:sub(1, 1000)`
can leave it.

**No output gets past its layers.** If the chain itself gives no answer, the call
fails and the output is held back, since a layer could have taken a key out of
it. The same goes for a call that began under a layer whose plugin was unloaded
before the call ended, and the message names the plugin. The log keeps to it too: for
a call with an output layer that fails, it has the size of the error, not its text.
An input goes on as it was.

**History keeps the call the model wrote.** The tool header, the permission
prompt, and the tool result show what ran. If a rewrite changes what the call
means, tell the model by appending a line in the output layer.

**Idle slots cost nothing.** A tool with no layers never crosses into Lua, and a
chain that hands back the value it was given leaves the original untouched.

**JSON null arrives as `nil`.** A Lua table cannot hold a null, so a null field
and a field that was never there look the same inside a layer. Makima carries
nulls across for you, which is what makes an untouched value a true no-op. The
cost: you cannot delete a field whose value is null, because makima cannot tell
that apart from leaving it alone. Set it to another value, or deny the call.

## Wrapping every tool

Slot names are per tool, so a layer on `tool.bash.input` costs nothing when
`read` is called. To cover all of them, loop over the registry:

```lua
local function redact(prev, out, ctx)
  out.text = out.text:gsub("sk%-%w+", "[redacted]")
  if out.trailer then
    out.trailer = out.trailer:gsub("sk%-%w+", "[redacted]")
  end
  return prev(out, ctx)
end

for _, tool in ipairs(makima.api.get_tools()) do
  makima.api.set_slot("tool." .. tool.name .. ".output", redact)
end
```

Most builtins declare no capability, so this loop only works for a plugin
granted every permission. Run it from a plugin without them and the output of each
of these tools is held back.

This sees the tools registered so far, so run it from `init.lua`, which loads
after the builtin plugins. It also misses MCP tools, which arrive when their
server connects. Naming one slot directly has no such ordering rule: `set_slot`
accepts a name before anything registers it.

## Per-agent pre-tool-call hook

Tool slots watch every agent at once. Sometimes you want to judge the calls of
one agent only, for example a helper you spawned that should write text and
never touch files. For that, set a hook on its handle with
[`agent:set_pre_tool_call_hook`](/docs/lua-api/#Agent-set_pre_tool_call_hook):

```lua
local helper = assert(makima.agent.spawn(ctx, { silent = true }))
assert(helper:set_pre_tool_call_hook(ctx, function(call, hook_ctx)
  if call.tool == "bash" then
    return { reject = "Do not run commands. Answer from what you know." }
  end
end))
```

The hook gets `call = { tool, tool_id, input, origin }` and a tool handler ctx.
`call.tool` is `server__tool` for an MCP tool, as in a slot name. It answers in one
of four ways:

| Answer | What happens |
| --- | --- |
| `nil` | the call runs |
| `{ reject = text }` | the call does not run, the model reads `text` as the tool's error |
| `{ input = table }` | the call runs with `table` as its input |
| `{ abort = reason }` | the call is rejected, every call of this turn that has not started yet is rejected too, and the turn fails with `error.kind = "aborted"` |

It runs at one point in the path every call takes, so calls made by `batch`,
`code_execution`, the interpreter and MCP tools pass it too:

```
resolve -> mode check -> agent hook -> tool.<name>.input -> mode check -> permission -> run
```

The agent hook sees the call first. Global input layers and your permission
rules then judge whatever it left, so a rewrite never skips a rule.

The two differ in what happens when something breaks:

| | Tool slots | Agent hook |
| --- | --- | --- |
| Scope | every agent | one agent |
| How many | a chain of layers | one; setting again replaces it, `nil` removes it |
| A layer or hook throws | input: skipped, the call goes on (fail open). Output: held back (fail closed) | the call is rejected (fail closed) |
| Bad answer, plugin host gone | input: left alone. Output: held back | the call is rejected |
| Timeout | the call ends with a deadline error, and no output is shown | the call is rejected |
| Cancel | input: the call ends at once. Output: 2 seconds to finish, then held back | the call is rejected |

An input layer is an opinion about a call, so a broken one should not stop your
work. An output layer can be what keeps a key from the model, and an agent hook is
a guard you put on purpose, so a broken one must not let anything through. A
rejection the host makes for a broken agent hook reads
`tool call rejected: the agent's pre-tool-call hook failed`.

The hook lives in memory only. It is cleared when the plugin that set it
unloads or reloads, and when the agent closes or is reactivated from a saved
session. A fork of the agent does not copy it. Setting it needs the same
authority as `agent:set_option`.

## Plugin slots

A plugin can define an extension point of its own with
[`declare_slot`](/docs/lua-api/#makima-api-declare_slot). The declaring plugin
owns the name and supplies the default, and anyone can wrap it with `set_slot`:

```lua
-- owner
local render = makima.api.declare_slot("myplugin.render", function(text)
  return text:upper()
end)

-- anyone
makima.api.set_slot("myplugin.render", function(prev, text)
  return "[" .. prev(text) .. "]"
end)

-- render("hi") now returns "[HI]"
```

Names starting with `tool.` are reserved for makima, which fires them at points
whose ordering it guarantees.

The bundled `bash` tool declares `bash.command`. Its layers get the command right
before it starts, when permissions are decided and the chat shows it. They return
the command to run, or `nil` and a reason to stop it. Only the layers of plugins
that hold the permission `run` take part, since they could start the command
themselves. Use `tool.bash.input` for anything that you should see before you
allow it. `bash.command` is for what nobody should see:
[`redact`](/docs/redaction/) puts secrets back there.

Use `makima.api.get_slots()` to see who owns and who wraps each slot.

## Limits

A layer has no agent context, so `makima.agent.call_tool` and
`makima.agent.spawn` are out of reach inside one. Read files, run jobs, and
decide from those.