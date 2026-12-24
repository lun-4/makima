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
| `tool.<name>.output` | on the result of a call that ran, including a failure or a permission refusal | `{ text, is_error, trailer? }` |

A call an input layer stopped never reaches the output slot: the reason came
from a layer, so there is nothing left to filter. A name that resolves to no
tool fires neither slot.

Layers take `function(prev, value, ctx)` and answer in one of three ways:

- return a table: it replaces the value for the rest of the call
- return nothing: the value is left alone
- return `nil, reason`: the call is stopped and the model reads `reason`

Stopping means something different per stage. On `input` the tool never runs and
`reason` becomes the tool result, marked as an error. On `output` the work is
already done, so `reason` only replaces the text the model reads.

`ctx` carries `tool`, `tool_id`, `session_id`, `origin`, and `output_mode`.
Origin is `"model"` for a call the model made and `"nested"` for one made on its
behalf by `batch`, `code_execution`, or a plugin calling
`makima.agent.call_tool`. Nested calls have no id of their own, so their
`tool_id` is empty. A subagent runs its own model, so its calls arrive as
`"model"` under the subagent's `session_id`.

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

A replacement table has to carry `text`. Without it the output is left alone and the reason is logged. Set `is_error` to turn a success into a failure, or a failure into a success.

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

An output slot fires only when the text is the whole output. Tools the UI renders
from fields, like `read` or `edit`, are excluded, because prose edited underneath
would disagree with the display. So are tools whose result carries structured
state saved with the session, like `batch` or `question`. That state is what gets
re-rendered on restore, so a value redacted in the text would come back after a
restart.

## Rules

**Permissions judge what runs.** An input layer runs before the schema check and
before rules are resolved, so a layer cannot turn `allow bash: git status` into
something else. The prompt you see names the rewritten call.

**A layer borrows the tool's capability.** Wrapping `tool.bash.input` decides
what bash runs, so the plugin holding that layer needs `run`, the capability the
bash tool declares. A layer from a plugin without it is skipped and the rest of
the chain still runs. The check happens per call, so a missing grant shows up in
debug logs rather than as a warning at load.

| Tool | A layer needs |
| --- | --- |
| declares a permission, like `bash` | that permission |
| declares none: `read`, `batch`, MCP tools, ACP client tools, `tool_search` | every permission |

Declaring no capability does not mean a tool uses none. `batch`,
`code_execution` and `task_spawn` declare nothing while invoking any other tool, so
reading undeclared as free would hand a plugin everything. Undeclared costs the
maximum instead. See [plugin permissions](/docs/lua-api/#plugin-permissions).

A layer may wait within a window. Chains are async, so a layer can read a file or run a job before returning a verdict. Cancelling the call cancels the layer too. Each stage gets the call's remaining deadline, capped at 60 seconds. A layer still running when the window closes is dropped and the result becomes a deadline error.

Cancellation stops an input layer's call before the tool runs. Cancellation during an output layer replaces the output with a cancellation error. The tool's work is already done, but its unfiltered output is not returned or saved.

**A broken layer is skipped.** If a layer throws, the chain continues as if it
had passed the value along, and the error is logged with the plugin name.

**Order is registration order.** The last layer registered is the outermost one
and sees the value first. Package load order decides this, so avoid writing two
layers that only work in one order.

**`prev` is single use.** Calling it twice throws. Everything below a layer runs
once per call.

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

Most builtins declare no capability, so this loop only does anything for a plugin
granted every permission. Run it from a plugin without them and each layer is
skipped when its tool is called.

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

The hook gets `call = { tool, tool_id, input, origin }` and a tool handler ctx,
and answers in one of four ways:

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
| A layer or hook throws | skipped, the call goes on (fail open) | the call is rejected (fail closed) |
| Bad answer, timeout, plugin host gone | the value is left alone | the call is rejected |

Slots are opinions about a call, so a broken one should not stop your work. An
agent hook is a guard you put on purpose, so a broken one must not let calls
through. A rejection the host makes for a broken hook reads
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

Use `makima.api.get_slots()` to see who owns and who wraps each slot.

## Limits

A layer has no agent context, so `makima.agent.call_tool` and
`makima.agent.spawn` are out of reach inside one. Read files, run jobs, and
decide from those.