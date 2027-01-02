+++
title = "Context"
weight = 31
[extra]
group = "Concepts"
+++

# Context

Everything the model knows about your project passes through one context window, and every token in it costs money and attention. This page covers what Makima puts there, when, and where you should put things so they land well.

## What loads when

```
session start (paid every request)   on demand (paid when used)
──────────────────────────────────   ─────────────────────────────────
system prompt                        file contents   read / index / grep
tool definitions                     skill bodies    skill tool
instruction files (AGENTS.md, ...)   memory notes    memory tool
memory tag names                     subdir rules    first read there
skill names + descriptions           MCP tool defs   tool_search
```

The left column is the fixed overhead of every single request, so Makima keeps it small on purpose: a skill contributes one description line, memories one list of tags, a big MCP server one search tool. The bodies stay on disk until the agent asks.

## Instruction files

At session start Makima walks from the project git root down to the working directory (no `.git` root, only the cwd). In each directory it loads **one** project instruction file, first match wins:

| Order | File |
|------|------|
| 1 | `AGENTS.md` |
| 2 | `CLAUDE.md` |
| 3 | `.github/copilot-instructions.md` |
| 4 | `COPILOT.md` |
| 5 | `.cursorrules` |
| 6 | `.windsurfrules` |
| 7 | `.clinerules` |
| 8 | `CONVENTIONS.md` |
| 9 | `GEMINI.md` |
| 10 | `CODING_AGENT.md` |

After the match it always loads `AGENTS.local.md` from the same directory if present: that one is yours, keep it gitignored. Closer directories win on conflicts. Finally one global `~/.config/makima/AGENTS.md` for preferences that follow you across projects.

```
~/repo/AGENTS.md           loaded (root)
~/repo/AGENTS.local.md     loaded (yours, gitignored)
~/repo/api/CLAUDE.md       loaded when cwd is ~/repo/api, wins over root
~/repo/web/AGENTS.md       not loaded yet...
~/.config/makima/AGENTS.md   loaded (global)
```

That `web/AGENTS.md` is not dead weight. The first time the agent `read`s a file under a subdirectory whose instruction file was never loaded, Makima pulls it in. Monorepo rules live next to the code they govern and cost nothing until someone works there.

Put coding conventions, repo quirks, and off-limits directories in these files. Keep them short; [Four places to put knowledge](#four-places-to-put-knowledge) compares their cost with skills and memory.

## Recorded context

Saved sessions record the instruction text, source order, and resolved system-prompt contributions used by the main agent. Resume uses those recorded values. Editing, removing, or reordering an already recorded source does not silently change the next request. Makima reports `instructions changed on disk, run /reload-context` when it observes such a change. Repeated observations of the same change do not repeat the notice.

Newly encountered instruction sources are still added when first loaded, including subdirectory rules. Recording context does not load every instruction file in the project in advance.

Run `/reload-context` from any agent to reload the session's recorded context. The command adopts the current instruction sources and available prompt contributions for subsequent requests. If prompt contributions are unavailable during reload, their recorded values remain in use. Each child's own system prompt remains fixed at spawn.

Context reload is part of recorded session state. See [Persistence and resume](/docs/agent-work/#persistence-and-resume).

## A fixed request prefix

Providers cache the start of a request and charge much less for it the next time. So each agent sends its system prompt and its tool list byte for byte as it first sent them, turn after turn. When something they were built from changes, the model hears about it in the conversation instead, as a note that starts with `[system]`:

```
[system] These values changed since your system prompt was written. ...

date: 2027-01-03
cwd: /home/you/repo/api
```

A note names only what changed, at its latest value: the date, the working directory after `/cd`, the mode and its prompt, a model of the same provider, the text of an instruction file, the prompt template and what each of its slots holds. It comes right before your next message, and a value that an older note changed is told again when the prompt was built anew. The TUI shows it as one dim folded row. The `prompts` plugin words its first line (`changed_values`).

The prompt and the tools are built anew at a few points, where the cache is lost anyway:

| When | Why |
|------|-----|
| `/reload-context` and `/reload` | you asked for the current prompt and tools |
| compaction | the conversation starts over from a summary |
| opening a saved session | the cache is long gone |
| a model of another provider | that provider never saw the prompt |

A tool that leaves the session stays in the list until then, and a call to it is refused with a short reason. When it was an MCP tool whose server went away, the reason says it is not available right now, as the server may come back. A new tool, or a tool whose schema changed, waits for `/reload-context`, and Makima tells you so once. The list holds the tools of every [mode](/docs/modes/): one that the current mode leaves out is refused, as not available in this mode, and works again with the mode. After a rebuild a note tells the model which tools came and went. Two kinds of tools join at once, after the recorded ones: MCP tools, whose servers connect and whose tools `tool_search` loads while you work, and tools a plugin attaches to the agent. Each subagent keeps its own prompt and tools the same way, from its first request.

## Four places to put knowledge

All four end up in context, but at different times and prices:

| | Loaded | Costs | Good for |
|---|--------|-------|----------|
| `AGENTS.md` | every session | every request | short rules: conventions, build commands, no-go areas |
| [Skills](/docs/skills/) | when the agent picks one | a description line until then | long playbooks: release process, plugin authoring |
| Memory | when the agent recalls a tag | tag names until then | gotchas the agent learns while working |
| [Commands](/docs/commands/) | when you type `/name` | nothing until invoked | prompts you keep retyping |

Rule of thumb: when `AGENTS.md` grows past a screen, the new material probably wants to be a skill. `AGENTS.md` is a tax on every request; a skill is a tax only on the sessions that need it.

## When the window fills

Long sessions eventually approach the model's context limit. Makima reserves a slice of the window (`agent.compaction_buffer`, default 20%). When a response shows the context has grown into that slice, Makima compacts: it swaps the older turns for a short checkpoint and the work goes on from there. `/compact` does it early, `/usage` shows what the session has used, and [`/context`](#what-fills-it) what is in the window now.

Compaction replaces older turns in the model's context only. The original messages stay in [session storage](/docs/agent-work/#session-storage).

In the TUI, every compaction gets a row in the agent's chat: `Compacting context (summary)…` with a spinner, and the status bar spins too, so Esc cancels it like a turn. When it ends, the row reads `Context compacted (summary, 120.0k → 8.0k tokens)` with the new checkpoint below it (click to expand a long one), or `Compaction cancelled`, or `Compaction failed: <why>`. The messages above stay on screen. A resumed session (`-c`) shows the conversation from the last checkpoint on.

### What fills it

`/context` opens a window with the parts of the context of the agent on screen: what every request begins with, your messages, replies, thinking, and the results of each tool. The largest single results come below, since one big `read` is often what to blame.

```
  ~61k of 200k tokens, 31%

  ████████████░░░░░░░░░░░░░░░░░░░░░░░░░░

  ■ Results of read                          ~34k   56%
  ■ System prompt, tools, estimate error     ~14k   23%
  ■ Results of bash                         ~8.0k   13%
```

The total is the size the status bar shows. It is the count of the provider for the last request where there is one, with an estimate of what came after it, and an estimate alone after `/compact`. The parts are estimates from their length, and what is left over is the first part of every request (the system prompt, your instruction files and the tools) together with the error of the estimates. When that one is large, look at your instruction files and MCP servers. When it is the results, `/compact` helps.

### Who decides what

The host decides *when* to compact. A strategy, written in Lua, decides *how*:

```
response crosses the threshold, /compact, or Agent:compact
        │
        ▼
host picks the agent's strategy ──► strategy(agent, ctx, opts)
        │                             reads agent:history(ctx)
        │                             runs helpers, forks, ...
        │                             agent:replace_history(ctx, checkpoint)
        ▼
host installs the checkpoint, then the turn goes on
(or the history stays as it was, if the strategy failed)
```

The bundled `compaction` plugin ships three strategies:

| Strategy | What it does |
|---|---|
| `summary` | A fresh helper agent with no tools reads the history and writes a summary. It sees no images or thinking, and only the newest 64 KiB of tool results. If the history is too long even for that, it tries again without tool results, then without the oldest round, up to three tries in all. This is the default. |
| `instruct` | The agent itself writes a handoff note on a fork of its own conversation: same system prompt, tools and history, so the provider can reuse its prompt cache. Tool calls are refused, and a reply without the required sections gets up to two reminders. |
| `auto` | `instruct` first, `summary` if `instruct` fails. Cancelling the compaction stops both. |

`instruct` and `auto` keep 16384 tokens free, room for the handoff and the tool round that crosses the line, so on a small window they compact earlier than the buffer alone would. When that round leaves less than 8192 tokens for the handoff anyway, `instruct` steps aside and runs `summary` itself; `auto` is the better choice there, and a larger `compaction_buffer` gives handoffs more room.

`agent.compaction_strategy` picks the strategy for new agents, and the `compaction` option changes it for one agent (`Agent:set_option`, or `compaction` when a plugin spawns a child). A child starts with its parent's choice, and a resumed session keeps what each agent had. An agent whose strategy is gone, for example because its plugin was removed, falls back to `summary` with one warning. If no strategy is loaded at all, compaction fails and the history stays.

`agent.compaction_instructions` steers every compaction, and `/compact <text>` adds text for that one. After a compaction inside a turn, the agent gets a message telling it to carry on. `agent.post_compaction_instructions` follows every compaction, for example "re-read plan.md".

### A reply is never lost to compaction

When the final reply of a turn is the response that crosses the threshold, the reply stays as it is: a parent waiting on a subagent gets the answer it asked for. The compaction runs at the start of the agent's next turn, before the new message reaches the model. The same check runs after a resume, so a session saved near the limit compacts before its first request. If that compaction fails, the turn fails, and the message it accepted joins the history, so the next turn tries again with it.

Input the model has not answered yet, like that message, is never summarized. A compaction hands the strategy the history up to that input and puts the input back after the checkpoint, so the model answers it next. The same goes for a reply whose tool call has no result yet, like a question still waiting for you: the reply stays whole after the checkpoint, and the turn picks the call up again. When the model has answered nothing yet, there is nothing to compact and the history stays. Unanswered input stays whole even when it, with the system prompt and tools, is larger than the window. Then no compaction can make it fit, so the compaction fails and asks you to shorten that input (edit or rewind the message) or to switch to a model with a larger window.

### Writing your own

A strategy is a function registered by name. It succeeds by calling `agent:replace_history(ctx, messages)` once; raising, or returning without that call, keeps the history.

```lua
makima.compaction.register("keep_recent", function(agent, ctx, opts)
  local history = assert(agent:history(ctx))
  local recent = {}
  for i = math.max(1, #history - 9), #history do
    table.insert(recent, history[i])
  end
  assert(agent:replace_history(ctx, recent))
end)
```

A third argument, `{ reserve = tokens }`, asks the host to compact while that much of the window is still free, for a strategy that needs room of its own. Select it with `agent.compaction_strategy = "keep_recent"`. The names `summary`, `instruct` and `auto` are reserved for the bundled plugin. Helpers and forks the strategy creates with `temporary = true` leave nothing in the session and close when the compaction ends. See [`makima.compaction`](/docs/lua-api/#makima-compaction) for the full contract.

`MAKIMA_DISABLE_AUTOCOMPACT=1` turns off the automatic compaction. A manual `/compact` still compacts.

Related: [Token Economy](/docs/token-economy/) for why all this frugality exists, [Configuration](/docs/configuration/) for the knobs.
