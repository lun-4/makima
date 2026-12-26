+++
title = "Token Economy"
weight = 30
[extra]
group = "Concepts"
+++

# Token Economy

Makima's whole design falls out of one fact about agent loops: the conversation is re-sent to the model on every turn.

```
turn 1   [system + prompt]                      ─► model ─► tool call
turn 2   [system + prompt + result 1]           ─► model ─► tool call
turn 3   [system + prompt + result 1 + 2]       ─► model ─► ...
```

A tool result does not cost its tokens once. It costs them again on every turn until the session ends or history is compacted. `cat` a 2000-line file on turn 2 of a 40-turn session and you pay for it 38 more times. Prompt caching softens the price, not the principle: cache reads still cost, and a bloated context also makes models measurably dumber.

So Makima attacks the two multipliers: how much each step adds to context, and how many steps there are.

## Smaller results

**index instead of read.** The `index` tool returns a tree-sitter skeleton of a source file: imports, types, signatures, line numbers. Usually 70-90% smaller than the file itself. The agent indexes first, then reads only the ranges it needs.

```
read main.rs                 index main.rs
────────────                 ─────────────────────────────
1400 lines in context        60 lines of signatures
                             + read offset=812 limit=40
```

**Subagents as garbage collectors.** A subagent started with `task_spawn` has its own context. Its tool results stay there; the parent receives a report rather than the full tool transcript. Model tiers allow searches to use a cheaper model while the main agent uses a stronger model. [Agent work](/docs/agent-work/#child-reports-and-completion) explains when reports arrive and how later work can produce another result.

```
main context                separate subagent context
────────────                ────────────────────────────
task_spawn("find auth") ─►  glob, grep ×6, read ×9, ...
                  ◄───────  "JWT middleware, auth.rs:120"
one line stays              ~20k tokens never seen
```

**Deferred MCP tools.** An MCP server with 100 tools would ship 100 definitions in every request. Makima loads a single `tool_search` tool instead; the model searches when it actually needs something and only the matches load. See [MCP](/docs/mcp/#tool-search).

**Cut, but not lost.** Tool output is capped (`agent.max_output_bytes`, `agent.max_output_lines`). When bash, grep, glob, webfetch, websearch, `code_execution` or an MCP tool exceeds a cap, its output is saved to a file. The model gets a preview that says where to find the rest.

`bash` and `code_execution` cut their output while it streams, so a command that prints for minutes does not fill memory. The preview is the start and the end, with a marker between them that counts what is missing:

```
[truncated L lines, N bytes; full output in PATH; inspect with read or grep; use bash for long lines]
```

The marker says "full output" only when the file holds all of it. A file stops at its size limit, and `bash` saves only the first MiB of a longer line. The marker then says `S bytes of the output saved to PATH, M bytes not saved` instead.

The other tools put a footer after the preview. So do `bash` and `code_execution` when an [output hook](/docs/hooks/#trimming-output) filters them:

```
[output truncated: N bytes saved to PATH[, M bytes discarded]; inspect with read or grep; use bash for long lines[; saved search results also contain clipped lines]]
```

The model can inspect the saved file with `read` or `grep`. Each oversized result gets a unique artifact. Artifacts are limited to 8 MiB each, with a 256 MiB quota per session. The quota starts with the directory's existing usage and increases only after successful writes. Editing or deleting artifacts does not change the quota until the session is reopened. Artifacts remain until the session is deleted. A forked session can still refer to artifacts in its original session.

Print mode (`--print`) stops new saves and waits up to five seconds for in-flight saves and cleanup. Saved paths may no longer exist after cleanup. Removal failures are logged. Abrupt process termination can leave artifacts behind.

MCP results go through the same limit only when a session has a place to save them; without one they pass through unchanged. [Output hooks](/docs/hooks/#trimming-output) receive the complete MCP result before limiting or saving. A successful hook replacement is saved instead of the original text. A [broken layer](/docs/hooks/#broken-output-layers) holds the result back. A hook that runs into the timeout, or that has not finished [2 seconds after a cancel](/docs/hooks/#rules), leaves an error in place of the output, and nothing is saved.

**Long lines stay whole on disk.** `read` and `grep` cut any line longer than `agent.max_line_bytes` (default 1000) and end it with `[line truncated, +N bytes]`. That prefix is all the model saw, so writing it back would lose the rest. `write` and `edit_lines` refuse to drop or change such a line, and no edit tool accepts a new line that ends in a recognized truncation marker, including one followed by Unicode whitespace. Existing literal marker lines can remain unchanged or be removed, but cannot gain extra occurrences. To change text inside a long line, the model uses `edit` with an exact `old_string`.

Fuzzy `edit` and `multi_edit` matches require full coverage of long lines. Nonblank long lines tolerate indentation changes. A long whitespace-only line requires a byte-identical line in `old_string` for each occurrence. An empty, shorter, or differently spaced blank line does not cover it. Exact substring edits remain available.

**Interrupted work is not wasted.** Tools can preserve partial output on cancellation or deadline expiry: bash retains streamed lines and `code_execution` retains script output. Subagent transcripts stay in their own contexts. [Agent work](/docs/agent-work/#cancellation) explains which work continues after cancellation and how later child reports reach the parent.

Lua tool handlers return raw `llm_output` and `output_limits` in a result table or through `ctx:finish`. Output limits apply after the terminal reply leaves Lua. See the [tool API](/docs/lua-api/#makima-api-register_tool).

## Fewer round-trips

Every round-trip re-sends the context, so round-trips are the other half of the bill.

**batch** runs independent tool calls in one turn: one request, N results.

**code_execution** goes further: a Python sandbox where tools are async functions. Chained calls, loops, and filtering happen inside the sandbox; only what the script prints enters context.

```
without                          with code_execution
─────────────────────            ─────────────────────────────
glob        → 300 paths          results = gather(read × 300)
read × 300  → 300 files          filter in python
300 turns, every file            print("3 files call foo_v1")
in context forever               1 turn, 1 line in context
```

**Compaction** resets the multiplier when a session runs long: older turns are summarized and dropped. [Context](/docs/context/#when-the-window-fills) has the details.

The `instruct` strategy also tries to keep the compaction itself cheap. A classic summary sends the whole history to a fresh conversation with a new system prompt and no tools, so the provider sees a prompt it never cached and bills it in full. `instruct` asks the agent on a fork that sends exactly what the agent sent last time (system prompt, tools, options and every earlier message) with the handoff request appended at the end. To the provider that looks like the next turn of the same conversation, so most of the prompt can come from its cache. Whether a provider reuses the cache is up to the provider, so treat it as likely, not promised.

## Watching it work

`/usage` shows the token breakdown of the current session, and `--output-format json` in [Headless Mode](/docs/headless/) reports `total_cost_usd` per run. Cheap is a feature you can measure.

When a provider exposes a quota endpoint (Synthetic, OpenAI, Z.AI, DeepSeek), a compact readout like `5h30% w50%` sits in the status bar so you see remaining quota at a glance, with each lane colored blue to red as it fills. If a refresh fails, the last figures stay but turn dim. `/usage` still shows the full detail.

Each turn is priced when it happens and that number is stored with the session. Prices move (DeepSeek, for one, doubles every rate during peak UTC hours), so a total re-priced later would be a guess. What you see is what you were billed.
