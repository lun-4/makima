+++
title = "Headless Mode"
weight = 21
[extra]
group = "Guides"
+++

# Headless Mode

Run Makima non-interactively with `--print`, and pass the prompt with `-p` / `--prompt`. Useful for scripts, CI, and automation.

```bash
makima --print -p "explain this codebase"
```

Pipe via stdin:

```bash
echo "list all TODO comments" | makima --print
```

With both `-p` and piped stdin, the prompt is the `-p` text, a blank line, then everything read from stdin. Makima reads stdin until it closes, so a run whose stdin stays open waits for it. Inside a `while read` loop, Makima would also read the rest of the loop's input. Give such runs `</dev/null` (see the [migration example](#examples)).

Nobody can answer a question in `--print`, so every permission ask is refused at once, for subagents too. Pass `--yolo` or allow rules in `permissions.toml` for the tools a run needs.

## Output Formats

| Format | Description |
|--------|-------------|
| `text` | Raw response only (default) |
| `json` | Single JSON object with metadata |
| `stream-json` | JSONL stream, one event per line |

```bash
makima --print -p "fix the tests" --output-format json
```

JSON output includes `type`, `subtype`, `is_error`, `duration_ms`, `num_turns`, `result`, `stop_reason`, `session_id`, `total_cost_usd`, and `usage`.

Add `--verbose` to include full turn-by-turn messages in the output.

## Slash commands

A prompt whose first token is an available slash command runs that command before Makima creates model input. Custom Markdown commands, MCP prompts, and Lua commands can produce a normal agent turn. A Lua command can also return a string as its result. A side-effect-only command succeeds with empty output. A known available command with invalid arguments exits with an error. Unknown and unavailable slash-prefixed text is rejected with an error; prefix a literal message that starts with `/` with another slash to send it as text (`//lmao` sends `/lmao`).

Print, SDK stream mode and ACP share one set of built-ins: `/model`, `/fast`, `/yolo`, `/workflow`, `/cd`, `/compact`, `/reload-context` and `/new` (or `/clear`). `/model` accepts an explicit model spec. A plugin's `makima.api.run_command` runs them on the agent its `ctx` is pinned to, a subagent included, as in the TUI: `/model`, `/fast`, `/workflow`, `/cd` and `/compact` change that agent and a command's turn runs on it, while `/yolo` and `/new` act on the session. In print and SDK stream mode, `/btw` returns the [isolated answer](/docs/agent-work/#isolated-questions) as its result. [ACP](/docs/acp/) shows the answer as a completed tool call. `/compact` runs the agent's [compaction strategy](/docs/lua-api/#makima-compaction) and returns no text on success; a failed one returns its error, such as no strategy being available. In ACP, `/new` returns guidance to start a new session instead. Commands that need an interactive UI are rejected in headless frontends. The `//` escape also works there, so `/help` becomes text via `//help`. Local commands reject image attachments, except Lua commands that ask for them, such as `/btw`. Agent-turn commands preserve them.

`/reload-context` reloads the session's recorded context and can run from any agent. Ordinary resume keeps the recorded context. See [Recorded context](/docs/context/#recorded-context).

See [Commands](/docs/commands/) for matching, collision priority, and the generated command list.

Plugins run the same way as in the TUI. A notification from `makima.notify` is written to stderr, with `warn: ` or `error: ` in front when it has that level, and any other UI call, such as opening a window or a picker, returns `nil, "no interactive UI attached"` right away.

## Claude Code Compatibility

Makima's `--print` output matches Claude Code. One flag differs: in Makima, `-p` is the prompt, so print mode is always the long `--print`.

```bash
# Before
claude -p "fix the bug" --output-format json

# After
makima --print -p "fix the bug" --output-format json
```

Same JSON fields, same `--output-format` options, same `--verbose` behavior. Scripts that parse Claude Code output work unchanged.

## SDK / Stream Mode

For tools like Conductor, Windsurf, or custom orchestrators that speak the Claude Code SDK wire protocol, use `--input-format stream-json`:

```bash
makima --print --input-format stream-json
```

This enters a bidirectional NDJSON loop over stdio instead of the one-shot print path:

```
your orchestrator                     makima --print --input-format stream-json
        │                                             │
        │  {"type":"user",...}            (stdin)     │
        ├─────────────────────────────────────────────►
        │                                             │
        ◄─────────────────────────────────────────────┤
        │  system / assistant / stream_event / result │
        │  tool_call                                  │
        │  one JSON object per line       (stdout)    │
```

Inbound messages (`user`, `control_request`, `control_response`, `control_cancel_request`) drive the agent; outbound messages match the Claude Code SDK shape, except [`tool_call`](#tool-calls). The initialization and control projections list the active slash commands. A `system/commands_update` event reports registry changes after plugin reloads or MCP updates. Under the hood it shares the ACP server's driver and the TUI's turn setup, command host and session rules, so sessions, tools, and permissions all work the same way. When stdin closes, the work still running finishes and reports its `result`, then the process exits, as it does in ACP. This includes subagents left working in the background, [background calls](/docs/agent-work/#background-calls), and the turns that their results start. How long it waits for background calls is described in [Waiting for background calls](#waiting-for-background-calls). So `echo '{"type":"user",...}' | makima --print --input-format stream-json --output-format stream-json` works. Permission asks that come after stdin closed are denied, since no answer can arrive. To stop a turn early, send an `interrupt` control request before closing stdin. If stdout breaks instead (the reading process died), the work in flight is cancelled, since its result can no longer reach anyone.

A `user` message sent while a turn runs can [join that turn](/docs/agent-work/#messages-and-turns). One `result` covers all joined messages. A message that cannot join gets its own turn and `result`. The SDK rejects new messages during `/compact`, but `/btw` can run alongside an active turn. A plugin command that runs turns returns the reply of its last turn.

SDK-only flags (`--session-id`, `--fork-session`, `--permission-mode`, `--include-partial-messages`, ...) are listed in the [CLI flag matrix](/docs/cli/#flags-by-run-path). `--system-prompt` / `--append-system-prompt` apply in every run path.

One-shot `--print` waits for the background calls that its turns leave running, and writes their names to standard error while it waits. Each result starts another turn, and the last turn gives the reply. A failed or cancelled turn ends the run at once. The wait has a limit, described in [Waiting for background calls](#waiting-for-background-calls).

One-shot `--print` always starts a new session in build mode and does not save it. Model, mode and directory changes made during the run apply to it, but session resume needs the SDK path (or the TUI). It saves no preferences either: a model or thinking change applies to the run, not to the defaults for new sessions. Before the first turn it waits a few seconds at most for its own provider's model list, so the run uses the discovered context window; other providers are listed in the background.

SDK sessions follow the shared [persistence and resume rules](/docs/agent-work/#persistence-and-resume).

Rewind is not available in SDK mode. See [Rewind](/docs/agent-work/#rewind).

SDK `set_permission_mode` commits plan mode for `plan` and build mode for any other value, as durable session config, the same way `/mode` does in the TUI.

### Tool calls

Claude Code's messages show the calls that a model makes, and not the ones that a tool makes. So SDK mode also sends a `tool_call` message for every call, with those of `batch` and `code_execution`, and those of subagents:

```json
{"type":"tool_call","id":"toolu_01","tool":"batch","kind":"execute","status":"pending"}
{"type":"tool_call","id":"toolu_01","tool":"batch","kind":"execute","status":"started","input":{"tool_calls":[]}}
{"type":"tool_call","id":"CiHX4pkJ","parent_id":"toolu_01","tool":"edit","kind":"edit","status":"pending"}
```

Every client gets these messages, and one that does not know the type should skip it. The Python `claude-agent-sdk` does that from version 0.1.40. Up to 0.1.39 it stops at the first one with a `MessageParseError`, so update it before you use it with Makima.

| Field | Holds |
| --- | --- |
| `id` | the id of the call, unique in the session |
| `parent_id` | the call that made this one. Missing for a call of the model |
| `tool` | the name the tool is registered under, such as `edit` and not `Edit` |
| `kind` | what sort of tool it says it is: `read`, `edit`, `execute` and so on. Missing if it does not say |
| `status` | `pending`, then `started`, then `completed` or `failed` |
| `input` | what the call runs with, in the `started` message |
| `output` | the text that the tool returned, in the last message. For a call inside another it is cut to `agent.max_output_lines` and `agent.max_output_bytes`, because a script gets outputs of any length |
| `duration_ms` | how long the tool ran, without the wait for a permission. Missing for a call that never ran |
| `parent_tool_use_id` | the call that spawned the agent, for a call of a subagent |

A call that fails before it starts, such as one for an unknown tool, sends no `started`. A call moved to the background sends its last message when it ends, which can be after the `result` of its turn. A `can_use_tool` request has the `id` of the call in `tool_use_id`, so you can tell which call asks. When a call stops waiting for the answer, a `control_cancel_request` with the `request_id` of that request says so.

### Waiting for background calls

`--print`, SDK mode and [ACP](/docs/acp/) wait for [background calls](/docs/agent-work/#background-calls) before they exit, but not forever. A call can be a development server that never ends, and a script would hang on it. So the wait stops once no agent has run a turn for `agent.background_wait_timeout_secs` seconds, 600 by default. Every turn starts the clock again, so a slow turn never counts against it.

When the time is up, Makima interrupts the calls that are left and names them on standard error (ACP writes them to its log):

```
interrupted background calls after 600s without a turn: bash: npm run dev (toolu_01…)
```

No turn starts for them, so the run ends with the reply it already has. A saved session keeps them as interrupted, and the agent hears of them in its next turn, as after a [restart](/docs/agent-work/#background-calls).

`--background-timeout <SECS>` sets the limit for one run, and `0` waits as long as the calls run. Without a limit, a call that never ends keeps Makima running until something ends the process. In one-shot `--print`, an idle agent gets no further turn in which it could stop the call itself.

### Capping the cost

`--max-budget-usd 2` stops a run that has spent two US dollars. The main agent, its subagents and compactions share the cap. Before each request, and each retry of one, Makima checks what they spent so far. Once that reaches the cap, no new request is sent: if the run still needs one, it fails and says so. A run whose last request took it over the cap ends normally.

- A request that is already on its way still finishes, so a run can end a little above the cap. With many subagents at work, that is one request for each.
- A session that you continue starts at zero again: the cap is for this run, not for the session.
- A model without a known price, such as a local one or one on a subscription, counts as free: its requests add nothing. Once the others reach the cap, it stops sending too, as every agent of the run does.

### Quick example

```bash
echo '{"type":"user","message":{"content":"explain this repo"}}' \
  | makima --print --input-format stream-json --max-turns 3
```

## Examples

Pipe compiler errors back for a fix:

```bash
cargo build 2>&1 | makima --print -p "Fix these compiler errors." --yolo
```

Generate a changelog from recent commits:

```bash
git log --oneline v1.2.0..HEAD | makima --print -p "Write a user-facing \
  changelog grouped by: Added, Changed, Fixed. Skip chores."
```

Automated PR summaries in CI:

```bash
SUMMARY=$(git diff main..HEAD | makima --print -p "Write a 2-3 sentence \
  summary of this change for a PR description.")
gh pr edit --body "$SUMMARY"
```

Migrate an API across many files. The `</dev/null` keeps each run from reading the rest of the file list:

```bash
grep -rl 'old_api_call' src/ | while read file; do
  makima --print -p "In $file, migrate old_api_call() to new_api_call(). \
    Keep behavior identical." --yolo --allowed-tools Read,Edit </dev/null
done
```

Cost tracking:

```bash
makima --print -p "refactor the database layer" --output-format json | jq '.total_cost_usd'
```
