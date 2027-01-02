+++
title = "ACP"
weight = 22
[extra]
group = "Guides"
+++

# ACP (Agent Client Protocol)

Run Makima inside your editor. `makima acp` starts an [ACP](https://agentclientprotocol.com/) server over stdio, so any ACP-capable editor (like [Zed](https://zed.dev/)) can drive Makima as its coding agent.

```bash
makima acp
```

## Zed setup

Add Makima as a custom agent in Zed's `settings.json`:

```json
"agent_servers": {
  "Makima": {
    "default_config_options": {
      "model": "deepseek/deepseek-v4-flash"
    },
    "type": "custom",
    "command": "makima",
    "args": ["acp"],
    "env": {}
  }
}
```

The `model` value is a `provider/model-id` spec, same format as `makima --model`.

## What works

- Sessions persist. Loading a session sends its saved conversation to the editor, with the titles, file locations and diffs of its tool calls. A thread you opened but never prompted is not saved, so it loads empty. A session that never existed or was deleted does not load. A session that is open in another terminal cannot be loaded.
- Session options include Model, Thinking, YOLO, Fast, Workflow, and available plugin options such as Bash auto mode. New and loaded sessions return the complete ordered option list. Option updates also contain the complete list. Thinking lists the levels the current model has, plus the one you chose when the model lacks it, so its values change with the model.
- `session/new` starts on the saved default model (unless `makima acp -m` named one) and the saved thinking level; see [Default model](/docs/quick-start/#default-model-optional). Changing the main agent's model or thinking saves them for the next session.
- Model switching uses the editor's model selector. It lists the providers you are logged in to; [`makima auth status`](/docs/cli/#makima-auth) shows the rest. Every new session checks your logins again. A check that takes longer than half a second, and models that providers such as OpenRouter discover in the background, arrive as an option update. A model change and any required Fast disablement appear as one update.
- Modes switch between build mode and plan mode. Build mode has full tool access. Plan mode limits writes to the plan file.
- Tool permission prompts appear in the editor. The user can allow or reject the operation once or always. When a call stops waiting for the answer, for example because its agent closed, Makima cancels the request with `$/cancel_request`.
- The `question` tool becomes an ACP elicitation form. Its last field is optional and takes feedback on the form as a whole. If the client does not support elicitation, Makima removes the tool and the model asks in plain text.
- Tool calls appear as they start, run and end. So do the calls that `batch` and `code_execution` make. Each message about such a call names the one that made it in `_meta.makima.parentToolCallId`, for a client that shows calls as a tree. A script gets all of what such a call returns, and the editor gets it cut to `agent.max_output_lines` and `agent.max_output_bytes`. The calls of subagents are not sent, except to ask for a permission.
- Prompts can include images and editor-attached files.
- The first prompt waits for the session's MCP servers, so the model has their tools from the start. `session/cancel` ends the wait. See [MCP startup](/docs/mcp/#startup).
- `session/load` replays the conversation. A message that still waited when Makima stopped follows once its turn starts. If that turn cannot run, the editor gets the reason as a message.
- The editor receives the target-scoped command list. The list updates when plugin or MCP registrations change. An available leading slash command runs before model input. Unknown and unavailable slash-prefixed text is rejected with an error. Prefix a literal message that starts with `/` with another slash to send it as text: `//lmao` sends `/lmao`. Agent-turn commands preserve images and text resources. Local commands reject non-text content.
- A `session/prompt` sent while a turn runs can [join that turn](/docs/agent-work/#messages-and-turns). Joined prompts resolve with the same stop reason. If a prompt cannot join, it resolves with its own turn. While `/compact` runs, ACP rejects new prompts.
- `/compact` reports a `Compact context` tool call and saves the compacted model history before it reports success.
- `/btw` can run during an active turn. ACP shows the answer as a completed tool call as soon as the side question finishes. Prompts can still join the active turn. See [Isolated questions](/docs/agent-work/#isolated-questions).
- `/cd` reports the canonical working directory as an agent message. Later relative tool locations use that directory.
- `/reload-context` reloads the session's recorded context and can run from any agent. Normal resume keeps the recorded context. See [Recorded context](/docs/context/#recorded-context).

ACP maps the target-scoped central registry to ACP command metadata. Commands that require TUI capabilities are omitted from ACP's advertised command list. Invoking an unavailable command returns an error; to send it as a literal prompt, escape the leading slash (`//help` sends `/help`). ACP hides `/new` and `/clear` because the ACP client owns session creation through `session/new`. A typed `/new` or `/clear` resolves locally and returns guidance to use `session/new`; it does not invoke model inference, reset model history, or mutate the active session. Custom Markdown commands, MCP prompts, and portable Lua commands use the same registry and collision rules as the TUI. See [Commands](/docs/commands/).

Loaded ACP sessions follow the shared [persistence and resume rules](/docs/agent-work/#persistence-and-resume).

Rewind is not available over ACP. See [Rewind](/docs/agent-work/#rewind).

ACP cannot remove messages from the editor's visible transcript or change the editor's displayed session directory. `/compact` changes only the model context. `/cd` changes Makima's canonical working directory and reports it in the transcript, but the editor can continue to display its original directory field.

Authentication, providers, and permissions come from your normal Makima config. Set up [providers](/docs/providers/) first and ACP sessions just work.

```bash
makima acp
makima acp -m anthropic/claude-sonnet-5-6
makima acp --yolo
makima --no-jit acp
```

`makima acp` only takes `-m` / `--model`, `--yolo` and `--automode` as subcommand flags. Global flags like `--no-jit` must come before the subcommand (`makima --no-jit acp`, not `makima acp --no-jit`). The tool flags apply to every ACP session: `makima --allowed-tools read,grep acp`.

When the client closes stdin, the prompt still running finishes and gets its response, and subagents and [background calls](/docs/agent-work/#background-calls) still working finish too, along with the turns their results start, then the server exits. The server stops waiting for background calls once no agent has run a turn for a while, as [Headless](/docs/headless/#waiting-for-background-calls) describes. It also stops waiting once the client no longer reads its output, which it notices the next time it writes. On Linux it notices at once, at any time, and [stops as after `SIGHUP`](/docs/cli/#stopping-makima-from-outside). Permission requests and questions that come after that are refused, since the client can no longer answer them. Send `session/cancel` first to stop the prompt instead.

A session open in another terminal is locked by it: loading fails until that instance exits, which releases the lock automatically (or a few seconds after it crashes).
