+++
title = "MCP"
weight = 7
[extra]
group = "Reference"
+++

# MCP (Model Context Protocol)

Makima connects to external tool servers over MCP. Both **stdio** and **HTTP** transports are supported.

## Configuration

Add servers under `[mcp.*]` in your MCP config:

- **Global**: `~/.config/makima/mcp.toml`
- **Project**: `.makima/mcp.toml` (project config wins when both set a value)

Servers your other coding agents already have can connect too, see [Inherited servers](#inherited-servers).

### Stdio

```toml
[mcp.filesystem]
command = ["npx", "-y", "@modelcontextprotocol/server-filesystem", "/tmp"]

[mcp.github]
command = ["gh", "mcp-server"]
environment = { GITHUB_TOKEN = "ghp_xxxx" }
timeout = 10000
enabled = false
```

### HTTP

```toml
[mcp.analytics]
url = "https://mcp.example.com/mcp"
headers = { Authorization = "Bearer tok123" }
```

Some HTTP servers need OAuth but have no dynamic client registration. For those, give Makima a static client:

```toml
[mcp.acme]
url = "https://mcp.acme.example.com/mcp"
oauth = { client_id = "acme-client", client_secret = "s3cret", callback_port = 3118, callback_path = "/callback", callback_hostname = "localhost" }
```

### All options

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `command` | array | | Stdio: program + args |
| `url` | string | | HTTP: server URL |
| `environment` | map | | Stdio only |
| `headers` | map | | HTTP only |
| `oauth` | table | | HTTP only: static client (`client_id`, optional `client_secret`, optional `callback_port`, optional `callback_path`, optional `callback_hostname`) |
| `timeout` | u64 | 30000 | Milliseconds (1-300000) |
| `enabled` | bool | true | |
| `always_load` | bool | false | Skip tool search, load all tools upfront |

Set `command` for stdio, `url` for HTTP. Pick one.

One option lives at the top level of `mcp.toml`, outside any server:

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `defer_tools` | usize | 10 | Defer tools only when more than this many exist |

`environment` and `headers` values can hold `${VAR}`, or `${VAR:-default}` for a variable that may be unset.

### Inherited servers

Turn on `mcp` in [`plugins.inherit`](/docs/inherit/#what-you-can-take), which is off by default, and at startup Makima also reads the MCP servers in your home directory that belong to Claude Code, Cursor, Windsurf, Gemini CLI, Codex, Copilot CLI, Cline, opencode and oh-my-pi. It reads their files in place and never writes to them, so a server you add over there shows up here on the next start.

- A server in `mcp.toml` wins over an inherited one with the same name.
- Turning an inherited server off in `/mcp` saves `[inherited.<name>]` with `enabled = false` in your global `mcp.toml`. Do that for one you do not need here: your first message [waits](#startup) for these servers like for any other.
- One that needs a login waits for `makima mcp auth <name>`. It does not open your browser by itself.
- Servers that use the old SSE transport are left out.
- A server the other agent turned off stays off: `disabled` or `enabled = false` in its entry, Claude Code's `/mcp` for this project, and Gemini CLI's `mcp.excluded`, `mcp.allowed` and `gemini mcp disable`.
- Files inside a repository, like `.mcp.json`, are not read: they can start processes, and nobody asked you about them. Add one that you trust to `mcp.toml` yourself.

## Startup

Servers start with the session, all at the same time. You can type right away. Your first message waits until every enabled server has connected or failed, so the first request already has all their tools. Subagents and forks wait the same way. Cancel the turn to end the wait. What you wrote stays in the conversation, so the model still knows it when you go on.

A server that fails or needs a login does not hold up the message any longer. Its tools are missing until it connects.

`timeout` limits each step of a connection, not the whole connection. A stdio server has three steps and an HTTP server four. With the default of 30 seconds, a server that never answers holds up the first message for 30 seconds. One that is slow at every step can take 90 seconds over stdio and 120 over HTTP, and an OAuth token refresh adds to that. Give a slow server a lower `timeout`, or turn it off with `enabled = false`.

Later messages do not wait. If you turn a server on or reconnect it, a message you send before it is ready goes out without its tools. Makima then tells both you and the model.

## Tool search

Every tool definition a server exposes costs context window space, on every request. Take Datadog's MCP server: with all toolsets on it ships over 100 tools, when a task often needs three.

So Makima, like Claude Code, defers MCP tools by default. The model sees one small `tool_search` tool that lists the deferred names, searches when it actually needs something, and the matches stay loaded for the rest of the session. Resume a session and the tools it was using come back. Subagents keep their own loads, so their searches don't bloat your main conversation.

```
server ships 117 tool definitions
        │
  more than defer_tools (10)?
   │ no          │ yes
   ▼             ▼
   all load      context gets one small tool: tool_search
   upfront       │
                 │  model: tool_search("logs")
                 ▼
                 3 matches load, stay for the session
                 114 definitions never enter context
```

You don't configure anything for this. Add the server as usual:

```toml
[mcp.datadog]
url = "https://mcp.datadoghq.com/api/unstable/mcp-server/mcp?toolsets=all"
```

Ask about an incident, and the model searches for something like `datadog logs`, gets back the few matching tools, and the other hundred definitions never enter the conversation.

With 10 or fewer tools across all your servers there is no search step: at that size, searching costs more than it saves, so everything loads upfront. The top-level `defer_tools` key moves that line:

```toml
defer_tools = 30

[mcp.github]
url = "https://api.githubcopilot.com/mcp/"
```

Set it to 0 to always defer, or above your tool count to never defer.

If one server should skip the search step entirely, opt it out:

```toml
[mcp.linear]
command = ["linear-mcp-server"]
always_load = true
```

Good for small servers you rely on every turn. On a big server it defeats the point: every definition is back in your context on every request.

## Naming and namespacing

Server names are ASCII alphanumeric, hyphens ok (no dots). Tools get prefixed with their server name: a `read` tool on the `filesystem` server becomes `filesystem__read`. Because of this, `__` is reserved and names can't collide with built-in tools. A server can be named `mcp`, but then a name that starts with `mcp__` has two meanings in [`--disallowed-tools`](/docs/cli/#tool-name-lists), and you have to write it with a dot.

Use the same name in [hooks](/docs/hooks/#tool-slots) and in the tool list of a [mode](/docs/modes/). A call that says `filesystem.read` is a call of the same tool, so hooks, permission rules and tool lists treat it alike. On the screen and in the events of a call, the tool is written `filesystem.read`.

Permission rules for MCP tools use the same nested form under `[mcp.<server>]` in `permissions.toml`. See [Permissions](/docs/permissions/#mcp-tool-permissions).

## Runtime toggling

Open the MCP picker with `/mcp`. Turn servers on or off there; changes save back to your config (project or global, depending on which file defined the server, and always global for an [inherited](#inherited-servers) one). They hold at once in every session of this makima, which share one set of servers. A thread of the ukai daemon has its own set, so there they hold in that thread alone. What is open elsewhere keeps what it has until you `/reload` or open it again.

## Status

| Status | Meaning |
|--------|---------|
| Connecting | Waiting for the server to come up |
| Running | Tools available |
| Disabled | Off in config or toggled off in UI |
| Failed | Error shown in UI |
| NeedsAuth | Waiting for OAuth (see below) |

If one server fails, the rest still work.

## OAuth

Some HTTP servers need auth. When that happens, Makima opens your browser to log in. Other servers keep working while you authenticate. Tokens refresh on their own. If you change the server URL, you log in again.

```bash
makima mcp auth <server-name>     # manually trigger auth
makima mcp logout <server-name>   # remove stored tokens
```

Servers without dynamic client registration need a client you registered yourself (e.g. your own app on their platform). Add it to the server config so the auth flow uses it instead of trying to register:

| Field | Type | Notes |
|-------|------|-------|
| `client_id` | string | Client id of your registered app |
| `client_secret` | string | Optional, for confidential clients |
| `callback_port` | u16 | Optional, pins the loopback port so the redirect URI can be pre-registered |
| `callback_path` | string | Optional, loopback path of the redirect URI (default `/mcp/oauth/callback`) |
| `callback_hostname` | string | Optional, loopback hostname of the redirect URI (default `127.0.0.1`) |

Set `callback_port` when the server only accepts exact redirect URIs. Otherwise Makima falls back to its default port, then to any free port, so the redirect URI changes between runs. Set `callback_path` when the server registered a different path (e.g. `/callback`). Set `callback_hostname` to `localhost` when the server registered the name form instead of the IP (the listener still binds to 127.0.0.1).

### Headless machines

On a machine without a browser (say, a dev server over SSH), run `makima mcp auth <server-name>`. Makima prints the login URL. Open it on your laptop and log in. The browser lands on a `http://127.0.0.1:19876/...` page that fails to load. Copy that full URL from the address bar and paste it into the terminal to finish the login.

## Prompts

MCP servers can expose prompts (reusable message templates). Makima shows them as slash commands in the command palette: `/server:prompt-name`. Type `/` to filter. A prompt joins the list once its server is ready and leaves it when the server is turned off. If you send one before that, Makima tells you what is wrong with the server.

```
/github:create-pr           # no arguments
/analytics:report monthly   # one argument
/review:code src tests      # multiple, positional
```

Skip a required argument and Makima shows a usage hint. Prompts are fetched at startup and on reconnect, so new ones need a restart. Only text content is supported.
