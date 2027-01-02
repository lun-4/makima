+++
title = "Configuration"
weight = 2
[extra]
group = "Getting Started"
+++

# Configuration

Settings go in `init.lua`, a Lua script that calls `makima.setup()`. Same language as plugins.

Two places, both optional:

- **Global**: `~/.config/makima/init.lua`
- **Project**: `.makima/init.lua` (relative to your working directory)

When both exist, project settings override global ones. Neither file is required.

## Example

```lua
makima.setup({
    ui = {
        splash_animation = true,
        mouse_scroll_lines = 5,
        autocomplete_height = 0.7,
        theme = "tokyonight",
        tool_output_lines = {
            bash = 8,
            read = 5,
        },
    },
    agent = {
        max_output_lines = 3000,
    },
    provider = {
        default_model = "anthropic/claude-sonnet-5-6",
        allowed_models = { "anthropic/*", "openai/gpt-6.1-terra" },
        excluded_models = { "*/*-preview" },
    },

    storage = {
        max_log_files = 5,
    },
    plugins = {
        bash = { timeout_secs = 180 },
        index = { max_file_size_mb = 4 },
    },
})
```

All fields are optional. Typos in field names cause an error right away.

`provider.allowed_models` is a list of glob patterns for qualified `provider/model-id` specs. `*` also matches `/`, so `provider/*` includes nested model IDs. When the list is empty or omitted, every model is allowed. `provider.excluded_models` removes matching models after that, so exclusions always win. A project list replaces the matching global list; omit it to inherit or use `{}` to clear it. The policy applies to selectors, CLI and API model changes, delegation, and `makima models`.

`makima.setup()` can only be called once per init.lua.

## Full Reference

### Top-level

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `always_yolo` | bool | `false` | Start every session with YOLO mode (skip permission prompts, deny rules still apply) |
| `always_automode` | bool | `false` | Start every session with bash auto mode (classify every bash command) |
| `always_fast` | bool | `false` | Start every session with fast mode on models that offer it, ignored elsewhere |
| `always_workflow` | bool | `false` | Start every session with workflow mode (task tools callable inside code_execution) |
| `always_thinking` | bool \| string | `false` | Start every session with extended thinking (true/"adaptive", "off", an effort level ("minimal" to "max"), or a token budget). The thinking setting last chosen for the main agent, saved as the default for new sessions, wins over it |

### `ui`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `splash_animation` | bool | `true` | - | Show splash animation on startup |
| `scrollbar` | bool | `true` | - | Show a draggable vertical scrollbar in scrollable areas |
| `inline_images` | bool | `true` | - | Render inline images in terminals with graphics support (Kitty graphics and tmux passthrough are detected automatically without manual multiplexer flags), and the images of the prompt as thumbnails above its text, falling back to an [image] line and to chips when off |
| `copy_markdown` | bool | `true` | - | Copy messages as Markdown when selecting them with the mouse. When off, the text is copied as it is drawn |
| `powerline_arrows` | bool | `true` | - | End message and tool labels in a Powerline arrow, which needs a Nerd Font or a terminal that draws the glyph itself. When off, they end in a plain `>` |
| `notifications` | string | `auto` | - | Terminal notification method: auto, osc9, bell, or off |
| `flash_duration_ms` | u64 | `1500` | - | How long host notices stay up, and the double-Esc window (ms) |
| `typewriter_ms_per_char` | u64 | `4` | - | Typewriter effect speed (ms/char) |
| `mouse_scroll_lines` | u32 | `3` | 1 | Lines per mouse wheel scroll |
| `max_input_lines` | u32 | `20` | 1 | Maximum visible input lines |
| `autocomplete_height` | number | `0.7` | - | Fraction of terminal height used for slash command-argument suggestions; must be finite and in (0, 1] |
| `thinking_lines` | integer | `3` | - | Thinking display: -1 shows all lines, 0 shows only the header, and positive values show that many trailing rows. Legacy show_thinking values true and false map to -1 and 0; do not set both keys |
| `clock_format` | String | `system` | - | Clock format for timestamps: "12h", "24h", or "system" (follow the OS preference, 24h when unknown) |

### `ui.theme`

Name of the color theme to load at startup, overriding the theme you last picked interactively. If unset, Makima keeps your last selection (the built-in default on first run). An unknown name is ignored with a warning.

Available themes: `ayu_dark`, `ayu_light`, `ayu_mirage`, `carbonfox`, `catppuccin_frappe`, `catppuccin_latte`, `catppuccin_macchiato`, `catppuccin_mocha`, `dark_daltonized`, `dracula`, `everforest_dark`, `fleet_dark`, `github_dark`, `gruvbox`, `gruvbox_light`, `kanagawa`, `kanagawa_ink`, `kanagawa_plum`, `makima`, `material_darker`, `monokai_pro`, `night_owl`, `nightfox`, `nord`, `onedark`, `rose_pine`, `rose_pine_dawn`, `rose_pine_midnight`, `rose_pine_moon`, `solarized_dark`, `solarized_light`, `tokyonight`, `vscode_dark_plus`, `zenburn`.

You can add your own themes too. Drop a `<name>.toml` file into `themes/` inside your Makima config directory, for example `~/.config/makima/themes/`. If it reuses a built-in name, yours wins.

Themes use 24-bit colors, but not every terminal can show them. Makima checks the environment, terminfo, and the terminal itself, and when truecolor is missing it quietly falls back to the closest of the 256 classic terminal colors. If detection gets it wrong, set `MAKIMA_TRUECOLOR=1` to force truecolor or `MAKIMA_TRUECOLOR=0` to force the fallback.

A theme TOML file can define optional `italic` and `bold_italic` keys inside its `[ui]` table. These are theme styles, not fields in the `ui` table passed to `makima.setup()`. Without `[ui].italic`, Markdown italics use the foreground from the `markup.italic` syntax scope. An explicit `[ui].italic` takes precedence. Makima adds the italic modifier in either case.

Without `[ui].bold_italic`, bold italics preserve the resolved bold style, including its colors and modifiers, and add italic. An explicit `[ui].bold_italic` takes precedence and receives both bold and italic modifiers, even when it only specifies a color.

```toml
[ui]
italic = { fg = "yellow" }
bold_italic = { fg = "orange" }
```

The input caret uses `cursor` when the terminal has focus and `cursor_unfocused` when focus is lost. `cursor_unfocused` defaults to `cursor`, so themes only need it when the two should differ. Terminals that do not report focus events keep the focused caret. A theme without a `cursor` entry keeps a reversed caret.

Theme files can also carry an optional `[completion]` table that recolors the `@` reference popup per candidate kind. Each key takes the same style definition as other UI styles: `fg` and `bg` (a palette color name or a `#rrggbb` value) plus a `modifiers` array (`"bold"`, `"italic"`, `"underlined"`).

| Key | Meaning | Falls back to |
|---|---|---|
| `file` | File and directory candidates | `accent` |
| `skill` | Skill references | `accent` |
| `subagent` | Subagent references | `accent` |
| `model` | Model references | `accent` |

Kinds registered by your own completion sources (via `makima.api.register_completion_source`) fall back to the plain item style until your theme defines them.

### `ui.tool_output_lines`

How many lines of output to show per tool in the UI. All values are `usize` with a minimum of 1.

| Field | Default |
|-------|---------|
| `bash` | 5 |
| `code_execution` | 5 |
| `task_spawn` | 5 |
| `index` | 3 |
| `grep` | 3 |
| `read` | 3 |
| `write` | 7 |
| `web` | 3 |
| `other` | 3 |

### `ui.bell`

Ring the terminal bell (`\x07`) on these events. All values are `bool`, defaulting to `true`. Disable any of them to silence just that event.

| Field | Default |
|-------|---------|
| `turn_complete` | true |
| `ask` | true |
| `permission` | true |

### `agent`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_output_bytes` | usize | `51200` | 1024 | Max tool output size (bytes) |
| `max_output_lines` | usize | `2000` | 10 | Max tool output lines |
| `max_line_bytes` | usize | `1000` | 80 | Max bytes of one line shown by read and grep; longer lines are cut, and write and edit_lines refuse to alter them |
| `max_nested_output_bytes` | usize | `1048576` | - | Max input and output (bytes) a session saves of the calls that one tool call makes, as in batch and code_execution. Past it, their rows stay and their bodies are not saved |
| `max_continuation_turns` | u32 | `3` | 1 | Max automatic continuation turns |
| `max_turn_output` | u32 | `32768` | 1024 | Output tokens one turn asks for, raised where an effort level needs the room and capped by the model's own limit |
| `max_concurrent_agent_turns` | usize | `16` | 1 | Max agent turns running concurrently. When all are in use, the waiting agent closest to the main agent goes next. One temporary agent started by a command, such as `/btw`, may run beside them |
| `max_agent_depth` | usize | `4` | 1 | Max nesting depth for durable child agents; temporary helpers nest within the live temporary cap instead |
| `max_children_per_agent` | usize | `16` | 1 | Max direct children with outstanding work; temporary helpers work on their creator's slot |
| `max_active_agents` | usize | `64` | 1 | Max agents with outstanding work in one outer session, and max live temporary agents; temporary helpers work on their creator's slot |
| `max_retained_agents` | usize | `1024` | 1 | Max non-retired durable agent identities in one outer session; imported legacy and temporary agents are exempt |
| `compaction_buffer` | u32 \| string | `20%` | - | Context reserved for compaction: token count or percent of the context window (e.g. "20%") |
| `compaction_instructions` | String | `none` | - | Extra instructions appended to the compaction summary prompt |
| `post_compaction_instructions` | String | `none` | - | Extra instructions the agent receives after any compaction (e.g. re-read plan.md) |
| `compaction_strategy` | String | `summary` | - | Compaction strategy new agents use, by its `makima.compaction` name: `summary`, `instruct`, `auto` or a plugin's. A child inherits its parent's choice and a resumed agent keeps its saved one |
| `identity_name` | String | `makima` | - | Name the agent gives itself in the default identity prompt (a plugin's identity slot replaces that text whole). The default assistant label shows it lowercased |
| `stale_read_check` | bool | `true` | - | Require re-reading a file that changed on disk before editing it |
| `rtk` | bool | `true` | - | Rewrite bash commands with [rtk](https://github.com/rtk-ai/rtk) when it is installed |
| `shell` | string | `auto` | - | Windows shell for the bash tool: auto (Git Bash when Git for Windows is installed, else cmd), cmd, powershell, or the path of an executable; Unix ignores it |
| `background_wait_timeout_secs` | u64 | `600` | - | Seconds a headless run (`--print`, SDK mode, ACP) waits for background calls while no agent runs a turn, before it interrupts them and exits; 0 waits without a limit |

### `provider`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `default_model` | String | `none` | - | Default model identifier, as `provider/model` |
| `allowed_models` | string[] | `[]` | - | Glob patterns for permitted qualified model specs; empty permits all models |
| `excluded_models` | string[] | `[]` | - | Glob patterns for excluded qualified model specs; exclusions take precedence |
| `connect_timeout_secs` | u64 | `10` | 1 | HTTP connect timeout (seconds) |
| `low_speed_timeout_secs` | u64 | `120` | 1 | Low speed timeout (seconds with less than 1 byte received) |
| `stream_timeout_secs` | u64 | `300` | 10 | Streaming response timeout (seconds) |
| `retry_base_ms` | u64 | `2000` | 1 | Base delay between retries (milliseconds, grows per attempt) |
| `retry_max_ms` | u64 | `60000` | 1 | Cap on the guessed retry backoff (milliseconds) |
| `max_retries` | u32 | `5` | - | Max retries on a rate limit the server sent no Retry-After for, 0 to never retry them |
| `max_timeout_retries` | u32 | `10` | - | Max retries on stream timeouts |

### `storage`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_log_bytes_mb` | u64 | `200` | 1 | Max total log size (MB) |
| `max_log_files` | u32 | `10` | 1 | Max number of log files to keep |
| `input_history_size` | usize | `100` | 10 | Number of input history entries to retain |

### `net`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `allowed_private_hosts` | string[] | `[]` | Hosts allowed to resolve to a private or loopback address, as `host`, `host:port`, or a CIDR range. Plain `http://` is kept for them instead of being upgraded to `https://` |

`makima.net.request` refuses private, loopback and metadata addresses, because the model picks the URLs. List a host here to let it through. Providers use `makima.net.send`, which has no such guard, so a local model server needs no entry:

```lua
makima.setup({
    net = {
        allowed_private_hosts = { "localhost:8080", "nas.lan", "10.0.0.0/8" },
    },
})
```

An entry with no port covers every port. A name you list is allowed whatever it resolves to. A name you did not list stays blocked when DNS lands it on a private address, unless that address falls in a range you allowed, so keep ranges as small as the service needs. Every redirect hop is checked against the same list. [Permissions](/docs/permissions/#network-addresses) covers what the guard protects.

### `trust`

Answers the folder trust question in advance. Read from the global `~/.config/makima/init.lua` only, since a project file that could set it would be trusting itself:

```lua
makima.setup({
    trust = {
        paths = { "~/src/me/*", "/workspace" },
        prompt = false,
    },
})
```

`paths` is a list of globs matched against the project root, empty by default. `prompt` is a bool, `true` by default. Setting it to `false` drops the startup card and leaves the folder restricted unless a `paths` entry matches. [Folder Trust](/docs/folder-trust/#trust-policy) covers glob syntax and which run modes apply the policy.

## Plugins

The `plugins` table turns plugins on or off and passes options to them. All bundled plugins are on by default, except the ones that are marked as off below. Set `enabled = false` to turn one off, and `enabled = true` to turn one of these on.

A plugin that is off never loads, so its tool name is free for one of your own plugins to take. Permission rules are keyed by the tool name alone, and names such as `bash`, `write`, and `task_spawn` already have rules in makima. A plugin that takes one of them inherits those rules, together with any "always allow" you saved. Makima warns you at load when this happens.

Each plugin checks its own options at startup. A typo, a wrong type, or an unknown plugin name gives you a clear error right away.

The edit plugin's extra tools are options too: `plugins.edit = { multiedit = false, edit_lines = true }`. The old `tools` table is gone. If your config still uses it, Makima stops at startup and shows you the new form.

The `keep_awake` plugin stops the system from sleeping while agents work, from the thirtieth second of a turn until the last agent rests. A session that waits for you does not count, as long as the makima TUI shows it: a ukai thread that asks with no makima open keeps the machine awake until its agents rest. It is on like the others, and `keep_awake = { enabled = false }` lets the machine sleep as before.

This table is for bundled plugins only. Your own plugins go in `~/.config/makima/lua/`, see [Plugins](/docs/plugins/).

```lua
makima.setup({
    plugins = {
        bash = { timeout_secs = 180 },
        websearch = { enabled = false },
        keep_awake = { enabled = false },
    },
})
```

### `plugins.bash`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `auto_mode` | boolean | `false` | - | Classify every bash command before executing it (accept/deny with reason). |
| `auto_model` | string | - | - | Model for the bash auto-mode classifier, as `provider/model-id`. Unset: inherits the current session model. |
| `auto_timeout_secs` | integer | `30` | 5 | Stop the auto-mode classifier after this many seconds and fall back to normal permission handling. |
| `background_on_timeout` | boolean | `false` | - | Move a command that hits its timeout to the background instead of killing it. |
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |
| `rtk_path` | string | `"rtk"` | - | Executable used for `agent.rtk` command rewrites. |
| `timeout_secs` | integer | `120` | 5 | Kill the command after this many seconds of execution. Approval time is excluded. A call's `timeout` param overrides it. |

### `plugins.checks`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `command` | string | - | - | Shell command to run in the working directory after the agent changes a file there. A nonzero exit code is a failure. Unset: no checks. |
| `extensions` | string | `""` | - | Run it only after changes to files with one of these extensions, separated by commas, like `rs,toml`. Empty: any file. |
| `timeout_secs` | integer | `300` | 1 | Stop the command after this many seconds. A check that was stopped says nothing. |

### `plugins.code_execution`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_memory_mb` | integer | `50` | 10 | Memory limit for the Python sandbox (MB). |
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |
| `timeout_secs` | integer | `30` | 5 | Script execution time budget in seconds; waiting on tool calls does not count. A call's `timeout` param overrides it. |

### `plugins.edit`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `edit_lines` | boolean | `true` | - | Provide the `edit_lines` tool. |
| `insert_lines` | boolean | `false` | - | Provide the opt-in `insert_lines` tool. |
| `multiedit` | boolean | `true` | - | Provide the `multiedit` tool. |

### `plugins.glob`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |
| `search_result_limit` | integer | `100` | 10 | Max files returned per search in compact mode. |

### `plugins.grep`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |
| `search_result_limit` | integer | `100` | 10 | Max match groups per search in compact mode. A call's `limit` param overrides it. |

### `plugins.index`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_file_size_mb` | integer | `2` | 1 | Refuse to index files larger than this many MB. |

### `plugins.inherit`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `mcp` | boolean | `false` | - | At startup, connect the MCP servers other coding agents have in your home directory. |
| `memories` | boolean | `false` | - | At launch, import the memories Claude Code and oh-my-pi keep for this project. |
| `rules` | boolean | `false` | - | Add the global instruction files of other coding agents to the system prompt. |
| `sessions` | boolean | `false` | - | At launch, import this project's conversations from other coding agents. |
| `skills` | boolean | `true` | - | Offer the skills of other coding agents (oh-my-pi, Codex, Copilot, Cursor, opencode, Claude Code) and Claude Code's commands. Makima's own skills are read either way and win on a name. |

### `plugins.keep_awake`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `display` | boolean | `false` | - | Keep the screen on too while agents work. A Linux desktop may blank it all the same. |

### `plugins.read`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |

### `plugins.redact`

Off by default.

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `extra_names` | string | `""` | - | Names of environment variables whose values are secrets too, separated by commas. |

### `plugins.skill`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `plugin_dev` | boolean | `true` | - | Offer the builtin makima-plugin-dev skill for writing makima plugins. |
| `skill_creator` | boolean | `true` | - | Offer the builtin skill-creator skill for writing and testing skills. |

### `plugins.splashes`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `splash` | string | - | - | Splash to select at startup, e.g. 'aurora' or 'default'. Wins over the persisted selection, re-wins on every boot, and updates the persisted selection to its value. |

### `plugins.task`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `allow_model` | boolean | `true` | - | Expose a `model` input that overrides the subagent model. Only disable if you do not trust callers to pick an exact model themselves. |

### `plugins.toasts`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `timeout_ms` | integer | `4000` | 0 | How long an info or warn notice that sets no timeout_ms stays open, in milliseconds. 0 keeps it open. |

### `plugins.webfetch`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |
| `max_response_bytes` | integer | `5242880` | 1024 | Stop reading a response after this many bytes. |

### `plugins.websearch`

| Field | Type | Default | Min | Description |
|-------|------|---------|-----|-------------|
| `max_output_bytes` | integer | - | - | Override `agent.max_output_bytes` for this tool's model output. |
| `max_output_lines` | integer | - | - | Override `agent.max_output_lines` for this tool's model output. |
| `max_response_bytes` | integer | `5242880` | 1024 | Stop reading a response after this many bytes. |
| `provider` | string | `"exa"` | - | Search backend: "exa" (default) or "youcom" (You.com MCP). |

## Validation

If a value is below its minimum, Makima shows a `ConfigError` with the field name, value, and minimum.

## Directory layout

Makima follows platform directory conventions. On Linux and macOS that is XDG. On Windows, config, data, state, and logs all live under Roaming AppData (Windows has no separate state dir in this layout).

| Purpose | Linux / macOS | Windows |
|---------|---------------|---------|
| Config | `~/.config/makima/` | `%APPDATA%\makima\` |
| Data | `~/.local/share/makima/` | `%APPDATA%\makima\` |
| State | `~/.local/state/makima/` | `%APPDATA%\makima\` |
| Logs | `~/.local/logs/makima/` | `%APPDATA%\makima\` |
| Cache | `~/.cache/makima/` | `%LOCALAPPDATA%\makima\` |

Config holds `init.lua`, `permissions.toml`, `mcp.toml`, `providers.toml`, and `commands/`. State holds `makima.db` (sessions, model-tier overrides, trusted folders, and other small settings; see [Storage](/docs/storage/)), provider credentials (`auth/<provider>.json`, readable only by you), memories, and plans. Cache holds the provider catalog (`models-dev/`). The install script puts the binary under `%LOCALAPPDATA%\makima` on Windows; that is separate from these runtime dirs.

## Personal Instructions

On top of the project instruction files Makima loads from the git root down to the cwd (`AGENTS.md`, `CLAUDE.md`, and friends; see [Context](/docs/context/#instruction-files)), you can add:

- `AGENTS.local.md` in any of those project directories for per-directory preferences (gitignored)
- `~/.config/makima/AGENTS.md` for preferences that apply to all projects

All of these are added to the system prompt at the start of every session.

## Memory

The `memory` tool and `/memory` command store small Markdown notes under the state directory, scoped per project:

`…/state/makima/projects/<project-id>/memories/`

(Linux/macOS: `~/.local/state/makima/…`; Windows: `%APPDATA%\makima\…`). Use them for non-obvious gotchas and decisions that should survive across sessions. They are separate from skills and from `AGENTS.md`.

Related pages: [Skills](/docs/skills/), [CLI](/docs/cli/), [Providers](/docs/providers/#providers-toml).
