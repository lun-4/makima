+++
title = "Commands"
weight = 8
[extra]
group = "Reference"
+++

# Commands

Type `/` in the TUI input box to open the command palette. A leading slash command is also recognized in `--print`, SDK stream mode, ACP, and the [web client of ukai](/docs/ukai/#in-a-browser). Command names use exact ASCII-insensitive matching. Unknown and unavailable slash-prefixed text is rejected with an error instead of becoming a prompt. Prefix a literal message that starts with `/` with another slash to send it as text: `//lmao` sends `/lmao`. Text sent programmatically (`Agent:send`, subagent chat) is not parsed as a command. A known available command with invalid arguments returns an error instead of becoming a prompt.

The active registry combines built-ins, custom Markdown commands, MCP prompts, and Lua commands. Lua commands have the highest collision priority, followed by MCP prompts, custom commands, and built-ins. Each frontend advertises its capabilities, and the registry omits commands that require unavailable capabilities. Registrations can change when plugins reload or MCP servers reconnect. The palette and protocol command lists show the current target-scoped winners. Root CLI subcommands such as `makima auth` are separate from slash commands.

## Built-in commands

| Command | Description | Mode | Arguments | Frontends |
|---------|-------------|------|-----------|-----------|
| `/tasks` | Browse and search tasks | none |  | TUI only |
| `/compact` | Summarize and compact conversation history | raw (optional) | [instructions] | all |
| `/new` | Start a new session | none |  | all |
| `/clear` | Alias for `/new` | none |  | all |
| `/help` | Show keybindings | none |  | TUI only |
| `/queue` | Delete or edit messages that wait | none |  | TUI only |
| `/model` | Switch model | typed | [model] [thinking=value] [fast=true\|false] | all |
| `/theme` | Switch color theme | typed | [theme] | TUI only |
| `/mcp` | Configure MCP servers | none |  | TUI only |
| `/login` | Authenticate with an LLM provider | none |  | TUI only |
| `/cd` | Change working directory. Quote paths containing spaces. | typed | [path] | all |
| `/yolo` | Toggle YOLO mode (skip all permission prompts) | none |  | all |
| `/fast` | Toggle fast mode on models that offer it | none |  | all |
| `/workflow` | Toggle workflow mode (task tools callable inside code_execution) | none |  | all |
| `/exit` | Exit the application | none |  | TUI only |
| `/reload` | Reload plugins and config | none |  | TUI only |
| `/reload-context` | Reload the session's recorded context from any agent | none |  | all |
| `/trust` | Trust this folder and load its shared project config | none |  | TUI only |

The portable built-ins are `/compact`, `/reload-context`, `/model`, `/cd`, `/yolo`, `/fast`, and `/workflow`. ACP advertises these built-ins plus custom, MCP, and portable Lua commands. ACP hides `/new` and `/clear`. The ACP client owns session creation through `session/new`. A typed `/new` or `/clear` resolves locally and returns guidance to use `session/new`; it does not invoke model inference or reset model history. Commands that require TUI capabilities are omitted from ACP. Invoking an unavailable command returns an error; to send it as a literal prompt, escape the leading slash (`//help` sends `/help`).

## Bundled plugin commands

Bundled Lua plugins register these commands at startup. Plugin commands have higher collision priority than built-ins, so a bundled plugin can replace a built-in implementation for the targets it supports.

| Command | Description | Mode | Arguments | Frontends |
|---------|-------------|------|-----------|-----------|
| `/automode` | Toggle bash auto mode (classifier gates every bash command) | none |  | all |
| `/btw` | Ask a quick question (tools are never run, no history pollution) | raw (required) | <question> | all |
| `/build` | Switch to build mode (full tool access) | none |  | all |
| `/context` | Show what fills the context window | none |  | TUI only |
| `/diagram` | Draw the Mermaid diagrams of the latest reply that has some | none |  | TUI only |
| `/goal` | Show, set, pause, resume, or clear the root session goal | raw (optional) | [objective] | TUI only |
| `/history` | Browse and reuse earlier prompts | none |  | TUI only |
| `/inherit` | Import rules, skills, MCP servers, memories and conversations left by other coding harnesses | typed | [subcommand] | TUI only |
| `/memory` | View, edit, and delete memory files | none |  | TUI only |
| `/options` | Browse and change session options | none |  | TUI only |
| `/plan` | Switch to plan mode (analyse and write only the plan file) | none |  | all |
| `/rc` | Hand this session to the ukai daemon, or call that off while it waits | raw (optional) | [stop] | TUI only |
| `/rename` | Rename the current session | raw (required) |  | TUI only |
| `/resend` | Send the last request again with the current model and options | none |  | TUI only |
| `/sessions` | Browse and switch sessions | typed | [query] | TUI only |
| `/splash` | Preview and select a splash renderer | typed | [splash] | TUI only |
| `/splash-fps` | Toggle the splash fps overlay: live fps and per-frame render time. | none |  | TUI only |
| `/task-retire` | Retire an accessible quiescent leaf agent, preserving its history and results. | typed | <task_or_agent_id> | all |
| `/thinking` | Set thinking effort (bare opens a selector) | typed | [effort] | all |
| `/usage` | Show provider quota and focused-session token usage | none |  | TUI only |

## Goals

The default-enabled `goal` plugin keeps one objective per terminal session. Run it from the main chat, not a child chat. It is not available in print, the SDK, or ACP.

- **`/goal <objective>`** sets or refines the objective and activates it if there is allowance left. It sends a normal user message announcing the goal, even mid-turn. A refinement keeps the turn counts. At the cap it still announces the change, but does not reactivate the goal.
- **`/goal`** shows the objective, state, current and lifetime counts, and any stop reason without calling the model.
- **`/goal pause`** stops automatic follow-ups without cancelling work or removing messages already queued.
- **`/goal resume`** reactivates a paused, blocked, or capped goal and sends a fresh announcement. It uses the remaining allowance, or grants ten more turns if exhausted. A completed goal cannot be resumed; give it a new objective instead.
- **`/goal clear`** forgets the objective and resets both counts. Like pause, clear does not withdraw queued messages.

Each allowance is ten root turns. A turn counts once if any of its requests offered the `goal` tool, including turns started by normal input or child-result delivery, and turns that fail or are cancelled. Child turns never count. The gold `goal:0/10` badge starts at zero and includes the current turn as soon as the tool is offered. Only settled counts are saved. While the goal is active, it can start another turn when the root is idle and has no higher-priority work or recovery text. A message you send during such a turn joins it: the model sees it with its next request, and the turn still counts once.

The root model reports completion with verification evidence or blocking with evidence of an external dependency. Reports are provisional until that turn finishes normally. Unlike the earlier checker design, no independent model or checker verifies the report. A valid completion on turn ten wins over the cap. Activation changes the tool list on new requests, which can affect provider caching; a request already in flight and its retries keep their original tool list.

Cancelling root work, a terminal turn failure or limit, and entering plan mode pause Goal. Plan mode does not allow setting or resuming it, and leaving plan mode does not restart it. Reopening a session, reloading, or rewinding does not restart an active goal or replay its announcement. The saved objective and counts stay with the original session; a fork starts without a goal.

## Command arguments

Lua commands declare their arguments with `arguments`. Use `arguments = { raw = true }` for an optional unparsed argument string, or add `required = true` to reject empty input. Provide a dense array of typed positional descriptors for decoded values. Each typed argument has a name and one of `string`, `integer`, `enum`, `file`, `directory`, or `model` types. Set `optional = true` only after required arguments, and set `variadic = true` only on the final argument.

Typed command input uses shell-like single or double quotes to keep spaces in one value. Quotes are removed before validation; double-quoted values only escape `\"` and `\\`. Integers are signed decimal values from `-9007199254740991` through `9007199254740991`. Handlers receive the original text in `opts.args`, decoded tokens in `opts.fargs`, and typed values in `opts.values` keyed by argument name.

Completion callbacks receive the typed argument name as `ctx.argument`, its type as `ctx.type`, and successfully parsed preceding values as `ctx.values`. Raw commands receive the original argument text.

`/model` and `/theme` also accept an argument. While you type it, the palette lists the possible values (model specs, theme names), and submitting resolves the argument without opening the picker:

- **`/model <model>`**: a full `provider/id` works even if it is not in the list, which holds the models of the providers you are logged in to. A fragment selects a model if it has exactly one fuzzy match in that list. Zero or multiple matches show a notice and keep the current model. When nothing matches, the notice also names the providers whose login check failed or is still running.
- **`/model [model] [thinking=value] [fast=true|false]`**: the selected agent applies the model, thinking level and fast mode in one change. Omitting the model keeps the current one, so `/model thinking=high` only changes thinking. Any `model` argument accepts options in braces immediately after the model name, as in `/model openai/gpt-5{thinking=high,fast=true}`. Each option may appear once, and unknown options are rejected. Asking for fast mode or thinking on a model without them is rejected; values carried over from the previous model are adjusted to what the new model supports. Completion only suggests the options the named model, or the current one, supports.
- **`/theme <name>`**: the exact name is applied and persisted. A fragment that matches one theme name (like `toky` for `tokyonight`) is resolved the same way; unknown or ambiguous names show a notice and leave the current theme. With no argument, the picker opens and previews each theme as you navigate.

With no model typed yet, `/model` lists the models you switched to before at the top of the palette, the latest first. They include the ones your saved sessions began with. Enter fills in the highlighted model, and a second Enter switches to it. The model picker shows the latest four under `Recent`. Once you type, the closest match comes first and recent use only breaks ties. `@model:`, the model option of an editor over ACP, the web client and the Android app list the models in the same order. A model that `@model:` asks for does not count as a switch. A switch made in another makima, or in another thread of ukai, shows up after that session's next model refresh or login check, and in the new-thread form of ukai within a minute.

## Sessions

Sessions run concurrently. `/new` ends the session in its tab and starts a fresh one there, unless the ukai daemon runs the old one: that goes on. To keep the old one working, open the new one with `Ctrl+N` in `/sessions`. That list shows the live status of each (working, needs input, idle), so you can jump between them. The picker lists this directory's sessions; a session open in another terminal is greyed out and cannot be opened from here, but one that the ukai daemon of this machine runs opens as a tab of its thread. When a background session finishes or needs input, Makima shows a toast. `/rename` renames the current session; in the session picker, `Ctrl+N` / `Ctrl+R` / `Ctrl+D` create, rename, and delete. Deleting the current session moves you to another one and keeps the picker open.

`/rc` hands the session to the ukai daemon of this machine, where it goes on after you quit makima. See [Hand a session to the daemon](/docs/ukai/#hand-a-session-to-the-daemon-with-rc).

All open sessions run in the one process of makima, and share its plugins and MCP servers. They end with it: when you quit or close the terminal, running turns are cancelled, and the sessions are saved and free to resume.

All sessions, new ones too, use the config that makima has loaded. They see a change after `/reload`.

## Prompt history

`/history`, or `Ctrl+R`, lists the prompts you sent before, newest first, from every session and directory. Type to filter: the whole prompt is searched, not only the line on screen. `Ctrl+R` goes to the next older match, and `Enter` puts the prompt in the input so you can edit it before you send it. From there the arrow keys go on to the prompts around it, and your draft comes back after the newest one. `Alt+Z` takes back one step at a time, so right after `Enter` it returns your draft. `Alt+P` and `Alt+N` move by one prompt without the list.

`Ctrl+D` twice deletes a prompt from the history. `input_history_size` sets how many prompts are kept, see [Configuration](/docs/configuration/#storage). Prompts from before Makima 0.7 show no age, because the time was not saved.

A delete tidies the list, but it does not wipe the text. These can still have it:

- the session where you sent the prompt
- another Makima that is already running: the arrow keys there reach the prompt until you close it or pick a prompt from its own list
- `makima.db`, in space that is free but not overwritten yet
- the [archive](/docs/storage/#free-the-archive), if the prompt is from before Makima 0.7

If you sent a password or a key by accident, the model provider has it too. Replace it with a new one.

## Modes and toggles

- **`/yolo`**: skip permission prompts for this session (deny rules still apply). Config: `always_yolo = true`.
- **`/thinking`**: bare opens the selector; an optional setting applies it. On the main agent it also becomes the default for new sessions, even when that level was already set, and a notice says when that save is under way, done, pending (another process holds the save, so it is retried) or failed; on a subagent it applies only there. The selector offers the levels the model has and says what each one is sent as; completion, also of `thinking=` in `/model`, offers the same levels. A level the model lacks, like one kept from another model, goes out as the closest one it has. Higher levels cost more, because thinking is billed as output: `xhigh` and `max`, which Claude 4.7 and later also take, use noticeably more tokens than `high`. Positive numeric token budgets are accepted as arguments but are not suggested. A level shown with a `?` in the status bar, like `[thinking: high?]`, is kept but not sent yet: makima does not know yet whether the model can think. Config: `always_thinking`.
- **`/fast`**: toggle fast mode when the selected model reports support for it. Availability can depend on the provider, model, and signed-in account. Config: `always_fast = true`.
- **`/workflow`**: let `code_execution` call the task tools (and other workflow-only tools) from inside the Python sandbox. Config: `always_workflow = true`.
- **Plan / build**: not a slash command. Press `Shift+Tab` in the input to toggle plan mode (plan-file writes only).
- **`/reload`**: rebuild plugins and config for every open session without leaving the app. When the new config does not load, you see why and everything goes on with the old one.
- **`/btw`**: one-shot side question that never runs tools and leaves no trace in the history.
- **`/resend`** (`Alt+R`): get a new answer to the last request, for example after a model change. See [Resend](/docs/agent-work/#resend).
- **`/memory`**: open the memory file picker (view / edit / delete). See the `memory` tool under [Tools](/docs/tools/).

## Custom commands

You can define your own slash commands as Markdown files. Empty files are skipped.

### Discovery and priority

Later sources override earlier ones when the command **name** matches (the stem of the file, or `name` in frontmatter):

1. User config: `~/.config/makima/commands/`
2. User third-party: `~/.claude/commands/`, while `plugins.inherit.skills` is on (the default)
3. Project dirs, walking from the current working directory up to the nearest `.git` root. At each level: `.makima/commands/`, then `.claude/commands/` while `plugins.inherit.skills` is on

Because the walk goes cwd → … → git root, a command at the **repository root overrides** the same name found only under a nested cwd. Project commands override user commands. Palette names are `/project:<name>` or `/user:<name>` depending on which scope won.

Skip all of the above with `--no-commands` (see [CLI](/docs/cli/)).

### Metadata

You can add optional metadata at the top of the file between `---` lines to set `name`, `description`, and `argument-hint`:

```markdown
---
description: Review code for issues
argument-hint: <file>
---
Review $ARGUMENTS and suggest improvements.
```

### Arguments

Use `$ARGUMENTS` in the command body. It gets replaced with whatever you type after the command name. The command is treated as accepting args if the body contains `$ARGUMENTS` or you set `argument-hint`.

For example, `/project:review main.rs` replaces `$ARGUMENTS` with `main.rs`.

## Aliasing commands

Prefer a different name for a command? `makima.api.run_command` runs any slash command exactly as typing it would, so an alias is a one-line handler in your `init.lua` instead of a reimplementation.

```lua
-- ~/.config/makima/init.lua
local aliases = {
    { name = "/clear", target = "/new", description = "Alias for /new" },
    { name = "/resume", target = "/sessions", description = "Alias for /sessions" },
}

for _, alias in ipairs(aliases) do
    makima.api.register_command({
        name = alias.name,
        description = alias.description,
        tui_only = false,
        handler = function(_, ctx)
            local ok, err = makima.api.run_command(ctx, alias.target)
            if not ok then
                makima.notify("could not run " .. alias.target .. ": " .. err)
            end
        end,
    })
end
```

Both names stay in the palette: aliasing adds a name, it does not rename or hide the original. It works for commands that finish in their handler, such as `/new`, `/sessions`, `/cd` and plugin commands. A command that starts a model turn (custom Markdown commands, MCP prompts), `/compact` and `/btw` report an error from inside another command's handler; bind those to a key with `makima.ui.action` instead. See [`makima.api.run_command`](/docs/lua-api/#makima-api-run_command) for matching and error handling, or [`makima.ui.action`](/docs/lua-api/#makima-ui-action) to bind a key instead of a name.

Related: [CLI](/docs/cli/) for shell flags and subcommands, [Skills](/docs/skills/) for on-demand playbooks.