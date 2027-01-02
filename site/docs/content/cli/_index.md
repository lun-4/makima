+++
title = "CLI"
weight = 11
[extra]
group = "Reference"
+++

# CLI

`makima` without a subcommand starts the TUI. Subcommands cover auth, models, MCP OAuth, updates, and a few debug helpers. Many flags only apply to one of three run paths: **TUI**, one-shot **`--print`**, or **SDK** (`--print --input-format stream-json`).

```bash
makima [OPTIONS]
makima <COMMAND>
```

Pass a prompt with `-p` / `--prompt`, or pipe it on stdin. With both, stdin follows the `-p` text. Without `--print`, the TUI opens and that text is the first message. With `--print`, Makima runs non-interactively and exits when done. A bare word that is not a subcommand, such as `makima resume`, is an error.

## Flags by run path

| Flag | TUI | `--print` | SDK (`stream-json`) |
|------|-----|-----------|---------------------|
| `-p` / `--prompt` | yes | yes | no |
| `-m` / `--model` | yes | yes | yes |
| `--yolo` | yes | yes | yes (or `--permission-mode bypassPermissions`) |
| `--no-plugins` / `--no-commands` / `--no-rtk` / `--no-jit` | yes | yes | yes |
| `--trust` / `--no-project` | yes | yes | yes |
| `--storage-server` | yes | yes | yes |
| `--allowed-tools` / `--disallowed-tools` | yes | yes | yes |
| `-c` / `--continue [ID]` | yes (ID, or picker with no ID) | no (ID ignored; bare flag errors) | yes (ID only) |
| `-l` / `--last` | yes | no (always new session) | yes |
| `--exit-on-done` | yes | n/a (always exits) | n/a |
| `--image` | no (use Ctrl+V paste) | yes | via wire protocol |
| `--verbose`, `--output-format` | no | yes | stream only |
| `--system-prompt`, `--append-system-prompt` | yes | yes | yes |
| `--session-id`, `--fork-session` | no | no | yes |
| `--max-turns` | no | yes | yes |
| `--max-budget-usd` | no | yes | yes |
| `--background-timeout` | no | yes | yes |
| `--permission-mode` | no | no | yes |
| `--include-partial-messages` | no | no | yes |

ACP applies the global flags too, so `makima --allowed-tools read,grep --yolo acp` covers every ACP session. `--max-turns` and `--max-budget-usd` do not apply there: an ACP server outlives one run. `--background-timeout` does. See [ACP](/docs/acp/).

### Shared flags (detail)

| Flag | Description |
|------|-------------|
| `--print` | Non-interactive run. See [Headless Mode](/docs/headless/) |
| `-p`, `--prompt <TEXT>` | Initial prompt. Piped stdin is appended after a blank line. Use `--prompt=<TEXT>` when the text starts with `-` |
| `--image <PATH>` | Attach an image in `--print` mode (repeatable). Paths must be png, jpeg, gif, or webp |
| `-m`, `--model <SPEC>` | Model as `provider/model-id`. Fallback: last used → `provider.default_model` in config → the strong default (else medium) of the first provider in `makima auth status` order that has credentials |
| `--verbose` | Full turn-by-turn messages in `--print` output |
| `-c`, `--continue [ID]` | Continue a specific session by ID (TUI / SDK). With no ID (TUI only), opens the session picker with this directory's sessions. A following positional is taken as the ID, so run `--continue` alone to open the picker. Resuming a session stored under another directory, or one open in another terminal, is an error. A session that the [ukai daemon](#hand-a-session-to-the-daemon-with-rc) of this machine has opens there. A session is saved with its first message, so one that was never prompted cannot be continued. In `--print` mode an ID is ignored (print mode always starts a new session) and a bare flag is an error |
| `-l`, `--last` | Continue the most recent session in this directory (TUI / SDK only). Errors the same way if it is open in another terminal |
| `--output-format <text\|json\|stream-json>` | Output shape for `--print` (default `text`) |
| `--input-format <text\|stream-json>` | With `--print`, `stream-json` enters SDK mode |
| `--no-commands` | Skip custom commands from `.makima/commands`, `.claude/commands`, etc. |
| `--no-rtk` | Disable [rtk](https://github.com/rtk-ai/rtk) command rewriting |
| `--no-plugins` | Skip user `init.lua` (global and project); keep the Lua host and builtin plugins so tools and the default keymap still load |
| `--no-jit` | Run plugin Lua on the interpreter with full debug info |
| `--trust` | Load the project's `.makima` files for this run without asking or recording an answer. See [Folder Trust](/docs/folder-trust/#containers-and-ci) |
| `--no-project` | Load nothing from the project's `.makima` directory (`init.lua`, `permissions.toml`, `mcp.toml`, `.env`, commands, skills), whatever the folder's trust. For a repository whose `.makima` files are broken. See [Folder Trust](/docs/folder-trust/#loading-nothing-from-the-project) |
| `--storage-server <auto\|off\|URL>` | Where sessions and state live: `auto` (default) opens the local `makima.db`, or the host's storage server when the state dir is shared with it; `off` always opens `makima.db`; a `ws://` URL connects to that server. Overrides `MAKIMA_STORAGE_SERVER`. Also accepted after a subcommand. See [Storage](/docs/storage/#choosing-the-mode-yourself) |
| `--yolo` | Skip permission prompts on gated tools (alias: `--dangerously-skip-permissions`). Deny rules still apply |
| `--exit-on-done` | Exit when the agent finishes (TUI automation wrappers) |
| `--allowed-tools <LIST>` | Comma-separated allow list (PascalCase or snake_case) |
| `--disallowed-tools <LIST>` | Comma-separated deny list |
| `--session-id <ID>` | Session id for SDK mode. Continues that session, or starts it when it is not saved yet |
| `--fork-session` | Load a session's history under a new id (SDK) |
| `--max-turns <N>` | Cap agent turns (`--print` and SDK) |
| `--max-budget-usd <USD>` | Cap what a run spends (`--print` and SDK). See [Headless](/docs/headless/#capping-the-cost) |
| `--background-timeout <SECS>` | Seconds a headless run waits for background calls while no agent runs a turn; `0` waits without a limit. See [Headless](/docs/headless/#waiting-for-background-calls) |
| `--system-prompt <TEXT>` | Replace the system prompt entirely |
| `--append-system-prompt <TEXT>` | Append to the built-in system prompt |
| `--permission-mode <MODE>` | SDK: `default`, `acceptEdits`, `plan`, or `bypassPermissions` |
| `--include-partial-messages` | Stream the root agent's partial deltas in SDK mode |

### Tool name lists

`--allowed-tools` / `--disallowed-tools` accept Claude Code PascalCase (`Read,Edit,Bash`) or snake_case (`read,edit,bash`). Makima lowercases PascalCase to snake_case, so `CodeExecution` works but `MultiEdit` errors: it normalizes to `multi_edit`, and the tool is called `multiedit`. Write `multiedit` or `edit_lines` as-is. An unknown name in either list stops Makima with an error that lists the tools to choose from. The optional edit tools (`edit_lines`, `insert_lines`, `multiedit`) are valid names even while their option is off; listing one does nothing until you turn the option on.

`--allowed-tools` knows only the built-in tools. The name of a plugin is not enough: `task` is an error, `task_spawn` is a tool. So take `Task` off a list that you wrote for Claude Code. `--disallowed-tools` takes any tool that a loaded plugin provides, your own plugins included, because Makima checks it after the plugins have loaded. Any other name stops the run, so a typo does not leave a tool on. The one exception is a tool name that a configured MCP server does not publish: it only gets a warning, described below. The names that stop the run include Claude Code tools Makima does not have, such as `NotebookEdit`, and the tool of a plugin you turned off: after `plugins.webfetch = { enabled = false }`, drop `webfetch` from the list.

`--disallowed-tools` blocks MCP tools too. Name one as `server.tool`, `server__tool`, or `mcp__server__tool` (the Claude Code form), and a whole server as `server.*` or `mcp__server`. If one of your servers is itself named `mcp`, a name like `mcp__srv__get` has two meanings, and Makima stops with an error: write `srv.get`, or `mcp.srv__get` for the tool of the server `mcp`. The model is not offered a blocked tool, [`tool_search`](/docs/mcp/) does not find it, and nobody can call it: not the model, not a subagent, not a `code_execution` script. You can block `tool_search` itself, and then every MCP tool is sent upfront instead of deferred.

A server name holds only letters, digits and `-`, so `mcp__my_srv__get` names no server: write the server as `mcp.toml` names it. Naming a server that no `mcp.toml` configures stops Makima at startup. A disabled server counts as configured. A server lists its tools only once it connects, so a tool name it does not publish is reported then, and the run goes on. The TUI shows a warning, `--print` and SDK mode write it to stderr, and ACP sends it as a message in the session. A script that depends on the block should check stderr for it. ACP clients bring their own servers, so ACP checks the server names for each new session, and the session fails to open on an unknown one.

`--allowed-tools` lets every MCP tool through, whatever it lists.

Both lists hold for every agent in the run, subagents and forks restored from a saved session included. For `--disallowed-tools` that covers MCP tools and `tool_search` too, and a restored fork no longer sees a blocked MCP tool in its saved `tool_search` list. The session keeps the tools a subagent was saved with, so a later run without the flag gives them back.

### Permission modes (SDK)

| Mode | Effect |
|------|--------|
| `default` | Normal permission prompts, build mode |
| `acceptEdits` | Accepted for Claude Code compatibility; currently same as `default` |
| `plan` | Plan mode, with the plan file in the state directory (`plans/<slug>.md`) like every other frontend |
| `bypassPermissions` | Same as `--yolo` for the SDK path |

If both `--yolo` and `--permission-mode` are set, the explicit mode wins. Unknown mode names warn and fall back to `default`.

Several other Claude Code flags are accepted and ignored so existing scripts keep parsing. Makima prints a warning when you pass one of them.

## Stopping Makima from outside

Closing the terminal window, or ending Makima with `kill`, is a normal exit: running commands and MCP servers stop, your draft is saved (in a session that has a message), and the session can be opened again at once. This holds for `SIGHUP`, `SIGINT` and `SIGTERM`, and for a terminal that goes away while `SIGHUP` is ignored. The exit code is 128 plus the number of the signal, so 143 after `SIGTERM`. An editor that Makima opened gets `SIGTERM` and three seconds to save. While it is open, `SIGINT` is left to it: neither Ctrl+C there nor `kill -INT` ends Makima.

The shutdown takes 60 seconds at most, and usually far less than one. If you cannot wait, send `SIGINT` or `SIGTERM` again after a second. Makima then ends at once. What it could not save by then is lost, and a session can be opened again after a few seconds.

[Headless runs](/docs/headless/) and [ACP](/docs/acp/) end the same way. The turn that runs is cancelled, and the client hears of it: print mode writes its result with `is_error`, SDK mode sends a `result` for the turn, and ACP answers the open prompt with `cancelled`. A client that no longer reads the output counts as `SIGHUP`: on Linux at once, elsewhere at the next write. So `makima --print --output-format stream-json | head -1` stops the run and exits with 129, without an error. A run that had already ended, and SDK mode and ACP, whose client just left, exit with 0. The end of stdin alone is no request to stop: the work that runs still finishes.

`makima ukai` ends the same way, and its threads go on. So does a session that the ukai daemon has since `/rc`. The daemon, its workers and `makima storage serve` stop in order too, and exit with 0 then; a second signal ends them at once.

This is about Linux and macOS. On Windows only Ctrl+C asks Makima to stop, and closing the console ends it without a shutdown.

## Subcommands

### `makima auth`

```bash
makima auth login [provider]   # interactive picker if omitted
makima auth logout <provider>
makima auth status
```

`login` and the TUI's `/login` run the same flow. You name a provider or pick one from the list, answer the settings it asks for (a plan, a base URL), and choose a login method. Each provider brings its own methods, such as pasting an API key, a device code in the browser for a ChatGPT login, or importing an existing Copilot token. A login alias like `openai-codex` skips the method question. Settings are written to `providers.toml` only after the login works, so a cancelled login leaves nothing behind. Credentials go to `auth/<provider>.json` in the state directory, readable only by you (paths in [Configuration](/docs/configuration/#directory-layout)). The provider's strong default becomes your model.

Pick **Custom provider...** to add an endpoint of your own.

`logout` deletes the saved credentials and the provider's `providers.toml` section.

`status` lists each provider as saved (credentials on disk), env (key from an environment variable), configured (key in `providers.toml`), error (the check failed, with the reason), or missing.

The list is in the order Makima picks a default model when you have not chosen one: Anthropic, OpenAI, Copilot, Z.AI, Synthetic, DeepSeek, Regolo, then the other built-in providers, Ollama, llama.cpp and OpenCode, your own providers, and the models.dev catalog providers last. So with both `ANTHROPIC_API_KEY` and `GEMINI_API_KEY` set, a fresh start uses Anthropic.

### `makima models`

```bash
makima models
makima models --refresh    # refetch the models.dev catalog
```

One spec per line, warnings on stderr. Only providers you are logged in to are listed, the same models `/model` offers; [`makima auth status`](#makima-auth) shows the rest. When a login check fails, a warning says why. Each provider's models print as soon as it answers, so the order can differ between runs and a provider that is down holds back only its own. Built-in and custom providers are listed live, catalog-backed providers from the models.dev cache, which expires after 24 hours and supplies model pricing and context windows. `--refresh` refetches it and asks every provider to skip its caches. Startup reads only the cache and never waits on the network, so a provider new to the catalog shows up from the next start. When the refetch fails, the cached catalog stays in place, the list still prints, and stderr gets a warning.

### `makima sessions`

```bash
makima sessions --json
```

Lists saved TUI, SDK, and ACP sessions across all directories, most recently updated first. Makima uses the first user text sent to the main agent to replace the default title. The command requires `--json` and returns an array with `id`, `title`, `updated_at` (epoch seconds), `cwd`, `message_count`, and `open_elsewhere` (true if another makima holds the session open). Run `makima -c <ID>` from the session directory to continue it.

### `makima stats`

```bash
makima stats                      # per day, the same as `makima stats daily`
makima stats weekly --last 4      # this week and the three before it
makima stats monthly --summary    # one row per month, not one per model
makima stats session              # per session, the most expensive first
makima stats --json | jq '.totals.totalCost'
```

Shows the tokens and the cost of your stored sessions, with a row per model and a total below when a day has more than one. The columns, most options and the JSON follow [ccusage](https://ccusage.com/), so a script that reads the JSON of one of its single-source reports mostly works here too.

```
╭────────────┬──────────────────┬─────────┬────────┬──────────────┬────────────┬──────────────┬──────────────────╮
│ Date       │ Model            │   Input │ Output │ Cache Create │ Cache Read │ Total Tokens │       Cost (USD) │
│            │                  │         │        │              │            │              │ ~ API equivalent │
├────────────┼──────────────────┼─────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤
│ 2026-12-21 │ gpt-5.5          │   6,504 │  4,550 │            0 │    270,837 │      281,891 │            $0.30 │
├────────────┼──────────────────┼─────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤
│ 2026-12-23 │ claude-opus-5-5  │  82,104 │ 61,220 │      150,300 │  4,890,100 │    5,183,724 │           ~$3.28 │
│            │ gpt-5.5          │   8,210 │  5,858 │            0 │    270,837 │      284,905 │            $0.35 │
│            │ claude-haiku-4-5 │  24,118 │ 12,905 │       41,860 │    996,366 │    1,075,249 │           ~$0.24 │
│            │ qwen4-35b        │ 120,120 │  9,991 │            0 │          0 │      130,111 │                - │
│            │ total            │ 234,552 │ 89,974 │      192,160 │  6,157,303 │    6,673,989 │           ~$3.87 │
├────────────┼──────────────────┼─────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤
│ Total      │                  │ 241,056 │ 94,524 │      192,160 │  6,428,140 │    6,955,880 │           ~$4.17 │
╰────────────┴──────────────────┴─────────┴────────┴──────────────┴────────────┴──────────────┴──────────────────╯
```

The command never changes your sessions or settings and never migrates anything, so it is safe to run while Makima works. To estimate a cost it loads your global `init.lua`, as a normal start of Makima does, so whatever that file does happens too. `makima --no-plugins stats` and `makima stats --no-cost` avoid it.

Below 100 columns the table drops the cache and total columns, and when that is still too wide it writes `1.2m` for 1,234,567. In a terminal, the total below the models has a colour of its own. In a pipe the table has its full width and no colours. `NO_COLOR` turns colours off in a terminal as well.

| Option | What it does |
|--------|--------------|
| `-j`, `--json` | Print JSON |
| `--summary` | One row per day, week, month or session, with its models in a list |
| `--since DATE`, `--until DATE` | Only these days, both included, as `YYYY-MM-DD` or `YYYYMMDD` |
| `--last N` | Only the last N days, weeks or months, with the current one. Not for `session` |
| `--order asc\|desc` | Oldest first is the default, and for `session` the most expensive first, or the most tokens with `--no-cost` |
| `-z`, `--timezone ZONE` | Where days begin: a name like `Europe/Berlin`, `UTC` or `local` (the default) |
| `--start-of-week DAY` | The first day of a week, for `weekly`. `monday` is the default |
| `-p`, `--project DIR` | Only sessions whose directory contains this text. `.`, `..` and `~` name a directory and all below it |
| `--instances` | Group by project directory. Not for `session`. There is no `-i`, which `ccusage` uses for this and for `--id` |
| `--provider ID` | Only usage of this provider |
| `--id ID` | Only this session, for `session`. The JSON is then the session itself, without a list |
| `--compact` | Use the narrow table at any width |
| `--no-cost` | Leave costs out. Sessions and models are then sorted by total tokens, most first |

**Cost.** Makima records what a response cost when it arrives, and `stats` uses that. Some usage has no recorded cost, such as Claude Agent, where you pay for a plan and not per token. For that usage `stats` works out what the same tokens would cost over the API at today's prices, without fast mode, and puts a `~` in front, also in every sum it is part of. The table header then says `~ API equivalent`. It is a guess for you to compare with and is never saved. A model without any known price shows `-`, and sums leave it out. When the prices cannot be loaded, a warning says why, and all usage without a recorded cost counts as such.

A recorded cost is not always a bill. With a ChatGPT login you pay for a plan, but Makima records the API price of each response, so `stats` shows it without a `~`, although nobody is billed that amount.

**JSON.** The rows are in `daily`, `weekly`, `monthly` or `sessions`, and with `--instances` in `projects`, by directory. `estimatedPricing: true` marks a cost with an estimate in it, and `missingPricing: true` one that leaves usage out. Without any known price the cost is `null`. `storedCost` is the recorded part. `totals` names the models in `estimatedModels` and `unpricedModels`, which the table does not list. Each entry of `modelBreakdowns` also has its `provider`. With `--no-cost` all of these but the `provider` are left out, `missingPricing` and `estimatedPricing` too, because no price is looked up. `ccusage` keeps those two and the lists of models. Warnings go to stderr.

**What it cannot know:**

- Usage goes with its session. When you delete one, past totals shrink.
- `--print` runs with plain text input are not stored, so they are not counted. Neither are responses that failed or were cancelled.
- Claude Agent reports the input of only the last response when Claude answers several times in one step. Its input, cache and cost are a bit low.
- A session keeps running totals without a time. `stats` dates each step by the message next to it, which is usually exact to a few seconds.
- A session from before December 2026 that you opened again has one total for its old part. `stats` spreads it over the turns that finished, or puts it on the day the session was last used. The sum is right, the days and models per day are approximate. What a session spent before Makima counted per model goes to the model it started with.
- When you reopen a session whose model had no price and has one now, Makima records one cost for all its old tokens. `stats` shares it between the days by what their tokens would cost today, or by the tokens alone without a known price.
- Each directory counts by itself, so two worktrees of a repository are two projects.
- Sessions that wait for a migration are not counted, and a warning says how many.

With a [storage server](/docs/storage/) every session is read in full over the network, which takes a while.

### `makima storage`

```bash
makima storage export <ID>          # one session as JSONL on stdout
makima storage prune-archive [--yes] # delete sessions/archive/ after an upgrade
makima storage serve [--listen ADDR] [--advertise URL]
```

`export` prints the session's records one JSON line each, header first, in the format older session files used. `prune-archive` shows the size of `sessions/archive/` and asks before it deletes it; `--yes` skips the question. `serve` shares the state dir's `makima.db` with makimas in VMs: it listens on `--listen` (default `127.0.0.1:7744`), writes `storage-server.json` for them to find, and runs until Ctrl-C. Listening on every interface needs `--advertise` with the `ws://` URL clients dial. See [Storage](/docs/storage/).

### `makima ukai`

[ukai](/docs/ukai/) is experimental: its commands can still change.

```bash
makima ukai
makima ukai daemon [--listen ADDR] [--advertise URL] [--relay URL|off] [--no-discovery] [--no-local-discovery]
                   [--web ADDR|off] [--phone-page URL] [--projects-dir DIR]
makima ukai enroll --print-ticket
makima ukai enroll <TICKET>
makima ukai revoke <NODE> [--keep NODE]... [--decline NODE]... [--yes]
makima ukai web [--logins | --log-out [LOGIN] | --export DIR]
makima ukai invite
makima ukai nodes
makima ukai project add [PATH] [--name NAME]
makima ukai project list
makima ukai project relocate <ID> <PATH>
makima ukai project remove <ID>
makima ukai project copy <ID> --to <NODE> [--from <NODE>] [--yes]
makima ukai project make-primary <ID> --on <NODE>
makima ukai project remove-copy <ID> --on <NODE>
makima ukai thread list
makima ukai thread start <MESSAGE> [--project ID] [--on NODE] [--model PROVIDER/MODEL] [--from NODE] [--yes]
makima ukai thread send <ID> <MESSAGE>
makima ukai thread show <ID>
makima ukai thread stop <ID>
makima ukai thread delete <ID>
makima ukai models [--on NODE] [--refresh]
makima ukai plugins
makima ukai command [NAME] [ARGUMENTS]...
makima ukai check
makima ukai reload-plugins [--watch | --use-defaults]
makima ukai force-release <ENTRY>
```

`daemon` runs ukai's daemon in the foreground until Ctrl-C or until its terminal closes, so keep it alive with your own supervisor. It also serves `makima.db` as `makima storage serve` does, with the same flags, and the two cannot run together. A plain makima never needs it.

`ukai` alone does the same as `makima ukai`: it is a link to makima, or a copy of it on Windows, that the install script and the nix package put beside it. After `cargo install`, make the link yourself if you want it.

A makima that was built without the feature `ukai` has none of these commands, and no `/rc`.

#### Hand a session to the daemon with `/rc`

You started a long task and want your terminal back. Type `/rc` in the makima TUI, with a daemon running on the same machine, and the daemon takes the session over. Makima closes it, the daemon opens it again, and your tab shows it there, in the same place. The top bar shows `[daemon]`, and from then on you can quit makima or lose the terminal, and the session keeps working. Your other sessions stay with makima.

The switch waits until nothing runs in the session: no turn, no tool call, no subagent, no job in the background, and no open question. Until then everything runs as usual, and the top bar shows what `/rc` waits for:

```
[to daemon, after bash: cargo test and 1 more]
```

So answer what the session asks you. A dev server in the background never ends by itself: `/rc stop` ends what runs in the background, and then hands the session over. Type `/rc` again to call the switch off. What you typed and what you queued goes along.

What to know once the daemon has the session:

- Its questions and approvals wait until somebody answers. Run [`makima ukai`](/docs/ukai/) on any of your machines to look at it and answer.
- `makima -c <ID>`, `makima -l` and the session picker show it again, in the state it is in, and leaving makima leaves it running. The daemon starts it if it rests. Flags such as `--model` or `--yolo` do not change a session that runs already, and a notice names those you gave.
- To get it back into a makima of its own, stop the daemon and open it with `makima -c <ID>`. A daemon that starts later leaves it to that makima, with one exception: if the daemon before ended during a turn, or was killed, and you left makima while a turn was unfinished, the next daemon finishes that turn.
- `--print` with stream-json input and ACP cannot open it while the daemon runs it. Write to it with `makima ukai thread send <ID> <MESSAGE>`.
- While the daemon has it, no makima can delete it, and `/reload` asks you to close its tab first. `/new` in its tab leaves it to the daemon and starts a fresh session.
- If the daemon stops, the session stops with it, and goes on when the daemon starts again. A tool call that was cut off is reported to the model as interrupted.
- What you restricted stays: `--disallowed-tools`, `--allowed-tools`, `--no-project`, `--no-plugins`, `--no-commands`, `--system-prompt`, `--append-system-prompt` and the other flags of the session are kept with it, also over a restart of the daemon. `--yolo` and `--trust` end with the first process that the daemon starts for the session, and `/rc` tells you so. What you set with `/yolo` stays. Opened again without the flags and handed over with `/rc` once more, the session loses them.
- In the folder of a [project](#machines-and-projects), or in one below it, the session belongs to that project from then on, with the sandbox that you may have given it, from its first moment there.
- The first process gets the environment of your shell. The daemon keeps it in memory only, and never writes it down. When it starts the session again, after a rest or a restart, it does so with its own environment. API keys that only your shell has are missing then, so save them with `makima auth login`, or start the daemon with them.
- MCP servers of this makima stop once it has no other session open, and the daemon starts its own. While another tab is open they go on, so a server that can run only once, such as a browser, is missing or fails in the session that you handed over. Close the other tabs first if you need it there.
- What plugins kept in memory is gone, apart from what they keep in `makima.state`.

If the daemon refuses, or goes away before it has the session, your makima opens the session again, and a notice says why. The same happens when the daemon keeps its sessions in another database, because makima was started with `--storage-server`.

#### Machines and projects

To add a machine or a phone, run `makima ukai invite` on a machine you have. It prints a QR code for the phone, and the `enroll <TICKET>` command for the machine, which needs a daemon running too. `enroll --print-ticket` prints the ticket alone, for scripts. A ticket lets in one device, within 10 minutes. If the connection breaks before both know each other, `enroll` says so, and the same ticket works again on that device. Machines connect directly where they can and through [iroh](https://www.iroh.computer/) relays where they cannot; the traffic is encrypted end to end either way. `--relay` picks your own relay, and `--no-discovery` keeps this machine's address out of iroh's public lookup. On the local network, daemons find each other by mDNS, without the internet; `--no-local-discovery` turns that off.

Every enrolled machine is fully trusted. `revoke` shuts one out for good, for example a stolen laptop. Threads that it started on your other machines go on. Only a makima that runs on one of your computers can revoke. Your machines refuse it when a phone or another machine asks them to. Whoever had the unlocked laptop may have let another machine in with it, and to revoke the laptop does not always name that one. So look through `makima ukai nodes` too, and revoke every machine that you do not know. The command lists the machines the revoked one had let in, which go with it unless you `--keep` them. That includes whoever came in because a phone asked one of your machines for a code, and codes it asked for that nobody has used yet stop working. It also lists the machines that any of those who go had revoked. These stay out unless you `--decline` that. Whom you keep changes both lists, so they are shown for your choice. A machine that another one of yours let in, before the machine you revoke from heard of it, is shut out too until you enroll it again.

`makima ukai` talks to the daemon of this machine. A project is a folder your machines share: `add` records one (the current directory by default), `relocate` follows a folder you moved, and `remove` forgets the record and leaves every folder alone.

`copy` brings a project to another machine, straight from its primary, the folder you added. It takes what git would keep: tracked files, plus untracked ones that no ignore rule matches, so a `.env` travels unless you ignore it. `.git/` and `.jj/` go along whole, apart from their `*.lock` files, which belong to whatever runs on the machine that has them. You see the size first, and Makima asks before it sends more than 1 GiB; `--yes` skips the question, and the entry `transfer-policy` sets the limit. If you commit in the middle of a copy, it starts over, and after three restarts it gives up. The copy shows up in its place only once all of it has arrived.

Copies land in `projects/` in [ukai's data directory](/docs/ukai/#where-ukai-keeps-its-files) of the machine that gets them, or in the `--projects-dir` its daemon was started with. That may be a folder you already use: ukai only deletes what it made itself on that machine, whatever the others say. A copy is not kept in sync: run `git pull` in it. If the primary is offline, `copy` lists the other copies, and `--from` picks one of them. It may be older than the primary.

Give `copy` the root of a repository. A folder inside one, a git worktree, or a second jj workspace has its history somewhere else, so it is refused. A git worktree of another repository further down in the project is copied with a warning, because git does not work there in the copy. The same goes for a clone made with `git clone --shared` or `--reference`, which borrows objects from another repository: the project itself is refused, and one further down gets the warning. `git repack -a -d` brings the objects in, and then you can delete `.git/objects/info/alternates`. Submodules come along whole.

`make-primary` turns a copy into the primary, for example when you moved to another machine for good. The old primary becomes a copy, and both folders stay as they are: what differs between them is up to you.

`remove-copy` shows the path and asks before it deletes the folder. Folders that ukai did not make itself, such as a former primary, only leave the list and stay on disk.

#### Threads on any machine

A thread is a session that a daemon runs. You start one from any of your machines, and it works on the machine you choose, with that machine's files, tools and API keys:

```bash
makima ukai thread start "@project:shop @node:desk run the tests and fix what fails"
```

`@project:` and `@node:` take a name or an ID, in quotes if the name has spaces, and the model never sees them. `--project` and `--on` do the same with IDs. A project's threads start where its primary is, unless you say otherwise; the entry `routing` decides that. Without a project, the thread gets an empty folder of its own under `scratch/`, next to the folder where copies land.

If the machine has no copy of the project, the copy comes first, as with `project copy`: you are asked before a big one, and if the primary is offline you pick another copy with `--from`. You can send messages in the meantime, and they wait for the copy. If the copy fails, you get the notice "A thread failed", and the next message tries again. If the daemon of either machine stops during the copy, or the link between them breaks, the thread and its messages wait in its database, and the copy starts over once the daemon and the other machine are back.

`list` shows the threads of all your machines and what they are doing. A machine that is away shows up as `offline`, with its threads as last heard; a lost connection takes about 15 seconds to notice. `stop` ends the process behind a thread, and the next message starts it again. `models` lists what the providers of a machine offer. If the model that you name with `--model` cannot be used there, the thread does not start, and you see why.

A thread that asks for approval waits, and `list` says `waits for you`. Run `makima ukai` without an action to open threads, answer them and do all of this on screen. The [ukai guide](/docs/ukai/) shows how.

`show` prints what was said in a thread. It needs no process behind the thread, so it also works when the thread's folder is gone, and then it says how to get the folder back.

#### Browsers and phones

`daemon` serves the web client on `127.0.0.1:7745`. `--web 127.0.0.1:8000` picks another port, and `--web off` serves none. If the port is taken, the daemon runs without the web client and `makima ukai web` tells you why. The same goes for a makima that was [built without it](/docs/quick-start/#living-on-the-edge-mistress-branch).

`web` prints an address that logs one browser in, once and within two minutes. `--log-out` ends all browser sessions of this machine. `--logins` lists them, and `--log-out LOGIN` ends only one.

A phone scans the QR code of `invite`; `phone` is another name for it. The phone's browser needs a relay, and the page from an `https://` server: `web --export` writes the files, and `daemon --phone-page` says where you put them, so that the code opens them by itself. The [ukai guide](/docs/ukai/#on-your-phone) goes through it.

#### Plugins of the daemon

`plugins` lists the entries that the daemon runs, with their state and what is wrong with them. `check` looks at `ukai.luau` and your plugins without a daemon, and exits with 1 if it finds a problem. `reload-plugins` reads all of it again, and with `--watch` whenever a file changes. With `--use-defaults` it goes on [without a `ukai.luau` that is gone](/docs/ukai-plugins/#your-sandbox-has-no-stand-in). `command` lists the commands that plugins registered, and with a name it runs one. `force-release` lets go of an entry that could not clean up. It does not bring back workers without a sandbox if you have a spawner of your own. See [ukai Plugins](/docs/ukai-plugins/).

### `makima mcp`

```bash
makima mcp auth <server>     # OAuth for an HTTP MCP server
makima mcp logout <server>   # drop stored tokens
```

Server names come from your [MCP config](/docs/mcp/). On a machine without a browser, `auth` prints a URL you open elsewhere and paste back.

### `makima update` / `makima rollback`

```bash
makima update            # install latest release
makima update -y         # skip confirmation
makima update --no-color
makima rollback          # previous version
```

Uses the same install locations as the install scripts. `rollback` also brings the copy named `ukai` back on Windows. A `makima ukai daemon` that runs stays on the version it began with, so [restart it](/docs/ukai/#after-an-update) after both.

### `makima acp`

```bash
makima acp
makima acp -m anthropic/claude-sonnet-5-6
makima acp --yolo
makima --no-jit acp
```

Starts an [ACP](/docs/acp/) server on stdio for editors like Zed. Subcommand flags are only `-m` / `--model` and `--yolo`. Global flags like `--no-jit` must come before the subcommand.

### `makima index`

```bash
makima index path/to/file.rs
```

Runs the `index` tool on a file and prints the skeleton, so you can see what the agent will get before a session. Builtin plugins always load here; `--no-plugins` only skips user `init.lua`.

### `makima prompt`

```bash
makima prompt                  # rendered system prompt (default: system variant)
makima prompt research
makima prompt general
makima prompt --plan           # system prompt + plan-mode reminder (system only)
makima prompt --tools          # tool definitions as JSON
makima prompt --tools --names  # tool names only, one per line
```

Debug helper for inspecting the prompt and tool surface the agent sees. `--plan` is rejected on non-system variants.

## Everyday examples

```bash
# TUI on a project
cd ~/code/my-app && makima

# One-shot with YOLO and a model pin
makima --print --yolo -m anthropic/claude-sonnet-5-6 -p "summarize the architecture"

# Resume yesterday's session
makima -l

# List stored sessions
makima sessions --json

# See what this month cost, per model
makima stats monthly --last 1

# Pick a session to resume
makima -c

# Log in, then list the models you can use
makima auth login
makima models

# Inspect tools without starting a session
makima prompt --tools --names
```

For JSON / stream-json output, stdin prompts, and SDK wire mode, see [Headless Mode](/docs/headless/).
