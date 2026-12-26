+++
title = "Quick Start"
weight = 1
[extra]
group = "Getting Started"
+++

# Quick Start

Install Makima, connect a provider, run a first session. A few minutes, start to finish.

## Install

### Linux / macOS

```sh
# Download and read the script first (don't blindly trust shell scripts).
curl -fsSL https://makima.ln4.net/install.sh -o install.sh
cat install.sh

# Then run.
chmod +x install.sh && sh install.sh
```

One-liner:

```sh
curl -fsSL https://makima.ln4.net/install.sh | sh
```

Installs to `~/.local/bin`. Override with `MAKIMA_INSTALL_DIR`.

### Windows (PowerShell)

```powershell
# Download and read the script first (don't blindly trust remote scripts).
irm https://makima.ln4.net/install.ps1 -OutFile install.ps1
Get-Content install.ps1

# Then run.
.\install.ps1
```

One-liner:

```powershell
irm https://makima.ln4.net/install.ps1 | iex
```

### Windows (Git Bash)

```sh
curl -fsSL https://makima.ln4.net/install.sh | sh
```

Both install to `%LOCALAPPDATA%\makima` and add it to your user PATH. Override with `MAKIMA_INSTALL_DIR` / `$env:MAKIMA_INSTALL_DIR`.

### Living on the edge (mistress branch)

```sh
cargo install --locked --git https://github.com/lun-4/makima.git makima
```

Add `--tag v0.7.0` to build a release instead of the latest commit.

A makima from `cargo install` lacks two parts of [ukai](/docs/ukai/): the core that `makima ukai` runs on, and the web client. `makima ukai` then ends with a message that says so. The daemon and commands such as `makima ukai thread` work without them. To have both, build from a clone:

```sh
git clone https://github.com/lun-4/makima && cd makima
just web-all
cargo build --release
```

`just web-all` needs node and a few wasm tools, and [CONTRIBUTING.md](https://github.com/lun-4/makima/blob/mistress/CONTRIBUTING.md) lists them. The prebuilt binaries and the Nix package have both already.

### With Nix

```sh
nix run github:lun-4/makima
```

Or download a pre-built binary from [GitHub Releases](https://github.com/lun-4/makima/releases/latest).

## Connect a provider

```bash
makima auth login              # pick a provider and log in
export ANTHROPIC_API_KEY=...   # or just export a key
```

Inside the TUI, `/login` does the same. Anthropic, OpenAI, Google, Ollama, and friends all work, and so does any provider in the models.dev catalog or an endpoint you add yourself. Multiple keys in one variable rotate on rate limits. Every env var and model catalog is in [Providers](/docs/providers/).

## First session

From a repo:

```bash
makima
```

Type what you want done, press Enter, watch it work. Worth knowing on day one:

- **Permissions.** File edits inside the repo run freely. `bash` and web tools ask first: `y` allows once, `s` for the session, `a` for the project. Deny rules always win; `/yolo` skips the prompts. Details in [Permissions](/docs/permissions/).
- **Plan mode.** `Shift+Tab` toggles it. The agent may only write the plan file until you approve, then back to build mode.
- **Models.** `/model` switches mid-session. Type `@` in the input to reference a file, skill, subagent, or model inline; see [References](/docs/references/).
- **Sessions.** `/new` starts a second session while the first keeps working in the background; `/sessions` jumps between them. Tomorrow, `makima -l` resumes where you left off, `makima sessions --json` lists stored sessions, and `makima -c` opens the session picker for this directory (or `makima -c <ID>` jumps straight in).
- **Your shell.** Prefix input with `!` to run a command yourself (`!cargo test`). `!!` hides command and output from the agent.
- `Esc Esc` [cancels active work](/docs/agent-work/#cancellation) on the viewed agent or opens its [rewind picker](/docs/agent-work/#rewind) if it is idle.
- **Earlier prompts.** `Ctrl+R` lists what you sent before, in any session. Type to filter, and Enter puts the prompt back in the input. See [Prompt history](/docs/commands/#prompt-history).
- **Undo.** `Alt+Z` takes back your last edit in the input, such as a paste in the wrong place or a deleted line. It also brings back a prompt you cleared with `Ctrl+C` by accident, or the text that an earlier prompt replaced.
- **Help.** `Ctrl+H` lists every keybinding, or see [Keybindings](/docs/keybindings/).

Middle-click the conversation transcript to start continuous scrolling, then release the button. A marker shows the starting position. Move above it to scroll up or below it to scroll down; greater vertical distance increases speed, while the starting row and one row on either side pause scrolling. Scrolling continues when the pointer stops. Middle-click again or press Escape to stop; other key presses, paste, mouse clicks and wheel scrolling also stop it and retain their usual action. This works only in the transcript, not input fields, pickers or overlays. The terminal must report middle-clicks and pointer movement without a held button; some terminals or multiplexers paste on middle-click or do not report these events.

## Agent input and cancellation

Main and subagent views use the same input and controls. Messages sent during work wait for the next model request; they do not interrupt a running request or tool. [Agent work](/docs/agent-work/) explains message queues, focused controls, cancellation, and child reports.

## Default model (optional)

```lua
-- ~/.config/makima/init.lua
makima.setup({
    provider = {
        default_model = "anthropic/claude-sonnet-5-6",
    },
})
```

New sessions start with the model and thinking level you last chose for the main agent. That saved model wins over `default_model` as long as the model policy allows it and a provider knows it; `default_model` applies when nothing is saved yet or the saved model is unavailable.

Picking the main agent's model or thinking yourself saves what you picked: `/model`, the model picker, `/thinking`, an ACP client's config options, the SDK's `set_model`, or the selection in the plan approval form. Confirming the model you already run counts too. When nothing is saved yet, your first pick of one also saves the current value of the other: pick a model first, and its thinking level is saved with it, so `always_thinking` no longer applies to new sessions. Logging in saves the provider's model as well. Nothing else changes the defaults: not resuming a session (`-c`, the session picker, ACP `session/load`), not a mode switch, not a provider adjusting the setup when it starts or learns what a model can do, and not a plugin setting the model on its own. A brand-new session's starting setup is not saved, so `always_thinking` keeps applying until you pick a model or a level. `-m` picks the model for the sessions that run starts (in ACP, every `session/new`); a later `/new` or new tab in the TUI takes the saved model and thinking level. Changes another process saves, such as an ACP client or another terminal, reach the next new session too. Subagents and `--print` never change the defaults.

## Teach it your project

Makima loads `AGENTS.md` (or `CLAUDE.md`, `.cursorrules`, and friends) from your repo automatically. Per-project settings live under `.makima/`:

```
.makima/
├── init.lua           # overrides global config
├── permissions.toml   # permission rules
├── mcp.toml           # MCP server config
├── commands/          # custom slash commands (.md files)
└── skills/            # project skills (each dir has a SKILL.md)
AGENTS.md              # always in context
AGENTS.local.md        # personal per-project instructions (gitignored)
```

Which instruction file wins, when subdirectory rules load, and how skills and memory fit together: [Context](/docs/context/). All settings: [Configuration](/docs/configuration/).
