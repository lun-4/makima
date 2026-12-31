+++
title = "Inheriting other agents"
weight = 24
[extra]
group = "Guides"
+++

# Inheriting other agents

Switching to Makima should not mean starting from an empty config. Makima finds what other coding agents already left on this machine and uses it, without a command and without writing to their files.

## What happens by itself

| Kind | From | How |
|------|------|-----|
| Conversations | Claude Code, Codex, oh-my-pi, Gemini CLI, Continue, Cline and Copilot Chat | this project's chats become sessions when the UI starts, and after `/cd` |
| Memories | Claude Code, oh-my-pi | this project's memories are copied into the Makima memory store at the same time |
| Global rules | `~/.claude/CLAUDE.md`, `~/.codex/AGENTS.md`, `~/.omp/agent/AGENTS.md`, `~/.gemini/GEMINI.md`, and the Copilot and Windsurf ones | read in place, added to the system prompt |
| Skills | every agent's `skills/` directory | read in place, see [Skills](/docs/skills/#where-skills-live) |
| MCP servers | every agent's config in your home directory | read in place, see [MCP](/docs/mcp/#inherited-servers) |
| Commands | `.claude/commands/` | read in place |

Conversations come in once, in the background, and keep the date of the original chat. They open on the model you used last. Makima remembers what it already looked at in `inherit.json` in its state directory, so later starts open only what changed. A session or memory you delete in Makima stays deleted. A chat you continue in the other agent after it was imported does not update here.

Global rules cost tokens on every request, like any instruction file. Two files with the same text are sent once.

Each part has a switch:

```lua
makima.setup({
    plugins = {
        inherit = { sessions = false, memories = false, rules = false },
    },
})
```

MCP servers have their own switch, `inherit = false` in `mcp.toml`.

## What `/inherit` copies

The rest needs you to ask, because it lands in your own files or comes from a repository:

| Kind | From | Lands in |
|------|------|----------|
| Rules | `.cursorrules`, `.windsurfrules`, `.clinerules`, `.cursor/rules/*.mdc`, `.windsurf/rules/`, `.github/instructions/*.instructions.md` | `~/.config/makima/AGENTS.md`, inside a marked block |
| Skills | installed Claude Code plugins | `<project>/.claude/skills/<name>/SKILL.md` |
| MCP servers | `mcp.json`, `.claude.json`, `.codex/config.toml`, `.gemini/settings.json`, `.vscode/mcp.json`, Cline settings and more | appended to `~/.config/makima/mcp.toml` |
| Memories | Claude Code `<project>/memory/*.md`, oh-my-pi `memories/<project>/MEMORY.md` and `learned.md` | the project's Makima memory store, so `/memory` sees them |
| Conversations | Claude Code, OpenAI Codex, oh-my-pi, Gemini CLI, Continue, Cline and Copilot Chat | new resumable Makima sessions |

Makima already loads the first of `AGENTS.md`, `CLAUDE.md`, `.cursorrules`, `.windsurfrules`, `.clinerules`, `GEMINI.md` and the rest from each project directory, so those are skipped: importing them again would pay for the same text on every request.

## Using it

Type `/inherit` to browse and import one item at a time from a picker.

`/inherit all` does everything in one pass: every rule, skill, memory and MCP server, plus this project's conversations. Conversations are scoped to the project you run it from, so a machine with hundreds of unrelated chats does not turn into hundreds of sessions. If new MCP servers were added, restart Makima afterwards so they connect.

`/inherit conversations` imports every conversation on the machine instead. Each session records the directory its transcript names, so a chat resumes in the project it belongs to rather than the one you imported from. A transcript that records no project is skipped, because there is nowhere to resume it, and one whose directory no longer exists is imported all the same.

`/inherit import-mcp` is the narrower version for MCP only.

Every import is a no-op when there is nothing new. A rule block is replaced in place, an existing skill or memory is skipped, an MCP server already in `mcp.toml` is left alone, and an already imported conversation is skipped, so running `/inherit all` again is safe.

## Limits

- A conversation is converted to Makima's own message shape. The text, thinking, tool calls and tool results come across; tool output that a source stored separately is dropped.
- Very large transcripts (over 24 MB) are skipped rather than read into memory.
- A memory is copied once. What the other agent adds to the same file later does not follow.
- oh-my-pi's memories come across from its `local` backend. The `mnemopi` database and a `hindsight` server are not read.
