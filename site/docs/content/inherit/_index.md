+++
title = "Inheriting other agents"
weight = 24
[extra]
group = "Guides"
+++

# Inheriting other agents

Switching to Makima should not mean starting from an empty config. Makima can find what other coding agents already left on this machine and use it, without writing to their files. It takes their skills from the start, and nothing else until you turn a kind on: `sessions`, `memories`, `rules` and `mcp` are off by default.

## What you can take

| Kind | From | How |
|------|------|-----|
| `sessions` | Claude Code, Codex, oh-my-pi, Gemini CLI, Continue, Cline and Copilot Chat | this project's chats become sessions when the UI starts, and after `/cd` |
| `memories` | Claude Code, oh-my-pi | this project's memories are copied into the Makima memory store at the same time |
| `rules` | `~/.claude/CLAUDE.md`, `~/.codex/AGENTS.md`, `~/.omp/agent/AGENTS.md`, `~/.gemini/GEMINI.md`, and the Copilot and Windsurf ones | read in place, added to the system prompt |
| `skills` (on by default) | oh-my-pi, Codex, Copilot (also `.github/skills/`), Cursor, opencode, and Claude Code's `.claude/skills/` and `.claude/commands/`, in your home directory and in the project | read in place, see [Skills](/docs/skills/#where-skills-live) for every folder |
| `mcp` | every agent's MCP config in your home directory | read in place, see [MCP](/docs/mcp/#inherited-servers) |

Turn on what you want in `init.lua`, or turn `skills` off:

```lua
makima.setup({
    plugins = {
        inherit = { sessions = true, memories = true, rules = true, skills = false, mcp = true },
    },
})
```

Conversations come in once, in the background, and keep the dates of the original chat, as its transcript records them. They open on the model you used last. Makima remembers what it already looked at in `inherit.json` in its state directory, so later starts open only what changed. A session or memory you delete in Makima stays deleted, also one that `/inherit` imported while `sessions` was off. A chat you continue in the other agent after it was imported does not update here.

Global rules cost tokens on every request, like any instruction file. Two files with the same text are sent once.

Inherited MCP servers start processes, and your first message [waits](/docs/mcp/#startup) for them like for any other server.

Makima's own skill folders, `~/.config/makima/skills/`, `.makima/skills/` and `.agents/skills/` (in your home directory and in the project), are read whatever `skills` says. On a name they share with a skill of another agent, Makima's own win.

Turning the whole plugin off with `inherit = { enabled = false }` turns all of this off at once, skills and Claude Code's commands included: Makima then reads only its own skill folders, and `/inherit` is gone.

## What `/inherit` copies

Whatever is off, and the rules and skills that come from a repository, you can copy when you ask for it. It lands in your own files:

| Kind | From | Lands in |
|------|------|----------|
| Rules | the global rules above while `rules` is off | `~/.config/makima/AGENTS.md`, inside a marked block |
| Project rules | `.cursorrules`, `.windsurfrules`, `.clinerules`, `.cursor/rules/*.mdc`, `.windsurf/rules/`, `.github/instructions/*.instructions.md` | `AGENTS.local.md` at the project root, inside a marked block, so they reach only this project |
| Skills | installed Claude Code plugins, and the skill folders above while `skills` is off | `<project>/.makima/skills/<name>/`, the whole folder as it is |
| MCP servers | the servers `mcp` would start everywhere, while `mcp` is off | `~/.config/makima/mcp.toml` |
| Memories | Claude Code `<project>/memory/*.md`, oh-my-pi `memories/<project>/MEMORY.md` and `learned.md` | the project's Makima memory store, so `/memory` sees them |
| Conversations | Claude Code, OpenAI Codex, oh-my-pi, Gemini CLI, Continue, Cline and Copilot Chat | new resumable Makima sessions |

A server is copied as the other agent wrote it: a `${VAR}` stays a `${VAR}`, and Makima reads the variable when the server starts. `mcp.toml` does not expand variables in a command or a URL, so a server with one there is not copied.

A server the other agent keeps for this project alone is not copied anywhere. The project's `mcp.toml` is in the repository, and such a server often has a key in its arguments, its URL or its environment. `/inherit` names each one it leaves out. Turn `mcp` on to use it from where it is, or add it to `~/.config/makima/mcp.toml` yourself.

A skill is copied with everything in its folder, such as `scripts/` and `references/`, because its `SKILL.md` may point at them. A script that could run there can run here too. A `SKILL.md` without frontmatter gets one, with the first line of its text as the description, because Makima skips a skill without a description. A skill whose folder has a link in it, or more than 200 files or 8 MB, is not copied, and `/inherit` says why.

`/inherit` never writes through a link. A repository can ship `AGENTS.local.md` or `.makima` as a link to a file elsewhere, so when anything on the way to where an item would land is a link, that item is not copied.

Makima already loads the first of `AGENTS.md`, `CLAUDE.md`, `.cursorrules`, `.windsurfrules`, `.clinerules`, `GEMINI.md` and the rest from each project directory, so those are skipped: importing them again would pay for the same text on every request.

## Using it

Type `/inherit` to browse and import one item at a time from a picker.

`/inherit all` does everything in one pass: every rule, skill, memory and MCP server, plus this project's conversations. Conversations are scoped to the project you run it from, so a machine with hundreds of unrelated chats does not turn into hundreds of sessions. If new MCP servers were added, restart Makima afterwards so they connect.

`/inherit conversations` imports every conversation on the machine instead. Each session records the directory its transcript names, so a chat resumes in the project it belongs to rather than the one you imported from. A transcript that records no project is skipped, because there is nowhere to resume it, and one whose directory no longer exists is imported all the same.

`/inherit import-mcp` is the narrower version for MCP only: it takes the servers over into your `mcp.toml`, where they stay whether `mcp` is on or not. It takes the same servers as `mcp`: those in the other agents' config in your home directory, without the ones they keep for another project, the ones they turned off, and the files a repository ships. Those they keep for this project alone stay where they are, as above.

Every import is a no-op when there is nothing new. A rule block is replaced in place, an existing skill or memory is skipped, an MCP server already in `mcp.toml` is left alone, and an already imported conversation is skipped, so running `/inherit all` again is safe.

## Limits

- A conversation is converted to Makima's own message shape. The text, thinking, tool calls and tool results come across; tool output that a source stored separately is dropped. Every call gets its result, so the chat can go on: a call whose result the source does not have gets a note that none was recorded. Copilot Chat keeps only the line it showed for a call, so that line is the result.
- A chat where you went back to an earlier prompt comes across as it was last: Claude Code's other branches, the turns Codex rolled back and the messages Gemini CLI rewound stay behind.
- Gemini CLI chats come from both of its formats, `.json` and the `.jsonl` of v0.39 on.
- Very large transcripts (over 24 MB) are skipped rather than read into memory.
- A memory is copied once. What the other agent adds to the same file later does not follow.
- oh-my-pi's memories come across from its `local` backend. The `mnemopi` database and a `hindsight` server are not read.
