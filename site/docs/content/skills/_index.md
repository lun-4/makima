+++
title = "Skills"
weight = 20
[extra]
group = "Guides"
+++

# Skills

A skill is a short Markdown how-to that the agent loads only when it needs it. The `skill` tool shows the agent what is available, and when it picks one, the file drops into the conversation and the agent follows it.

Write one for anything you keep explaining: how you cut a release, how you write a makima plugin, how a PR should look in this repo. `AGENTS.md` is always in context and always costs tokens. A skill costs nothing until it is loaded, only its name and description sit in the tool list. So big skills are fine.

## Where skills live

A skill is a directory with a `SKILL.md` inside. Makima looks for them every time the `skill` tool runs (and once at startup, to build the list). It reads two groups of folders.

Makima's own are always read, whatever your plugin settings say:

- `~/.config/makima/skills/` (Windows: `%APPDATA%\makima\skills\`)
- `~/.agents/skills/`
- in your project, `.makima/skills/` and `.agents/skills/`

`.agents/skills` is Makima's own, and it is shared with other agents that read it.

The folders of other agents are there so skills you already wrote for them keep working:

| Agent | In your home directory | In your project |
|-------|------------------------|-----------------|
| Claude Code | `~/.claude/skills/`, and its commands in `~/.claude/commands/` | `.claude/skills/`, `.claude/commands/` |
| opencode | `~/.config/opencode/skills/` | `.opencode/skills/` |
| oh-my-pi | `~/.omp/agent/skills/` | |
| Codex | `~/.codex/skills/` | `.codex/skills/` |
| Copilot | `~/.copilot/skills/` | `.github/skills/` |
| Cursor | | `.cursor/skills/` |

They are the `skills` kind of [`plugins.inherit`](/docs/inherit/#what-you-can-take), which is on by default. Turn it off, or turn the whole `inherit` plugin off, and Makima reads only its own folders:

```lua
makima.setup({ plugins = { inherit = { skills = false } } })
```

In the project, Makima looks in each folder from the current directory up to the `.git` root. When two skills share a name, this decides which one you get:

1. Makima's own always win over those of other agents, wherever either of them is.
2. Among Makima's own: a project skill beats `~/.agents/skills/`, which beats `~/.config/makima/skills/`, which beats a builtin skill of the same name.
3. A skill at the repo root beats one with the same name deeper down.

A plugin adds folders of its own by wrapping the `skill.dirs` slot, which returns `{ global = {...}, project = {...} }`. Makima's own win over those too.

Only `SKILL.md` is read. If you want extra notes, put them in files next to it and link them from the body, like `./notes.md`.

## Writing one

Make a directory under `.makima/skills/` and put a `SKILL.md` in it:

```
.makima/skills/git-release/SKILL.md
```

```markdown
---
name: git-release
description: Cut a tagged release and open the changelog PR
---

## Steps

1. Read `CHANGELOG.md` and the commits since the last tag.
2. Propose a semver bump and a short release summary.
3. Only tag after the user confirms.
```

The `description` is required: it is what the model reads when picking a skill, so make it specific. `name` is optional, and without it the directory name is the skill name. A skill whose `description` is missing or empty, or whose `name` or `description` is not text, is skipped, and Makima tells you which file it was. The others load as usual. An empty body is skipped too.

## Keep a skill out of the model's list

Some skills you only run yourself, like a deploy step. Add this top-level key:

```markdown
---
name: deploy
description: Deploy the application to production
disable-model-invocation: true
---
```

The skill drops out of the list the model reads, so it costs no tokens and the model is never told about it. It still works when you type `@skill:deploy` and send the message: the model gets a token naming the skill and loads it with the skill tool. Completion still offers it.

The value can be `true`, `yes`, `on`, or `1`, in any letter case, matching Claude Code's accepted spellings. Any other value, including `false`, leaves the skill visible.

## How it gets used

The `skill` tool lists every skill it found that has not opted out, the agent calls it with a name and gets the body back. A wrong name errors and reprints the list so the model can pick again.

Skills are not slash commands: typing `/git-release` does nothing unless you also add a [custom command](/docs/commands/#custom-commands). Ask the agent to use a skill, or let it pick one on its own.

## Builtin skills

Makima ships three skills.

`makima-plugin-dev` teaches the agent how to write makima Lua plugins. On load it writes the full Lua API reference to a file in the state dir, so the agent can read it in pieces instead of swallowing it whole. It carries the same guide you can read in [Plugins](/docs/plugins/), so "write me a plugin that ..." is usually enough. Turn it off if you never write plugins:

```lua
-- ~/.config/makima/init.lua
makima.setup({
    plugins = {
        skill = { plugin_dev = false },
    },
})
```

`init` writes an `AGENTS.md` for the current project. It sends a research subagent to explore the codebase, then writes the file itself from the report. It is hidden from the model's list (`disable-model-invocation`), so it costs no prompt tokens. Summon it yourself by typing `@skill:init` and sending the message.

`skill-creator` writes, reviews, and tests skills. It is on by default. It interviews you, picks the project or personal location, drafts the frontmatter and body, validates the result by running the skill's own commands, and suggests trigger tests. Turn it off if you never write skills with `skill = { skill_creator = false }`.
