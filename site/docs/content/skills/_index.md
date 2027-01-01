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

A skill is a directory with a `SKILL.md` inside. Makima looks for them every time the `skill` tool runs (and once at startup, to build the list). When two skills share a name, the one found last wins:

1. The builtin skills (`makima-plugin-dev` and `skill-creator` when enabled, plus the hidden `init`)
2. `~/.config/makima/skills/` (Windows: `%APPDATA%\makima\skills\`)
3. The skill folders of other agents in your home directory: `~/.claude/skills/`, `~/.config/opencode/skills/`, `~/.omp/agent/skills/`, `~/.codex/skills/`, `~/.copilot/skills/`
4. `~/.agents/skills/`
5. In your project, walking from the current directory up to the `.git` root, at each step: first the skill folders of other agents (`.claude/skills/`, `.opencode/skills/`, `.github/skills/`, `.codex/skills/`, `.cursor/skills/`), then `.makima/skills/` and `.agents/skills/`

So project skills beat personal ones, Makima's own beat those of other agents, and a skill at the repo root beats one with the same name deeper down. `.agents/skills` is Makima's own, and it is shared with other agents that read it.

The folders of other agents are there so skills you already wrote for them keep working. They are the `skills` kind of [`plugins.inherit`](/docs/inherit/#what-you-can-take), which is on by default. Turn it off to read only Makima's own folders and `.agents/skills`:

```lua
makima.setup({ plugins = { inherit = { skills = false } } })
```

A plugin adds folders of its own by wrapping the `skill.dirs` slot, which returns `{ global = {...}, project = {...} }`.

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

The frontmatter is optional. Without it, the directory name is the skill name and the whole file is the body. An empty body is skipped. The `description` is what the model reads when picking a skill, so make it specific.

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
