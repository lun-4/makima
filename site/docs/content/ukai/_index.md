+++
title = "ukai"
weight = 26
[extra]
group = "Guides"
+++

# Threads on all your machines

You start a refactoring on your laptop, and it would run ten times faster on the desktop in the other room. With ukai you type the message on the laptop, and the thread works on the desktop, with the desktop's files and tools. Close the laptop: the thread goes on.

```
   laptop                             desk
 ┌─────────────┐                 ┌─────────────────────┐
 │ makima ukai │                 │ thread "fix tests"  │
 │      │      │    encrypted    │        │            │
 │   daemon ───┼─────────────────┼───  daemon          │
 └─────────────┘                 └─────────────────────┘
```

## Set it up

Every machine runs a daemon. Keep it alive with your own supervisor, for example a systemd user unit:

```bash
makima daemon
```

Then open the TUI on one of them:

```bash
makima ukai
```

To let another machine in, go to **Machines**, press `t`, and run the command it shows on the other machine. All your machines trust each other fully, so only let in what is yours.

To share a folder, start `makima ukai` in it and press `a`. It is a project now, and this folder is its primary: the one that counts, and that copies are made from.

## Start a thread

Press `n` and write. Three fields above the message say where it goes:

- **Project**: the one of the folder you are in. Without a project the thread gets an empty folder.
- **Machine**: the one with the project's primary. Each machine says what it takes to run there: `has copy`, `will copy · 1.2 GiB`, or `offline`.
- **Model**: what the machine's providers offer.

`Tab` goes to the fields, and `Enter` opens one. Or stay in the text: type `@`, and pick a project or a machine. The mention leaves the message, and the model never sees it.

If the machine has no copy yet, the project is copied first, and the thread opens once it is there. You are asked before a big copy. If the primary is offline, you pick another copy to start from, which may be older.

A thread stays on its machine and in its project for good. The row at the top says which.

## In a thread

A thread looks and works like a session of `makima`: the same input, commands, pickers and plugin windows. Plugins and keymaps are those of the machine it runs on, and so are the files behind `@`.

| Key | |
|---|---|
| `Alt+Q` | Back to the threads. Whatever the thread does goes on |
| `Ctrl+C` | As always: clears the input, cancels the turn, and with nothing left to do goes back to the threads |

Several of your machines can look at one thread. A permission or a question shows up on all of them, and the first answer counts. The others see who gave it, as in `answered on laptop`.

When the connection breaks, the row at the top says so, and for how long. What you see is how it was before. The thread goes on meanwhile, and once the connection is back you get everything you missed. Until then you cannot send anything.

## The lists

Hints at the bottom show the keys of each list. `1` to `4` or `Tab` switch between them, and `q` quits.

- **Threads**, newest first. `!` marks one that waits for you. Threads on a machine that is offline are grey, and open once it is back.
- **Projects**, with their folders on each machine. If you moved the primary, press `l` and say where it is now. If the folder of a copy is gone, press `c` on it to copy it again. `x` on a copy shows the folder and asks before it deletes it. `x` on a project only forgets it.
- **Machines**. `r` revokes one for good, for example a stolen laptop. It tells you first which others go with it.
- **Plugins** of this machine's daemon, with what is wrong with them. See [ukai Plugins](/docs/ukai-plugins/).

## Good to know

- `ui` settings in `init.lua` do not count here, because this TUI runs no plugins of its own. The theme is the one you picked last with `/theme` in `makima`.
- API keys stay on each machine. A thread uses those of the machine it runs on, so run `makima auth login` there once.
- Hand a running `makima` session to the daemon with [`/rc`](/docs/cli/#hand-a-session-to-the-daemon-with-rc), and it shows up as a thread.
- Everything here also works from [scripts](/docs/cli/#threads-on-any-machine).
