+++
title = "ukai"
weight = 26
[extra]
group = "Guides"
+++

# Threads on all your machines

**ukai is experimental.** It is new in Makima 0.8, and commands, settings and formats can still change between versions. Run the same version on all your machines, and expect that an update may ask you to let them in again. The rest of Makima does not need it. What is known to be missing or wrong is in the [open issues](https://github.com/lun-4/makima/issues?q=is%3Aissue+is%3Aopen+label%3Aarea%3A%3Aukai).

You start a refactoring on your laptop, and it would run ten times faster on the desktop in the other room. With ukai you type the message on the laptop, and the thread works on the desktop, with the desktop's files and tools. Close the laptop: the thread goes on.

```
   laptop                             desk
 ┌─────────────┐                 ┌─────────────────────┐
 │ makima ukai │                 │ thread "fix tests"  │
 │      │      │    encrypted    │        │            │
 │   daemon ───┼─────────────────┼───  daemon          │
 └─────────────┘                 └─────────────────────┘
```

## From nothing to a thread on the desk

You need two machines, here a laptop and a desk, and about five minutes.

**1. On both machines**, [install Makima](/docs/quick-start/) in the same version, and log in to a provider. API keys never travel: a thread uses those of the machine it runs on.

```bash
makima auth login
```

**2. On both machines**, start the daemon and leave it running:

```bash
makima ukai daemon
```

It stays in the foreground. To have it always, give it to your own supervisor, for example as a systemd user unit in `~/.config/systemd/user/ukai-daemon.service`:

```ini
[Service]
ExecStart=%h/.local/bin/makima ukai daemon
Restart=on-failure

[Install]
WantedBy=default.target
```

```bash
systemctl --user enable --now ukai-daemon
loginctl enable-linger    # it goes on after you log out
```

**3. On the laptop**, ask for a code. It lets in one device and works for 10 minutes: the command lets in a machine, and the QR code a [phone](#on-your-phone). A machine with the code of a phone is refused, and the other way round:

```bash
makima ukai invite
```

**4. On the desk**, run the command that it printed:

```bash
makima ukai enroll <TICKET>
```

In the TUI, `a` under **Machines** shows the same, and `e` takes a ticket. In the web client it is **Add a device**. The two know each other now, and find each other again after a restart and in another network. All your machines trust each other fully, so only let in what is yours.

**5. On the laptop**, open the TUI in the folder you work on, and press `a`:

```bash
cd ~/code/shop && makima ukai
```

The folder is a project now, and it is the project's *primary*: the one that counts, and that copies are made from.

**6.** Press `n`, and write:

```
@node:desk run the tests and fix what fails
```

`Enter` starts it. The project is copied to the desk, and the thread opens as soon as the copy is there. Close the laptop if you like.

Commit or finish what you are writing first: the git history is checked, but the other files are sent as they are read. A file that something writes to during the copy can arrive half old and half new.

The work happens in the copy on the desk, and nothing comes back by itself. Let the thread push a branch, or fetch from the desk with git.

## Start a thread

Press `n` and write. Three fields above the message say where it goes:

- **Project**: the one of the folder you are in. Without a project the thread gets an empty folder.
- **Machine**: the one with the project's primary. Each machine says what it takes to run there: `has copy`, `will copy · 1.2 GiB`, or `offline`.
- **Model**: what the machine's providers offer.

`Tab` goes to the fields, and `Enter` opens one. Or stay in the text: type `@`, and pick a project or a machine. The mention leaves the message, and the model never sees it.

If the machine has no copy yet, the project is copied first, and the thread opens once it is there. You are asked before a big copy. If the primary is offline, you pick another copy to start from, which may be older. If a daemon stops during the copy, or you close the laptop that has the project, the thread waits with your messages, and goes on once both machines are back.

If the thread cannot take a message that waited, for example because its worker does not start, the message stays and the thread shows the reason. Your next message or opening the thread tries again, in order. If the system kills the daemon in the very moment it hands a message over, the agent may get that message twice. It never gets lost.

`Ctrl+R` in the list of models asks the providers again. Otherwise the list may be a minute old, but a login or a logout shows at once.

A thread stays on its machine and in its project for good. The row at the top says which.

## In a thread

A thread looks like a session of `makima`, with the commands, permissions and plugin windows you know. Plugins and keymaps are those of the machine it runs on, and so are the files behind `@`. `!` runs a shell command there, `/btw` [asks something beside the conversation](/docs/agent-work/#isolated-questions), and `/login` logs that machine in.

| Key | |
|---|---|
| `Alt+Q` | Back to the threads. Whatever the thread does goes on |
| `Esc` twice | Go back to an earlier prompt, when the agent rests |
| `Ctrl+R` | The prompts you sent earlier on the machine of the thread. `Enter` puts one into the input, and `Ctrl+D` twice deletes it. What you were writing comes back after the newest, with its images. Images without a text stay with the prompt |
| `Ctrl+T` | Show the plan, or hide it |
| `Ctrl+O` | Edit the plan |
| `Ctrl+F` | Search in the thread |
| `Shift` + mouse wheel | Moves a plugin window sideways that has more to the side. Everything else scrolls as usual |
| `Ctrl+C` | As always: clears the input, cancels the turn, and with nothing left to do goes back to the threads |

The web client and the Android app can do the same. **Go back** and **Plan** are buttons in the browser, and in the menu of the thread in the app. The browser keeps `Ctrl+R` for itself, so there `/history` lists the earlier prompts, and the app has **Earlier prompts** in the menu of the thread. Once you chose one there, **Back to the draft** above the input brings back what you were writing. To search, use the search of the browser. The app has none.

A few things are different from a session:

- **A plan starts with the context it was written in.** A session can also clear the context first. A thread cannot, because that begins a new session, and a thread is one session for good. Start a new thread and give it the plan instead.
- **The output of `!` is gone once you leave the thread.** The agent still knows it, unless you wrote `!!`. A command that runs when you leave goes on to its end, as long as the client is there. Come back meanwhile, and it is on screen again and can be stopped.
- **The splash stands still**, because each of its frames would have to cross the network.
- **The list of models** has no recent ones on top. Thinking has a menu of its own.
- **`/sessions` lists the threads of all projects and machines.** Each row says where its thread is. A thread cannot delete itself from there.
- **`/theme` is for the TUI.** The other two have their own look.
- **A thread cannot ask whether you trust its folder.** If nobody said so on its machine yet, the thread runs without the project's own `.makima/` settings, MCP servers and `.env`, and says so when it starts. Run `makima trust add` in the folder on that machine, then stop the thread and write to it.

Several of your machines can look at one thread. A permission or a question shows up on all of them, and the first answer counts. The others see who gave it, as in `answered on laptop`.

It takes no answer in the moment it appears, so that a tap or a key that was meant for something else allows nothing. While you write a message, it waits until you pause for two seconds. The same goes for a plan that comes up when the agent is done with it.

When the connection breaks, the row at the top says so, and for how long. What you see is how it was before. The thread goes on meanwhile, and once the connection is back you get everything you missed. Until then you cannot send anything. A permission or a question stays on screen, and you can answer it: your answer goes out once the connection is back, if the thread still waits for it.

## Jobs in the background

A thread that nobody watches keeps running while it has something to do. A turn counts, and so does a [call in the background](/docs/agent-work/#background-calls), such as a dev server or a long build. Once neither is left and nobody watches, the thread rests after 15 minutes. Timers of your plugins do not count, nor do jobs that they start with `owner = "plugin"`: those end with the rest, and nothing starts them again before the thread wakes. If the machine could not save the end of it, for example because the disk is full, the thread says so and stays awake until it can. The next message wakes it.

A thread that only has calls in the background shows `1 job running` instead of `idle`. A dev server never ends by itself, so such a thread keeps running until one of these happens:

- You ask the agent to stop the job. It has the `task_stop` tool for that.
- You stop the thread: `s` in the list, **Stop** in the browser, or `makima ukai thread stop <ID>`. That also ends a turn, as `Esc` in the thread does: what the agent said so far stays, marked as cut off. It does not go on when you open the thread again, and messages that waited for it go in with your next one. With that the agent hears that the job was cut off.
- The daemon stops. A turn goes on when the daemon is back, but a job does not.

## The lists

Hints at the bottom show the keys of each list. `1` to `4` or `Tab` switch between them, and `q` quits.

- **Threads**, newest first. `!` marks one that waits for you. Threads on a machine that is offline are grey. You can open one: it says `desk is offline`, and what was said appears once the machine is back.
- **Projects**, with their folders on each machine. If you moved the primary, press `l` and say where it is now. If the folder of a copy is gone, press `c` on it to copy it again. `x` on a copy shows the folder and asks before it deletes it. `p` on a copy makes it the primary, and the old primary becomes a copy. `x` on a project only forgets it.
- **Machines**. `r` revokes one for good, for example a stolen laptop or a lost phone. It tells you first which others go with it, as far as it knows: machines that you only know through it. That includes one that the revoked machine came in through, because it may be the thief's. `Space` keeps one of them. A machine that you keep stays one of yours for the machine you sit at. The kept machine itself only hears that the one it came in through is out, and it cannot tell whether you kept it or a machine of the thief did. So it trusts only itself and the machines it let in, and its list of machines says that it has to be enrolled again: run `makima ukai invite` on a machine that you trust, and `makima ukai enroll <TICKET>` on the kept one. One that you do not keep is out for good under its key, like the revoked one. It only comes back as a new machine, once its `ukai.db` was moved away, and that loses what [moving it away](#what-it-does-not-do) loses. After a theft, look through the list and revoke every machine that you do not know: the thief may have let one in that this does not name. It also lists what the revoked machines had revoked themselves, and `Space` lets one of those back in. The list changes with what you choose, and what it says is what happens. If the machine you sit at would be out itself by this, for example because you keep one that had revoked it, nothing is changed and makima says why. If another machine had revoked the one you sit at and you undo that, what yours had revoked before counts again, and the list does not name it.
- **Plugins** of this machine's daemon, with what is wrong with them. See [ukai Plugins](/docs/ukai-plugins/).

You can leave a thread right after you sent a message: it still goes out. What you did not send is there again when you come back, as [below](#what-you-wrote-stays). A file that you edit in a thread while the connection breaks is saved once it is back. If it cannot be saved, makima shows you your text. An editor that returns at once, like `code` without `--wait`, can go on writing while the thread is on screen. The TUI deletes the copy that the editor writes into only once the file has the text, and otherwise tells you where it is. In the browser, an editor that you close with something unsaved in it asks first.

If the folder of a thread is gone, you can still open the thread and read it, but nothing can run there. The thread says what helps: `l` if you moved the project, `c` to copy it again. After that it goes on where it stopped.

## What you wrote stays

You write half a message on the train, and then comes a tunnel. The TUI, the web client and the Android app all do the same:

- **What you did not send stays.** Each thread keeps its text where you wrote it: in the TUI of that machine, in that browser with all its tabs, or in the app. It is there after you close them too. Your other devices do not have it. Images that you attached stay until you close the TUI, the page or the app.
- **What did not arrive comes back.** If the connection breaks before the thread has your message, the message is in the field again, and a notice warns you that it may have arrived after all. Look before you send it again: nothing is ever sent twice by itself.
- **What waits comes back when you stop.** A message that you send during a turn waits above the field, where you can edit or delete it. **Stop**, or `Esc` in the TUI, ends the turn and puts what still waits back into the field. **Edit** needs an empty field.
- **What comes back does not mix with what you wrote.** A message that did not arrive goes before what you wrote meanwhile, and one that waited when you stopped goes below it, with an empty line between. If the field was empty when you stopped, you go on in a new line below the message. Its images come back with it.

`/login` in the app waits up to 10 minutes while you are in the browser. If the connection breaks meanwhile, the login ends, and a notice says so.

Text that begins with `/` is a [command](/docs/commands/). If the thread does not know it, it is back in the field with the reason, and the model never sees it. To send such a text as a message, begin it with `//`. The agent gets it with one `/`, as in makima: `//usr/bin is full` arrives as `/usr/bin is full`.

## In a browser

On the machine itself, no setup is needed. Run this and open the address it prints:

```bash
makima ukai web
```

The address works once and for two minutes. After that this browser stays logged in, and `http://127.0.0.1:7745` is enough. You get the same threads, permissions, commands and plugin windows as in the TUI. Keys that plugins bind work too, apart from those the browser keeps for itself, such as `Ctrl+T` and `Ctrl+R`. **Keys** at the top of a thread lists them, so a phone can use them as well. **Revoke** under **Machines** shows the same choices as in the TUI before it does anything, and says so once the machine is shut out.

**Forget this browser** under **Machines** logs this browser out, on the daemon too. `makima ukai web --logins` lists the browsers that are logged in, `makima ukai web --log-out LOGIN` ends one of them, and `makima ukai web --log-out` ends all browser sessions of this machine at once.

The browser keeps its login, and the port is open to everybody who has an account on this machine. So use the page on a machine whose users you trust, and start the daemon with `--web off` on one that you share with others.

Only this machine can open the page. There is no way to serve it to your network: for that, make your phone one of your devices.

## On your phone

You wait for a train, and the thread at home wants to know whether it may run the migration. With your phone enrolled, you tap `Allow`.

```
   phone                     iroh relay                  desk
 ┌─────────┐                ┌──────────┐            ┌──────────┐
 │ browser ┼── encrypted ───┼──────────┼────────────┼─ daemon  │
 └─────────┘                └──────────┘            └──────────┘
```

A phone's browser needs the page from an `https://` address, so put it on any web server that has one. These are plain files with no secrets in them, and the server never sees your threads:

```bash
makima ukai web --export site/       # copy this folder to your web server
makima ukai daemon --phone-page https://example.org/ukai/
```

Then make a code as [for a machine](#from-nothing-to-a-thread-on-the-desk), with `makima ukai invite`, and scan it with the phone's camera. The phone gets a key of its own, which never leaves its browser, and from then on it reaches all your machines. If one is off, it goes through another. Export the files again after you update makima.

A few things to know about it:

- Whoever holds the unlocked phone can run commands on your machines. If you lose it, revoke it on one of your computers. Its connection ends at once, and it cannot come back. Threads that it started go on, so stop those that you do not want. A phone itself cannot revoke anything: your machines refuse it, and ignore what a phone says about others. Each device says once, when it makes its key, whether it is a phone, and nobody else can change that. One that says both counts as a phone. But a thief with changed software can let in another device that says it is a machine, and what that one says counts until you revoke it. So look through the list of machines afterwards, and revoke every one that you do not know. Machines you added with a code from that phone go with it unless you keep them. Revoke it on a machine that you did not add that way, or your other machines shut that one out too.
- Whoever controls the web server controls the page, and with it what your phone may do. Use a server you trust.
- The phone needs a relay, so it does not work with `--relay off`. The relay sees who talks to whom and how much, but not what.
- If the browser's data is deleted, the key is gone too, and so is what you did not send. Revoke the old entry and scan a new code.

There is also an app for Android. It is an experiment, and you [build it yourself](https://github.com/lun-4/makima/blob/mistress/android/README.md). It scans the same code, needs no web server, and treats your messages as the web client does. It does not show the windows and pickers of plugins. A command that knows this answers in text, as `/btw` does.

## After an update

A daemon that runs stays on the version it began with, and so do its threads. Restart it after you update makima on that machine:

```bash
systemctl --user restart ukai-daemon    # or as you run it
```

Turns go on when the daemon is back. [Jobs in the background](#jobs-in-the-background) do not.

## Where ukai keeps its files

Beside the [directories of makima](/docs/configuration/#directory-layout), with `ukai` in place of `makima`:

| Purpose | Linux / macOS | What is in it |
|---------|---------------|---------------|
| Config | `~/.config/ukai/` | `ukai.luau`, and your [plugins](/docs/ukai-plugins/) in `plugins/` |
| State | `~/.local/state/ukai/` | `ukai.db` (machines, projects, which sessions are threads), how to find the daemon, and what you typed in the TUI and did not send (`tui/`) |
| Data | `~/.local/share/ukai/` | Copies of projects (`projects/`), and the folders of threads without a project (`scratch/`) |

On Windows all of it is in `%APPDATA%\ukai\`. The sessions of threads are in `makima.db` like all others.

## What it does not do

- **Copies are not kept in sync.** A copy is made once. After that it is a folder of its own, so use git between them.
- **A thread never moves.** To go on elsewhere, start another one there.
- **A machine that is off is off.** You see its threads in the list as they were, but you cannot read them until it is back.
- **Nobody shares.** There are no accounts and no read-only access: whoever is in, is you.
- **Versions should match.** Machines with very different versions of makima refuse to work together, and say which one to update. The list of machines says so too. They still tell each other which devices are yours, so a device that you revoke is out everywhere. A machine of 0.8.0 is refused altogether, as entries are signed in another way now. After that update, every machine and phone has to be enrolled again: a daemon refuses the `ukai.db` of 0.8.0, so move that file away first. Without it a machine forgets its projects, which you add again, and its threads, whose sessions stay in `makima.db` but are no longer listed. The copies of projects that ukai made stay on the disk, and you delete them by hand.
- **A thread that crashes goes on once.** If the process of a thread dies in the middle of a turn, another one goes on with the turn within half a minute. If that happens again within an hour, the thread stays failed until you send a message, and you get the notice "A thread failed". To open the thread only shows it: the turn is over, and the thread goes on with your next message. The same goes for a daemon that dies, but then only the list of threads says so. A restart does not forget the first time. If you stop the daemon yourself, that does not count.
- **A killed thread may leave something running.** If the system kills the process of a thread, for example because memory ran out, on Linux the command of a running tool ends with it. What that command had started may go on, and on macOS so does the command. In every other case all of it ends.
- **A sleeping phone hears nothing.** The page shows what waits for you once you open it. It sends no push notifications.

## Good to know

- `ukai` is a shorter name for `makima ukai`, if you installed makima with the install script or nix: `ukai nodes` is `makima ukai nodes`.
- `ui` settings in `init.lua` do not count here, because this TUI runs no plugins of its own. The theme is the one you picked last with `/theme`, here or in `makima`.
- "no provider configured on desk" means that nobody logged in there yet: run `makima auth login` on that machine.
- Hand a running `makima` session to the daemon with [`/rc`](/docs/cli/#hand-a-session-to-the-daemon-with-rc), and it shows up as a thread. On the machine that runs a thread, `makima -c <ID>`, `makima -l` and the session picker open it in the makima TUI too.
- Everything here also works from [scripts](/docs/cli/#threads-on-any-machine).
