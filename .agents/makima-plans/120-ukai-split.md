# ukai beside makima: processes, handoff and crates

Agreed by luna and philpax on 2026-12-27, after [the review of PR #515](https://github.com/lun-4/makima/pull/515#issuecomment-8109101866) and [the summary of the talk about processes](https://github.com/lun-4/makima/pull/515#issuecomment-8110462606). It changes decisions in `120-ukai.md` and `120-ukai-core.md`; the rows there say so.

## The rule

- makima owns everything about one session. ukai adds machines, projects and threads on top. ukai is a superset of makima that can be left out.
- No crate of makima depends on a crate of ukai or contains its code. What both need exists once, in makima, and makes sense with ukai deleted.
- The Cargo feature `ukai`, which is on by default, decides whether anything of ukai is in the binary: `ukai-cli`, `src/ukai.rs`, the plugin `/rc` and `makima.session.hand_over`. makima builds, passes its tests and works without it.
- The rest of the glue is always compiled: a tab on a session that runs elsewhere and the handoff in `makima-ui`, and `makima-lua/src/session_host/give.rs`. It asks the traits in `makima-lua/src/elsewhere.rs` and knows no daemon. Only the binary passes somebody in who implements them, so without the feature nothing gets there.
- One binary. `makima ukai ...` has all commands of ukai, and a binary started as `ukai` behaves like `makima ukai`.
- One implementation of what a client does with a session. Two that drift apart are what the shared core was made to end.

## Processes

- **makima** is one process, however many sessions are open in it. It has nothing to do with ukai unless the user asks for it. The TUI is still a client of the worker protocol, whose other end is in the same process.
- **The daemon runs no session inside itself.** Each thread is a `makima worker` in a process of its own, over the same protocol. That process is what a spawner can put into a sandbox.
- If makima ends, its sessions end. If the daemon ends, its threads end. Both are resumed from the journal, so a session that was opened again has to be as good as one that never closed. Where it is not (#564), that is a bug.
- Ctrl+Z pauses the agents of makima with it. Threads of the daemon go on.

## Handoff

Three operations. The protocol has room for all of them:

| | From | To | Now |
|---|---|---|---|
| Upgrade, `/rc` | makima | daemon | yes |
| Client | a TUI shows a session that the daemon runs | | yes |
| Downgrade | daemon | makima | later |

Later too: a daemon is updated without cutting its threads. The old one hands them to makima processes, which wait for the new one and hand them on, for example `makima --handoff-from-ukai <old url> --handoff-to-ukai <new url>`. So a request names the session and what the receiver needs, and never assumes that the giver is a TUI or the receiver a daemon.

`/rc`, step by step:

1. makima asks the daemon whether it would take the session. No daemon is an error, and nothing changed.
2. It waits until nothing runs: the turn, tool calls, background jobs, and no question is open. Meanwhile the session goes on as usual, and `/rc` says what it waits for. For a background job it offers to stop it. `/rc` again cancels.
3. It takes no new input, saves, and closes the session, which releases the lease.
4. It asks the daemon to open the session. The request has the id, the folder, the flags of the session, and two things that hold only for the first worker: `--yolo` and `--trust`, and the environment of the shell. The daemon keeps these two in memory and never writes them down.
5. The daemon records the thread in `ukai.db`, starts a worker, and answers once that has the session open.
6. The tab becomes a client of the thread. The other tabs stay as they are.

If the daemon refuses, makima opens the session again and says why. If no answer comes, the lease decides: makima opens the session only when it gets the lease. Else the daemon has it, and the tab stays closed with a message. Two processes never run one session.

`--yolo` and `--trust` follow what makima does without ukai. They count for one run, here until the first worker of the thread ends, and `/rc` says so. `/yolo` is saved with the session and stays.

What is lost: plugin memory that is not in `makima.state`.

## Crates

```
makima-domain <- makima-protocol <- makima-client <- makima-ui <- ukai-tui
makima-json    <-------------------- makima-client <- ukai-core <- ukai-tui, page, phone
makima-storage  <- ukai-store    <- ukai-daemon
ukai-tui, ukai-daemon <- ukai-cli <- the binary, which also has makima's commands
```

- `makima-client` has everything that a client does with one open session: following, sending, the queue, asks, dialogs, drafts. It comes out of `ukai-core/src/thread/`. makima's TUI runs on it too.
- `ukai-core` keeps what is about many machines: enrolment, links, lists, starting a thread, revocation.
- **Rust clients link both natively**: makima's TUI, the ukai TUI and the phone. The page runs them as `ukai-core.wasm`. The phone changes once its Android build was tried. This overrides "one `.wasm` for every client" (luna, 2026-12-24): one source and one set of scenarios, played natively and through the page's own `core.ts`, keep the clients together.
- A panic in the core still ends only the core: the native host catches it and begins again from what was saved. So `panic = "abort"` must never be set.
- There is one screen for a session, and the ukai TUI wraps it.

## Steps

Each leaves everything green, and each is a commit or more.

1. The bugs of the review (section 3), the keys of the ukai TUI, and the small fixes of ukai (section 4).
2. The core natively in the TUI, then on the phone. wasmtime goes.
3. makima's sessions in its own process, and `/rc` as above. The workers of the TUI, custody, the change of store and adopting a live process go. Done. `/rc stop` ends the jobs in the background that it waits for. The request of `/rc` (`GivenThread` in `ukai-protocol`) names no giver.
4. The interfaces between makima and ukai (`SessionsElsewhere`, the request of `/rc`), the feature `ukai` and its checks in CI. Done: `makima-lua/src/elsewhere.rs`, `src/ukai.rs`, `just plain`.
5. `ukai-store`, `ukai-tui`, `ukai-cli` with the name `ukai`, and ukai's own directories. Done. `makima daemon` is `makima ukai daemon` now. The daemon does not start while `ukai.luau`, its plugins or the slots of the TUI are still in makima's directories, and says what to move.
6. Everything that makes machines enrol again, in one update: the directories of step 5, a prefix in front of signed entries, and no `kept` in a revocation. Done, as version 3 of the peer protocol. A daemon with a directory from before writes its projects and own copies anew, with the stamps that they had, and forgets the other nodes.
7. `makima-client`. Done. A `Session` begins where a worker answers, and `ukai-core/src/thread/mod.rs` finds the way there. `ukai-json` is `makima-json` now, and the types of an open session say "session".
8. Tests that play one session through both TUIs, then one screen, then makima's tabs on `makima-client`.
   Begun. The tests are `ukai-tests/tests/daemon_workers/both.rs`. Both TUIs share their components, the places of the parts on screen (`makima-ui/src/components/session_layout.rs`) how a call looks, the rows of stops, compactions, going back and background agents (`components/event_rows.rs`), the form of a plan and the list of agents (`components/task_list.rs`), and `both.rs` compares them. What a draft has and when it is written is decided once: `Composer` for a field for each agent, and `makima-client/src/drafts.rs` for the drafts that a session keeps, which `App` uses. Not yet: the state, the keys and the order of what is drawn, which `App` and `ukai-tui/src/thread.rs` each have for themselves, and the other half of makima's tabs on `Session`.
   makima's tabs have a `Session` each (`makima-ui/src/app/outbox.rs`), which gets the lines of their subscription as they are (`makima-lua/src/wire/passed.rs`). Everything that the user sends, queues, takes back and stops goes through it, and so does what the agents ask. Left, in this order: what is asked and answered without a text of the user (settings, tiers, titles, rewinds, plans, moving to the background, waking, logins), which goes through `SessionClient` and `App::once_answered`; the conversation of each chat, which `App` draws from typed events and a typed copy of the journal, and `ukai-tui/src/talk.rs` from `Items`; then one type for the screen. The second is by far the largest: `Session` shows one agent at a time and the newest page, and makima's tabs need all agents and everything.

A crate for starting workers (`makima-worker` in the review) is not needed once only the daemon starts them.

Also decided:

- A phone cannot revoke. The daemon refuses it, and what a phone signs counts for nobody, whoever passes it on. Who let a node in says whether it is a phone, never the node. If two say different things it is a machine, or a stolen laptop could silence the others. A phone can still have a machine let another one in, and that one has a say until the phone is revoked.
- ukai deletes a folder only if this machine remembers in `ukai.db` that ukai made it.
- Opening a thread that was given up after two crashes only shows it. It goes on with a message (link-11).
