# One core for the clients of ukai?

Read and measured at `e43e5d345`. Nothing in the repository was changed. The probe is in `/root/shared-core/probe` (not committed): `run.sh` builds and measures, `bench/diff.mjs` feeds the same messages to `thread.ts` and to the phone's Rust.

## Answer

**Do not put the web client on a wasm core now. Do these instead, in this order:**

1. Fix the differences listed below (small patches).
2. Run one scenario suite against both implementations. The probe shows that this works.
3. Move rules that no client should have into the worker or `makima-protocol`. This is the only step that helps the TUI too.
4. Split the pure part out of `ukai-phone`. It is cheap and useful by itself.
5. Decide about wasm again once Android gets subagents, images or plugin windows. Until then the core lacks most of what the web client needs.

Why: the part that is the same twice is about 900 to 1,000 lines of TypeScript. Replacing it takes about as many new lines of Rust and glue. The page on loopback would grow from 105 KB to about 370 KB and open long threads slower.

The journal reducers, which look like the riskiest copy, agree already: 3,000 random journals, no difference. The bugs are in the live state around them.

## 1. The core

### What `ukai-phone` is made of

4,402 lines without tests, 581 lines of unit tests. It has no tokio: it runs on `smol`, and tokio is only inside `ukai-net`.

| Part | Lines | State |
|---|---|---|
| `journal.rs`, `calls.rs`, `asks.rs` | 756 | Pure today. They compile to wasm unchanged. |
| `thread.rs`: `hang_up`, `command*`, `hear*`, `happened`, `opened`, `status`, `tell_*` | about 660 of 1,152 | Pure once `.await` is gone. A script did it for the probe: `Wire` became a buffer of lines, the listener a list of view changes, `now_ms` an argument. |
| `thread.rs`: `run`, `follow`, `rest`, `wait_until_reachable`, `converse`, `ThreadHandle` | about 490 | Shell: timers, flume, `Hub`, UniFFI |
| `hub.rs`: `Known` and `world()`; `daemon.rs`: `List` and `hear_*` | about 260 of 525 | Pure or nearly |
| `peer.rs`: `merge`, message types, order of the greeting; `vault.rs`: `Kept`, `machines_to_try`; `ticket.rs` | about 200 of 368 | Pure. `greet` and `gossip` take a `ukai_net::Link`. |
| `failure.rs` | 97 | Pure but for `dialing(NetError)` |
| `api.rs` | 405 | Plain types with UniFFI derives, callback traits |
| `phone.rs`, `core.rs`, `wire.rs`, `time.rs`, `android.rs`, `lib.rs` | about 1,100 | Shell: dialing, executor, keystore, JNI |

About 2,000 lines are core and 2,400 are shell.

### Crates

```
ukai-core      no I/O. hear(line), act(action), lost(reason, now), tick(now)
  |            -> outgoing lines, view changes, "wake me at"
  |            deps: makima-protocol, makima-domain, ukai-protocol, serde
  +-- ukai-phone      smol, ukai-net, keystore, UniFFI
  +-- ukai-web/net    wasm-bindgen; the page keeps its WebSocket or iroh stream
```

UniFFI derives can sit behind a feature of `ukai-core`, so that types are not written twice. `uuid` needs its `js` feature for wasm. An architecture test must keep `smol`, `std::time` and `ukai-net` out.

### What stays in TypeScript

React, Markdown, scrolling, drafts with images, and the socket stay in any case.

The app has none of these: images to send, plugin windows, pickers of plugins, bars, toasts, hints, keymaps, the editor, menus of an open thread (model, mode, thinking, permissions), command and file completion, input history, other agents than the main one, who wrote a message, context and cost, moving a call to the background, taking back one queued message, session requests of plugins, revoking and inviting, managing projects.

So a core for the web first has to learn, beyond what the phone needs: a conversation for each agent, setups by generation, picture data, styled tool bodies, `messages()` and `usage()` for plugins. That is about 500 to 700 lines of Rust which Android does not use.

### The interface to wasm

wasm-bindgen with JSON strings, and the TypeScript types from `makima-docgen/src/gen_web`, which writes `generated/*.ts` already.

- Typed wasm-bindgen structs cost glue for each type and cannot express Rust enums with data well.
- JSON is fast enough where it matters. One delta with its view takes 0.01 to 0.02 ms at 2 KB of live text and 0.1 to 0.2 ms at 100 KB.
- Only the first view of a long thread is noticeable (39 to 102 ms to encode, 15 ms to parse). Hand it out in parts.

### The TUI

It draws makima's own `App` from typed agent events and the full journal projection. Its client is `makima-lua/src/wire/session.rs` with `makima-agent/src/journal/replica.rs`. That is a third implementation, and this core cannot replace it.

What can be shared with it is rules, not views:

| Rule | Today | Better |
|---|---|---|
| Where a replay goes on (`Cursor`) | Four copies: `replica.rs:137`, `ukai-phone/src/journal.rs:410`, `journal.ts:270`, `tests/support/follower.rs:100` | `makima-protocol::subscribe` |
| Stop with messages in the queue | The worker drops them (`makima-agent/src/actor/cut.rs:92`). Only the phone takes them out first. | The worker names the dropped entries in `SESSION_CANCELLED` |
| Live text for who joins or comes back | The phone writes `…`, the TUI redraws at the end, the web shows the rest only | The worker sends the text so far after the subscription |
| Why the last turn failed | Known only to who was there | A field of `InputState` |
| Slash commands: unknown, `//`, alias | The TUI uses `classify_input`, the others a local guess | The worker decides, clients send the text |
| Input history | Written by each client, never by the phone | The worker writes it when it admits a prompt of the user |
| A retry voids the streamed text | Only the TUI knows (`app/mod.rs:3226`) | Say it on `SessionEvent::Retry` |

## 2. Measurements

On kotys (Ryzen 5 5500, node 22.23.1), rustc stable, `opt-level = "z"`, LTO, then `wasm-opt -Oz` as in `net/build.sh`. Bytes:

| | Raw from cargo | After wasm-opt | gzip -9 |
|---|---|---|---|
| Journal and calls only | 546,637 | 220,959 | 91,199 |
| Whole thread state (journal, asks, input, status, sending) | 2,223,664 | 774,128 | 262,039 |
| The same with `opt-level = 3` | 1,457,756 | 982,496 | 329,801 |
| `net.wasm`, rebuilt | 3,974,924 | 1,947,110 | 868,539 |
| `net.wasm` with the thread state in it | 5,053,710 | 2,563,994 | 1,093,509 |
| `net.wasm` as committed | | 1,944,142 | 868,186 |
| `app.js` as committed | | 340,962 | 104,983 |

- **Phone page:** 225 KB more to load, 23 % more than today's 0.98 MB.
- **Loopback page:** it loads no wasm today. With the core it goes from 105 KB to about 370 KB, minus a few KB of TypeScript that goes.
- Most of the size is serde code for the protocol's types, not logic.

A journal of 20,000 synthetic records (22.7 MB of lines, 21,536 items), from bytes to items in JavaScript:

| | Warm, median of 9 | First run in a new process |
|---|---|---|
| TypeScript | 101 ms | 264 to 304 ms |
| wasm, `opt-level = 3` | 160 ms | 473 ms |
| wasm, `opt-level = "z"` | 331 ms | 765 ms |

- wasm is 1.6 to 3.3 times slower. Each record is decoded twice in Rust (to a `Value`, then to a type), and all items cross as JSON at the end. The first can be improved.
- Memory: wasm 84 MB after several runs in one instance (it never shrinks), TypeScript 26 MB of heap for one journal.
- Not measured: a real phone, a real journal, or a browser. The whole `Thread` class was not timed either, only its journal.

## 3. Where they differ today

**How checked:** P = both were run in the probe with the same messages. C = read in the code only. Paths: web in `ukai-web/app/src`, phone in `ukai-phone/src`, Kotlin in `android/app/src/main/kotlin/pm/l4/ukai`, TUI in `makima-ui/src`.

### Something is lost

| # | What the user notices | Web | Phone | Right | |
|---|---|---|---|---|---|
| 1 | **Stop throws away the messages that wait in the queue.** The TUI does it too (`app/mod.rs:2856`). | `thread.ts:962` only cancels | `thread.rs:622`, `:672` takes them out, and they return to the field | Phone. Best in the worker. | P, worker C |
| 2 | **A refused message is only in a notice, which goes after 15 s or with the next notice. Its images are gone.** The text can be recalled with the up arrow, which a touch keyboard lacks. | `thread.ts:947`, `app.tsx:199` | Back in the field: `OpenThread.kt:62` | Phone | P, Kotlin C |
| 3 | "Take it back" on a queued message deletes it | `thread.ts:975` ignores the answer, `ui/thread.tsx:283` | Has no such button | Neither. The answer carries the text for this (`queue.rs`, `QueueRemoveResult`). | C |
| 4 | One record that the page cannot read loses the rest of that chunk without a word. Over iroh the link ends instead. | `rpc.ts:85`, `journal.ts:223`, `phone.ts:279` | Skips that one: `wire.rs:119`, `journal.rs:205` | Phone | P, iroh C |
| 5 | When another client closes the session, the page looks connected and hears nothing more | `thread.ts:620` ignores `UNSUBSCRIBED` | `thread.rs:852` opens it again | Phone | P |
| 6 | An answer given just as the link breaks has to be given again | `thread.ts:365` | `thread.rs:314`, `OpenThread.kt:58` | TUI: it sends it again (`makima-lua/src/wire/session.rs:991`, `:1030`) | C |

### Something wrong is shown

| # | What the user notices | Web | Phone | Right | |
|---|---|---|---|---|---|
| 7 | **After a retry the beginning of the answer is there twice** ("Hello worHello world"), until the record comes | `thread.ts:657`, `:689` | `thread.rs:907`, `:921` | TUI: it clears the text (`app/mod.rs:3226`). Both are wrong. | P |
| 8 | "Trying again" stays under the text that streams again | `thread.ts:689`, never reset by a delta | `thread.rs:911` clears it | Phone | P |
| 9 | **After a lost link an answer starts in the middle, with no sign of it** | `thread.ts:504` drops what was there | `thread.rs:771`, `:908` keeps it and marks the gap | Phone. Best: the worker sends the text so far. | P |
| 10 | The reason of a failed turn goes when a background job ends | `thread.ts:679` | `thread.rs:944` keeps it | Phone | P |
| 11 | A failed turn is told twice, in the thread and in a notice | `thread.ts:950` | `thread.rs:1033` | Phone | P |
| 12 | An old failure stays after a slash command is sent | `thread.ts:923`; only `prompt` clears it (`:910`) | `thread.rs:698` | Phone | P |
| 13 | Of several calls at once, one that is done looks as if it runs until all are done | `ui/thread.tsx:65` waits for the record | `calls.rs:110` uses `tool_done` | Phone | P |
| 14 | A call whose tool the worker lacks reads "bash bash". Without any header, the web takes the first text of the input and not the description. | `ui/thread.tsx:51`, `:92` | `calls.rs:112`, `:162` | Phone | C |
| 15 | A running call that has no live buffer shows its first 12 lines, so nothing seems to happen | `ui/thread.tsx:101`, `:107` | The last lines: `calls.rs:126` | Phone | C |
| 16 | "answered on desk" stays under the thread until the next ask | `thread.ts:545`, `:758`, `ui/asks.tsx:161` | A notice: `thread.rs:822` | Phone, TUI | C |
| 17 | An error that a plugin posts looks like any other note | `journal.ts:181` drops the level | `journal.rs:264` | Phone | C |
| 18 | When the folder goes during a turn, "Working" and the live text stay | `thread.ts:425` | `thread.rs:427` clears both | Phone | C |
| 19 | Of a very old log, whose messages name no agent, only the newer part is shown | `journal.ts:133`, `:176` | `journal.rs:287` | Phone. Seen with a made-up log only. | P |

### Input

| # | What the user notices | Web | Phone | Right | |
|---|---|---|---|---|---|
| 20 | **`/compcat` with a typo goes to the model as a message** | `thread.ts:337` | `thread.rs:701` | TUI and worker: "unknown command" (`makima-commands/src/dispatch.rs:88`). Both are wrong. | P |
| 21 | `//x` reaches the model with both slashes | same | same | Worker: strips one (`dispatch.rs:243`). Both are wrong. | C |
| 22 | `/ compact` (with a blank) | Goes to the model | Is run as a command, which the worker refuses | Phone's result is closer to the TUI, by accident | P |
| 23 | What was sent from the phone is not in the history of other clients | `thread.ts:463` | Never written | Web. Best in the worker. | C |
| 24 | `@prefix:value` that a plugin expands stays as typed. I found no bundled plugin that has one. | no code | no code | TUI (`app/queue.rs:225`) | C |

### Connection and lists

| # | What the user notices | Web | Phone | Right | |
|---|---|---|---|---|---|
| 25 | **With the first machine off, the page waits up to 15 s for each machine in turn** | `phone.ts:22`, `#any` | Next one after 3 s beside it: `phone.rs:32`, `:176` | Phone | C |
| 26 | A thread just started shows "This thread is not there." until the list comes | `app.tsx:143`, `:288` | Waits 2 s: `thread.rs:63`, `:387` | Phone | C |
| 27 | A thread on a machine that is off cannot be opened | `ui/lists.tsx:71` | Opens and says "desk is offline": `thread.rs:383` | A matter of taste. The phone says why. | C |
| 28 | A picker that a plugin opens after the phone acted last fails, and no other client is asked | Shows it | `thread.rs:997`, `makima-lua/src/wire/worker.rs:1486` | Web. The worker could ask the next client. | C |
| 29 | News about the thread on screen pop up over it | `daemon.ts:270` | `daemon.rs:251` | TUI drops them (`ukai/daemon.rs:167`) | C |
| 30 | News without a body end in ": " | `daemon.ts:272` | `daemon.rs:256`, only when the body is empty and not absent | Web | C |

**Same in both:** forks, compactions, groups, hidden messages, order of items (P); the cursor, shape of asks and answers, pauses between tries, the key of an enrollment, revocation (C). Text that arrives after a stop makes a live text that stays, in both (P). I did not see a worker send such text.

**The score:** the web is wrong in nearly all of them, since the phone was written later and four fixes went only there: `f265930fa`, `717088c45`, `b8027de95`, `e354d41ea`. That is the cost luna means, and it is real.

## 4. Plan

Sizes are estimates, except where a file was counted.

| Step | Size | Leaves working | Risk |
|---|---|---|---|
| **A. Fix the list**: 1 to 5, 7 to 13, 20 and 25 first | web about 200 changed lines, phone about 30 | Everything | Low. `dist/` has to be rebuilt. |
| **B. One scenario suite**: JSON files with the worker's messages, actions, and the expected view in a small common form. Runners: `node --test` for `thread.ts`, `cargo test` for the phone. | about 250 new for two runners, 400 to 600 of scenarios. `diff.mjs` is a start. | Everything | The common form must stay small, or it turns into a third implementation. |
| **C. Rules into worker and protocol**: `Cursor`, dropped queue in `SESSION_CANCELLED`, text so far, last failure, command classification, history | about 400 new, 200 deleted over all clients | Each is an optional field or a new method, so old clients go on | Medium: touches the actor and the TUI. One change at a time. |
| **D. Split `ukai-core` out of `ukai-phone`** | about 2,000 moved, 150 to 250 new, 100 deleted. Android's interface stays the same. | Everything | Low to medium. `tests/daemon_workers/phone.rs` (806 lines) covers it. |
| **E. Teach the core what the web needs** | 500 to 700 new Rust | Everything, as nobody uses it yet | Code for one client only |
| **F. Web on wasm**: first the journal, then live state, asks and sending, then the daemon's lists | 900 to 1,000 TypeScript deleted, about 400 new glue | After each part, with B as the check | See below |

What F costs beyond lines:

- **The daemon's page policy** has `script-src 'self'` (`ukai-daemon/src/web.rs:44`), which blocks wasm. It needs `'wasm-unsafe-eval'`, as the hosted page has.
- **The committed wasm.** `net.wasm` changes rarely today. With the core in it, every change of the core or of `makima-protocol` makes it stale. Building it needs clang or zig, wasm-bindgen and wasm-opt. It would have to be built in CI and not be committed.
- **Two builds of the core on the page**, a small one for loopback and one within `net.wasm`, or 1.1 MB for both.
- A mistake in the core breaks all clients at once, and a panic in wasm ends the page's core. TypeScript only loses one message.

### Two implementations with one suite, or one core

| | Suite (A to C) | Core (A, D to F) |
|---|---|---|
| A rule is fixed | Twice, but the suite fails until both have it. In the worker: once. | Once |
| New lines | about 1,300, half of them scenarios | about 1,500, plus the build |
| Helps the TUI | Yes, through C | No |
| Page | As now | Larger and slower to open |
| Finds bugs that all copies have (7, 20, 21) | Yes, if the TUI's behaviour is written down as expected | No, one core would have them once |

### Worth it now?

- **A, B, C: yes.** They fix what users meet today, and they are also what F would need first.
- **D: yes, when somebody works in `ukai-phone` anyway.** It makes unit tests of the thread possible without a daemon.
- **E and F: not now.** Look again when one of these holds: Android gets subagents, images or plugin windows; the suite keeps finding the same rule wrong in one copy; the page is no longer committed as built files.
