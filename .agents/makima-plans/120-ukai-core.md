# ukai-core: the design

**Changed on 2026-12-27 (luna and philpax):** Rust clients link the core natively, and only the page runs `ukai-core.wasm`. What is about one session moves into `makima-client`, which makima's own TUI uses too. `120-ukai-split.md` says how, and wins where this file still says otherwise.

One state machine in Rust has everything that a client of ukai decides. It is one source for every client: the page runs it as `ukai-core.wasm`, and the TUI and the Android app link it. So a fix in the queue is one fix. What differs is only who carries out the effects. The code is in `ukai-core/`; its doc comments are the reference, and this says why it is so and how it gets built.

```
        ukai-core      no I/O, no async, no clock, no random bytes
         |     \
         |      makima-protocol, ukai-protocol (names, texts, plain structs), serde
         |
   ukai-core-wasm   a workspace of its own like net/: plain exports, no wasm-bindgen
         |          -> ukai-core.wasm, for the page
         |
   browser WebAssembly          ukai-core-host (Rust): links ukai-core,
   app/src/shell.ts             catches a panic, typed Input/Effect
   app/src/store.ts              |                    |
                                ukai-phone           ukai TUI

ukai-phone: smol, ukai-net, UniFFI -> android/ (Kotlin)
```

The file has plain exports (`alloc`, `free`, `start`, `handle`, `received`, `last_panic`) with JSON in and out, so any runtime instantiates it with no imports. `ukai-core-host` is the one Rust host that the phone and the TUI share. It links the core and runs it so that a panic ends only the core, and the client begins again from what was saved.

`net.wasm` stays apart: a page on loopback never loads it. `makima-domain` gets the `js` feature of `uuid` for wasm, since it makes ids. The core makes none.

## 1. The interface

```rust
let mut core = Core::new(&start);
let effects: Vec<Effect> = core.handle(now, input);
```

That is all of it, with two pure helpers: `Ticket::find` for a camera or a field, and `Clock`. There are no callbacks and no getters. One call in, one list out.

### What goes in

| `Start` | |
|---|---|
| `stored` | every slot that was saved, by name |
| `text` | what the app was opened with: a ticket or a login code may be in it |
| `is_served` | a daemon sent this page, so streams go straight to it |
| `screen` | `name`, `needs_relay`, `is_rich` (draws styled lines and what plugins show), `has_milestones` (draws what happened to the conversation, as the TUIs do), `appearance` |

| `Input` | |
|---|---|
| `Awake` | the app is there, again, or on another network: check what looks alive. The first one connects |
| `Asleep` | background: let go of the network |
| `Joined { node }` | this device is on the network as this node |
| `LinkUp { link }`, `LinkPath { link, is_direct }`, `LinkLost { link, reason }` | without a reason the other end just does not answer |
| `Received { stream, bytes }` | any chunk. The core cuts the lines |
| `Closed { stream, reason }` | the other end is done with it |
| `Saved { save, problem }` | it would outlive the app now, or never will |
| `Stored { slot, text }` | another tab saved it |
| `Drawn` | the screen has the last `Show` |
| `Tick` | it is as late as `WakeAt` said |
| `Act(Action)` | the user did something |

| `Action` | |
|---|---|
| `Enroll { ticket, name, key }`, `Rename { name }`, `Forget` | this device |
| `Ask { question, method, params }` | anything in the shape of `ukai_protocol::Request`, passed on unread. This one variant is the project, machine and thread buttons |
| `Revoke(Open, Choose, Confirm, Close)` | a machine, with the fates of others |
| `NewThread(Open, Close, Write, Take, Project, Machine, Model, Models, Start, Answer)` | the form |
| `Open { thread }`, `Leave { thread }` | follow a thread |
| `Thread { thread, act }` | `Earlier`, `Agent`, `Look`, `Click`, `Picture`, `Attachment`, `Compose`, `Stop`, `Background`, `DeleteQueued`, `EditQueued`, `Permit`, `Answer`, `Done`, `Configure`, `Surface` |
| `Compose(..)` in it | `Write`, `Take`, `Recall`, `Attach`, `Attached`, `Unreadable`, `Detach`, `Send`, `Unhold` |

### What comes out

| `Effect` | |
|---|---|
| `Join { key, relay, looks_up }`, `Leave` | be on the network with this key |
| `Dial { link, node, places }`, `HangUp { link }` | links |
| `Open { stream, via }`, `Write { stream, bytes }`, `Close { stream }` | streams, `via` the daemon or a link |
| `Save { save, slot, text }` | `None` deletes |
| `Answer { question, answer }` | JSON, or a sentence for the user |
| `Show(Vec<View>)` | |
| `WakeAt(Option<Time>)` | the one timer there is |
| `Log(text)` | |

| `View` | |
|---|---|
| `Contact` | `Out`, `Enrolling`, `Connecting`, `Connected`, `Lost`, `Refused` |
| `Name`, `Machines`, `Projects`, `Threads`, `Warning` | each whole, when it changed |
| `Revocation`, `NewThread` | the two forms, while they are open |
| `Thread { thread, part }` | `Link`, `Title`, `Agents`, `Items`, `Live`, `Body`, `Asks`, `Status`, `Waiting`, `Draft`, `Setup`, `Surface` |
| `Notice`, `Go` | these two happen once. All others are state, so the last one counts |

## 2. The invariants

**Order.** Effects are carried out in the order of the list, and those of one stream keep it. Between streams there is none. Of one input: network, answers and logs as decided, then saves, then at most one `Show`, then at most one `WakeAt`. A shell never calls `handle` from within an effect: it puts what happened behind.

**Ids.** The core names links, streams and saves, counts up and uses none twice. The shell names questions, because it has the promise that waits, and pictures, because it reads the files.

**What is gone.** `LinkLost` takes all streams of the link with it. `HangUp` and `Close` are not answered. An effect on something that is gone does nothing, and so does an input about something unknown. So nobody has to wait for the other side, and races need no states. Everything that was on its way is decided in the core: messages come back with the reason, asks stay on screen, and an answer goes out when the worker asks again.

**Opening.** `Open` is not answered either. The core writes at once, and the shell keeps it until the stream is there. A stream that fails is `Closed`. The first stream of a link is where nodes greet each other. On the phone that is the pair of line channels that `ukai_net::Link` has.

**Limits.** All of them are in the core and run by `now`: 15 s for a link with its greeting, 3 s of head start for a machine, 4 s to look alive, 2 s for a thread that is not listed yet, the pauses. The shell has none.

**Back-pressure.** In: the next chunk is read after `handle` came back. Out: writes are at most 256 KB each (a WebSocket of the daemon takes 1 MB), and the shell awaits one after the other. Only the user makes many of them. To the screen: see below.

**The screen.** After a `Show` there is none until `Drawn`. The core marks what changed and sends the newest state when it may. So deltas at any speed make one view for each frame, a slow phone gets fewer and larger ones, and a test needs no timer for it. This is why the core has no frame clock. A shell that forgets `Drawn` stands still, which shows at once.

**A long thread.** `Items { total, at, items }` says that the conversation has `total` items and what those from `at` on are. That covers a new one, a call in the middle that ended, a fork (a smaller `total`) and the first view. One `Show` has at most 200 items or 256 KB of them, whichever is less, but at least one. At first only the newest part goes out, and `Earlier` brings the part before. During a replay nothing is shown. The study measured 39 to 102 ms to encode all of 21,536 items at once; this never does.

**Live text** is only what was added. `is_anew` voids what was there.

**Fields.** Text is in the core, and the native field on screen is ahead of it. `Write` names the revision it is based on. The core changes text itself when it takes a choice, recalls, empties or gives back a message: then `revision` goes up, the screen replaces its text, and a `Write` with an older one is dropped. Otherwise the screen ignores the text of a `Field`.

**Time** comes with every input, in milliseconds since 1970, and never goes back. `Clock` makes that out of a wall clock and a steady one, for sleep and for clocks that are set back.

**Random bytes** are needed once, for the key of a new device. `Enroll` brings 32 fresh ones. If this ticket was tried before, the core drops them and uses the key from then: the machine may have let that one in without us hearing of it. The key is stored, and `Saved` came, before the first dial.

**The same inputs give the same effects.** No hash maps, clocks or global state; `tests/architecture.rs` reads the source for them. An `Input` can be written as JSON, so a shell can record a session and a test can play it.

**A panic** ends the core, in wasm and natively. The client makes a new one from the same slots, and opens again what was on screen. So whatever the user would miss is in a slot (section 5).

## 3. The parts

`Core` hands each input to the part whose it is, lets parts that are late do their work, saves, shows, and tells the next deadline. A part implements `Part` (`moved`, `received`, `closed`, `deadline`, `late`, `show`) and gets a `Turn`: `now`, `known`, `out`. **Parts never call each other.** What several need is in `Known`, each field with one writer. A part that changes `known.stored` has it saved.

| File | What it is | States |
|---|---|---|
| `wire.rs` | the small types that the core reads and writes, each with a test against the protocol's | |
| `connection.rs` | JSON-RPC on one stream, hello first. Used by all that talk to a daemon | |
| `network.rs` | this device as a node, dialing, the one link | Out, Saving, Dialing, Up, Resting |
| `peer.rs` | the greeting, the directory carried along | hello, welcome, gossip |
| `daemon.rs` | contact, machines, projects, threads, events | Out, Resting, Greeting, Up, Refused |
| `questions.rs` | one connection for each question | |
| `new_thread.rs` | the form | Closed, Writing, Routing, Asking, Starting |
| `revocation.rs` | the fates | Closed, Open |
| `field.rs` | text, revision, choices. For the form and the composer | |
| `thread/mod.rs` | the link to a worker, resume | Unreachable, Opening, Subscribing, Ready, Reading, ReadOnly, Resting |
| `thread/journal.rs` | records to items, for each agent, and `Cursor` | |
| `thread/live.rs` | streamed text, retry, why a turn failed | |
| `thread/calls.rs` | headers, buffers, bodies | |
| `thread/asks.rs` | permissions, questions, logins | Open, Answering |
| `thread/queue.rs` | sending with confirmation, the worker's queue | Sending, Removing |
| `thread/composer.rs` | draft, pictures, earlier messages | Writing, Held |
| `thread/commands.rs` | slash commands, candidates, files | |
| `thread/setup.rs` | model, mode, permissions, `VIEWS` | |
| `thread/surfaces.rs` | what plugins show | |

Each file begins with its states and rules. They are tested alone:

- A `Part` needs a `Turn` and nothing else.
- The files in `thread/` have no streams. They take a message and return what changed and what to send, so their tests are tables.
- `core.rs` tests whole sessions with `Replay`: `give`, `says` (a line of the other end), `wait`, `run` (a script with the expected effects), `assert_same_again` (everything once more into a new core).

How they work together:

- **The way.** `Known::way` is where new streams go, or the reason why there is no way. Only `network.rs` writes it. `Core` compares it after each input and calls `Part::moved` on all parts if it is another one: daemon and threads connect or give up there. Pauses between dials belong to the network, and pauses between streams on a good link to whoever has the stream.
- **Asking for others.** `Asker` gets `NewThread`, `Revocation` and `Thread(id)`. A part puts the request into `Out`, and `Core` gives it to `Questions` and the answer back. That is how a thread reads a journal without a worker and serves the session requests of plugins.

**The types of the protocols stay out.** Measured in `120-ukai-core-wasm.md`: a core that reads with the enums of `makima-protocol` is 411 KB (gzip) for what the web needs, one with small types of its own 113 KB. So `SessionEvent`, `InputState`, `UiAction`, `ukai_protocol::Request` and the like are only used in tests, and `tests/architecture.rs` checks it. `wire.rs` has a type with the fields that count, and a test that it reads what the protocol's type writes. Names of methods, texts and small plain structs come from the protocol crates.

Other rules from there: read a message once, from its bytes, into the type it has; what is only passed on stays `Raw`; no generic functions around logic; ids are texts. Enums between core and shell are tagged from outside (`{"items": {..}}`), since serde reads those without a buffer.

## 4. What plugins show

Windows, pickers, toasts, bars, hints, keymaps, the editor and requests like "where is the view scrolled to" are one concept: `Surface { name, id, state }`, and back `SessionAction::Surface { name, id, event }`. State and event are JSON in the shape of `makima-protocol`. The core does what is logic in them: it applies diffs to windows, keeps the order of edits and the text that was not saved, matches a pressed key, and answers the worker once. A new kind of surface is a new name. No type changes, no line of Kotlin, and a client that does not know a name leaves it out.

A screen with `is_rich: false` gets none. The core refuses pickers and editors for it, so that plugins hear of it. When Android learns to draw one, it says `is_rich`, or that flag becomes a list of names.

## 5. What is stored

Slots with names, as text. The shell knows no format.

| Slot | |
|---|---|
| `ukai.core` | the key, name, token, machines, directory, and the ticket being used |
| `ukai.drafts` | text that was not sent or not confirmed, by thread. Added by the composer, saved at most once a second. Without pictures. With when each was written, also of those that were sent, so that two tabs can merge them. What was sent and not confirmed is under `<thread>/<core>`, which only that core writes; the next core that begins makes a draft of it |

- **Phones** have one encrypted file, which is `ukai.core`. The new format is the old one with more fields and `version: 2`. So a phone that is enrolled reads as it is, and an older app could read what the new one wrote. The drafts get a second file.
- **Browsers** have `ukai.phone`, `ukai.phone.enrolling`, `ukai.token` and `ukai.name`. They are read when `ukai.core` is not there, written into it, and deleted once `Saved` says that it is safe.
- What cannot be read, or has a higher version, is told and left alone until the user enrolls again.

`stored.rs` has this with tests, for both formats.

## 6. The shells

**ukai-phone**, about 750 lines (today 4,400):

| | Lines |
|---|---|
| `shell.rs`: one thread that takes inputs from a channel, calls `handle`, carries out effects. A task for each link and stream, `Net`, the timer | 350 |
| `api.rs`: `#[uniffi::remote]` declarations of the view and action types, checked by the compiler against the core. The object `Core` with `act`, `awake`, `asleep`, and async `ask` | 330 |
| `android.rs`, `lib.rs` | 70 |

It gives `Drawn` 16 ms after the listener came back. Kotlin gets one listener with `show(views)`, and loses `Drafts`, `outgoing`, `answered` and the logic of `NewThreadForm`.

**The page**, about 450 lines for the 2,975 that go:

| | Lines |
|---|---|
| `core.ts`: loads `ukai-core.wasm` and calls its exports `start`, `handle(now, input)`, `received(now, stream, bytes)`. Effects as JSON, the bytes of writes beside them | 80 |
| `shell.ts`: the queue of inputs, WebSocket, streams of `net.js`, `localStorage`, timer, questions as promises | 200 |
| `store.ts`: puts views into one object that React reads with `useSyncExternalStore`, and gives `Drawn` after 16 ms | 120 |
| `pictures.ts`: reads files into base64 | 50 |

`thread.ts`, `journal.ts`, `daemon.ts`, `phone.ts`, `rpc.ts`, `draft.ts`, `wire.ts`, `revocation.ts`, `mentions.ts`, `question.ts`, `queue.ts`, `buffer.ts`, `pauses.ts` and the old `store.ts` are deleted. `ui/*.tsx` read the store and send actions. The types come from docgen, `generated/core.ts`, which reads `action.rs`, `input.rs`, `effect.rs` and `view.rs`; their shapes stay within what `gen_web.rs` knows. `script-src` of the daemon needs `'wasm-unsafe-eval'`.

## 7. The steps

These are done, and record how the core was built. The next ones are in `120-ukai-split.md`.

Each step leaves everything green. Nobody uses the core before steps 3 and 4, so 1 and 2 cannot break a client. Whoever has `core.rs`, `part.rs`, `known.rs` and `out.rs` is A; others give A their few lines for these. In `wire.rs` each adds a block of their own at the end.

| Step | Who | Files | Done when |
|---|---|---|---|
| **0** | here | the skeleton | hello and machine list replay |
| **1a** | A | `network.rs`, `peer.rs`, and the four shared files. First the `Asker` for other parts, then the scenario runner `tests/scenarios.rs` | `enrol-*`, `link-*` |
| **1b** | B | `daemon.rs`, `questions.rs`, `new_thread.rs`, `revocation.rs`, `field.rs` | `lists-*`, `start-*`. `Connected` only once all three lists are there |
| **1c** | C | `thread/journal.rs`, `live.rs`, `calls.rs`, `asks.rs`. The tests of `ukai-phone` come along | `items-*`, `live-*`, `asks-*`, `fail-*` in tables. 3,000 random journals agree with `journal.ts` |
| **1d** | D | `connection.rs` (notices to a worker, answers to its requests), `thread/mod.rs`, `queue.rs`, `composer.rs`, `commands.rs`. Begins with `Subscribing` over C's `Journal` as soon as its methods are there | `follow-*`, `send-*`, `image-*`, `queue-*`, `stop-*`, `draft-*`, `slash-*`, `folder-*` |
| **2a** | C | `thread/setup.rs`, `thread/surfaces.rs` | windows, editor and pickers replay |
| **2b** | B | `makima-docgen/src/gen_web.rs`, `app/src/generated/core.ts` | types are generated and checked |
| **2c** | all | each their own files | every scenario passes |
| **2d** | A | `ukai-core-wasm/` (plain exports, built like `net/`, with the reader at `opt-level = 3` in its own profile), `ukai-core-host/` | the scenarios pass once more through the `.wasm` in the host, not natively |
| **3** | A | `ukai-phone/` on `ukai-core-host`, `android/`, `tests/daemon_workers/phone.rs`. Measure wasmtime and wasmi on the phone first | that suite passes, and the old modules are deleted in the same commit |
| **4** | D | `ukai-web/`, `ukai-daemon/src/web.rs`, `tests/daemon_workers/web.rs` | that suite passes, and the 14 files are deleted in the same commit |
| **5** | B | `AGENTS.md`, `site/docs/`, `justfile`, CI | |
| **6** | D | `src/ukai/` and what of `ukai-client` the TUI uses for threads and lists, on `ukai-core-host` | the ukai TUI tests pass, and the logic it had of its own is deleted |

Steps 1a to 1d run at once, as do 3 and 4. Step 4 needs 2a and 2d, step 3 needs 2d, step 6 needs 2d and 4.

What is right is in `120-ukai-core-behaviour.md`, and its ids are the goals above. `ukai-core/scenarios/` has them as sessions to play. Their steps map onto the interface one to one: `on`/`say` is `Received`, `cut` is `Closed`, `link` is `LinkUp` or `LinkLost`, `wait` is time with a `Tick` when it is due, `restart` is a new core with the saved slots, `see` looks at the last view of each part. Two need a line in the runner: `history` is read with `Recall`, and `enrolled` is any `Contact` but `Out` and `Enrolling`. A writes the runner first, with a list of the scenarios that do not pass yet, so that everybody can use it from the beginning.

## 8. Open, with a choice

1. **Who paces the screen**: `Drawn` from the shell, not a frame timer in the core. Fewer states, and real back-pressure.
2. **Older items on demand**, not streamed by themselves. Android calls `Earlier` near the top of its list.
3. **One source for every client.** Until 2026-12-27 every client ran the same `.wasm`. Now the phone and the TUI link the core through `ukai-core-host`, and the scenarios play natively and through the page's `core.ts`.
4. **UniFFI outside the core** with remote declarations, which repeats the types once. The alternative is a feature with derives in the core, which is shorter and breaks the rule. If remote types cannot say something, `api.rs` converts by hand, for about 150 lines more.
5. **Every text with a `/` goes to the worker as a command**, known or not. It refuses what it lacks, and the text comes back into the field. So a typo never reaches the model. The list of commands only tells a refusal from a command that ran and failed.
6. **Drafts outlive the app**, which no client does today. It is what makes a panic harmless.
7. **The committed page.** Done: `dist/` is no longer in git, CI and nix build it (`7684f3588` on `luna.120-ukai`). `ukai-core.wasm` is built the same way.

What is taste in the behaviour (a message that comes back while another is written, drafts, threads on a machine that is off, asks during a lost link, stop) is at the end of `120-ukai-core-behaviour.md`. The design follows the first choice there each time.
