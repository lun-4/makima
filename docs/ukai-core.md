# The shared core of ukai

The web client, the Android app and the TUI of `makima ukai` do the same thing when a link breaks while you send a message. That is decided once, in `ukai-core`, and what it does with one open thread in `makima-client`, which knows nothing of machines and threads. The TUI and the Android app have it compiled in, and the web client runs it as `ukai-core.wasm`.

```text
        makima-client          one open session
              |
          ukai-core            decides. No I/O, no clock, no random bytes
         /         \
 ukai-core-wasm   ukai-core-host                   a panic ends only the core
      |              /          \
  ukai-web     ukai-phone     makima-ui           carry out what it says
  app/src/     src/shell.rs   src/ukai/shell.rs
  shell.ts
      |             |              |
  React     Kotlin, over UniFFI  ratatui          show what it says
```

It is one source, and the same scenarios play against both builds of it, so that no client can differ.

## One call

```rust
let effects = core.handle(now, input);
```

An input is anything that happened: bytes arrived, a link broke, the user pressed Send. An effect is anything to do: dial, write these bytes, save this text, show these views, wake me at that time. There are no callbacks and nothing to ask the core for.

This is a message on its way:

```text
 user        shell                       core                      worker
  | Send ----> | Act(Thread(Compose)) --> |
  |            | <------- Write, Show --- | the field is empty now
  |            | ------------------------------ bytes ------------> |
  |            | <----------------------------- admitted ---------- |
  |            | Received --------------> |
  | <- drawn - | <---------------- Show - | nobody has to give it back
```

If the link breaks before `admitted`, the shell only says `LinkLost`. The core puts the text back into the field, before what was written since, and shows a notice. No shell knows that this rule exists.

The rules between core and shell are in `ukai-core/src/lib.rs`, and all inputs and effects in `input.rs`, `action.rs`, `effect.rs` and `view.rs` beside it. What a thread takes and shows is in `action.rs` and `view.rs` of `makima-client`. Two of them surprise people:

- After a `Show`, nothing more is shown until the shell says `Drawn`. A shell that forgets it stands still.
- A panic ends the core. The shell begins a new one with what was saved, and opens the same threads again. Whatever the user would miss has to be saved.

## Where a change goes

| You want to change | Go to |
|---|---|
| What a client does in a thread: sending, the queue, asks, dialogs, what a notice says | `makima-client/`. Every client has it after the next build |
| What it does around threads: links, reconnecting, lists, starting one, drafts on disk | `ukai-core/` |
| How something looks, or which key does it | `ukai-web/app/src/ui/`, `android/`, `ukai-tui/src/` |
| How an effect is carried out | `ukai-web/app/src/shell.ts`, `ukai-phone/src/shell.rs`, `ukai-tui/src/shell.rs` |
| An input, action, effect or view | `ukai-core/`, or `makima-client/` for one of a thread, then `just gen-docs` for the types of the page, and `ukai-phone/src/api.rs`, which does not compile until it says the same |
| What a message on the wire has | The protocol crate, and the small type in `src/wire.rs` of `makima-client` or `ukai-core` that reads it |

If you are about to write an `if` about a thread or a message into a shell, it most likely belongs into the core.

## How it is tested

- `ukai-core/scenarios/` has whole sessions as JSON, recorded from real daemons and workers. They play twice: against the source, and against `ukai-core.wasm` in node, through the `core.ts` of the page. So a client gets no scenarios of its own. One with `milestones` plays only against the source: the page has none, and makima-client's feature `milestones` keeps the code for them out of its file.
- `tests/architecture.rs` of `makima-client` and of `ukai-core` keep I/O, clocks and hash maps out, since the same inputs have to give the same effects. `ukai-core-host/tests/architecture.rs` keeps clients from running the core without what catches its panics.
- `just web-test` runs the shell of the page without a browser. `ukai-tests/tests/daemon_workers/web.rs` and `phone.rs` run both shells against real daemons.

To fix a rule, write the scenario first and play it alone:

```bash
SCENARIO=send-refused cargo nextest run -p ukai-core --test scenarios --no-capture
```

## How it is built

The TUI and the Android app need nothing special. For the page, `just web-core` builds `ukai-core.wasm` into `ukai-web/dist/` if a source changed, and `just web-all`, `just test` and `just ci` do it first. The build script of `ukai-web` embeds it from there. A plain `cargo build` without it works, and has no web client. [CONTRIBUTING.md](../CONTRIBUTING.md) lists the tools.

## Further reading

- [`120-ukai-core.md`](../.agents/makima-plans/120-ukai-core.md): why the interface is as it is, and the parts inside
- [`120-ukai-core-behaviour.md`](../.agents/makima-plans/120-ukai-core-behaviour.md): each rule with the id that the scenarios name, and the format of a scenario
- [`120-ukai-core-wasm.md`](../.agents/makima-plans/120-ukai-core-wasm.md): size and speed, as measured
