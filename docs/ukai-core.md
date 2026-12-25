# The shared core of ukai

The web client, the Android app and the TUI of `makima ukai` should do the same thing when a link breaks while you send a message. So that is decided once, in `ukai-core`, and built once, as `ukai-core.wasm`. The web client, the Android app and the TUI all run that file.

```text
          ukai-core            decides. No I/O, no clock, no random bytes
              |
        ukai-core-wasm         one file with plain exports and no imports
              |
       ukai-core.wasm
        /             \
  browser          ukai-core-host                  wasmtime
     |              /          \
  ukai-web     ukai-phone     makima-ui           carry out what it says
  app/src/     src/shell.rs   src/ukai/shell.rs
  shell.ts
     |              |              |
  React     Kotlin, over UniFFI  ratatui          show what it says
```

One file, and not one source that each client compiles, so that no client can differ through a feature, a target or code that only it links.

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

The rules between core and shell are in `ukai-core/src/lib.rs`, and all inputs and effects in `input.rs`, `action.rs`, `effect.rs` and `view.rs` beside it. Two of them surprise people:

- After a `Show`, nothing more is shown until the shell says `Drawn`. A shell that forgets it stands still.
- A panic ends the core. The shell begins a new one with what was saved, and opens the same threads again. Whatever the user would miss has to be saved.

## Where a change goes

| You want to change | Go to |
|---|---|
| What a client does: sending, the queue, drafts, asks, reconnecting, what a notice says | `ukai-core/`. Every client that runs the core has it after the next build |
| How something looks, or which key does it | `ukai-web/app/src/ui/`, `android/`, `makima-ui/src/ukai/` |
| How an effect is carried out | `ukai-web/app/src/shell.ts`, `ukai-phone/src/shell.rs`, `makima-ui/src/ukai/shell.rs` |
| An input, action, effect or view | `ukai-core/`, then `just gen-docs` for the types of the page, and `ukai-phone/src/api.rs`, which does not compile until it says the same |
| What a message on the wire has | The protocol crate, and the small type in `ukai-core/src/wire.rs` that reads it |

If you are about to write an `if` about a thread or a message into a shell, it most likely belongs into the core.

## How it is tested

- `ukai-core/scenarios/` has whole sessions as JSON, recorded from real daemons and workers. They play twice: against the source, and against `ukai-core.wasm` in `ukai-core-host`. So a client gets no scenarios of its own.
- `ukai-core/tests/architecture.rs` keeps I/O, clocks and hash maps out, since the same inputs have to give the same effects. `ukai-core-host/tests/architecture.rs` keeps clients from linking the core.
- `just web-test` runs the shell of the page without a browser. `tests/daemon_workers/web.rs` and `phone.rs` run both shells against real daemons.

To fix a rule, write the scenario first and play it alone:

```bash
SCENARIO=send-refused cargo nextest run -p ukai-core --test scenarios --no-capture
```

## How it is built

`just web-core` builds the file into `ukai-web/dist/` if a source changed. `just web-all`, `just test`, `just ci` and `just android` do it first. The build scripts of `ukai-web` and `ukai-core-host` embed it from there. A plain `cargo build` without it works, and what needs the core says so when it runs. [CONTRIBUTING.md](../CONTRIBUTING.md) lists the tools.

## Further reading

- [`120-ukai-core.md`](../.agents/makima-plans/120-ukai-core.md): why the interface is as it is, and the parts inside
- [`120-ukai-core-behaviour.md`](../.agents/makima-plans/120-ukai-core-behaviour.md): each rule with the id that the scenarios name, and the format of a scenario
- [`120-ukai-core-wasm.md`](../.agents/makima-plans/120-ukai-core-wasm.md): size and speed, as measured
