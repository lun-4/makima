# The core as wasm, and the page around it

**Since 2026-12-27** only the page runs this file. Rust clients link the core (`120-ukai-split.md`).

State on 2026-12-24: stopped early for a handoff. Sizes and times are measured on a probe, not on `ukai-core` itself. What was not run is under "Not done".

## Result

The probe core covers enrolment, greeting, dialing, lists, starting, threads with subagents, asks, sending, queue, drafts and windows. It was written for measuring: its journal gives the same 22,220 items as `journal.ts` for the test journal, the rest has no tests.

| Target | Reached | With |
|---|---|---|
| under 180 KB gzip | 115 KB | `z`, the JSON reader alone at `opt-level = 3` |
| first view of 20,000 records under 150 ms | desktop only: 142 ms in node, 130 ms in Chrome. First run: 147 and 150 ms. **A throttled CPU misses it: 547 ms at 4x, 833 ms at 6x** | the same (Chrome: with SIMD) |
| one delta under 1 ms | 0.007 ms, the same with 100 KB of live text | live text told by what was added |

With serde's derives over the same small types it is 196 KB and 364 ms, or 286 KB and 212 ms at `opt-level = 3`. Neither meets the targets.

**Decided (2026-12-24): the own reader for what comes over the wire, serde for what goes between core and shell, both ways.** It meets both targets with 147 KB and 143 ms. The time is that of the own reader alone, because the wire is where the bytes are; serde at the shell costs 32 KB and no time. In exchange the shell's types need no macros. Every client runs the same `.wasm` (see `120-ukai-core.md`), so the shell boundary is JSON in all three; the Rust host reads it into the same serde types.

### Every variant

20,000 made-up records, 24.6 MB, in chunks of 64 KB. Node 22 on kotys, median of 9, load about 1. "First view" is from the first byte to the newest 200 items in JavaScript.

| Variant | gzip | First view | First run | All items |
|---|---|---|---|---|
| `journal.ts` today | | 128 ms | 134 ms | |
| own reader, `z` | 113.6 KB | 179 ms | 175 ms | 391 ms |
| own reader, `z`, SIMD | 112.6 KB | 197 ms | 200 ms | 412 ms |
| **own reader at 3, rest `z`** | **115.2 KB** | **142 ms** | **147 ms** | 340 ms |
| the same with SIMD | 113.9 KB | 158 ms | 157 ms | 356 ms |
| own reader, all at 3 | 191.0 KB | 136 ms | 143 ms | 257 ms |
| the same with SIMD | 189.6 KB | 130 ms | 135 ms | 250 ms |
| own reader at 3, rest `s`, SIMD | 132.3 KB | not timed | | |
| serde, small types, `z`, SIMD | 195.8 KB | 364 ms | 384 ms | 581 ms |
| serde, small types, 3, SIMD | 285.9 KB | 212 ms | 330 ms | 325 ms |
| types of `makima-protocol`, `RawValue`, 3 | 383.0 KB | not timed | | |
| own reader at 3 for the wire, serde out to the shell | 129.9 KB | 144 ms | 145 ms | 350 ms |
| **the same, serde in from the shell too** | **147.4 KB** | **143 ms** | **147 ms** | 354 ms |
| the same, serde_json at 3 | 147.0 KB | not timed | | |

The last three are from `probe/matrix3.sh`, median of 2 runs, where the own reader alone gave 142 ms.

SIMD shows no clear gain, so leave it out.

### Chrome, and a phone

Own reader at 3, rest `z`, SIMD. Headless Chrome 159 on kotys, CPU throttled over CDP: an estimate, not a phone.

| CPU | First view | `journal.ts` | Longest 64 KB chunk | Delta, mean and p99 |
|---|---|---|---|---|
| 1x | 130 ms | 95 ms | 1.4 ms | 0.006, 0.1 ms |
| 4x | 547 ms | 422 ms | 6.1 ms | 0.024, 0.6 ms |
| 6x | 833 ms | 694 ms | 9.3 ms | 0.041, 1.0 ms |

So wasm takes 1.2 to 1.4 times as long as today's TypeScript. Fetching and compiling from loopback takes 16 to 20 ms.

## For the interface

Points 1 to 13 were written before the timings, as judgement. The design in `120-ukai-core.md` follows most of them. It differs in two: `Drawn` paces the screen instead of a timer (point 6), which is better, and enums are tagged from outside (point 11), which is as good. The sizes in this table are measured. **The one decision that matters: which types the core reads with.** All of them are whole programs with the same ABI, `opt-level = "z"`, `wasm-opt -Oz`, gzip -9:

| Core | gzip |
|---|---|
| The phone's thread and lists, I/O taken out, types of `makima-protocol`, through `Value` | 262 KB |
| The same, `RawValue` in the envelope | 267 KB |
| The same, and the types of all other methods that the web client uses (windows, pickers, config, files, ..) | **411 KB** |
| A core for everything (enrolment, greeting, dialing, lists, starting, threads with subagents, asks, sending, queue, drafts, windows) with small types of its own and a reader that is not generic | **113 KB** |

65 % of the code of the first is made by serde, `SessionEvent` alone is 70 KB before compression. So the core must not name `SessionEvent`, `InputState`, `UiAction`, `SessionRequest`, `ukai_protocol::Request` and so on. It takes from `makima-protocol` the names of methods and the texts, and has its own types for what it reads. A test beside them (native, not in the wasm) must read what the protocol's types write, so that they cannot drift.

1. **One entrance that takes bytes, one exit that gives bytes.** `handle(input) -> effects`, both plain data. No callbacks into the page, no handles to objects inside the core, no getters. Whatever the page wants to know comes as an effect or as a part of the view.
2. **Feed chunks, not lines.** An input `Received { stream, bytes }` with whatever the socket gave. The core cuts the lines. During a replay one WebSocket message holds hundreds of records, and a call for each would cost a copy and an effects list each.
3. **Bytes of a stream travel beside the JSON, not in it.** A journal inside a JSON string would be escaped and read twice. So `Received` and `Write` need their payload as `Vec<u8>` or `&[u8]` in the Rust type, and the wasm shell passes that part raw.
4. **Views are told by change, never whole.** Items as `from` and the new tail (the phone does that already). Live text as what is appended, with a way to say "replace all": sending 100 KB of live text for each delta is what makes a delta cost 0.1 to 0.2 ms.
5. **The first view of a long thread comes in parts.** An upper limit of items or bytes for each effect. The newest part first, the older ones when asked, so that the page is there before the whole journal is encoded.
6. **View changes are collected and handed out once a frame**, by the core, with `now` from the input and a `WakeMeAt`. Several inputs before a frame give one change.
7. **No generic functions over message types in the core's logic** (`fn ask<M: Method>`, `fn known<M>`, `impl Fn`, `impl Serialize`): each type makes a copy of the whole function and of serde behind it. Do the generic part in one line (`to line` or `from line`) and give the result to a function that is not generic.
8. **Read each message once, from its bytes, into the type it has.** Not first to a `serde_json::Value` and then to a type. That is twice the work, and it makes a second copy of every reader in the file (one for text, one for `Value`). The envelope keeps `params` as `&RawValue`.
9. **What the core only passes on stays unread**: bars, toasts, hints, keymaps, styled lines, the settings of a window, colours. `Box<RawValue>` in, the same out.
10. **Own small types for reading, without what the client ignores.** `SessionEvent` and `InputState` of `makima-protocol` bring readers for much that no client looks at.
11. **Untagged, flattened and internally tagged enums are the expensive ones** in serde: they buffer and are compiled a second time. In types that are only between core and shell use adjacently tagged ones or structs.
12. **Times and ids as numbers and strings of the outside.** `now` in milliseconds as `u64` or `f64` in every input. The core parses no id: base58 and `uuid` are code for nothing, since ids are only compared.
13. **`Core` must be able to start again from nothing but what was saved.** After a panic in wasm the instance is gone. The page makes a new core, gives it the same inputs as at the start (`Started` with what was stored), and tells it which threads were open and what was typed. So everything that the user would miss has to be in `Save` effects or in the page: drafts, messages that were not confirmed.

## What to do

1. **Put the own reader into `ukai-core`** before steps 1a to 1d add many types, for what comes over the wire only (decided above). The probe's reader (`probe/reader/src/lib.rs`) is a pull parser, `FromJson` and `ToJson`, and the macros `record!`, `tagged!`, `told!`. The walk over an object is one function that takes `&mut dyn FnMut`. It needs tests and fuzzing against serde_json. What goes between core and shell keeps serde.
2. **Keep the ids out of the wasm.** `makima-domain` now has uuid's `js` feature for wasm. The probe with that feature had imports of wasm-bindgen and could not be instantiated with `{}`. Since every client runs the file with no imports, keep `generate()` and uuid out of the wasm build.
3. **Two files, not one.** A page on loopback needs about 115 KB and not the 868 KB of net. The study measured 1,094 KB for both in one.
4. **Main thread, no worker.** The longest chunk takes 9 ms at 6x. A worker also needs a Trusted Types policy: with today's `trusted-types 'none'`, `new Worker(..)` throws. With one, on a busy box: 56 ms to start, 0.2 ms at p99 for a delta and back.
5. **Policy of the daemon** (`CONTENT_POLICY` in `ukai-daemon/src/web.rs`): `script-src 'self' 'wasm-unsafe-eval'`. Tried in Chrome: without it compiling fails, with it wasm works, and `eval`, `new Function` and inline scripts stay blocked. The hosted page has it already. `compileStreaming` refuses anything but the type `application/wasm`.
6. **Loading** (judgement): preload `core.wasm`, then `compileStreaming`. Show the frame of the page at once with "Loading", and after a failure the reason and a button that tries again.
7. **After a panic**: `last_panic` could still be read after the trap (tried with "capacity overflow"). A new instance takes 0.11 ms. Then `Start` from the saved slots, open the threads again, and replay. Stop after a few panics in a short time, or a bad record makes a loop. The restart itself was not tried.
8. **Memory** stays at its peak and is used again: 88.5 MB for this journal, the same after opening it 13 times in one core and after 50,000 deltas.

## Build recipe

```toml
[profile.release]
codegen-units = 1
lto = true
opt-level = "z"
panic = "abort"
[profile.release.package.reader]   # the JSON reader, a crate of its own for this
opt-level = 3
```

`crate-type = ["cdylib"]`. Then binaryen 134 with the flags in `probe/opt.sh`: those of `net/build.sh` plus `--strip-debug --strip-producers --strip-target-features`. Keep the file from cargo, which has the names, for debugging.

The main checkout has a new build, uncommitted when this was written: `dist/` is ignored, `just web-all` builds what changed by checksum, `ukai-web/build.rs` embeds it, `.github/workflows/web.yml` builds once for all jobs. The core becomes a third part in `PARTS` of `app/pack.mjs` and of `build.rs`. Its sources are not only in `ukai-web/`: `ukai-core`, `makima-protocol`, `makima-domain` and `ukai-protocol` belong into the checksums and the cache key, or a stale core gets embedded. `check_page` has to ask for `core` too.

## ABI

Tried with the probe in node and Chrome, without imports:

```rust
extern "C" fn alloc(len: usize) -> *mut u8;   // room for an input, handle takes it over
extern "C" fn start();                        // once, sets the panic hook
// stream 0: an input as JSON, else bytes of that stream
extern "C" fn handle(stream: u32, at: *mut u8, len: usize, now: f64) -> *const u8;
extern "C" fn last_panic() -> *const u8;      // u32 length, then the text
// handle gives: u32 length of the JSON, u32 length of the bytes behind it, JSON, bytes.
// A write is {"do":"write","stream":4,"bytes":120}, and its bytes come behind in order.
```

```js
handle(stream, bytes, now) {
  const { alloc, handle, memory } = this.exports;
  const at = alloc(bytes.length);
  new Uint8Array(memory.buffer, at, bytes.length).set(bytes);
  const out = handle(stream, at, bytes.length, now);
  // Take memory.buffer anew: it may have grown, and older views are dead then.
  const [json] = new Uint32Array(memory.buffer.slice(out, out + 8));
  const effects = JSON.parse(decoder.decode(new Uint8Array(memory.buffer, out + 8, json)));
  let from = out + 8 + json;
  for (const effect of effects) if (effect.do === "write") {
    effect.line = new Uint8Array(memory.buffer, from, effect.bytes).slice();
    from += effect.bytes;
  }
  return effects;
}
```

Both sides whole: `probe/lean/src/lib.rs` and `probe/bench/core.mjs`. A version for the real `Core` (`Start` as JSON, both clocks) is in `probe/skeleton/src/lib.rs`. **It was never compiled.**

## Size budget for CI

Not run yet. At the end of the core's build script, so that `web.yml` fails with it:

```bash
most=184320 size=$(gzip -9c "$out/core.wasm" | wc -c)
[ "$size" -le "$most" ] || { echo "core.wasm has $size bytes gzipped, and $most is the limit" >&2; exit 1; }
```

## Not done

- The real `ukai-core` as wasm, and wasm-bindgen or serde-wasm-bindgen against the ABI above. The crates `skeleton` and `glue` and the script `probe/matrix2.sh` are written and were never built.
- Firefox, Safari 17, a real phone, a real journal. Whether those browsers take `wasm-unsafe-eval` was not checked.
- The own reader was not fuzzed, nor tested with broken lines.

## Where things are

- The source of the probe is not committed. luna has it on elpis in `.homura/core-wasm-probe/` of the main checkout: `lean` is the core, `reader` the JSON, `typed` the phone's code without I/O, `bench/` the measurements.
- To measure again, copy it as `probe/` into a clone of this branch. `./build-lab.sh <log> probe/matrix.sh` in `probe/` builds every variant, runs `matrix2.sh` and measures. The built variants are not kept.
