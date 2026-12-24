# ukai on Android: a first app

Branch `luna.120-ukai-android`, from `luna.120-ukai` at `f78c1b343`. An experiment: it shows the UI and works against a real daemon. How it joins the rest of the codebase (shared crates, CI, releases) is decided later, so changes outside the two new directories stay small and additive.

## Shape

```
android/        Kotlin, Compose. Screens, camera, key storage. No protocol knowledge.
   | UniFFI
ukai-phone/     Rust. Enrols, connects, follows threads, turns journals into items. Tested on Linux.
   |
ukai-net, ukai-protocol, makima-protocol
```

- `ukai-phone` never depends on `ukai-client`, `makima-storage`, `makima-agent`, `makima-lua` or `ukai-daemon`: SQLite, curl, Luau and `fork` do not belong on a phone. Record types it needs are tolerant ones of its own: an unknown record or field is skipped. That goes for the directory too: the phone only passes signed entries on, and one that is newer than the app must not get lost, so it does not use `ukai-directory`.
- The logic is that of the web client (`ukai-web/app/src/{phone,daemon,thread,journal}.ts`). It is the reference for order and edge cases.
- One difference to the web client: a machine that does not answer has a head start of 3 seconds, and then the next one is tried beside it. The web client waits for 15.
- A phone is `client_only: true`. Its ticket is that of a machine (`ukai-net/src/ticket.rs`), and it hands all places in it to iroh, the relay and the direct addresses. So a phone on the same network needs no relay. One that got no relay looks nowhere else, and needs a new code once the daemon has another port.

## The interface (both sides build against this)

`ukai-phone/src/api.rs`, `core.rs`, `thread.rs` and `ticket.rs` are the interface, with a sentence on each part. The Kotlin package is `net.ln4.ukai.core` (`ukai-phone/uniffi.toml`), the library `libukai_phone.so`. UniFFI 0.33 needs JNA (`net.java.dev.jna:jna:5.x@aar`) and coroutines. In short:

```
parse_ticket(text) -> Ticket                       // anywhere in a text; the message of an error is a sentence for the user
Native.installContext(context)                     // JNI, not UniFFI; see below

Core(store: Store, listener: CoreListener)
  is_enrolled() -> bool
  enroll(ticket, name)                             // suspends; the message of an error is a sentence for the user. Starts, too
  start() / stop() / network_changed() / forget()
  route(text, project?, machine?) -> Route         // mentions, where it goes, what each machine would take
  copy_plan(project, machine) -> CopyPlan          // how big. Slow, so it is not in route()
  models(machine, refresh) -> [Model]
  start_thread(NewThread) -> Thread{machine, id} | ConfirmCopy{next, plan} | ChooseSource{next, reason, copies}
                                                   // it takes the mentions out itself. `next` is what to start then
  stop_thread(id) / delete_thread(id)
  open_thread(id, ThreadListener) -> ThreadHandle

Store:          load() -> bytes?  /  save(bytes)   // Kotlin encrypts it with a Keystore key; both may throw
CoreListener:   contact(Connecting | Connected{machine, direct} | Lost{since_ms, reason} | Refused{reason})
                world(World{machines, projects, threads, warning?})
                notice(text, is_error, thread?)
ThreadHandle:   send(text) -> id / cancel() / close()
                delete_queued(id) / edit_queued(id, is_written)   // a notice says when it is too late, or the field is in use
                answer_permission(ask, choice) / answer_question(ask, answers?)     // none: dismissed
                answer_other(ask)                  // "try again", after a login on the machine
                tool_body(call) -> text
ThreadListener: items(from, items)                 // replaces everything from index `from`
                live(Live{text, thinking, retry?}) // about once per frame at most
                asks([Permission{id, from?, tool, scope, choices} | Question{id, from?, questions} | Other{id, from?, text}])
                status(ThreadStatus{working, queued: [Queued{id, text, images, waits?}], failure?})
                link(Opening | Ready | ReadOnly | Lost{since_ms, reason})
                sent(id, Taken | Returned{text, reason})     // exactly once for each send()
Item = User{text, images} | Agent{text} | Thinking{text} | Note{text, is_error}
     | Tool{call, name, header, state, lines, duration_ms?}      // lines: a few of its output; tool_body has all
```

Calls to the listeners come from one thread of the core and hold no lock, so they may call back. They must not wait for a suspended call of the core.

The Context goes in through JNI, since UniFFI cannot pass a Java object. Kotlin declares, and calls once before it makes a `Core`:

```kotlin
package net.ln4.ukai.core
object Native {
    init { System.loadLibrary("ukai_phone") }
    @JvmStatic external fun installContext(context: Context)   // the application's
}
```

The bindings come from a library of the host, so no NDK is needed for them:

```
cargo build -p ukai-phone
cargo run -p ukai-phone --features bindgen --bin uniffi-bindgen -- generate --language kotlin --no-format \
    --out-dir <dir> $CARGO_TARGET_DIR/debug/libukai_phone.so
```

Names may follow Rust and Kotlin habits. A change of meaning is written here first.

## Open between the halves

- `ThreadHandle::close` is `leave` in Kotlin, through `android/uniffi.toml`: UniFFI makes every object `AutoCloseable` with a `close()` of its own. Nothing to do in `ukai-phone`.
- The app uses the generated types as they are, also in its fake core, which implements `CoreInterface` and extends `ThreadHandle(NoHandle)`. So a change of the interface shows as a compile error there.
- `ThreadListener::unqueued(text)`: a message that waited for the turn which the user stopped, or that was taken back with `edit_queued`. It is the user's again, and comes besides `sent`.
- `Contact::Lost` and `ThreadLink::Lost` carry a sentence without its full stop, with the machine's name: "kotys does not answer".
- `Item.Tool.state`, `ThreadStatus.queued`, `Started.next`, `CopyPlan`: good as committed, nothing to change.

## Found with a real model and two machines

What a phone cannot mend, as the worker or the daemon would have to say it:

- An ask does not say what a longer-lasting choice allows. The terminal shows `git *` for `git log`; the app can only say that it is wider. `PermissionMeta` could carry it.
- A client that joins in the middle of an answer hears only the rest of it. The app keeps what it had and marks the gap with `…`; one that opens the thread then sees the end first, until the answer is whole.
- `updated_at` of a thread stays at the time it was made, so the list tells its age and sorts by it.
- A thread without a project runs on whichever machine answers the phone, also on one without a provider.

## The UI

One idea leads it: **a phone is for answering, a desk is for reading.** Most visits last ten seconds: something waits, you decide, you leave.

**Threads (home).** What waits for you comes first, as cards under "Waiting for you": the title, `shop on desk`, how long it has waited. A tap opens the question in a sheet over the list, with the command in monospace and `Allow` / `Deny` in thumb reach, and "more" for the longer-lasting choices. You never have to open the thread to answer. Below that, all other threads in one flat list, newest first: a state mark (a slow pulse while it works, hollow at rest, grey when its machine is off), title, project and machine in one quiet line, time at the right. No nested navigation by machine or project; a row of filter chips does that. A thin line at the top says only what is wrong ("Connecting...", "No connection for 2 min"), and nothing when all is well.

**A thread.** The transcript has prose in a readable proportional font and only code in monospace. Your messages are a tinted block, not a chat bubble: threads are documents. A tool call is one line (`bash  Run calculator tests  0.8 s`), red when it failed, and opens to its output. Consecutive calls fold into "6 calls" once the turn is over. Streaming text grows without the list jumping; when you scrolled up, a "new below" pill brings you back. An ask replaces the composer at the bottom, since nothing else is to be done then. While a turn runs the send button has a stop button beside it.

**New thread.** One sheet with the text field first and the keyboard open. Under it three chips, project, machine, model, each with a sensible value already. The machine chip says the price: `desk · copies 1.2 GiB first`. `@` works as in the TUI.

**Machines.** The machines with online state, their projects and copies. The phone itself is there with "Forget this phone". Revoking is not in the first version.

**Enrolling.** One screen: a camera view for the code, and "Paste a code instead". It says in one sentence what the phone may do after this (run commands on all your machines).

**Look.** Dark first, with a light theme. The colours come from makima's default theme (near-black warm background, soft red accent, peach for what waits), not from Material You. One accent colour, used only for what needs you. No elevation shadows; borders and tint. Edge to edge, predictive back, large text and TalkBack labels work. Motion only where something changes state.

**What changed while building it.**

- An ask takes no answer in its first half second: it can take the place of another one right under the finger. "More choices" turns into "Fewer choices" and stays where it is, for the same reason.
- New threads begin in a bar at the bottom that looks like the field of a thread, not in a floating button.
- What failed has a cross and not a red dot, which said too little beside the pulse of what works.
- Calls of the newest turn fold only while the reader is at the end, or the text would move away under them.
- A code that is typed or pasted counts once "Use this code" is tapped: its beginning looks like a whole code already.
- A mention that is picked from the list becomes a choice and leaves the text at once.
- What is written and not sent is kept for each thread, also when Android ends the app in the background.

## Not in this version

Notifications while the app is asleep (needs a foreground service or a push service: decide later), images, plugin windows, editor, file completion, revoking, copying projects on their own. The app says in its settings that it hears nothing while it is closed.

## Building

- Everything heavy on kotys. JDK 21 and Gradle 8.10.2 come from the heart-rate app, read only: `H=/run/media/root/home_is_real/data/hr-target`. Our own files go to `/home/luna/android/`: `env.sh` (use it, not that of `$H`, which writes there), an SDK of our own with NDK r30 and the system image, `GRADLE_USER_HOME`, `ANDROID_USER_HOME` with the debug keystore, AVD (`emu.sh` starts it; adb on port 5137). Nothing is ever written under `/run/media/root/`.
- Rust through `MIRROR=ukai-android .ssh/safe-run.sh`, for `aarch64-linux-android` and, for the emulator, `x86_64-linux-android`.
- Gradle 8.10.2, AGP 8.7.3, Kotlin 2.2.21, compile and target SDK 35, min SDK 28. Codes are read with CameraX and ZXing, without Google Play services.
- One script `android/build.sh` does all of it and leaves the APK in `android/dist/` (ignored by git): `MIRROR=ukai-android .ssh/safe-run.sh remote env UKAI_ANDROID_ENV=/home/luna/android/env.sh android/build.sh`.
- A debug build shows itself without a machine: `am start -n pm.l4.ukai/.MainActivity --ez fake true`, with `--es scene lost` and `--es show thread:build` for more (`Start.kt`).
- The run against a real daemon used a scripted model on localhost: the OpenAI login on kotys has run out.

## Done when

1. `ukai-phone` has tests on Linux that run it against a real daemon in the harness of `tests/daemon_workers`: enrol, list, start, stream, permission, question, cancel, lost link and resume, revoked, a refused message that comes back.
2. The APK for arm64 is built and signed with a debug key.
3. On the emulator, with a real daemon on kotys in throwaway state: enrol by pasting, answer a permission from the home screen, start a thread, watch it stream. Screenshots of every screen, dark and light, in `android/dist/screenshots/`.
4. `just ci` still passes on the branch.
