# ukai on Android: a first app

Branch `luna.120-ukai-android`, from `luna.120-ukai` at `f78c1b343`. An experiment: it shows the UI and works against a real daemon. How it joins the rest of the codebase (shared crates, CI, releases) is decided later, so changes outside the two new directories stay small and additive.

## Shape

```
android/        Kotlin, Compose. Screens, camera, key storage. No protocol knowledge.
   | UniFFI
ukai-phone/     Rust. Enrols, connects, follows threads, turns journals into items. Tested on Linux.
   |
ukai-net, ukai-protocol, makima-protocol, ukai-directory
```

- `ukai-phone` never depends on `ukai-client`, `makima-storage`, `makima-agent`, `makima-lua` or `ukai-daemon`: SQLite, curl, Luau and `fork` do not belong on a phone. Record types it needs are tolerant ones of its own: an unknown record or field is skipped.
- The logic is that of the web client (`ukai-web/app/src/{phone,daemon,thread,journal}.ts`). It is the reference for order and edge cases.
- A phone is `client_only: true`. Through `ukai-net` it connects by relay first and directly when it can.

## The interface (both sides build against this)

```
parse_ticket(text) -> Ticket?                      // also from "<page>#phone1..."
install_context(...)                               // iroh's DNS needs the application Context, before anything else

Core(store: Store, listener: CoreListener)
  is_enrolled() -> bool
  enroll(ticket, name)                             // suspends; errors carry a sentence for the user
  start() / stop() / network_changed() / forget()
  route(text, project?, machine?) -> Route         // mentions, whether a copy is needed and how big
  models(machine) -> [Model]
  start_thread(NewThread) -> Started{machine, id} | ConfirmCopy{text, bytes} | ChooseSource{copies}
  stop_thread(id) / delete_thread(id)
  open_thread(id, ThreadListener) -> ThreadHandle

Store:          load() -> bytes?  /  save(bytes)   // Kotlin encrypts it with a Keystore key
CoreListener:   contact(Connected{machine, direct} | Connecting | Lost{since_ms, reason} | Refused)
                world(machines, projects, threads)
                notice(text, is_error)
ThreadHandle:   send(text) -> SendId / cancel() / close()
                answer_permission(ask, choice) / answer_question(ask, answers?)     // none: dismissed
                tool_body(call) -> text
ThreadListener: items(from, items)                 // replaces everything from index `from`
                live(text, thinking, retry?)       // about once per frame at most
                asks([Permission{id, tool, scope, choices} | Question{id, questions} | Other{id, text}])
                status(working, queued, failure?)
                link(state)
                sent(SendId, returned: text?)      // the text comes back when it was not taken
Item = User{text, images} | Agent{text} | Thinking{text} | Note{text, is_error}
     | Tool{call, name, header, state, lines, duration_ms?}
```

Names may follow Rust and Kotlin habits. A change of meaning is written here first.

## The UI

One idea leads it: **a phone is for answering, a desk is for reading.** Most visits last ten seconds: something waits, you decide, you leave.

**Threads (home).** What waits for you comes first, as cards under "Waiting for you": the title, `shop on desk`, how long it has waited. A tap opens the question in a sheet over the list, with the command in monospace and `Allow` / `Deny` in thumb reach, and "more" for the longer-lasting choices. You never have to open the thread to answer. Below that, all other threads in one flat list, newest first: a state mark (a slow pulse while it works, hollow at rest, grey when its machine is off), title, project and machine in one quiet line, time at the right. No nested navigation by machine or project; a row of filter chips does that. A thin line at the top says only what is wrong ("Connecting...", "No connection for 2 min"), and nothing when all is well.

**A thread.** The transcript has prose in a readable proportional font and only code in monospace. Your messages are a tinted block, not a chat bubble: threads are documents. A tool call is one line (`bash  Run calculator tests  0.8 s`), red when it failed, and opens to its output. Consecutive calls fold into "6 calls" once the turn is over. Streaming text grows without the list jumping; when you scrolled up, a "new below" pill brings you back. An ask replaces the composer at the bottom, since nothing else is to be done then. While a turn runs the send button has a stop button beside it.

**New thread.** One sheet with the text field first and the keyboard open. Under it three chips, project, machine, model, each with a sensible value already. The machine chip says the price: `desk · copies 1.2 GiB first`. `@` works as in the TUI.

**Machines.** The machines with online state, their projects and copies. The phone itself is there with "Forget this phone". Revoking is not in the first version.

**Enrolling.** One screen: a camera view for the code, and "Paste a code instead". It says in one sentence what the phone may do after this (run commands on all your machines).

**Look.** Dark first, with a light theme. The colours come from makima's default theme (near-black warm background, soft red accent, peach for what waits), not from Material You. One accent colour, used only for what needs you. No elevation shadows; borders and tint. Edge to edge, predictive back, large text and TalkBack labels work. Motion only where something changes state.

## Not in this version

Notifications while the app is asleep (needs a foreground service or a push service: decide later), images, plugin windows, editor, file completion, revoking, copying projects on their own. The app says in its settings that it hears nothing while it is closed.

## Building

- Everything heavy on kotys. Toolchain of the heart-rate app, read only: `H=/run/media/root/home_is_real/data/hr-target` (JDK 21, SDK, Gradle 8.10.2). Our own files go to `/home/luna/android/`: NDK r30, system image, `GRADLE_USER_HOME`, `ANDROID_USER_HOME` with the debug keystore, AVD. Nothing is ever written under `/run/media/root/`.
- Rust through `MIRROR=ukai-android .ssh/safe-run.sh`, for `aarch64-linux-android` and, for the emulator, `x86_64-linux-android`.
- Gradle 8.10.2, AGP 8.7.3, Kotlin 2.2.21, compile and target SDK 35, min SDK 28. Codes are read with CameraX and ZXing, without Google Play services.
- One script `android/build.sh` does all of it and leaves the APK in `android/dist/` (ignored by git).

## Done when

1. `ukai-phone` has tests on Linux that run it against a real daemon in the harness of `tests/daemon_workers`: enrol, list, start, stream, permission, question, cancel, lost link and resume, revoked, a refused message that comes back.
2. The APK for arm64 is built and signed with a debug key.
3. On the emulator, with a real daemon on kotys in throwaway state: enrol by pasting, answer a permission from the home screen, start a thread, watch it stream. Screenshots of every screen, dark and light, in `android/dist/screenshots/`.
4. `just ci` still passes on the branch.
