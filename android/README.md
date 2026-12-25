# ukai for Android

The app is Kotlin and Compose. It shows the views that the core gives it, and tells the core what the user does. What a client of ukai decides is in `ukai-core`, which runs here as the same `ukai-core.wasm` as in the web client. The Rust crate `ukai-phone` carries out what the core says, and the app reaches it through UniFFI (`ukai-phone/src/api.rs`). The tests against real daemons are in `tests/daemon_workers/phone.rs`. `just ci` covers the Rust half only.

```bash
just android                    # tests, and APKs for arm64 and x86_64 in android/dist/
adb install -r android/dist/app-arm64-v8a-debug.apk
```

That needs:

- What `just web-core` needs, which `ukai-core-wasm/build.sh` says
- `rustup target add aarch64-linux-android x86_64-linux-android`
- `JAVA_HOME` (JDK 21), `ANDROID_HOME` (platform 35, build-tools 35) and `ANDROID_NDK_HOME` (r30)
- Gradle 8.10, as `gradle` or in `GRADLE_BIN`

These APKs are debug builds. Whoever has `adb` access to the unlocked phone can attach to the app and read its key, and that key can run commands on all your machines. So turn USB debugging off when you do not need it, and do not hand these APKs to others. There is no release build yet, as it needs a signing key of your own.

A script named in `UKAI_ANDROID_ENV` can set these. Updates install over each other only with the same debug keystore (`ANDROID_USER_HOME`).

`adb logcat -s ukai` says why a core ended.

To work on a screen without a machine, start the debug app with example data:

```bash
adb shell am start -n pm.l4.ukai/.MainActivity --ez fake true
```

After a change of the views or actions in `ukai-core`, `ukai-phone/src/api.rs` has to say the same, or it does not compile. Then `android/build.sh --bindings-only` writes the Kotlin side again.
