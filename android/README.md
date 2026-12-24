# ukai for Android

The app is Kotlin and Compose, and knows nothing of protocols. Everything about machines and threads is in the Rust crate `ukai-phone`, which it reaches through UniFFI: the types are in `ukai-phone/src/api.rs`, and `ukai-phone` has the tests against real daemons (`tests/daemon_workers/phone.rs`). `just ci` covers the Rust half only.

```bash
just android                    # tests, and APKs for arm64 and x86_64 in android/dist/
adb install -r android/dist/app-arm64-v8a-debug.apk
```

That needs:

- `rustup target add aarch64-linux-android x86_64-linux-android`
- `JAVA_HOME` (JDK 21), `ANDROID_HOME` (platform 35, build-tools 35) and `ANDROID_NDK_HOME` (r30)
- Gradle 8.10, as `gradle` or in `GRADLE_BIN`

A script named in `UKAI_ANDROID_ENV` can set these. Updates install over each other only with the same debug keystore (`ANDROID_USER_HOME`).

To work on a screen without a machine, start the debug app with example data:

```bash
adb shell am start -n pm.l4.ukai/.MainActivity --ez fake true
```

After a change in `ukai-phone/src/api.rs`, `android/build.sh --bindings-only` writes the Kotlin side again.
