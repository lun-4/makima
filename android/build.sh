#!/usr/bin/env bash
# Builds the app: Rust for arm64 and x86_64, its Kotlin side, tests and APKs, which land in
# android/dist/. Needs what `just web-core` needs, rustup with both Android targets and, in the
# environment, JAVA_HOME, ANDROID_HOME and ANDROID_NDK_HOME. A file named in UKAI_ANDROID_ENV can set
# them.
#
# Usage: android/build.sh [--bindings-only] [gradle tasks...]
set -euo pipefail

MIN_SDK=28
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
[ -z "${UKAI_ANDROID_ENV:-}" ] || source "$UKAI_ANDROID_ENV"
: "${JAVA_HOME:?}" "${ANDROID_HOME:?}" "${ANDROID_NDK_HOME:?}"

(cd "$root" && just web-core) || {
  echo "android/build.sh needs ukai-core.wasm, and \`just web-core\` did not build it" >&2
  exit 1
}

out=$root/target/android
rust_out=${CARGO_TARGET_DIR:-$root/target}
gradle=${GRADLE_BIN:-gradle}
llvm=$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER=$llvm/aarch64-linux-android$MIN_SDK-clang
export CARGO_TARGET_X86_64_LINUX_ANDROID_LINKER=$llvm/x86_64-linux-android$MIN_SDK-clang
export CC_aarch64_linux_android=$CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER
export CC_x86_64_linux_android=$CARGO_TARGET_X86_64_LINUX_ANDROID_LINKER
# An app without the core, or with an old one, is of no use.
export UKAI_WEB_DIST=$root/ukai-web/dist
export AR_aarch64_linux_android=$llvm/llvm-ar AR_x86_64_linux_android=$llvm/llvm-ar

cd "$root"
only_bindings=
if [ "${1:-}" = --bindings-only ]; then
  only_bindings=1
  shift
fi

cargo build --locked -p ukai-phone --lib
rm -rf "$out/generated"
cargo run --locked -q -p ukai-phone --features bindgen --bin uniffi-bindgen -- \
  generate --no-format --language kotlin --out-dir "$out/generated" \
  "$rust_out/debug/libukai_phone.so"

if [ -z "$only_bindings" ]; then
  while read -r target abi; do
    cargo build --locked --release -p ukai-phone --lib --target "$target"
    install -D "$rust_out/$target/release/libukai_phone.so" "$out/jniLibs/$abi/libukai_phone.so"
  done <<'TARGETS'
aarch64-linux-android arm64-v8a
x86_64-linux-android x86_64
TARGETS
fi

[ $# -gt 0 ] || set -- testDebugUnitTest assembleDebug
"$gradle" -p android --project-cache-dir "$out/gradle" --console=plain "$@"
mkdir -p android/dist
cp "$out"/app/outputs/apk/debug/*.apk android/dist/
ls -l android/dist/*.apk
