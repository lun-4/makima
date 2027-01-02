#!/usr/bin/env bash
# Builds ukai-core to ukai-web/dist/ukai-core.wasm.gz, the file that the page runs. Needs the
# target wasm32-unknown-unknown, wasm-opt and node. `just web-core` runs it when a source changed.
set -euo pipefail
cd "$(dirname "$0")"
# The core has about 490 KB with what it does so far (`120-ukai-core-wasm.md` hoped for 180). luna takes
# the size; the limit of 1 MiB keeps growth visible without stopping each feature that moves into the core.
MOST_GZIP_BYTES=1048576
fail() {
  echo "ukai-core-wasm/build.sh $1" >&2
  exit 1
}
command -v wasm-opt > /dev/null || fail "needs wasm-opt, from binaryen"
command -v node > /dev/null || fail "needs node"
[ -d "$(rustc --print target-libdir --target wasm32-unknown-unknown)" ] ||
  fail "needs Rust for wasm: rustup target add wasm32-unknown-unknown"
target=${CARGO_TARGET_DIR:-$PWD/target}
out=$target/core
mkdir -p "$out"
# Paths of whoever builds it do not belong into the file.
export RUSTFLAGS="--remap-path-prefix=$(dirname "$PWD")=makima --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=cargo"
cargo build --locked --release --target wasm32-unknown-unknown --target-dir "$target"
wasm-opt -Oz --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
  --enable-mutable-globals --enable-reference-types --enable-multivalue \
  --strip-debug --strip-producers --strip-target-features \
  -o "$out/ukai-core.wasm" "$target/wasm32-unknown-unknown/release/ukai_core_wasm.wasm"
size=$(gzip -9c "$out/ukai-core.wasm" | wc -c)
[ "$size" -le "$MOST_GZIP_BYTES" ] ||
  fail "made a file of $size bytes with gzip, and $MOST_GZIP_BYTES is the limit"
node ../ukai-web/app/pack.mjs "$out/ukai-core.wasm"
echo "ukai-core.wasm: $size bytes with gzip"
