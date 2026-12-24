#!/usr/bin/env bash
# Builds net/ to dist/net.js.gz and dist/net.wasm.gz. Needs the target wasm32-unknown-unknown, a C
# compiler that knows wasm (clang, or zig), wasm-bindgen in the version of Cargo.toml, wasm-opt and
# node. `just web-net` runs it when something in net/ changed.
set -euo pipefail
cd "$(dirname "$0")"
need() {
  echo "ukai-web/net/build.sh needs $1" >&2
  exit 1
}
version=$(sed -n 's/^wasm-bindgen = "=\(.*\)"$/\1/p' Cargo.toml)
[ "$(wasm-bindgen --version 2> /dev/null)" = "wasm-bindgen $version" ] ||
  need "wasm-bindgen $version: cargo install --locked wasm-bindgen-cli@$version"
command -v wasm-opt > /dev/null || need "wasm-opt, from binaryen"
command -v clang > /dev/null || command -v zig > /dev/null || need "clang or zig"
[ -d "$(rustc --print target-libdir --target wasm32-unknown-unknown)" ] ||
  need "Rust for wasm: rustup target add wasm32-unknown-unknown"
target=${CARGO_TARGET_DIR:-$PWD/target}
tools=$target/tools out=$target/page
mkdir -p "$tools" "$out"
if command -v clang > /dev/null; then
  # A CC for the host, as nix sets it, would otherwise build the C of ring for the host.
  export CC_wasm32_unknown_unknown=${CC_wasm32_unknown_unknown:-clang}
  if command -v llvm-ar > /dev/null; then
    export AR_wasm32_unknown_unknown=${AR_wasm32_unknown_unknown:-llvm-ar}
  fi
else
  # zig takes no --target of the kind that cc passes.
  cat > "$tools/clang" <<'SH'
#!/bin/sh
for argument; do
  shift
  case $argument in --target=*) ;; *) set -- "$@" "$argument" ;; esac
done
exec zig cc -target wasm32-freestanding "$@"
SH
  printf '#!/bin/sh\nexec zig ar "$@"\n' > "$tools/llvm-ar"
  chmod +x "$tools"/*
  export CC_wasm32_unknown_unknown=$tools/clang AR_wasm32_unknown_unknown=$tools/llvm-ar
fi
# Paths of whoever builds it do not belong into the file.
export RUSTFLAGS="--cfg getrandom_backend=\"wasm_js\" --remap-path-prefix=$PWD=net --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=cargo"
cargo build --locked --release --target wasm32-unknown-unknown --target-dir "$target"
wasm-bindgen "$target/wasm32-unknown-unknown/release/net.wasm" --out-dir "$out" --target web --weak-refs
wasm-opt -Oz --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
  --enable-mutable-globals --enable-reference-types --enable-multivalue \
  -o "$out/net.wasm" "$out/net_bg.wasm"
cp "$out/net.d.ts" ../app/src/net.d.ts
mkdir -p "$out/packed"
sed 's/net_bg\.wasm/net.wasm/g' "$out/net.js" > "$out/packed/net.js"
node ../app/pack.mjs "$out/packed/net.js" "$out/net.wasm"
