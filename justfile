default:
    @just --list

install-hooks:
    git config core.hooksPath .githooks

build *ARGS:
    cargo build {{ARGS}}

# Types only, no codegen, no lints. Add `-p <crate>` to make it cheaper still.
check *ARGS:
    cargo check --workspace --tests {{ARGS}}

run *ARGS:
    cargo run {{ARGS}}

test *ARGS: web-all
    cargo nextest run --workspace {{ARGS}}

# The worker protocol's tests again, with every in-process worker behind a real
# socket.
test-socket *ARGS:
    MAKIMA_TEST_WIRE_SOCKET=1 cargo nextest run --workspace -E 'test(/wire::/) | (package(makima-ui) & test(/event_loop::/))' {{ARGS}}

clippy:
    cargo clippy --all --tests --benches -- -D warnings

# makima without ukai: its lints, that nothing of ukai is in it, and its tests. It needs neither node
# nor wasm tools nor a browser, so it is enough for a change that has nothing to do with ukai.
plain: plain-lint plain-test

# Not with `--workspace`, which joins the features of everything: a crate of ukai would hide a break.
plain-lint:
    cargo clippy -p makima --tests -- -D warnings
    cargo clippy -p makima --tests --no-default-features -- -D warnings
    scripts/plain-tree.sh

plain-test *ARGS:
    cargo nextest run --workspace --exclude 'ukai-*' --exclude 'cordis-*' --exclude luau-check --exclude makima-docgen --no-default-features {{ARGS}}

# The tests of the whole of ukai, with the makima that they need.
test-ukai *ARGS: web-all
    cargo build -p makima
    cargo nextest run -p ukai-tests {{ARGS}}

# clippy, then Luau's type checker over ukai's bundled plugins and the drift check of their contracts.
lint: clippy
    cargo nextest run -p ukai-plugins -E 'test(bundled) | test(generated)'

lint-fix:
    cargo clippy --all --tests --benches --fix

fmt-check:
    cargo fmt --all -- --check
    stylua --check plugins/

fmt:
    cargo fmt --all
    stylua plugins/

pylint:
    ruff check scripts/
    ty check scripts/

# The Luau declarations of ukai's contracts, from ukai-plugins/src/contracts.rs.
gen-contracts:
    cargo run -p ukai-plugins --example gen-contracts

# ukai's web client, which the next cargo build embeds. Builds only what changed.
web-all: web-net web

# The page and the core that it runs, enough for browsers of this machine. Needs node and the network.
web: web-core
    node ukai-web/app/pack.mjs --current app || (cd ukai-web/app && npm ci && npm run build)

# iroh in wasm, for phones. build.sh says what it needs.
web-net:
    node ukai-web/app/pack.mjs --current net || ukai-web/net/build.sh

# ukai-core in wasm, which the page runs. ukai-core-wasm/build.sh says what it needs.
web-core:
    node ukai-web/app/pack.mjs --current core || ukai-core-wasm/build.sh

# The Android app. android/README.md says what it needs.
android *ARGS:
    android/build.sh {{ARGS}}

# What the page does without a browser. Needs node and nothing installed.
web-test:
    node --test ukai-web/app/tests/*.test.ts

gen-docs:
    cargo run -p makima-docgen
    cargo run -p ukai-docgen

gen-docs-check:
    cargo run -p makima-docgen -- --check
    cargo run -p ukai-docgen -- --check

machete:
    cargo-machete

# Criterion benches (makima-lua: luau_perf, splash_perf, fuzzy_replace_perf, provider_perf). Pass a
# filter to pick one, e.g. `just bench -- pull_roundtrip`; slow meters are sample_size 10.
bench *ARGS:
    cargo bench -p makima-lua {{ARGS}}

# Full CI check (`test` covers `gen-docs-check` through `committed_docs_match_sources`,
# and what `lint` does after clippy)
# `test` builds the web client and ukai-core.wasm first, and CONTRIBUTING.md says what that needs.
# The tests of the web client need an installed Chromium or Chrome, and fail without one.
ci: fmt-check clippy plain-lint pylint web-test test test-socket machete
