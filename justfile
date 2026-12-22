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

test *ARGS:
    cargo nextest run --workspace {{ARGS}}

# The worker protocol's tests again, with every in-process worker behind a real
# socket.
test-socket *ARGS:
    MAKIMA_TEST_WIRE_SOCKET=1 cargo nextest run --workspace -E 'test(/wire::/) | (package(makima-ui) & test(/event_loop::/))' {{ARGS}}

# clippy, then Luau's type checker over ukai's bundled plugins and the drift check of their contracts.
lint:
    cargo clippy --all --tests --benches -- -D warnings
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

gen-docs:
    cargo run -p makima-docgen

gen-docs-check:
    cargo run -p makima-docgen -- --check

machete:
    cargo-machete

# Criterion benches (makima-lua: luau_perf, splash_perf, provider_perf). Pass a filter to pick
# one, e.g. `just bench -- pull_roundtrip`; slow meters are sample_size 10.
bench *ARGS:
    cargo bench -p makima-lua {{ARGS}}

# Full CI check (`test` covers `gen-docs-check` through makima-docgen's `committed_docs_match_sources`)
ci: fmt-check lint pylint test test-socket machete
