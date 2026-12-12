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

lint:
    cargo clippy --all --tests --benches -- -D warnings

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

gen-docs:
    cargo run -p makima-docgen

gen-docs-check:
    cargo run -p makima-docgen -- --check

machete:
    cargo-machete

# The Claude Agent bridge (TypeScript, Node 24+); not part of `ci`.
bridge-check:
    cd claude-agent-bridge && npm install --omit=optional && npm run check && npm test

# Criterion benches (makima-lua: luau_perf, splash_perf, provider_perf). Pass a filter to pick
# one, e.g. `just bench -- pull_roundtrip`; slow meters are sample_size 10.
bench *ARGS:
    cargo bench -p makima-lua {{ARGS}}

# Full CI check (`test` covers `gen-docs-check` through makima-docgen's `committed_docs_match_sources`)
ci: fmt-check lint pylint test machete
