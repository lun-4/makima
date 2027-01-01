#!/usr/bin/env sh
# Deletes ukai from the tree that this script is in, so that a build of the rest shows that makima needs
# nothing of it, not even a file in one of its folders. It changes the tree: run it in CI or in a copy.
set -eu
cd "$(dirname "$0")/.."

rm -rf ukai-* cordis-* luau-check
sed -i -E \
    -e '/^ *"(ukai-|cordis-|luau-check)[^"]*",$/d' \
    -e '/^(ukai-|cordis-|luau-check)[a-z-]* = \{/d' \
    -e '/^exclude = \["ukai-/d' \
    -e 's/^(ukai = \[)"dep:ukai-cli", /\1/' \
    -e 's/^default = \["ukai"\]$/default = []/' \
    Cargo.toml
sed -i -E '/package\((ukai-|cordis-|luau-check)/d' .config/nextest.toml

left=$(grep -nE '(ukai-|cordis-|luau-check)' Cargo.toml .config/nextest.toml | grep -vE '^[^:]+:[0-9]+: *#' || true)
if [ -n "$left" ]; then
    printf 'still named:\n%s\n' "$left" >&2
    exit 1
fi
