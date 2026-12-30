#!/usr/bin/env sh
# Fails when a makima without the feature `ukai` still has something of ukai in it.
set -eu

tree=$(cargo tree -p makima --no-default-features -e normal --target all --prefix none --format '{p}')
found=$(printf '%s\n' "$tree" | grep -E '^(ukai-|cordis-|luau-check |iroh|wasmtime)' | sort -u || true)
if [ -n "$found" ]; then
    printf 'makima without ukai depends on:\n%s\n' "$found" >&2
    exit 1
fi
