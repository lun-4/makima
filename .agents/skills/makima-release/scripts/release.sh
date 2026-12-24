#!/usr/bin/env bash
# Cut a makima release. Run from the repo root.
#
# Usage:
#   release.sh <X.Y.Z>                 bump + verify + tag
#   release.sh bump <X.Y.Z>            preflight checks, then edit the version files
#   release.sh verify <X.Y.Z> [recipe...]
#                                      remote CI + release build, checks `makima --version`
#                                      recipes default to `ci`; pass e.g.
#                                      `fmt-check lint test gen-docs-check machete`
#                                      to skip a step broken by the build box
#   release.sh tag <X.Y.Z>             commit the release files and create tag vX.Y.Z
#
# Never pushes.
set -euo pipefail

GOLDEN=makima-ui/src/splash_golden.txt
QUICK_START=site/docs/content/quick-start/_index.md
CORE_LOCK=ukai-core-wasm/Cargo.lock
RELEASE_FILES=(Cargo.toml Cargo.lock "$CORE_LOCK" "$GOLDEN" "$QUICK_START")
GOLDEN_VERSION_END_X=78
MAIN_BRANCH=origin/mistress
REMOTE_CI=.ssh/remote-ci.sh

die() { echo "release: $*" >&2; exit 1; }

workspace_version() {
  awk '/^\[workspace.package\]/{s=1;next} /^\[/{s=0} s && /^version *=/{gsub(/[" ]/,"");sub(/version=/,"");print;exit}' Cargo.toml
}

check_version_arg() {
  [[ ${1:-} =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "expected a version like 0.6.0, got '${1:-}'"
}

preflight() {
  local version=$1 tag=v$1
  [ -f Cargo.toml ] && [ -f "$GOLDEN" ] || die "run from the makima repo root"
  git diff --quiet HEAD -- || die "tracked files have uncommitted changes"
  git fetch -q origin --tags
  git merge-base --is-ancestor "$MAIN_BRANCH" HEAD || die "HEAD does not contain $MAIN_BRANCH; update the branch first"
  [ "$(git rev-parse --abbrev-ref HEAD)" != mistress ] || die "on mistress; create a luna.release-* branch first"
  [ -z "$(git ls-remote --tags origin "$tag")" ] || die "$tag already exists on origin; never move a published tag"
  if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
    die "local $tag exists ($(git log -1 --format='%h %s' "$tag")) but not on origin; if it is an upstream maki tag, run: git tag -d $tag"
  fi
  [ "$(workspace_version)" != "$version" ] || die "Cargo.toml already at $version"
}

rewrite_golden() {
  local old=v$1 new=v$2 tmp
  tmp=$(mktemp)
  awk -v old="$old" -v new="$new" -v end="$GOLDEN_VERSION_END_X" '
    BEGIN { os = end - length(old) + 1; ns = end - length(new) + 1 }
    {
      split($0, p, /[, ]/)
      if (p[2] != 0) { rest[++nrest] = $0; next }
      x = p[1] + 0; glyph = substr($0, length(p[1]) + length(p[2]) + 3)
      if (x >= os && x <= end) { seen++; if (glyph != substr(old, x - os + 1, 1)) bad = bad " " x; next }
      if (x >= ns && x <= end) next
      row[x] = $0
    }
    END {
      if (seen != length(old) || bad != "") { print "golden row 0 does not hold " old " ending at x=" end (bad ? " (mismatch at" bad ")" : "") > "/dev/stderr"; exit 1 }
      for (i = 1; i <= length(new); i++) row[ns + i - 1] = (ns + i - 1) ",0 " substr(new, i, 1)
      n = 0; for (x in row) xs[++n] = x + 0
      for (i = 2; i <= n; i++) { v = xs[i]; for (j = i - 1; j >= 1 && xs[j] > v; j--) xs[j + 1] = xs[j]; xs[j + 1] = v }
      for (i = 1; i <= n; i++) print row[xs[i]]
      for (i = 1; i <= nrest; i++) print rest[i]
    }' "$GOLDEN" > "$tmp" || { rm -f "$tmp"; die "could not rewrite $GOLDEN"; }
  mv "$tmp" "$GOLDEN"
}

bump() {
  local version=$1 old
  preflight "$version"
  old=$(workspace_version)
  [ -n "$old" ] || die "no [workspace.package] version in Cargo.toml"
  rewrite_golden "$old" "$version"
  sed -i "/^\[workspace.package\]/,/^\[/ s/^version = \"$old\"/version = \"$version\"/" Cargo.toml
  sed -i "s/--tag v$old/--tag v$version/" "$QUICK_START"
  cargo update --workspace --offline -q
  cargo update --workspace --offline -q --manifest-path ukai-core-wasm/Cargo.toml
  [ "$(workspace_version)" = "$version" ] || die "Cargo.toml bump failed"
  grep -q -- "--tag v$version" "$QUICK_START" || die "$QUICK_START has no --tag v$old example to update"
  local moved
  moved=$(git diff -U0 Cargo.lock "$CORE_LOCK" | grep '^[-+]version' | grep -v -e "\"$old\"" -e "\"$version\"" || true)
  [ -z "$moved" ] || die "Cargo.lock moved dependency versions: $moved"
  echo "release: bumped $old -> $version"
  git diff --stat
  local leftovers
  leftovers=$(git grep -n -F "$old" -- ':!*Cargo.lock' ':!patches' ':!.agents' | grep -v -e "\"$old\"" || true)
  [ -z "$leftovers" ] || { echo "release: other mentions of $old (dependency versions are fine):"; echo "$leftovers"; }
}

verify() {
  local version=$1; shift
  local recipes=("${@:-ci}") chain="" tmp log
  [ -x "$REMOTE_CI" ] || die "$REMOTE_CI not found; validate locally with just ci and makima --version"
  [ "$(workspace_version)" = "$version" ] || die "Cargo.toml is not at $version; run bump first"
  for r in "${recipes[@]}"; do chain+="just $r && "; done
  local script
  script=$(<"$REMOTE_CI")
  [[ $script == *$'\njust ci\n'* ]] || die "could not patch $REMOTE_CI (no 'just ci' line)"
  tmp=$(mktemp "$(dirname "$REMOTE_CI")/.release-ci.XXXXXX") log=$(mktemp)
  printf '%s\n' "${script/$'\njust ci\n'/$'\n'"sh -c '${chain}UKAI_WEB_DIST=\"\$PWD/ukai-web/dist\" cargo build --release -p makima && \"\$CARGO_TARGET_DIR\"/release/makima --version'"$'\n'}" > "$tmp"
  echo "release: running remote ${recipes[*]} + release build, log at $log"
  bash "$tmp" > "$log" 2>&1 || { rm -f "$tmp"; tail -30 "$log"; die "remote verify failed, full log at $log"; }
  rm -f "$tmp"
  grep -qx "makima $version" "$log" || { tail -10 "$log"; die "binary did not report makima $version"; }
  echo "release: verified, binary reports makima $version"
}

tag() {
  local version=$1
  [ "$(workspace_version)" = "$version" ] || die "Cargo.toml is not at $version"
  git add -- "${RELEASE_FILES[@]}"
  git commit -q -m "Bump version to $version"
  git tag -a "v$version" -m "v$version"
  git log --oneline -2
  echo "release: tagged v$version, nothing pushed. To publish:"
  echo "  git push origin $(git rev-parse --abbrev-ref HEAD)   # then merge into mistress"
  echo "  git push origin v$version                            # triggers release.yml"
}

case ${1:-} in
  bump|verify|tag) cmd=$1; shift; check_version_arg "${1:-}"; "$cmd" "$@" ;;
  *) check_version_arg "${1:-}"; [ $# -eq 1 ] || die "full run takes only a version"; bump "$1"; verify "$1"; tag "$1" ;;
esac
