---
name: makima-release
description: Cut a makima release - bump the workspace version, validate the build, commit, and tag vX.Y.Z on top of the latest mistress. Use whenever the user asks to release, tag a version, bump the version, ship X.Y.Z, or says the binary reports the wrong version. Not for drafting release notes alone or for syncing with upstream maki.
disable-model-invocation: true
---

# Releasing makima

All commands run from the repo root. Releases are tagged on the fork's
`origin` (`lun-4/makima`). Pushing a `v*` tag triggers
`.github/workflows/release.yml`, which builds the binaries and publishes the
GitHub release with generated notes, so nothing else is needed after the push.

## 1. Pick the version

If the user did not name the version, ask with the question tool before
touching anything. Offer the next patch and the next minor based on the
latest fork tag (`git ls-remote --tags origin 'v*' | sort -V -t/ -k3 | tail -3`),
recommending the minor.

Below, `X.Y.Z` is the chosen version.

## 2. Check the starting point

```sh
git fetch origin --tags
git status -sb
git log --oneline -1 origin/mistress
git log --oneline -1 HEAD
```

- The release commit goes on top of the latest `origin/mistress`. If HEAD is
  behind it, stop and tell the user instead of rebasing their branch.
- The user usually creates a `luna.release-XYZ` branch first. If they are
  still on `mistress`, create one.
- `git ls-remote --tags origin vX.Y.Z` must be empty. If the tag is already on
  origin, stop: never move a published tag.
- Local tags may collide with upstream tontinton/maki tags (v0.6.x etc. come
  from `git fetch upstream --tags`). Check with
  `git tag -l vX.Y.Z` and `git log -1 --format='%h %s' vX.Y.Z`. If the tag
  exists locally but not on origin, it belongs to upstream: delete it locally
  with `git tag -d vX.Y.Z` and mention it in the summary.

## 3. Bump the version

The binary reports `[workspace.package] version`, not the tag, so forgetting
this step ships a binary with the old version.

1. `Cargo.toml`: set `version = "X.Y.Z"` under `[workspace.package]`.
2. `makima-ui/src/splash_golden.txt`: row 0 holds `v<version>`, one cell per
   line in `x,0 <glyph>` form, right-aligned so the last char sits at `x=78`
   (`v0.6.0` uses x=73..78). Replace those lines with the new string. If the
   length changes, add or drop cells so it still ends at x=78, keeping the
   lines sorted by x. Otherwise `test_splash_lua_matches_rust_golden` fails.
3. `site/docs/content/quick-start/_index.md`: update the `--tag vX.Y.Z` example.
4. Refresh the lockfile: `cargo update --workspace --offline`.
5. Look for leftovers: `git grep -n '<old version>' -- ':!Cargo.lock' ':!patches'`.
   Hits in third-party dependency versions are fine.

`git diff Cargo.lock` must show only the workspace crates' versions changing.
If dependencies moved, revert the lockfile and run the update again with
`--offline`.

## 4. Validate

Run the full CI on the build box (see `AGENTS.local.md`):

```sh
.ssh/remote-ci.sh
```

Then confirm the binary version. Copy the script to a temp file, swap the
final `just ci` for the release build, and run the copy:

```sh
sed 's#-- just ci$#-- sh -c "cargo build --release -p makima \&\& \\$CARGO_TARGET_DIR/release/makima --version"#' \
  .ssh/remote-ci.sh > /tmp/remote-release.sh
bash /tmp/remote-release.sh
```

It must print `makima X.Y.Z`.

- If one `just ci` step fails for a reason unrelated to the bump (for example,
  a broken Python on the build box failing `pylint`), run the remaining steps
  the same way, chaining separate recipes:
  `just test && just gen-docs-check && just machete`. Never write
  `just test gen-docs-check`, because `just` passes the extra recipe names to
  `test` as test filters, and then nothing runs.
- Report every skipped or environment-failed step in the summary.

## 5. Commit and tag

```sh
git add Cargo.toml Cargo.lock makima-ui/src/splash_golden.txt site/docs/content/quick-start/_index.md
git commit -m "Bump version to X.Y.Z"
git tag -a vX.Y.Z -m "vX.Y.Z"
```

Stage only the release files. The worktree often has untracked local state
(`.agents/`, `.makima/`, drafts) that must not be committed.

## 6. Publish (only when the user says so)

Do not push without explicit permission. Give the user these commands:

```sh
git push origin luna.release-XYZ   # then merge into mistress (PR or direct)
git push origin vX.Y.Z             # triggers release.yml
```

Push the tag only after the commit has reached `mistress`, so the released
commit is on the main branch.

## Summary to the user

Include the commit hash and its parent, the files changed, the validation
results including the `--version` output, any local tag you deleted, and the
push commands that are still pending.
