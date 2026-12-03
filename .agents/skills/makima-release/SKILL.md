---
name: makima-release
description: Cut a makima release - bump the workspace version, validate the build, commit, and tag vX.Y.Z on top of the latest mistress. Use whenever the user asks to release, tag a version, bump the version, ship X.Y.Z, or says the binary reports the wrong version. Not for drafting release notes alone or for syncing with upstream maki.
disable-model-invocation: true
---

# Releasing makima

Run everything from the repo root. The work is done by
`.agents/skills/makima-release/scripts/release.sh`, called `release.sh` below.
It never pushes. Pushing a `v*` tag to `origin` (`lun-4/makima`) triggers
`.github/workflows/release.yml`, which builds the binaries and publishes the
GitHub release with generated notes.

## 1. Pick the version

If the user did not name the version, ask with the question tool before
running anything. Offer the next patch and the next minor based on the latest
fork tag (`git ls-remote --tags origin 'v*' | sort -V -t/ -k3 | tail -3`),
recommending the minor. `X.Y.Z` below is the chosen version.

## 2. Branch

The release commit goes on top of the latest `origin/mistress`. The user
usually creates a `luna.release-XYZ` branch first; if they are still on
`mistress`, create one from `origin/mistress`.

## 3. Run it

```sh
.agents/skills/makima-release/scripts/release.sh X.Y.Z
```

This runs the three phases below in order and stops at the first failure.
Each phase can be run on its own as `release.sh <phase> X.Y.Z`:

- `bump`: checks that tracked files are clean, HEAD contains
  `origin/mistress`, you are not on `mistress`, and the tag is not on origin
  or local. Then it updates the `[workspace.package]` version, the version
  cells in `makima-ui/src/splash_golden.txt`, the `--tag` example in the
  quick-start docs, and `Cargo.lock`. It fails if the lockfile moves any
  dependency, and lists other mentions of the old version to review.
- `verify [recipe...]`: runs the recipes (default `ci`) plus a release build
  on the build box through `.ssh/remote-ci.sh`, and checks that
  `makima --version` prints `makima X.Y.Z`. It prints the log path.
- `tag`: commits only the release files as "Bump version to X.Y.Z" and
  creates the annotated tag `vX.Y.Z`. Untracked local state stays out.

## When it stops

- **Local tag exists but not on origin**: often an upstream tontinton/maki
  tag pulled in by `git fetch upstream --tags`. Check the commit it prints.
  If it is upstream's, `git tag -d vX.Y.Z` and rerun. If it is our own
  unpushed release, ask the user.
- **HEAD does not contain origin/mistress**: tell the user. Do not rebase
  their branch for them.
- **Verify fails on a step unrelated to the bump** (for example, a broken
  Python on the build box failing `pylint`): read the log, then rerun the
  other steps and continue:

  ```sh
  .agents/skills/makima-release/scripts/release.sh verify X.Y.Z fmt-check lint test gen-docs-check machete
  .agents/skills/makima-release/scripts/release.sh tag X.Y.Z
  ```

  Report the skipped step to the user.
- **Failure after bump**: the edits stay in the worktree. Fix and continue
  with `verify`/`tag`, or reset with `git checkout -- .` and start again.

## 4. Publish (only when the user says so)

Give the user the push commands the script prints. Push the tag only after the
commit is on `mistress`, so the release is on the main branch.

## Summary to the user

Include the commit hash and its parent, the validation results including the
`--version` output, any local tag you deleted, skipped CI steps, and the push
commands that are still pending.
