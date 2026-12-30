# Releasing pi-rs

A maintainer starts a release with one command. The script prepares a pull
request. When it merges into `main`, the Release workflow verifies the merged
commit and pushes a lightweight Git tag named `vX.Y.Z`.

## Preview

From the repository root with Python 3.11+ and Git, run

```sh
python3 scripts/release.py patch --dry-run
```

Use `patch`, `minor`, `major` or a higher numeric version such as `1.0.0`.
The preview reads committed files at `HEAD`, prints the target branch and
affected paths, and makes no changes or network requests. Commit the release
notes under `## [Unreleased]` in `CHANGELOG.md` before preparing a release.

## Open the release PR

Start from a clean `main` at the current `origin/main`. Use a checkout with
push access to the project, a configured Git identity, Rust 1.89+ and
[GitHub CLI](https://cli.github.com/) authenticated for the same repository.

```sh
python3 scripts/release.py patch
```

The script checks for an existing release branch or tag. In a temporary Git
worktree it updates the root package and crates, their versioned local
dependencies, and the corresponding local entries in Cargo lockfiles,
including fixture lockfiles. It moves the pending notes under a heading
dated in UTC and leaves an empty `[Unreleased]` section. It runs
`cargo metadata --locked` for the affected lockfiles before pushing a single
commit to `release/vX.Y.Z` and opening a PR. Your local branch stays in place.

If GitHub CLI fails after the push, verify the remote branch and open the
PR with `gh pr create --base main --head release/vX.Y.Z --fill`, substituting
the generated version. Keep the branch name and the release diff intact.

## Merge and verify

Review the version and release notes, wait for the checks to pass, and
merge the PR into `main`. The workflow recomputes the release from the
merged commit's first parent and checks every changed file. It tags the
exact merged commit even if `main` has moved on. Other PRs, closed unmerged
PRs and PRs from forks cannot trigger the tag step.

Check the tag with `git ls-remote --tags origin refs/tags/vX.Y.Z`. Rerunning
the tag job for the same commit is safe. An existing tag on a different
commit stops the push. This workflow does not publish to crates.io or
create a GitHub Release.

## Check the CLI

To build a release, check out its tag or pass `--tag vX.Y.Z` to
`cargo install --git`. A build with the matching tag shows `pi-rs X.Y.Z`.
Other Git builds show `pi-rs X.Y.Z+dev.<12 hex digits>`. The hash identifies
the build's `HEAD` and does not encode uncommitted edits. A source archive
without Git metadata falls back to the package version. Both `pi` and
`pi-rs` accept `--version`, `-v` and `-V`.

Run `python3 -B -m unittest discover -s scripts` to test the release process
and version display in temporary local repositories.
