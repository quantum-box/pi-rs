# Releasing pi-rs

A release is prepared on the branch of the pull request that contains the
change. When that pull request merges into `main`, the Release workflow
verifies the version bump and pushes a lightweight Git tag named `vX.Y.Z`.

## Preview

From the repository root with Python 3.11+ and Git, run

```sh
python3 scripts/release.py patch --dry-run
```

Use `patch`, `minor`, `major` or a higher numeric version such as `1.0.0`.
The preview reads committed files at `HEAD`, prints the target version and
affected paths, and makes no changes or network requests. Commit the release
notes under `## [Unreleased]` in `CHANGELOG.md` before preparing a release.

## Prepare the release in the change PR

Start from a clean checkout of the implementation branch (not `main`) with
push access to the project, a configured Git identity and Rust 1.89+.

```sh
python3 scripts/release.py patch
```

The script updates the root package and crates, their versioned local
dependencies, and the corresponding local entries in Cargo lockfiles,
including fixture lockfiles. It moves the pending notes under a heading
dated in UTC and leaves an empty `[Unreleased]` section. It runs
`cargo metadata --locked` for the affected lockfiles before committing the
release as `Release vX.Y.Z`, pushing that commit to the current branch, and
fast-forwarding the local branch. The change pull request now contains both
the implementation and the version bump.

## Merge and verify

Review the version and release notes, wait for the checks to pass, and
merge the pull request into `main`. The workflow recomputes the release from
the merged commit's first parent and checks every release file, while allowing
the implementation changes in the same pull request. It tags the exact merged
commit even if `main` has moved on. Other pull requests, closed unmerged pull
requests and pull requests from forks cannot trigger the tag step.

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
