#!/usr/bin/env python3
"""Prepare a pi-rs release PR, or check its exact contents before tagging."""

import argparse
import datetime as dt
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

try:
    import tomllib
except ImportError:
    sys.exit("Releasing pi-rs requires Python 3.11 or newer.")


def git(*args, cwd=None):
    return subprocess.check_output(["git", *args], cwd=cwd, text=True).rstrip("\n")


def blob(ref, path):
    return subprocess.check_output(["git", "show", f"{ref}:{path}"]).decode()


def version_tuple(version):
    parts = version.split(".")
    if len(parts) != 3 or not all(re.fullmatch(r"0|[1-9][0-9]*", part) for part in parts):
        raise ValueError(f"Expected X.Y.Z, got {version!r}")
    values = tuple(map(int, parts))
    if max(values) >= 2**64:
        raise ValueError("Version component out of range")
    return values


def bump(current, target):
    old = version_tuple(current)
    levels = ["major", "minor", "patch"]
    if target in levels:
        i = levels.index(target)
        target = ".".join(map(str, old[:i] + (old[i] + 1,) + (0,) * (2 - i)))
    if version_tuple(target) <= old:
        raise ValueError(f"Version {target} must be greater than {current}")
    return target


def replace_version(value, old, new, path):
    if value != old:
        raise ValueError(f"{path}: expected {old}, found {value}")
    return new


def manifest(path, text, packages, old, new):
    """Keep formatting and check the resulting TOML against the intended edits."""
    expected = tomllib.loads(text)
    owned = path.parent in packages
    if owned:
        package = expected["package"]
        package["version"] = replace_version(package["version"], old, new, path)

    def dependencies(table):
        for name, values in table.items():
            if not isinstance(values, dict):
                continue
            if name in ("dependencies", "dev-dependencies", "build-dependencies"):
                for spec in values.values():
                    if not isinstance(spec, dict) or not {"path", "version"} <= spec.keys():
                        continue
                    source = Path(os.path.normpath(path.parent / spec["path"]))
                    if source in packages:
                        spec["version"] = replace_version(spec["version"], old, new, path)
            else:
                dependencies(values)

    dependencies(expected)
    lines = text.splitlines(keepends=True)
    section = ""
    for i, line in enumerate(lines):
        if line.startswith("["):
            section = line.strip()
        if owned and section == "[package]" and line.startswith("version = "):
            lines[i] = line.replace(f'version = "{old}"', f'version = "{new}"')
        elif "path = " in line and "version = " in line and not line.lstrip().startswith("#"):
            spec = next(iter(tomllib.loads(line).values()))
            if isinstance(spec, dict) and "path" in spec:
                source = Path(os.path.normpath(path.parent / spec["path"]))
                if source in packages:
                    lines[i] = line.replace(f'version = "{old}"', f'version = "{new}"')
    updated = "".join(lines)
    if tomllib.loads(updated) != expected:
        raise ValueError(f"{path}: could not safely rewrite the manifest")
    return updated


def lockfile(path, text, names, old, new):
    # Only update local packages. Re-resolving the graph here could pull in
    # unrelated registry updates and change the code under release.
    expected = tomllib.loads(text)
    header, *blocks = text.split("[[package]]\n")
    for i, (block, package) in enumerate(zip(blocks, expected["package"], strict=True)):
        if "source" not in package and package["name"] in names:
            package["version"] = replace_version(package["version"], old, new, path)
            block = block.replace(f'version = "{old}"', f'version = "{new}"', 1)
        for j, entry in enumerate(package.get("dependencies", [])):
            name, _, requirement = entry.partition(" ")
            if name in names and requirement == old:
                package["dependencies"][j] = f"{name} {new}"
                block = block.replace(f'"{entry}"', f'"{name} {new}"')
        blocks[i] = block
    updated = "[[package]]\n".join([header, *blocks])
    if tomllib.loads(updated) != expected:
        raise ValueError(f"{path}: could not safely rewrite the lockfile")
    return updated


def release_paths(base):
    paths = git("ls-tree", "-r", "-z", "--name-only", base).split("\0")
    return [
        Path(path)
        for path in paths
        if re.fullmatch(r"(?:(?:crates|fixtures)/[^/]+/)?Cargo\.(?:toml|lock)|CHANGELOG\.md", path)
    ]


def manifest_plan(base, old, new):
    files = {path: blob(base, str(path)) for path in release_paths(base)}
    packages = {
        path.parent: tomllib.loads(text)["package"]["name"]
        for path, text in files.items()
        if path.name == "Cargo.toml" and path.parts[0] != "fixtures"
    }
    changes = {}
    for path, text in files.items():
        if path.name == "Cargo.toml":
            updated = manifest(path, text, packages, old, new)
        elif path.name == "Cargo.lock":
            updated = lockfile(path, text, packages.values(), old, new)
        else:
            continue
        if updated != text:
            changes[path] = updated
    return changes


def release_plan(base, target, date):
    files = {path: blob(base, str(path)) for path in release_paths(base)}
    old = tomllib.loads(files[Path("Cargo.toml")])["package"]["version"]
    new = bump(old, target)
    notes = files[Path("CHANGELOG.md")]
    heading = "## [Unreleased]"
    sections = re.split(r"^## \[Unreleased\]$", notes, flags=re.M)
    if len(sections) != 2 or f"## [{new}]" in notes:
        raise ValueError("Expected one Unreleased section and no existing release for this version")
    pending = sections[1].split("\n## ", 1)[0].strip()
    if not pending:
        raise ValueError("No unreleased changes in CHANGELOG.md")
    changes = manifest_plan(base, old, new)
    changes[Path("CHANGELOG.md")] = f"{sections[0]}{heading}\n\n## [{new}] - {date}{sections[1]}"
    return new, changes


def check_changelog(base_notes, notes, version, date):
    sections = re.split(r"^## \[Unreleased\]$", notes, flags=re.M)
    if len(sections) != 2:
        raise ValueError("Expected one Unreleased section in CHANGELOG.md")
    heading = f"## [{version}] - {date.isoformat()}"
    if len(re.findall(rf"^## \[{re.escape(version)}\]", notes, flags=re.M)) != 1:
        raise ValueError(f"Expected one release section for {version}")
    tail = sections[1]
    parts = re.split(rf"^## \[{re.escape(version)}\] - {re.escape(date.isoformat())}$", tail, flags=re.M)
    if len(parts) != 2 or parts[0].strip():
        raise ValueError(f"Expected an empty Unreleased section followed by {heading}")
    if not parts[1].split("\n## ", 1)[0].strip():
        raise ValueError(f"No release notes under {heading}")
    base_sections = re.split(r"^## \[Unreleased\]$", base_notes, flags=re.M)
    if len(base_sections) != 2:
        raise ValueError("Expected one Unreleased section in the base CHANGELOG.md")
    older = re.search(r"^## \[", base_sections[1], flags=re.M)
    if older and not notes.endswith(base_sections[1][older.start():]):
        raise ValueError("Release changed historical changelog sections")


def check_release(ref):
    """Verify a release bump included in an implementation PR or commit."""
    branch_version = None
    if ref.startswith("release/v"):
        branch_version = ref.removeprefix("release/v")
        version_tuple(branch_version)
        try:
            commit = git("rev-parse", "--verify", ref)
        except subprocess.CalledProcessError:
            commit = git("rev-parse", "HEAD")
    else:
        commit = git("rev-parse", "--verify", ref)
    base = git("rev-parse", "--verify", f"{commit}^1")
    old = tomllib.loads(blob(base, "Cargo.toml"))["package"]["version"]
    new = tomllib.loads(blob(commit, "Cargo.toml"))["package"]["version"]
    if new == old:
        if branch_version is not None:
            raise ValueError(f"Release branch {ref} does not change the version from {old}")
        return
    version_tuple(new)
    if version_tuple(new) < version_tuple(old):
        raise ValueError(f"Version {new} is older than {old}")
    if branch_version is not None and new != branch_version:
        raise ValueError(f"Release branch {ref} does not match version {new}")
    notes = blob(commit, "CHANGELOG.md")
    heading = re.search(rf"^## \[{re.escape(new)}\] - (\d{{4}}-\d{{2}}-\d{{2}})$", notes, re.M)
    if not heading:
        raise ValueError(f"No dated changelog entry for {new}")
    date = dt.date.fromisoformat(heading[1])
    expected_files = manifest_plan(base, old, new)
    for path in release_paths(base):
        if path == Path("CHANGELOG.md"):
            check_changelog(blob(base, str(path)), notes, new, date)
            continue
        expected = expected_files.get(path, blob(base, str(path)))
        if blob(commit, str(path)) != expected:
            raise ValueError(f"{path}: release file differs from the release plan")
    print(f"v{new}")


def prepare(target, dry_run):
    try:
        branch = git("symbolic-ref", "--quiet", "--short", "HEAD")
    except subprocess.CalledProcessError:
        raise ValueError("Check out the implementation branch before preparing the release") from None
    if branch == "main":
        raise ValueError("Start the release from the implementation branch, not main")
    if git("status", "--porcelain"):
        raise ValueError("Commit or stash local changes before preparing the release")
    head = git("rev-parse", "HEAD")
    version, changes = release_plan(head, target, dt.datetime.now(dt.UTC).date())
    tag = f"v{version}"
    if git("tag", "--list", tag):
        raise ValueError(f"Tag {tag} already exists")
    print(f"Release {tag} on {branch} ({len(changes)} files)")
    if dry_run:
        print("\n".join(map(str, changes)))
        return

    # Do not leave half of a bump or switch branches in the caller's checkout.
    with tempfile.TemporaryDirectory(prefix="pi-rs-release-") as temp:
        tree = Path(temp) / "release"
        git("worktree", "add", "--detach", str(tree), head)
        try:
            for path, updated in changes.items():
                (tree / path).write_text(updated, encoding="utf-8", newline="\n")
            for path in changes:
                if path.name == "Cargo.lock":
                    subprocess.run(
                        ["cargo", "metadata", "--format-version=1", "--locked",
                         "--manifest-path", str(path.with_name("Cargo.toml"))],
                        cwd=tree, check=True, stdout=subprocess.DEVNULL,
                    )
            git("add", "--", *map(str, changes), cwd=tree)
            git("diff", "--cached", "--check", cwd=tree)
            git("commit", "-m", f"Release {tag}", cwd=tree)
            commit = git("rev-parse", "HEAD", cwd=tree)
            git("push", "--no-follow-tags", "origin", f"{commit}:refs/heads/{branch}")
        finally:
            git("worktree", "remove", "--force", str(tree))
    git("merge", "--ff-only", commit)
    print(f"Added {tag} to {branch}; push updated the PR branch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", nargs="?", help="patch, minor, major or X.Y.Z")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--dry-run", action="store_true", help="Preview HEAD without writes or network")
    modes.add_argument(
        "--check", nargs="?", const="HEAD", metavar="REF",
        help="Verify a release bump in REF (default HEAD); print the tag or nothing",
    )
    args = parser.parse_args()
    os.chdir(Path(__file__).resolve().parent.parent)
    if args.check is not None:
        if args.target:
            parser.error("--check does not take a target version")
        check_release(args.check)
    else:
        if not args.target:
            parser.error("a target version is required")
        prepare(args.target, args.dry_run)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Release failed: {error}")
