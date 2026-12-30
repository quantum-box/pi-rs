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


def release_plan(base, target, date):
    paths = git("ls-tree", "-r", "-z", "--name-only", base).split("\0")
    files = {
        Path(path): blob(base, path)
        for path in paths
        if re.fullmatch(r"(?:(?:crates|fixtures)/[^/]+/)?Cargo\.(?:toml|lock)|CHANGELOG\.md", path)
    }
    packages = {
        path.parent: tomllib.loads(text)["package"]["name"]
        for path, text in files.items()
        if path.name == "Cargo.toml" and path.parts[0] != "fixtures"
    }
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
    changes = {}
    for path, text in files.items():
        if path.name == "Cargo.toml":
            updated = manifest(path, text, packages, old, new)
        elif path.name == "Cargo.lock":
            updated = lockfile(path, text, packages.values(), old, new)
        else:
            updated = f"{sections[0]}{heading}\n\n## [{new}] - {date}{sections[1]}"
        if updated != text:
            changes[path] = updated
    return new, changes


def check_release(branch):
    """Recompute the single release commit from its parent, including every lockfile."""
    if not branch.startswith("release/v"):
        raise ValueError("Expected a release/vX.Y.Z branch")
    version = branch.removeprefix("release/v")
    version_tuple(version)
    notes = blob("HEAD", "CHANGELOG.md")
    heading = re.search(rf"^## \[{re.escape(version)}\] - (\d{{4}}-\d{{2}}-\d{{2}})$", notes, re.M)
    if not heading:
        raise ValueError(f"No dated changelog entry for {version}")
    date = dt.date.fromisoformat(heading[1])
    _, changes = release_plan("HEAD^", version, date)
    changed = set(git("diff", "--name-only", "--no-renames", "HEAD^", "HEAD").splitlines())
    if changed != set(map(str, changes)):
        raise ValueError("Release commit must contain exactly the planned release files")
    for path, expected in changes.items():
        if blob("HEAD", path) != expected:
            raise ValueError(f"{path}: release commit differs from the release plan")
    print(f"Verified v{version} at {git('rev-parse', 'HEAD')}")


def prepare(target, dry_run):
    head = git("rev-parse", "HEAD")
    version, changes = release_plan(head, target, dt.datetime.now(dt.UTC).date())
    tag = f"v{version}"
    branch = f"release/{tag}"
    if git("tag", "--list", tag):
        raise ValueError(f"Tag {tag} already exists")
    print(f"{branch} from {head} ({len(changes)} files)")
    if dry_run:
        print("\n".join(map(str, changes)))
        return

    if git("branch", "--show-current") != "main" or git("status", "--porcelain"):
        raise ValueError("Start the release from a clean main checkout")
    refs = git("ls-remote", "--refs", "origin", "refs/heads/main",
               f"refs/heads/{branch}", f"refs/tags/{tag}")
    if refs != f"{head}\trefs/heads/main":
        raise ValueError(f"Expected current origin/main and no existing {branch} or {tag}")
    subprocess.run(["gh", "auth", "status", "--active"], check=True, stdout=subprocess.DEVNULL)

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
    subprocess.run(
        ["gh", "pr", "create", "--base", "main", "--head", branch,
         "--title", f"Release {tag}", "--body",
         f"Update pi-rs manifests, local dependencies, lockfiles and the changelog for {tag}.\n\n"
         f"The release workflow tags the merged commit as {tag}. "
         "The process follows earendil-works/pi scripts/release.mjs and scripts/sync-versions.js."],
        check=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", help="patch, minor, major or X.Y.Z")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--dry-run", action="store_true", help="Preview HEAD without writes or network")
    modes.add_argument("--check", action="store_true", help="Verify HEAD for a release/vX.Y.Z branch")
    args = parser.parse_args()
    os.chdir(Path(__file__).resolve().parent.parent)
    if args.check:
        check_release(args.target)
    else:
        prepare(args.target, args.dry_run)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Release failed: {error}")
