"""Exercise the release contract against local Git repositories only."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import release


ROOT = Path(__file__).resolve().parents[1]


class Repository(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.repo = self.base / "repo"
        self.repo.mkdir()
        self.env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                        GIT_TERMINAL_PROMPT="0", CARGO_HOME=str(self.base / "cargo"),
                        CARGO_TARGET_DIR=str(self.base / "target"))
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Release Test")
        self.git("config", "user.email", "test@example.invalid")

    def command(self, *cmd, cwd=None, success=True):
        result = subprocess.run(cmd, cwd=cwd or self.repo, env=self.env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode == 0, success, f"{cmd}: {result.stdout} {result.stderr}")
        return result.stdout.strip() if success else result.stderr

    def git(self, *args):
        return self.command("git", *args)

    def write(self, path, text):
        dest = self.repo / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text, encoding="utf-8")
        return dest

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "Fixture", "--allow-empty")
        return self.git("rev-parse", "HEAD")


class ReleaseTests(Repository):
    def setUp(self):
        super().setUp()
        self.script = self.write("scripts/release.py", (ROOT / "scripts/release.py").read_text())
        self.write("CHANGELOG.md", "# Notes\n\n## [Unreleased]\n\n- New feature.\n\n## [1.2.3]\n")
        self.write("Cargo.toml", '[package]\nname = "example"\nversion = "1.2.3"\n'
                   'edition = "2021"\n[workspace]\nmembers = ["crates/local"]\n'
                   '[dependencies]\nrenamed = { package = "local", path = "crates/local", version = "1.2.3" }\n')
        self.write("src/lib.rs", "")
        self.write("crates/local/Cargo.toml", '[package]\nname = "local"\nversion = "1.2.3"\n')
        self.write("crates/local/src/lib.rs", "")
        self.write("fixtures/only/Cargo.toml", '[package]\nname = "fixture"\nversion = "0.0.0"\n'
                   '[workspace]\n[dependencies]\nlocal = { path = "../../crates/local" }\n')
        self.write("fixtures/only/src/lib.rs", "")
        for path in ["Cargo.toml", "fixtures/only/Cargo.toml"]:
            self.command("cargo", "generate-lockfile", "--offline", "--manifest-path", path)
        self.head = self.commit()
        self.git("init", "--bare", "-q", "../remote.git")
        self.git("remote", "add", "origin", "../remote.git")
        self.git("push", "-q", "origin", "main")
        # No provider or GitHub credentials needed. Capture only the PR request.
        gh = self.base / "gh"
        gh.write_text('#!/bin/sh\ntest "$1" = auth && exit 0\nprintf "%s\\n" "$@" > "$PR_LOG"\n')
        gh.chmod(0o755)
        self.pr = self.base / "pr.log"
        self.env.update(PATH=str(self.base) + os.pathsep + self.env["PATH"],
                        PR_LOG=str(self.pr), CARGO_NET_OFFLINE="true")

    def run_release(self, *args, **kwargs):
        return self.command(sys.executable, self.script, *args, **kwargs)

    def test_preview_and_release_on_implementation_branch(self):
        self.git("switch", "-c", "feature")
        self.assertIn("Release v1.3.0 on feature", self.run_release("minor", "--dry-run"))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.head)
        self.assertFalse(self.pr.exists())
        self.run_release("minor")
        self.assertEqual(self.git("status", "--porcelain"), "")
        self.assertEqual(self.git("log", "-1", "--format=%s"), "Release v1.3.0")
        self.assertEqual(self.git("rev-parse", "HEAD^"), self.head)
        self.assertEqual(self.git("rev-parse", "origin/feature"), self.git("rev-parse", "HEAD"))
        self.assertEqual(self.git("tag"), "")
        self.assertNotIn("release/v1.3.0", self.git("branch", "-a"))
        self.assertIn("No unreleased", self.run_release("minor", success=False))
        self.assertEqual(self.run_release("--check", "HEAD"), "v1.3.0")
        self.assertIn('version = "1.3.0"', (self.repo / "crates/local/Cargo.toml").read_text())
        self.assertIn('version = "1.3.0"', (self.repo / "fixtures/only/Cargo.lock").read_text())
        notes = (self.repo / "CHANGELOG.md").read_text()
        self.assertRegex(notes, r"## \[Unreleased\]\n\n## \[1\.3\.0\] - \d{4}-\d{2}-\d{2}\n\n- New feature")
        release = self.git("rev-parse", "HEAD")
        self.write("crates/local/Cargo.toml",
                   (self.repo / "crates/local/Cargo.toml").read_text().replace("1.3.0", "1.3.1"))
        self.git("commit", "-qam", "Bad release", "--amend")
        self.assertIn("differs", self.run_release("--check", "HEAD", success=False))
        self.git("reset", "--hard", release)
        self.git("switch", "main")
        self.git("merge", "--ff-only", "feature")
        self.assertEqual(self.run_release("--check", "HEAD"), "v1.3.0")
        self.write("src/lib.rs", "// Extra change\n")
        self.git("commit", "-qam", "Extra change")
        self.assertEqual(self.run_release("--check", "HEAD"), "")

    def test_check_accepts_release_in_change_pr_with_new_changelog_entry(self):
        self.git("switch", "-c", "feature")
        self.write("src/lib.rs", "// Implementation change\n")
        self.write("CHANGELOG.md", (self.repo / "CHANGELOG.md").read_text().replace(
            "- New feature.\n", "- New feature.\n- Another change.\n"))
        self.commit()
        self.run_release("patch")
        notes = (self.repo / "CHANGELOG.md").read_text()
        self.assertIn("- Another change.", notes)
        self.git("switch", "main")
        self.git("merge", "--squash", "feature")
        self.git("commit", "-qm", "Combined implementation and release")
        self.assertEqual(self.run_release("--check", "HEAD"), "v1.2.4")

    def test_check_accepts_a_shallow_pull_request_merge(self):
        self.git("switch", "-c", "feature")
        self.run_release("patch")
        self.git("switch", "main")
        self.git("merge", "--no-ff", "-m", "Test merge", "feature")
        checkout = self.base / "checkout"
        self.git("clone", "-q", "--depth=2", self.repo.as_uri(), str(checkout))
        self.assertEqual(
            self.command(sys.executable, checkout / "scripts/release.py", "--check", "HEAD",
                         cwd=checkout),
            "v1.2.4",
        )

    def test_empty_release_notes_are_rejected(self):
        self.git("switch", "-c", "feature")
        self.write("CHANGELOG.md", "## [Unreleased]\n## [1.2.3]\n\n- Previous change.\n")
        self.commit()
        self.assertIn("No unreleased", self.run_release("patch", "--dry-run", success=False))

    def test_rejects_dirty_checkout_existing_tag_and_main_branch(self):
        self.git("switch", "-c", "feature")
        extra = self.write("untracked.txt", "keep")
        self.assertIn("Commit or stash", self.run_release("patch", success=False))
        self.assertEqual(extra.read_text(), "keep")
        self.commit()
        self.git("tag", "v1.2.4")
        self.assertIn("already exists", self.run_release("patch", success=False))
        self.git("switch", "main")
        self.assertIn("not main", self.run_release("patch", success=False))
        self.assertFalse(self.pr.exists())

    def test_bad_lockfile_fails_before_publication(self):
        self.git("switch", "-c", "feature")
        self.write("Cargo.lock", 'version = 4\n[[package]]\nname = "example"\nversion = "0.9.0"\n')
        self.commit()
        before = self.git("rev-parse", "HEAD")
        self.assertIn("expected 1.2.3", self.run_release("patch", success=False))
        self.assertEqual(self.git("rev-parse", "HEAD"), before)
        self.assertEqual(self.git("status", "--porcelain"), "")
        self.assertEqual(self.git("ls-remote", "--heads", "origin", "feature"), "")
        self.assertFalse(self.pr.exists())

class VersionTests(unittest.TestCase):
    def test_targets(self):
        for target, expected in (("major", "2.0.0"), ("minor", "1.3.0"), ("patch", "1.2.4"),
                                 ("1.10.0", "1.10.0")):
            self.assertEqual(release.bump("1.2.3", target), expected)
        for invalid in ("1.2.3", "0.9.9", "v2.0.0", "2.01.0", "1.2.4-beta", "x", "2.0", "2.0.0+local"):
            with self.assertRaises(ValueError, msg=invalid):
                release.bump("1.2.3", invalid)

    def test_lockfile_preserves_registry_packages(self):
        registry = '[[package]]\nname = "local"\nversion = "1.2.3"\nsource = "registry+https://example.org"\n'
        other = '[[package]]\nname = "other"\nversion = "1.2.3"\n'
        local = '[[package]]\nname = "local"\nversion = "1.2.3"\n'
        self.assertEqual(release.lockfile("Cargo.lock", registry + other + local,
                                         {"local"}, "1.2.3", "1.2.4"),
                         registry + other + local.replace("1.2.3", "1.2.4"))


class BuildVersionTests(Repository):
    """Use real Cargo fingerprints and Git refs with a dependency-free CLI."""

    def setUp(self):
        super().setUp()
        self.write("Cargo.toml", '[workspace]\nmembers = ["crates/coding-agent"]\nresolver = "3"\n')
        self.write("crates/coding-agent/Cargo.toml",
                   '[package]\nname = "build-version-fixture"\nversion = "1.2.3"\nedition = "2024"\n')
        self.write("crates/coding-agent/build.rs", "mod build_version;\nfn main() { build_version::emit(); }\n")
        source = ROOT / "crates/coding-agent/build_version.rs"
        shutil.copyfile(source, self.repo / "crates/coding-agent/build_version.rs")
        self.write("crates/coding-agent/src/main.rs",
                   'fn main() { println!("{}", env!("PI_RS_CLI_VERSION")); }\n')
        self.command("cargo", "generate-lockfile", "--offline")
        self.head = self.commit()

    def version(self, root=None):
        return self.command("cargo", "run", "-q", "--offline", cwd=root)

    def test_rebuilds_on_commit_tag_and_packed_tag_removal(self):
        self.assertEqual(self.version(), f"1.2.3+dev.{self.head[:12]}")
        head = self.commit()
        self.git("tag", "v1.2.2")
        self.assertEqual(self.version(), f"1.2.3+dev.{head[:12]}")
        self.git("tag", "-a", "v1.2.3", "-m", "Release")
        self.assertEqual(self.version(), "1.2.3")
        self.git("pack-refs", "--all")
        self.assertEqual(self.version(), "1.2.3")
        self.git("tag", "-d", "v1.2.3")
        self.assertEqual(self.version(), f"1.2.3+dev.{head[:12]}")

    def test_worktree_and_archive_do_not_pick_up_enclosing_repository(self):
        self.git("tag", "v1.2.3")
        self.commit()
        worktree = self.base / "linked"
        self.git("worktree", "add", "--detach", str(worktree), self.head)
        self.assertEqual(self.version(worktree), "1.2.3")
        self.command("git", "switch", "--detach", "main", cwd=worktree)
        head = self.git("rev-parse", "HEAD")
        self.assertEqual(self.version(worktree), f"1.2.3+dev.{head[:12]}")
        archive = self.repo / "archive"
        shutil.copytree(self.repo / "crates", archive / "crates")
        shutil.copyfile(self.repo / "Cargo.toml", archive / "Cargo.toml")
        self.assertEqual(self.version(archive), "1.2.3")

    def test_cargo_git_install_distinguishes_tag_from_development_head(self):
        self.git("tag", "v1.2.3")
        head = self.commit()
        # Cargo needs its Git transport even for a local file URL.
        self.env["CARGO_NET_OFFLINE"] = "false"
        self.env["GIT_ALLOW_PROTOCOL"] = "file"
        install = self.base / "install"
        for args, version in [(["--tag", "v1.2.3"], "1.2.3"), ([], f"1.2.3+dev.{head[:12]}")]:
            self.command("cargo", "install", "--git", self.repo.as_uri(), "--root", install,
                         "--force", "--debug", *args)
            self.assertEqual(self.command(install / "bin/build-version-fixture"), version)
