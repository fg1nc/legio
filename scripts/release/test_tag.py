"""Exercise the actual release command with a local bare remote and a stand-in for gh."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import tag

ROOT = Path(__file__).resolve().parents[2]
NEXT = "release/prepare-1.12.0-SNAPSHOT"

GH = """#!/bin/sh
set -eu
case "$1" in
  api) echo "$2" > "$GH_STATE/endpoint"; cat "$GH_STATE/checks.json" ;;
  pr) [ ! -e "$GH_STATE/broken" ] || exit 1
      printf '%s\\n' "$@" > "$GH_STATE/pr"; echo https://example.invalid/pull/1 ;;
  *) exit 2 ;;
esac
"""


class TagTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        top = Path(directory.name)
        self.remote = top / "origin.git"
        self.gh = top / "gh"
        self.root = top / "working"
        for path in (self.gh, self.root):
            path.mkdir()
        (self.gh / "gh").write_text(GH)
        (self.gh / "gh").chmod(0o755)
        self.env = {**os.environ, "PATH": f"{self.gh}{os.pathsep}{os.environ['PATH']}", "GH_STATE": str(self.gh)}
        self.checks()
        self.git("init", "--bare", str(self.remote))
        self.git("init", "-b", "main")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "Test")
        self.git("config", "core.autocrlf", "false")
        self.git("remote", "add", "origin", str(self.remote))
        (self.root / "gradle.properties").write_bytes(b"version=1.11.0\r\nother=42\r\n")
        (self.root / "CHANGELOG.md").write_text("# Journal\n\n## 1.11.0\n\nNotes.\n\n## 1.10.3\n\nAnciennes.\n")
        (self.root / "scripts/release").mkdir(parents=True)
        for name in ("release", "scripts/release/tag.py", "scripts/release/versions.py"):
            (self.root / name).write_bytes((ROOT / name).read_bytes())
        self.git("add", ".")
        self.git("commit", "-m", "Initial")
        for tag in ("v1.9.9", "v1.10.3", "v2.0.0-rc1", "other"):
            self.git("tag", tag)
        self.git("push", "origin", "main", "--tags")
        self.git("tag", "v9.0.0")  # Local tags are not releases.
        # GitHub refuses any direct push to main.
        self.hook('test "$1" != refs/heads/main')

    def hook(self, condition):
        hook = self.remote / "hooks/update"
        hook.write_text(f"#!/bin/sh\n{condition}\n")
        hook.chmod(0o755)

    def checks(self, **conclusions):
        runs = [
            {"name": name, "conclusion": conclusion}
            for name in ("build", "modularity-review")
            for conclusion in conclusions.get(name.partition("-")[0], ["success"])
        ]
        (self.gh / "checks.json").write_text(json.dumps({"check_runs": runs}))

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True, stderr=subprocess.PIPE).strip()

    def release(self, *args):
        return subprocess.run(["sh", "./release", *args], cwd=self.root, text=True, capture_output=True, env=self.env)

    def refused(self, message, *args):
        before = self.git("ls-remote", "origin")
        tags = self.git("tag")
        run = self.release(*args)
        self.assertNotEqual(0, run.returncode)
        self.assertIn(message, run.stderr)
        self.assertEqual(before, self.git("ls-remote", "origin"))
        self.assertEqual(tags, self.git("tag"))
        self.assertFalse((self.gh / "pr").exists())

    def test_preview_changes_nothing(self):
        before = self.git("ls-remote", "origin")
        run = self.release("minor", "--dry-run")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn("v1.10.3 -> v1.11.0 -> 1.12.0-SNAPSHOT", run.stdout)
        self.assertEqual(before, self.git("ls-remote", "origin"))
        self.assertNotIn("v1.11.0", self.git("tag"))
        self.assertFalse((self.gh / "pr").exists())

    def test_tags_main_and_proposes_the_next_snapshot(self):
        base = self.git("rev-parse", "HEAD")
        run = self.release("minor")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn(f"commits/{base}/check-runs", (self.gh / "endpoint").read_text())
        self.assertEqual("tag", self.git("cat-file", "-t", "v1.11.0"))
        self.assertEqual(base, self.git("rev-parse", "v1.11.0^{}"))
        refs = {ref: sha for sha, ref in map(str.split, self.git("ls-remote", "origin").splitlines())}
        self.assertEqual(base, refs["refs/tags/v1.11.0^{}"])
        self.assertNotIn("refs/tags/v9.0.0", refs)
        self.assertEqual(base, refs["refs/heads/main"])
        head = refs["refs/heads/" + NEXT]
        self.assertEqual(base, self.git("rev-parse", head + "^"))
        self.assertEqual("gradle.properties", self.git("diff", "--name-only", base, head))
        properties = subprocess.check_output(["git", "show", head + ":gradle.properties"], cwd=self.root)
        self.assertEqual(b"version=1.12.0-SNAPSHOT\r\nother=42\r\n", properties)
        request = (self.gh / "pr").read_text()
        self.assertIn(f"--base\nmain\n--head\n{NEXT}\n", request)
        self.assertIn("https://example.invalid/pull/1", run.stdout)

    def test_next_only_changes_the_snapshot(self):
        run = self.release("minor", "--next", "patch")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn("v1.11.0", self.git("ls-remote", "--tags", "origin"))
        self.assertIn("release/prepare-1.11.1-SNAPSHOT", self.git("ls-remote", "--heads", "origin"))

    def test_ignores_the_branch_and_the_files_of_the_user(self):
        base = self.git("rev-parse", "HEAD")
        self.git("checkout", "-b", "feature")
        (self.root / "gradle.properties").write_text("version=7.0.0\n")
        self.git("commit", "-am", "Unpushed")
        (self.root / "change").write_text("edit")
        head, status = self.git("rev-parse", "HEAD"), self.git("status", "--porcelain")
        run = self.release("minor")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertEqual(base, self.git("rev-parse", "v1.11.0^{}"))
        self.assertEqual((head, status), (self.git("rev-parse", "HEAD"), self.git("status", "--porcelain")))
        self.assertEqual("feature", self.git("branch", "--show-current"))

    def test_main_must_hold_the_requested_version(self):
        self.refused("origin/main is at 1.11.0: merge the pull request that sets version=1.10.4 first", "patch")
        self.refused("version=2.0.0 first", "major", "--dry-run")

    def test_main_must_hold_the_notes(self):
        self.hook("true")
        for notes in ("## 1.10.3\n\nAnciennes.\n", "## 1.11.0\n\n## 1.10.3\n\nAnciennes.\n", "## 1.11.0-rc1\n\nNotes.\n"):
            (self.root / "CHANGELOG.md").write_text(notes)
            self.git("commit", "-am", "Notes")
            self.git("push", "origin", "main")
            with self.subTest(notes=notes):
                self.refused("no notes under '## 1.11.0'", "minor")

    def test_the_required_checks_must_be_green(self):
        for conclusions in ([], [None], ["cancelled"], ["success", "failure"], ["timed_out"]):
            with self.subTest(conclusions=conclusions):
                self.checks(modularity=conclusions)
                self.refused("'modularity-review' is not green", "minor")

    def test_a_pending_or_replaced_run_of_main_does_not_hide_the_merge_queue(self):
        self.checks(build=["cancelled", None, "success"])
        run = self.release("minor", "--dry-run")
        self.assertEqual(0, run.returncode, run.stderr)

    def test_a_refused_push_leaves_nothing(self):
        for ref in ("refs/tags/v1.11.0", "refs/heads/" + NEXT):
            with self.subTest(ref=ref):
                self.hook(f'test "$1" != {ref}')
                self.refused("rejected", "minor")

    def test_an_existing_tag_or_branch_is_never_replaced(self):
        self.git("push", "origin", "HEAD:refs/heads/" + NEXT)
        self.refused("rejected", "minor")
        self.git("push", "origin", ":refs/heads/" + NEXT)
        self.git("tag", "v1.11.0")
        self.refused("Local tag v1.11.0 already exists", "minor")

    def test_a_missing_pull_request_does_not_ask_for_a_second_release(self):
        (self.gh / "broken").touch()
        run = self.release("minor")
        self.assertNotEqual(0, run.returncode)
        self.assertIn("v1.11.0 is published, do not run this command again", run.stderr)
        self.assertIn(NEXT, run.stderr)
        self.assertIn("refs/tags/v1.11.0", self.git("ls-remote", "--tags", "origin"))


class BaselineTest(unittest.TestCase):
    def test_without_any_tag_the_versions_follow_the_last_one_published_elsewhere(self):
        with patch.object(tag, "git", return_value="abc refs/heads/main"):
            self.assertEqual(("abc", tag.BASELINE), tag.remote_state())
        with patch.object(tag, "git", return_value="abc refs/heads/main\ndef refs/tags/v1.7.0"):
            self.assertEqual(("abc", (1, 7, 0)), tag.remote_state())

