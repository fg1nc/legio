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
        for path in ("charts/legio", "clients", "docs", "scripts/release"):
            (self.root / path).mkdir(parents=True)
        self.changelog("# Journal\n\n## 1.11.0\n\nNotes.\n\n## 1.10.3\n\nAnciennes.\n")
        self.published("1.11.0")
        for name in ("release", "scripts/release/tag.py", "scripts/release/notes.py", "scripts/release/versions.py"):
            (self.root / name).write_bytes((ROOT / name).read_bytes())
        self.git("add", ".")
        self.git("commit", "-m", "Initial")
        for tag in ("v1.9.9", "v1.10.3", "v2.0.0-rc1", "other"):
            self.git("tag", tag)
        self.git("push", "origin", "main", "--tags")
        self.git("tag", "v9.0.0")  # Local tags are not releases.
        # GitHub refuses any direct push to main.
        self.hook('test "$1" != refs/heads/main')

    def changelog(self, text, *languages):
        for language in languages or (".md", ".fr.md"):
            (self.root / f"docs/CHANGELOG{language}").write_text(text)

    def published(self, version, chart=None):
        (self.root / "charts/legio/Chart.yaml").write_text(
            f"apiVersion: v2\nname: legio\nversion: {chart or version}\nappVersion: \"{version}\"\n")
        (self.root / "clients/openapi.yaml").write_text(
            f"openapi: 3.1.0\ninfo:\n  title: Legio HTTP\n  version: {version}\n  description: |\n"
            "    version: 0.0.0\npaths: {}\n")

    def prepare(self, version, *notes):
        """Merge the preparation of version to main, as its pull request would."""
        self.hook("true")
        (self.root / "gradle.properties").write_bytes(f"version={version}\r\nother=42\r\n".encode())
        self.changelog("# Journal\n\n" + "".join(notes) + "## 1.10.3\n\nAnciennes.\n")
        self.published(version)
        self.git("commit", "-am", "Prepare " + version)
        self.git("push", "origin", "main")
        self.hook('test "$1" != refs/heads/main')
        return self.git("rev-parse", "HEAD")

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

    def test_first_public_version_and_its_patch(self):
        self.git("push", "origin", ":refs/tags/v1.9.9", ":refs/tags/v1.10.3")
        base = self.prepare("0.9.0", "## 0.9.0\n\nPremière bêta.\n")
        self.refused("No previous release tag", "patch")
        preview = self.release("minor", "--dry-run")
        self.assertEqual(0, preview.returncode, preview.stderr)
        self.assertIn("v0.9.0 -> 0.9.1-SNAPSHOT", preview.stdout)
        self.assertNotIn("v0.9.0", self.git("ls-remote", "--tags", "origin"))
        run = self.release("minor")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertEqual(base, self.git("rev-parse", "v0.9.0^{}"))
        self.assertIn("release/prepare-0.9.1-SNAPSHOT", (self.gh / "pr").read_text())
        self.prepare("0.9.1", "## 0.9.1\n\nCorrectif.\n")
        patch = self.release("patch", "--dry-run")
        self.assertEqual(0, patch.returncode, patch.stderr)
        self.assertIn("v0.9.0 -> v0.9.1 -> 0.9.2-SNAPSHOT", patch.stdout)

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
            self.changelog(notes)
            self.git("commit", "-am", "Notes")
            self.git("push", "origin", "main")
            with self.subTest(notes=notes):
                self.refused("no notes under '## 1.11.0'", "minor")
        for missing in (".md", ".fr.md"):
            self.changelog("## 1.11.0\n\nNotes.\n")
            self.changelog("## 1.10.3\n\nAnciennes.\n", missing)
            self.git("commit", "-am", "Notes")
            self.git("push", "origin", "main")
            with self.subTest(missing=missing):
                self.refused(f"docs/CHANGELOG{missing} has no notes under '## 1.11.0'", "minor")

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

    def test_main_must_hold_the_version_in_the_chart_and_the_api(self):
        self.hook("true")
        for path, text in (("charts/legio/Chart.yaml", "appVersion: \"1.10.3\"\n"),
                           ("clients/openapi.yaml", "info:\n  title: Legio HTTP\n  version: 1.11.0-RC1\n")):
            self.published("1.11.0")
            (self.root / path).write_text(text)
            self.git("commit", "-am", "Forgotten")
            self.git("push", "origin", "main")
            with self.subTest(path=path):
                self.refused(f"{path} is at ", "minor", "--dry-run")
        (self.root / "clients/openapi.yaml").unlink()
        self.git("commit", "-am", "Missing")
        self.git("push", "origin", "main")
        self.assertNotEqual(0, self.release("minor", "--dry-run").returncode)

    def test_a_candidate_preview_changes_nothing(self):
        self.prepare("1.11.0-RC2", "## 1.11.0-RC2\n\nNotes.\n\n")
        self.git("push", "origin", "HEAD:refs/tags/v1.11.0-RC1")
        before = self.git("ls-remote", "origin")
        run = self.release("minor", "--rc", "--dry-run")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn("v1.10.3 -> v1.11.0-RC2 -> 1.11.0-SNAPSHOT", run.stdout)
        self.assertEqual(before, self.git("ls-remote", "origin"))
        self.assertNotIn("v1.11.0-RC2", self.git("tag"))
        self.assertFalse((self.gh / "pr").exists())

    def test_a_candidate_is_tagged_and_main_goes_back_to_the_snapshot_of_its_final(self):
        base = self.prepare("1.11.0-RC1", "## 1.11.0-RC1\n\nNotes.\n\n")
        run = self.release("minor", "--rc")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn("v1.10.3 -> v1.11.0-RC1 -> 1.11.0-SNAPSHOT", run.stdout)
        self.assertEqual("tag", self.git("cat-file", "-t", "v1.11.0-RC1"))
        self.assertEqual("Legio 1.11.0-RC1", self.git("tag", "-l", "--format=%(contents:subject)", "v1.11.0-RC1"))
        refs = {ref: sha for sha, ref in map(str.split, self.git("ls-remote", "origin").splitlines())}
        self.assertEqual(base, refs["refs/tags/v1.11.0-RC1^{}"])
        self.assertNotIn("refs/tags/v1.11.0", refs)
        head = refs["refs/heads/release/prepare-1.11.0-SNAPSHOT"]
        self.assertEqual("gradle.properties", self.git("diff", "--name-only", base, head))
        properties = subprocess.check_output(["git", "show", head + ":gradle.properties"], cwd=self.root)
        self.assertEqual(b"version=1.11.0-SNAPSHOT\r\nother=42\r\n", properties)
        self.assertIn("--head\nrelease/prepare-1.11.0-SNAPSHOT\n", (self.gh / "pr").read_text())

    def test_the_final_follows_its_candidates(self):
        self.git("push", "origin", "HEAD:refs/tags/v1.11.0-RC1")
        run = self.release("minor", "--dry-run")
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn("v1.10.3 -> v1.11.0 -> 1.12.0-SNAPSHOT", run.stdout)

    def test_a_candidate_needs_its_own_preparation(self):
        self.git("push", "origin", "HEAD:refs/tags/v1.11.0-RC1")
        self.refused("origin/main is at 1.11.0: merge the pull request that sets version=1.11.0-RC2 first",
                     "minor", "--rc", "--dry-run")
        self.prepare("1.11.0-RC2", "## 1.11.0\n\nNotes.\n\n")
        self.refused("no notes under '## 1.11.0-RC2'", "minor", "--rc")
        self.refused("--next does not apply to a release candidate", "minor", "--rc", "--next", "patch")


class BaselineTest(unittest.TestCase):
    def test_without_any_tag_there_is_no_previous_release(self):
        with patch.object(tag, "git", return_value="abc refs/heads/main"):
            self.assertEqual(("abc", None, {}), tag.remote_state())
        with patch.object(tag, "git", return_value="abc refs/heads/main\ndef refs/tags/v1.7.0"):
            self.assertEqual(("abc", (1, 7, 0), {}), tag.remote_state())

    def test_release_candidates_are_counted_per_version_and_never_released(self):
        refs = ["abc refs/heads/main", "1 refs/tags/v1.6.2", "2 refs/tags/v1.7.0-RC1", "3 refs/tags/v1.7.0-RC2",
                "4 refs/tags/v1.8.0-RC1", "5 refs/tags/v1.7.0-rc3", "6 refs/tags/v1.7.0-RC0"]
        with patch.object(tag, "git", return_value="\n".join(refs)):
            self.assertEqual(("abc", (1, 6, 2), {(1, 7, 0): {1, 2}, (1, 8, 0): {1}}), tag.remote_state())

