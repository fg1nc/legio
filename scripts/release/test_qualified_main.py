"""Real Git histories and simulated GitHub responses. Never contact an external service."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import qualified_main as gate


REPO = "example/legio"
WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"


class ApiTest(unittest.TestCase):
    def test_retry_once_before_falling_back(self):
        timeout = subprocess.TimeoutExpired("gh", 15)
        with patch("subprocess.check_output", side_effect=[timeout, b'{"jobs": []}']) as call:
            self.assertEqual({"jobs": []}, gate.api("endpoint"))
            self.assertEqual(2, call.call_count)
        with patch("subprocess.check_output", side_effect=timeout) as call:
            with self.assertRaises(subprocess.TimeoutExpired):
                gate.api("endpoint")
            self.assertEqual(2, call.call_count)


class WorkflowTest(unittest.TestCase):
    def test_night_and_release_run_the_complete_upgrade_suite(self):
        nightly = (WORKFLOWS / "nightly.yml").read_text()
        release = (WORKFLOWS / "release.yml").read_text()
        step = f"- name: {gate.EVIDENCE['upgrade']}"
        command = "run: python3 -B scripts/qualification/upgrade/upgrade.py"
        upgrade = nightly.split("  upgrade:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("if: (inputs.mode || 'full') == 'full'", upgrade)
        self.assertIn(f"{step}\n        {command}\n", upgrade)
        self.assertIn("upgrade", nightly.split("  report-checks:\n    needs: ", 1)[1].splitlines()[0])
        verify = release.split("  verify:\n", 1)[1].split("  publish:\n", 1)[0]
        fallback = verify.split(step, 1)[1].split("- name:", 1)[0]
        self.assertIn("steps.qualification.outputs.run == ''", fallback)
        self.assertIn(command, [line.strip() for line in fallback.splitlines()])


class QualificationTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(temp.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Release CI")
        self.git("config", "user.email", "ci@example.invalid")
        self.git("config", "core.autocrlf", "false")
        self.base = self.commit("1.2.0-SNAPSHOT")
        self.run_info = dict(
            id=123, run_attempt=2, path=".github/workflows/nightly.yml", head_sha=self.base,
            repository={"full_name": REPO}, head_repository={"full_name": REPO},
            head_branch="main", event="workflow_dispatch", status="completed", conclusion="success",
        )
        self.jobs = [
            dict(name=job, run_id=123, run_attempt=2, head_sha=self.base, conclusion="success",
                 steps=[dict(name=step, conclusion="success")])
            for job, step in gate.EVIDENCE.items()
        ]
        mock = patch.object(gate, "api", side_effect=self.api)
        self.api_call = mock.start()
        self.addCleanup(mock.stop)

    def git(self, *args):
        return gate.git(*args).decode().strip()

    def commit(self, version, other="other=42"):
        Path("gradle.properties").write_text(f"version={version}\n{other}\n")
        self.git("add", ".")
        self.git("commit", "-qm", "change")
        return self.git("rev-parse", "HEAD")

    def api(self, endpoint):
        if endpoint == f"repos/{REPO}/actions/runs/123/jobs?filter=latest&per_page=100":
            return {"jobs": self.jobs}
        self.assertTrue(endpoint.startswith(
            f"repos/{REPO}/actions/workflows/nightly.yml/runs?branch=main&head_sha="))
        return {"workflow_runs": [self.run_info] if self.base in endpoint else []}

    def check(self):
        return gate.qualification(REPO, self.git("rev-parse", "HEAD"))

    def test_tag_on_main_and_both_commits_from_release(self):
        self.assertEqual((123, self.base), self.check())
        self.commit("1.2.0")
        self.assertEqual((123, self.base), self.check())
        self.commit("1.3.0-SNAPSHOT")
        self.assertEqual((123, self.base), self.check())

    def test_the_scheduled_campaign_counts_like_a_night_started_by_hand(self):
        with patch.dict(self.run_info, event="schedule"):
            self.assertEqual((123, self.base), self.check())
            with patch.dict(self.run_info, conclusion="failure"):
                self.assertIsNone(self.check())

    def test_any_other_change_since_the_night_needs_full_checks(self):
        for name in ("README.md", "legio-examples/README.md", ".github/workflows/nightly.yml",
                     "scripts/release/qualified_main.py", "src/test/Sim.java"):
            with self.subTest(path=name):
                path = Path(name)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("changed")
                self.commit("1.2.0")
                self.assertIsNone(self.check())
                self.git("reset", "--hard", self.base)  # temporary test repository

    def test_simulations_on_demand_do_not_hide_the_night(self):
        demand = dict(self.run_info, id=456)
        def api(endpoint):
            if "/runs/456/" in endpoint:
                return {"jobs": [dict(name="full build", conclusion="skipped"),
                                 dict(name="simulations", conclusion="success")]}
            if "/runs?" in endpoint:
                return {"workflow_runs": [demand, self.run_info]}
            return self.api(endpoint)

        self.api_call.side_effect = api
        self.assertEqual((123, self.base), self.check())

    def test_a_symlink_is_a_change(self):
        self.git("update-index", "--add", "--cacheinfo", "120000",
                 self.git("rev-parse", "HEAD:gradle.properties"), "README.md")
        self.git("commit", "-qm", "link")
        self.assertIsNone(self.check())

    def test_other_gradle_settings_are_part_of_the_comparison(self):
        self.commit("1.2.0", "other=43")
        self.assertIsNone(self.check())

    def test_no_reuse_across_an_intervening_code_change(self):
        self.commit("1.2.0", "other=0")
        self.commit("1.2.1")
        self.assertIsNone(self.check())

    def test_only_a_complete_night_of_main_in_this_repository_is_evidence(self):
        for key, value in (
            ("head_branch", "feature"), ("event", "push"), ("event", "pull_request"),
            ("path", ".github/workflows/other.yml"), ("head_sha", "a" * 40),
            ("head_repository", {"full_name": "other/repo"}), ("status", "in_progress"),
            ("conclusion", "failure"), ("conclusion", "cancelled"),
        ):
            with self.subTest(key=key, value=value), patch.dict(self.run_info, {key: value}):
                self.assertIsNone(self.check())

    def test_light_night_cannot_qualify_main(self):
        self.jobs = [job for job in self.jobs if job["name"] in
                     {"simulation (fixed-1)", "simulation (new-1)"}]
        self.jobs.append(dict(name="full build", conclusion="skipped"))
        self.assertIsNone(self.check())

    def test_no_reuse_if_any_of_the_sixteen_shards_is_missing(self):
        for series in ("fixed", "new"):
            for part in range(1, 9):
                name = f"simulation ({series}-{part})"
                others = [job for job in self.jobs if job["name"] != name]
                with self.subTest(missing=name), patch.object(self, "jobs", others):
                    with self.assertRaises(ValueError):  # main falls back to full checks
                        self.check()

    def test_green_build_and_simulations_without_an_upgrade_run_full_checks(self):
        self.jobs = [job for job in self.jobs if job["name"] != "upgrade"]
        env = dict(GITHUB_REPOSITORY=REPO, GITHUB_SHA=self.base,
                   GITHUB_OUTPUT="out", GITHUB_STEP_SUMMARY="summary")
        with patch.dict(os.environ, env):
            Path("out").touch()
            gate.main()
            self.assertEqual("", Path("out").read_text())
            self.assertIn("full checks", Path("summary").read_text())

    def test_upgrade_must_succeed_in_the_same_run(self):
        upgrade = next(job for job in self.jobs if job["name"] == "upgrade")
        for conclusion in ("skipped", "failure", "cancelled"):
            with self.subTest(conclusion=conclusion), patch.dict(upgrade["steps"][0], conclusion=conclusion):
                self.assertIsNone(self.check())
        with patch.dict(upgrade, run_id=456):
            self.assertIsNone(self.check())

    def test_every_job_and_step_must_have_run(self):
        for job in self.jobs:
            for field, value in (("run_id", 9), ("head_sha", "other"),
                                 ("conclusion", "skipped"), ("steps", [])):
                with self.subTest(job=job["name"], field=field), patch.dict(job, {field: value}):
                    self.assertIsNone(self.check())
            with patch.dict(job["steps"][0], conclusion="skipped"):
                self.assertIsNone(self.check())

    def test_summary_and_fallback_on_api_outage(self):
        env = dict(GITHUB_REPOSITORY=REPO, GITHUB_SHA=self.base, GITHUB_REF="refs/tags/v1.2.0",
                   GITHUB_OUTPUT="out", GITHUB_STEP_SUMMARY="summary")
        with patch.dict(os.environ, env):
            Path("out").touch()
            self.api_call.side_effect = subprocess.TimeoutExpired("gh", 15)
            gate.main()
            self.assertEqual("", Path("out").read_text())
            self.assertIn("full checks", Path("summary").read_text())
            self.api_call.side_effect = self.api
            gate.main()
            self.assertEqual("run=123\n", Path("out").read_text())
            self.assertIn("/actions/runs/123", Path("summary").read_text())
