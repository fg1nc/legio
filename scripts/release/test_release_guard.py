"""Which failed releases can be published again."""
import os
import unittest
from unittest.mock import patch

import release_guard as guard


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        self.tag = "v1.0.1"
        self.sha = "a" * 40
        self.run = dict(path=".github/workflows/release.yml", event="push", status="completed",
                        conclusion="failure", repository=dict(full_name=guard.REPO),
                        head_repository=dict(full_name=guard.REPO), actor=dict(login="author"),
                        head_branch=self.tag, head_sha=self.sha, run_attempt=1)
        job = dict(head_sha=self.sha, run_id=123, run_attempt=1)
        self.verify = dict(job, name="verify", conclusion="success")
        self.publish = dict(job, name="publish", conclusion="failure",
                            steps=[dict(name="Check release authorization",
                                        conclusion="failure")])
        self.responses = {
            "actions/runs/123": self.run,
            "collaborators/admin/permission": dict(permission="admin"),
            "collaborators/author/permission": dict(permission="admin"),
            "commits/refs/tags/" + self.tag: dict(sha=self.sha),
            f"compare/{self.sha}...main": dict(merge_base_commit=dict(sha=self.sha)),
            "actions/runs/123/attempts/1/jobs": dict(jobs=[self.verify, self.publish]),
        }
        mock = patch.object(guard, "api", side_effect=lambda url: self.responses[url.removeprefix(
            "repos/fg1nc/legio/")])
        mock.start()
        self.addCleanup(mock.stop)

    def test_prior_success_is_reusable_only_before_publication(self):
        self.assertEqual((self.tag, self.sha, True), guard.recovery("123", "admin"))
        self.publish["steps"][0]["conclusion"] = "success"
        with self.assertRaises(ValueError):
            guard.recovery("123", "admin")

    def test_a_release_candidate_is_recovered_like_a_final(self):
        self.tag = self.run["head_branch"] = "v1.0.1-RC2"
        self.responses["commits/refs/tags/" + self.tag] = dict(sha=self.sha)
        self.assertEqual((self.tag, self.sha, True), guard.recovery("123", "admin"))

    def test_failed_verification_forces_a_complete_build(self):
        self.verify["conclusion"] = "failure"
        self.publish["conclusion"] = "skipped"
        self.assertEqual((self.tag, self.sha, False), guard.recovery("123", "admin"))

    def test_failed_packages_keep_the_successful_verification(self):
        self.publish.update(conclusion="skipped", steps=[])
        self.assertEqual((self.tag, self.sha, True), guard.recovery("123", "admin"))

    def test_an_unfinished_verification_is_never_recovered(self):
        self.publish.update(conclusion="skipped", steps=[])
        for conclusion in ("cancelled", "skipped", None):
            with self.subTest(conclusion=conclusion), patch.dict(self.verify, conclusion=conclusion), \
                    self.assertRaises(ValueError):
                guard.recovery("123", "admin")

    def test_invalid_source_fails_closed(self):
        for change in (dict(path="other.yml"), dict(event="workflow_dispatch"), dict(status="in_progress"),
                       dict(conclusion="success"), dict(head_branch="v1.0.1-rc1"),
                       dict(head_branch="v1.0.1-RC0"), dict(head_branch="v1.0.1-RC1-x"),
                       dict(head_repository=dict(full_name="other/legio")), dict(head_sha="invalid")):
            with self.subTest(change=change), patch.dict(self.run, change), self.assertRaises(ValueError):
                guard.recovery("123", "admin")
        for key in ("collaborators/admin/permission", "collaborators/author/permission"):
            with patch.dict(self.responses[key], permission="write"), self.assertRaises(ValueError):
                guard.recovery("123", "admin")
        for key, change in (
                ("commits/refs/tags/" + self.tag, dict(sha="b" * 40)),
                (f"compare/{self.sha}...main", dict(merge_base_commit=dict(sha="c" * 40)))):
            with patch.dict(self.responses[key], change), self.assertRaises(ValueError):
                guard.recovery("123", "admin")
        for change in (dict(run_id=1), dict(head_sha="b" * 40), dict(run_attempt=2)):
            with patch.dict(self.verify, change), self.assertRaises(ValueError):
                guard.recovery("123", "admin")

    def test_reject_recovery_from_a_branch(self):
        env = dict(GITHUB_REPOSITORY=guard.REPO, GITHUB_REF="refs/heads/feature",
                   GITHUB_EVENT_NAME="workflow_dispatch")
        with patch.dict(os.environ, env), \
                self.assertRaisesRegex(ValueError, "from main"):
            guard.main()
