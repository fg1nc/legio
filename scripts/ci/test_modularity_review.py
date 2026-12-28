"""PR review format and scope, including a real merge commit as checked out in CI."""

import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import modularity_review as review


ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = (ROOT / ".github/pull_request_template.md").read_text(encoding="utf-8")
ANSWERS = """### Modularité

1. **Indispensable ?** Oui, pour préserver les copies.
2. **Délégable ?** Non, le membre connaît le propriétaire.
3. **Critères du §4.** Aucun pour cette garantie.
4. **Cœur autonome.** Vérifié avec moduleSmoke.
5. **ArchUnit ?** Les tests ArchitectureTest passent sans assouplissement.
"""


class DescriptionTest(unittest.TestCase):
    def test_template_requires_five_actual_answers(self):
        self.assertEqual(review.missing_answers(TEMPLATE), [1, 2, 3, 4, 5])
        self.assertEqual(review.missing_answers(TEMPLATE.replace("| |", "| Réponse justifiée |")), [])

    def test_comments_placeholders_and_unrelated_sections_do_not_fill_rows(self):
        text = ANSWERS.replace("Oui, pour préserver les copies.", "<!-- à expliquer -->")
        text = text.replace("Les tests ArchitectureTest passent sans assouplissement.", "TODO")
        self.assertEqual(review.missing_answers(text + "\n## Tests\n1. Exemple\n5. Exemple"), [1, 5])

    def test_code_samples_are_not_answers(self):
        for fence in ("```", "~~~"):
            text = f"### Modularité\n{fence}markdown\n{ANSWERS}\n{fence}"
            self.assertEqual(review.missing_answers(text), [1, 2, 3, 4, 5])

    def test_review_can_use_numbered_answers(self):
        self.assertEqual(review.missing_answers(ANSWERS), [])
        self.assertEqual(review.missing_answers(ANSWERS.replace("Modularité", "Objet")), [1, 2, 3, 4, 5])

    def test_each_column_must_be_filled(self):
        body = """### Modularité
| Question | SPI | Module |
|---|---|---|
| 1. Garantie | Oui | Non |
| 2. Délégation | Non | |
| 3. Critères | Aucun | 2 et 3 |
| 4. Isolement | moduleSmoke |
| 5. ArchUnit | tests OK | tests OK |
"""
        self.assertEqual(review.missing_answers(body), [2, 4])


class MergeQueueTest(unittest.TestCase):
    @patch.dict("os.environ", GITHUB_API_URL="https://api.github.com", GITHUB_REPOSITORY="fg1nc/legio",
                GH_TOKEN="test-token")
    @patch("urllib.request.urlopen")
    def test_reads_only_the_tip_pr_and_still_requires_answers(self, fetch):
        ref = "refs/heads/gh-readonly-queue/main/pr-831-" + "a" * 40
        event = {"merge_group": {"head_ref": ref}}
        for body, missing in [(ANSWERS, []), (None, [1, 2, 3, 4, 5])]:
            fetch.return_value = io.BytesIO(json.dumps({"body": body}).encode())
            self.assertEqual(review.missing_answers(review.review_body(event)), missing)
            request = fetch.call_args.args[0]
            self.assertEqual(request.full_url, "https://api.github.com/repos/fg1nc/legio/pulls/831")
            self.assertEqual(request.get_header("Authorization"), "Bearer test-token")

    def test_unknown_queue_ref_fails_closed(self):
        with self.assertRaisesRegex(SystemExit, "Référence"):
            review.review_body({"merge_group": {"head_ref": "refs/heads/main"}})


class ScopeTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.repo = Path(temp.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "test")
        self.git("config", "user.email", "test@example.org")
        self.git("config", "commit.gpgsign", "false")
        self.commit("legio-core/README.md", "legio-api/build.gradle.kts", "legio-files/build.gradle.kts")
        self.git("switch", "-qc", "feature")

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.repo, capture_output=True, check=True)

    def commit(self, *paths):
        for path in paths:
            target = self.repo / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("test\n", encoding="utf-8")
        self.git("add", "-A")
        self.git("commit", "-qm", "change")

    def check_review(self, body):
        event = self.repo / "event.json"
        event.write_text(json.dumps({"pull_request": {"body": body}}), encoding="utf-8")
        return subprocess.run([sys.executable, "-B", review.__file__, "--base", "HEAD^1", "--event", event],
                              cwd=self.repo, capture_output=True, text=True)

    def test_merge_with_core_documentation_moved_out_of_core(self):
        self.git("mv", "legio-core/README.md", "README.md")
        self.commit()
        self.git("switch", "-q", "main")
        self.git("merge", "--no-ff", "-m", "merge", "feature")
        missing = self.check_review(None)
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("1, 2, 3, 4, 5", missing.stderr)
        self.assertEqual(self.check_review(ANSWERS).returncode, 0)

    def test_api_build_change_is_in_scope(self):
        self.git("rm", "legio-api/build.gradle.kts")
        self.commit()
        self.assertNotEqual(self.check_review(TEMPLATE).returncode, 0)

    def test_new_module_but_not_existing_extension_or_consumer(self):
        (self.repo / "legio-files/build.gradle.kts").write_text("changed")
        self.commit("scripts/consumer/build.gradle", "docs/new module.md")
        self.assertEqual(self.check_review(None).returncode, 0)
        self.commit("legio-new/build.gradle.kts")
        self.assertNotEqual(self.check_review(None).returncode, 0)
