import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

from daily import LOTS, docs_only, extra_checks, lot_tasks, not_run, timings

ROOT = Path(__file__).resolve().parents[2]


class DailyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(tmp.name)
        self.git("init", "-q")
        Path("docs").mkdir()
        Path("source.java").write_text("code")
        self.base = self.commit()

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-c", "user.name=CI", "-c", "user.email=ci@example.org", *args], text=True
        ).strip()

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "test", "--allow-empty")
        return self.git("rev-parse", "HEAD")

    def test_only_editorial_markdown(self):
        for name in ("README.md", "README.fr.md", "docs/CONTRIBUTING.md", "docs/CHANGELOG.fr.md"):
            Path(name).write_text("doc")
        Path("docs/a b.md").write_text("guide")
        Path("docs/examples").mkdir()
        Path("docs/examples/demos.md").write_text("catalogue")
        self.commit()
        self.assertTrue(docs_only(self.base))
        self.assertFalse(docs_only(""))

    def test_changes_outside_docs(self):
        for path in ("legio-examples/README.md", "docs/examples/demos.fr.md", "docs/reference/configuration.md",
                     "docs/COMMUNITY.md", ".github/workflows/build.yml",
                     "docs/run.sh", "tests/a\nb.md", "gradle/core-surface.txt"):
            with self.subTest(path=path):
                Path(path).parent.mkdir(exist_ok=True, parents=True)
                Path(path).write_text("changed")
                Path("README.md").write_text(path)
                previous = self.base
                self.base = self.commit()
                self.assertFalse(docs_only(previous))

    def test_move_empty_and_stale_base(self):
        Path("source.java").rename("docs/source.md")
        previous = self.commit()
        self.assertFalse(docs_only(self.base))
        self.commit()
        self.assertFalse(docs_only(previous))
        self.assertFalse(docs_only(self.base))

    def test_first_parent_of_a_merge(self):
        self.git("checkout", "-q", "-b", "topic")
        Path("docs/guide.md").write_text("guide")
        self.commit()
        self.git("checkout", "-q", "-")
        Path("source.java").write_text("main moved on")
        base = self.commit()
        self.git("merge", "-q", "--no-ff", "-m", "merge", "topic")
        self.assertTrue(docs_only(base))

    def test_extra_checks_follow_the_changed_files(self):
        for path, expected in (("source.java", []), ("legio-jcache-other/A.java", []), ("charts/legio/values.yaml", ["chart"]),
                               ("gradle.properties", ["chart"]), ("legio-jcache/src/A.java", ["jcache"])):
            with self.subTest(path=path):
                Path(path).parent.mkdir(exist_ok=True, parents=True)
                Path(path).write_text("changed")
                self.commit()
                self.assertEqual(expected, extra_checks())

    def test_extra_checks_of_a_merge_ignore_what_main_changed(self):
        self.git("checkout", "-q", "-b", "topic")
        Path("legio-jcache").mkdir()
        Path("legio-jcache/A.java").write_text("code")
        self.commit()
        self.git("checkout", "-q", "-")
        Path("charts").mkdir()
        Path("charts/values.yaml").write_text("main moved on")
        self.commit()
        self.git("merge", "-q", "--no-ff", "-m", "merge", "topic")
        self.assertEqual(["jcache"], extra_checks())
        self.git("rm", "-qr", "legio-jcache", "charts")
        self.commit()
        self.assertEqual(["chart", "jcache"], extra_checks())

    def test_a_suite_whose_tests_are_all_skipped_did_not_run(self):
        def reason():
            return not_run(Path.cwd(), "module:test", "a.B$C")

        self.assertIn("no report", reason())
        report = Path("module/build/test-results/test/TEST-a.B$C.xml")
        report.parent.mkdir(parents=True)
        for cases, expected in (
            ('<testcase name="x()"/><testcase name="y()"><skipped/></testcase>', None),
            ('<testcase name="x()"><skipped/></testcase><testcase name="y()"><skipped/></testcase>', "every test"),
            ("", "every test"),
        ):
            with self.subTest(cases=cases):
                report.write_text(f"<testsuite>{cases}</testsuite>")
                if expected:
                    self.assertIn(expected, reason())
                else:
                    self.assertIsNone(reason())

    def test_report(self):
        folder = Path("core/build/test-results/test")
        folder.mkdir(parents=True)
        (folder / "TEST-example.xml").write_text(
            '<testsuite><testcase classname="A" name="sample()" time="2.5"/></testsuite>'
        )
        self.assertEqual([(2.5, "core", "A.sample()")], list(timings(Path.cwd())))


class LotsTest(unittest.TestCase):
    def test_the_workflow_starts_every_lot(self):
        workflow = (ROOT / ".github/workflows/build.yml").read_text()
        self.assertEqual([", ".join(LOTS)], re.findall(r"^ +lot: \[(.*)\]$", workflow, re.M))

    def test_no_other_job_is_named_like_the_required_check(self):
        # Green before the tests end, it would let the pull request merge without them.
        found = []
        for path in sorted((ROOT / ".github/workflows").glob("*.y*ml")):
            for job in re.split(r"^  (?=[\w-]+:$)", path.read_text().partition("\njobs:\n")[2], flags=re.M)[1:]:
                name = re.search(r"^    name: (.*)$", job, re.M)
                if (name[1] if name else job.partition(":")[0]) == "build":
                    found.append(path.name)
        self.assertEqual(["build.yml"], found)

    def test_every_test_task_runs_in_exactly_one_lot(self):
        tasks = [task for lot in LOTS for task in LOTS[lot]]
        self.assertEqual(len(tasks), len(set(tasks)))
        rest = lot_tasks("rest")
        self.assertEqual("build", rest[0])
        self.assertEqual({"simTest", "tck", ":legio-examples:test", *tasks}, set(rest[2::2]))
        for task in tasks:
            self.assertTrue((ROOT / task.split(":")[1] / "build.gradle.kts").is_file(), task)

    def test_the_tck_runs_when_asked(self):
        self.assertNotIn("tck", lot_tasks("rest", jcache=True))
