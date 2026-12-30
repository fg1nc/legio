import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from daily import docs_only, timings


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
        for name in ("README.md", "README.fr.md", "CONTRIBUTING.md", "CONTRIBUTING.fr.md", "ARCHITECTURE.md",
                     "CHANGELOG.md", "ROADMAP.md", "SECURITY.md", "SECURITY.fr.md"):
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

    def test_report(self):
        folder = Path("core/build/test-results/test")
        folder.mkdir(parents=True)
        (folder / "TEST-example.xml").write_text(
            '<testsuite><testcase classname="A" name="sample()" time="2.5"/></testsuite>'
        )
        self.assertEqual([(2.5, "core", "A.sample()")], list(timings(Path.cwd())))
