import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from recovery import REQUIRED, check


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name, "TEST-suite.xml")
        self.output = io.StringIO()

    def check_report(self, suite="RestartTest"):
        with redirect_stdout(self.output):
            return check(self.path, suite)

    def test_requires_every_regression_even_when_other_cases_pass(self):
        for suite, methods in REQUIRED.items():
            cases = [f'<testcase name="{name}()"/>' for name in sorted(methods)]
            self.path.write_text('<testsuite>' + ''.join(cases) + '</testsuite>')
            self.assertTrue(self.check_report(suite))
            self.path.write_text('<testsuite><testcase name="other()"/>' + ''.join(cases[1:]) + '</testsuite>')
            self.assertFalse(self.check_report(suite))

    def test_missing_empty_or_skipped_is_incomplete(self):
        self.assertFalse(self.check_report())
        self.path.write_text("<testsuite/>")
        self.assertFalse(self.check_report())
        self.path.write_text('<testsuite><testcase name="restart()"><skipped/></testcase></testsuite>')
        self.assertFalse(self.check_report())
        self.assertIn("restart — ignoré", self.output.getvalue())

    def test_reports_seeds_from_failures_and_errors(self):
        self.path.write_text("""<testsuite>
            <testcase name="first()"><failure message="Simulation failed with seed 97"/></testcase>
            <testcase name="second()"><error>Simulation failed with seed -42</error></testcase>
        </testsuite>""")
        self.assertFalse(self.check_report())
        self.assertIn("graines 97", self.output.getvalue())
        self.assertIn("graines -42", self.output.getvalue())
