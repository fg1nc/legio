"""The rule of scripts/performance/nightly.py, and what it does around the measures. Nothing is measured here."""
import contextlib
import io
from itertools import combinations
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "performance"))
import nightly
from nightly import FASTER, NOT_COMPARED, NOT_MEASURED, OK, REGRESSION, SAME, SLOWER, UNDECIDED

BASE = [100, 101, 102, 103, 104, 105]


def times(factor, values=BASE):
    return [value * factor for value in values]


class RuleTest(unittest.TestCase):
    def decision(self, base, candidate):
        return nightly.decide(base, candidate, 0.1, 5)[0]

    def test_sides_alternate_and_neither_always_goes_first(self):
        self.assertEqual(["base", "candidate", "candidate", "base", "base", "candidate"], nightly.order(3))
        self.assertEqual(6, nightly.order(6).count("base"))

    def test_slower_and_faster_need_every_round_and_the_tolerance(self):
        self.assertEqual(SLOWER, self.decision(BASE, times(1.2)))
        self.assertEqual(FASTER, self.decision(BASE, times(0.8)))
        self.assertEqual(SAME, self.decision(BASE, times(1.08)), "apart, but within the tolerance")
        self.assertEqual(SAME, self.decision(BASE, BASE))

    def test_one_round_that_overlaps_leaves_the_question_open(self):
        self.assertEqual(UNDECIDED, self.decision(BASE, [*times(1.3)[:5], 104]))
        self.assertEqual(UNDECIDED, self.decision([*BASE[:5], 400], times(1.3)))

    def test_too_few_rounds_decide_nothing(self):
        self.assertEqual(SLOWER, self.decision(BASE[:5], times(2)))
        self.assertEqual(UNDECIDED, self.decision(BASE[:4], times(2)))
        self.assertEqual(UNDECIDED, self.decision(BASE, times(2)[:4]))

    def test_two_identical_versions_seldom_look_different(self):
        # Twelve rounds of one version, far noisier than the tolerance, dealt to the two sides in every way.
        rounds = [100 * 1.3 ** i for i in range(12)]
        decisions = [self.decision(base, [r for r in rounds if r not in base]) for base in combinations(rounds, 6)]
        self.assertEqual(924, len(decisions))
        self.assertEqual(1, decisions.count(SLOWER))
        self.assertEqual(1, decisions.count(FASTER))

    def test_exit_code(self):
        self.assertEqual(OK, nightly.exit_code([SAME, FASTER, NOT_COMPARED]))
        self.assertEqual(REGRESSION, nightly.exit_code([SAME, UNDECIDED, SLOWER]))
        self.assertEqual(NOT_MEASURED, nightly.exit_code([SAME, UNDECIDED]))
        self.assertEqual(NOT_MEASURED, nightly.exit_code([]))


class CompareTest(unittest.TestCase):
    def rows(self, base, candidate):
        runs = [(side, {"get": run} if run else {}) for side, all_runs in (("base", base), ("candidate", candidate))
                for run in all_runs]
        return nightly.compare(("get",), runs, 2, 0.1, 5)[0]

    def test_rounds_under_load_are_left_out(self):
        calm = [(t, "us/op", 0.5) for t in BASE]
        row = self.rows(calm, [*((t * 1.2, "us/op", 0.5) for t in BASE[:5]), (90, "us/op", 7)])
        self.assertEqual((1, SLOWER), (row[4], row[6]))
        busy = [(t, "us/op", 7) for t in BASE]
        self.assertEqual(UNDECIDED, self.rows(busy, calm)[6])
        self.assertEqual(UNDECIDED, self.rows(calm, busy)[6])

    def test_case_that_one_side_lacks(self):
        calm = [(t, "us/op", 0.5) for t in BASE]
        self.assertEqual(NOT_COMPARED, self.rows([None] * 6, calm)[6], "new in the candidate")
        self.assertEqual(UNDECIDED, self.rows(calm, [None] * 6)[6], "it no longer runs")
        self.assertEqual(UNDECIDED, self.rows([None] * 6, [None] * 6)[6])

    def test_scores_of_a_jmh_report(self):
        report = [{"benchmark": "io.fginc.legio.bench.Nightly.scan",
                   "primaryMetric": {"score": 12.5, "scoreUnit": "ms/op"},
                   "secondaryMetrics": {"others": {"score": 0.3}}}]
        self.assertEqual({"scan": (12.5, "ms/op", 0.3)}, nightly.scores(json.dumps(report)))
        self.assertEqual({}, nightly.scores(""))

    def test_cases_are_those_of_the_benchmark(self):
        source = (nightly.ROOT / nightly.BENCHMARK).read_text(encoding="utf-8")
        declared = re.findall(r"@Benchmark\n(?:    @.*\n)*    public \S+ (\w+)\(", source)
        self.assertCountEqual(nightly.CASES, declared)


class CommandTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.results = Path(tmp.name).resolve() / "results"
        repository = Path(tmp.name).resolve() / "repository"
        repository.mkdir()
        root = patch.object(nightly, "ROOT", repository)
        root.start()
        self.addCleanup(root.stop)
        for arguments in (["init", "-q"], ["commit", "-qm", "release", "--allow-empty"], ["tag", "v1.0.0-RC1"],
                          ["commit", "-qm", "change", "--allow-empty"]):
            subprocess.run(["git", "-c", "user.name=CI", "-c", "user.email=ci@example.org", *arguments],
                           cwd=repository, check=True)

    def nightly(self, factor, *arguments, others=0.5, built=None):
        """Exit code and output of a run whose measures are invented: the candidate takes `factor` times longer."""
        def measure(options, builds, output, clock):
            self.assertEqual({"base", "candidate"}, set(builds))
            return [(side, {case: (t * (factor if side == "candidate" else 1), "us/op", others)
                            for case in nightly.CASES}) for side in nightly.SIDES for t in BASE], None
        with patch.object(nightly, "build", side_effect=built), patch.object(nightly, "measure", measure), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            code = nightly.main(["--results", str(self.results), "--candidate", "HEAD", *arguments])
        return code, out.getvalue()

    def test_same_revisions_are_measured_once_unless_forced(self):
        code, out = self.nightly(1.5)
        self.assertEqual(REGRESSION, code)
        self.assertIn("v1.0.0-RC1", out)
        self.assertIn("**Result: REGRESSION.**", next(self.results.glob("2*/summary.md")).read_text(encoding="utf-8"))
        code, out = self.nightly(1.5)
        self.assertEqual(OK, code)
        self.assertIn("Nothing new to measure", out)
        self.assertEqual([], list(self.results.glob(".work-*")))

    def test_a_night_without_a_decision_is_measured_again(self):
        self.assertEqual(NOT_MEASURED, self.nightly(1, others=9)[0])
        self.assertEqual(OK, self.nightly(1)[0])
        self.assertIn("Nothing new", self.nightly(1)[1])

    def test_a_revision_that_does_not_build_is_not_a_regression(self):
        code, out = self.nightly(1, built=nightly.NotMeasured("it does not build"))
        self.assertEqual(NOT_MEASURED, code)
        self.assertIn("Stopped early: it does not build", out)

    def test_two_runs_never_overlap(self):
        self.results.mkdir()
        with open(self.results / "lock", "w") as lock:
            nightly.fcntl.flock(lock, nightly.fcntl.LOCK_EX)
            code, out = self.nightly(1)
        self.assertEqual(NOT_MEASURED, code)
        self.assertIn("another run is in progress", out)

    def test_results_stay_out_of_the_repository(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            nightly.main(["--results", str(nightly.ROOT / "results")])

    def test_a_command_over_its_limit_dies_with_its_children(self):
        self.results.mkdir()
        log = self.results / "log"
        with self.assertRaisesRegex(nightly.NotMeasured, "took more than"):
            nightly.run(["sh", "-c", "sleep 600 & echo $!; wait"], log, 1)
        child = int(log.read_text())
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                os.kill(child, 0)
            except ProcessLookupError:
                return
            time.sleep(0.01)
        self.fail(f"{child} still runs")


if __name__ == "__main__":
    unittest.main()
