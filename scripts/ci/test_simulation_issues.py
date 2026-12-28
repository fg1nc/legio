"""Tests of simulation_issues.py on fake JUnit XML: python3 -m unittest discover -s scripts/ci"""

import os
import tempfile
import unittest

import simulation_issues as si

ENV = {
    "GITHUB_SERVER_URL": "https://github.com",
    "GITHUB_REPOSITORY": "fg1nc/legio",
    "GITHUB_RUN_ID": "123",
    "GITHUB_SHA": "abc123",
    "RUN_DATE": "20261223",
}

PASSED = '<testcase name="fine()" classname="io.fginc.legio.sim.OkTest" time="1"/>'


def failed(cls, method, seed):
    message = "Simulation failed with seed %d: expected &lt;3&gt; but was &lt;2&gt;" % seed
    return ('<testcase name="%s()" classname="%s" time="1"><failure message="%s" type="java.lang.AssertionError">'
            "java.lang.AssertionError: %s\n\tat io.fginc.legio.sim.Seeds.runOne</failure></testcase>"
            % (method, cls, message, message))


def series(root, name, outcome, cases, finished=True, first=1):
    directory = os.path.join(root, name)
    results = os.path.join(directory, "legio-core", "build", "test-results", "simTest")
    os.makedirs(results)
    with open(os.path.join(directory, "status.env"), "w") as f:
        f.write("first=%d\ncount=1000\noutcome=%s\ngradle_finished=%s\n" % (first, outcome, str(finished).lower()))
    with open(os.path.join(results, "TEST-x.xml"), "w") as f:
        f.write('<?xml version="1.0"?><testsuite name="x">%s</testsuite>' % "".join(cases))
    return directory


class SimulationIssuesTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def states(self, **dirs):
        return {name: si.series_state(d) for name, d in dirs.items()}

    def test_no_failure_no_issue(self):
        ok = series(self.root, "fixed", "success", [PASSED])
        self.assertEqual([], si.plan(self.states(fixed=ok), [], ENV))

    def test_one_failure_opens_one_issue_with_seed_and_replay(self):
        d = series(self.root, "new", "failure", [PASSED, failed("io.fginc.legio.sim.MapRetrySimulationTest", "retries", 20261223417)],
                   first=20261223001)
        actions = si.plan(self.states(new=d), [], ENV)
        self.assertEqual(1, len(actions))
        kind, title, body = actions[0]
        self.assertEqual("create", kind)
        self.assertEqual("Simulation de nuit : io.fginc.legio.sim.MapRetrySimulationTest.retries échoue", title)
        self.assertIn("Graine : **20261223417**", body)
        self.assertIn("./gradlew :legio-core:simTest --tests 'io.fginc.legio.sim.MapRetrySimulationTest.retries'"
                      " -Dlegio.sim.seed=20261223417", body)
        self.assertIn("tirages du jour", body)
        self.assertIn("abc123", body)
        self.assertIn("https://github.com/fg1nc/legio/actions/runs/123", body)
        self.assertIn("20261223001 à 20261224000", body)
        self.assertIn("<!-- legio-sim: io.fginc.legio.sim.MapRetrySimulationTest.retries -->", body)

    def test_several_failures_and_one_already_tracked(self):
        d = series(self.root, "fixed", "failure", [
            failed("io.fginc.legio.sim.ATest", "a", 7), failed("io.fginc.legio.sim.BTest", "b", 912)])
        tracked = [{"number": 41, "title": "x", "body": "…\n<!-- legio-sim: io.fginc.legio.sim.BTest.b -->"}]
        actions = si.plan(self.states(fixed=d), tracked, ENV)
        self.assertEqual(["create", "comment"], [a[0] for a in actions])
        self.assertEqual(41, actions[1][1])
        self.assertTrue(actions[1][2].startswith("Nouvel échec."))
        self.assertIn("-Dlegio.sim.seed=912", actions[1][2])
        self.assertIn("Date : 20261223", actions[1][2])

    def test_same_test_in_both_series_opens_one_issue(self):
        a = series(self.root, "fixed", "failure", [failed("io.fginc.legio.sim.ATest", "a", 7)])
        b = series(self.root, "new", "failure", [failed("io.fginc.legio.sim.ATest", "a", 20261223005)], first=20261223001)
        actions = si.plan(self.states(fixed=a, new=b), [], ENV)
        self.assertEqual(1, len(actions))
        self.assertIn("-Dlegio.sim.seed=7", actions[0][2])
        self.assertIn("-Dlegio.sim.seed=20261223005", actions[0][2])
        self.assertEqual(1, actions[0][2].count("<!-- legio-sim:"))

    def test_timeout_or_missing_series_is_interrupted_without_test_issues(self):
        killed = series(self.root, "fixed", "failure", [failed("io.fginc.legio.sim.ATest", "a", 7)], finished=False)
        actions = si.plan(self.states(fixed=killed, new=os.path.join(self.root, "absent")), [], ENV)
        self.assertEqual(1, len(actions))
        self.assertEqual("Simulation de nuit : série interrompue", actions[0][1])
        self.assertIn("base fixe", actions[0][2])
        self.assertIn("tirages du jour", actions[0][2])

    def test_interrupted_again_comments(self):
        cancelled = series(self.root, "new", "cancelled", [])
        tracked = [{"number": 9, "title": "x", "body": "<!-- legio-sim: interrupted -->"}]
        actions = si.plan(self.states(new=cancelled), tracked, ENV)
        self.assertEqual([["comment", 9, actions[0][2]]], actions)

    def test_failure_without_seed_gives_the_range(self):
        d = series(self.root, "fixed", "failure", [
            '<testcase name="counts()" classname="io.fginc.legio.sim.CTest"><failure message="the crash fell during the run'
            ' for 3 of 1000 seeds">x</failure></testcase>'])
        body = si.plan(self.states(fixed=d), [], ENV)[0][2]
        self.assertIn("non trouvée", body)
        self.assertIn("--tests 'io.fginc.legio.sim.CTest.counts' -Dlegio.sim.firstSeed=1 -Dlegio.sim.seeds=1000", body)

    def test_off_heap_failures_name_their_own_task(self):
        d = series(self.root, "new", "failure", [failed("io.fginc.legio.offheap.OffHeapSimulationTest", "crash", 8812345)])
        self.assertIn("./gradlew :legio-offheap:simTest --tests 'io.fginc.legio.offheap.OffHeapSimulationTest.crash'"
                      " -Dlegio.sim.seed=8812345", si.plan(self.states(new=d), [], ENV)[0][2])


if __name__ == "__main__":
    unittest.main()
