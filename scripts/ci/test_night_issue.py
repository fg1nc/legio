import unittest

from night_issue import plan

ENV = {"GITHUB_SERVER_URL": "https://github.com", "GITHUB_REPOSITORY": "fg1nc/legio",
       "GITHUB_RUN_ID": "123", "GITHUB_SHA": "abc123"}


class NightIssueTest(unittest.TestCase):
    def test_a_green_night_opens_nothing(self):
        self.assertEqual([], plan({"build": {"result": "success"}, "windows": {"result": "skipped"}}, [], ENV))

    def test_one_issue_names_every_failed_check_then_gets_comments(self):
        results = {name: {"result": result} for name, result in
                   (("build", "success"), ("windows", "failure"), ("packages", "cancelled"))}
        ((kind, _, body),) = plan(results, [{"number": 4, "body": None}], ENV)
        self.assertEqual("create", kind)
        self.assertIn("`packages` (cancelled), `windows` (failure)", body)
        self.assertNotIn("`build`", body)
        self.assertIn("https://github.com/fg1nc/legio/actions/runs/123", body)
        ((kind, number, _),) = plan(results, [{"number": 7, "body": body}], ENV)
        self.assertEqual(("comment", 7), (kind, number))


if __name__ == "__main__":
    unittest.main()
