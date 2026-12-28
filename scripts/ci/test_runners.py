"""Pull requests of strangers run these workflows: never on a machine of ours."""
from pathlib import Path
import unittest


class RunnersTest(unittest.TestCase):
    def test_every_job_runs_on_a_github_machine(self):
        workflows = sorted((Path(__file__).resolve().parents[2] / ".github" / "workflows").glob("*.y*ml"))
        self.assertTrue(workflows)
        for path in workflows:
            self.assertNotIn("self-hosted", path.read_text(), path.name)


if __name__ == "__main__":
    unittest.main()
