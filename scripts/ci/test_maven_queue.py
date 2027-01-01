"""Publishing the repository and refreshing its catalogue share one queue on R2."""
from pathlib import Path
import re
import unittest


WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"


class MavenQueueTest(unittest.TestCase):
    def test_both_r2_jobs_wait_without_replacing_pending_publications(self):
        for workflow, job in (("release", "maven-r2"), ("maven-catalog", "publish")):
            with self.subTest(workflow=workflow, job=job):
                text = (WORKFLOWS / f"{workflow}.yml").read_text()
                self.assertEqual(len(re.findall(r"^ +queue:", text, re.MULTILINE)), 1)
                section = re.search(rf"^  {job}:\n((?:    .*\n|\n)+)", text, re.MULTILINE)
                self.assertIsNotNone(section)
                body = section[1]
                concurrency = re.search(r"^    concurrency:\n((?:      .*\n)+)", body, re.MULTILINE)
                self.assertIsNotNone(concurrency)
                settings = [line.split("#", 1)[0].strip() for line in concurrency[1].splitlines()]
                self.assertCountEqual(filter(None, settings), ["group: legio-maven-r2", "queue: max"])
