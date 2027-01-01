"""A Gradle task can stay green when one of several --tests filters no longer matches."""
from pathlib import Path
import re
import unittest

from recovery import SUITES


ROOT = Path(__file__).resolve().parents[2]


class TestSelection(unittest.TestCase):
    def check_classes(self, selections):
        seen = set()
        for module, name in selections:
            with self.subTest(module=module, name=name):
                self.assertNotIn((module, name), seen)
                seen.add((module, name))
                source = ROOT / module / "src/test/java" / (name.replace(".", "/") + ".java")
                self.assertTrue(source.is_file(), f"Missing test source: {source}")
        self.assertTrue(seen)

    def test_windows_filters(self):
        workflow = (ROOT / ".github/workflows/windows.yml").read_text()
        selections = []
        module = None
        for task, name in re.findall(r":(legio-[\w-]+):(?:simTest|test)\b|--tests\s+([\w.]+)", workflow):
            if task:
                module = task
            else:
                self.assertIsNotNone(module)
                selections.append((module, name))
        self.assertEqual(workflow.count("--tests "), len(selections))
        self.check_classes(selections)

    def test_recovery_filters(self):
        self.check_classes((task.split(":")[0], name) for task, names in SUITES.items() for name in names)
