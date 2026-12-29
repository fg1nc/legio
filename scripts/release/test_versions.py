import unittest

from versions import plan, python_version, with_version


class VersionsTest(unittest.TestCase):
    def test_release_and_snapshot_increment_the_same_part(self):
        for part, tag, development in [
            ("major", "2.0.0", "3.0.0-SNAPSHOT"),
            ("minor", "1.3.0", "1.4.0-SNAPSHOT"),
            ("patch", "1.2.4", "1.2.5-SNAPSHOT"),
        ]:
            with self.subTest(part=part):
                self.assertEqual((tag, development), plan((1, 2, 3), part, None))

    def test_python_follows_the_release_commit_and_the_next_snapshot(self):
        properties = "version=1.1.0-SNAPSHOT\r\n"
        self.assertEqual("1.1.0.dev0", python_version(properties))
        for part, stable, development in [
            ("patch", "1.0.2", "1.0.3.dev0"),
            ("minor", "1.1.0", "1.2.0.dev0"),
            ("major", "2.0.0", "3.0.0.dev0"),
        ]:
            with self.subTest(part=part):
                tag, snapshot = plan((1, 0, 1), part, None)
                self.assertEqual(stable, python_version(with_version(properties, tag)))
                self.assertEqual(development, python_version(with_version(properties, snapshot)))

    def test_a_candidate_precedes_its_final_and_main_returns_to_its_snapshot(self):
        self.assertEqual(("1.7.0-RC2", "1.7.0-SNAPSHOT"), plan((1, 6, 2), "minor", None, 2))
        self.assertEqual(("1.6.3-RC1", "1.6.3-SNAPSHOT"), plan((1, 6, 2), "patch", None, 1))
        properties = with_version("version=1.7.0-SNAPSHOT\n", "1.7.0-RC2")
        self.assertEqual("version=1.7.0-RC2\n", properties)
        self.assertEqual("1.7.0rc2", python_version(properties))
        self.assertEqual("version=1.7.0\n", with_version(properties, "1.7.0"))

    def test_override_only_changes_next_snapshot(self):
        self.assertEqual(("1.2.4", "1.3.0-SNAPSHOT"), plan((1, 2, 3), "patch", "minor"))
        self.assertEqual(("2.0.0", "2.0.1-SNAPSHOT"), plan((1, 9, 0), "major", "patch"))

    def test_replaces_only_the_version_value(self):
        text = "# version=old\r\nversion = 1.2.3-SNAPSHOT\r\nother=42\r\n"
        release = with_version(text, "1.2.3")
        self.assertEqual(text.replace("1.2.3-SNAPSHOT", "1.2.3"), release)
        self.assertEqual(text.replace("1.2.3", "1.2.4"), with_version(release, "1.2.4-SNAPSHOT"))

    def test_invalid_or_duplicate_property_is_not_rewritten(self):
        for original in ("", "version=dev", "version=1.0.0\nversion:2.0.0", "version=1.2.0-SNAPSHOTN",
                         "version=1.2.0-RC0", "version=1.2.0-rc1", "version=1.2.0-RC"):
            with self.assertRaises(ValueError):
                with_version(original, "1.2.0")
