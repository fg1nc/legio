import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import central


class CentralTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.staging = Path(folder.name)
        self.module = self.staging / central.GROUP / "legio"
        for version in ("1.0.0", "1.0.1"):
            (self.module / version).mkdir(parents=True)
            for kind in (".jar", "-sources.jar", "-javadoc.jar", ".pom"):
                for suffix in ("", ".asc", ".md5", ".sha1"):
                    (self.module / version / f"legio-{version}{kind}{suffix}").write_text("x")
        (self.module / "maven-metadata.xml").write_text("x")

    def test_the_bundle_holds_only_the_files_of_the_version(self):
        target = self.staging / "central.zip"
        central.bundle(self.staging, "1.0.1", target)
        names = zipfile.ZipFile(target).namelist()
        self.assertEqual(16, len(names))
        self.assertTrue(all(n.startswith(central.GROUP + "/legio/1.0.1/") for n in names))

    def test_a_missing_file_is_named_before_anything_is_sent(self):
        for name in ("legio-1.0.1.pom.asc", "legio-1.0.1.jar.sha1", "legio-1.0.1-javadoc.jar"):
            path = self.module / "1.0.1" / name
            path.unlink()
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                central.files(self.staging, "1.0.1")
            path.write_text("x")
        with self.assertRaisesRegex(ValueError, "No artifact"):
            central.files(self.staging, "2.0.0")

    def test_only_a_validated_deployment_succeeds(self):
        answers = [json.dumps(dict(deploymentState=s)) for s in ("PENDING", "VALIDATING", "VALIDATED")]
        with patch.object(central, "post", side_effect=answers):
            central.wait("id", pause=0)
        with patch.object(central, "post", return_value=json.dumps(dict(deploymentState="FAILED", errors=["pom"]))), \
                self.assertRaisesRegex(ValueError, "pom"):
            central.wait("id", pause=0)
        with patch.object(central, "post", return_value=json.dumps(dict(deploymentState="PENDING"))), \
                self.assertRaisesRegex(ValueError, "not validated"):
            central.wait("id", pause=0, attempts=2)

    def test_a_snapshot_is_never_sent(self):
        with patch.object(central, "upload") as upload, self.assertRaises(ValueError):
            central.main("1.0.0-SNAPSHOT")
        upload.assert_not_called()


if __name__ == "__main__":
    unittest.main()
