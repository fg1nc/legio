"""Rehearse releases against a small local Maven staging repository."""
import hashlib
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from qualification import release


class QualificationTest(unittest.TestCase):
    def test_candidate_and_final_reach_the_artifact_checks(self):
        for version in ("1.7.0", "1.7.0-RC2", "1.7.0-RC10"):
            with self.subTest(version=version), patch.object(sys, "argv", ["release.py", version, "chart", "cli"]), \
                    patch.object(release, "maven", side_effect=SystemExit("checking files")) as check:
                with self.assertRaisesRegex(SystemExit, "checking files"):
                    release.main()
                check.assert_called_once_with(version)

    def test_other_versions_stop_before_the_artifact_checks(self):
        for version in ("1.7.0-SNAPSHOT", "1.7.0-RC0", "1.7.0-rc2", "1.7.0-RC02", "01.7.0", "1.7.0-RC2-x"):
            with self.subTest(version=version), patch.object(sys, "argv", ["release.py", version, "chart", "cli"]), \
                    self.assertRaisesRegex(SystemExit, "Expected X.Y.Z"):
                release.main()

    def test_staged_candidate_needs_the_apache_license_and_url(self):
        version = "1.7.0-RC2"
        with tempfile.TemporaryDirectory() as directory, patch.object(release, "MODULES", {"legio"}), \
                patch("sys.stdout", new_callable=io.StringIO):
            root = Path(directory)
            prefix = root / "legio" / version / f"legio-{version}"
            prefix.parent.mkdir(parents=True)

            def stage(suffix, data):
                Path(str(prefix) + suffix).write_bytes(data)
                Path(str(prefix) + suffix + ".sha256").write_text(hashlib.sha256(data).hexdigest())

            jar = io.BytesIO()
            with zipfile.ZipFile(jar, "w") as archive:
                archive.writestr("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\n")
            for suffix in (".jar", "-sources.jar", "-javadoc.jar"):
                stage(suffix, jar.getvalue())
            stage(".module", b"{}")
            pom = f"""<project xmlns="http://maven.apache.org/POM/4.0.0">
              <groupId>io.fginc.legio</groupId><artifactId>legio</artifactId><version>{version}</version>
              <licenses><license><name>Apache-2.0</name><url>https://www.apache.org/licenses/LICENSE-2.0.txt</url>
              </license></licenses></project>"""
            stage(".pom", pom.encode())
            release.maven(version, root)
            for field, value in (("name", "Apache-2.0"), ("url", "LICENSE-2.0.txt")):
                with self.subTest(field=field), self.assertRaisesRegex(SystemExit, "licenses/license/" + field):
                    stage(".pom", pom.replace(value, "incorrect").encode())
                    release.maven(version, root)
