"""Rehearse releases against an in-memory object store without credentials."""
import hashlib
import io
import tempfile
import unittest
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from unittest.mock import patch

import maven_r2 as r2


class Conflict(Exception):
    response = {"ResponseMetadata": {"HTTPStatusCode": 412}}


class Store:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.files = {}
        self.fail = None
        self.writes = []

    def get_object(self, *, Bucket, Key):
        if Key not in self.files:
            raise self.exceptions.NoSuchKey
        data = self.files[Key]
        return {"Body": io.BytesIO(data), "ETag": hashlib.sha256(data).hexdigest()}

    def put_object(self, *, Bucket, Key, Body, CacheControl, **options):
        if Key == self.fail:
            raise OSError("interrupted")
        if options.get("IfNoneMatch") == "*" and Key in self.files:
            raise Conflict
        if "IfMatch" in options and self.get_object(Bucket=Bucket, Key=Key)["ETag"] != options["IfMatch"]:
            raise Conflict
        self.files[Key] = Body
        self.writes.append(Key)


class MavenR2Test(unittest.TestCase):
    index = f"{r2.GROUP}/legio/maven-metadata.xml"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = Store()
        self.bucket = r2.Bucket(self.store, "test", Conflict)
        self.enterContext(patch.object(r2.release, "MODULES", {"legio", "legio-api"}))
        self.enterContext(patch("sys.stdout", new_callable=io.StringIO))

    def stage(self, version):
        jar = io.BytesIO()
        with zipfile.ZipFile(jar, "w") as archive:
            archive.writestr("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\n")
        for name in r2.release.MODULES:
            directory = self.root / name / version
            directory.mkdir(parents=True)
            pom = f"""<project><groupId>io.fginc.legio</groupId><artifactId>{name}</artifactId>
              <version>{version}</version><licenses><license><name>Apache-2.0</name>
              <url>https://www.apache.org/licenses/LICENSE-2.0.txt</url></license></licenses></project>"""
            for suffix in (".jar", "-sources.jar", "-javadoc.jar", "-test-fixtures.jar", ".module", ".pom"):
                data = {".pom": pom.encode(), ".module": b"{}"}.get(suffix, jar.getvalue())
                path = directory / f"{name}-{version}{suffix}"
                path.write_bytes(data)
                for algorithm in r2.HASHES:
                    Path(f"{path}.{algorithm}").write_text(hashlib.new(algorithm, data).hexdigest())

    def publish(self, version):
        r2.publish(self.bucket, version, self.root)

    def test_history_candidates_late_release_and_replay(self):
        for version in ("0.10.0-RC10", "0.9.0", "0.10.0-RC2"):
            self.stage(version)
            self.publish(version)
        files = self.store.files
        self.assertIn(f"{r2.GROUP}/legio-api/0.9.0/legio-api-0.9.0-test-fixtures.jar", files)
        info = ET.fromstring(files[self.index]).find("versioning")
        self.assertEqual(["0.9.0", "0.10.0-RC2", "0.10.0-RC10"],
                         [v.text for v in info.find("versions")])
        self.assertEqual("0.10.0-RC10", info.findtext("latest"))
        self.assertEqual("0.9.0", info.findtext("release"))
        self.stage("0.10.0")
        self.publish("0.10.0")
        self.assertEqual("0.10.0", ET.fromstring(files[self.index]).findtext("versioning/release"))
        expected = files.copy()
        self.publish("0.9.0")
        self.assertEqual(expected, files)
        for algorithm in r2.HASHES:
            self.assertEqual(hashlib.new(algorithm, files[self.index]).hexdigest().encode(),
                             files[f"{self.index}.{algorithm}"])

    def test_missing_dependency_stops_all_indexes_and_retry_repairs_sidecars(self):
        self.stage("1.0.0")
        self.store.fail = f"{r2.GROUP}/legio-api/1.0.0/legio-api-1.0.0.jar"
        with self.assertRaises(OSError):
            self.publish("1.0.0")
        self.assertFalse(any("maven-metadata" in k for k in self.store.files))
        self.store.fail = self.index + ".sha256"
        with self.assertRaises(OSError):
            self.publish("1.0.0")
        self.store.fail = None
        self.publish("1.0.0")
        self.assertEqual(1, self.store.writes.count(self.index))
        self.assertIn(self.index + ".sha256", self.store.files)

    def test_never_replace_existing_bytes(self):
        self.stage("1.0.0")
        key = f"{r2.GROUP}/legio/1.0.0/legio-1.0.0.jar"
        self.store.files[key] = b"original"
        with self.assertRaisesRegex(ValueError, "Refusing to overwrite"):
            self.publish("1.0.0")
        self.assertEqual(b"original", self.store.files[key])
        self.assertNotIn(self.index, self.store.files)

    def test_invalid_inputs_fail_before_writing(self):
        self.stage("1.0.0")
        with self.assertRaises(ValueError):
            self.publish("1.0.0-SNAPSHOT")
        self.store.files[self.index] = b"<metadata/>"
        with self.assertRaises(ValueError):
            self.publish("1.0.0")
        self.store.files.clear()
        next(self.root.rglob("*.sha512")).write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            self.publish("1.0.0")
        self.assertFalse(self.store.writes)
