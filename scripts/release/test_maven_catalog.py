"""Exercise the same catalogue build against local files and a paginated R2 listing."""
import io
import json
import re
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import maven_catalog as catalog
from maven_r2 import Bucket, GROUP, merge_index


def descriptor(name, version, deps=()):
    return json.dumps({
        "component": {"group": catalog.GROUP_ID, "module": name, "version": version},
        "variants": [{
            "name": "runtimeElements",
            "attributes": {"org.gradle.jvm.version": 17},
            "dependencies": [{"group": catalog.GROUP_ID, "module": dep, "version": {"requires": version}}
                             for dep in deps] + [{"group": "example", "module": "</script>"}],
            "files": [{"url": f"{name}-{version}{ext}", "size": 1234}
                      for ext in (".jar", "-javadoc.jar", "-sources.jar", "-test-fixtures.jar")],
        }],
    }).encode()


def payload(page):
    match = re.search(r'<script type="application/json" id="catalog">(.*?)</script>', page.decode())
    return json.loads(match[1])["modules"]


class CatalogueTest(unittest.TestCase):
    def setUp(self):
        self.objects = {}
        self.client = Mock()
        self.bucket = Bucket(self.client, "community", Exception)
        self.client.get_object.side_effect = lambda Bucket, Key: {
            "Body": io.BytesIO(self.objects[Key]), "LastModified": datetime(2026, 3, 5, tzinfo=timezone.utc)}
        self.pages = self.client.get_paginator.return_value.paginate
        self.pages.return_value = [{}, {"CommonPrefixes": [{"Prefix": f"{GROUP}/legio-api/"}]},
                                   {"CommonPrefixes": [{"Prefix": f"{GROUP}/legio-new/"}]}]
        for version in ("0.10.0-RC2", "0.9.0", "0.10.0-RC10"):
            self.add("legio-api", version)
        self.add("legio-new", "0.9.0", ["legio-api"])

    def add(self, name, version, deps=()):
        key = f"{GROUP}/{name}/maven-metadata.xml"
        self.objects[key] = merge_index(name, version, self.objects.get(key))
        self.objects[f"{GROUP}/{name}/{version}/{name}-{version}.module"] = descriptor(name, version, deps)

    def test_one_self_contained_page_from_all_published_versions(self):
        catalog.publish(self.bucket)
        self.client.get_paginator.assert_called_once_with("list_objects_v2")
        self.pages.assert_called_once_with(Bucket="community", Prefix=GROUP + "/", Delimiter="/")
        self.client.put_object.assert_called_once()
        write = self.client.put_object.call_args.kwargs
        self.assertEqual(("community", "index.html", "text/html; charset=utf-8", "no-cache"),
                         (write["Bucket"], write["Key"], write["ContentType"], write["CacheControl"]))
        page = write["Body"]
        self.assertNotIn(b"/* SCRIPT */", page)
        self.assertNotIn(b"/* STYLE */", page)
        self.assertNotIn(b"example:</script>", page)
        data = payload(page)
        self.assertEqual(["legio-api", "legio-new"], list(data))
        self.assertEqual(["0.10.0-RC10", "0.10.0-RC2", "0.9.0"], list(data["legio-api"]))
        module = data["legio-new"]["0.9.0"]
        self.assertEqual(["legio-api", "example:</script>"], module["deps"])
        self.assertEqual(("2026-03-05", 17, 1234), (module["date"], module["java"], module["jars"]["-test-fixtures.jar"]))

    def test_local_preview_ignores_unindexed_files(self):
        with tempfile.TemporaryDirectory() as repo:
            for key, raw in self.objects.items():
                target = Path(repo, key)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(raw)
            Path(repo, GROUP, "legio-new", "unpublished.module").write_bytes(b"bad")
            self.assertEqual(["0.9.0"], list(payload(catalog.local(Path(repo)))["legio-new"]))

    def test_incomplete_or_inconsistent_release_keeps_previous_page(self):
        key = f"{GROUP}/legio-new/0.9.0/legio-new-0.9.0.module"
        for raw in (descriptor("legio-wrong", "0.9.0"), descriptor("legio-new", "0.9.0", ["legio-other"]), b""):
            self.objects[key] = raw
            with self.assertRaises(ValueError):
                catalog.publish(self.bucket)
        del self.objects[key]
        with self.assertRaises(KeyError):
            catalog.publish(self.bucket)
        self.client.put_object.assert_not_called()

    def test_empty_listing_does_not_replace_catalogue(self):
        self.pages.return_value = [{}]
        with self.assertRaisesRegex(ValueError, "Empty Maven"):
            catalog.publish(self.bucket)
        self.client.put_object.assert_not_called()
