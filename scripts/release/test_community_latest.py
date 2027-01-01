import hashlib
import json
import unittest

from community_latest import IMAGE, stable_image, verify


def release(version, **options):
    return dict(tag_name="v" + version, draft=options.get("draft", False),
                prerelease=options.get("prerelease", False),
                body=f"Linux image amd64 and arm64 · {IMAGE}:{version}@sha256:" + "a" * 64)


class LatestTest(unittest.TestCase):
    def test_first_public_release_provides_both_images(self):
        item = release("0.9.0")
        console = IMAGE + "-console"
        digest = "sha256:" + "b" * 64
        item["body"] += f"\nConsole · {console}:0.9.0@{digest}"
        self.assertEqual(stable_image([item]), ("0.9.0", "sha256:" + "a" * 64))
        self.assertEqual(stable_image([item], console), ("0.9.0", digest))

    def test_numeric_order_even_if_old_version_republished_last(self):
        releases = [release("1.6.9"), release("1.6.10"), release("1.6.2"),
                    release("2.0.0", draft=True), release("2.1.0", prerelease=True),
                    release("3.0.0-SNAPSHOT"), release("2.2.0-RC1", prerelease=True),
                    # Even if the release were not marked as a pre-release.
                    release("2.3.0-RC1")]
        self.assertEqual(stable_image(releases), ("1.6.10", "sha256:" + "a" * 64))

    def test_missing_digest_does_not_fall_back(self):
        for body in ("", release("1.6.1")["body"], release("1.6.2")["body"].replace(IMAGE, IMAGE + "-enterprise")):
            with self.assertRaises(ValueError):
                stable_image([release("1.6.1"), dict(release("1.6.2"), body=body)])

    def test_digest_and_platforms(self):
        for architectures in (["amd64", "arm64"], ["amd64"]):
            raw = json.dumps({"manifests": [{"platform": {"os": "linux", "architecture": arch}}
                                            for arch in architectures]}).encode()
            digest = "sha256:" + hashlib.sha256(raw).hexdigest()
            with self.assertRaises(ValueError):
                verify(raw, "sha256:" + "0" * 64)
            if len(architectures) == 2:
                verify(raw, digest)
            else:
                with self.assertRaises(ValueError):
                    verify(raw, digest)

    def test_console_digest_is_distinct(self):
        item = release("1.7.0")
        console = IMAGE + "-console"
        with self.assertRaises(ValueError):
            stable_image([item], console)
        digest = "sha256:" + "b" * 64
        item["body"] += f"\nConsole · {console}:1.7.0@{digest}"
        self.assertEqual(stable_image([item], console), ("1.7.0", digest))
        self.assertEqual(stable_image([item])[1], "sha256:" + "a" * 64)
