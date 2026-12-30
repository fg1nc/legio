"""Publish an already qualified Maven repository to a dedicated Cloudflare R2 bucket."""
import hashlib
import os
import re
import sys
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from qualification import release
from versions import CANDIDATE, VERSION

GROUP = "io/fginc/legio"
HASHES = ("md5", "sha1", "sha256", "sha512")


def version_key(version):
    match = re.fullmatch(rf"{VERSION}(?:{CANDIDATE})?", version, re.ASCII)
    if not match:
        raise ValueError(f"Unexpected Maven release version: {version}")
    major, minor, patch, rc = match.groups()
    return int(major), int(minor), int(patch), rc is None, int(rc or 0)


def merge_index(name, version, previous):
    versions = set()
    if previous is not None:
        root = ET.fromstring(previous)
        existing = root.findall("versioning/versions/version")
        if (root.tag != "metadata" or root.findtext("groupId") != "io.fginc.legio"
                or root.findtext("artifactId") != name or not existing):
            raise ValueError(f"Invalid metadata for {name}")
        versions.update(node.text or "" for node in existing)

    ordered = sorted(versions | {version}, key=version_key)
    if version in versions:
        return previous
    root = ET.Element("metadata")
    ET.SubElement(root, "groupId").text = "io.fginc.legio"
    ET.SubElement(root, "artifactId").text = name
    info = ET.SubElement(root, "versioning")
    ET.SubElement(info, "latest").text = ordered[-1]
    stable = [v for v in ordered if "-RC" not in v]
    if stable:
        ET.SubElement(info, "release").text = stable[-1]
    listing = ET.SubElement(info, "versions")
    for item in ordered:
        ET.SubElement(listing, "version").text = item
    ET.SubElement(info, "lastUpdated").text = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    ET.indent(root)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True) + b"\n"


def destination():
    # Keep local qualification and unit tests independent of the AWS SDK.
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError

    account = os.environ["CLOUDFLARE_ACCOUNT_ID"]
    if not re.fullmatch("[0-9a-f]{32}", account) or not all(
            os.environ.get(k) for k in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY")):
        raise ValueError("Check the Cloudflare account ID and Maven R2 credentials")
    client = boto3.client(
        "s3", endpoint_url=f"https://{account}.r2.cloudflarestorage.com", region_name="auto",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        config=Config(request_checksum_calculation="when_required", retries={"mode": "standard"}),
    )
    return Bucket(client, os.environ["R2_MAVEN_BUCKET"], ClientError)


class Bucket:
    def __init__(self, client, name, error):
        self.client = client
        self.name = name
        self.error = error

    def read(self, key):
        try:
            response = self.client.get_object(Bucket=self.name, Key=key)
        except self.client.exceptions.NoSuchKey:
            return None, None
        return response["Body"].read(), response["ETag"]

    def create(self, key, data):
        try:
            self.client.put_object(Bucket=self.name, Key=key, Body=data, IfNoneMatch="*",
                                   CacheControl="public, max-age=31536000, immutable")
        except self.error as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
            if self.read(key)[0] != data:
                raise ValueError(f"Refusing to overwrite {key}") from error

    def update(self, key, data, **condition):
        self.client.put_object(Bucket=self.name, Key=key, Body=data, CacheControl="no-store",
                               ContentType="application/xml" if key.endswith(".xml") else "text/plain",
                               **condition)


def publish(bucket, version, root=Path("build/staging") / GROUP):
    version_key(version)
    release.maven(version, root)
    uploads = []
    indexes = []
    for name in sorted(release.MODULES):
        directory = root / name / version
        for path in sorted(directory.iterdir()):
            if path.suffix[1:] in HASHES:
                continue
            if not (path.name.startswith(f"{name}-{version}") and path.suffix in (".jar", ".pom", ".module")):
                raise ValueError(f"Unexpected Maven file: {path}")
            data = path.read_bytes()
            for algorithm in HASHES:
                checksum = Path(f"{path}.{algorithm}")
                if checksum.read_text().strip() != hashlib.new(algorithm, data).hexdigest():
                    raise ValueError(f"Checksum mismatch: {path}.{algorithm}")
                uploads.append(checksum)
            uploads.append(path)

        key = f"{GROUP}/{name}/maven-metadata.xml"
        previous, etag = bucket.read(key)
        merged = merge_index(name, version, previous)
        indexes.append((key, merged, previous, etag))

    def upload(path):
        bucket.create(f"{GROUP}/{path.relative_to(root).as_posix()}", path.read_bytes())

    # A missing transitive dependency must never be advertised by an index.
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(upload, uploads))
    for key, data, previous, etag in indexes:
        if previous != data:
            condition = {"IfMatch": etag} if previous is not None else {"IfNoneMatch": "*"}
            bucket.update(key, data, **condition)
        # Also repair a run interrupted between the XML and one of its sidecars.
        for algorithm in HASHES:
            digest = hashlib.new(algorithm, data).hexdigest().encode()
            bucket.update(f"{key}.{algorithm}", digest)
    print(f"Published {version}: {len(indexes)} Maven modules, {len(uploads)} versioned files")


if __name__ == "__main__":
    publish(destination(), sys.argv[1])
