"""Send the signed Maven artifacts of build/staging to Maven Central, where a maintainer publishes them.

    MAVEN_CENTRAL_USERNAME=… MAVEN_CENTRAL_PASSWORD=… python3 -B scripts/release/central.py X.Y.Z

The two values are the user token of https://central.sonatype.com. The script stops once Central has
validated the files. Nothing is public before "Publish" is pressed there, and a published version can
never be changed or removed.
"""
import base64
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import uuid
import zipfile
from pathlib import Path

API = "https://central.sonatype.com/api/v1/publisher"
GROUP = "io/fginc/legio"
STAGING = Path("build/staging")


def files(staging, version):
    """The files of this version, each jar, POM and module with its signature and checksums."""
    found = sorted(p for p in (staging / GROUP).rglob("*") if p.is_file() and p.parent.name == version)
    names = {p.relative_to(staging).as_posix() for p in found}
    signed = [n for n in names if n.endswith((".jar", ".pom", ".module"))]
    if not signed:
        raise ValueError(f"No artifact of {version} in {staging}")
    missing = sorted(n + suffix for n in signed for suffix in (".asc", ".md5", ".sha1") if n + suffix not in names)
    for pom in (n[:-4] for n in names if n.endswith(".pom")):
        missing += [pom + kind for kind in (".jar", "-sources.jar", "-javadoc.jar") if pom + kind not in names]
    if missing:
        raise ValueError("Missing for Maven Central: " + ", ".join(missing))
    return found


def bundle(staging, version, target):
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in files(staging, version):
            archive.write(path, path.relative_to(staging).as_posix())


def post(path, data=b"", content_type="application/octet-stream"):
    token = base64.b64encode(f"{os.environ['MAVEN_CENTRAL_USERNAME']}:{os.environ['MAVEN_CENTRAL_PASSWORD']}".encode()).decode()
    request = urllib.request.Request(API + path, data, method="POST",
                                     headers={"Authorization": "Bearer " + token, "Content-Type": content_type})
    with urllib.request.urlopen(request, timeout=300) as response:
        return response.read().decode()


def upload(archive, version):
    boundary = uuid.uuid4().hex
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="bundle"; filename="legio-{version}.zip"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n").encode() + archive.read_bytes() \
        + f"\r\n--{boundary}--\r\n".encode()
    query = urllib.parse.urlencode({"name": f"Legio {version}", "publishingType": "USER_MANAGED"})
    return post("/upload?" + query, body, "multipart/form-data; boundary=" + boundary).strip()


def wait(deployment, pause=15, attempts=120):
    for _ in range(attempts):
        status = json.loads(post("/status?" + urllib.parse.urlencode({"id": deployment})))
        if status["deploymentState"] == "VALIDATED":
            return
        if status["deploymentState"] not in ("PENDING", "VALIDATING"):
            raise ValueError(f"Maven Central refused {deployment}: {json.dumps(status.get('errors'), indent=2)}")
        time.sleep(pause)
    raise ValueError(f"Maven Central has not validated {deployment} yet. See https://central.sonatype.com/publishing")


def main(version):
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        raise ValueError("Expected a stable version X.Y.Z")
    archive = Path("build/central.zip")
    bundle(STAGING, version, archive)
    deployment = upload(archive, version)
    print(f"Sent to Maven Central: {deployment}")
    wait(deployment)
    print("Validated. Publish it on https://central.sonatype.com/publishing/deployments")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except (ValueError, IndexError, KeyError, OSError) as error:
        sys.exit(f"Maven Central: {error}")
