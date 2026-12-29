"""Verify a local, unpublished Legio release rehearsal. Run from the repository root."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import xml.etree.ElementTree as ET
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from versions import CANDIDATE, VERSION


# Take the expected inventory from the source tree, independently of Gradle's staging output.
# A missing publication (including a project omitted from settings) must fail this check.
UNPUBLISHED = {"legio-bench", "legio-benchmark", "legio-chaos", "legio-service-test", "legio-stress", "legio-testing"}
MODULES = {
    "legio" if build.parent.name == "legio-core" else build.parent.name
    for build in Path(__file__).resolve().parents[2].glob("legio-*/build.gradle.kts")
    if build.parent.name not in UNPUBLISHED
}


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def digest(path):
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(chunk)
    print(sha.hexdigest(), path)
    return sha.hexdigest()


def maven(version, root=Path("build/staging/io/fginc/legio")):
    present = {p.name for p in root.iterdir() if (p / version).is_dir()}
    require(present == MODULES, f"Unexpected or missing modules: {present ^ MODULES}")
    for name in sorted(present):
        prefix = root / name / version / f"{name}-{version}"
        for suffix in (".pom", ".jar", "-sources.jar", "-javadoc.jar", ".module"):
            path = Path(str(prefix) + suffix)
            require(digest(path) == Path(str(path) + ".sha256").read_text().strip(),
                    f"Checksum mismatch: {path}")
            if suffix.endswith(".jar"):
                with zipfile.ZipFile(path) as archive:
                    require(archive.namelist() and archive.testzip() is None, f"Invalid JAR: {path}")
            else:
                metadata = path.read_text()
                require("SNAPSHOT" not in metadata, f"Snapshot dependency: {path}")
                if name == "legio":
                    require("org.springframework" not in metadata, f"Spring in the core: {path}")
        pom = ET.parse(str(prefix) + ".pom")
        for key, value in (("groupId", "io.fginc.legio"), ("artifactId", name), ("version", version),
                           ("licenses/license/name", "Apache-2.0"),
                           ("licenses/license/url", "https://www.apache.org/licenses/LICENSE-2.0.txt")):
            require(pom.findtext("{*}" + key.replace("/", "/{*}")) == value,
                    f"Unexpected {key}: {prefix}.pom")


def server(version, chart):
    tag = "legio-server:" + version
    image = Path("legio-server/build/jib-image.tar")
    digest(image)
    with tarfile.open(image) as archive:
        manifest, = json.load(archive.extractfile("manifest.json"))
        require(tag in manifest["RepoTags"], f"Missing image tag {tag}")
        require(manifest["Layers"], "No image layers")
        for entry in [manifest["Config"], *manifest["Layers"]]:
            require(archive.getmember(entry).size > 0, f"Empty image entry: {entry}")
    digest(chart)
    metadata = subprocess.check_output(["helm", "show", "chart", chart], text=True)
    for field in ("version", "appVersion"):
        require(f"{field}: {version}" in metadata.splitlines(), f"Wrong chart {field}")
    rendered = subprocess.check_output(["helm", "template", "check", chart], text=True)
    require(f"image: {tag}" in rendered, f"Chart does not use {tag}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("chart", type=Path)
    parser.add_argument("cli", type=Path)
    args = parser.parse_args()
    require(re.fullmatch(rf"{VERSION}(?:{CANDIDATE})?", args.version, re.ASCII),
            "Expected X.Y.Z or X.Y.Z-RCn")
    maven(args.version)
    server(args.version, args.chart)
    digest(args.cli)
    output = subprocess.check_output([args.cli.resolve(), "--version"], text=True).splitlines()[0]
    require(output == f"legio {args.version}", f"Wrong CLI version: {output}")
    print(f"OK: {len(MODULES)} Maven modules, Jib archive, Helm chart, {output}")


if __name__ == "__main__":
    main()
