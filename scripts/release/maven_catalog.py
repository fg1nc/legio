"""Build the static catalogue from the Maven indexes, never from an unreleased checkout."""
import argparse
import json
import re
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from maven_r2 import GROUP, destination, version_key

ASSETS = Path(__file__).with_name("catalog")
GROUP_ID = GROUP.replace("/", ".")
ARTIFACT = re.compile(r"legio(?:-[a-z0-9]+)*")


def module_data(name, version, raw, date):
    doc = json.loads(raw)
    component = doc["component"]
    if (component["group"], component["module"], component["version"]) != (GROUP_ID, name, version):
        raise ValueError(f"Wrong Gradle coordinates for {name} {version}")
    runtime, = (v for v in doc["variants"] if v["name"] == "runtimeElements")
    files = {f["url"]: f for v in doc["variants"] for f in v.get("files", [])}
    prefix = f"{name}-{version}"
    jars = {}
    for suffix in (".jar", "-sources.jar", "-javadoc.jar", "-test-fixtures.jar"):
        if suffix == "-test-fixtures.jar" and prefix + suffix not in files:
            continue
        jars[suffix] = int(files[prefix + suffix]["size"])
    dependencies = []
    for dep in runtime.get("dependencies", []):
        group = dep["group"]
        target = dep["module"]
        required = dep.get("version", {}).get("requires", "")
        if group == GROUP_ID and (not ARTIFACT.fullmatch(target) or required != version):
            raise ValueError(f"Unexpected Legio dependency in {name}: {target} {required}")
        dependencies.append(target if group == GROUP_ID else f"{group}:{target}:{required}".rstrip(":"))
    return {"java": int(runtime["attributes"]["org.gradle.jvm.version"]), "jars": jars,
            "deps": dependencies, "date": date}


def build(names, read):
    """read(key) returns bytes and the object's last modification date in UTC."""
    def collect(name):
        folder = f"{GROUP}/{name}"
        xml, _ = read(f"{folder}/maven-metadata.xml")
        root = ET.fromstring(xml)
        versions = {v.text for v in root.findall("versioning/versions/version")}
        if (root.tag != "metadata" or root.findtext("groupId") != GROUP_ID
                or root.findtext("artifactId") != name or not versions):
            raise ValueError(f"Invalid index for {name}")
        entries = {}
        for version in sorted(versions, key=version_key, reverse=True):
            raw, date = read(f"{folder}/{version}/{name}-{version}.module")
            entries[version] = module_data(name, version, raw, date)
        return name, entries

    modules = sorted(name for name in names if ARTIFACT.fullmatch(name))
    if not modules:
        raise ValueError("Empty Maven repository")
    with ThreadPoolExecutor(max_workers=8) as pool:
        data = dict(pool.map(collect, modules))
    for name, entries in data.items():
        for version, entry in entries.items():
            for dep in entry["deps"]:
                if ":" not in dep and version not in data.get(dep, {}):
                    raise ValueError(f"Missing dependency of {name}: {dep} {version}")

    # Keep the entire page in one object so a failed refresh cannot mix two builds.
    page = (ASSETS / "index.html").read_text(encoding="utf-8")
    page = page.replace("/* STYLE */", (ASSETS / "catalog.css").read_text(encoding="utf-8"))
    page = page.replace("/* SCRIPT */", (ASSETS / "catalog.js").read_text(encoding="utf-8"))
    descriptions = json.loads((ASSETS / "modules.json").read_text(encoding="utf-8"))
    payload = json.dumps({"modules": data, "groups": descriptions}, ensure_ascii=False, separators=(",", ":"))
    return page.replace("<!-- DATA -->", payload.replace("<", r"\u003c")).encode()


def local(repository):
    def read(key):
        path = repository / key
        date = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).date()
        return path.read_bytes(), date.isoformat()

    return build([p.name for p in (repository / GROUP).iterdir() if p.is_dir()], read)


def publish(bucket):
    def read(key):
        obj = bucket.client.get_object(Bucket=bucket.name, Key=key)
        return obj["Body"].read(), obj["LastModified"].astimezone(timezone.utc).date().isoformat()

    # Inventory published modules, including those removed from later releases.
    paginator = bucket.client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket.name, Prefix=GROUP + "/", Delimiter="/")
    names = [item["Prefix"].split("/")[-2] for page in pages for item in page.get("CommonPrefixes", [])]
    page = build(names, read)
    bucket.client.put_object(Bucket=bucket.name, Key="index.html", Body=page,
                             ContentType="text/html; charset=utf-8", CacheControl="no-cache")
    print(f"Published index.html ({len(page)} bytes)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--publish", action="store_true", help="Update index.html in the release bucket")
    source.add_argument("--local", type=Path, help="Read a staging repository and write index.html locally")
    args = parser.parse_args()
    if args.publish:
        publish(destination())
    else:
        Path("index.html").write_bytes(local(args.local))
