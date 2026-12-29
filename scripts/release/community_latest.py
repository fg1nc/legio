"""Promote a published multi-platform Community image by digest. Dry run by default."""
import argparse
import hashlib
import json
import re
import subprocess

IMAGE = "ghcr.io/fg1nc/legio"


def stable_image(releases):
    # Resolve inside the serialized job. A late recovery of an older tag must not roll latest back.
    stable = {}
    for release in releases:
        tag = release["tag_name"]
        if release["draft"] or release["prerelease"] or not re.fullmatch(r"v\d+\.\d+\.\d+", tag, re.ASCII):
            continue
        stable[tuple(map(int, tag[1:].split(".")))] = release
    if not stable:
        raise ValueError("No stable release")
    newest = stable[max(stable)]
    version = newest["tag_name"][1:]
    pattern = re.escape(f"{IMAGE}:{version}@") + r"(sha256:[a-f0-9]{64})\s*$"
    digests = re.findall(pattern, newest["body"] or "", re.MULTILINE)
    if len(digests) != 1:
        raise ValueError(f"Expected one published Community digest for {version}")
    return version, digests[0]


def verify(raw, digest):
    if "sha256:" + hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Registry digest differs from release notes")
    platforms = {item["platform"]["architecture"] for item in json.loads(raw)["manifests"]
                 if item["platform"]["os"] == "linux"}
    if not {"amd64", "arm64"} <= platforms:
        raise ValueError("Missing Linux platform")


def promote(publish=False):
    lines = subprocess.check_output([
        "gh", "api", "--paginate", "--jq", ".[] | {tag_name, draft, prerelease, body}", "repos/fg1nc/legio/releases?per_page=100"
    ]).splitlines()
    version, digest = stable_image(json.loads(line) for line in lines if line.strip())
    print(f"{IMAGE}:{version} ({digest}) -> {IMAGE}:latest", flush=True)
    tools = ["docker", "buildx", "imagetools"]
    verify(subprocess.check_output([*tools, "inspect", "--raw", f"{IMAGE}:{version}"]), digest)
    if publish:
        subprocess.run([*tools, "create", "--tag", f"{IMAGE}:latest", f"{IMAGE}@{digest}"], check=True)
        verify(subprocess.check_output([*tools, "inspect", "--raw", f"{IMAGE}:latest"]), digest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true")
    promote(parser.parse_args().publish)
